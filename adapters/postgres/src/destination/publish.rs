//! The publication transaction: the rows, the cursor and the control state of a run become
//! visible together, or not at all.
//!
//! Everything below happens in one PostgreSQL transaction at the default isolation level:
//!
//! 1. lock the pipeline's pointer row, and check this run still holds the lease;
//! 2. return the receipt when the record of this attempt already exists (a retry after a commit
//!    whose answer was lost);
//! 3. create or widen the stream tables;
//! 4. move each stream's staged rows into its table with one statement;
//! 5. write the terminal record;
//! 6. advance the pointer through the same transaction (cursor, history, lease released);
//! 7. check the lease and the budget once more, and `COMMIT`.
//!
//! A reader sees the old rows with the old pointer, or the new rows with the new pointer. When the
//! answer to `COMMIT` is lost, [`reconcile`] decides by the terminal record whether it landed.
use super::config::{COMMIT_PREFIX, CONTROL_TABLE, DESTINATION_TYPE, DestinationConfig};
use super::control::{Session, TransactionControl, connection_lost, create_object, lock};
use super::ddl::{ensure_schema, ensure_table};
use super::receipt::{
    PostgresCommitRecord, PostgresPublishReceipt, PublishedStream, object_ref,
    validate_commit_record,
};
use super::refusal;
use super::sink::{StagedRun, StreamRun};
use super::sql::{insert_staged_sql, insert_winners_sql, qualified, upsert_winners_sql};
use postgres::Transaction;
use runnel_core::commit::{
    ActiveRun, CommitError, CommitPointer, CursorCheckpoint, EvolutionProof,
    ExternalCommittedOutput, ExternalTableRef, POINTER_SCHEMA_VERSION, SourceSyncMode,
    VersionedObject, WriteMode, compare_and_swap_external_publication, manifest_inputs_complete,
    valid_segment,
};
use runnel_core::execution::{CancellationPort, Clock};
use std::collections::BTreeMap;
use std::time::Duration;

type Failure = &'static str;

/// How long the destination waits on its own control reads inside the transaction.
const CONTROL_TIMEOUT: Duration = Duration::from_secs(10);

/// What the caller learned about the publication budget before the transaction began.
struct Budget<'a> {
    cancellation: &'a dyn CancellationPort,
    clock: &'a dyn Clock,
    started_elapsed: Duration,
    timeout: Duration,
}

impl Budget<'_> {
    fn remaining(&self) -> Duration {
        self.timeout
            .saturating_sub(self.clock.elapsed().saturating_sub(self.started_elapsed))
    }

    fn check(&self, lease_deadline: chrono::DateTime<chrono::Utc>) -> Result<(), Failure> {
        if self.cancellation.is_cancelled() {
            return Err("cancelled");
        }
        if self.remaining().is_zero() || lease_deadline <= self.clock.now() {
            return Err("lease_expired");
        }
        Ok(())
    }
}

/// The attempt that publishes: the run, the attempt, and the lease it was granted.
pub struct Attempt<'a> {
    pub run_id: &'a str,
    pub attempt_id: &'a str,
    pub owner: &'a str,
    pub fence: u64,
}

/// The pointer's active record, when it is this attempt's and its lease has not run out.
fn held_lease(
    pointer: &CommitPointer,
    attempt: &Attempt<'_>,
    budget: &Budget<'_>,
) -> Result<ActiveRun, Failure> {
    let active = pointer
        .active_run
        .as_ref()
        .filter(|active| {
            active.run_id == attempt.run_id
                && active.attempt_id == attempt.attempt_id
                && active.owner == attempt.owner
                && active.fence == attempt.fence
        })
        .ok_or("lease_lost")?;
    if active.lease_deadline <= budget.clock.now() {
        return Err("lease_expired");
    }
    Ok(active.clone())
}

enum Outcome {
    /// The transaction holds the whole publication and is ready to commit.
    Ready(Box<PostgresPublishReceipt>),
    /// The record of this attempt exists: an earlier transaction committed.
    AlreadyCommitted(Box<PostgresPublishReceipt>),
}

impl StagedRun {
    /// Publish the staged rows, the cursor checkpoints and the terminal record in one transaction
    /// that also advances the commit pointer. `proofs` carries, per stream, the evidence that this
    /// run's schema continues the view the pointer already has.
    ///
    /// # Errors
    /// A code that names the failure and holds no value. Every failure before the commit leaves
    /// the rows, the cursor and the pointer as they were. `commit_outcome_unknown` is returned
    /// only when the commit was sent and neither its answer nor the record could be read.
    #[allow(clippy::too_many_arguments)]
    pub fn publish(
        self,
        config: &DestinationConfig,
        pipeline_id: &str,
        attempt: &Attempt<'_>,
        cursor_checkpoints: &BTreeMap<usize, CursorCheckpoint>,
        proofs: &BTreeMap<String, EvolutionProof>,
        cancellation: &dyn CancellationPort,
        clock: &dyn Clock,
        publication_started_elapsed: Duration,
        publication_timeout: Duration,
    ) -> Result<PostgresPublishReceipt, Failure> {
        if !valid_segment(pipeline_id) {
            return Err("run_identity_invalid");
        }
        if self
            .source_schema_observations
            .values()
            .any(|value| !value.is_valid())
        {
            return Err("source_schema_observation_invalid");
        }
        if cursor_checkpoints.iter().any(|(index, checkpoint)| {
            self.streams
                .iter()
                .find(|stream| stream.index == *index)
                .is_none_or(|stream| stream.source_mode != checkpoint.sync_mode)
                || checkpoint.sync_mode != SourceSyncMode::Incremental
        }) {
            return Err("cursor_state_invalid");
        }
        let budget = Budget {
            cancellation,
            clock,
            started_elapsed: publication_started_elapsed,
            timeout: publication_timeout,
        };
        let objects = qualified(&config.target_schema, CONTROL_TABLE);
        let pointer_path = runnel_core::commit::pointer_path(pipeline_id);
        let mut session = lock(&self.session).map_err(|_| "database_lock_failed")?;
        session.client().map_err(|_| refusal::connection_failed())?;
        // The staging tables belong to the pipeline that built them.
        if session.epoch != self.epoch {
            return Err("staging_lost");
        }
        let client = session.client().map_err(|_| refusal::connection_failed())?;
        let mut transaction = client
            .transaction()
            .map_err(|error| super::refusal::saw(&error, "database_transaction_failed"))?;
        let outcome = self.apply(
            &mut transaction,
            config,
            pipeline_id,
            attempt,
            &objects,
            &pointer_path,
            cursor_checkpoints,
            proofs,
            &budget,
        )?;
        let (receipt, lease_deadline) = match outcome {
            (Outcome::AlreadyCommitted(receipt), _) => return Ok(*receipt),
            (Outcome::Ready(receipt), deadline) => (receipt, deadline),
        };
        // Last look before the commit: a lease that ran out, or a run that was cancelled, must not
        // publish. Dropping the transaction rolls it back.
        budget.check(lease_deadline)?;
        let terminal_path = receipt.terminal_record.path.clone();
        match transaction.commit() {
            Ok(()) => Ok(*receipt),
            // The server answered: the transaction did not commit.
            Err(error) if !connection_lost(&error) => {
                Err(refusal::saw(&error, "database_commit_failed"))
            }
            // The connection went away with the commit in flight. The record of this attempt is
            // in the same transaction as everything else, so its presence decides.
            Err(_) => {
                refusal::saw_connection_lost();
                match reconcile(&mut session, &objects, &pointer_path, &terminal_path) {
                    Ok(true) => Ok(*receipt),
                    Ok(false) => Err("database_commit_failed"),
                    Err(()) => Err("commit_outcome_unknown"),
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn apply(
        &self,
        transaction: &mut Transaction<'_>,
        config: &DestinationConfig,
        pipeline_id: &str,
        attempt: &Attempt<'_>,
        objects: &str,
        pointer_path: &str,
        cursor_checkpoints: &BTreeMap<usize, CursorCheckpoint>,
        proofs: &BTreeMap<String, EvolutionProof>,
        budget: &Budget<'_>,
    ) -> Result<(Outcome, chrono::DateTime<chrono::Utc>), Failure> {
        // No statement of the transaction may outlive the lease or the publication budget.
        let remaining_ms = budget.remaining().as_millis().clamp(1, 3_600_000);
        transaction
            .batch_execute(&format!(
                "SET LOCAL statement_timeout = {remaining_ms}; SET LOCAL lock_timeout = {remaining_ms}"
            ))
            .map_err(|error| super::refusal::saw(&error, "database_transaction_failed"))?;

        // 1. The pointer row is locked for the rest of the transaction. A second run that reached
        // this point waits here and, once this one commits, finds the pointer moved and fails
        // before it changes any data.
        let row = transaction
            .query_opt(
                format!("SELECT generation, bytes FROM {objects} WHERE path = $1 FOR UPDATE")
                    .as_str(),
                &[&pointer_path],
            )
            .map_err(|_| "pointer_read_failed")?
            .ok_or("pointer_missing")?;
        let observed = VersionedObject {
            generation: u64::try_from(row.get::<_, i64>(0)).map_err(|_| "pointer_invalid")?,
            bytes: row.get(1),
        };
        runnel_core::commit::check_pointer_object(&observed).map_err(|_| "pointer_invalid")?;
        let pointer: CommitPointer =
            serde_json::from_slice(&observed.bytes).map_err(|_| "pointer_invalid")?;
        if !pointer.has_valid_schema_version() {
            return Err("pointer_invalid");
        }
        let destination_identity = config
            .commit_identity()
            .map_err(|_| "destination_invalid")?;
        let output_identity = config
            .output_identity()
            .map_err(|_| "destination_identity_invalid")?;

        // 2. A retry of a commit whose answer was lost finds its own record. It is looked for
        // before the lease is demanded, because that commit released the lease.
        if let Some(receipt) = self.existing_receipt(
            transaction,
            objects,
            pipeline_id,
            attempt,
            &pointer,
            &destination_identity,
        )? {
            return Ok((
                Outcome::AlreadyCommitted(Box::new(receipt)),
                budget.clock.now(),
            ));
        }
        let active = held_lease(&pointer, attempt, budget)?;
        if !valid_segment(&active.run_id)
            || !valid_segment(&active.attempt_id)
            || active.manifest_inputs.destination_type != DESTINATION_TYPE
            || !manifest_inputs_complete(&active.manifest_inputs)
        {
            return Err("run_identity_invalid");
        }
        let created_at = active.created_at.ok_or("run_identity_invalid")?;
        if budget.clock.now() < created_at {
            return Err("run_identity_invalid");
        }
        let terminal_path = terminal_record_path(pipeline_id, &active.run_id, &active.attempt_id);

        // 3. Tables.
        ensure_schema(transaction, &config.target_schema)?;
        let mut published = Vec::with_capacity(self.streams.len());
        let mut outputs = Vec::with_capacity(self.streams.len());
        for stream in &self.streams {
            let write_mode = config
                .mode_for_source(stream.source_mode)
                .map_err(|_| "write_mode_unsupported")?;
            // An empty answer must not replace a table when the destination was told to refuse
            // that. Nothing has been written yet, so the refusal leaves everything as it was.
            if config.reject_empty_overwrite
                && stream.staged == 0
                && matches!(
                    write_mode,
                    WriteMode::Overwrite | WriteMode::OverwriteDeduped
                )
            {
                return Err("empty_overwrite_rejected");
            }
            ensure_table(
                transaction,
                &config.target_schema,
                &stream.table,
                pipeline_id,
                &self.columns,
                &stream.key_columns,
                proofs
                    .get(&stream.key)
                    .map_or(&[][..], |proof| proof.changes()),
            )?;
            // 4. The rows.
            let records = self.move_rows(transaction, config, stream, write_mode)?;
            budget.check(active.lease_deadline)?;
            let table = stream.table.clone();
            outputs.push(ExternalCommittedOutput {
                stream: stream.key.clone(),
                identity: output_identity.clone(),
                target: ExternalTableRef {
                    project: config.database.clone(),
                    dataset: config.target_schema.clone(),
                    table: table.clone(),
                },
                mode: write_mode,
                source_mode: stream.source_mode,
                records,
                evolution: None,
            });
            published.push(PublishedStream {
                stream: stream.key.clone(),
                table,
                records,
            });
        }
        let mut cursor_states = BTreeMap::new();
        for (index, checkpoint) in cursor_checkpoints {
            let stream = self
                .streams
                .iter()
                .find(|stream| stream.index == *index)
                .ok_or("cursor_state_invalid")?;
            cursor_states.insert(stream.key.clone(), checkpoint.clone());
        }
        let total_records = published
            .iter()
            .try_fold(0_u64, |total, output| total.checked_add(output.records))
            .ok_or("run_receipt_invalid")?;

        // 5. The terminal record.
        let record = PostgresCommitRecord {
            memory_estimate: self.memory_estimate,
            source_schema_observations: self
                .source_schema_observations
                .iter()
                .filter_map(|(index, value)| {
                    self.streams
                        .iter()
                        .find(|stream| stream.index == *index)
                        .map(|stream| (stream.key.clone(), *value))
                })
                .collect(),
            schema_version: POINTER_SCHEMA_VERSION,
            pipeline_id: pipeline_id.to_owned(),
            run_id: active.run_id.clone(),
            attempt_id: active.attempt_id.clone(),
            destination_identity,
            created_at,
            finished_at: budget.clock.now(),
            manifest_inputs: active.manifest_inputs.clone(),
            cursor_boundaries: active.cursor_boundaries.clone(),
            resolved_secret_versions: active.resolved_secret_versions.clone(),
            outputs: outputs.clone(),
            cursor_states: cursor_states.clone(),
            total_records,
            windows_remaining: self.windows_remaining,
            partition_states_evicted: self.partition_states_evicted,
        };
        let bytes = serde_json::to_vec(&record).map_err(|_| "run_receipt_invalid")?;
        let terminal_record =
            object_ref(&terminal_path, 1, &bytes).map_err(|_| "run_receipt_invalid")?;
        validate_commit_record(&record, &terminal_record, pipeline_id, &active.run_id)
            .map_err(|_| "run_receipt_invalid")?;
        create_object(transaction, objects, &terminal_path, &bytes)
            .map_err(|_| "run_identity_write_failed")?;

        // 6. The pointer, through the same transaction.
        let pointer_outputs: Vec<ExternalCommittedOutput> = outputs
            .iter()
            .cloned()
            .map(|mut output| {
                output.evolution = proofs.get(&output.stream).cloned();
                output
            })
            .collect();
        let mut control = TransactionControl {
            transaction,
            objects,
        };
        match compare_and_swap_external_publication(
            &mut control,
            pointer_path,
            pointer,
            observed.generation,
            &active.run_id,
            &active.attempt_id,
            &active.owner,
            active.fence,
            &pointer_outputs,
            &cursor_states,
            &terminal_record,
            CONTROL_TIMEOUT,
        ) {
            Ok(Some(_)) => {}
            // The row is locked, so nobody else can have moved it.
            Ok(None) => return Err("pointer_conflict"),
            Err(CommitError::FencedOwner) => return Err("lease_lost"),
            Err(CommitError::LeaseExpired) => return Err("lease_expired"),
            Err(CommitError::AppendIdentityMismatch) => return Err("append_identity_mismatch"),
            Err(_) => return Err("pointer_write_failed"),
        }
        Ok((
            Outcome::Ready(Box::new(PostgresPublishReceipt {
                outputs: published,
                terminal_record,
                record,
            })),
            active.lease_deadline,
        ))
    }

    /// The receipt of an attempt that already committed: its record exists and the pointer names
    /// it. A record the pointer does not name is not a receipt; it is refused.
    fn existing_receipt(
        &self,
        transaction: &mut Transaction<'_>,
        objects: &str,
        pipeline_id: &str,
        attempt: &Attempt<'_>,
        pointer: &CommitPointer,
        destination_identity: &str,
    ) -> Result<Option<PostgresPublishReceipt>, Failure> {
        let terminal_path = terminal_record_path(pipeline_id, attempt.run_id, attempt.attempt_id);
        let Some(row) = transaction
            .query_opt(
                format!("SELECT generation, bytes FROM {objects} WHERE path = $1").as_str(),
                &[&terminal_path],
            )
            .map_err(|error| super::refusal::saw(&error, "database_read_failed"))?
        else {
            return Ok(None);
        };
        let generation = u64::try_from(row.get::<_, i64>(0)).map_err(|_| "run_receipt_invalid")?;
        let bytes: Vec<u8> = row.get(1);
        let reference =
            object_ref(&terminal_path, generation, &bytes).map_err(|_| "run_receipt_invalid")?;
        let record: PostgresCommitRecord =
            serde_json::from_slice(&bytes).map_err(|_| "run_receipt_invalid")?;
        validate_commit_record(&record, &reference, pipeline_id, attempt.run_id)
            .map_err(|_| "run_receipt_invalid")?;
        let named = pointer
            .terminal_outcomes
            .iter()
            .any(|outcome| outcome.path == terminal_path);
        if record.destination_identity != destination_identity
            || record.attempt_id != attempt.attempt_id
            || !named
        {
            return Err("run_identity_conflict");
        }
        Ok(Some(PostgresPublishReceipt {
            outputs: record
                .outputs
                .iter()
                .map(|output| PublishedStream {
                    stream: output.stream.clone(),
                    table: output.target.table.clone(),
                    records: output.records,
                })
                .collect(),
            terminal_record: reference,
            record,
        }))
    }

    /// Move one stream's staged rows into its table. Returns the number of rows the stream holds
    /// for the receipt: what was staged, or for a deduplicating mode the rows of the table.
    fn move_rows(
        &self,
        transaction: &mut Transaction<'_>,
        config: &DestinationConfig,
        stream: &StreamRun,
        write_mode: WriteMode,
    ) -> Result<u64, Failure> {
        let target = qualified(&config.target_schema, &stream.table);
        let write = |transaction: &mut Transaction<'_>, sql: String| -> Result<u64, Failure> {
            transaction
                .execute(sql.as_str(), &[])
                .map_err(|error| super::refusal::saw(&error, "database_write_failed"))
        };
        let cursor = match stream.cursor_field.as_deref() {
            Some(field)
                if matches!(
                    write_mode,
                    WriteMode::AppendDeduped | WriteMode::OverwriteDeduped
                ) =>
            {
                // The cursor ranks rows, so it must be a typed column the schema declares.
                runnel_core::dedup::declared_cursor(&config.schema, field)
                    .ok_or("cursor_type_invalid")?;
                Some(field)
            }
            _ => None,
        };
        match write_mode {
            WriteMode::Append => {
                write(
                    transaction,
                    insert_staged_sql(&target, stream.index, &self.columns),
                )?;
            }
            WriteMode::Overwrite => {
                write(transaction, format!("DELETE FROM {target}"))?;
                write(
                    transaction,
                    insert_staged_sql(&target, stream.index, &self.columns),
                )?;
            }
            WriteMode::AppendDeduped => {
                write(
                    transaction,
                    upsert_winners_sql(
                        &target,
                        stream.index,
                        &self.columns,
                        &stream.key_columns,
                        cursor,
                    ),
                )?;
            }
            WriteMode::OverwriteDeduped => {
                write(transaction, format!("DELETE FROM {target}"))?;
                write(
                    transaction,
                    insert_winners_sql(
                        &target,
                        stream.index,
                        &self.columns,
                        &stream.key_columns,
                        cursor,
                    ),
                )?;
            }
        }
        if matches!(
            write_mode,
            WriteMode::AppendDeduped | WriteMode::OverwriteDeduped
        ) {
            let count: i64 = transaction
                .query_one(format!("SELECT COUNT(*) FROM {target}").as_str(), &[])
                .map_err(|error| super::refusal::saw(&error, "database_read_failed"))?
                .get(0);
            u64::try_from(count).map_err(|_| "database_read_failed")
        } else {
            Ok(stream.staged)
        }
    }
}

fn terminal_record_path(pipeline_id: &str, run_id: &str, attempt_id: &str) -> String {
    format!("{COMMIT_PREFIX}/{pipeline_id}/{run_id}/{attempt_id}.json")
}

/// Decide, on a new connection, whether a commit that was sent landed. The old backend holds the
/// pointer row's lock until it commits or dies, so locking the row here waits for it; the record
/// of the attempt is then either there or never will be. `Err` when that could not be read.
fn reconcile(
    session: &mut Session,
    objects: &str,
    pointer_path: &str,
    terminal_path: &str,
) -> Result<bool, ()> {
    let client = session.client().map_err(|_| ())?;
    let mut transaction = client.transaction().map_err(|_| ())?;
    transaction
        .batch_execute("SET LOCAL lock_timeout = 30000; SET LOCAL statement_timeout = 60000")
        .map_err(|_| ())?;
    transaction
        .query_opt(
            format!("SELECT 1 FROM {objects} WHERE path = $1 FOR UPDATE").as_str(),
            &[&pointer_path],
        )
        .map_err(|_| ())?;
    let landed = transaction
        .query_opt(
            format!("SELECT 1 FROM {objects} WHERE path = $1").as_str(),
            &[&terminal_path],
        )
        .map_err(|_| ())?
        .is_some();
    transaction.rollback().map_err(|_| ())?;
    Ok(landed)
}
