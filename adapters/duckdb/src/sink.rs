//! Page-bounded staging and the atomic publication transaction.
use duckdb::{Connection, Error};
use runnel_core::commit::{
    ActiveRun, ExternalCommittedOutput, ExternalTableRef, POINTER_SCHEMA_VERSION, SourceSyncMode,
    WriteMode, manifest_inputs_complete, valid_segment,
};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use crate::*;
#[path = "sink_repair.rs"]
mod repair_window;
#[path = "sink_tables.rs"]
mod sink_tables;
use crate::apply::{apply_stage, ensure_output_table, payload_name};
use runnel_core::mapping::RecordContext;
use runnel_core::output_contract::{ControlValues, RowInput, canonical_json};
use sink_tables::{ensure_state_table, write_cursor_state};

/// Page-bounded staging sink. It writes each source page to a connection-local
/// temporary table, so extraction does not retain the full result set in RAM
/// and a failed source run drops its staging data with the connection.
pub struct DuckDbRecordSink {
    connection: SharedConnection,
    stream_names: BTreeMap<usize, String>,
    source_modes: BTreeMap<usize, runnel_core::commit::SourceSyncMode>,
    primary_keys: BTreeMap<usize, Vec<Vec<String>>>,
    cursor_fields: BTreeMap<usize, Option<String>>,
    next_ordinals: BTreeMap<usize, u64>,
    records: u64,
    require_primary_keys: bool,
    required_cursors: BTreeMap<usize, (runnel_core::dedup::CursorColumn, bool)>,
    /// Set when the connection commits per checkpoint.
    checkpoint_commit: Option<(DestinationConfig, String)>,
    /// Set for a repair run: each window commits its rows and the repair's progress in one
    /// transaction.
    repair_commit: Option<RepairCommit>,
    /// Rows already committed by checkpoints, per stream.
    checkpointed: BTreeMap<usize, u64>,
    /// A checkpointed stream left windows for the next run.
    windows_remaining: bool,
    partition_states_evicted: usize,
    source_schema_observations: BTreeMap<usize, runnel_core::execution::SourceSchemaObservation>,
    /// Proofs that a checkpoint's identity continues the view its stream already has, per
    /// stream key (see `run.rs`).
    evolutions: BTreeMap<String, runnel_core::commit::EvolutionProof>,
    /// The durable context of each stream's current commit unit, by stream key.
    contexts: BTreeMap<String, RecordContext>,
    /// The fault the next repair window commit takes, when a test set one.
    repair_fault: SharedRepairFault,
}

/// Completed source staging passed to the destination publication step.
pub struct StagedRun {
    memory_estimate: Option<runnel_core::execution::MemoryMetrics>,
    connection: SharedConnection,
    stream_names: BTreeMap<usize, String>,
    source_modes: BTreeMap<usize, runnel_core::commit::SourceSyncMode>,
    primary_keys: BTreeMap<usize, Vec<Vec<String>>>,
    cursor_fields: BTreeMap<usize, Option<String>>,
    records: u64,
    checkpointed: BTreeMap<usize, u64>,
    windows_remaining: bool,
    partition_states_evicted: usize,
    source_schema_observations: BTreeMap<usize, runnel_core::execution::SourceSchemaObservation>,
    contexts: BTreeMap<String, RecordContext>,
    /// The continuation proofs of the views this run's checkpoints move, by stream name.
    evolutions: BTreeMap<String, runnel_core::commit::EvolutionProof>,
}

/// How a destination fails the commit of one repair window when a test asks it to.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepairCommitFault {
    /// The window's transaction commits, and the answer to the commit is reported lost.
    LoseReply,
    /// The window's transaction is rolled back, and the failure is reported.
    Rollback,
}

/// The fault a control store hands to its sinks: the number of window commits to let pass, and the
/// fault of the next one.
pub(crate) type SharedRepairFault = Arc<Mutex<Option<(usize, RepairCommitFault)>>>;

/// What a repair run's sink needs to commit a window.
struct RepairCommit {
    config: DestinationConfig,
    pipeline_id: String,
}

impl DuckDbRecordSink {
    pub fn new(
        connection: Connection,
        streams: impl IntoIterator<
            Item = (
                usize,
                String,
                runnel_core::commit::SourceSyncMode,
                Vec<Vec<String>>,
                Option<String>,
            ),
        >,
    ) -> Result<Self, runnel_core::execution::ExecutionError> {
        Self::new_shared(Arc::new(Mutex::new(connection)), streams)
    }

    pub fn new_shared(
        connection: SharedConnection,
        streams: impl IntoIterator<
            Item = (
                usize,
                String,
                runnel_core::commit::SourceSyncMode,
                Vec<Vec<String>>,
                Option<String>,
            ),
        >,
    ) -> Result<Self, runnel_core::execution::ExecutionError> {
        connection
            .lock()
            .map_err(|_| runnel_core::execution::ExecutionError::Sink)?
            .execute_batch(
                "DROP TABLE IF EXISTS temp.main.runnel_stage; CREATE TEMP TABLE runnel_stage (stream_index INTEGER NOT NULL, row_ordinal BIGINT NOT NULL, data VARCHAR NOT NULL, raw_id VARCHAR NOT NULL);",
            )
            .map_err(|_| runnel_core::execution::ExecutionError::Sink)?;
        let mut stream_names = BTreeMap::new();
        let mut source_modes = BTreeMap::new();
        let mut primary_keys = BTreeMap::new();
        let mut cursor_fields = BTreeMap::new();
        let mut next_ordinals = BTreeMap::new();
        for (index, name, mode, keys, cursor) in streams {
            if stream_names.insert(index, name).is_some() {
                return Err(runnel_core::execution::ExecutionError::Configuration);
            }
            source_modes.insert(index, mode);
            primary_keys.insert(index, keys);
            cursor_fields.insert(index, cursor);
            next_ordinals.insert(index, 0);
        }
        // Unit tests feed pages straight to a sink, with no run to reserve a context: each stream
        // gets a fixed one, and the integration tests go through the run, which sets the real ones.
        #[cfg(test)]
        let contexts = stream_names
            .values()
            .map(|name| {
                (
                    name.clone(),
                    RecordContext {
                        stream_key: name.clone(),
                        ..runnel_core::output_contract::conformance::context()
                    },
                )
            })
            .collect();
        #[cfg(not(test))]
        let contexts = BTreeMap::new();
        Ok(Self {
            connection,
            stream_names,
            source_modes,
            primary_keys,
            cursor_fields,
            next_ordinals,
            records: 0,
            require_primary_keys: false,
            required_cursors: BTreeMap::new(),
            checkpoint_commit: None,
            repair_commit: None,
            checkpointed: BTreeMap::new(),
            windows_remaining: false,
            partition_states_evicted: 0,
            source_schema_observations: BTreeMap::new(),
            evolutions: BTreeMap::new(),
            contexts,
            repair_fault: SharedRepairFault::default(),
        })
    }

    /// Load the verified durable staging of `run_id`, if any, in place of an
    /// extraction. Staging that fails verification is discarded and `None` is
    /// returned, so the caller extracts again.
    pub fn resume_staging(
        &mut self,
        run_id: &str,
        destination_identity: &str,
    ) -> Result<Option<crate::StagingManifest>, String> {
        let Some(manifest) =
            crate::staging::restore(&self.connection, run_id, destination_identity)?
        else {
            return Ok(None);
        };
        let connection = self
            .connection
            .lock()
            .map_err(|_| "database_lock_failed".to_owned())?;
        let mut statement = connection
            .prepare("SELECT stream_index, COUNT(*) FROM runnel_stage GROUP BY stream_index")
            .map_err(|_| "database_read_failed".to_owned())?;
        let counts = statement
            .query_map([], |row| Ok((row.get::<_, i32>(0)?, row.get::<_, i64>(1)?)))
            .map_err(|_| "database_read_failed".to_owned())?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| "database_read_failed".to_owned())?;
        for (index, count) in counts {
            let index = usize::try_from(index).map_err(|_| "staging_invalid".to_owned())?;
            let count = u64::try_from(count).map_err(|_| "staging_invalid".to_owned())?;
            let ordinal = self
                .next_ordinals
                .get_mut(&index)
                .ok_or("staging_invalid")?;
            *ordinal = count;
            self.records = self.records.saturating_add(count);
        }
        if manifest
            .source_schema_observations
            .keys()
            .any(|index| !self.stream_names.contains_key(index))
        {
            return Err("staging_invalid".to_owned());
        }
        self.source_schema_observations = manifest.source_schema_observations.clone();
        self.windows_remaining = manifest.windows_remaining;
        self.partition_states_evicted = manifest.partition_states_evicted;
        Ok(Some(manifest))
    }

    /// The continuation proofs of the views this run's checkpoints move, per stream key.
    pub fn with_evolutions(
        mut self,
        evolutions: BTreeMap<String, runnel_core::commit::EvolutionProof>,
    ) -> Self {
        self.evolutions = evolutions;
        self
    }

    /// Commit a checkpoint at the end of each completed interval: the rows, the
    /// cursor and the commit pointer move in one DuckDB transaction.
    pub fn with_checkpoint_commits(mut self, config: DestinationConfig, pipeline_id: &str) -> Self {
        self.checkpoint_commit = Some((config, pipeline_id.to_owned()));
        self
    }

    /// Commit each window of a repair in one DuckDB transaction: the rows, as the repair's
    /// deduplication says, and the repair's progress in the commit pointer.
    pub(crate) fn with_repair_fault(mut self, fault: SharedRepairFault) -> Self {
        self.repair_fault = fault;
        self
    }

    /// The fault the commit that is about to run takes: the one a test set, once its turn comes.
    fn repair_commit_fault(&self) -> Option<RepairCommitFault> {
        let mut plan = self
            .repair_fault
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match plan.as_mut() {
            Some((0, fault)) => {
                let fault = *fault;
                *plan = None;
                Some(fault)
            }
            Some((skip, _)) => {
                *skip -= 1;
                None
            }
            None => None,
        }
    }

    pub fn with_repair_commits(mut self, config: DestinationConfig, pipeline_id: &str) -> Self {
        self.repair_commit = Some(RepairCommit {
            config,
            pipeline_id: pipeline_id.to_owned(),
        });
        self
    }

    fn commit_checkpoint(
        &mut self,
        index: usize,
        checkpoint: &runnel_core::commit::CursorCheckpoint,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<u64>, String> {
        // Without the generation the lease holder last saw there is no fence.
        let expected_generation = expected_generation.ok_or("checkpoint_unsupported")?;
        let (config, pipeline_id) = self
            .checkpoint_commit
            .clone()
            .ok_or("checkpoint_unsupported")?;
        let stream = self
            .stream_names
            .get(&index)
            .cloned()
            .ok_or("checkpoint_unsupported")?;
        let source_mode = self.source_modes[&index];
        let write_mode = config
            .mode_for_source(source_mode)
            .map_err(|_| "write_mode_unsupported".to_owned())?;
        if source_mode != SourceSyncMode::Incremental
            || !matches!(write_mode, WriteMode::Append | WriteMode::AppendDeduped)
        {
            return Err("checkpoint_unsupported".to_owned());
        }
        let connection = self
            .connection
            .lock()
            .map_err(|_| "database_lock_failed".to_owned())?;
        let staged: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM runnel_stage WHERE stream_index = ?",
                duckdb::params![index as i64],
                |row| row.get(0),
            )
            .map_err(|_| "database_read_failed".to_owned())?;
        // With nothing staged the checkpoint still moves the cursor: a window whose request
        // carried its end bound and returned no record is read up to that end.
        let transaction = connection
            .unchecked_transaction()
            .map_err(|_| "database_transaction_failed".to_owned())?;
        let durable =
            durable_schema(&transaction).map_err(|_| "database_schema_failed".to_owned())?;
        let output_table = format!(
            "{durable}.{}",
            quote_identifier(&config.table_name(&stream))
        );
        ensure_output_table(
            &transaction,
            &durable,
            &output_table,
            &config.table_name(&stream),
            &config,
            &stream,
            self.evolutions
                .get(&stream)
                .map_or(&[][..], |proof| proof.changes()),
        )?;
        let context = self
            .contexts
            .get(&stream)
            .cloned()
            .ok_or("record_context_missing")?;
        apply_stage(
            &transaction,
            &config,
            &durable,
            &output_table,
            &stream,
            index,
            write_mode,
            &self.primary_keys,
            &self.cursor_fields,
            &context,
        )?;
        transaction
            .execute(
                "DELETE FROM runnel_stage WHERE stream_index = ?",
                duckdb::params![index as i64],
            )
            .map_err(|_| "database_write_failed".to_owned())?;
        let state_table = ensure_state_table(&transaction, &durable, &config)?;
        write_cursor_state(
            &transaction,
            &state_table,
            &pipeline_id,
            &stream,
            checkpoint,
        )?;

        // The pointer is a row of the same database, so it advances in the same
        // transaction: a crash leaves the rows, the cursor and the pointer all
        // before or all after this checkpoint.
        let objects = format!("{durable}.runnel_control_objects");
        let pointer_path = runnel_core::commit::pointer_path(&pipeline_id);
        let (generation, bytes): (i64, Vec<u8>) = transaction
            .query_row(
                &format!("SELECT generation, bytes FROM {objects} WHERE path = ?"),
                duckdb::params![pointer_path],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(|_| "pointer_read_failed".to_owned())?;
        if !runnel_core::commit::pointer_bytes_ok(
            u64::try_from(generation).unwrap_or(0),
            bytes.len(),
        ) {
            return Err("pointer_invalid".to_owned());
        }
        // The pointer moves whenever another holder claims or renews the run, so
        // a holder that lost its lease still carries the old generation.
        if u64::try_from(generation).ok() != Some(expected_generation) {
            return Err("pointer_conflict".to_owned());
        }
        let mut pointer: runnel_core::commit::CommitPointer =
            serde_json::from_slice(&bytes).map_err(|_| "pointer_invalid".to_owned())?;
        if pointer
            .active_run
            .as_ref()
            .is_none_or(|active| active.lease_deadline <= now())
        {
            return Err("checkpoint_lease_expired".to_owned());
        }
        // Nothing staged and the cursor already there: nothing to commit (the transaction's
        // writes so far are dropped with it).
        if staged == 0
            && pointer
                .cursor_states
                .get(&stream)
                .is_some_and(|state| state.value == checkpoint.value)
        {
            return Ok(None);
        }
        runnel_core::commit::advance_external_checkpoint(
            &mut pointer,
            &ExternalCommittedOutput {
                stream: stream.clone(),
                identity: config
                    .output_identity()
                    .map_err(|_| "destination_identity_invalid".to_owned())?,
                target: ExternalTableRef {
                    project: "local".to_owned(),
                    dataset: config.table_prefix.clone(),
                    table: config.table_name(&stream),
                },
                mode: write_mode,
                source_mode,
                records: u64::try_from(staged).map_err(|_| "database_read_failed".to_owned())?,
                evolution: self.evolutions.get(&stream).cloned(),
            },
            checkpoint,
            now(),
        )
        .map_err(|_| "pointer_invalid".to_owned())?;
        let active = pointer.active_run.as_mut().ok_or("pointer_invalid")?;
        let (active_run_id, active_attempt_id) = (active.run_id.clone(), active.attempt_id.clone());
        if !active.source_schema_observations_are_valid() {
            return Err("pointer_invalid".to_owned());
        }
        if let Some(value) = self.source_schema_observations.get(&index) {
            if !value.is_valid()
                || !active
                    .manifest_inputs
                    .selected_stream_names
                    .contains(&stream)
            {
                return Err("source_schema_observation_invalid".to_owned());
            }
            active
                .source_schema_observations
                .insert(stream.clone(), *value);
        }
        let lease_deadline = active.lease_deadline;
        // The next unit begins where this one ended: its context is the pointer's, as written.
        let next_context = runnel_core::commit::record_context_in(
            &pointer,
            &pipeline_id,
            &active_run_id,
            &active_attempt_id,
            &stream,
        )
        .map_err(|_| "pointer_invalid".to_owned())?;
        let next_bytes = serde_json::to_vec(&pointer).map_err(|_| "pointer_invalid".to_owned())?;
        if next_bytes.len() > runnel_core::commit::MAX_POINTER_BYTES {
            return Err("pointer_invalid".to_owned());
        }
        let next_generation = generation + 1;
        let updated = transaction
            .execute(
                &format!("UPDATE {objects} SET generation = ?, bytes = ? WHERE path = ? AND generation = ?"),
                duckdb::params![next_generation, next_bytes, pointer_path, generation],
            )
            .map_err(|_| "pointer_write_failed".to_owned())?;
        if updated != 1 {
            return Err("pointer_conflict".to_owned());
        }
        if lease_deadline <= now() {
            return Err("checkpoint_lease_expired".to_owned());
        }
        transaction
            .commit()
            .map_err(|_| "database_commit_failed".to_owned())?;
        // The stage holds only rows after this checkpoint now, so extraction
        // positions restart; the committed rows keep the earlier ones.
        self.next_ordinals.insert(index, 0);
        if let Some(next) = next_context {
            self.contexts.insert(stream.clone(), next);
        }
        *self.checkpointed.entry(index).or_insert(0) +=
            u64::try_from(staged).map_err(|_| "database_read_failed".to_owned())?;
        Ok(Some(
            u64::try_from(next_generation).map_err(|_| "pointer_invalid".to_owned())?,
        ))
    }

    /// Reject records without a primary-key value, as deduplicated modes need.
    pub fn with_required_primary_keys(mut self, required: bool) -> Self {
        self.require_primary_keys = required;
        self
    }

    /// Enforce explicitly required typed cursors before staging. Optional cursor
    /// columns retain their existing nullable ranking behavior.
    pub fn with_required_cursors(mut self, schema: &Value) -> Self {
        let required = schema.get("required").and_then(Value::as_array);
        for (index, field) in &self.cursor_fields {
            if let Some(field) = field
                && required.is_some_and(|required| required.iter().any(|name| name == field))
                && let Some(kind) = runnel_core::dedup::declared_cursor(schema, field)
            {
                self.required_cursors.insert(
                    *index,
                    (
                        runnel_core::dedup::CursorColumn {
                            field: field.clone(),
                            kind,
                        },
                        runnel_core::dedup::cursor_allows_null(schema, field),
                    ),
                );
            }
        }
        self
    }
}

impl runnel_core::execution::RecordSink for DuckDbRecordSink {
    /// The contract columns come from the run's durable context, which the core reserves on the
    /// commit pointer before the source is read.
    fn wants_record_contexts(&self) -> bool {
        true
    }

    fn set_record_contexts(&mut self, contexts: BTreeMap<String, RecordContext>) {
        self.contexts = contexts;
    }

    fn source_schema_observations(
        &mut self,
        observations: &BTreeMap<usize, runnel_core::execution::SourceSchemaObservation>,
    ) {
        self.source_schema_observations = observations
            .iter()
            .filter(|(index, _)| self.stream_names.contains_key(index))
            .map(|(index, value)| (*index, *value))
            .collect();
    }

    fn wants_checkpoints(&self) -> bool {
        self.checkpoint_commit.is_some() || self.repair_commit.is_some()
    }

    fn repair_commits_in_destination(&self) -> bool {
        self.repair_commit.is_some()
    }

    fn commit_repair_window(
        &mut self,
        stream_index: usize,
        window: &runnel_core::execution::RepairWindowCommit<'_>,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<runnel_core::execution::RepairWindowCommitted, runnel_core::execution::ExecutionError>
    {
        self.commit_repair(stream_index, window, expected_generation, now)
            .map_err(|_| runnel_core::execution::ExecutionError::CheckpointCommit)
    }

    fn windows_remaining(&mut self, _stream_index: usize) {
        self.windows_remaining = true;
    }

    fn partition_states_evicted(&mut self, _stream_index: usize, count: usize) {
        self.partition_states_evicted = self.partition_states_evicted.saturating_add(count);
    }

    fn checkpoint(
        &mut self,
        stream_index: usize,
        checkpoint: &runnel_core::commit::CursorCheckpoint,
        expected_generation: Option<u64>,
    ) -> Result<Option<u64>, runnel_core::execution::ExecutionError> {
        self.checkpoint_with_clock(
            stream_index,
            checkpoint,
            expected_generation,
            &chrono::Utc::now,
        )
    }

    fn checkpoint_with_clock(
        &mut self,
        stream_index: usize,
        checkpoint: &runnel_core::commit::CursorCheckpoint,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<u64>, runnel_core::execution::ExecutionError> {
        self.commit_checkpoint(stream_index, checkpoint, expected_generation, now)
            .map_err(|_| runnel_core::execution::ExecutionError::Sink)
    }

    fn page(
        &mut self,
        stream_index: usize,
        records: &[Value],
    ) -> Result<(), runnel_core::execution::ExecutionError> {
        if !self.stream_names.contains_key(&stream_index) {
            return Err(runnel_core::execution::ExecutionError::Sink);
        }
        if self.require_primary_keys
            && let Some(paths) = self.primary_keys.get(&stream_index)
        {
            let first = self
                .next_ordinals
                .get(&stream_index)
                .and_then(|ordinal| usize::try_from(*ordinal).ok())
                .ok_or(runnel_core::execution::ExecutionError::Sink)?;
            for (offset, record) in records.iter().enumerate() {
                if let Some(path) = runnel_core::dedup::missing_primary_key_path(record, paths) {
                    return Err(runnel_core::execution::ExecutionError::Mapping(
                        runnel_core::dedup::primary_key_missing_error(
                            stream_index,
                            first.saturating_add(offset),
                            path,
                        ),
                    ));
                }
            }
        }
        if let Some((cursor, allows_null)) = self.required_cursors.get(&stream_index) {
            let first = self
                .next_ordinals
                .get(&stream_index)
                .and_then(|ordinal| usize::try_from(*ordinal).ok())
                .ok_or(runnel_core::execution::ExecutionError::Sink)?;
            for (offset, record) in records.iter().enumerate() {
                let value = record.get(&cursor.field);
                let valid = value.is_some()
                    && match runnel_core::dedup::cursor_value(cursor.kind, value) {
                        Ok(Some(_)) => true,
                        Ok(None) => *allows_null,
                        Err(_) => false,
                    };
                if !valid {
                    return Err(runnel_core::execution::ExecutionError::Mapping(
                        runnel_core::dedup::required_cursor_error(
                            stream_index,
                            first.saturating_add(offset),
                            &cursor.field,
                        ),
                    ));
                }
            }
        }
        let connection = self
            .connection
            .lock()
            .map_err(|_| runnel_core::execution::ExecutionError::Sink)?;
        let transaction = connection
            .unchecked_transaction()
            .map_err(|_| runnel_core::execution::ExecutionError::Sink)?;
        let mut next_ordinal = *self
            .next_ordinals
            .get(&stream_index)
            .ok_or(runnel_core::execution::ExecutionError::Sink)?;
        let stream = &self.stream_names[&stream_index];
        let context = self
            .contexts
            .get(stream)
            .ok_or(runnel_core::execution::ExecutionError::Sink)?;
        {
            let mut insert = transaction
                .prepare("INSERT INTO runnel_stage VALUES (?, ?, ?, ?)")
                .map_err(|_| runnel_core::execution::ExecutionError::Sink)?;
            for record in records {
                let canonical = canonical_json(record)
                    .map_err(|_| runnel_core::execution::ExecutionError::Sink)?;
                let row_ordinal = i64::try_from(next_ordinal)
                    .map_err(|_| runnel_core::execution::ExecutionError::Sink)?;
                // The position is absolute: the rows earlier units of the run published count.
                let record_index = next_ordinal
                    .checked_add(context.record_offset)
                    .and_then(|position| usize::try_from(position).ok())
                    .ok_or(runnel_core::execution::ExecutionError::Sink)?;
                let control = ControlValues::derive(&RowInput {
                    context: Some(context),
                    stream_index,
                    record_index,
                    canonical: &canonical,
                    content_identity: false,
                    extracted_at: context.extracted_at,
                    changes: &[],
                })
                .map_err(|_| runnel_core::execution::ExecutionError::Sink)?;
                insert
                    .execute(duckdb::params![
                        stream_index as i64,
                        row_ordinal,
                        control.payload,
                        control.raw_id.to_string()
                    ])
                    .map_err(|_| runnel_core::execution::ExecutionError::Sink)?;
                next_ordinal = next_ordinal
                    .checked_add(1)
                    .ok_or(runnel_core::execution::ExecutionError::Sink)?;
            }
        }
        transaction
            .commit()
            .map_err(|_| runnel_core::execution::ExecutionError::Sink)?;
        self.next_ordinals.insert(stream_index, next_ordinal);
        self.records = self.records.saturating_add(records.len() as u64);
        Ok(())
    }
}

impl runnel_core::execution::DestinationRecordSink for DuckDbRecordSink {
    type Input = StagedRun;

    fn finish_selected(
        self,
        _cursor_checkpoints: &BTreeMap<usize, runnel_core::commit::CursorCheckpoint>,
    ) -> Result<Self::Input, runnel_core::execution::ExecutionError> {
        Ok(StagedRun {
            memory_estimate: None,
            connection: self.connection,
            stream_names: self.stream_names,
            source_modes: self.source_modes,
            primary_keys: self.primary_keys,
            cursor_fields: self.cursor_fields,
            records: self.records,
            checkpointed: self.checkpointed,
            windows_remaining: self.windows_remaining,
            partition_states_evicted: self.partition_states_evicted,
            source_schema_observations: self.source_schema_observations,
            contexts: self.contexts,
            evolutions: self.evolutions,
        })
    }
}

impl StagedRun {
    /// The continuation proofs of the views this run's checkpoints move, per stream key: the
    /// publication retypes the columns of a widening the policy approved.
    pub(crate) fn with_evolutions(
        mut self,
        evolutions: BTreeMap<String, runnel_core::commit::EvolutionProof>,
    ) -> Self {
        self.evolutions = evolutions;
        self
    }

    /// Carry the source execution's observations into the atomic terminal receipt.
    pub(crate) fn with_memory_estimate(
        mut self,
        memory: runnel_core::execution::MemoryMetrics,
    ) -> Self {
        self.memory_estimate = Some(memory);
        self
    }

    pub fn record_count(&self) -> u64 {
        self.records
    }

    /// Keep the completed extraction durably under `run_id`, so a publication
    /// that fails can be retried without extracting again.
    pub fn persist_staging(
        &self,
        run_id: &str,
        destination_identity: &str,
        cursor_boundaries: &BTreeMap<String, String>,
        cursor_checkpoints: &BTreeMap<usize, runnel_core::commit::CursorCheckpoint>,
    ) -> Result<(), String> {
        crate::staging::persist(
            &self.connection,
            run_id,
            destination_identity,
            cursor_boundaries,
            cursor_checkpoints,
            crate::staging::StagingProgress {
                windows_remaining: self.windows_remaining,
                partition_states_evicted: self.partition_states_evicted,
                source_schema_observations: &self.source_schema_observations,
            },
        )
    }

    /// Drop the durable staging of every run but `run_id`. Called once this run
    /// holds the lease, so a run that fails to claim cannot delete the staging
    /// of the run that holds it.
    pub fn discard_other_staging(&self, run_id: &str) -> Result<(), String> {
        crate::staging::discard_except(&self.connection, run_id)
    }

    /// Drop the durable staging of `run_id`.
    pub fn discard_staging(&self, run_id: &str) -> Result<(), String> {
        crate::staging::discard(&self.connection, run_id)
    }

    /// Whether a stream's table holds rows in the layout of an earlier release. Such a table is
    /// refused, never altered: the run reports the identity mismatch and the table is reset.
    pub(crate) fn has_outdated_table(&self, config: &DestinationConfig) -> Result<bool, String> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| "database_lock_failed".to_owned())?;
        for stream in self.stream_names.values() {
            if crate::apply::has_legacy_layout(&connection, &config.table_name(stream))? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn streams(&self) -> &BTreeMap<usize, String> {
        &self.stream_names
    }

    /// Read one staged stream for a publisher that applies the rows inside its
    /// final transaction. The result is bounded by the source execution's
    /// record/byte limits; publishers should still prefer SQL `INSERT ...`
    /// directly from the temporary table to avoid buffering it again.
    #[cfg(test)]
    pub fn with_staged_connection<T>(
        &self,
        inspect: impl FnOnce(&Connection) -> T,
    ) -> Result<T, String> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| "database_lock_failed".to_owned())?;
        Ok(inspect(&connection))
    }

    /// Atomically publish staged JSON records, cursor checkpoints, and the
    /// immutable terminal record in one DuckDB transaction. The caller then
    /// makes that record reachable through the shared commit pointer. A stable
    /// run identity makes retries return the durable receipt without applying
    /// append effects twice.
    #[allow(clippy::too_many_arguments)]
    pub fn publish(
        self,
        config: &DestinationConfig,
        pipeline_id: &str,
        active: &ActiveRun,
        cursor_checkpoints: &BTreeMap<usize, runnel_core::commit::CursorCheckpoint>,
        limits: &runnel_core::execution::Limits,
        cancellation: &dyn runnel_core::execution::CancellationPort,
        clock: &dyn runnel_core::execution::Clock,
        publication_started_elapsed: std::time::Duration,
        publication_timeout: std::time::Duration,
    ) -> Result<DuckDbPublishReceipt, String> {
        if !valid_segment(&active.run_id)
            || !valid_segment(&active.attempt_id)
            || !valid_segment(pipeline_id)
            || clock.now() < active.created_at.ok_or("run_identity_invalid")?
            || active.manifest_inputs.destination_type != DESTINATION_TYPE
            || !manifest_inputs_complete(&active.manifest_inputs)
        {
            return Err("run_identity_invalid".to_owned());
        }
        if self
            .source_schema_observations
            .values()
            .any(|value| !value.is_valid())
        {
            return Err("source_schema_observation_invalid".to_owned());
        }
        if cursor_checkpoints.iter().any(|(index, checkpoint)| {
            self.source_modes.get(index) != Some(&checkpoint.sync_mode)
                || checkpoint.sync_mode != SourceSyncMode::Incremental
        }) {
            return Err("cursor_state_invalid".to_owned());
        }
        // Stream names are flattened into table names, so two streams, or one
        // stream and the adapter's own control and state tables, can map to
        // the same table. DuckDB identifiers are case-insensitive.
        let mut reserved = vec![
            "runnel_control_objects".to_owned(),
            format!("{}__runnel_state", config.table_prefix).to_lowercase(),
        ];
        reserved.extend(crate::staging::RESERVED_TABLES.map(str::to_owned));
        let mut tables = std::collections::BTreeSet::new();
        for stream in self.stream_names.values() {
            let table = config.table_name(stream).to_lowercase();
            if reserved.contains(&table) || !tables.insert(table) {
                return Err("table_name_conflict".to_owned());
            }
        }
        let mut connection = self
            .connection
            .lock()
            .map_err(|_| "database_lock_failed".to_owned())?;
        let transaction = connection
            .transaction()
            .map_err(|_| "database_transaction_failed".to_owned())?;
        let durable =
            durable_schema(&transaction).map_err(|_| "database_schema_failed".to_owned())?;
        let objects = format!("{durable}.runnel_control_objects");
        let destination_identity = config.commit_identity()?;
        let terminal_path = format!(
            "{DUCKDB_COMMIT_PREFIX}/{}/{}/{}.json",
            pipeline_id, active.run_id, active.attempt_id
        );
        transaction
            .execute_batch(&create_control_objects_sql(&durable))
            .map_err(|_| "database_schema_failed".to_owned())?;
        match transaction.query_row(
            &format!("SELECT generation, bytes FROM {objects} WHERE path = ?"),
            duckdb::params![terminal_path],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?)),
        ) {
            Ok((generation, bytes)) => {
                let generation =
                    u64::try_from(generation).map_err(|_| "run_receipt_invalid".to_owned())?;
                let reference = object_ref(&terminal_path, generation, &bytes)
                    .map_err(|_| "run_receipt_invalid".to_owned())?;
                let record: DuckDbCommitRecord =
                    serde_json::from_slice(&bytes).map_err(|_| "run_receipt_invalid".to_owned())?;
                validate_commit_record(&record, &reference, pipeline_id, &active.run_id)
                    .map_err(|_| "run_receipt_invalid".to_owned())?;
                if record.destination_identity != destination_identity
                    || record.attempt_id != active.attempt_id
                    || record.manifest_inputs != active.manifest_inputs
                    || record.cursor_boundaries != active.cursor_boundaries
                    || record.resolved_secret_versions != active.resolved_secret_versions
                {
                    return Err("run_identity_conflict".to_owned());
                }
                transaction
                    .rollback()
                    .map_err(|_| "database_transaction_failed".to_owned())?;
                return Ok(DuckDbPublishReceipt {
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
                });
            }
            Err(Error::QueryReturnedNoRows) => {}
            Err(_) => return Err("database_read_failed".to_owned()),
        }
        let state_table = ensure_state_table(&transaction, &durable, config)?;

        let mut outputs = Vec::with_capacity(self.stream_names.len());
        let mut external_outputs = Vec::with_capacity(self.stream_names.len());
        let mut deduplicated_rows = 0_u64;
        let mut deduplicated_bytes = 0_u64;
        for (index, stream) in &self.stream_names {
            let source_mode = self.source_modes[index];
            let write_mode = config
                .mode_for_source(source_mode)
                .map_err(|_| "write_mode_unsupported".to_owned())?;
            let output_table =
                format!("{durable}.{}", quote_identifier(&config.table_name(stream)));
            ensure_output_table(
                &transaction,
                &durable,
                &output_table,
                &config.table_name(stream),
                config,
                stream,
                self.evolutions
                    .get(stream)
                    .map_or(&[][..], |proof| proof.changes()),
            )?;
            let source_records: i64 = transaction
                .query_row(
                    "SELECT COUNT(*) FROM runnel_stage WHERE stream_index = ?",
                    duckdb::params![*index as i64],
                    |row| row.get(0),
                )
                .map_err(|_| "database_read_failed".to_owned())?;
            if config.reject_empty_overwrite.unwrap_or(true)
                && source_records == 0
                && self.checkpointed.get(index).copied().unwrap_or(0) == 0
                && matches!(
                    write_mode,
                    WriteMode::Overwrite | WriteMode::OverwriteDeduped
                )
            {
                return Err("empty_overwrite_rejected".to_owned());
            }
            apply_stage(
                &transaction,
                config,
                &durable,
                &output_table,
                stream,
                *index,
                write_mode,
                &self.primary_keys,
                &self.cursor_fields,
                self.contexts.get(stream).ok_or("record_context_missing")?,
            )?;
            let published_records = if matches!(
                write_mode,
                WriteMode::AppendDeduped | WriteMode::OverwriteDeduped
            ) {
                transaction
                    .query_row(&format!("SELECT COUNT(*) FROM {output_table}"), [], |row| {
                        row.get::<_, i64>(0)
                    })
                    .map_err(|_| "database_read_failed".to_owned())?
            } else {
                source_records.saturating_add(
                    i64::try_from(self.checkpointed.get(index).copied().unwrap_or(0))
                        .map_err(|_| "database_read_failed".to_owned())?,
                )
            };
            let published = PublishedStream {
                stream: stream.clone(),
                table: config.table_name(stream),
                records: published_records.max(0) as u64,
            };
            if matches!(
                write_mode,
                WriteMode::AppendDeduped | WriteMode::OverwriteDeduped
            ) {
                deduplicated_rows = deduplicated_rows
                    .checked_add(published.records)
                    .ok_or("deduplication_limit_exceeded")?;
                let stream_bytes: i64 = transaction
                    .query_row(
                        &format!("SELECT COALESCE(SUM(strlen(CAST({} AS VARCHAR))), 0) FROM {output_table}", payload_name()),
                        [],
                        |row| row.get(0),
                    )
                    .map_err(|_| "database_read_failed".to_owned())?;
                deduplicated_bytes = deduplicated_bytes
                    .checked_add(u64::try_from(stream_bytes).map_err(|_| "database_read_failed")?)
                    .ok_or("deduplication_limit_exceeded")?;
                if deduplicated_rows > limits.records as u64
                    || deduplicated_bytes > limits.total_bytes as u64
                {
                    return Err("deduplication_limit_exceeded".to_owned());
                }
            }
            external_outputs.push(ExternalCommittedOutput {
                stream: stream.clone(),
                identity: config
                    .output_identity()
                    .map_err(|_| "destination_identity_invalid".to_owned())?,
                target: ExternalTableRef {
                    project: "local".to_owned(),
                    dataset: config.table_prefix.clone(),
                    table: published.table.clone(),
                },
                mode: write_mode,
                source_mode,
                records: published.records,
                evolution: None,
            });
            outputs.push(published);

            if let Some(checkpoint) = cursor_checkpoints.get(index) {
                write_cursor_state(&transaction, &state_table, pipeline_id, stream, checkpoint)?;
            } else if source_mode == SourceSyncMode::FullRefresh
                && matches!(
                    write_mode,
                    WriteMode::Overwrite | WriteMode::OverwriteDeduped
                )
            {
                transaction
                    .execute(
                        &format!(
                            "DELETE FROM {state_table} WHERE pipeline_id = ? AND stream_name = ?"
                        ),
                        duckdb::params![pipeline_id, stream],
                    )
                    .map_err(|_| "cursor_state_clear_failed".to_owned())?;
            }
        }
        let mut cursor_states = BTreeMap::new();
        for (index, checkpoint) in cursor_checkpoints {
            let stream = self.stream_names.get(index).ok_or("cursor_state_invalid")?;
            cursor_states.insert(stream.clone(), checkpoint.clone());
        }
        let total_records = outputs
            .iter()
            .try_fold(0_u64, |total, output| total.checked_add(output.records))
            .ok_or("run_receipt_invalid")?;
        let finished_at = clock.now();
        if cancellation.is_cancelled() {
            return Err("cancelled".to_owned());
        }
        if clock.elapsed().saturating_sub(publication_started_elapsed) >= publication_timeout
            || active.lease_deadline <= finished_at
        {
            return Err("lease_expired".to_owned());
        }
        let record = DuckDbCommitRecord {
            memory_estimate: self.memory_estimate,
            source_schema_observations: self
                .source_schema_observations
                .iter()
                .filter_map(|(index, value)| {
                    self.stream_names
                        .get(index)
                        .map(|key| (key.clone(), *value))
                })
                .collect(),
            schema_version: POINTER_SCHEMA_VERSION,
            pipeline_id: pipeline_id.to_owned(),
            run_id: active.run_id.clone(),
            attempt_id: active.attempt_id.clone(),
            destination_identity,
            created_at: active.created_at.ok_or("run_identity_invalid")?,
            finished_at,
            manifest_inputs: active.manifest_inputs.clone(),
            cursor_boundaries: active.cursor_boundaries.clone(),
            resolved_secret_versions: active.resolved_secret_versions.clone(),
            outputs: external_outputs,
            cursor_states,
            total_records,
            windows_remaining: self.windows_remaining,
            partition_states_evicted: self.partition_states_evicted,
        };
        let record_bytes =
            serde_json::to_vec(&record).map_err(|_| "run_receipt_invalid".to_owned())?;
        let terminal_record = object_ref(&terminal_path, 1, &record_bytes)
            .map_err(|_| "run_receipt_invalid".to_owned())?;
        validate_commit_record(&record, &terminal_record, pipeline_id, &active.run_id)
            .map_err(|_| "run_receipt_invalid".to_owned())?;
        // The run is committing, so its durable staging is no longer needed.
        crate::staging::ensure_in(&transaction, &durable)?;
        crate::staging::delete_in(&transaction, &durable, &active.run_id)?;
        transaction
            .execute(
                &format!("INSERT INTO {objects} (path, generation, bytes) VALUES (?, 1, ?)"),
                duckdb::params![terminal_path, record_bytes],
            )
            .map_err(|_| "run_identity_write_failed".to_owned())?;
        if cancellation.is_cancelled() {
            return Err("cancelled".to_owned());
        }
        if clock.elapsed().saturating_sub(publication_started_elapsed) >= publication_timeout
            || active.lease_deadline <= clock.now()
        {
            return Err("lease_expired".to_owned());
        }
        transaction
            .commit()
            .map_err(|_| "database_commit_failed".to_owned())?;
        Ok(DuckDbPublishReceipt {
            outputs,
            terminal_record,
            record,
        })
    }
}
