//! The staging side of a run: every page of records is loaded into a staging table of its stream,
//! and nothing reaches a stream table before the publication batch.
//!
//! A row travels as one `VALUES` tuple that [`crate::columns::encode_row`] builds. The service
//! reads the staged rows back against a count and a digest before the publication is sent.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use runnel_core::commit::{CommitError, WriteMode};
use runnel_core::digest::sha256_hex;
use runnel_core::execution::{
    DestinationRecordSink, ExecutionError, ExecutionPlan, RecordSink, SelectedStreamDescriptor,
};
use runnel_core::output_contract::{
    Cell, ControlValues, PAYLOAD_COLUMN, RAW_ID_COLUMN, RowInput, canonical_json,
};
use runnel_core::sources::failure::note_code;
use serde_json::Value;

use crate::columns::{Column, column_list, encode_row};
use crate::control::RedshiftDestinationConfig;
use crate::planner::quote_ident;
use crate::publish::staging_inserts;
use crate::store::{
    COMPONENT, Control, IO, Inspected, MAX_BATCH_STATEMENTS, MAX_STATEMENT_BYTES, Move, Result,
    STORAGE, Settled, Shared, create_stage_sql, outcome_unknown, publication_with,
};

/// The first 32 bits of the SHA-256 of the digests of a row's payload and raw id, as the
/// verification query computes them in the warehouse.
///
/// The two values are hashed apart and their digests are hashed together. Concatenating the
/// payload and the raw id before hashing would build a text longer than the `VARCHAR(65535)` the
/// service allows for a payload that is already close to the limit.
fn row_digest(payload: &str, raw_id: &str) -> u64 {
    let hex = sha256_hex(format!("{}{}", sha256_hex(payload), sha256_hex(raw_id)));
    u64::from_str_radix(&hex[..8], 16).unwrap_or_default()
}

/// What the comment of a stream table says: the pipeline and the stream that own it. A table
/// without exactly this comment was not made by this pipeline for this stream, and is never
/// written.
pub(crate) fn marker(pipeline: &str, stream_key: &str) -> String {
    format!(
        "runnel-redshift-v1-{}",
        sha256_hex(format!("{pipeline}:{stream_key}"))
    )
}

pub(crate) struct Stream {
    pub descriptor: SelectedStreamDescriptor,
    /// The unqualified table readers query.
    pub target: String,
    /// The unqualified staging table of this attempt.
    pub stage: String,
    pub mode: WriteMode,
    /// What the comment of the target table must say.
    pub marker: String,
    pub rows: u64,
    /// The sum of [`row_digest`] over the staged rows.
    pub digest: u128,
    /// The declared columns whose values the mapping encoded as JSON text.
    encoded: BTreeSet<String>,
}

pub(crate) struct Sink {
    pub db: Shared,
    pub columns: Vec<Column>,
    contexts: BTreeMap<String, runnel_core::mapping::RecordContext>,
    pub streams: BTreeMap<usize, Stream>,
    pub windows_remaining: bool,
    pub partition_states_evicted: usize,
    pub source_schema_observations:
        BTreeMap<usize, runnel_core::execution::SourceSchemaObservation>,
    /// Set for a repair run: each window commits its rows and the repair's progress in one
    /// batch. The staging tables then carry the position of each row in the extraction.
    repair: Option<RepairCommit>,
    /// `commit_granularity: window`: the run reads datetime windows on demand and publishes
    /// those it read with the run, one transaction (no publication per window).
    window_checkpoints: bool,
    tables_prepared: bool,
}

/// What a repair run's sink needs to commit a window.
struct RepairCommit {
    pipeline_id: String,
    identity: runnel_core::mapping::OutputIdentity,
    database: String,
    schema: String,
}

impl Sink {
    /// `commit_granularity: window`: the run reads datetime windows on demand, as many as its
    /// limits hold, and the run's commit publishes them with the cursor at the end of the last.
    pub fn with_window_checkpoints(mut self, enabled: bool) -> Self {
        self.window_checkpoints = enabled;
        self
    }

    /// Make the staging table of every stream, empty. The name is the attempt's own, so replacing
    /// a table of that name removes only what this attempt staged before. A table that exists
    /// with other columns than the run writes is refused here, before the source is read.
    pub fn new(
        db: Shared,
        config: &RedshiftDestinationConfig,
        plan: &ExecutionPlan,
        tables: Vec<(String, String)>,
        pipeline_id: &str,
        repair: Option<runnel_core::mapping::OutputIdentity>,
    ) -> Result<Self> {
        let columns = crate::columns::project_columns(&config.record_schema)
            .map_err(|_| CommitError::InvalidPreparedOutput)?;
        let declared = columns
            .len()
            .saturating_sub(1 + runnel_core::output_contract::CONTROL_COLUMNS.len());
        let streams: BTreeMap<usize, Stream> = plan
            .selected_stream_descriptors()
            .into_iter()
            .zip(tables)
            .map(|(descriptor, (target, stage))| {
                let index = descriptor.source_index;
                let encoded = columns[..declared]
                    .iter()
                    .filter(|column| {
                        plan.mapper_of(index)
                            .is_some_and(|mapper| mapper.json_encoded(&column.name))
                    })
                    .map(|column| column.name.clone())
                    .collect();
                let mode = config.mode;
                let marker = marker(pipeline_id, &descriptor.stream_key);
                (
                    index,
                    Stream {
                        descriptor,
                        target,
                        stage,
                        mode,
                        marker,
                        rows: 0,
                        digest: 0,
                        encoded,
                    },
                )
            })
            .collect();
        // One publication batch holds every stream: a run of more streams than it can hold is
        // refused before anything is read, because it could not be published in one transaction.
        if crate::store::publication_size(streams.values().map(|s| s.mode == WriteMode::Overwrite))
            > MAX_BATCH_STATEMENTS
        {
            note_code(
                COMPONENT,
                "batch_too_large",
                "RNL-REDSHIFT-DESTINATION-BATCH-TOO-LARGE",
            );
            return Err(CommitError::InvalidPreparedOutput);
        }
        {
            let mut session = db.lock().map_err(|_| STORAGE)?;
            for stream in streams.values() {
                let found = session.inspect(&stream.target, IO)?;
                if !found.is_absent() && !fits(&found, &columns, &stream.marker) {
                    return Err(layout_mismatch());
                }
            }
            for stream in streams.values() {
                let stage = session.qualified(&stream.stage);
                session.run(&format!("DROP TABLE IF EXISTS {stage}"), IO)?;
                if repair.is_some() {
                    session.run(&crate::repair::create_stage_sql(&stage, &columns), IO)?;
                } else {
                    session.run(&create_stage_sql(&stage, &columns), IO)?;
                }
            }
        }
        Ok(Self {
            db,
            columns,
            contexts: BTreeMap::new(),
            streams,
            windows_remaining: false,
            partition_states_evicted: 0,
            source_schema_observations: BTreeMap::new(),
            repair: repair.map(|identity| RepairCommit {
                pipeline_id: pipeline_id.to_owned(),
                identity,
                database: config.database.clone(),
                schema: config.target_schema.clone(),
            }),
            window_checkpoints: false,
            tables_prepared: false,
        })
    }

    /// Commit the rows staged for one stream as one window of a repair: in one batch, which the
    /// service runs as one transaction, the pointer moves by the window's progress, the rows of the
    /// window replace or join the table's as the repair's deduplication says, and the staging table
    /// is emptied. The live cursor is never written. The batch is guarded by the pointer row exactly
    /// as a publication is, so a holder whose lease was taken over changes nothing.
    fn commit_repair(
        &mut self,
        index: usize,
        window: &runnel_core::execution::RepairWindowCommit<'_>,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> std::result::Result<runnel_core::execution::RepairWindowCommitted, &'static str> {
        use runnel_core::commit::{CommitControlPort, RepairDedup};
        let expected_generation = expected_generation.ok_or("checkpoint_unsupported")?;
        let repair = self.repair.as_ref().ok_or("checkpoint_unsupported")?;
        let (pipeline_id, identity, database, schema) = (
            repair.pipeline_id.clone(),
            repair.identity.clone(),
            repair.database.clone(),
            repair.schema.clone(),
        );
        let state = self.streams.get(&index).ok_or("checkpoint_unsupported")?;
        if state.mode != WriteMode::Append {
            return Err("checkpoint_unsupported");
        }
        let staged = state.rows;
        let stream_key = state.descriptor.stream_key.clone();
        let source_mode = state.descriptor.source_mode;
        let cursor = state.descriptor.cursor_field.clone();
        let keys = if window.dedup == RepairDedup::None {
            Vec::new()
        } else {
            crate::repair::key_columns(&self.columns, &state.descriptor.primary_key_paths)
                .ok_or("primary_key_schema_mismatch")?
        };
        let (table_name, stage_name) = (state.target.clone(), state.stage.clone());
        if !self.contexts.contains_key(&stream_key) {
            return Err("record_context_missing");
        }
        // The stream table exists, carries this stream's mark and has the columns this run writes.
        // That is DDL, so it runs before the window's batch and removes no data.
        if !self.tables_prepared {
            self.prepare_tables(IO).map_err(|_| "tables_unavailable")?;
            self.tables_prepared = true;
        }
        let (target, stage) = {
            let session = self.db.lock().map_err(|_| "database_lock_failed")?;
            (
                session.qualified(&table_name),
                session.qualified(&stage_name),
            )
        };
        let mut control = Control::open_existing(self.db.clone())
            .map_err(|_| "pointer_read_failed")?
            .ok_or("pointer_missing")?;
        let pointer_path = runnel_core::commit::pointer_path(&pipeline_id);
        let object = control
            .read(&pointer_path, IO)
            .map_err(|_| "pointer_read_failed")?
            .ok_or("pointer_missing")?;
        let mut counts = window.counts;
        counts.rows_written = 0;
        let inserted = if staged == 0 {
            0
        } else if window.dedup == RepairDedup::None {
            staged
        } else {
            let sql = crate::repair::count_inserted_sql(
                &target,
                &stage,
                &self.columns,
                &keys,
                window.dedup,
            );
            let rows = self
                .db
                .lock()
                .map_err(|_| "database_lock_failed")?
                .query(&sql, &[], IO)
                .map_err(|_| "database_read_failed")?;
            rows.first()
                .and_then(|row| row.first())
                .and_then(|cell| cell.as_deref())
                .and_then(|text| text.parse::<u64>().ok())
                .ok_or("database_read_failed")?
        };
        counts.rows_written = inserted;
        let kept_out = staged.saturating_sub(inserted);
        match window.dedup {
            RepairDedup::None => {}
            RepairDedup::SkipExisting => counts.rows_skipped_existing += kept_out,
            RepairDedup::WhenChanged => counts.rows_skipped_unchanged += kept_out,
        }
        let output = runnel_core::commit::ExternalCommittedOutput {
            stream: stream_key.clone(),
            identity,
            target: runnel_core::commit::ExternalTableRef {
                project: database,
                dataset: schema,
                table: table_name,
            },
            mode: WriteMode::Append,
            source_mode,
            records: staged,
            evolution: None,
        };
        let progress = runnel_core::commit::RepairProgress {
            repair_id: window.repair_id.to_owned(),
            done_through: window.done_through,
            partition: window.partition.clone(),
            finished: window.finished,
            windows: window.windows,
            counts,
        };
        let moved = runnel_core::commit::external_repair_window_pointer(
            object.generation,
            &object.bytes,
            expected_generation,
            &output,
            &progress,
            now(),
        )
        .map_err(|error| match error {
            runnel_core::commit::CommitError::ConcurrentModification => "pointer_conflict",
            runnel_core::commit::CommitError::LeaseExpired => "lease_expired",
            runnel_core::commit::CommitError::FencedOwner => "lease_lost",
            _ => "pointer_invalid",
        })?;
        let Some((pointer, next_bytes)) = moved else {
            return Ok(runnel_core::execution::RepairWindowCommitted {
                generation: None,
                counts,
            });
        };
        let next_generation = object.generation + 1;
        let swap = (pointer_path.clone(), object.generation, next_bytes);
        let cursor_kind = match window.dedup {
            RepairDedup::None => Some(
                cursor
                    .as_deref()
                    .and_then(|cursor| crate::repair::cursor_kind(&self.columns, cursor))
                    .ok_or("repair_cursor_column_unsupported")?,
            ),
            _ => None,
        };
        let columns = &self.columns;
        let (begin, end, dedup) = (window.begin, window.end, window.dedup);
        let invalid = |_: &'static str| CommitError::InvalidPreparedOutput;
        let statements = publication_with(&control.table, &swap, &[], |fence| {
            let mut statements = Vec::new();
            if staged > 0 {
                match dedup {
                    RepairDedup::None => {
                        let (Some(cursor), Some(kind)) = (cursor.as_deref(), cursor_kind) else {
                            return Err(CommitError::InvalidPreparedOutput);
                        };
                        statements.push(
                            crate::repair::delete_window_sql(
                                &target, cursor, kind, begin, end, fence,
                            )
                            .map_err(invalid)?,
                        );
                        statements.push(crate::repair::insert_staged_sql(
                            &target, &stage, columns, fence,
                        ));
                    }
                    RepairDedup::SkipExisting | RepairDedup::WhenChanged => {
                        if dedup == RepairDedup::WhenChanged {
                            statements.push(crate::repair::delete_changed_sql(
                                &target, &stage, columns, &keys, fence,
                            ));
                        }
                        statements.push(crate::repair::insert_absent_sql(
                            &target, &stage, columns, &keys, fence,
                        ));
                    }
                }
                statements.push(format!("DELETE FROM {stage} WHERE {fence}"));
            }
            Ok(statements)
        })
        .map_err(|_| "statement_invalid")?;
        let (sent, settled) = {
            let mut session = self.db.lock().map_err(|_| "database_lock_failed")?;
            let sent = session.batch(&statements, std::time::Duration::from_secs(600));
            let settled = match &sent {
                Err(error) if outcome_unknown(error) => Some(session.settle_batch(IO)),
                _ => None,
            };
            (sent, settled)
        };
        match (sent, settled) {
            (Ok(()), _) => {}
            // The service ran the batch and a statement failed: it rolled everything back.
            (Err(error), None) if !outcome_unknown(&error) => {
                return Err("database_commit_failed");
            }
            (Err(_), Some(Settled::Committed)) => {}
            (Err(_), Some(Settled::RolledBack)) => return Err("database_commit_failed"),
            // No answer and no settled answer: the pointer row says whether the batch landed.
            (Err(_), _) => {
                let landed = control
                    .read(&pointer_path, IO)
                    .ok()
                    .flatten()
                    .is_some_and(|read| read.generation == next_generation);
                if !landed {
                    return Err("commit_outcome_unknown");
                }
            }
        }
        if let Some(state) = self.streams.get_mut(&index) {
            state.rows = 0;
            state.digest = 0;
        }
        if let Some(active) = pointer.active_run.as_ref()
            && staged > 0
            && let Some(next) = runnel_core::commit::record_context_in(
                &pointer,
                &pipeline_id,
                &active.run_id,
                &active.attempt_id,
                &stream_key,
            )
            .map_err(|_| "pointer_invalid")?
        {
            self.contexts.insert(stream_key, next);
        }
        Ok(runnel_core::execution::RepairWindowCommitted {
            generation: Some(next_generation),
            counts,
        })
    }

    /// The unqualified names of the staging tables.
    pub fn stage_names(&self) -> Vec<String> {
        self.streams
            .values()
            .map(|stream| stream.stage.clone())
            .collect()
    }

    /// Whether an overwrite read no record for one of its streams. Replacing a table with
    /// nothing is always refused: an empty answer is far more often a failed read than an emptied
    /// source.
    pub fn has_empty_overwrite(&self) -> bool {
        self.streams
            .values()
            .any(|stream| stream.mode == WriteMode::Overwrite && stream.rows == 0)
    }

    /// Make every stream table exist with the columns this run writes, or refuse. A table that is
    /// absent is created, and marked in its comment with the pipeline and the stream that own
    /// it, in one transaction. A table that exists must have exactly these column names, in this
    /// order, under these types, and carry exactly that mark: a table of another layout, another
    /// pipeline's table and a table this destination did not make are never written. Nothing is
    /// converted, added or dropped, and no row is touched.
    pub fn prepare_tables(&self, timeout: Duration) -> Result<()> {
        let mut session = self.db.lock().map_err(|_| STORAGE)?;
        for stream in self.streams.values() {
            if session.inspect(&stream.target, timeout)?.is_absent() {
                let target = session.qualified(&stream.target);
                // No `IF NOT EXISTS`: when another writer made the table first, this batch fails
                // as a whole and the comment of the other writer is not replaced.
                let created = session.batch(
                    &[
                        create_stage_sql(&target, &self.columns),
                        format!("COMMENT ON TABLE {target} IS '{}'", stream.marker),
                    ],
                    timeout,
                );
                if let Err(error) = &created
                    && outcome_unknown(error)
                {
                    return Err(STORAGE);
                }
            }
            // Whether this batch made the table or another writer did, the table decides.
            let found = session.inspect(&stream.target, timeout)?;
            if found.is_absent() {
                return Err(STORAGE);
            }
            if !fits(&found, &self.columns, &stream.marker) {
                return Err(layout_mismatch());
            }
        }
        Ok(())
    }

    /// Read every staging table back and compare it with what this run sent: the number of rows,
    /// and a digest over the payload and the raw id of each row. A row the service stored
    /// differently from the text that was sent fails the run here, before the publication.
    pub fn verify_staged(&self, timeout: Duration) -> Result<()> {
        let mut session = self.db.lock().map_err(|_| STORAGE)?;
        let payload = quote_ident(PAYLOAD_COLUMN);
        let raw_id = quote_ident(RAW_ID_COLUMN);
        for stream in self.streams.values() {
            let stage = session.qualified(&stream.stage);
            let rows = session.query(
                &format!(
                    "SELECT COUNT(*), COALESCE(SUM(STRTOL(SUBSTRING(SHA2(SHA2(COALESCE({payload}, ''), 256) || SHA2(COALESCE({raw_id}, ''), 256), 256), 1, 8), 16)), 0) FROM {stage}"
                ),
                &[],
                timeout,
            )?;
            let cell = |index: usize| {
                rows.first()
                    .and_then(|row| row.get(index))
                    .and_then(|cell| cell.as_deref())
                    .and_then(|text| text.parse::<u128>().ok())
            };
            if cell(0) != Some(u128::from(stream.rows)) || cell(1) != Some(stream.digest) {
                return Err(CommitError::InvalidPreparedOutput);
            }
        }
        Ok(())
    }

    /// The move of every stream, for the publication batch.
    pub fn moves(&self) -> Result<Vec<Move>> {
        let session = self.db.lock().map_err(|_| STORAGE)?;
        let columns = column_list(&self.columns);
        Ok(self
            .streams
            .values()
            .map(|stream| Move {
                target: session.qualified(&stream.target),
                stage: session.qualified(&stream.stage),
                columns: columns.clone(),
                overwrite: stream.mode == WriteMode::Overwrite,
            })
            .collect())
    }
}

/// Whether a table that exists is one this stream may write: the columns of the run in their
/// order and under their types, and the mark of this pipeline and stream.
fn fits(found: &Inspected, columns: &[Column], marker: &str) -> bool {
    found.comment.as_deref() == Some(marker)
        && found.holds(
            columns
                .iter()
                .map(|column| (column.name.to_lowercase(), column.kind.catalog()))
                .collect::<Vec<_>>()
                .iter()
                .map(|(name, kind)| (name.as_str(), *kind)),
        )
}

fn layout_mismatch() -> CommitError {
    note_code(
        COMPONENT,
        "layout_mismatch",
        "RNL-REDSHIFT-DESTINATION-LAYOUT-MISMATCH",
    );
    CommitError::InvalidPreparedOutput
}

impl RecordSink for Sink {
    /// The contract columns come from the run's durable context, which the core reserves on the
    /// commit pointer before the source is read.
    fn wants_record_contexts(&self) -> bool {
        true
    }

    fn set_record_contexts(
        &mut self,
        contexts: BTreeMap<String, runnel_core::mapping::RecordContext>,
    ) {
        self.contexts = contexts;
    }

    fn source_schema_observations(
        &mut self,
        observations: &BTreeMap<usize, runnel_core::execution::SourceSchemaObservation>,
    ) {
        self.source_schema_observations = observations
            .iter()
            .filter(|(index, _)| self.streams.contains_key(index))
            .map(|(index, value)| (*index, *value))
            .collect();
    }

    fn wants_checkpoints(&self) -> bool {
        self.repair.is_some() || self.window_checkpoints
    }

    fn repair_commits_in_destination(&self) -> bool {
        self.repair.is_some()
    }

    fn commit_repair_window(
        &mut self,
        stream_index: usize,
        window: &runnel_core::execution::RepairWindowCommit<'_>,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> std::result::Result<runnel_core::execution::RepairWindowCommitted, ExecutionError> {
        self.commit_repair(stream_index, window, expected_generation, now)
            .map_err(|_| ExecutionError::CheckpointCommit)
    }

    fn windows_remaining(&mut self, _stream_index: usize) {
        self.windows_remaining = true;
    }

    fn partition_states_evicted(&mut self, _stream_index: usize, count: usize) {
        self.partition_states_evicted = self.partition_states_evicted.saturating_add(count);
    }

    fn page(&mut self, index: usize, records: &[Value]) -> std::result::Result<(), ExecutionError> {
        let stream = self.streams.get(&index).ok_or(ExecutionError::Sink)?;
        let context = self
            .contexts
            .get(&stream.descriptor.stream_key)
            .cloned()
            .ok_or(ExecutionError::Sink)?;
        let offset = usize::try_from(context.record_offset).map_err(|_| ExecutionError::Sink)?;
        let mut rows = Vec::with_capacity(records.len());
        let mut digest = 0u128;
        for (offset_in_page, record) in records.iter().enumerate() {
            let canonical = canonical_json(record).map_err(|_| ExecutionError::Sink)?;
            let record_index = (stream.rows as usize)
                .checked_add(offset)
                .and_then(|position| position.checked_add(offset_in_page))
                .ok_or(ExecutionError::Sink)?;
            let control = ControlValues::derive(&RowInput {
                context: Some(&context),
                stream_index: index,
                record_index,
                canonical: &canonical,
                content_identity: false,
                extracted_at: context.extracted_at,
                changes: &[],
            })
            .map_err(|_| ExecutionError::Sink)?;
            let raw_id = control
                .cells()
                .into_iter()
                .find_map(|(column, cell)| match cell {
                    Cell::Text(text) if column.name == RAW_ID_COLUMN => Some(text),
                    _ => None,
                })
                .ok_or(ExecutionError::Sink)?;
            digest += u128::from(row_digest(&control.payload, &raw_id));
            let decoded;
            let record = if stream.encoded.is_empty() {
                record
            } else {
                decoded = decode_encoded(record, &stream.encoded)?;
                &decoded
            };
            rows.push(encode_row(&self.columns, record, &control).map_err(|_| {
                note_code(
                    COMPONENT,
                    "value_refused",
                    "RNL-REDSHIFT-DESTINATION-VALUE-REFUSED",
                );
                ExecutionError::Sink
            })?);
        }
        let mut session = self.db.lock().map_err(|_| ExecutionError::Sink)?;
        let stage = session.qualified(&stream.stage);
        let statements = if self.repair.is_some() {
            crate::repair::staging_inserts(&stage, &self.columns, &rows, stream.rows)
        } else {
            staging_inserts(&stage, &self.columns, &rows)
        };
        // The service takes no statement of more than 100 KB. A row that alone is larger cannot
        // be staged, and is refused before anything is sent; a text with a backslash or a control
        // character takes twice its length, as the digits of its bytes.
        if statements
            .iter()
            .any(|statement| statement.len() > MAX_STATEMENT_BYTES)
        {
            note_code(
                COMPONENT,
                "row_too_large",
                "RNL-REDSHIFT-DESTINATION-ROW-TOO-LARGE",
            );
            return Err(ExecutionError::Sink);
        }
        for batch in statements.chunks(MAX_BATCH_STATEMENTS) {
            session.batch(batch, IO).map_err(|_| ExecutionError::Sink)?;
        }
        drop(session);
        let stream = self.streams.get_mut(&index).ok_or(ExecutionError::Sink)?;
        stream.rows = stream.rows.saturating_add(records.len() as u64);
        stream.digest += digest;
        Ok(())
    }
}

/// The record with each JSON-encoded value read back into the JSON it holds, so that the column
/// takes the value the schema declared and not the text that carried it.
fn decode_encoded(
    record: &Value,
    encoded: &BTreeSet<String>,
) -> std::result::Result<Value, ExecutionError> {
    let mut object = record.as_object().ok_or(ExecutionError::Sink)?.clone();
    for name in encoded {
        if let Some(value) = object.get_mut(name)
            && !value.is_null()
        {
            *value = serde_json::from_str(value.as_str().ok_or(ExecutionError::Sink)?)
                .map_err(|_| ExecutionError::Sink)?;
        }
    }
    Ok(Value::Object(object))
}

impl DestinationRecordSink for Sink {
    type Input = Self;

    fn finish_selected(
        self,
        _: &BTreeMap<usize, runnel_core::commit::CursorCheckpoint>,
    ) -> std::result::Result<Self, ExecutionError> {
        Ok(self)
    }
}
