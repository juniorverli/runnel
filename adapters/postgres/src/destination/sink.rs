//! Page-bounded staging: each source page is streamed with `COPY` into a session-local table.
//!
//! Nothing but counters stays in memory between pages, so the destination's peak is one page
//! (the records the core already budgeted) plus one `COPY` chunk, whatever the size of the
//! stream. A failed or abandoned run drops its staging with the connection.
use super::config::{CONTROL_TABLE, DestinationConfig};
use super::control::{PgControlStore, SharedSession, connection_lost, lock};
use super::ddl::{ensure_schema, ensure_table};
use super::refusal;
use super::sql::{
    copy_stage_sql, create_stage_sql, drop_stage_sql, insert_staged_sql, qualified,
    repair_delete_changed_sql, repair_delete_window_sql, repair_insert_absent_sql,
    upsert_winners_sql,
};
use super::types::{Column, RowEncoder};
use runnel_core::commit::SourceSyncMode;
use runnel_core::execution::ExecutionError;
use serde_json::Value;
use std::collections::BTreeMap;
use std::io::Write;

/// The bytes of `COPY` text held before they are sent to the server.
const COPY_CHUNK_BYTES: usize = 64 * 1024;

type StreamInput = (
    usize,
    String,
    SourceSyncMode,
    Vec<Vec<String>>,
    Option<String>,
);

struct StreamState {
    key: String,
    table: String,
    source_mode: SourceSyncMode,
    /// The key columns, set when the pipeline deduplicates.
    key_columns: Vec<String>,
    primary_key: Vec<Vec<String>>,
    cursor_field: Option<String>,
    copy_sql: String,
    next_ordinal: u64,
}

/// What publication needs of one stream.
pub(crate) struct StreamRun {
    pub(crate) index: usize,
    pub(crate) key: String,
    pub(crate) table: String,
    pub(crate) source_mode: SourceSyncMode,
    pub(crate) key_columns: Vec<String>,
    pub(crate) cursor_field: Option<String>,
    /// Rows staged for the stream in this run.
    pub(crate) staged: u64,
}

pub struct PostgresRecordSink {
    session: SharedSession,
    epoch: u64,
    columns: Vec<Column>,
    encoder: RowEncoder,
    streams: BTreeMap<usize, StreamState>,
    deduplicates: bool,
    required_cursors: BTreeMap<usize, (runnel_core::dedup::CursorColumn, bool)>,
    records: u64,
    windows_remaining: bool,
    partition_states_evicted: usize,
    source_schema_observations: BTreeMap<usize, runnel_core::execution::SourceSchemaObservation>,
    /// The durable context of each stream, by stream key: the source of the contract columns.
    contexts: BTreeMap<String, runnel_core::mapping::RecordContext>,
    /// Set for a repair run: each window commits its rows and the repair's progress in one
    /// transaction.
    repair: Option<RepairCommit>,
    /// `commit_granularity: window`: the run reads datetime windows on demand and publishes
    /// those it read with the run, one transaction (no publication per window).
    window_checkpoints: bool,
    /// A record without a primary key is refused, whether or not the pipeline deduplicates.
    require_keys: bool,
}

/// What a repair run's sink needs to commit a window.
struct RepairCommit {
    config: DestinationConfig,
    pipeline_id: String,
}

/// A completed extraction, staged in the session and waiting to be published.
pub struct StagedRun {
    pub(crate) memory_estimate: Option<runnel_core::execution::MemoryMetrics>,
    pub(crate) session: SharedSession,
    pub(crate) epoch: u64,
    pub(crate) columns: Vec<Column>,
    pub(crate) streams: Vec<StreamRun>,
    pub(crate) records: u64,
    pub(crate) windows_remaining: bool,
    pub(crate) partition_states_evicted: usize,
    pub(crate) source_schema_observations:
        BTreeMap<usize, runnel_core::execution::SourceSchemaObservation>,
}

impl PgControlStore {
    /// A staging sink on this store's session, for the selected streams of a run.
    pub fn record_sink(
        &self,
        config: &DestinationConfig,
        streams: impl IntoIterator<Item = StreamInput>,
    ) -> Result<PostgresRecordSink, ExecutionError> {
        PostgresRecordSink::new(self.session(), config, streams)
    }
}

impl PostgresRecordSink {
    fn new(
        session: SharedSession,
        config: &DestinationConfig,
        streams: impl IntoIterator<Item = StreamInput>,
    ) -> Result<Self, ExecutionError> {
        let columns = config
            .columns()
            .map_err(|_| ExecutionError::Configuration)?;
        let deduplicates = config.deduplicates();
        let mut states = BTreeMap::new();
        let mut tables = std::collections::BTreeSet::new();
        for (index, key, source_mode, primary_key, cursor_field) in streams {
            let table = config.table_name(&key).map_err(|reason| {
                refusal::note(if reason == "table_name_conflict" {
                    "table_name_conflict"
                } else {
                    "table_name_invalid"
                });
                ExecutionError::Configuration
            })?;
            // Two streams that flatten to one table would interleave their rows.
            if !tables.insert(table.clone()) || states.contains_key(&index) {
                refusal::note("table_name_conflict");
                return Err(ExecutionError::Configuration);
            }
            let key_columns = if deduplicates {
                primary_key
                    .iter()
                    .map(|path| config.key_column(path))
                    .collect::<Option<Vec<_>>>()
                    .filter(|keys| !keys.is_empty())
                    .ok_or(ExecutionError::Configuration)?
            } else {
                Vec::new()
            };
            states.insert(
                index,
                StreamState {
                    key,
                    table,
                    source_mode,
                    key_columns,
                    primary_key,
                    cursor_field,
                    copy_sql: copy_stage_sql(index, &columns),
                    next_ordinal: 0,
                },
            );
        }
        let epoch = {
            let mut guard = lock(&session).map_err(|_| ExecutionError::Sink)?;
            let client = guard.client().map_err(|_| ExecutionError::Sink)?;
            for index in states.keys() {
                client
                    .batch_execute(&drop_stage_sql(*index))
                    .and_then(|()| client.batch_execute(&create_stage_sql(*index, &columns)))
                    .map_err(|_| ExecutionError::Sink)?;
            }
            guard.epoch
        };
        let mut required_cursors = BTreeMap::new();
        if deduplicates {
            let required = config.schema.get("required").and_then(Value::as_array);
            for (index, state) in &states {
                if let Some(field) = &state.cursor_field
                    && required.is_some_and(|required| required.iter().any(|name| name == field))
                    && let Some(kind) = runnel_core::dedup::declared_cursor(&config.schema, field)
                {
                    required_cursors.insert(
                        *index,
                        (
                            runnel_core::dedup::CursorColumn {
                                field: field.clone(),
                                kind,
                            },
                            runnel_core::dedup::cursor_allows_null(&config.schema, field),
                        ),
                    );
                }
            }
        }
        Ok(Self {
            session,
            epoch,
            encoder: RowEncoder::new(&columns),
            columns,
            streams: states,
            deduplicates,
            required_cursors,
            records: 0,
            windows_remaining: false,
            partition_states_evicted: 0,
            source_schema_observations: BTreeMap::new(),
            contexts: BTreeMap::new(),
            repair: None,
            window_checkpoints: false,
            require_keys: false,
        })
    }

    /// Commit each window of a repair in one PostgreSQL transaction: the rows, as the repair's
    /// deduplication says, and the repair's progress in the commit pointer.
    pub fn with_repair_commits(mut self, config: DestinationConfig, pipeline_id: &str) -> Self {
        self.repair = Some(RepairCommit {
            config,
            pipeline_id: pipeline_id.to_owned(),
        });
        self
    }

    /// `commit_granularity: window`: the run reads datetime windows on demand, as many as its
    /// limits hold, and the run's commit publishes them with the cursor at the end of the last.
    pub fn with_window_checkpoints(mut self, enabled: bool) -> Self {
        self.window_checkpoints = enabled;
        self
    }

    /// Refuse a record that has no primary key, as a repair that compares keys must.
    pub fn with_required_primary_keys(mut self, required: bool) -> Self {
        self.require_keys = required;
        self
    }

    fn commit_repair(
        &mut self,
        index: usize,
        window: &runnel_core::execution::RepairWindowCommit<'_>,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<runnel_core::execution::RepairWindowCommitted, &'static str> {
        use runnel_core::commit::{RepairDedup, WriteMode};
        let expected_generation = expected_generation.ok_or("checkpoint_unsupported")?;
        let repair = self.repair.as_ref().ok_or("checkpoint_unsupported")?;
        let (config, pipeline_id) = (repair.config.clone(), repair.pipeline_id.clone());
        let state = self.streams.get(&index).ok_or("checkpoint_unsupported")?;
        let (stream, table, source_mode) =
            (state.key.clone(), state.table.clone(), state.source_mode);
        let staged = state.next_ordinal;
        let write_mode = config
            .mode_for_source(source_mode)
            .map_err(|_| "write_mode_unsupported")?;
        if !matches!(write_mode, WriteMode::Append | WriteMode::AppendDeduped) {
            return Err("checkpoint_unsupported");
        }
        let merges = write_mode == WriteMode::AppendDeduped;
        let key_columns = if window.dedup == RepairDedup::None && !merges {
            Vec::new()
        } else {
            state
                .primary_key
                .iter()
                .map(|path| config.key_column(path))
                .collect::<Option<Vec<_>>>()
                .filter(|keys| !keys.is_empty())
                .ok_or("primary_key_schema_mismatch")?
        };
        let cursor = state.cursor_field.clone();
        if !self.contexts.contains_key(&stream) {
            return Err("record_context_missing");
        }
        let target = qualified(&config.target_schema, &table);
        let objects = qualified(&config.target_schema, CONTROL_TABLE);
        let pointer_path = runnel_core::commit::pointer_path(&pipeline_id);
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
        transaction
            .batch_execute("SET LOCAL lock_timeout = 60000; SET LOCAL statement_timeout = 3600000")
            .map_err(|error| super::refusal::saw(&error, "database_transaction_failed"))?;
        // The pointer row is locked for the rest of the transaction: a second writer waits here
        // and, once this one commits, finds the pointer moved.
        let row = transaction
            .query_opt(
                format!("SELECT generation, bytes FROM {objects} WHERE path = $1 FOR UPDATE")
                    .as_str(),
                &[&pointer_path],
            )
            .map_err(|_| "pointer_read_failed")?
            .ok_or("pointer_missing")?;
        let generation = u64::try_from(row.get::<_, i64>(0)).map_err(|_| "pointer_invalid")?;
        let bytes: Vec<u8> = row.get(1);
        ensure_schema(&mut transaction, &config.target_schema)?;
        let ensure_keys: &[String] = if merges { &key_columns } else { &[] };
        ensure_table(
            &mut transaction,
            &config.target_schema,
            &table,
            &pipeline_id,
            &self.columns,
            // The merge upserts by key: the table keeps the unique index a live run builds.
            ensure_keys,
            &[],
        )?;
        let mut counts = window.counts;
        counts.rows_written = 0;
        if staged > 0 {
            let write = |transaction: &mut postgres::Transaction<'_>, sql: &str| {
                transaction
                    .execute(sql, &[])
                    .map_err(|error| super::refusal::saw(&error, "database_write_failed"))
            };
            let inserted = match window.dedup {
                // The stream's own rule, the live run's statement: one row per key, the version
                // with the greatest cursor value, and on a tie the row extracted last. Rows of
                // keys the window does not hold stay as they are.
                RepairDedup::None if merges => {
                    let ranked = match cursor.as_deref() {
                        Some(field) => {
                            runnel_core::dedup::declared_cursor(&config.schema, field)
                                .ok_or("cursor_type_invalid")?;
                            Some(field)
                        }
                        None => None,
                    };
                    write(
                        &mut transaction,
                        &upsert_winners_sql(&target, index, &self.columns, &key_columns, ranked),
                    )?
                }
                RepairDedup::None => {
                    let cursor = cursor
                        .as_deref()
                        .ok_or("repair_cursor_column_unsupported")?;
                    let kind = self
                        .columns
                        .iter()
                        .find(|column| column.name == cursor)
                        .map(|column| column.kind)
                        .ok_or("repair_cursor_column_unsupported")?;
                    write(
                        &mut transaction,
                        &repair_delete_window_sql(&target, cursor, kind, window.begin, window.end)?,
                    )?;
                    write(
                        &mut transaction,
                        &insert_staged_sql(&target, index, &self.columns),
                    )?
                }
                RepairDedup::SkipExisting | RepairDedup::WhenChanged => {
                    if window.dedup == RepairDedup::WhenChanged {
                        write(
                            &mut transaction,
                            &repair_delete_changed_sql(&target, index, &self.columns, &key_columns),
                        )?;
                    }
                    write(
                        &mut transaction,
                        &repair_insert_absent_sql(&target, index, &self.columns, &key_columns),
                    )?
                }
            };
            counts.rows_written = inserted;
            let kept_out = staged.saturating_sub(inserted);
            match window.dedup {
                RepairDedup::None => {}
                RepairDedup::SkipExisting => counts.rows_skipped_existing += kept_out,
                RepairDedup::WhenChanged => counts.rows_skipped_unchanged += kept_out,
            }
            write(
                &mut transaction,
                &format!("DELETE FROM {}", super::sql::stage_qualified(index)),
            )?;
        }
        let output = runnel_core::commit::ExternalCommittedOutput {
            stream: stream.clone(),
            identity: config
                .output_identity()
                .map_err(|_| "destination_identity_invalid")?,
            target: runnel_core::commit::ExternalTableRef {
                project: config.database.clone(),
                dataset: config.target_schema.clone(),
                table,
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
            generation,
            &bytes,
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
            // Nothing changed in the pointer: the transaction is dropped and rolls back.
            return Ok(runnel_core::execution::RepairWindowCommitted {
                generation: None,
                counts,
            });
        };
        let next_generation = generation + 1;
        let next_signed = i64::try_from(next_generation).map_err(|_| "pointer_invalid")?;
        let observed = i64::try_from(generation).map_err(|_| "pointer_invalid")?;
        let updated = transaction
            .execute(
                format!(
                    "UPDATE {objects} SET generation = $3, bytes = $2, updated_at = now() WHERE path = $1 AND generation = $4"
                )
                .as_str(),
                &[&pointer_path, &next_bytes, &next_signed, &observed],
            )
            .map_err(|_| "pointer_write_failed")?;
        if updated != 1 {
            return Err("pointer_conflict");
        }
        let next_context = match pointer.active_run.as_ref() {
            Some(active) if staged > 0 => runnel_core::commit::record_context_in(
                &pointer,
                &pipeline_id,
                &active.run_id,
                &active.attempt_id,
                &stream,
            )
            .map_err(|_| "pointer_invalid")?,
            _ => None,
        };
        match transaction.commit() {
            Ok(()) => {}
            Err(error) if !connection_lost(&error) => {
                return Err(refusal::saw(&error, "database_commit_failed"));
            }
            // The connection went away with the commit in flight. The pointer row was locked, so
            // it holds the next generation only when this transaction landed.
            Err(_) => {
                refusal::saw_connection_lost();
                let landed = session
                    .client()
                    .ok()
                    .and_then(|client| {
                        client
                            .query_opt(
                                format!("SELECT generation FROM {objects} WHERE path = $1")
                                    .as_str(),
                                &[&pointer_path],
                            )
                            .ok()
                    })
                    .flatten()
                    .is_some_and(|row| row.get::<_, i64>(0) == next_signed);
                if !landed {
                    return Err("database_commit_failed");
                }
            }
        }
        drop(session);
        if let Some(state) = self.streams.get_mut(&index) {
            state.next_ordinal = 0;
        }
        if let Some(next) = next_context {
            self.contexts.insert(stream, next);
        }
        Ok(runnel_core::execution::RepairWindowCommitted {
            generation: Some(next_generation),
            counts,
        })
    }
}

impl runnel_core::execution::RecordSink for PostgresRecordSink {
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

    fn windows_remaining(&mut self, _stream_index: usize) {
        self.windows_remaining = true;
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
    ) -> Result<runnel_core::execution::RepairWindowCommitted, ExecutionError> {
        self.commit_repair(stream_index, window, expected_generation, now)
            .map_err(|code| {
                refusal::note(code);
                ExecutionError::CheckpointCommit
            })
    }

    fn partition_states_evicted(&mut self, _stream_index: usize, count: usize) {
        self.partition_states_evicted = self.partition_states_evicted.saturating_add(count);
    }

    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<(), ExecutionError> {
        let state = self
            .streams
            .get(&stream_index)
            .ok_or(ExecutionError::Sink)?;
        let first = usize::try_from(state.next_ordinal).map_err(|_| ExecutionError::Sink)?;
        // A deduplicating pipeline ranks rows by their key, so a record without one has no
        // place to compete: it is refused with its position, never merged with other keyless rows.
        if self.deduplicates || self.require_keys {
            for (offset, record) in records.iter().enumerate() {
                if let Some(path) =
                    runnel_core::dedup::missing_primary_key_path(record, &state.primary_key)
                {
                    return Err(refusal::note_mapping(
                        "primary_key_missing",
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
            for (offset, record) in records.iter().enumerate() {
                let value = record.get(&cursor.field);
                let valid = value.is_some()
                    && match runnel_core::dedup::cursor_value(cursor.kind, value) {
                        Ok(Some(_)) => true,
                        Ok(None) => *allows_null,
                        Err(_) => false,
                    };
                if !valid {
                    return Err(refusal::note_mapping(
                        "cursor_value_missing",
                        runnel_core::dedup::required_cursor_error(
                            stream_index,
                            first.saturating_add(offset),
                            &cursor.field,
                        ),
                    ));
                }
            }
        }
        let copy_sql = state.copy_sql.clone();
        let mut ordinal = state.next_ordinal;
        let context = self
            .contexts
            .get(&state.key)
            .cloned()
            .ok_or(ExecutionError::Sink)?;
        let offset = usize::try_from(context.record_offset).map_err(|_| ExecutionError::Sink)?;
        let mut guard = lock(&self.session).map_err(|_| ExecutionError::Sink)?;
        guard.client().map_err(|_| ExecutionError::Sink)?;
        // The staging tables belong to one connection. A new one means the old was lost, and the
        // rows already staged with it are gone.
        if guard.epoch != self.epoch {
            return Err(ExecutionError::Sink);
        }
        let client = guard.client().map_err(|_| ExecutionError::Sink)?;
        let mut writer = client
            .copy_in(copy_sql.as_str())
            .map_err(|_| ExecutionError::Sink)?;
        let mut buffer: Vec<u8> = Vec::with_capacity(COPY_CHUNK_BYTES + 4096);
        for record in records {
            let canonical = runnel_core::output_contract::canonical_json(record).map_err(|_| {
                refusal::note("json_invalid");
                ExecutionError::Sink
            })?;
            let record_index = usize::try_from(ordinal)
                .ok()
                .and_then(|position| position.checked_add(offset))
                .ok_or(ExecutionError::Sink)?;
            let control = runnel_core::output_contract::ControlValues::derive(
                &runnel_core::output_contract::RowInput {
                    context: Some(&context),
                    stream_index,
                    record_index,
                    canonical: &canonical,
                    content_identity: false,
                    extracted_at: context.extracted_at,
                    changes: &[],
                },
            )
            .map_err(|error| refusal::note_mapping("metadata_invalid", error))?;
            self.encoder
                .encode(record, &control, ordinal, &mut buffer)
                .map_err(|error| {
                    refusal::note(error.reason);
                    ExecutionError::Sink
                })?;
            ordinal = ordinal.checked_add(1).ok_or(ExecutionError::Sink)?;
            if buffer.len() >= COPY_CHUNK_BYTES {
                writer
                    .write_all(&buffer)
                    .map_err(|_| ExecutionError::Sink)?;
                buffer.clear();
            }
        }
        if !buffer.is_empty() {
            writer
                .write_all(&buffer)
                .map_err(|_| ExecutionError::Sink)?;
        }
        writer.finish().map_err(|_| ExecutionError::Sink)?;
        drop(guard);
        if let Some(state) = self.streams.get_mut(&stream_index) {
            state.next_ordinal = ordinal;
        }
        self.records = self.records.saturating_add(records.len() as u64);
        Ok(())
    }
}

impl runnel_core::execution::DestinationRecordSink for PostgresRecordSink {
    type Input = StagedRun;

    fn finish_selected(
        self,
        _cursor_checkpoints: &BTreeMap<usize, runnel_core::commit::CursorCheckpoint>,
    ) -> Result<Self::Input, ExecutionError> {
        let streams = self
            .streams
            .into_iter()
            .map(|(index, state)| StreamRun {
                index,
                key: state.key,
                table: state.table,
                source_mode: state.source_mode,
                key_columns: state.key_columns,
                cursor_field: state.cursor_field,
                staged: state.next_ordinal,
            })
            .collect();
        Ok(StagedRun {
            memory_estimate: None,
            session: self.session,
            epoch: self.epoch,
            columns: self.columns,
            streams,
            records: self.records,
            windows_remaining: self.windows_remaining,
            partition_states_evicted: self.partition_states_evicted,
            source_schema_observations: self.source_schema_observations,
        })
    }
}

impl StagedRun {
    /// Carry the source execution's observations into the terminal record.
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
}
