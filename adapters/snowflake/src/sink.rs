//! The staging side of a run: every page of records is loaded into a transient staging table of
//! its stream, and nothing reaches a stream table before the publication transaction.
//!
//! A batch of rows travels as one bound text parameter holding a JSON array. The statement text
//! holds column names and casts only, so no record content is ever part of a statement and no
//! character of a record can change how the statement is read.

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
use serde_json::{Map, Value};

use crate::columns::{Column, Origin, missing_columns, valid_identifier};
use crate::control::Config;
use crate::planner::{BindParam, quote_ident};
use crate::runtime::COMPONENT;
use crate::store::{
    Control, IO, Move, OBJECTS, Result, STORAGE, Shared, certainly_failed, publication_with,
};

/// The most JSON text one staging statement binds.
const MAX_BATCH_BYTES: usize = 1024 * 1024;
/// The most rows one staging statement binds.
const MAX_BATCH_ROWS: usize = 1000;

/// The table a stream is written to: the prefix, the namespace and the name, joined by
/// underscores. The namespace is part of the name, so two streams that differ only in their
/// namespace have two tables.
pub(crate) fn target_name(prefix: &str, stream_key: &str) -> String {
    let stem = match serde_json::from_str::<(Option<String>, String)>(stream_key) {
        Ok((Some(namespace), name)) => format!("{namespace}_{name}"),
        Ok((None, name)) => name,
        Err(_) => stream_key.to_owned(),
    };
    if prefix.is_empty() {
        stem
    } else {
        format!("{prefix}_{stem}")
    }
}

/// The target of every selected stream, by stream key, or a refusal when a name is not an
/// identifier, is reserved, or is taken by another selected stream. Two streams never share a
/// table: the check runs before anything is written.
pub(crate) fn target_names(prefix: &str, stream_keys: &[&str]) -> Result<Vec<String>> {
    let mut taken = BTreeSet::new();
    stream_keys
        .iter()
        .map(|key| {
            let target = target_name(prefix, key);
            if !valid_identifier(&target)
                || target
                    .to_ascii_lowercase()
                    .starts_with(runnel_core::mapping::RUNNEL_COLUMN_PREFIX)
                || target.eq_ignore_ascii_case(OBJECTS)
                || !taken.insert(target.to_lowercase())
            {
                return Err(CommitError::InvalidPreparedOutput);
            }
            Ok(target)
        })
        .collect()
}

/// What the comment of a stream table says: the pipeline and the stream that own it.
pub(crate) fn marker(pipeline: &str, stream_key: &str) -> String {
    format!(
        "runnel-snowflake-v1-{}",
        sha256_hex(format!("{pipeline}:{stream_key}"))
    )
}

/// The staging table of a stream for one attempt.
fn stage_name(pipeline: &str, stream_key: &str, attempt: &str) -> String {
    let digest = sha256_hex(format!("{pipeline}:{stream_key}:{attempt}"));
    format!("runnel_stage_{}", &digest[..32])
}

/// The first 32 bits of the SHA-256 of a row's payload and raw id, as the verification query
/// computes them in the warehouse.
fn row_digest(payload: &str, raw_id: &str) -> u64 {
    let hex = sha256_hex(format!("{payload}{raw_id}"));
    u64::from_str_radix(&hex[..8], 16).unwrap_or_default()
}

pub(crate) struct Stream {
    pub descriptor: SelectedStreamDescriptor,
    pub target: String,
    pub stage: String,
    pub marker: String,
    pub mode: WriteMode,
    pub rows: u64,
    /// The sum of [`row_digest`] over the staged rows.
    pub digest: u128,
    encoded: BTreeSet<String>,
}

impl Stream {
    pub(crate) fn new(
        descriptor: SelectedStreamDescriptor,
        target: String,
        mode: WriteMode,
        pipeline: &str,
        attempt: &str,
        encoded: BTreeSet<String>,
    ) -> Self {
        Self {
            stage: stage_name(pipeline, &descriptor.stream_key, attempt),
            marker: marker(pipeline, &descriptor.stream_key),
            descriptor,
            target,
            mode,
            rows: 0,
            digest: 0,
            encoded,
        }
    }
}

pub(crate) struct Sink {
    pub db: Shared,
    pub columns: Vec<Column>,
    contexts: BTreeMap<String, runnel_core::mapping::RecordContext>,
    pub streams: BTreeMap<usize, Stream>,
    batch_bytes: usize,
    batch_records: usize,
    pub windows_remaining: bool,
    pub partition_states_evicted: usize,
    pub source_schema_observations:
        BTreeMap<usize, runnel_core::execution::SourceSchemaObservation>,
    /// Set for a repair run: each window commits its rows and the repair's progress in one
    /// transaction. The staging tables then carry the position of each row in the extraction.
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
    dataset: String,
}

fn column_list(columns: &[Column]) -> Result<String> {
    Ok(columns
        .iter()
        .map(|column| quote_ident(&column.name))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| CommitError::InvalidPreparedOutput)?
        .join(", "))
}

fn definitions(columns: &[Column]) -> Result<String> {
    Ok(columns
        .iter()
        .map(Column::definition)
        .collect::<Result<Vec<_>>>()?
        .join(", "))
}

impl Sink {
    pub fn new(
        db: Shared,
        config: &Config,
        plan: &ExecutionPlan,
        pipeline: &str,
        attempt: &str,
        repair: bool,
    ) -> Result<Self> {
        let columns = crate::columns::columns(&config.schema)?;
        let descriptors = plan.selected_stream_descriptors();
        let keys: Vec<&str> = descriptors
            .iter()
            .map(|descriptor| descriptor.stream_key.as_str())
            .collect();
        let targets = target_names(&config.prefix, &keys)?;
        let streams = descriptors
            .into_iter()
            .zip(targets)
            .map(|(descriptor, target)| {
                let index = descriptor.source_index;
                let encoded = columns
                    .iter()
                    .filter(|column| {
                        column.origin == Origin::Declared
                            && plan
                                .mapper_of(index)
                                .is_some_and(|mapper| mapper.json_encoded(&column.name))
                    })
                    .map(|column| column.name.clone())
                    .collect();
                (
                    index,
                    Stream::new(descriptor, target, config.mode, pipeline, attempt, encoded),
                )
            })
            .collect();
        let resources = plan.resources();
        let mut sink = Self::with_streams(
            db,
            columns,
            streams,
            resources.batch_bytes,
            resources.batch_records,
            repair,
        )?;
        if repair {
            sink.repair = Some(RepairCommit {
                pipeline_id: pipeline.to_owned(),
                identity: config.identity()?,
                dataset: format!(
                    "{}.{}",
                    config.connection.database, config.connection.target_schema
                ),
            });
        }
        Ok(sink)
    }

    /// `commit_granularity: window`: the run reads datetime windows on demand, as many as its
    /// limits hold, and the run's commit publishes them with the cursor at the end of the last.
    pub fn with_window_checkpoints(mut self, enabled: bool) -> Self {
        self.window_checkpoints = enabled;
        self
    }

    /// Make the staging table of every stream, empty. The name is the attempt's own, so replacing
    /// a table of that name removes only what this attempt staged before.
    pub(crate) fn with_streams(
        db: Shared,
        columns: Vec<Column>,
        streams: BTreeMap<usize, Stream>,
        batch_bytes: usize,
        batch_records: usize,
        repair: bool,
    ) -> Result<Self> {
        {
            let mut session = db.lock().map_err(|_| STORAGE)?;
            let mut definitions = definitions(&columns)?;
            if repair {
                definitions.push_str(&format!(
                    ", {} NUMBER(38, 0)",
                    quote_ident(crate::repair::STAGE_ORDINAL).map_err(|_| STORAGE)?
                ));
            }
            for stream in streams.values() {
                let stage = session.qualified(&stream.stage)?;
                session.query(
                    &format!("CREATE OR REPLACE TRANSIENT TABLE {stage} ({definitions})"),
                    &[],
                    IO,
                )?;
            }
        }
        Ok(Self {
            db,
            columns,
            contexts: BTreeMap::new(),
            streams,
            batch_bytes: batch_bytes.min(MAX_BATCH_BYTES),
            batch_records: batch_records.min(MAX_BATCH_ROWS),
            windows_remaining: false,
            partition_states_evicted: 0,
            source_schema_observations: BTreeMap::new(),
            repair: None,
            window_checkpoints: false,
            tables_prepared: false,
        })
    }

    /// Whether an overwrite read no record for one of its streams. Replacing a table with
    /// nothing is always refused: an empty answer is far more often a failed read than an emptied
    /// source.
    pub fn has_empty_overwrite(&self) -> bool {
        self.streams
            .values()
            .any(|stream| stream.mode == WriteMode::Overwrite && stream.rows == 0)
    }

    /// Make every stream table fit the columns this run writes, or refuse. This is DDL, which
    /// Snowflake commits at once, so it runs before the publication transaction and nothing here
    /// removes data.
    ///
    /// * A table that is absent is created and marked, in its comment, with the pipeline and the
    ///   stream that own it.
    /// * A table that exists must carry exactly that mark: another stream's table, another
    ///   pipeline's table, or a table this destination did not make is never written.
    /// * A column the run writes and the table lacks is added. A column the table holds under
    ///   another type is refused; nothing is converted or dropped.
    pub fn prepare_tables(&self, timeout: Duration) -> Result<()> {
        let mut session = self.db.lock().map_err(|_| STORAGE)?;
        let definitions = definitions(&self.columns)?;
        for stream in self.streams.values() {
            let target = session.qualified(&stream.target)?;
            match session.table_comment(&stream.target, timeout)? {
                None => {
                    session.query(
                        &format!(
                            "CREATE TABLE IF NOT EXISTS {target} ({definitions}) COMMENT = '{}'",
                            stream.marker
                        ),
                        &[],
                        timeout,
                    )?;
                    // Another writer may have made the table first: the mark decides.
                    if session.table_comment(&stream.target, timeout)?.as_deref()
                        != Some(stream.marker.as_str())
                    {
                        return Err(CommitError::AppendIdentityMismatch);
                    }
                }
                Some(found) if found == stream.marker => {}
                Some(_) => return Err(CommitError::AppendIdentityMismatch),
            }
            let existing = session.table_columns(&stream.target, timeout)?;
            for column in missing_columns(&existing, &self.columns)? {
                session.query(
                    &format!("ALTER TABLE {target} ADD COLUMN {}", column.definition()?),
                    &[],
                    timeout,
                )?;
            }
        }
        Ok(())
    }

    /// Read every staging table back and compare it with what this run sent: the number of rows,
    /// and a digest over the payload and the raw id of each row. A row the warehouse stored
    /// differently from the text that was sent fails the run here, before the publication.
    pub fn verify_staged(&self, timeout: Duration) -> Result<()> {
        let mut session = self.db.lock().map_err(|_| STORAGE)?;
        let payload = quote_ident(PAYLOAD_COLUMN).map_err(|_| STORAGE)?;
        let raw_id = quote_ident(RAW_ID_COLUMN).map_err(|_| STORAGE)?;
        for stream in self.streams.values() {
            let stage = session.qualified(&stream.stage)?;
            let rows = session.query(
                &format!(
                    "SELECT COUNT(*), COALESCE(SUM(TO_NUMBER(SUBSTR(SHA2({payload} || {raw_id}, 256), 1, 8), 'XXXXXXXX')), 0) FROM {stage}"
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

    /// The move of every stream, for the publication transaction.
    pub fn moves(&self) -> Result<Vec<Move>> {
        let session = self.db.lock().map_err(|_| STORAGE)?;
        let columns = column_list(&self.columns)?;
        self.streams
            .values()
            .map(|stream| {
                Ok(Move {
                    target: session.qualified(&stream.target)?,
                    stage: session.qualified(&stream.stage)?,
                    columns: columns.clone(),
                    overwrite: stream.mode == WriteMode::Overwrite,
                })
            })
            .collect()
    }

    /// Remove the staging tables. Called once the outcome of the publication is known; a failure
    /// here leaves a transient table behind and changes nothing else.
    pub fn drop_stages(&self) {
        use runnel_core::destinations::signals::{self, Reason};
        let Ok(mut session) = self.db.lock() else {
            signals::swallowed(COMPONENT, "drop_stage", Reason::Other);
            return;
        };
        for stream in self.streams.values() {
            let Ok(stage) = session.qualified(&stream.stage) else {
                signals::swallowed(COMPONENT, "drop_stage", Reason::Other);
                continue;
            };
            if let Err(error) = session.statement(&format!("DROP TABLE IF EXISTS {stage}"), &[], IO)
            {
                signals::swallowed(COMPONENT, "drop_stage", crate::sql_api::reason(&error));
            }
        }
    }

    /// Commit the rows staged for one stream as one window of a repair: in one transaction the
    /// pointer moves by the window's progress, the rows of the window replace or join the table's
    /// as the repair's deduplication says, and the staging table is emptied. The live cursor is
    /// never written. The transaction is guarded by the pointer row exactly as a publication is, so
    /// a holder whose lease was taken over changes nothing.
    fn commit_repair(
        &mut self,
        index: usize,
        window: &runnel_core::execution::RepairWindowCommit<'_>,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> std::result::Result<runnel_core::execution::RepairWindowCommitted, &'static str> {
        use runnel_core::commit::{CommitControlPort, RepairDedup, WriteMode as Mode};
        let expected_generation = expected_generation.ok_or("checkpoint_unsupported")?;
        let repair = self.repair.as_ref().ok_or("checkpoint_unsupported")?;
        let (pipeline_id, identity, dataset) = (
            repair.pipeline_id.clone(),
            repair.identity.clone(),
            repair.dataset.clone(),
        );
        let state = self.streams.get(&index).ok_or("checkpoint_unsupported")?;
        if state.mode != Mode::Append {
            return Err("checkpoint_unsupported");
        }
        let staged = state.rows;
        let stream_key = state.descriptor.stream_key.clone();
        let source_mode = state.descriptor.source_mode;
        let cursor = state.descriptor.cursor_field.clone();
        let table_name = state.target.clone();
        let keys = if window.dedup == RepairDedup::None {
            Vec::new()
        } else {
            crate::repair::key_columns(&self.columns, &state.descriptor.primary_key_paths)
                .ok_or("primary_key_schema_mismatch")?
        };
        let (stage_name, target_name) = (state.stage.clone(), state.target.clone());
        if !self.contexts.contains_key(&stream_key) {
            return Err("record_context_missing");
        }
        // The stream table exists, carries this stream's mark and has every column this run
        // writes. That is DDL, which Snowflake commits at once, so it runs before the window's
        // transaction and removes no data.
        if !self.tables_prepared {
            self.prepare_tables(IO).map_err(|_| "tables_unavailable")?;
            self.tables_prepared = true;
        }
        let (target, stage) = {
            let session = self.db.lock().map_err(|_| "database_lock_failed")?;
            (
                session
                    .qualified(&target_name)
                    .map_err(|_| "destination_invalid")?,
                session
                    .qualified(&stage_name)
                    .map_err(|_| "destination_invalid")?,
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
            )?;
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
                project: crate::control::SNOWFLAKE_DESTINATION_TYPE.into(),
                dataset,
                table: table_name,
            },
            mode: Mode::Append,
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
                        statements.push(
                            crate::repair::insert_staged_sql(&target, &stage, columns, fence)
                                .map_err(invalid)?,
                        );
                    }
                    RepairDedup::SkipExisting | RepairDedup::WhenChanged => {
                        if dedup == RepairDedup::WhenChanged {
                            statements.push(
                                crate::repair::delete_changed_sql(
                                    &target, &stage, columns, &keys, fence,
                                )
                                .map_err(invalid)?,
                            );
                        }
                        statements.push(
                            crate::repair::insert_absent_sql(
                                &target, &stage, columns, &keys, fence,
                            )
                            .map_err(invalid)?,
                        );
                    }
                }
                statements.push(format!("DELETE FROM {stage} WHERE {fence}"));
            }
            Ok(statements)
        })
        .map_err(|_| "statement_invalid")?;
        let sent = self
            .db
            .lock()
            .map_err(|_| "database_lock_failed")?
            .request(&statements, Duration::from_secs(600));
        match sent {
            Ok(()) => {}
            // A statement failed, so the request ended before `COMMIT`: nothing was written.
            Err(error) if certainly_failed(&error) => return Err("database_commit_failed"),
            // No answer. The pointer row says whether the transaction landed.
            Err(_) => {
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

    fn insert_sql(&self, stage: &str) -> Result<String> {
        let expressions = self
            .columns
            .iter()
            .enumerate()
            .map(|(index, column)| column.kind.select_expression(&format!("c{index}")))
            .collect::<Vec<_>>()
            .join(", ");
        if self.repair.is_some() {
            // The position of a row in the extraction: the bound start of the batch plus the row's
            // index in the array.
            return Ok(format!(
                "INSERT INTO {stage} ({}, {}) SELECT {expressions}, ? + v.INDEX FROM TABLE(FLATTEN(INPUT => PARSE_JSON(?))) AS v",
                column_list(&self.columns)?,
                quote_ident(crate::repair::STAGE_ORDINAL).map_err(|_| STORAGE)?
            ));
        }
        Ok(format!(
            "INSERT INTO {stage} ({}) SELECT {expressions} FROM TABLE(FLATTEN(INPUT => PARSE_JSON(?))) AS v",
            column_list(&self.columns)?
        ))
    }
}

/// A contract cell as the JSON value its column's kind takes.
fn cell_value(cell: Cell) -> Value {
    match cell {
        Cell::Text(text) => Value::String(text),
        Cell::Timestamp(at) => Value::String(at.to_rfc3339()),
        Cell::Integer(number) => number.map_or(Value::Null, Value::from),
        Cell::Json(text) => serde_json::from_str(&text).unwrap_or(Value::Null),
    }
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
    ) -> std::result::Result<runnel_core::execution::RepairWindowCommitted, ExecutionError> {
        self.commit_repair(stream_index, window, expected_generation, now)
            .map_err(|_| ExecutionError::CheckpointCommit)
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
        let mut session = self.db.lock().map_err(|_| ExecutionError::Sink)?;
        let stage = session
            .qualified(&stream.stage)
            .map_err(|_| ExecutionError::Sink)?;
        let sql = self.insert_sql(&stage).map_err(|_| ExecutionError::Sink)?;
        let repair = self.repair.is_some();
        let first_row = stream.rows;
        let mut sent = 0u64;
        let mut send = |batch: &mut Vec<String>| {
            let text = format!("[{}]", batch.join(","));
            let values = if repair {
                vec![
                    BindParam::fixed(
                        i64::try_from(first_row.saturating_add(sent))
                            .map_err(|_| ExecutionError::Sink)?,
                    ),
                    BindParam::text(text),
                ]
            } else {
                vec![BindParam::text(text)]
            };
            sent += batch.len() as u64;
            batch.clear();
            session
                .query(&sql, &values, IO)
                .map(|_| ())
                .map_err(|_| ExecutionError::Sink)
        };
        let mut batch = Vec::new();
        let mut bytes = 0usize;
        let mut digest = 0u128;
        for (offset_in_page, record) in records.iter().enumerate() {
            let object = record.as_object().ok_or(ExecutionError::Sink)?;
            // The payload is the whole record, and the control columns come from the contract.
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
            let mut generated = control
                .cells()
                .into_iter()
                .map(|(column, cell)| (column.name, cell_value(cell)))
                .collect::<BTreeMap<_, _>>();
            generated.insert(PAYLOAD_COLUMN, Value::String(control.payload.clone()));
            let raw_id = generated
                .get(RAW_ID_COLUMN)
                .and_then(Value::as_str)
                .ok_or(ExecutionError::Sink)?;
            digest += u128::from(row_digest(&control.payload, raw_id));
            let mut row = Map::new();
            for (position, column) in self.columns.iter().enumerate() {
                let decoded;
                let value = match column.origin {
                    Origin::Contract => generated.get(column.name.as_str()),
                    Origin::Declared => object.get(&column.name),
                }
                .unwrap_or(&Value::Null);
                let value = if column.origin == Origin::Declared
                    && stream.encoded.contains(&column.name)
                    && !value.is_null()
                {
                    decoded = serde_json::from_str(value.as_str().ok_or(ExecutionError::Sink)?)
                        .map_err(|_| ExecutionError::Sink)?;
                    &decoded
                } else {
                    value
                };
                // A null has no key: the statement reads an absent key as SQL NULL.
                if let Some(encoded) = column
                    .kind
                    .encode(value)
                    .map_err(|_| ExecutionError::Sink)?
                {
                    row.insert(format!("c{position}"), encoded);
                }
            }
            let text = Value::Object(row).to_string();
            if text.len() > self.batch_bytes || self.batch_records == 0 {
                return Err(ExecutionError::Budget);
            }
            if !batch.is_empty()
                && (batch.len() >= self.batch_records || bytes > self.batch_bytes - text.len())
            {
                send(&mut batch)?;
                bytes = 0;
            }
            bytes += text.len();
            batch.push(text);
        }
        if !batch.is_empty() {
            send(&mut batch)?;
        }
        drop(session);
        let stream = self.streams.get_mut(&index).ok_or(ExecutionError::Sink)?;
        stream.rows = stream.rows.saturating_add(records.len() as u64);
        stream.digest += digest;
        Ok(())
    }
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
