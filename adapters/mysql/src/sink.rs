use crate::config::Config;
use crate::control::{IO, OBJECTS, Result, STORAGE, Shared};
use crate::refusal;
use crate::sql::{self, Column, quote};
use mysql_async::{Params, Value as Parameter};
use runnel_core::commit::{CommitError, ExternalCommittedOutput, ExternalTableRef, WriteMode};
use runnel_core::destinations::is_deduplicated;
use runnel_core::execution::{
    DestinationRecordSink, ExecutionError, ExecutionPlan, RecordSink, SelectedStreamDescriptor,
};
use runnel_core::schema_drift::{Change, DriftClass};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

pub(crate) struct Sink {
    pub db: Shared,
    pub columns: Vec<Column>,
    /// The durable context of each stream, by stream key: the source of the contract columns.
    contexts: BTreeMap<String, runnel_core::mapping::RecordContext>,
    pub streams: BTreeMap<usize, Stream>,
    keyed: bool,
    batch_bytes: usize,
    batch_records: usize,
    pub windows_remaining: bool,
    pub partition_states_evicted: usize,
    pub source_schema_observations:
        BTreeMap<usize, runnel_core::execution::SourceSchemaObservation>,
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
    database: String,
    identity: runnel_core::mapping::OutputIdentity,
    pipeline_id: String,
}

/// The longest one statement of a repair window may run.
const REPAIR_STATEMENT: Duration = Duration::from_secs(600);

pub(crate) struct Stream {
    pub descriptor: SelectedStreamDescriptor,
    pub target: String,
    pub stage: String,
    /// What the table comment says about the pipeline and stream that own the table.
    pub marker: String,
    pub rows: u64,
    encoded: BTreeSet<String>,
    cursor: Option<runnel_core::dedup::CursorColumn>,
    /// The cursor field the schema requires on every record, and whether it may be null.
    required_cursor: Option<bool>,
}

/// The table of one stream, as the sink names it.
pub(crate) fn table_name(config: &Config, stream_key: &str) -> Option<String> {
    let stem = match serde_json::from_str::<(Option<String>, String)>(stream_key) {
        Ok((Some(namespace), name)) => format!("{namespace}_{name}"),
        Ok((None, name)) => name,
        Err(_) => stream_key.to_owned(),
    };
    let target = format!("{}_{stem}", config.prefix);
    (sql::valid_identifier(&target) && !target.contains(['.', '/', '\\'])).then_some(target)
}

pub(crate) fn overwrites(mode: WriteMode) -> bool {
    matches!(mode, WriteMode::Overwrite | WriteMode::OverwriteDeduped)
}

impl Sink {
    pub fn new(db: Shared, config: &Config, plan: &ExecutionPlan, pipeline: &str) -> Result<Self> {
        let columns = sql::columns(&config.schema)?;
        let keyed = is_deduplicated(config.mode);
        let mut streams = BTreeMap::new();
        let mut table_names = BTreeSet::new();
        for descriptor in plan.selected_stream_descriptors() {
            let index = descriptor.source_index;
            let stem =
                match serde_json::from_str::<(Option<String>, String)>(&descriptor.stream_key) {
                    Ok((Some(namespace), name)) => format!("{namespace}_{name}"),
                    Ok((None, name)) => name,
                    Err(_) => descriptor.stream_key.clone(),
                };
            let target = format!("{}_{stem}", config.prefix);
            if !sql::valid_identifier(&target) || target.contains(['.', '/', '\\']) {
                refusal::note("table_name_invalid");
                return Err(CommitError::InvalidPreparedOutput);
            }
            if target
                .to_ascii_lowercase()
                .starts_with(runnel_core::mapping::RUNNEL_COLUMN_PREFIX)
                || target.eq_ignore_ascii_case(OBJECTS)
                || !table_names.insert(target.to_lowercase())
            {
                refusal::note("table_name_conflict");
                return Err(CommitError::InvalidPreparedOutput);
            }
            let stage = format!("_runnel_stage_{index}");
            let key_policy = if keyed {
                if descriptor.primary_key_paths.is_empty() {
                    refusal::note("key_policy_conflict");
                    return Err(CommitError::InvalidPreparedOutput);
                }
                serde_json::to_string(&(&descriptor.primary_key_paths, &descriptor.cursor_field))
                    .map_err(|_| CommitError::InvalidPreparedOutput)?
            } else {
                "unkeyed".into()
            };
            let owner = crate::digest(format!("{pipeline}:{}", descriptor.stream_key));
            let policy = crate::digest(key_policy);
            let marker = format!("runnel-mysql-v1-{owner}-{policy}");
            let cursor = descriptor.cursor_field.as_ref().and_then(|field| {
                runnel_core::dedup::declared_cursor(&config.schema, field).map(|kind| {
                    runnel_core::dedup::CursorColumn {
                        field: field.clone(),
                        kind,
                    }
                })
            });
            if keyed && descriptor.cursor_field.is_some() && cursor.is_none() {
                refusal::note("cursor_type_invalid");
                return Err(CommitError::InvalidPreparedOutput);
            }
            let required_cursor = descriptor
                .cursor_field
                .as_ref()
                .filter(|field| {
                    keyed
                        && cursor.is_some()
                        && config
                            .schema
                            .get("required")
                            .and_then(Value::as_array)
                            .is_some_and(|required| required.iter().any(|name| name == *field))
                })
                .map(|field| runnel_core::dedup::cursor_allows_null(&config.schema, field));
            let encoded = columns
                .iter()
                .filter(|column| {
                    plan.mapper_of(index)
                        .is_some_and(|mapper| mapper.json_encoded(&column.name))
                })
                .map(|column| column.name.clone())
                .collect();
            // A repair that compares keys picks, among the window's rows of one key, the one
            // extracted last, so its staging table keeps the position of each row.
            let ordinal = plan
                .repair()
                .is_some_and(|repair| repair.dedup.compares_keys());
            db.lock().map_err(|_| STORAGE)?.text(
                &sql::create_with_ordinal(&stage, &columns, keyed, true, ordinal, ""),
                IO,
            )?;
            streams.insert(
                index,
                Stream {
                    descriptor,
                    target,
                    stage,
                    marker,
                    rows: 0,
                    encoded,
                    cursor,
                    required_cursor,
                },
            );
        }
        let resources = plan.resources();
        let column_limit = 65_535 / (columns.len() + 2);
        Ok(Self {
            db,
            columns,
            contexts: BTreeMap::new(),
            streams,
            keyed,
            batch_bytes: resources.batch_bytes.min(1024 * 1024),
            batch_records: resources.batch_records.min(column_limit),
            windows_remaining: false,
            partition_states_evicted: 0,
            source_schema_observations: BTreeMap::new(),
            repair: plan.repair().map(|_| RepairCommit {
                database: config.database.clone(),
                identity: config
                    .identity()
                    .unwrap_or(runnel_core::mapping::OutputIdentity {
                        schema: String::new(),
                        format: String::new(),
                    }),
                pipeline_id: pipeline.to_owned(),
            }),
            window_checkpoints: false,
            require_keys: plan
                .repair()
                .is_some_and(|repair| repair.dedup.compares_keys()),
        })
    }

    /// The key columns a repair of `dedup` compares: every path of the stream's primary key must be
    /// one declared column that holds a scalar.
    fn repair_key_columns(&self, stream: &Stream) -> Result<Vec<String>> {
        let paths = &stream.descriptor.primary_key_paths;
        if paths.is_empty() {
            return Err(CommitError::InvalidPreparedOutput);
        }
        paths
            .iter()
            .map(|path| match path.as_slice() {
                [name]
                    if self.columns.iter().any(|column| {
                        &column.name == name
                            && !matches!(column.kind, sql::Kind::Json | sql::Kind::Null)
                    }) && !stream.encoded.contains(name) =>
                {
                    Ok(name.clone())
                }
                _ => Err(CommitError::InvalidPreparedOutput),
            })
            .collect()
    }

    /// `commit_granularity: window`: the run reads datetime windows on demand, as many as its
    /// limits hold, and the run's commit publishes them with the cursor at the end of the last.
    pub fn with_window_checkpoints(mut self, enabled: bool) -> Self {
        self.window_checkpoints = enabled;
        self
    }

    /// Commit one window of a repair in one InnoDB transaction: the rows, as the repair's
    /// deduplication says, and the repair's progress in the commit pointer. The tables are made
    /// ready before it, because MySQL commits DDL at once.
    fn commit_repair(
        &mut self,
        index: usize,
        window: &runnel_core::execution::RepairWindowCommit<'_>,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<runnel_core::execution::RepairWindowCommitted> {
        use runnel_core::commit::RepairDedup;
        let expected = expected_generation.ok_or(CommitError::InvalidPreparedOutput)?;
        let repair = self
            .repair
            .as_ref()
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let (database, identity, pipeline_id) = (
            repair.database.clone(),
            repair.identity.clone(),
            repair.pipeline_id.clone(),
        );
        let stream = self
            .streams
            .get(&index)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let (stream_key, target, staged, stage, source_mode) = (
            stream.descriptor.stream_key.clone(),
            stream.target.clone(),
            stream.rows,
            stream.stage.clone(),
            stream.descriptor.source_mode,
        );
        let keys = if window.dedup == RepairDedup::Replace {
            Vec::new()
        } else {
            self.repair_key_columns(stream)?
        };
        let cursor = stream.descriptor.cursor_field.clone();
        let cursor_kind = cursor.as_ref().and_then(|field| {
            self.columns
                .iter()
                .find(|column| &column.name == field)
                .map(|column| column.kind)
        });
        if !self.contexts.contains_key(&stream_key) {
            return Err(CommitError::InvalidPreparedOutput);
        }
        self.prepare_tables(&BTreeMap::new(), REPAIR_STATEMENT)?;
        let path = runnel_core::commit::pointer_path(&pipeline_id);
        let mut db = self.db.lock().map_err(|_| STORAGE)?;
        db.text("START TRANSACTION", REPAIR_STATEMENT)?;
        let result = (|| -> Result<(runnel_core::commit::CommitPointer, Vec<u8>, runnel_core::execution::RepairWindowCommitted)> {
            let rows: Vec<(u64, Vec<u8>)> = db.query(
                "SELECT generation, bytes FROM runnel_control_objects WHERE path = ? AND generation = ? FOR UPDATE",
                (&path, expected),
                REPAIR_STATEMENT,
            )?;
            let [(generation, bytes)] = rows.as_slice() else {
                return Err(CommitError::FencedOwner);
            };
            let mut counts = window.counts;
            counts.rows_written = 0;
            if staged > 0 {
                let inserted = match window.dedup {
                    // An `append_deduped` stream's stage carries the key and the rank a live run's
                    // does: the same statement merges the window, so the row with the greatest
                    // cursor value stays and a tie goes to the row extracted last. Rows of keys
                    // the window does not hold stay as they are.
                    RepairDedup::Replace | RepairDedup::Merge if self.keyed => {
                        db.text(
                            &sql::move_rows(&stage, &target, &self.columns, true, true),
                            REPAIR_STATEMENT,
                        )?;
                        staged
                    }
                    RepairDedup::Replace | RepairDedup::Merge => {
                        let cursor = cursor.as_deref().ok_or(CommitError::InvalidPreparedOutput)?;
                        let kind = cursor_kind.ok_or(CommitError::InvalidPreparedOutput)?;
                        db.text(
                            &sql::repair_delete_window(&target, cursor, kind, window.begin, window.end)?,
                            REPAIR_STATEMENT,
                        )?;
                        db.text(
                            &sql::move_rows(&stage, &target, &self.columns, false, false),
                            REPAIR_STATEMENT,
                        )?
                    }
                    RepairDedup::SkipExisting | RepairDedup::WhenChanged => {
                        if window.dedup == RepairDedup::WhenChanged {
                            db.text(
                                &sql::repair_delete_changed(&stage, &target, &keys),
                                REPAIR_STATEMENT,
                            )?;
                        }
                        db.text(
                            &sql::repair_insert_absent(&stage, &target, &self.columns, &keys),
                            REPAIR_STATEMENT,
                        )?
                    }
                };
                counts.rows_written = inserted;
                let kept_out = staged.saturating_sub(inserted);
                match window.dedup {
                    RepairDedup::Replace | RepairDedup::Merge => {}
                    RepairDedup::SkipExisting => counts.rows_skipped_existing += kept_out,
                    RepairDedup::WhenChanged => counts.rows_skipped_unchanged += kept_out,
                }
                db.text(&format!("DELETE FROM {}", quote(&stage)), REPAIR_STATEMENT)?;
            }
            let output = ExternalCommittedOutput {
                stream: stream_key.clone(),
                identity: identity.clone(),
                target: ExternalTableRef {
                    project: crate::DESTINATION_TYPE.into(),
                    dataset: database.clone(),
                    table: target.clone(),
                },
                mode: WriteMode::Append,
                source_mode,
                records: staged,
                evolution: None,
            };
            let progress = runnel_core::commit::RepairProgress {
                repair_id: window.repair_id.to_owned(),
                done_through: window.done_through,
                windows: window.windows,
                counts,
            };
            let moved = runnel_core::commit::external_repair_window_pointer(
                *generation,
                bytes,
                expected,
                &output,
                &progress,
                now(),
            )?;
            let Some((pointer, next_bytes)) = moved else {
                return Ok((
                    runnel_core::commit::CommitPointer::default(),
                    Vec::new(),
                    runnel_core::execution::RepairWindowCommitted {
                        generation: None,
                        counts,
                    },
                ));
            };
            if crate::control::update_pointer(
                &mut db,
                &path,
                *generation,
                next_bytes,
                REPAIR_STATEMENT,
            )? != 1
            {
                return Err(CommitError::ConcurrentModification);
            }
            Ok((
                pointer,
                Vec::new(),
                runnel_core::execution::RepairWindowCommitted {
                    generation: Some(generation + 1),
                    counts,
                },
            ))
        })();
        let (pointer, _, committed) = match result {
            Ok(done) => done,
            Err(error) => {
                let _ = db.text("ROLLBACK", IO);
                return Err(error);
            }
        };
        if committed.generation.is_none() {
            let _ = db.text("ROLLBACK", IO);
            return Ok(committed);
        }
        let next_context = match pointer.active_run.as_ref() {
            Some(active) if staged > 0 => runnel_core::commit::record_context_in(
                &pointer,
                &pipeline_id,
                &active.run_id,
                &active.attempt_id,
                &stream_key,
            )?,
            _ => None,
        };
        db.commit()?;
        drop(db);
        if let Some(stream) = self.streams.get_mut(&index) {
            stream.rows = 0;
        }
        if let Some(next) = next_context {
            self.contexts.insert(stream_key, next);
        }
        Ok(committed)
    }

    /// Make every stream table fit the record schema, or refuse. This is DDL, which MySQL commits
    /// at once, so it runs before the publication transaction and nothing here removes data.
    ///
    /// * A table that is absent is created and marked, in its comment, with the pipeline and the
    ///   stream that own it and the key policy it was built for.
    /// * A table that exists must carry exactly that mark: another pipeline's table, one the
    ///   destination did not make, or one built for another key policy is never written.
    /// * A column the schema declares and the table lacks is added, nullable. A column whose type
    ///   differs is refused; nothing is dropped. The one exception is a widening the schema drift
    ///   policy approved (`changes`, by stream index): when [`sql::widens`] holds for the pair of
    ///   types, the column is changed to the wider type and the server converts every value.
    pub fn prepare_tables(
        &self,
        changes: &BTreeMap<usize, Vec<Change>>,
        timeout: Duration,
    ) -> Result<()> {
        let mut db = self.db.lock().map_err(|_| STORAGE)?;
        for (index, stream) in &self.streams {
            match db.table(&stream.target)? {
                None => {
                    db.text(
                        &sql::create(
                            &stream.target,
                            &self.columns,
                            self.keyed,
                            false,
                            &stream.marker,
                        ),
                        timeout,
                    )?;
                }
                Some(marker) if marker == stream.marker => {
                    let approved = changes.get(index).map_or(&[][..], Vec::as_slice);
                    self.evolve(&mut db, stream, approved, timeout)?;
                }
                Some(marker) => {
                    // The same pipeline and stream with another key policy is a conflict the
                    // user can resolve; any other mark means the table is not ours.
                    let owner = &stream.marker[..stream.marker.len() - 65];
                    refusal::note(if marker.starts_with(owner) {
                        "key_policy_conflict"
                    } else {
                        "table_not_owned"
                    });
                    return Err(CommitError::InvalidPreparedOutput);
                }
            }
        }
        Ok(())
    }

    fn evolve(
        &self,
        db: &mut crate::control::Session,
        stream: &Stream,
        changes: &[Change],
        timeout: Duration,
    ) -> Result<()> {
        let widened = |name: &str| {
            changes
                .iter()
                .any(|change| change.class == DriftClass::Widening && change.field == name)
        };
        let existing: Vec<(String, String)> = db.query(
            "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?",
            (&stream.target,),
            timeout,
        )?;
        let existing: BTreeMap<_, _> = existing.into_iter().collect();
        for column in &self.columns {
            match existing.get(&column.name) {
                // A table without a column of the output contract was not made by this build:
                // it is refused, never given the column.
                None if is_contract_column(&column.name) => {
                    refusal::note("schema_type_conflict");
                    return Err(CommitError::InvalidPreparedOutput);
                }
                None => {
                    db.text(
                        &format!(
                            "ALTER TABLE {} ADD COLUMN {} {} NULL",
                            quote(&stream.target),
                            quote(&column.name),
                            column.kind.sql()
                        ),
                        timeout,
                    )?;
                }
                Some(kind) if kind.as_str() == column.kind.sql().as_ref() => {}
                // A widening the policy approved: the column takes the wider type, and the rows
                // already in it are converted by the server. A pair that is not a lossless
                // widening of the existing column type is a conflict like any other.
                Some(kind) if widened(&column.name) && sql::widens(kind, column.kind) => {
                    db.text(&sql::modify_column(&stream.target, column), timeout)?;
                }
                Some(_) => {
                    refusal::note("schema_type_conflict");
                    return Err(CommitError::InvalidPreparedOutput);
                }
            }
        }
        Ok(())
    }

    /// Whether an overwrite would publish an empty stream.
    pub fn has_empty_stream(&self) -> bool {
        self.streams.values().any(|stream| stream.rows == 0)
    }

    /// Move the staged rows into the tables, inside the publication transaction. An overwrite first
    /// deletes every row of the table: `DELETE` is transactional in InnoDB, so a reader sees the old
    /// rows or the new rows, never neither and never both.
    pub fn move_rows(&self, mode: WriteMode, timeout: Duration) -> Result<()> {
        let mut db = self.db.lock().map_err(|_| STORAGE)?;
        for stream in self.streams.values() {
            if overwrites(mode) {
                db.text(&format!("DELETE FROM {}", quote(&stream.target)), timeout)?;
            }
            db.text(
                &sql::move_rows(
                    &stream.stage,
                    &stream.target,
                    &self.columns,
                    self.keyed,
                    !overwrites(mode),
                ),
                timeout,
            )?;
        }
        Ok(())
    }
}

/// A contract cell as the JSON value its column's kind takes.
fn cell_value(cell: runnel_core::output_contract::Cell) -> Value {
    use runnel_core::output_contract::Cell;
    match cell {
        Cell::Text(text) => Value::String(text),
        Cell::Timestamp(at) => Value::String(at.to_rfc3339()),
        Cell::Integer(number) => number.map_or(Value::Null, Value::from),
        Cell::Json(text) => serde_json::from_str(&text).unwrap_or(Value::Null),
    }
}

fn key(record: &Value, stream: &Stream) -> Option<Vec<u8>> {
    let mut parts = Vec::new();
    for path in &stream.descriptor.primary_key_paths {
        let (first, rest) = path.split_first()?;
        let root = record.get(first)?;
        let decoded;
        let root = if stream.encoded.contains(first) && !root.is_null() {
            decoded = serde_json::from_str(root.as_str()?).ok()?;
            &decoded
        } else {
            root
        };
        let value = rest
            .iter()
            .try_fold(root, |value, segment| value.get(segment))?;
        if value.is_null() {
            return None;
        }
        parts.push(value.clone());
    }
    let bytes = serde_json::to_vec(&parts).ok()?;
    (bytes.len() <= 2048).then_some(bytes)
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
            .map_err(|_| {
                refusal::note("database_commit_failed");
                ExecutionError::CheckpointCommit
            })
    }

    fn partition_states_evicted(&mut self, _stream_index: usize, count: usize) {
        self.partition_states_evicted = self.partition_states_evicted.saturating_add(count);
    }

    fn page(&mut self, index: usize, records: &[Value]) -> std::result::Result<(), ExecutionError> {
        let stream = self.streams.get_mut(&index).ok_or(ExecutionError::Sink)?;
        // A repair that compares keys refuses a record without one, with its position.
        if self.require_keys && !self.keyed {
            for (offset, record) in records.iter().enumerate() {
                if let Some(path) = runnel_core::dedup::missing_primary_key_path(
                    record,
                    &stream.descriptor.primary_key_paths,
                ) {
                    return Err(refusal::note_mapping(
                        "primary_key_missing",
                        runnel_core::dedup::primary_key_missing_error(
                            index,
                            (stream.rows as usize).saturating_add(offset),
                            path,
                        ),
                    ));
                }
            }
        }
        if let Some(allows_null) = stream.required_cursor
            && let Some(cursor) = &stream.cursor
        {
            for (offset, record) in records.iter().enumerate() {
                let value = record.get(&cursor.field);
                let valid = value.is_some()
                    && match runnel_core::dedup::cursor_value(cursor.kind, value) {
                        Ok(Some(_)) => true,
                        Ok(None) => allows_null,
                        Err(_) => false,
                    };
                if !valid {
                    return Err(refusal::note_mapping(
                        "cursor_value_missing",
                        runnel_core::dedup::required_cursor_error(
                            index,
                            (stream.rows as usize).saturating_add(offset),
                            &cursor.field,
                        ),
                    ));
                }
            }
        }
        let context = self
            .contexts
            .get(&stream.descriptor.stream_key)
            .cloned()
            .ok_or(ExecutionError::Sink)?;
        let offset = usize::try_from(context.record_offset).map_err(|_| ExecutionError::Sink)?;
        let mut db = self.db.lock().map_err(|_| ExecutionError::Sink)?;
        let mut batch = Vec::new();
        let mut count = 0;
        let mut bytes = 0;
        let execute = |db: &mut crate::control::Session, batch, count| {
            db.exec(
                &sql::insert_batch(&stream.stage, &self.columns, self.keyed, count),
                Params::Positional(batch),
                IO,
            )
            .map_err(|_| ExecutionError::Sink)
        };
        for (offset_in_page, record) in records.iter().enumerate() {
            let Some(object) = record.as_object() else {
                refusal::note("value_refused");
                return Err(ExecutionError::Sink);
            };
            // The payload is the whole record, and the control columns come from the contract.
            let canonical = runnel_core::output_contract::canonical_json(record).map_err(|_| {
                refusal::note("value_refused");
                ExecutionError::Sink
            })?;
            let record_index = (stream.rows as usize)
                .checked_add(offset)
                .and_then(|position| position.checked_add(offset_in_page))
                .ok_or(ExecutionError::Sink)?;
            let control = runnel_core::output_contract::ControlValues::derive(
                &runnel_core::output_contract::RowInput {
                    context: Some(&context),
                    stream_index: index,
                    record_index,
                    canonical: &canonical,
                    content_identity: false,
                    extracted_at: context.extracted_at,
                    changes: &[],
                },
            )
            .map_err(|error| refusal::note_mapping("metadata_invalid", error))?;
            let mut generated = control
                .cells()
                .into_iter()
                .map(|(column, cell)| (column.name, cell_value(cell)))
                .collect::<BTreeMap<_, _>>();
            generated.insert(sql::PAYLOAD, Value::String(control.payload.clone()));
            let mut row = Vec::new();
            for column in &self.columns {
                let generated_value = generated.get(column.name.as_str());
                let value = generated_value
                    .unwrap_or_else(|| object.get(&column.name).unwrap_or(&Value::Null));
                let decoded;
                let value = if generated_value.is_none()
                    && stream.encoded.contains(&column.name)
                    && !value.is_null()
                {
                    decoded = serde_json::from_str(value.as_str().ok_or_else(|| {
                        refusal::note("value_refused");
                        ExecutionError::Sink
                    })?)
                    .map_err(|_| {
                        refusal::note("value_refused");
                        ExecutionError::Sink
                    })?;
                    &decoded
                } else {
                    value
                };
                row.push(column.kind.parameter(value).map_err(|_| {
                    refusal::note("value_refused");
                    ExecutionError::Sink
                })?);
            }
            if self.keyed {
                let position = (stream.rows as usize).saturating_add(offset_in_page);
                let key = key(record, stream).ok_or_else(|| {
                    let path = runnel_core::dedup::missing_primary_key_path(
                        record,
                        &stream.descriptor.primary_key_paths,
                    );
                    path.map_or_else(
                        || {
                            refusal::note("value_refused");
                            ExecutionError::Sink
                        },
                        |path| {
                            refusal::note_mapping(
                                "primary_key_missing",
                                runnel_core::dedup::primary_key_missing_error(
                                    index, position, path,
                                ),
                            )
                        },
                    )
                })?;
                let rank = stream
                    .cursor
                    .as_ref()
                    .map(|cursor| {
                        runnel_core::dedup::cursor_value(cursor.kind, record.get(&cursor.field))
                    })
                    .transpose()?
                    .flatten();
                row.push(Parameter::Bytes(key));
                row.push(rank.map_or(Parameter::NULL, Parameter::Int));
            }
            let size = row
                .iter()
                .map(|value| match value {
                    Parameter::Bytes(bytes) => bytes.len().saturating_add(32),
                    _ => 32,
                })
                .sum::<usize>();
            if size > self.batch_bytes || self.batch_records == 0 {
                return Err(ExecutionError::Budget);
            }
            if count > 0 && (count >= self.batch_records || bytes > self.batch_bytes - size) {
                execute(&mut db, std::mem::take(&mut batch), count)?;
                count = 0;
                bytes = 0;
            }
            batch.extend(row);
            count += 1;
            bytes += size;
        }
        if count > 0 {
            execute(&mut db, batch, count)?;
        }
        stream.rows = stream.rows.saturating_add(records.len() as u64);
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

/// Whether `name` is the payload or a control column of the output contract.
fn is_contract_column(name: &str) -> bool {
    name == sql::PAYLOAD
        || runnel_core::output_contract::CONTROL_COLUMNS
            .iter()
            .any(|column| column.name == name)
}
