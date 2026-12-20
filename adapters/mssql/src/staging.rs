//! Each run has one session, one temporary table per stream and no durable staging.
use std::{borrow::Cow, collections::BTreeMap};

use runnel_core::commit::{CommitError, CursorCheckpoint, WriteMode};
use runnel_core::execution::{
    DestinationBufferMetrics, DestinationRecordSink, ExecutionError, RecordSink,
    SelectedStreamDescriptor,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tiberius::{ColumnData, TokenRow};

use crate::DestinationConfig;
use crate::control::{CONTROL_TABLE, Connector, OWNERS_TABLE, Session, TIMEOUT};
use crate::refusal;
use crate::sql::{Column, columns, move_rows, quote};

#[cfg(test)]
#[path = "staging_tests.rs"]
mod tests;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Layout {
    pub(crate) stream: String,
    pub(crate) columns: Vec<Column>,
    primary_key: Vec<Vec<String>>,
    cursor: Option<String>,
}

impl Layout {
    /// The text of the layout a table was registered with, with each column of `renames` under its
    /// new name; `None` when the text names no column to rename, holds the new name as well, or is
    /// not a layout. A run compares the registered layout with its own and refuses a table whose
    /// registered columns are not all in it, so the registration follows the column.
    pub(crate) fn renamed(text: &str, renames: &[(&str, &str)]) -> Option<String> {
        let mut layout = serde_json::from_str::<Self>(text).ok()?;
        let mut changed = false;
        for (from, to) in renames {
            if layout.columns.iter().any(|column| column.name == *to) {
                continue;
            }
            for column in layout
                .columns
                .iter_mut()
                .filter(|column| column.name == *from)
            {
                column.name = (*to).to_owned();
                changed = true;
            }
        }
        changed
            .then(|| serde_json::to_string(&layout).ok())
            .flatten()
    }
}

pub(crate) struct Stage {
    name: String,
    pub(crate) target: String,
    pub(crate) count: i64,
    pub(crate) mode: WriteMode,
    pub(crate) layout: Layout,
    required_cursor: Option<(String, bool)>,
    source_mode: runnel_core::commit::SourceSyncMode,
    /// The cursor field of the stream, which a repair that replaces rows by their cursor reads.
    repair_cursor: Option<String>,
    /// The primary key a repair that compares keys requires on every record: the layout keeps the
    /// key only for a deduplicating destination, and a repair changes no layout.
    repair_keys: Vec<Vec<String>>,
}

type SinkResult<T> = Result<T, ExecutionError>;

pub(crate) struct Staging {
    pub(crate) session: Session,
    pub(crate) tables: BTreeMap<usize, Stage>,
    pub(crate) buffer: DestinationBufferMetrics,
    /// The durable context of each stream, by stream key: the source of the contract columns.
    contexts: BTreeMap<String, runnel_core::mapping::RecordContext>,
    connector: Connector,
    /// Set for a repair run: each window commits its rows and the repair's progress in one
    /// transaction.
    repair: Option<RepairCommit>,
    /// `commit_granularity: window`: the run reads datetime windows on demand and publishes
    /// those it read with the run, one transaction (no publication per window).
    window_checkpoints: bool,
}

/// What a repair run's sink needs to commit a window.
struct RepairCommit {
    settings: DestinationConfig,
    pipeline_id: String,
}

/// The longest one statement of a repair window may run.
const REPAIR_STATEMENT: std::time::Duration = std::time::Duration::from_secs(600);

impl Staging {
    pub(crate) fn new(
        settings: &DestinationConfig,
        connector: Connector,
        streams: &[SelectedStreamDescriptor],
        buffer_limit: usize,
    ) -> Result<Self, CommitError> {
        let columns = columns(&settings.schema)?;
        let mut session = Session::new(connector.clone())?;
        let mut tables = BTreeMap::new();
        for stream in streams {
            let mode = settings
                .mode_for_source(stream.source_mode)
                .map_err(|_| CommitError::InvalidPreparedOutput)?;
            let target = settings.table_name(&stream.stream_key);
            if quote(&target).is_err() {
                refusal::note("table_name_invalid");
                return Err(CommitError::InvalidPreparedOutput);
            }
            if [CONTROL_TABLE, OWNERS_TABLE]
                .iter()
                .any(|name| name.eq_ignore_ascii_case(&target))
                || tables
                    .values()
                    .any(|stage: &Stage| stage.target.eq_ignore_ascii_case(&target))
            {
                refusal::note("table_name_conflict");
                return Err(CommitError::InvalidPreparedOutput);
            }
            let dedup = settings.deduplicates();
            if dedup && stream.primary_key_paths.is_empty() {
                refusal::note("write_mode_unsupported");
                return Err(CommitError::InvalidPreparedOutput);
            }
            if dedup
                && stream
                    .primary_key_paths
                    .iter()
                    .any(|path| !crate::sql::is_key_path(&columns, path))
            {
                refusal::note("key_policy_conflict");
                return Err(CommitError::InvalidPreparedOutput);
            }
            let name = format!("#runnel_stage_{}", stream.source_index);
            session.batch(
                &format!(
                    "CREATE TABLE {name} ([ordinal] bigint NOT NULL, [fields] nvarchar(max) NOT NULL);"
                ),
                TIMEOUT,
            )?;
            tables.insert(
                stream.source_index,
                Stage {
                    name,
                    target,
                    count: 0,
                    mode,
                    repair_keys: Vec::new(),
                    source_mode: stream.source_mode,
                    repair_cursor: stream.cursor_field.clone(),
                    required_cursor: stream
                        .cursor_field
                        .as_ref()
                        .filter(|field| {
                            dedup
                                && settings.schema["required"]
                                    .as_array()
                                    .is_some_and(|required| {
                                        required.iter().any(|name| name.as_str() == Some(field))
                                    })
                        })
                        .map(|field| {
                            (
                                field.clone(),
                                runnel_core::dedup::cursor_allows_null(&settings.schema, field),
                            )
                        }),
                    layout: Layout {
                        stream: stream.stream_key.clone(),
                        columns: columns.clone(),
                        primary_key: if dedup {
                            stream.primary_key_paths.clone()
                        } else {
                            Vec::new()
                        },
                        cursor: if dedup {
                            stream.cursor_field.clone()
                        } else {
                            None
                        },
                    },
                },
            );
        }
        Ok(Self {
            session,
            tables,
            buffer: DestinationBufferMetrics {
                limit_bytes: buffer_limit,
                ..Default::default()
            },
            contexts: BTreeMap::new(),
            connector,
            repair: None,
            window_checkpoints: false,
        })
    }

    /// `commit_granularity: window`: the run reads datetime windows on demand, as many as its
    /// limits hold, and the run's commit publishes them with the cursor at the end of the last.
    pub(crate) fn with_window_checkpoints(mut self, enabled: bool) -> Self {
        self.window_checkpoints = enabled;
        self
    }

    /// Commit each window of a repair in one SQL Server transaction: the rows, as the repair's
    /// deduplication says, and the repair's progress in the commit pointer. `compares_keys` is set
    /// for a repair that deduplicates, which refuses a record without a primary key.
    pub(crate) fn with_repair(
        mut self,
        settings: &DestinationConfig,
        pipeline_id: &str,
        compares_keys: bool,
        streams: &[SelectedStreamDescriptor],
    ) -> Self {
        self.repair = Some(RepairCommit {
            settings: settings.clone(),
            pipeline_id: pipeline_id.to_owned(),
        });
        if compares_keys {
            for stream in streams {
                if let Some(stage) = self.tables.get_mut(&stream.source_index) {
                    stage.repair_keys = stream.primary_key_paths.clone();
                }
            }
        }
        self
    }

    fn commit_repair(
        &mut self,
        index: usize,
        window: &runnel_core::execution::RepairWindowCommit<'_>,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<runnel_core::execution::RepairWindowCommitted, CommitError> {
        use crate::control::Control;
        use runnel_core::commit::RepairDedup;
        let expected = expected_generation.ok_or(CommitError::InvalidPreparedOutput)?;
        let repair = self
            .repair
            .as_ref()
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let (settings, pipeline_id) = (repair.settings.clone(), repair.pipeline_id.clone());
        let stage = self
            .tables
            .get(&index)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        if !matches!(stage.mode, WriteMode::Append | WriteMode::AppendDeduped) {
            return Err(CommitError::InvalidPreparedOutput);
        }
        let stream_key = stage.layout.stream.clone();
        if !self.contexts.contains_key(&stream_key) {
            return Err(CommitError::InvalidPreparedOutput);
        }
        let keys = if window.dedup == RepairDedup::Replace {
            Vec::new()
        } else {
            stage
                .repair_keys
                .iter()
                .map(|path| match path.as_slice() {
                    [name] => Ok(name.clone()),
                    _ => Err(CommitError::InvalidPreparedOutput),
                })
                .collect::<Result<Vec<_>, _>>()?
        };
        // The pointer, the table and the stage are one session's transaction.
        let placeholder = Session::new(self.connector.clone())?;
        let session = std::mem::replace(&mut self.session, placeholder);
        let mut tx = Control::new(session, &settings.target_schema, true)?;
        let outcome = (|| {
            tx.session.batch(
                "SET XACT_ABORT ON; SET TRANSACTION ISOLATION LEVEL READ COMMITTED; BEGIN TRANSACTION;",
                REPAIR_STATEMENT,
            )?;
            let path = runnel_core::commit::pointer_path(&pipeline_id);
            let current =
                runnel_core::commit::CommitControlPort::read(&mut tx, &path, REPAIR_STATEMENT)?
                    .ok_or(CommitError::InvalidPointer)?;
            if current.generation != expected {
                return Err(CommitError::FencedOwner);
            }
            let target = stage.prepare_target(&mut tx.session, &settings, &pipeline_id)?;
            let mut counts = window.counts;
            counts.rows_written = 0;
            let staged = u64::try_from(stage.count).map_err(|_| CommitError::StoreFailure)?;
            if staged > 0 {
                let columns = &stage.layout.columns;
                let written = |row: Option<tiberius::Row>| -> Result<u64, CommitError> {
                    let count: i32 = row
                        .ok_or(CommitError::StoreFailure)?
                        .try_get(0)
                        .map_err(|_| CommitError::StoreFailure)?
                        .ok_or(CommitError::StoreFailure)?;
                    u64::try_from(count).map_err(|_| CommitError::StoreFailure)
                };
                let inserted = match window.dedup {
                    // An `append_deduped` stream's window goes through the statement a live run
                    // merges its rows with: the row with the greatest cursor value stays, a tie
                    // goes to the row extracted last, and rows of keys the window does not hold
                    // stay as they are.
                    RepairDedup::Replace | RepairDedup::Merge
                        if stage.mode == WriteMode::AppendDeduped =>
                    {
                        tx.session.batch(
                            &move_rows(
                                &target,
                                &stage.name,
                                columns,
                                WriteMode::AppendDeduped,
                                stage.layout.cursor.as_deref(),
                                &stage
                                    .layout
                                    .primary_key
                                    .iter()
                                    .map(|path| path[0].clone())
                                    .collect::<Vec<_>>(),
                            )?,
                            REPAIR_STATEMENT,
                        )?;
                        staged
                    }
                    RepairDedup::Replace | RepairDedup::Merge => {
                        let cursor = stage
                            .layout
                            .cursor
                            .as_deref()
                            .or(stage.repair_cursor.as_deref())
                            .ok_or(CommitError::InvalidPreparedOutput)?;
                        let kind = columns
                            .iter()
                            .find(|column| column.name == cursor)
                            .map(|column| column.kind)
                            .ok_or(CommitError::InvalidPreparedOutput)?;
                        tx.session.batch(
                            &crate::sql::repair_delete_window(
                                &target,
                                cursor,
                                kind,
                                window.begin,
                                window.end,
                            )?,
                            REPAIR_STATEMENT,
                        )?;
                        written(tx.session.query(
                            &crate::sql::repair_insert_all(&target, &stage.name, columns)?,
                            &[],
                            REPAIR_STATEMENT,
                        )?)?
                    }
                    RepairDedup::SkipExisting | RepairDedup::WhenChanged => {
                        if window.dedup == RepairDedup::WhenChanged {
                            tx.session.batch(
                                &crate::sql::repair_delete_changed(
                                    &target,
                                    &stage.name,
                                    columns,
                                    &keys,
                                )?,
                                REPAIR_STATEMENT,
                            )?;
                        }
                        written(tx.session.query(
                            &crate::sql::repair_insert_absent(
                                &target,
                                &stage.name,
                                columns,
                                &keys,
                            )?,
                            &[],
                            REPAIR_STATEMENT,
                        )?)?
                    }
                };
                counts.rows_written = inserted;
                let kept_out = staged.saturating_sub(inserted);
                match window.dedup {
                    RepairDedup::Replace | RepairDedup::Merge => {}
                    RepairDedup::SkipExisting => counts.rows_skipped_existing += kept_out,
                    RepairDedup::WhenChanged => counts.rows_skipped_unchanged += kept_out,
                }
                tx.session
                    .batch(&format!("DELETE FROM {}", stage.name), REPAIR_STATEMENT)?;
            }
            let output = runnel_core::commit::ExternalCommittedOutput {
                stream: stream_key.clone(),
                identity: settings
                    .output_identity()
                    .map_err(|_| CommitError::InvalidPreparedOutput)?,
                target: runnel_core::commit::ExternalTableRef {
                    project: settings.database.clone(),
                    dataset: settings.target_schema.clone(),
                    table: stage.target.clone(),
                },
                mode: WriteMode::Append,
                source_mode: window_source_mode(stage),
                records: staged,
                evolution: None,
            };
            let progress = runnel_core::commit::RepairProgress {
                repair_id: window.repair_id.to_owned(),
                done_through: window.done_through,
                windows: window.windows,
                counts,
            };
            let Some((pointer, next_bytes)) = runnel_core::commit::external_repair_window_pointer(
                current.generation,
                &current.bytes,
                expected,
                &output,
                &progress,
                now(),
            )?
            else {
                return Ok(None);
            };
            match runnel_core::commit::CommitControlPort::compare_and_swap(
                &mut tx,
                &path,
                Some(current.generation),
                next_bytes,
                REPAIR_STATEMENT,
            )? {
                runnel_core::commit::CasResult::Written { generation } => {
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
                    tx.session
                        .batch("COMMIT TRANSACTION;", REPAIR_STATEMENT)
                        .map_err(|_| CommitError::OutcomeUnknown)?;
                    Ok(Some((generation, counts, next_context)))
                }
                runnel_core::commit::CasResult::Conflict => {
                    Err(CommitError::ConcurrentModification)
                }
            }
        })();
        if outcome.as_ref().is_ok_and(Option::is_some) {
            // Committed: nothing to undo.
        } else {
            let _ = tx
                .session
                .batch("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;", TIMEOUT);
        }
        tx.session.clear_deadline();
        self.session = tx.session;
        let Some((generation, counts, next_context)) = outcome? else {
            return Ok(runnel_core::execution::RepairWindowCommitted {
                generation: None,
                counts: window.counts,
            });
        };
        if let Some(stage) = self.tables.get_mut(&index) {
            stage.count = 0;
        }
        if let Some(next) = next_context {
            self.contexts.insert(stream_key, next);
        }
        Ok(runnel_core::execution::RepairWindowCommitted {
            generation: Some(generation),
            counts,
        })
    }
}

fn window_source_mode(stage: &Stage) -> runnel_core::commit::SourceSyncMode {
    stage.source_mode
}

impl RecordSink for Staging {
    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        self.buffer
    }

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
    ) -> SinkResult<runnel_core::execution::RepairWindowCommitted> {
        self.commit_repair(stream_index, window, expected_generation, now)
            .map_err(|_| {
                refusal::note("database_commit_failed");
                ExecutionError::CheckpointCommit
            })
    }

    fn page(&mut self, stream_index: usize, records: &[Value]) -> SinkResult<()> {
        if records.is_empty() {
            return Ok(());
        }
        let stage = self
            .tables
            .get_mut(&stream_index)
            .ok_or(ExecutionError::Sink)?;
        let context = self
            .contexts
            .get(&stage.layout.stream)
            .cloned()
            .ok_or(ExecutionError::Sink)?;
        let (runtime, client) = self.session.existing().map_err(|_| ExecutionError::Sink)?;
        let result = runtime.block_on(async {
            tokio::time::timeout(TIMEOUT, async {
                let mut bulk = client
                    .bulk_insert(&stage.name)
                    .await
                    .map_err(|_| ExecutionError::Sink)?;
                for record in records {
                    // Admission covers a conservative allowance for field encoding, the TDS
                    // UTF-16 copy and the negotiated packet scratch, one row at a time.
                    let estimate = runnel_core::execution::retained_value_bytes(record)
                        .saturating_mul(16)
                        .saturating_add(stage.layout.columns.len().saturating_mul(128))
                        .saturating_add(128 * 1024);
                    if estimate > self.buffer.limit_bytes {
                        return Err(ExecutionError::Budget);
                    }
                    if !record.is_object() {
                        refusal::note("value_refused");
                        return Err(ExecutionError::Sink);
                    }
                    self.buffer.peak_buffered_bytes = self.buffer.peak_buffered_bytes.max(estimate);
                    let row = stage.row(stream_index, stage.count as usize, record, &context)?;
                    bulk.send(row).await.map_err(|_| ExecutionError::Sink)?;
                    stage.count = stage.count.checked_add(1).ok_or(ExecutionError::Sink)?;
                }
                bulk.finalize().await.map_err(|_| ExecutionError::Sink)?;
                Ok(())
            })
            .await
        });
        match result {
            Ok(Ok(())) => Ok(()),
            other => {
                self.session.disconnect();
                other.unwrap_or(Err(ExecutionError::Sink))
            }
        }
    }
}

impl DestinationRecordSink for Staging {
    type Input = Self;

    fn finish_selected(self, _: &BTreeMap<usize, CursorCheckpoint>) -> SinkResult<Self> {
        Ok(self)
    }
}

/// A contract cell as the text its column stores, the form `OPENJSON` hands back to `CONVERT`.
fn cell_text(cell: &runnel_core::output_contract::Cell) -> Option<String> {
    use runnel_core::output_contract::Cell;
    match cell {
        Cell::Text(text) | Cell::Json(text) => Some(text.clone()),
        Cell::Timestamp(at) => Some(at.to_rfc3339_opts(chrono::SecondsFormat::Micros, false)),
        Cell::Integer(number) => number.map(|number| number.to_string()),
    }
}

impl Stage {
    fn row(
        &self,
        stream_index: usize,
        index: usize,
        record: &Value,
        context: &runnel_core::mapping::RecordContext,
    ) -> SinkResult<TokenRow<'static>> {
        // A deduplicating stream's rows compete by their key, so a record without one has no place
        // to compete: it is refused with its position.
        let required_keys = if self.layout.primary_key.is_empty() {
            &self.repair_keys
        } else {
            &self.layout.primary_key
        };
        if !required_keys.is_empty()
            && let Some(path) = runnel_core::dedup::missing_primary_key_path(record, required_keys)
        {
            return Err(refusal::note_mapping(
                "primary_key_missing",
                runnel_core::dedup::primary_key_missing_error(stream_index, index, path),
            ));
        }
        if let Some((field, nullable)) = &self.required_cursor
            && record
                .get(field)
                .is_none_or(|value| value.is_null() && !*nullable)
        {
            return Err(refusal::note_mapping(
                "cursor_value_missing",
                runnel_core::dedup::required_cursor_error(stream_index, index, field),
            ));
        }
        // The payload and the control columns come from the contract, already as the text each
        // column stores; the declared columns are encoded by their type.
        let canonical = runnel_core::output_contract::canonical_json(record).map_err(|_| {
            refusal::note("value_refused");
            ExecutionError::Sink
        })?;
        let offset = usize::try_from(context.record_offset).map_err(|_| ExecutionError::Sink)?;
        let record_index = index.checked_add(offset).ok_or(ExecutionError::Sink)?;
        let control = runnel_core::output_contract::ControlValues::derive(
            &runnel_core::output_contract::RowInput {
                context: Some(context),
                stream_index,
                record_index,
                canonical: &canonical,
                content_identity: false,
                extracted_at: context.extracted_at,
                changes: &[],
            },
        )
        .map_err(|error| refusal::note_mapping("metadata_invalid", error))?;
        let mut generated = BTreeMap::new();
        generated.insert(
            runnel_core::output_contract::PAYLOAD_COLUMN,
            Some(control.payload.clone()),
        );
        for (column, cell) in control.cells() {
            generated.insert(column.name, cell_text(&cell));
        }
        let fields = self
            .layout
            .columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                if let Some(text) = generated.get(column.name.as_str()) {
                    return Ok((format!("c{index}"), text.clone()));
                }
                match record.get(&column.name) {
                    None | Some(Value::Null) => Ok((format!("c{index}"), None)),
                    Some(value) => column
                        .kind
                        .encode(value)
                        .map(|value| (format!("c{index}"), Some(value)))
                        .ok_or_else(|| {
                            refusal::note("value_refused");
                            ExecutionError::Sink
                        }),
                }
            })
            .collect::<SinkResult<BTreeMap<_, _>>>()?;
        let mut row = TokenRow::with_capacity(2);
        row.push(ColumnData::I64(Some(self.count)));
        row.push(ColumnData::String(Some(Cow::Owned(
            serde_json::to_string(&fields).map_err(|_| ExecutionError::Sink)?,
        ))));
        Ok(row)
    }

    /// Make the stream's table exist and fit the layout, or refuse: the table is created and marked
    /// with the pipeline that owns it, or an owned table gains the columns the layout adds.
    /// Returns the quoted name of the table.
    pub(crate) fn prepare_target(
        &self,
        session: &mut Session,
        settings: &DestinationConfig,
        pipeline_id: &str,
    ) -> Result<String, CommitError> {
        let schema = quote(&settings.target_schema)?;
        let target = format!("{schema}.{}", quote(&self.target)?);
        let owners = format!("{schema}.[{}]", crate::control::OWNERS_TABLE);
        let existing = session
            .query("SELECT OBJECT_ID(@P1, 'U')", &[&target], TIMEOUT)?
            .ok_or(CommitError::StoreFailure)?
            .try_get::<i32, _>(0)
            .map_err(|_| CommitError::StoreFailure)?;
        let layout =
            serde_json::to_string(&self.layout).map_err(|_| CommitError::InvalidPreparedOutput)?;
        if let Some(object) = existing {
            let registered = session
                .query(
                    &format!(
                        "SELECT owned.[owner], owned.[layout]
                 FROM {owners} AS owned WITH (UPDLOCK, HOLDLOCK)
                 JOIN sys.extended_properties AS marker
                   ON marker.class = 1 AND marker.major_id = owned.[object_id]
                   AND marker.minor_id = 0 AND marker.name = N'runnel_owner_v1'
                 WHERE owned.[object_id] = @P1 AND CONVERT(nvarchar(128), marker.value) = @P2"
                    ),
                    &[&object, &pipeline_id],
                    TIMEOUT,
                )?
                .ok_or_else(|| {
                    refusal::note("table_not_owned");
                    CommitError::InvalidPreparedOutput
                })?;
            let owner = registered
                .try_get::<&str, _>(0)
                .map_err(|_| CommitError::StoreFailure)?;
            let old = registered
                .try_get::<&str, _>(1)
                .map_err(|_| CommitError::StoreFailure)?
                .and_then(|value| serde_json::from_str::<Layout>(value).ok())
                .ok_or(CommitError::InvalidPreparedOutput)?;
            if owner != Some(pipeline_id) || old.stream != self.layout.stream {
                refusal::note("table_not_owned");
                return Err(CommitError::InvalidPreparedOutput);
            }
            if old.primary_key != self.layout.primary_key || old.cursor != self.layout.cursor {
                refusal::note("key_policy_conflict");
                return Err(CommitError::InvalidPreparedOutput);
            }
            if old
                .columns
                .iter()
                .any(|column| !self.layout.columns.contains(column))
            {
                refusal::note("schema_type_conflict");
                return Err(CommitError::InvalidPreparedOutput);
            }
            for column in &self.layout.columns {
                if !old.columns.contains(column) {
                    session.batch(
                        &format!("ALTER TABLE {target} ADD {}", column.definition()?),
                        TIMEOUT,
                    )?;
                }
            }
            session.query(
                &format!("UPDATE {owners} SET [layout] = @P1 WHERE [object_id] = @P2"),
                &[&layout, &object],
                TIMEOUT,
            )?;
        } else {
            let fields = self
                .layout
                .columns
                .iter()
                .map(Column::definition)
                .collect::<Result<Vec<_>, _>>()?;
            session.batch(
                &format!("CREATE TABLE {target} ({})", fields.join(", ")),
                TIMEOUT,
            )?;
            session.query(
                "EXEC sys.sp_addextendedproperty @name = N'runnel_owner_v1', @value = @P1,
                    @level0type = N'SCHEMA', @level0name = @P2,
                    @level1type = N'TABLE', @level1name = @P3",
                &[&pipeline_id, &settings.target_schema, &self.target],
                TIMEOUT,
            )?;
            session.query(&format!(
                "INSERT INTO {owners} ([object_id], [owner], [layout]) VALUES (OBJECT_ID(@P1, 'U'), @P2, @P3)"
            ), &[&target, &pipeline_id, &layout], TIMEOUT)?;
        }
        Ok(target)
    }

    pub(crate) fn publish(
        &self,
        session: &mut Session,
        settings: &DestinationConfig,
        pipeline_id: &str,
    ) -> Result<u64, CommitError> {
        let target = self.prepare_target(session, settings, pipeline_id)?;
        session.batch(
            &move_rows(
                &target,
                &self.name,
                &self.layout.columns,
                self.mode,
                self.layout.cursor.as_deref(),
                &self
                    .layout
                    .primary_key
                    .iter()
                    .map(|path| path[0].clone())
                    .collect::<Vec<_>>(),
            )?,
            TIMEOUT,
        )?;
        if matches!(self.mode, WriteMode::Append | WriteMode::Overwrite) {
            return Ok(self.count as u64);
        }
        let count = session
            .query(&format!("SELECT COUNT_BIG(*) FROM {target}"), &[], TIMEOUT)?
            .ok_or(CommitError::StoreFailure)?
            .try_get::<i64, _>(0)
            .map_err(|_| CommitError::StoreFailure)?
            .ok_or(CommitError::StoreFailure)?;
        Ok(count as u64)
    }
}

#[cfg(test)]
mod layout_tests {
    use super::*;
    use crate::sql::SqlType;

    fn layout(payload: &str) -> String {
        serde_json::to_string(&Layout {
            stream: "items".into(),
            columns: vec![
                Column {
                    name: "id".into(),
                    kind: SqlType::Integer,
                },
                Column {
                    name: payload.into(),
                    kind: SqlType::Json,
                },
            ],
            primary_key: vec![vec!["id".into()]],
            cursor: None,
        })
        .unwrap()
    }

    #[test]
    fn a_registered_layout_follows_the_renamed_column() {
        let renames = [("_runnel_data_json", "_runnel_record_json")];
        let migrated = Layout::renamed(&layout("_runnel_data_json"), &renames).unwrap();
        // The registration of a table a run of the current version made.
        assert_eq!(migrated, layout("_runnel_record_json"));
        // A second pass changes nothing, and neither does a text that is no layout.
        assert_eq!(Layout::renamed(&migrated, &renames), None);
        assert_eq!(Layout::renamed("not a layout", &renames), None);
    }

    #[test]
    fn a_layout_with_both_names_is_left_as_it_is() {
        let both = serde_json::to_string(&Layout {
            stream: "items".into(),
            columns: vec![
                Column {
                    name: "_runnel_data_json".into(),
                    kind: SqlType::Json,
                },
                Column {
                    name: "_runnel_record_json".into(),
                    kind: SqlType::Json,
                },
            ],
            primary_key: Vec::new(),
            cursor: None,
        })
        .unwrap();
        assert_eq!(
            Layout::renamed(&both, &[("_runnel_data_json", "_runnel_record_json")]),
            None
        );
    }
}
