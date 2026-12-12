//! Destination-side collection of source records for one BigQuery publication.
//!
//! Records are mapped to the destination's rows as they arrive and staged in bounded batches
//! while the source is still being read, so the collector holds one batch per open stream and
//! not the run. Mapped rows, their metadata and the buffers that hold them are charged against
//! the stage buffer by an estimate of their heap size, not their serialized size.
//!
//! One configuration cannot stage early: `reject_empty_overwrite` on an overwrite stream
//! promises that an empty stream is refused before any provider request, and whether a stream
//! is empty is known only when the source ends. A run with such a stream holds its mapped rows
//! until then. That is memory held for the whole read, so it has a bound of its own,
//! [`HELD_ROWS_BUFFER_BYTES`] of estimated heap: a run that outgrows it is refused with a budget
//! error, still before any provider request, instead of running until the process is killed.
//! The promise is not weakened to make room; a stream too large to hold needs
//! `reject_empty_overwrite: false` (rows then stage as they are read).
use crate::bigquery_rest::{BigQueryApiError, bounded_json};
use crate::bigquery_stage::{RowStager, StageBatch};
use runnel_core::{
    commit::CursorCheckpoint,
    execution::{
        DestinationBufferMetrics, ExecutionError, RecordSink, SelectedStreamDescriptor,
        retained_value_bytes,
    },
};
use serde_json::Value;
use std::collections::BTreeMap;

pub(crate) const MAX_BIGQUERY_RUN_BYTES: usize = 256 * 1024 * 1024;
pub(crate) const MAX_BIGQUERY_RUN_RECORDS: usize = 1_000_000;

/// One selected stream prepared for a BigQuery publication; `cursor_field` is
/// the typed column that ranks dedup winners first. Records stay with their
/// metadata so projection is done here rather than by the source interpreter.
pub struct BigQueryStreamInput {
    pub stream_key: String,
    pub source_mode: runnel_core::commit::SourceSyncMode,
    pub primary_keys: Vec<String>,
    pub cursor_field: Option<String>,
    pub records: Vec<(Value, crate::bigquery_planner::OutputMetadata)>,
    pub cursor_checkpoint: Option<runnel_core::commit::CursorCheckpoint>,
    /// The stream read the windows its run could hold and left the rest.
    pub windows_remaining: bool,
    pub partition_states_evicted: usize,
    pub source_schema_observation: Option<runnel_core::execution::SourceSchemaObservation>,
}

/// Run-level bound for the mapped data a run may stage: a cost quota, not a memory bound (the
/// stage buffer bounds memory). The actual REST calls have stricter per-request row and byte
/// limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BigQueryStageLimits {
    pub records: usize,
    pub bytes: usize,
}

/// Estimated heap a stream's pending rows may reach before they are staged.
const STAGE_BATCH_BYTES: usize = 1024 * 1024;
/// Estimated heap all streams' pending rows may reach together. A row too large for it is
/// refused with a budget error: a record cannot be split.
pub(crate) const STAGE_BUFFER_BYTES: usize = 8 * 1024 * 1024;
/// Estimated heap a run that must hold its rows until the source ends (`reject_empty_overwrite`)
/// may reach. The run's byte quota counts serialized bytes, which understate the heap of the
/// mapped rows several times over, so it cannot be the memory bound.
pub(crate) const HELD_ROWS_BUFFER_BYTES: usize = 64 * 1024 * 1024;

/// The streams a collector read, ready for publication.
pub struct BigQueryStagedRun {
    pub(crate) streams: Vec<BigQueryStreamInput>,
    /// Rows per stream key, staged or held. A stream's `records` are empty: its rows are in its
    /// staging table, or in `held`.
    pub(crate) staged_records: BTreeMap<String, u64>,
    /// Mapped rows a run that cannot stage early kept, by stream key (see the module comment);
    /// the publication stages them once it has accepted the run.
    pub(crate) held: BTreeMap<String, Vec<Value>>,
}

/// One stream's rows not yet staged, and where its numbering stands.
#[derive(Default)]
struct StreamBuffer {
    /// Mapped rows, with their metadata, not yet staged.
    pending: Vec<Value>,
    pending_bytes: usize,
    /// Rows staged so far; the next pending row is numbered from here.
    staged: u64,
    batches: u64,
}

/// Destination-side collection for a validated source execution. The source interpreter only
/// sends source records; BigQuery schema mapping, metadata projection and staging stay inside
/// this adapter.
pub struct BigQueryRecordCollector<'a> {
    config: crate::bigquery_planner::DestinationConfig,
    record_contexts: BTreeMap<String, runnel_core::mapping::RecordContext>,
    selected: Vec<SelectedStreamDescriptor>,
    stager: Box<dyn RowStager + 'a>,
    /// Hold every mapped row until the source ends instead of staging (see the module comment).
    hold: bool,
    buffers: BTreeMap<usize, StreamBuffer>,
    limits: BigQueryStageLimits,
    total_records: usize,
    total_bytes: usize,
    pending_bytes: usize,
    peak_pending_bytes: usize,
    /// `commit_granularity: window`: the run reads datetime windows on demand and commits
    /// those it read with the run (no publication per window).
    checkpoints: bool,
    /// Streams that read the windows their run could hold and left the rest.
    windows_remaining: std::collections::BTreeSet<usize>,
    partition_states_evicted: BTreeMap<usize, usize>,
    source_schema_observations: BTreeMap<usize, runnel_core::execution::SourceSchemaObservation>,
}

impl<'a> BigQueryRecordCollector<'a> {
    pub(crate) fn new(
        config: crate::bigquery_planner::DestinationConfig,
        selected: Vec<SelectedStreamDescriptor>,
        limits: BigQueryStageLimits,
        stager: Box<dyn RowStager + 'a>,
    ) -> Result<Self, ExecutionError> {
        if selected.is_empty()
            || limits.records == 0
            || limits.bytes == 0
            || limits.records > MAX_BIGQUERY_RUN_RECORDS
            || limits.bytes > MAX_BIGQUERY_RUN_BYTES
        {
            return Err(ExecutionError::Configuration);
        }
        let mut indexes = std::collections::BTreeSet::new();
        let mut keys = std::collections::BTreeSet::new();
        for stream in &selected {
            if !indexes.insert(stream.source_index)
                || !keys.insert(stream.stream_key.clone())
                || stream.primary_key_paths.iter().any(|path| path.len() != 1)
            {
                return Err(ExecutionError::Configuration);
            }
        }
        Ok(Self {
            config,
            record_contexts: BTreeMap::new(),
            selected,
            stager,
            hold: false,
            buffers: BTreeMap::new(),
            limits,
            total_records: 0,
            total_bytes: 0,
            pending_bytes: 0,
            peak_pending_bytes: 0,
            checkpoints: false,
            windows_remaining: std::collections::BTreeSet::new(),
            partition_states_evicted: BTreeMap::new(),
            source_schema_observations: BTreeMap::new(),
        })
    }

    /// Read a checkpointed stream's windows on demand (see the `checkpoints` field).
    pub fn with_checkpoints(mut self, enabled: bool) -> Self {
        self.checkpoints = enabled;
        self
    }

    /// Keep every mapped row until the source ends and hand them to the publication, which
    /// stages them only once it accepts the run.
    pub(crate) fn with_held_rows(mut self, hold: bool) -> Self {
        self.hold = hold;
        self
    }

    /// Stage the stream's pending rows as one batch. The rows are released whether or not
    /// staging succeeds: a failed run holds nothing, and a retry restages the same ordinals.
    fn flush(&mut self, stream_index: usize) -> Result<(), ExecutionError> {
        let Some(buffer) = self.buffers.get_mut(&stream_index) else {
            return Ok(());
        };
        if buffer.pending.is_empty() {
            return Ok(());
        }
        let rows = std::mem::take(&mut buffer.pending);
        let released = std::mem::take(&mut buffer.pending_bytes);
        let batch = StageBatch {
            index: buffer.batches,
            first_ordinal: buffer.staged,
        };
        let count = rows.len() as u64;
        self.pending_bytes = self.pending_bytes.saturating_sub(released);
        let staged = self.stager.stage(stream_index, batch, &rows);
        drop(rows);
        match staged {
            Ok(()) => {
                let buffer = self
                    .buffers
                    .get_mut(&stream_index)
                    .ok_or(ExecutionError::Sink)?;
                buffer.staged += count;
                buffer.batches += 1;
                Ok(())
            }
            Err(error) => {
                self.release_all();
                Err(execution_error(error))
            }
        }
    }

    /// Drop every pending row: the run is failing.
    fn release_all(&mut self) {
        self.buffers.clear();
        self.pending_bytes = 0;
    }

    fn flush_all(&mut self) -> Result<(), ExecutionError> {
        let indexes = self.buffers.keys().copied().collect::<Vec<_>>();
        indexes.into_iter().try_for_each(|index| self.flush(index))
    }

    /// Stage the stream holding the most, until the buffer has room for `needed` more bytes.
    fn make_room(&mut self, needed: usize) -> Result<(), ExecutionError> {
        while self.pending_bytes.saturating_add(needed) > STAGE_BUFFER_BYTES {
            let largest = self
                .buffers
                .iter()
                .filter(|(_, buffer)| !buffer.pending.is_empty())
                .max_by_key(|(_, buffer)| buffer.pending_bytes)
                .map(|(index, _)| *index)
                .ok_or(ExecutionError::Budget)?;
            self.flush(largest)?;
        }
        Ok(())
    }

    /// Stage whatever is still pending and hand over the staged streams.
    pub(crate) fn into_staged_run(
        mut self,
        cursor_checkpoints: &BTreeMap<usize, CursorCheckpoint>,
    ) -> Result<BigQueryStagedRun, ExecutionError> {
        if cursor_checkpoints.keys().any(|index| {
            !self
                .selected
                .iter()
                .any(|stream| stream.source_index == *index)
        }) {
            return Err(ExecutionError::Configuration);
        }
        if !self.hold {
            self.flush_all()?;
        }
        let mut staged_records = BTreeMap::new();
        let mut held = BTreeMap::new();
        let streams = std::mem::take(&mut self.selected)
            .into_iter()
            .map(|stream| {
                let checkpoint = cursor_checkpoints.get(&stream.source_index).cloned();
                if stream.source_mode == runnel_core::commit::SourceSyncMode::FullRefresh
                    && checkpoint.is_some()
                {
                    return Err(ExecutionError::Configuration);
                }
                let primary_keys = stream
                    .primary_key_paths
                    .into_iter()
                    .map(|path| path.into_iter().next().ok_or(ExecutionError::Configuration))
                    .collect::<Result<Vec<_>, _>>()?;
                let buffer = self.buffers.remove(&stream.source_index);
                staged_records.insert(
                    stream.stream_key.clone(),
                    buffer
                        .as_ref()
                        .map_or(0, |buffer| buffer.staged + buffer.pending.len() as u64),
                );
                if let Some(buffer) = buffer.filter(|buffer| !buffer.pending.is_empty()) {
                    held.insert(stream.stream_key.clone(), buffer.pending);
                }
                Ok(BigQueryStreamInput {
                    source_schema_observation: self
                        .source_schema_observations
                        .get(&stream.source_index)
                        .copied(),
                    stream_key: stream.stream_key,
                    source_mode: stream.source_mode,
                    primary_keys,
                    cursor_field: stream.cursor_field,
                    records: Vec::new(),
                    cursor_checkpoint: checkpoint,
                    windows_remaining: self.windows_remaining.contains(&stream.source_index),
                    partition_states_evicted: self
                        .partition_states_evicted
                        .get(&stream.source_index)
                        .copied()
                        .unwrap_or(0),
                })
            })
            .collect::<Result<Vec<_>, ExecutionError>>()?;
        self.pending_bytes = 0;
        Ok(BigQueryStagedRun {
            streams,
            staged_records,
            held,
        })
    }
}

/// How the run reports a staging failure. The caller keeps the original for its stable
/// diagnostic code.
pub(crate) fn execution_error(error: BigQueryApiError) -> ExecutionError {
    match error {
        BigQueryApiError::Cancelled => ExecutionError::Cancelled,
        BigQueryApiError::Deadline => ExecutionError::Deadline,
        BigQueryApiError::LeaseExpired => ExecutionError::Lease,
        BigQueryApiError::Credentials => ExecutionError::Secret,
        BigQueryApiError::EmptyOverwriteRejected => ExecutionError::EmptyOverwriteRejected,
        BigQueryApiError::InvalidRequest
        | BigQueryApiError::TableSchemaMismatch
        | BigQueryApiError::TableNotOwned
        | BigQueryApiError::TableAdoptionRequired => ExecutionError::Configuration,
        _ => ExecutionError::Sink,
    }
}

impl RecordSink for BigQueryRecordCollector<'_> {
    fn wants_record_contexts(&self) -> bool {
        true
    }

    fn set_record_contexts(
        &mut self,
        contexts: BTreeMap<String, runnel_core::mapping::RecordContext>,
    ) {
        self.record_contexts = contexts;
    }

    fn source_schema_observations(
        &mut self,
        observations: &BTreeMap<usize, runnel_core::execution::SourceSchemaObservation>,
    ) {
        self.source_schema_observations = observations.clone();
    }

    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        DestinationBufferMetrics {
            buffered_bytes: self.pending_bytes,
            peak_buffered_bytes: self.peak_pending_bytes,
            limit_bytes: if self.hold {
                HELD_ROWS_BUFFER_BYTES
            } else {
                STAGE_BUFFER_BYTES
            },
        }
    }

    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<(), ExecutionError> {
        let selected = self
            .selected
            .iter()
            .find(|stream| stream.source_index == stream_index)
            .ok_or(ExecutionError::Sink)?;
        if self.config.write_mode.is_deduplicated() && !selected.primary_key_paths.is_empty() {
            let first = self
                .buffers
                .get(&stream_index)
                .and_then(|buffer| {
                    usize::try_from(buffer.staged + buffer.pending.len() as u64).ok()
                })
                .unwrap_or(0);
            for (offset, record) in records.iter().enumerate() {
                if let Some(path) = runnel_core::dedup::missing_primary_key_path(
                    record,
                    &selected.primary_key_paths,
                ) {
                    return Err(ExecutionError::Mapping(
                        runnel_core::dedup::primary_key_missing_error(
                            stream_index,
                            first.saturating_add(offset),
                            path,
                        ),
                    ));
                }
            }
        }
        let stream_key = selected.stream_key.clone();
        let key_fields = selected
            .primary_key_paths
            .iter()
            .filter_map(|path| path.first().cloned())
            .chain(selected.cursor_field.clone())
            .collect::<Vec<_>>();
        let key_fields = key_fields.iter().map(String::as_str).collect::<Vec<_>>();
        for record in records {
            let buffer = self.buffers.entry(stream_index).or_default();
            let ordinal = buffer
                .staged
                .checked_add(buffer.pending.len() as u64)
                .and_then(|ordinal| usize::try_from(ordinal).ok())
                .ok_or(ExecutionError::Sink)?;
            // The durable context of the stream is the only source of the contract values; a run
            // without one has no stable identity to write.
            let context = self
                .record_contexts
                .get(&stream_key)
                .ok_or(ExecutionError::Sink)?;
            let metadata = crate::bigquery_planner::OutputMetadata::from_context(
                context,
                &stream_key,
                ordinal,
            )
            .map_err(|_| ExecutionError::Sink)?;
            let mapped = self
                .config
                .map_configured_record(record, &metadata, &key_fields)
                .map_err(|_| ExecutionError::Sink)?;
            let bytes = bounded_json(&mapped)
                .map_err(|_| ExecutionError::Budget)?
                .len();
            self.total_records = self
                .total_records
                .checked_add(1)
                .filter(|count| *count <= self.limits.records)
                .ok_or(ExecutionError::Budget)?;
            self.total_bytes = self
                .total_bytes
                .checked_add(bytes)
                .filter(|size| *size <= self.limits.bytes)
                .ok_or(ExecutionError::Budget)?;
            let retained = retained_value_bytes(&mapped);
            if self.hold {
                // Nothing has reached the provider yet, so refusing here is still pre-effect.
                if self.pending_bytes.saturating_add(retained) > HELD_ROWS_BUFFER_BYTES {
                    self.release_all();
                    return Err(ExecutionError::Budget);
                }
            } else {
                self.make_room(retained)?;
            }
            let buffer = self.buffers.entry(stream_index).or_default();
            buffer.pending.push(mapped);
            buffer.pending_bytes += retained;
            let full = !self.hold
                && (buffer.pending_bytes >= STAGE_BATCH_BYTES
                    || buffer.pending.len() >= STAGE_BATCH_ROWS);
            self.pending_bytes += retained;
            self.peak_pending_bytes = self.peak_pending_bytes.max(self.pending_bytes);
            if full {
                self.flush(stream_index)?;
            }
        }
        Ok(())
    }

    // A window's checkpoint is not published on its own (the default `checkpoint` keeps
    // nothing): the run's cursor, at most the last window read, is published with the run.
    fn wants_checkpoints(&self) -> bool {
        self.checkpoints
    }

    fn windows_remaining(&mut self, stream_index: usize) {
        self.windows_remaining.insert(stream_index);
    }

    fn partition_states_evicted(&mut self, stream_index: usize, count: usize) {
        let total = self
            .partition_states_evicted
            .entry(stream_index)
            .or_default();
        *total = total.saturating_add(count);
    }
}

impl runnel_core::execution::DestinationRecordSink for BigQueryRecordCollector<'_> {
    type Input = BigQueryStagedRun;

    fn finish_selected(
        self,
        cursor_checkpoints: &std::collections::BTreeMap<usize, CursorCheckpoint>,
    ) -> Result<Self::Input, ExecutionError> {
        self.into_staged_run(cursor_checkpoints)
    }
}

/// Rows a batch may hold: the most one insertAll request takes.
const STAGE_BATCH_ROWS: usize = 10_000;

#[cfg(test)]
#[path = "../tests/unit/bigquery_collector/tests.rs"]
mod tests;
