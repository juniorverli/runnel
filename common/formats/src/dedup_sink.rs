//! The deduplicating GCS sink: a run's records are buffered, then merged with the
//! stream's committed view under the run's lease supervision and staged once.
use super::dedup_spill::{DedupSpill, PENDING_ROW_OVERHEAD, SpillSession, SpillState};
use super::retained::RetainedMeter;
use super::{
    BatchLimits, ConfiguredRecordSink, DEFAULT_BUFFER_LIMIT, MAX_BUFFER_LIMIT, StagedObject, dedup,
};
use runnel_core::execution::retained_value_bytes;
use runnel_core::execution::{
    DeduplicationProgress, DestinationBufferMetrics, DestinationConfig, ExecutionError, ObjectPort,
    RecordSink, SinkCompletion,
};
use serde_json::Value;
use std::{
    borrow::Cow,
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
    time::Duration,
};

#[derive(Clone)]
struct SharedDeduplicationProgress<'a>(Rc<RefCell<&'a mut dyn DeduplicationProgress>>);

impl DeduplicationProgress for SharedDeduplicationProgress<'_> {
    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        self.0.borrow_mut().checkpoint()
    }

    fn bound_write_timeout(&mut self, requested: Duration) -> Result<Duration, ExecutionError> {
        self.0.borrow_mut().bound_write_timeout(requested)
    }
}

struct SupervisedObjectPort<'a, O> {
    inner: O,
    progress: SharedDeduplicationProgress<'a>,
}

impl<O: ObjectPort> ObjectPort for SupervisedObjectPort<'_, O> {
    fn put(&mut self, path: &str, data: Vec<u8>, timeout: Duration) -> Result<u64, ExecutionError> {
        let timeout = self.progress.bound_write_timeout(timeout)?;
        self.inner.put(path, data, timeout)
    }
}

/// The sink's own object port, lent for one repair window, so the window's writer does not take it.
struct BorrowedObjectPort<'a, O>(&'a mut O);

impl<O: ObjectPort> ObjectPort for BorrowedObjectPort<'_, O> {
    fn put(&mut self, path: &str, data: Vec<u8>, timeout: Duration) -> Result<u64, ExecutionError> {
        self.0.put(path, data, timeout)
    }

    fn file_sinks(&self) -> Option<std::sync::Arc<dyn runnel_core::execution::FileSinkProvider>> {
        self.0.file_sinks()
    }
}

const MAX_DEDUP_BUFFER_RECORDS: usize = 1_000_000;
const MAX_DEDUP_BUFFER_BYTES: usize = runnel_core::dedup::MAX_DEDUP_BYTES;

/// Buffers a run's mapped records, then merges each stream with its committed view and
/// stages the deduplicated result.
///
/// Everything it retains (records, decoded committed rows, winner entries) is charged as an
/// estimated heap size against the buffer limit, 64 MiB unless
/// [`ConfiguredRecordSink::with_buffer_limit`] says otherwise. The charge that would pass the
/// limit fails the run with a budget error and retains nothing more, so no record is dropped
/// silently and no partial result is staged. The limit bounds the deduplication structures;
/// the output writer applies the same limit to its own buffers, and the metrics report the
/// peak of both together.
///
/// Without a spill directory this is an explicitly bounded, in-memory mode: the run's records
/// and the committed view are held, at most [`MAX_DEDUP_BUFFER_BYTES`] of JSON each. With one
/// ([`ConfiguredRecordSink::with_dedup_spill`], which a run gives by default) the merge is an
/// external sort over local files: it keeps the same buffer limit, produces the same rows in the
/// same order, and holds no table, so the bytes of the rows are bounded by the spill directory's
/// own cap and not by what memory could hold.
pub struct DeduplicatingRecordSink<O: ObjectPort> {
    object_store: O,
    destination: DestinationConfig,
    pipeline_id: String,
    run_id: String,
    attempt_id: String,
    limits: BatchLimits,
    records: BTreeMap<usize, Vec<Value>>,
    record_count: usize,
    encoded_bytes: usize,
    retained: RetainedMeter,
    selected: Option<BTreeSet<usize>>,
    reservation: Option<runnel_core::execution::MemoryPermit>,
    /// Iceberg field IDs for the merged output, for `table: iceberg`. Boxed to keep the sink small.
    iceberg_field_ids: Option<Box<IcebergIds>>,
    /// The opt-in spill merge, when a spill directory is configured.
    spill: Option<Box<SpillState>>,
    /// Streams the core asked to merge incrementally. Empty merges every stream whole.
    incremental: BTreeSet<usize>,
    primary_keys: BTreeMap<usize, Vec<Vec<String>>>,
    ordinals: BTreeMap<usize, usize>,
    /// The repair windows this sink has merged, which keep the objects of each under a directory of
    /// their own.
    merged_windows: usize,
}

/// The Iceberg field IDs of the merged output: one table's, or each stream's own table's by source index.
#[derive(Clone)]
enum IcebergIds {
    Single(crate::iceberg::IcebergFieldIds),
    ByStream(BTreeMap<usize, crate::iceberg::IcebergFieldIds>),
}

impl<O: ObjectPort> DeduplicatingRecordSink<O> {
    /// Write Iceberg field IDs into the merged output.
    pub(crate) fn use_iceberg_field_ids(&mut self, ids: crate::iceberg::IcebergFieldIds) {
        self.iceberg_field_ids = Some(Box::new(IcebergIds::Single(ids)));
    }

    /// Write each stream's own Iceberg field IDs into its merged output.
    pub(crate) fn use_iceberg_field_ids_by_stream(
        &mut self,
        ids: BTreeMap<usize, crate::iceberg::IcebergFieldIds>,
    ) {
        self.iceberg_field_ids = Some(Box::new(IcebergIds::ByStream(ids)));
    }

    pub(crate) fn new(
        object_store: O,
        destination: &DestinationConfig,
        pipeline_id: String,
        run_id: String,
        attempt_id: String,
        limits: BatchLimits,
    ) -> Self {
        Self {
            object_store,
            destination: destination.clone(),
            pipeline_id,
            run_id,
            attempt_id,
            limits,
            records: BTreeMap::new(),
            record_count: 0,
            encoded_bytes: 0,
            retained: RetainedMeter::new(DEFAULT_BUFFER_LIMIT),
            selected: None,
            reservation: None,
            iceberg_field_ids: None,
            spill: None,
            incremental: BTreeSet::new(),
            primary_keys: BTreeMap::new(),
            ordinals: BTreeMap::new(),
            merged_windows: 0,
        }
    }

    pub(crate) fn set_primary_keys(&mut self, primary_keys: BTreeMap<usize, Vec<Vec<String>>>) {
        self.primary_keys = primary_keys;
    }

    /// Merge these streams incrementally: the committed objects that hold no changed key stay in the
    /// view by reference, and each other stream merges whole as before.
    pub(crate) fn set_incremental(&mut self, streams: &BTreeSet<usize>) {
        self.incremental = streams.clone();
    }

    /// Merge through spill files under `config` instead of in memory. The run's subdirectory is
    /// created now, so an unusable directory fails before any record is read.
    pub(crate) fn use_dedup_spill(&mut self, config: &DedupSpill) -> Result<(), ExecutionError> {
        if self.record_count > 0 || self.spill.is_some() {
            return Err(ExecutionError::Configuration);
        }
        let identity = format!("{}\n{}\n{}", self.pipeline_id, self.run_id, self.attempt_id);
        self.spill = Some(Box::new(SpillState::new(SpillSession::create(
            config, &identity,
        )?)));
        Ok(())
    }

    pub(crate) fn spills(&self) -> bool {
        self.spill.is_some()
    }

    /// Decode one committed object of `stream_index` to the spill files (spill mode only).
    pub(crate) fn spill_committed_object(
        &mut self,
        stream_index: usize,
        object: Vec<u8>,
        max_records: usize,
        max_bytes: usize,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<(), ExecutionError> {
        let spill = self.spill.as_mut().ok_or(ExecutionError::Unsupported)?;
        spill.spill_committed(
            self.destination.format,
            self.destination.schema_of(stream_index),
            stream_index,
            object,
            max_records,
            max_bytes,
            progress,
            &mut self.retained,
        )
    }

    pub(crate) fn set_buffer_limit(&mut self, bytes: usize) -> Result<(), ExecutionError> {
        if self.record_count > 0 || bytes == 0 || bytes > MAX_BUFFER_LIMIT {
            return Err(ExecutionError::Configuration);
        }
        self.retained.set_limit(bytes);
        Ok(())
    }

    /// Change the remaining shared budget after the regular writer has admitted
    /// its own buffers. Existing deduplication records must still fit.
    pub(crate) fn set_working_limit(&mut self, bytes: usize) -> Result<(), ExecutionError> {
        if let Some(spill) = &mut self.spill
            && bytes < self.retained.used()
        {
            spill.flush_pending(&mut self.retained)?;
        }
        if bytes < self.retained.used() {
            return Err(ExecutionError::Budget);
        }
        self.retained.set_limit(bytes);
        Ok(())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.record_count == 0
    }

    pub(crate) fn set_selected(&mut self, selected: &BTreeSet<usize>) {
        self.selected = Some(selected.clone());
    }

    /// Transfer the buffered records to the one object port after the regular
    /// streams have staged, without cloning records or opening another client.
    pub(crate) fn with_object_store<P: ObjectPort>(
        self,
        object_store: P,
    ) -> DeduplicatingRecordSink<P> {
        DeduplicatingRecordSink {
            object_store,
            destination: self.destination,
            pipeline_id: self.pipeline_id,
            run_id: self.run_id,
            attempt_id: self.attempt_id,
            limits: self.limits,
            records: self.records,
            record_count: self.record_count,
            encoded_bytes: self.encoded_bytes,
            retained: self.retained,
            selected: self.selected,
            reservation: self.reservation,
            iceberg_field_ids: self.iceberg_field_ids,
            spill: self.spill,
            incremental: self.incremental,
            primary_keys: self.primary_keys,
            ordinals: self.ordinals,
            merged_windows: self.merged_windows,
        }
    }
}

impl<O: ObjectPort> RecordSink for DeduplicatingRecordSink<O> {
    fn file_sinks(&self) -> Option<std::sync::Arc<dyn runnel_core::execution::FileSinkProvider>> {
        self.object_store.file_sinks()
    }

    fn retain_destination_reservation(
        &mut self,
        permit: runnel_core::execution::MemoryPermit,
    ) -> Option<runnel_core::execution::MemoryPermit> {
        self.reservation.replace(permit)
    }
    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        self.retained.metrics()
    }

    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<(), ExecutionError> {
        self.buffer_page(stream_index, Cow::Borrowed(records))
    }

    fn owned_page(
        &mut self,
        stream_index: usize,
        records: Vec<Value>,
    ) -> Result<(), ExecutionError> {
        self.buffer_page(stream_index, Cow::Owned(records))
    }
}

impl<O: ObjectPort> DeduplicatingRecordSink<O> {
    pub(super) fn buffer_page(
        &mut self,
        stream_index: usize,
        records: Cow<'_, [Value]>,
    ) -> Result<(), ExecutionError> {
        if self
            .selected
            .as_ref()
            .is_some_and(|selected| !selected.contains(&stream_index))
        {
            return Err(ExecutionError::Configuration);
        }
        if let Some(paths) = self
            .primary_keys
            .get(&stream_index)
            .filter(|paths| !paths.is_empty())
        {
            let first = self.ordinals.get(&stream_index).copied().unwrap_or(0);
            for (offset, record) in records.iter().enumerate() {
                if let Some(path) = runnel_core::dedup::missing_primary_key_path(record, paths) {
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
        let count = records.len();
        match records {
            Cow::Borrowed(records) => {
                self.buffer_records(stream_index, records.iter().map(Cow::Borrowed))?;
            }
            Cow::Owned(records) => {
                self.buffer_records(stream_index, records.into_iter().map(Cow::Owned))?;
            }
        }
        let ordinal = self.ordinals.entry(stream_index).or_default();
        *ordinal = ordinal.saturating_add(count);
        Ok(())
    }

    fn buffer_records<'a>(
        &mut self,
        stream_index: usize,
        records: impl Iterator<Item = Cow<'a, Value>>,
    ) -> Result<(), ExecutionError> {
        for record in records {
            self.record_count = self.record_count.saturating_add(1);
            let json = serde_json::to_vec(record.as_ref()).map_err(|_| ExecutionError::Sink)?;
            self.encoded_bytes = self.encoded_bytes.saturating_add(json.len());
            // The byte ceiling is what an in-memory merge may hold. A spilling sink holds a
            // quarter of its buffer and writes the rest to its files, whose cap bounds them.
            if self.record_count > MAX_DEDUP_BUFFER_RECORDS
                || (self.spill.is_none() && self.encoded_bytes > MAX_DEDUP_BUFFER_BYTES)
            {
                return Err(ExecutionError::Budget);
            }
            let Some(spill) = &mut self.spill else {
                self.retained
                    .charge(retained_value_bytes(record.as_ref()))
                    .map_err(|error| match error {
                        ExecutionError::Budget => ExecutionError::DedupBufferExceeded,
                        other => other,
                    })?;
                self.records
                    .entry(stream_index)
                    .or_default()
                    .push(record.into_owned());
                continue;
            };
            // Spill mode holds the row's JSON, and writes the held rows to the stream files once
            // they would pass a quarter of the limit.
            let cost = json.len() + PENDING_ROW_OVERHEAD;
            let threshold = (self.retained.metrics().limit_bytes / 4).max(1);
            if spill.pending_bytes() > 0 && self.retained.used().saturating_add(cost) > threshold {
                spill.flush_pending(&mut self.retained)?;
            }
            self.retained.charge(cost)?;
            spill.hold(stream_index, json, cost);
        }
        Ok(())
    }

    pub(crate) fn finish(
        mut self,
        mut input: runnel_core::execution::DeduplicationInput,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<SinkCompletion, ExecutionError> {
        if input.max_records == 0
            || input.max_records > MAX_DEDUP_BUFFER_RECORDS
            || input.max_bytes == 0
            || (self.spill.is_none() && input.max_bytes > MAX_DEDUP_BUFFER_BYTES)
        {
            return Err(ExecutionError::Budget);
        }
        if self.spill.is_some() {
            return self.finish_spilled(input, progress);
        }
        let mut stream_indexes = self.records.keys().copied().collect::<BTreeSet<_>>();
        stream_indexes.extend(input.committed_objects.keys().copied());
        stream_indexes.extend(input.primary_keys.keys().copied());
        // One run record budget covers every stream's merged (deduplicated)
        // view; each stream's pre-dedup input keeps the full per-stream cap.
        let format = self.destination.format;
        let iceberg_field_ids = self.iceberg_field_ids.clone();
        let progress = SharedDeduplicationProgress(Rc::new(RefCell::new(progress)));
        let writer = ConfiguredRecordSink::new_regular(
            SupervisedObjectPort {
                inner: self.object_store,
                progress: progress.clone(),
            },
            &self.destination,
            self.pipeline_id,
            self.run_id,
            self.attempt_id,
            self.limits,
        )?
        .with_buffer_limit(self.retained.metrics().limit_bytes)?;
        let mut writer = match iceberg_field_ids.map(|ids| *ids) {
            None => writer,
            Some(IcebergIds::Single(ids)) => writer.with_iceberg_field_ids(Some(ids))?,
            Some(IcebergIds::ByStream(ids)) => writer.with_iceberg_field_ids_by_stream(ids)?,
        };
        let mut remaining_records = input.max_records;
        let mut incremental = BTreeMap::new();
        for stream_index in stream_indexes {
            let primary_key = input
                .primary_keys
                .get(&stream_index)
                .ok_or(ExecutionError::Configuration)?;
            // Move this stream's inputs into the merge. Cloning either vector
            // doubles the largest buffers exactly while compaction is at peak.
            let committed = input
                .committed_objects
                .remove(&stream_index)
                .unwrap_or_default();
            let mut new_records = self.records.remove(&stream_index).unwrap_or_default();
            if self.incremental.contains(&stream_index) {
                let before = self.retained.used();
                match dedup::merge_incremental_with_progress(
                    format,
                    self.destination.schema_of(stream_index),
                    &committed,
                    new_records,
                    primary_key,
                    input.cursors.get(&stream_index),
                    input.max_records,
                    input.max_bytes,
                    &mut progress.clone(),
                    &mut self.retained,
                )? {
                    dedup::IncrementalOutcome::Merged(merged) => {
                        drop(committed);
                        remaining_records = remaining_records
                            .checked_sub(merged.rows.len())
                            .ok_or(ExecutionError::Budget)?;
                        if !merged.rows.is_empty() {
                            writer.page(stream_index, &merged.rows)?;
                            // The rows stay live while the writer fills its own buffers.
                            self.retained.observe_extra(
                                writer.destination_buffer_metrics().peak_buffered_bytes,
                            );
                        }
                        drop(merged.rows);
                        self.retained.release(merged.retained_bytes);
                        incremental.insert(stream_index, merged.replaced);
                        continue;
                    }
                    dedup::IncrementalOutcome::Whole(records) => {
                        // The attempt charged the committed objects it decoded; they are merged
                        // again below, so its charges go back first. The run's own rows stay charged.
                        let leaked = self.retained.used().saturating_sub(before);
                        self.retained.release(leaked);
                        new_records = records;
                    }
                }
            }
            let deduplicated = dedup::merge_output_records_with_progress(
                format,
                self.destination.schema_of(stream_index),
                &committed,
                new_records,
                primary_key,
                input.cursors.get(&stream_index),
                input.max_records,
                input.max_bytes,
                &mut progress.clone(),
                &mut self.retained,
            )?;
            drop(committed);
            remaining_records = remaining_records
                .checked_sub(deduplicated.rows.len())
                .ok_or(ExecutionError::Budget)?;
            if !deduplicated.rows.is_empty() {
                writer.page(stream_index, &deduplicated.rows)?;
                // The winners stay live while the writer fills its own buffers.
                self.retained
                    .observe_extra(writer.destination_buffer_metrics().peak_buffered_bytes);
            }
            drop(deduplicated.rows);
            self.retained.release(deduplicated.retained_bytes);
        }
        let output = writer.finish()?;
        completion(&self.retained, output, incremental)
    }

    /// Merge the rows buffered for `stream_index` (one repair window) into the committed view
    /// `input` carries, by the same rule and the same merge as [`Self::finish`], and write the merged
    /// view as new objects. The sink keeps nothing of the stream afterwards, so the next window
    /// buffers again from empty. The merge is in memory: a view that does not fit the dedup buffer
    /// fails with a budget error, and nothing is staged.
    ///
    /// The objects of each window stage under a directory of their own, so two windows of one run
    /// never write the same name.
    pub(crate) fn merge_window(
        &mut self,
        stream_index: usize,
        mut input: runnel_core::execution::DeduplicationInput,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<Vec<StagedObject>, ExecutionError> {
        if self.spill.is_some()
            || input.max_records == 0
            || input.max_records > MAX_DEDUP_BUFFER_RECORDS
            || input.max_bytes == 0
            || input.max_bytes > MAX_DEDUP_BUFFER_BYTES
        {
            return Err(ExecutionError::Budget);
        }
        let primary_key = input
            .primary_keys
            .get(&stream_index)
            .ok_or(ExecutionError::Configuration)?;
        let committed = input
            .committed_objects
            .remove(&stream_index)
            .unwrap_or_default();
        let new_records = self.records.remove(&stream_index).unwrap_or_default();
        // The window's rows leave the buffer: the next window counts from what is left.
        self.record_count = self.record_count.saturating_sub(new_records.len());
        if self.records.values().all(Vec::is_empty) {
            self.encoded_bytes = 0;
        }
        if new_records.is_empty() {
            return Ok(Vec::new());
        }
        self.merged_windows += 1;
        let mut destination = self.destination.clone();
        let directory = runnel_core::execution::stream_dir(&destination.stream_dirs, stream_index);
        destination.stream_dirs.insert(
            stream_index,
            format!("{directory}/merge-{:05}", self.merged_windows),
        );
        let format = destination.format;
        let iceberg_field_ids = self.iceberg_field_ids.clone();
        let progress = SharedDeduplicationProgress(Rc::new(RefCell::new(progress)));
        let writer = ConfiguredRecordSink::new_regular(
            SupervisedObjectPort {
                inner: BorrowedObjectPort(&mut self.object_store),
                progress: progress.clone(),
            },
            &destination,
            self.pipeline_id.clone(),
            self.run_id.clone(),
            self.attempt_id.clone(),
            self.limits,
        )?
        .with_buffer_limit(self.retained.metrics().limit_bytes)?;
        let mut writer = match iceberg_field_ids.map(|ids| *ids) {
            None => writer,
            Some(IcebergIds::Single(ids)) => writer.with_iceberg_field_ids(Some(ids))?,
            Some(IcebergIds::ByStream(ids)) => writer.with_iceberg_field_ids_by_stream(ids)?,
        };
        let deduplicated = dedup::merge_output_records_with_progress(
            format,
            destination.schema_of(stream_index),
            &committed,
            new_records,
            primary_key,
            input.cursors.get(&stream_index),
            input.max_records,
            input.max_bytes,
            &mut progress.clone(),
            &mut self.retained,
        )?;
        drop(committed);
        if !deduplicated.rows.is_empty() {
            writer.page(stream_index, &deduplicated.rows)?;
            // The winners stay live while the writer fills its own buffers.
            self.retained
                .observe_extra(writer.destination_buffer_metrics().peak_buffered_bytes);
        }
        drop(deduplicated.rows);
        self.retained.release(deduplicated.retained_bytes);
        Ok(writer.finish()?.objects)
    }

    /// [`DeduplicatingRecordSink::finish`] through the spill files: the same streams, quotas and
    /// winners, written in the same key order, with the merge held to the sink's limit.
    fn finish_spilled(
        mut self,
        mut input: runnel_core::execution::DeduplicationInput,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<SinkCompletion, ExecutionError> {
        let mut spill = self.spill.take().ok_or(ExecutionError::Configuration)?;
        // A caller that read the committed view itself hands it over here; spill it in order.
        for (stream_index, objects) in std::mem::take(&mut input.committed_objects) {
            for object in objects {
                spill.spill_committed(
                    self.destination.format,
                    self.destination.schema_of(stream_index),
                    stream_index,
                    object,
                    input.max_records,
                    input.max_bytes,
                    progress,
                    &mut self.retained,
                )?;
            }
        }
        let mut stream_indexes = spill.stream_indexes();
        stream_indexes.extend(input.primary_keys.keys().copied());
        let iceberg_field_ids = self.iceberg_field_ids.clone();
        let progress = SharedDeduplicationProgress(Rc::new(RefCell::new(progress)));
        let writer = ConfiguredRecordSink::new_regular(
            SupervisedObjectPort {
                inner: self.object_store,
                progress: progress.clone(),
            },
            &self.destination,
            self.pipeline_id,
            self.run_id,
            self.attempt_id,
            self.limits,
        )?
        .with_buffer_limit(self.retained.metrics().limit_bytes)?;
        let mut writer = match iceberg_field_ids.map(|ids| *ids) {
            None => writer,
            Some(IcebergIds::Single(ids)) => writer.with_iceberg_field_ids(Some(ids))?,
            Some(IcebergIds::ByStream(ids)) => writer.with_iceberg_field_ids_by_stream(ids)?,
        };
        // Winners reach the writer in chunks of at most a quarter of the limit.
        let chunk_limit = (self.retained.metrics().limit_bytes / 4).max(1);
        let mut remaining_records = input.max_records;
        for stream_index in stream_indexes {
            let primary_key = input
                .primary_keys
                .get(&stream_index)
                .ok_or(ExecutionError::Configuration)?;
            let mut chunk = Vec::new();
            let mut chunk_bytes = 0_usize;
            let mut write_chunk = |meter: &mut RetainedMeter,
                                   chunk: &mut Vec<Value>,
                                   chunk_bytes: &mut usize|
             -> Result<(), ExecutionError> {
                if !chunk.is_empty() {
                    writer.page(stream_index, chunk)?;
                    // The chunk stays live while the writer fills its own buffers.
                    meter.observe_extra(writer.destination_buffer_metrics().peak_buffered_bytes);
                }
                chunk.clear();
                meter.release(std::mem::take(chunk_bytes));
                Ok(())
            };
            let winners = spill.deduplicate_stream(
                stream_index,
                primary_key,
                input.cursors.get(&stream_index),
                input.max_records,
                &mut self.retained,
                &mut progress.clone(),
                &mut |meter, row| {
                    let retained = retained_value_bytes(&row);
                    if !chunk.is_empty() && chunk_bytes.saturating_add(retained) > chunk_limit {
                        write_chunk(meter, &mut chunk, &mut chunk_bytes)?;
                    }
                    meter.charge(retained)?;
                    chunk_bytes += retained;
                    chunk.push(row);
                    Ok(())
                },
            )?;
            write_chunk(&mut self.retained, &mut chunk, &mut chunk_bytes)?;
            remaining_records = remaining_records
                .checked_sub(winners)
                .ok_or(ExecutionError::Budget)?;
        }
        let output = writer.finish()?;
        // Remove the spill files before the result is handed on.
        drop(spill);
        completion(&self.retained, output, BTreeMap::new())
    }
}

/// The staged objects and the buffer metrics of a finished merge: the meter's peak, or the
/// writer's when that is higher.
fn completion(
    retained: &RetainedMeter,
    output: super::CompleteOutput,
    incremental: BTreeMap<usize, Vec<usize>>,
) -> Result<SinkCompletion, ExecutionError> {
    let mut buffer_metrics = retained.metrics();
    buffer_metrics.peak_buffered_bytes = buffer_metrics
        .peak_buffered_bytes
        .max(output.buffer_metrics.peak_buffered_bytes);
    buffer_metrics.buffered_bytes = retained.used();
    Ok(SinkCompletion {
        objects: output
            .objects
            .into_iter()
            .map(StagedObject::object_ref)
            .collect(),
        buffer_metrics,
        incremental,
    })
}
