use apache_avro::{Schema, types::Value as AvroValue};
use runnel_core::execution::{
    CompletingRecordSink, DeduplicationProgress, DestinationBufferMetrics, DestinationConfig,
    DestinationFormat, ExecutionError, ObjectPort, RecordSink, SinkCompletion,
};
use serde_json::{Value, json};
#[cfg(test)]
use std::sync::Arc;
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

mod avro_schema;
#[cfg(test)]
#[path = "../tests/unit/buffering_tests.rs"]
mod buffering_tests;
mod contract_rename;
mod csv_format;
mod csv_read;
mod decimal;
mod decode;
mod dedup;
mod dedup_sink;
mod dedup_spill;
mod file_references;
mod format_sink;
pub mod iceberg;
#[cfg(test)]
#[path = "../tests/unit/incremental_merge_tests.rs"]
mod incremental_merge_tests;
use iceberg::IcebergFieldIds;
mod jsonl_format;
mod jsonl_read;
mod mixed_sink;
mod orc_format;
mod orc_read;
mod pages;
mod parquet_concat;
mod parquet_encoding;
mod parts;
mod repartition;
mod repartition_bounds;
#[cfg(test)]
#[path = "../tests/unit/repartition_tests.rs"]
mod repartition_tests;
mod retained;
mod scalar_encoding;
mod visible_date;
#[cfg(test)]
use avro_schema::{avro_type, json_to_avro};
use avro_schema::{avro_writer_schema, required_fields};
pub use contract_rename::rename_columns;
pub use csv_format::CsvFormat;
pub use decode::{
    committed_records_batch, decode_avro_records, decode_committed_batches,
    decode_committed_records, decode_committed_records_batched, decode_csv_records,
    decode_jsonl_records, decode_parquet_records,
};
pub(crate) use decode::{decode_avro_records_with_progress, decode_parquet_records_with_progress};
pub use dedup::{deduplicate_ranked, deduplicate_records, merge_output_records};
pub use dedup_sink::DeduplicatingRecordSink;
pub use dedup_spill::DedupSpill;
pub use file_references::{ColumnError, file_reference_values, string_column_values};
pub use format_sink::{AvroFormat, FormatSink, ParquetFormat};
pub use jsonl_format::JsonlFormat;
pub use mixed_sink::MixedRecordSink;
pub use orc_format::OrcFormat;
pub use orc_read::decode_orc_records;
pub use parquet_concat::{ConcatError, concatenate_parquet, parquet_rows};
use parquet_encoding::parquet_columns;
pub use parquet_encoding::{declared_table_schema, encode_empty_parquet};
use parts::PartSink;
pub use repartition::{RepartitionMapping, RepartitionWriter};
use scalar_encoding::{exact_number_as_f64, parse_date, parse_time, parse_timestamp};
pub use visible_date::{DateScanLimits, DateScanMetrics, scan_visible_dates};

/// Decode one Runnel Avro output object into mapped output records.
/// Both the encoded object size and emitted row count are checked before growth.
pub(crate) struct NoopDeduplicationProgress;

impl DeduplicationProgress for NoopDeduplicationProgress {
    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        Ok(())
    }

    fn bound_write_timeout(&mut self, requested: Duration) -> Result<Duration, ExecutionError> {
        Ok(requested)
    }
}

/// Convert the `primary_key` forms into ordered field paths. An empty string or an empty list
/// declares no key.
pub fn parse_primary_key(value: &Value) -> Result<Vec<Vec<String>>, ExecutionError> {
    runnel_core::mapping::parse_primary_key(value).map_err(|_| ExecutionError::Configuration)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagedObject {
    pub path: String,
    pub stream_index: usize,
    pub part: usize,
    pub records: usize,
    pub bytes: usize,
    pub generation: u64,
    pub sha256: String,
}

impl StagedObject {
    /// The reference the commit protocol publishes for this object.
    pub fn object_ref(self) -> runnel_core::commit::ObjectRef {
        runnel_core::commit::ObjectRef {
            path: self.path,
            generation: self.generation,
            sha256: self.sha256,
            bytes: self.bytes as u64,
            records: self.records as u64,
        }
    }
}

/// Move every object staged for `stream_index` out of `staged` (a checkpoint publishes them).
fn take_staged(staged: &mut Vec<StagedObject>, stream_index: usize) -> Vec<StagedObject> {
    let (taken, kept) = std::mem::take(staged)
        .into_iter()
        .partition(|object| object.stream_index == stream_index);
    *staged = kept;
    taken
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompleteOutput {
    pub objects: Vec<StagedObject>,
    pub buffer_metrics: DestinationBufferMetrics,
}

const DEFAULT_BUFFER_LIMIT: usize = 64 * 1024 * 1024;
const MAX_BUFFER_LIMIT: usize = 256 * 1024 * 1024;

/// The aggregate buffer limit a writer takes under a run budget of `run_memory_bytes`: the 64 MiB
/// default, or half the budget when that is less. A run reserves the whole limit before its first
/// request and keeps 2 x (batch + record) free besides, which validation holds to a quarter of the
/// budget at most, so three quarters of the budget are enough and a half leaves the rest to pages.
/// A pure function of the budget: 36 MiB at the 72 MiB budget of a 256 MiB instance, and the
/// 64 MiB default from a 128 MiB budget up, where a 512 MiB instance sits.
pub const fn buffer_limit_for_run_budget(run_memory_bytes: usize) -> usize {
    let half = run_memory_bytes / 2;
    if half < DEFAULT_BUFFER_LIMIT {
        half
    } else {
        DEFAULT_BUFFER_LIMIT
    }
}

struct BufferBudget {
    limit: usize,
    peak: usize,
    reservation: Option<runnel_core::execution::MemoryPermit>,
}

impl Default for BufferBudget {
    fn default() -> Self {
        Self {
            limit: DEFAULT_BUFFER_LIMIT,
            peak: 0,
            reservation: None,
        }
    }
}

impl BufferBudget {
    fn set_limit(&mut self, bytes: usize) -> Result<(), ExecutionError> {
        if bytes == 0 || bytes > MAX_BUFFER_LIMIT || self.peak > 0 {
            return Err(ExecutionError::Configuration);
        }
        self.limit = bytes;
        Ok(())
    }

    fn metrics(&self, buffered_bytes: usize) -> DestinationBufferMetrics {
        DestinationBufferMetrics {
            buffered_bytes,
            peak_buffered_bytes: self.peak,
            limit_bytes: self.limit,
        }
    }
}

pub enum ConfiguredRecordSink<O: ObjectPort> {
    Avro(AvroRecordSink<O>),
    Parquet(ParquetRecordSink<O>),
    Csv(CsvRecordSink<O>),
    Orc(OrcRecordSink<O>),
    Jsonl(JsonlRecordSink<O>),
    Deduplicating(DeduplicatingRecordSink<O>),
    Mixed(MixedRecordSink<O>),
}

impl<O: ObjectPort> ConfiguredRecordSink<O> {
    pub fn new(
        object_store: O,
        destination: &DestinationConfig,
        pipeline_id: String,
        run_id: String,
        attempt_id: String,
        limits: BatchLimits,
    ) -> Result<Self, ExecutionError> {
        let default_deduplicates = destination.write_mode.is_deduplicated();
        if destination.stream_overrides.keys().any(|index| {
            destination.write_mode_of(*index).is_deduplicated() != default_deduplicates
        }) {
            return Ok(Self::Mixed(MixedRecordSink::new(
                object_store,
                destination,
                pipeline_id,
                run_id,
                attempt_id,
                limits,
            )?));
        }
        if destination.write_mode.is_deduplicated() {
            return Ok(Self::Deduplicating(DeduplicatingRecordSink::new(
                object_store,
                destination,
                pipeline_id,
                run_id,
                attempt_id,
                limits,
            )));
        }
        Self::new_regular(
            object_store,
            destination,
            pipeline_id,
            run_id,
            attempt_id,
            limits,
        )
    }

    /// Build the writer for the validated source selection. Unselected stream
    /// overrides cannot change whether this run needs compaction, checkpoint
    /// support, or date-partition admission.
    pub fn new_for_selection(
        object_store: O,
        destination: &DestinationConfig,
        pipeline_id: String,
        run_id: String,
        attempt_id: String,
        limits: BatchLimits,
        selected_indices: &[usize],
    ) -> Result<Self, ExecutionError> {
        let selected = selected_indices.iter().copied().collect::<BTreeSet<_>>();
        if selected.is_empty() || selected.len() != selected_indices.len() {
            return Err(ExecutionError::Configuration);
        }
        let any_dedup = selected
            .iter()
            .any(|index| destination.write_mode_of(*index).is_deduplicated());
        let any_regular = selected
            .iter()
            .any(|index| !destination.write_mode_of(*index).is_deduplicated());
        let mut sink = if any_dedup && any_regular {
            Self::Mixed(MixedRecordSink::new(
                object_store,
                destination,
                pipeline_id,
                run_id,
                attempt_id,
                limits,
            )?)
        } else if any_dedup {
            Self::Deduplicating(DeduplicatingRecordSink::new(
                object_store,
                destination,
                pipeline_id,
                run_id,
                attempt_id,
                limits,
            ))
        } else {
            Self::new_regular(
                object_store,
                destination,
                pipeline_id,
                run_id,
                attempt_id,
                limits,
            )?
        };
        let partitioned = selected
            .iter()
            .any(|index| destination.date_partitioning_of(*index).is_some());
        sink.set_selected(&selected, partitioned);
        Ok(sink)
    }

    fn set_selected(&mut self, selected: &BTreeSet<usize>, partitioned: bool) {
        match self {
            Self::Avro(sink) => {
                sink.selected = Some(selected.clone());
                sink.selected_partitioning = Some(partitioned);
            }
            Self::Parquet(sink) => {
                sink.selected = Some(selected.clone());
                sink.selected_partitioning = Some(partitioned);
            }
            Self::Csv(sink) => {
                sink.selected = Some(selected.clone());
                sink.selected_partitioning = Some(partitioned);
            }
            Self::Orc(sink) => {
                sink.selected = Some(selected.clone());
                sink.selected_partitioning = Some(partitioned);
            }
            Self::Jsonl(sink) => {
                sink.selected = Some(selected.clone());
                sink.selected_partitioning = Some(partitioned);
            }
            Self::Deduplicating(sink) => sink.set_selected(selected),
            Self::Mixed(sink) => sink.set_selected(selected, partitioned),
        }
    }

    fn new_regular(
        object_store: O,
        destination: &DestinationConfig,
        pipeline_id: String,
        run_id: String,
        attempt_id: String,
        limits: BatchLimits,
    ) -> Result<Self, ExecutionError> {
        match destination.format {
            DestinationFormat::Avro => Ok(Self::Avro(
                AvroRecordSink::new(
                    object_store,
                    destination.prefix.clone(),
                    pipeline_id,
                    run_id,
                    attempt_id,
                    &destination.schema,
                    limits,
                )?
                .with_destination_streams(destination)?,
            )),
            DestinationFormat::Parquet => Ok(Self::Parquet(
                ParquetRecordSink::new(
                    object_store,
                    destination.prefix.clone(),
                    pipeline_id,
                    run_id,
                    attempt_id,
                    &destination.schema,
                    limits,
                )?
                .with_destination_streams(destination)?,
            )),
            DestinationFormat::Csv => Ok(Self::Csv(
                CsvRecordSink::new(
                    object_store,
                    destination.prefix.clone(),
                    pipeline_id,
                    run_id,
                    attempt_id,
                    &destination.schema,
                    limits,
                )?
                .with_destination_streams(destination)?,
            )),
            DestinationFormat::Orc => Ok(Self::Orc(
                OrcRecordSink::new(
                    object_store,
                    destination.prefix.clone(),
                    pipeline_id,
                    run_id,
                    attempt_id,
                    &destination.schema,
                    limits,
                )?
                .with_destination_streams(destination)?,
            )),
            DestinationFormat::Jsonl => Ok(Self::Jsonl(
                JsonlRecordSink::new(
                    object_store,
                    destination.prefix.clone(),
                    pipeline_id,
                    run_id,
                    attempt_id,
                    &destination.schema,
                    limits,
                )?
                .with_destination_streams(destination)?,
            )),
        }
    }

    pub fn finish(self) -> Result<CompleteOutput, ExecutionError> {
        match self {
            Self::Avro(sink) => sink.finish(),
            Self::Parquet(sink) => sink.finish(),
            Self::Csv(sink) => sink.finish(),
            Self::Orc(sink) => sink.finish(),
            Self::Jsonl(sink) => sink.finish(),
            // A repair of an `append_deduped` stream merged and committed each window as it went, so
            // the sink ends holding nothing; one that holds rows merges them at `finish_deduplicated`.
            Self::Deduplicating(sink) if sink.is_empty() => Ok(CompleteOutput {
                objects: Vec::new(),
                buffer_metrics: sink.destination_buffer_metrics(),
            }),
            Self::Deduplicating(_) => Err(ExecutionError::Unsupported),
            Self::Mixed(sink) => sink.finish(),
        }
    }

    fn finish_with_store(
        self,
        progress: Option<&mut dyn DeduplicationProgress>,
    ) -> Result<(O, CompleteOutput), ExecutionError> {
        match self {
            Self::Avro(sink) => sink.finish_with_store(progress),
            Self::Parquet(sink) => sink.finish_with_store(progress),
            Self::Csv(sink) => sink.finish_with_store(progress),
            Self::Orc(sink) => sink.finish_with_store(progress),
            Self::Jsonl(sink) => sink.finish_with_store(progress),
            Self::Deduplicating(_) | Self::Mixed(_) => Err(ExecutionError::Unsupported),
        }
    }

    fn set_initial_buffer_limit(&mut self, bytes: usize) -> Result<(), ExecutionError> {
        match self {
            Self::Avro(sink) => sink.buffer.set_limit(bytes),
            Self::Parquet(sink) => sink.buffer.set_limit(bytes),
            Self::Csv(sink) => sink.buffer.set_limit(bytes),
            Self::Orc(sink) => sink.buffer.set_limit(bytes),
            Self::Jsonl(sink) => sink.buffer.set_limit(bytes),
            Self::Deduplicating(sink) => sink.set_buffer_limit(bytes),
            Self::Mixed(sink) => sink.set_buffer_limit(bytes),
        }
    }

    /// Shrink a regular writer's active budget as the deduplicating buffer
    /// grows. Flush open parts first so their live memory fits the new share.
    fn set_working_buffer_limit(&mut self, bytes: usize) -> Result<(), ExecutionError> {
        if bytes == 0 || bytes > MAX_BUFFER_LIMIT {
            return Err(ExecutionError::Budget);
        }
        match self {
            Self::Avro(sink) => {
                while sink.buffer_usage().0 > bytes || sink.buffer_usage().1 > bytes {
                    sink.flush(sink.largest_part().ok_or(ExecutionError::Budget)?)?;
                }
                sink.buffer.limit = bytes;
            }
            Self::Parquet(sink) => {
                while sink.buffer_usage().0 > bytes || sink.buffer_usage().1 > bytes {
                    sink.flush(sink.largest_part().ok_or(ExecutionError::Budget)?)?;
                }
                sink.buffer.limit = bytes;
            }
            Self::Csv(sink) => {
                while sink.buffer_usage().0 > bytes || sink.buffer_usage().1 > bytes {
                    sink.flush(sink.largest_part().ok_or(ExecutionError::Budget)?)?;
                }
                sink.buffer.limit = bytes;
            }
            Self::Orc(sink) => {
                while sink.buffer_usage().0 > bytes || sink.buffer_usage().1 > bytes {
                    sink.flush(sink.largest_part().ok_or(ExecutionError::Budget)?)?;
                }
                sink.buffer.limit = bytes;
            }
            Self::Jsonl(sink) => {
                while sink.buffer_usage().0 > bytes || sink.buffer_usage().1 > bytes {
                    sink.flush(sink.largest_part().ok_or(ExecutionError::Budget)?)?;
                }
                sink.buffer.limit = bytes;
            }
            Self::Deduplicating(_) | Self::Mixed(_) => return Err(ExecutionError::Configuration),
        }
        Ok(())
    }

    /// Override the aggregate retained-buffer admission limit (1 byte to 256 MiB).
    /// Configure before handing records to the sink. The default is 64 MiB.
    pub fn with_buffer_limit(mut self, bytes: usize) -> Result<Self, ExecutionError> {
        self.set_initial_buffer_limit(bytes)?;
        Ok(self)
    }

    /// Merge the deduplicating modes through spill files under `spill` instead of in memory: an
    /// opt-in runtime setting that changes no document, identity or output row. The sink keeps
    /// its buffer limit for an external sort, so a committed view larger than the buffer merges
    /// instead of being refused. The run's spill subdirectory is created now, so an unusable
    /// directory fails here. `None`, and a sink with no deduplicating stream, change nothing.
    pub fn with_primary_keys(mut self, primary_keys: BTreeMap<usize, Vec<Vec<String>>>) -> Self {
        match &mut self {
            Self::Deduplicating(sink) => sink.set_primary_keys(primary_keys),
            Self::Mixed(sink) => sink.set_primary_keys(primary_keys),
            Self::Avro(_) | Self::Parquet(_) | Self::Csv(_) | Self::Orc(_) | Self::Jsonl(_) => {}
        }
        self
    }

    pub fn with_dedup_spill(mut self, spill: Option<&DedupSpill>) -> Result<Self, ExecutionError> {
        let Some(spill) = spill else {
            return Ok(self);
        };
        match &mut self {
            Self::Deduplicating(sink) => sink.use_dedup_spill(spill)?,
            Self::Mixed(sink) => sink.use_dedup_spill(spill)?,
            Self::Avro(_) | Self::Parquet(_) | Self::Csv(_) | Self::Orc(_) | Self::Jsonl(_) => {}
        }
        Ok(self)
    }

    /// Hand the objects staged at each datetime window's end to the run, which publishes
    /// them with the window's cursor (`commit_granularity: window`). Only an `append`
    /// output checkpoints: a deduplicating sink merges its whole run at the end. A date-partitioned
    /// Avro or Parquet output checkpoints too: each checkpoint stages the open part of every date.
    pub fn with_checkpoints(mut self, enabled: bool) -> Result<Self, ExecutionError> {
        match &mut self {
            _ if !enabled => {}
            Self::Avro(sink) => sink.checkpoints = true,
            Self::Parquet(sink) => sink.checkpoints = true,
            Self::Csv(sink) => sink.checkpoints = true,
            Self::Orc(sink) => sink.checkpoints = true,
            Self::Jsonl(sink) => sink.checkpoints = true,
            _ => return Err(ExecutionError::Configuration),
        }
        Ok(self)
    }
}

impl<O: ObjectPort> ConfiguredRecordSink<O> {
    /// Write Iceberg field IDs into Parquet data files, for `table: iceberg`. Parquet output and the
    /// deduplicating modes can carry them; any other sink refuses rather than writing files Iceberg
    /// cannot read.
    pub fn with_iceberg_field_ids(
        mut self,
        ids: Option<IcebergFieldIds>,
    ) -> Result<Self, ExecutionError> {
        let Some(ids) = ids else {
            return Ok(self);
        };
        match &mut self {
            Self::Parquet(sink) => sink.use_iceberg_field_ids(&ids),
            Self::Deduplicating(sink) => sink.use_iceberg_field_ids(ids),
            _ => return Err(ExecutionError::Configuration),
        }
        Ok(self)
    }

    /// Write each stream's own Iceberg field IDs into that stream's Parquet columns only, for a table
    /// per stream. `ids` is keyed by source index; an index the run does not select is refused, and
    /// so is any sink that cannot carry field IDs. An empty map changes nothing.
    pub fn with_iceberg_field_ids_by_stream(
        mut self,
        ids: BTreeMap<usize, IcebergFieldIds>,
    ) -> Result<Self, ExecutionError> {
        if ids.is_empty() {
            return Ok(self);
        }
        match &mut self {
            Self::Parquet(sink) => {
                if sink
                    .selected
                    .as_ref()
                    .is_some_and(|selected| ids.keys().any(|index| !selected.contains(index)))
                {
                    return Err(ExecutionError::Configuration);
                }
                sink.use_iceberg_field_ids_by_stream(&ids);
            }
            Self::Deduplicating(sink) => sink.use_iceberg_field_ids_by_stream(ids),
            _ => return Err(ExecutionError::Configuration),
        }
        Ok(self)
    }
}

impl<O: ObjectPort> RecordSink for ConfiguredRecordSink<O> {
    fn file_sinks(&self) -> Option<std::sync::Arc<dyn runnel_core::execution::FileSinkProvider>> {
        match self {
            Self::Avro(sink) => sink.file_sinks(),
            Self::Parquet(sink) => sink.file_sinks(),
            Self::Csv(sink) => sink.file_sinks(),
            Self::Orc(sink) => sink.file_sinks(),
            Self::Jsonl(sink) => sink.file_sinks(),
            Self::Deduplicating(sink) => sink.file_sinks(),
            Self::Mixed(sink) => sink.file_sinks(),
        }
    }
    fn retain_destination_reservation(
        &mut self,
        permit: runnel_core::execution::MemoryPermit,
    ) -> Option<runnel_core::execution::MemoryPermit> {
        match self {
            Self::Avro(sink) => sink.retain_destination_reservation(permit),
            Self::Parquet(sink) => sink.retain_destination_reservation(permit),
            Self::Csv(sink) => sink.retain_destination_reservation(permit),
            Self::Orc(sink) => sink.retain_destination_reservation(permit),
            Self::Jsonl(sink) => sink.retain_destination_reservation(permit),
            Self::Deduplicating(sink) => sink.retain_destination_reservation(permit),
            Self::Mixed(sink) => sink.retain_destination_reservation(permit),
        }
    }
    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        match self {
            Self::Avro(sink) => sink.destination_buffer_metrics(),
            Self::Parquet(sink) => sink.destination_buffer_metrics(),
            Self::Csv(sink) => sink.destination_buffer_metrics(),
            Self::Orc(sink) => sink.destination_buffer_metrics(),
            Self::Jsonl(sink) => sink.destination_buffer_metrics(),
            Self::Deduplicating(sink) => sink.destination_buffer_metrics(),
            Self::Mixed(sink) => sink.metrics(),
        }
    }
    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<(), ExecutionError> {
        match self {
            Self::Avro(sink) => sink.page(stream_index, records),
            Self::Parquet(sink) => sink.page(stream_index, records),
            Self::Csv(sink) => sink.page(stream_index, records),
            Self::Orc(sink) => sink.page(stream_index, records),
            Self::Jsonl(sink) => sink.page(stream_index, records),
            Self::Deduplicating(sink) => sink.page(stream_index, records),
            Self::Mixed(sink) => sink.page(stream_index, std::borrow::Cow::Borrowed(records)),
        }
    }

    fn owned_page(
        &mut self,
        stream_index: usize,
        records: Vec<Value>,
    ) -> Result<(), ExecutionError> {
        match self {
            Self::Deduplicating(sink) => sink.owned_page(stream_index, records),
            Self::Mixed(sink) => sink.page(stream_index, std::borrow::Cow::Owned(records)),
            _ => self.page(stream_index, &records),
        }
    }

    fn visit_committed_rows(
        &mut self,
        object: &runnel_core::execution::CommittedObject<'_>,
        on_rows: &mut dyn FnMut(&[Value]) -> Result<(), ExecutionError>,
    ) -> Result<(), ExecutionError> {
        /// What the decode of one object may retain, with its schema.
        const DECODE_MEMORY: usize = 1024 * 1024 * 1024;
        /// Rows handed over at a time.
        const DECODE_BATCH: usize = 8192;
        let records = usize::try_from(object.records).map_err(|_| ExecutionError::Budget)?;
        decode::decode_committed_records_batched(
            object.format,
            object.bytes,
            object.schema_document,
            object.identity,
            object.bytes.len(),
            records.max(1),
            DECODE_MEMORY,
            DECODE_BATCH,
            |batch| on_rows(batch),
        )
    }

    fn wants_checkpoints(&self) -> bool {
        match self {
            Self::Avro(sink) => sink.checkpoints,
            Self::Parquet(sink) => sink.checkpoints,
            Self::Csv(sink) => sink.checkpoints,
            Self::Orc(sink) => sink.checkpoints,
            Self::Jsonl(sink) => sink.checkpoints,
            Self::Deduplicating(_) => false,
            Self::Mixed(_) => false,
        }
    }

    fn take_checkpoint_objects(
        &mut self,
        stream_index: usize,
    ) -> Result<Option<Vec<runnel_core::commit::ObjectRef>>, ExecutionError> {
        self.take_objects(stream_index, |checkpoints, _| checkpoints)
    }

    fn repair_rewrite_rows(
        &mut self,
        stream_index: usize,
        rows: &[Value],
    ) -> Result<Vec<runnel_core::commit::ObjectRef>, ExecutionError> {
        // The window's own objects were taken before this call, so the sink holds nothing of the
        // stream: what it stages now is the rewrite and nothing else.
        self.page(stream_index, rows)?;
        let staged = self.take_checkpoint_objects(stream_index)?;
        staged.ok_or(ExecutionError::Unsupported)
    }

    fn repair_merges_window(&self) -> bool {
        matches!(self, Self::Deduplicating(_))
    }

    fn merge_repair_window(
        &mut self,
        stream_index: usize,
        input: runnel_core::execution::DeduplicationInput,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<Vec<runnel_core::commit::ObjectRef>, ExecutionError> {
        match self {
            Self::Deduplicating(sink) => Ok(sink
                .merge_window(stream_index, input, progress)?
                .into_iter()
                .map(StagedObject::object_ref)
                .collect()),
            _ => Err(ExecutionError::Unsupported),
        }
    }

    fn confirms_pages(&self) -> bool {
        self.confirms_pages_flag()
    }

    fn page_confirmation_due(&self, stream_index: usize) -> bool {
        self.confirmation_due(stream_index)
    }

    fn take_confirmed_page_objects(
        &mut self,
        stream_index: usize,
    ) -> Result<Option<Vec<runnel_core::commit::ObjectRef>>, ExecutionError> {
        self.take_objects(stream_index, |_, pages| pages)
    }
}

impl<O: ObjectPort> CompletingRecordSink for ConfiguredRecordSink<O> {
    fn finish_with_metrics(self) -> Result<SinkCompletion, ExecutionError> {
        let output = ConfiguredRecordSink::finish(self)?;
        Ok(SinkCompletion {
            objects: output
                .objects
                .into_iter()
                .map(StagedObject::object_ref)
                .collect(),
            buffer_metrics: output.buffer_metrics,
            incremental: std::collections::BTreeMap::new(),
        })
    }

    fn finish(self) -> Result<Vec<runnel_core::commit::ObjectRef>, ExecutionError> {
        Ok(ConfiguredRecordSink::finish(self)?
            .objects
            .into_iter()
            .map(StagedObject::object_ref)
            .collect())
    }

    fn finish_deduplicated(
        self,
        input: runnel_core::execution::DeduplicationInput,
    ) -> Result<Vec<runnel_core::commit::ObjectRef>, ExecutionError> {
        self.finish_deduplicated_supervised(input, &mut NoopDeduplicationProgress)
    }

    fn finish_deduplicated_supervised(
        self,
        input: runnel_core::execution::DeduplicationInput,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<Vec<runnel_core::commit::ObjectRef>, ExecutionError> {
        match self {
            Self::Deduplicating(sink) => sink.finish(input, progress).map(|output| output.objects),
            Self::Mixed(sink) => sink
                .finish_deduplicated(input, progress)
                .map(|output| output.objects),
            _ => Err(ExecutionError::Unsupported),
        }
    }

    fn merge_incrementally(&mut self, streams: &std::collections::BTreeSet<usize>) -> bool {
        match self {
            Self::Deduplicating(sink) if !sink.spills() => {
                sink.set_incremental(streams);
                true
            }
            Self::Mixed(sink) if !sink.spills() => {
                sink.set_incremental(streams);
                true
            }
            _ => false,
        }
    }

    fn spills_deduplication(&self) -> bool {
        match self {
            Self::Deduplicating(sink) => sink.spills(),
            Self::Mixed(sink) => sink.spills(),
            Self::Avro(_) | Self::Parquet(_) | Self::Csv(_) | Self::Orc(_) | Self::Jsonl(_) => {
                false
            }
        }
    }

    fn spill_committed_object(
        &mut self,
        stream_index: usize,
        object: Vec<u8>,
        max_records: usize,
        max_bytes: usize,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<(), ExecutionError> {
        match self {
            Self::Deduplicating(sink) => {
                sink.spill_committed_object(stream_index, object, max_records, max_bytes, progress)
            }
            Self::Mixed(sink) => {
                sink.spill_committed_object(stream_index, object, max_records, max_bytes, progress)
            }
            Self::Avro(_) | Self::Parquet(_) | Self::Csv(_) | Self::Orc(_) | Self::Jsonl(_) => {
                Err(ExecutionError::Unsupported)
            }
        }
    }

    fn finish_deduplicated_supervised_with_metrics(
        self,
        input: runnel_core::execution::DeduplicationInput,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<SinkCompletion, ExecutionError> {
        match self {
            Self::Deduplicating(sink) => sink.finish(input, progress),
            Self::Mixed(sink) => sink.finish_deduplicated(input, progress),
            _ => Err(ExecutionError::Unsupported),
        }
    }
}

pub type AvroRecordSink<O> = FormatSink<O, AvroFormat>;
pub type ParquetRecordSink<O> = FormatSink<O, ParquetFormat>;
pub type CsvRecordSink<O> = FormatSink<O, CsvFormat>;

/// The ORC part sink of the object destinations.
pub type OrcRecordSink<O> = FormatSink<O, OrcFormat>;

/// The JSON Lines part sink of the object destinations.
pub type JsonlRecordSink<O> = FormatSink<O, JsonlFormat>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchLimits {
    pub records: usize,
    pub bytes: usize,
    pub upload_timeout: Duration,
}

impl BatchLimits {
    /// The limits a run stages GCS output with: objects of up to 16 MiB of records (as
    /// JSON; encoded capacity is measured separately) or a million records, written as the records
    /// arrive and each uploaded within 30 seconds. The size keeps one upload inside a lease
    /// renewal interval and one verification inside its timeout. The aggregate buffer limit
    /// additionally bounds open parts across streams, while a backfill makes a sixteenth of the objects it made at 1,000
    /// records each.
    pub const fn run_default() -> Self {
        Self {
            records: 1_000_000,
            bytes: 16 * 1024 * 1024,
            upload_timeout: Duration::from_secs(30),
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;
