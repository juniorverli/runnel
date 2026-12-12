//! The part sink core shared by the Avro and Parquet record sinks. It owns the stream state, the
//! part bookkeeping, the staging tail of `flush` and the page path. Each format supplies its
//! writer schema, its part state and its encoder through [`PartFormat`].
use crate::avro_schema::{avro_writer_schema, json_to_avro};
use crate::iceberg::IcebergFieldIds;
use crate::parquet_encoding::{ParquetColumns, add_field_ids, parquet_batch, parquet_columns};
use crate::parts::{
    ByStream, PartCounters, PartKey, PartSink, admit_partition, other_open_part, part_bookkeeping,
    part_path, validate_partition_schema, write_routed_page,
};
use crate::{BatchLimits, BufferBudget, CompleteOutput, StagedObject};
use apache_avro::{
    Codec, DeflateSettings, Schema, Writer, ZstandardSettings, types::Value as AvroValue,
};
use arrow_array::RecordBatch;
use miniz_oxide::deflate::CompressionLevel;
use parquet::{
    arrow::arrow_writer::ArrowWriter,
    basic::{Compression as ParquetCodec, GzipLevel, ZstdLevel},
    file::{metadata::KeyValue, properties::WriterProperties},
    schema::types::ColumnPath,
};
use runnel_core::execution::{
    Compression, DeduplicationProgress, DestinationBufferMetrics, DestinationConfig,
    ExecutionError, ObjectPort, RecordSink, write_immutable_part,
};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

pub(crate) mod sealed {
    pub trait Sealed {}
}

/// The format-specific half of a part sink. Only this module implements it. Its signatures name
/// no crate-private type, so the trait can stay public for the public sink types it bounds.
pub trait PartFormat: Sized + sealed::Sealed {
    /// One stream's open part.
    type Part: Default;
    /// A page slice converted to the format's values, before its part is opened.
    type Prepared;
    /// The file extension of a staged part.
    const EXTENSION: &'static str;

    /// The format's state for the destination's writer schema.
    fn new(json_schema: &Value) -> Result<Self, ExecutionError>;
    /// Give each stream the writer schema the destination names for it.
    fn with_destination_streams(
        self,
        destination: &DestinationConfig,
    ) -> Result<Self, ExecutionError>;

    fn part_number(part: &Self::Part) -> usize;
    /// The records and the JSON bytes a part holds.
    fn counts(part: &Self::Part) -> (usize, usize);
    fn counters(part: &mut Self::Part) -> PartCountersMut<'_>;
    /// The writer memory a part holds, measured the way the buffer budget counts it.
    fn retained_bytes(part: &Self::Part) -> usize;
    /// Convert a page slice of one stream. Nothing is opened yet: a failure leaves no part behind.
    fn prepare(
        &self,
        stream_index: usize,
        records: &[Value],
    ) -> Result<Self::Prepared, ExecutionError>;
    /// Add the converted records to the stream's part.
    fn append(
        &self,
        identity: &PartIdentity<'_>,
        stream_index: usize,
        part: &mut Self::Part,
        prepared: Self::Prepared,
    ) -> Result<(), ExecutionError>;
    /// Take the finished part's bytes, or `None` when there is nothing to write. `other_retained`
    /// is the retained memory of the other open parts; `peak` is the buffer peak to raise.
    fn finish_part(
        part: &mut Self::Part,
        other_retained: usize,
        peak: &mut usize,
    ) -> Result<Option<Vec<u8>>, ExecutionError>;
    /// The empty part that follows `part`, numbered one higher.
    fn next_part(part: Self::Part) -> Self::Part;
}

/// The identity every staged part's path and metadata carry.
pub struct PartIdentity<'a> {
    pub connection_id: &'a str,
    pub run_id: &'a str,
    pub attempt_id: &'a str,
}

/// One part's counters, borrowed through its format. The trait hands these out, so it does not
/// name the crate-private counters type itself.
pub struct PartCountersMut<'a>(pub(crate) &'a mut PartCounters);

impl<'a> PartCountersMut<'a> {
    pub(crate) fn into_mut(self) -> &'a mut PartCounters {
        self.0
    }
}

/// A part sink for the format `F`: the state shared by every format's sink.
pub struct FormatSink<O: ObjectPort, F: PartFormat> {
    pub(crate) object_store: O,
    pub(crate) prefix: String,
    pub(crate) connection_id: String,
    pub(crate) run_id: String,
    pub(crate) attempt_id: String,
    pub(crate) max_records: usize,
    pub(crate) max_bytes: usize,
    pub(crate) timeout: Duration,
    pub(crate) streams: BTreeMap<PartKey, F::Part>,
    pub(crate) partitioned: bool,
    pub(crate) partitioned_overrides: BTreeMap<usize, bool>,
    pub(crate) selected_partitioning: Option<bool>,
    pub(crate) selected: Option<BTreeSet<usize>>,
    pub(crate) staged: Vec<StagedObject>,
    /// The staging directory of each stream named after it.
    pub(crate) stream_dirs: BTreeMap<usize, String>,
    /// Whether the run takes this sink's staged objects at each checkpoint.
    pub(crate) checkpoints: bool,
    /// Whether the run takes the staged objects of each complete full-refresh page, to keep
    /// them for an interrupted run's continuation.
    pub(crate) confirm_pages: bool,
    pub(crate) buffer: BufferBudget,
    format: F,
}

impl<O: ObjectPort, F: PartFormat> FormatSink<O, F> {
    pub(crate) fn has_partitioning(&self) -> bool {
        self.selected_partitioning.unwrap_or_else(|| {
            self.partitioned || self.partitioned_overrides.values().any(|enabled| *enabled)
        })
    }

    pub fn new(
        object_store: O,
        prefix: String,
        connection_id: String,
        run_id: String,
        attempt_id: String,
        json_schema: &Value,
        limits: BatchLimits,
    ) -> Result<Self, ExecutionError> {
        if limits.records == 0 || limits.bytes == 0 || limits.upload_timeout.is_zero() {
            return Err(ExecutionError::Configuration);
        }
        Ok(Self {
            object_store,
            prefix: prefix.trim_matches('/').to_owned(),
            connection_id,
            run_id,
            attempt_id,
            format: F::new(json_schema)?,
            max_records: limits.records,
            max_bytes: limits.bytes,
            timeout: limits.upload_timeout,
            streams: BTreeMap::new(),
            partitioned: false,
            partitioned_overrides: BTreeMap::new(),
            selected_partitioning: None,
            selected: None,
            staged: Vec::new(),
            stream_dirs: BTreeMap::new(),
            checkpoints: false,
            confirm_pages: false,
            buffer: BufferBudget::default(),
        })
    }

    pub fn object_store(&self) -> &O {
        &self.object_store
    }

    pub fn with_buffer_limit(mut self, bytes: usize) -> Result<Self, ExecutionError> {
        self.buffer.set_limit(bytes)?;
        Ok(self)
    }

    /// Encode each stream `destination` gives a schema of its own with that schema, and stage
    /// each stream under the directory `destination` names it.
    pub fn with_destination_streams(
        mut self,
        destination: &DestinationConfig,
    ) -> Result<Self, ExecutionError> {
        validate_partition_schema(destination)?;
        self.partitioned = destination.date_partitioning.is_some();
        self.partitioned_overrides = destination
            .stream_overrides
            .iter()
            .filter_map(|(index, stream)| {
                stream
                    .date_partitioning
                    .as_ref()
                    .map(|policy| (*index, policy.is_some()))
            })
            .collect();
        self.format = self.format.with_destination_streams(destination)?;
        self.stream_dirs = destination.stream_dirs.clone();
        Ok(self)
    }

    /// Stage the open part of every date of `stream_index` (the unpartitioned part too), in key
    /// order, so a checkpoint holds everything the stream has buffered. A date's part keeps its
    /// number, so the next part of that date takes the next name.
    pub(crate) fn flush_stream(&mut self, stream_index: usize) -> Result<(), ExecutionError> {
        let keys = self
            .streams
            .keys()
            .filter(|key| key.stream == stream_index)
            .copied()
            .collect::<Vec<_>>();
        for key in keys {
            self.flush(key)?;
        }
        Ok(())
    }

    pub fn finish(self) -> Result<CompleteOutput, ExecutionError> {
        self.finish_with_store(None).map(|(_, output)| output)
    }

    pub(crate) fn finish_with_store(
        mut self,
        mut progress: Option<&mut dyn DeduplicationProgress>,
    ) -> Result<(O, CompleteOutput), ExecutionError> {
        let timeout = self.timeout;
        for stream_index in self.streams.keys().copied().collect::<Vec<_>>() {
            if let Some(progress) = progress.as_deref_mut() {
                progress.checkpoint()?;
                self.timeout = progress.bound_write_timeout(timeout)?;
            }
            self.flush(stream_index)?;
        }
        Ok((
            self.object_store,
            CompleteOutput {
                objects: self.staged,
                buffer_metrics: self.buffer.metrics(0),
            },
        ))
    }
}

impl<O: ObjectPort, F: PartFormat> PartSink for FormatSink<O, F> {
    fn admit_part(&mut self, key: PartKey) -> Result<(), ExecutionError> {
        admit_partition(&self.streams, key, self.buffer.limit)
    }
    fn preserve_partition_order(&mut self, key: PartKey) -> Result<(), ExecutionError> {
        while let Some(previous) = other_open_part(&self.streams, key, |part| F::counts(part).0) {
            self.flush(previous)?;
        }
        Ok(())
    }
    fn buffer_limit(&self) -> usize {
        self.buffer.limit
    }

    fn buffer_usage(&self) -> (usize, usize) {
        let bookkeeping = if self.has_partitioning() {
            part_bookkeeping::<F::Part>(self.streams.len())
        } else {
            0
        };
        self.streams
            .values()
            .fold((bookkeeping, bookkeeping), |(json, retained), part| {
                (
                    json.saturating_add(F::counts(part).1),
                    retained.saturating_add(F::retained_bytes(part)),
                )
            })
    }

    fn largest_part(&self) -> Option<PartKey> {
        self.streams
            .iter()
            .filter(|(_, part)| F::counts(part).0 > 0)
            .max_by_key(|(_, part)| F::retained_bytes(part))
            .map(|(index, _)| *index)
    }

    fn observe_buffer_peak(&mut self, extra_bytes: usize) {
        self.buffer.peak = self
            .buffer
            .peak
            .max(self.buffer_usage().1.saturating_add(extra_bytes));
    }

    fn part_limits(&self) -> (usize, usize) {
        (self.max_records, self.max_bytes)
    }

    fn counters(&mut self, key: PartKey) -> &mut PartCounters {
        F::counters(self.streams.entry(key).or_default()).into_mut()
    }

    fn encode(&mut self, key: PartKey, records: &[Value]) -> Result<(), ExecutionError> {
        if records.is_empty() {
            return Ok(());
        }
        // Convert before the part exists, so a record that fails to convert opens no part.
        let prepared = self.format.prepare(key.stream, records)?;
        let identity = PartIdentity {
            connection_id: &self.connection_id,
            run_id: &self.run_id,
            attempt_id: &self.attempt_id,
        };
        let part = self.streams.entry(key).or_default();
        self.format.append(&identity, key.stream, part, prepared)
    }

    fn flush(&mut self, key: PartKey) -> Result<(), ExecutionError> {
        let stream_index = key.stream;
        let other_retained = self
            .streams
            .iter()
            .filter(|(index, _)| **index != key)
            .fold(0usize, |total, (_, part)| {
                total.saturating_add(F::retained_bytes(part))
            })
            .saturating_add(if self.has_partitioning() {
                part_bookkeeping::<F::Part>(self.streams.len())
            } else {
                0
            });
        let state = self.streams.entry(key).or_default();
        let Some(data) = F::finish_part(state, other_retained, &mut self.buffer.peak)? else {
            return Ok(());
        };
        let part = F::part_number(state);
        let records = F::counts(state).0;
        let path = part_path(
            &self.prefix,
            &self.connection_id,
            &self.run_id,
            &self.attempt_id,
            &key.directory(&self.stream_dirs),
            part,
            F::EXTENSION,
        );
        let bytes = data.len();
        let object = write_immutable_part(
            &mut self.object_store,
            path,
            data,
            records as u64,
            self.timeout,
        )?;
        self.staged.push(StagedObject {
            path: object.path,
            stream_index,
            part,
            records,
            bytes,
            generation: object.generation,
            sha256: object.sha256,
        });
        let previous = std::mem::take(state);
        *state = F::next_part(previous);
        Ok(())
    }
}

impl<O: ObjectPort, F: PartFormat> RecordSink for FormatSink<O, F> {
    fn file_sinks(&self) -> Option<std::sync::Arc<dyn runnel_core::execution::FileSinkProvider>> {
        self.object_store.file_sinks()
    }

    fn retain_destination_reservation(
        &mut self,
        permit: runnel_core::execution::MemoryPermit,
    ) -> Option<runnel_core::execution::MemoryPermit> {
        self.buffer.reservation.replace(permit)
    }
    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        self.buffer.metrics(self.buffer_usage().1)
    }

    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<(), ExecutionError> {
        if self
            .selected
            .as_ref()
            .is_some_and(|selected| !selected.contains(&stream_index))
        {
            return Err(ExecutionError::Configuration);
        }
        let partitioned = self
            .partitioned_overrides
            .get(&stream_index)
            .copied()
            .unwrap_or(self.partitioned);
        write_routed_page(self, stream_index, records, partitioned)
    }
}

/// Avro's part format: the writer schema and codec, and each part encoded as its records arrive.
pub struct AvroFormat {
    schema: ByStream<Schema>,
    codec: Codec,
}

/// A stream's Avro part, encoded as its records arrive: the container header, then
/// compressed blocks under its sync marker, so the part never holds its records as JSON.
#[derive(Default)]
pub struct AvroPart {
    part: usize,
    pub(crate) counters: PartCounters,
    encoded: Vec<u8>,
    /// The part's sync marker, once its header is written.
    marker: Option<[u8; 16]>,
}

impl sealed::Sealed for AvroFormat {}

impl PartFormat for AvroFormat {
    type Part = AvroPart;
    type Prepared = Vec<AvroValue>;
    const EXTENSION: &'static str = "avro";

    fn new(json_schema: &Value) -> Result<Self, ExecutionError> {
        Ok(Self {
            schema: ByStream::new(avro_writer_schema(json_schema)?),
            codec: Codec::Snappy,
        })
    }

    fn with_destination_streams(
        mut self,
        destination: &DestinationConfig,
    ) -> Result<Self, ExecutionError> {
        self.schema = self.schema.with_streams(destination, avro_writer_schema)?;
        self.codec = avro_codec(destination.compression)?;
        Ok(self)
    }

    fn part_number(part: &AvroPart) -> usize {
        part.part
    }

    fn counts(part: &AvroPart) -> (usize, usize) {
        (part.counters.records, part.counters.bytes)
    }

    fn counters(part: &mut AvroPart) -> PartCountersMut<'_> {
        PartCountersMut(&mut part.counters)
    }

    fn retained_bytes(part: &AvroPart) -> usize {
        part.encoded.capacity()
    }

    fn prepare(
        &self,
        stream_index: usize,
        records: &[Value],
    ) -> Result<Vec<AvroValue>, ExecutionError> {
        let schema = self.schema.of(stream_index);
        records
            .iter()
            .map(|record| json_to_avro(record, schema))
            .collect::<Result<Vec<_>, _>>()
    }

    fn append(
        &self,
        identity: &PartIdentity<'_>,
        stream_index: usize,
        state: &mut AvroPart,
        values: Vec<AvroValue>,
    ) -> Result<(), ExecutionError> {
        let schema = self.schema.of(stream_index);
        let marker = match state.marker {
            Some(marker) => marker,
            None => {
                // The header (with its metadata) ends with the part's sync marker, which every
                // later block of the part repeats.
                let mut writer = Writer::with_codec(schema, &mut state.encoded, self.codec)
                    .map_err(|_| ExecutionError::Sink)?;
                for (key, value) in [
                    ("runnel.connection_id", identity.connection_id.to_owned()),
                    ("runnel.run_id", identity.run_id.to_owned()),
                    ("runnel.attempt_id", identity.attempt_id.to_owned()),
                    ("runnel.stream_index", stream_index.to_string()),
                    (
                        runnel_core::output_contract::VERSION_METADATA_KEY,
                        runnel_core::output_contract::CONTRACT_VERSION.to_string(),
                    ),
                ] {
                    writer
                        .add_user_metadata(key.into(), value)
                        .map_err(|_| ExecutionError::Sink)?;
                }
                writer.flush().map_err(|_| ExecutionError::Sink)?;
                drop(writer);
                let marker: [u8; 16] = state
                    .encoded
                    .get(state.encoded.len().saturating_sub(16)..)
                    .and_then(|tail| tail.try_into().ok())
                    .ok_or(ExecutionError::Sink)?;
                state.marker = Some(marker);
                marker
            }
        };
        let mut writer =
            Writer::append_to_with_codec(schema, &mut state.encoded, self.codec, marker)
                .map_err(|_| ExecutionError::Sink)?;
        for value in values {
            writer
                .append_value(value)
                .map_err(|_| ExecutionError::Sink)?;
        }
        writer.flush().map_err(|_| ExecutionError::Sink)?;
        Ok(())
    }

    fn finish_part(
        part: &mut AvroPart,
        _other_retained: usize,
        _peak: &mut usize,
    ) -> Result<Option<Vec<u8>>, ExecutionError> {
        // Avro never raises the buffer peak here: its parts are already encoded.
        if part.counters.records == 0 {
            return Ok(None);
        }
        Ok(Some(std::mem::take(&mut part.encoded)))
    }

    fn next_part(part: AvroPart) -> AvroPart {
        AvroPart {
            part: part.part + 1,
            ..AvroPart::default()
        }
    }
}

/// The Avro codec a destination's compression names. `Default` is Snappy, the format's default.
fn avro_codec(compression: Compression) -> Result<Codec, ExecutionError> {
    Ok(match compression {
        Compression::Default | Compression::Snappy => Codec::Snappy,
        Compression::None => Codec::Null,
        Compression::Deflate(level) => Codec::Deflate(DeflateSettings::new(deflate_level(level)?)),
        Compression::Zstd(level) => match u8::try_from(level) {
            Ok(level @ 1..=22) => Codec::Zstandard(ZstandardSettings::new(level)),
            _ => return Err(ExecutionError::Configuration),
        },
        Compression::Gzip(_) | Compression::Lz4 => return Err(ExecutionError::Configuration),
    })
}

/// The named miniz_oxide level of an Avro deflate level. Only 0, 1, 6 and 9 have a name, and the
/// destination contract accepts no other.
fn deflate_level(level: u8) -> Result<CompressionLevel, ExecutionError> {
    match level {
        0 => Ok(CompressionLevel::NoCompression),
        1 => Ok(CompressionLevel::BestSpeed),
        6 => Ok(CompressionLevel::DefaultLevel),
        9 => Ok(CompressionLevel::BestCompression),
        _ => Err(ExecutionError::Configuration),
    }
}

/// The Parquet codec a destination's compression names. `Default` is Zstandard level 1.
pub(super) fn parquet_codec(compression: Compression) -> Result<ParquetCodec, ExecutionError> {
    Ok(match compression {
        Compression::Default => parquet_default_codec(),
        Compression::Snappy => ParquetCodec::SNAPPY,
        Compression::None => ParquetCodec::UNCOMPRESSED,
        Compression::Gzip(level) => ParquetCodec::GZIP(
            GzipLevel::try_new(u32::from(level)).map_err(|_| ExecutionError::Configuration)?,
        ),
        Compression::Zstd(level) => ParquetCodec::ZSTD(
            ZstdLevel::try_new(level).map_err(|_| ExecutionError::Configuration)?,
        ),
        Compression::Lz4 => ParquetCodec::LZ4_RAW,
        Compression::Deflate(_) => return Err(ExecutionError::Configuration),
    })
}

fn parquet_default_codec() -> ParquetCodec {
    ParquetCodec::ZSTD(ZstdLevel::try_new(1).expect("Zstd level 1 is valid"))
}

/// High-cardinality per-row raw ID and JSON payload columns where dictionary encoding only adds
/// dictionary page and index overhead.
pub(super) const PARQUET_NO_DICTIONARY_COLUMNS: [&str; 2] = [
    runnel_core::mapping::RUNNEL_RAW_ID_COLUMN,
    runnel_core::output_contract::PAYLOAD_COLUMN,
];

fn parquet_writer_properties(
    compression: ParquetCodec,
    identity: &PartIdentity<'_>,
    stream_index: usize,
) -> WriterProperties {
    let mut builder = WriterProperties::builder()
        .set_max_row_group_row_count(Some(PARQUET_ROW_GROUP_ROWS))
        .set_compression(compression)
        .set_key_value_metadata(Some(vec![
            KeyValue::new(
                "runnel.connection_id".into(),
                identity.connection_id.to_owned(),
            ),
            KeyValue::new("runnel.run_id".into(), identity.run_id.to_owned()),
            KeyValue::new("runnel.attempt_id".into(), identity.attempt_id.to_owned()),
            KeyValue::new("runnel.stream_index".into(), stream_index.to_string()),
            KeyValue::new(
                runnel_core::output_contract::VERSION_METADATA_KEY.into(),
                runnel_core::output_contract::CONTRACT_VERSION.to_string(),
            ),
        ]));
    for column in PARQUET_NO_DICTIONARY_COLUMNS {
        builder = builder.set_column_dictionary_enabled(ColumnPath::from(column), false);
    }
    builder.build()
}

/// Parquet's part format: the writer schema, and each part written as its records arrive.
pub struct ParquetFormat {
    columns: ByStream<ParquetColumns>,
    compression: ParquetCodec,
}

/// A stream's Parquet part, written as its records arrive (row groups of at most
/// [`PARQUET_ROW_GROUP_ROWS`]).
#[derive(Default)]
pub struct ParquetPart {
    part: usize,
    pub(crate) counters: PartCounters,
    pub(crate) writer: Option<ArrowWriter<Vec<u8>>>,
}

const PARQUET_ROW_GROUP_ROWS: usize = 64 * 1024;

impl sealed::Sealed for ParquetFormat {}

impl PartFormat for ParquetFormat {
    type Part = ParquetPart;
    type Prepared = RecordBatch;
    const EXTENSION: &'static str = "parquet";

    fn new(json_schema: &Value) -> Result<Self, ExecutionError> {
        Ok(Self {
            columns: ByStream::new(parquet_columns(json_schema)?),
            compression: parquet_default_codec(),
        })
    }

    fn with_destination_streams(
        mut self,
        destination: &DestinationConfig,
    ) -> Result<Self, ExecutionError> {
        self.columns = self.columns.with_streams(destination, parquet_columns)?;
        self.compression = parquet_codec(destination.compression)?;
        Ok(self)
    }

    fn part_number(part: &ParquetPart) -> usize {
        part.part
    }

    fn counts(part: &ParquetPart) -> (usize, usize) {
        (part.counters.records, part.counters.bytes)
    }

    fn counters(part: &mut ParquetPart) -> PartCountersMut<'_> {
        PartCountersMut(&mut part.counters)
    }

    fn retained_bytes(part: &ParquetPart) -> usize {
        part.writer.as_ref().map_or(0, |writer| {
            writer
                .inner()
                .capacity()
                .saturating_add(writer.memory_size())
        })
    }

    fn prepare(
        &self,
        stream_index: usize,
        records: &[Value],
    ) -> Result<RecordBatch, ExecutionError> {
        let columns = self.columns.of(stream_index);
        parquet_batch(&columns.schema, &columns.fields, records)
    }

    fn append(
        &self,
        identity: &PartIdentity<'_>,
        stream_index: usize,
        state: &mut ParquetPart,
        batch: RecordBatch,
    ) -> Result<(), ExecutionError> {
        let columns = self.columns.of(stream_index);
        let writer = match &mut state.writer {
            Some(writer) => writer,
            None => {
                let properties =
                    parquet_writer_properties(self.compression, identity, stream_index);
                state.writer.insert(
                    ArrowWriter::try_new(Vec::new(), Arc::clone(&columns.schema), Some(properties))
                        .map_err(|_| ExecutionError::Sink)?,
                )
            }
        };
        writer.write(&batch).map_err(|_| ExecutionError::Sink)
    }

    fn finish_part(
        part: &mut ParquetPart,
        other_retained: usize,
        peak: &mut usize,
    ) -> Result<Option<Vec<u8>>, ExecutionError> {
        let Some(writer) = part.writer.take().filter(|_| part.counters.records > 0) else {
            return Ok(None);
        };
        let data = writer.into_inner().map_err(|_| ExecutionError::Sink)?;
        // Finalizing writes the footer and the pending row group into the output Vec.
        *peak = (*peak).max(other_retained.saturating_add(data.capacity()));
        Ok(Some(data))
    }

    fn next_part(part: ParquetPart) -> ParquetPart {
        ParquetPart {
            part: part.part + 1,
            ..ParquetPart::default()
        }
    }
}

impl<O: ObjectPort> FormatSink<O, ParquetFormat> {
    /// Give this sink's columns, and every stream override's, Iceberg field IDs by column name.
    pub(crate) fn use_iceberg_field_ids(&mut self, ids: &IcebergFieldIds) {
        // Each column set numbers its own columns from the table's IDs. One counter shared by the
        // destination's default set and a stream's override would let the default set take IDs that
        // the stream's table never assigned, so the stream's columns got IDs the table does not declare.
        self.format
            .columns
            .for_each_mut(|columns| add_field_ids(columns, &mut ids.clone()));
    }

    /// Give each listed stream's own columns, and no other stream's, the Iceberg field IDs of its own
    /// table. A stream without its own schema first takes a copy of the default columns.
    pub(crate) fn use_iceberg_field_ids_by_stream(
        &mut self,
        ids: &BTreeMap<usize, IcebergFieldIds>,
    ) {
        for (stream_index, ids) in ids {
            let mut ids = ids.clone();
            add_field_ids(self.format.columns.of_mut(*stream_index), &mut ids);
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/format_sink/tests.rs"]
mod tests;
