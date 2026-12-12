//! Writing each stream of a run into parts (staged objects) cut by record count and JSON size,
//! with the writer schema a stream's parts are encoded with.
use runnel_core::date_partitioning::{PARTITION_COLUMN, PartitionDate};
use runnel_core::execution::{DestinationConfig, ExecutionError};
use serde_json::Value;
use std::collections::BTreeMap;

/// A stream's writer schema in a sink's own form: the destination's, or the stream's own
/// (`stream_schemas`).
pub(crate) struct ByStream<T> {
    default: T,
    streams: BTreeMap<usize, T>,
}

impl<T> ByStream<T> {
    /// Apply `f` to the default and to every stream override.
    pub(crate) fn for_each_mut(&mut self, mut f: impl FnMut(&mut T)) {
        f(&mut self.default);
        for value in self.streams.values_mut() {
            f(value);
        }
    }
}

impl<T: Clone> ByStream<T> {
    /// The stream's own value, made from the default when it has none yet.
    pub(crate) fn of_mut(&mut self, stream_index: usize) -> &mut T {
        let default = &self.default;
        self.streams
            .entry(stream_index)
            .or_insert_with(|| default.clone())
    }
}

impl<T> ByStream<T> {
    pub(crate) fn new(default: T) -> Self {
        Self {
            default,
            streams: BTreeMap::new(),
        }
    }

    /// Add the streams' own schemas of `destination`, built as `build` makes the default.
    pub(crate) fn with_streams(
        mut self,
        destination: &DestinationConfig,
        build: impl Fn(&Value) -> Result<T, ExecutionError>,
    ) -> Result<Self, ExecutionError> {
        for (index, schema) in &destination.stream_schemas {
            self.streams.insert(*index, build(schema)?);
        }
        Ok(self)
    }

    pub(crate) fn of(&self, stream_index: usize) -> &T {
        self.streams.get(&stream_index).unwrap_or(&self.default)
    }
}

/// How much of one stream's current part (the object being written) is filled: records
/// and their JSON size, the measure a part is cut by.
#[derive(Default)]
pub(crate) struct PartCounters {
    pub(crate) records: usize,
    pub(crate) bytes: usize,
}

/// Logical stream and optional physical date. None retains the historical key/path.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct PartKey {
    pub(crate) stream: usize,
    pub(crate) day: Option<PartitionDate>,
}

impl PartKey {
    pub(crate) fn unpartitioned(stream: usize) -> Self {
        Self { stream, day: None }
    }
    pub(crate) fn directory(self, dirs: &BTreeMap<usize, String>) -> String {
        let stream = runnel_core::execution::stream_dir(dirs, self.stream);
        self.day.map_or_else(
            || stream.clone(),
            |day| format!("{stream}/{}", day.path_segment()),
        )
    }
}

pub(crate) fn part_bookkeeping<T>(count: usize) -> usize {
    count.saturating_mul(std::mem::size_of::<(PartKey, T)>() + 3 * std::mem::size_of::<usize>())
}

pub(crate) fn admit_partition<T>(
    parts: &BTreeMap<PartKey, T>,
    key: PartKey,
    limit: usize,
) -> Result<(), ExecutionError> {
    if key.day.is_none() || parts.contains_key(&key) {
        return Ok(());
    }
    if parts
        .keys()
        .filter(|known| known.stream == key.stream)
        .count()
        >= runnel_core::date_partitioning::MAX_PARTITION_DAYS
        || part_bookkeeping::<T>(parts.len() + 1) > limit
    {
        return Err(ExecutionError::Budget);
    }
    Ok(())
}

pub(crate) fn other_open_part<T>(
    parts: &BTreeMap<PartKey, T>,
    key: PartKey,
    records: impl Fn(&T) -> usize,
) -> Option<PartKey> {
    key.day?;
    parts.iter().find_map(|(known, part)| {
        (known.stream == key.stream && *known != key && records(part) > 0).then_some(*known)
    })
}

pub(crate) fn validate_partition_schema(
    destination: &DestinationConfig,
) -> Result<(), ExecutionError> {
    let validate = |schema: &Value| {
        if schema["properties"][PARTITION_COLUMN]["type"] != "string"
            || schema["properties"][PARTITION_COLUMN]["format"] != "date"
            || !schema["required"]
                .as_array()
                .is_some_and(|required| required.iter().any(|name| name == PARTITION_COLUMN))
        {
            return Err(ExecutionError::Configuration);
        }
        Ok(())
    };
    if destination.date_partitioning.is_some() {
        validate(&destination.schema)?;
    }
    for index in destination
        .stream_schemas
        .keys()
        .chain(destination.stream_overrides.keys())
    {
        if destination.date_partitioning_of(*index).is_some() {
            validate(destination.schema_of(*index))?;
        }
    }
    Ok(())
}

/// A sink that writes each stream into parts cut by record count and JSON size.
pub(crate) trait PartSink {
    fn admit_part(&mut self, key: PartKey) -> Result<(), ExecutionError>;
    fn preserve_partition_order(&mut self, key: PartKey) -> Result<(), ExecutionError>;
    /// The most records and JSON bytes a part holds.
    fn part_limits(&self) -> (usize, usize);
    fn counters(&mut self, key: PartKey) -> &mut PartCounters;
    /// Add records to the stream's current part.
    fn encode(&mut self, key: PartKey, records: &[Value]) -> Result<(), ExecutionError>;
    /// Stage the stream's current part as an object, if it holds a record.
    fn flush(&mut self, key: PartKey) -> Result<(), ExecutionError>;
    fn buffer_limit(&self) -> usize;
    /// Aggregate JSON admission bytes and retained format-writer bytes.
    fn buffer_usage(&self) -> (usize, usize);
    fn largest_part(&self) -> Option<PartKey>;
    fn observe_buffer_peak(&mut self, extra_bytes: usize);
}

/// Bound temporary conversion work independently of the input page. One record may be
/// larger, but it must fit both the part limit and the aggregate admission limit.
const ENCODE_SLICE_BYTES: usize = 256 * 1024;

/// Count the serialized JSON without constructing a second copy of a record. Stop as soon as
/// it cannot fit, so admission of an indivisible oversized record does not allocate its bytes.
fn bounded_json_size(record: &Value, limit: usize) -> Result<usize, ExecutionError> {
    runnel_core::execution::bounded_json_size(record, limit).map_err(|error| match error {
        runnel_core::execution::BoundedJsonSizeError::LimitExceeded => ExecutionError::Budget,
        runnel_core::execution::BoundedJsonSizeError::Serialization => ExecutionError::Sink,
    })
}

/// Write one page into the stream's parts: a record that would overfill the current part
/// starts the next one, and a part that reaches a limit is staged at once.
pub(crate) fn write_page(
    sink: &mut impl PartSink,
    key: PartKey,
    records: &[Value],
) -> Result<(), ExecutionError> {
    sink.admit_part(key)?;
    sink.preserve_partition_order(key)?;
    let (max_records, max_bytes) = sink.part_limits();
    let mut start = 0;
    while start < records.len() {
        let mut end = start;
        let mut chunk_bytes = 0usize;
        let (part_records, part_bytes) = {
            let counters = sink.counters(key);
            (counters.records, counters.bytes)
        };
        while end < records.len() {
            let bytes = bounded_json_size(&records[end], max_bytes.min(sink.buffer_limit()))?;
            if part_records + end - start == max_records
                || part_bytes.saturating_add(chunk_bytes).saturating_add(bytes) > max_bytes
                || (end > start
                    && chunk_bytes.saturating_add(bytes)
                        > ENCODE_SLICE_BYTES.min(sink.buffer_limit()))
            {
                break;
            }
            chunk_bytes += bytes;
            end += 1;
        }
        if end == start {
            sink.flush(key)?;
            continue;
        }
        // Admission covers every open stream, including highly compressible records.
        while sink.buffer_usage().0.saturating_add(chunk_bytes) > sink.buffer_limit() {
            sink.flush(sink.largest_part().ok_or(ExecutionError::Budget)?)?;
        }
        sink.encode(key, &records[start..end])?;
        let counters = sink.counters(key);
        counters.records += end - start;
        counters.bytes += chunk_bytes;
        sink.observe_buffer_peak(0);
        // Encoded capacity and Parquet's writer estimate can exceed JSON admission bytes.
        // Measure before flushing so the reported peak includes the crossing slice.
        while sink.buffer_usage().1 > sink.buffer_limit() {
            sink.flush(sink.largest_part().ok_or(ExecutionError::Budget)?)?;
        }
        let counters = sink.counters(key);
        if counters.records == max_records || counters.bytes == max_bytes {
            sink.flush(key)?;
        }
        start = end;
    }
    Ok(())
}

/// Route contiguous date runs without retaining a second page or creating another writer.
pub(crate) fn write_routed_page(
    sink: &mut impl PartSink,
    stream: usize,
    records: &[Value],
    partitioned: bool,
) -> Result<(), ExecutionError> {
    if !partitioned {
        return write_page(sink, PartKey::unpartitioned(stream), records);
    }
    let day_of = |row: &Value| {
        PartitionDate::from_column(row.get(PARTITION_COLUMN)).map_err(|_| ExecutionError::Response)
    };
    let mut start = 0;
    while start < records.len() {
        let day = day_of(&records[start])?;
        let mut end = start + 1;
        while end < records.len() && day_of(&records[end])? == day {
            end += 1;
        }
        write_page(
            sink,
            PartKey {
                stream,
                day: Some(day),
            },
            &records[start..end],
        )?;
        start = end;
    }
    Ok(())
}

/// The staging path of one part of one stream's output, under the stream's directory in the
/// hidden area: `[<prefix>/]_runnel/staging/<connection>/<run>/<attempt>/<stream>/part-NNNNN.<ext>`.
pub(crate) fn part_path(
    prefix: &str,
    connection_id: &str,
    run_id: &str,
    attempt_id: &str,
    stream_dir: &str,
    part: usize,
    extension: &str,
) -> String {
    [
        prefix,
        runnel_core::commit::hidden_area::HIDDEN_AREA,
        runnel_core::commit::hidden_area::STAGING_DIR,
        connection_id,
        run_id,
        attempt_id,
        stream_dir,
        &format!("part-{part:05}.{extension}"),
    ]
    .into_iter()
    .filter(|segment| !segment.is_empty())
    .collect::<Vec<_>>()
    .join("/")
}

#[cfg(test)]
#[path = "../tests/unit/parts/date_partition_tests.rs"]
mod date_partition_tests;
