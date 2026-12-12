//! Bounded, pointer-captured date selection. Dates are read from rows, never paths.
use crate::decode::decode_committed_object;
use crate::retained::RetainedMeter;
use chrono::NaiveDate;
use runnel_core::commit::{
    CommitControlPort, CommitError, HistoryReadContext, visit_stream_view_for_read,
};
use runnel_core::date_partitioning::PARTITION_COLUMN;
use runnel_core::execution::{DeduplicationProgress, DestinationFormat, ExecutionError};
use runnel_core::mapping::OutputIdentity;
use serde_json::Value;
use std::time::Duration;

struct ScanProgress<'a, 'b> {
    history: &'a HistoryReadContext<'b>,
    failure: Option<CommitError>,
}
impl<'a, 'b> ScanProgress<'a, 'b> {
    fn new(history: &'a HistoryReadContext<'b>) -> Self {
        Self {
            history,
            failure: None,
        }
    }

    fn decode(
        &mut self,
        bytes: &[u8],
        schema: &Value,
        format: DestinationFormat,
        max_bytes: usize,
        max_records: usize,
        memory_bytes: usize,
    ) -> Result<(Vec<Value>, RetainedMeter), CommitError> {
        decode_committed_object(
            bytes,
            schema,
            format,
            max_bytes,
            max_records,
            memory_bytes,
            self,
        )
        .map_err(|_| self.failure.unwrap_or(CommitError::InvalidPreparedOutput))
    }
}
impl DeduplicationProgress for ScanProgress<'_, '_> {
    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        self.history.check().map_err(|error| {
            self.failure = Some(error);
            ExecutionError::Deadline
        })
    }
    fn bound_write_timeout(&mut self, timeout: Duration) -> Result<Duration, ExecutionError> {
        self.history.timeout(timeout).map_err(|error| {
            self.failure = Some(error);
            ExecutionError::Deadline
        })
    }
}

fn row_date(row: &Value) -> Result<NaiveDate, CommitError> {
    let date = row
        .get(PARTITION_COLUMN)
        .and_then(Value::as_str)
        .ok_or(CommitError::InvalidPreparedOutput)?;
    let day = NaiveDate::parse_from_str(date, "%Y-%m-%d")
        .map_err(|_| CommitError::InvalidPreparedOutput)?;
    if day.format("%Y-%m-%d").to_string() != date {
        return Err(CommitError::InvalidPreparedOutput);
    }
    Ok(day)
}

/// Limits apply to a whole scan except `max_object_bytes` and `memory_bytes`, which
/// apply to one decoded object. The memory figure is a retained-buffer estimate, not RSS.
#[derive(Clone, Copy, Debug)]
pub struct DateScanLimits {
    pub max_objects: u64,
    pub max_object_bytes: usize,
    pub max_input_bytes: u64,
    pub max_records: u64,
    pub memory_bytes: usize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DateScanMetrics {
    pub objects_read: u64,
    pub input_bytes: u64,
    pub records_read: u64,
    pub records_matched: u64,
    /// Maximum number of references exposed at once, including an inline pointer batch.
    pub peak_batch_objects: usize,
    pub peak_estimated_bytes: usize,
}

/// Scan the captured view for an inclusive date range. The supplied schema document must
/// hash to `identity` and describe a direct partitioned Avro or Parquet mapper. All visible
/// objects are read and decoded: there is no path-based pruning. Rows are delivered in
/// committed order; callbacks can precede a later error, so consumers must discard partial
/// results unless this function succeeds. `None` means no published stream exists.
#[allow(clippy::too_many_arguments)]
pub fn scan_visible_dates<S: CommitControlPort>(
    store: &mut S,
    connection_id: &str,
    stream: &str,
    identity: &OutputIdentity,
    schema_document: &Value,
    format: DestinationFormat,
    start: NaiveDate,
    end: NaiveDate,
    limits: DateScanLimits,
    timeout: Duration,
    mut consume: impl FnMut(Value) -> Result<(), CommitError>,
) -> Result<Option<DateScanMetrics>, CommitError> {
    if start > end
        || limits.max_objects == 0
        || limits.max_object_bytes == 0
        || limits.max_input_bytes == 0
        || limits.max_records == 0
        || limits.memory_bytes == 0
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let (mapper, partitioned, _) =
        crate::repartition::verified_mapper(schema_document, identity, format)
            .map_err(|_| CommitError::InvalidPreparedOutput)?;
    if !partitioned {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let schema = mapper.format_schema();
    let mut metrics = DateScanMetrics::default();
    let found = visit_stream_view_for_read(
        store,
        connection_id,
        stream,
        timeout,
        |store, visible_identity, objects, history| {
            if visible_identity != identity {
                return Err(CommitError::InvalidPreparedOutput);
            }
            metrics.peak_batch_objects = metrics.peak_batch_objects.max(objects.len());
            for reference in objects {
                history.check()?;
                metrics.objects_read = metrics
                    .objects_read
                    .checked_add(1)
                    .filter(|n| *n <= limits.max_objects)
                    .ok_or(CommitError::InvalidPreparedOutput)?;
                metrics.input_bytes = metrics
                    .input_bytes
                    .checked_add(reference.bytes)
                    .filter(|n| *n <= limits.max_input_bytes)
                    .ok_or(CommitError::InvalidPreparedOutput)?;
                let records_left = limits
                    .max_records
                    .checked_sub(metrics.records_read)
                    .ok_or(CommitError::InvalidPreparedOutput)?;
                if reference.records > records_left {
                    return Err(CommitError::InvalidPreparedOutput);
                }
                let remaining = usize::try_from(records_left).unwrap_or(usize::MAX).max(1);
                let read_limit = limits.max_object_bytes.min(limits.memory_bytes);
                if reference.bytes > u64::try_from(read_limit).unwrap_or(u64::MAX) {
                    return Err(CommitError::InvalidPreparedOutput);
                }
                let bytes = history.complete(store.read_output(
                    reference,
                    read_limit,
                    history.timeout(timeout)?,
                ))?;
                let mut progress = ScanProgress::new(history);
                let (rows, meter) = progress.decode(
                    &bytes,
                    schema,
                    format,
                    read_limit,
                    remaining,
                    limits.memory_bytes,
                )?;
                metrics.peak_estimated_bytes = metrics
                    .peak_estimated_bytes
                    .max(meter.metrics().peak_buffered_bytes);
                if rows.len() as u64 != reference.records {
                    return Err(CommitError::InvalidPreparedOutput);
                }
                metrics.records_read = metrics
                    .records_read
                    .checked_add(reference.records)
                    .ok_or(CommitError::InvalidPreparedOutput)?;
                for row in rows {
                    history.check()?;
                    let day = row_date(&row)?;
                    if (start..=end).contains(&day) {
                        consume(row)?;
                        metrics.records_matched += 1;
                    }
                }
            }
            Ok(())
        },
    )?;
    Ok(found.then_some(metrics))
}

#[cfg(test)]
#[path = "../tests/unit/visible_date/tests.rs"]
mod tests;
