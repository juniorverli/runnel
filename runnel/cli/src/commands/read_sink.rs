//! Bounded in-memory record sink used by the source `read` operations.
use std::io;

use runnel_core::execution::{ExecutionError, RecordSink};
use serde_json::Value;

const MAX_READ_OUTPUT_BYTES: usize = 64 * 1024 * 1024;

pub(super) struct ReadSink {
    pub(super) pages: Vec<(usize, Vec<Value>)>,
    records: usize,
    serialized_bytes: usize,
    max_records: usize,
}

impl ReadSink {
    pub(super) fn new(max_records: usize) -> Self {
        Self {
            pages: Vec::new(),
            records: 0,
            serialized_bytes: 0,
            max_records,
        }
    }
}

impl RecordSink for ReadSink {
    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<(), ExecutionError> {
        if self.records.saturating_add(records.len()) > self.max_records {
            return Err(ExecutionError::Budget);
        }
        let available_bytes = MAX_READ_OUTPUT_BYTES.saturating_sub(self.serialized_bytes);
        let page_bytes = records.iter().try_fold(0usize, |total, record| {
            let remaining = available_bytes.saturating_sub(total);
            let record_bytes = serialized_json_size_bounded(record, remaining)?;
            Ok::<_, ExecutionError>(total.saturating_add(record_bytes))
        })?;
        self.pages.push((stream_index, records.to_vec()));
        self.records += records.len();
        self.serialized_bytes += page_bytes;
        Ok(())
    }
}

/// Measure JSON without allocating a serialized copy. The writer stops as soon
/// as the configured ceiling would be crossed, even for one oversized record.
fn serialized_json_size_bounded(value: &Value, limit: usize) -> Result<usize, ExecutionError> {
    struct Counter {
        bytes: usize,
        limit: usize,
        exceeded: bool,
    }

    impl io::Write for Counter {
        fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
            if buffer.len() > self.limit.saturating_sub(self.bytes) {
                self.exceeded = true;
                return Err(io::Error::other("serialized output limit exceeded"));
            }
            self.bytes += buffer.len();
            Ok(buffer.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let mut counter = Counter {
        bytes: 0,
        limit,
        exceeded: false,
    };
    if serde_json::to_writer(&mut counter, value).is_err() {
        return if counter.exceeded {
            Err(ExecutionError::Budget)
        } else {
            Err(ExecutionError::Sink)
        };
    }
    Ok(counter.bytes)
}

#[cfg(test)]
#[path = "../../tests/unit/commands/read_sink/tests.rs"]
mod tests;
