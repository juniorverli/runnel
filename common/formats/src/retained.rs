//! Estimated heap retained by a deduplicating sink, charged against its buffer limit. The
//! estimate of one value is `runnel_core::execution::retained_value_bytes`, the one the runtime
//! charges everywhere else.
use runnel_core::execution::{DestinationBufferMetrics, ExecutionError};

/// Running total of the estimated heap a sink retains, with its peak and limit.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RetainedMeter {
    used: usize,
    peak: usize,
    limit: usize,
}

impl RetainedMeter {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            used: 0,
            peak: 0,
            limit,
        }
    }

    /// A meter that admits anything, for callers that bound their input another way.
    pub(crate) fn unbounded() -> Self {
        Self::new(usize::MAX)
    }

    /// Admit `bytes` more, or fail with a budget error and admit nothing.
    pub(crate) fn charge(&mut self, bytes: usize) -> Result<(), ExecutionError> {
        let used = self
            .used
            .checked_add(bytes)
            .filter(|used| *used <= self.limit)
            .ok_or(ExecutionError::Budget)?;
        self.used = used;
        self.peak = self.peak.max(used);
        Ok(())
    }

    pub(crate) fn release(&mut self, bytes: usize) {
        self.used = self.used.saturating_sub(bytes);
    }

    /// Record that `extra` bytes held elsewhere were live on top of what this meter holds.
    pub(crate) fn observe_extra(&mut self, extra: usize) {
        self.peak = self.peak.max(self.used.saturating_add(extra));
    }

    pub(crate) fn set_limit(&mut self, limit: usize) {
        self.limit = limit;
    }

    pub(crate) fn used(&self) -> usize {
        self.used
    }

    pub(crate) fn metrics(&self) -> DestinationBufferMetrics {
        DestinationBufferMetrics {
            buffered_bytes: self.used,
            peak_buffered_bytes: self.peak,
            limit_bytes: self.limit,
        }
    }
}
