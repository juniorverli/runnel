//! One monotonic bound shared by the history reads of a lookup, recovery or claim.
use std::time::{Duration, Instant};

use serde::Serialize;

use super::CommitError;
use crate::execution::CancellationPort;

/// Safe classification without control-store paths or record contents.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoryReadFailure {
    DeadlineExceeded,
    Cancelled,
    InvalidSegment,
    StorageFailed,
    UnregisteredDestination,
}

/// Progress at the first failed boundary. A segment counts only after verification.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct HistoryReadDiagnostic {
    pub failure: HistoryReadFailure,
    pub segment_sequence: Option<u64>,
    pub segments_verified: u64,
    pub elapsed_ms: u64,
}

/// Monotonic elapsed-time source for [`HistoryReadContext`].
pub trait MonotonicClock: Send + Sync {
    fn elapsed(&self) -> Duration;
}

enum ElapsedSource<'a> {
    System(Instant),
    Injected(&'a dyn MonotonicClock),
}

/// Create one context for a complete control phase and reuse it for nested lookups.
/// A fresh phase after source transfer gets a fresh context, so a short history
/// timeout does not become the deadline of the entire run.
pub struct HistoryReadContext<'a> {
    elapsed_source: ElapsedSource<'a>,
    budget: Duration,
    cancellation: Option<&'a dyn CancellationPort>,
    segment_sequence: Option<u64>,
    segments_verified: u64,
}

impl<'a> HistoryReadContext<'a> {
    pub fn new(budget: Duration, cancellation: Option<&'a dyn CancellationPort>) -> Self {
        Self {
            elapsed_source: ElapsedSource::System(Instant::now()),
            budget,
            cancellation,
            segment_sequence: None,
            segments_verified: 0,
        }
    }

    pub fn with_clock(
        budget: Duration,
        cancellation: Option<&'a dyn CancellationPort>,
        clock: &'a dyn MonotonicClock,
    ) -> Self {
        Self {
            elapsed_source: ElapsedSource::Injected(clock),
            budget,
            cancellation,
            segment_sequence: None,
            segments_verified: 0,
        }
    }

    pub fn elapsed(&self) -> Duration {
        match self.elapsed_source {
            ElapsedSource::System(started) => started.elapsed(),
            ElapsedSource::Injected(clock) => clock.elapsed(),
        }
    }

    #[cfg(test)]
    pub(super) fn simulate_elapsed(&mut self, elapsed: Duration) {
        if let ElapsedSource::System(started) = &mut self.elapsed_source {
            *started = started.checked_sub(elapsed).unwrap();
        }
    }

    pub fn segments_verified(&self) -> u64 {
        self.segments_verified
    }

    pub fn diagnostic(&self, failure: HistoryReadFailure) -> HistoryReadDiagnostic {
        HistoryReadDiagnostic {
            failure,
            segment_sequence: self.segment_sequence,
            segments_verified: self.segments_verified,
            elapsed_ms: self.elapsed().as_millis().min(u64::MAX as u128) as u64,
        }
    }

    /// Check both before and after a blocking read or traversal callback.
    pub fn check(&self) -> Result<(), CommitError> {
        if self
            .cancellation
            .is_some_and(CancellationPort::is_cancelled)
        {
            return Err(CommitError::HistoryRead(
                self.diagnostic(HistoryReadFailure::Cancelled),
            ));
        }
        if self.elapsed() >= self.budget {
            return Err(CommitError::HistoryRead(
                self.diagnostic(HistoryReadFailure::DeadlineExceeded),
            ));
        }
        Ok(())
    }

    /// An adapter read can never receive a new full timeout at each hop.
    /// The budget not yet spent; zero once it is.
    pub fn remaining(&self) -> Duration {
        self.budget.saturating_sub(self.elapsed())
    }

    pub fn timeout(&self, per_read: Duration) -> Result<Duration, CommitError> {
        self.check()?;
        let remaining = self.budget.saturating_sub(self.elapsed());
        if remaining.is_zero() || per_read.is_zero() {
            return Err(CommitError::HistoryRead(
                self.diagnostic(HistoryReadFailure::DeadlineExceeded),
            ));
        }
        Ok(per_read.min(remaining))
    }

    /// Check immediately after a blocking effect, including errors and absence.
    /// Preserve protocol/fencing errors while attaching safe progress to storage failures.
    pub fn complete<T>(&self, result: Result<T, CommitError>) -> Result<T, CommitError> {
        self.check()?;
        result.map_err(|error| self.storage_error(error))
    }

    pub(super) fn storage_error(&self, error: CommitError) -> CommitError {
        match error {
            CommitError::StoreFailure => self.segment_error(error),
            _ => error,
        }
    }

    pub(super) fn start_segment(&mut self, sequence: u64) -> Result<(), CommitError> {
        self.segment_sequence = Some(sequence);
        self.check()
    }

    pub(super) fn verified_segment(&mut self) {
        self.segments_verified = self.segments_verified.saturating_add(1);
    }

    pub(super) fn segment_error(&self, error: CommitError) -> CommitError {
        let failure = match error {
            CommitError::HistoryRead(_) => return error,
            CommitError::StoreFailure => HistoryReadFailure::StorageFailed,
            CommitError::UnregisteredDestination => HistoryReadFailure::UnregisteredDestination,
            // Feature diagnostics already contain a safe operator action.
            CommitError::AdapterNotCompiled(_) => return error,
            _ => HistoryReadFailure::InvalidSegment,
        };
        CommitError::HistoryRead(self.diagnostic(failure))
    }
}

/// Compatibility APIs preserve their historical corruption/storage errors while
/// still returning the new deadline diagnostic. Context APIs retain all progress.
pub fn compatibility_error(error: CommitError) -> CommitError {
    match error {
        CommitError::HistoryRead(HistoryReadDiagnostic { failure, .. }) => match failure {
            HistoryReadFailure::InvalidSegment => CommitError::InvalidPointer,
            HistoryReadFailure::StorageFailed => CommitError::StoreFailure,
            HistoryReadFailure::UnregisteredDestination => CommitError::UnregisteredDestination,
            HistoryReadFailure::Cancelled | HistoryReadFailure::DeadlineExceeded => error,
        },
        _ => error,
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commit/history_read/tests.rs"]
mod tests;
