//! Run limits resolved from a Pipeline's `limits` block.
//!
//! The Pipeline is the only place a run's limits live. Any field left out of `limits`
//! keeps the core default (`Limits::run_default()` for runs, `Limits::default()` for probes).
use std::time::Duration;

use runnel_core::execution::{Limits, PipelineLimits};

/// The nine command-line limit flags removed in favour of the Pipeline's `limits` block, paired
/// with the Pipeline key that replaces each flag.
pub const REMOVED_LIMIT_FLAGS: &[(&str, &str)] = &[
    ("--max-requests", "limits.max_requests"),
    ("--max-pages", "limits.max_pages"),
    ("--max-records", "limits.max_records"),
    ("--max-response-bytes", "limits.max_response_bytes"),
    ("--max-total-bytes", "limits.max_total_bytes"),
    ("--max-partitions", "limits.max_partitions"),
    ("--max-retries", "limits.max_retries"),
    (
        "--max-retry-delay-seconds",
        "limits.max_retry_delay_seconds",
    ),
    ("--deadline-seconds", "limits.deadline_seconds"),
];

/// The run's limits: the Pipeline's `limits` block, with [`Limits::run_default`] for any field
/// left out.
pub fn run_limits(pipeline: &PipelineLimits) -> Limits {
    resolve_limits(pipeline, Limits::run_default())
}

/// A probe command's limits (`discover`, `dry-run`, `check`, `read`): the Pipeline's `limits`
/// block, with [`Limits::default`] for any field left out.
pub fn probe_limits(pipeline: &PipelineLimits) -> Limits {
    resolve_limits(pipeline, Limits::default())
}

fn resolve_limits(pipeline: &PipelineLimits, default: Limits) -> Limits {
    Limits {
        requests: pipeline.requests.unwrap_or(default.requests),
        pages: pipeline.pages.unwrap_or(default.pages),
        records: pipeline.records.unwrap_or(default.records),
        response_bytes: pipeline.response_bytes.unwrap_or(default.response_bytes),
        total_bytes: pipeline.total_bytes.unwrap_or(default.total_bytes),
        partitions: pipeline.partitions.unwrap_or(default.partitions),
        retries: pipeline.retries.unwrap_or(default.retries),
        retry_delay: pipeline
            .retry_delay_seconds
            .map_or(default.retry_delay, Duration::from_secs),
        elapsed: pipeline
            .deadline_seconds
            .map_or(default.elapsed, Duration::from_secs),
    }
}

#[cfg(test)]
#[path = "../tests/unit/limits/tests.rs"]
mod tests;
