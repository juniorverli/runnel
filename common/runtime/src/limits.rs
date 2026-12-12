//! Run limits resolved from a Connection's `limits` block.
//!
//! The Connection is the only place a pipeline's run limits live. Any field left out of `limits`
//! keeps the core default (`Limits::run_default()` for runs, `Limits::default()` for probes).
use std::time::Duration;

use runnel_core::execution::{ConnectionLimits, Limits};

/// The nine command-line limit flags removed in favour of the Connection's `limits` block, paired
/// with the Connection key that replaces each flag.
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

/// The run's limits: the Connection's `limits` block, with [`Limits::run_default`] for any field
/// left out.
pub fn run_limits(connection: &ConnectionLimits) -> Limits {
    resolve_limits(connection, Limits::run_default())
}

/// A probe command's limits (`discover`, `dry-run`, `check`, `read`): the Connection's `limits`
/// block, with [`Limits::default`] for any field left out.
pub fn probe_limits(connection: &ConnectionLimits) -> Limits {
    resolve_limits(connection, Limits::default())
}

fn resolve_limits(connection: &ConnectionLimits, default: Limits) -> Limits {
    Limits {
        requests: connection.requests.unwrap_or(default.requests),
        pages: connection.pages.unwrap_or(default.pages),
        records: connection.records.unwrap_or(default.records),
        response_bytes: connection.response_bytes.unwrap_or(default.response_bytes),
        total_bytes: connection.total_bytes.unwrap_or(default.total_bytes),
        partitions: connection.partitions.unwrap_or(default.partitions),
        retries: connection.retries.unwrap_or(default.retries),
        retry_delay: connection
            .retry_delay_seconds
            .map_or(default.retry_delay, Duration::from_secs),
        elapsed: connection
            .deadline_seconds
            .map_or(default.elapsed, Duration::from_secs),
    }
}

#[cfg(test)]
#[path = "../tests/unit/limits/tests.rs"]
mod tests;
