//! Automatic maintenance of one connection's storage (`maintenance` block of the Connection
//! document): the settings `runnel serve` runs its maintenance tick with.
//!
//! The block is absent by default and then nothing runs. When present it turns the tick on:
//!
//! ```yaml
//! maintenance:
//!   interval_seconds: 3600   # 300 to 86400, default 3600
//!   min_age_seconds: 1800    # not below the floor, default the floor
//!   time_budget_seconds: 300 # 10 to 3600 and below interval_seconds, default 300
//!   enabled: true            # false keeps the block and turns the tick off
//! ```
//!
//! The floor of `min_age_seconds` is twice the lease TTL plus the run time budget, and never less
//! than 30 minutes: an object a live run staged is always younger than that.
use crate::diagnostics::{Diagnostic, diagnostic};
use serde_json::{Map, Value};
use std::time::Duration;

/// Top-level Connection field that configures the maintenance tick.
pub const MAINTENANCE_FIELD: &str = "maintenance";
/// Diagnostic code emitted when the `maintenance` block violates its contract.
pub const INVALID_MAINTENANCE_CODE: &str = "RNL-MAINTENANCE-INVALID";
/// Shortest tick cadence in seconds.
pub const MIN_MAINTENANCE_INTERVAL_SECONDS: u64 = 300;
/// Longest tick cadence in seconds.
pub const MAX_MAINTENANCE_INTERVAL_SECONDS: u64 = 86_400;
/// Cadence when the block does not set one.
pub const DEFAULT_MAINTENANCE_INTERVAL_SECONDS: u64 = 3_600;
/// Shortest total time budget of one tick, in seconds.
pub const MIN_MAINTENANCE_BUDGET_SECONDS: u64 = 10;
/// Longest total time budget of one tick, in seconds.
pub const MAX_MAINTENANCE_BUDGET_SECONDS: u64 = 3_600;
/// Total time budget of one tick when the block does not set one.
pub const DEFAULT_MAINTENANCE_BUDGET_SECONDS: u64 = 300;
/// The shortest age any maintenance deletion may use, whatever the lease and run budget are.
pub const MIN_AGE_FLOOR_SECONDS: u64 = 30 * 60;
/// The lease TTL a run holds, renewed while it executes.
pub const RUN_LEASE_TTL_SECONDS: u64 = 90;
/// The youngest a landed raw file may be to be collected as an orphan, whatever `min_age_seconds`
/// says (7 days since its last update, which a reuse refreshes).
pub const FILES_MIN_AGE_FLOOR_SECONDS: u64 = 7 * 24 * 60 * 60;
/// The most seconds `min_age_seconds` may name (31 days).
const MAX_MIN_AGE_SECONDS: u64 = 31 * 24 * 60 * 60;

const ALLOWED_FIELDS: &[&str] = &[
    "enabled",
    "interval_seconds",
    "min_age_seconds",
    "time_budget_seconds",
];

/// Validated maintenance settings of a connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MaintenanceConfig {
    /// Time between two ticks, before the per-connection jitter.
    pub interval: Duration,
    /// Only objects last written at least this long ago are deleted.
    pub min_age: Duration,
    /// The longest one tick may take, every collector together.
    pub time_budget: Duration,
}

/// The least `min_age` a deletion may use for a connection whose runs may last
/// `run_deadline_seconds`: twice (lease TTL + run time budget), and at least 30 minutes.
pub fn min_age_floor(run_deadline_seconds: u64) -> Duration {
    let doubled = RUN_LEASE_TTL_SECONDS
        .saturating_add(run_deadline_seconds)
        .saturating_mul(2);
    Duration::from_secs(doubled.max(MIN_AGE_FLOOR_SECONDS))
}

fn invalid(message: &'static str) -> Diagnostic {
    diagnostic(
        INVALID_MAINTENANCE_CODE,
        "connection",
        "/maintenance",
        message,
    )
}

fn seconds_in(
    block: &Map<String, Value>,
    key: &str,
    range: std::ops::RangeInclusive<u64>,
    message: &'static str,
) -> Result<Option<u64>, Diagnostic> {
    match block.get(key) {
        None => Ok(None),
        Some(value) => value
            .as_u64()
            .filter(|seconds| range.contains(seconds))
            .map(Some)
            .ok_or_else(|| invalid(message)),
    }
}

/// Parse and validate the `maintenance` block against the connection's run deadline. `Ok(None)`
/// when the block is absent or has `enabled: false`.
pub fn parse_maintenance_config(
    connection: &Value,
    run_deadline_seconds: u64,
) -> Result<Option<MaintenanceConfig>, Diagnostic> {
    let Some(raw) = connection.get(MAINTENANCE_FIELD) else {
        return Ok(None);
    };
    let block = raw
        .as_object()
        .ok_or_else(|| invalid("maintenance must be an object."))?;
    if block
        .keys()
        .any(|key| !ALLOWED_FIELDS.contains(&key.as_str()))
    {
        return Err(invalid(
            "maintenance may set only enabled, interval_seconds, min_age_seconds and time_budget_seconds.",
        ));
    }
    let enabled = match block.get("enabled") {
        None => true,
        Some(Value::Bool(enabled)) => *enabled,
        Some(_) => return Err(invalid("maintenance.enabled must be true or false.")),
    };
    let interval = seconds_in(
        block,
        "interval_seconds",
        MIN_MAINTENANCE_INTERVAL_SECONDS..=MAX_MAINTENANCE_INTERVAL_SECONDS,
        "maintenance.interval_seconds must be a whole number from 300 to 86400.",
    )?
    .unwrap_or(DEFAULT_MAINTENANCE_INTERVAL_SECONDS);
    let budget = seconds_in(
        block,
        "time_budget_seconds",
        MIN_MAINTENANCE_BUDGET_SECONDS..=MAX_MAINTENANCE_BUDGET_SECONDS,
        "maintenance.time_budget_seconds must be a whole number from 10 to 3600.",
    )?
    .unwrap_or(DEFAULT_MAINTENANCE_BUDGET_SECONDS);
    if budget >= interval {
        return Err(invalid(
            "maintenance.time_budget_seconds must be shorter than maintenance.interval_seconds.",
        ));
    }
    let floor = min_age_floor(run_deadline_seconds);
    let min_age = seconds_in(
        block,
        "min_age_seconds",
        0..=MAX_MIN_AGE_SECONDS,
        "maintenance.min_age_seconds must be a whole number of at most 2678400.",
    )?
    .map_or(floor, Duration::from_secs);
    if min_age < floor {
        return Err(invalid(
            "maintenance.min_age_seconds must be at least twice the lease TTL plus the run deadline, and at least 1800.",
        ));
    }
    Ok(enabled.then_some(MaintenanceConfig {
        interval: Duration::from_secs(interval),
        min_age,
        time_budget: Duration::from_secs(budget),
    }))
}

pub(crate) fn validate_maintenance(connection: &Value, errors: &mut Vec<Diagnostic>) {
    if let Err(error) = parse_maintenance_config(
        connection,
        crate::interval::run_deadline_seconds(connection),
    ) {
        errors.push(error);
    }
}

#[cfg(test)]
#[path = "../tests/unit/maintenance/tests.rs"]
mod tests;
