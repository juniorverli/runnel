//! The run limits `runnel-transform run` takes: the connection's `limits` block, then Runnel Transform's own defaults
//! for the two limits that size a table.

use runnel_core::execution::{ConnectionLimits, Limits};
use runnel_runtime::limits::run_limits;

use super::{DEFAULT_MAX_RECORDS, DEFAULT_MAX_TOTAL_BYTES, table_limits};

#[test]
fn a_run_without_a_limits_block_takes_the_table_defaults() {
    let limits = run_limits(&table_limits(ConnectionLimits::default()));
    assert_eq!(limits.records, 1_000_000);
    assert_eq!(limits.records, DEFAULT_MAX_RECORDS);
    assert_eq!(limits.total_bytes, 256 * 1024 * 1024);
    assert_eq!(limits.total_bytes, DEFAULT_MAX_TOTAL_BYTES);
    // The limits that do not size a table keep the run's defaults.
    let run_default = Limits::run_default();
    assert_eq!(limits.pages, run_default.pages);
    assert_eq!(limits.elapsed, run_default.elapsed);
}

#[test]
fn the_connection_limits_block_wins_over_the_table_defaults() {
    let connection = ConnectionLimits {
        records: Some(5_000),
        total_bytes: Some(1 << 20),
        ..ConnectionLimits::default()
    };
    let limits = run_limits(&table_limits(connection));
    assert_eq!(limits.records, 5_000);
    assert_eq!(limits.total_bytes, 1 << 20);
}
