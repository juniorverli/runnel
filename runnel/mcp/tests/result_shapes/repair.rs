//! The `repair` tools have no test against a real command here. `repair_plan` needs a stream
//! with a committed live cursor and a destination that counts rows by day, `repair_run` reads the
//! source again over the whole range, and `repair_list` and `repair_abandon` need a destination
//! that already holds a repair. Their results are checked from recorded documents
//! (`tests/fixtures/results/repair_*.json`, taken from the values the command tests of
//! `runnel/cli/tests/unit/commands/repair/tests.rs` assert), which the unit test of
//! `src/tools/output.rs` validates against the schemas of `src/tools/output/repair.rs`.

/// The tools whose result a test of this file takes from the real command: none.
pub(super) const CHECKED: &[&str] = &[];
