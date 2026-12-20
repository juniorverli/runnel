//! The integration test executable of `runnel-formats`.
//!
//! Cargo links one executable for every file of `tests/`, so the test files are modules of this
//! file and `Cargo.toml` sets `autotests = false`. To add a test, put the file next to this one and
//! declare it below in file-name order; a file that is neither declared here nor named by a
//! `[[test]]` entry in `Cargo.toml` never runs. A test file that reads the environment, directly or
//! through a helper it includes, or that a script or tool runs by target name, keeps its own
//! `[[test]]` entry instead.

#[path = "column_order.rs"]
mod column_order;
#[path = "compression.rs"]
mod compression;
#[path = "decimal.rs"]
mod decimal;
#[path = "migration_faults.rs"]
mod migration_faults;
#[path = "migration_resume.rs"]
mod migration_resume;
#[path = "output_contract_conformance.rs"]
mod output_contract_conformance;
#[path = "shared_names_golden.rs"]
mod shared_names_golden;
#[path = "sink_golden.rs"]
mod sink_golden;
