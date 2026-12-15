//! The one integration test executable of `runnel-destinations`.
//!
//! Cargo links one executable for every file of `tests/`, so the test files are modules of this
//! file and `Cargo.toml` sets `autotests = false`. To add a test, put the file next to this one and
//! declare it below in file-name order; a file that is neither declared here nor named by a
//! `[[test]]` entry in `Cargo.toml` never runs.

#[path = "devnull.rs"]
mod devnull;
#[path = "object_failure_steps.rs"]
mod object_failure_steps;
#[path = "output_contract_conformance.rs"]
mod output_contract_conformance;
