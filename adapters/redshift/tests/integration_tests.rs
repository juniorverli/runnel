//! The integration test executable of `runnel-redshift`, next to the standalone `runs` target
//! (see `Cargo.toml` for why). It is named `integration_tests` because `tests/integration.rs`
//! is a test file of its own.
//!
//! Cargo links one executable for every file of `tests/`, so the crate turns the automatic
//! discovery off (`autotests = false`) and links this file and `runs` only. To add a test, put
//! the file in `tests/`, then add a `#[path = "<file>.rs"] mod <file>;` declaration here, in
//! file-name order: a file that is not declared here never runs.

#[path = "integration.rs"]
mod integration;
#[path = "publication.rs"]
mod publication;
#[path = "unit.rs"]
mod unit;
