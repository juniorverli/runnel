//! The integration test executable of `runnel-kafka`, next to the standalone `broker` target
//! (see `Cargo.toml` for why).
//!
//! Cargo links one executable for every file of `tests/`, so the crate turns the automatic
//! discovery off (`autotests = false`) and links this file and `broker` only. To add a test, put
//! the file in `tests/`, then add a `#[path = "<file>.rs"] mod <file>;` declaration here, in
//! file-name order: a file that is not declared here never runs.

// The merged files load the same shared files (the fixtures of dev/test-fixtures, the fake server),
// once per file; each file is its own module copy on purpose.
#![allow(clippy::duplicate_mod)]

#[path = "conformance.rs"]
mod conformance;
// Not `mod incremental_run`: the file declares a fixture module of that name, and clippy flags a
// module that has the same name as its containing module (module_inception).
#[path = "incremental_run.rs"]
mod incremental_run_tests;
