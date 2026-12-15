//! The integration test executable of `runnel-gcs-client`, next to the standalone emulator
//! targets `emulator_gcs` and `emulator_uploads` (see `Cargo.toml` for why).
//!
//! Cargo links one executable for every file of `tests/`, so the crate turns the automatic
//! discovery off (`autotests = false`) and links this file and the two emulator targets only. To
//! add a test, put the file in `tests/`, then add a `#[path = "<file>.rs"] mod <file>;`
//! declaration here, in file-name order: a file that is not declared here never runs.

// The merged files load the same shared files (the fixtures of dev/test-fixtures, the fake server),
// once per file; each file is its own module copy on purpose.
#![allow(clippy::duplicate_mod)]

#[path = "config_read.rs"]
mod config_read;
#[path = "streaming.rs"]
mod streaming;
#[path = "validation.rs"]
mod validation;
