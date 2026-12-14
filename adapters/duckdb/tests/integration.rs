//! The integration test executable of `runnel-duckdb`, next to the standalone `memory` target
//! (see `Cargo.toml` for why).
//!
//! Cargo links one executable for every file of `tests/`, so the crate turns the automatic
//! discovery off (`autotests = false`) and links this file and `memory` only. To add a test, put
//! the file in `tests/`, then add a `#[path = "<file>.rs"] mod <file>;` declaration here, in
//! file-name order, with the `#[cfg(feature = "...")]` gate the file needs: a file that is not
//! declared here never runs.

// The merged files load the same shared files (the fixtures of dev/test-fixtures, the fake server),
// once per file; each file is its own module copy on purpose.
#![allow(clippy::duplicate_mod)]

#[path = "old_and_new_files.rs"]
mod old_and_new_files;
#[cfg(feature = "airbyte-import")]
#[path = "repair_resume.rs"]
mod repair_resume;
#[cfg(feature = "airbyte-import")]
#[path = "run.rs"]
mod run;
