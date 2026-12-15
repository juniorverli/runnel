//! The integration test executable of `runnel-local`, next to the standalone `store` target
//! (see `Cargo.toml` for why).
//!
//! Cargo links one executable for every file of `tests/`, so the crate turns the automatic
//! discovery off (`autotests = false`) and links this file and `store` only. To add a test, put
//! the file in `tests/`, then add a `#[path = "<file>.rs"] mod <file>;` declaration here, in
//! file-name order: a file that is not declared here never runs.

#[path = "protocol.rs"]
mod protocol;
#[path = "staging_gc.rs"]
mod staging_gc;
