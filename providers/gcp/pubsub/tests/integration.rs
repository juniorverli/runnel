//! The one integration test executable of `runnel-pubsub`.
//!
//! Cargo links one executable for every file of `tests/`, so the crate turns the automatic
//! discovery off (`autotests = false`) and links this file only. To add a test, put the file in
//! `tests/`, then add a `#[path = "<file>.rs"] mod <file>;` declaration here, in file-name order:
//! a file that is not declared here never runs.

// The merged files load the same shared files (the fixtures of dev/test-fixtures, the fake server),
// once per file; each file is its own module copy on purpose.
#![allow(clippy::duplicate_mod)]

#[path = "destination.rs"]
mod destination;
// Not `mod incremental_run`: the file declares a fixture module of that name, and clippy flags a
// module that has the same name as its containing module (module_inception).
#[path = "incremental_run.rs"]
mod incremental_run_tests;
#[path = "output_contract_conformance.rs"]
mod output_contract_conformance;
#[path = "pubsub_loopback.rs"]
mod pubsub_loopback;
#[path = "run_context.rs"]
mod run_context;
