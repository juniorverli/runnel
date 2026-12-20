//! The integration test executable of `runnel-clickhouse`, next to the standalone
//! `clickhouse_tests` target (see `Cargo.toml` for why).
//!
//! Cargo links one executable for every file of `tests/`, so the crate turns the automatic
//! discovery off (`autotests = false`) and links this file and `clickhouse_tests` only. To add a
//! test, put the file in `tests/`, then add a `#[path = "<file>.rs"] mod <file>;` declaration
//! here, in file-name order: a file that is not declared here never runs.

// The merged files load the same shared files (the fixtures of dev/test-fixtures, the fake server),
// once per file; each file is its own module copy on purpose.
#![allow(clippy::duplicate_mod)]

#[path = "contract_migration.rs"]
mod contract_migration;
#[path = "failure_steps.rs"]
mod failure_steps;
// Not `mod incremental_run`: the file declares a fixture module of that name, and clippy flags a
// module that has the same name as its containing module (module_inception).
#[path = "incremental_run.rs"]
mod incremental_run_tests;
#[path = "lease.rs"]
mod lease;
#[path = "output_contract_conformance.rs"]
mod output_contract_conformance;
#[path = "publication.rs"]
mod publication;
#[path = "run_context.rs"]
mod run_context;
#[path = "winner_parity.rs"]
mod winner_parity;
