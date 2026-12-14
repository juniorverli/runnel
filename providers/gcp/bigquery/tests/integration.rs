//! The one integration test executable of `runnel-bigquery`.
//!
//! Cargo links one executable for every file of `tests/`, so the crate turns the automatic
//! discovery off (`autotests = false`) and links this file only. To add a test, put the file in
//! `tests/`, then add a `#[path = "<file>.rs"] mod <file>;` declaration here, in file-name order:
//! a file that is not declared here never runs.

#[path = "bearer_hardening.rs"]
mod bearer_hardening;
#[path = "bigquery_planner_identity_golden.rs"]
mod bigquery_planner_identity_golden;
#[path = "bigquery_planner_metadata_compatibility.rs"]
mod bigquery_planner_metadata_compatibility;
#[path = "bigquery_planner_metadata_names_golden.rs"]
mod bigquery_planner_metadata_names_golden;
#[path = "golden_bigquery_control.rs"]
mod golden_bigquery_control;
#[path = "output_contract_conformance.rs"]
mod output_contract_conformance;
