//! The integration test executable of `runnel-iceberg`, next to the standalone live proofs
//! `iceberg_live` and `rest_live` (see `Cargo.toml` for why).
//!
//! Cargo links one executable for every file of `tests/`, so the crate turns the automatic
//! discovery off (`autotests = false`) and links this file and the two live proofs only. To add a
//! test, put the file in `tests/`, then add a `#[path = "<file>.rs"] mod <file>;` declaration
//! here, in file-name order, with the `#[cfg(feature = "...")]` gate the file needs: a file that
//! is not declared here never runs.

// The clients that send bearer tokens refuse plain HTTP before any connection.
#[cfg(feature = "biglake")]
#[path = "bearer_hardening.rs"]
mod bearer_hardening;
#[cfg(feature = "rest")]
#[path = "rest_catalog.rs"]
mod rest_catalog;
#[path = "validation_golden.rs"]
mod validation_golden;
