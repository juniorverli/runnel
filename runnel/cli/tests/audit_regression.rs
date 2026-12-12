#![cfg(all(unix, feature = "http", feature = "gcs", feature = "localfs"))]
//! Regression scenarios for the `runnel` binary against a loopback source and a fake Cloud
//! Storage, with no network and no cloud. The expected values are the results recorded when the
//! scenarios were first run.
//!
//! Three kinds of test:
//!
//! - the fast profile runs in the gate, with the workspace tests
//!   (`cargo test -p runnel --test audit_regression`, under a minute);
//! - a `full_*` test waits for a 90 s lease to expire or runs a long scenario. It is ignored in
//!   the gate and runs in the full profile, in about four minutes: `dev/scripts/gate.sh battery`
//!   (`cargo test -p runnel --test audit_regression -- --ignored full_`);
//! - an `open_*` test asserts the acceptance criterion of a known open defect and fails today.
//!   It is ignored with a reason; the change that fixes the defect removes the attribute.
//!   `cargo test -p runnel --test audit_regression -- --ignored open_` runs them.
//!
//! Where each scenario is:
//!
//! | Scenario | Module | Profile |
//! | --- | --- | --- |
//! | the native and the Airbyte path | `paths` | fast |
//! | reconciliation by run | `paths` | fast |
//! | run limits | `paths` | fast; the deadline is full |
//! | failures and recovery | `failures` | fast up to the kill; recovery is full |
//! | verification before the commit, destination prefix | `failures` | fast |
//! | collisions, zombie writers, lease renewal | `collisions` | collisions fast; zombies and lease full |
//! | overwrite, checkpoint (also on `local`) | `overwrite_and_checkpoint` | fast up to the kill |
//! | secrets in output, logs and stored objects | `secrets` | fast |
//! | authentication matrix (26 of 33 cases) | `auth` | fast |
//! | `runnel repair` (plan, run, list, abandon) | `repair` | fast |
//!
//! The open defects and the test that waits for each:
//!
//! | Defect | Test |
//! | --- | --- |
//! | recovery leaves staged objects of an interrupted attempt | `failures::open_recovery_leaves_no_orphan_in_staging` |
//! | a slow verification of many staged objects fails the commit | `collisions::open_a_slow_verification_of_many_objects_still_commits` |
//!
//! The tests that pass today assert only what holds before and after those fixes: where recovery
//! leaves a staged object, they bound the count by what was recorded instead of pinning it.
//! Runs that find nothing new write no row again, so the repeated rows are pinned: only the old
//! versions that `append` keeps.
//!
//! Not in this battery: every scenario on the `flat_parts` layout (its rewrite needs the gRPC
//! surface, which the fake does not serve), the DuckDB destination, the 16 connections killed at
//! varying instants, the 300-run growth table, the held-write variants `z-cas` and `z-cas-alone`,
//! `status` after a run, and the 7 TLS cases of the authentication matrix.

#[path = "audit_regression/fake_gcs.rs"]
mod fake_gcs;
#[path = "support/native.rs"]
mod native;
#[path = "audit_regression/needles.rs"]
mod needles;
#[path = "audit_regression/recon.rs"]
mod recon;
#[path = "audit_regression/scenario.rs"]
mod scenario;
#[path = "audit_regression/source.rs"]
mod source;

#[path = "audit_regression/auth.rs"]
mod auth;
#[path = "audit_regression/collisions.rs"]
mod collisions;
#[path = "audit_regression/emulator.rs"]
mod emulator;
#[path = "audit_regression/failures.rs"]
mod failures;
#[path = "audit_regression/overwrite_and_checkpoint.rs"]
mod overwrite_and_checkpoint;
#[path = "audit_regression/paths.rs"]
mod paths;
#[path = "audit_regression/quality.rs"]
mod quality;
#[path = "audit_regression/repair.rs"]
mod repair;
#[path = "audit_regression/secrets.rs"]
mod secrets;
