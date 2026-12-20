//! The one integration test executable of `runnel-enrich-cli`. Cargo links one executable per test target, so
//! the test files of this crate are modules of this one (`autotests = false` in `Cargo.toml`).
//! To add a test file, put it in this folder and add its `#[path]` and `mod` lines below, sorted
//! by name; a file that needs a Cargo feature gets the same `#[cfg(feature = "...")]` line here.
//! A file that cannot share a process (a global allocator, a process-wide registration, a timing
//! measurement, a name that a script or workflow gives to `--test`) gets its own `[[test]]` entry in
//! `Cargo.toml` with a `# standalone:` comment that says why. A test is named
//! `<module>::<test name>` in the `integration` target, the module being the file stem.

// A helper file is loaded as a module once per test file that uses it, so the same source file
// is a module more than once here; each copy is meant, and the lint cannot be set on the files.
#![allow(clippy::duplicate_mod)]

#[path = "batch_blobs.rs"]
mod batch_blobs;
#[path = "batch_gcs.rs"]
mod batch_gcs;
#[path = "batch_stage.rs"]
mod batch_stage;
#[path = "cross_binary_state.rs"]
mod cross_binary_state;
#[path = "describe.rs"]
mod describe;
#[path = "drift.rs"]
mod drift;
// The drift event goes out through the shared events path, which a build without `events` lacks.
#[cfg(feature = "events")]
#[path = "drift_events.rs"]
mod drift_events;
#[path = "help.rs"]
mod help;
#[path = "limits_in_pipeline.rs"]
mod limits_in_pipeline;
#[path = "object_store_destinations.rs"]
mod object_store_destinations;
// `otlp.rs` declares a module named `otlp`; this one is named differently so that
// `clippy::module_inception` stays quiet.
#[path = "otlp.rs"]
mod otlp_tests;
#[path = "run.rs"]
mod run;
#[path = "stage_column_names_golden.rs"]
mod stage_column_names_golden;
#[path = "stage_contract.rs"]
mod stage_contract;
#[path = "stage_output.rs"]
mod stage_output;
#[path = "status.rs"]
mod status;
#[path = "table_destinations.rs"]
mod table_destinations;
#[path = "taxonomy.rs"]
mod taxonomy;
#[path = "usage_exit.rs"]
mod usage_exit;
#[path = "validate.rs"]
mod validate;
#[path = "vertex.rs"]
mod vertex;
// `vocabulary.rs` declares a module named `vocabulary`; this one is named differently so that
// `clippy::module_inception` stays quiet.
#[path = "vocabulary.rs"]
mod vocabulary_tests;
