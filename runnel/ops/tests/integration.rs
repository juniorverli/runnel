//! The one integration test executable of `runnel-ops`. Cargo links one executable per test target, so
//! the test files of this crate are modules of this one (`autotests = false` in `Cargo.toml`).
//! To add a test file, put it in this folder and add its `#[path]` and `mod` lines below, sorted
//! by name; a file that needs a Cargo feature gets the same `#[cfg(feature = "...")]` line here.
//! A file that cannot share a process (a global allocator, a process-wide registration, a timing
//! measurement, a name that a script or workflow gives to `--test`) gets its own `[[test]]` entry in
//! `Cargo.toml` with a `# standalone:` comment that says why. A test is named
//! `<module>::<test name>` in the `integration` target, the module being the file stem.

// Each test file keeps its own include of the shared pipeline fixture, so one source file is loaded
// as a module once per test file: `clippy::duplicate_mod` reports exactly that.
#![allow(clippy::duplicate_mod)]

#[path = "attachments_exit_codes.rs"]
mod attachments_exit_codes;
#[path = "export_local.rs"]
mod export_local;
#[path = "failure_streams.rs"]
mod failure_streams;
#[path = "flat_parts_inputs.rs"]
mod flat_parts_inputs;
#[path = "gc_bounds.rs"]
mod gc_bounds;
#[path = "gc_local_files.rs"]
mod gc_local_files;
#[path = "help.rs"]
mod help;
#[path = "history_audit.rs"]
mod history_audit;
#[path = "history_every_destination.rs"]
mod history_every_destination;
#[path = "history_exit_codes.rs"]
mod history_exit_codes;
#[path = "migrate_local.rs"]
mod migrate_local;
// `otlp.rs` declares a module named `otlp`; this one is named differently so that
// `clippy::module_inception` stays quiet.
#[path = "otlp.rs"]
mod otlp_tests;
#[path = "removed_location_flags.rs"]
mod removed_location_flags;
#[path = "repartition_exit_codes.rs"]
mod repartition_exit_codes;
#[path = "repartition_feature_off.rs"]
mod repartition_feature_off;
#[path = "run_locally_guide.rs"]
mod run_locally_guide;
#[path = "usage_exit.rs"]
mod usage_exit;
// `vocabulary.rs` declares a module named `vocabulary`; this one is named differently so that
// `clippy::module_inception` stays quiet.
#[path = "vocabulary.rs"]
mod vocabulary_tests;
