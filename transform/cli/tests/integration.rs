//! The one integration test executable of `runnel-transform-cli`. Cargo links one executable per test target, so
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

#[path = "describe.rs"]
mod describe;
#[path = "develop.rs"]
mod develop;
#[path = "documentation_blocks.rs"]
mod documentation_blocks;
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
#[path = "stage_equality.rs"]
mod stage_equality;
#[path = "table_destinations.rs"]
mod table_destinations;
#[path = "transform_run_binary.rs"]
mod transform_run_binary;
#[path = "usage_exit.rs"]
mod usage_exit;
// `vocabulary.rs` declares a module named `vocabulary`; this one is named differently so that
// `clippy::module_inception` stays quiet.
#[path = "vocabulary.rs"]
mod vocabulary_tests;
