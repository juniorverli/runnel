//! The one integration test executable of `runnel-enrich-engine`. Cargo links one executable per test target, so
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

#[path = "analysis.rs"]
mod analysis;
#[path = "batch_pending.rs"]
mod batch_pending;
#[path = "classify.rs"]
mod classify;
#[path = "columns.rs"]
mod columns;
#[path = "diagnostic_registry.rs"]
mod diagnostic_registry;
#[path = "digest.rs"]
mod digest;
#[path = "drift.rs"]
mod drift;
#[path = "enrich.rs"]
mod enrich;
#[path = "estimate.rs"]
mod estimate;
#[path = "executor.rs"]
mod executor;
#[path = "executor_limits.rs"]
mod executor_limits;
#[path = "executor_property.rs"]
mod executor_property;
#[path = "population.rs"]
mod population;
#[path = "propose.rs"]
mod propose;
#[path = "provider_schema.rs"]
mod provider_schema;
#[path = "rate.rs"]
mod rate;
#[path = "schemas.rs"]
mod schemas;
#[path = "structured.rs"]
mod structured;
#[path = "taxonomy.rs"]
mod taxonomy;
#[path = "taxonomy_lock.rs"]
mod taxonomy_lock;
