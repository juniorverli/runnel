//! The one integration test executable of `runnel-ci`. Cargo links one executable per test target, so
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

#[path = "common.rs"]
mod common;
#[path = "memory_report.rs"]
mod memory_report;
#[path = "ownership_label.rs"]
mod ownership_label;
#[path = "postman_gate.rs"]
mod postman_gate;
#[path = "provider_conformance_cli.rs"]
mod provider_conformance_cli;
