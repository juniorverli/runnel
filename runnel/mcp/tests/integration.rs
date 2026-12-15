//! The one integration test executable of `runnel-mcp`. Cargo links one executable per test target, so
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

#[path = "help.rs"]
mod help;
#[path = "stdio.rs"]
mod stdio;
// `vocabulary.rs` declares a module named `vocabulary`; this one is named differently so that
// `clippy::module_inception` stays quiet.
#[path = "vocabulary.rs"]
mod vocabulary_tests;
