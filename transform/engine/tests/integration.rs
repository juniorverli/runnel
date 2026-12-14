//! The one integration test executable of `runnel-transform`. Cargo links one executable per test target, so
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

#[path = "errors.rs"]
mod errors;
#[path = "json_functions.rs"]
mod json_functions;
#[path = "messages.rs"]
mod messages;
#[path = "nested_explode.rs"]
mod nested_explode;
#[path = "no_io.rs"]
mod no_io;
#[path = "nulls.rs"]
mod nulls;
#[path = "plan.rs"]
mod plan;
#[path = "streaming.rs"]
mod streaming;
#[path = "typed_projection.rs"]
mod typed_projection;
#[path = "types.rs"]
mod types;
