//! The `sluice` binary's library: `sluice run` (the production command over GCS), `sluice develop`
//! (one SQL file over a local Parquet file) and `sluice validate` (the offline check of a transform
//! connection and its SQL).
//!
//! `sluice run` applies a connection's `sluice` block to what Runnel committed. It reads the
//! origin connection's view in GCS through the `runnel-view` source, runs one SQL file per output
//! table with Sluice, and writes each output table to the GCS destination through the same commit
//! protocol `runnel run` uses. The `runnel` binary never embeds this crate, and this crate never
//! links the extract-and-load runtime (`runnel-airbyte` or the `runnel` package), pulling
//! `runnel-http` only behind its opt-in `events` or `iceberg` features.

pub mod command;
pub mod describe;
pub mod develop;
pub mod runner;
pub mod serve;
pub mod transform;
pub mod validate;
