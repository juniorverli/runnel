//! The `runnel-transform` binary's library: `runnel-transform run` (the production command over GCS), `runnel-transform develop`
//! (one SQL file over a local Parquet file) and `runnel-transform validate` (the offline check of a transform
//! pipeline and its SQL).
//!
//! `runnel-transform run` applies a pipeline's `transform` block to what Runnel committed. It reads the
//! origin pipeline's view in GCS through the `runnel-view` source, runs one SQL file per output
//! table with Runnel Transform, and writes each output table to the GCS destination through the same commit
//! protocol `runnel run` uses. The `runnel` binary never embeds this crate, and this crate never
//! links the extract-and-load runtime (`runnel-airbyte` or the `runnel` package), pulling
//! `runnel-http` only behind its opt-in `events` or `iceberg-rest` features.

pub mod command;
pub mod describe;
pub mod develop;
pub mod runner;
pub mod serve;
pub mod telemetry;
pub mod transform;
pub mod validate;
