//! Shared runtime plumbing and post-commit publication for the `runnel` and `runnel-transform` binaries.
//!
//! Both tools execute runs against Runnel's commit protocol, enforce identical limits and resource
//! envelopes, emit the same structured stderr events, and publish post-commit outputs (flat parts
//! for external tables, Iceberg table snapshots and Pub/Sub domain events).

/// Compatibility re-export of the commit protocol still owned by `runnel-core`.
pub use runnel_core::commit as commit_protocol;

/// Whether `runnel-runtime` was compiled with Pub/Sub domain event publication (`events` feature).
pub const EVENTS_COMPILED: bool = cfg!(feature = "events");
/// Whether `runnel-runtime` was compiled with Iceberg field ID and snapshot publication (`iceberg-rest` feature).
pub const ICEBERG_COMPILED: bool = cfg!(feature = "iceberg-rest");

pub mod budget;
pub mod cancellation;
pub mod cli;
pub mod cloud_execution;
pub mod companion;
pub mod composition;
#[cfg(feature = "derived")]
pub mod derived;
#[cfg(feature = "events")]
pub mod events;
pub mod exit;
#[cfg(feature = "gcs")]
pub mod flat_parts;
pub mod help;
#[cfg(feature = "iceberg-rest")]
pub mod iceberg_publication;
pub mod invocation;
pub mod limits;
pub mod load;
pub mod log;
#[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
pub mod object;
pub mod panic_hook;
pub mod progress;
pub mod resources;
pub mod result;
pub mod telemetry;

#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;
