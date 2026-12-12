//! Batch mode (`enrich.mode: batch`): the model is asked in Vertex batch prediction jobs, which cost
//! less and answer later.
//!
//! The result cache keeps the contract the same as online mode: a window commits only when every
//! call of it is answered, and the rows are built from the cache exactly as an online run builds
//! them. What differs is how the answers arrive. [`BatchStage`] submits the calls the cache cannot
//! answer as a job, polls the open jobs and writes their answers to the cache, and a run that is
//! still waiting ends `waiting_for_batch`, committing nothing, with the input cursor where it was.
//! The state of the cadence and the jobs lives in the destination's control area ([`BatchStore`]),
//! so a restart, or another process, goes on where the last run stopped.

pub mod blobs;
pub mod port;
pub mod records;
pub mod replay;
pub mod stage;

pub use records::BatchStore;
pub use stage::{BatchStage, Step, Unaccounted, Waiting};

/// The `status` of a run that ended waiting for a batch job.
pub const WAITING_FOR_BATCH: &str = "waiting_for_batch";
