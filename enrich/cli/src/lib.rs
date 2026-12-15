//! The `runnel-enrich` binary's library: `runnel-enrich validate`, `runnel-enrich plan` and `runnel-enrich run`.
//!
//! `runnel-enrich validate` is the offline check of a pipeline with an `enrich` block. `runnel-enrich plan` reads the
//! pipeline's input and prints what a run would call and cost, with nothing paid and nothing
//! written. `runnel-enrich run` enriches the input rows and commits each output table through the shared
//! derived-output runner of `runnel-runtime`, the path `runnel-transform run` takes for its tables. The Vertex
//! adapter for the `runnel_enrich::Model` port is [`vertex`]; the result cache and the taxonomy locks live in
//! the destination's store ([`store`]).
//!
//! `runnel-enrich status` lists the stage's batch jobs, the ledger's holds and the use of each total, reading only.
//!
//! `runnel-enrich taxonomy propose` drafts a taxonomy from a sample of the texts a classification reads,
//! `runnel-enrich taxonomy approve` turns an edited draft into the approved file, and `runnel-enrich taxonomy drift`
//! drafts the next version when the `other` share of the stats of the runs ([`stats`]) passes its
//! threshold ([`taxonomy`]). The library reads the documents and the files they
//! name, hands them to `runnel-enrich-engine`, and reports what the engine found.

pub mod batch;
pub mod cache_prune;
pub mod cost;
pub mod describe;
pub mod documents;
pub mod enrich;
pub mod eval;
pub mod ledger;
pub mod limit_result;
pub mod limits;
mod local_paid;
pub mod metered;
pub mod models;
mod notice;
mod output;
pub mod plan;
pub mod plans;
pub mod run;
pub mod spend;
pub mod stats;
pub mod status;
pub mod store;
pub mod taxonomy;
mod telemetry;
pub mod validate;
pub mod vertex;

pub use documents::register;
