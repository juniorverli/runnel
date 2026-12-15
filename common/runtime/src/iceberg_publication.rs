//! Publishes a committed run's Iceberg snapshot to the table's catalog, and loads the table's field
//! IDs before the run so the run's Parquet uses them.
//!
//! The catalog is the document's own: `biglake` with Google's application default credentials, or a
//! generic `rest` catalog whose credential is a secret read when the run starts. A REST catalog opened
//! before the run is carried to the publication, so its OAuth2 token is fetched once per run. Nothing
//! here changes the commit pointer, so a credential rotated between the two reads is harmless: the
//! publication is idempotent.
//!
//! The snapshot is the stream's whole committed view, read from the commit pointer, so every
//! publication converges on the Runnel table: a retry writes nothing, and a publication that failed
//! is completed by the next successful run, which publishes the full view again. A failure does not
//! change the run's committed outcome, which stays succeeded; it is reported as pending.
//!
//! A plain `iceberg.table` is the table of the one selected stream. A `{stream}` template gives each
//! selected stream a table of its own in the namespace, with its own schema, field IDs and snapshot.
//! Streams publish in declaration order, and one stream's failure does not stop the others.
//!
//! The work is split along its seams: `table` (where the tables are and what they hold), `credential`
//! (the catalog's secret), `catalog` (opening a catalog), `prerun` (what the run loads before it
//! writes), `publish` (the snapshots after the commit), `outcome` (what a publication reports) and
//! `maintain` (expiring snapshots) and `failure` (the closed step and reason class a stopped run or a
//! pending snapshot names).
use runnel_iceberg::IcebergCatalog;
use std::time::Duration;

mod catalog;
mod credential;
pub mod failure;
mod maintain;
mod outcome;
mod prerun;
mod publish;
mod table;

#[cfg(feature = "biglake")]
pub use catalog::open_biglake;
pub use catalog::{prepare_catalog, prepare_catalog_with};
pub use maintain::{MaintenanceReport, maintain_destination, maintain_destination_with};
pub use outcome::{AfterCommit, TablePublication, listing_event, outcome_line, pending_event};
#[cfg(all(test, feature = "iceberg", feature = "airbyte-import"))]
pub(crate) use prerun::pre_run_field_ids_opening;
pub use prerun::{
    forget_pre_run, pending_for_idle, pre_run_field_ids, pre_run_field_ids_within,
    with_pre_run_field_ids,
};
pub use publish::{
    publish_after_commit, publish_after_commit_with_objects,
    publish_after_commit_with_objects_within, publish_after_commit_within, publish_committed,
    publish_committed_through,
};
pub use table::StreamTarget;

const TIMEOUT: Duration = Duration::from_secs(120);

/// A REST catalog the run carries across its two catalog reads. The publication takes it as a trait
/// object, so the same value serves the pre-run table read and the post-commit publication.
pub type Carried = Box<dyn IcebergCatalog + Send>;

#[cfg(test)]
#[path = "../tests/unit/iceberg_publication/tests.rs"]
mod tests;
