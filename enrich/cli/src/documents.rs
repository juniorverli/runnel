//! Loading the three documents of a connection, offline, with the registrations `runnel-enrich` needs.

use std::path::Path;

use runnel_core::{ValidatedConfiguration, ValidationFailure};
use runnel_runtime::load;

/// The destination type of a Cloud Storage bucket.
pub const GCS: &str = runnel_gcs::GCS_DESTINATION_TYPE;
/// The destination type of a local directory.
pub const LOCAL: &str = runnel_local::LOCAL_DESTINATION_TYPE;

/// Registers every destination of this build, the `runnel-view` and `files` sources over their
/// stores, and the source of each output run. Idempotent: configuration loading relies on it.
pub fn register() {
    // Every destination of this build, the Iceberg table rules, the secret syntaxes, and the
    // `runnel-view` and `files` sources, which read through the stores of those destinations.
    runnel_destinations::register().expect("destination registration rejected");
    // The source of each output run: the in-memory family that feeds the output tables.
    runnel_runtime::derived::family::register().expect("output source registration rejected");
}

/// Loads the connection document and the source and destination documents it links, offline.
pub fn load_documents_offline(
    connection: Option<&Path>,
    stage: Option<&str>,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    load::load_stage(
        connection,
        runnel_core::transform::Tool::Enrich,
        stage,
        register,
    )
}
