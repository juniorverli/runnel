//! The GCS adapter: the Cloud Storage control store and output object store, the destination
//! contract and its bucket rules, binary transfer and attachment backup. Construction is lazy and
//! errors never retain SDK chains. The storage client itself lives in `runnel-gcs-client`.
//!
//! The BigQuery destination, Secret Manager and Pub/Sub live in their own crates, so a build that
//! stores to GCS alone contains none of them.
#[cfg(unix)]
mod attachment_backup;
mod file_sink;
pub mod files_gc;
pub mod flat_parts;
mod gcs_bucket;
mod gcs_destination;
pub mod maintenance;
mod storage;
mod upload_replay;
#[cfg(unix)]
pub use attachment_backup::{
    AttachmentCopyError, AttachmentRunEvent, copy_attachment_observation,
    record_attachment_failure, record_attachment_parent_gap, record_attachment_run_event,
    validate_attachment_backup_scope,
};

#[cfg(all(test, feature = "airbyte-import"))]
#[path = "../../../../dev/test-fixtures/src/native.rs"]
mod fixture_native;
#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;

pub use file_sink::{GcsFileSink, GcsFileSinks};
#[cfg(unix)]
pub use storage::{
    BinaryObjectReceipt, BinaryObjectSink, transfer_binary, transfer_binary_content_addressed,
};
pub use storage::{
    GcsObjectStore, PIPELINE_NOT_FOUND, PipelineLookup, StagingGarbage, StagingGcOptions,
    require_pipeline,
};

pub use gcs_destination::{
    EventsValidator, GCS_DESTINATION_TYPE, GcsDestinationContract, destination_prefix_of,
    gcs_run_manifest_uri, register_events_validator, register_gcs, register_gcs_not_compiled,
    remember_destination_prefix, valid_gcs_bucket_name,
};
pub mod biglake_warehouse;
