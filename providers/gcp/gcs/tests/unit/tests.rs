//! Fakes shared by the GCS adapter's unit tests.
use runnel_core::commit::{MANIFEST_INPUTS_SCHEMA_VERSION, ManifestInputs};

#[path = "fake_storage.rs"]
mod fake_storage;
pub(crate) use fake_storage::FakeStorage;

pub(crate) fn test_manifest_inputs() -> ManifestInputs {
    crate::register_gcs().unwrap();
    ManifestInputs {
        schema_version: MANIFEST_INPUTS_SCHEMA_VERSION,
        source_sha256: "a".repeat(64),
        source_semantic_sha256: "b".repeat(64),
        connection_sha256: "c".repeat(64),
        connection_semantic_sha256: "d".repeat(64),
        destination_sha256: "e".repeat(64),
        destination_semantic_sha256: "f".repeat(64),
        source_type: Some("api".into()),
        destination_type: "gcs".into(),
        destination_bucket: "example-bucket".into(),
        selected_streams: 1,
        selected_stream_names: vec!["[null,\"items\"]".into()],
        runtime_execution_id: None,
    }
}
