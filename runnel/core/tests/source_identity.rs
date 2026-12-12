//! Tests for Connection `source_identity`: validation, cursor definition binding,
//! preflight refusal on identity change, schema, and all configuration document forms.
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

mod common;

use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, VersionedObject, import_stream_cursor_states,
    preflight_incremental,
};
use runnel_core::load_source_execution;
use runnel_core::mapping::OutputIdentity;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

const GOLDEN_UNBOUND_DIGEST: &str =
    "d16fcdb745b786cd5d55be887b0d14f6cb29ef7cef252af13c14f30fe3058371";

#[derive(Default)]
struct TestControlStore {
    next_gen: u64,
    objects: BTreeMap<String, VersionedObject>,
}

impl CommitControlPort for TestControlStore {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.objects.get(path).cloned())
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, CommitError> {
        if self.objects.contains_key(path) {
            return Err(CommitError::ConcurrentModification);
        }
        self.next_gen += 1;
        let generation = self.next_gen;
        self.objects
            .insert(path.to_owned(), VersionedObject { bytes, generation });
        Ok(generation)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        let current = self.objects.get(path).map(|obj| obj.generation);
        if current != expected_generation {
            return Ok(CasResult::Conflict);
        }
        self.next_gen += 1;
        let generation = self.next_gen;
        self.objects
            .insert(path.to_owned(), VersionedObject { bytes, generation });
        Ok(CasResult::Written { generation })
    }
}

fn fixture_dir(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("source-identity")
        .join(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("test directory");
    dir
}

fn write(path: &Path, text: &str) -> PathBuf {
    std::fs::write(path, text).expect("test file");
    // A manifest in the Airbyte declarative format is converted: Runnel runs manifests of its own.
    fixture_connection::native::nativize(path);
    path.to_path_buf()
}

fn manifest_json() -> String {
    json!({
        "type": "DeclarativeSource",
        "version": "7.28.0",
        "check": {"type": "CheckStream", "stream_names": ["items"]},
        "streams": [{
            "type": "DeclarativeStream",
            "name": "items",
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {"type": "HttpRequester", "url": "https://example.invalid/items"},
                "record_selector": {
                    "type": "RecordSelector",
                    "extractor": {"type": "DpathExtractor", "field_path": ["items"]}
                }
            },
            "incremental_sync": {
                "type": "DatetimeBasedCursor",
                "cursor_field": "updated_at",
                "datetime_format": "%Y-%m-%dT%H:%M:%SZ",
                "start_datetime": "2020-01-01T00:00:00Z"
            },
            "schema_loader": {
                "type": "InlineSchemaLoader",
                "schema": {
                    "type": "object",
                    "properties": {
                        "id": {"type": "integer"},
                        "updated_at": {"type": "string", "format": "date-time"}
                    }
                }
            }
        }]
    })
    .to_string()
}

fn destination_json() -> String {
    json!({
        "type": "gcs",
        "bucket": "example-bucket",
        "format": "avro",
        "write_mode": "append",
        "schema": {
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "updated_at": {"type": "string", "format": "date-time"}
            }
        }
    })
    .to_string()
}

fn connection_value(source_identity: Option<Value>) -> Value {
    let mut conn = json!({
        "id": "source-identity-test",
        "streams": [{"name": "items", "sync_mode": "incremental"}]
    });
    if let Some(id) = source_identity {
        conn["source_identity"] = id;
    }
    conn
}

#[test]
fn cursor_digest_matches_golden_when_absent_and_changes_with_source_identity() {
    common::register_objects();
    let dir = fixture_dir("digests");
    let source = write(&dir.join("manifest.json"), &manifest_json());
    let destination = write(&dir.join("destination.json"), &destination_json());
    let unbound_conn = write(
        &dir.join("conn-unbound.json"),
        &connection_value(None).to_string(),
    );
    let tenant_a_conn = write(
        &dir.join("conn-a.json"),
        &connection_value(Some(json!("tenant-a/usw2"))).to_string(),
    );
    let tenant_b_conn = write(
        &dir.join("conn-b.json"),
        &connection_value(Some(json!("tenant-b/usw2"))).to_string(),
    );

    let unbound = fixture_connection::load(&source, &unbound_conn, &destination).unwrap();
    assert_eq!(
        unbound.report.cursor_definition_sha256,
        GOLDEN_UNBOUND_DIGEST
    );
    assert_eq!(
        unbound
            .plan
            .cursor_identity()
            .unwrap()
            .cursor_definition_sha256,
        GOLDEN_UNBOUND_DIGEST
    );

    let tenant_a = fixture_connection::load(&source, &tenant_a_conn, &destination).unwrap();
    let tenant_b = fixture_connection::load(&source, &tenant_b_conn, &destination).unwrap();
    assert_ne!(
        tenant_a.report.cursor_definition_sha256,
        GOLDEN_UNBOUND_DIGEST
    );
    assert_ne!(
        tenant_b.report.cursor_definition_sha256,
        GOLDEN_UNBOUND_DIGEST
    );
    assert_ne!(
        tenant_a.report.cursor_definition_sha256,
        tenant_b.report.cursor_definition_sha256
    );
    assert_eq!(
        tenant_a
            .plan
            .cursor_identity()
            .unwrap()
            .cursor_definition_sha256,
        tenant_a.report.cursor_definition_sha256
    );

    // Source-only execution matches full load.
    let source_only =
        load_source_execution(&source, connection_value(Some(json!("tenant-a/usw2")))).unwrap();
    assert_eq!(
        source_only.plan.cursor_identity(),
        tenant_a.plan.cursor_identity()
    );

    // Changing unrelated connection fields does not change the cursor identity.
    let mut rotated = connection_value(Some(json!("tenant-a/usw2")));
    rotated["schedule"] = json!("0 1 * * *");
    let rotated_conn = write(&dir.join("conn-a-rotated.json"), &rotated.to_string());
    let rotated_loaded = fixture_connection::load(&source, &rotated_conn, &destination).unwrap();
    assert_eq!(
        rotated_loaded.plan.cursor_identity(),
        tenant_a.plan.cursor_identity()
    );
}

#[test]
fn invalid_source_identity_is_rejected_without_echoing_value() {
    common::register_objects();
    let dir = fixture_dir("invalid");
    let source = write(&dir.join("manifest.json"), &manifest_json());
    let destination = write(&dir.join("destination.json"), &destination_json());

    let too_long = "x".repeat(129);
    let invalid_values = [
        json!(null),
        json!(42),
        json!(true),
        json!([]),
        json!({}),
        json!(""),
        json!("tenant a"),
        json!("env:SECRET_KEY"),
        json!("https://example.invalid/tenant"),
        json!("/leading"),
        json!("trailing/"),
        json!("a//b"),
        json!("."),
        json!(".."),
        json!("a/../b"),
        json!("projects/example-project/secrets/api-key/versions/1"),
        json!("projects/example-project/secrets/api-key/versions/latest"),
        json!("projects/example-project/secrets/api-key"),
        json!(too_long),
    ];

    for (idx, value) in invalid_values.iter().enumerate() {
        let conn = write(
            &dir.join(format!("conn-{idx}.json")),
            &connection_value(Some(value.clone())).to_string(),
        );
        let failure = fixture_connection::load(&source, &conn, &destination)
            .err()
            .unwrap_or_else(|| panic!("invalid source_identity {value} must fail"));
        assert!(
            failure
                .0
                .iter()
                .any(|d| d.code == "RNL-SOURCE-IDENTITY-INVALID"
                    && d.document == "connection"
                    && d.path == "/source_identity"),
            "unexpected diagnostics for {value}: {failure}"
        );
        if let Some(text) = value.as_str()
            && !text.is_empty()
            && text.len() > 2
        {
            assert!(
                !failure.to_string().contains(text),
                "diagnostic leaked rejected value {text}: {failure}"
            );
        }

        // Source-only load also rejects invalid source_identity.
        let src_err = load_source_execution(&source, connection_value(Some(value.clone())))
            .err()
            .unwrap_or_else(|| panic!("source-only load must reject {value}"));
        assert!(
            src_err
                .0
                .iter()
                .any(|d| d.code == "RNL-SOURCE-IDENTITY-INVALID"),
            "unexpected source-only diagnostics for {value}: {src_err}"
        );
    }
}

#[test]
fn run_preflight_refuses_stored_cursor_when_source_identity_changes() {
    common::register_objects();
    let dir = fixture_dir("preflight-refusal");
    let source = write(&dir.join("manifest.json"), &manifest_json());
    let destination = write(&dir.join("destination.json"), &destination_json());
    let unbound_conn = write(
        &dir.join("conn-unbound.json"),
        &connection_value(None).to_string(),
    );
    let a_conn = write(
        &dir.join("conn-a.json"),
        &connection_value(Some(json!("tenant-a/usw2"))).to_string(),
    );
    let b_conn = write(
        &dir.join("conn-b.json"),
        &connection_value(Some(json!("tenant-b/usw2"))).to_string(),
    );

    let unbound_id = fixture_connection::load(&source, &unbound_conn, &destination)
        .unwrap()
        .plan
        .cursor_identity()
        .unwrap()
        .clone();
    let a_id = fixture_connection::load(&source, &a_conn, &destination)
        .unwrap()
        .plan
        .cursor_identity()
        .unwrap()
        .clone();
    let b_id = fixture_connection::load(&source, &b_conn, &destination)
        .unwrap()
        .plan
        .cursor_identity()
        .unwrap()
        .clone();

    let mut store = TestControlStore::default();
    let stream_key = r#"[null,"items"]"#;
    let output_id = OutputIdentity {
        schema: "a".repeat(64),
        format: "b".repeat(64),
    };
    let timeout = Duration::from_secs(1);

    // Seed stored cursor bound to tenant-a/usw2.
    import_stream_cursor_states(
        &mut store,
        "source-identity-test",
        "seed-a",
        chrono::Utc::now(),
        &a_id,
        &BTreeMap::from([(stream_key.to_owned(), json!("2026-10-01T00:00:00Z"))]),
        false,
        timeout,
    )
    .unwrap();

    // Matching identity succeeds.
    let ok = preflight_incremental(
        &mut store,
        "source-identity-test",
        stream_key,
        &output_id,
        &a_id,
        timeout,
    )
    .unwrap();
    assert!(ok.checkpoint.is_some());

    // Changed identity refuses with the same CursorIdentityMismatch used on cursor changes.
    assert_eq!(
        preflight_incremental(
            &mut store,
            "source-identity-test",
            stream_key,
            &output_id,
            &b_id,
            timeout,
        ),
        Err(CommitError::CursorIdentityMismatch)
    );

    // Removing source_identity also refuses with CursorIdentityMismatch.
    assert_eq!(
        preflight_incremental(
            &mut store,
            "source-identity-test",
            stream_key,
            &output_id,
            &unbound_id,
            timeout,
        ),
        Err(CommitError::CursorIdentityMismatch)
    );
}
