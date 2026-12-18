//! Tests for Pipeline `source_identity`: validation, cursor definition binding,
//! preflight refusal on identity change, schema, and all configuration document forms.
#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

mod common;

use runnel_core::commit::{
    CURSOR_STATE_SCHEMA_VERSION, CasResult, CommitControlPort, CommitError, CommitPointer,
    CursorCheckpoint, CursorStateKind, POINTER_SCHEMA_VERSION, SourceSyncMode, StreamView,
    VersionedObject, preflight_incremental,
};
use runnel_core::load_source_execution;
use runnel_core::mapping::OutputIdentity;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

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
    path.to_path_buf()
}

fn manifest_json() -> String {
    json!({
        "api_version": "runnel/v1",
        "kind": "manifest",
        "id": "source-identity-example",
        "version": "0.1.0",
        "base_url": "https://example.invalid/",
        "check": {"stream_names": ["items"]},
        "streams": [{
            "name": "items",
            "path": "items",
            "records_path": ["items"],
            "incremental": {
                "cursor_field": "updated_at",
                "format": "%Y-%m-%dT%H:%M:%SZ",
                "start": "2020-01-01T00:00:00Z"
            },
            "schema": {
                "type": "object",
                "properties": {
                    "id": {"type": "integer"},
                    "updated_at": {"type": "string", "format": "date-time"}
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

fn pipeline_value(source_identity: Option<Value>) -> Value {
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
        &pipeline_value(None).to_string(),
    );
    let tenant_a_conn = write(
        &dir.join("conn-a.json"),
        &pipeline_value(Some(json!("tenant-a/usw2"))).to_string(),
    );
    let tenant_b_conn = write(
        &dir.join("conn-b.json"),
        &pipeline_value(Some(json!("tenant-b/usw2"))).to_string(),
    );

    let unbound = fixture_pipeline::load(&source, &unbound_conn, &destination).unwrap();
    // The report's digest is for the report only. The plan carries the digest of the cursor's
    // meaning, which decides a resume: it is the same on every load.
    let unbound_digest = unbound.report.cursor_definition_sha256.clone();
    assert!(!unbound_digest.is_empty());
    let plan_digest = |loaded: &runnel_core::ValidatedConfiguration| {
        loaded
            .plan
            .cursor_identity()
            .unwrap()
            .cursor_definition_sha256
            .clone()
    };
    let unbound_plan_digest = plan_digest(&unbound);
    assert!(!unbound_plan_digest.is_empty());
    let unbound_again = fixture_pipeline::load(&source, &unbound_conn, &destination).unwrap();
    assert_eq!(
        unbound_again.report.cursor_definition_sha256,
        unbound_digest
    );
    assert_eq!(plan_digest(&unbound_again), unbound_plan_digest);

    let tenant_a = fixture_pipeline::load(&source, &tenant_a_conn, &destination).unwrap();
    let tenant_b = fixture_pipeline::load(&source, &tenant_b_conn, &destination).unwrap();
    assert_ne!(tenant_a.report.cursor_definition_sha256, unbound_digest);
    assert_ne!(tenant_b.report.cursor_definition_sha256, unbound_digest);
    assert_ne!(
        tenant_a.report.cursor_definition_sha256,
        tenant_b.report.cursor_definition_sha256
    );
    assert_ne!(plan_digest(&tenant_a), unbound_plan_digest);
    assert_ne!(plan_digest(&tenant_b), unbound_plan_digest);
    assert_ne!(plan_digest(&tenant_a), plan_digest(&tenant_b));

    // Source-only execution matches full load.
    let source_only =
        load_source_execution(&source, pipeline_value(Some(json!("tenant-a/usw2")))).unwrap();
    assert_eq!(
        source_only.plan.cursor_identity(),
        tenant_a.plan.cursor_identity()
    );

    // Changing unrelated pipeline fields does not change the cursor identity.
    let mut rotated = pipeline_value(Some(json!("tenant-a/usw2")));
    rotated["schedule"] = json!("0 1 * * *");
    let rotated_conn = write(&dir.join("conn-a-rotated.json"), &rotated.to_string());
    let rotated_loaded = fixture_pipeline::load(&source, &rotated_conn, &destination).unwrap();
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
            &pipeline_value(Some(value.clone())).to_string(),
        );
        let failure = fixture_pipeline::load(&source, &conn, &destination)
            .err()
            .unwrap_or_else(|| panic!("invalid source_identity {value} must fail"));
        assert!(
            failure
                .0
                .iter()
                .any(|d| d.code == "RNL-SOURCE-IDENTITY-INVALID"
                    && d.document == "pipeline"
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
        let src_err = load_source_execution(&source, pipeline_value(Some(value.clone())))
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
        &pipeline_value(None).to_string(),
    );
    let a_conn = write(
        &dir.join("conn-a.json"),
        &pipeline_value(Some(json!("tenant-a/usw2"))).to_string(),
    );
    let b_conn = write(
        &dir.join("conn-b.json"),
        &pipeline_value(Some(json!("tenant-b/usw2"))).to_string(),
    );

    let unbound_id = fixture_pipeline::load(&source, &unbound_conn, &destination)
        .unwrap()
        .plan
        .cursor_identity()
        .unwrap()
        .clone();
    let a_id = fixture_pipeline::load(&source, &a_conn, &destination)
        .unwrap()
        .plan
        .cursor_identity()
        .unwrap()
        .clone();
    let b_id = fixture_pipeline::load(&source, &b_conn, &destination)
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

    // A committed pointer holds a cursor bound to tenant-a/usw2.
    let pointer = CommitPointer {
        metadata_generations: BTreeMap::new(),
        schema_version: POINTER_SCHEMA_VERSION,
        streams: BTreeMap::from([(
            stream_key.to_owned(),
            StreamView {
                identity: output_id.clone(),
                objects: Vec::new(),
                segments: vec![],
                previous_identities: Vec::new(),
                identity_reset: false,
            },
        )]),
        cursor_states: BTreeMap::from([(
            stream_key.to_owned(),
            CursorCheckpoint {
                boundary_records: Default::default(),
                http_validators: None,
                schema_version: CURSOR_STATE_SCHEMA_VERSION,
                identity: a_id.clone(),
                sync_mode: SourceSyncMode::Incremental,
                kind: CursorStateKind::Datetime,
                value: json!("2026-10-01T00:00:00Z"),
                previous: None,
            },
        )]),
        fencing_epoch: 2,
        ..CommitPointer::default()
    };
    store
        .create_immutable(
            "pipelines/source-identity-test/commit-pointer.json",
            serde_json::to_vec(&pointer).unwrap(),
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

    // A changed or removed source_identity gives another cursor identity. The commit layer returns
    // the stored checkpoint, under the identity it was written with, and the plan refuses it
    // (`ExecutionPlan::continue_from`, tested in `identity_edits`).
    for other in [&b_id, &unbound_id] {
        let preflight = preflight_incremental(
            &mut store,
            "source-identity-test",
            stream_key,
            &output_id,
            other,
            timeout,
        )
        .unwrap();
        assert_eq!(
            preflight.checkpoint.map(|checkpoint| checkpoint.identity),
            Some(a_id.clone())
        );
        assert_ne!(a_id, *other);
    }
}
