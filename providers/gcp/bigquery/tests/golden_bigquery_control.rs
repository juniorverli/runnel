//! Golden serialization fixtures for the persisted BigQuery control records.
//! Each fixture is the canonical `serde_json::to_vec` output of the record. A record
//! must deserialize to the expected value and reserialize byte for byte.

use chrono::{DateTime, Utc};
use runnel_bigquery::bigquery_control::{
    BIGQUERY_QUERY_INTENT_SCHEMA_VERSION, BigQueryCommitRecord, BigQueryCommittedOutput,
    BigQueryQueryFailure, BigQueryQueryFailureReason, BigQueryQueryIntent, BigQueryQuerySuccess,
    BigQueryStreamCommit, BigQueryTableRef,
};
use runnel_bigquery::bigquery_control::{
    BigQueryStreamView, read_bigquery_query_intent, register, resolve_bigquery_stream_view,
};
use runnel_core::commit::{
    CURSOR_STATE_SCHEMA_VERSION, CursorCheckpoint, CursorIdentity, MANIFEST_INPUTS_SCHEMA_VERSION,
    ManifestInputs, POINTER_SCHEMA_VERSION, SourceSyncMode, WriteMode,
};
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, CommitPointer, ObjectRef, RunInspection,
    TerminalStatus, VersionedObject, inspect_run_status, read_run_manifest,
};
use runnel_core::mapping::OutputIdentity;
use serde::{Serialize, de::DeserializeOwned};
use sha2::Digest;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

fn fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/bigquery-control")
        .join(name)
}

fn assert_golden<T>(name: &str, expected: &T)
where
    T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
{
    let path = fixture_path(name);
    let encoded = serde_json::to_vec(expected).unwrap();
    let bytes = std::fs::read(&path).unwrap();
    let fixture = bytes.trim_ascii_end();
    assert_eq!(
        String::from_utf8_lossy(&encoded),
        String::from_utf8_lossy(fixture),
        "{name}: the expected record no longer serializes to the pinned bytes"
    );
    let decoded: T = serde_json::from_slice(fixture).unwrap();
    assert_eq!(
        &decoded, expected,
        "{name}: fixture decodes to a different value"
    );
    assert_eq!(
        serde_json::to_vec(&decoded).unwrap(),
        fixture,
        "{name}: fixture does not reserialize byte for byte"
    );
}

fn at(value: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(value).unwrap().to_utc()
}

fn identity() -> OutputIdentity {
    OutputIdentity {
        schema: "1".repeat(64),
        format: "2".repeat(64),
    }
}

fn target() -> BigQueryTableRef {
    BigQueryTableRef {
        project: "demo-project".into(),
        dataset: "analytics".into(),
        table: "runnel_conn_items".into(),
    }
}

fn checkpoint() -> CursorCheckpoint {
    CursorCheckpoint {
        boundary_records: Default::default(),
        http_validators: None,
        schema_version: CURSOR_STATE_SCHEMA_VERSION,
        identity: CursorIdentity {
            manifest_version: "7.28.0".into(),
            manifest_sha256: "3".repeat(64),
            cursor_definition_sha256: "4".repeat(64),
            cursor_meaning: None,
            accepts: None,
        },
        sync_mode: SourceSyncMode::Incremental,
        kind: runnel_core::commit::CursorStateKind::Datetime,
        value: serde_json::json!("2026-09-29"),
        previous: None,
    }
}

fn intent(provider: Option<(&str, &str)>) -> BigQueryQueryIntent {
    BigQueryQueryIntent {
        schema_version: BIGQUERY_QUERY_INTENT_SCHEMA_VERSION,
        pipeline_id: "conn".into(),
        run_id: "run-1".into(),
        attempt_id: "attempt-1".into(),
        job_id: "runnel_conn_run-1_attempt-1".into(),
        query_sha256: "8".repeat(64),
        proposed_cursor_states: BTreeMap::from([(r#"[null,"items"]"#.into(), checkpoint())]),
        proposed_streams: BTreeMap::from([
            (
                r#"[null,"items"]"#.into(),
                BigQueryStreamCommit {
                    source_schema_observation: None,
                    identity: identity(),
                    target: target(),
                    mode: WriteMode::AppendDeduped,
                    source_mode: SourceSyncMode::Incremental,
                    records: 3,
                    windows_remaining: false,
                    partition_states_evicted: 0,
                },
            ),
            (
                r#"[null,"lookups"]"#.into(),
                BigQueryStreamCommit {
                    source_schema_observation: None,
                    identity: identity(),
                    target: BigQueryTableRef {
                        table: "runnel_conn_lookups".into(),
                        ..target()
                    },
                    mode: WriteMode::OverwriteDeduped,
                    source_mode: SourceSyncMode::FullRefresh,
                    records: 0,
                    windows_remaining: false,
                    partition_states_evicted: 0,
                },
            ),
        ]),
        project_id: provider.map(|(project, _)| project.into()),
        location: provider.map(|(_, location)| location.into()),
        created_at: at("2026-09-30T12:01:00Z"),
    }
}

#[test]
fn query_intent_with_provider_project_and_location_is_pinned() {
    assert_golden("query-intent.json", &intent(Some(("demo-project", "US"))));
}

#[test]
fn query_intent_without_provider_project_and_location_is_pinned() {
    assert_golden("query-intent-legacy.json", &intent(None));
}

#[test]
fn query_success_record_is_pinned() {
    let success = BigQueryQuerySuccess {
        schema_version: BIGQUERY_QUERY_INTENT_SCHEMA_VERSION,
        pipeline_id: "conn".into(),
        run_id: "run-1".into(),
        attempt_id: "attempt-1".into(),
        job_id: "runnel_conn_run-1_attempt-1".into(),
        query_sha256: "8".repeat(64),
    };
    assert_golden("query-succeeded.json", &success);
}

#[test]
fn query_failure_records_are_pinned() {
    for (name, reason) in [
        ("query-failed.json", BigQueryQueryFailureReason::JobFailed),
        (
            "query-failed-not-found.json",
            BigQueryQueryFailureReason::NotFound,
        ),
    ] {
        let failure = BigQueryQueryFailure {
            schema_version: BIGQUERY_QUERY_INTENT_SCHEMA_VERSION,
            pipeline_id: "conn".into(),
            run_id: "run-1".into(),
            attempt_id: "attempt-1".into(),
            job_id: "runnel_conn_run-1_attempt-1".into(),
            query_sha256: "8".repeat(64),
            reason,
        };
        assert_golden(name, &failure);
    }
}

#[test]
fn bigquery_commit_record_is_pinned() {
    let record = BigQueryCommitRecord {
        source_schema_observations: Default::default(),
        schema_version: POINTER_SCHEMA_VERSION,
        pipeline_id: "conn".into(),
        run_id: "run-1".into(),
        attempt_id: "attempt-1".into(),
        job_id: "runnel_conn_run-1_attempt-1".into(),
        query_sha256: "8".repeat(64),
        created_at: at("2026-09-30T12:00:00Z"),
        finished_at: at("2026-09-30T12:01:30Z"),
        manifest_inputs: ManifestInputs {
            schema_version: MANIFEST_INPUTS_SCHEMA_VERSION,
            source_sha256: "a".repeat(64),
            source_semantic_sha256: "b".repeat(64),
            pipeline_sha256: "c".repeat(64),
            pipeline_semantic_sha256: "d".repeat(64),
            destination_sha256: "e".repeat(64),
            destination_semantic_sha256: "f".repeat(64),
            source_type: Some("api".into()),
            destination_type: "bigquery".into(),
            destination_bucket: String::new(),
            selected_streams: 1,
            selected_stream_names: vec![r#"[null,"items"]"#.into()],
            runtime_execution_id: None,
        },
        cursor_boundaries: BTreeMap::from([(r#"[null,"items"]"#.into(), "7".repeat(64))]),
        resolved_secret_versions: BTreeMap::from([(
            "api_key".into(),
            "projects/demo/secrets/api-key/versions/3".into(),
        )]),
        outputs: vec![BigQueryCommittedOutput {
            stream: r#"[null,"items"]"#.into(),
            identity: identity(),
            target: target(),
            mode: WriteMode::Append,
            source_mode: SourceSyncMode::Incremental,
            records: 3,
            evolution: None,
        }],
        total_records: 3,
        windows_remaining: false,
        partition_states_evicted: 0,
    };
    assert_golden("bigquery-commit-record.json", &record);
}

/// Cursor values whose JSON numbers only survive with `arbitrary_precision`:
/// an integer above 2^53, one above `u64::MAX`, and a decimal with a trailing
/// zero.
fn numeric_intent() -> BigQueryQueryIntent {
    let mut intent = intent(Some(("demo-project", "US")));
    for checkpoint in intent.proposed_cursor_states.values_mut() {
        checkpoint.value = serde_json::from_str(
            r#"{"offset":9007199254740993,"sequence":18446744073709551617,"ratio":1.10}"#,
        )
        .unwrap();
    }
    intent
}

#[test]
fn query_intent_with_numeric_cursor_values_is_pinned() {
    assert_golden("query-intent-numeric-cursor.json", &numeric_intent());
}

/// In-memory control store with create-only and generation-match semantics.
#[derive(Default)]
struct MemoryStore {
    objects: BTreeMap<String, VersionedObject>,
    next_generation: u64,
}

impl MemoryStore {
    fn put_fixture(&mut self, path: &str, bytes: &[u8]) -> u64 {
        self.next_generation += 1;
        self.objects.insert(
            path.into(),
            VersionedObject {
                bytes: bytes.to_vec(),
                generation: self.next_generation,
            },
        );
        self.next_generation
    }
}

impl CommitControlPort for MemoryStore {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.objects.get(path).cloned())
    }
    fn create_immutable(&mut self, _: &str, _: Vec<u8>, _: Duration) -> Result<u64, CommitError> {
        Err(CommitError::StoreFailure)
    }
    fn compare_and_swap(
        &mut self,
        _: &str,
        _: Option<u64>,
        _: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        Err(CommitError::StoreFailure)
    }
}

fn fixture(name: &str) -> Vec<u8> {
    std::fs::read(fixture_path(name))
        .unwrap()
        .trim_ascii_end()
        .to_vec()
}

#[test]
fn pinned_intents_pass_the_intent_read_path() {
    register().unwrap();
    for (name, expected) in [
        ("query-intent.json", intent(Some(("demo-project", "US")))),
        ("query-intent-legacy.json", intent(None)),
        ("query-intent-numeric-cursor.json", numeric_intent()),
    ] {
        let mut store = MemoryStore::default();
        store.put_fixture(
            "pipelines/conn/bigquery/run-1/attempt-1/query-intent.json",
            &fixture(name),
        );
        let read = read_bigquery_query_intent(
            &mut store,
            "conn",
            "run-1",
            "attempt-1",
            Duration::from_secs(1),
        )
        .unwrap();
        assert_eq!(read.as_ref(), Some(&expected), "{name}");
        assert_eq!(serde_json::to_vec(&read.unwrap()).unwrap(), fixture(name));
    }
}

#[test]
fn pinned_commit_record_passes_the_registered_terminal_reader() {
    register().unwrap();
    let timeout = Duration::from_secs(1);
    let path = "bigquery-commits/conn/run-1/attempt-1.json";
    let bytes = fixture("bigquery-commit-record.json");
    let mut store = MemoryStore::default();
    let generation = store.put_fixture(path, &bytes);
    let pointer = CommitPointer {
        terminal_outcomes: vec![ObjectRef {
            path: path.into(),
            generation,
            sha256: hex::encode(sha2::Sha256::digest(&bytes)),
            bytes: bytes.len() as u64,
            records: 3,
        }],
        ..CommitPointer::empty()
    };
    store.put_fixture(
        "pipelines/conn/commit-pointer.json",
        &serde_json::to_vec(&pointer).unwrap(),
    );
    let record: BigQueryCommitRecord = serde_json::from_slice(&bytes).unwrap();

    let manifest = read_run_manifest(&mut store, "conn", "run-1", timeout).unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(manifest.configuration, record.manifest_inputs);
    assert_eq!(manifest.external_outputs, record.outputs);
    assert_eq!(manifest.counts.output_tables, 1);
    assert_eq!(manifest.counts.records, 3);
    match inspect_run_status(&mut store, "conn", "run-1", timeout).unwrap() {
        Some(RunInspection::Terminal(status)) => {
            assert_eq!(status.status, TerminalStatus::Succeeded);
            assert_eq!(status.destination_type, "bigquery");
            assert_eq!(status.finished_at, record.finished_at);
        }
        other => panic!("unexpected status {other:?}"),
    }
}

#[test]
fn pinned_table_view_pointer_passes_the_view_resolver() {
    register().unwrap();
    let bytes = runnel_test_fixtures::read(
        "runnel/core/tests/fixtures/control-records/pointer-bigquery-stream.json",
    );
    let mut store = MemoryStore::default();
    store.put_fixture("pipelines/conn/commit-pointer.json", bytes.trim_ascii_end());
    assert_eq!(
        resolve_bigquery_stream_view(
            &mut store,
            "conn",
            r#"[null,"items"]"#,
            Duration::from_secs(1)
        ),
        Ok(Some(BigQueryStreamView {
            identity: identity(),
            target: target(),
        }))
    );
}
