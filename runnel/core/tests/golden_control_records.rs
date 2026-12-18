//! Golden serialization fixtures for persisted control records owned by the core.
//! Each fixture is the canonical `serde_json::to_vec` output of the record. A record
//! must deserialize to the expected value and reserialize byte for byte.

mod common;

use chrono::{DateTime, Utc};
use runnel_core::commit::{
    ARCHIVE_SCHEMA_VERSION, ArchiveRef, ArchiveSegment, POINTER_SCHEMA_VERSION_ARCHIVED,
    archive_segment_path, decode_pointer,
};
use runnel_core::commit::{
    ActiveRun, CURSOR_STATE_SCHEMA_VERSION, CommitPointer, CommittedRun, CursorCheckpoint,
    CursorIdentity, ExternalCommittedOutput, ExternalStreamView, ExternalTableRef,
    MANIFEST_INPUTS_SCHEMA_VERSION, ManifestCounts, ManifestInputs, ObjectRef,
    POINTER_SCHEMA_VERSION, RunManifest, SourceSyncMode, StateResetAudit, StreamView,
    TerminalStatus, WriteMode,
};
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, RunInspection, VersionedObject,
    external_evolution_proof, inspect_run_status, preflight_full_refresh, preflight_incremental,
    record_external_output_schema,
};
use runnel_core::mapping::{Mapper, OutputIdentity};
use serde::{Serialize, de::DeserializeOwned};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::time::Duration;

fn fixture_path(name: &str) -> PathBuf {
    common::register_objects();
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/control-records")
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

fn manifest_inputs(destination_type: &str, bucket: &str) -> ManifestInputs {
    ManifestInputs {
        schema_version: MANIFEST_INPUTS_SCHEMA_VERSION,
        source_sha256: "a".repeat(64),
        source_semantic_sha256: "b".repeat(64),
        pipeline_sha256: "c".repeat(64),
        pipeline_semantic_sha256: "d".repeat(64),
        destination_sha256: "e".repeat(64),
        destination_semantic_sha256: "f".repeat(64),
        source_type: Some(runnel_core::sources::SourceType::API.as_str().into()),
        destination_type: destination_type.into(),
        destination_bucket: bucket.into(),
        selected_streams: 1,
        selected_stream_names: vec![r#"[null,"items"]"#.into()],
        runtime_execution_id: Some("projects/demo/locations/us/jobs/runnel/executions/e1".into()),
    }
}

fn record_ref(path: &str, records: u64) -> ObjectRef {
    ObjectRef {
        path: path.into(),
        generation: 17,
        sha256: "5".repeat(64),
        bytes: 812,
        records,
    }
}

#[test]
fn gcs_pointer_with_an_empty_external_stream_map_is_pinned() {
    let object = ObjectRef {
        path: "staging/conn/run-1/attempt-1/items/part-0.avro".into(),
        generation: 11,
        sha256: "6".repeat(64),
        bytes: 2048,
        records: 3,
    };
    let pointer = CommitPointer {
        object_namespace: None,
        metadata_generations: BTreeMap::new(),
        schema_version: POINTER_SCHEMA_VERSION,
        streams: BTreeMap::from([(
            r#"[null,"items"]"#.into(),
            StreamView {
                identity: identity(),
                objects: vec![object.clone()],
                segments: vec![],
                previous_identities: Vec::new(),
                identity_reset: false,
            },
        )]),
        external_streams: BTreeMap::new(),
        history: vec![CommittedRun {
            repair_id: None,
            source_schema_observation: None,
            run_id: "run-1".into(),
            attempt_id: "attempt-1".into(),
            stream: r#"[null,"items"]"#.into(),
            mode: WriteMode::Append,
            source_mode: SourceSyncMode::Incremental,
            objects: vec![object],
            prepared_record: Some(record_ref("commits/conn/run-1/attempt-1.json", 3)),
        }],
        cursor_states: BTreeMap::from([(r#"[null,"items"]"#.into(), checkpoint())]),
        fencing_epoch: 4,
        active_run: Some(ActiveRun {
            repair_id: None,
            source_schema_observations: Default::default(),
            run_id: "run-2".into(),
            attempt_id: "attempt-2".into(),
            owner: "worker-2".into(),
            fence: 4,
            lease_deadline: at("2026-09-30T12:05:00Z"),
            created_at: Some(at("2026-09-30T12:00:00Z")),
            manifest_inputs: manifest_inputs("gcs", "example-bucket"),
            cursor_boundaries: BTreeMap::from([(r#"[null,"items"]"#.into(), "7".repeat(64))]),
            resolved_secret_versions: BTreeMap::from([(
                "api_key".into(),
                "projects/demo/secrets/api-key/versions/3".into(),
            )]),
        }),
        terminal_outcomes: vec![record_ref("commits/conn/run-1/attempt-1.json", 3)],
        state_reset_audits: vec![StateResetAudit {
            schema_version: POINTER_SCHEMA_VERSION,
            pipeline_id: "conn".into(),
            stream_key: r#"[null,"other"]"#.into(),
            reset_id: "reset-1".into(),
            reset_at: at("2026-09-29T08:00:00Z"),
        }],
        archive_head: None,
        continuations: BTreeMap::new(),
        run_index: None,
        repairs: None,
    };
    assert_golden("pointer-gcs.json", &pointer);
}

#[test]
fn pointer_with_an_external_table_stream_view_is_pinned() {
    let pointer = CommitPointer {
        object_namespace: None,
        metadata_generations: BTreeMap::new(),
        schema_version: POINTER_SCHEMA_VERSION,
        streams: BTreeMap::new(),
        external_streams: BTreeMap::from([(
            r#"[null,"items"]"#.into(),
            ExternalStreamView {
                identity: identity(),
                target: ExternalTableRef {
                    project: "demo-project".into(),
                    dataset: "analytics".into(),
                    table: "runnel_conn_items".into(),
                },
            },
        )]),
        history: vec![CommittedRun {
            repair_id: None,
            source_schema_observation: None,
            run_id: "run-1".into(),
            attempt_id: "attempt-1".into(),
            stream: r#"[null,"items"]"#.into(),
            mode: WriteMode::AppendDeduped,
            source_mode: SourceSyncMode::Incremental,
            objects: Vec::new(),
            prepared_record: Some(record_ref("bigquery-commits/conn/run-1/attempt-1.json", 3)),
        }],
        cursor_states: BTreeMap::from([(r#"[null,"items"]"#.into(), checkpoint())]),
        fencing_epoch: 1,
        active_run: None,
        terminal_outcomes: vec![record_ref("bigquery-commits/conn/run-1/attempt-1.json", 3)],
        state_reset_audits: Vec::new(),
        archive_head: None,
        continuations: BTreeMap::new(),
        run_index: None,
        repairs: None,
    };
    assert_golden("pointer-bigquery-stream.json", &pointer);
}

#[test]
fn run_manifest_with_external_table_outputs_is_pinned() {
    let manifest = RunManifest {
        destination_buffer_peak_bytes: None,
        memory_estimate: None,
        continuation: BTreeMap::new(),
        source_schema_observations: Default::default(),
        schema_version: POINTER_SCHEMA_VERSION,
        pipeline_id: "conn".into(),
        run_id: "run-1".into(),
        attempt_id: "attempt-1".into(),
        status: TerminalStatus::Succeeded,
        created_at: at("2026-09-30T12:00:00Z"),
        finished_at: at("2026-09-30T12:01:30Z"),
        configuration: manifest_inputs("bigquery", ""),
        counts: ManifestCounts {
            records: 3,
            output_objects: 0,
            output_tables: 1,
        },
        outputs: Vec::new(),
        external_outputs: vec![ExternalCommittedOutput {
            stream: r#"[null,"items"]"#.into(),
            identity: identity(),
            target: ExternalTableRef {
                project: "demo-project".into(),
                dataset: "analytics".into(),
                table: "runnel_conn_items".into(),
            },
            mode: WriteMode::Append,
            source_mode: SourceSyncMode::Incremental,
            records: 3,
            evolution: None,
        }],
        cursor_boundaries: BTreeMap::from([(r#"[null,"items"]"#.into(), "7".repeat(64))]),
        safe_error_code: None,
        http_error: None,
        execution_failure: None,
        ended_by_expiry: false,
        windows_remaining: false,
        partition_states_evicted: 0,
        checkpoint_outputs: Vec::new(),
        dedup_deltas: false,
        idle: None,
        publication_warnings: Vec::new(),
        partition_retries: Default::default(),
        repair_stop: None,
        step_failure: None,
        transport_kind: None,
    };
    assert_golden("run-record-bigquery.json", &manifest);
}

/// Holds the schema documents an evolution proof reads; nothing else is written.
#[derive(Default)]
struct DocumentStore(HashMap<String, Vec<u8>>);

impl CommitControlPort for DocumentStore {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.0.get(path).map(|bytes| VersionedObject {
            bytes: bytes.clone(),
            generation: 1,
        }))
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, CommitError> {
        if self.0.insert(path.into(), bytes).is_some() {
            return Err(CommitError::StoreFailure);
        }
        Ok(1)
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

#[test]
fn external_output_bytes_are_unchanged_by_the_proof_field() {
    let timeout = Duration::from_secs(1);
    let schema = |properties: serde_json::Value| {
        Mapper::compile_with_metadata(
            &serde_json::json!({"type":"object","required":["id"],"properties":properties}),
            "avro",
        )
        .unwrap()
    };
    let old = schema(serde_json::json!({"id":{"type":"integer"}}));
    let new = schema(serde_json::json!({"id":{"type":"integer"},"note":{"type":"string"}}));
    let mut store = DocumentStore::default();
    for mapper in [&old, &new] {
        record_external_output_schema(
            &mut store,
            "conn",
            &mapper.identity(),
            mapper.identity_document(),
            timeout,
        )
        .unwrap();
    }
    let proof = external_evolution_proof(
        &mut store,
        "conn",
        &old.identity(),
        &new.identity(),
        timeout,
    )
    .unwrap();
    assert!(proof.is_some(), "one optional column is additive");

    let plain = ExternalCommittedOutput {
        stream: r#"[null,"items"]"#.into(),
        identity: new.identity(),
        target: ExternalTableRef {
            project: "demo-project".into(),
            dataset: "analytics".into(),
            table: "runnel_conn_items".into(),
        },
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::Incremental,
        records: 3,
        evolution: None,
    };
    let proven = ExternalCommittedOutput {
        evolution: proof,
        ..plain.clone()
    };
    let plain_bytes = serde_json::to_vec(&plain).unwrap();
    assert_eq!(serde_json::to_vec(&proven).unwrap(), plain_bytes);
    assert!(!String::from_utf8_lossy(&plain_bytes).contains("evolution"));

    // A document that carries `evolution` decodes with the key ignored.
    let mut carried: serde_json::Value = serde_json::from_slice(&plain_bytes).unwrap();
    carried["evolution"] = serde_json::json!({"from": old.identity(), "to": new.identity()});
    let decoded: ExternalCommittedOutput = serde_json::from_value(carried).unwrap();
    assert_eq!(decoded, plain);
    assert!(decoded.evolution.is_none());
}

/// Cursor values whose JSON numbers only survive with `arbitrary_precision`:
/// an integer above 2^53, one above `u64::MAX`, and a decimal with a trailing
/// zero.
fn numeric_checkpoint() -> CursorCheckpoint {
    CursorCheckpoint {
        value: serde_json::from_str(
            r#"{"offset":9007199254740993,"sequence":18446744073709551617,"ratio":1.10}"#,
        )
        .unwrap(),
        ..checkpoint()
    }
}

fn numeric_cursor_pointer() -> CommitPointer {
    CommitPointer {
        metadata_generations: BTreeMap::new(),
        schema_version: POINTER_SCHEMA_VERSION,
        streams: BTreeMap::from([(
            r#"[null,"items"]"#.into(),
            StreamView {
                identity: identity(),
                objects: Vec::new(),
                segments: vec![],
                previous_identities: Vec::new(),
                identity_reset: false,
            },
        )]),
        cursor_states: BTreeMap::from([(r#"[null,"items"]"#.into(), numeric_checkpoint())]),
        fencing_epoch: 2,
        ..CommitPointer::default()
    }
}

#[test]
fn pointer_with_numeric_cursor_values_is_pinned() {
    assert_golden("pointer-numeric-cursor.json", &numeric_cursor_pointer());
}

fn archive_ref(sequence: u64, digit: &str) -> ArchiveRef {
    let sha256 = digit.repeat(64);
    ArchiveRef {
        path: archive_segment_path("conn", sequence, &sha256),
        generation: 40 + sequence,
        sha256,
        bytes: 1536,
        sequence,
    }
}

fn reset_audit(reset_id: &str) -> StateResetAudit {
    StateResetAudit {
        schema_version: POINTER_SCHEMA_VERSION,
        pipeline_id: "conn".into(),
        stream_key: r#"[null,"items"]"#.into(),
        reset_id: reset_id.into(),
        reset_at: at("2026-09-29T08:00:00Z"),
    }
}

#[test]
fn archived_pointer_with_an_archive_head_is_pinned() {
    let pointer = CommitPointer {
        metadata_generations: BTreeMap::new(),
        schema_version: POINTER_SCHEMA_VERSION_ARCHIVED,
        terminal_outcomes: vec![record_ref("outcomes/conn/run-9/attempt-9.json", 0)],
        fencing_epoch: 9,
        archive_head: Some(archive_ref(2, "8")),
        ..CommitPointer::default()
    };
    assert!(pointer.has_valid_schema_version());
    assert_golden("pointer-archived.json", &pointer);
    let bytes = std::fs::read(fixture_path("pointer-archived.json")).unwrap();
    assert_eq!(decode_pointer(bytes.trim_ascii_end()), Ok(pointer));
}

#[test]
fn indexed_pointer_and_run_index_objects_are_pinned() {
    use runnel_core::commit::{
        POINTER_SCHEMA_VERSION_RUN_INDEX, RUN_INDEX_SCHEMA_VERSION, RunIndexDirectory,
        RunIndexDirectoryRef, RunIndexEntry, RunIndexPage, RunIndexPageRef, RunIndexRef,
        RunIndexRoot, run_index_directory_path, run_index_page_path, run_index_root_path,
    };
    let pointer = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION_RUN_INDEX,
        terminal_outcomes: vec![record_ref("outcomes/conn/run-9/attempt-9.json", 0)],
        fencing_epoch: 9,
        archive_head: Some(archive_ref(2, "8")),
        run_index: Some(RunIndexRef {
            path: run_index_root_path("conn", 2, &"9".repeat(64)),
            generation: 45,
            sha256: "9".repeat(64),
            bytes: 2048,
            covers_through_sequence: 2,
        }),
        ..CommitPointer::default()
    };
    assert!(pointer.has_valid_schema_version());
    assert_golden("pointer-run-index.json", &pointer);
    let bytes = std::fs::read(fixture_path("pointer-run-index.json")).unwrap();
    assert_eq!(decode_pointer(bytes.trim_ascii_end()), Ok(pointer));
    assert_golden(
        "run-index-root.json",
        &RunIndexRoot {
            schema_version: RUN_INDEX_SCHEMA_VERSION,
            pipeline_id: "conn".into(),
            covers_through_sequence: 2,
            head: archive_ref(2, "8"),
            pages: vec![RunIndexPageRef {
                path: run_index_page_path("conn", 16, 0, &"a".repeat(64)),
                generation: 43,
                sha256: "a".repeat(64),
                bytes: 120,
                entries: 1,
            }],
            segment_directory: vec![RunIndexDirectoryRef {
                path: run_index_directory_path("conn", 0, &"b".repeat(64)),
                generation: 44,
                sha256: "b".repeat(64),
                bytes: 600,
            }],
            previous: None,
        },
    );
    assert_golden(
        "run-index-page.json",
        &RunIndexPage {
            schema_version: RUN_INDEX_SCHEMA_VERSION,
            pipeline_id: "conn".into(),
            page_count: 16,
            page: 0,
            entries: vec![RunIndexEntry {
                digest: format!("0{}", "1".repeat(31)),
                sequences: vec![1, 2],
            }],
        },
    );
    assert_golden(
        "run-index-directory.json",
        &RunIndexDirectory {
            schema_version: RUN_INDEX_SCHEMA_VERSION,
            pipeline_id: "conn".into(),
            chunk: 0,
            segments: vec![archive_ref(1, "7"), archive_ref(2, "8")],
        },
    );
}

#[test]
fn repair_pointer_with_an_open_repair_is_pinned() {
    use runnel_core::commit::{
        POINTER_SCHEMA_VERSION_REPAIRS, RepairCounts, RepairDedup, RepairEntry, RepairStatus,
        Repairs,
    };
    let stream = r#"[null,"items"]"#.to_string();
    let entry = RepairEntry {
        schema_version: 1,
        id: "r7".into(),
        key: "3".repeat(64),
        stream: stream.clone(),
        from: at("2026-03-01T00:00:00Z"),
        to: at("2026-03-08T00:00:00Z"),
        dedup: RepairDedup::SkipExisting,
        cursor_identity: CursorIdentity {
            manifest_version: "1.4.0".into(),
            manifest_sha256: "5".repeat(64),
            cursor_definition_sha256: "a".repeat(64),
            cursor_meaning: None,
            accepts: None,
        },
        output_identity: OutputIdentity {
            schema: "7".repeat(64),
            format: "parquet".into(),
        },
        live_cursor_at_creation: "2026-11-27T05:58:41Z".into(),
        status: RepairStatus::Open,
        done_through: at("2026-03-04T00:00:00Z"),
        windows_committed: 3,
        last_step: "P1D".into(),
        counts: RepairCounts {
            rows_written: 1830,
            rows_skipped_existing: 41210,
            rows_skipped_unchanged: 0,
            rows_outside_range: 12,
            existing_rows_without_key: 0,
        },
        runs: 2,
        created_at: at("2026-11-27T06:02:10Z"),
        updated_at: at("2026-11-28T06:31:55Z"),
        completed_at: None,
    };
    let pointer = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION_REPAIRS,
        cursor_states: BTreeMap::from([(stream.clone(), checkpoint())]),
        fencing_epoch: 12,
        active_run: Some(ActiveRun {
            repair_id: Some("r7".into()),
            source_schema_observations: BTreeMap::new(),
            run_id: "repair-r7-2".into(),
            attempt_id: "attempt-1".into(),
            owner: "owner-1".into(),
            fence: 12,
            lease_deadline: at("2026-11-28T06:32:30Z"),
            created_at: Some(at("2026-11-28T06:30:00Z")),
            manifest_inputs: manifest_inputs("gcs", "bucket"),
            cursor_boundaries: BTreeMap::new(),
            resolved_secret_versions: BTreeMap::new(),
        }),
        history: vec![CommittedRun {
            repair_id: Some("r7".into()),
            source_schema_observation: None,
            run_id: "repair-r7-1".into(),
            attempt_id: "attempt-0".into(),
            stream,
            mode: WriteMode::Append,
            source_mode: SourceSyncMode::Incremental,
            objects: Vec::new(),
            prepared_record: Some(record_ref("commits/conn/repair-r7-1/attempt-0.json", 0)),
        }],
        repairs: Some(Repairs {
            next_sequence: 8,
            entries: BTreeMap::from([("r7".into(), entry)]),
        }),
        ..CommitPointer::default()
    };
    assert!(pointer.has_valid_schema_version());
    assert_golden("pointer-repairs.json", &pointer);
    let bytes = std::fs::read(fixture_path("pointer-repairs.json")).unwrap();
    assert_eq!(decode_pointer(bytes.trim_ascii_end()), Ok(pointer));
}

#[test]
fn root_archive_segment_without_a_parent_is_pinned() {
    let segment = ArchiveSegment {
        schema_version: ARCHIVE_SCHEMA_VERSION,
        pipeline_id: "conn".into(),
        sequence: 1,
        parent: None,
        history: vec![CommittedRun {
            repair_id: None,
            source_schema_observation: None,
            run_id: "run-1".into(),
            attempt_id: "attempt-1".into(),
            stream: r#"[null,"items"]"#.into(),
            mode: WriteMode::Append,
            source_mode: SourceSyncMode::Incremental,
            objects: vec![ObjectRef {
                path: "staging/conn/run-1/attempt-1/items/part-0.avro".into(),
                generation: 11,
                sha256: "6".repeat(64),
                bytes: 2048,
                records: 3,
            }],
            prepared_record: Some(record_ref("commits/conn/run-1/attempt-1.json", 3)),
        }],
        terminal_outcomes: vec![record_ref("commits/conn/run-1/attempt-1.json", 3)],
        state_reset_audits: vec![reset_audit("reset-1")],
    };
    assert_golden("archive-segment-root.json", &segment);
}

#[test]
fn chained_archive_segment_with_a_parent_is_pinned() {
    let segment = ArchiveSegment {
        schema_version: ARCHIVE_SCHEMA_VERSION,
        pipeline_id: "conn".into(),
        sequence: 2,
        parent: Some(archive_ref(1, "9")),
        history: Vec::new(),
        terminal_outcomes: vec![record_ref("outcomes/conn/run-2/attempt-2.json", 0)],
        state_reset_audits: Vec::new(),
    };
    assert_golden("archive-segment-child.json", &segment);
}

/// In-memory control store with create-only and generation-match semantics.
#[derive(Default)]
struct MemoryStore {
    objects: BTreeMap<String, VersionedObject>,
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

fn store_with_pointer(name: &str) -> MemoryStore {
    let bytes = std::fs::read(fixture_path(name)).unwrap();
    let mut store = MemoryStore::default();
    store.objects.insert(
        "pipelines/conn/commit-pointer.json".into(),
        VersionedObject {
            bytes: bytes.trim_ascii_end().to_vec(),
            generation: 7,
        },
    );
    store
}

#[test]
fn pinned_pointers_pass_the_core_read_paths() {
    let timeout = Duration::from_secs(1);
    let cursor_identity = checkpoint().identity;

    let mut store = store_with_pointer("pointer-gcs.json");
    let preflight = preflight_incremental(
        &mut store,
        "conn",
        r#"[null,"items"]"#,
        &identity(),
        &cursor_identity,
        timeout,
    )
    .unwrap();
    assert_eq!(preflight.pointer_generation, Some(7));
    assert_eq!(preflight.checkpoint, Some(checkpoint()));
    assert!(matches!(
        inspect_run_status(&mut store, "conn", "run-2", timeout).unwrap(),
        Some(RunInspection::Pending { attempt_id, .. }) if attempt_id == "attempt-2"
    ));

    let mut store = store_with_pointer("pointer-numeric-cursor.json");
    let preflight = preflight_incremental(
        &mut store,
        "conn",
        r#"[null,"items"]"#,
        &identity(),
        &cursor_identity,
        timeout,
    )
    .unwrap();
    let restored = preflight.checkpoint.unwrap();
    assert_eq!(restored, numeric_checkpoint());
    assert_eq!(
        serde_json::to_string(&restored.value).unwrap(),
        r#"{"offset":9007199254740993,"ratio":1.10,"sequence":18446744073709551617}"#
    );

    let mut store = store_with_pointer("pointer-bigquery-stream.json");
    assert_eq!(
        preflight_full_refresh(
            &mut store,
            "conn",
            r#"[null,"items"]"#,
            &OutputIdentity {
                schema: "9".repeat(64),
                format: "2".repeat(64),
            },
            WriteMode::Append,
            timeout,
        ),
        Err(CommitError::AppendIdentityMismatch),
        "the pinned external view keeps its append identity"
    );
}

#[test]
fn run_manifest_step_failure_and_transport_kind_round_trip_and_keep_legacy_compatibility() {
    let legacy_json = std::fs::read_to_string(fixture_path("run-record-bigquery.json")).unwrap();
    let legacy: RunManifest = serde_json::from_str(&legacy_json).unwrap();
    assert_eq!(legacy.step_failure, None);
    assert_eq!(legacy.transport_kind, None);
    let legacy_reencoded = serde_json::to_string(&legacy).unwrap();
    assert!(!legacy_reencoded.contains("step_failure"));
    assert!(!legacy_reencoded.contains("transport_kind"));

    let mut populated = legacy;
    populated.step_failure = Some(runnel_core::commit::PersistedStepFailure {
        step: "extract".into(),
        diagnostic_code: Some("RNL-SOURCE-HTTP".into()),
        component: Some("Request".into()),
        schema_changes: Vec::new(),
    });
    populated.transport_kind = Some("http".into());
    let encoded = serde_json::to_string(&populated).unwrap();
    let decoded: RunManifest = serde_json::from_str(&encoded).unwrap();
    assert_eq!(decoded, populated);
}
