//! Per-stream cursor and output identity isolation tests.
#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

mod common;

use runnel_core::ValidatedConfiguration;
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, LeasePolicy, ObjectRef, VersionedObject,
    preflight_incremental,
};
use runnel_core::execution::{
    CancellationPort, Clock, CompletingRecordSink, DestinationRecordSink, ExecutionError,
    FileSinkProvider, HttpPort, HttpRequest, HttpResponse, Limits, RecordSink, SecretPort,
    SecretValue,
};
use runnel_core::file_download::{
    CreatedFile, ExistingFile, FileCreate, FileObject, FileSink, FileSinkError,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::Read;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(5);
const NOW: &str = "2026-11-20T12:00:00Z";

#[derive(Default)]
struct NeverCancelled;
impl CancellationPort for NeverCancelled {
    fn is_cancelled(&self) -> bool {
        false
    }
}

#[derive(Default)]
struct StepClock(Duration);
impl Clock for StepClock {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339(NOW)
            .unwrap()
            .with_timezone(&chrono::Utc)
            + chrono::Duration::from_std(self.0).unwrap()
    }
    fn elapsed(&self) -> Duration {
        self.0
    }
    fn sleep(&mut self, duration: Duration) {
        self.0 += duration;
    }
}

struct Secrets;
impl SecretPort for Secrets {
    fn access(&mut self, resource: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Ok(SecretValue {
            version: resource.replace("/versions/latest", "/versions/1"),
            value: "synthetic".to_owned(),
        })
    }
}

#[derive(Default)]
struct MemoryControlStore {
    next_gen: u64,
    objects: BTreeMap<String, VersionedObject>,
}

impl CommitControlPort for MemoryControlStore {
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
        let actual = self.objects.get(path).map(|object| object.generation);
        if actual != expected_generation {
            return Ok(CasResult::Conflict);
        }
        self.next_gen += 1;
        let generation = self.next_gen;
        self.objects
            .insert(path.to_owned(), VersionedObject { bytes, generation });
        Ok(CasResult::Written { generation })
    }

    fn verify_output(&mut self, _: &ObjectRef, _: Duration) -> Result<(), CommitError> {
        Ok(())
    }
}

type FileObjects = Arc<Mutex<BTreeMap<String, Vec<u8>>>>;

struct MemoryFiles(FileObjects);
impl FileSink for MemoryFiles {
    fn existing(&mut self, _: &str) -> Result<Option<ExistingFile>, FileSinkError> {
        Ok(None)
    }
    fn adopt(&mut self, _: &ExistingFile, _: u64) -> Result<FileObject, FileSinkError> {
        Err(FileSinkError::Unavailable)
    }
    fn create(
        &mut self,
        request: &FileCreate<'_>,
        source: &mut (dyn Read + Send),
    ) -> Result<CreatedFile, FileSinkError> {
        let mut bytes = Vec::new();
        source
            .read_to_end(&mut bytes)
            .map_err(|_| FileSinkError::Source)?;
        let mut objects = self.0.lock().unwrap();
        objects.insert(request.name.to_owned(), bytes);
        Ok(CreatedFile {
            path: format!("mem://{}", request.name),
            generation: Some(1),
        })
    }
    fn seal(
        &mut self,
        created: &CreatedFile,
        sha256: &str,
        bytes: u64,
        content_type: &str,
    ) -> Result<FileObject, FileSinkError> {
        Ok(FileObject {
            path: created.path.clone(),
            generation: created.generation,
            bytes,
            sha256: sha256.to_owned(),
            content_type: Some(content_type.to_owned()),
        })
    }
}

struct MemoryProvider(FileObjects);
impl FileSinkProvider for MemoryProvider {
    fn open(&self, _: usize) -> Result<Box<dyn FileSink + Send>, FileSinkError> {
        Ok(Box::new(MemoryFiles(self.0.clone())))
    }
}

struct MultiStreamSink {
    pipeline_id: String,
    run_id: String,
    attempt_id: String,
    stream_dirs: BTreeMap<usize, String>,
    rows: BTreeMap<usize, Vec<Value>>,
    files: FileObjects,
}

impl MultiStreamSink {
    fn new(loaded: &ValidatedConfiguration, run_id: &str, attempt_id: &str) -> Self {
        let stream_dirs = loaded
            .plan
            .selected_stream_descriptors()
            .into_iter()
            .map(|d| {
                let discovered = &loaded.plan.discover_streams()[d.source_index];
                let dir = match discovered.namespace.as_deref() {
                    Some(ns) => format!("stream={ns}.{}", discovered.name),
                    None => format!("stream={}", discovered.name),
                };
                (d.source_index, dir)
            })
            .collect();
        Self {
            pipeline_id: loaded.pipeline_id.clone(),
            run_id: run_id.to_owned(),
            attempt_id: attempt_id.to_owned(),
            stream_dirs,
            rows: BTreeMap::new(),
            files: Arc::default(),
        }
    }
}

impl RecordSink for MultiStreamSink {
    fn file_sinks(&self) -> Option<Arc<dyn FileSinkProvider>> {
        Some(Arc::new(MemoryProvider(self.files.clone())))
    }

    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<(), ExecutionError> {
        self.rows
            .entry(stream_index)
            .or_default()
            .extend_from_slice(records);
        Ok(())
    }

    fn wants_record_contexts(&self) -> bool {
        true
    }
}

impl CompletingRecordSink for MultiStreamSink {
    fn finish(self) -> Result<Vec<ObjectRef>, ExecutionError> {
        Ok(self
            .stream_dirs
            .iter()
            .map(|(index, dir)| {
                let records = self.rows.get(index).map_or(0, Vec::len) as u64;
                ObjectRef {
                    path: format!(
                        "staging/{}/{}/{}/{}/part-00000.parquet",
                        self.pipeline_id, self.run_id, self.attempt_id, dir
                    ),
                    generation: 1,
                    sha256: "a".repeat(64),
                    bytes: records.saturating_mul(64).max(16),
                    records,
                }
            })
            .collect())
    }
}

impl DestinationRecordSink for MultiStreamSink {
    type Input = Self;
    fn finish_selected(
        self,
        _: &BTreeMap<usize, runnel_core::commit::CursorCheckpoint>,
    ) -> Result<Self, ExecutionError> {
        Ok(self)
    }
}

fn ok(body: &Value) -> HttpResponse {
    HttpResponse {
        status: 200,
        headers: BTreeMap::new(),
        body: serde_json::to_vec(body).unwrap(),
    }
}

fn lease_policy() -> LeasePolicy {
    LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap()
}

#[test]
fn changing_unrelated_stream_does_not_change_cursor_or_output_identity() {
    common::register_objects();
    let tmp = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("isolation-unrelated-stream");
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).unwrap();

    let make_source = |b_path: &str, b_cursor: &str, extra_stream: bool, spec_default: &str| {
        let mut streams = vec![
            json!({
                "name": "stream_a",
                "path": "/a",
                "records_path": ["items"],
                "primary_key": ["id"],
                "incremental": {
                    "cursor_field": "updated_at",
                    "format": "%Y-%m-%dT%H:%M:%SZ",
                    "start": "2026-11-01T00:00:00Z"
                },
                "transformations": {"add_fields": {
                    "_runnel_scope_interval_start": "{{ stream_interval.start_time }}"
                }},
                "schema": {"$ref": "#/schemas/schema_a"}
            }),
            json!({
                "name": "stream_b",
                "path": b_path,
                "records_path": ["items"],
                "primary_key": ["id"],
                "incremental": {
                    "cursor_field": b_cursor,
                    "format": "%Y-%m-%dT%H:%M:%SZ",
                    "start": "2026-11-01T00:00:00Z",
                    "lookback": "{{ config.get('b_lookback', 'PT1H') }}"
                },
                "transformations": {"add_fields": {
                    "_runnel_scope_interval_start": "{{ stream_interval.start_time }}"
                }},
                "schema": {"type": "object", "properties": {"id": {"type": "string"}}}
            }),
        ];
        if extra_stream {
            streams.push(json!({
                "name": "stream_c",
                "path": "/c",
                "records_path": ["items"],
                "primary_key": ["id"],
                "schema": {"type": "object", "properties": {"id": {"type": "string"}}}
            }));
        }
        json!({
            "api_version": "runnel/v1",
            "kind": "manifest",
            "id": "isolation-example",
            "version": "0.1.0",
            "check": {"stream_names": ["stream_a"]},
            "config_schema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["region", "api_key"],
                "properties": {
                    "region": {"type": "string"},
                    "api_key": {"type": "string", "secret": true},
                    "b_lookback": {"type": "string", "default": spec_default},
                    // Declared, and read by no stream.
                    "extra_unrelated": {"type": "string"}
                }
            },
            "base_url": "https://{{ config['region'] }}.example.com",
            "auth": {"type": "api_key", "token": "{{ config['api_key'] }}", "header": "Authorization", "prefix": "Bearer "},
            "schemas": {
                "schema_a": {
                    "type": "object",
                    "properties": {"id": {"type": "string"}, "updated_at": {"type": "string"}}
                },
                "unused_def": {"type": "object", "description": spec_default}
            },
            "streams": streams
        })
    };

    let make_conn = |b_lookback: &str| {
        json!({
            "id": "isolation-test",
            "source_identity": "tenant-a",
            "config": {"region": "usw2", "b_lookback": b_lookback},
            "secrets": {"api_key": "projects/12345/secrets/k/versions/1"},
            "streams": [
                {"name": "stream_a", "sync_mode": "incremental"},
                {"name": "stream_b", "sync_mode": "incremental"}
            ]
        })
    };

    let dest = json!({
        "type": "gcs",
        "bucket": "example-bucket",
        "format": "parquet",
        "write_mode": "append",
        "date_partitioning": {
            "source_path": ["updated_at"],
            "source_type": "date-time",
            "fallback_invalid": true
        },
        "schema": {"type": "object", "additionalProperties": true, "properties": {}}
    });

    let write_set = |label: &str, src: Value, conn: Value| -> ValidatedConfiguration {
        let d = tmp.join(label);
        std::fs::create_dir_all(&d).unwrap();
        let sp = d.join("source.json");
        let cp = d.join("pipeline.json");
        let dp = d.join("destination.json");
        std::fs::write(&sp, serde_json::to_vec(&src).unwrap()).unwrap();
        std::fs::write(&cp, serde_json::to_vec(&conn).unwrap()).unwrap();
        std::fs::write(&dp, serde_json::to_vec(&dest).unwrap()).unwrap();
        fixture_pipeline::load(&sp, &cp, &dp).unwrap()
    };

    let base = write_set(
        "base",
        make_source("/b", "updated_at", false, "PT1H"),
        make_conn("PT1H"),
    );
    let mutated_b = write_set(
        "mutated_b",
        make_source("/b_v2", "modified_at", true, "P1D"),
        make_conn("P1D"),
    );

    // Stream A (index 0) must be completely unaffected by changes to B, C, spec, unused_def, and b_lookback.
    assert_eq!(
        base.plan.cursor_identity_of(0),
        mutated_b.plan.cursor_identity_of(0),
        "stream_a cursor identity must not change when stream_b, stream_c, spec, or b_lookback change"
    );
    assert_eq!(
        base.plan.output_identity_of(0),
        mutated_b.plan.output_identity_of(0),
        "stream_a output identity must not change when stream_b, stream_c, spec, or b_lookback change"
    );

    // Stream B (index 1): what its stored cursor means changed (the field), so its cursor identity
    // did. Its output identity did not: only the partitions, the transformations and the config
    // they read are in it, and the path, the cursor and the lookback are not.
    assert_ne!(
        base.plan.cursor_identity_of(1),
        mutated_b.plan.cursor_identity_of(1),
        "stream_b cursor identity must change when the cursor field of stream_b changes"
    );
    assert_eq!(
        base.plan.output_identity_of(1),
        mutated_b.plan.output_identity_of(1),
        "stream_b output identity must not change with its path, cursor or lookback"
    );

    // Changing stream A's own cursor, requester, or referenced shared definition must change A's cursor identity.
    let mut a_cursor_changed = make_source("/b", "updated_at", false, "PT1H");
    a_cursor_changed["streams"][0]["incremental"]["cursor_field"] = json!("created_at");
    let loaded_a_cursor = write_set("a_cursor", a_cursor_changed, make_conn("PT1H"));
    assert_ne!(
        base.plan.cursor_identity_of(0),
        loaded_a_cursor.plan.cursor_identity_of(0),
        "changing stream_a cursor_field must change stream_a cursor identity"
    );

    // Its requests and the shared definitions it references are not what its stored cursor means:
    // neither identity changes.
    let mut a_req_changed = make_source("/b", "updated_at", false, "PT1H");
    a_req_changed["streams"][0]["path"] = json!("/a_v2");
    let loaded_a_req = write_set("a_req", a_req_changed, make_conn("PT1H"));
    assert_eq!(
        base.plan.cursor_identity_of(0),
        loaded_a_req.plan.cursor_identity_of(0),
        "changing the stream_a requester must not change stream_a cursor identity"
    );
    assert_eq!(
        base.plan.output_identity_of(0),
        loaded_a_req.plan.output_identity_of(0),
        "changing the stream_a requester must not change stream_a output identity"
    );

    let mut a_shared_changed = make_source("/b", "updated_at", false, "PT1H");
    a_shared_changed["schemas"]["schema_a"]["properties"]["extra"] = json!({"type": "integer"});
    let loaded_a_shared = write_set("a_shared", a_shared_changed, make_conn("PT1H"));
    assert_eq!(
        base.plan.cursor_identity_of(0),
        loaded_a_shared.plan.cursor_identity_of(0),
        "changing the referenced shared definition schema_a must not change stream_a cursor identity"
    );

    // Commit preflight refuses an output change with AppendIdentityMismatch (a cursor change is
    // not refused by the commit layer: the plan continues from the stored value or starts again),
    // while changing an unrelated config key changes neither.
    let mut unref_conn = make_conn("PT1H");
    unref_conn["config"]["extra_unrelated"] = json!("ignored");
    let loaded_unref = write_set(
        "unref_cfg",
        make_source("/b", "updated_at", false, "PT1H"),
        unref_conn,
    );
    assert_eq!(
        base.plan.cursor_identity_of(0),
        loaded_unref.plan.cursor_identity_of(0)
    );
    assert_eq!(
        base.plan.output_identity_of(0),
        loaded_unref.plan.output_identity_of(0)
    );

    let mut store = MemoryControlStore::default();
    let mut clock = StepClock::default();
    struct OneItemHttp;
    impl HttpPort for OneItemHttp {
        fn send(
            &mut self,
            _: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            Ok(ok(
                &json!({"items": [{"id": "1", "updated_at": "2026-11-20T10:00:00Z"}]}),
            ))
        }
    }
    let sink = MultiStreamSink::new(&base, "run-1", "att-1");
    base.plan
        .execute_and_commit_selected_streams(
            &mut store,
            &base.pipeline_id,
            "run-1".into(),
            "att-1".into(),
            "worker-1",
            lease_policy(),
            &NeverCancelled,
            &mut OneItemHttp,
            &mut Secrets,
            &mut clock,
            sink,
            &Limits::default(),
            &BTreeMap::new(),
        )
        .unwrap();

    let mut a_paginated = make_source("/b", "updated_at", false, "PT1H");
    a_paginated["streams"][0]["pagination"] = json!({"type": "page_number", "page_size": 50, "page_param": "page", "limit_param": "limit"});
    let loaded_a_paginated = write_set("a_paginator", a_paginated, make_conn("PT1H"));
    assert_eq!(
        base.plan.cursor_identity_of(0),
        loaded_a_paginated.plan.cursor_identity_of(0),
        "changing the stream_a paginator must not change stream_a cursor identity"
    );
    assert_eq!(
        base.plan.output_identity_of(0),
        loaded_a_paginated.plan.output_identity_of(0),
        "changing the stream_a paginator must not change stream_a output identity"
    );
    assert!(
        preflight_incremental(
            &mut store,
            &loaded_a_paginated.pipeline_id,
            "[null,\"stream_a\"]",
            loaded_a_paginated.plan.output_identity_of(0).unwrap(),
            loaded_a_paginated.plan.cursor_identity_of(0).unwrap(),
            TIMEOUT,
        )
        .unwrap()
        .checkpoint
        .is_some()
    );
    // A transformation is part of the scoped output: changing it changes the output identity, and
    // the commit layer refuses to append under it.
    let mut a_transformed = make_source("/b", "updated_at", false, "PT1H");
    // Under date partitioning a transformation may only read the record, the partition or the
    // window: a text literal such as "v2" is refused at load, so the added field is the window end.
    a_transformed["streams"][0]["transformations"]["add_fields"]["_runnel_scope_interval_end"] =
        json!("{{ stream_interval.end_time }}");
    let loaded_a_transformed = write_set("a_transformed", a_transformed, make_conn("PT1H"));
    assert_ne!(
        base.plan.output_identity_of(0),
        loaded_a_transformed.plan.output_identity_of(0),
        "changing a stream_a transformation must change stream_a output identity"
    );
    assert_eq!(
        preflight_incremental(
            &mut store,
            &loaded_a_transformed.pipeline_id,
            "[null,\"stream_a\"]",
            loaded_a_transformed.plan.output_identity_of(0).unwrap(),
            loaded_a_transformed.plan.cursor_identity_of(0).unwrap(),
            TIMEOUT,
        ),
        Err(CommitError::AppendIdentityMismatch)
    );

    let mut a_source_id_conn = make_conn("PT1H");
    a_source_id_conn["source_identity"] = json!("tenant-b");
    let loaded_a_sid = write_set(
        "a_source_id",
        make_source("/b", "updated_at", false, "PT1H"),
        a_source_id_conn,
    );
    // The source identity is decided by the plan (`continue_from`), which refuses it; the commit
    // layer returns the stored checkpoint.
    assert!(
        preflight_incremental(
            &mut store,
            &loaded_a_sid.pipeline_id,
            "[null,\"stream_a\"]",
            loaded_a_sid.plan.output_identity_of(0).unwrap(),
            loaded_a_sid.plan.cursor_identity_of(0).unwrap(),
            TIMEOUT,
        )
        .is_ok()
    );

    let mut used_region_conn = make_conn("PT1H");
    used_region_conn["config"]["region"] = json!("euc1");
    let loaded_used_region = write_set(
        "a_used_region",
        make_source("/b", "updated_at", false, "PT1H"),
        used_region_conn,
    );
    // The region is read by the requests only, not by the partitions or the transformations:
    // neither identity changes, and the stored checkpoint is returned.
    assert_eq!(
        base.plan.output_identity_of(0),
        loaded_used_region.plan.output_identity_of(0)
    );
    assert!(
        preflight_incremental(
            &mut store,
            &loaded_used_region.pipeline_id,
            "[null,\"stream_a\"]",
            loaded_used_region.plan.output_identity_of(0).unwrap(),
            loaded_used_region.plan.cursor_identity_of(0).unwrap(),
            TIMEOUT,
        )
        .unwrap()
        .checkpoint
        .is_some()
    );

    let _ = std::fs::remove_dir_all(&tmp);
}
