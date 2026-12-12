#![cfg(feature = "gcs")]

//! Mixed object policies through the real source runner, writer and commit coordinator.
//! All HTTP responses and object/control operations are in memory.
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

use chrono::{DateTime, Utc};
use runnel_core::{
    commit::{
        self, CasResult, CommitControlPort, CommitError, LeasePolicy, ObjectRef, TerminalStatus,
        VersionedObject,
    },
    destinations::{self, DestinationRegistration, ObjectDestinationContract},
    execution::{
        Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, NeverCancelled,
        ObjectPort, SecretPort, SecretValue,
    },
};
use runnel_formats::{BatchLimits, ConfiguredRecordSink};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex, Once},
    time::Duration,
};

const CONNECTION: &str = "mixed-policy-connection";
const EVENTS: &str = "[null,\"events\"]";
const SNAPSHOT: &str = "[null,\"snapshot\"]";
const CATALOG: &str = "[null,\"catalog\"]";
const TIMEOUT: Duration = Duration::from_secs(5);
const MAX_BYTES: usize = 2 * 1024 * 1024;

#[derive(Default)]
struct Objects {
    objects: BTreeMap<String, VersionedObject>,
    generation: u64,
}

#[derive(Clone, Default)]
struct Memory(Arc<Mutex<Objects>>);
impl CommitControlPort for Memory {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.0.lock().unwrap().objects.get(path).cloned())
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        match self.compare_and_swap(path, None, bytes, timeout)? {
            CasResult::Written { generation } => Ok(generation),
            CasResult::Conflict => Err(CommitError::ConcurrentModification),
        }
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        let mut state = self.0.lock().unwrap();
        if state.objects.get(path).map(|object| object.generation) != expected {
            return Ok(CasResult::Conflict);
        }
        state.generation += 1;
        let generation = state.generation;
        state
            .objects
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(CasResult::Written { generation })
    }
    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.read_output(object, MAX_BYTES, timeout).map(|_| ())
    }
    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        _: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        let state = self.0.lock().unwrap();
        let stored = state
            .objects
            .get(&object.path)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        if stored.generation != object.generation
            || stored.bytes.len() > max_bytes
            || stored.bytes.len() as u64 != object.bytes
            || hex::encode(Sha256::digest(&stored.bytes)) != object.sha256
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        Ok(stored.bytes.clone())
    }
}
impl ObjectPort for Memory {
    fn put(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        self.create_immutable(path, bytes, timeout)
            .map_err(|_| ExecutionError::Sink)
    }
}

struct FixedTime;
impl Clock for FixedTime {
    fn now(&self) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-01-10T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {
        panic!("the bounded fixture must not retry")
    }
}
struct NoSecrets;
impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        panic!("the fixture has no secrets")
    }
}

#[derive(Clone, Copy)]
enum Phase {
    First,
    Second,
    Empty,
    FailSnapshot,
    Refused,
}
struct Http {
    phase: Phase,
    parent_calls: usize,
    event_calls: usize,
    snapshot_calls: usize,
    catalog_calls: usize,
}
impl Http {
    fn new(phase: Phase) -> Self {
        Self {
            phase,
            parent_calls: 0,
            event_calls: 0,
            snapshot_calls: 0,
            catalog_calls: 0,
        }
    }
}
impl HttpPort for Http {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let path = request.url.split('?').next().unwrap();
        let body = match path {
            "https://fixture.invalid/api/parents" => {
                self.parent_calls += 1;
                json!({"records":[{"id":1}]})
            }
            "https://fixture.invalid/api/parents/1/events" => {
                self.event_calls += 1;
                let rows = match self.phase {
                    Phase::First => json!([
                        {"id":1,"updated_at":"2026-01-02T00:00:00Z","value":"old"},
                        {"id":2,"updated_at":"2026-01-03T00:00:00Z","value":"retained"}
                    ]),
                    Phase::Second => json!([
                        {"id":1,"updated_at":"2026-01-04T00:00:00Z","value":"new"}
                    ]),
                    Phase::Empty => json!([]),
                    Phase::FailSnapshot => json!([
                        {"id":3,"updated_at":"2026-01-05T00:00:00Z","value":"uncommitted"}
                    ]),
                    Phase::Refused => panic!("identity mismatch must reject before HTTP"),
                };
                json!({"records":rows})
            }
            "https://fixture.invalid/api/parents/1/snapshot" => {
                self.snapshot_calls += 1;
                let rows = match self.phase {
                    Phase::First => json!([{"name":"old-a"},{"name":"old-b"}]),
                    Phase::Second => json!([{"name":"new"}]),
                    Phase::Empty => json!([]),
                    Phase::FailSnapshot => return Err(ExecutionError::Http),
                    Phase::Refused => panic!("identity mismatch must reject before HTTP"),
                };
                json!({"records":rows})
            }
            "https://fixture.invalid/api/parents/1/catalog" => {
                self.catalog_calls += 1;
                json!({"records":[{"name":"inherited"}]})
            }
            other => panic!("unexpected fixture URL {other}"),
        };
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&body).unwrap(),
        })
    }
}

struct Project {
    dir: PathBuf,
    source: Value,
    connection: Value,
    destination: Value,
}
impl Project {
    fn new(format: &str) -> Self {
        static REGISTER: Once = Once::new();
        REGISTER.call_once(|| {
            destinations::register(DestinationRegistration {
                destination_type: "mixed-policy-test",
                contract: Arc::new(ObjectDestinationContract::new("mixed-policy-test")),
                flags: Default::default(),
                terminal_records: None,
            })
            .unwrap();
        });
        let parent = json!({
            "name": "parents", "path": "parents", "records_path": ["records"],
            "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
        });
        let child = |name: &str| {
            json!({
                "name": name,
                "path": format!("parents/{{{{ stream_partition['parent_id'] }}}}/{name}"),
                "records_path": ["records"],
                "partitions": {"resolve": {
                    "parent_stream": "parents", "parent_key": "id", "param": "parent_id",
                    "inject_into": "path", "incremental_dependency": false
                }},
                "schema": {"type": "object", "properties": {}}
            })
        };
        let mut events = child("events");
        events["primary_key"] = json!("id");
        events["schema"] = json!({"type":"object", "properties":{
            "id":{"type":"integer"}, "updated_at":{"type":"string"}
        }});
        events["incremental"] = json!({
            "cursor_field": "updated_at",
            "format": "%Y-%m-%dT%H:%M:%S.%fZ",
            "read_formats": ["%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%dT%H:%M:%S.%f%z"],
            "start": "2026-01-01T00:00:00Z",
            "start_param": "updated_after",
            "inject_into": "request_parameter"
        });
        let mut snapshot = child("snapshot");
        snapshot["transformations"] = json!({"add_fields": {
            "_scope": {"value": "{{ stream_partition['parent_id'] }}", "value_type": "integer"}
        }});
        let source = json!({
            "api_version": "runnel/v1", "kind": "manifest", "id": "policy-api", "version": "0.1.0",
            "base_url": "https://fixture.invalid/api/",
            "check": {"stream_names": ["events"]},
            "parent_streams": [parent],
            "streams": [events, snapshot, child("catalog")]
        });
        let connection = json!({"id":CONNECTION,"streams":[
            {"name":"events","sync_mode":"incremental",
                "schema":{"type":"object","additionalProperties":true,
                    "required":["id","updated_at"],"properties":{
                        "id":{"type":"integer"},"updated_at":{"type":"string","format":"date-time"}
                    }
                },
                "write_mode":"append_deduped",
                "date_partitioning":{"source_path":["updated_at"],"source_type":"date-time"}},
            {"name":"snapshot","sync_mode":"full_refresh","write_mode":"overwrite","date_partitioning":null},
            {"name":"catalog","sync_mode":"full_refresh"}
        ]});
        let destination = json!({
            "type":"mixed-policy-test", "bucket":"memory", "prefix":"fixture",
            "format":format, "write_mode":"overwrite", "schema":{"type":"object","properties":{},"additionalProperties":true},
            "reject_empty_overwrite":false,
            "date_partitioning":{"source_path":["global_date"],"source_type":"date-time"}
        });
        let dir = std::env::temp_dir().join(format!("runnel-policy-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        Self {
            dir,
            source,
            connection,
            destination,
        }
    }
    fn load(&self) -> runnel_core::ValidatedConfiguration {
        for (name, value) in [
            ("source", &self.source),
            ("connection", &self.connection),
            ("destination", &self.destination),
        ] {
            std::fs::write(
                self.dir.join(format!("{name}.json")),
                serde_json::to_vec(value).unwrap(),
            )
            .unwrap();
        }
        fixture_connection::load(
            &self.dir.join("source.json"),
            &self.dir.join("connection.json"),
            &self.dir.join("destination.json"),
        )
        .unwrap_or_else(|error| panic!("mixed policy admission failed: {error:?}"))
    }
}
impl Drop for Project {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn run(
    loaded: &runnel_core::ValidatedConfiguration,
    store: &mut Memory,
    name: &str,
    http: &mut Http,
) -> Result<(commit::RunManifest, bool), commit::RunFailure> {
    let output = store.clone();
    commit::run_object_with_ports(
        loaded,
        name,
        "attempt",
        "worker",
        &Limits {
            requests: 32,
            pages: 32,
            records: 64,
            response_bytes: MAX_BYTES,
            total_bytes: MAX_BYTES,
            retries: 0,
            ..Limits::default()
        },
        |destination| {
            let selected = loaded
                .plan
                .selected_stream_descriptors()
                .iter()
                .map(|stream| stream.source_index)
                .collect::<Vec<_>>();
            ConfiguredRecordSink::new_for_selection(
                output,
                destination,
                CONNECTION.into(),
                name.into(),
                "attempt".into(),
                BatchLimits {
                    records: 8,
                    bytes: MAX_BYTES,
                    upload_timeout: TIMEOUT,
                },
                &selected,
            )
        },
        store,
        http,
        &mut NoSecrets,
        &mut FixedTime,
        &NeverCancelled,
        LeasePolicy::new(
            Duration::from_secs(30),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(300),
            Duration::from_secs(10),
        )
        .unwrap(),
    )
}

fn succeeded(result: Result<(commit::RunManifest, bool), commit::RunFailure>) {
    let (manifest, reused) = result.expect("object run must complete");
    assert!(!reused);
    assert_eq!(manifest.status, TerminalStatus::Succeeded, "{manifest:?}");
}

fn pointer(store: &mut Memory) -> commit::CommitPointer {
    let object = store
        .read(
            &format!("connections/{CONNECTION}/commit-pointer.json"),
            TIMEOUT,
        )
        .unwrap()
        .unwrap();
    commit::decode_pointer(&object.bytes).unwrap()
}

fn rows(store: &mut Memory, stream: &str, format: &str) -> Vec<Value> {
    let view = commit::resolve_stream_view(store, CONNECTION, stream, TIMEOUT)
        .unwrap()
        .unwrap();
    view.objects
        .iter()
        .flat_map(|object| {
            let bytes = store.read_output(object, MAX_BYTES, TIMEOUT).unwrap();
            if format == "avro" {
                runnel_formats::decode_avro_records(&bytes, MAX_BYTES, 64).unwrap()
            } else {
                runnel_formats::decode_parquet_records(&bytes, MAX_BYTES, 64).unwrap()
            }
        })
        .collect()
}

fn payload(row: &Value) -> Value {
    serde_json::from_str(row["_runnel_data_json"].as_str().unwrap()).unwrap()
}

#[test]
fn mixed_stream_policies_publish_and_fail_atomically_with_independent_state() {
    for format in ["avro", "parquet"] {
        let mut project = Project::new(format);
        let loaded = project.load();
        let mut store = Memory::default();
        let mut first = Http::new(Phase::First);
        succeeded(run(&loaded, &mut store, "first", &mut first));
        assert_eq!(
            (
                first.parent_calls,
                first.event_calls,
                first.snapshot_calls,
                first.catalog_calls
            ),
            (1, 1, 1, 1)
        );
        assert_eq!(rows(&mut store, EVENTS, format).len(), 2);
        assert_eq!(rows(&mut store, SNAPSHOT, format).len(), 2);
        let after_first = pointer(&mut store);
        assert!(after_first.cursor_states.contains_key(EVENTS));
        assert!(!after_first.cursor_states.contains_key(SNAPSHOT));
        assert!(!after_first.cursor_states.contains_key(CATALOG));

        let mut second = Http::new(Phase::Second);
        succeeded(run(&loaded, &mut store, "second", &mut second));
        assert_eq!(
            (
                second.parent_calls,
                second.event_calls,
                second.snapshot_calls,
                second.catalog_calls
            ),
            (1, 1, 1, 1)
        );
        let event_rows = rows(&mut store, EVENTS, format);
        assert_eq!(event_rows.len(), 2, "upsert must not retain duplicate keys");
        let by_id: BTreeMap<_, _> = event_rows
            .iter()
            .map(|row| {
                (
                    row["id"].as_i64().unwrap(),
                    payload(row)["value"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        assert_eq!(
            by_id,
            BTreeMap::from([(1, "new".to_owned()), (2, "retained".to_owned())])
        );
        let event_view = commit::resolve_stream_view(&mut store, CONNECTION, EVENTS, TIMEOUT)
            .unwrap()
            .unwrap();
        assert!(
            event_view
                .objects
                .iter()
                .all(|object| object.path.contains("/partition_date=2026-01-0"))
        );
        let snapshots = rows(&mut store, SNAPSHOT, format);
        assert_eq!(snapshots.len(), 1);
        assert_eq!(payload(&snapshots[0]), json!({"name":"new","_scope":1}));
        assert!(snapshots[0]["_runnel_raw_id"].as_str().is_some());
        assert!(snapshots[0].get("_runnel_partition_date").is_none());
        let snapshot_view = commit::resolve_stream_view(&mut store, CONNECTION, SNAPSHOT, TIMEOUT)
            .unwrap()
            .unwrap();
        assert!(
            snapshot_view
                .objects
                .iter()
                .all(|object| !object.path.contains("/partition_date="))
        );
        let catalogs = rows(&mut store, CATALOG, format);
        assert_eq!(catalogs.len(), 1);
        // The existing direct metadata mapper retains the full prepared record in
        // _runnel_data_json, including the date added before mapping (mapping/metadata.rs).
        assert_eq!(
            payload(&catalogs[0]),
            json!({"name":"inherited","_runnel_partition_date":"2026-01-10"})
        );
        assert_eq!(catalogs[0]["_runnel_partition_date"], "2026-01-10");
        let after_second = pointer(&mut store);
        assert_ne!(
            after_first.cursor_states[EVENTS].value,
            after_second.cursor_states[EVENTS].value
        );
        assert!(!after_second.cursor_states.contains_key(SNAPSHOT));

        let mut empty = Http::new(Phase::Empty);
        succeeded(run(&loaded, &mut store, "empty", &mut empty));
        assert_eq!(empty.parent_calls, 1);
        assert!(rows(&mut store, SNAPSHOT, format).is_empty());
        assert_eq!(rows(&mut store, EVENTS, format).len(), 2);
        let before_failure = pointer(&mut store);
        assert_eq!(
            before_failure.cursor_states[EVENTS].value,
            after_second.cursor_states[EVENTS].value
        );

        let mut failed = Http::new(Phase::FailSnapshot);
        let result = run(&loaded, &mut store, "failure", &mut failed);
        assert_eq!(commit::run_outcome_state(&result).0, "failed");
        assert_eq!(
            (
                failed.parent_calls,
                failed.event_calls,
                failed.snapshot_calls,
                failed.catalog_calls
            ),
            (1, 1, 1, 0)
        );
        let after_failure = pointer(&mut store);
        assert_eq!(before_failure.streams, after_failure.streams);
        assert_eq!(before_failure.cursor_states, after_failure.cursor_states);
        assert_eq!(rows(&mut store, EVENTS, format).len(), 2);
        assert!(rows(&mut store, SNAPSHOT, format).is_empty());

        project.connection["streams"][0]["write_mode"] = json!("append");
        let changed = project.load();
        let mut refused = Http::new(Phase::Refused);
        let result = run(&changed, &mut store, "mode-change", &mut refused);
        assert_eq!(commit::run_outcome_state(&result).0, "failed");
        assert_eq!(
            (
                refused.parent_calls,
                refused.event_calls,
                refused.snapshot_calls,
                refused.catalog_calls
            ),
            (0, 0, 0, 0)
        );
        let after_mode_change = pointer(&mut store);
        assert_eq!(after_failure.streams, after_mode_change.streams);
        assert_eq!(after_failure.cursor_states, after_mode_change.cursor_states);
    }
}
