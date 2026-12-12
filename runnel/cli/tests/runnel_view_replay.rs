//! A `runnel-view` replay through the real object writer. The origin connection publishes its view
//! with the object writer; the derived connection reads that view. An operator reset makes the derived
//! cursor forget the origin objects, so the next run reads the whole view again. The deduplicated
//! derived table must keep one row per `_runnel_raw_id`. Origin and derived share one in-memory
//! control store, and every HTTP and object operation is in memory.
#![cfg(all(feature = "view", any(feature = "gcs", feature = "localfs")))]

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
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::{Arc, Mutex, Once},
    time::Duration,
};

const DESTINATION_TYPE: &str = "replay-test";
const ORIGIN: &str = "herbarium-memos";
const DERIVED: &str = "derived-surveys";
const STREAM: &str = "surveys";
/// The origin's stream key, as the commit pointer names it: a JSON tuple of namespace and name.
const STREAM_KEY: &str = r#"[null,"surveys"]"#;
const TIMEOUT: Duration = Duration::from_secs(5);
const MAX_BYTES: usize = 2 * 1024 * 1024;

#[derive(Default)]
struct Objects {
    objects: BTreeMap<String, VersionedObject>,
    generation: u64,
}

/// One in-memory store, shared by the origin's and the derived's control and object operations.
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

/// The origin's HTTP source: one endpoint that answers with the rows the test sets for the run.
struct Http {
    rows: Vec<Value>,
}

impl HttpPort for Http {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let path = request.url.split('?').next().unwrap();
        assert_eq!(path, "https://fixture.invalid/api/surveys");
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({"records": self.rows})).unwrap(),
        })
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

/// The origin's schema, shared by its source stream and both destinations.
fn row_schema() -> Value {
    json!({
        "type": "object",
        "properties": {"id": {"type": "integer"}, "value": {"type": "string"}},
        "required": ["id"]
    })
}

fn origin_source() -> Value {
    json!({
        "type": "DeclarativeSource", "version": "7.32.0",
        "check": {"type": "CheckStream", "stream_names": [STREAM]},
        "streams": [{
            "type": "DeclarativeStream", "name": STREAM,
            "retriever": {"type": "SimpleRetriever", "requester": {
                "type": "HttpRequester", "url_base": "https://fixture.invalid/api/", "path": STREAM
            }, "record_selector": {"type": "RecordSelector", "extractor": {
                "type": "DpathExtractor", "field_path": ["records"]
            }}},
            "schema_loader": {"type": "InlineSchemaLoader", "schema": row_schema()}
        }]
    })
}

fn origin_connection() -> Value {
    json!({"id": ORIGIN, "streams": [{"name": STREAM, "sync_mode": "full_refresh"}]})
}

/// The origin writes its view as parquet objects with the runnel columns, so the derived reads them.
fn origin_destination() -> Value {
    json!({
        "type": DESTINATION_TYPE, "bucket": "memory", "prefix": "origin", "format": "parquet",
        "write_mode": "append", "schema": row_schema()
    })
}

/// The view document of the derived source: the origin's committed view.
fn derived_source(bucket: &str) -> Value {
    json!({
        "api_version": "runnel/v1", "kind": "runnel-view",
        "origin": {"connection_id": ORIGIN, "bucket": bucket, "format": "parquet"},
        "streams": [{"name": STREAM}]
    })
}

fn derived_connection() -> Value {
    json!({"id": DERIVED, "streams": [{"name": STREAM, "sync_mode": "incremental"}]})
}

/// The derived table: deduplicated on `_runnel_raw_id`, which the family declares as the key.
fn derived_destination() -> Value {
    json!({
        "type": DESTINATION_TYPE, "bucket": "memory", "prefix": "derived", "format": "parquet",
        "write_mode": "append_deduped", "schema": row_schema()
    })
}

/// Write the documents of one project into a fresh directory, as the loader reads them.
fn write_project(name: &str, documents: &[(&str, Value)]) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "runnel-view-replay-{name}-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    for (file, value) in documents {
        std::fs::write(dir.join(file), serde_json::to_vec(value).unwrap()).unwrap();
    }
    dir
}

fn run(
    loaded: &runnel_core::ValidatedConfiguration,
    control: &mut Memory,
    run_id: &str,
    http: &mut Http,
) -> Result<(commit::RunManifest, bool), commit::RunFailure> {
    let output = control.clone();
    let connection = loaded.connection_id.clone();
    commit::run_object_with_ports(
        loaded,
        run_id,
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
                connection.clone(),
                run_id.into(),
                "attempt".into(),
                BatchLimits {
                    records: 8,
                    bytes: MAX_BYTES,
                    upload_timeout: TIMEOUT,
                },
                &selected,
            )
        },
        control,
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
    let (manifest, reused) = result.expect("the run must start");
    assert!(!reused);
    assert_eq!(manifest.status, TerminalStatus::Succeeded, "{manifest:?}");
}

/// Every row of the stream's committed view, decoded from its parquet objects.
fn rows(store: &mut Memory, connection: &str) -> Vec<Value> {
    let view = commit::resolve_stream_view(store, connection, STREAM_KEY, TIMEOUT)
        .unwrap()
        .expect("the stream has a view");
    view.objects
        .iter()
        .flat_map(|object| {
            let bytes = store.read_output(object, MAX_BYTES, TIMEOUT).unwrap();
            runnel_formats::decode_parquet_records(&bytes, MAX_BYTES, 64).unwrap()
        })
        .collect()
}

fn raw_ids(rows: &[Value], column: &str) -> Vec<String> {
    rows.iter()
        .map(|row| row[column].as_str().unwrap().to_owned())
        .collect()
}

static REGISTER: Once = Once::new();

/// The origin stores of the tests, by the bucket a view source names. The family is registered once
/// per process, so each test publishes its own store under its own bucket.
static STORES: Mutex<BTreeMap<String, Memory>> = Mutex::new(BTreeMap::new());

fn register_family(bucket: &str, store: &Memory) {
    STORES
        .lock()
        .unwrap()
        .insert(bucket.to_owned(), store.clone());
    REGISTER.call_once(|| {
        destinations::register(DestinationRegistration {
            destination_type: DESTINATION_TYPE,
            contract: Arc::new(ObjectDestinationContract::new(DESTINATION_TYPE)),
            flags: Default::default(),
            terminal_records: None,
        })
        .unwrap();
        runnel_view::register(Arc::new(
            |origin: &runnel_view::OriginLocation| -> Result<Box<dyn CommitControlPort>, ExecutionError> {
                let store = STORES.lock().unwrap().get(origin.name()).cloned();
                store
                    .map(|store| Box::new(store) as Box<dyn CommitControlPort>)
                    .ok_or(ExecutionError::Configuration)
            },
        ))
        .unwrap();
    });
}

#[test]
fn a_replayed_origin_view_adds_no_duplicate_rows() {
    let (bucket, key) = ("memory", "_runnel_raw_id");
    let mut store = Memory::default();
    register_family(bucket, &store);

    // The origin publishes two commits: its first view object, then a second.
    let origin_dir = write_project(
        "origin",
        &[
            ("source.json", origin_source()),
            ("connection.json", origin_connection()),
            ("destination.json", origin_destination()),
        ],
    );
    let origin = fixture_connection::load(
        &origin_dir.join("source.json"),
        &origin_dir.join("connection.json"),
        &origin_dir.join("destination.json"),
    )
    .unwrap_or_else(|error| panic!("origin admission failed: {error:?}"));
    let mut http = Http {
        rows: vec![
            json!({"id": 1, "value": "a"}),
            json!({"id": 2, "value": "b"}),
        ],
    };
    succeeded(run(&origin, &mut store, "origin-1", &mut http));
    http.rows = vec![json!({"id": 3, "value": "c"})];
    succeeded(run(&origin, &mut store, "origin-2", &mut http));
    let origin_ids = raw_ids(&rows(&mut store, ORIGIN), key);
    assert_eq!(origin_ids.len(), 3);

    // The derived reads the whole origin view once, then only what is new.
    let derived_dir = write_project(
        "derived",
        &[
            ("origin.json", derived_source(bucket)),
            ("connection.json", derived_connection()),
            ("destination.json", derived_destination()),
        ],
    );
    let derived = fixture_connection::load(
        &derived_dir.join("origin.json"),
        &derived_dir.join("connection.json"),
        &derived_dir.join("destination.json"),
    )
    .unwrap_or_else(|error| panic!("derived admission failed: {error:?}"));
    succeeded(run(&derived, &mut store, "derived-1", &mut http));
    let first: BTreeSet<String> = raw_ids(&rows(&mut store, DERIVED), key)
        .into_iter()
        .collect();
    assert_eq!(first, origin_ids.iter().cloned().collect::<BTreeSet<_>>());

    // An operator reset forgets the derived cursor. The next run reads the whole origin view again,
    // so every origin row arrives a second time, and the table must hold each row once.
    commit::reset_stream_state(
        &mut store,
        DERIVED,
        STREAM_KEY,
        "reset-1",
        FixedTime.now(),
        TIMEOUT,
    )
    .expect("the operator reset commits");
    succeeded(run(&derived, &mut store, "derived-2", &mut http));
    let replayed = rows(&mut store, DERIVED);
    let distinct: BTreeSet<String> = raw_ids(&replayed, key).into_iter().collect();
    assert_eq!(replayed.len(), 3, "one row per origin record: {replayed:?}");
    assert_eq!(distinct.len(), 3);
    assert_eq!(distinct, origin_ids.into_iter().collect::<BTreeSet<_>>());

    let _ = std::fs::remove_dir_all(origin_dir);
    let _ = std::fs::remove_dir_all(derived_dir);
}
