//! A view read keeps the run's lease alive. The origin's objects are read on a clock that each read
//! advances by 40 s, so the derived read takes 120 s, longer than the 90 s lease. The read renews the
//! lease before each object, when renewal is due, so the derived's commit still finds its lease. Without
//! the renewal the commit finds the lease expired and fails with `lease_lost`. The origin and the derived
//! share one in-memory control store, and every HTTP and object operation is in memory.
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
        Clock, ExecutionError, ExecutionFailure, FailureKind, FailureStep, HttpPort, HttpRequest,
        HttpResponse, Limits, NeverCancelled, ObjectPort, SecretPort, SecretValue,
    },
};
use runnel_formats::{BatchLimits, ConfiguredRecordSink};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    cell::RefCell,
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex, Once},
    time::Duration,
};

const DESTINATION_TYPE: &str = "lease-test";
const ORIGIN: &str = "herbarium-memos";
const DERIVED: &str = "derived-surveys";
const STREAM: &str = "surveys";
/// The origin's stream key, as the commit pointer names it: a JSON tuple of namespace and name.
const STREAM_KEY: &str = r#"[null,"surveys"]"#;
const TIMEOUT: Duration = Duration::from_secs(5);
const MAX_BYTES: usize = 2 * 1024 * 1024;
/// Seconds one origin object takes to read. Three objects take 120 s, longer than the 90 s lease.
const SECONDS_PER_ORIGIN_READ: i64 = 40;
/// The production object-run policy: a 90 s lease, renewed once a third of it has passed.
const LEASE_SECONDS: u64 = 90;

#[derive(Default)]
struct Objects {
    objects: BTreeMap<String, VersionedObject>,
    generation: u64,
    /// The clock that origin object reads advance, when the test has set one.
    read_clock: Option<Arc<Mutex<i64>>>,
    /// Whether object writes fail, as a store refusing them would.
    fail_puts: bool,
}

/// One in-memory store, shared by the origin's and the derived's control and object operations.
#[derive(Clone, Default)]
struct Memory(Arc<Mutex<Objects>>);

impl Memory {
    /// Make every read of an origin object advance `clock` by the origin read time.
    fn time_origin_reads(&self, clock: &SharedClock) {
        self.0.lock().unwrap().read_clock = Some(clock.0.clone());
    }

    fn stop_timing_reads(&self) {
        self.0.lock().unwrap().read_clock = None;
    }

    /// Make every object write fail until the test turns it off.
    fn fail_puts(&self, on: bool) {
        self.0.lock().unwrap().fail_puts = on;
    }
}

thread_local! {
    /// The store the view family reads the origin through, for the test running on this thread.
    static VIEW_STORE: RefCell<Option<Memory>> = const { RefCell::new(None) };
}

/// Point the view family at `store` for the test running on this thread.
fn use_view_store(store: &Memory) {
    VIEW_STORE.with(|slot| *slot.borrow_mut() = Some(store.clone()));
}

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
        if object.path.starts_with("origin/")
            && let Some(clock) = &state.read_clock
        {
            *clock.lock().unwrap() += SECONDS_PER_ORIGIN_READ;
        }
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
        if self.0.lock().unwrap().fail_puts {
            return Err(ExecutionError::Sink);
        }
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

struct NoSecrets;

impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        panic!("the fixture has no secrets")
    }
}

/// A clock the test moves: each origin object read advances it.
#[derive(Clone, Default)]
struct SharedClock(Arc<Mutex<i64>>);

impl SharedClock {
    fn seconds(&self) -> i64 {
        *self.0.lock().unwrap()
    }
}

impl Clock for SharedClock {
    fn now(&self) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-01-10T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
            + chrono::Duration::seconds(self.seconds())
    }
    fn elapsed(&self) -> Duration {
        // The run's own work budget is not under test: the clock moves only for lease time.
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {
        panic!("the fixture must not retry")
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

/// The origin writes its view as parquet objects under `origin/`, so the test can time their reads.
fn origin_destination() -> Value {
    json!({
        "type": DESTINATION_TYPE, "bucket": "memory", "prefix": "origin", "format": "parquet",
        "write_mode": "append", "schema": row_schema()
    })
}

/// The view document of the derived source: the origin's committed view.
fn derived_source() -> Value {
    json!({
        "api_version": "runnel/v1", "kind": "runnel-view",
        "origin": {"connection_id": ORIGIN, "bucket": "memory", "format": "parquet"},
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
    let dir =
        std::env::temp_dir().join(format!("runnel-view-lease-{name}-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    for (file, value) in documents {
        std::fs::write(dir.join(file), serde_json::to_vec(value).unwrap()).unwrap();
    }
    dir
}

/// The production object-run policy: 90 s lease, renewal at a third of it.
fn lease_policy() -> LeasePolicy {
    LeasePolicy::new(
        Duration::from_secs(LEASE_SECONDS),
        Duration::from_secs(10),
        Duration::from_secs(2),
        Duration::from_secs(600),
        Duration::from_secs(10),
    )
    .unwrap()
}

/// One run of `loaded` against `control`, with its clock and policy.
fn run<C: Clock>(
    loaded: &runnel_core::ValidatedConfiguration,
    control: &mut Memory,
    run_id: &str,
    http: &mut Http,
    clock: &mut C,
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
        clock,
        &NeverCancelled,
        lease_policy(),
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

fn sorted_ids(rows: &[Value]) -> Vec<String> {
    let mut ids: Vec<String> = rows
        .iter()
        .map(|row| row["_runnel_raw_id"].as_str().unwrap().to_owned())
        .collect();
    ids.sort();
    ids
}

static REGISTER: Once = Once::new();

/// Register the destination type and the view family once per process. The view family reads
/// through the store of the test running on the calling thread.
fn register_once() {
    REGISTER.call_once(|| {
        destinations::register(DestinationRegistration {
            destination_type: DESTINATION_TYPE,
            contract: Arc::new(ObjectDestinationContract::new(DESTINATION_TYPE)),
            flags: Default::default(),
            terminal_records: None,
        })
        .unwrap();
        runnel_view::register(Arc::new(
            |_: &runnel_view::OriginLocation| -> Result<Box<dyn CommitControlPort>, ExecutionError> {
                VIEW_STORE
                    .with(|slot| slot.borrow().clone())
                    .map(|store| Box::new(store) as Box<dyn CommitControlPort>)
                    .ok_or(ExecutionError::Configuration)
            },
        ))
        .unwrap();
    });
}

#[test]
fn a_failed_dedup_finish_names_its_step_and_kind() {
    let mut store = Memory::default();
    register_once();
    use_view_store(&store);
    let mut clock = SharedClock::default();
    let origin_dir = write_project(
        "origin-finish",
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
        rows: vec![json!({"id": 1, "value": "a"})],
    };
    succeeded(run(&origin, &mut store, "origin-1", &mut http, &mut clock));
    let derived_dir = write_project(
        "derived-finish",
        &[
            ("origin.json", derived_source()),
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
    // The store refuses the derived's output, which the dedup finish writes after the read.
    store.fail_puts(true);
    let (manifest, reused) =
        run(&derived, &mut store, "derived-1", &mut http, &mut clock).expect("the run must start");
    store.fail_puts(false);
    assert!(!reused);
    assert_eq!(manifest.status, TerminalStatus::Failed, "{manifest:?}");
    assert_eq!(
        manifest.safe_error_code.as_deref(),
        Some("execution_failed")
    );
    assert_eq!(
        manifest.execution_failure,
        Some(ExecutionFailure {
            step: FailureStep::DedupFinish,
            kind: FailureKind::Sink,
        })
    );
}

#[test]
fn a_view_read_longer_than_its_lease_keeps_the_lease_alive() {
    let mut store = Memory::default();
    register_once();
    use_view_store(&store);
    let mut clock = SharedClock::default();

    // The origin publishes three commits of one or two rows each.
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
    succeeded(run(&origin, &mut store, "origin-1", &mut http, &mut clock));
    http.rows = vec![json!({"id": 3, "value": "c"})];
    succeeded(run(&origin, &mut store, "origin-2", &mut http, &mut clock));
    http.rows = vec![
        json!({"id": 4, "value": "d"}),
        json!({"id": 5, "value": "e"}),
    ];
    succeeded(run(&origin, &mut store, "origin-3", &mut http, &mut clock));
    let origin_rows = rows(&mut store, ORIGIN);
    assert_eq!(origin_rows.len(), 5);

    // The derived reads the three origin objects. Each read takes 40 s on the clock, so the read
    // alone runs past the 90 s lease the run claimed at its start.
    let before_read = clock.seconds();
    store.time_origin_reads(&clock);
    let derived_dir = write_project(
        "derived",
        &[
            ("origin.json", derived_source()),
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
    let result = run(&derived, &mut store, "derived-1", &mut http, &mut clock);
    store.stop_timing_reads();
    assert!(
        clock.seconds() - before_read >= 3 * SECONDS_PER_ORIGIN_READ,
        "the three origin reads must take the clock past the lease"
    );
    succeeded(result);

    let derived_rows = rows(&mut store, DERIVED);
    assert_eq!(sorted_ids(&derived_rows), sorted_ids(&origin_rows));
}
