#[path = "../../../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

#[cfg(all(feature = "iceberg", feature = "airbyte-import"))]
use super::AfterRunBudget;
use super::{Publications, publications};
use runnel_core::commit::{IdleRun, RunManifest};

fn manifest(idle: Option<IdleRun>) -> RunManifest {
    let mut manifest: RunManifest = serde_json::from_value(serde_json::json!({
        "schema_version": 1, "connection_id": "c", "run_id": "r", "attempt_id": "a",
        "status": "succeeded", "created_at": "2026-01-01T00:00:00Z",
        "finished_at": "2026-01-01T00:00:00Z", "configuration": {
            "schema_version": 1, "source_sha256": "", "source_semantic_sha256": "",
            "connection_sha256": "", "connection_semantic_sha256": "", "destination_sha256": "",
            "destination_semantic_sha256": "", "destination_bucket": "b",
            "selected_streams": 1, "selected_stream_names": ["s"]},
        "counts": {"records": 0, "output_objects": 0}, "outputs": [],
        "cursor_boundaries": {}, "safe_error_code": null
    }))
    .unwrap();
    manifest.idle = idle;
    manifest
}

fn idle() -> Option<IdleRun> {
    Some(IdleRun {
        newest_committed_run: Some("committed".into()),
        ..IdleRun::default()
    })
}

#[test]
fn a_committed_run_publishes_without_asking_what_is_pending() {
    let asked = std::cell::Cell::new(false);
    let ask = |_: Option<&str>| {
        asked.set(true);
        false
    };
    assert_eq!(
        publications(&manifest(None), ask, ask),
        Publications {
            iceberg: true,
            events: true
        }
    );
    assert!(!asked.get());
}

#[test]
fn a_pure_idle_run_publishes_nothing() {
    let nothing = |_: Option<&str>| false;
    assert_eq!(
        publications(&manifest(idle()), nothing, nothing),
        Publications {
            iceberg: false,
            events: false
        }
    );
}

#[test]
fn an_idle_run_publishes_only_what_is_pending_for_the_newest_committed_run() {
    let iceberg = |newest: Option<&str>| newest == Some("committed");
    let none = |_: Option<&str>| false;
    assert_eq!(
        publications(&manifest(idle()), iceberg, none),
        Publications {
            iceberg: true,
            events: false
        }
    );
    assert_eq!(
        publications(&manifest(idle()), none, iceberg),
        Publications {
            iceberg: false,
            events: true
        }
    );
}

#[cfg(all(feature = "events", feature = "iceberg", feature = "airbyte-import"))]
#[test]
fn an_idle_run_caps_events_at_the_verified_snapshot_run_when_a_commit_interleaves() {
    use runnel_core::commit::{
        CasResult, CommitControlPort, CommitError, ObjectRef, VersionedObject,
    };
    use runnel_core::destinations::{
        DestinationFlags, DestinationRegistration, ObjectDestinationContract,
    };
    use runnel_core::events::{EventMessage, EventPublisher, PublishFailure, PublishLimits};
    use runnel_core::execution::{
        Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, NeverCancelled,
        ObjectPort, SecretPort, SecretValue,
    };
    use runnel_iceberg::TableObjectRead;
    use runnel_iceberg::rest::{BearerToken, CatalogHttpPort, CatalogHttpResponse, CatalogMethod};
    use serde_json::{Value, json};
    use std::collections::{BTreeMap, HashMap, VecDeque};
    use std::sync::{Arc, Mutex, Once};
    use std::time::Duration;

    static REGISTER: Once = Once::new();
    REGISTER.call_once(|| {
        let _ = runnel_core::destinations::register(DestinationRegistration {
            destination_type: "memory-objects",
            contract: Arc::new(ObjectDestinationContract::new("memory-objects")),
            flags: DestinationFlags {
                retries_expired_runs: true,
                ..DestinationFlags::default()
            },
            terminal_records: None,
        });
        let _ = runnel_iceberg::register();
    });

    #[derive(Default)]
    struct StoreState {
        objects: HashMap<String, VersionedObject>,
        next_generation: u64,
    }

    /// A hook armed on one path: the path it watches and the action it runs on the next read.
    type ReadHook = Option<(String, Box<dyn FnOnce() + Send>)>;

    #[derive(Clone, Default)]
    struct FakeStore {
        state: Arc<Mutex<StoreState>>,
        on_read: Arc<Mutex<ReadHook>>,
    }

    impl CommitControlPort for FakeStore {
        fn read(
            &mut self,
            path: &str,
            _: Duration,
        ) -> Result<Option<VersionedObject>, CommitError> {
            let hook = {
                let mut guard = self.on_read.lock().unwrap();
                if guard.as_ref().is_some_and(|(watch, _)| watch == path) {
                    guard.take().map(|(_, f)| f)
                } else {
                    None
                }
            };
            if let Some(fire) = hook {
                fire();
            }
            Ok(self.state.lock().unwrap().objects.get(path).cloned())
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
            let mut state = self.state.lock().unwrap();
            if state.objects.get(path).map(|o| o.generation) != expected {
                return Ok(CasResult::Conflict);
            }
            state.next_generation += 1;
            let generation = state.next_generation;
            state
                .objects
                .insert(path.to_owned(), VersionedObject { bytes, generation });
            Ok(CasResult::Written { generation })
        }

        fn verify_output(
            &mut self,
            object: &ObjectRef,
            timeout: Duration,
        ) -> Result<(), CommitError> {
            self.read_output(object, 2 * 1024 * 1024, timeout)
                .map(|_| ())
        }

        fn read_output(
            &mut self,
            object: &ObjectRef,
            max_bytes: usize,
            _: Duration,
        ) -> Result<Vec<u8>, CommitError> {
            let state = self.state.lock().unwrap();
            let stored = state
                .objects
                .get(&object.path)
                .ok_or(CommitError::InvalidPreparedOutput)?;
            if stored.generation != object.generation
                || stored.bytes.len() > max_bytes
                || stored.bytes.len() as u64 != object.bytes
                || runnel_core::digest::sha256_hex(&stored.bytes) != object.sha256
            {
                return Err(CommitError::InvalidPreparedOutput);
            }
            Ok(stored.bytes.clone())
        }
    }

    impl ObjectPort for FakeStore {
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

    impl TableObjectRead for FakeStore {
        fn read_table_object(
            &mut self,
            path: &str,
            max_bytes: usize,
            _: Duration,
        ) -> Result<Vec<u8>, ExecutionError> {
            let state = self.state.lock().unwrap();
            let stored = state.objects.get(path).ok_or(ExecutionError::Sink)?;
            if stored.bytes.len() > max_bytes {
                return Err(ExecutionError::Budget);
            }
            Ok(stored.bytes.clone())
        }
    }

    struct FakeHttp(VecDeque<(u16, Value)>);
    impl HttpPort for FakeHttp {
        fn send(
            &mut self,
            _: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            let (status, body) = self.0.pop_front().expect("scripted HTTP reply");
            Ok(HttpResponse {
                status,
                headers: BTreeMap::new(),
                body: serde_json::to_vec(&body).unwrap(),
            })
        }
    }

    struct NoSecrets;
    impl SecretPort for NoSecrets {
        fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
            Err(ExecutionError::Secret)
        }
    }

    struct FixedClock(chrono::DateTime<chrono::Utc>);
    impl Clock for FixedClock {
        fn now(&self) -> chrono::DateTime<chrono::Utc> {
            self.0
        }
        fn elapsed(&self) -> Duration {
            Duration::ZERO
        }
        fn sleep(&mut self, _: Duration) {}
    }

    #[derive(Clone, Default)]
    struct FakeCatalog {
        table: Arc<Mutex<Option<Value>>>,
        fail_commit: bool,
    }
    impl CatalogHttpPort for FakeCatalog {
        fn send(
            &mut self,
            method: CatalogMethod,
            url: &str,
            _: Option<&BearerToken>,
            body: Option<Vec<u8>>,
            _: &str,
            _: Duration,
        ) -> Result<CatalogHttpResponse, runnel_iceberg::CatalogError> {
            const META: &str = "gs://fixture-bucket/warehouse/items/metadata/00000.metadata.json";
            let reply = |status: u16, val: Value| CatalogHttpResponse {
                status,
                body: serde_json::to_vec(&val).unwrap(),
            };
            if method == CatalogMethod::Get && url.contains("/v1/config") {
                return Ok(reply(200, json!({"overrides": {"prefix": "p"}})));
            }
            let body_val: Option<Value> =
                body.as_ref().and_then(|b| serde_json::from_slice(b).ok());
            let mut table = self.table.lock().unwrap();
            Ok(match method {
                CatalogMethod::Get if url.ends_with("/namespaces/derived/tables/items") => {
                    match table.as_ref() {
                        Some(m) => reply(200, json!({"metadata-location": META, "metadata": m})),
                        None => reply(404, json!({})),
                    }
                }
                CatalogMethod::Post if url.ends_with("/namespaces") => reply(200, json!({})),
                CatalogMethod::Post if url.ends_with("/namespaces/derived/tables") => {
                    let mut schema = body_val
                        .as_ref()
                        .and_then(|b| b.get("schema"))
                        .cloned()
                        .unwrap_or_else(|| json!({"fields": []}));
                    if let Some(fields) = schema.get_mut("fields").and_then(Value::as_array_mut) {
                        for (idx, field) in fields.iter_mut().enumerate() {
                            field["id"] = json!(idx + 1);
                        }
                    }
                    schema["schema-id"] = json!(0);
                    let last_col = schema["fields"].as_array().map_or(0, Vec::len);
                    let meta = json!({
                        "format-version": 2,
                        "table-uuid": "7a0c5bd8",
                        "location": "gs://fixture-bucket/warehouse/items",
                        "last-sequence-number": 0,
                        "last-column-id": last_col,
                        "refs": {},
                        "current-schema-id": 0,
                        "schemas": [schema],
                    });
                    *table = Some(meta.clone());
                    reply(200, json!({"metadata-location": META, "metadata": meta}))
                }
                CatalogMethod::Post if url.ends_with("/namespaces/derived/tables/items") => {
                    if self.fail_commit {
                        return Ok(reply(500, json!({})));
                    }
                    if let (Some(meta), Some(updates)) = (
                        table.as_mut(),
                        body_val.as_ref().and_then(|b| b["updates"].as_array()),
                    ) {
                        for update in updates {
                            match update["action"].as_str() {
                                Some("add-snapshot") => {
                                    if !meta["snapshots"].is_array() {
                                        meta["snapshots"] = json!([]);
                                    }
                                    meta["snapshots"]
                                        .as_array_mut()
                                        .unwrap()
                                        .push(update["snapshot"].clone());
                                }
                                Some("set-snapshot-ref") => {
                                    let name =
                                        update["ref-name"].as_str().unwrap_or("main").to_owned();
                                    meta["refs"][name] = json!({
                                        "snapshot-id": update["snapshot-id"],
                                        "type": update["type"],
                                    });
                                }
                                _ => {}
                            }
                        }
                    }
                    reply(200, json!({"metadata-location": META}))
                }
                _ => reply(404, json!({})),
            })
        }
    }

    #[derive(Default)]
    struct FakePublisher {
        fail: bool,
        keys: Vec<String>,
    }
    impl EventPublisher for FakePublisher {
        fn limits(&self) -> PublishLimits {
            PublishLimits {
                max_messages: 1000,
                max_bytes: 10 * 1024 * 1024,
                request_overhead: 16,
            }
        }
        fn encoded_bytes(&self, message: &EventMessage) -> usize {
            message.payload.len() + 32
        }
        fn publish(&mut self, _: &str, messages: &[EventMessage]) -> Result<(), PublishFailure> {
            if self.fail {
                return Err(PublishFailure::Unavailable);
            }
            for message in messages {
                let payload: Value = serde_json::from_slice(&message.payload).unwrap();
                self.keys.push(payload["key"].as_str().unwrap().to_owned());
            }
            Ok(())
        }
    }

    let dir = std::env::temp_dir().join(format!("runnel-runtime-idle-cap-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let source = json!({
        "type": "DeclarativeSource",
        "version": "7.32.0",
        "check": {"type": "CheckStream", "stream_names": ["items"]},
        "streams": [{
            "type": "DeclarativeStream",
            "name": "items",
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {
                    "type": "HttpRequester",
                    "url_base": "https://api.example.com/",
                    "path": "items"
                },
                "record_selector": {
                    "type": "RecordSelector",
                    "extractor": {"type": "DpathExtractor", "field_path": ["items"]}
                }
            },
            "incremental_sync": {
                "type": "DatetimeBasedCursor",
                "cursor_field": "date",
                "datetime_format": "%Y-%m-%d",
                "start_datetime": "2026-01-01",
                "start_time_option": {
                    "type": "RequestOption",
                    "inject_into": "request_parameter",
                    "field_name": "start"
                }
            },
            "schema_loader": {
                "type": "InlineSchemaLoader",
                "schema": {
                    "type": "object",
                    "required": ["id"],
                    "properties": {"id": {"type": "integer"}, "date": {"type": "string"}}
                }
            }
        }]
    });
    let connection = json!({
        "id": "idle-cap",
        "streams": [{"name": "items", "sync_mode": "incremental"}]
    });
    let destination = json!({
        "type": "memory-objects",
        "bucket": "fixture-bucket",
        "format": "parquet",
        "write_mode": "append",
        "schema": {
            "type": "object",
            "required": ["id"],
            "properties": {"id": {"type": "integer"}, "date": {"type": "string"}}
        },
        "table": "iceberg",
        "iceberg": {
            "catalog": {"type": "rest", "uri": "https://catalog.example.com/api/catalog"},
            "namespace": "derived",
            "table": "items"
        }
    });
    for (name, val) in [
        ("source.json", source),
        ("connection.json", connection),
        ("destination.json", destination),
    ] {
        std::fs::write(dir.join(name), serde_json::to_vec(&val).unwrap()).unwrap();
    }
    let mut loaded = fixture_connection::load(
        &dir.join("source.json"),
        &dir.join("connection.json"),
        &dir.join("destination.json"),
    )
    .unwrap();
    let mut dest_doc: Value = serde_json::from_slice(&loaded.destination_bytes).unwrap();
    dest_doc["events"] = json!({
        "topic": "projects/example-project/topics/items",
        "source": "urn:runnel:example-org:connections:example-connection",
        "key": "{{ record['id'] }}"
    });
    loaded.destination_bytes = serde_json::to_vec(&dest_doc).unwrap();
    let mut loaded = Arc::new(loaded);
    std::fs::remove_dir_all(&dir).unwrap();

    let mut store = FakeStore::default();
    let catalog = FakeCatalog::default();
    let policy = runnel_core::commit::object_run_lease_policy(60).unwrap();
    let mut clock = FixedClock("2026-09-27T00:00:00Z".parse().unwrap());
    let mut publisher = FakePublisher {
        fail: true,
        keys: Vec::new(),
    };

    // Run 1 commits `run-1` and publishes its Iceberg snapshot, while events fail and stay pending.
    let events_before_1 =
        super::events_prepare_run(&mut store, &loaded.connection_id, &loaded.destination_bytes)
            .unwrap();
    let cat_1 =
        super::prepare_iceberg_catalog_with(&loaded, &mut NoSecrets, catalog.clone()).unwrap();
    let (mut m1, _) = super::run_staging_parts_prepared(
        &loaded,
        "run-1",
        "a1",
        "w1",
        &Limits::default(),
        runnel_formats::BatchLimits::run_default(),
        store.clone(),
        &mut store,
        &mut FakeHttp(VecDeque::from([(
            200,
            json!({"items": [{"id": 1, "date": "2026-09-01"}]}),
        )])),
        &mut NoSecrets,
        &mut clock,
        &NeverCancelled,
        policy,
        &[],
        cat_1,
    )
    .unwrap();
    assert!(m1.idle.is_none());
    let mut obj1 = store.clone();
    super::publish_after_run_with(
        &mut store,
        &loaded,
        &mut m1,
        "run-1",
        events_before_1,
        &mut obj1,
        &mut publisher,
    );
    assert!(publisher.keys.is_empty(), "run-1 events remain pending");

    let normal_destination = loaded.destination_bytes.clone();
    dest_doc.as_object_mut().unwrap().remove("table");
    dest_doc.as_object_mut().unwrap().remove("iceberg");
    dest_doc["layout"] = json!("flat_parts");
    Arc::get_mut(&mut loaded).unwrap().destination_bytes = serde_json::to_vec(&dest_doc).unwrap();
    for pending in [true, false] {
        let mut result = m1.clone();
        let called = std::cell::Cell::new(false);
        super::publish_after_run_inner(
            &mut store,
            &loaded,
            &mut result,
            "run-1",
            None,
            |_, _, _, _| crate::flat_parts::AfterCommit {
                published: usize::from(!pending),
                pending_events: if pending {
                    vec![crate::flat_parts::pending_event(
                        "run-1",
                        None,
                        "storage_failed",
                    )]
                } else {
                    Vec::new()
                },
            },
            |_, _, _, _| crate::iceberg_publication::AfterCommit {
                durable: true,
                durable_through: None,
                listing_events: Vec::new(),
                pending_events: Vec::new(),
                pending_reason: None,
                published: 0,
            },
            |_, _, _, _, through| {
                assert_eq!(through, Some("run-1"), "events for newer commits must wait");
                called.set(true);
                1
            },
        );
        assert_eq!(called.get(), !pending, "events wait for raw publication");
        assert_eq!(!result.publication_warnings.is_empty(), pending);
    }
    Arc::get_mut(&mut loaded).unwrap().destination_bytes = normal_destination;

    // Process B starts an idle check: observes `run-1` on the pointer and Iceberg snapshot at `run-1`.
    publisher.fail = false;
    let events_before_b =
        super::events_prepare_run(&mut store, &loaded.connection_id, &loaded.destination_bytes)
            .unwrap();
    let cat_b =
        super::prepare_iceberg_catalog_with(&loaded, &mut NoSecrets, catalog.clone()).unwrap();
    super::iceberg_prepare_idle_run(&loaded, "run-idle", cat_b, AfterRunBudget::unbounded())
        .unwrap();
    let mut m_b = manifest(Some(IdleRun {
        newest_committed_run: Some("run-1".to_owned()),
        ..IdleRun::default()
    }));
    m_b.connection_id = loaded.connection_id.clone();
    m_b.run_id = "run-idle".to_owned();

    // Interleave Process A committing `run-2` (without Iceberg snapshot) right when B's events walk reads the pointer.
    let mut store_for_a = store.clone();
    let loaded_for_a = Arc::clone(&loaded);
    let policy_a = policy;
    let cat_a_client = FakeCatalog {
        table: Arc::clone(&catalog.table),
        fail_commit: true,
    };
    *store.on_read.lock().unwrap() = Some((
        format!("connections/{}/commit-pointer.json", loaded.connection_id),
        Box::new(move || {
            let mut clock_a = FixedClock("2026-09-27T00:01:00Z".parse().unwrap());
            let cat_a =
                super::prepare_iceberg_catalog_with(&loaded_for_a, &mut NoSecrets, cat_a_client)
                    .unwrap();
            let (m2, _) = super::run_staging_parts_prepared(
                &loaded_for_a,
                "run-2",
                "a2",
                "wa",
                &Limits::default(),
                runnel_formats::BatchLimits::run_default(),
                store_for_a.clone(),
                &mut store_for_a,
                &mut FakeHttp(VecDeque::from([(
                    200,
                    json!({"items": [{"id": 2, "date": "2026-09-02"}]}),
                )])),
                &mut NoSecrets,
                &mut clock_a,
                &NeverCancelled,
                policy_a,
                &[],
                cat_a,
            )
            .unwrap();
            assert!(m2.idle.is_none());
        }),
    ));

    let mut obj_b = store.clone();
    super::publish_after_run_with(
        &mut store,
        &loaded,
        &mut m_b,
        "run-idle",
        events_before_b,
        &mut obj_b,
        &mut publisher,
    );
    assert_eq!(
        publisher.keys,
        vec!["1".to_owned()],
        "interleaved run-2 has no Iceberg snapshot so its events must not be published"
    );
}

/// The catalog a BigLake destination opens for the retry of an idle output is the retry's own:
/// its calls end by the budget the retry has. It used to be built bare, so its calls took the
/// two minutes the run allowed whatever the retry had left. With nothing left, no call is made.
#[cfg(all(feature = "iceberg", feature = "airbyte-import"))]
#[test]
fn the_catalog_a_biglake_retry_opens_ends_by_the_budget_of_the_retry() {
    use runnel_core::destinations::{
        DestinationFlags, DestinationRegistration, ObjectDestinationContract,
    };
    use serde_json::json;
    use std::sync::{Arc, Once};
    use std::time::Duration;
    static REGISTER: Once = Once::new();
    REGISTER.call_once(|| {
        let _ = runnel_core::destinations::register(DestinationRegistration {
            destination_type: "memory-objects",
            contract: Arc::new(ObjectDestinationContract::new("memory-objects")),
            flags: DestinationFlags {
                retries_expired_runs: true,
                ..DestinationFlags::default()
            },
            terminal_records: None,
        });
        let _ = runnel_iceberg::register();
    });
    let dir = std::env::temp_dir().join(format!("runnel-runtime-biglake-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let source = json!({
        "type": "DeclarativeSource", "version": "7.32.0",
        "check": {"type": "CheckStream", "stream_names": ["items"]},
        "streams": [{
            "type": "DeclarativeStream", "name": "items",
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {"type": "HttpRequester", "url_base": "https://api.example.com/", "path": "items"},
                "record_selector": {"type": "RecordSelector", "extractor": {"type": "DpathExtractor", "field_path": ["items"]}}
            },
            "schema_loader": {"type": "InlineSchemaLoader", "schema": {
                "type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}}
            }}
        }]
    });
    let connection =
        json!({"id": "biglake-retry", "streams": [{"name": "items", "sync_mode": "full_refresh"}]});
    let destination = json!({
        "type": "memory-objects", "bucket": "fixture-bucket", "format": "parquet",
        "write_mode": "append",
        "schema": {"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}}},
        "table": "iceberg",
        "iceberg": {
            "catalog": {
                "type": "biglake",
                "uri": "https://biglake.googleapis.com/iceberg/v1/restcatalog",
                "warehouse": "bl://projects/example-project/catalogs/example-catalog"
            },
            "namespace": "derived", "table": "items"
        }
    });
    for (name, value) in [
        ("source.json", source),
        ("connection.json", connection),
        ("destination.json", destination),
    ] {
        std::fs::write(dir.join(name), serde_json::to_vec(&value).unwrap()).unwrap();
    }
    let loaded = fixture_connection::load(
        &dir.join("source.json"),
        &dir.join("connection.json"),
        &dir.join("destination.json"),
    )
    .unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    // The catalog the retry opens, counting the calls that reach it.
    #[derive(Default)]
    struct Reached(Arc<std::sync::Mutex<Vec<(&'static str, Duration)>>>);
    impl runnel_iceberg::IcebergCatalog for Reached {
        fn ensure_namespace(
            &mut self,
            _: &str,
            timeout: Duration,
        ) -> Result<(), runnel_iceberg::CatalogError> {
            self.0.lock().unwrap().push(("ensure_namespace", timeout));
            Err(runnel_iceberg::CatalogError::Transport)
        }
        fn load_table(
            &mut self,
            _: &str,
            _: &str,
            timeout: Duration,
        ) -> Result<Option<runnel_iceberg::LoadedTable>, runnel_iceberg::CatalogError> {
            self.0.lock().unwrap().push(("load_table", timeout));
            Err(runnel_iceberg::CatalogError::Transport)
        }
        fn create_table(
            &mut self,
            _: &str,
            _: &str,
            _: Option<&str>,
            _: &serde_json::Value,
            _: &serde_json::Value,
            timeout: Duration,
        ) -> Result<runnel_iceberg::LoadedTable, runnel_iceberg::CatalogError> {
            self.0.lock().unwrap().push(("create_table", timeout));
            Err(runnel_iceberg::CatalogError::Transport)
        }
        fn commit(
            &mut self,
            _: &str,
            _: &str,
            _: Vec<serde_json::Value>,
            _: Vec<serde_json::Value>,
            timeout: Duration,
        ) -> Result<runnel_iceberg::CommitOutcome, runnel_iceberg::CatalogError> {
            self.0.lock().unwrap().push(("commit", timeout));
            Err(runnel_iceberg::CatalogError::Transport)
        }
    }
    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
    let open = |_: &str, _: &str| -> Result<crate::iceberg_publication::Carried, String> {
        Ok(Box::new(Reached(Arc::clone(&calls))))
    };
    let attempt = |budget| {
        crate::iceberg_publication::pre_run_field_ids_opening(
            &loaded,
            "run-biglake",
            None,
            budget,
            &open,
        )
    };
    // With nothing left, the retry makes no catalog call at all.
    assert!(attempt(AfterRunBudget::within(Duration::ZERO)).is_err());
    assert!(
        calls.lock().unwrap().is_empty(),
        "{:?}",
        calls.lock().unwrap()
    );
    // With a little left, each call gets that little and no more of the two minutes.
    assert!(attempt(AfterRunBudget::within(Duration::from_secs(5))).is_err());
    let calls = calls.lock().unwrap();
    assert!(!calls.is_empty(), "the catalog was asked");
    assert!(
        calls
            .iter()
            .all(|(_, timeout)| *timeout <= Duration::from_secs(5)),
        "{calls:?}"
    );
}
