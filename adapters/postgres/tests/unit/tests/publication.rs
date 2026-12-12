//! Real PostgreSQL + real Avro/Parquet encoders, with disposable in-memory
//! durability ports. This exercises shared publication; it is not cloud proof.
use super::*;
use runnel_core::{
    commit::{self, CasResult, CommitControlPort, CommitError, ObjectRef, VersionedObject},
    destinations::{DestinationFlags, DestinationRegistration, ObjectDestinationContract},
    execution::{NeverCancelled, ObjectPort},
};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};
use support::*;

#[derive(Default)]
struct Durable {
    objects: BTreeMap<String, (u64, Vec<u8>)>,
    generation: u64,
    puts: usize,
    fail_put_on: Option<usize>,
}

#[derive(Clone, Default)]
struct Store(Arc<Mutex<Durable>>);

impl ObjectPort for Store {
    fn put(&mut self, path: &str, bytes: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        let mut state = self.0.lock().unwrap();
        state.puts += 1;
        if state.fail_put_on == Some(state.puts) {
            state.fail_put_on = None;
            return Err(ExecutionError::Sink);
        }
        if state.objects.contains_key(path) {
            return Err(ExecutionError::Sink);
        }
        state.generation += 1;
        let generation = state.generation;
        state.objects.insert(path.into(), (generation, bytes));
        Ok(generation)
    }
}

impl CommitControlPort for Store {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .objects
            .get(path)
            .map(|(generation, bytes)| VersionedObject {
                generation: *generation,
                bytes: bytes.clone(),
            }))
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, CommitError> {
        let mut state = self.0.lock().unwrap();
        if state.objects.contains_key(path) {
            return Err(CommitError::StoreFailure);
        }
        state.generation += 1;
        let generation = state.generation;
        state.objects.insert(path.into(), (generation, bytes));
        Ok(generation)
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        let mut state = self.0.lock().unwrap();
        if state.objects.get(path).map(|(generation, _)| *generation) != expected {
            return Ok(CasResult::Conflict);
        }
        state.generation += 1;
        let generation = state.generation;
        state.objects.insert(path.into(), (generation, bytes));
        Ok(CasResult::Written { generation })
    }
    fn verify_output(&mut self, object: &ObjectRef, _: Duration) -> Result<(), CommitError> {
        let state = self.0.lock().unwrap();
        let (generation, bytes) = state
            .objects
            .get(&object.path)
            .ok_or(CommitError::StoreFailure)?;
        if *generation != object.generation
            || bytes.len() as u64 != object.bytes
            || hex::encode(Sha256::digest(bytes)) != object.sha256
        {
            return Err(CommitError::ManifestIntegrity);
        }
        Ok(())
    }
}

impl Store {
    fn pointer(&self) -> commit::CommitPointer {
        let state = self.0.lock().unwrap();
        let (_, bytes) = state
            .objects
            .iter()
            .find(|(path, _)| path.ends_with("/commit-pointer.json"))
            .unwrap()
            .1;
        commit::decode_pointer(bytes).unwrap()
    }

    // Reopen all durable bytes after process-memory serialization. No candidate
    // ExecutionOutcome state is fed into the next invocation.
    fn reopen(&self) -> Self {
        let state = self.0.lock().unwrap();
        let bytes = serde_json::to_vec(&state.objects).unwrap();
        let objects = serde_json::from_slice(&bytes).unwrap();
        Self(Arc::new(Mutex::new(Durable {
            objects,
            generation: state.generation,
            puts: state.puts,
            fail_put_on: None,
        })))
    }

    fn visible(&mut self, connection_id: &str, stream: &str, format: &str) -> Vec<Value> {
        let view = commit::resolve_stream_view(self, connection_id, stream, Duration::from_secs(5))
            .unwrap()
            .unwrap();
        let mut records = Vec::new();
        for object in view.objects {
            let bytes = self
                .read(&object.path, Duration::from_secs(5))
                .unwrap()
                .unwrap()
                .bytes;
            let decoded = if format == "avro" {
                runnel_formats::decode_avro_records(&bytes, 8 * 1024 * 1024, 10_000)
            } else {
                runnel_formats::decode_parquet_records(&bytes, 8 * 1024 * 1024, 10_000)
            }
            .unwrap();
            records.extend(decoded.into_iter().map(|r| {
                crate::json::parse_record(r["_runnel_data_json"].as_str().unwrap()).unwrap()
            }));
        }
        records
    }
}

fn run(
    loaded: &runnel_core::ValidatedConfiguration,
    store: &mut Store,
    run_id: &str,
    limits: &Limits,
) -> (commit::RunManifest, bool) {
    let objects = store.clone();
    commit::run_object_with_ports(
        loaded,
        run_id,
        "attempt",
        "local-test",
        limits,
        |destination| {
            runnel_formats::ConfiguredRecordSink::new(
                objects,
                destination,
                loaded.connection_id.clone(),
                run_id.into(),
                "attempt".into(),
                runnel_formats::BatchLimits {
                    records: 2,
                    bytes: 2048,
                    upload_timeout: Duration::from_secs(5),
                },
            )
        },
        store,
        &mut NoHttp,
        &mut TestSecret,
        &mut SystemClock::default(),
        &NeverCancelled,
        commit::object_run_lease_policy(60).unwrap(),
    )
    .unwrap()
}

/// Host-only value/format evidence, separate from the ignored real-SQL test.
/// In particular, declared JSON columns must retain scalar roots as JSON
/// strings and objects using serde's private number key as actual objects.
#[test]
fn decoded_json_values_roundtrip_payload_and_declared_columns_in_real_formats() {
    use runnel_core::{execution::RecordSink, mapping::Mapper};
    use runnel_formats::{AvroRecordSink, BatchLimits, ConfiguredRecordSink, ParquetRecordSink};

    let documents = [
        "18446744073709551616001",
        "-9223372036854775809",
        "0.1234567890123456789012345678900",
        "1e10000",
        r#"{"$serde_json::private::Number":"123"}"#,
        r#"[null,true,{"snow":"\u96ea\ud83d\ude00","n":18446744073709551616001}]"#,
        r#""{\"looks\":\"like JSON\"}""#,
        "true",
        "null",
        "[]",
        "{}",
    ];
    let source: Vec<Value> = documents
        .iter()
        .enumerate()
        .map(|(index, doc)| {
            crate::json::parse_record(&format!(
                r#"{{"id":{},"doc":{doc},"extra":{{"scale":1.2300}}}}"#,
                index + 1
            ))
            .unwrap()
        })
        .collect();
    assert_eq!(source[0]["doc"].to_string(), documents[0]);
    assert_eq!(source[2]["doc"].to_string(), documents[2]);
    assert_eq!(source[3]["doc"].to_string(), "1e+10000");
    assert_eq!(source[4]["doc"]["$serde_json::private::Number"], "123");
    assert!(source[6]["doc"].is_string());

    for format in ["avro", "parquet"] {
        for declared in [false, true] {
            let schema = if declared {
                json!({"type":"object","required":["id","doc"],"properties":{
                    "id":{"type":"integer"},
                    "doc":{"anyOf":[{"type":"object"},{"type":"array"},{"type":"string"},{"type":"number"},{"type":"boolean"},{"type":"null"}]}
                }})
            } else {
                json!({"type":"object"})
            };
            let mapper = Mapper::compile(&schema, format).unwrap();
            let mapped: Vec<_> = source
                .iter()
                .enumerate()
                .map(|(ordinal, record)| mapper.map_record(0, ordinal, record).unwrap())
                .collect();
            let mut store = Store::default();
            let limits = BatchLimits {
                records: 2,
                bytes: 2048,
                upload_timeout: Duration::from_secs(5),
            };
            let mut sink = if format == "avro" {
                ConfiguredRecordSink::Avro(
                    AvroRecordSink::new(
                        store.clone(),
                        String::new(),
                        "host-json".into(),
                        "roundtrip".into(),
                        "attempt".into(),
                        mapper.format_schema(),
                        limits,
                    )
                    .unwrap(),
                )
            } else {
                ConfiguredRecordSink::Parquet(
                    ParquetRecordSink::new(
                        store.clone(),
                        String::new(),
                        "host-json".into(),
                        "roundtrip".into(),
                        "attempt".into(),
                        mapper.format_schema(),
                        limits,
                    )
                    .unwrap(),
                )
            };
            sink.page(0, &mapped).unwrap();
            let output = sink.finish().unwrap();
            assert!(
                output.objects.len() > 1,
                "round trip crosses actual object boundaries"
            );
            let mut recovered = Vec::new();
            for output in output.objects {
                let object = output.object_ref();
                store
                    .verify_output(&object, Duration::from_secs(5))
                    .unwrap();
                let bytes = store
                    .read(&object.path, Duration::from_secs(5))
                    .unwrap()
                    .unwrap()
                    .bytes;
                let rows = if format == "avro" {
                    runnel_formats::decode_avro_records(&bytes, 1024 * 1024, 100)
                } else {
                    runnel_formats::decode_parquet_records(&bytes, 1024 * 1024, 100)
                }
                .unwrap();
                recovered.extend(rows);
            }
            assert_eq!(
                recovered, mapped,
                "physical JSON strings and typed IDs remain exact"
            );
            for (record, original) in recovered.iter().zip(&source) {
                let mut roundtrip =
                    crate::json::parse_record(record["_runnel_data_json"].as_str().unwrap())
                        .unwrap();
                if declared {
                    roundtrip["id"] = record["id"].clone();
                    roundtrip["doc"] = if record["doc"].is_null() {
                        Value::Null
                    } else {
                        crate::json::parse_record(record["doc"].as_str().unwrap()).unwrap()
                    };
                }
                assert_eq!(&roundtrip, original);
                assert_eq!(roundtrip["extra"]["scale"].to_string(), "1.2300");
            }
        }
    }
}

#[test]
#[ignore = "requires disposable local PostgreSQL 17"]
fn local_postgres_json_committed_reads_and_retry() {
    register().unwrap();
    runnel_core::destinations::register(DestinationRegistration {
        destination_type: "postgres-json-fixture",
        contract: Arc::new(ObjectDestinationContract::new("postgres-json-fixture")),
        flags: DestinationFlags::default(),
        terminal_records: None,
    })
    .unwrap();
    let mut db = database();
    for format in ["avro", "parquet"] {
        let table = format!("runnel_json_publication_{format}");
        db.batch_execute(&format!("DROP TABLE IF EXISTS {table}; CREATE TABLE {table} (id bigint PRIMARY KEY, doc json, binary_doc jsonb); INSERT INTO {table} SELECT i, '{{\"huge\":18446744073709551616001,\"decimal\":1.23000000000000000001,\"nested\":[null,true,\"雪\"]}}'::json, '{{\"value\":1.2300}}'::jsonb FROM generate_series(1,3) i")).unwrap();
        let (mut snapshot, _) =
            read(&table, commit::SourceSyncMode::FullRefresh, BTreeMap::new()).unwrap();
        assert_eq!(snapshot.len(), 3);
        snapshot.sort_by_key(|r| r["id"].as_i64().unwrap());
        let directory =
            std::env::temp_dir().join(format!("runnel-a4-{}-{format}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        // The bundle the loader reads: the manifest by id, and one Connection document that holds
        // the source's config and secrets, the destination block and the output block.
        let settings = connection();
        let manifests = directory.join("manifests").join("items");
        let connections = directory
            .join("connections")
            .join(format!("postgres-json-{format}"));
        std::fs::create_dir_all(&manifests).unwrap();
        std::fs::create_dir_all(&connections).unwrap();
        let connection_document = json!({
            "api_version": "runnel/v1",
            "kind": "connection",
            "id": format!("postgres-json-{format}"),
            "source": {
                "manifest": "items",
                "config": settings["config"].clone(),
                "secrets": settings["secrets"].clone(),
            },
            "destination": {
                "manifest": "postgres-json-fixture",
                "config": {"bucket": "memory://postgres-json/data", "format": format},
            },
            "streams": settings["streams"].clone(),
            "output": {"write_mode": "append", "schema": {"type": "object"}},
        });
        std::fs::write(
            manifests.join("manifest.yaml"),
            serde_json::to_vec(&source(&table)).unwrap(),
        )
        .unwrap();
        std::fs::write(
            connections.join("connection.json"),
            serde_json::to_vec(&connection_document).unwrap(),
        )
        .unwrap();
        let loaded = runnel_core::load_connection(
            &connections.join("connection.json"),
            runnel_core::LoadScope::All,
            None,
        )
        .unwrap();
        let stream = loaded.plan.selected_stream_keys()[0].clone();
        let limits = Limits {
            response_bytes: 1024,
            ..Limits::default()
        };
        let mut store = Store::default();
        let (initial, _) = run(&loaded, &mut store, "baseline", &limits);
        assert_eq!(
            initial.status,
            commit::TerminalStatus::Succeeded,
            "safe error: {:?}",
            initial.safe_error_code
        );
        assert_eq!(store.pointer().cursor_states[&stream].value, json!(3));
        let mut visible = store.visible(&loaded.connection_id, &stream, format);
        visible.sort_by_key(|r| r["id"].as_i64().unwrap());
        assert_eq!(visible, snapshot);
        for (run_id, start, end) in [("increment-one", 4, 5), ("increment-two", 6, 7)] {
            db.batch_execute(&format!("INSERT INTO {table} SELECT i, '{{\"new\":true}}', 'null' FROM generate_series({start},{end}) i")).unwrap();
            store = store.reopen();
            let (manifest, reused) = run(&loaded, &mut store, run_id, &limits);
            assert!(!reused);
            assert_eq!(manifest.status, commit::TerminalStatus::Succeeded);
            assert_eq!(manifest.counts.records, 2);
            assert_eq!(store.pointer().cursor_states[&stream].value, json!(end));
        }
        let before = store.pointer();
        db.batch_execute(&format!("INSERT INTO {table} VALUES (0, '{{\"late\":true}}', '{{}}'); INSERT INTO {table} SELECT i, to_json(repeat('x',256)), '{{}}' FROM generate_series(8,16) i; INSERT INTO {table} VALUES (17, '{{\"a\":1,\"a\":2}}', '{{}}')")).unwrap();
        let puts = store.0.lock().unwrap().puts;
        let (failed, _) = run(&loaded, &mut store, "bad-json", &limits);
        assert_eq!(failed.status, commit::TerminalStatus::Failed);
        assert!(
            store.0.lock().unwrap().puts > puts,
            "source failure must follow real staging"
        );
        assert_eq!(store.pointer().streams, before.streams);
        assert_eq!(store.pointer().cursor_states, before.cursor_states);
        let puts = store.0.lock().unwrap().puts;
        let (again, reused) = run(&loaded, &mut store, "bad-json", &limits);
        assert!(reused);
        assert_eq!(again, failed);
        assert_eq!(store.0.lock().unwrap().puts, puts);

        db.batch_execute(&format!("DELETE FROM {table} WHERE id=17; UPDATE {table} SET doc=to_json(repeat('x',1000000)) WHERE id=16")).unwrap();
        let (oversized, _) = run(&loaded, &mut store, "oversized-json", &limits);
        assert_eq!(oversized.status, commit::TerminalStatus::Failed);
        assert_eq!(store.pointer().streams, before.streams);
        assert_eq!(store.pointer().cursor_states, before.cursor_states);
        db.batch_execute(&format!(
            "UPDATE {table} SET doc='{{\"fixed\":true}}' WHERE id=16"
        ))
        .unwrap();
        let fail_on = store.0.lock().unwrap().puts + 2;
        store.0.lock().unwrap().fail_put_on = Some(fail_on);
        let (sink_failed, _) = run(&loaded, &mut store, "failed-sink", &limits);
        assert_eq!(sink_failed.status, commit::TerminalStatus::Failed);
        assert_eq!(store.0.lock().unwrap().puts, fail_on);
        assert_eq!(store.pointer().streams, before.streams);
        assert_eq!(store.pointer().cursor_states, before.cursor_states);

        store = store.reopen();
        let (retry, reused) = run(&loaded, &mut store, "retry", &limits);
        assert!(!reused);
        assert_eq!(retry.status, commit::TerminalStatus::Succeeded);
        assert_eq!(store.pointer().cursor_states[&stream].value, json!(16));
        let visible = store.visible(&loaded.connection_id, &stream, format);
        let ids: BTreeSet<_> = visible.iter().map(|r| r["id"].as_i64().unwrap()).collect();
        assert_eq!(ids, (1..=16).collect());
        assert_eq!(
            visible.len(),
            ids.len(),
            "no duplicate outputs after retries"
        );
        let puts = store.0.lock().unwrap().puts;
        let (same, reused) = run(&loaded, &mut store, "retry", &limits);
        assert!(reused);
        assert_eq!(same, retry);
        assert_eq!(store.0.lock().unwrap().puts, puts);

        // A fresh invocation with no eligible rows is different from terminal
        // replay: it must keep the durable view/cursor and stage no empty file.
        let before_empty = store.pointer();
        let (empty, reused) = run(&loaded, &mut store, "empty-read", &limits);
        assert!(!reused);
        assert_eq!(empty.status, commit::TerminalStatus::Succeeded);
        assert_eq!(empty.counts.records, 0);
        assert_eq!(store.pointer().streams, before_empty.streams);
        assert_eq!(store.pointer().cursor_states, before_empty.cursor_states);
        assert_eq!(store.0.lock().unwrap().puts, puts);
        let (same_empty, reused) = run(&loaded, &mut store, "empty-read", &limits);
        assert!(reused);
        assert_eq!(same_empty, empty);
        assert_eq!(store.0.lock().unwrap().puts, puts);
        std::fs::remove_dir_all(directory).unwrap();
    }
}
