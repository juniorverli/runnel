#![cfg(all(feature = "http", feature = "gcs"))]

//! Local proof for one scalar-ID parent route. It does not implement an operator,
//! prove provider snapshot consistency, or cover archived/nested parent scopes.
//! All source responses, output objects and control records are in memory.

#[path = "unit/tests.rs"]
#[allow(dead_code)]
mod support;

use runnel_core::{
    commit::{self, CommitControlPort, LeasePolicy, TerminalStatus},
    execution::{ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, NeverCancelled},
};
use runnel_formats::{BatchLimits, ConfiguredRecordSink};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, time::Duration};
use support::{FixedClock, FixtureDir, NoSecrets, Store};

const PARENT: &str = "inventory-parents";
const CHILD: &str = "inventory-details";
const PARENT_STREAM: &str = "[null,\"parents\"]";
const CHILD_STREAM: &str = "[null,\"details\"]";
const MAX_BYTES: usize = 2 * 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(5);

// The same signature as the binary's `register_destinations`, so the shared support module
// (`tests/unit/tests.rs`) compiles against either one.
fn register_destinations() -> Result<(), &'static str> {
    runnel_gcs::register_gcs().unwrap();
    Ok(())
}

fn manifest(ids: Option<&[u64]>) -> Value {
    let (name, path, router) = match ids {
        None => ("parents", "parents", None),
        Some(ids) => (
            "details",
            "parents/{{ stream_partition['id'] }}/details",
            Some(
                json!({"type":"ListPartitionRouter", "cursor_field":"id", "values":ids.iter().map(u64::to_string).collect::<Vec<_>>()}),
            ),
        ),
    };
    let mut retriever = json!({
        "type":"SimpleRetriever",
        "requester":{"type":"HttpRequester","url_base":"https://fixture.invalid/api/","path":path},
        "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["records"]}}
    });
    if let Some(router) = router {
        retriever["partition_router"] = router;
    }
    json!({
        "type":"DeclarativeSource", "version":"7.32.0",
        "check":{"type":"CheckStream","stream_names":[name]},
        "streams":[{"type":"DeclarativeStream","name":name,"retriever":retriever,
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","properties":{
                "id":{"type":"integer"},"updated_at":{"type":"string"}
            }}}}]
    })
}

fn load(
    dir: &FixtureDir,
    connection: &str,
    ids: Option<&[u64]>,
) -> runnel_core::ValidatedConfiguration {
    let name = if ids.is_some() { "details" } else { "parents" };
    let source = dir.write("source.json", &manifest(ids).to_string());
    let connection = dir.write(
        "connection.json",
        &json!({
            "id":connection,"streams":[{"name":name,"sync_mode":"full_refresh"}]
        })
        .to_string(),
    );
    let destination = dir.write(
        "destination.json",
        &json!({
            "type":"gcs","bucket":"memory","prefix":"fixture","format":"avro",
            "write_mode":"append","schema":{"type":"object","required":["id","updated_at"],"properties":{
                "id":{"type":"integer"},"updated_at":{"type":"string","format":"date-time"}
            }},
            "date_partitioning":{"source_path":["updated_at"],"source_type":"date-time"}
        })
        .to_string(),
    );
    support::load_files(&source, &connection, &destination)
        .unwrap_or_else(|error| panic!("{name}: {error:?}"))
}

#[derive(Default)]
struct Http {
    calls: Vec<u64>,
    parent_calls: usize,
    fail_id: Option<u64>,
}
impl HttpPort for Http {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let path = request.url.split('?').next().unwrap();
        let body = if path == "https://fixture.invalid/api/parents" {
            self.parent_calls += 1;
            let records = [7, 1, 5, 2, 6, 3, 4]
                .into_iter()
                .map(|id| {
                    json!({
                        "id":id,"updated_at":"2026-01-02T00:00:00Z"
                    })
                })
                .collect::<Vec<_>>();
            json!({"records":records})
        } else {
            let id: u64 = path
                .strip_prefix("https://fixture.invalid/api/parents/")
                .and_then(|tail| tail.strip_suffix("/details"))
                .expect("only the declared child path may be requested")
                .parse()
                .unwrap();
            self.calls.push(id);
            if self.fail_id == Some(id) {
                return Err(ExecutionError::Http);
            }
            let records = if id == 4 {
                vec![]
            } else {
                vec![json!({
                    "id":id,"updated_at":"2026-01-03T00:00:00Z"
                })]
            };
            json!({"records":records})
        };
        Ok(HttpResponse {
            status: 200,
            headers: Default::default(),
            body: serde_json::to_vec(&body).unwrap(),
        })
    }
}

fn run(
    loaded: &runnel_core::ValidatedConfiguration,
    store: &mut Store,
    connection: &str,
    run_id: &str,
    http: &mut Http,
) -> (commit::RunManifest, bool) {
    let output = store.clone();
    commit::run_object_with_ports(
        loaded,
        run_id,
        "attempt",
        "worker",
        &Limits {
            requests: 3,
            pages: 3,
            partitions: 3,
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
                connection.into(),
                run_id.into(),
                "attempt".into(),
                BatchLimits {
                    records: 2,
                    bytes: MAX_BYTES,
                    upload_timeout: TIMEOUT,
                },
                &selected,
            )
        },
        store,
        http,
        &mut NoSecrets,
        &mut FixedClock,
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
    .unwrap()
}

/// Same logical run identity as `runnel run --idempotency-key`.
fn logical_run_id(connection: &str, idempotency_key: &str) -> String {
    uuid::Uuid::new_v5(
        &uuid::Uuid::NAMESPACE_URL,
        format!("runnel:connection:{connection}:invocation:{idempotency_key}").as_bytes(),
    )
    .to_string()
}

/// Capture one pointer-defined view and verify every exact object generation and digest.
/// Callers discard the entire result if any part of the scan fails.
fn visible_ids(store: &mut Store, connection: &str, stream: &str) -> Vec<u64> {
    let mut ids = Vec::new();
    assert!(
        commit::visit_stream_view_for_read(
            store,
            connection,
            stream,
            TIMEOUT,
            |store, _, objects, history| {
                for object in objects {
                    let bytes = store.read_output(object, MAX_BYTES, history.timeout(TIMEOUT)?)?;
                    assert!(object.path.contains("/partition_date="));
                    for row in runnel_formats::decode_avro_records(&bytes, MAX_BYTES, 64)
                        .map_err(|_| commit::CommitError::InvalidPreparedOutput)?
                    {
                        ids.push(
                            row["id"]
                                .as_u64()
                                .ok_or(commit::CommitError::InvalidPreparedOutput)?,
                        );
                    }
                }
                Ok(())
            }
        )
        .unwrap()
    );
    ids
}

fn batch_key(inventory_digest: &str, ids: &[u64], attempt: usize) -> String {
    let identity = json!({"inventory":inventory_digest,"ids":ids});
    let digest = hex::encode(Sha256::digest(serde_json::to_vec(&identity).unwrap()));
    format!("baseline-{digest}-{attempt}")
}

#[test]
fn sealed_parent_inventory_runs_disjoint_batches_once_with_failure_recovery() {
    let dir = FixtureDir::new();
    let mut store = Store::default();
    let parent = load(&dir, PARENT, None);
    let mut http = Http::default();
    let (parent_run, _) = run(&parent, &mut store, PARENT, "parent-run", &mut http);
    assert_eq!(parent_run.status, TerminalStatus::Succeeded);
    assert_eq!(parent_run.counts.records, 7);
    assert_eq!(http.parent_calls, 1);

    // This dedicated connection has only this successful parent run: its exact
    // committed references must agree with the terminal manifest before use.
    let parent_view = commit::resolve_stream_view(&mut store, PARENT, PARENT_STREAM, TIMEOUT)
        .unwrap()
        .unwrap();
    let view_refs = parent_view
        .objects
        .iter()
        .map(|object| (object.generation, object.sha256.clone()))
        .collect::<BTreeSet<_>>();
    let run_refs = parent_run
        .outputs
        .iter()
        .map(|object| (object.generation, object.sha256.clone()))
        .collect::<BTreeSet<_>>();
    assert_eq!(view_refs, run_refs);
    assert!(!view_refs.is_empty());

    // The captured pointer is a single complete full-refresh parent run. Sorting
    // and duplicate rejection happen before any child request or batch is made.
    let mut ids = visible_ids(&mut store, PARENT, PARENT_STREAM);
    ids.sort_unstable();
    assert_eq!(
        ids.len(),
        ids.iter().copied().collect::<BTreeSet<_>>().len()
    );
    assert_eq!(ids, (1..=7).collect::<Vec<_>>());
    let batches = ids.chunks(3).map(<[u64]>::to_vec).collect::<Vec<_>>();
    assert!(
        ids.len() > 3,
        "the inventory exceeds every child run's request/partition budget"
    );
    assert_eq!(batches.concat(), ids);
    // An in-memory sealed descriptor binds the complete ordered inventory and
    // batch boundaries to the exact verified parent run. A production operator
    // would have to persist this descriptor durably before any child requests.
    let sealed = json!({
        "parent_run":parent_run.run_id,
        "parent_source":parent_run.configuration.source_sha256,
        "parent_refs":view_refs,
        "ids":ids,
        "batches":batches
    });
    let inventory_digest = hex::encode(Sha256::digest(serde_json::to_vec(&sealed).unwrap()));

    for (batch_index, batch) in batches.iter().enumerate() {
        assert_eq!(
            inventory_digest,
            hex::encode(Sha256::digest(serde_json::to_vec(&sealed).unwrap()))
        );
        let child = load(&dir, CHILD, Some(batch));
        if batch_index == 1 {
            http.fail_id = Some(6);
            let failed_id = logical_run_id(CHILD, &batch_key(&inventory_digest, batch, 0));
            let before = visible_ids(&mut store, CHILD, CHILD_STREAM);
            let (failed, reused) = run(&child, &mut store, CHILD, &failed_id, &mut http);
            assert!(!reused);
            assert_eq!(failed.status, TerminalStatus::Failed);
            assert_eq!(visible_ids(&mut store, CHILD, CHILD_STREAM), before);
            let calls = http.calls.len();
            let (again, reused) = run(&child, &mut store, CHILD, &failed_id, &mut http);
            assert!(reused);
            assert_eq!(again.status, TerminalStatus::Failed);
            assert_eq!(http.calls.len(), calls);
            http.fail_id = None;
        }
        let key = batch_key(&inventory_digest, batch, usize::from(batch_index == 1));
        let run_id = logical_run_id(CHILD, &key);
        let (success, reused) = run(&child, &mut store, CHILD, &run_id, &mut http);
        assert!(!reused);
        assert_eq!(success.status, TerminalStatus::Succeeded);
        assert_eq!(
            success.configuration.source_sha256,
            child.report.source_sha256
        );
        assert_eq!(
            success.configuration.connection_sha256,
            child.report.connection_sha256
        );
        assert_eq!(
            success.configuration.destination_sha256,
            child.report.destination_sha256
        );
        let before = visible_ids(&mut store, CHILD, CHILD_STREAM);
        let calls = http.calls.len();
        let (again, reused) = run(&child, &mut store, CHILD, &run_id, &mut http);
        assert!(reused);
        assert_eq!(again.status, TerminalStatus::Succeeded);
        assert_eq!(http.calls.len(), calls);
        assert_eq!(visible_ids(&mut store, CHILD, CHILD_STREAM), before);
    }
    let mut visible = visible_ids(&mut store, CHILD, CHILD_STREAM);
    visible.sort_unstable();
    assert_eq!(visible, vec![1, 2, 3, 5, 6, 7]); // ID 4 was a successful empty scope.
    assert_eq!(
        visible.len(),
        visible.iter().copied().collect::<BTreeSet<_>>().len()
    );
    assert_eq!(http.calls, vec![1, 2, 3, 4, 5, 6, 4, 5, 6, 7]);
}
