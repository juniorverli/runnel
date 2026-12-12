//! Exercise real partition eviction through local publication and CLI projection.
use crate::tests::FixtureDir;
use crate::tests::fixture_connection;
use runnel_core::execution::{
    ExecutionError, HttpPort, HttpRequest, HttpResponse, SecretPort, SecretValue,
};
use serde_json::json;
use std::time::Duration;

struct PartitionHttp {
    calls: usize,
}
impl HttpPort for PartitionHttp {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.calls += 1;
        let body = if request.url.ends_with("/parents") {
            json!({"items":(0..1000).map(|id| json!({"id":id})).collect::<Vec<_>>()})
        } else {
            let id: u64 = request
                .url
                .split("/child/")
                .nth(1)
                .unwrap()
                .split('?')
                .next()
                .unwrap()
                .parse()
                .unwrap();
            json!({"items":[{"id":id,"date":"2024-03-01"}]})
        };
        Ok(HttpResponse {
            status: 200,
            headers: Default::default(),
            body: serde_json::to_vec(&body).unwrap(),
        })
    }
}
struct NoSecrets;
impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        panic!("no credentials belong in this fixture")
    }
}

#[test]
fn real_partition_evictions_survive_duckdb_publication_reload_and_cli_projection() {
    let fixture = FixtureDir::new();
    let stream = |name: &str, path: &str| {
        json!({
            "type":"DeclarativeStream", "name":name,
            "retriever":{"type":"SimpleRetriever", "requester":{"type":"HttpRequester","url":format!("https://example.invalid/{path}")},
                "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string"}}}}
        })
    };
    let parent = stream("parents", "parents");
    let mut child = stream("child", "child/{{ stream_partition.parent_id }}");
    child["retriever"]["partition_router"] = json!({"type":"SubstreamPartitionRouter","parent_stream_configs":[{
        "type":"ParentStreamConfig","stream":parent.clone(),"parent_key":"id","partition_field":"parent_id"}]});
    child["incremental_sync"] = json!({"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2024-01-01"});
    let source = fixture.write("source.json", &json!({
        "type":"DeclarativeSource","version":"7.32.0", "check":{"type":"CheckStream","stream_names":["child"]}, "streams":[parent,child]
    }).to_string());
    let connection = fixture.write(
        "connection.yaml",
        "id: partition-proof\nstreams:\n  - name: child\n    sync_mode: incremental\n",
    );
    let database = source.parent().unwrap().join("out.duckdb");
    let destination = fixture.write("destination.json", &json!({
        "type":"duckdb","path":database,"write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string"}}}
    }).to_string());
    crate::register_destinations().unwrap();
    let loaded = fixture_connection::load(&source, &connection, &destination).unwrap();
    let limits = runnel_core::execution::Limits {
        requests: 2000,
        pages: 2000,
        records: 3000,
        partitions: 2000,
        elapsed: Duration::from_secs(60),
        ..Default::default()
    };
    let mut http = PartitionHttp { calls: 0 };
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let run = |control: &mut _, http: &mut _| {
        runnel_duckdb::run_duckdb_with_ports(
            &loaded,
            "run-evictions",
            "attempt",
            "owner",
            &limits,
            control,
            http,
            &mut NoSecrets,
            &mut runnel_core::execution::SystemClock::default(),
            &runnel_core::execution::NeverCancelled,
            runnel_duckdb::duckdb_run_lease_policy(60).unwrap(),
        )
        .unwrap()
    };
    let (manifest, reused) = run(&mut control, &mut http);
    assert!(!reused);
    assert_eq!(
        manifest.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    assert_eq!(http.calls, 1001);
    assert!(manifest.partition_states_evicted > 0);
    assert!(manifest.partition_states_evicted < 1000);
    assert_eq!(manifest.counts.records, 1000);
    let pointer = runnel_core::commit::CommitControlPort::read(
        &mut control,
        "connections/partition-proof/commit-pointer.json",
        Duration::from_secs(5),
    )
    .unwrap()
    .unwrap();
    let pointer: runnel_core::commit::CommitPointer =
        serde_json::from_slice(&pointer.bytes).unwrap();
    assert_eq!(pointer.cursor_states.len(), 1);
    let retained = pointer
        .cursor_states
        .values()
        .next()
        .unwrap()
        .value
        .as_object()
        .unwrap()
        .len();
    assert_eq!(manifest.partition_states_evicted, 1000 - retained);
    drop(control);
    let mut reopened = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let stored = runnel_core::commit::read_run_manifest(
        &mut reopened,
        "partition-proof",
        "run-evictions",
        Duration::from_secs(5),
    )
    .unwrap();
    assert_eq!(
        stored.partition_states_evicted,
        manifest.partition_states_evicted
    );
    let (reloaded, reused) = run(&mut reopened, &mut http);
    assert!(reused);
    assert_eq!(
        http.calls, 1001,
        "terminal reuse must not fetch source records"
    );
    assert_eq!(
        reloaded.partition_states_evicted,
        manifest.partition_states_evicted
    );
    let projected = super::super::run_result_value(&reloaded, true, None);
    assert_eq!(
        projected["partition_states_evicted"],
        manifest.partition_states_evicted
    );
    assert_eq!(
        projected["partition_state_warning"],
        runnel_core::execution::PARTITION_STATE_EVICTION_WARNING
    );
}
