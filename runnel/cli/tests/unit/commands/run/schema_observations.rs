//! Prove the source runner hands schema observations to the real DuckDB publisher.
use crate::tests::FixtureDir;
use crate::tests::fixture_connection;
use runnel_core::execution::{
    ExecutionError, HttpPort, HttpRequest, HttpResponse, SecretPort, SecretValue,
    SourceSchemaObservation,
};
use serde_json::json;
use std::{collections::BTreeMap, time::Duration};

struct SourceHttp {
    calls: usize,
}

impl HttpPort for SourceHttp {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        assert_eq!(request.url, "https://example.invalid/items");
        self.calls += 1;
        Ok(HttpResponse {
            status: 200,
            headers: Default::default(),
            body: serde_json::to_vec(&json!({"items":[
                {"id":1,"source_value":7},
                {"id":2,"source_value":"private-source-value"}
            ]}))
            .unwrap(),
        })
    }
}

struct NoSecrets;
impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        panic!("this source has no credentials")
    }
}

#[test]
fn actual_source_schema_observations_survive_duckdb_publication_reload_reuse_and_cli_json() {
    let fixture = FixtureDir::new();
    let source = fixture.write(
        "source.json",
        &json!({
            "type":"DeclarativeSource","version":"7.32.0",
            "check":{"type":"CheckStream","stream_names":["items"]},
            "streams":[{
                "type":"DeclarativeStream","name":"items",
                "retriever":{
                    "type":"SimpleRetriever",
                    "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
                    "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}
                },
                "schema_loader":{"type":"InlineSchemaLoader","schema":{
                    "type":"object","required":["id","source_value"],
                    "properties":{"id":{"type":"integer"},"source_value":{"type":"integer"}}
                }}
            }]
        })
        .to_string(),
    );
    let connection = fixture.write(
        "connection.yaml",
        "id: schema-handoff\nstreams:\n  - name: items\n    sync_mode: full_refresh\n",
    );
    let database = source.parent().unwrap().join("out.duckdb");
    let destination = fixture.write(
        "destination.json",
        &json!({
            "type":"duckdb","path":database,"write_mode":"overwrite",
            // Both rows satisfy the destination schema: its extra source-only
            // field is allowed, while the source schema requires an integer.
            "schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}
        })
        .to_string(),
    );
    crate::register_destinations().unwrap();
    let loaded = fixture_connection::load(&source, &connection, &destination).unwrap();
    let stream_key = loaded.plan.selected_stream_descriptors()[0]
        .stream_key
        .clone();
    let expected = BTreeMap::from([(
        stream_key,
        SourceSchemaObservation {
            examined: 2,
            matching: 1,
            mismatching: 1,
        },
    )]);
    let limits = runnel_core::execution::Limits::default();
    let run = |control: &mut _, http: &mut _, attempt: &str| {
        runnel_duckdb::run_duckdb_with_ports(
            &loaded,
            "run-schema-handoff",
            attempt,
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
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let mut http = SourceHttp { calls: 0 };
    let (manifest, reused) = run(&mut control, &mut http, "attempt-extract");
    assert!(!reused);
    assert_eq!(http.calls, 1);
    assert_eq!(
        manifest.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    assert_eq!(manifest.counts.records, 2);
    let memory = manifest
        .memory_estimate
        .expect("the source runner observed memory");
    assert!(memory.limit_bytes > 0);
    assert!(memory.peak_bytes > 0);
    // No observation is injected into the sink or report by this fixture:
    // removing the runner's sink callback must make this assertion fail.
    assert_eq!(manifest.source_schema_observations, expected);
    drop(control);

    // Status uses a read-only database handle, independently of manifest caching.
    let mut read_only = runnel_duckdb::DuckDbControlStore::open_read_only(&database).unwrap();
    let status = runnel_core::commit::inspect_run_status(
        &mut read_only,
        "schema-handoff",
        "run-schema-handoff",
        Duration::from_secs(5),
    )
    .unwrap()
    .unwrap();
    let runnel_core::commit::RunInspection::Terminal(status) = status else {
        panic!("completed run must have terminal status");
    };
    assert_eq!(
        status.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    assert_eq!(status.memory_estimate, Some(memory));
    drop(read_only);

    let mut reopened = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let stored = runnel_core::commit::read_run_manifest(
        &mut reopened,
        "schema-handoff",
        "run-schema-handoff",
        Duration::from_secs(5),
    )
    .unwrap();
    assert_eq!(stored, manifest);
    assert_eq!(stored.source_schema_observations, expected);
    let (reloaded, reused) = run(&mut reopened, &mut http, "attempt-reuse");
    assert!(reused);
    assert_eq!(
        http.calls, 1,
        "terminal reuse must not re-extract source rows"
    );
    assert_eq!(reloaded, stored);
    assert_eq!(reloaded.source_schema_observations, expected);

    let projected = super::super::run_result_value(&reloaded, reused, Some("schema-key"));
    let cli_json = serde_json::to_string(&projected).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&cli_json).unwrap();
    assert_eq!(parsed["source_schema_observations"], json!(expected));
    assert_eq!(parsed["memory_estimate"], json!(memory));
    assert_eq!(parsed["duckdb_outputs"][0]["records"], 2);
    assert!(!cli_json.contains("private-source-value"));
    assert!(!cli_json.contains("source_value"));
}
