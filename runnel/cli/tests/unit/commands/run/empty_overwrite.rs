#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
use super::*;
#[cfg(feature = "gcs")]
use runnel_core::commit::CommitPointer;
use runnel_core::commit::TerminalStatus;
use runnel_core::execution::NeverCancelled;
use serde_json::json;

struct SourceRows {
    empty_second: bool,
    calls: usize,
}
impl HttpPort for SourceRows {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.calls += 1;
        let rows = if self.empty_second && request.url.ends_with("/second") {
            json!([])
        } else {
            json!([{"id": 1}])
        };
        Ok(HttpResponse {
            status: 200,
            headers: Default::default(),
            body: serde_json::to_vec(&json!({"items": rows})).unwrap(),
        })
    }
}

fn source() -> serde_json::Value {
    let streams = ["first","second"].into_iter().map(|name| json!({
            "type":"DeclarativeStream", "name":name, "primary_key":"id",
            "schema_loader":{"type":"InlineSchemaLoader","schema":{
                "type":"object","required":["id"],"properties":{"id":{"type":"integer"}}
            }},
            "retriever":{"type":"SimpleRetriever",
                "requester":{"type":"HttpRequester","url":format!("https://example.invalid/{name}")},
                "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}
            }
        })).collect::<Vec<_>>();
    json!({
        "type":"DeclarativeSource", "version":"7.32.0",
        "check":{"type":"CheckStream","stream_names":["first"]},
        "streams":streams
    })
}

#[cfg(feature = "airbyte-import")]
#[test]
#[cfg(feature = "gcs")]
fn gcs_empty_overwrite_policy_preserves_all_views_and_cursors_for_an_empty_selected_stream() {
    for format in ["avro", "parquet"] {
        for mode in ["overwrite", "overwrite_deduped"] {
            for enabled in [false, true] {
                for filtered in [false, true] {
                    let fixture = FixtureDir::new();
                    let source_path = fixture.write("source.json", &source().to_string());
                    let pipeline = json!({"id":"empty-guard","streams":[
                        {"name":"first","sync_mode":"full_refresh"},
                        {"name":"second","sync_mode":"full_refresh"}
                    ]});
                    let pipeline_path = fixture.write("pipeline.json", &pipeline.to_string());
                    let destination = json!({"type":"gcs", "bucket":"example-bucket", "format":format,
                        "write_mode":mode, "reject_empty_overwrite":enabled,
                        "schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}
                    });
                    let destination_path =
                        fixture.write("destination.json", &destination.to_string());
                    let loaded =
                        load_files(&source_path, &pipeline_path, &destination_path).unwrap();
                    let store = Store::default();
                    let mut control = store.clone();
                    let policy = runnel_core::commit::gcs_run_lease_policy(60).unwrap();
                    let (initial, _) = run_with_ports(
                        &loaded,
                        "seed-run",
                        "seed-attempt",
                        "worker",
                        &Limits::default(),
                        store.clone(),
                        &mut control,
                        &mut SourceRows {
                            empty_second: false,
                            calls: 0,
                        },
                        &mut NoSecrets,
                        &mut FixedClock,
                        &NeverCancelled,
                        policy,
                    )
                    .unwrap();
                    assert_eq!(initial.status, TerminalStatus::Succeeded);
                    let path = "pipelines/empty-guard/commit-pointer.json";
                    let previous = control.read(path, Duration::from_secs(1)).unwrap().unwrap();
                    let mut prior: CommitPointer = serde_json::from_slice(&previous.bytes).unwrap();
                    // Overwrite normally clears existing incremental state. A refused
                    // replacement must retain it alongside both previously visible streams.
                    prior.cursor_states.insert(
                        "[null,\"second\"]".into(),
                        runnel_core::commit::CursorCheckpoint {
                            boundary_records: Default::default(),
                            http_validators: None,
                            schema_version: 2,
                            kind: runnel_core::commit::CursorStateKind::Datetime,
                            // The identity the plan itself gives the stream: the schema drift
                            // check refuses a run whose cursor definition differs from the
                            // committed one, and this test is about the empty-overwrite guard.
                            identity: loaded.plan.cursor_identity_of(1).cloned().unwrap_or_else(
                                || runnel_core::commit::CursorIdentity {
                                    manifest_version: "7.32.0".into(),
                                    manifest_sha256: "a".repeat(64),
                                    cursor_definition_sha256: "b".repeat(64),
                                },
                            ),
                            sync_mode: runnel_core::commit::SourceSyncMode::Incremental,
                            value: json!("2023-01-01"),
                        },
                    );
                    assert!(matches!(
                        control
                            .compare_and_swap(
                                path,
                                Some(previous.generation),
                                serde_json::to_vec(&prior).unwrap(),
                                Duration::from_secs(1)
                            )
                            .unwrap(),
                        runnel_core::commit::CasResult::Written { .. }
                    ));
                    if filtered {
                        // The source alone empties `second`: every record it reads is filtered out.
                        let mut filtered_source = source();
                        filtered_source["streams"][1]["retriever"]["record_selector"]["record_filter"] = json!({
                            "type":"RecordFilter","condition":"{{ record['id'] < 0 }}"
                        });
                        fixture.write("source.json", &filtered_source.to_string());
                    }
                    let loaded =
                        load_files(&source_path, &pipeline_path, &destination_path).unwrap();
                    let mut http = SourceRows {
                        empty_second: !filtered,
                        calls: 0,
                    };
                    let (manifest, reused) = run_with_ports(
                        &loaded,
                        "next-run",
                        "next-attempt",
                        "worker",
                        &Limits::default(),
                        store.clone(),
                        &mut control,
                        &mut http,
                        &mut NoSecrets,
                        &mut FixedClock,
                        &NeverCancelled,
                        policy,
                    )
                    .unwrap();
                    assert!(!reused);
                    assert_eq!(http.calls, 2);
                    let after: CommitPointer = serde_json::from_slice(
                        &control
                            .read(path, Duration::from_secs(1))
                            .unwrap()
                            .unwrap()
                            .bytes,
                    )
                    .unwrap();
                    assert!(after.active_run.is_none());
                    if enabled {
                        assert_eq!(manifest.status, TerminalStatus::Failed);
                        assert_eq!(
                            manifest.safe_error_code.as_deref(),
                            Some("empty_overwrite_rejected")
                        );
                        assert_eq!(after.streams, prior.streams);
                        assert_eq!(after.cursor_states, prior.cursor_states);
                        assert!(
                            run_result_value(&manifest, false, None)["outputs"]
                                .as_array()
                                .unwrap()
                                .is_empty()
                        );
                    } else {
                        assert_eq!(manifest.status, TerminalStatus::Succeeded);
                        assert!(after.streams["[null,\"second\"]"].objects.is_empty());
                        assert!(!after.cursor_states.contains_key("[null,\"second\"]"));
                        assert_eq!(manifest.counts.records, 1);
                    }
                }
            }
        }
    }
}

#[cfg(feature = "airbyte-import")]
#[test]
#[cfg(feature = "gcs")]
fn gcs_empty_overwrite_policy_is_optional_boolean_and_append_still_accepts_empty_streams() {
    let fixture = FixtureDir::new();
    let source_path = fixture.write("source.json", &source().to_string());
    let pipeline_path = fixture.write(
        "pipeline.json",
        &json!({"id":"empty-append","streams":[
            {"name":"first","sync_mode":"full_refresh"},{"name":"second","sync_mode":"full_refresh"}
        ]})
        .to_string(),
    );
    let mut destination = json!({"type":"gcs","bucket":"example-bucket","format":"avro","write_mode":"append",
        "schema":{"type":"object","properties":{"id":{"type":"integer"}}}
    });
    let destination_path = fixture.write("destination.json", &destination.to_string());
    let original = load_files(&source_path, &pipeline_path, &destination_path).unwrap();
    assert!(original.plan.destination().unwrap().reject_empty_overwrite);
    for invalid in [json!("true"), json!(1), json!(null)] {
        destination["reject_empty_overwrite"] = invalid;
        fixture.write("destination.json", &destination.to_string());
        let failure = load_files(&source_path, &pipeline_path, &destination_path)
            .err()
            .unwrap();
        assert!(
            failure
                .0
                .iter()
                .any(|d| d.path.ends_with("/reject_empty_overwrite"))
        );
    }
    destination["reject_empty_overwrite"] = json!(true);
    fixture.write("destination.json", &destination.to_string());
    let loaded = load_files(&source_path, &pipeline_path, &destination_path).unwrap();
    let store = Store::default();
    let (manifest, _) = run_with_ports(
        &loaded,
        "append-run",
        "attempt",
        "worker",
        &Limits::default(),
        store.clone(),
        &mut store.clone(),
        &mut SourceRows {
            empty_second: true,
            calls: 0,
        },
        &mut NoSecrets,
        &mut FixedClock,
        &NeverCancelled,
        runnel_core::commit::gcs_run_lease_policy(60).unwrap(),
    )
    .unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(manifest.counts.records, 1);
}

#[cfg(feature = "airbyte-import")]
#[cfg(feature = "bigquery")]
#[test]
fn bigquery_empty_overwrite_failure_is_durable_and_has_no_provider_effects() {
    for mode in ["overwrite", "overwrite_deduped"] {
        for filtered in [false, true] {
            let fixture = FixtureDir::new();
            let mut document = source();
            if filtered {
                document["streams"][1]["retriever"]["record_selector"]["record_filter"] = json!({
                    "type":"RecordFilter","condition":"{{ record['id'] < 0 }}"
                });
            }
            let source_path = fixture.write("source.json", &document.to_string());
            let pipeline = json!({"id":"empty-bq", "streams":[
                {"name":"first","sync_mode":"full_refresh"}, {"name":"second","sync_mode":"full_refresh"}
            ]});
            let pipeline_path = fixture.write("pipeline.json", &pipeline.to_string());
            let destination_path = fixture.write("destination.json", &json!({
                "type":"bigquery", "project_id":"test-project", "dataset_id":"test_dataset", "location":"US",
                "table_prefix":"runnel", "write_mode":mode, "reject_empty_overwrite":true,
                "schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}
            }).to_string());
            let loaded = load_files(&source_path, &pipeline_path, &destination_path).unwrap();
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let mut bigquery = runnel_bigquery::BigQueryRestClient::new(
                BigQueryReplies {
                    requests: Arc::clone(&requests),
                    ..BigQueryReplies::default()
                },
                BigQueryTestAuth,
            );
            let mut control = Store::default();
            let mut http = SourceRows {
                empty_second: !filtered,
                calls: 0,
            };
            for retry in [false, true] {
                let (manifest, reused) = run_bigquery_with_ports(
                    &loaded,
                    "legacy",
                    "empty-run",
                    if retry {
                        "retry-attempt"
                    } else {
                        "empty-attempt"
                    },
                    "worker",
                    &Limits::default(),
                    &mut control,
                    &mut http,
                    &mut NoSecrets,
                    &mut FixedClock,
                    &NeverCancelled,
                    runnel_bigquery::bigquery_run_lease_policy(60).unwrap(),
                    &mut bigquery,
                )
                .unwrap();
                assert_eq!(reused, retry);
                assert_eq!(manifest.status, TerminalStatus::Failed);
                assert_eq!(
                    manifest.safe_error_code.as_deref(),
                    Some("empty_overwrite_rejected")
                );
                assert!(manifest.external_outputs.is_empty());
                assert!(requests.lock().unwrap().is_empty());
                assert_eq!(
                    http.calls, 2,
                    "terminal retry must not read the source again"
                );
            }
        }
    }
}
