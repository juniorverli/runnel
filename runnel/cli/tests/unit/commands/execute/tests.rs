#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
#![cfg(all(feature = "http", any(feature = "gcs", feature = "bigquery")))]
use super::*;
use crate::tests::*;

#[cfg(feature = "airbyte-import")]
#[test]
fn dry_run_and_check_share_the_loaded_engine_and_format_safe_success_reports() {
    let fixture = FixtureDir::new();
    let source = fixture.write("manifest.json", r#"{
            "type":"DeclarativeSource","version":"7.28.0",
            "check":{"type":"CheckStream","stream_names":["items"]},
            "streams":[{"type":"DeclarativeStream","name":"items",
              "retriever":{"type":"SimpleRetriever",
                "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
                "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}},
                "paginator":{"type":"DefaultPaginator","pagination_strategy":{"type":"PageIncrement","page_size":1},
                  "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}}},
              "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","properties":{"id":{"type":"integer"}}}}}]
        }"#);
    let connection = fixture.write(
        "connection.yaml",
        "id: synthetic\nstreams:\n  - name: items\n    sync_mode: full_refresh\n",
    );
    let destination_document = if cfg!(feature = "gcs") {
        "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema:\n  type: object\n  properties:\n    id: {type: integer}\n"
    } else {
        "type: bigquery\nproject_id: demo-project\ndataset_id: analytics\nlocation: US\ntable_prefix: runnel\nwrite_mode: append\nschema:\n  type: object\n  properties:\n    id: {type: integer}\n"
    };
    let destination = fixture.write("destination.yaml", destination_document);
    let before = fixture.count();
    let loaded = load_files(&source, &connection, &destination).unwrap();
    let mut http = Replies { calls: 0 };
    let sample = exercise_loaded(
        &loaded,
        &mut http,
        &mut NoSecrets,
        &mut FixedClock,
        &Limits::default(),
        mode(false, 1),
    )
    .unwrap();
    assert_eq!(
        (
            sample.requests,
            sample.pages,
            sample.records,
            sample.schemas_validated
        ),
        (1, 1, 1, 1)
    );
    assert!(sample.incomplete_sampling);
    assert_eq!(http.calls, 1);
    let json = format_execution_report(&sample, true, false);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&json).unwrap()["incomplete_sampling"],
        true
    );
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&json).unwrap()["source_schema_observations"]["0"],
        serde_json::json!({"examined":1,"matching":1,"mismatching":0})
    );
    assert!(!json.contains("example.invalid"));
    assert!(!json.contains("\"id\""));
    // The estimate is labelled as one and holds counters only; the kernel's figure is elsewhere.
    let value = serde_json::from_str::<serde_json::Value>(&json).unwrap();
    let estimate = value["memory_estimate"].as_object().unwrap();
    assert!(estimate["limit_bytes"].as_u64().unwrap() > 0);
    assert_eq!(estimate["rejections"], 0);
    assert!(estimate.values().all(serde_json::Value::is_u64));
    assert!(value.get("memory").is_none() && value.get("process_peak_rss_kib").is_none());

    let mut http = Replies { calls: 0 };
    let checked = exercise_loaded(
        &loaded,
        &mut http,
        &mut NoSecrets,
        &mut FixedClock,
        &Limits::default(),
        mode(true, 1),
    )
    .unwrap();
    assert_eq!(
        (
            checked.requests,
            checked.pages,
            checked.records,
            checked.checked_streams
        ),
        (1, 1, 1, 1)
    );
    assert_eq!(http.calls, 1);
    let check_output = format_execution_report(&checked, false, true);
    assert!(check_output.starts_with("Source check passed:"));
    assert!(check_output.contains("No data persisted."));
    assert!(check_output.contains("Source schema observations by source index:"));
    assert!(check_output.contains("\"mismatching\":0"));
    assert_eq!(fixture.count(), before);
}

#[derive(clap::Parser)]
struct ExecutionCli {
    #[command(flatten)]
    args: ExecutionArgs,
}

#[test]
fn execution_refuses_removed_limit_flags() {
    for (flag, _) in runnel_runtime::limits::REMOVED_LIMIT_FLAGS {
        assert!(
            <ExecutionCli as clap::Parser>::try_parse_from(["runnel", flag, "10"]).is_err(),
            "{flag} must be refused"
        );
    }
}
