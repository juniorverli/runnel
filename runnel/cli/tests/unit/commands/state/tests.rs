#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
use super::*;

#[cfg(feature = "airbyte-import")]
#[test]
#[cfg(all(feature = "http", any(feature = "gcs", feature = "bigquery")))]
fn airbyte_import_dry_run_report_is_a_local_redacted_validation_result() {
    let fixture = crate::tests::FixtureDir::new();
    let source = fixture.write(
        "manifest.json",
        r#"{
          "type":"DeclarativeSource","version":"7.28.0",
          "check":{"type":"CheckStream","stream_names":["items"]},
          "streams":[{"type":"DeclarativeStream","name":"items",
            "retriever":{"type":"SimpleRetriever",
              "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
              "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","properties":{"updated_at":{"type":"string","format":"date-time"}}}},
            "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"updated_at","datetime_format":"%Y-%m-%d","cursor_datetime_formats":["%Y-%m-%d","%Y-%m-%dT%H:%M:%SZ"],"start_datetime":{"type":"MinMaxDatetime","datetime":"2020-01-01"},"end_datetime":"{{ today_utc() }}","start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},"end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}}
          }]
        }"#,
    );
    let connection = fixture.write(
        "connection.yaml",
        "id: import-test\nstreams:\n  - name: items\n    sync_mode: incremental\n",
    );
    let destination_document = if cfg!(feature = "gcs") {
        "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema:\n  type: object\n  properties:\n    updated_at: {type: string, format: date-time}\n"
    } else {
        "type: bigquery\nproject_id: demo-project\ndataset_id: analytics\nlocation: US\ntable_prefix: runnel\nwrite_mode: append\nschema:\n  type: object\n  properties:\n    updated_at: {type: string, format: date-time}\n"
    };
    let destination = fixture.write("destination.yaml", destination_document);
    let loaded = crate::tests::load_files(&source, &connection, &destination).unwrap();
    let state = serde_json::json!({
        "type":"STREAM",
        "stream":{"stream_descriptor":{"name":"items"},"stream_state":{"updated_at":"2026-09-27T12:30:00Z"}}
    });

    let (imported, report) =
        validate_imported_state(&StateFormat::Airbyte, &loaded.plan, &state).unwrap();
    assert_eq!(imported[&0], serde_json::json!("2026-09-27T12:30:00Z"));
    assert_eq!(report["valid"], true);
    assert_eq!(report["cursors"][0]["stream_key"], r#"[null,"items"]"#);
    assert_eq!(report["cursors"][0]["cursor_value"], imported[&0]);
    assert_eq!(
        report["cursors"][0]["checks"],
        serde_json::json!({
            "descriptor_exists":true,
            "datetime_cursor":true,
            "key_matches_cursor_field":true,
            "value_parses":true
        })
    );
    assert_eq!(
        fixture.count(),
        3,
        "dry-run report generation must not write state files"
    );
}

#[test]
fn state_reset_handler_rejects_missing_or_mismatched_confirmation_before_operation() {
    for confirmation in [None, Some("wrong")] {
        let args = ResetStateArgs {
            connection: "approved.yaml".into(),
            stream_key: "items".into(),
            confirm: confirmation.map(str::to_owned),
        };
        let called = std::cell::Cell::new(false);
        assert_eq!(
            reset_state_with(&args, || {
                called.set(true);
                Err("unexpected_reset".into())
            }),
            Err("RNL-STATE-RESET-CONFIRMATION-REQUIRED".into())
        );
        assert!(!called.get());
    }
}

#[test]
fn reset_failure_names_the_missing_feature_of_a_compiled_out_destination() {
    let message = "Destination type absent is not compiled into this build; rebuild with the Cargo feature `absent`.";
    assert_eq!(
        state_commit_error(&runnel_core::commit::CommitError::AdapterNotCompiled(
            message
        )),
        format!("RNL-TYPE-NOT-COMPILED: {message}")
    );
    assert_eq!(
        state_commit_error(&runnel_core::commit::CommitError::StoreFailure),
        "storage_failed"
    );
}

fn receipt_with(
    cleared: Option<runnel_core::commit::StateResetCleared>,
) -> runnel_core::commit::StateResetReceipt {
    runnel_core::commit::StateResetReceipt {
        pointer_generation: 7,
        audit: runnel_core::commit::StateResetAudit {
            schema_version: 1,
            connection_id: "orders-prod".into(),
            stream_key: r#"[null,"items"]"#.into(),
            reset_id: "reset-1".into(),
            reset_at: chrono::Utc::now(),
        },
        cleared,
    }
}

#[test]
fn reset_report_names_the_cursor_and_the_released_identity() {
    let identity = runnel_core::mapping::OutputIdentity {
        schema: "a".repeat(64),
        format: "b".repeat(64),
    };
    let lines = reset_report(&receipt_with(Some(
        runnel_core::commit::StateResetCleared {
            cursor: true,
            external_table: false,
            identity: Some(identity),
        },
    )));
    assert_eq!(
        lines,
        vec![
            "Cursor reset committed at pointer generation 7 (audit ID: reset-1).".to_owned(),
            "Cleared cursor checkpoint: yes.".to_owned(),
            "Cleared external table reference: no.".to_owned(),
            format!(
                "Released stream identity: schema {}, format {}. The next commit adopts a successor identity only when its columns are unchanged.",
                "a".repeat(64),
                "b".repeat(64)
            ),
        ]
    );
}

#[test]
fn reset_report_says_when_no_identity_or_nothing_was_cleared() {
    let without_view = reset_report(&receipt_with(Some(
        runnel_core::commit::StateResetCleared {
            cursor: false,
            external_table: true,
            identity: None,
        },
    )));
    assert_eq!(without_view[2], "Cleared external table reference: yes.");
    assert_eq!(
        without_view[3],
        "Released stream identity: none (the stream has no committed view)."
    );
    let replayed = reset_report(&receipt_with(None));
    assert_eq!(replayed.len(), 2);
    assert!(replayed[1].starts_with("Reset was already applied"));
}
