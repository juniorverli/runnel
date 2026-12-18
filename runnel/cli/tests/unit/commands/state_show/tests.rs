use super::*;
use crate::tests::*;
use serde_json::json;

fn view() -> serde_json::Value {
    json!({
        "pipeline_id": "orders",
        "pointer_generation": 7,
        "pointer_schema_version": 3,
        "active_run": null,
        "streams": [
            {
                "stream_key": "[null,\"items\"]",
                "stream": "items",
                "output": {
                    "schema": "a".repeat(64),
                    "format": "b".repeat(64),
                    "table": "items",
                    "identity_reset": false
                },
                "cursor": {
                    "kind": "datetime",
                    "sync_mode": "incremental",
                    "manifest_version": "2",
                    "value": "2026-12-01T00:00:00Z",
                    "redacted": false
                },
                "last_commit": {
                    "run_id": "run-9",
                    "attempt_id": "attempt-1",
                    "write_mode": "append",
                    "source_mode": "incremental"
                }
            },
            { "stream_key": "[\"ns\",\"cursor_only\"]", "stream": "ns/cursor_only" }
        ]
    })
}

#[test]
fn the_text_names_each_stream_commit_output_and_cursor() {
    let lines = state_lines(&view());
    assert_eq!(
        lines[0],
        "State of orders (pointer generation 7, schema version 3): 2 stream(s)"
    );
    let text = lines.join("\n");
    assert!(text.contains("Stream items"), "{text}");
    assert!(
        text.contains(
            "Last committed run: run-9 (attempt attempt-1, append write, incremental read)"
        ),
        "{text}"
    );
    assert!(
        text.contains("Output schema aaaaaaaaaaaa, format bbbbbbbbbbbb, table items"),
        "{text}"
    );
    assert!(text.contains("value \"2026-12-01T00:00:00Z\""), "{text}");
    assert!(text.contains("Stream ns/cursor_only"), "{text}");
    assert!(text.contains("Last committed run: none"), "{text}");
    assert!(text.contains("Output: no committed view"), "{text}");
    assert!(text.contains("Cursor: none"), "{text}");
}

#[test]
fn a_redacted_or_partitioned_cursor_never_prints_a_value() {
    let mut value = view();
    value["streams"][0]["cursor"]["value"] = serde_json::Value::Null;
    value["streams"][0]["cursor"]["redacted"] = json!(true);
    let text = state_lines(&value).join("\n");
    assert!(text.contains("value hidden by --redact-cursors"), "{text}");

    value["streams"][0]["cursor"]["redacted"] = json!(false);
    value["streams"][0]["cursor"]["partitions"] = json!(4);
    let text = state_lines(&value).join("\n");
    assert!(text.contains("4 partition cursor(s)"), "{text}");
}

#[test]
fn the_cursor_a_change_replaced_is_named_and_hidden_with_the_others() {
    let mut value = view();
    value["streams"][0]["cursor"]["previous"] = json!({
        "kind": "incrementing",
        "manifest_version": "1",
        "definition": "abcdef012345",
        "value": 41,
        "redacted": false,
        "value_kept": true
    });
    let text = state_lines(&value).join("\n");
    assert!(
        text.contains("Previous cursor (kept when the cursor changed): incrementing, manifest 1, definition abcdef012345; value 41"),
        "{text}"
    );

    value["streams"][0]["cursor"]["previous"]["redacted"] = json!(true);
    value["streams"][0]["cursor"]["previous"]["value"] = serde_json::Value::Null;
    let text = state_lines(&value).join("\n");
    assert!(
        text.contains("definition abcdef012345; value hidden by --redact-cursors"),
        "{text}"
    );

    value["streams"][0]["cursor"]["previous"]["redacted"] = json!(false);
    value["streams"][0]["cursor"]["previous"]["value_kept"] = json!(false);
    let text = state_lines(&value).join("\n");
    assert!(text.contains("value not kept: it was too large"), "{text}");
}

#[test]
fn an_active_run_is_named_first() {
    let mut value = view();
    value["active_run"] = json!({"run_id": "run-10", "started_at": "2026-12-02T00:00:00Z"});
    let lines = state_lines(&value);
    assert_eq!(lines[1], "Running now: run-10 since 2026-12-02T00:00:00Z");
}

#[test]
fn a_pipeline_without_a_pointer_is_not_found() {
    let mut store = Store::default();
    let (exit_code, value) = state_of_existing(
        &mut store,
        "memory://",
        "orders",
        false,
        &runnel_core::execution::NeverCancelled,
    );
    assert_eq!(exit_code, EXIT_NOT_STARTED);
    assert_eq!(value["code"], super::super::status::PIPELINE_NOT_FOUND);
}
