use super::*;
use serde_json::{Value, json};

/// What the service forwards for one line a child wrote, or `None` when it forwards nothing.
fn forwarded(event: &Value) -> Option<Value> {
    forwarded_event(&event.to_string())
}

#[test]
fn the_list_carries_the_events_the_relay_added_once_each() {
    for name in [
        "runnel_run_index_collection",
        "runnel_raw_folder_refused",
        "runnel_flat_parts_publication_pending",
        "runnel_store_etag_unreadable",
        "runnel_partition_states_evicted",
        "runnel_partition_state_budget_exceeded",
        "runnel_cursor_beyond_ceiling",
        "runnel_response_ignored",
        "runnel_file_retry",
        "runnel_secret_rotation_failed",
        "runnel_telemetry_exporter_failed",
        "runnel_destination_retry",
        "runnel_destination_cleanup_failed",
        "runnel_step_failed",
        "runnel_enrich_stopped",
        "runnel_enrich_warning",
        "runnel_enrich_ledger_entry",
        "runnel_transform_serve_unauthorized",
        "runnel_transform_serve_rejected",
        "runnel_transform_serve_receive_failed",
        "runnel_stream_definition_changed",
        "runnel_run_no_progress",
        "runnel_child_window_partial",
    ] {
        assert_eq!(
            FORWARDED_EVENTS
                .iter()
                .filter(|listed| **listed == name)
                .count(),
            1,
            "{name}"
        );
    }
    let unique: std::collections::BTreeSet<_> = FORWARDED_EVENTS.iter().collect();
    assert_eq!(
        unique.len(),
        FORWARDED_EVENTS.len(),
        "a name is listed twice"
    );
}

#[test]
fn a_line_that_is_not_json_or_not_listed_is_not_forwarded() {
    assert!(forwarded_event("panic: canary text").is_none());
    assert!(forwarded(&json!({"message": "runnel_unlisted_event", "run_id": "r1"})).is_none());
    assert!(forwarded(&json!({"run_id": "r1"})).is_none());
}

#[test]
fn a_failed_lifecycle_event_keeps_its_history_error_and_code_and_drops_the_rest() {
    let event = forwarded(&json!({
        "severity": "ERROR",
        "message": "runnel_run_lifecycle",
        "run_id": "r1",
        "pipeline_id": "orders",
        "stream": "orders",
        "phase": "run",
        "state": "failed",
        "error_code": "execution_failed",
        "code": "RNL-COMMIT-HISTORY",
        "history_error": {
            "failure": "deadline_exceeded",
            "segment_sequence": 7,
            "segments_verified": 6,
            "elapsed_ms": 10_000,
            "path": "canary-control-path",
            "note": "canary-note"
        }
    }))
    .unwrap();
    assert_eq!(event["code"], "RNL-COMMIT-HISTORY");
    assert_eq!(event["stream"], "orders");
    assert_eq!(
        event["history_error"],
        json!({
            "failure": "deadline_exceeded",
            "segment_sequence": 7,
            "segments_verified": 6,
            "elapsed_ms": 10_000
        })
    );
    assert!(!event.to_string().contains("canary"), "{event}");
}

#[test]
fn a_history_error_of_another_shape_is_dropped_by_field() {
    let event = forwarded(&json!({
        "message": "runnel_run_lifecycle",
        "run_id": "r1",
        "history_error": {
            "failure": "has a space",
            "segment_sequence": "7",
            "segments_verified": 2,
            "elapsed_ms": -1
        }
    }))
    .unwrap();
    assert_eq!(event["history_error"], json!({"segments_verified": 2}));
    let text = forwarded(&json!({
        "message": "runnel_run_lifecycle",
        "run_id": "r1",
        "history_error": "canary-text"
    }))
    .unwrap();
    assert!(text.get("history_error").is_none(), "{text}");
}

#[test]
fn a_code_or_limit_that_is_not_a_closed_token_is_dropped() {
    let event = forwarded(&json!({
        "message": "runnel_run_budget_refused",
        "run_id": "r1",
        "code": "see https://canary.invalid/token",
        "limit": "batch bytes"
    }))
    .unwrap();
    assert!(event.get("code").is_none(), "{event}");
    assert!(event.get("limit").is_none(), "{event}");
}

#[test]
fn a_budget_refusal_keeps_its_code_limit_remedy_and_stream() {
    let event = forwarded(&json!({
        "severity": "ERROR",
        "message": "runnel_run_budget_refused",
        "run_id": "r1",
        "pipeline_id": "orders",
        "stream": "orders",
        "stream_index": 0,
        "code": "RNL-RUN-BUDGET",
        "limit": "batch_bytes",
        "remedy": "Lower resources.batch_bytes or raise the memory limit",
        "records": 12,
        "url": "canary-url"
    }))
    .unwrap();
    assert_eq!(event["code"], "RNL-RUN-BUDGET");
    assert_eq!(event["limit"], "batch_bytes");
    assert_eq!(
        event["remedy"],
        "Lower resources.batch_bytes or raise the memory limit"
    );
    assert_eq!(event["stream"], "orders");
    assert_eq!(event["records"], 12);
    assert!(event.get("url").is_none());
}

#[test]
fn advice_text_with_a_control_character_or_over_the_limit_is_dropped() {
    for remedy in [
        Value::from("line one\nline two"),
        Value::from("é not ASCII"),
        Value::from("a".repeat(ADVICE_TEXT_MAX_BYTES + 1)),
        Value::from(""),
        Value::from(7),
    ] {
        let event = forwarded(&json!({
            "message": "runnel_run_budget_refused",
            "run_id": "r1",
            "remedy": remedy
        }))
        .unwrap();
        assert!(event.get("remedy").is_none(), "{event}");
    }
    let longest = "a".repeat(ADVICE_TEXT_MAX_BYTES);
    let event = forwarded(&json!({
        "message": "runnel_run_budget_refused",
        "run_id": "r1",
        "remedy": longest
    }))
    .unwrap();
    assert_eq!(event["remedy"], Value::from(longest));
}

#[test]
fn a_dedup_refusal_keeps_its_limit_and_spill_flag_as_numbers_and_booleans() {
    let event = forwarded(&json!({
        "severity": "ERROR",
        "message": "runnel_run_dedup_refused",
        "code": "dedup_spill_cap_exceeded",
        "run_id": "r1",
        "pipeline_id": "orders",
        "dedup_buffer_limit_bytes": 1_048_576,
        "spill_configured": true,
        "remedy": "Raise RUNNEL_DEDUP_SPILL_MAX_BYTES",
        "records": 99
    }))
    .unwrap();
    assert_eq!(event["dedup_buffer_limit_bytes"], 1_048_576);
    assert_eq!(event["spill_configured"], true);
    assert_eq!(event["code"], "dedup_spill_cap_exceeded");
    let wrong = forwarded(&json!({
        "message": "runnel_run_dedup_refused",
        "run_id": "r1",
        "dedup_buffer_limit_bytes": "canary",
        "spill_configured": "canary"
    }))
    .unwrap();
    assert!(wrong.get("dedup_buffer_limit_bytes").is_none(), "{wrong}");
    assert!(wrong.get("spill_configured").is_none(), "{wrong}");
}

#[test]
fn a_stream_is_kept_on_every_forwarded_event_and_dropped_when_it_is_not_printable() {
    for message in [
        "runnel_run_lifecycle",
        "runnel_run_progress",
        "runnel_flat_parts_publication_pending",
    ] {
        let event = forwarded(&json!({
            "message": message,
            "run_id": "r1",
            "stream": "orders"
        }))
        .unwrap();
        assert_eq!(event["stream"], "orders", "{message}");
    }
    let event = forwarded(&json!({
        "message": "runnel_run_lifecycle",
        "run_id": "r1",
        "stream": "orders\nforged line"
    }))
    .unwrap();
    assert!(event.get("stream").is_none(), "{event}");
}

#[test]
fn the_run_index_collection_event_is_forwarded_with_its_counts_and_advice() {
    let event = forwarded(&json!({
        "severity": "WARNING",
        "message": "runnel_run_index_collection",
        "pipeline_id": "orders",
        "deleted": 3,
        "failed": 1,
        "error_code": "store_failed",
        "operator_action": "Run `runnel-ops history index --collect --apply` for this pipeline.",
        "internal": "canary"
    }))
    .unwrap();
    assert_eq!(event["pipeline_id"], "orders");
    assert_eq!(event["deleted"], 3);
    assert_eq!(event["failed"], 1);
    assert_eq!(event["error_code"], "store_failed");
    assert!(
        event["operator_action"]
            .as_str()
            .unwrap()
            .starts_with("Run `runnel-ops")
    );
    assert!(event.get("internal").is_none());
}

#[test]
fn a_raw_folder_refusal_is_forwarded_without_its_free_text_reason() {
    let event = forwarded(&json!({
        "severity": "ERROR",
        "message": "runnel_raw_folder_refused",
        "pipeline_id": "orders",
        "run_id": "r1",
        "raw_path": "raw/orders",
        "reason": "the raw folder is owned by another pipeline"
    }))
    .unwrap();
    assert_eq!(event["pipeline_id"], "orders");
    assert_eq!(event["run_id"], "r1");
    assert_eq!(event["raw_path"], "raw/orders");
    assert!(event.get("reason").is_none(), "{event}");
}

#[test]
fn a_flat_parts_pending_event_is_forwarded_with_its_stream_and_reason() {
    let event = forwarded(&json!({
        "severity": "WARNING",
        "message": "runnel_flat_parts_publication_pending",
        "run_id": "r1",
        "stream": "orders",
        "reason": "copy_incomplete"
    }))
    .unwrap();
    assert_eq!(event["run_id"], "r1");
    assert_eq!(event["stream"], "orders");
    assert_eq!(event["reason"], "copy_incomplete");
}

#[test]
fn an_etag_refusal_is_forwarded_with_its_provider_operation_object_and_reason() {
    for reason in ["missing", "weak", "unknown form"] {
        let event = forwarded(&json!({
            "severity": "ERROR",
            "level": "ERROR",
            "message": "runnel_store_etag_unreadable",
            "provider": "s3",
            "operation": "list_all",
            "object": "raw/orders/part-0001.opus",
            "reason": reason,
            "header": "canary-header"
        }))
        .unwrap();
        assert_eq!(event["provider"], "s3");
        assert_eq!(event["operation"], "list_all");
        assert_eq!(event["object"], "raw/orders/part-0001.opus");
        assert_eq!(event["reason"], reason);
        assert!(event.get("header").is_none());
    }
}

#[test]
fn an_etag_refusal_drops_a_reason_the_producer_never_writes_and_an_unprintable_object() {
    let event = forwarded(&json!({
        "severity": "ERROR",
        "message": "runnel_store_etag_unreadable",
        "provider": "azure_blob",
        "operation": "list_page",
        "object": "raw/a\nforged",
        "reason": "canary free text"
    }))
    .unwrap();
    assert!(event.get("reason").is_none(), "{event}");
    assert!(event.get("object").is_none(), "{event}");
    assert_eq!(event["provider"], "azure_blob");
}

#[test]
fn the_reason_with_a_space_passes_only_for_the_etag_event() {
    let event = forwarded(&json!({
        "severity": "WARNING",
        "message": "runnel_flat_parts_publication_pending",
        "run_id": "r1",
        "reason": "unknown form"
    }))
    .unwrap();
    assert!(event.get("reason").is_none(), "{event}");
}

#[test]
fn the_partition_state_eviction_event_is_forwarded_with_every_field() {
    let event = forwarded(&json!({
        "severity": "WARNING",
        "message": "runnel_partition_states_evicted",
        "pipeline_id": "orders",
        "run_id": "r1",
        "stream": "orders",
        "unresolved": 4,
        "oldest": 9,
        "state_bytes": 70_000,
        "limit_bytes": 65_536,
        "warning": "Partition cursor states exceeded the size bound and were evicted.",
        "partition": "canary-partition"
    }))
    .unwrap();
    assert_eq!(event["pipeline_id"], "orders");
    assert_eq!(event["stream"], "orders");
    assert_eq!(event["unresolved"], 4);
    assert_eq!(event["oldest"], 9);
    assert_eq!(event["state_bytes"], 70_000);
    assert_eq!(event["limit_bytes"], 65_536);
    assert!(
        event["warning"]
            .as_str()
            .unwrap()
            .starts_with("Partition cursor states")
    );
    assert!(event.get("partition").is_none());
    assert!(!event.to_string().contains("canary"));
}

#[test]
fn the_ignored_response_event_is_forwarded_with_its_closed_fields_only() {
    let event = forwarded(&json!({
        "severity": "WARNING",
        "message": "runnel_response_ignored",
        "pipeline_id": "orders",
        "run_id": "r1",
        "stream": "orders",
        "stream_index": 2,
        "status_class": "4xx",
        "position": "first_page",
        "count": 12,
        "warning": "A response filter of IGNORE dropped these responses at the first page.",
        "partition": "canary-partition"
    }))
    .unwrap();
    assert_eq!(event["stream"], "orders");
    assert_eq!(event["status_class"], "4xx");
    assert_eq!(event["position"], "first_page");
    assert_eq!(event["count"], 12);
    assert!(event.get("partition").is_none());
    assert!(!event.to_string().contains("canary"));
    // A value of another shape is dropped, and no other event carries the three fields.
    let wrong = forwarded(&json!({
        "message": "runnel_response_ignored",
        "status_class": "four hundred",
        "position": "x y",
        "count": "12"
    }))
    .unwrap();
    for key in ["status_class", "position", "count"] {
        assert!(wrong.get(key).is_none(), "{key}: {wrong}");
    }
    let other = forwarded(&json!({
        "message": "runnel_run_lifecycle",
        "run_id": "r1",
        "status_class": "4xx",
        "position": "first_page",
        "count": 12
    }))
    .unwrap();
    for key in ["status_class", "position", "count"] {
        assert!(other.get(key).is_none(), "{key}: {other}");
    }
}

#[test]
fn the_partition_state_budget_event_is_forwarded_with_its_sizes() {
    let event = forwarded(&json!({
        "severity": "ERROR",
        "message": "runnel_partition_state_budget_exceeded",
        "pipeline_id": "orders",
        "stream": "orders",
        "state_bytes": 70_000,
        "limit_bytes": 65_536
    }))
    .unwrap();
    assert_eq!(event["state_bytes"], 70_000);
    assert_eq!(event["limit_bytes"], 65_536);
    assert_eq!(event["stream"], "orders");
}

#[test]
fn eviction_fields_of_another_shape_are_dropped_and_other_events_do_not_carry_them() {
    let wrong = forwarded(&json!({
        "message": "runnel_partition_states_evicted",
        "unresolved": "4",
        "oldest": -1,
        "state_bytes": 1.5,
        "limit_bytes": null,
        "warning": "two\nlines"
    }))
    .unwrap();
    for key in [
        "unresolved",
        "oldest",
        "state_bytes",
        "limit_bytes",
        "warning",
    ] {
        assert!(wrong.get(key).is_none(), "{key}: {wrong}");
    }
    let other = forwarded(&json!({
        "message": "runnel_run_lifecycle",
        "run_id": "r1",
        "unresolved": 4,
        "oldest": 9,
        "state_bytes": 70_000,
        "limit_bytes": 65_536,
        "warning": "canary-warning"
    }))
    .unwrap();
    for key in [
        "unresolved",
        "oldest",
        "state_bytes",
        "limit_bytes",
        "warning",
    ] {
        assert!(other.get(key).is_none(), "{key}: {other}");
    }
}

#[test]
fn a_progress_event_still_derives_its_eviction_warning_from_the_count() {
    let event = forwarded(&json!({
        "message": "runnel_run_progress",
        "run_id": "r1",
        "partition_states_evicted": 2,
        "warning": "canary-warning"
    }))
    .unwrap();
    assert_eq!(
        event["warning"],
        runnel_core::execution::PARTITION_STATE_EVICTION_WARNING
    );
}

#[test]
fn a_file_retry_event_is_forwarded_with_its_stage_class_attempts_and_key() {
    let event = forwarded(&json!({
        "severity": "WARNING",
        "message": "runnel_file_retry",
        "run_id": "r1",
        "pipeline_id": "orders",
        "stream": "orders",
        "stage": "upload",
        "storage_class": "rate_limited",
        "reason": "sink_storage",
        "attempt": 2,
        "max_attempts": 4,
        "file_key": "c1/r1.opus",
        "url": "canary-url"
    }))
    .unwrap();
    assert_eq!(event["stage"], "upload");
    assert_eq!(event["storage_class"], "rate_limited");
    assert_eq!(event["reason"], "sink_storage");
    assert_eq!(event["attempt"], 2);
    assert_eq!(event["max_attempts"], 4);
    assert_eq!(event["file_key"], "c1/r1.opus");
    assert_eq!(event["stream"], "orders");
    assert!(event.get("url").is_none());
}

#[test]
fn a_destination_cleanup_warning_is_forwarded_with_its_step_and_closed_reason_only() {
    let event = forwarded(&json!({
        "severity": "WARNING",
        "message": "runnel_destination_cleanup_failed",
        "run_id": "r1",
        "pipeline_id": "orders",
        "component": "clickhouse",
        "step": "release_lease",
        "reason": "transport",
        "statement": "INSERT INTO canary_table",
        "error": "canary-error-text"
    }))
    .unwrap();
    assert_eq!(event["component"], "clickhouse");
    assert_eq!(event["step"], "release_lease");
    assert_eq!(event["reason"], "transport");
    assert_eq!(event["run_id"], "r1");
    assert_eq!(event["pipeline_id"], "orders");
    assert!(event.get("statement").is_none());

    let text = forwarded(&json!({
        "message": "runnel_destination_cleanup_failed",
        "run_id": "r1",
        "step": "release lease; DROP TABLE canary_table",
        "reason": "canary error text"
    }))
    .unwrap();
    assert!(text.get("step").is_none());
    assert!(text.get("reason").is_none());
}

#[test]
fn a_failed_terminal_event_keeps_its_storage_class_and_worker_error_count() {
    let event = forwarded(&json!({
        "severity": "ERROR",
        "message": "runnel_run_lifecycle",
        "run_id": "r1",
        "phase": "run",
        "state": "failed",
        "error_code": "execution_failed",
        "component": "file_land",
        "step": "upload",
        "reason": "sink_storage",
        "storage_class": "forbidden",
        "worker_errors": 3,
        "file_key": "c1/r1.opus"
    }))
    .unwrap();
    assert_eq!(event["storage_class"], "forbidden");
    assert_eq!(event["worker_errors"], 3);
    assert_eq!(event["reason"], "sink_storage");
    assert_eq!(event["file_key"], "c1/r1.opus");
}

#[test]
fn file_retry_fields_of_another_shape_are_dropped() {
    let event = forwarded(&json!({
        "message": "runnel_file_retry",
        "run_id": "r1",
        "stage": "upload to bucket",
        "storage_class": "https://canary.invalid/x",
        "attempt": "2",
        "max_attempts": -4,
        "worker_errors": 1.5
    }))
    .unwrap();
    for key in [
        "stage",
        "storage_class",
        "attempt",
        "max_attempts",
        "worker_errors",
    ] {
        assert!(event.get(key).is_none(), "{key}: {event}");
    }
}

#[test]
fn a_rotation_failure_event_is_forwarded_with_its_step_and_class_only() {
    let event = forwarded(&json!({
        "severity": "ERROR",
        "message": "runnel_secret_rotation_failed",
        "run_id": "r1",
        "pipeline_id": "orders",
        "stage": "persist",
        "reason": "denied",
        "secret": "projects/canary/secrets/token",
        "error": "canary text"
    }))
    .unwrap();
    assert_eq!(event["stage"], "persist");
    assert_eq!(event["reason"], "denied");
    assert_eq!(event["pipeline_id"], "orders");
    assert!(event.get("secret").is_none());
}

#[test]
fn an_exporter_failure_event_is_forwarded_with_its_signal_reason_and_counts() {
    let event = forwarded(&json!({
        "severity": "WARNING",
        "message": "runnel_telemetry_exporter_failed",
        "signal": "logs",
        "reason": "queue_dropped",
        "failures": 4,
        "items_lost": 12,
        "dropped": 20,
        "suppressed": 2,
        "endpoint": "https://canary.invalid/v1/logs"
    }))
    .unwrap();
    assert_eq!(event["signal"], "logs");
    assert_eq!(event["reason"], "queue_dropped");
    assert_eq!(event["failures"], 4);
    assert_eq!(event["items_lost"], 12);
    assert_eq!(event["dropped"], 20);
    assert_eq!(event["suppressed"], 2);
    assert!(event.get("endpoint").is_none());
}

#[test]
fn exporter_failure_fields_of_another_shape_or_event_are_dropped() {
    let event = forwarded(&json!({
        "message": "runnel_telemetry_exporter_failed",
        "signal": "https://canary.invalid/x",
        "reason": "export failed with text",
        "failures": "4",
        "items_lost": -1,
        "dropped": 1.5,
        "suppressed": null
    }))
    .unwrap();
    for key in [
        "signal",
        "reason",
        "failures",
        "items_lost",
        "dropped",
        "suppressed",
    ] {
        assert!(event.get(key).is_none(), "{key}");
    }
    let other = forwarded(&json!({
        "message": "runnel_file_retry",
        "run_id": "r1",
        "signal": "logs",
        "failures": 4,
        "items_lost": 12,
        "dropped": 20,
        "suppressed": 2
    }))
    .unwrap();
    for key in ["signal", "failures", "items_lost", "dropped", "suppressed"] {
        assert!(other.get(key).is_none(), "{key} on another event");
    }
}

#[test]
fn the_destination_events_are_forwarded_with_their_closed_fields_only() {
    let retry = forwarded(&json!({
        "severity": "WARNING",
        "message": "runnel_destination_retry",
        "component": "warehouse",
        "step": "read",
        "reason": "rate_limited",
        "attempt": 1,
        "max_attempts": 3,
        "url": "canary-url",
        "error": "canary-error"
    }))
    .unwrap();
    assert_eq!(retry["component"], "warehouse");
    assert_eq!(retry["step"], "read");
    assert_eq!(retry["reason"], "rate_limited");
    assert_eq!(retry["attempt"], 1);
    assert_eq!(retry["max_attempts"], 3);
    assert!(retry.get("url").is_none());
    assert!(retry.get("error").is_none());
    assert!(!retry.to_string().contains("canary"), "{retry}");

    let cleanup = forwarded(&json!({
        "severity": "WARNING",
        "message": "runnel_destination_cleanup_failed",
        "component": "warehouse",
        "step": "drop table secret_table",
        "reason": "server",
    }))
    .unwrap();
    assert_eq!(cleanup["reason"], "server");
    assert!(
        cleanup.get("step").is_none(),
        "a step that is not a safe token is dropped: {cleanup}"
    );
}

#[test]
fn the_destination_events_are_forwarded_with_their_component_step_and_closed_reason() {
    let cleanup = forwarded(&json!({
        "severity": "WARNING",
        "message": "runnel_destination_cleanup_failed",
        "component": "s3",
        "step": "multipart_abort",
        "reason": "forbidden",
        "url": "canary-url"
    }))
    .unwrap();
    assert_eq!(cleanup["component"], "s3");
    assert_eq!(cleanup["step"], "multipart_abort");
    assert_eq!(cleanup["reason"], "forbidden");
    assert!(cleanup.get("url").is_none());
    let retry = forwarded(&json!({
        "severity": "WARNING",
        "message": "runnel_destination_retry",
        "component": "iceberg",
        "step": "catalog_request",
        "reason": "unauthenticated",
        "attempt": 1,
        "max_attempts": 2
    }))
    .unwrap();
    assert_eq!(retry["reason"], "unauthenticated");
    assert_eq!(retry["attempt"], 1);
    assert_eq!(retry["max_attempts"], 2);
    let failed = forwarded(&json!({
        "severity": "ERROR",
        "message": "runnel_step_failed",
        "component": "iceberg",
        "step": "catalog_open",
        "reason": "credential"
    }))
    .unwrap();
    assert_eq!(failed["step"], "catalog_open");
    assert_eq!(failed["reason"], "credential");
}

#[test]
fn a_destination_event_field_with_text_is_dropped() {
    let event = forwarded(&json!({
        "message": "runnel_destination_cleanup_failed",
        "component": "local",
        "step": "a step with text",
        "reason": "https://canary.invalid/x"
    }))
    .unwrap();
    assert_eq!(event["component"], "local");
    for key in ["step", "reason"] {
        assert!(event.get(key).is_none(), "{key}");
    }
}

#[test]
fn the_transform_service_events_are_forwarded_with_their_closed_fields_only() {
    for (name, severity, step, reason) in [
        (
            "runnel_transform_serve_unauthorized",
            "WARNING",
            "authenticate",
            "token_rejected",
        ),
        (
            "runnel_transform_serve_rejected",
            "WARNING",
            "decode_event",
            "invalid_commit_event",
        ),
        (
            "runnel_transform_serve_receive_failed",
            "ERROR",
            "receive",
            "receive_failed",
        ),
    ] {
        let event = forwarded(&json!({
            "severity": severity,
            "message": name,
            "pipeline_id": "derived",
            "component": "serve",
            "step": step,
            "reason": reason,
            "method": "POST",
            "route": "/commit",
            "request_body": "canary-body",
        }))
        .unwrap_or_else(|| panic!("{name} is forwarded"));
        assert_eq!(event["severity"], severity, "{name}");
        assert_eq!(event["pipeline_id"], "derived", "{name}");
        assert_eq!(event["component"], "serve", "{name}");
        assert_eq!(event["step"], step, "{name}");
        assert_eq!(event["reason"], reason, "{name}");
        assert!(!event.to_string().contains("canary"), "{event}");
    }
    // A free-text reason is not a closed token and is dropped; the event stays.
    let event = forwarded(&json!({
        "severity": "WARNING",
        "message": "runnel_transform_serve_rejected",
        "reason": "canary text with spaces",
    }))
    .unwrap();
    assert!(event.get("reason").is_none(), "{event}");
}

#[test]
fn an_enrich_stop_keeps_what_it_concerns_in_its_closed_shapes() {
    let event = forwarded(&json!({
        "severity": "ERROR",
        "message": "runnel_enrich_stopped",
        "pipeline_id": "orders",
        "code": "ENR-LIMIT",
        "step": "plan",
        "pointer": "/enrich/columns/0",
        "column": "notes",
        "count": 12,
        "limit": 10,
        "needed": 14,
        "prompt": "canary-prompt",
    }))
    .expect("the enrich stop is forwarded");
    assert_eq!(event["pointer"], "/enrich/columns/0");
    assert_eq!(event["column"], "notes");
    assert_eq!(event["count"], 12);
    assert_eq!(event["limit"], 10);
    assert_eq!(event["needed"], 14);
    assert!(event.get("prompt").is_none(), "{event}");
    // A value of another shape is dropped and the event stays.
    let wrong = forwarded(&json!({
        "severity": "ERROR",
        "message": "runnel_enrich_stopped",
        "pointer": "not a pointer",
        "column": "a column with spaces",
        "count": "twelve",
        "limit": "ten tokens",
        "needed": -1,
    }))
    .unwrap();
    for key in ["pointer", "column", "count", "limit", "needed"] {
        assert!(wrong.get(key).is_none(), "{key}: {wrong}");
    }
    // Another event never forwards these names.
    let other = forwarded(&json!({
        "severity": "WARNING",
        "message": "runnel_file_retry",
        "pointer": "/enrich/columns/0",
        "column": "notes",
        "count": 12,
        "needed": 14,
    }))
    .unwrap();
    for key in ["pointer", "column", "count", "needed"] {
        assert!(other.get(key).is_none(), "{key}: {other}");
    }
}

#[test]
fn the_soft_stop_event_is_forwarded_with_its_count_and_drops_anything_else() {
    let event = forwarded(&json!({
        "severity": "INFO",
        "message": "runnel_run_soft_stop",
        "run_id": "r1",
        "pipeline_id": "orders",
        "stream": "orders",
        "stream_index": 0,
        "elapsed_seconds": 481,
        "windows_left": 21,
        "windows_remaining": true,
        "cursor": "canary-cursor"
    }))
    .unwrap();
    assert_eq!(event["pipeline_id"], "orders");
    assert_eq!(event["stream"], "orders");
    assert_eq!(event["elapsed_seconds"], 481);
    assert_eq!(event["windows_left"], 21);
    assert_eq!(event["windows_remaining"], true);
    assert!(event.get("cursor").is_none());
    let text = forwarded(&json!({
        "message": "runnel_run_soft_stop",
        "run_id": "r1",
        "windows_left": "canary-text"
    }))
    .unwrap();
    assert!(text.get("windows_left").is_none(), "{text}");
}

#[test]
fn the_partial_window_event_is_forwarded_with_its_counts_and_drops_anything_else() {
    let event = forwarded(&json!({
        "severity": "WARNING",
        "message": "runnel_child_window_partial",
        "run_id": "r1",
        "pipeline_id": "orders",
        "stream": "orders",
        "stream_index": 0,
        "elapsed_seconds": 481,
        "partitions_committed": 120,
        "partitions_remaining": 30,
        "windows_remaining": true,
        "cursor": "canary-cursor"
    }))
    .unwrap();
    assert_eq!(event["pipeline_id"], "orders");
    assert_eq!(event["partitions_committed"], 120);
    assert_eq!(event["partitions_remaining"], 30);
    assert_eq!(event["windows_remaining"], true);
    assert!(event.get("cursor").is_none());
    let text = forwarded(&json!({
        "message": "runnel_child_window_partial",
        "run_id": "r1",
        "partitions_remaining": "canary-text"
    }))
    .unwrap();
    assert!(text.get("partitions_remaining").is_none(), "{text}");
}

#[test]
fn the_definition_change_event_is_forwarded_with_its_closed_fields_only() {
    let event = forwarded(&json!({
        "severity": "INFO",
        "message": "runnel_stream_definition_changed",
        "pipeline_id": "orders",
        "run_id": "r1",
        "stream": "orders",
        "previous_manifest_version": "1.0.0",
        "current_manifest_version": "1.1.0",
        "previous_manifest_sha256": "0123456789ab",
        "current_manifest_sha256": "ba9876543210",
        "cursor": "compatible",
        "definition": "canary",
    }))
    .expect("the event is forwarded");
    assert_eq!(event["cursor"], "compatible");
    let changed = forwarded(&json!({
        "message": "runnel_stream_definition_changed",
        "cursor": "changed_restarted",
        "changed_parts": "cursor field, cursor value format",
    }))
    .expect("the event is forwarded");
    assert_eq!(changed["cursor"], "changed_restarted");
    assert_eq!(
        changed["changed_parts"],
        "cursor field, cursor value format"
    );
    let named = forwarded(&json!({
        "message": "runnel_stream_definition_changed",
        "changed_parts": "a canary value",
    }))
    .expect("the event is forwarded");
    assert!(named.get("changed_parts").is_none());
    assert_eq!(event["previous_manifest_sha256"], "0123456789ab");
    assert!(event.get("definition").is_none());
    let wrong = forwarded(&json!({
        "message": "runnel_stream_definition_changed",
        "previous_manifest_sha256": "not a digest",
        "cursor": "other",
        "current_manifest_version": "two words",
    }))
    .expect("the event is forwarded");
    for field in [
        "previous_manifest_sha256",
        "cursor",
        "current_manifest_version",
    ] {
        assert!(wrong.get(field).is_none(), "{field}");
    }
    // No other event carries the fields.
    let other = forwarded(&json!({
        "message": "runnel_run_progress",
        "stream": "orders",
        "cursor": "compatible",
    }))
    .expect("the event is forwarded");
    assert!(other.get("cursor").is_none());
    assert_eq!(other["stream"], "orders");
}
