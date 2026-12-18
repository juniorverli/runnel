//! What `runnel serve` forwards of the events a `run` child writes on stderr. The service keeps a
//! closed list of event names and, for each, a closed set of fields whose values it checks: a safe
//! token, an unsigned count, a flag, a printable key or a bounded line of advice. A field or a value
//! of another shape is dropped, so no free text, record value, URL or credential of the child
//! reaches the service log.
use runnel_runtime::log::HTTP_ERROR_FIELDS;

/// The structured events a `run` child writes that the service forwards to its own log. Every other
/// event of the child is dropped, so a child's free text never reaches the service log.
pub(super) const FORWARDED_EVENTS: [&str; 42] = [
    "runnel_run_lifecycle",
    "runnel_run_terminal",
    "runnel_serve_backoff_skipped",
    "runnel_insecure_transport",
    "runnel_run_progress",
    "runnel_partition_retries",
    "runnel_quality_checks",
    "runnel_schema_validation",
    "runnel_schema_undeclared",
    "runnel_schema_coerced",
    "runnel_stream_definition_changed",
    "runnel_run_budget_refused",
    "runnel_run_dedup_refused",
    "runnel_run_soft_stop",
    "runnel_run_no_progress",
    "runnel_child_window_partial",
    "runnel_iceberg_full_listing",
    "runnel_iceberg_publication_pending",
    "runnel_events_publication",
    "runnel_panic",
    "runnel_webhook_listening",
    "runnel_webhook_counters",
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
];

/// The fields only the two partition-state eviction events carry. Every other forwarded event drops
/// them, so a field of another event never passes as one of these.
pub(super) const EVICTION_EVENT_FIELDS: [&str; 5] = [
    "unresolved",
    "oldest",
    "state_bytes",
    "limit_bytes",
    "warning",
];

/// The fields only `runnel_response_ignored` carries (`count` is checked with the other counts).
/// Every other forwarded event drops them.
pub(super) const IGNORED_RESPONSE_FIELDS: [&str; 3] = ["status_class", "position", "count"];

/// The fields only `runnel_stream_definition_changed` carries beyond the shared ones: the
/// manifest version and the first digits of the manifest digest before and after, what the stored
/// cursor did (`unchanged`, `compatible`, `changed_continued` or `changed_restarted`) and the
/// names of the parts of its meaning that changed. Every other forwarded event drops them.
pub(super) const DEFINITION_CHANGE_FIELDS: [&str; 6] = [
    "previous_manifest_version",
    "current_manifest_version",
    "previous_manifest_sha256",
    "current_manifest_sha256",
    "cursor",
    "changed_parts",
];

/// The names of the parts of a cursor's meaning an event may say changed.
const CURSOR_PART_NAMES: [&str; 7] = [
    "stream",
    "cursor kind",
    "cursor field",
    "cursor value format",
    "cursor scope",
    "start_offset",
    "partitions",
];

/// The fields only `runnel_telemetry_exporter_failed` carries beyond the shared ones: the signal
/// that failed and the counts since the child started. Every other forwarded event drops them.
pub(super) const TELEMETRY_EVENT_FIELDS: [&str; 5] =
    ["signal", "failures", "items_lost", "dropped", "suppressed"];

/// The fields only `runnel_enrich_stopped` carries beyond the shared ones, for a stop that says
/// what it concerns: the JSON pointer of the pipeline value, a column name and two counts. (`limit`
/// is shared with other events and checked with them.) Every other forwarded event drops them.
pub(super) const ENRICH_STOP_FIELDS: [&str; 4] = ["pointer", "column", "count", "needed"];

/// The longest pointer and the longest column name an enrich stop forwards, in bytes.
const POINTER_MAX_BYTES: usize = 256;
const COLUMN_MAX_BYTES: usize = 128;

/// The longest advice text (`remedy`, `operator_action`, `warning`) an event forwards, in bytes.
const ADVICE_TEXT_MAX_BYTES: usize = 512;

/// The event `line`, one line of a child's stderr, becomes in the service log, or `None` when the
/// line is not JSON or is not one of the [`FORWARDED_EVENTS`].
pub(super) fn forwarded_event(line: &str) -> Option<serde_json::Value> {
    let mut event = serde_json::from_str::<serde_json::Value>(line).ok()?;
    let event_name = event["event"]
        .as_str()
        .or_else(|| event["message"].as_str())
        .unwrap_or_default();
    if !FORWARDED_EVENTS.contains(&event_name) {
        return None;
    }
    let eviction_event = matches!(
        event_name,
        "runnel_partition_states_evicted" | "runnel_partition_state_budget_exceeded"
    );
    let ignored_event = event_name == "runnel_response_ignored";
    let etag_event = event_name == "runnel_store_etag_unreadable";
    let beyond_event = event_name == "runnel_cursor_beyond_ceiling";
    let telemetry_event = event_name == "runnel_telemetry_exporter_failed";
    let enrich_stop = event_name == "runnel_enrich_stopped";
    let definition_change = event_name == "runnel_stream_definition_changed";
    if let Some(fields) = event.as_object_mut() {
        // The etag refusal names `unknown form` with a space, which the closed-token check
        // below would drop, so the three values the producer writes are kept apart.
        let etag_reason = etag_event
            .then(|| fields.get("reason").cloned())
            .flatten()
            .filter(|reason| matches!(reason.as_str(), Some("missing" | "weak" | "unknown form")));
        fields.retain(|key, _| {
            matches!(
                key.as_str(),
                "severity"
                    | "level"
                    | "event"
                    | "message"
                    | "run_id"
                    | "invocation_id"
                    | "attempt_id"
                    | "pipeline_id"
                    | "stream_index"
                    | "raw_path"
                    | "raw_name"
                    | "source_sha256"
                    | "stream_sha256"
                    | "phase"
                    | "state"
                    | "error_code"
                    | "error"
                    | "component"
                    | "step"
                    | "diagnostic"
                    | "transport_kind"
                    | "streams_selected"
                    | "output_objects"
                    | "duration_ms"
                    | "reused"
                    | "idle"
                    | "start_index"
                    | "failure_streak"
                    | "backoff_seconds"
                    | "execution_failure"
                    | "http_error"
                    | "panic_message"
                    | "panic_payload"
                    | "location"
                    | "execution_reference"
                    | "records"
                    | "pages"
                    | "checkpoints"
                    | "elapsed_seconds"
                    | "dt_partition_count"
                    | "dt_min"
                    | "dt_max"
                    | "dt_partitions"
                    | "dt_partitions_truncated"
                    | "files_reused"
                    | "files_stored"
                    | "files_skipped"
                    | "files_deferred"
                    | "files_failed"
                    | "files_expired"
                    | "windows_remaining"
                    | "partition_states_evicted"
                    | "partition_retries"
                    | "process_peak_rss_kib"
                    | "table"
                    | "reason"
                    | "file_key"
                    | "published"
                    | "skipped"
                    | "skip_reason"
                    | "pending_runs"
                    | "pending_rows"
                    | "cursor_run_id"
                    | "resumed_from"
                    | "error_object"
                    | "pending"
                    | "insecure_http_hosts"
                    | "insecure_transport_warning"
                    | "webhook"
                    | "stream"
                    | "history_error"
                    | "code"
                    | "limit"
                    | "remedy"
                    | "dedup_buffer_limit_bytes"
                    | "spill_configured"
                    | "deleted"
                    | "failed"
                    | "operator_action"
                    | "provider"
                    | "operation"
                    | "object"
                    | "storage_class"
                    | "stage"
                    | "attempt"
                    | "max_attempts"
                    | "worker_errors"
                    | "windows_left"
                    | "partitions_committed"
                    | "partitions_remaining"
                    | "field"
                    | "record_ordinal"
                    | "examined"
                    | "matching"
                    | "mismatching"
                    | "rows_with_nulled_values"
                    | "nulled_values"
                    | "nulled_in_other_fields"
                    | "coerced_values"
            ) || (eviction_event && EVICTION_EVENT_FIELDS.contains(&key.as_str()))
                || (beyond_event && key == "action")
                || (ignored_event && IGNORED_RESPONSE_FIELDS.contains(&key.as_str()))
                || (telemetry_event && TELEMETRY_EVENT_FIELDS.contains(&key.as_str()))
                || (enrich_stop && ENRICH_STOP_FIELDS.contains(&key.as_str()))
                || (definition_change && DEFINITION_CHANGE_FIELDS.contains(&key.as_str()))
        });
        if definition_change {
            project_definition_change(fields);
        }
        project_partition_warning(fields, "warning");
        project_error_fields(fields);
        project_relay_fields(fields);
        if let Some(reason) = etag_reason {
            fields.insert("reason".into(), reason);
        }
        // The one thing the event says about what the stream did: one of its three closed names.
        if beyond_event
            && !matches!(
                fields.get("action").and_then(serde_json::Value::as_str),
                Some("clamp" | "drop" | "fail")
            )
        {
            fields.remove("action");
        }
        project_partition_retry_fields(fields);
        return Some(event);
    }
    None
}

/// A definition-change event keeps its two versions as bounded printable names, its two digest
/// prefixes as hex, `cursor` as one of its closed words, and `changed_parts` as names of the
/// parts of the cursor's meaning, joined with `, `.
fn project_definition_change(fields: &mut serde_json::Map<String, serde_json::Value>) {
    for key in ["previous_manifest_version", "current_manifest_version"] {
        if fields.get(key).is_some_and(|value| {
            !value
                .as_str()
                .is_some_and(|text| is_plain_name(text, COLUMN_MAX_BYTES))
        }) {
            fields.remove(key);
        }
    }
    for key in ["previous_manifest_sha256", "current_manifest_sha256"] {
        if fields.get(key).is_some_and(|value| {
            !value.as_str().is_some_and(|text| {
                text.len() <= 12 && text.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
        }) {
            fields.remove(key);
        }
    }
    if fields.get("cursor").is_some_and(|value| {
        !matches!(
            value.as_str(),
            Some("unchanged" | "compatible" | "changed_continued" | "changed_restarted")
        )
    }) {
        fields.remove("cursor");
    }
    if fields.get("changed_parts").is_some_and(|value| {
        !value.as_str().is_some_and(|text| {
            text.is_empty()
                || text
                    .split(", ")
                    .all(|part| CURSOR_PART_NAMES.contains(&part) || part == "cursor")
        })
    }) {
        fields.remove("changed_parts");
    }
}

/// The names of a `history_error` object that leave the process: the failure class and three
/// counters.
const HISTORY_ERROR_FIELDS: [&str; 4] = [
    "failure",
    "segment_sequence",
    "segments_verified",
    "elapsed_ms",
];

/// The fields a forwarded event carries beyond those `project_error_fields` checks. Each value is
/// kept only in its closed shape: `code`, `provider`, `operation`, `storage_class`, `stage` and
/// `signal` as safe tokens, `limit` as a safe token or a count, `pointer` and `column` of an enrich
/// stop as bounded printable names,
/// counts as unsigned numbers, `spill_configured` as a flag, `object` and `stream` as a printable key, the
/// advice texts (`remedy`, `operator_action`, `warning`) as bounded printable ASCII, and
/// `history_error` as its failure class and counters. A value of another shape is dropped.
fn project_relay_fields(fields: &mut serde_json::Map<String, serde_json::Value>) {
    for key in [
        "code",
        "provider",
        "operation",
        "storage_class",
        "stage",
        "signal",
        "status_class",
        "position",
    ] {
        let valid = fields
            .get(key)
            .and_then(serde_json::Value::as_str)
            .is_some_and(runnel_core::sources::failure::is_safe_token);
        if !valid {
            fields.remove(key);
        }
    }
    // `limit` is a safe token on the budget events and a count on the enrich stop.
    if fields.get("limit").is_some_and(|value| {
        !(value.is_u64()
            || value
                .as_str()
                .is_some_and(runnel_core::sources::failure::is_safe_token))
    }) {
        fields.remove("limit");
    }
    if fields.get("field").is_some_and(|value| {
        !value
            .as_str()
            .is_some_and(|text| text.starts_with('/') && is_plain_name(text, POINTER_MAX_BYTES))
    }) {
        fields.remove("field");
    }
    if fields.get("pointer").is_some_and(|value| {
        !value
            .as_str()
            .is_some_and(|text| text.starts_with('/') && is_plain_name(text, POINTER_MAX_BYTES))
    }) {
        fields.remove("pointer");
    }
    if fields.get("column").is_some_and(|value| {
        !value
            .as_str()
            .is_some_and(|text| is_plain_name(text, COLUMN_MAX_BYTES))
    }) {
        fields.remove("column");
    }
    for key in [
        "dedup_buffer_limit_bytes",
        "count",
        "needed",
        "deleted",
        "failed",
        "attempt",
        "max_attempts",
        "worker_errors",
        "windows_left",
        "partitions_committed",
        "partitions_remaining",
        "record_ordinal",
        "examined",
        "matching",
        "mismatching",
        "rows_with_nulled_values",
        "nulled_values",
        "nulled_in_other_fields",
        "coerced_values",
        "unresolved",
        "oldest",
        "state_bytes",
        "limit_bytes",
        "failures",
        "items_lost",
        "dropped",
        "suppressed",
    ] {
        if fields.get(key).is_some_and(|value| !value.is_u64()) {
            fields.remove(key);
        }
    }
    if fields
        .get("spill_configured")
        .is_some_and(|value| !value.is_boolean())
    {
        fields.remove("spill_configured");
    }
    for key in ["object", "stream"] {
        if fields.get(key).is_some_and(|value| {
            !value
                .as_str()
                .is_some_and(runnel_core::sources::failure::is_forwardable_file_key)
        }) {
            fields.remove(key);
        }
    }
    for key in ["remedy", "operator_action", "warning"] {
        if fields
            .get(key)
            .is_some_and(|value| !value.as_str().is_some_and(is_advice_text))
        {
            fields.remove(key);
        }
    }
    if let Some(value) = fields.remove("history_error")
        && let serde_json::Value::Object(object) = value
    {
        let kept: serde_json::Map<String, serde_json::Value> = object
            .into_iter()
            .filter(|(name, value)| {
                HISTORY_ERROR_FIELDS.contains(&name.as_str())
                    && match name.as_str() {
                        "failure" => value
                            .as_str()
                            .is_some_and(runnel_core::sources::failure::is_safe_token),
                        _ => value.is_u64(),
                    }
            })
            .collect();
        if !kept.is_empty() {
            fields.insert("history_error".into(), serde_json::Value::Object(kept));
        }
    }
}

/// Whether `text` is 1 to `max` bytes of printable ASCII with no space, so a pointer or a column
/// name leaves as one token and nothing else does.
fn is_plain_name(text: &str, max: usize) -> bool {
    !text.is_empty() && text.len() <= max && text.bytes().all(|byte| byte.is_ascii_graphic())
}

/// Whether `text` may be forwarded as advice: 1 to [`ADVICE_TEXT_MAX_BYTES`] bytes, every byte
/// printable ASCII, so no control character, line break or non-ASCII text reaches a log.
fn is_advice_text(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= ADVICE_TEXT_MAX_BYTES
        && text.bytes().all(|byte| (0x20..=0x7e).contains(&byte))
}

/// Retry telemetry forwards only the closed counter names and unsigned counts, never partition
/// values or arbitrary fields a child might include alongside them.
fn project_partition_retry_fields(fields: &mut serde_json::Map<String, serde_json::Value>) {
    let Some(serde_json::Value::Object(mut report)) = fields.remove("partition_retries") else {
        return;
    };
    let dropped = report.remove("dropped");
    report.retain(|key, value| {
        matches!(
            key.as_str(),
            "retried" | "landed_late" | "owed" | "postponed" | "pending"
        ) && value.as_u64().is_some()
    });
    if let Some(serde_json::Value::Object(mut dropped)) = dropped {
        dropped.retain(|key, value| {
            matches!(key.as_str(), "retention" | "overflow" | "gone" | "disabled")
                && value.as_u64().is_some()
        });
        if !dropped.is_empty() {
            report.insert("dropped".into(), serde_json::Value::Object(dropped));
        }
    }
    fields.insert(
        "partition_retries".into(),
        serde_json::Value::Object(report),
    );
}

/// Reduces `http_error` and `error` to their forwarded keys, and keeps `component`, `step`,
/// `diagnostic`, `transport_kind` and `reason` only when they are closed safe tokens. `file_key`,
/// the key of the object a file-landing refusal names, is kept only when it is 1 to 256 bytes of
/// printable ASCII with no control character. Values of another shape are dropped.
fn project_error_fields(fields: &mut serde_json::Map<String, serde_json::Value>) {
    for (key, keep) in [
        ("http_error", &HTTP_ERROR_FIELDS[..]),
        ("error", &["kind", "retryable", "retry_class"][..]),
    ] {
        if let Some(serde_json::Value::Object(object)) = fields.remove(key) {
            let kept = object
                .into_iter()
                .filter(|(name, _)| keep.contains(&name.as_str()))
                .collect();
            fields.insert(key.into(), serde_json::Value::Object(kept));
        }
    }
    for key in [
        "component",
        "step",
        "diagnostic",
        "transport_kind",
        "reason",
    ] {
        let valid = fields
            .get(key)
            .and_then(serde_json::Value::as_str)
            .is_some_and(runnel_core::sources::failure::is_safe_token);
        if !valid {
            fields.remove(key);
        }
    }
    let forwardable_key = fields
        .get("file_key")
        .and_then(serde_json::Value::as_str)
        .is_some_and(runnel_core::sources::failure::is_forwardable_file_key);
    if !forwardable_key {
        fields.remove("file_key");
    }
}

pub(super) fn project_partition_warning(
    fields: &mut serde_json::Map<String, serde_json::Value>,
    warning_key: &str,
) {
    if fields
        .get("partition_states_evicted")
        .and_then(serde_json::Value::as_u64)
        .is_some_and(|count| count > 0)
    {
        fields.insert(
            warning_key.into(),
            serde_json::json!(runnel_core::execution::PARTITION_STATE_EVICTION_WARNING),
        );
    } else {
        fields.remove("partition_states_evicted");
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/serve/relay_tests.rs"]
mod tests;
