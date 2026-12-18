use super::*;
use opentelemetry::trace::{TraceContextExt, Tracer, TracerProvider};
use opentelemetry_sdk::logs::InMemoryLogExporter;

#[test]
fn formatted_event_preserves_context_and_excludes_the_masked_message() {
    let exporter = InMemoryLogExporter::default();
    let provider = SdkLoggerProvider::builder()
        .with_simple_exporter(RedactedExporter::new(exporter.clone()))
        .build();
    let traces = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
    let context = opentelemetry::Context::new().with_span(traces.tracer("test").start("command"));
    let _guard = context.clone().attach();
    let event = crate::log::format_event(&serde_json::json!({
        "event": "runnel_run_terminal",
        "severity": "ERROR",
        "message": "secret message never written to stderr",
        "records": 42,
        "masked": "[redacted]",
    }));
    emit(&provider.logger("test"), &event);
    let logs = exporter.get_emitted_logs().unwrap();
    let [log] = logs.as_slice() else {
        panic!("expected one log record")
    };
    assert_eq!(log.record.severity_number(), Some(Severity::Error));
    let span = context.span();
    let ids = span.span_context();
    let exported_ids = log.record.trace_context().unwrap();
    assert_eq!(exported_ids.trace_id, ids.trace_id());
    assert_eq!(exported_ids.span_id, ids.span_id());
    assert_eq!(log.record.body(), Some(&any_value(&event)));
    assert!(!format!("{log:?}").contains("secret message"));
}

#[test]
fn exported_event_drops_record_values_and_echoed_headers() {
    let newest = "2031-04-05T06:07:08.000009Z";
    let event = serde_json::json!({
        "severity": "ERROR",
        "event": "runnel_quality_checks",
        "http_error": {
            "status": 503,
            "category": "server",
            "action": "retry",
            "attempts": 3,
            "retry_exhausted": true,
            "stop_reason": "retries_exhausted",
            "request_id": "synthetic-credential-0123",
        },
        "quality": {"results": [{
            "check": "freshness",
            "observed": {
                "records": 4,
                "newest": newest,
                "age_seconds": 12,
                "unreadable_values": 0,
            },
            "expected": {"field": "updated_at", "max_age_seconds": 60},
        }]},
    });
    let exported = exportable(&event);
    let text = exported.to_string();
    assert!(!text.contains("synthetic-credential-0123"), "{text}");
    assert!(!text.contains(newest), "{text}");
    assert_eq!(exported["http_error"]["status"], 503);
    assert_eq!(exported["http_error"]["stop_reason"], "retries_exhausted");
    let observed = &exported["quality"]["results"][0]["observed"];
    assert_eq!(observed["records"], 4);
    assert_eq!(observed["age_seconds"], 12);
    assert_eq!(
        exported["quality"]["results"][0]["expected"]["field"],
        "updated_at"
    );
    // The event the local line carries is unchanged.
    assert_eq!(event["quality"]["results"][0]["observed"]["newest"], newest);
}

/// The one record the in-memory exporter received for `event`.
fn exported_record(event: &Value) -> opentelemetry_sdk::logs::SdkLogRecord {
    let exporter = InMemoryLogExporter::default();
    let provider = SdkLoggerProvider::builder()
        .with_simple_exporter(RedactedExporter::new(exporter.clone()))
        .build();
    emit(&provider.logger("test"), &exportable(event));
    let mut logs = exporter.get_emitted_logs().unwrap();
    assert_eq!(logs.len(), 1, "expected one log record");
    logs.remove(0).record
}

fn attribute(record: &opentelemetry_sdk::logs::SdkLogRecord, key: &str) -> Option<AnyValue> {
    record
        .attributes_iter()
        .find(|(name, _)| name.as_str() == key)
        .map(|(_, value)| value.clone())
}

fn failed_lifecycle_event(file_key: Option<String>) -> Value {
    let failure = runnel_core::sources::failure::StepFailure {
        component: "sink",
        step: "file_land",
        code: "RNL-FILES-WRITE-FAILED".to_owned(),
        reason: Some("sink_deadline"),
        file_key,
        storage_class: None,
        worker_errors: 0,
        record: None,
    };
    let mut event = crate::result::run_lifecycle_event(
        "orders-sync",
        "source-digest",
        "stream-digest",
        "run-7a1b",
        "invocation-1",
        None,
        "run",
        "failed",
        Some("execution_failed"),
        None,
        None,
        None,
        Some(&failure),
    );
    event["stream"] = serde_json::json!("orders");
    crate::log::format_event(&event)
}

#[test]
fn a_failed_lifecycle_event_exports_its_closed_fields_as_attributes() {
    let event = failed_lifecycle_event(Some("c1/part-0001.csv".to_owned()));
    let record = exported_record(&event);
    assert_eq!(record.event_name(), Some("runnel_run_lifecycle"));
    for (key, expected) in [
        ("event", "runnel_run_lifecycle"),
        ("reason", "sink_deadline"),
        ("error_code", "execution_failed"),
        ("pipeline_id", "orders-sync"),
        ("run_id", "run-7a1b"),
        ("stream", "orders"),
        ("file_key", "c1/part-0001.csv"),
        ("step", "file_land"),
        ("component", "sink"),
    ] {
        assert_eq!(
            attribute(&record, key),
            Some(AnyValue::from(expected)),
            "{key}"
        );
    }
    // The body stays the whole event.
    assert_eq!(record.body(), Some(&any_value(&event)));
}

#[test]
fn trace_and_span_ids_are_attributes_when_the_event_carries_them() {
    let traces = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
    let context = opentelemetry::Context::new().with_span(traces.tracer("test").start("command"));
    let _guard = context.clone().attach();
    let event = failed_lifecycle_event(None);
    let record = exported_record(&event);
    let ids = context.span().span_context().clone();
    assert_eq!(
        attribute(&record, "trace_id"),
        Some(AnyValue::from(ids.trace_id().to_string()))
    );
    assert_eq!(
        attribute(&record, "span_id"),
        Some(AnyValue::from(ids.span_id().to_string()))
    );
}

#[test]
fn a_null_field_has_no_attribute_and_stays_null_in_the_body() {
    let event = serde_json::json!({
        "severity": "INFO",
        "event": "runnel_example",
        "reason": null,
        "error_code": null,
        "run_id": "run-1",
    });
    let record = exported_record(&event);
    assert_eq!(attribute(&record, "reason"), None);
    assert_eq!(attribute(&record, "error_code"), None);
    assert_eq!(attribute(&record, "pipeline_id"), None);
    assert_eq!(attribute(&record, "run_id"), Some(AnyValue::from("run-1")));
    assert_eq!(record.body(), Some(&any_value(&event)));
}

#[test]
fn a_file_key_over_256_bytes_has_no_attribute_and_the_event_is_exported_whole() {
    let long = "k".repeat(300);
    let event = failed_lifecycle_event(Some(long.clone()));
    let record = exported_record(&event);
    assert_eq!(attribute(&record, "file_key"), None);
    assert_eq!(
        attribute(&record, "reason"),
        Some(AnyValue::from("sink_deadline"))
    );
    assert_eq!(record.body(), Some(&any_value(&event)));
    // A key of exactly 256 bytes keeps its attribute.
    let limit = "k".repeat(256);
    let kept = exported_record(&failed_lifecycle_event(Some(limit.clone())));
    assert_eq!(attribute(&kept, "file_key"), Some(AnyValue::from(limit)));
}

#[test]
fn a_quality_event_keeps_its_redaction_beside_the_attributes() {
    let newest = "2031-04-05T06:07:08.000009Z";
    let event = serde_json::json!({
        "severity": "WARNING",
        "event": "runnel_quality_checks",
        "run_id": "run-9",
        "pipeline_id": "orders-sync",
        "quality": {"results": [{
            "check": "freshness",
            "observed": {"records": 4, "newest": newest, "age_seconds": 12},
        }]},
    });
    let record = exported_record(&event);
    assert_eq!(attribute(&record, "run_id"), Some(AnyValue::from("run-9")));
    assert!(!format!("{record:?}").contains(newest));
}

#[test]
fn an_event_name_is_kept_once_and_an_odd_name_is_only_an_attribute() {
    assert_eq!(static_event_name("runnel_example"), Some("runnel_example"));
    assert_eq!(
        static_event_name("runnel_example").unwrap().as_ptr(),
        static_event_name("runnel_example").unwrap().as_ptr(),
    );
    assert_eq!(static_event_name(""), None);
    assert_eq!(static_event_name("has space"), None);
    assert_eq!(static_event_name(&"n".repeat(129)), None);
}
