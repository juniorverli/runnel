use super::*;
use opentelemetry::trace::{TraceContextExt, Tracer, TracerProvider};
use opentelemetry_sdk::logs::InMemoryLogExporter;

#[test]
fn formatted_event_preserves_context_and_excludes_the_masked_message() {
    let exporter = InMemoryLogExporter::default();
    let provider = SdkLoggerProvider::builder()
        .with_simple_exporter(RedactedExporter(exporter.clone()))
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
