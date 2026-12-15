use super::*;
use crate::execution::ExecutionError;
use opentelemetry::KeyValue;
use opentelemetry::trace::{SpanKind, Status, TracerProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};

#[test]
fn stream_effects_export_safe_attributes_and_keep_the_run_parent() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let tracer = provider.tracer("runnel-core-test");
    let context = Context::new().with_span(tracer.start("run"));
    let parent = context.span().span_context().clone();
    let context = with_phase_tracer(context, BoxedTracer::new(Box::new(tracer)));
    let _guard = context.attach();

    assert_eq!(
        request("items", "GET", || Ok(200), |status| *status),
        Ok(200)
    );
    assert_eq!(
        request::<()>("items", "POST", || Err(ExecutionError::Http), |_| 200),
        Err(ExecutionError::Http)
    );
    assert_eq!(
        request("events", "GET", || Ok(503), |status| *status),
        Ok(503)
    );
    assert_eq!(sink_write("items", 12, || Ok::<_, ()>(())), Ok(()));
    assert_eq!(
        sink_write("events", 2, || Err::<(), _>("private")),
        Err("private")
    );
    assert_eq!(Context::current().span().span_context(), &parent);

    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 5);
    for span in &spans {
        assert_eq!(span.parent_span_id, parent.span_id());
        assert_eq!(span.span_context.trace_id(), parent.trace_id());
    }
    assert_eq!(spans[0].name, "runnel.request");
    assert_eq!(spans[0].span_kind, SpanKind::Client);
    assert_eq!(spans[0].status, Status::Unset);
    assert_eq!(
        spans[0].attributes,
        [
            KeyValue::new("runnel.stream", "items"),
            KeyValue::new("http.request.method", "GET"),
            KeyValue::new("http.response.status_code", 200_i64),
        ]
    );
    assert_eq!(spans[1].attributes.len(), 2);
    assert_eq!(spans[1].status, Status::error(""));
    assert_eq!(spans[2].status, Status::error(""));
    assert_eq!(spans[3].name, "runnel.sink.write");
    assert_eq!(spans[3].status, Status::Unset);
    assert_eq!(
        spans[3].attributes,
        [
            KeyValue::new("runnel.stream", "items"),
            KeyValue::new("runnel.record_count", 12_i64),
        ]
    );
    assert_eq!(spans[4].status, Status::error(""));
}

#[test]
fn effects_work_without_a_run_context() {
    let _guard = Context::new().attach();
    assert!(Phase::start("runnel.extract").0.is_none());
    assert_eq!(
        request("items", "GET", || Ok(200), |status| *status),
        Ok(200)
    );
    assert_eq!(sink_write("items", 1, || Ok::<_, ()>(42)), Ok(42));
}

#[test]
fn the_claim_extract_and_commit_phases_end_with_error_status_only_on_failure() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let tracer = provider.tracer("runnel-core-test");
    let context = Context::new().with_span(tracer.start("run"));
    let context = with_phase_tracer(context, BoxedTracer::new(Box::new(tracer)));
    let _guard = context.attach();

    for (name, failed) in [
        ("runnel.claim", false),
        ("runnel.claim", true),
        ("runnel.extract", false),
        ("runnel.extract", true),
        ("runnel.commit", false),
        ("runnel.commit", true),
    ] {
        Phase::start(name).finish(failed);
    }
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 6);
    for (index, span) in spans.iter().enumerate() {
        let failed = index % 2 == 1;
        assert_eq!(
            span.status,
            if failed {
                Status::error("")
            } else {
                Status::Unset
            },
            "{} #{index}",
            span.name
        );
    }
    assert_eq!(
        spans.iter().map(|span| &*span.name).collect::<Vec<_>>(),
        [
            "runnel.claim",
            "runnel.claim",
            "runnel.extract",
            "runnel.extract",
            "runnel.commit",
            "runnel.commit"
        ]
    );
}
