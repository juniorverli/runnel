use super::*;
use opentelemetry_sdk::{
    metrics::{
        InMemoryMetricExporter,
        data::{AggregatedMetrics, MetricData},
    },
    trace::InMemorySpanExporter,
};

#[test]
fn command_count_and_trace_use_bounded_operation_labels() {
    let metric_exporter = InMemoryMetricExporter::default();
    let span_exporter = InMemorySpanExporter::default();
    let traces = SdkTracerProvider::builder()
        .with_simple_exporter(span_exporter.clone())
        .build();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(metric_exporter.clone())
        .build();
    assert!(
        PROVIDERS
            .set(Providers::new("runnel-mcp", traces, metrics.clone()))
            .is_ok()
    );

    let operation = Operation::start(
        "runnel-mcp.tool.call",
        &[("tool.name", "run"), ("tool.effect", "writes_destination")],
    );
    operation.finish("cancelled");
    metrics.force_flush().unwrap();

    let batches = metric_exporter.get_finished_metrics().unwrap();
    let metric = batches[0]
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .next()
        .unwrap();
    assert_eq!(metric.name(), "runnel-mcp.commands");
    let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
        panic!("command counter")
    };
    let point = sum.data_points().next().unwrap();
    assert_eq!(point.value(), 1);
    assert_eq!(point.attributes().count(), 2);
    assert!(
        point
            .attributes()
            .any(|label| *label == KeyValue::new("outcome", "cancelled"))
    );
    let spans = span_exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].name, "runnel-mcp.tool.call");
    assert!(
        spans[0]
            .attributes
            .contains(&KeyValue::new("tool.name", "run"))
    );
    assert!(
        spans[0]
            .attributes
            .contains(&KeyValue::new("tool.effect", "writes_destination"))
    );
    assert!(
        spans[0]
            .attributes
            .contains(&KeyValue::new("outcome", "cancelled"))
    );

    // A call that finishes with closed details: they are span attributes and counter labels, and
    // the series without details keeps its two labels.
    let refused = Operation::start("runnel-mcp.tool.call", &[("tool.effect", "none")]);
    refused.finish_with(
        "failed",
        &[
            ("tool.name", "run"),
            ("refusal.code", "RNL-MCP-NOT-ALLOWED"),
        ],
    );
    metrics.force_flush().unwrap();
    let batches = metric_exporter.get_finished_metrics().unwrap();
    let metric = batches
        .last()
        .unwrap()
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .next()
        .unwrap();
    let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
        panic!("command counter")
    };
    let points: Vec<_> = sum.data_points().collect();
    assert_eq!(points.len(), 2);
    let detailed = points
        .iter()
        .find(|point| {
            point
                .attributes()
                .any(|label| *label == KeyValue::new("refusal.code", "RNL-MCP-NOT-ALLOWED"))
        })
        .expect("the series with details");
    assert_eq!(detailed.value(), 1);
    assert_eq!(detailed.attributes().count(), 4);
    assert!(
        detailed
            .attributes()
            .any(|label| *label == KeyValue::new("tool.name", "run"))
    );
    assert!(
        detailed
            .attributes()
            .any(|label| *label == KeyValue::new("outcome", "failed"))
    );
    assert!(points.iter().any(|point| point.attributes().count() == 2));
    let spans = span_exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 2);
    assert!(
        spans[1]
            .attributes
            .contains(&KeyValue::new("refusal.code", "RNL-MCP-NOT-ALLOWED"))
    );
    assert!(
        spans[1]
            .attributes
            .contains(&KeyValue::new("tool.name", "run"))
    );
    assert_eq!(spans[1].status, Status::error("failed"));

    // A start failure counts by its closed class and carries no other label.
    super::record_start_failure("validation");
    metrics.force_flush().unwrap();
    let batches = metric_exporter.get_finished_metrics().unwrap();
    let start_failures = batches
        .iter()
        .flat_map(|batch| batch.scope_metrics())
        .flat_map(|scope| scope.metrics())
        .find(|metric| metric.name() == "runnel-mcp.start_failures")
        .expect("the start failure counter was exported");
    let AggregatedMetrics::U64(MetricData::Sum(sum)) = start_failures.data() else {
        panic!("start failure counter")
    };
    // One series with its one closed label; the labels and the series count are in the message when
    // this fails, because the failure was seen once in a workspace run and not again.
    let series: Vec<_> = sum
        .data_points()
        .map(|point| {
            (
                point.value(),
                point.attributes().cloned().collect::<Vec<_>>(),
            )
        })
        .collect();
    assert_eq!(
        series,
        vec![(1, vec![KeyValue::new("class", "validation")])],
        "the start failure counter"
    );
    metrics.shutdown().unwrap();
}

#[test]
fn no_endpoint_starts_no_provider_exporter_or_worker() {
    let none = Signals {
        traces: None,
        metrics: None,
        logs: None,
    };
    assert!(
        ProcessTelemetry::start(&none, "runnel-test", "0")
            .logs
            .is_none()
    );
    // The log exporter is the one that holds a process-wide provider and a batch worker.
    let _ = LogExport::start(None, "runnel-test", "0");
    assert!(!super::super::logs::started());
}
