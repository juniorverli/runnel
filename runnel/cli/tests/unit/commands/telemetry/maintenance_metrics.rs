use super::super::*;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
use std::time::Duration;

fn exported(exporter: &InMemoryMetricExporter, name: &str) -> (String, Vec<(String, String)>, f64) {
    let all = exporter.get_finished_metrics().unwrap();
    let metric = all
        .last()
        .unwrap()
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .find(|metric| metric.name() == name)
        .unwrap_or_else(|| panic!("{name} was not exported"));
    let unit = metric.unit().to_owned();
    match metric.data() {
        AggregatedMetrics::U64(MetricData::Sum(sum)) => {
            let point = sum.data_points().next().unwrap();
            let attributes = point
                .attributes()
                .map(|kv| (kv.key.to_string(), kv.value.to_string()))
                .collect();
            (unit, attributes, point.value() as f64)
        }
        AggregatedMetrics::F64(MetricData::Histogram(histogram)) => {
            let point = histogram.data_points().next().unwrap();
            let attributes = point
                .attributes()
                .map(|kv| (kv.key.to_string(), kv.value.to_string()))
                .collect();
            (unit, attributes, point.sum())
        }
        other => panic!("unexpected aggregation: {other:?}"),
    }
}

fn record(summary: &MaintenanceSummary<'_>) -> InMemoryMetricExporter {
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let telemetry = Telemetry::with_providers(Default::default(), metrics.clone());
    telemetry.record_maintenance(summary);
    metrics.force_flush().unwrap();
    exporter
}

#[test]
fn a_pass_exports_its_counts_bytes_errors_and_duration_by_pipeline_only() {
    let exporter = record(&MaintenanceSummary {
        pipeline_id: "example-pipeline",
        outcome: "completed",
        listed: 40,
        deleted: 7,
        deleted_bytes: 4096,
        errors: 2,
        duration: Duration::from_millis(1500),
    });
    for (name, unit, value) in [
        ("runnel.maintenance.objects.listed", "{object}", 40.0),
        ("runnel.maintenance.objects.deleted", "{object}", 7.0),
        ("runnel.maintenance.deleted.bytes", "By", 4096.0),
        ("runnel.maintenance.errors", "{error}", 2.0),
        ("runnel.maintenance.duration", "s", 1.5),
        ("runnel.maintenance.passes", "{pass}", 1.0),
    ] {
        let (actual_unit, attributes, actual) = exported(&exporter, name);
        assert_eq!((actual_unit.as_str(), actual), (unit, value), "{name}");
        assert!(
            attributes
                .iter()
                .any(|(key, value)| key == "pipeline_id" && value == "example-pipeline"),
            "{name}"
        );
        assert!(
            attributes
                .iter()
                .all(|(key, _)| key == "pipeline_id" || key == "outcome"),
            "{name}: {attributes:?}"
        );
    }
}

#[test]
fn a_skipped_tick_counts_as_a_pass_and_records_no_work() {
    let exporter = record(&MaintenanceSummary {
        pipeline_id: "example-pipeline",
        outcome: "skipped",
        listed: 0,
        deleted: 0,
        deleted_bytes: 0,
        errors: 0,
        duration: Duration::ZERO,
    });
    let (_, attributes, value) = exported(&exporter, "runnel.maintenance.passes");
    assert_eq!(value, 1.0);
    assert!(
        attributes
            .iter()
            .any(|(key, value)| key == "outcome" && value == "skipped")
    );
    let all = exporter.get_finished_metrics().unwrap();
    let names: Vec<_> = all
        .last()
        .unwrap()
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .map(|metric| metric.name().to_owned())
        .collect();
    assert_eq!(
        names
            .iter()
            .map(String::as_str)
            .collect::<std::collections::BTreeSet<_>>(),
        ["runnel.maintenance.passes", "runnel.maintenance.skipped"]
            .into_iter()
            .collect()
    );
}

#[test]
fn each_skipped_tick_counts_once_by_pipeline_and_a_pass_counts_none() {
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let telemetry = Telemetry::with_providers(Default::default(), metrics.clone());
    let tick = |outcome: &'static str| MaintenanceSummary {
        pipeline_id: "example-pipeline",
        outcome,
        listed: 0,
        deleted: 0,
        deleted_bytes: 0,
        errors: 0,
        duration: Duration::ZERO,
    };
    for outcome in ["skipped", "skipped", "completed", "skipped"] {
        telemetry.record_maintenance(&tick(outcome));
    }
    metrics.force_flush().unwrap();
    let (unit, attributes, value) = exported(&exporter, "runnel.maintenance.skipped");
    assert_eq!(unit, "{tick}");
    assert_eq!(value, 3.0);
    assert_eq!(
        attributes,
        [("pipeline_id".to_owned(), "example-pipeline".to_owned())]
    );
}

/// Every data point of one instrument: its attributes and its value.
fn points(exporter: &InMemoryMetricExporter, name: &str) -> Vec<(Vec<(String, String)>, f64)> {
    fn attributes<'a>(
        attributes: impl Iterator<Item = &'a opentelemetry::KeyValue>,
    ) -> Vec<(String, String)> {
        attributes
            .map(|kv| (kv.key.to_string(), kv.value.to_string()))
            .collect()
    }
    let all = exporter.get_finished_metrics().unwrap();
    let Some(metric) = all
        .last()
        .unwrap()
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .find(|metric| metric.name() == name)
    else {
        return Vec::new();
    };
    match metric.data() {
        AggregatedMetrics::U64(MetricData::Sum(sum)) => sum
            .data_points()
            .map(|point| (attributes(point.attributes()), point.value() as f64))
            .collect(),
        AggregatedMetrics::U64(MetricData::Gauge(gauge)) => gauge
            .data_points()
            .map(|point| (attributes(point.attributes()), point.value() as f64))
            .collect(),
        other => panic!("unexpected aggregation: {other:?}"),
    }
}

fn collector(
    collector: &'static str,
    outcome: &'static str,
    reason: Option<&'static str>,
) -> CollectorSummary {
    CollectorSummary {
        collector,
        outcome,
        reason,
        listed: 3,
        deleted: 0,
        began_after: Duration::ZERO,
        elapsed: Duration::ZERO,
    }
}

fn record_collectors(summary: &MaintenanceCollectors<'_>) -> InMemoryMetricExporter {
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let telemetry = Telemetry::with_providers(Default::default(), metrics.clone());
    telemetry.record_maintenance_collectors(summary);
    metrics.force_flush().unwrap();
    exporter
}

fn has(attributes: &[(String, String)], key: &str, value: &str) -> bool {
    attributes.iter().any(|(k, v)| k == key && v == value)
}

#[test]
fn a_failed_collector_counts_by_collector_and_reason_and_a_skipped_one_by_collector() {
    let collectors = [
        collector("staging", "failed", Some("history_deadline_exceeded")),
        collector("run_index", "not_attempted", Some("budget_exhausted")),
        collector("flat_parts", "completed", None),
        collector("files", "failed", Some("storage_failed")),
    ];
    let exporter = record_collectors(&MaintenanceCollectors {
        pipeline_id: "example-pipeline",
        collectors: &collectors,
        succeeded: false,
    });
    let failures = points(&exporter, "runnel.maintenance.collector.failures");
    assert_eq!(failures.len(), 2, "{failures:?}");
    for (collector, reason) in [
        ("staging", "history_deadline_exceeded"),
        ("files", "storage_failed"),
    ] {
        let (attributes, value) = failures
            .iter()
            .find(|(attributes, _)| has(attributes, "collector", collector))
            .unwrap_or_else(|| panic!("no failure series for {collector}"));
        assert_eq!(*value, 1.0);
        assert!(has(attributes, "reason", reason), "{attributes:?}");
        assert!(has(attributes, "pipeline_id", "example-pipeline"));
        assert_eq!(attributes.len(), 3, "only closed labels: {attributes:?}");
    }
    let skipped = points(&exporter, "runnel.maintenance.collector.not_attempted");
    assert_eq!(skipped.len(), 1, "{skipped:?}");
    assert!(has(&skipped[0].0, "collector", "run_index"));
    assert!(has(&skipped[0].0, "pipeline_id", "example-pipeline"));
    assert!(
        skipped[0].0.iter().all(|(key, _)| key != "reason"),
        "{skipped:?}"
    );
    assert!(
        points(&exporter, "runnel.maintenance.last_success").is_empty(),
        "a pass with a failure is not a success"
    );
}

#[test]
fn a_pass_that_ran_to_its_end_without_failure_sets_the_last_success_time() {
    let collectors = [collector("staging", "completed", None)];
    let before = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let exporter = record_collectors(&MaintenanceCollectors {
        pipeline_id: "example-pipeline",
        collectors: &collectors,
        succeeded: true,
    });
    let last = points(&exporter, "runnel.maintenance.last_success");
    assert_eq!(last.len(), 1, "{last:?}");
    assert!(has(&last[0].0, "pipeline_id", "example-pipeline"));
    assert_eq!(last[0].0.len(), 1);
    assert!(last[0].1 >= before as f64, "{last:?}");
    assert!(points(&exporter, "runnel.maintenance.collector.failures").is_empty());
}

#[test]
fn the_end_of_the_tick_thread_counts_by_reason() {
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let telemetry = Telemetry::with_providers(Default::default(), metrics.clone());
    telemetry.record_maintenance_ended("example-pipeline", "panic");
    telemetry.record_maintenance_ended("example-pipeline", "shutdown");
    metrics.force_flush().unwrap();
    let ended = points(&exporter, "runnel.maintenance.ended");
    assert_eq!(ended.len(), 2, "{ended:?}");
    for reason in ["panic", "shutdown"] {
        let (attributes, value) = ended
            .iter()
            .find(|(attributes, _)| has(attributes, "reason", reason))
            .unwrap_or_else(|| panic!("no series for {reason}"));
        assert_eq!(*value, 1.0);
        assert!(has(attributes, "pipeline_id", "example-pipeline"));
        assert_eq!(attributes.len(), 2);
    }
}

/// One collector as a pass measured it: when it began after the pass started and how long it ran.
fn timed_collector(
    collector: &'static str,
    outcome: &'static str,
    reason: Option<&'static str>,
    began_after: Duration,
    elapsed: Duration,
) -> CollectorSummary {
    CollectorSummary {
        began_after,
        elapsed,
        ..self::collector(collector, outcome, reason)
    }
}

/// The spans one pass exports, in the order the exporter finished them.
fn pass_spans(
    collectors: &[CollectorSummary],
    failed: bool,
) -> (
    std::time::SystemTime,
    Vec<opentelemetry_sdk::trace::SpanData>,
) {
    let spans = opentelemetry_sdk::trace::InMemorySpanExporter::default();
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_simple_exporter(spans.clone())
        .build();
    let telemetry = Telemetry::with_providers(provider, SdkMeterProvider::builder().build());
    let finished = std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_100);
    telemetry.record_maintenance_spans(&MaintenanceSpans {
        pipeline_id: "example-pipeline",
        outcome: if failed { "stopped" } else { "completed" },
        stopped_by: if failed { "error" } else { "none" },
        failed,
        finished,
        duration: Duration::from_secs(40),
        collectors,
    });
    (finished, spans.get_finished_spans().unwrap())
}

fn attribute(span: &opentelemetry_sdk::trace::SpanData, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|attribute| attribute.key.as_str() == key)
        .map(|attribute| attribute.value.to_string())
}

#[test]
fn a_pass_exports_one_span_with_one_child_per_collector_timed_inside_it() {
    let collectors = [
        timed_collector(
            "staging",
            "completed",
            None,
            Duration::ZERO,
            Duration::from_secs(25),
        ),
        timed_collector(
            "run_index",
            "completed",
            None,
            Duration::from_secs(25),
            Duration::from_secs(10),
        ),
    ];
    let (finished, spans) = pass_spans(&collectors, false);
    let pass: Vec<_> = spans
        .iter()
        .filter(|span| span.name == "runnel.maintenance.pass")
        .collect();
    assert_eq!(pass.len(), 1, "{spans:?}");
    let pass = pass[0];
    assert_eq!(pass.end_time, finished);
    assert_eq!(pass.start_time, finished - Duration::from_secs(40));
    assert!(!matches!(
        pass.status,
        opentelemetry::trace::Status::Error { .. }
    ));
    assert_eq!(
        attribute(pass, "pipeline_id").as_deref(),
        Some("example-pipeline")
    );
    assert_eq!(attribute(pass, "stopped_by").as_deref(), Some("none"));
    let children: Vec<_> = spans
        .iter()
        .filter(|span| span.name == "runnel.maintenance.collector")
        .collect();
    assert_eq!(children.len(), 2, "{spans:?}");
    for (child, name, offset, length) in [
        (children[0], "staging", 0, 25),
        (children[1], "run_index", 25, 10),
    ] {
        assert_eq!(child.parent_span_id, pass.span_context.span_id());
        assert_eq!(attribute(child, "collector").as_deref(), Some(name));
        assert_eq!(
            child.start_time,
            pass.start_time + Duration::from_secs(offset)
        );
        assert_eq!(
            child.end_time,
            child.start_time + Duration::from_secs(length)
        );
        assert!(child.start_time >= pass.start_time && child.end_time <= pass.end_time);
        assert!(!matches!(
            child.status,
            opentelemetry::trace::Status::Error { .. }
        ));
    }
}

#[test]
fn a_failed_collector_and_its_pass_end_with_error_status_and_the_closed_reason() {
    let collectors = [
        timed_collector(
            "staging",
            "failed",
            Some("history_deadline_exceeded"),
            Duration::ZERO,
            Duration::from_secs(30),
        ),
        timed_collector(
            "run_index",
            "not_attempted",
            Some("budget_exhausted"),
            Duration::from_secs(30),
            Duration::ZERO,
        ),
    ];
    let (_, spans) = pass_spans(&collectors, true);
    let find = |name: &str, collector: Option<&str>| {
        spans
            .iter()
            .find(|span| {
                span.name == name
                    && collector.is_none_or(|wanted| {
                        attribute(span, "collector").as_deref() == Some(wanted)
                    })
            })
            .unwrap_or_else(|| panic!("no {name} span: {spans:?}"))
    };
    let pass = find("runnel.maintenance.pass", None);
    assert!(matches!(
        pass.status,
        opentelemetry::trace::Status::Error { .. }
    ));
    assert_eq!(attribute(pass, "stopped_by").as_deref(), Some("error"));
    let failed = find("runnel.maintenance.collector", Some("staging"));
    assert!(matches!(
        failed.status,
        opentelemetry::trace::Status::Error { .. }
    ));
    assert_eq!(
        attribute(failed, "reason").as_deref(),
        Some("history_deadline_exceeded")
    );
    assert_eq!(attribute(failed, "outcome").as_deref(), Some("failed"));
    // A collector that never started is a zero-length span, not an error of its own.
    let skipped = find("runnel.maintenance.collector", Some("run_index"));
    assert_eq!(skipped.start_time, skipped.end_time);
    assert!(!matches!(
        skipped.status,
        opentelemetry::trace::Status::Error { .. }
    ));
    assert_eq!(
        attribute(skipped, "reason").as_deref(),
        Some("budget_exhausted")
    );
    // Nothing but closed names and counts: no object name, path or error text on any span.
    for span in &spans {
        for key in span
            .attributes
            .iter()
            .map(|attribute| attribute.key.as_str())
        {
            assert!(
                [
                    "pipeline_id",
                    "outcome",
                    "stopped_by",
                    "collector",
                    "listed",
                    "deleted",
                    "reason"
                ]
                .contains(&key),
                "unexpected attribute {key}"
            );
        }
    }
}
