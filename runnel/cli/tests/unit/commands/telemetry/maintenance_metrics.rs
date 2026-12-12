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
fn a_pass_exports_its_counts_bytes_errors_and_duration_by_connection_only() {
    let exporter = record(&MaintenanceSummary {
        connection_id: "example-connection",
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
                .any(|(key, value)| key == "connection_id" && value == "example-connection"),
            "{name}"
        );
        assert!(
            attributes
                .iter()
                .all(|(key, _)| key == "connection_id" || key == "outcome"),
            "{name}: {attributes:?}"
        );
    }
}

#[test]
fn a_skipped_tick_counts_as_a_pass_and_records_no_work() {
    let exporter = record(&MaintenanceSummary {
        connection_id: "example-connection",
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
    assert_eq!(names, ["runnel.maintenance.passes"]);
}
