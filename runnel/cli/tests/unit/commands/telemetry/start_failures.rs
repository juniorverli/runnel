use super::super::*;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};

#[test]
fn a_start_failure_counts_by_its_closed_class_only() {
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let telemetry = Telemetry::with_providers(Default::default(), metrics.clone());
    for class in ["validation", "validation", "arguments"] {
        telemetry.record_start_failure(class);
    }
    metrics.force_flush().unwrap();
    let batches = exporter.get_finished_metrics().unwrap();
    let metric = batches
        .last()
        .unwrap()
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .find(|metric| metric.name() == "runnel.start_failures")
        .expect("the start failure counter was exported");
    let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
        panic!("start failure counter")
    };
    let mut series: Vec<(String, usize, u64)> = sum
        .data_points()
        .map(|point| {
            let class = point
                .attributes()
                .find(|label| label.key.as_str() == "class")
                .map(|label| label.value.to_string())
                .expect("a class label");
            (class, point.attributes().count(), point.value())
        })
        .collect();
    series.sort();
    assert_eq!(
        series,
        vec![
            ("arguments".to_owned(), 1, 1),
            ("validation".to_owned(), 1, 2)
        ]
    );
}

#[test]
fn a_disabled_telemetry_counts_no_start_failure() {
    Telemetry::disabled().record_start_failure("other");
}
