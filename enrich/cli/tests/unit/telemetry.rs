use super::*;
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::metrics::{
    InMemoryMetricExporter, SdkMeterProvider,
    data::{AggregatedMetrics, MetricData},
};

#[test]
fn usage_metrics_distinguish_estimates_from_reported_usage() {
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let meter = provider.meter("runnel-enrich");
    record(&meter, "plan", 3, 10, 5, 0.125);
    record(&meter, "run", 2, 8, 3, 0.0625);
    provider.force_flush().unwrap();
    let batches = exporter.get_finished_metrics().unwrap();
    let metrics = batches[0]
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .map(|metric| (metric.name(), metric.data()))
        .collect::<std::collections::BTreeMap<_, _>>();

    for (name, value, count) in [("enrich.model.calls", 5, 2), ("enrich.model.tokens", 26, 4)] {
        let AggregatedMetrics::U64(MetricData::Sum(sum)) = metrics[name] else {
            panic!("{name}")
        };
        assert_eq!(sum.data_points().count(), count, "{name}");
        assert_eq!(
            sum.data_points().map(|point| point.value()).sum::<u64>(),
            value,
            "{name}"
        );
    }
    let AggregatedMetrics::F64(MetricData::Sum(sum)) = metrics["enrich.model.cost"] else {
        panic!("cost")
    };
    assert_eq!(sum.data_points().count(), 2);
    assert_eq!(
        sum.data_points().map(|point| point.value()).sum::<f64>(),
        0.1875
    );
    assert!(sum.data_points().any(|point| {
        point
            .attributes()
            .any(|label| *label == KeyValue::new("mode", "plan"))
    }));
    assert!(sum.data_points().any(|point| {
        point
            .attributes()
            .any(|label| *label == KeyValue::new("mode", "run"))
    }));
}
