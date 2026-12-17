use super::*;
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::metrics::{
    InMemoryMetricExporter, SdkMeterProvider,
    data::{AggregatedMetrics, MetricData},
};

/// One exported point: its labels, as key and value text, and its value (a sum, or a histogram's
/// sum) with its count.
type Point = (Vec<(String, String)>, f64, u64);

fn labels<'a>(attributes: impl Iterator<Item = &'a KeyValue>) -> Vec<(String, String)> {
    let mut labels: Vec<_> = attributes
        .map(|label| (label.key.to_string(), label.value.to_string()))
        .collect();
    labels.sort();
    labels
}

/// The points of the instrument `name` after `record` ran against an in-memory exporter, with its
/// unit.
fn exported(name: &str, record: impl FnOnce(&Meter)) -> Option<(String, Vec<Point>)> {
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    record(&provider.meter("runnel-transform"));
    provider.force_flush().unwrap();
    let batches = exporter.get_finished_metrics().unwrap();
    let metric = batches
        .iter()
        .flat_map(|batch| batch.scope_metrics())
        .flat_map(|scope| scope.metrics())
        .find(|metric| metric.name() == name)?;
    let points = match metric.data() {
        AggregatedMetrics::U64(MetricData::Sum(sum)) => sum
            .data_points()
            .map(|point| (labels(point.attributes()), point.value() as f64, 1))
            .collect(),
        AggregatedMetrics::F64(MetricData::Histogram(histogram)) => histogram
            .data_points()
            .map(|point| (labels(point.attributes()), point.sum(), point.count()))
            .collect(),
        other => panic!("unexpected aggregation for {name}: {other:?}"),
    };
    Some((metric.unit().to_owned(), points))
}

fn pair(key: &str, value: &str) -> (String, String) {
    (key.to_owned(), value.to_owned())
}

#[test]
fn a_run_exports_its_records_and_duration_by_pipeline_and_outcome_only() {
    let record = |meter: &Meter| {
        record_run(
            meter,
            "orders",
            "succeeded",
            120,
            Duration::from_millis(1500),
        );
        record_run(meter, "orders", "succeeded", 30, Duration::from_millis(500));
        record_run(meter, "orders", "failed", 5, Duration::from_millis(250));
    };
    let (unit, points) = exported("transform.run.records", record).unwrap();
    assert_eq!(unit, "{record}");
    assert_eq!(points.len(), 2, "one series per outcome: {points:?}");
    for (labels, value, _) in &points {
        assert_eq!(labels.len(), 2, "only pipeline_id and outcome: {labels:?}");
        assert_eq!(labels[0], pair("outcome", &labels[0].1));
        assert_eq!(labels[1], pair("pipeline_id", "orders"));
        match labels[0].1.as_str() {
            "succeeded" => assert_eq!(*value, 150.0),
            "failed" => assert_eq!(*value, 5.0),
            other => panic!("outcome {other}"),
        }
    }

    let (unit, points) = exported("transform.run.duration", record).unwrap();
    assert_eq!(unit, "s");
    assert_eq!(points.len(), 2);
    let succeeded = points
        .iter()
        .find(|(labels, _, _)| labels.contains(&pair("outcome", "succeeded")))
        .unwrap();
    assert_eq!(succeeded.2, 2, "two runs");
    assert!((succeeded.1 - 2.0).abs() < 1e-9, "{}", succeeded.1);
    assert!(
        succeeded.0.contains(&pair("pipeline_id", "orders")),
        "{succeeded:?}"
    );
}

#[test]
fn an_outcome_outside_the_closed_set_is_counted_as_unknown() {
    for outcome in RUN_OUTCOMES {
        assert_eq!(closed_outcome(outcome), outcome);
    }
    for outcome in ["", "canary-outcome", "SUCCEEDED", "commit_failed"] {
        assert_eq!(closed_outcome(outcome), "unknown", "{outcome:?}");
    }
    let (_, points) = exported("transform.run.records", |meter| {
        record_run(
            meter,
            "orders",
            closed_outcome("canary-outcome"),
            1,
            Duration::ZERO,
        );
    })
    .unwrap();
    assert!(points[0].0.contains(&pair("outcome", "unknown")));
    assert!(!format!("{points:?}").contains("canary"), "{points:?}");
}

#[test]
fn a_rejection_is_counted_by_its_closed_reason_alone() {
    let (unit, points) = exported("transform.serve.rejections", |meter| {
        for reason in REJECTION_REASONS {
            record_rejection(meter, reason);
        }
        record_rejection(meter, "token_rejected");
    })
    .unwrap();
    assert_eq!(unit, "{request}");
    assert_eq!(points.len(), REJECTION_REASONS.len());
    for (labels, value, _) in &points {
        assert_eq!(labels.len(), 1, "{labels:?}");
        assert_eq!(labels[0].0, "reason");
        assert!(REJECTION_REASONS.contains(&labels[0].1.as_str()));
        let expected = if labels[0].1 == "token_rejected" {
            2.0
        } else {
            1.0
        };
        assert_eq!(*value, expected, "{labels:?}");
    }
}

#[test]
fn a_receive_failure_is_counted_without_a_label() {
    let (unit, points) = exported("transform.serve.receive_failures", |meter| {
        record_receive_failure(meter);
    })
    .unwrap();
    assert_eq!(unit, "{failure}");
    assert_eq!(points.len(), 1);
    assert!(points[0].0.is_empty(), "{:?}", points[0].0);
    assert_eq!(points[0].1, 1.0);
}

#[test]
fn without_a_provider_the_public_functions_do_nothing() {
    // No process telemetry is started in a unit test, so `meter()` is `None`.
    run_finished("orders", "succeeded", 1, Duration::ZERO);
    rejected("invalid_body");
    receive_failed();
}
