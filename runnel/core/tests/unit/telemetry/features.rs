use super::*;
use crate::{
    quality::CheckStatus,
    schema_drift::{Change, Decision, DriftClass},
};
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::metrics::{
    InMemoryMetricExporter, SdkMeterProvider,
    data::{AggregatedMetrics, MetricData},
};

#[test]
fn feature_metrics_export_bounded_values() {
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let metrics = FeatureMetrics::new(&provider.meter("runnel"));
    let _guard = with_feature_metrics(Context::new(), Arc::new(metrics)).attach();

    streaming_commit(6, Duration::from_secs(2), Duration::from_secs(4));
    streaming_reconnect();
    repair_commit(2, 19);
    for (name, status) in [
        ("not_null", CheckStatus::Pass),
        ("min_records", CheckStatus::Warn),
        ("freshness", CheckStatus::Fail),
        ("arbitrary field name", CheckStatus::Fail),
    ] {
        quality_check(name, status);
    }
    let change = |class| Change {
        class,
        field: "sensitive field".into(),
        old_type: None,
        new_type: None,
    };
    schema_drift(&Decision {
        applied: vec![change(DriftClass::Additive)],
        refused: vec![change(DriftClass::Breaking)],
    });
    cdc_record("d", || Some(Duration::from_secs(3)));
    cdc_record("r", || None);
    provider.force_flush().unwrap();
    let batches = exporter.get_finished_metrics().unwrap();
    let metrics = batches[0]
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .map(|metric| (metric.name(), metric.data()))
        .collect::<std::collections::BTreeMap<_, _>>();
    for (name, value, points) in [
        ("runnel.streaming.batches", 1, 1),
        ("runnel.streaming.reconnects", 1, 1),
        ("runnel.repair.windows", 2, 1),
        ("runnel.repair.rows", 19, 1),
        ("runnel.quality.checks", 3, 3),
        ("runnel.schema.drift", 2, 2),
        ("runnel.cdc.records", 2, 2),
    ] {
        let AggregatedMetrics::U64(MetricData::Sum(data)) = metrics[name] else {
            panic!("{name}")
        };
        assert_eq!(data.data_points().count(), points, "{name}");
        assert_eq!(
            data.data_points().map(|point| point.value()).sum::<u64>(),
            value,
            "{name}"
        );
    }
    let AggregatedMetrics::U64(MetricData::Histogram(records)) =
        metrics["runnel.streaming.batch.records"]
    else {
        panic!("batch records")
    };
    assert_eq!(records.data_points().next().unwrap().sum(), 6);
    for (name, sum) in [
        ("runnel.streaming.batch.window.duration", 2.0),
        ("runnel.streaming.batch.commit.lag", 4.0),
        ("runnel.cdc.lag", 3.0),
    ] {
        let AggregatedMetrics::F64(MetricData::Histogram(data)) = metrics[name] else {
            panic!("{name}")
        };
        assert_eq!(data.data_points().count(), 1);
        assert_eq!(data.data_points().next().unwrap().sum(), sum);
    }
    let debug = format!("{metrics:?}");
    assert!(!debug.contains("sensitive field"));
    assert!(!debug.contains("arbitrary field name"));
}

#[test]
fn partition_state_evictions_count_by_closed_reason_and_pipeline() {
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let metrics = FeatureMetrics::new(&provider.meter("runnel"));
    let _guard = with_feature_metrics(Context::new(), Arc::new(metrics)).attach();

    partition_states_evicted("pipeline-a", 7, 3);
    partition_states_evicted("pipeline-a", 0, 2);
    partition_states_evicted("pipeline-b", 0, 0);
    provider.force_flush().unwrap();
    let batches = exporter.get_finished_metrics().unwrap();
    let metric = batches[0]
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .find(|metric| metric.name() == "runnel.partition_states.evicted")
        .expect("the counter is exported");
    let AggregatedMetrics::U64(MetricData::Sum(data)) = metric.data() else {
        panic!("counter")
    };
    let mut series = data
        .data_points()
        .map(|point| {
            let attribute = |name: &str| {
                point
                    .attributes()
                    .find(|attribute| attribute.key.as_str() == name)
                    .map(|attribute| attribute.value.to_string())
                    .unwrap()
            };
            (
                attribute("pipeline_id"),
                attribute("reason"),
                point.value(),
                point.attributes().count(),
            )
        })
        .collect::<Vec<_>>();
    series.sort();
    // A pipeline that evicted nothing has no series, and only the two closed reasons exist.
    assert_eq!(
        series,
        vec![
            ("pipeline-a".to_owned(), "oldest".to_owned(), 5, 2),
            ("pipeline-a".to_owned(), "unresolved".to_owned(), 7, 2),
        ]
    );
}

#[test]
fn secret_fetches_count_by_closed_class_and_nothing_else() {
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let metrics = FeatureMetrics::new(&provider.meter("runnel"));
    let _guard = with_feature_metrics(Context::new(), Arc::new(metrics)).attach();

    secret_fetch(None);
    secret_fetch(None);
    for class in SecretClass::ALL {
        secret_fetch(Some(class));
    }
    secret_fetch(Some(SecretClass::Denied));
    provider.force_flush().unwrap();
    let batches = exporter.get_finished_metrics().unwrap();
    let metric = batches[0]
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .find(|metric| metric.name() == "runnel.secret.fetches")
        .expect("the counter is exported");
    let AggregatedMetrics::U64(MetricData::Sum(data)) = metric.data() else {
        panic!("counter")
    };
    let mut series = data
        .data_points()
        .map(|point| {
            let labels = point
                .attributes()
                .map(|attribute| attribute.key.as_str().to_owned())
                .collect::<Vec<_>>();
            let class = point
                .attributes()
                .find(|attribute| attribute.key.as_str() == "class")
                .map(|attribute| attribute.value.to_string())
                .unwrap();
            (class, point.value(), labels)
        })
        .collect::<Vec<_>>();
    series.sort();
    // One label, `class`, with `ok` and the five closed failure classes; no reference or name.
    let class = |name: &str, value| (name.to_owned(), value, vec!["class".to_owned()]);
    assert_eq!(
        series,
        vec![
            class("deadline", 1),
            class("denied", 2),
            class("invalid", 1),
            class("not_found", 1),
            class("ok", 2),
            class("unavailable", 1),
        ]
    );
}

#[test]
fn secret_classes_and_rotation_stages_have_closed_names() {
    assert_eq!(
        SecretClass::ALL.map(SecretClass::as_str),
        ["denied", "not_found", "deadline", "unavailable", "invalid"]
    );
    assert_eq!(
        crate::execution::RotationStage::ALL.map(crate::execution::RotationStage::as_str),
        ["claim", "persist", "release"]
    );
}
