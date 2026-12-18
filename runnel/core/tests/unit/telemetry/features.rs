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
    // A replacing repair removed 5 rows and deleted 2 objects, and failed twice at a step and once
    // at a word outside the closed set, which counts nothing.
    repair_rows_removed(5);
    repair_objects_deleted(2);
    repair_replace_failure("commit");
    repair_replace_failure("delete");
    repair_replace_failure("a row value");
    repair_replace_kept();
    // Two partitions read, one with no live cursor: counted by outcome. A word outside the closed
    // set (a partition's own value, say) counts nothing.
    repair_partition("read");
    repair_partition("read");
    repair_partition("no_live_cursor");
    repair_partition("a partition value");
    for (name, status) in [
        ("not_null", CheckStatus::Pass),
        ("min_records", CheckStatus::Warn),
        ("freshness", CheckStatus::Fail),
        ("valid_records", CheckStatus::Warn),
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
    // 7 records matched, 2 did not, and 3 values were written as null: counted without a name.
    schema_validation(7, 2, 3);
    schema_validation(0, 0, 0);
    cdc_record("d", || Some(Duration::from_secs(3)));
    cdc_record("r", || None);
    // Three streams went on from another definition of them: two by their cursor's outcome, one
    // refused. A word outside the closed set counts nothing.
    definition_change("changed_continued");
    definition_change("changed_continued");
    definition_change("refused");
    definition_change("a stream name");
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
        ("runnel.repair.rows_removed", 5, 1),
        ("runnel.repair.objects_deleted", 2, 1),
        ("runnel.repair.replace.failures", 2, 2),
        ("runnel.repair.replace.kept", 1, 1),
        ("runnel.repair.partitions", 3, 2),
        ("runnel.quality.checks", 4, 4),
        ("runnel.schema.drift", 2, 2),
        ("runnel.schema.records", 9, 2),
        ("runnel.schema.field_changes", 3, 1),
        ("runnel.cdc.records", 2, 2),
        ("runnel.stream.definition_changes", 3, 2),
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
fn ignored_responses_count_by_closed_status_class_and_position() {
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let metrics = FeatureMetrics::new(&provider.meter("runnel"));
    let _guard = with_feature_metrics(Context::new(), Arc::new(metrics)).attach();

    responses_ignored("pipeline-a", "4xx", true, 4);
    responses_ignored("pipeline-a", "4xx", true, 1);
    responses_ignored("pipeline-a", "5xx", false, 1);
    responses_ignored("pipeline-a", "arbitrary text", true, 9);
    responses_ignored("pipeline-b", "4xx", true, 0);
    provider.force_flush().unwrap();
    let batches = exporter.get_finished_metrics().unwrap();
    let metric = batches[0]
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .find(|metric| metric.name() == "runnel.responses.ignored")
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
                attribute("status_class"),
                attribute("position"),
                point.value(),
                point.attributes().count(),
            )
        })
        .collect::<Vec<_>>();
    series.sort();
    // A class outside the closed list and a count of nothing leave no series.
    assert_eq!(
        series,
        vec![
            (
                "pipeline-a".to_owned(),
                "4xx".to_owned(),
                "first_page".to_owned(),
                5,
                3
            ),
            (
                "pipeline-a".to_owned(),
                "5xx".to_owned(),
                "later_page".to_owned(),
                1,
                3
            ),
        ]
    );
}

#[test]
fn feature_metrics_carry_the_pipeline_of_the_run_and_stay_apart_between_pipelines() {
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let metrics = Arc::new(FeatureMetrics::new(&provider.meter("runnel")));
    for (pipeline, batches) in [("pipeline-a", 2), ("pipeline-b", 1)] {
        let context = with_feature_metrics(Context::new(), Arc::clone(&metrics));
        let _guard = with_feature_pipeline(context, pipeline).attach();
        for _ in 0..batches {
            streaming_commit(3, Duration::from_secs(1), Duration::from_secs(1));
        }
        streaming_reconnect();
        repair_commit(1, 4);
        repair_partition("read");
        quality_check("not_null", CheckStatus::Pass);
        schema_drift(&Decision {
            applied: vec![],
            refused: vec![Change {
                class: DriftClass::Breaking,
                field: "sensitive field".into(),
                old_type: None,
                new_type: None,
            }],
        });
        cdc_record("c", || Some(Duration::from_secs(2)));
    }
    provider.force_flush().unwrap();
    let batches = exporter.get_finished_metrics().unwrap();
    let all = batches[0]
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .collect::<Vec<_>>();
    let pipelines = |name: &str| -> Vec<(String, usize)> {
        let metric = all
            .iter()
            .find(|metric| metric.name() == name)
            .unwrap_or_else(|| panic!("{name} is exported"));
        let attributes: Vec<Vec<(String, String)>> = match metric.data() {
            AggregatedMetrics::U64(MetricData::Sum(data)) => data
                .data_points()
                .map(|point| {
                    point
                        .attributes()
                        .map(|a| (a.key.as_str().to_owned(), a.value.to_string()))
                        .collect()
                })
                .collect(),
            AggregatedMetrics::U64(MetricData::Histogram(data)) => data
                .data_points()
                .map(|point| {
                    point
                        .attributes()
                        .map(|a| (a.key.as_str().to_owned(), a.value.to_string()))
                        .collect()
                })
                .collect(),
            AggregatedMetrics::F64(MetricData::Histogram(data)) => data
                .data_points()
                .map(|point| {
                    point
                        .attributes()
                        .map(|a| (a.key.as_str().to_owned(), a.value.to_string()))
                        .collect()
                })
                .collect(),
            other => panic!("unexpected aggregation {other:?}"),
        };
        let mut owners = attributes
            .iter()
            .map(|point| {
                let owner = point
                    .iter()
                    .find(|(key, _)| key == "pipeline_id")
                    .unwrap_or_else(|| panic!("{name} has no pipeline_id: {point:?}"));
                (owner.1.clone(), point.len())
            })
            .collect::<Vec<_>>();
        owners.sort();
        owners
    };
    // One series a pipeline, and no other label than the metric's own closed ones.
    for (name, own_labels) in [
        ("runnel.streaming.batches", 0),
        ("runnel.streaming.batch.records", 0),
        ("runnel.streaming.batch.window.duration", 0),
        ("runnel.streaming.batch.commit.lag", 0),
        ("runnel.streaming.reconnects", 0),
        ("runnel.repair.windows", 0),
        ("runnel.repair.rows", 0),
        ("runnel.repair.partitions", 1),
        ("runnel.quality.checks", 2),
        ("runnel.schema.drift", 2),
        ("runnel.cdc.records", 1),
        ("runnel.cdc.lag", 1),
    ] {
        assert_eq!(
            pipelines(name),
            vec![
                ("pipeline-a".to_owned(), 1 + own_labels),
                ("pipeline-b".to_owned(), 1 + own_labels)
            ],
            "{name}"
        );
    }
    let AggregatedMetrics::U64(MetricData::Sum(batches)) = all
        .iter()
        .find(|metric| metric.name() == "runnel.streaming.batches")
        .unwrap()
        .data()
    else {
        panic!("counter")
    };
    let mut counts = batches
        .data_points()
        .map(|point| point.value())
        .collect::<Vec<_>>();
    counts.sort();
    assert_eq!(counts, vec![1, 2]);
    let data = all.iter().map(|metric| metric.data()).collect::<Vec<_>>();
    assert!(!format!("{data:?}").contains("sensitive field"));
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
