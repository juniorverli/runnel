use super::*;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};

#[test]
fn stream_cardinality_keeps_first_32_and_maps_the_33rd_to_other() {
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    use opentelemetry::metrics::MeterProvider;
    let labels = Arc::new(Mutex::new(BTreeSet::new()));
    let observer = RequestMetrics::with_labels(&metrics.meter("runnel"), labels.clone());
    let second = RequestMetrics::with_labels(&metrics.meter("runnel"), labels);
    for index in 0..33 {
        observer.attempt_finished(
            &format!("cardinality-test-{index}"),
            StatusClass::Success,
            Duration::ZERO,
        );
    }
    second.attempt_finished("cardinality-test-0", StatusClass::Success, Duration::ZERO);
    second.retry_scheduled(
        "cardinality-test-32",
        RetryReason::Status,
        RetryAttempt::new(1),
    );
    second.backoff_waited("cardinality-test-32", Duration::from_secs(1));
    runnel_core::execution::FreshnessObserver::freshness_lag(
        &second,
        "example-pipeline",
        "cardinality-test-32",
        Duration::from_secs(2),
    );
    metrics.force_flush().unwrap();
    let exported = exporter.get_finished_metrics().unwrap();
    let metric = exported
        .last()
        .unwrap()
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .find(|metric| metric.name() == "runnel.http.requests")
        .unwrap();
    let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
        panic!("counter")
    };
    let labels: Vec<_> = sum
        .data_points()
        .map(|point| {
            let stream = point
                .attributes()
                .find(|attribute| attribute.key.as_str() == "stream")
                .unwrap()
                .value
                .as_str()
                .into_owned();
            (stream, point.value())
        })
        .collect();
    assert_eq!(labels.len(), 33);
    assert!(labels.contains(&("other".into(), 1)));
    assert!(labels.contains(&("cardinality-test-0".into(), 2)));
    assert!(
        !labels
            .iter()
            .any(|(stream, _)| stream == "cardinality-test-32")
    );
}

#[test]
fn all_stream_instruments_share_the_overflow_registry() {
    use opentelemetry::metrics::MeterProvider;
    use runnel_core::execution::FreshnessObserver;
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let labels = Arc::new(Mutex::new(BTreeSet::new()));
    let first = RequestMetrics::with_labels(&metrics.meter("runnel"), labels.clone());
    let second = RequestMetrics::with_labels(&metrics.meter("runnel"), labels);
    for index in 0..32 {
        first.freshness_lag(
            "example-pipeline",
            &format!("stream-{index}"),
            Duration::ZERO,
        );
    }
    second.attempt_finished("overflow", StatusClass::Success, Duration::ZERO);
    second.retry_scheduled("overflow", RetryReason::Status, RetryAttempt::new(1));
    second.backoff_waited("overflow", Duration::from_secs(1));
    second.freshness_lag("example-pipeline", "overflow", Duration::from_secs(2));
    metrics.force_flush().unwrap();
    let exported = exporter.get_finished_metrics().unwrap();
    for metric in exported
        .last()
        .unwrap()
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
    {
        let points: Vec<_> = match metric.data() {
            AggregatedMetrics::U64(MetricData::Sum(sum)) => sum
                .data_points()
                .map(|point| point.attributes().cloned().collect::<Vec<_>>())
                .collect(),
            AggregatedMetrics::F64(MetricData::Histogram(histogram)) => histogram
                .data_points()
                .map(|point| point.attributes().cloned().collect::<Vec<_>>())
                .collect(),
            AggregatedMetrics::F64(MetricData::Gauge(gauge)) => gauge
                .data_points()
                .map(|point| point.attributes().cloned().collect::<Vec<_>>())
                .collect(),
            other => panic!("unexpected aggregation {other:?}"),
        };
        assert!(
            points
                .iter()
                .any(|attributes| attributes
                    .iter()
                    .any(|attribute| attribute.key.as_str() == "stream"
                        && attribute.value.as_str() == "other")),
            "{}",
            metric.name()
        );
    }
}

#[test]
fn budget_group_metrics_count_requests_waits_and_wait_seconds_by_group_only() {
    use opentelemetry::metrics::MeterProvider;
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let observer = RequestMetrics::new(&metrics.meter("runnel"));
    observer.budget_group_request("example-group");
    observer.budget_group_request("example-group");
    observer.budget_group_waited("example-group", Duration::from_millis(1_500));
    metrics.force_flush().unwrap();
    let exported = exporter.get_finished_metrics().unwrap();
    let find = |name: &str| {
        exported
            .last()
            .unwrap()
            .scope_metrics()
            .flat_map(|scope| scope.metrics())
            .find(|metric| metric.name() == name)
            .unwrap_or_else(|| panic!("{name} is exported"))
            .data()
    };
    // Each point carries the group label and nothing else: no URL, stream or pipeline.
    let only_group = |attributes: Vec<KeyValue>| {
        assert_eq!(attributes.len(), 1, "{attributes:?}");
        assert_eq!(attributes[0].key.as_str(), "budget_group");
        assert_eq!(attributes[0].value.as_str(), "example-group");
    };
    for (name, expected) in [
        ("runnel.budget_group.requests", 2),
        ("runnel.budget_group.waits", 1),
    ] {
        let AggregatedMetrics::U64(MetricData::Sum(sum)) = find(name) else {
            panic!("{name} is a counter")
        };
        let point = sum.data_points().next().unwrap();
        assert_eq!(point.value(), expected, "{name}");
        only_group(point.attributes().cloned().collect());
    }
    let AggregatedMetrics::F64(MetricData::Sum(sum)) = find("runnel.budget_group.wait.duration")
    else {
        panic!("the wait duration is a counter")
    };
    let point = sum.data_points().next().unwrap();
    assert!((point.value() - 1.5).abs() < f64::EPSILON);
    only_group(point.attributes().cloned().collect());
}

#[test]
fn partition_retry_metrics_count_each_outcome_by_stream() {
    use opentelemetry::metrics::MeterProvider;
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let observer = RequestMetrics::with_labels(
        &metrics.meter("runnel"),
        Arc::new(Mutex::new(BTreeSet::new())),
    );
    observer.partition_retries("memos", "retried", 4);
    observer.partition_retries("memos", "landed_late", 2);
    observer.partition_retries("memos", "dropped_retention", 1);
    observer.partition_retries("memos", "landed_late", 1);
    metrics.force_flush().unwrap();
    let exported = exporter.get_finished_metrics().unwrap();
    let metric = exported
        .last()
        .unwrap()
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .find(|metric| metric.name() == "runnel.partition_retries")
        .expect("runnel.partition_retries is exported");
    let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
        panic!("counter")
    };
    let mut points = sum
        .data_points()
        .map(|point| {
            let mut attributes = point
                .attributes()
                .map(|attribute| format!("{}={}", attribute.key.as_str(), attribute.value.as_str()))
                .collect::<Vec<_>>();
            attributes.sort();
            (attributes, point.value())
        })
        .collect::<Vec<_>>();
    points.sort();
    assert_eq!(
        points,
        [
            (
                vec![
                    "outcome=dropped_retention".to_owned(),
                    "stream=memos".to_owned()
                ],
                1
            ),
            (
                vec!["outcome=landed_late".to_owned(), "stream=memos".to_owned()],
                3
            ),
            (
                vec!["outcome=retried".to_owned(), "stream=memos".to_owned()],
                4
            ),
        ]
    );
}

#[test]
fn file_landing_signals_count_attempts_retries_and_the_files_that_stopped_the_run() {
    use opentelemetry::metrics::MeterProvider;
    use runnel_core::file_download::{AttemptResult, FileStage, StorageClass};
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let observer = RequestMetrics::with_labels(
        &metrics.meter("runnel"),
        Arc::new(Mutex::new(BTreeSet::new())),
    );
    let signal = |signal| {
        observer.file_landing(&FileLandingEvent {
            pipeline_id: "example-pipeline",
            stream: "memos",
            // The key is never a label.
            file_key: Some("c1/r1.opus"),
            signal,
        });
    };
    for (stage, result) in [
        (FileStage::Upload, AttemptResult::Failed),
        (FileStage::Seal, AttemptResult::Retried),
        (FileStage::Seal, AttemptResult::Retried),
        (FileStage::Seal, AttemptResult::Ok),
    ] {
        signal(FileSignal::Attempt {
            stage,
            result,
            class: None,
        });
    }
    signal(FileSignal::Retry {
        stage: FileStage::Seal,
        class: StorageClass::RateLimited,
        attempt: 1,
        max_attempts: 4,
    });
    signal(FileSignal::Failed {
        reason: "sink_storage",
    });
    // A reason that is not a closed token never becomes a label.
    signal(FileSignal::Failed {
        reason: "free text with spaces",
    });
    metrics.force_flush().unwrap();
    let exported = exporter.get_finished_metrics().unwrap();
    let points = |name: &str| -> Vec<(Vec<(String, String)>, u64)> {
        let metric = exported
            .last()
            .unwrap()
            .scope_metrics()
            .flat_map(|scope| scope.metrics())
            .find(|metric| metric.name() == name)
            .unwrap_or_else(|| panic!("{name} is exported"));
        let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
            panic!("{name} is a counter")
        };
        sum.data_points()
            .map(|point| {
                let mut attributes: Vec<_> = point
                    .attributes()
                    .map(|attribute| {
                        (
                            attribute.key.as_str().to_owned(),
                            attribute.value.as_str().into_owned(),
                        )
                    })
                    .collect();
                attributes.sort();
                (attributes, point.value())
            })
            .collect()
    };
    let labels = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
        let mut labels: Vec<_> = pairs
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect();
        labels.sort();
        labels
    };
    let attempts = points("runnel.file.attempts");
    for (stage, result, count) in [
        ("upload", "failed", 1),
        ("seal", "retried", 2),
        ("seal", "ok", 1),
    ] {
        let expected = labels(&[
            ("pipeline_id", "example-pipeline"),
            ("stage", stage),
            ("result", result),
        ]);
        assert!(
            attempts.contains(&(expected, count)),
            "{stage} {result}: {attempts:?}"
        );
    }
    assert_eq!(attempts.len(), 3);
    assert_eq!(
        points("runnel.file.retries"),
        vec![(
            labels(&[
                ("pipeline_id", "example-pipeline"),
                ("stage", "seal"),
                ("storage_class", "rate_limited"),
            ]),
            1
        )]
    );
    let files = points("runnel.files");
    assert!(files.contains(&(
        labels(&[
            ("stream", "memos"),
            ("status", "failed"),
            ("reason", "sink_storage")
        ]),
        1
    )));
    assert!(files.contains(&(
        labels(&[
            ("stream", "memos"),
            ("status", "failed"),
            ("reason", "other")
        ]),
        1
    )));
    // No point carries the file's key or an error text.
    for (attributes, _) in points("runnel.file.attempts")
        .into_iter()
        .chain(points("runnel.file.retries"))
        .chain(files)
    {
        assert!(
            attributes
                .iter()
                .all(|(_, value)| !value.contains("opus") && !value.contains("spaces")),
            "{attributes:?}"
        );
    }
}
