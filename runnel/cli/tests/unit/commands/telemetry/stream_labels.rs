use super::*;
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
use runnel_core::execution::FreshnessObserver;

fn registry(per_pipeline: usize, total: usize) -> Arc<Mutex<StreamRegistry>> {
    Arc::new(Mutex::new(StreamRegistry::with_limits(per_pipeline, total)))
}

fn metrics_over(
    provider: &SdkMeterProvider,
    labels: Arc<Mutex<StreamRegistry>>,
) -> Arc<RequestMetrics> {
    Arc::new(RequestMetrics::with_labels(
        &provider.meter("runnel"),
        labels,
    ))
}

/// The `runnel.http.requests` series as `(pipeline_id or "", stream)` with their counts.
fn request_series(
    exporter: &InMemoryMetricExporter,
) -> std::collections::BTreeMap<(String, String), u64> {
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
    sum.data_points()
        .map(|point| {
            let value = |key: &str| {
                point
                    .attributes()
                    .find(|attribute| attribute.key.as_str() == key)
                    .map(|attribute| attribute.value.as_str().into_owned())
                    .unwrap_or_default()
            };
            ((value("pipeline_id"), value("stream")), point.value())
        })
        .collect()
}

#[test]
fn stream_cardinality_keeps_the_first_32_of_a_pipeline_and_maps_the_33rd_to_other() {
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let labels = registry(32, 512);
    let observer = metrics_over(&metrics, labels.clone()).scoped("");
    let second_metrics = metrics_over(&metrics, labels);
    let second = second_metrics.scoped("");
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
    second_metrics.freshness_lag(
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
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let labels = registry(32, 512);
    let first = metrics_over(&metrics, labels.clone());
    let second_metrics = metrics_over(&metrics, labels);
    // The pipeline's streams are counted once, whichever instrument reports them.
    let second = second_metrics.scoped("example-pipeline");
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
    second_metrics.freshness_lag("example-pipeline", "overflow", Duration::from_secs(2));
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
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let observer = metrics_over(&metrics, registry(64, 512)).scoped("example-pipeline");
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
fn page_metrics_count_the_pages_of_each_stream() {
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let observer = metrics_over(&metrics, registry(64, 512)).scoped("example-pipeline");
    observer.pages_read("memos", 1);
    observer.pages_read("memos", 2);
    observer.pages_read("notes", 1);
    metrics.force_flush().unwrap();
    let exported = exporter.get_finished_metrics().unwrap();
    let metric = exported
        .last()
        .unwrap()
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .find(|metric| metric.name() == "runnel.pages")
        .expect("runnel.pages is exported");
    assert_eq!(metric.unit(), "{page}");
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
                    "pipeline_id=example-pipeline".to_owned(),
                    "stream=memos".to_owned()
                ],
                3
            ),
            (
                vec![
                    "pipeline_id=example-pipeline".to_owned(),
                    "stream=notes".to_owned()
                ],
                1
            ),
        ]
    );
}

#[test]
fn partition_retry_metrics_count_each_outcome_by_stream() {
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let observer = metrics_over(&metrics, registry(64, 512)).scoped("example-pipeline");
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
                    "pipeline_id=example-pipeline".to_owned(),
                    "stream=memos".to_owned()
                ],
                1
            ),
            (
                vec![
                    "outcome=landed_late".to_owned(),
                    "pipeline_id=example-pipeline".to_owned(),
                    "stream=memos".to_owned()
                ],
                3
            ),
            (
                vec![
                    "outcome=retried".to_owned(),
                    "pipeline_id=example-pipeline".to_owned(),
                    "stream=memos".to_owned()
                ],
                4
            ),
        ]
    );
}

#[test]
fn file_landing_signals_count_attempts_retries_and_the_files_that_stopped_the_run() {
    use runnel_core::file_download::{AttemptResult, FileStage, StorageClass};
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let observer = metrics_over(&metrics, registry(64, 512)).scoped("");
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
            ("pipeline_id", "example-pipeline"),
            ("stream", "memos"),
            ("status", "failed"),
            ("reason", "sink_storage")
        ]),
        1
    )));
    assert!(files.contains(&(
        labels(&[
            ("pipeline_id", "example-pipeline"),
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

#[test]
fn two_pipelines_with_forty_streams_each_keep_every_stream_and_their_own_pipeline_label() {
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    // The process registry's own caps: 64 streams a pipeline, 512 in all.
    let shared = metrics_over(&metrics, Arc::new(Mutex::new(StreamRegistry::default())));
    for pipeline in ["pipeline-a", "pipeline-b"] {
        let observer = shared.scoped(pipeline);
        for index in 0..40 {
            observer.attempt_finished(
                &format!("stream-{index}"),
                StatusClass::Success,
                Duration::ZERO,
            );
        }
    }
    metrics.force_flush().unwrap();
    let series = request_series(&exporter);
    assert_eq!(series.len(), 80);
    assert!(series.keys().all(|(_, stream)| stream != "other"));
    for pipeline in ["pipeline-a", "pipeline-b"] {
        assert_eq!(
            series.keys().filter(|(owner, _)| owner == pipeline).count(),
            40
        );
    }
}

#[test]
fn a_pipeline_past_its_cap_reports_other_and_does_not_take_the_streams_of_another() {
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let shared = metrics_over(&metrics, registry(3, 512));
    let wide = shared.scoped("wide");
    let narrow = shared.scoped("narrow");
    for index in 0..5 {
        wide.attempt_finished(&format!("w{index}"), StatusClass::Success, Duration::ZERO);
    }
    narrow.attempt_finished("n0", StatusClass::Success, Duration::ZERO);
    // A name seen before keeps its label after the cap is reached.
    wide.attempt_finished("w0", StatusClass::Success, Duration::ZERO);
    metrics.force_flush().unwrap();
    let series = request_series(&exporter);
    let key = |pipeline: &str, stream: &str| (pipeline.to_owned(), stream.to_owned());
    assert_eq!(series[&key("wide", "w0")], 2);
    assert_eq!(series[&key("wide", "other")], 2);
    assert_eq!(series[&key("narrow", "n0")], 1);
    assert!(!series.contains_key(&key("wide", "w3")));
    assert_eq!(series.len(), 5);
}

#[test]
fn the_hard_maximum_over_all_pipelines_reports_other_whatever_the_pipeline() {
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let shared = metrics_over(&metrics, registry(10, 4));
    for pipeline in ["first", "second", "third"] {
        let observer = shared.scoped(pipeline);
        for index in 0..2 {
            observer.attempt_finished(
                &format!("stream-{index}"),
                StatusClass::Success,
                Duration::ZERO,
            );
        }
    }
    metrics.force_flush().unwrap();
    let series = request_series(&exporter);
    let key = |pipeline: &str, stream: &str| (pipeline.to_owned(), stream.to_owned());
    // Four labels in all: `first` and `second` took them, so `third` has none left.
    assert_eq!(series[&key("first", "stream-1")], 1);
    assert_eq!(series[&key("second", "stream-1")], 1);
    assert_eq!(series[&key("third", "other")], 2);
    assert!(!series.contains_key(&key("third", "stream-0")));
}

#[test]
fn every_stream_series_of_a_scoped_observer_carries_the_pipeline_and_nothing_from_the_source() {
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let observer = metrics_over(&metrics, registry(64, 512)).scoped("example-pipeline");
    observer.attempt_finished("memos", StatusClass::Success, Duration::ZERO);
    observer.retry_scheduled("memos", RetryReason::Status, RetryAttempt::new(1));
    observer.backoff_waited("memos", Duration::from_secs(1));
    observer.files_landed("memos", "stored", 2);
    observer.file_bytes_stored("memos", 10);
    observer.partition_retries("memos", "retried", 1);
    metrics.force_flush().unwrap();
    let exported = exporter.get_finished_metrics().unwrap();
    let mut checked = 0;
    for metric in exported
        .last()
        .unwrap()
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
    {
        let attributes: Vec<Vec<KeyValue>> = match metric.data() {
            AggregatedMetrics::U64(MetricData::Sum(sum)) => sum
                .data_points()
                .map(|point| point.attributes().cloned().collect())
                .collect(),
            AggregatedMetrics::F64(MetricData::Histogram(histogram)) => histogram
                .data_points()
                .map(|point| point.attributes().cloned().collect())
                .collect(),
            other => panic!("unexpected aggregation {other:?}"),
        };
        for point in attributes {
            checked += 1;
            assert!(
                point
                    .iter()
                    .any(|attribute| attribute.key.as_str() == "pipeline_id"
                        && attribute.value.as_str() == "example-pipeline"),
                "{}: {point:?}",
                metric.name()
            );
        }
    }
    // requests, duration, retries, backoff, files, file bytes and partition retries.
    assert_eq!(checked, 7);
}
