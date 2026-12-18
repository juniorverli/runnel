use super::super::*;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
use runnel_core::execution::{
    RequestPurpose, RetryAttempt, RetryReason, StatusClass, TransportCause,
};
use std::collections::BTreeSet;
use std::time::Duration;

#[test]
fn request_metrics_export_units_attributes_and_backoff_buckets() {
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let telemetry = Telemetry::with_providers(Default::default(), metrics.clone());
    let observer = telemetry.request_observer_for("example-pipeline").unwrap();
    observer.attempt_finished(
        "items",
        StatusClass::ClientError,
        Duration::from_millis(250),
    );
    observer.retry_scheduled("items", RetryReason::RetryAfter, RetryAttempt::new(1));
    observer.backoff_waited("items", Duration::from_secs(3));
    metrics.force_flush().unwrap();
    let exported = exporter.get_finished_metrics().unwrap();
    let all: Vec<_> = exported
        .last()
        .unwrap()
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .collect();
    for (name, unit, labels) in [
        (
            "runnel.http.requests",
            "{request}",
            vec![
                ("pipeline_id", "example-pipeline"),
                ("stream", "items"),
                ("status_class", "4xx"),
            ],
        ),
        (
            "runnel.http.retries",
            "{request}",
            vec![
                ("pipeline_id", "example-pipeline"),
                ("stream", "items"),
                ("reason", "retry_after"),
            ],
        ),
        (
            "runnel.http.backoff.seconds",
            "s",
            vec![("pipeline_id", "example-pipeline"), ("stream", "items")],
        ),
        (
            "runnel.http.request.duration",
            "s",
            vec![
                ("pipeline_id", "example-pipeline"),
                ("stream", "items"),
                ("status_class", "4xx"),
            ],
        ),
    ] {
        let metric = all.iter().find(|metric| metric.name() == name).unwrap();
        assert_eq!(metric.unit(), unit);
        assert!(!metric.description().is_empty());
        let attributes: Vec<_> = match metric.data() {
            AggregatedMetrics::U64(MetricData::Sum(sum)) => {
                let point = sum.data_points().next().unwrap();
                assert_eq!(point.value(), 1);
                point.attributes().cloned().collect()
            }
            AggregatedMetrics::F64(MetricData::Histogram(histogram)) => {
                let point = histogram.data_points().next().unwrap();
                assert_eq!(point.count(), 1);
                assert_eq!(
                    point.sum(),
                    if name.ends_with("seconds") { 3.0 } else { 0.25 }
                );
                if name.ends_with("seconds") {
                    assert_eq!(
                        point.bounds().collect::<Vec<_>>(),
                        vec![0.1, 0.5, 1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 60.0]
                    );
                }
                point.attributes().cloned().collect()
            }
            other => panic!("unexpected aggregation: {other:?}"),
        };
        assert_eq!(attributes.len(), labels.len());
        for (key, value) in labels {
            assert!(attributes.iter().any(
                |attribute| attribute.key.as_str() == key && attribute.value.as_str() == value
            ));
        }
    }
}

/// The attributes of each point of a counter or a histogram, as sorted `(key, value)` pairs.
fn point_attributes(
    metric: &opentelemetry_sdk::metrics::data::Metric,
) -> BTreeSet<Vec<(String, String)>> {
    let sets: Vec<Vec<(String, String)>> = match metric.data() {
        AggregatedMetrics::U64(MetricData::Sum(sum)) => sum
            .data_points()
            .map(|point| {
                assert_eq!(point.value(), 1);
                point
                    .attributes()
                    .map(|a| (a.key.to_string(), a.value.as_str().to_string()))
                    .collect()
            })
            .collect(),
        AggregatedMetrics::F64(MetricData::Histogram(histogram)) => histogram
            .data_points()
            .map(|point| {
                assert_eq!(point.count(), 1);
                point
                    .attributes()
                    .map(|a| (a.key.to_string(), a.value.as_str().to_string()))
                    .collect()
            })
            .collect(),
        other => panic!("unexpected aggregation: {other:?}"),
    };
    sets.into_iter()
        .map(|mut set| {
            set.sort();
            set
        })
        .collect()
}

#[test]
fn file_download_and_token_attempts_join_the_request_series_apart_by_purpose() {
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let telemetry = Telemetry::with_providers(Default::default(), metrics.clone());
    let observer = telemetry.request_observer_for("example-pipeline").unwrap();
    observer.auxiliary_attempt_finished(
        RequestPurpose::FileDownload,
        Some("items"),
        StatusClass::Success,
        Duration::from_millis(120),
    );
    observer.auxiliary_attempt_finished(
        RequestPurpose::TokenEndpoint,
        None,
        StatusClass::ServerError,
        Duration::from_millis(40),
    );
    metrics.force_flush().unwrap();
    let exported = exporter.get_finished_metrics().unwrap();
    let all: Vec<_> = exported
        .last()
        .unwrap()
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .collect();
    let pair = |key: &str, value: &str| (key.to_owned(), value.to_owned());
    let expected = BTreeSet::from([
        vec![
            pair("pipeline_id", "example-pipeline"),
            pair("purpose", "file_download"),
            pair("status_class", "2xx"),
            pair("stream", "items"),
        ],
        vec![
            pair("pipeline_id", "example-pipeline"),
            pair("purpose", "token_endpoint"),
            pair("status_class", "5xx"),
        ],
    ]);
    for name in ["runnel.http.requests", "runnel.http.request.duration"] {
        let metric = all.iter().find(|metric| metric.name() == name).unwrap();
        assert_eq!(point_attributes(metric), expected, "{name}");
    }
    // Every value on the series is a closed word or a stream name: nothing of a request.
    for purpose in RequestPurpose::ALL {
        assert!(
            purpose
                .as_str()
                .chars()
                .all(|c| c.is_ascii_lowercase() || c == '_')
        );
    }
}

#[test]
fn freshness_gauge_exports_pipeline_stream_seconds_and_latest_value() {
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let telemetry = Telemetry::with_providers(Default::default(), metrics.clone());
    let observer = telemetry.freshness_observer().unwrap();
    observer.freshness_lag("example-pipeline", "items", Duration::from_secs(30));
    observer.freshness_lag("example-pipeline", "items", Duration::from_secs(40));
    metrics.force_flush().unwrap();
    let exported = exporter.get_finished_metrics().unwrap();
    let metric = exported
        .last()
        .unwrap()
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .find(|metric| metric.name() == "runnel.stream.freshness.lag")
        .unwrap();
    assert_eq!(metric.unit(), "s");
    let AggregatedMetrics::F64(MetricData::Gauge(gauge)) = metric.data() else {
        panic!("gauge")
    };
    let points: Vec<_> = gauge.data_points().collect();
    assert_eq!(points.len(), 1);
    assert_eq!(points[0].value(), 40.0);
    let attributes: Vec<_> = points[0].attributes().cloned().collect();
    assert_eq!(attributes.len(), 2);
    for (key, value) in [("pipeline_id", "example-pipeline"), ("stream", "items")] {
        assert!(attributes.iter().any(|attribute| attribute.key.as_str() == key && attribute.value.as_str() == value));
    }
}

#[test]
fn an_attempt_that_got_no_answer_counts_as_transport_error_with_its_closed_cause() {
    let exporter = InMemoryMetricExporter::default();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let telemetry = Telemetry::with_providers(Default::default(), metrics.clone());
    let observer = telemetry.request_observer_for("example-pipeline").unwrap();
    observer.attempt_failed("items", TransportCause::Timeout, Duration::from_millis(250));
    metrics.force_flush().unwrap();
    let exported = exporter.get_finished_metrics().unwrap();
    let all: Vec<_> = exported
        .last()
        .unwrap()
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .collect();
    for name in ["runnel.http.requests", "runnel.http.request.duration"] {
        let metric = all.iter().find(|metric| metric.name() == name).unwrap();
        let expected: BTreeSet<Vec<(String, String)>> = BTreeSet::from([vec![
            ("cause".to_owned(), "timeout".to_owned()),
            ("pipeline_id".to_owned(), "example-pipeline".to_owned()),
            ("status_class".to_owned(), "transport_error".to_owned()),
            ("stream".to_owned(), "items".to_owned()),
        ]]);
        assert_eq!(point_attributes(metric), expected, "{name}");
    }
}
