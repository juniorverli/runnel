use super::*;
use crate::telemetry::exporter::RedactedExporter;
use opentelemetry::logs::{LogRecord, Logger, LoggerProvider};
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::{
    error::OTelSdkResult,
    logs::{LogBatch, LogExporter, SdkLoggerProvider},
    metrics::{
        InMemoryMetricExporter, SdkMeterProvider,
        data::{AggregatedMetrics, MetricData},
    },
};

const SECRET: &str = "https://collector.invalid/v1/logs?token=canary-secret";

/// The seconds the limiter's clock reads.
const fn at(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

/// The keys the line may carry: nothing else, so a field cannot carry error text.
const LINE_KEYS: [&str; 8] = [
    "severity",
    "message",
    "signal",
    "reason",
    "failures",
    "items_lost",
    "dropped",
    "suppressed",
];

#[derive(Debug)]
struct FailingLogs;

impl LogExporter for FailingLogs {
    async fn export(&self, _: LogBatch<'_>) -> OTelSdkResult {
        Err(OTelSdkError::InternalFailure(SECRET.to_owned()))
    }
}

#[test]
fn the_reason_is_closed_and_never_reads_the_error_text() {
    assert_eq!(
        FailureReason::of(&OTelSdkError::Timeout(Duration::from_secs(5))),
        FailureReason::Timeout
    );
    assert_eq!(
        FailureReason::of(&OTelSdkError::AlreadyShutdown),
        FailureReason::AlreadyShutdown
    );
    assert_eq!(
        FailureReason::of(&OTelSdkError::InternalFailure(SECRET.to_owned())),
        FailureReason::Other
    );
    let names: Vec<_> = FailureReason::ALL
        .iter()
        .map(|reason| reason.name())
        .collect();
    assert_eq!(names, ["timeout", "already_shutdown", "other"]);
}

#[test]
fn the_first_failure_writes_a_line_and_the_rest_wait_a_minute() {
    let health = Health::new(10);
    let line = health
        .failure(Signal::Logs, FailureReason::Other, 3, at(0))
        .expect("the first failure of a signal is written");
    assert_eq!(line["message"], "runnel_telemetry_exporter_failed");
    assert_eq!(line["severity"], "WARNING");
    assert_eq!(line["signal"], "logs");
    assert_eq!(line["reason"], "other");
    assert_eq!(line["failures"], 1);
    assert_eq!(line["items_lost"], 3);
    assert_eq!(line["dropped"], 0);
    assert_eq!(line["suppressed"], 0);
    assert!(
        health
            .failure(Signal::Logs, FailureReason::Other, 1, at(10))
            .is_none()
    );
    assert!(
        health
            .failure(Signal::Logs, FailureReason::Timeout, 1, at(59))
            .is_none()
    );
    // Another signal has its own clock.
    assert!(
        health
            .failure(Signal::Traces, FailureReason::Other, 2, at(20))
            .is_some()
    );
    let line = health
        .failure(Signal::Logs, FailureReason::Other, 1, at(61))
        .expect("a minute after the last line");
    assert_eq!(line["failures"], 4);
    assert_eq!(line["items_lost"], 6);
    assert_eq!(line["suppressed"], 2);
    // The counters hold every failure, written or not.
    assert_eq!(health.failure_count(Signal::Logs, FailureReason::Other), 3);
    assert_eq!(
        health.failure_count(Signal::Logs, FailureReason::Timeout),
        1
    );
    assert_eq!(
        health.failure_count(Signal::Traces, FailureReason::Other),
        1
    );
    assert_eq!(
        health.failure_count(Signal::Metrics, FailureReason::Other),
        0
    );
}

#[test]
fn a_line_carries_only_closed_keys() {
    let health = Health::new(10);
    let line = health
        .failure(Signal::Metrics, FailureReason::Other, 0, at(0))
        .unwrap();
    let object = line.as_object().unwrap();
    for key in object.keys() {
        assert!(LINE_KEYS.contains(&key.as_str()), "{key}");
    }
    assert_eq!(object.len(), LINE_KEYS.len());
}

#[test]
fn records_beyond_the_queue_are_dropped_and_reported_once_the_queue_drains() {
    let health = Health::new(10);
    // 30 offered, 5 delivered: 25 are unaccounted, 10 may still be queued, so 15 were dropped.
    for _ in 0..30 {
        health.offered_log();
    }
    health.delivered_logs.fetch_add(5, Ordering::Relaxed);
    let line = health
        .queue_drop(false, at(0))
        .expect("the first count of drops is written");
    assert_eq!(line["reason"], "queue_dropped");
    assert_eq!(line["signal"], "logs");
    assert_eq!(line["dropped"], 15);
    assert_eq!(line["failures"], 0);
    // The queued records are delivered: nothing more was dropped, and nothing is repeated.
    health.delivered_logs.fetch_add(10, Ordering::Relaxed);
    assert!(health.queue_drop(false, at(120)).is_none());
    // Five more are lost and the queue is drained: 20 offered and never delivered in all, but the
    // minute has not passed, so the count waits.
    for _ in 0..5 {
        health.offered_log();
    }
    assert!(health.queue_drop(true, at(30)).is_none());
    assert_eq!(health.dropped(Signal::Logs), 20);
    let line = health
        .queue_drop(true, at(181))
        .expect("the waiting count is written once the minute has passed");
    assert_eq!(line["dropped"], 20);
    assert_eq!(line["suppressed"], 1);
    assert_eq!(health.dropped(Signal::Traces), 0);
}

#[test]
fn the_queue_allowance_follows_the_standard_variables() {
    assert_eq!(queue_allowance(|_| None), 2_048 + 512);
    assert_eq!(
        queue_allowance(|key| match key {
            "OTEL_BLRP_MAX_QUEUE_SIZE" => Some("100".to_owned()),
            "OTEL_BLRP_MAX_EXPORT_BATCH_SIZE" => Some("not a number".to_owned()),
            _ => None,
        }),
        100 + 512
    );
}

#[test]
fn spans_beyond_the_queue_are_dropped_and_reported_apart_from_the_logs() {
    let health = Health::with_allowances(10, 4);
    // 30 ended, 5 delivered: 25 are unaccounted, 4 may still be queued, so 21 were dropped.
    for _ in 0..30 {
        health.offered_span();
    }
    health.delivered_spans.fetch_add(5, Ordering::Relaxed);
    let line = health
        .span_queue_drop(false, at(0))
        .expect("the first count of dropped spans is written");
    assert_eq!(line["reason"], "queue_dropped");
    assert_eq!(line["signal"], "traces");
    assert_eq!(line["dropped"], 21);
    assert_eq!(health.dropped(Signal::Traces), 21);
    assert_eq!(health.dropped(Signal::Logs), 0);
    // The queued spans are delivered: nothing more was dropped, and nothing is repeated.
    health.delivered_spans.fetch_add(4, Ordering::Relaxed);
    assert!(health.span_queue_drop(false, at(120)).is_none());
}

#[test]
fn the_span_queue_allowance_follows_the_standard_variables() {
    assert_eq!(span_queue_allowance(|_| None), 2_048 + 512);
    assert_eq!(
        span_queue_allowance(|key| match key {
            "OTEL_BSP_MAX_QUEUE_SIZE" => Some("100".to_owned()),
            "OTEL_BSP_MAX_EXPORT_BATCH_SIZE" => Some("not a number".to_owned()),
            _ => None,
        }),
        100 + 512
    );
}

#[test]
fn a_failing_exporter_is_counted_without_its_error_text() {
    let health = Arc::new(Health::new(10));
    let provider = SdkLoggerProvider::builder()
        .with_simple_exporter(RedactedExporter::with_health(
            FailingLogs,
            Arc::clone(&health),
        ))
        .build();
    let logger = provider.logger("test");
    for _ in 0..3 {
        let mut record = logger.create_log_record();
        record.set_event_name("runnel_test_event");
        logger.emit(record);
    }
    assert_eq!(health.failure_count(Signal::Logs, FailureReason::Other), 3);
    assert_eq!(health.items_lost(Signal::Logs), 3);
    assert_eq!(health.delivered_logs.load(Ordering::Relaxed), 3);
    // Every line this health writes is built from counts and closed names.
    let line = Health::new(10)
        .failure(Signal::Logs, FailureReason::Other, 3, at(0))
        .unwrap();
    assert!(!line.to_string().contains("canary-secret"));
    assert!(!line.to_string().contains("collector.invalid"));
}

#[test]
fn the_counters_are_observed_with_closed_labels() {
    let health = Arc::new(Health::new(10));
    health.failure(Signal::Logs, FailureReason::Timeout, 4, at(0));
    health.failure(Signal::Logs, FailureReason::Timeout, 2, at(1));
    health.failure(Signal::Traces, FailureReason::Other, 1, at(2));
    for _ in 0..20 {
        health.offered_log();
    }
    health.queue_drop(true, at(3));
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    register(&provider.meter("test"), &health);
    provider.force_flush().unwrap();
    let batches = exporter.get_finished_metrics().unwrap();
    type Point = (String, u64, Vec<(String, String)>);
    let mut seen: Vec<Point> = Vec::new();
    for metric in batches
        .iter()
        .flat_map(|batch| batch.scope_metrics())
        .flat_map(|scope| scope.metrics())
    {
        let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
            panic!("{} is not a u64 sum", metric.name())
        };
        for point in sum.data_points() {
            let mut labels: Vec<(String, String)> = point
                .attributes()
                .map(|label| (label.key.to_string(), label.value.to_string()))
                .collect();
            labels.sort();
            seen.push((metric.name().to_owned(), point.value(), labels));
        }
    }
    let label = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect()
    };
    let expect = |name: &str, value: u64, labels: &[(&str, &str)]| {
        assert!(
            seen.contains(&(name.to_owned(), value, label(labels))),
            "{name} {labels:?} = {value} not in {seen:?}"
        );
    };
    expect(
        "runnel.telemetry.export.failures",
        2,
        &[("reason", "timeout"), ("signal", "logs")],
    );
    expect(
        "runnel.telemetry.export.failures",
        1,
        &[("reason", "other"), ("signal", "traces")],
    );
    expect(
        "runnel.telemetry.export.items_lost",
        6,
        &[("signal", "logs")],
    );
    expect(
        "runnel.telemetry.export.items_lost",
        1,
        &[("signal", "traces")],
    );
    expect("runnel.telemetry.queue.dropped", 20, &[("signal", "logs")]);
    // A series with nothing to report is not observed.
    assert!(
        !seen
            .iter()
            .any(|(_, _, labels)| labels.contains(&("signal".to_owned(), "metrics".to_owned())))
    );
    provider.shutdown().unwrap();
}
