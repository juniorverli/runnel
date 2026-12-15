use super::*;
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::metrics::{
    InMemoryMetricExporter, SdkMeterProvider,
    data::{AggregatedMetrics, MetricData},
};
use runnel_enrich::{RetryReason, RetryReasons};

fn usage<'a>(
    mode: &'static str,
    pipeline_id: &'a str,
    outcome: Outcome,
    calls: u64,
    input_tokens: u64,
    output_tokens: u64,
    cost: f64,
) -> Usage<'a> {
    Usage {
        mode,
        pipeline_id,
        outcome,
        calls,
        input_tokens,
        output_tokens,
        cost,
        retries: RetryReasons::default(),
        stop_reason: None,
    }
}

/// The metrics a provider exported after `record`, by instrument name.
fn exported(
    record: impl FnOnce(&Meter),
) -> std::collections::BTreeMap<String, Vec<(Vec<KeyValue>, f64)>> {
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let meter = provider.meter("runnel-enrich");
    record(&meter);
    provider.force_flush().unwrap();
    let batches = exporter.get_finished_metrics().unwrap();
    let mut found = std::collections::BTreeMap::new();
    for metric in batches[0].scope_metrics().flat_map(|scope| scope.metrics()) {
        let points: Vec<(Vec<KeyValue>, f64)> = match metric.data() {
            AggregatedMetrics::U64(MetricData::Sum(sum)) => sum
                .data_points()
                .map(|point| (point.attributes().cloned().collect(), point.value() as f64))
                .collect(),
            AggregatedMetrics::F64(MetricData::Sum(sum)) => sum
                .data_points()
                .map(|point| (point.attributes().cloned().collect(), point.value()))
                .collect(),
            _ => panic!("{}", metric.name()),
        };
        found.insert(metric.name().to_owned(), points);
    }
    found
}

fn total(points: &[(Vec<KeyValue>, f64)]) -> f64 {
    points.iter().map(|(_, value)| value).sum()
}

#[test]
fn usage_metrics_distinguish_estimates_from_reported_usage() {
    let metrics = exported(|meter| {
        record(
            meter,
            &usage("plan", "orders", Outcome::Completed, 3, 10, 5, 0.125),
        );
        record(
            meter,
            &usage("run", "orders", Outcome::Completed, 2, 8, 3, 0.0625),
        );
    });
    assert_eq!(metrics["enrich.model.calls"].len(), 2);
    assert_eq!(total(&metrics["enrich.model.calls"]), 5.0);
    assert_eq!(metrics["enrich.model.tokens"].len(), 4);
    assert_eq!(total(&metrics["enrich.model.tokens"]), 26.0);
    assert_eq!(metrics["enrich.model.cost"].len(), 2);
    assert_eq!(total(&metrics["enrich.model.cost"]), 0.1875);
    for mode in ["plan", "run"] {
        assert!(
            metrics["enrich.model.cost"]
                .iter()
                .any(|(labels, _)| labels.contains(&KeyValue::new("mode", mode))),
            "{mode}"
        );
    }
}

#[test]
fn the_model_instruments_carry_the_pipeline_and_a_closed_outcome() {
    let outcomes = [
        Outcome::Completed,
        Outcome::LimitReached,
        Outcome::WaitingForBatch,
        Outcome::Failed,
    ];
    let metrics = exported(|meter| {
        for outcome in outcomes {
            record(meter, &usage("run", "orders", outcome, 1, 2, 3, 0.5));
        }
    });
    let named: Vec<&str> = outcomes.iter().map(|outcome| outcome.name()).collect();
    assert_eq!(
        named,
        ["completed", "limit_reached", "waiting_for_batch", "failed"]
    );
    for name in [
        "enrich.model.calls",
        "enrich.model.tokens",
        "enrich.model.cost",
    ] {
        for (labels, _) in &metrics[name] {
            assert!(
                labels.contains(&KeyValue::new("pipeline_id", "orders")),
                "{name}"
            );
            assert!(
                named
                    .iter()
                    .any(|outcome| labels.contains(&KeyValue::new("outcome", *outcome))),
                "{name}: {labels:?}"
            );
            // The mode, the pipeline and the outcome, and the direction of a token count.
            let expected = if name == "enrich.model.tokens" { 4 } else { 3 };
            assert_eq!(labels.len(), expected, "{name}: {labels:?}");
        }
    }
    assert_eq!(metrics["enrich.model.calls"].len(), outcomes.len());
}

#[test]
fn retries_and_stops_are_counted_by_closed_reason_and_no_text_is_a_label() {
    let mut retries = RetryReasons::default();
    retries.note(RetryReason::RateLimited);
    retries.note(RetryReason::RateLimited);
    retries.note(RetryReason::Recitation);
    let metrics = exported(|meter| {
        record(
            meter,
            &Usage {
                retries,
                stop_reason: Some("circuit_open"),
                ..usage("run", "orders", Outcome::Failed, 4, 1, 1, 0.0)
            },
        );
    });
    let retried = &metrics["enrich.model.retries"];
    assert_eq!(
        retried.len(),
        2,
        "a reason that never happened has no series"
    );
    assert_eq!(total(retried), 3.0);
    for (reason, count) in [("rate_limited", 2.0), ("recitation", 1.0)] {
        let point = retried
            .iter()
            .find(|(labels, _)| labels.contains(&KeyValue::new("reason", reason)))
            .unwrap_or_else(|| panic!("{reason}"));
        assert_eq!(point.1, count);
        assert!(point.0.contains(&KeyValue::new("pipeline_id", "orders")));
        assert!(point.0.contains(&KeyValue::new("mode", "run")));
    }
    let stops = &metrics["enrich.run.stops"];
    assert_eq!(stops.len(), 1);
    assert_eq!(stops[0].1, 1.0);
    assert!(
        stops[0]
            .0
            .contains(&KeyValue::new("stop_reason", "circuit_open"))
    );
}

#[test]
fn a_run_that_did_not_stop_and_did_not_retry_records_neither_counter() {
    let metrics = exported(|meter| {
        record(
            meter,
            &usage("run", "orders", Outcome::Completed, 1, 1, 1, 0.0),
        );
    });
    assert!(!metrics.contains_key("enrich.model.retries"));
    assert!(!metrics.contains_key("enrich.run.stops"));
}
