//! The metrics `runnel-transform` adds to the shared command span and counter: what each run
//! committed and how long it took, and what `runnel-transform serve` refused.
//!
//! Every label value comes from a closed set defined here. A pipeline identifier is the one open
//! label, and the pipeline's own document names it. No request body, row value, file path, token
//! or error text is a label, an event field or a metric value. Without the `otel-otlp` feature, or
//! without an exporter endpoint, every function does nothing.

use std::time::Duration;

#[cfg(feature = "otel-otlp")]
use runnel_runtime::telemetry::{KeyValue, Meter, meter};

#[cfg(all(test, feature = "otel-otlp"))]
#[path = "../tests/unit/telemetry/tests.rs"]
mod tests;

/// The outcomes of a run, as `runnel_core::commit::run_outcome_state` names them. A value that is
/// not one of these is counted as `unknown`.
pub const RUN_OUTCOMES: [&str; 6] = [
    "succeeded",
    "failed",
    "cancelled",
    "reused",
    "idle",
    "unknown",
];

/// The reasons `runnel-transform serve` refuses a request it counts: a `401` and the three `400`
/// answers.
pub const REJECTION_REASONS: [&str; 4] = [
    "token_rejected",
    "invalid_body",
    "invalid_commit_event",
    "invalid_trigger",
];

/// The member of [`RUN_OUTCOMES`] that `outcome` names, or `unknown`.
fn closed_outcome(outcome: &str) -> &'static str {
    RUN_OUTCOMES
        .iter()
        .copied()
        .find(|known| *known == outcome)
        .unwrap_or("unknown")
}

/// Counts one run that ended in this process: its committed records and its wall time, by
/// pipeline and outcome. A stored outcome the run only replayed (`reused`) carries no records.
pub(crate) fn run_finished(pipeline_id: &str, outcome: &str, records: u64, elapsed: Duration) {
    let outcome = closed_outcome(outcome);
    #[cfg(feature = "otel-otlp")]
    if let Some(meter) = meter() {
        record_run(&meter, pipeline_id, outcome, records, elapsed);
    }
    #[cfg(not(feature = "otel-otlp"))]
    let _ = (pipeline_id, outcome, records, elapsed);
}

/// Counts one request `runnel-transform serve` refused. `reason` is a member of
/// [`REJECTION_REASONS`].
pub(crate) fn rejected(reason: &'static str) {
    #[cfg(feature = "otel-otlp")]
    if let Some(meter) = meter() {
        record_rejection(&meter, reason);
    }
    #[cfg(not(feature = "otel-otlp"))]
    let _ = reason;
}

/// Counts the failure of the listener's receive, which stops `runnel-transform serve`.
pub(crate) fn receive_failed() {
    #[cfg(feature = "otel-otlp")]
    if let Some(meter) = meter() {
        record_receive_failure(&meter);
    }
}

#[cfg(feature = "otel-otlp")]
fn record_run(
    meter: &Meter,
    pipeline_id: &str,
    outcome: &'static str,
    records: u64,
    elapsed: Duration,
) {
    let labels = [
        KeyValue::new("pipeline_id", pipeline_id.to_owned()),
        KeyValue::new("outcome", outcome),
    ];
    meter
        .u64_counter("transform.run.records")
        .with_unit("{record}")
        .with_description(
            "Records a transform run committed, by pipeline and outcome (succeeded, failed, cancelled, reused, idle, unknown); a replayed outcome counts none ({record})",
        )
        .build()
        .add(records, &labels);
    meter
        .f64_histogram("transform.run.duration")
        .with_unit("s")
        .with_description(
            "Wall time of a transform run, from its start to its terminal state, by pipeline and outcome (s)",
        )
        .build()
        .record(elapsed.as_secs_f64(), &labels);
}

#[cfg(feature = "otel-otlp")]
fn record_rejection(meter: &Meter, reason: &'static str) {
    meter
        .u64_counter("transform.serve.rejections")
        .with_unit("{request}")
        .with_description(
            "Requests runnel-transform serve refused, by closed reason (token_rejected, invalid_body, invalid_commit_event, invalid_trigger) ({request})",
        )
        .build()
        .add(1, &[KeyValue::new("reason", reason)]);
}

#[cfg(feature = "otel-otlp")]
fn record_receive_failure(meter: &Meter) {
    meter
        .u64_counter("transform.serve.receive_failures")
        .with_unit("{failure}")
        .with_description(
            "Times the listener of runnel-transform serve failed to receive, which stops the service ({failure})",
        )
        .build()
        .add(1, &[]);
}
