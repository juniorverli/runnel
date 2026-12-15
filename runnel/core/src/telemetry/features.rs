use super::Phase;
use opentelemetry::{
    Context, KeyValue,
    metrics::{Counter, Histogram, Meter},
};
use std::{sync::Arc, time::Duration};

pub struct FeatureMetrics {
    streaming_batches: Counter<u64>,
    streaming_records: Histogram<u64>,
    streaming_window: Histogram<f64>,
    streaming_lag: Histogram<f64>,
    streaming_reconnects: Counter<u64>,
    repair_windows: Counter<u64>,
    repair_rows: Counter<u64>,
    quality: Counter<u64>,
    drift: Counter<u64>,
    cdc_records: Counter<u64>,
    cdc_lag: Histogram<f64>,
    commit_conflicts: Counter<u64>,
    partition_states_evicted: Counter<u64>,
    destination_retries: Counter<u64>,
    destination_swallowed: Counter<u64>,
}

impl FeatureMetrics {
    pub fn new(meter: &Meter) -> Self {
        let counter = |name, unit| meter.u64_counter(name).with_unit(unit).build();
        let seconds = |name| meter.f64_histogram(name).with_unit("s").build();
        Self {
            streaming_batches: counter("runnel.streaming.batches", "{batch}"),
            streaming_records: meter
                .u64_histogram("runnel.streaming.batch.records")
                .with_unit("{record}")
                .build(),
            streaming_window: seconds("runnel.streaming.batch.window.duration"),
            streaming_lag: seconds("runnel.streaming.batch.commit.lag"),
            streaming_reconnects: counter("runnel.streaming.reconnects", "{reconnect}"),
            repair_windows: counter("runnel.repair.windows", "{window}"),
            repair_rows: counter("runnel.repair.rows", "{row}"),
            quality: counter("runnel.quality.checks", "{check}"),
            drift: counter("runnel.schema.drift", "{change}"),
            cdc_records: counter("runnel.cdc.records", "{record}"),
            cdc_lag: seconds("runnel.cdc.lag"),
            commit_conflicts: meter
                .u64_counter("runnel.commit.conflicts")
                .with_unit("{conflict}")
                .with_description("Control pointer writes that lost to another writer, by stage")
                .build(),
            partition_states_evicted: counter("runnel.partition_states.evicted", "{state}"),
            destination_retries: meter
                .u64_counter("runnel.destination.retries")
                .with_unit("{retry}")
                .with_description(
                    "Destination calls tried again, by component, step and the class of the answer that earned the retry",
                )
                .build(),
            destination_swallowed: meter
                .u64_counter("runnel.destination.swallowed")
                .with_unit("{failure}")
                .with_description(
                    "Errors a destination swallowed because the run goes on without the answer, by component, step and class",
                )
                .build(),
        }
    }
}

pub fn with_feature_metrics(context: Context, metrics: Arc<FeatureMetrics>) -> Context {
    context.with_value(metrics)
}

fn observe(record: impl FnOnce(&FeatureMetrics)) {
    Context::map_current(|ctx| {
        if let Some(metrics) = ctx.get::<Arc<FeatureMetrics>>() {
            record(metrics);
        }
    });
}

pub(crate) fn streaming_commit(records: usize, window: Duration, lag: Duration) {
    observe(|m| {
        m.streaming_batches.add(1, &[]);
        m.streaming_records.record(records as u64, &[]);
        m.streaming_window.record(window.as_secs_f64(), &[]);
        m.streaming_lag.record(lag.as_secs_f64(), &[]);
    });
}

pub(crate) fn streaming_reconnect() {
    observe(|m| m.streaming_reconnects.add(1, &[]));
}

pub(crate) fn repair_commit(windows: u64, rows: u64) {
    observe(|m| {
        m.repair_windows.add(windows, &[]);
        m.repair_rows.add(rows, &[]);
    });
}

pub(crate) fn quality_check(kind: &str, status: crate::quality::CheckStatus) {
    use crate::quality::CheckStatus;
    let check = match kind {
        "min_records" => "min_records",
        "not_null" => "not_null",
        "freshness" => "freshness",
        _ => return,
    };
    let result = match status {
        CheckStatus::Pass => "passed",
        CheckStatus::Warn => "warned",
        CheckStatus::Fail => "failed",
    };
    observe(|m| {
        m.quality.add(
            1,
            &[
                KeyValue::new("check", check),
                KeyValue::new("result", result),
            ],
        )
    });
}

pub(crate) fn schema_drift(decision: &crate::schema_drift::Decision) {
    let phase = Phase::start("runnel.schema.drift");
    observe(|m| {
        for (changes, decision) in [
            (&decision.applied, "applied"),
            (&decision.refused, "refused"),
        ] {
            for change in changes {
                m.drift.add(
                    1,
                    &[
                        KeyValue::new("classification", change.class.name()),
                        KeyValue::new("decision", decision),
                    ],
                );
            }
        }
    });
    phase.finish(!decision.refused.is_empty());
}

/// Counts one lost control-pointer write. `stage` is one of the closed names of
/// [`crate::commit::ConflictStage`]; any other value counts nothing.
pub(crate) fn commit_conflict(pipeline_id: &str, stage: &str) {
    let stage = match stage {
        "claim" => "claim",
        "reserve" => "reserve",
        "publish_rebase" => "publish_rebase",
        _ => return,
    };
    observe(|m| {
        m.commit_conflicts.add(
            1,
            &[
                KeyValue::new("pipeline_id", pipeline_id.to_owned()),
                KeyValue::new("stage", stage),
            ],
        )
    });
}

/// Count the per-partition cursor entries a run evicted to keep a stream's state within its size
/// bound, by why each went: `unresolved` (a partition the run did not resolve) or `oldest` (the
/// oldest cursor of a resolved one). `pipeline_id` is the pipeline's own identifier; no partition
/// key or any value of the source is a label.
pub fn partition_states_evicted(pipeline_id: &str, unresolved: usize, oldest: usize) {
    observe(|m| {
        for (reason, count) in [("unresolved", unresolved), ("oldest", oldest)] {
            if count > 0 {
                m.partition_states_evicted.add(
                    count as u64,
                    &[
                        KeyValue::new("pipeline_id", pipeline_id.to_owned()),
                        KeyValue::new("reason", reason),
                    ],
                );
            }
        }
    });
}

/// Counts one destination call tried again. `component` and `step` are the literals of the
/// destination's code and `reason` a [`crate::destinations::signals::Reason`] label; a value that
/// is not a safe token counts nothing, so no label can carry text.
pub(crate) fn destination_retry(component: &str, step: &str, reason: &str) {
    destination_signal(component, step, reason, |m| &m.destination_retries);
}

/// Counts one error a destination swallowed; the labels are those of [`destination_retry`].
pub(crate) fn destination_swallowed(component: &str, step: &str, reason: &str) {
    destination_signal(component, step, reason, |m| &m.destination_swallowed);
}

fn destination_signal(
    component: &str,
    step: &str,
    reason: &str,
    counter: impl FnOnce(&FeatureMetrics) -> &Counter<u64>,
) {
    use crate::sources::failure::is_safe_token;
    if ![component, step, reason].into_iter().all(is_safe_token) {
        return;
    }
    observe(|m| {
        counter(m).add(
            1,
            &[
                KeyValue::new("component", component.to_owned()),
                KeyValue::new("step", step.to_owned()),
                KeyValue::new("reason", reason.to_owned()),
            ],
        );
    });
}

pub(crate) fn cdc_record(operation: &str, lag: impl FnOnce() -> Option<Duration>) {
    let operation = match operation {
        "r" => "read",
        "c" => "insert",
        "u" => "update",
        "d" => "delete",
        "t" => "truncate",
        _ => return,
    };
    observe(|m| {
        let attributes = [KeyValue::new("operation", operation)];
        m.cdc_records.add(1, &attributes);
        if let Some(lag) = lag() {
            m.cdc_lag.record(lag.as_secs_f64(), &attributes);
        }
    });
}

#[cfg(test)]
#[path = "../../tests/unit/telemetry/features.rs"]
mod tests;
