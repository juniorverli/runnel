use super::Phase;
use crate::execution::SecretClass;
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
    repair_rows_removed: Counter<u64>,
    repair_objects_deleted: Counter<u64>,
    repair_replace_failures: Counter<u64>,
    repair_replace_kept: Counter<u64>,
    repair_partitions: Counter<u64>,
    quality: Counter<u64>,
    drift: Counter<u64>,
    definition_changes: Counter<u64>,
    schema_records: Counter<u64>,
    schema_field_changes: Counter<u64>,
    cdc_records: Counter<u64>,
    cdc_lag: Histogram<f64>,
    commit_conflicts: Counter<u64>,
    partition_states_evicted: Counter<u64>,
    cursor_beyond_ceiling: Counter<u64>,
    soft_stops: Counter<u64>,
    no_progress: Counter<u64>,
    child_window_partials: Counter<u64>,
    responses_ignored: Counter<u64>,
    secret_fetches: Counter<u64>,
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
            repair_rows_removed: meter
                .u64_counter("runnel.repair.rows_removed")
                .with_unit("{row}")
                .with_description(
                    "Rows of the period that a replacing repair's commit removed from the destination's view",
                )
                .build(),
            repair_objects_deleted: meter
                .u64_counter("runnel.repair.objects_deleted")
                .with_unit("{object}")
                .with_description(
                    "Objects deleted after the commit of a replacing repair removed them from the view",
                )
                .build(),
            repair_replace_failures: meter
                .u64_counter("runnel.repair.replace.failures")
                .with_unit("{failure}")
                .with_description(
                    "Failed steps of a replacing repair's window, by step: read, rewrite, record, commit or delete",
                )
                .build(),
            repair_replace_kept: meter
                .u64_counter("runnel.repair.replace.kept")
                .with_unit("{window}")
                .with_description(
                    "Windows of a replacing repair whose source read returned no rows, so their period was kept",
                )
                .build(),
            repair_partitions: meter
                .u64_counter("runnel.repair.partitions")
                .with_unit("{partition}")
                .with_description(
                    "Partitions a repair run passed, by what it did with each: read in every window it took, stopped before the windows that were left, or skipped (it has no live cursor, or its cursor lies before the range)",
                )
                .build(),
            quality: counter("runnel.quality.checks", "{check}"),
            drift: counter("runnel.schema.drift", "{change}"),
            definition_changes: meter
                .u64_counter("runnel.stream.definition_changes")
                .with_unit("{stream}")
                .with_description(
                    "Streams that went on from state written under another definition of them, by what the run did about the stored cursor",
                )
                .build(),
            schema_records: meter
                .u64_counter("runnel.schema.records")
                .with_unit("{record}")
                .with_description(
                    "Records judged against the stream's declared schema, by outcome: valid or mismatch",
                )
                .build(),
            schema_field_changes: meter
                .u64_counter("runnel.schema.field_changes")
                .with_unit("{field}")
                .with_description(
                    "Values the mapper wrote as null because their type is not the column's, by change and reason",
                )
                .build(),
            cdc_records: counter("runnel.cdc.records", "{record}"),
            cdc_lag: seconds("runnel.cdc.lag"),
            commit_conflicts: meter
                .u64_counter("runnel.commit.conflicts")
                .with_unit("{conflict}")
                .with_description("Control pointer writes that lost to another writer, by stage")
                .build(),
            partition_states_evicted: counter("runnel.partition_states.evicted", "{state}"),
            cursor_beyond_ceiling: meter
                .u64_counter("runnel.cursor.beyond_ceiling.records")
                .with_unit("{record}")
                .with_description(
                    "Records dated after a datetime cursor's ceiling, by what the stream did with them",
                )
                .build(),
            soft_stops: meter
                .u64_counter("runnel.run.soft_stop")
                .with_unit("{stream}")
                .with_description(
                    "Streams that stopped opening request windows at the run's soft stop and left the rest for the next run",
                )
                .build(),
            no_progress: meter
                .u64_counter("runnel.run.no_progress")
                .with_unit("{stream}")
                .with_description(
                    "Streams of a run that succeeded without advancing a cursor or writing a record, though they could have moved, by reason",
                )
                .build(),
            child_window_partials: meter
                .u64_counter("runnel.child.window.partial")
                .with_unit("{window}")
                .with_description(
                    "Parent windows a child stream committed only in part, because the run stopped before the window closed",
                )
                .build(),
            responses_ignored: meter
                .u64_counter("runnel.responses.ignored")
                .with_unit("{response}")
                .with_description(
                    "Responses a response filter of IGNORE dropped, by status class and position in the read",
                )
                .build(),
            secret_fetches: meter
                .u64_counter("runnel.secret.fetches")
                .with_unit("{fetch}")
                .with_description("Secret reads by result class: ok, or why the read failed")
                .build(),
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

/// The pipeline the run of this context belongs to. Every feature metric the run records then
/// carries it as `pipeline_id`; a context without it records the metrics without that label.
#[derive(Clone)]
struct FeaturePipeline(Arc<str>);

/// Name the pipeline of the run whose context this is. `pipeline_id` is the pipeline's own
/// identifier from its configuration, never a value of the source.
pub fn with_feature_pipeline(context: Context, pipeline_id: &str) -> Context {
    context.with_value(FeaturePipeline(Arc::from(pipeline_id)))
}

/// Runs `record` with the metrics of the current context and the labels every series carries: the
/// run's `pipeline_id`, when the context names one.
fn observe(record: impl FnOnce(&FeatureMetrics, &[KeyValue])) {
    Context::map_current(|ctx| {
        if let Some(metrics) = ctx.get::<Arc<FeatureMetrics>>() {
            let pipeline: Vec<KeyValue> = ctx
                .get::<FeaturePipeline>()
                .map(|pipeline| KeyValue::new("pipeline_id", pipeline.0.to_string()))
                .into_iter()
                .collect();
            record(metrics, &pipeline);
        }
    });
}

/// The run's labels followed by the series' own.
fn labelled(run: &[KeyValue], own: impl IntoIterator<Item = KeyValue>) -> Vec<KeyValue> {
    run.iter().cloned().chain(own).collect()
}

pub(crate) fn streaming_commit(records: usize, window: Duration, lag: Duration) {
    observe(|m, run| {
        m.streaming_batches.add(1, run);
        m.streaming_records.record(records as u64, run);
        m.streaming_window.record(window.as_secs_f64(), run);
        m.streaming_lag.record(lag.as_secs_f64(), run);
    });
}

pub(crate) fn streaming_reconnect() {
    observe(|m, run| m.streaming_reconnects.add(1, run));
}

pub(crate) fn repair_commit(windows: u64, rows: u64) {
    observe(|m, run| {
        m.repair_windows.add(windows, run);
        m.repair_rows.add(rows, run);
    });
}

/// Rows of the period a replacing repair's commit removed from the view.
pub(crate) fn repair_rows_removed(rows: u64) {
    observe(|m, run| m.repair_rows_removed.add(rows, run));
}

/// Objects deleted after the commit that replaced them.
pub(crate) fn repair_objects_deleted(objects: u64) {
    observe(|m, run| m.repair_objects_deleted.add(objects, run));
}

/// One failed step of a replacing repair's window: `read`, `rewrite`, `record`, `commit` or
/// `delete`. A word outside the closed set counts nothing.
pub(crate) fn repair_replace_failure(step: &str) {
    let step = match step {
        "read" => "read",
        "rewrite" => "rewrite",
        "record" => "record",
        "commit" => "commit",
        "delete" => "delete",
        _ => return,
    };
    observe(|m, run| {
        m.repair_replace_failures
            .add(1, &labelled(run, [KeyValue::new("step", step)]));
    });
}

/// A window of a replacing repair whose source read succeeded with no rows: its period was kept.
pub(crate) fn repair_replace_kept() {
    observe(|m, run| m.repair_replace_kept.add(1, run));
}

/// Counts one partition a repair run passed. `outcome` is one of the closed names `read`,
/// `stopped`, `no_live_cursor`, `before_range`; any other value counts nothing. No
/// partition key or value of the source is a label.
pub(crate) fn repair_partition(outcome: &str) {
    let outcome = match outcome {
        "read" => "read",
        "stopped" => "stopped",
        "no_live_cursor" => "no_live_cursor",
        "before_range" => "before_range",
        _ => return,
    };
    observe(|m, run| {
        m.repair_partitions
            .add(1, &labelled(run, [KeyValue::new("outcome", outcome)]))
    });
}

pub(crate) fn quality_check(kind: &str, status: crate::quality::CheckStatus) {
    use crate::quality::CheckStatus;
    let check = match kind {
        "min_records" => "min_records",
        "not_null" => "not_null",
        "freshness" => "freshness",
        "valid_records" => "valid_records",
        _ => return,
    };
    let result = match status {
        CheckStatus::Pass => "passed",
        CheckStatus::Warn => "warned",
        CheckStatus::Fail => "failed",
    };
    observe(|m, run| {
        m.quality.add(
            1,
            &labelled(
                run,
                [
                    KeyValue::new("check", check),
                    KeyValue::new("result", result),
                ],
            ),
        )
    });
}

pub(crate) fn schema_drift(decision: &crate::schema_drift::Decision) {
    let phase = Phase::start("runnel.schema.drift");
    observe(|m, run| {
        for (changes, decision) in [
            (&decision.applied, "applied"),
            (&decision.refused, "refused"),
        ] {
            for change in changes {
                m.drift.add(
                    1,
                    &labelled(
                        run,
                        [
                            KeyValue::new("classification", change.class.name()),
                            KeyValue::new("decision", decision),
                        ],
                    ),
                );
            }
        }
    });
    phase.finish(!decision.refused.is_empty());
}

/// Counts one stream that went on from state written under another definition of it, by what the
/// run did about its stored cursor: `unchanged`, `compatible`, `changed_continued`,
/// `changed_restarted`, or `refused` (the stored cursor belongs to another `source_identity`, and
/// the run does not use it). Any other word counts nothing. No stream name, field name or value is
/// a label (cardinality); the run's pipeline is.
pub(crate) fn definition_change(cursor: &str) {
    let cursor = match cursor {
        "unchanged" => "unchanged",
        "compatible" => "compatible",
        "changed_continued" => "changed_continued",
        "changed_restarted" => "changed_restarted",
        "refused" => "refused",
        _ => return,
    };
    let phase = Phase::start("runnel.stream.definition_change");
    observe(|m, run| {
        m.definition_changes
            .add(1, &labelled(run, [KeyValue::new("cursor", cursor)]));
    });
    phase.finish(cursor == "refused");
}

/// Counts what a run's validation added since its last snapshot: the records that matched their
/// stream's declared schema, the ones that did not, and the values the mapper wrote as null. No
/// stream name, field name or value is a label (cardinality); the run's pipeline is.
pub(crate) fn schema_validation(valid: usize, mismatching: usize, nulled_values: usize) {
    let phase = Phase::start("runnel.schema.validate");
    observe(|m, run| {
        for (outcome, count) in [("valid", valid), ("mismatch", mismatching)] {
            if count > 0 {
                m.schema_records.add(
                    count as u64,
                    &labelled(run, [KeyValue::new("outcome", outcome)]),
                );
            }
        }
        if nulled_values > 0 {
            m.schema_field_changes.add(
                nulled_values as u64,
                &labelled(
                    run,
                    [
                        KeyValue::new("change_type", "nulled"),
                        KeyValue::new("reason_type", "type_mismatch"),
                    ],
                ),
            );
        }
    });
    phase.finish(false);
}

/// Counts the values a stream's normalization converted to the declared type in a run, in the
/// counter of field changes (`change_type` `coerced`): a value whose JSON type was not its
/// column's and that the conversion could carry, as `nulled` counts the ones it could not. No
/// stream name, field name or value is a label.
pub(crate) fn schema_coerced(count: u64) {
    if count == 0 {
        return;
    }
    observe(|m, run| {
        m.schema_field_changes.add(
            count,
            &labelled(
                run,
                [
                    KeyValue::new("change_type", "coerced"),
                    KeyValue::new("reason_type", "type_mismatch"),
                ],
            ),
        );
    });
}

/// Counts one report of fields the records carried and the stream's schema does not declare:
/// `refused` when the run ended on it, `reported` when it went on.
pub(crate) fn schema_undeclared(refused: bool) {
    let phase = Phase::start("runnel.schema.drift");
    observe(|m, run| {
        m.drift.add(
            1,
            &labelled(
                run,
                [
                    KeyValue::new("classification", "undeclared"),
                    KeyValue::new("decision", if refused { "refused" } else { "reported" }),
                ],
            ),
        );
    });
    phase.finish(refused);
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
    observe(|m, _| {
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
    observe(|m, _| {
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

/// Count the records of a run dated after a datetime cursor's ceiling (the earlier of the window
/// end and the run's clock). `action` is what the stream did with them: `clamp`, `drop` or `fail`;
/// any other value counts nothing. `pipeline_id` is the pipeline's own identifier; no date or value
/// of the source is a label.
pub fn cursor_beyond_ceiling(pipeline_id: &str, action: &str, records: usize) {
    let action = match action {
        "clamp" => "clamp",
        "drop" => "drop",
        "fail" => "fail",
        _ => return,
    };
    if records == 0 {
        return;
    }
    observe(|m, _| {
        m.cursor_beyond_ceiling.add(
            records as u64,
            &[
                KeyValue::new("pipeline_id", pipeline_id.to_owned()),
                KeyValue::new("action", action),
            ],
        );
    });
}

/// Count the responses an `IGNORE` response filter dropped. `status_class` is `1xx` to `5xx` or
/// `other` (any other value counts nothing) and `first_page` says whether the read had not started
/// paginating (`first_page`, a partition or window skipped) or had (`later_page`, the read stops
/// incomplete). `pipeline_id` is the pipeline's own identifier; no stream, partition key or value
/// of the source is a label.
pub fn responses_ignored(pipeline_id: &str, status_class: &str, first_page: bool, count: usize) {
    let status_class = match status_class {
        "1xx" => "1xx",
        "2xx" => "2xx",
        "3xx" => "3xx",
        "4xx" => "4xx",
        "5xx" => "5xx",
        "other" => "other",
        _ => return,
    };
    if count == 0 {
        return;
    }
    observe(|m, _| {
        m.responses_ignored.add(
            count as u64,
            &[
                KeyValue::new("pipeline_id", pipeline_id.to_owned()),
                KeyValue::new("status_class", status_class),
                KeyValue::new(
                    "position",
                    if first_page {
                        "first_page"
                    } else {
                        "later_page"
                    },
                ),
            ],
        );
    });
}

/// Count one stream that stopped opening request windows because its run used the share of the
/// deadline `limits.soft_stop` names. `pipeline_id` is the pipeline's own identifier; no stream
/// name or window bound is a label.
pub fn soft_stop(pipeline_id: &str) {
    observe(|m, _| {
        m.soft_stops
            .add(1, &[KeyValue::new("pipeline_id", pipeline_id.to_owned())]);
    });
}

/// Count the streams of one run that succeeded without progress and were not merely caught up.
/// `reason` is a closed name of [`crate::run_progress::Reason`]; no stream name is a label.
pub fn no_progress(pipeline_id: &str, reason: &'static str, streams: u64) {
    observe(|m, _| {
        m.no_progress.add(
            streams,
            &[
                KeyValue::new("pipeline_id", pipeline_id.to_owned()),
                KeyValue::new("reason", reason),
            ],
        );
    });
}

/// Count one parent window a child stream committed only in part: the run stopped before the
/// window closed (its soft stop, its deadline, a `max_*` limit) and committed the partitions it
/// had read in full. `pipeline_id` is the pipeline's own identifier; no stream name, window bound
/// or partition key is a label.
pub fn child_window_partial(pipeline_id: &str) {
    observe(|m, _| {
        m.child_window_partials
            .add(1, &[KeyValue::new("pipeline_id", pipeline_id.to_owned())]);
    });
}

/// Count one secret read. `failure` is why the read failed, or `None` for a read that returned a
/// value; the label `class` is `ok` or one of the closed names of [`SecretClass`]. No reference,
/// secret name, path, version or value is a label.
pub fn secret_fetch(failure: Option<SecretClass>) {
    let class = failure.map_or("ok", SecretClass::as_str);
    observe(|m, run| {
        m.secret_fetches
            .add(1, &labelled(run, [KeyValue::new("class", class)]));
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
    observe(|m, run| {
        counter(m).add(
            1,
            &labelled(
                run,
                [
                    KeyValue::new("component", component.to_owned()),
                    KeyValue::new("step", step.to_owned()),
                    KeyValue::new("reason", reason.to_owned()),
                ],
            ),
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
    observe(|m, run| {
        let attributes = labelled(run, [KeyValue::new("operation", operation)]);
        m.cdc_records.add(1, &attributes);
        if let Some(lag) = lag() {
            m.cdc_lag.record(lag.as_secs_f64(), &attributes);
        }
    });
}

#[cfg(test)]
#[path = "../../tests/unit/telemetry/features.rs"]
mod tests;
