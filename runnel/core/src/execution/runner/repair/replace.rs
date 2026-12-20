//! The windows of a repair that replaces its period (`--dedup replace`) on an object store.
//!
//! The window's rows are the period's rows now: what the destination held for `[begin, end)` of
//! the cursor is removed from the view, and what the source returned for it takes its place. The
//! order is fixed, and nothing is deleted before its replacement is committed:
//!
//! 1. the window's parts are written (the sink staged them as it read), and every object that holds
//!    rows of the period is read and, when it also holds rows of other periods, rewritten without
//!    the period's rows and with its own schema;
//! 2. the objects the commit will remove from the view are recorded in the repair's control record
//!    (`commit::write_superseded`);
//! 3. one commit swaps the view: it gains the window's parts and the rewrites and loses the
//!    superseded objects (`LeaseSupervisor::commit_repair_replacement`);
//! 4. the commit is published (a `flat_parts` raw folder retires the names of the replaced view),
//!    and only then the superseded objects are deleted (`commit::settle_superseded`).
//!
//! A process that dies between 3 and 4 leaves the record, which the next `repair run` of the
//! pipeline and `repair abandon` settle. A window that read no row replaces nothing: a source that
//! answers with an empty range does not empty the destination's period.
use super::super::repair_dedup::{MAX_DEDUP_OBJECT_BYTES, value_at_output_path};
use super::{Carried, MergeProgress, Runner};
use crate::commit::ObjectRef;
use crate::execution::{
    self as execution, Clock, CommittedObject, DeduplicationProgress, ExecutionError, HttpPort,
    MemoryBudget, RecordSink, RecordVerdict, RepairResolution, Result,
};
use chrono::{DateTime, NaiveDate, Utc};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;

/// What one window's replacement does to the stream's view.
#[derive(Debug, Default)]
pub(super) struct Replacement {
    /// The view's objects the window leaves alone, in view order.
    pub(super) kept: Vec<ObjectRef>,
    /// The view's objects the commit removes: every object that held a row of the period.
    pub(super) superseded: Vec<ObjectRef>,
    /// The objects that hold what the superseded ones held outside the period.
    pub(super) rewrites: Vec<ObjectRef>,
    /// The rows of the period the superseded objects held.
    pub(super) rows_removed: u64,
}

/// The window a replacement is for, and how the view's objects are judged against it.
struct Period<'a> {
    resolution: &'a RepairResolution,
    begin: DateTime<Utc>,
    end: DateTime<Utc>,
    cursor_path: Vec<String>,
    /// The destination's `partition_date=` folders are days of the cursor, so a folder outside the
    /// window holds no row of the period and is not read.
    folders_by_cursor: bool,
}

impl Period<'_> {
    /// Whether `row` (as stored) lies in the window.
    fn holds(&self, row: &Value) -> bool {
        value_at_output_path(row, &self.cursor_path)
            .and_then(|value| self.resolution.judge(&value, self.begin, self.end))
            == Some(RecordVerdict::Keep)
    }

    /// Whether the object's own path proves it holds no row of the window.
    fn excludes(&self, path: &str) -> bool {
        self.folders_by_cursor
            && crate::commit::object_day(path)
                .is_some_and(|day| day_outside(day, self.begin, self.end))
    }
}

/// Whether the whole UTC `day` lies outside `[begin, end)`.
pub(super) fn day_outside(day: NaiveDate, begin: DateTime<Utc>, end: DateTime<Utc>) -> bool {
    let Some(start) = day.and_hms_opt(0, 0, 0).map(|at| at.and_utc()) else {
        return false;
    };
    let stop = start + chrono::Duration::days(1);
    stop <= begin || end <= start
}

/// Split `rows` into how many lie in the period and the rows that do not, which are what a
/// rewrite of their object keeps, in order.
pub(super) fn split_rows(rows: &[Value], in_period: &dyn Fn(&Value) -> bool) -> (u64, Vec<Value>) {
    let mut inside = 0_u64;
    let mut rest = Vec::new();
    for row in rows {
        if in_period(row) {
            inside += 1;
        } else {
            rest.push(row.clone());
        }
    }
    (inside, rest)
}

/// Read the stream's view under the lease, find the objects that hold rows of the period and write
/// the rewrites of those that also hold other rows. Writes no control object and deletes nothing.
#[allow(clippy::too_many_arguments)]
fn plan_replacement<S: RecordSink + ?Sized>(
    store: &mut dyn crate::commit::CommitControlPort,
    timeout: Duration,
    (pipeline_id, stream, index): (&str, &str, usize),
    format: execution::DestinationFormat,
    period: &Period<'_>,
    sink: &mut S,
    memory: &Arc<MemoryBudget>,
    progress: &mut MergeProgress<'_>,
    label: &str,
) -> Result<Replacement> {
    let read_failed = |_| ExecutionError::RepairReplaceRead;
    let pointer =
        crate::commit::read_pointer_snapshot(store, pipeline_id, timeout).map_err(read_failed)?;
    let Some(view) = pointer
        .as_ref()
        .and_then(|pointer| pointer.streams.get(stream))
    else {
        return Ok(Replacement::default());
    };
    let objects = crate::commit::view_objects(store, pipeline_id, stream, view, timeout)
        .map_err(read_failed)?;
    let mut document = None;
    let mut plan = Replacement::default();
    for object in objects {
        progress.checkpoint()?;
        if period.excludes(&object.path) {
            plan.kept.push(object);
            continue;
        }
        if document.is_none() {
            document = Some(
                crate::commit::read_schema_document(
                    store,
                    pipeline_id,
                    &view.identity.schema,
                    timeout,
                )
                .map_err(read_failed)?
                .ok_or(ExecutionError::RepairReplaceRead)?,
            );
        }
        let Some(document) = document.as_ref() else {
            return Err(ExecutionError::RepairReplaceRead);
        };
        let bytes = store
            .read_output(&object, MAX_DEDUP_OBJECT_BYTES, timeout)
            .map_err(read_failed)?;
        // The object's bytes and the rows its rewrite keeps are held at once, one object at a time.
        let memory_failed = || ExecutionError::RepairReplaceMemory(label.to_owned());
        let mut permit = memory
            .reserve_or_fail(bytes.len())
            .map_err(|_| memory_failed())?;
        let per_row = bytes
            .len()
            .div_ceil(usize::try_from(object.records).unwrap_or(usize::MAX).max(1));
        let committed = CommittedObject {
            format,
            bytes: &bytes,
            records: object.records,
            schema_document: document,
            identity: &view.identity,
        };
        let (mut inside, mut retained) = (0_u64, Vec::new());
        sink.visit_committed_rows(&committed, &mut |rows: &[Value]| {
            let (found, rest) = split_rows(rows, &|row| period.holds(row));
            inside += found;
            permit
                .try_grow(per_row.saturating_mul(rest.len()).saturating_mul(2))
                .map_err(|_| memory_failed())?;
            retained.extend(rest);
            Ok(())
        })?;
        if inside == 0 {
            plan.kept.push(object);
            continue;
        }
        plan.rows_removed = plan.rows_removed.saturating_add(inside);
        if !retained.is_empty() {
            let rewritten = sink
                .repair_rewrite_rows(index, &retained)
                .map_err(|_| ExecutionError::Sink)?;
            plan.rewrites.extend(rewritten);
        }
        plan.superseded.push(object);
    }
    Ok(plan)
}

/// The event of a failed step of a replacement, which fails the window before anything is deleted.
fn failed_event(
    pipeline_id: &str,
    repair_id: &str,
    step: &'static str,
    error: &ExecutionError,
) -> Value {
    json!({
        "severity": "ERROR",
        "message": "runnel_repair_replace_failed",
        "pipeline_id": pipeline_id,
        "repair_id": repair_id,
        "step": step,
        "code": error.code(),
    })
}

/// The event of superseded objects left for the next run or `abandon` to delete.
fn deferred_event(pipeline_id: &str, repair_id: &str, reason: &'static str) -> Value {
    json!({
        "severity": "WARNING",
        "message": "runnel_repair_replace_deferred",
        "pipeline_id": pipeline_id,
        "repair_id": repair_id,
        "reason": reason,
        "operator_action": "the next `repair run` of the pipeline, or `repair abandon`, deletes the superseded objects",
    })
}

/// The event of a window whose source read succeeded with no rows: its period was kept.
fn kept_event(pipeline_id: &str, repair_id: &str) -> Value {
    json!({
        "severity": "WARNING",
        "message": "runnel_repair_replace_kept",
        "pipeline_id": pipeline_id,
        "repair_id": repair_id,
        "reason": "source_returned_no_rows",
    })
}

/// The event of superseded objects deleted after the commit that replaced them.
fn settled_event(
    pipeline_id: &str,
    repair_id: &str,
    settled: crate::commit::SettledSuperseded,
) -> Value {
    json!({
        "severity": "INFO",
        "message": "runnel_repair_replace_settled",
        "pipeline_id": pipeline_id,
        "repair_id": repair_id,
        "deleted": settled.deleted,
        "already_gone": settled.already_gone,
        "still_in_view": settled.still_in_view,
    })
}

/// Test builds only (the `crash-points` feature): `RUNNEL_TEST_ABORT_AT=repair_before_delete`
/// stops the process after the commit that replaced a period and before the objects it superseded
/// are deleted, as a crash does. What the process leaves is the record the next `repair run` or
/// `repair abandon` settles. A build without the feature has no such point and reads no variable.
#[cfg(feature = "crash-points")]
fn abort_before_delete() {
    if std::env::var(runnel_core::product::env::TEST_ABORT_AT)
        .is_ok_and(|point| point == "repair_before_delete")
    {
        eprintln!(
            "{}",
            json!({"severity": "WARNING", "message": "runnel_test_abort", "point": "repair_before_delete"})
        );
        std::process::abort();
    }
}

#[cfg(not(feature = "crash-points"))]
fn abort_before_delete() {}

fn say(event: &Value) {
    crate::commit::emit_process_event_line(&event.to_string());
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Whether the windows of the repair of stream `index` replace their period.
    pub(super) fn replaces_period(&self, index: usize) -> bool {
        self.repair_of(index)
            .is_some_and(|repair| repair.dedup == crate::commit::RepairDedup::Replace)
            && !self.sink.repair_commits_in_destination()
            && !self.sink.repair_merges_window()
    }

    /// A window of a replacing repair that read no row replaces nothing: the period stays as it is,
    /// and the run says so, because the destination may hold rows the source no longer returns.
    pub(super) fn keep_empty_period(&mut self) {
        #[cfg(feature = "otel")]
        {
            let span = crate::telemetry::Phase::start("runnel.repair.replace");
            crate::telemetry::repair_replace_kept();
            span.finish(false);
        }
        if let Some((pipeline_id, repair_id)) = self.repair_and_pipeline_ids() {
            say(&kept_event(&pipeline_id, &repair_id));
        }
    }

    fn repair_and_pipeline_ids(&mut self) -> Option<(String, String)> {
        let supervisor = self.lease_supervisor.as_deref()?;
        let repair_id = supervisor.repair_hold()?.repair_id.clone();
        let pipeline_id = supervisor.pipeline_id()?.to_owned();
        Some((pipeline_id, repair_id))
    }

    /// Replace the period of one window: commit `objects` (the window's parts) together with the
    /// removal of what the view held for the period, then delete what the commit superseded.
    pub(super) fn replace_repair_window(
        &mut self,
        index: usize,
        objects: Vec<ObjectRef>,
        (begin, end): (DateTime<Utc>, DateTime<Utc>),
        done_through: DateTime<Utc>,
        carried: &mut Carried,
    ) -> Result<()> {
        crate::sources::failure::set_step("repair_replace");
        #[cfg(feature = "otel")]
        let span = crate::telemetry::Phase::start("runnel.repair.replace");
        let result =
            self.replace_repair_window_inner(index, objects, (begin, end), done_through, carried);
        #[cfg(feature = "otel")]
        span.finish(result.is_err());
        result
    }

    fn replace_repair_window_inner(
        &mut self,
        index: usize,
        objects: Vec<ObjectRef>,
        window: (DateTime<Utc>, DateTime<Utc>),
        done_through: DateTime<Utc>,
        carried: &mut Carried,
    ) -> Result<()> {
        let ids = self.repair_and_pipeline_ids();
        let fail = |step: &'static str, error: ExecutionError| {
            #[cfg(feature = "otel")]
            crate::telemetry::repair_replace_failure(step);
            if let Some((pipeline_id, repair_id)) = &ids {
                say(&failed_event(pipeline_id, repair_id, step, &error));
            }
            error
        };
        let replacement = self
            .plan_period_replacement(index, window)
            .map_err(|error| {
                let step = if matches!(error, ExecutionError::Sink) {
                    "rewrite"
                } else {
                    "read"
                };
                fail(step, error)
            })?;
        if replacement.superseded.is_empty() {
            // Nothing of the period is in the view: the window is added as an append adds it.
            return self.commit_repair_progress(index, objects, done_through, carried);
        }
        self.record_superseded(index, &replacement.superseded)
            .map_err(|error| fail("record", error))?;
        let mut written = objects;
        written.extend(replacement.rewrites.iter().cloned());
        // The rows of the period that the window removes are counted with the window's progress,
        // in the same commit.
        carried.counts.rows_removed = carried
            .counts
            .rows_removed
            .saturating_add(replacement.rows_removed);
        self.commit_repair_objects(
            index,
            written,
            Some(&replacement.kept),
            done_through,
            carried,
        )
        .map_err(|error| fail("commit", error))?;
        if let Some(report) = self.report.repair.as_mut() {
            report.counts.rows_removed = report
                .counts
                .rows_removed
                .saturating_add(replacement.rows_removed);
        }
        #[cfg(feature = "otel")]
        crate::telemetry::repair_rows_removed(replacement.rows_removed);
        abort_before_delete();
        self.settle_repair_superseded(true);
        Ok(())
    }

    /// Read the view and find what the window replaces (see [`plan_replacement`]).
    fn plan_period_replacement(
        &mut self,
        index: usize,
        (begin, end): (DateTime<Utc>, DateTime<Utc>),
    ) -> Result<Replacement> {
        self.before_effect()?;
        let left = self.work_remaining()?;
        let resolution = self
            .repair_of(index)
            .cloned()
            .ok_or(ExecutionError::Configuration)?;
        let plan = self.plan;
        let position = plan.selected.iter().position(|item| *item == index);
        let (Some(stream_key), Some(format)) = (
            position.and_then(|position| plan.selected_stream_keys.get(position)),
            plan.destination().map(|destination| destination.format),
        ) else {
            return Err(ExecutionError::Configuration);
        };
        let cursor_field = resolution.cursor_field().to_owned();
        let period = Period {
            resolution: &resolution,
            begin,
            end,
            cursor_path: vec![cursor_field.clone()],
            folders_by_cursor: plan
                .date_partitioning_of(index)
                .is_some_and(|policy| policy.source_path() == [cursor_field]),
        };
        let label = crate::commit::stream_label(stream_key);
        let memory = self.usage.memory().clone();
        let now = self.clock.now();
        let clock = &*self.clock;
        let cancellation = self.cancellation;
        let sink = &mut *self.sink;
        let supervisor = self
            .lease_supervisor
            .as_deref_mut()
            .ok_or(ExecutionError::Configuration)?;
        let pipeline_id = supervisor
            .pipeline_id()
            .ok_or(ExecutionError::Configuration)?
            .to_owned();
        let mut outcome: Option<Result<Replacement>> = None;
        supervisor.with_checkpoint_control(now, left, &mut |store, timeout| {
            let elapsed = || clock.elapsed();
            let mut progress = MergeProgress {
                elapsed: &elapsed,
                cancellation,
                ends_at: clock.elapsed().saturating_add(timeout),
            };
            outcome = Some(plan_replacement(
                store,
                timeout,
                (&pipeline_id, stream_key, index),
                format,
                &period,
                &mut *sink,
                &memory,
                &mut progress,
                &label,
            ));
        });
        // A budget that left no time to read is the lease's end, not a view with nothing to replace.
        outcome.ok_or(ExecutionError::Lease)?
    }

    /// Record the objects the window's commit removes from the view, before the commit.
    fn record_superseded(&mut self, index: usize, superseded: &[ObjectRef]) -> Result<()> {
        self.before_effect()?;
        let left = self.work_remaining()?;
        let position = self.plan.selected.iter().position(|item| *item == index);
        let Some(stream_key) =
            position.and_then(|position| self.plan.selected_stream_keys.get(position))
        else {
            return Err(ExecutionError::Configuration);
        };
        let Some((pipeline_id, repair_id)) = self.repair_and_pipeline_ids() else {
            return Err(ExecutionError::Configuration);
        };
        let now = self.clock.now();
        let supervisor = self
            .lease_supervisor
            .as_deref_mut()
            .ok_or(ExecutionError::Configuration)?;
        let mut outcome = None;
        supervisor.with_checkpoint_control(now, left, &mut |store, timeout| {
            outcome = Some(crate::commit::write_superseded(
                store,
                &pipeline_id,
                &repair_id,
                stream_key,
                superseded,
                timeout,
            ));
        });
        match outcome {
            Some(Ok(())) => Ok(()),
            Some(Err(_)) => Err(ExecutionError::CheckpointCommit),
            None => Err(ExecutionError::Lease),
        }
    }

    /// Delete the objects the repair's commits superseded, if any are recorded. `pending` is true
    /// right after a commit that recorded some: a delete that fails or finds no time is then
    /// reported as deferred. At the start of a run it is false, and a record that is not there
    /// says nothing. Never fails the run: what is not deleted now is deleted by the next settle.
    pub(super) fn settle_repair_superseded(&mut self, pending: bool) {
        let Some((pipeline_id, repair_id)) = self.repair_and_pipeline_ids() else {
            return;
        };
        let deferred = |reason: &'static str| {
            #[cfg(feature = "otel")]
            crate::telemetry::repair_replace_failure("delete");
            say(&deferred_event(&pipeline_id, &repair_id, reason));
        };
        let Ok(left) = self.work_remaining() else {
            if pending {
                deferred("no_time");
            }
            return;
        };
        let now = self.clock.now();
        let Some(supervisor) = self.lease_supervisor.as_deref_mut() else {
            return;
        };
        let mut outcome = None;
        supervisor.with_checkpoint_control(now, left, &mut |store, timeout| {
            outcome = Some(crate::commit::settle_superseded(
                store,
                &pipeline_id,
                timeout,
            ));
        });
        match outcome {
            Some(Ok(settled))
                if settled.deleted + settled.already_gone + settled.still_in_view > 0 =>
            {
                #[cfg(feature = "otel")]
                crate::telemetry::repair_objects_deleted(settled.deleted);
                say(&settled_event(&pipeline_id, &repair_id, settled));
            }
            Some(Ok(_)) => {}
            Some(Err(_)) => deferred("storage_failed"),
            None if pending => deferred("no_time"),
            None => {}
        }
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/execution/repair_replace/tests.rs"]
mod tests;
