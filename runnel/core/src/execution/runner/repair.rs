//! A repair's read: the windows of its range one after another, each committed with its progress.
//!
//! The live read cuts its windows from the committed cursor and the configured bounds, and every
//! checkpoint it commits moves that cursor. A repair does neither: its windows are cut by
//! [`RepairResolution::window_from`] from the range it was given, each is sent to the source as the
//! interval of the request, and each is committed through
//! [`LeaseSupervisor::commit_repair_window`], which moves the repair's entry and never the live
//! cursor. The windows' rows are kept by a filter on the window (see `read_window::Judge`).
use super::super as execution;
use super::Runner;
use super::parent_rows::ParentRows;
use super::partitions::PartitionProduct;
use super::read_window::Window;
use chrono::{DateTime, Utc};
use execution::{
    CancellationPort, Clock, ExecutionError, HttpPort, Mode, RecordSink, RecordVerdict,
    RepairResolution, RepairStop, Result, Stream,
};
use serde_json::{Map, Value};

mod replace;

/// What the records of one window of a repair are judged against.
#[derive(Clone, Copy)]
pub(super) struct RepairFilter<'w> {
    resolution: &'w RepairResolution,
    begin: DateTime<Utc>,
    end: DateTime<Utc>,
}

impl RepairFilter<'_> {
    /// What the window does with a record whose cursor value is `value`.
    pub(super) fn judge(&self, value: &Value) -> Option<RecordVerdict> {
        self.resolution.judge(value, self.begin, self.end)
    }

    pub(super) fn cursor_field(&self) -> &str {
        self.resolution.cursor_field()
    }

    pub(super) fn parse_cursor_day(&self, value: &Value) -> Option<chrono::NaiveDate> {
        self.resolution.parse_cursor_day(value)
    }
}

/// Windows read since the last commit that wrote nothing: their progress rides on the next
/// commit, so a quiet range does not write the pointer once per window.
#[derive(Default)]
struct Carried {
    windows: u64,
    counts: crate::commit::RepairCounts,
}

/// The partitions a repair reads in every window, each with the instant its reads end.
pub(super) enum RepairTargets<'a> {
    /// A stream without partitions: the one empty partition, read through the range.
    One(&'a Map<String, Value>, DateTime<Utc>),
    /// A stream with partitions: the ordinals of `product` in the order of their keys, each with
    /// the instant its reads end (its live cursor, one granularity on, or the range's end).
    Many(&'a PartitionProduct, Vec<(usize, DateTime<Utc>)>),
}

impl RepairTargets<'_> {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::One(..) => 1,
            Self::Many(_, order) => order.len(),
        }
    }

    /// The `n`th partition and where its reads end.
    pub(super) fn get(&self, n: usize) -> (Map<String, Value>, DateTime<Utc>) {
        match self {
            Self::One(partition, limit) => ((*partition).clone(), *limit),
            Self::Many(product, order) => {
                let (ordinal, limit) = order[n];
                (product.partition(ordinal), limit)
            }
        }
    }
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// The repair this run performs on stream `index`, when it is that stream's.
    pub(super) fn repair_of(&self, index: usize) -> Option<&RepairResolution> {
        let plan = self.plan;
        plan.repair
            .as_ref()
            .filter(|repair| repair.stream_index == index)
    }

    /// Read every window of the repair of stream `index` that its entry has not committed, one commit
    /// per window that wrote a row and one for the quiet windows after the last of them.
    ///
    /// A window is read through every partition the live run would read for it (each up to its own
    /// live cursor, one granularity on) and committed once, so that a window's rows of all partitions
    /// and the repair's progress are one swap, and a replacement of the window's period deletes it
    /// once, after every partition of it is staged. A partition that appears between two runs is read
    /// in every later window.
    ///
    /// Returns `true` when the sink stopped the read, which a repair never asks for.
    pub(super) fn read_repair_windows(
        &mut self,
        stream: &Stream,
        index: usize,
        targets: &RepairTargets<'_>,
        projection: Option<&super::parent_rows::ParentProjection>,
        collected: &mut ParentRows,
    ) -> Result<bool> {
        let resolution = self
            .repair_of(index)
            .cloned()
            .ok_or(ExecutionError::Configuration)?;
        let resolution = &resolution;
        if self.repair_source_count.is_some() {
            // Counting reads each partition through the range, without a lease or a write.
            for n in 0..targets.len() {
                let (partition, limit) = targets.get(n);
                let state = self.state_for_partition(index, stream, &partition)?;
                self.count_repair_windows(
                    stream,
                    index,
                    resolution,
                    (resolution.from, limit),
                    (&partition, &state),
                    projection,
                    collected,
                )?;
            }
            return Ok(false);
        }
        let begin = self
            .lease_supervisor
            .as_deref()
            .and_then(|supervisor| supervisor.repair_hold())
            .map(|hold| hold.done_through)
            .ok_or(ExecutionError::Configuration)?;
        // A repair commits through the run's control store, one object set per window. An
        // `append_deduped` stream's sink holds each window and merges it into the view instead.
        if !matches!(self.mode, Mode::Extract)
            || !(self.sink.wants_checkpoints() || self.sink.repair_merges_window())
        {
            return Err(ExecutionError::Configuration);
        }
        let mut position = begin;
        self.report.repair.get_or_insert_with(Default::default);
        // What a window of an earlier run superseded and did not get to delete is deleted first.
        if self.replaces_period(index) {
            self.settle_repair_superseded(false);
        }
        let mut carried = Carried::default();
        let mut stopped = None;
        let mut windows_read = 0u32;
        let mut committed_through = self.report.repair.as_ref().and_then(|r| r.done_through);
        while let Some(window) = resolution
            .window_from(position)
            .map_err(|_| ExecutionError::Configuration)?
        {
            self.before_effect()?;
            // A run that cannot hold another window ends between two windows, with everything it
            // committed kept and the rest left to the next run.
            if self.report.partitions >= self.limits.partitions {
                stopped = Some(RepairStop::WindowLimit);
                break;
            }
            if self.work_remaining().is_err() {
                stopped = Some(RepairStop::Deadline);
                break;
            }
            // A live run that asked for the pipeline is served at the next boundary. The first
            // window of a run is always read, so a repair that is asked again and again still
            // advances.
            let yield_now = windows_read > 0 && {
                let now = self.clock.now();
                self.lease_supervisor
                    .as_deref_mut()
                    .is_some_and(|supervisor| supervisor.repair_yield_requested(now))
            };
            if yield_now {
                stopped = Some(RepairStop::Yield);
                break;
            }
            windows_read += 1;
            #[cfg(feature = "otel")]
            let mut phase = crate::telemetry::RepairWindow::start();
            // OUTPUT CONTRACT (repair rows): the rows this window reads, of every partition, are one
            // commit unit. When a destination writes the output contract, they take
            // `_runnel_loaded_at` here, one value for the whole window, and `_runnel_metadata_json`
            // with `origin_type = "repair"` beside the repair's `run_id`. Today the record context
            // comes once per run from `Lease::record_context` (`lease.rs`), which is the live run's
            // unit; a repair window needs its own value from this point.
            let before = self.report.records;
            let outside_before = self.outside_range_rows();
            for n in 0..targets.len() {
                let (partition, limit) = targets.get(n);
                // A partition whose reads end before this window has nothing in it.
                let Some(part) = resolution
                    .window_before(window.begin, limit)
                    .map_err(|_| ExecutionError::Configuration)?
                else {
                    continue;
                };
                self.before_effect()?;
                #[cfg(feature = "otel")]
                let mut partition_phase = matches!(targets, RepairTargets::Many(..))
                    .then(crate::telemetry::RepairPartition::start);
                let state = self.state_for_partition(index, stream, &partition)?;
                let interval = Map::from_iter([
                    ("start_time".to_owned(), Value::from(part.request_start)),
                    ("end_time".to_owned(), Value::from(part.request_end)),
                ]);
                let read_window = Window {
                    stream,
                    index,
                    partition: &partition,
                    state: &state,
                    parent: false,
                    auxiliary: false,
                    schema_sample: false,
                    client_window: None,
                    repair: Some(RepairFilter {
                        resolution,
                        begin: part.begin,
                        end: part.end,
                    }),
                    projection,
                };
                // A split after a delivered page is refused (`reject_replay`), as the live read does.
                if self.read_window_group(&read_window, interval, 0, collected, true)? {
                    return Err(ExecutionError::Configuration);
                }
                #[cfg(feature = "otel")]
                if let Some(phase) = partition_phase.as_mut() {
                    phase.complete();
                }
            }
            let written = (self.report.records - before) as u64;
            carried.windows += 1;
            carried.counts.rows_written += written;
            carried.counts.rows_outside_range += self.outside_range_rows() - outside_before;
            let skipped = self.repair_dedup_window_counts();
            carried.counts.rows_skipped_existing += skipped.rows_skipped_existing;
            carried.counts.rows_skipped_unchanged += skipped.rows_skipped_unchanged;
            carried.counts.existing_rows_without_key += skipped.existing_rows_without_key;
            position = window.end;
            if let Some(report) = self.report.repair.as_mut() {
                report.windows += 1;
                report.counts.rows_written += written;
                report.done_through = Some(position);
            }
            if self.sink.repair_commits_in_destination() {
                // A table sink commits the window's rows and progress in one transaction of its own.
                // A window that staged nothing is carried, as an object destination carries it.
                if written > 0 {
                    self.commit_repair_in_destination(
                        index,
                        (window.begin, window.end),
                        written,
                        &mut carried,
                    )?;
                    committed_through = Some(position);
                }
                #[cfg(feature = "otel")]
                phase.complete();
                continue;
            }
            let objects = if self.sink.repair_merges_window() {
                // The window's rows are in the sink. They replace the view as the merge of the view
                // and themselves, one row per key; a window that read none leaves the view as it is.
                if written > 0 {
                    self.merge_repair_window(index)?
                } else {
                    Vec::new()
                }
            } else {
                self.sink
                    .take_checkpoint_objects(index)
                    .map_err(|_| ExecutionError::Sink)?
                    .ok_or(ExecutionError::Configuration)?
            };
            if !objects.is_empty() {
                if self.replaces_period(index) {
                    // The window's parts replace the period's rows: written, committed with the
                    // removal of the superseded objects, and only then are those deleted.
                    self.replace_repair_window(
                        index,
                        objects,
                        (window.begin, window.end),
                        position,
                        &mut carried,
                    )?;
                } else {
                    self.commit_repair_progress(index, objects, position, &mut carried)?;
                }
                committed_through = Some(position);
            } else if self.replaces_period(index) {
                // The read succeeded and returned no rows: the period is kept, never emptied.
                self.keep_empty_period();
            }
            // What the window committed is in the view now: the next window reads its folders again.
            if let Some(state) = self.repair_dedup.as_mut() {
                state.window_committed();
            }
            #[cfg(feature = "otel")]
            phase.complete();
        }
        if carried.windows > 0 && stopped == Some(RepairStop::Deadline) {
            // No work time is left to commit with: the quiet windows are read again by the next
            // run, and this run reports only what it committed.
            if let Some(report) = self.report.repair.as_mut() {
                report.windows -= carried.windows;
                report.counts.rows_outside_range -= carried.counts.rows_outside_range;
                report.counts.rows_skipped_existing -= carried.counts.rows_skipped_existing;
                report.counts.rows_skipped_unchanged -= carried.counts.rows_skipped_unchanged;
                report.counts.existing_rows_without_key -= carried.counts.existing_rows_without_key;
                report.done_through = committed_through;
            }
        } else if carried.windows > 0 {
            if self.sink.repair_commits_in_destination() {
                self.commit_repair_quiet_in_destination(index, position, &mut carried)?;
            } else {
                self.commit_repair_progress(index, Vec::new(), position, &mut carried)?;
            }
        }
        if let Some(stop) = stopped {
            self.report.windows_remaining = true;
            if let Some(report) = self.report.repair.as_mut() {
                report.stopped = Some(stop);
            }
        }
        // Each partition this run passed through: read in every window it took, or stopped with
        // the windows that were left.
        #[cfg(feature = "otel")]
        if matches!(targets, RepairTargets::Many(..)) {
            for _ in 0..targets.len() {
                crate::telemetry::repair_partition(if stopped.is_some() {
                    "stopped"
                } else {
                    "read"
                });
            }
        }
        Ok(false)
    }

    /// Merge the window just read into the stream's committed view, by the stream's own dedup rule,
    /// and return the objects of the merged view, which the window's commit puts in place of the
    /// view's. The rule is a live `append_deduped` run's, applied to the view as committed now: the
    /// version with the greatest cursor value wins, and on a tie the one extracted last. The view is
    /// read under the repair's lease, so no other writer moves it before the commit.
    fn merge_repair_window(&mut self, index: usize) -> Result<Vec<crate::commit::ObjectRef>> {
        crate::sources::failure::set_step("repair_merge");
        #[cfg(feature = "otel")]
        let span = crate::telemetry::Phase::start("runnel.repair.merge");
        let merged = self.merge_repair_window_inner(index);
        #[cfg(feature = "otel")]
        span.finish(merged.is_err());
        merged
    }

    fn merge_repair_window_inner(&mut self, index: usize) -> Result<Vec<crate::commit::ObjectRef>> {
        self.before_effect()?;
        let left = self.work_remaining()?;
        let plan = self.plan;
        let position = plan.selected.iter().position(|item| *item == index);
        let (Some(stream_key), Some(destination)) = (
            position.and_then(|position| plan.selected_stream_keys.get(position)),
            plan.destination(),
        ) else {
            return Err(ExecutionError::Configuration);
        };
        let (primary_keys, cursors) =
            crate::dedup::deduplication_keys(&plan.selected_stream_descriptors(), |stream| {
                (destination.schema_of(stream), plan.mapper_of(stream))
            })?;
        let max_bytes = self.limits.total_bytes.min(crate::dedup::MAX_DEDUP_BYTES);
        let metrics = self.sink.destination_buffer_metrics();
        let read_cap = match metrics.limit_bytes {
            0 => max_bytes,
            limit => max_bytes.min(limit.saturating_sub(metrics.buffered_bytes)),
        };
        let max_records = self.limits.records;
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
        let mut outcome: Option<Result<Vec<crate::commit::ObjectRef>>> = None;
        let mut keys = Some((primary_keys, cursors));
        supervisor.with_checkpoint_control(now, left, &mut |store, timeout| {
            let Some((primary_keys, cursors)) = keys.take() else {
                return;
            };
            let elapsed = || clock.elapsed();
            let mut progress = MergeProgress {
                elapsed: &elapsed,
                cancellation,
                ends_at: clock.elapsed().saturating_add(timeout),
            };
            outcome = Some(
                read_merge_view(store, timeout, &pipeline_id, stream_key, read_cap).and_then(
                    |committed| {
                        sink.merge_repair_window(
                            index,
                            crate::dedup::DeduplicationInput {
                                committed_objects: std::collections::BTreeMap::from([(
                                    index, committed,
                                )]),
                                primary_keys,
                                cursors,
                                max_records,
                                max_bytes,
                            },
                            &mut progress,
                        )
                    },
                ),
            );
        });
        // A budget that left no time for the merge is the lease's end, not an empty merge.
        outcome.ok_or(ExecutionError::Lease)?
    }

    /// Read every window of `[resolution.from, resolution.to)` without claiming a lease or writing
    /// anything, counting source rows and deduplication outcomes per UTC day (`plan --count source`).
    #[allow(clippy::too_many_arguments)]
    fn count_repair_windows(
        &mut self,
        stream: &Stream,
        index: usize,
        resolution: &RepairResolution,
        (begin, limit): (DateTime<Utc>, DateTime<Utc>),
        (partition, state): (&Map<String, Value>, &Map<String, Value>),
        projection: Option<&super::parent_rows::ParentProjection>,
        collected: &mut ParentRows,
    ) -> Result<bool> {
        let mut position = begin;
        let mut partial = false;
        while let Some(window) = resolution
            .window_before(position, limit)
            .map_err(|_| ExecutionError::Configuration)?
        {
            self.before_effect()?;
            if self.report.partitions >= self.limits.partitions || self.work_remaining().is_err() {
                partial = true;
                break;
            }
            let interval = Map::from_iter([
                ("start_time".to_owned(), Value::from(window.request_start)),
                ("end_time".to_owned(), Value::from(window.request_end)),
            ]);
            let read_window = Window {
                stream,
                index,
                partition,
                state,
                parent: false,
                auxiliary: false,
                schema_sample: false,
                client_window: None,
                repair: Some(RepairFilter {
                    resolution,
                    begin: window.begin,
                    end: window.end,
                }),
                projection,
            };
            match self.read_window_group(&read_window, interval, 0, collected, true) {
                Ok(false) => {
                    position = window.end;
                    if let Some(count) = self.repair_source_count.as_mut()
                        && !resolution.partitioned
                    {
                        count.counted_through = Some(position);
                    }
                }
                Ok(true) => return Err(ExecutionError::Configuration),
                Err(ExecutionError::Budget | ExecutionError::Deadline) => {
                    partial = true;
                    break;
                }
                Err(error) => return Err(error),
            }
        }
        if let Some(count) = self.repair_source_count.as_mut() {
            count.partial |= partial;
            // A stream with partitions is counted through the range once its last partition is.
            if !partial && !resolution.partitioned {
                count.counted_through = Some(resolution.to);
            }
        }
        Ok(false)
    }

    /// The rows of this run dropped so far for lying outside the repair's range.
    fn outside_range_rows(&self) -> u64 {
        self.report
            .repair
            .as_ref()
            .map_or(0, |report| report.counts.rows_outside_range)
    }

    /// Commit one window that staged `written` rows through the table sink, with the progress
    /// `carried` holds, and fold what the sink wrote and skipped into the run's report.
    fn commit_repair_in_destination(
        &mut self,
        index: usize,
        (begin, end): (DateTime<Utc>, DateTime<Utc>),
        written: u64,
        carried: &mut Carried,
    ) -> Result<()> {
        crate::sources::failure::set_step("checkpoint");
        self.before_effect()?;
        self.work_remaining()?;
        let committed = self.sink_commit_repair(index, begin, end, end, carried)?;
        // The report counted the staged rows as written: the sink says how many were.
        if let Some(report) = self.report.repair.as_mut() {
            report.counts.rows_written =
                report.counts.rows_written - written + committed.counts.rows_written;
            report.counts.rows_skipped_existing += committed.counts.rows_skipped_existing;
            report.counts.rows_skipped_unchanged += committed.counts.rows_skipped_unchanged;
            report.counts.existing_rows_without_key += committed.counts.existing_rows_without_key;
        }
        *carried = Carried::default();
        Ok(())
    }

    /// Commit the progress of windows that staged nothing, through the table sink.
    fn commit_repair_quiet_in_destination(
        &mut self,
        index: usize,
        done_through: DateTime<Utc>,
        carried: &mut Carried,
    ) -> Result<()> {
        crate::sources::failure::set_step("checkpoint");
        self.before_effect()?;
        self.work_remaining()?;
        self.sink_commit_repair(index, done_through, done_through, done_through, carried)?;
        *carried = Carried::default();
        Ok(())
    }

    fn sink_commit_repair(
        &mut self,
        index: usize,
        begin: DateTime<Utc>,
        end: DateTime<Utc>,
        done_through: DateTime<Utc>,
        carried: &Carried,
    ) -> Result<execution::RepairWindowCommitted> {
        let Some(repair_id) = self
            .lease_supervisor
            .as_deref()
            .and_then(|supervisor| supervisor.repair_hold())
            .map(|hold| hold.repair_id.clone())
        else {
            return Err(ExecutionError::Configuration);
        };
        // A table sink knows no merge value: an `append_deduped` window is merged by its own
        // statement, and the rule it takes for its rows is the replacing one.
        let dedup = match self.repair_of(index).map(|repair| repair.dedup) {
            Some(crate::commit::RepairDedup::Merge) => crate::commit::RepairDedup::Replace,
            Some(dedup) => dedup,
            None => return Err(ExecutionError::Configuration),
        };
        self.settle_undeclared(index)?;
        self.publish_schema_observations();
        let expected = self
            .lease_supervisor
            .as_deref()
            .and_then(|supervisor| supervisor.pointer_generation());
        let window = execution::RepairWindowCommit {
            repair_id: &repair_id,
            dedup,
            begin,
            end,
            done_through,
            windows: carried.windows,
            counts: carried.counts,
        };
        let clock = &*self.clock;
        let committed = self
            .sink
            .commit_repair_window(index, &window, expected, &|| clock.now())
            .map_err(|error| match error {
                // A failed check of the window's rows is the run's own failure, not a commit's.
                ExecutionError::QualityCheckFailed => error,
                _ => ExecutionError::CheckpointCommit,
            })?;
        #[cfg(feature = "otel")]
        crate::telemetry::repair_commit(carried.windows, committed.counts.rows_written);
        if let (Some(generation), Some(supervisor)) =
            (committed.generation, self.lease_supervisor.as_deref_mut())
        {
            supervisor.adopt_pointer_generation(generation);
        }
        Ok(committed)
    }

    /// Commit `objects` (none for quiet windows) with the progress `carried` holds, then publish
    /// the objects to the raw folder as a live checkpoint does.
    fn commit_repair_progress(
        &mut self,
        index: usize,
        objects: Vec<crate::commit::ObjectRef>,
        done_through: DateTime<Utc>,
        carried: &mut Carried,
    ) -> Result<()> {
        self.commit_repair_objects(index, objects, None, done_through, carried)
    }

    /// [`commit_repair_progress`](Self::commit_repair_progress), or with `kept` the commit of a
    /// replacement: the stream's view becomes `kept` followed by `objects`.
    fn commit_repair_objects(
        &mut self,
        index: usize,
        objects: Vec<crate::commit::ObjectRef>,
        kept: Option<&[crate::commit::ObjectRef]>,
        done_through: DateTime<Utc>,
        carried: &mut Carried,
    ) -> Result<()> {
        crate::sources::failure::set_step("checkpoint");
        self.before_effect()?;
        self.work_remaining()?;
        let position = self.plan.selected.iter().position(|item| *item == index);
        let (Some(key), Some(identity)) = (
            position.and_then(|position| self.plan.selected_stream_keys.get(position)),
            self.plan.output_identity_of(index).cloned(),
        ) else {
            return Err(ExecutionError::Configuration);
        };
        let Some(repair_id) = self
            .lease_supervisor
            .as_deref()
            .and_then(|supervisor| supervisor.repair_hold())
            .map(|hold| hold.repair_id.clone())
        else {
            return Err(ExecutionError::Configuration);
        };
        let progress = crate::commit::RepairProgress {
            repair_id,
            done_through,
            windows: carried.windows,
            counts: carried.counts,
        };
        self.publish_schema_observations();
        let wrote_objects = !objects.is_empty();
        let supervisor = self
            .lease_supervisor
            .as_deref_mut()
            .ok_or(ExecutionError::Configuration)?;
        let (clock, cancellation) = (&*self.clock, self.cancellation);
        let (budget, start) = (self.limits.elapsed, self.start);
        // The commit stops when the run is cancelled or out of work time.
        let work_left = || {
            if cancellation.is_some_and(CancellationPort::is_cancelled) {
                return None;
            }
            budget
                .checked_sub(clock.elapsed().saturating_sub(start))
                .filter(|left| !left.is_zero())
        };
        let observation = self.report.source_schema_observations.get(&index).copied();
        let committed = match kept {
            Some(kept) => supervisor.commit_repair_replacement(
                key,
                &identity,
                objects,
                kept,
                &progress,
                observation,
                &|| clock.now(),
                &work_left,
            ),
            None => supervisor.commit_repair_window(
                key,
                &identity,
                objects,
                &progress,
                observation,
                &|| clock.now(),
                &work_left,
            ),
        };
        let generation = match committed {
            Err(ExecutionError::Cancelled)
                if !cancellation.is_some_and(CancellationPort::is_cancelled) =>
            {
                return Err(ExecutionError::Deadline);
            }
            result => result?,
        };
        if let Some(generation) = generation {
            #[cfg(feature = "otel")]
            crate::telemetry::repair_commit(carried.windows, carried.counts.rows_written);
            if let Some(supervisor) = self.lease_supervisor.as_deref_mut() {
                supervisor.adopt_pointer_generation(generation);
            }
            if wrote_objects {
                self.publish_view_after_checkpoint(index);
            }
        }
        *carried = Carried::default();
        Ok(())
    }
}

impl execution::ExecutionPlan {
    /// The state a repair's deduplication reads the destination's rows into memory with. A table
    /// sink compares keys in the table, inside the window's transaction, so it gets none.
    pub(super) fn repair_dedup_state(
        &self,
        table_sink: bool,
    ) -> Option<super::repair_dedup::RepairDedupState> {
        self.repair
            .as_ref()
            .filter(|_| !table_sink)
            .and_then(|repair| {
                super::repair_dedup::RepairDedupState::new(
                    repair.dedup,
                    self.primary_key_paths(repair.stream_index)
                        .map(<[_]>::to_vec)
                        .unwrap_or_default(),
                    self.mapper_of(repair.stream_index)
                        .map(|mapper| super::repair_dedup::StoredShape::of(mapper.format_schema()))
                        .unwrap_or_default(),
                )
            })
    }
}

/// The run's lease, deadline and cancellation, as a merge of one window checks them: before it
/// reads or writes an object, and when it bounds a write.
struct MergeProgress<'a> {
    elapsed: &'a dyn Fn() -> std::time::Duration,
    cancellation: Option<&'a dyn CancellationPort>,
    /// The run's elapsed time at which the budget the merge was given ends.
    ends_at: std::time::Duration,
}

impl MergeProgress<'_> {
    fn left(&self) -> std::time::Duration {
        self.ends_at.saturating_sub((self.elapsed)())
    }
}

impl execution::DeduplicationProgress for MergeProgress<'_> {
    fn checkpoint(&mut self) -> Result<()> {
        if self
            .cancellation
            .is_some_and(CancellationPort::is_cancelled)
        {
            return Err(ExecutionError::Cancelled);
        }
        if self.left().is_zero() {
            return Err(ExecutionError::Deadline);
        }
        Ok(())
    }

    fn bound_write_timeout(
        &mut self,
        requested: std::time::Duration,
    ) -> Result<std::time::Duration> {
        self.checkpoint()?;
        Ok(requested.min(self.left()))
    }
}

/// The objects of the stream's committed view, read whole and in view order, as a live
/// `append_deduped` run reads them: at most `max_bytes` of them, or the read is refused before any
/// object is read. A stream with no view yet reads nothing.
fn read_merge_view(
    store: &mut dyn crate::commit::CommitControlPort,
    timeout: std::time::Duration,
    pipeline_id: &str,
    stream: &str,
    max_bytes: usize,
) -> Result<Vec<Vec<u8>>> {
    let pointer = crate::commit::read_pointer_snapshot(store, pipeline_id, timeout)
        .map_err(|_| ExecutionError::Sink)?;
    let Some(view) = pointer
        .as_ref()
        .and_then(|pointer| pointer.streams.get(stream))
    else {
        return Ok(Vec::new());
    };
    let objects = crate::commit::view_objects(store, pipeline_id, stream, view, timeout)
        .map_err(|_| ExecutionError::Sink)?;
    // A view that cannot fit is refused before any of its objects is read.
    objects
        .iter()
        .try_fold(0_usize, |total, object| {
            total.checked_add(usize::try_from(object.bytes).ok()?)
        })
        .filter(|total| *total <= max_bytes)
        .ok_or(ExecutionError::DedupBufferExceeded)?;
    let mut read = 0_usize;
    let mut committed = Vec::with_capacity(objects.len());
    for object in &objects {
        let bytes = store
            .read_output(object, max_bytes.saturating_sub(read), timeout)
            .map_err(|_| ExecutionError::Sink)?;
        read = read.saturating_add(bytes.len());
        committed.push(bytes);
    }
    Ok(committed)
}
