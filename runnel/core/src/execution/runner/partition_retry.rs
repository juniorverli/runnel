//! The run's half of `partition_retry` (see [`crate::partition_retry`]): what reading a partition
//! gave, the retry pass over a stream's owed partitions, and the owed set it leaves in the stream's
//! cursor candidate, so the set is published by the same commit as the rows.
use super::super as execution;
use super::Runner;
use crate::partition_retry::{
    CODE_UNSUPPORTED, OwedLedger, OwedReason, PARTITION_RETRY_FIELD, PartitionOutcome,
    PartitionRetryConfig, PartitionRetryReport, PartitionWatch, decode_owed, owed_state_key,
};
use crate::{ValidationFailure, diagnostic};
use execution::cursor::{CursorKind, Partition};
use execution::file_stage::file_states;
use execution::{Clock, ExecutionError, ExecutionPlan, HttpPort, Mode, RecordSink, Result, Stream};
use serde_json::{Map, Value};
use std::time::Duration;

/// The run time the retry pass leaves: no owed partition is read again with less, so a slow answer
/// never turns the run's deadline into a failed run.
pub(crate) const RETRY_PASS_TIME_HEADROOM: Duration = Duration::from_secs(30);

impl ExecutionPlan {
    /// Whether `key`, in the per-partition state of stream `index`, holds its owed set.
    pub(in crate::execution) fn is_owed_state_key(&self, index: usize, key: &str) -> bool {
        self.available_stream_keys
            .get(index)
            .is_some_and(|stream_key| key == owed_state_key(stream_key))
    }

    /// Whether the retry covers stream `index`: selected incremental, read once per record of one
    /// parent (`incremental_dependency`, no `extra_fields`), with a datetime cursor in one window.
    fn retries_partitions_of(&self, index: usize) -> bool {
        let Some(position) = self.selected.iter().position(|selected| *selected == index) else {
            return false;
        };
        let Some(stream) = self.streams.get(index) else {
            return false;
        };
        self.source_document_plan.is_none()
            && self.selected_modes.get(position) == Some(&execution::SyncMode::Incremental)
            && stream.partitioned_state()
            && stream
                .cursor
                .as_ref()
                .is_some_and(|cursor| cursor.kind == CursorKind::Datetime && cursor.step.is_none())
            && matches!(
                &stream.partition,
                Some(Partition::Parent {
                    incremental_dependency: true,
                    others,
                    extras,
                    ..
                }) if others.is_empty() && extras.iter().all(Vec::is_empty)
            )
    }

    /// Install the selected streams that declare `partition_retry`. The loader calls this after
    /// compilation.
    ///
    /// # Errors
    /// The block is malformed, or the stream is not one the retry covers.
    pub(crate) fn attach_partition_retry(
        &mut self,
        pipeline: &Value,
    ) -> std::result::Result<(), ValidationFailure> {
        let discovered = self.discover_streams_by_index();
        let selections = pipeline.get("streams").and_then(Value::as_array);
        for (position, selection) in selections.into_iter().flatten().enumerate() {
            let Some(block) = selection.get(PARTITION_RETRY_FIELD) else {
                continue;
            };
            let at = format!("/streams/{position}/{PARTITION_RETRY_FIELD}");
            let config = PartitionRetryConfig::parse(block, &at).map_err(ValidationFailure)?;
            let (name, namespace) = (
                selection.get("name").and_then(Value::as_str),
                selection.get("namespace").and_then(Value::as_str),
            );
            let index = self.selected.iter().copied().find(|index| {
                discovered.get(index).is_some_and(|stream| {
                    Some(stream.name.as_str()) == name && stream.namespace.as_deref() == namespace
                })
            });
            let Some(index) = index.filter(|index| self.retries_partitions_of(*index)) else {
                return Err(ValidationFailure(vec![diagnostic(
                    CODE_UNSUPPORTED,
                    "pipeline",
                    at,
                    "partition_retry needs an incremental stream read once per record of one parent (a ParentPartitions with incremental_dependency and no extra_fields) with a datetime cursor and no step.",
                )]));
            };
            let stream = &self.streams[index];
            if config.accepted_reprobe.is_some()
                && (stream.method != execution::HttpMethod::Get
                    || stream.pagination.is_some()
                    || stream.async_retriever.is_some()
                    || stream.query.iter().any(|(_, parameter)| {
                        matches!(
                            parameter,
                            execution::request::QueryParameter::DynamicProperties { .. }
                                | execution::request::QueryParameter::PropertyChunks { .. }
                        )
                    }))
            {
                return Err(ValidationFailure(vec![diagnostic(
                    CODE_UNSUPPORTED,
                    "pipeline",
                    at,
                    "accepted_reprobe requires a single-page GET retriever.",
                )]));
            }
            self.partition_retry.insert(index, config);
        }
        // A stream that retries its partitions reads them in turn.
        self.refresh_file_pools();
        Ok(())
    }
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// The key of stream `index`'s owed set in its per-partition state.
    pub(in crate::execution) fn owed_state_key_of(&self, index: usize) -> String {
        owed_state_key(
            self.plan
                .available_stream_keys
                .get(index)
                .map_or("", String::as_str),
        )
    }

    /// The owed set of a stream that retries in this run, read from its committed state: only a
    /// selected stream extracted for a destination, never as a parent.
    pub(super) fn open_owed_ledger(
        &self,
        index: usize,
        parent: bool,
        auxiliary: bool,
    ) -> Result<Option<OwedLedger>> {
        crate::sources::failure::set_step("partition_retry");
        // A repair reads the range of every partition itself: it owes nothing and retries nothing.
        if parent || auxiliary || !matches!(self.mode, Mode::Extract) || self.plan.repair.is_some()
        {
            return Ok(None);
        }
        let Some(config) = self.plan.partition_retry.get(&index).copied() else {
            return Ok(None);
        };
        let committed = match self.committed_owed(index) {
            None => Vec::new(),
            Some(value) => decode_owed(value).ok_or(ExecutionError::Configuration)?,
        };
        let entries = committed
            .into_iter()
            .map(|entry| {
                Ok((
                    execution::cursor::partition_state_key(&entry.partition)?,
                    entry,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(OwedLedger::new(config, entries, self.now)))
    }

    fn committed_owed(&self, index: usize) -> Option<&Value> {
        self.cursor_states
            .get(&index)
            .and_then(Value::as_object)
            .and_then(|states| states.get(&self.owed_state_key_of(index)))
    }

    /// Start watching what the next partition of stream `index` gives.
    pub(super) fn watch_partition(&mut self, index: usize, retrying: bool) {
        self.report.partition_watch = Some(PartitionWatch {
            index,
            retrying,
            ..PartitionWatch::default()
        });
    }

    pub(super) fn is_retrying_partition(&self, index: usize) -> bool {
        self.report
            .partition_watch
            .as_ref()
            .is_some_and(|watch| watch.index == index && watch.retrying)
    }

    /// What the watched partition gave, and stop watching.
    pub(super) fn watched_outcome(&mut self) -> (PartitionOutcome, bool) {
        self.report
            .partition_watch
            .take()
            .map_or((PartitionOutcome::Settled, false), |watch| {
                (watch.outcome(), watch.accepted)
            })
    }

    pub(super) fn accepted_reprobe_delay(&self, index: usize) -> Option<Duration> {
        self.plan
            .partition_retry
            .get(&index)?
            .accepted_reprobe?
            .to_std()
            .ok()
    }

    /// A configured 202 ends the single-page read without trying to decode the response.
    pub(super) fn note_partition_accepted(&mut self, index: usize, status: u16) -> bool {
        if status == 202
            && self.accepted_reprobe_delay(index).is_some()
            && let Some(watch) = self
                .report
                .partition_watch
                .as_mut()
                .filter(|watch| watch.index == index)
        {
            watch.accepted = true;
            return true;
        }
        false
    }

    /// Count the rows a page of stream `index` gave the watched partition, and the files that leave
    /// it owed. `file_columns` is empty for a stream that lands no files.
    pub(super) fn note_partition_rows(
        &mut self,
        index: usize,
        rows: usize,
        file_columns: &[Map<String, Value>],
    ) {
        let Some(watch) = self
            .report
            .partition_watch
            .as_mut()
            .filter(|watch| watch.index == index)
        else {
            return;
        };
        watch.rows = watch.rows.saturating_add(rows);
        for columns in file_columns {
            // A listed row owes its partition when any of its files does.
            for (status, reason) in file_states(columns) {
                if let Some(owed) = OwedReason::of_file(&status, reason.as_deref()) {
                    watch.owed = watch.owed.or(Some(owed));
                }
            }
        }
    }

    /// The source ignored a request of the watched partition (a 404): it is gone, unless it gave rows.
    pub(super) fn note_partition_ignored(&mut self) {
        if let Some(watch) = self.report.partition_watch.as_mut() {
            watch.ignored = true;
        }
    }

    /// Whether the run still has the requests and the time to read one more owed partition: one
    /// request with all its retries, and [`RETRY_PASS_TIME_HEADROOM`] of the run's deadline.
    pub(super) fn retry_budget_left(&self) -> bool {
        let requests_left = self.limits.requests.saturating_sub(self.usage.requests());
        // The run's own deadline, not the lease's: the lease is renewed while the run reads.
        let time_left = self
            .limits
            .elapsed
            .saturating_sub(self.clock.elapsed().saturating_sub(self.start));
        requests_left >= self.limits.request_retries(usize::MAX).saturating_add(1)
            && time_left >= RETRY_PASS_TIME_HEADROOM
    }

    /// Hand the stream's owed set to its cursor candidate and report what the retry did. A stream
    /// that no longer retries drops the set it committed (`disabled`).
    pub(super) fn finish_owed(
        &mut self,
        index: usize,
        stream: &Stream,
        ledger: Option<OwedLedger>,
        reads_for_destination: bool,
    ) -> Result<()> {
        crate::sources::failure::set_step("partition_retry");
        let (stored, report) = match ledger {
            Some(ledger) => ledger.finish()?,
            None if reads_for_destination
                && matches!(self.mode, Mode::Extract)
                && !self.plan.partition_retry.contains_key(&index) =>
            {
                let Some(committed) = self.committed_owed(index) else {
                    return Ok(());
                };
                let entries = decode_owed(committed).map_or(0, |entries| entries.len());
                (None, PartitionRetryReport::disabled(entries))
            }
            None => return Ok(()),
        };
        self.save_owed(index, stream, stored)?;
        self.note_owed_report(index, stream, report);
        Ok(())
    }

    pub(super) fn note_owed_report(
        &mut self,
        index: usize,
        stream: &Stream,
        report: PartitionRetryReport,
    ) {
        if report.is_empty() {
            return;
        }
        if let Some(observer) = &self.plan.request_observer {
            for (outcome, count) in report.outcomes() {
                observer.partition_retries(&stream.metric_stream, outcome, count);
            }
        }
        self.report.partition_retries.insert(index, report);
    }

    pub(super) fn save_owed(
        &mut self,
        index: usize,
        stream: &Stream,
        stored: Option<Value>,
    ) -> Result<()> {
        let key = self.owed_state_key_of(index);
        let mut states = self
            .cursor_candidates
            .get(&index)
            .or_else(|| self.cursor_states.get(&index))
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        match stored {
            Some(stored) => {
                states.insert(key.clone(), stored);
            }
            None => {
                states.remove(&key);
            }
        }
        // An empty state is not a checkpoint: the committed one stays, and its owed set is read
        // again by the next run.
        if !states.is_empty() {
            if let Some(cursor) = stream.cursor.as_ref() {
                let parent_key = self.incremental_parent_key(stream);
                let window_key = self.window_state_key_of(index);
                let (fitted, evictions) = execution::cursor::fit_partition_states_keeping(
                    states,
                    self.resolved_partition_keys.get(&index),
                    &[
                        Some(key.as_str()),
                        parent_key.as_deref(),
                        Some(window_key.as_str()),
                    ],
                    cursor,
                )
                .map_err(|error| error.into_execution_error(&mut *self.sink, index))?;
                states = fitted;
                self.report.record_partition_evictions(index, evictions);
            }
            self.cursor_candidates.insert(index, Value::Object(states));
        }
        Ok(())
    }
}
