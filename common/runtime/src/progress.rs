//! Progress of a running extraction: a structured `runnel_run_progress` event per stream at
//! each checkpoint and at most once a minute otherwise, so a long backfill shows how far it
//! got (records, pages, checkpoints) between its start and end lifecycle events.
use runnel_core::commit::CommitControlPort;
use runnel_core::execution::{
    CompletingRecordSink, DeduplicationInput, DeduplicationProgress, ExecutionError, RecordSink,
};
use serde_json::Value;
use sha2::Digest;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// What `runnel_partition_states_evicted` says to the operator. Entries of partitions the run did
/// not resolve may still hold a cursor the stream needs: those partitions are read again from
/// the start date, so a destination that appends can hold duplicates.
const PARTITION_STATES_EVICTED_WARNING: &str = "Cursor entries were evicted to keep the stream's state within its size bound. Evicting unresolved entries can drop a cursor the run still needs: those partitions are read again from the start date, and append can contain duplicates. Narrow incremental.step or split the stream so fewer partitions are tracked at once.";

/// What `runnel_partition_state_budget_exceeded` says to the operator.
const PARTITION_STATE_BUDGET_WARNING: &str = "The stream's cursor state does not fit its size bound (one cursor value, or what must be kept, is larger than the bound, even with every evictable entry dropped), so the run failed. Narrow incremental.step or split the stream so fewer partitions are tracked at once.";

/// What `runnel_cursor_beyond_ceiling` says to the operator, by what the stream does with such a
/// record (`incremental.beyond`).
fn cursor_beyond_warning(action: &str) -> &'static str {
    match action {
        "drop" => {
            "Records dated after the cursor's ceiling (the earlier of incremental.end and the run's clock) were discarded. If the dates are real, set incremental.end to the real end of the data or choose incremental.beyond: clamp."
        }
        "fail" => {
            "A record is dated after the cursor's ceiling (the earlier of incremental.end and the run's clock), so the run failed before moving the cursor. Fix the source's date, set incremental.end to the real end of the data, or choose incremental.beyond: clamp or drop."
        }
        _ => {
            "Records dated after the cursor's ceiling (the earlier of incremental.end and the run's clock) were delivered, and the cursor stopped at the ceiling. With write_mode append they are delivered again by each run until the ceiling reaches their date; choose incremental.beyond: drop to discard them."
        }
    }
}

/// What `runnel_response_ignored` says when the read had not started paginating: the partition or
/// window was skipped and gave no record.
const RESPONSE_IGNORED_FIRST_PAGE_WARNING: &str = "A response filter of IGNORE dropped these responses at the first page, so the partitions or windows they answered were skipped and gave no record. A parent that answers 404 for good stays missing from the data until the source or the manifest changes.";

/// What `runnel_response_ignored` says when the read had started paginating: the window is
/// incomplete and the run fails.
const RESPONSE_IGNORED_LATER_PAGE_WARNING: &str = "A response filter of IGNORE dropped a response after pagination had started, so the window is incomplete and the run fails with RNL-EXECUTION-INCOMPLETE-PAGINATION.";

/// How often a stream reports without a checkpoint.
const PROGRESS_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Clone, Default)]
struct StreamProgress {
    records: u64,
    pages: u64,
    checkpoints: u64,
    dt_partitions: std::collections::BTreeSet<runnel_core::date_partitioning::PartitionDate>,
    dt_partitions_capped: bool,
    files_reused: u64,
    files_stored: u64,
    files_skipped: u64,
    files_deferred: u64,
    files_failed: u64,
    files_expired: u64,
}

impl StreamProgress {
    fn observe_page(&mut self, records: &[Value], partitioned: bool) {
        for record in records {
            if partitioned
                && let Ok(day) = runnel_core::date_partitioning::PartitionDate::from_column(
                    record.get(runnel_core::date_partitioning::PARTITION_COLUMN),
                )
            {
                if self.dt_partitions.len() < runnel_core::date_partitioning::MAX_PARTITION_DAYS
                    || self.dt_partitions.contains(&day)
                {
                    self.dt_partitions.insert(day);
                } else {
                    self.dt_partitions_capped = true;
                }
            }
            match record
                .get(runnel_core::mapping::file_columns::FILE_STATUS_COLUMN)
                .and_then(Value::as_str)
            {
                Some("reused") => self.files_reused += 1,
                Some("stored") => self.files_stored += 1,
                Some("skipped") => self.files_skipped += 1,
                Some("deferred") => self.files_deferred += 1,
                Some("failed") => self.files_failed += 1,
                Some("expired") => self.files_expired += 1,
                _ => {}
            }
        }
        self.records += records.len() as u64;
        self.pages += 1;
    }
}

/// Publishes a committed view using the run's control store within the supplied budget.
pub type CheckpointPublication = Box<dyn FnMut(&mut dyn CommitControlPort, Duration)>;

/// A sink that counts what passes through it and reports it; everything else is the inner
/// sink's.
pub struct ProgressSink<S> {
    inner: S,
    run_id: String,
    pipeline_id: String,
    /// Stream key digests by source stream index, as the lifecycle events name streams.
    stream_sha256: BTreeMap<usize, String>,
    stream_context: BTreeMap<usize, (String, String, String)>,
    partitioned_streams: std::collections::BTreeSet<usize>,
    started: Instant,
    last_report: Instant,
    streams: BTreeMap<usize, StreamProgress>,
    /// Streams that read the windows their run could hold and left the rest.
    windows_remaining: std::collections::BTreeSet<usize>,
    emit: Box<dyn FnMut(Value)>,
    checkpoint_publication: Option<CheckpointPublication>,
}

impl<S> ProgressSink<S> {
    /// `streams`: each selected stream's source index and key.
    pub fn new<'k>(
        inner: S,
        run_id: &str,
        pipeline_id: &str,
        streams: impl IntoIterator<Item = (usize, &'k str)>,
        emit: Box<dyn FnMut(Value)>,
    ) -> Self {
        let now = Instant::now();
        Self {
            inner,
            run_id: run_id.to_owned(),
            pipeline_id: pipeline_id.to_owned(),
            stream_sha256: streams
                .into_iter()
                .map(|(index, key)| (index, hex::encode(sha2::Sha256::digest(key.as_bytes()))))
                .collect(),
            stream_context: BTreeMap::new(),
            partitioned_streams: Default::default(),
            started: now,
            last_report: now,
            streams: BTreeMap::new(),
            windows_remaining: Default::default(),
            emit,
            checkpoint_publication: None,
        }
    }

    #[cfg_attr(not(any(feature = "gcs", feature = "localfs")), allow(dead_code))]
    pub(crate) fn with_checkpoint_publication(
        mut self,
        publish: Option<CheckpointPublication>,
    ) -> Self {
        self.checkpoint_publication = publish;
        self
    }

    /// Adds the validated source name and raw folders for each selected stream.
    pub fn with_stream_context(
        mut self,
        streams: impl IntoIterator<Item = (usize, String, String, String)>,
    ) -> Self {
        self.stream_context = streams
            .into_iter()
            .map(|(index, name, path, raw_name)| (index, (name, path, raw_name)))
            .collect();
        self
    }

    /// Source indices whose output actually uses date partitioning.
    pub fn with_partitioned_streams(mut self, streams: impl IntoIterator<Item = usize>) -> Self {
        self.partitioned_streams = streams.into_iter().collect();
        self
    }

    /// What the run had read when it ended, for an event that names a refusal.
    fn records_so_far(&self) -> u64 {
        self.streams.values().map(|stream| stream.records).sum()
    }

    /// Report a deduplicating run the destination refused (see [`dedup_refusal_event`]).
    fn report_dedup_refusal(
        &mut self,
        stream_index: usize,
        error: &ExecutionError,
        buffer_limit_bytes: usize,
    ) {
        let records = self.records_so_far();
        if let Some(mut event) = dedup_refusal_event(
            error,
            &self.run_id,
            &self.pipeline_id,
            self.started,
            records,
            buffer_limit_bytes,
        ) {
            event["pipeline_id"] = serde_json::json!(self.pipeline_id);
            event["stream_index"] = serde_json::json!(stream_index);
            event["stream_sha256"] = serde_json::json!(self.stream_sha256.get(&stream_index));
            (self.emit)(event);
        }
    }

    /// An event about a stream's cursor state: the run, the pipeline, the stream's name and
    /// digest, the size of the state and the bound it is held to. Never a partition key.
    fn partition_state_event(
        &self,
        severity: &str,
        name: &str,
        stream_index: usize,
        state_bytes: usize,
    ) -> Value {
        let mut event = serde_json::json!({
            "severity": severity,
            "message": name,
            "run_id": self.run_id,
            "pipeline_id": self.pipeline_id,
            "stream_index": stream_index,
            "stream_sha256": self.stream_sha256.get(&stream_index),
            "state_bytes": state_bytes,
            "limit_bytes": runnel_core::commit::MAX_CURSOR_STATE_BYTES,
        });
        if let Some((stream, _, _)) = self.stream_context.get(&stream_index) {
            event["stream"] = serde_json::json!(stream);
        }
        event
    }

    fn report(&mut self, stream_index: usize) {
        let event = self.event(stream_index);
        (self.emit)(event);
        self.last_report = Instant::now();
    }

    fn event(&mut self, stream_index: usize) -> Value {
        let windows_remaining = self.windows_remaining.contains(&stream_index);
        let progress = self.streams.entry(stream_index).or_default();
        let mut event = serde_json::json!({
            "severity": "INFO",
            "message": "runnel_run_progress",
            "run_id": self.run_id,
            "pipeline_id": self.pipeline_id,
            "stream_index": stream_index,
            "stream_sha256": self.stream_sha256.get(&stream_index),
            "records": progress.records,
            "pages": progress.pages,
            "checkpoints": progress.checkpoints,
            "elapsed_seconds": self.started.elapsed().as_secs(),
        });
        if let Some((name, path, raw_name)) = self.stream_context.get(&stream_index) {
            event["stream"] = serde_json::json!(name);
            event["raw_path"] = serde_json::json!(path);
            event["raw_name"] = serde_json::json!(raw_name);
        }
        if self.partitioned_streams.contains(&stream_index) {
            event["dt_partition_count"] = serde_json::json!(progress.dt_partitions.len());
            if let (Some(first), Some(last)) = (
                progress.dt_partitions.first(),
                progress.dt_partitions.last(),
            ) {
                event["dt_min"] = serde_json::json!(first.column_value());
                event["dt_max"] = serde_json::json!(last.column_value());
            }
            event["dt_partitions"] = serde_json::json!(
                progress
                    .dt_partitions
                    .iter()
                    .take(32)
                    .map(|day| day.column_value())
                    .collect::<Vec<_>>()
            );
            event["dt_partitions_truncated"] = serde_json::json!(
                progress.dt_partitions.len() > 32 || progress.dt_partitions_capped
            );
        }
        if progress.files_reused > 0
            || progress.files_stored > 0
            || progress.files_skipped > 0
            || progress.files_deferred > 0
            || progress.files_failed > 0
            || progress.files_expired > 0
        {
            event["files_reused"] = serde_json::json!(progress.files_reused);
            event["files_stored"] = serde_json::json!(progress.files_stored);
            event["files_skipped"] = serde_json::json!(progress.files_skipped);
            event["files_deferred"] = serde_json::json!(progress.files_deferred);
            event["files_failed"] = serde_json::json!(progress.files_failed);
            event["files_expired"] = serde_json::json!(progress.files_expired);
        }
        if windows_remaining {
            event["windows_remaining"] = Value::Bool(true);
        }
        event
    }
}

/// A deduplicating run the destination refuses (its in-memory buffer is full, or its spill
/// directory is not usable or full) has the outcome code `execution_failed` like any failure;
/// this event names the registered code, the buffer and the setting that helps. `None` for any
/// other error.
fn dedup_refusal_event(
    error: &ExecutionError,
    run_id: &str,
    pipeline_id: &str,
    started: Instant,
    records: u64,
    buffer_limit_bytes: usize,
) -> Option<Value> {
    let (remedy, spill) = match error {
        ExecutionError::DedupBufferExceeded => (
            "Set RUNNEL_DEDUP_SPILL_DIR to a directory with room (on Cloud Run the local filesystem is memory-backed, so mount a volume), \
             or append the objects and deduplicate in the warehouse",
            false,
        ),
        ExecutionError::DedupSpillCapExceeded => (
            "Raise RUNNEL_DEDUP_SPILL_MAX_BYTES, or append and deduplicate in the warehouse",
            true,
        ),
        ExecutionError::DedupSpillUnusable => (
            "Set RUNNEL_DEDUP_SPILL_DIR to an existing absolute directory the run can write, and RUNNEL_DEDUP_SPILL_MAX_BYTES to a positive whole number",
            true,
        ),
        _ => return None,
    };
    Some(serde_json::json!({
        "severity": "ERROR",
        "message": "runnel_run_dedup_refused",
        "code": error.to_string(),
        "run_id": run_id,
        "pipeline_id": pipeline_id,
        "dedup_buffer_limit_bytes": buffer_limit_bytes,
        "spill_configured": spill,
        "remedy": remedy,
        "records": records,
        "elapsed_seconds": started.elapsed().as_secs(),
    }))
}

impl<S: RecordSink> RecordSink for ProgressSink<S> {
    fn file_sinks(&self) -> Option<std::sync::Arc<dyn runnel_core::execution::FileSinkProvider>> {
        self.inner.file_sinks()
    }
    fn admitted_run_memory(&self) -> Option<std::sync::Arc<runnel_core::execution::MemoryBudget>> {
        self.inner.admitted_run_memory()
    }
    fn visit_committed_rows(
        &mut self,
        object: &runnel_core::execution::CommittedObject<'_>,
        on_rows: &mut dyn FnMut(&[serde_json::Value]) -> Result<(), ExecutionError>,
    ) -> Result<(), ExecutionError> {
        self.inner.visit_committed_rows(object, on_rows)
    }
    fn retain_destination_reservation(
        &mut self,
        permit: runnel_core::execution::MemoryPermit,
    ) -> Option<runnel_core::execution::MemoryPermit> {
        self.inner.retain_destination_reservation(permit)
    }

    fn destination_buffer_metrics(&self) -> runnel_core::execution::DestinationBufferMetrics {
        self.inner.destination_buffer_metrics()
    }

    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<(), ExecutionError> {
        if let Err(error) = self.inner.page(stream_index, records) {
            let limit = self.inner.destination_buffer_metrics().limit_bytes;
            self.report_dedup_refusal(stream_index, &error, limit);
            return Err(error);
        }
        self.streams
            .entry(stream_index)
            .or_default()
            .observe_page(records, self.partitioned_streams.contains(&stream_index));
        if self.last_report.elapsed() >= PROGRESS_INTERVAL {
            self.report(stream_index);
        }
        Ok(())
    }

    fn owned_page(
        &mut self,
        stream_index: usize,
        records: Vec<Value>,
    ) -> Result<(), ExecutionError> {
        let mut progress = self.streams.get(&stream_index).cloned().unwrap_or_default();
        progress.observe_page(&records, self.partitioned_streams.contains(&stream_index));
        if let Err(error) = self.inner.owned_page(stream_index, records) {
            let limit = self.inner.destination_buffer_metrics().limit_bytes;
            self.report_dedup_refusal(stream_index, &error, limit);
            return Err(error);
        }
        self.streams.insert(stream_index, progress);
        if self.last_report.elapsed() >= PROGRESS_INTERVAL {
            self.report(stream_index);
        }
        Ok(())
    }

    fn wants_checkpoints(&self) -> bool {
        self.inner.wants_checkpoints()
    }

    fn repair_commits_in_destination(&self) -> bool {
        self.inner.repair_commits_in_destination()
    }

    fn repair_merges_window(&self) -> bool {
        self.inner.repair_merges_window()
    }

    fn merge_repair_window(
        &mut self,
        stream_index: usize,
        input: runnel_core::dedup::DeduplicationInput,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<Vec<runnel_core::commit::ObjectRef>, ExecutionError> {
        let merged = self
            .inner
            .merge_repair_window(stream_index, input, progress)?;
        self.streams.entry(stream_index).or_default().checkpoints += 1;
        self.report(stream_index);
        Ok(merged)
    }

    fn repair_rewrite_rows(
        &mut self,
        stream_index: usize,
        rows: &[serde_json::Value],
    ) -> Result<Vec<runnel_core::commit::ObjectRef>, ExecutionError> {
        self.inner.repair_rewrite_rows(stream_index, rows)
    }

    fn commit_repair_window(
        &mut self,
        stream_index: usize,
        window: &runnel_core::execution::RepairWindowCommit<'_>,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<runnel_core::execution::RepairWindowCommitted, ExecutionError> {
        let committed =
            self.inner
                .commit_repair_window(stream_index, window, expected_generation, now)?;
        self.streams.entry(stream_index).or_default().checkpoints += 1;
        self.report(stream_index);
        Ok(committed)
    }

    fn windows_remaining(&mut self, stream_index: usize) {
        self.inner.windows_remaining(stream_index);
        self.windows_remaining.insert(stream_index);
        self.report(stream_index);
    }

    fn soft_stopped(&mut self, stream_index: usize, windows_left: usize) {
        self.inner.soft_stopped(stream_index, windows_left);
        #[cfg(feature = "otel")]
        runnel_core::telemetry::soft_stop(&self.pipeline_id);
        let mut event = serde_json::json!({
            "severity": "INFO",
            "message": "runnel_run_soft_stop",
            "run_id": self.run_id,
            "pipeline_id": self.pipeline_id,
            "stream_index": stream_index,
            "stream_sha256": self.stream_sha256.get(&stream_index),
            "elapsed_seconds": self.started.elapsed().as_secs(),
            "windows_left": windows_left,
            "windows_remaining": true,
        });
        if let Some((stream, _, _)) = self.stream_context.get(&stream_index) {
            event["stream"] = serde_json::json!(stream);
        }
        (self.emit)(event);
    }

    fn window_committed_partially(
        &mut self,
        stream_index: usize,
        committed: usize,
        remaining: usize,
    ) {
        self.inner
            .window_committed_partially(stream_index, committed, remaining);
        #[cfg(feature = "otel")]
        runnel_core::telemetry::child_window_partial(&self.pipeline_id);
        let mut event = serde_json::json!({
            "severity": "WARNING",
            "message": "runnel_child_window_partial",
            "run_id": self.run_id,
            "pipeline_id": self.pipeline_id,
            "stream_index": stream_index,
            "stream_sha256": self.stream_sha256.get(&stream_index),
            "elapsed_seconds": self.started.elapsed().as_secs(),
            "partitions_committed": committed,
            "partitions_remaining": remaining,
            "windows_remaining": true,
        });
        if let Some((stream, _, _)) = self.stream_context.get(&stream_index) {
            event["stream"] = serde_json::json!(stream);
        }
        (self.emit)(event);
    }

    fn source_schema_observations(
        &mut self,
        observations: &std::collections::BTreeMap<
            usize,
            runnel_core::execution::SourceSchemaObservation,
        >,
    ) {
        self.inner.source_schema_observations(observations);
    }

    fn schema_validations(
        &mut self,
        validations: &std::collections::BTreeMap<usize, runnel_core::execution::SchemaValidation>,
    ) {
        self.inner.schema_validations(validations);
    }

    fn partition_states_evicted(&mut self, stream_index: usize, count: usize) {
        self.inner.partition_states_evicted(stream_index, count);
        if count > 0 {
            let mut event = self.event(stream_index);
            event["severity"] = Value::String("WARNING".into());
            event["partition_states_evicted"] = serde_json::json!(count);
            event["warning"] =
                Value::String(runnel_core::execution::PARTITION_STATE_EVICTION_WARNING.into());
            (self.emit)(event);
        }
    }

    fn partition_state_evictions(
        &mut self,
        stream_index: usize,
        evictions: runnel_core::execution::PartitionEvictions,
    ) {
        self.inner
            .partition_state_evictions(stream_index, evictions);
        if evictions.total() == 0 {
            return;
        }
        #[cfg(feature = "otel")]
        runnel_core::telemetry::partition_states_evicted(
            &self.pipeline_id,
            evictions.unresolved,
            evictions.oldest,
        );
        let mut event = self.partition_state_event(
            "WARNING",
            "runnel_partition_states_evicted",
            stream_index,
            evictions.state_bytes,
        );
        event["unresolved"] = serde_json::json!(evictions.unresolved);
        event["oldest"] = serde_json::json!(evictions.oldest);
        event["warning"] = Value::String(PARTITION_STATES_EVICTED_WARNING.into());
        (self.emit)(event);
    }

    fn partition_state_budget_exceeded(
        &mut self,
        stream_index: usize,
        state_bytes: usize,
        limit_bytes: usize,
    ) {
        self.inner
            .partition_state_budget_exceeded(stream_index, state_bytes, limit_bytes);
        let mut event = self.partition_state_event(
            "ERROR",
            "runnel_partition_state_budget_exceeded",
            stream_index,
            state_bytes,
        );
        event["limit_bytes"] = serde_json::json!(limit_bytes);
        event["warning"] = Value::String(PARTITION_STATE_BUDGET_WARNING.into());
        (self.emit)(event);
    }

    fn cursor_beyond_ceiling(
        &mut self,
        stream_index: usize,
        beyond: runnel_core::execution::CursorBeyondCeiling,
    ) {
        self.inner.cursor_beyond_ceiling(stream_index, beyond);
        #[cfg(feature = "otel")]
        runnel_core::telemetry::cursor_beyond_ceiling(
            &self.pipeline_id,
            beyond.action,
            beyond.records,
        );
        let failed = beyond.action == "fail";
        let mut event = serde_json::json!({
            "severity": if failed { "ERROR" } else { "WARNING" },
            "message": "runnel_cursor_beyond_ceiling",
            "run_id": self.run_id,
            "pipeline_id": self.pipeline_id,
            "stream_index": stream_index,
            "stream_sha256": self.stream_sha256.get(&stream_index),
            "action": beyond.action,
            "records": beyond.records,
            "ceiling": beyond.ceiling.to_rfc3339(),
            "observed_max": beyond.observed_max.to_rfc3339(),
            "warning": cursor_beyond_warning(beyond.action),
        });
        if failed {
            event["code"] = Value::String("RNL-EXECUTION-CURSOR-BEYOND-CEILING".into());
        }
        if let Some((stream, _, _)) = self.stream_context.get(&stream_index) {
            event["stream"] = serde_json::json!(stream);
        }
        (self.emit)(event);
    }

    fn response_ignored(
        &mut self,
        stream_index: usize,
        status_class: &str,
        first_page: bool,
        count: usize,
    ) {
        self.inner
            .response_ignored(stream_index, status_class, first_page, count);
        if count == 0 {
            return;
        }
        #[cfg(feature = "otel")]
        runnel_core::telemetry::responses_ignored(
            &self.pipeline_id,
            status_class,
            first_page,
            count,
        );
        let mut event = serde_json::json!({
            "severity": "WARNING",
            "message": "runnel_response_ignored",
            "run_id": self.run_id,
            "pipeline_id": self.pipeline_id,
            "stream_index": stream_index,
            "stream_sha256": self.stream_sha256.get(&stream_index),
            "status_class": status_class,
            "position": if first_page { "first_page" } else { "later_page" },
            "count": count,
        });
        if let Some((stream, _, _)) = self.stream_context.get(&stream_index) {
            event["stream"] = serde_json::json!(stream);
        }
        let warning = if first_page {
            RESPONSE_IGNORED_FIRST_PAGE_WARNING
        } else {
            RESPONSE_IGNORED_LATER_PAGE_WARNING
        };
        event["warning"] = Value::String(warning.into());
        (self.emit)(event);
    }

    fn budget_refused(
        &mut self,
        stream_index: usize,
        refusal: &runnel_core::execution::BudgetRefusal,
    ) {
        self.inner.budget_refused(stream_index, refusal);
        // The run's outcome code is `execution_failed` whatever stopped it; this event names the
        // limit, its remedy, and the settings the run had, under the registered budget code.
        let mut event = self.event(stream_index);
        event["severity"] = Value::String("ERROR".into());
        event["message"] = Value::String("runnel_run_budget_refused".into());
        event["code"] = Value::String("RNL-RUN-BUDGET".into());
        event["stream_index"] = serde_json::json!(stream_index);
        event["limit"] = Value::String(refusal.limit.name().into());
        event["remedy"] = Value::String(refusal.limit.remedy().into());
        event["page_size"] = serde_json::json!(refusal.page_size);
        event["memory_limit_bytes"] = serde_json::json!(refusal.memory_limit_bytes);
        event["memory_held_bytes"] = serde_json::json!(refusal.memory_held_bytes);
        event["memory_peak_bytes"] = serde_json::json!(refusal.memory_peak_bytes);
        event["batch_bytes"] = serde_json::json!(refusal.batch_bytes);
        event["record_bytes"] = serde_json::json!(refusal.record_bytes);
        event["records"] = serde_json::json!(refusal.records);
        event["pages"] = serde_json::json!(refusal.pages);
        event["requests"] = serde_json::json!(refusal.requests);
        (self.emit)(event);
    }

    fn admission_refused(&mut self, refusal: &runnel_core::execution::AdmissionRefusal) {
        self.inner.admission_refused(refusal);
        // Nothing was read yet: the event names the registered budget code, the reservation that
        // did not fit and the settings that change it, with no stream.
        let mut event = serde_json::json!({
            "severity": "ERROR",
            "message": "runnel_run_budget_refused",
            "code": "RNL-RUN-BUDGET",
            "run_id": self.run_id,
            "pipeline_id": self.pipeline_id,
            "limit": "destination_buffer",
            "remedy": refusal.remedy(),
        });
        event["memory_limit_bytes"] = serde_json::json!(refusal.memory_limit_bytes);
        event["destination_buffer_bytes"] = serde_json::json!(refusal.destination_buffer_bytes);
        event["head_reserve_bytes"] = serde_json::json!(refusal.head_reserve_bytes);
        event["required_memory_bytes"] = serde_json::json!(refusal.required_memory_bytes());
        event["batch_bytes"] = serde_json::json!(refusal.batch_bytes);
        event["record_bytes"] = serde_json::json!(refusal.record_bytes);
        (self.emit)(event);
    }

    fn checkpoint(
        &mut self,
        stream_index: usize,
        checkpoint: &runnel_core::commit::CursorCheckpoint,
        expected_generation: Option<u64>,
    ) -> Result<Option<u64>, ExecutionError> {
        let generation = self
            .inner
            .checkpoint(stream_index, checkpoint, expected_generation)?;
        self.streams.entry(stream_index).or_default().checkpoints += 1;
        self.report(stream_index);
        Ok(generation)
    }

    fn checkpoint_with_clock(
        &mut self,
        stream_index: usize,
        checkpoint: &runnel_core::commit::CursorCheckpoint,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<u64>, ExecutionError> {
        let generation =
            self.inner
                .checkpoint_with_clock(stream_index, checkpoint, expected_generation, now)?;
        self.streams.entry(stream_index).or_default().checkpoints += 1;
        self.report(stream_index);
        Ok(generation)
    }

    fn take_checkpoint_objects(
        &mut self,
        stream_index: usize,
    ) -> Result<Option<Vec<runnel_core::commit::ObjectRef>>, ExecutionError> {
        self.inner.take_checkpoint_objects(stream_index)
    }

    fn checkpoint_published(&mut self, stream_index: usize) {
        self.inner.checkpoint_published(stream_index);
        self.streams.entry(stream_index).or_default().checkpoints += 1;
        self.report(stream_index);
    }

    fn publish_checkpoint_view(
        &mut self,
        stream_index: usize,
        control: &mut dyn CommitControlPort,
        budget: Duration,
    ) {
        self.inner
            .publish_checkpoint_view(stream_index, control, budget);
        if let Some(publish) = &mut self.checkpoint_publication {
            publish(control, budget);
        }
    }
}

impl<S: CompletingRecordSink> CompletingRecordSink for ProgressSink<S> {
    fn finish_with_metrics(
        mut self,
    ) -> Result<runnel_core::execution::SinkCompletion, ExecutionError> {
        for stream_index in self.streams.keys().copied().collect::<Vec<_>>() {
            self.report(stream_index);
        }
        self.inner.finish_with_metrics()
    }

    fn merge_incrementally(&mut self, streams: &std::collections::BTreeSet<usize>) -> bool {
        self.inner.merge_incrementally(streams)
    }

    fn spills_deduplication(&self) -> bool {
        self.inner.spills_deduplication()
    }

    fn spill_committed_object(
        &mut self,
        stream_index: usize,
        object: Vec<u8>,
        max_records: usize,
        max_bytes: usize,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<(), ExecutionError> {
        let result = self.inner.spill_committed_object(
            stream_index,
            object,
            max_records,
            max_bytes,
            progress,
        );
        if let Err(error) = &result {
            let limit = self.inner.destination_buffer_metrics().limit_bytes;
            self.report_dedup_refusal(stream_index, error, limit);
        }
        result
    }

    fn finish_deduplicated_supervised_with_metrics(
        mut self,
        input: DeduplicationInput,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<runnel_core::execution::SinkCompletion, ExecutionError> {
        for stream_index in self.streams.keys().copied().collect::<Vec<_>>() {
            self.report(stream_index);
        }
        let limit = self.inner.destination_buffer_metrics().limit_bytes;
        let records = self.records_so_far();
        let result = self
            .inner
            .finish_deduplicated_supervised_with_metrics(input, progress);
        if let Err(error) = &result
            && let Some(event) = dedup_refusal_event(
                error,
                &self.run_id,
                &self.pipeline_id,
                self.started,
                records,
                limit,
            )
        {
            (self.emit)(event);
        }
        result
    }

    fn finish(mut self) -> Result<Vec<runnel_core::commit::ObjectRef>, ExecutionError> {
        for stream_index in self.streams.keys().copied().collect::<Vec<_>>() {
            self.report(stream_index);
        }
        self.inner.finish()
    }

    fn finish_deduplicated(
        mut self,
        input: DeduplicationInput,
    ) -> Result<Vec<runnel_core::commit::ObjectRef>, ExecutionError> {
        let limit = self.inner.destination_buffer_metrics().limit_bytes;
        let records = self.records_so_far();
        let result = self.inner.finish_deduplicated(input);
        if let Err(error) = &result
            && let Some(event) = dedup_refusal_event(
                error,
                &self.run_id,
                &self.pipeline_id,
                self.started,
                records,
                limit,
            )
        {
            (self.emit)(event);
        }
        result
    }

    fn finish_deduplicated_supervised(
        mut self,
        input: DeduplicationInput,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<Vec<runnel_core::commit::ObjectRef>, ExecutionError> {
        for stream_index in self.streams.keys().copied().collect::<Vec<_>>() {
            self.report(stream_index);
        }
        let limit = self.inner.destination_buffer_metrics().limit_bytes;
        let records = self.records_so_far();
        let result = self.inner.finish_deduplicated_supervised(input, progress);
        if let Err(error) = &result
            && let Some(event) = dedup_refusal_event(
                error,
                &self.run_id,
                &self.pipeline_id,
                self.started,
                records,
                limit,
            )
        {
            (self.emit)(event);
        }
        result
    }
}

#[cfg(test)]
#[path = "../tests/unit/progress/tests.rs"]
mod tests;
