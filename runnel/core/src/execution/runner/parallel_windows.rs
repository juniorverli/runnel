//! Reading a backfill's datetime windows in parallel: a pool of workers reads the next
//! windows of one stream at once (`concurrency_level`), and the run takes their output in
//! window order. Each window's records reach the sink, the cursor and the window's checkpoint
//! only after every earlier window's, so the committed cursor never passes a window that was
//! not read: a failed window ends the run after the windows before it.
use super::super as execution;
use super::buffer::{self, Event};
use super::parent_rows::ParentRows;
use super::read_window::Window;
use super::{PoolCancellation, Runner, SharedLease, WorkerPorts};
use execution::cursor::{CursorKind, parse_cursor_datetime};
use execution::{
    CancellationPort, Clock, ExecutionError, ExecutionReport, HttpPort, LeaseSupervisor, Mode,
    RecordSink, Result,
};
use serde_json::{Map, Value};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

/// A queued window (its position in the batch, its bounds and split depth) and the ports of
/// the worker that reads it.
type WindowTask = (usize, (Map<String, Value>, usize), Arc<Mutex<WorkerPorts>>);

/// A stream may use the window pool once its runtime partition is known.
pub(super) fn eligible_stream(stream: &execution::Stream) -> bool {
    stream.partition.is_none()
        && stream.async_retriever.is_none()
        && !stream.auth.as_ref().is_some_and(|auth| {
            matches!(
                auth,
                execution::auth::Authenticator::Session(_)
                    | execution::auth::Authenticator::Legacy(_)
            )
        })
        && stream.cursor.as_ref().is_some_and(|cursor| {
            cursor.kind == CursorKind::Datetime && cursor.step.is_some() && !cursor.data_feed
        })
}

/// How long before the run's work deadline a window worker stops, so the windows already
/// read can still be taken and checkpointed (at most a tenth of the run's work time).
const CHECKPOINT_RESERVE: std::time::Duration = std::time::Duration::from_secs(60);

/// A worker's cancellation: the pool's, the run's, or a failure of an earlier window in its
/// batch (whose later windows would be discarded).
struct BatchCancellation<'a> {
    pool: PoolCancellation<'a>,
    position: usize,
    first_failed: &'a AtomicUsize,
}

impl CancellationPort for BatchCancellation<'_> {
    fn is_cancelled(&self) -> bool {
        self.first_failed.load(Ordering::Acquire) < self.position || self.pool.is_cancelled()
    }
}

/// What a worker read for one window (and the halves it split into).
struct WindowOutput {
    position: usize,
    result: Result<()>,
    report: ExecutionReport,
    cursor_candidate: Option<Value>,
    /// The last window read to its end (the last half of a split window): its end is the
    /// window's end, which the checkpoint commits.
    last: Option<Map<String, Value>>,
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Whether this stream's windows can be read by a pool: a pool configured, and an
    /// unpartitioned stream extracted with a stepped datetime cursor whose windows are
    /// independent requests. A data feed (whose pages decide when to stop), an async job, a
    /// rotating token (one chain, read in order), a session login (a new login may end the
    /// sessions other workers hold), sampling and checks read one window at a time, as do the
    /// workers themselves.
    pub(super) fn parallel_windows(&self, window: &Window<'_>) -> bool {
        self.plan.concurrency_level > 1
            // Composed partition output needs its original row until mapping.
            // Legacy uncomposed partition windows retain their scheduling.
            && !self.partition_requires_provenance(window)
            && !self.parallel_worker
            && !self.defer_mapping
            && !window.parent
            && !window.auxiliary
            && !window.schema_sample
            && matches!(self.mode, Mode::Extract | Mode::Read)
            && self.plan.rotating_keys.is_empty()
            && self.sample_max_records.is_none()
            && eligible_stream(window.stream)
            && window.partition.is_empty()
            && !self.window_workers.is_empty()
    }

    /// Read queued windows in batches with the preflighted handles and take each batch in order.
    /// `completed_end` is the end of the window read before them. Between two batches the run's
    /// soft stop can end the stream at the end of the last batch it took, with the windows left
    /// dropped from the queue: the result is then `false`, otherwise `true`.
    pub(super) fn read_windows_in_parallel(
        &mut self,
        window: &Window<'_>,
        intervals: &mut VecDeque<(Map<String, Value>, usize)>,
        mut completed_end: Option<Value>,
    ) -> Result<bool> {
        let concurrency = self.plan.concurrency_level;
        while !intervals.is_empty() {
            if self.soft_stop_before(window, completed_end.as_ref(), intervals.len())? {
                intervals.clear();
                return Ok(false);
            }
            let batch = intervals
                .drain(..concurrency.min(intervals.len()))
                .collect::<Vec<_>>();
            // Every window of the batch is taken in order or the batch fails, so its last
            // window's end is where the stream stands once the batch is taken.
            let batch_end = batch
                .last()
                .and_then(|(interval, _)| interval.get("end_time"))
                .cloned();
            let ports = self
                .window_workers
                .iter()
                .take(batch.len())
                .cloned()
                .collect::<Vec<_>>();
            self.read_batch(
                window,
                batch
                    .into_iter()
                    .zip(ports)
                    .enumerate()
                    .map(|(position, (item, ports))| (position, item, ports))
                    .collect(),
            )?;
            completed_end = batch_end;
        }
        Ok(true)
    }

    fn read_batch(&mut self, window: &Window<'_>, tasks: Vec<WindowTask>) -> Result<()> {
        let reject_replay = self.reject_window_replay(window);
        let shared_lease = self.lease_supervisor.as_deref_mut().map(|supervisor| {
            // Shorten the trait object's lifetime to this batch's borrow.
            let supervisor: &mut dyn LeaseSupervisor = supervisor;
            Mutex::new(supervisor)
        });
        let lease_run_id = shared_lease.as_ref().and_then(|shared| {
            shared
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .source_job_run_id()
                .map(str::to_owned)
        });
        let (plan, mode, start, now) = (self.plan, self.mode, self.start, self.now);
        // Workers stop short of the run's work deadline: a slow window then fails while the
        // windows before it can still be checkpointed.
        let limits = &execution::Limits {
            elapsed: self
                .limits
                .elapsed
                .saturating_sub(CHECKPOINT_RESERVE.min(self.limits.elapsed / 10)),
            ..self.limits.clone()
        };
        let first_failed = &AtomicUsize::new(usize::MAX);
        let unmerged_reports = Mutex::new(BTreeMap::new());
        let (config, cursor_states, tokens) = (&self.config, &self.cursor_states, &self.tokens);
        let (usage, retry_delay, budget) = (&self.usage, &self.retry_delay, &self.budget);
        // Borrow the lease through the shared supervisor on both coordinator and workers.
        let mut coordinator_lease = shared_lease.as_ref().map(|inner| SharedLease {
            inner,
            run_id: lease_run_id.clone(),
        });
        let mut coordinator = Runner {
            plan,
            http: self.http,
            clock: self.clock,
            sink: self.sink,
            limits: self.limits,
            mode,
            start,
            now,
            config: self.config.clone(),
            report: std::mem::take(&mut self.report),
            usage: Arc::clone(usage),
            retry_delay: Arc::clone(retry_delay),
            cursor_states: self.cursor_states.clone(),
            cursor_candidates: std::mem::take(&mut self.cursor_candidates),
            discovered_schemas: std::mem::take(&mut self.discovered_schemas),
            mapped_record_ordinals: std::mem::take(&mut self.mapped_record_ordinals),
            record_contexts: std::mem::take(&mut self.record_contexts),
            resolved_partition_keys: std::mem::take(&mut self.resolved_partition_keys),
            tokens: self.tokens.clone(),
            budget: Arc::clone(budget),
            async_cleanup_requests: Vec::new(),
            lease_supervisor: coordinator_lease
                .as_mut()
                .map(|lease| lease as &mut dyn LeaseSupervisor),
            cancellation: self.cancellation,
            secrets: None,
            pinned: self.pinned,
            cursor_boundary: self.cursor_boundary.take(),
            defer_mapping: self.defer_mapping,
            parallel_worker: self.parallel_worker,
            window_workers: Vec::new(),
            parent_records: BTreeMap::new(),
            parent_consumers: BTreeMap::new(),
            incremental_parents: BTreeMap::new(),
            continuations: Default::default(),
            sample_max_records: None,
            sample_records_taken: 0,
            sample_truncated: false,
            sample_compute_cursor: false,
            repair_dedup: None,
            repair_source_count: None,
        };
        let memory = Arc::clone(self.usage.memory());
        let mut replayed_records = 0;
        let result = buffer::ordered(
            tasks,
            &memory,
            self.plan.resources.head_reserve(),
            |(position, (interval, split_depth), ports), pool_cancelled, pages| {
                let mut ports = ports
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let WorkerPorts {
                    http,
                    clock,
                    cancellation,
                } = &mut *ports;
                let cancellation = BatchCancellation {
                    pool: PoolCancellation {
                        pool: pool_cancelled,
                        external: cancellation
                            .as_ref()
                            .map(|cancellation| cancellation.as_ref() as &dyn CancellationPort),
                    },
                    position,
                    first_failed,
                };
                let mut pins = BTreeMap::new();
                let mut lease = shared_lease.as_ref().map(|inner| SharedLease {
                    inner,
                    run_id: lease_run_id.clone(),
                });
                let mut worker = Runner {
                    plan,
                    http: http.as_mut(),
                    clock: clock.as_mut(),
                    sink: pages,
                    limits,
                    mode,
                    start,
                    now,
                    config: config.clone(),
                    report: ExecutionReport::default(),
                    usage: Arc::clone(usage),
                    retry_delay: Arc::clone(retry_delay),
                    cursor_states: cursor_states.clone(),
                    cursor_candidates: BTreeMap::new(),
                    discovered_schemas: BTreeMap::new(),
                    mapped_record_ordinals: BTreeMap::new(),
                    record_contexts: Default::default(),
                    resolved_partition_keys: BTreeMap::new(),
                    tokens: tokens.clone(),
                    budget: Arc::clone(budget),
                    async_cleanup_requests: Vec::new(),
                    lease_supervisor: lease
                        .as_mut()
                        .map(|supervisor| supervisor as &mut dyn LeaseSupervisor),
                    cancellation: Some(&cancellation),
                    secrets: None,
                    pinned: &mut pins,
                    cursor_boundary: None,
                    defer_mapping: true,
                    parallel_worker: true,
                    window_workers: Vec::new(),
                    parent_records: BTreeMap::new(),
                    parent_consumers: BTreeMap::new(),
                    incremental_parents: BTreeMap::new(),
                    continuations: Default::default(),
                    sample_max_records: None,
                    sample_records_taken: 0,
                    sample_truncated: false,
                    sample_compute_cursor: false,
                    repair_dedup: None,
                    repair_source_count: None,
                };
                let mut collected =
                    ParentRows::new(Arc::clone(&worker.usage), worker.plan.parent_cache_bytes);
                let (mut result, last) = match worker.read_window_group(
                    window,
                    interval.clone(),
                    split_depth,
                    &mut collected,
                    reject_replay,
                ) {
                    Ok(false) => (Ok(()), Some(interval)),
                    Ok(true) => (Ok(()), None),
                    Err(error) => {
                        // The windows after this one would be discarded: stop them.
                        first_failed.fetch_min(position, Ordering::AcqRel);
                        (Err(error), None)
                    }
                };
                let report = std::mem::take(&mut worker.report);
                unmerged_reports
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(position, window_report_snapshot(&report));
                let cursor_candidate = worker.cursor_candidates.remove(&window.index);
                drop(worker);
                if let Some(error) = pages.error() {
                    result = Err(error);
                }
                // A failed window is reported in its place, after the windows before it.
                Ok(WindowOutput {
                    position,
                    result,
                    report,
                    cursor_candidate,
                    last,
                })
            },
            |event| {
                coordinator.before_effect()?;
                coordinator.remaining()?;
                match event {
                    Event::Poll => Ok(()),
                    Event::Page(index, records) => {
                        let received = records.len();
                        let records = if matches!(mode, Mode::Read) {
                            records
                        } else {
                            coordinator.map_records(index, records)?
                        };
                        replayed_records += received - records.len();
                        coordinator.before_effect()?;
                        coordinator.remaining()?;
                        super::write_sink_page(
                            coordinator.sink,
                            &coordinator.plan.streams[index],
                            index,
                            records,
                        )
                    }
                    Event::Complete(output) => {
                        unmerged_reports
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .remove(&output.position);
                        coordinator.report.requests += output.report.requests;
                        coordinator.report.pages += output.report.pages;
                        coordinator.report.records += output.report.records;
                        coordinator.report.response_bytes += output.report.response_bytes;
                        coordinator.report.partitions += output.report.partitions;
                        coordinator.report.retries += output.report.retries;
                        coordinator.report.merge_credentials(&output.report);
                        coordinator.report.merge_ignored(&output.report);
                        coordinator.report.schemas_validated += output.report.schemas_validated;
                        coordinator
                            .report
                            .merge_schema_observations(&output.report.source_schema_observations);
                        coordinator
                            .report
                            .merge_nulled_values(&output.report.nulled_values);
                        for (&stream, &evictions) in &output.report.partition_evictions_by_stream {
                            coordinator
                                .report
                                .record_partition_evictions(stream, evictions);
                        }
                        for (&stream, &beyond) in &output.report.cursor_beyond_by_stream {
                            coordinator.report.record_cursor_beyond(stream, beyond);
                        }
                        coordinator.take_window(window, output)
                    }
                }
            },
        );
        self.report = std::mem::take(&mut coordinator.report);
        for (_, report) in unmerged_reports
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
        {
            self.report.requests += report.requests;
            self.report.pages += report.pages;
            self.report.records += report.records;
            self.report.response_bytes += report.response_bytes;
            self.report.partitions += report.partitions;
            self.report.retries += report.retries;
            self.report.merge_credentials(&report);
            self.report.merge_ignored(&report);
            self.report.schemas_validated += report.schemas_validated;
            self.report
                .merge_schema_observations(&report.source_schema_observations);
            self.report.merge_nulled_values(&report.nulled_values);
            for (stream, evictions) in report.partition_evictions_by_stream {
                self.report.record_partition_evictions(stream, evictions);
            }
            for (stream, beyond) in report.cursor_beyond_by_stream {
                self.report.record_cursor_beyond(stream, beyond);
            }
        }
        self.report.records = self.report.records.saturating_sub(replayed_records);
        self.cursor_candidates = std::mem::take(&mut coordinator.cursor_candidates);
        self.cursor_boundary = coordinator.cursor_boundary.take();
        self.discovered_schemas = std::mem::take(&mut coordinator.discovered_schemas);
        self.mapped_record_ordinals = std::mem::take(&mut coordinator.mapped_record_ordinals);
        self.record_contexts = std::mem::take(&mut coordinator.record_contexts);
        self.resolved_partition_keys = std::mem::take(&mut coordinator.resolved_partition_keys);
        result
    }

    /// Take one window's output in its turn (its counts are taken already): when it was read
    /// to its end, its records (mapped in order, as the sequential path maps them),
    /// its greatest cursor and its checkpoint.
    fn take_window(&mut self, window: &Window<'_>, output: WindowOutput) -> Result<()> {
        output.result?;
        if let Some(candidate) = output.cursor_candidate {
            let cursor = window
                .stream
                .cursor
                .as_ref()
                .ok_or(ExecutionError::Configuration)?;
            let later = match self.cursor_candidates.get(&window.index) {
                Some(current) => {
                    parse_cursor_datetime(cursor, &candidate)?
                        > parse_cursor_datetime(cursor, current)?
                }
                None => true,
            };
            if later {
                self.cursor_candidates.insert(window.index, candidate);
            }
        }
        if let Some(interval) = output.last {
            self.checkpoint_interval(window.index, window.stream, window.partition, &interval)?;
        }
        Ok(())
    }
}

// Reports from later workers still count even when their records are discarded.
fn window_report_snapshot(report: &ExecutionReport) -> ExecutionReport {
    ExecutionReport {
        requests: report.requests,
        pages: report.pages,
        records: report.records,
        response_bytes: report.response_bytes,
        partitions: report.partitions,
        retries: report.retries,
        schemas_validated: report.schemas_validated,
        source_schema_observations: report.source_schema_observations.clone(),
        nulled_values: report.nulled_values.clone(),
        partition_states_evicted: report.partition_states_evicted,
        partition_states_evicted_by_stream: report.partition_states_evicted_by_stream.clone(),
        partition_evictions_by_stream: report.partition_evictions_by_stream.clone(),
        cursor_beyond_by_stream: report.cursor_beyond_by_stream.clone(),
        ignored_responses: report.ignored_responses,
        ignored_responses_by_stream: report.ignored_responses_by_stream.clone(),
        ..ExecutionReport::default()
    }
}
