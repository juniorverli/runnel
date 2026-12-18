//! Reading a fan-out's partitions in parallel: a pool of workers reads the next partitions of
//! one stream at once (`partitions.concurrency`), and the run takes their output in partition
//! order. Each partition's records reach the sink and its cursor reaches the stream's cursor
//! candidate only after every earlier partition's, so the order of the output and the cursor the
//! run commits are those of a serial read; a failed partition ends the run after the partitions
//! before it. The api budget, the run's limits and its memory budget are shared by the workers.
use super::super as execution;
use super::buffer::{self, Event};
use super::parallel_windows::window_report_snapshot;
use super::parent_rows::ParentRows;
use super::{PoolCancellation, Runner, SharedLease, WorkerPorts};
use execution::cursor::{CursorKind, partition_state_key};
use execution::request::QueryParameter;
use execution::{
    CancellationPort, Clock, ExecutionError, ExecutionPlan, ExecutionReport, HttpPort,
    LeaseSupervisor, Mode, RecordSink, Result,
};
use serde_json::{Map, Value};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

/// A queued partition (its position in the batch and its slice) and the ports of the worker that
/// reads it.
type PartitionTask = (usize, Map<String, Value>, Arc<Mutex<WorkerPorts>>);

/// A worker's cancellation: the pool's, the run's, or a failure of an earlier partition in its
/// batch (whose later partitions would be discarded).
struct BatchCancellation<'a> {
    pool: PoolCancellation<'a>,
    position: usize,
    first_failed: &'a AtomicUsize,
}

impl CancellationPort for BatchCancellation<'_> {
    fn is_cancelled(&self) -> bool {
        self.first_failed.load(Ordering::Acquire) < self.position || self.pool.is_cancelled()
    }

    /// The threads of the file stage's own pool inside this worker share its signal: they stop
    /// when the pool, the run or an earlier partition of the batch stops. A run whose own
    /// cancellation cannot be forked keeps the files of a page on the worker's thread.
    fn fork_scoped(&self) -> Option<Box<dyn CancellationPort + Send + '_>> {
        let external = match self.pool.external {
            None => None,
            Some(port) => Some(port.fork_for_worker()?),
        };
        Some(Box::new(ScopedBatchCancellation {
            pool: self.pool.pool,
            external,
            position: self.position,
            first_failed: self.first_failed,
        }))
    }
}

/// The signal of a [`BatchCancellation`], as one thread of a download pool inside the worker sees it.
struct ScopedBatchCancellation<'a> {
    pool: &'a std::sync::atomic::AtomicBool,
    external: Option<Box<dyn CancellationPort + Send>>,
    position: usize,
    first_failed: &'a AtomicUsize,
}

impl CancellationPort for ScopedBatchCancellation<'_> {
    fn is_cancelled(&self) -> bool {
        self.first_failed.load(Ordering::Acquire) < self.position
            || self.pool.load(Ordering::Acquire)
            || self
                .external
                .as_deref()
                .is_some_and(CancellationPort::is_cancelled)
    }
}

/// What a worker read for one partition.
struct PartitionOutput {
    position: usize,
    partition: Map<String, Value>,
    result: Result<()>,
    report: ExecutionReport,
    cursor_candidate: Option<Value>,
}

impl ExecutionPlan {
    /// How many partitions of stream `index` the run may read at once, as far as the plan can say:
    /// the stream's `partitions.concurrency` when everything the stream does can be read by
    /// workers and taken in order, else 1. A stream whose partitions are retried (`partition_retry`),
    /// whose cursor is one value for every partition, a feed or a token, that runs async jobs,
    /// streams, resolves its schema or its properties at run time, or logs in with a session
    /// reads its partitions one after the other, as does a run with a rotating key. A stepped
    /// cursor and landed files do not make a stream serial: each worker reads the step windows of
    /// its partition one after the other and lands the files of its own pages.
    pub(in crate::execution) fn partition_pool(
        &self,
        index: usize,
        stream: &execution::Stream,
    ) -> usize {
        let serial = stream.partition_concurrency < 2
            || stream.partition.is_none()
            || stream.async_retriever.is_some()
            || stream.streaming.is_some()
            || stream.dynamic_schema.is_some()
            || stream.query.iter().any(|(_, parameter)| {
                matches!(parameter, QueryParameter::DynamicProperties { .. })
            })
            || stream
                .auth
                .as_ref()
                .is_some_and(|auth| matches!(auth, execution::auth::RequestAuth::Session(_)))
            || stream.cursor.as_ref().is_some_and(|cursor| {
                !stream.partitioned_state()
                    || cursor.kind == CursorKind::SyncToken
                    || cursor.data_feed
                    || cursor.client_side
            })
            || self.date_partitioning_of(index).is_some()
            || self.partition_retry.contains_key(&index)
            || !self.rotating_keys.is_empty();
        if serial {
            1
        } else {
            stream.partition_concurrency
        }
    }
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// How many partitions of this read the run takes at once: 1 (in turn) unless the plan allows
    /// a pool for the stream and this read is an ordinary extraction of it: not a parent's, a
    /// sample, a check, a repair or a stream whose owed partitions are watched one by one, and not
    /// itself a worker. A pool never exceeds the handles preflighted for it.
    pub(super) fn partition_pool_size(
        &self,
        stream: &execution::Stream,
        index: usize,
        (parent, auxiliary, schema_sample): (bool, bool, bool),
        watched: bool,
    ) -> usize {
        if parent
            || auxiliary
            || schema_sample
            || watched
            || self.parallel_worker
            || self.defer_mapping
            || self.sample_max_records.is_some()
            || !matches!(self.mode, Mode::Extract | Mode::Read)
            || self.repair_of(index).is_some()
        {
            return 1;
        }
        self.plan
            .partition_pool(index, stream)
            .min(self.window_workers.len())
    }

    /// Read the partitions of the product, `pool` at a time, taking each batch in partition order,
    /// and return how many were read. All of them, unless `stoppable` and the run must stop
    /// ([`Self::window_must_stop`]) once a batch is taken: then the partitions read are the first
    /// ones, in full, and the rest are left.
    pub(super) fn read_partitions_in_parallel(
        &mut self,
        stream: &execution::Stream,
        index: usize,
        product: &super::partitions::PartitionProduct,
        pool: usize,
        stoppable: bool,
    ) -> Result<usize> {
        let mut next = 0;
        while next < product.len() {
            if stoppable && next > 0 && self.window_must_stop() {
                return Ok(next);
            }
            let end = product.len().min(next.saturating_add(pool));
            let tasks = (next..end)
                .zip(self.window_workers.iter().cloned())
                .enumerate()
                .map(|(position, (ordinal, ports))| (position, product.partition(ordinal), ports))
                .collect::<Vec<_>>();
            self.read_partition_batch(stream, index, tasks)?;
            next = end;
        }
        Ok(product.len())
    }

    fn read_partition_batch(
        &mut self,
        stream: &execution::Stream,
        index: usize,
        tasks: Vec<PartitionTask>,
    ) -> Result<()> {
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
        let limits = self.limits;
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
            limits,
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
        // A stream that lands files has each worker land those of its own pages.
        let file_sinks = if matches!(mode, Mode::Extract) && plan.file_landing.of(index).is_some() {
            self.sink.file_sinks()
        } else {
            None
        };
        let mut replayed_records = 0;
        let result = buffer::ordered(
            tasks,
            &memory,
            self.plan.resources.head_reserve(),
            |(position, partition, ports), pool_cancelled, pages| {
                pages.lend_file_sinks(file_sinks.clone());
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
                let mut result = match worker.read_partition_windows(
                    stream,
                    index,
                    &partition,
                    (false, false, false),
                    None,
                    &mut collected,
                ) {
                    Ok(_) => Ok(()),
                    Err(error) => {
                        // The partitions after this one would be discarded: stop them.
                        first_failed.fetch_min(position, Ordering::AcqRel);
                        Err(error)
                    }
                };
                let report = std::mem::take(&mut worker.report);
                unmerged_reports
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(position, window_report_snapshot(&report));
                let cursor_candidate = worker.cursor_candidates.remove(&index);
                drop(worker);
                if let Some(error) = pages.error() {
                    result = Err(error);
                }
                // A failed partition is reported in its place, after the partitions before it.
                Ok(PartitionOutput {
                    position,
                    partition,
                    result,
                    report,
                    cursor_candidate,
                })
            },
            |event| {
                coordinator.before_effect()?;
                coordinator.remaining()?;
                match event {
                    Event::Poll => Ok(()),
                    Event::Page(page_index, records) => {
                        let received = records.len();
                        let records = if matches!(mode, Mode::Read) {
                            records
                        } else {
                            coordinator.map_records(page_index, records)?
                        };
                        replayed_records += received - records.len();
                        coordinator.before_effect()?;
                        coordinator.remaining()?;
                        super::write_sink_page(
                            coordinator.sink,
                            &coordinator.plan.streams[page_index],
                            page_index,
                            records,
                        )
                    }
                    Event::Complete(output) => {
                        unmerged_reports
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .remove(&output.position);
                        coordinator.report.merge_partition_counts(&output.report);
                        coordinator.take_partition(stream, index, output)
                    }
                }
            },
        );
        self.report = std::mem::take(&mut coordinator.report);
        for (_, report) in unmerged_reports
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
        {
            self.report.merge_partition_counts(&report);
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

    /// Take one partition's output in its turn (its counts are taken already): the partition's
    /// cursor joins the stream's candidate, as a serial read leaves it, within the state bound.
    fn take_partition(
        &mut self,
        stream: &execution::Stream,
        index: usize,
        output: PartitionOutput,
    ) -> Result<()> {
        output.result?;
        let (Some(candidate), Some(cursor)) = (output.cursor_candidate, stream.cursor.as_ref())
        else {
            return Ok(());
        };
        // A partitioned cursor's candidate is the map of every partition's cursor; the worker
        // moved only its own partition's entry.
        let worker_states = candidate.as_object().ok_or(ExecutionError::Configuration)?;
        let key = partition_state_key(&output.partition)?;
        let Some(best) = worker_states.get(&key).cloned() else {
            return Ok(());
        };
        let mut states = self
            .cursor_candidates
            .get(&index)
            .or_else(|| self.cursor_states.get(&index))
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        states.insert(key.clone(), best);
        let parent_key = self.incremental_parent_key(stream);
        let owed_key = self.owed_state_key_of(index);
        let window_key = self.window_state_key_of(index);
        let (fitted, evictions) = execution::cursor::fit_partition_states_keeping(
            states,
            self.resolved_partition_keys.get(&index),
            &[
                Some(key.as_str()),
                parent_key.as_deref(),
                Some(owed_key.as_str()),
                Some(window_key.as_str()),
            ],
            cursor,
        )
        .map_err(|error| error.into_execution_error(&mut *self.sink, index))?;
        self.report.record_partition_evictions(index, evictions);
        self.cursor_candidates.insert(index, Value::Object(fitted));
        Ok(())
    }
}

impl ExecutionReport {
    /// Add the counts a partition worker's report holds. Its evictions are not added: the run's
    /// own fit of the stream's cursor states counts them.
    fn merge_partition_counts(&mut self, worker: &Self) {
        self.requests += worker.requests;
        self.pages += worker.pages;
        self.records += worker.records;
        self.response_bytes += worker.response_bytes;
        self.partitions += worker.partitions;
        self.retries += worker.retries;
        self.merge_credentials(worker);
        self.merge_ignored(worker);
        self.schemas_validated += worker.schemas_validated;
        self.merge_schema_observations(worker);
        self.merge_nulled_values(&worker.nulled_values);
        for (index, files) in &worker.files {
            self.files.entry(*index).or_default().merge(files);
        }
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/runner/parallel_partitions/tests.rs"]
mod tests;
