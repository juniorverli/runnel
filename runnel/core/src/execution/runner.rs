//! Running a plan: secret resolution, then the per-stream record path
//! (partitions and intervals, request, retry, decode, record selection,
//! schema validation, mapping hand-off, and the sink).
use super::auth::{TokenCache, validate_pin};
use super::budget::BudgetState;
use super::cursor::CursorKind;
use super::pagination::PageState;
use super::plan::Stream;
use super::{
    CancellationPort, Clock, ExecutionError, ExecutionPlan, HttpPort, HttpRequest, HttpResponse,
    LeaseSupervisor, Limits, Mode, RecordSink, Result, SecretPort, SecretValue,
};
use crate::expression::Context;
use crate::sources::SourceType;
use crate::sources::failure::{set_step, with_step};
use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};
mod async_cleanup;
mod async_retriever;
mod buffer;
mod checkpoints;
mod continuation;
mod file_landing;
mod helpers;
mod parallel_partitions;
mod parallel_windows;
pub(super) mod parent_rows;
mod partition_retry;
mod partitions;
mod read_window;
mod refusal;
mod repair;
pub(in crate::execution) mod repair_dedup;
mod repair_partitions;
mod report;
mod reset;
mod shared_lease;
mod soft_stop;
mod state;
mod stream;
mod streaming;
pub(super) use state::Runner;
mod streamed_page;
mod sync_token;
mod window;
mod window_partial;
pub(super) use async_cleanup::{AsyncCleanupRequest, run_async_cleanups};
use helpers::{deep_merge_json, replace_json_path, value_at_path};
pub use report::{CursorBeyondCeiling, PartitionEvictions};
pub use report::{ExecutionReport, PARTITION_STATE_EVICTION_WARNING, RepairRunReport, RepairStop};
use shared_lease::SharedLease;

/// Pins are returned separately from the CLI report for the future recovery layer.
pub struct ExecutionOutcome {
    pub report: ExecutionReport,
    pub secret_pins: BTreeMap<String, String>,
    pub next_cursor_state: Option<Value>,
    pub next_cursor_states: BTreeMap<usize, Value>,
    pub(super) cursor_boundary: BTreeMap<usize, BTreeMap<String, u32>>,
    pub cursor_state_kinds: BTreeMap<usize, crate::commit::CursorStateKind>,
    /// Hashes of runtime-resolved partition identities, keyed by source index.
    /// Values are safe to expose because they contain no source partition IDs.
    pub resolved_partition_keys: BTreeMap<usize, BTreeSet<String>>,
    /// Runtime-resolved stream schemas, populated by `Mode::Discover`.
    pub discovered_schemas: BTreeMap<usize, Value>,
    /// Full dynamically discovered stream catalog returned by database/dynamic sources
    /// in `Mode::Discover` when streams are not pre-declared in the manifest.
    pub discovered_streams: Vec<super::DiscoveredStream>,
    pub(super) async_cleanup_requests: Vec<AsyncCleanupRequest>,
    pub(super) async_cleanup_budget_state: Option<BudgetState>,
    pub(super) async_cleanup_retry_delay: Duration,
    /// What each full-refresh stream's continuation did (empty unless the plan opted in).
    pub continuation: super::ContinuationReport,
    /// The confirmed objects of each continuing stream, in page order: the final commit
    /// publishes them before what the sink still holds.
    pub carried_objects: BTreeMap<usize, Vec<crate::commit::ObjectRef>>,
}

impl ExecutionOutcome {
    /// Create an empty adapter result. Registered source adapters can return
    /// this for a successful no-record operation and add cursor candidates
    /// through [`set_cursor_candidate`](Self::set_cursor_candidate).
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a provisional cursor value for one source stream. The shared commit
    /// path validates and persists it only after destination publication.
    pub fn set_cursor_candidate(
        &mut self,
        stream_index: usize,
        kind: crate::commit::CursorStateKind,
        value: serde_json::Value,
    ) -> Result<()> {
        if self.next_cursor_states.contains_key(&stream_index) {
            return Err(ExecutionError::Collision);
        }
        self.next_cursor_states.insert(stream_index, value.clone());
        self.cursor_state_kinds.insert(stream_index, kind);
        self.next_cursor_state = (self.next_cursor_states.len() == 1).then_some(value);
        Ok(())
    }
}

impl Default for ExecutionOutcome {
    fn default() -> Self {
        Self {
            report: ExecutionReport::default(),
            secret_pins: BTreeMap::new(),
            next_cursor_state: None,
            next_cursor_states: BTreeMap::new(),
            cursor_state_kinds: BTreeMap::new(),
            cursor_boundary: BTreeMap::new(),
            resolved_partition_keys: BTreeMap::new(),
            discovered_schemas: BTreeMap::new(),
            discovered_streams: Vec::new(),
            async_cleanup_requests: Vec::new(),
            async_cleanup_budget_state: None,
            async_cleanup_retry_delay: Duration::ZERO,
            continuation: super::ContinuationReport::default(),
            carried_objects: BTreeMap::new(),
        }
    }
}

/// Outcome of sampling a single stream without requiring a destination.
pub struct SourceSampleOutcome {
    pub outcome: ExecutionOutcome,
    pub truncated: bool,
    pub elapsed: Duration,
}

#[derive(Clone, Copy)]
struct SampleRunOptions {
    max_records: usize,
    compute_cursor: bool,
}

pub(super) struct WorkerPorts {
    http: Box<dyn HttpPort + Send>,
    clock: Box<dyn Clock + Send>,
    cancellation: Option<Box<dyn CancellationPort + Send>>,
}

struct WorkerOutput {
    boundary: (usize, BTreeMap<String, u32>),
    report: ExecutionReport,
    cursor_candidates: BTreeMap<usize, Value>,
    resolved_partition_keys: BTreeMap<usize, BTreeSet<String>>,
    discovered_schemas: BTreeMap<usize, Value>,
    async_cleanup_requests: Vec<AsyncCleanupRequest>,
}

struct StreamRunOutput {
    boundary: BTreeMap<usize, BTreeMap<String, u32>>,
    report: ExecutionReport,
    cursor_candidates: BTreeMap<usize, Value>,
    resolved_partition_keys: BTreeMap<usize, BTreeSet<String>>,
    discovered_schemas: BTreeMap<usize, Value>,
    async_cleanup_requests: Vec<AsyncCleanupRequest>,
    retry_delay: Duration,
}

struct PoolCancellation<'a> {
    pool: &'a std::sync::atomic::AtomicBool,
    external: Option<&'a dyn CancellationPort>,
}

impl CancellationPort for PoolCancellation<'_> {
    fn is_cancelled(&self) -> bool {
        self.pool.load(std::sync::atomic::Ordering::Acquire)
            || self.external.is_some_and(CancellationPort::is_cancelled)
    }
}

impl ExecutionPlan {
    /// Stream workers are independent only when fetching one does not first
    /// resolve a parent stream or a dynamic schema/property resolver.
    fn parallel_streams_supported(
        &self,
        indices: &[usize],
        cursor_states: &BTreeMap<usize, Value>,
        now: DateTime<Utc>,
    ) -> bool {
        // Files are landed in record order by one stage: streams that land them are read in turn.
        !self.file_landing.contains_any(indices)
            && indices.iter().all(|&index| {
                let stream = self.execution_stream(index, cursor_states, now);
                !stream
                    .partition
                    .as_ref()
                    .is_some_and(super::cursor::Partition::has_parent)
                    && stream.dynamic_schema.is_none()
                    && !stream.query.iter().any(|(_, parameter)| {
                        matches!(
                            parameter,
                            super::request::QueryParameter::DynamicProperties { .. }
                        )
                    })
            })
    }

    #[allow(clippy::too_many_arguments)]
    fn run_parallel_streams(
        &self,
        indices: &[usize],
        workers: Vec<WorkerPorts>,
        cursor_states: &BTreeMap<usize, Value>,
        config: &Map<String, Value>,
        report: &mut ExecutionReport,
        http_sink: &mut dyn RecordSink,
        limits: &Limits,
        mode: Mode,
        start: Duration,
        now: DateTime<Utc>,
        usage: Arc<super::concurrency::RunUsage>,
        budget: Arc<Mutex<BudgetState>>,
        retry_delay: Arc<Mutex<Duration>>,
        lease_supervisor: Option<&mut dyn LeaseSupervisor>,
        clock: &dyn Clock,
        cancellation: Option<&dyn CancellationPort>,
    ) -> Result<StreamRunOutput> {
        let tokens = TokenCache::default();
        let shared_lease = lease_supervisor.map(Mutex::new);
        let lease_run_id = shared_lease.as_ref().and_then(|shared| {
            shared
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .source_job_run_id()
                .map(str::to_owned)
        });
        let mut tasks = indices.iter().copied().zip(workers).peekable();
        let group_count = self
            .stream_group_indices
            .iter()
            .flatten()
            .copied()
            .max()
            .map_or(0, |index| index + 1);
        let group_locks = (0..group_count)
            .map(|_| super::concurrency::StreamGroupLock::new())
            .collect::<Vec<_>>();
        let worker_retry_delay = Arc::clone(&retry_delay);
        let mut cursor_candidates = BTreeMap::new();
        let mut resolved_partition_keys = BTreeMap::new();
        let mut discovered_schemas = BTreeMap::new();
        let mut async_cleanup_requests = Vec::new();
        let mut boundary = BTreeMap::new();
        while tasks.peek().is_some() {
            let mut batch = Vec::new();
            let mut groups = BTreeSet::new();
            while batch.len() < self.concurrency_level {
                let Some((index, _)) = tasks.peek() else {
                    break;
                };
                if let Some(group) = self.stream_group_indices.get(*index).copied().flatten()
                    && !groups.insert(group)
                {
                    break;
                }
                batch.push(tasks.next().expect("peeked task"));
            }
            buffer::ordered(
                batch,
                usage.memory(),
                self.resources.head_reserve(),
                |(index, mut ports), pool_cancelled, pages| {
                    let pool_cancellation = PoolCancellation {
                        pool: pool_cancelled,
                        external: ports
                            .cancellation
                            .as_ref()
                            .map(|cancellation| cancellation.as_ref() as &dyn CancellationPort),
                    };
                    let mut worker_pins = BTreeMap::new();
                    let mut lease = shared_lease.as_ref().map(|inner| SharedLease {
                        inner,
                        run_id: lease_run_id.clone(),
                    });
                    let mut worker = Runner {
                        plan: self,
                        http: ports.http.as_mut(),
                        clock: ports.clock.as_mut(),
                        sink: pages,
                        limits,
                        mode,
                        start,
                        now,
                        config: config.clone(),
                        report: ExecutionReport::default(),
                        usage: Arc::clone(&usage),
                        retry_delay: Arc::clone(&worker_retry_delay),
                        cursor_states: cursor_states.clone(),
                        cursor_candidates: BTreeMap::new(),
                        discovered_schemas: BTreeMap::new(),
                        mapped_record_ordinals: BTreeMap::new(),
                        record_contexts: Default::default(),
                        resolved_partition_keys: BTreeMap::new(),
                        tokens: tokens.clone(),
                        budget: Arc::clone(&budget),
                        async_cleanup_requests: Vec::new(),
                        lease_supervisor: lease
                            .as_mut()
                            .map(|supervisor| supervisor as &mut dyn LeaseSupervisor),
                        cancellation: Some(&pool_cancellation),
                        secrets: None,
                        pinned: &mut worker_pins,
                        cursor_boundary: None,
                        defer_mapping: false,
                        parallel_worker: true,
                        window_workers: Vec::new(),
                        parent_records: BTreeMap::new(),
                        parent_consumers: self.parent_consumers(&[index]),
                        incremental_parents: BTreeMap::new(),
                        continuations: Default::default(),
                        sample_max_records: None,
                        sample_records_taken: 0,
                        sample_truncated: false,
                        sample_compute_cursor: false,
                        repair_dedup: None,
                        repair_source_count: None,
                    };
                    worker.restore_boundary(index);
                    let mut stream_run = || worker.run_selected(index);
                    let result = if let Some(group_index) =
                        self.stream_group_indices.get(index).copied().flatten()
                    {
                        group_locks[group_index].run(stream_run)
                    } else {
                        stream_run()
                    };
                    let output = WorkerOutput {
                        boundary: (
                            index,
                            worker.checkpoint_boundary_at(
                                index,
                                worker.cursor_candidates.get(&index),
                            ),
                        ),
                        report: std::mem::take(&mut worker.report),
                        cursor_candidates: std::mem::take(&mut worker.cursor_candidates),
                        resolved_partition_keys: std::mem::take(
                            &mut worker.resolved_partition_keys,
                        ),
                        discovered_schemas: std::mem::take(&mut worker.discovered_schemas),
                        async_cleanup_requests: std::mem::take(&mut worker.async_cleanup_requests),
                    };
                    drop(worker);
                    if let Some(error) = pages.error() {
                        return Err(error);
                    }
                    result?;
                    let mut output = output;
                    if matches!(mode, Mode::Check) {
                        output.report.checked_streams += 1;
                    }
                    Ok(output)
                },
                |event| {
                    if cancellation.is_some_and(CancellationPort::is_cancelled) {
                        return Err(ExecutionError::Cancelled);
                    }
                    let remaining = limits
                        .elapsed
                        .checked_sub(clock.elapsed().saturating_sub(start))
                        .filter(|remaining| !remaining.is_zero())
                        .ok_or(ExecutionError::Deadline)?;
                    if let Some(shared) = &shared_lease {
                        let mut lease = shared
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        lease.before_effect(clock.now())?;
                        lease.bound_timeout(clock.now(), remaining)?;
                    }
                    match event {
                        buffer::Event::Poll => Ok(()),
                        buffer::Event::Page(index, records) => {
                            write_sink_page(http_sink, &self.streams[index], index, records)
                        }
                        buffer::Event::Complete(output) => {
                            boundary.insert(output.boundary.0, output.boundary.1);
                            report.requests += output.report.requests;
                            report.pages += output.report.pages;
                            report.records += output.report.records;
                            report.response_bytes += output.report.response_bytes;
                            report.partitions += output.report.partitions;
                            report.retries += output.report.retries;
                            report.merge_credentials(&output.report);
                            report.merge_conditional(&output.report);
                            report.merge_ignored(&output.report);
                            report.incomplete_sampling |= output.report.incomplete_sampling;
                            report.checked_streams += output.report.checked_streams;
                            report.schemas_validated += output.report.schemas_validated;
                            report.merge_schema_observations(&output.report);
                            report.merge_nulled_values(&output.report.nulled_values);
                            for (stream, evictions) in output.report.partition_evictions_by_stream {
                                report.record_partition_evictions(stream, evictions);
                            }
                            for (stream, beyond) in output.report.cursor_beyond_by_stream {
                                report.record_cursor_beyond(stream, beyond);
                            }
                            // The worker's sink is its buffer: a stream that stopped at its soft
                            // stop tells the run's own sink here.
                            for (stream, windows_left) in output.report.soft_stops {
                                report.soft_stops.insert(stream, windows_left);
                                report.windows_remaining = true;
                                http_sink.windows_remaining(stream);
                            }
                            for (index, state) in output.cursor_candidates {
                                cursor_candidates.insert(index, state);
                            }
                            for (index, keys) in output.resolved_partition_keys {
                                resolved_partition_keys.insert(index, keys);
                            }
                            discovered_schemas.extend(output.discovered_schemas);
                            async_cleanup_requests.extend(output.async_cleanup_requests);
                            Ok(())
                        }
                    }
                },
            )?;
        }
        let retry_delay = *retry_delay
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(StreamRunOutput {
            boundary,
            report: std::mem::take(report),
            cursor_candidates,
            resolved_partition_keys,
            discovered_schemas,
            async_cleanup_requests,
            retry_delay,
        })
    }

    /// Run the plan reading each stream from a stored cursor state (one per selected stream, as
    /// an earlier run's `next_cursor_states` returned it). The conformance tool runs a stream
    /// twice this way to prove the state it commits is the state it can start from.
    pub fn execute_from_state(
        &self,
        http: &mut impl HttpPort,
        secrets: &mut impl SecretPort,
        clock: &mut impl Clock,
        sink: &mut impl RecordSink,
        limits: &Limits,
        cursor_states: BTreeMap<usize, Value>,
    ) -> Result<ExecutionOutcome> {
        self.execute_with_cursor_state(
            http,
            secrets,
            clock,
            sink,
            limits,
            Mode::Extract,
            &BTreeMap::new(),
            cursor_states,
            true,
            None,
            None,
        )
    }

    // Four independent effect ports plus explicit budgets, operation and recovery pins.
    #[allow(clippy::too_many_arguments)]
    pub fn execute(
        &self,
        http: &mut impl HttpPort,
        secrets: &mut impl SecretPort,
        clock: &mut impl Clock,
        sink: &mut impl RecordSink,
        limits: &Limits,
        mode: Mode,
        pins: &BTreeMap<String, String>,
    ) -> Result<ExecutionOutcome> {
        let started = clock.elapsed();
        let mut outcome = self.execute_with_cursor_state(
            http,
            secrets,
            clock,
            sink,
            limits,
            mode,
            pins,
            BTreeMap::new(),
            false,
            None,
            None,
        )?;
        let prior_requests = outcome.report.requests;
        let prior_bytes = outcome.report.response_bytes;
        run_async_cleanups(
            std::mem::take(&mut outcome.async_cleanup_requests),
            http,
            &self.insecure_http_hosts,
            clock,
            limits,
            started,
            prior_requests,
            prior_bytes,
            &mut outcome.async_cleanup_retry_delay,
            self.budget.as_ref(),
            outcome.async_cleanup_budget_state.as_mut(),
            Some(&mut outcome.report),
        );
        Ok(outcome)
    }

    /// Check exact source streams rather than the manifest's `check` list, to resolve and verify
    /// dynamic parent partitions.
    #[allow(clippy::too_many_arguments)]
    pub fn check_streams(
        &self,
        streams: &[usize],
        http: &mut dyn HttpPort,
        secrets: &mut dyn SecretPort,
        clock: &mut dyn Clock,
        sink: &mut dyn RecordSink,
        limits: &Limits,
        pins: &BTreeMap<String, String>,
    ) -> Result<ExecutionOutcome> {
        self.execute_with_cursor_state_on_streams(
            http,
            secrets,
            clock,
            sink,
            limits,
            Mode::Check,
            pins,
            BTreeMap::new(),
            false,
            None,
            None,
            Some(streams),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn execute_with_cursor_state(
        &self,
        http: &mut dyn HttpPort,
        secrets: &mut dyn SecretPort,
        clock: &mut dyn Clock,
        sink: &mut dyn RecordSink,
        limits: &Limits,
        mode: Mode,
        pins: &BTreeMap<String, String>,
        cursor_states: BTreeMap<usize, Value>,
        allow_incremental: bool,
        lease_supervisor: Option<&mut dyn LeaseSupervisor>,
        cancellation: Option<&dyn CancellationPort>,
    ) -> Result<ExecutionOutcome> {
        self.execute_with_cursor_state_on_streams(
            http,
            secrets,
            clock,
            sink,
            limits,
            mode,
            pins,
            cursor_states,
            allow_incremental,
            lease_supervisor,
            cancellation,
            None,
        )
    }

    /// Sample a single stream, capping delivered records at
    /// `max_records` without failing when an API page returns more records and stopping
    /// pagination as soon as the limit is satisfied.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_source_sample(
        &self,
        stream_index: usize,
        max_records: usize,
        http: &mut dyn HttpPort,
        secrets: &mut dyn SecretPort,
        clock: &mut dyn Clock,
        sink: &mut dyn RecordSink,
        limits: &Limits,
        pins: &BTreeMap<String, String>,
    ) -> Result<SourceSampleOutcome> {
        if max_records == 0 || max_records > 1_000_000 {
            return Err(ExecutionError::Budget);
        }
        let mut effective_limits = limits.clone();
        effective_limits.records = Limits::default().records.max(max_records).min(1_000_000);
        let compute_cursor = self
            .streams
            .get(stream_index)
            .is_some_and(|stream| stream.cursor.is_some());
        let started = clock.elapsed();
        let (outcome, truncated) = self.execute_with_cursor_state_inner(
            http,
            secrets,
            clock,
            sink,
            &effective_limits,
            Mode::Read,
            pins,
            BTreeMap::new(),
            true,
            None,
            None,
            Some(&[stream_index]),
            Some(SampleRunOptions {
                max_records,
                compute_cursor,
            }),
            None,
        )?;
        Ok(SourceSampleOutcome {
            outcome,
            truncated,
            elapsed: clock.elapsed().saturating_sub(started),
        })
    }

    /// Count rows per UTC day from the source for `repair plan --count source`, without taking a
    /// lease or writing anything. When `resolution.dedup` is `skip_existing` or `when_changed`,
    /// reads committed folders from `store` through `decode` to report `would_write` and
    /// `would_skip`. A limit hit mid-range returns a partial count with `counted_through`.
    #[allow(clippy::too_many_arguments)]
    pub fn count_repair_from_source(
        &self,
        pipeline_id: &str,
        store: Option<&mut dyn crate::commit::CommitControlPort>,
        decode: &mut super::CommittedRowsVisitor<'_>,
        http: &mut dyn HttpPort,
        secrets: &mut dyn SecretPort,
        clock: &mut dyn Clock,
        limits: &Limits,
        cancellation: &dyn CancellationPort,
    ) -> Result<super::RepairSourceCount> {
        let Some(repair) = &self.repair else {
            return Err(ExecutionError::Configuration);
        };
        struct CountSink<'a>(&'a mut super::CommittedRowsVisitor<'a>);
        impl RecordSink for CountSink<'_> {
            fn page(&mut self, _: usize, _: &[Value]) -> Result<()> {
                Ok(())
            }
            fn visit_committed_rows(
                &mut self,
                object: &super::CommittedObject<'_>,
                on_rows: &mut dyn FnMut(&[Value]) -> Result<()>,
            ) -> Result<()> {
                (self.0)(object, on_rows)
            }
        }
        let mut sink = CountSink(decode);
        let mut count_state = repair_dedup::RepairSourceCountState {
            pipeline_id: pipeline_id.to_owned(),
            store,
            days: BTreeMap::new(),
            partial: false,
            counted_through: None,
        };
        let stream_index = repair.stream_index;
        let _ = self.execute_with_cursor_state_inner(
            http,
            secrets,
            clock,
            &mut sink,
            limits,
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            Some(cancellation),
            Some(&[stream_index]),
            None,
            Some(&mut count_state),
        )?;
        Ok(super::RepairSourceCount {
            days: count_state.days,
            partial: count_state.partial,
            counted_through: count_state.counted_through,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_with_cursor_state_on_streams(
        &self,
        http: &mut dyn HttpPort,
        secrets: &mut dyn SecretPort,
        clock: &mut dyn Clock,
        sink: &mut dyn RecordSink,
        limits: &Limits,
        mode: Mode,
        pins: &BTreeMap<String, String>,
        cursor_states: BTreeMap<usize, Value>,
        allow_incremental: bool,
        lease_supervisor: Option<&mut dyn LeaseSupervisor>,
        cancellation: Option<&dyn CancellationPort>,
        requested_streams: Option<&[usize]>,
    ) -> Result<ExecutionOutcome> {
        self.execute_with_cursor_state_inner(
            http,
            secrets,
            clock,
            sink,
            limits,
            mode,
            pins,
            cursor_states,
            allow_incremental,
            lease_supervisor,
            cancellation,
            requested_streams,
            None,
            None,
        )
        .map(|(outcome, _)| outcome)
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_with_cursor_state_inner<'lease>(
        &self,
        http: &mut dyn HttpPort,
        secrets: &mut dyn SecretPort,
        clock: &mut dyn Clock,
        sink: &mut dyn RecordSink,
        limits: &Limits,
        mode: Mode,
        pins: &BTreeMap<String, String>,
        cursor_states: BTreeMap<usize, Value>,
        allow_incremental: bool,
        mut lease_supervisor: Option<&'lease mut dyn LeaseSupervisor>,
        cancellation: Option<&dyn CancellationPort>,
        requested_streams: Option<&[usize]>,
        sample: Option<SampleRunOptions>,
        mut repair_source_count: Option<&mut repair_dedup::RepairSourceCountState<'lease>>,
    ) -> Result<(ExecutionOutcome, bool)> {
        self.schema_validation.begin();
        with_step(SourceType::API.as_str(), "limits", |_| {
            if self.requires_dynamic_resolution {
                return Err(ExecutionError::Unsupported);
            }
            limits.validate(mode)?;
            if cancellation.is_some_and(|cancel| cancel.is_cancelled()) {
                return Err(ExecutionError::Cancelled);
            }
            // Every request of the run, and of each worker forked from it, passes the pipeline's
            // `insecure_http_hosts` first, whatever transport the caller supplied.
            let mut guarded =
                super::insecure_guard::GuardedHttp::new(http, self.insecure_http_hosts.clone());
            let http: &mut dyn HttpPort = &mut guarded;
            set_step("memory");
            let (run_memory, _destination_reservation) = match sink.admitted_run_memory() {
                Some(memory) => (memory, None),
                None => self.admit_destination_memory(sink, cancellation)?,
            };
            // A runtime that cannot write secret versions cannot serve a rotating authenticator;
            // refuse before the first read or request, not at the first refresh.
            if !self.rotating_keys.is_empty() && secrets.writer().is_none() {
                return Err(ExecutionError::RefreshTokenUpdater);
            }
            if matches!(mode, Mode::Extract | Mode::Read) {
                if allow_incremental {
                    if self.selected.len() != self.selected_modes.len() {
                        return Err(ExecutionError::Configuration);
                    }
                } else {
                    self.validate_single_full_refresh_commit()?;
                }
            }
            let start = clock.elapsed();
            let now = clock.now();
            set_step("preflight");
            self.preflight(now)?;
            set_step("cursor_state");
            let cursor_states = if matches!(mode, Mode::Extract | Mode::Read) {
                cursor_states
            } else {
                BTreeMap::new()
            };
            self.validate_cursor_states(&cursor_states, now)?;
            // A delegating stream that chooses its full-refresh branch (state past
            // the retention period, unparseable, or a full-refresh pipeline) rereads
            // from its configured start, not from the state it just ruled out.
            let mut cursor_states = cursor_states;
            for index in self.delegated_incremental.keys() {
                if !self.use_incremental_delegate(*index, &cursor_states, now) {
                    cursor_states.remove(index);
                }
            }
            if requested_streams.is_some_and(|streams| {
                streams.is_empty()
                    || streams
                        .iter()
                        .any(|index| self.streams.get(*index).is_none())
                    || streams.iter().copied().collect::<BTreeSet<_>>().len() != streams.len()
            }) {
                return Err(ExecutionError::Configuration);
            }
            let all_stream_indices;
            let indices = if let Some(streams) = requested_streams {
                streams
            } else if matches!(mode, Mode::Check) {
                &self.checks
            } else if matches!(mode, Mode::Discover) {
                all_stream_indices = self
                    .streams
                    .indexed()
                    .map(|(index, _)| index)
                    .collect::<Vec<_>>();
                &all_stream_indices
            } else {
                &self.selected
            };
            if matches!(mode, Mode::Check)
                && requested_streams.is_none()
                && !self.check_availability
            {
                return Ok((ExecutionOutcome::default(), false));
            }
            self.check_transport_support(http, indices)?;
            // Streams that cannot run as independent workers (a parent read first, a dynamic schema
            // or property resolver), or ports that cannot be forked, read one stream at a time.
            let worker_ports = if !matches!(mode, Mode::Discover)
                && self.concurrency_level > 1
                && indices.len() > 1
                // One token chain writes one version history: a rotating plan reads in order.
                && self.rotating_keys.is_empty()
                // A continuing stream saves its pages through the run's one lease, in order.
                && self.continuation.is_none()
                && self.parallel_streams_supported(indices, &cursor_states, now)
            {
                indices
                    .iter()
                    .map(|_| {
                        Some(WorkerPorts {
                            http: http.fork_for_worker()?,
                            clock: clock.fork_for_worker()?,
                            cancellation: match cancellation {
                                Some(port) => Some(port.fork_for_worker()?),
                                None => None,
                            },
                        })
                    })
                    .collect::<Option<Vec<_>>>()
                    .unwrap_or_default()
            } else {
                Vec::new()
            };
            for worker in &worker_ports {
                self.check_transport_support(&*worker.http, indices)?;
            }
            // Window handles are the actual reusable handles for every batch. Construct and
            // validate them before credentials are resolved, just like stream workers.
            let window_indices = if worker_ports.is_empty()
                && self.concurrency_level > 1
                && self.rotating_keys.is_empty()
                && matches!(mode, Mode::Extract | Mode::Read)
            {
                indices
                    .iter()
                    .copied()
                    .filter(|&index| {
                        let stream = self.execution_stream(index, &cursor_states, now);
                        parallel_windows::eligible_stream(stream)
                            && !(self.date_partitioning_of(index).is_some()
                                && matches!(mode, Mode::Extract)
                                && (!stream.transformations.is_empty()
                                    || !matches!(
                                        stream.schema_normalization,
                                        super::plan::SchemaNormalization::None
                                    )))
                    })
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            // Streams that read their partitions at once (`partitions.concurrency`) borrow the same
            // handles: a pool of the most any of them asks for.
            let partition_pool_indices = if worker_ports.is_empty()
                && sample.is_none()
                && matches!(mode, Mode::Extract | Mode::Read)
            {
                indices
                    .iter()
                    .copied()
                    .filter(|&index| {
                        self.partition_pool(
                            index,
                            self.execution_stream(index, &cursor_states, now),
                        ) > 1
                    })
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            let handles = partition_pool_indices
                .iter()
                .map(|&index| {
                    self.partition_pool(index, self.execution_stream(index, &cursor_states, now))
                })
                .chain((!window_indices.is_empty()).then_some(self.concurrency_level))
                .max()
                .unwrap_or(0);
            let window_workers = if handles > 1 {
                (0..handles)
                    .map(|_| {
                        Some(WorkerPorts {
                            http: http.fork_for_worker()?,
                            clock: clock.fork_for_worker()?,
                            cancellation: match cancellation {
                                Some(port) => Some(port.fork_for_worker()?),
                                None => None,
                            },
                        })
                    })
                    .collect::<Option<Vec<_>>>()
                    .unwrap_or_default()
            } else {
                Vec::new()
            };
            let handle_indices = window_indices
                .iter()
                .chain(&partition_pool_indices)
                .copied()
                .collect::<Vec<_>>();
            for worker in &window_workers {
                self.check_transport_support(&*worker.http, &handle_indices)?;
            }
            let window_workers = window_workers
                .into_iter()
                .map(|worker| Arc::new(Mutex::new(worker)))
                .collect();
            set_step("secrets");
            let mut config = self.config.clone();
            let mut pinned = BTreeMap::new();
            let mut accessed: BTreeMap<String, SecretValue> = BTreeMap::new();
            // Validate all supplied pins before the first credential access.
            for (key, pin) in pins {
                let reference = self.secrets.resource(key).ok_or(ExecutionError::Secret)?;
                // A rotated key's pin is a later version of its secret than the one referenced.
                if self.rotating_keys.contains(key) {
                    validate_pin(&super::auth::latest_version(reference), pin)?;
                } else {
                    validate_pin(reference, pin)?;
                }
            }
            for (key, resource) in self.secrets.as_map() {
                if cancellation.is_some_and(CancellationPort::is_cancelled) {
                    return Err(ExecutionError::Cancelled);
                }
                if let Some(supervisor) = lease_supervisor.as_deref_mut() {
                    supervisor.before_effect(clock.now())?;
                }
                let reference: &str = pins.get(key).map_or(&**resource, String::as_str);
                let remaining = limits
                    .elapsed
                    .checked_sub(clock.elapsed().saturating_sub(start))
                    .filter(|d| !d.is_zero())
                    .ok_or(ExecutionError::Deadline)?;
                if !accessed.contains_key(reference) {
                    let remaining = if let Some(supervisor) = lease_supervisor.as_deref() {
                        supervisor.bound_timeout(clock.now(), remaining)?
                    } else {
                        remaining
                    };
                    let value = secrets
                        .access(reference, remaining)
                        .map_err(|_| ExecutionError::Secret)?;
                    accessed.insert(reference.to_owned(), value);
                }
                let value = &accessed[reference];
                // The syntax check binds the secret and the version: a numbered reference must come
                // back as that version, and only the project segment may differ (ID or number).
                validate_pin(reference, &value.version)?;
                pinned.insert(key.clone(), value.version.clone());
                if !crate::secret_paths::insert(&mut config, key, value.value.clone().into()) {
                    return Err(ExecutionError::Collision);
                }
            }
            if matches!(mode, Mode::Check) && requested_streams.is_none() {
                for (key, value) in &self.check_config_overrides {
                    config.insert(key.clone(), value.clone());
                }
            }
            set_step("config_validate");
            if self
                .config_validator
                .as_ref()
                .is_some_and(|validator| !validator.is_valid(&Value::Object(config.clone())))
            {
                return Err(ExecutionError::Configuration);
            }
            if let Some(supervisor) = lease_supervisor.as_deref_mut() {
                supervisor.record_secret_versions(&pinned, clock.now())?;
            }
            set_step("client_cert");
            // The certificate is one resolved secret, pinned above. Workers forked from this
            // transport share its client configuration, so one install covers every request. A
            // transport that cannot present it fails the run here, before the first request.
            if let Some(key) = &self.client_certificate {
                let bundle = crate::secret_paths::lookup(&config, key)
                    .and_then(Value::as_str)
                    .ok_or(ExecutionError::Secret)?;
                http.install_client_identity(bundle.as_bytes())?;
            }
            let mut report = ExecutionReport::default();
            for index in indices.iter().copied() {
                if self.delegated_incremental.contains_key(&index) {
                    let branch = if self.use_incremental_delegate(index, &cursor_states, now) {
                        "incremental"
                    } else {
                        "full_refresh"
                    };
                    report.state_delegations.insert(index, branch.into());
                }
            }
            set_step("budget_init");
            let usage = Arc::new(super::concurrency::RunUsage::with_memory(run_memory));
            let budget = Arc::new(Mutex::new(self.budget_state(start, now)?));
            let retry_delay = Arc::new(Mutex::new(Duration::ZERO));
            let cursor_states_for_kinds = cursor_states.clone();
            set_step("stream");
            let (
                report,
                cursor_candidates,
                resolved_partition_keys,
                discovered_schemas,
                async_cleanup_requests,
                async_cleanup_budget_state,
                async_cleanup_retry_delay,
                (continuation, carried_objects),
                cursor_boundary,
                sample_truncated,
            ) = if worker_ports.is_empty() {
                let repair_dedup = self.repair_dedup_state(sink.repair_commits_in_destination());
                let mut runner = Runner {
                    plan: self,
                    http,
                    clock,
                    sink,
                    limits,
                    mode,
                    start,
                    now,
                    config,
                    report,
                    usage: Arc::clone(&usage),
                    retry_delay: Arc::clone(&retry_delay),
                    cursor_states,
                    cursor_candidates: BTreeMap::new(),
                    discovered_schemas: BTreeMap::new(),
                    mapped_record_ordinals: BTreeMap::new(),
                    record_contexts: Default::default(),
                    resolved_partition_keys: BTreeMap::new(),
                    tokens: TokenCache::default(),
                    budget: Arc::clone(&budget),
                    async_cleanup_requests: Vec::new(),
                    lease_supervisor,
                    cancellation,
                    secrets: Some(&mut *secrets),
                    pinned: &mut pinned,
                    cursor_boundary: None,
                    defer_mapping: false,
                    parallel_worker: false,
                    window_workers,
                    parent_records: BTreeMap::new(),
                    parent_consumers: self.parent_consumers(indices),
                    incremental_parents: BTreeMap::new(),
                    continuations: Default::default(),
                    sample_max_records: sample.map(|s| s.max_records),
                    sample_records_taken: 0,
                    sample_truncated: false,
                    sample_compute_cursor: sample.is_some_and(|s| s.compute_cursor),
                    repair_dedup,
                    repair_source_count: repair_source_count.as_mut().map(|state| {
                        repair_dedup::RepairSourceCountState {
                            pipeline_id: state.pipeline_id.clone(),
                            store: state.store.take(),
                            days: BTreeMap::new(),
                            partial: false,
                            counted_through: None,
                        }
                    }),
                };
                let mut boundary = BTreeMap::new();
                for &index in indices {
                    runner.restore_boundary(index);
                    runner.run_selected(index)?;
                    boundary.insert(
                        index,
                        runner.checkpoint_boundary_at(index, runner.cursor_candidates.get(&index)),
                    );
                    if matches!(mode, Mode::Check) {
                        runner.report.checked_streams += 1;
                    }
                    if runner.report.incomplete_sampling && !matches!(mode, Mode::Check) {
                        break;
                    }
                }
                if let (Some(dest), Some(src)) = (
                    repair_source_count.as_mut(),
                    runner.repair_source_count.take(),
                ) {
                    dest.store = src.store;
                    dest.days = src.days;
                    dest.partial = src.partial;
                    dest.counted_through = src.counted_through;
                }
                let retry_delay = *retry_delay
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let cleanup_budget = (!runner.async_cleanup_requests.is_empty()).then(|| {
                    budget
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .clone()
                });
                let continued = runner.continuation_outcome();
                (
                    runner.report,
                    runner.cursor_candidates,
                    runner.resolved_partition_keys,
                    runner.discovered_schemas,
                    runner.async_cleanup_requests,
                    cleanup_budget,
                    retry_delay,
                    continued,
                    boundary,
                    runner.sample_truncated,
                )
            } else {
                let output = self.run_parallel_streams(
                    indices,
                    worker_ports,
                    &cursor_states,
                    &config,
                    &mut report,
                    sink,
                    limits,
                    mode,
                    start,
                    now,
                    Arc::clone(&usage),
                    Arc::clone(&budget),
                    Arc::clone(&retry_delay),
                    lease_supervisor,
                    clock,
                    cancellation,
                )?;
                let cleanup_budget = (!output.async_cleanup_requests.is_empty()).then(|| {
                    budget
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .clone()
                });
                (
                    output.report,
                    output.cursor_candidates,
                    output.resolved_partition_keys,
                    output.discovered_schemas,
                    output.async_cleanup_requests,
                    cleanup_budget,
                    output.retry_delay,
                    Default::default(),
                    output.boundary,
                    false,
                )
            };
            set_step("cursor_candidates");
            let next_cursor_states = cursor_candidates;
            let cursor_state_kinds = next_cursor_states
                .keys()
                .map(|index| {
                    let stream = self.execution_stream(*index, &cursor_states_for_kinds, now);
                    let cursor = stream
                        .cursor
                        .as_ref()
                        .ok_or(ExecutionError::Configuration)?;
                    let kind = match cursor.kind {
                        CursorKind::Datetime => crate::commit::CursorStateKind::Datetime,
                        CursorKind::Incrementing => crate::commit::CursorStateKind::Incrementing,
                        CursorKind::SyncToken => crate::commit::CursorStateKind::SyncToken,
                    };
                    Ok((*index, kind))
                })
                .collect::<Result<BTreeMap<_, _>>>()?;
            let next_cursor_state = self
                .selected
                .first()
                .and_then(|index| next_cursor_states.get(index).cloned());
            let mut report = report;
            super::conditional_get::note_not_modified(&report.not_modified);
            report.memory = usage.memory().metrics();
            // The last commit unit of each stream ends here: `schema_drift.undeclared` judges it
            // before anything is published.
            for (index, fields) in std::mem::take(&mut report.undeclared_fields) {
                self.settle_undeclared_unit(index, &fields)?;
            }
            for (&index, &count) in &report.coerced_values {
                self.note_coerced_values(index, count);
            }
            sink.source_schema_observations(&report.source_schema_observations);
            for (index, windows_left) in &report.soft_stops {
                sink.soft_stopped(*index, *windows_left);
            }
            let validations = report.schema_validations();
            sink.schema_validations(&validations);
            self.schema_validation().publish(validations);
            for (index, evictions) in &report.partition_evictions_by_stream {
                sink.partition_states_evicted(*index, evictions.total());
                sink.partition_state_evictions(*index, *evictions);
            }
            for (index, beyond) in &report.cursor_beyond_by_stream {
                sink.cursor_beyond_ceiling(*index, *beyond);
            }
            for (index, classes) in &report.ignored_responses_by_stream {
                for (class, count) in classes {
                    sink.response_ignored(*index, class, true, *count);
                }
            }
            Ok((
                ExecutionOutcome {
                    report,
                    secret_pins: pinned,
                    next_cursor_state,
                    next_cursor_states,
                    cursor_state_kinds,
                    cursor_boundary,
                    resolved_partition_keys,
                    discovered_schemas,
                    discovered_streams: Vec::new(),
                    async_cleanup_requests,
                    async_cleanup_budget_state,
                    async_cleanup_retry_delay,
                    continuation,
                    carried_objects,
                },
                sample_truncated,
            ))
        })
    }
}

/// Deliver a page to the destination. Parallel queue writes are traced when drained.
fn write_sink_page<S: RecordSink + ?Sized>(
    sink: &mut S,
    #[cfg_attr(not(feature = "otel"), allow(unused_variables))] stream: &Stream,
    index: usize,
    records: Vec<Value>,
) -> Result<()> {
    #[cfg(feature = "otel")]
    let result = crate::telemetry::sink_write(&stream.metric_stream, records.len(), || {
        sink.owned_page(index, records)
    });
    #[cfg(not(feature = "otel"))]
    let result = sink.owned_page(index, records);
    result.map_err(ExecutionError::from_sink_page)
}
