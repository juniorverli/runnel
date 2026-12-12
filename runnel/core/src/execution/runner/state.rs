use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use chrono::{DateTime, Utc};
use serde_json::{Map, Value};

use super::super::auth::TokenCache;
use super::super::budget::BudgetState;
use super::super::{CancellationPort, ExecutionPlan, LeaseSupervisor, Limits, Mode, SecretPort};
use super::{AsyncCleanupRequest, ExecutionReport, WorkerPorts, continuation, parent_rows};

pub(in crate::execution) struct Runner<'a, 'lease, 'cancel, H: ?Sized, C: ?Sized, S: ?Sized> {
    pub(in crate::execution) plan: &'a ExecutionPlan,
    pub(in crate::execution) http: &'a mut H,
    pub(in crate::execution) clock: &'a mut C,
    pub(in crate::execution) sink: &'a mut S,
    pub(in crate::execution) limits: &'a Limits,
    pub(in crate::execution) mode: Mode,
    pub(in crate::execution) start: Duration,
    pub(in crate::execution) now: DateTime<Utc>,
    pub(in crate::execution) config: Map<String, Value>,
    pub(in crate::execution) report: ExecutionReport,
    pub(in crate::execution) usage: Arc<super::super::concurrency::RunUsage>,
    pub(in crate::execution) retry_delay: Arc<Mutex<Duration>>,
    pub(in crate::execution) cursor_states: BTreeMap<usize, Value>,
    pub(in crate::execution) cursor_candidates: BTreeMap<usize, Value>,
    pub(in crate::execution) discovered_schemas: BTreeMap<usize, Value>,
    /// Deterministic extraction positions are scoped to their source stream;
    /// worker completion order must not affect generated record metadata.
    pub(in crate::execution) mapped_record_ordinals: BTreeMap<usize, usize>,
    /// The record context the control store gave for each stream (by stream key), with the pointer
    /// generation it was read at. It holds while the lease supervisor reports that generation: a
    /// renewal or checkpoint commit moves it, and the context is read again.
    pub(in crate::execution) record_contexts:
        BTreeMap<String, (u64, Option<crate::mapping::RecordContext>)>,
    pub(in crate::execution) resolved_partition_keys: BTreeMap<usize, BTreeSet<String>>,
    pub(in crate::execution) async_cleanup_requests: Vec<AsyncCleanupRequest>,
    /// OAuth access tokens by declaration, held in memory for this run only.
    pub(in crate::execution) tokens: TokenCache,
    /// The `api_budget` windows, for this run only.
    pub(in crate::execution) budget: Arc<Mutex<BudgetState>>,
    pub(in crate::execution) lease_supervisor: Option<&'lease mut dyn LeaseSupervisor>,
    pub(in crate::execution) cancellation: Option<&'cancel dyn CancellationPort>,
    /// The secret port, for the one write a rotating OAuth authenticator makes. Workers have
    /// none: a plan that rotates never runs a worker pool.
    pub(in crate::execution) secrets: Option<&'a mut dyn SecretPort>,
    /// The version each secret key resolved to; a rotation replaces its key's entry.
    pub(in crate::execution) pinned: &'a mut BTreeMap<String, String>,
    /// A window worker hands its records to its buffer unmapped; the run maps them in order.
    pub(in crate::execution) cursor_boundary:
        Option<(usize, super::super::cursor_boundary::CursorBoundary)>,
    pub(in crate::execution) defer_mapping: bool,
    /// Worker pools do not recursively create another pool.
    pub(in crate::execution) parallel_worker: bool,
    /// Preflighted reusable handles for parallel datetime windows.
    pub(in crate::execution) window_workers: Vec<Arc<Mutex<WorkerPorts>>>,
    /// Parent streams already read in this run, by stream index: their children reuse them.
    pub(in crate::execution) parent_records: BTreeMap<usize, Arc<parent_rows::ParentRows>>,
    /// Reads of each parent still to come in this runner, so its rows are released after the last
    /// (a parent absent here is kept to the end of the run).
    pub(in crate::execution) parent_consumers: BTreeMap<usize, usize>,
    /// Parents read for an `incremental_dependency` child, by stream index: the cursor they
    /// are read from (the child's committed one for them) and the greatest one read.
    pub(in crate::execution) incremental_parents: BTreeMap<usize, (Option<Value>, Option<Value>)>,
    /// The generation each full-refresh stream that continues holds, by stream index.
    pub(in crate::execution) continuations: BTreeMap<usize, continuation::StreamContinuation>,
    /// Per-stream sample record cap when invoked by `execute_source_sample`.
    pub(in crate::execution) sample_max_records: Option<usize>,
    pub(in crate::execution) sample_records_taken: usize,
    pub(in crate::execution) sample_truncated: bool,
    pub(in crate::execution) sample_compute_cursor: bool,
    /// The deduplication read of the repair this run performs, when it asks for one.
    pub(in crate::execution) repair_dedup: Option<super::repair_dedup::RepairDedupState>,
    /// Read-only source counting for `repair plan --count source`.
    pub(in crate::execution) repair_source_count:
        Option<super::repair_dedup::RepairSourceCountState<'lease>>,
}
