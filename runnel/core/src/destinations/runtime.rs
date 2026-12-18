//! The destination runtime port. The CLI selects a destination by registry
//! lookup ([`runtime`]) and never by its type string: a runtime owns the run
//! path, the local control rules, the prepared state and the output text of its
//! destination. It sits beside [`super::DestinationContract`], which answers the
//! offline configuration questions.
use std::any::Any;
use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::ValidatedConfiguration;
use crate::commit::{RunFailure, RunManifest};
use crate::execution::{
    CancellationPort, Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse,
    HttpStreamResponse, HttpTransportOptions, Limits, SecretBackend, SecretValue, SecretWritePort,
};

/// The outcome of a run: the manifest and whether the run was reused, or why it failed.
pub type RunResult = Result<(RunManifest, bool), RunFailure>;

/// Whether a destination needs a local control database selected by the caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalControl {
    /// The destination keeps no local control state.
    Unsupported,
    /// The caller must select a local control database.
    Required,
    /// A local database may be selected; without it the runtime uses `control_bucket`.
    Optional,
}

/// Everything a destination needs to open its control store.
pub struct ControlRequest<'a> {
    /// The loaded Pipeline: the destination document, its type and the pipeline id.
    pub loaded: &'a ValidatedConfiguration,
    /// Resolves the secrets the destination document names. A destination that needs none never
    /// calls it.
    pub secrets: &'a mut dyn SecretBackend,
    /// The value of `RUNNEL_CONTROL_BUCKET`, which a type that keeps its control records in a bucket
    /// apart from its data reads exactly as its run does.
    pub configured_bucket: Option<String>,
    pub access: super::ControlAccess,
}

/// Everything one run needs from its caller.
pub struct RunInvocation<'a> {
    pub loaded: &'a ValidatedConfiguration,
    pub run_id: &'a str,
    pub attempt_id: &'a str,
    pub owner: &'a str,
    pub limits: &'a Limits,
    pub deadline_seconds: u64,
    /// The memory and CPUs of the instance the process runs in, when a limit is known. A runtime
    /// that derives its own resource settings from the instance reads it here.
    pub instance: Option<crate::execution::InstanceLimits>,
    /// Empty when the control state is managed by the adapter.
    pub control_bucket: &'a str,
    pub control_database: Option<&'a Path>,
    pub http: &'a mut dyn HttpPort,
    pub secrets: &'a mut dyn SecretBackend,
    pub clock: &'a mut dyn Clock,
    pub cancellation: &'a dyn CancellationPort,
}

/// Everything `prepare` needs from its caller.
pub struct PrepareInvocation<'a> {
    pub loaded: &'a ValidatedConfiguration,
    pub control_database: Option<&'a Path>,
    /// Empty when no control bucket applies. Same meaning as `RunInvocation::control_bucket`.
    pub control_bucket: &'a str,
    pub secrets: &'a mut dyn SecretBackend,
}

/// The code of a destination that does not take part in a repair.
pub const REPAIR_DESTINATION_UNSUPPORTED: &str = "RNL-REPAIR-DESTINATION-UNSUPPORTED";

/// The cursor column of a table destination as a repair's window bounds meet it: the name of its
/// type, and the smallest step of time the column holds, in microseconds (a timestamp of
/// microseconds holds 1, a date holds a whole day).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepairCursorColumn {
    /// The type as the destination spells it, for a refusal's message.
    pub sql_type: String,
    /// A bound the column holds is a whole multiple of this many microseconds since the epoch.
    pub unit_micros: i64,
}

impl RepairCursorColumn {
    /// A column of `sql_type` that holds instants a whole `unit_micros` apart.
    pub fn new(sql_type: impl Into<String>, unit_micros: i64) -> Self {
        Self {
            sql_type: sql_type.into(),
            unit_micros,
        }
    }
}

/// Everything a table destination needs to count a stream's rows per day for `repair plan`.
pub struct RepairCountRequest<'a> {
    pub loaded: &'a ValidatedConfiguration,
    pub secrets: &'a mut dyn SecretBackend,
    /// The stream key as the commit pointer stores it.
    pub stream: &'a str,
    /// The stream's cursor field: the column whose UTC day the counts group by.
    pub cursor_field: &'a str,
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    /// The repair compares keys (`skip_existing` or `when_changed`) and never replaces a period, so
    /// the plan needs the table's total whatever the cursor column's type: a column that cannot be
    /// grouped by day then gives the total and no days ([`RepairTableCounts::daily_unavailable`]).
    pub key_only: bool,
}

/// Rows of a stream's table by the UTC day of its cursor column.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RepairTableCounts {
    /// Rows per day inside the requested range.
    pub days: std::collections::BTreeMap<chrono::NaiveDate, u64>,
    /// Rows of the whole table, whatever their day.
    pub total_rows: u64,
    /// The cursor column cannot be grouped by day, so `days` is empty and says nothing: only the
    /// total is known. Set for a key-only repair on a table whose cursor column is not a date or
    /// a timestamp.
    pub daily_unavailable: bool,
}

/// How a destination takes part in the migration of its data to a newer output contract version
/// (`runnel-ops migrate`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContractMigration {
    /// Data objects: the committed parts are rewritten under a new commit.
    Objects,
    /// Tables: the destination renames the columns itself, [`DestinationRuntime::rename_contract_columns`].
    Tables,
    /// The destination holds no column of the contract that a version renames (a message topic, a
    /// sheet): only the version is recorded.
    VersionOnly,
    /// Rows or files that Runnel cannot move to the new version in place.
    Unsupported,
}

/// What a table destination needs to rename the columns of one migration step.
pub struct ContractRenameRequest<'a> {
    pub loaded: &'a ValidatedConfiguration,
    pub secrets: &'a mut dyn SecretBackend,
    /// The local control database the caller selected, when the destination uses one.
    pub control_database: Option<&'a Path>,
    /// The tables the commit pointer holds, by stream key: the tables that are changed. A
    /// destination that names its tables itself uses the keys only.
    pub tables: &'a [(String, crate::commit::ExternalTableRef)],
    /// The columns of the step, `(old name, new name)`.
    pub renames: &'a [(&'static str, &'static str)],
    /// Nothing is changed: the result says what would be.
    pub dry_run: bool,
}

/// What one stream's table held, and what was (or with a dry run, would be) renamed in it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableRename {
    pub stream: String,
    /// The table as the destination names it, for the report.
    pub table: String,
    /// The columns renamed, `(old name, new name)`; empty when the table is already current.
    pub renamed: Vec<(String, String)>,
    /// The table does not exist (no run created it), so there is nothing to rename.
    pub missing: bool,
}

/// Adapter-owned state kept between `prepare` and `run`.
pub type Prepared = Box<dyn Any + Send>;

/// What a destination prints, and adds to `--json`, for a succeeded run.
pub struct RunOutputs {
    /// Human lines for a succeeded run, in print order.
    pub lines: Vec<String>,
    /// Extra keys of the `--json` result.
    pub json: Vec<(&'static str, Value)>,
}

/// Builds a secret backend on demand. A destination that needs none never calls it.
pub type SecretSource<'a> = &'a dyn Fn() -> Result<Box<dyn SecretBackend>, &'static str>;

/// The run-time behavior of one registered destination. Every method except `run`
/// and `describe_outputs` has a default that suits a destination without that feature.
pub trait DestinationRuntime: Send + Sync {
    fn local_control(&self) -> LocalControl {
        LocalControl::Unsupported
    }

    fn validate_control_database(&self, _path: &Path) -> Result<(), &'static str> {
        Ok(())
    }

    fn prepare(
        &self,
        _invocation: PrepareInvocation<'_>,
    ) -> Result<Option<Prepared>, &'static str> {
        Ok(None)
    }

    /// Whether a source that resolves streams over HTTP may run with this destination's credentials.
    fn allows_dynamic_resolution(&self) -> bool {
        true
    }

    /// Called after the full load; may compare the loaded document with what `prepare` captured.
    fn verify_loaded(
        &self,
        _loaded: &ValidatedConfiguration,
        _prepared: Option<&Prepared>,
    ) -> Result<(), &'static str> {
        Ok(())
    }

    fn run(&self, invocation: RunInvocation<'_>, prepared: Option<&Prepared>) -> RunResult;

    /// `Ok(Some(bucket))` when the destination keeps run state in a configured bucket.
    fn control_bucket(&self, _configured: Option<String>) -> Result<Option<String>, &'static str> {
        Ok(None)
    }

    /// Whether `status` can read this destination's run state from the bucket `control_bucket` names. A
    /// destination whose bucket holds its own control store, not the one `status` reads, answers false.
    fn status_reads_bucket(&self) -> bool {
        true
    }

    /// Whether this destination has an object store that [`open_store`](Self::open_store) opens,
    /// for a tool that reads and writes beside a run. Offline: it opens nothing.
    fn opens_store(&self) -> bool {
        false
    }

    /// Opens the store of this destination for a tool that reads and writes beside a run: its
    /// control records under the destination prefix's hidden root, or its data objects by their
    /// full names. `Ok(None)` when [`StoreAccess::ExistingOnly`] finds nothing yet.
    ///
    /// # Errors
    /// [`StoreRefusal::Unsupported`] when the destination has no such store (the default).
    fn open_store(
        &self,
        _request: super::StoreRequest<'_>,
    ) -> Result<Option<super::DestinationStore>, super::StoreRefusal> {
        Err(super::StoreRefusal::Unsupported)
    }

    /// Notes the destination prefix of a pipeline, so the URIs this destination reports for its
    /// runs name it. A tool that runs beside a run calls it before it reports a run's URIs. The
    /// default notes nothing.
    fn remember_prefix(&self, _pipeline_id: &str, _prefix: &str) {}

    /// How this destination takes part in `runnel-ops migrate`. The default follows
    /// [`opens_store`](Self::opens_store): a destination with an object store is migrated as
    /// objects, any other is refused.
    fn contract_migration(&self) -> ContractMigration {
        if self.opens_store() {
            ContractMigration::Objects
        } else {
            ContractMigration::Unsupported
        }
    }

    /// Renames the columns of one migration step in the tables of `request.streams`, in a
    /// transaction where the destination has one. Idempotent: a table that already has the new
    /// column names is left as it is and reported with nothing renamed. A destination that returns
    /// [`ContractMigration::Tables`] implements it; the code returned is the reason of a failure.
    fn rename_contract_columns(
        &self,
        _request: ContractRenameRequest<'_>,
    ) -> Result<Vec<TableRename>, &'static str> {
        Err(crate::commit::MIGRATION_UNSUPPORTED)
    }

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs;

    /// Whether this destination takes part in a repair of the pipeline's one stream: `Ok` when its
    /// `run` can carry a plan that has a repair (see `ExecutionPlan::set_repair`) and
    /// the destination contract's `open_control` opens the commit pointer a repair reads. A
    /// destination that does not implement the repair port keeps this default, and `repair plan`
    /// and `repair run` refuse it before anything is read with `RNL-REPAIR-DESTINATION-UNSUPPORTED`.
    ///
    /// A repair is a run: `run` receives the plan with its repair set and commits each window
    /// through the destination's own commit (the object destinations through the commit pointer; a
    /// database destination in one transaction per window of its control tables).
    fn repair_support(&self, _loaded: &ValidatedConfiguration) -> Result<(), &'static str> {
        Err(REPAIR_DESTINATION_UNSUPPORTED)
    }

    /// Whether a repair of `dedup` can be written into this destination's table for a stream with this
    /// cursor field and primary key, checked before any request: the refusal code otherwise. Object
    /// destinations keep the default.
    fn repair_dedup_support(
        &self,
        _loaded: &ValidatedConfiguration,
        _dedup: crate::commit::RepairDedup,
        _cursor_field: &str,
        _primary_key: &[Vec<String>],
    ) -> Result<(), &'static str> {
        Ok(())
    }

    /// The type of the stream's cursor column in this destination's table, as a repair's window
    /// bounds meet it. `None` when the destination has no such column to compare against (an object
    /// destination, or a column that is not a date or a timestamp, which other checks refuse).
    fn repair_cursor_column(
        &self,
        _loaded: &ValidatedConfiguration,
        _cursor_field: &str,
    ) -> Option<RepairCursorColumn> {
        None
    }

    /// The rows of the stream's table per UTC day of its cursor column, for `repair plan --count
    /// metadata` and `--count data`. `Ok(None)` for a destination that counts through the commit
    /// pointer's view (the object destinations). A table that does not exist yet counts as empty.
    fn repair_table_counts(
        &self,
        _request: RepairCountRequest<'_>,
    ) -> Result<Option<RepairTableCounts>, &'static str> {
        Ok(None)
    }

    /// URI of a run's manifest object, for `--json` and `status`, when the destination keeps one.
    fn manifest_uri(
        &self,
        _destination_bucket: &str,
        _pipeline_id: &str,
        _run_id: &str,
    ) -> Option<String> {
        None
    }

    /// A local control database that the destination's own document names.
    fn control_database_path(&self, _loaded: &ValidatedConfiguration) -> Option<PathBuf> {
        None
    }

    /// Offline checks of the destination document that `destination check` and `write` share,
    /// such as a bucket name or the record schema, before any effect.
    fn validate_document(&self, _destination: &Value) -> Result<(), &'static str> {
        Ok(())
    }

    /// Bounded live check. `secrets` builds a backend only when the destination needs one.
    fn check(
        &self,
        _destination: &Value,
        _secrets: SecretSource<'_>,
        _timeout: Duration,
    ) -> Result<(), &'static str> {
        Err("RNL-DESTINATION-TYPE-UNAVAILABLE")
    }
}

type RuntimeEntry = (&'static str, Arc<dyn DestinationRuntime>);

/// Runtimes in registration order. Independent of the destination registry, so
/// registering a runtime changes no `DestinationRegistration`.
static RUNTIMES: RwLock<Vec<RuntimeEntry>> = RwLock::new(Vec::new());

/// Register the runtime of a destination type. Returns `false`, changing nothing,
/// when the type already has one.
pub fn register_runtime(
    destination_type: &'static str,
    runtime: Arc<dyn DestinationRuntime>,
) -> bool {
    let mut runtimes = RUNTIMES.write().unwrap_or_else(PoisonError::into_inner);
    if runtimes.iter().any(|(kind, _)| *kind == destination_type) {
        return false;
    }
    runtimes.push((destination_type, runtime));
    true
}

/// The runtime registered for a destination type.
pub fn runtime(destination_type: &str) -> Option<Arc<dyn DestinationRuntime>> {
    RUNTIMES
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .find(|(kind, _)| *kind == destination_type)
        .map(|(_, runtime)| Arc::clone(runtime))
}

/// Every registered runtime type, in registration order.
pub fn registered_runtime_types() -> Vec<&'static str> {
    RUNTIMES
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .map(|(kind, _)| *kind)
        .collect()
}

/// Forwards all five `HttpPort` methods, the defaulted ones included, so a wrapped
/// transport keeps its streaming and worker support.
pub struct DynHttp<'a>(pub &'a mut dyn HttpPort);

impl HttpPort for DynHttp<'_> {
    // Defaulted in the port: forwarded, so an override is not replaced by the default.
    fn supports_transport_options(&self, options: &HttpTransportOptions) -> bool {
        self.0.supports_transport_options(options)
    }

    fn send(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.0.send(request, max_bytes, timeout)
    }

    // Defaulted in the port: forwarded, so a lazy body stays lazy.
    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpStreamResponse, ExecutionError> {
        self.0.send_streaming(request, max_bytes, timeout)
    }

    // Defaulted in the port: forwarded, so the runner still reads bodies incrementally.
    fn streams_bodies(&self) -> bool {
        self.0.streams_bodies()
    }

    // Defaulted in the port: forwarded, so upgrade protocols such as WebSocket keep the socket.
    fn open_socket(
        &mut self,
        url: &str,
        timeout: Duration,
    ) -> Result<Box<dyn crate::execution::BidirectionalStream>, ExecutionError> {
        self.0.open_socket(url, timeout)
    }

    // Defaulted in the port: forwarded, so workers keep their own transport handles.
    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        self.0.fork_for_worker()
    }

    // Defaulted in the port: forwarded, so a transport that presents a client certificate keeps
    // it, and one that cannot keeps refusing.
    fn install_client_identity(&mut self, pem: &[u8]) -> Result<(), ExecutionError> {
        self.0.install_client_identity(pem)
    }

    // Defaulted in the port: forwarded, so a transport with gRPC keeps it.
    fn open_grpc_stream(
        &mut self,
        call: &crate::execution::GrpcCall,
    ) -> Result<Box<dyn crate::execution::GrpcMessages>, crate::execution::GrpcFailure> {
        self.0.open_grpc_stream(call)
    }
}

/// Forwards `access` and `writer`, so a wrapped backend keeps its write side.
pub struct DynSecrets<'a>(pub &'a mut dyn SecretBackend);

impl SecretBackend for DynSecrets<'_> {
    fn access(&mut self, resource: &str, timeout: Duration) -> Result<SecretValue, ExecutionError> {
        self.0.access(resource, timeout)
    }

    // Defaulted in the port: forwarded, so a read-only inner backend stays read-only.
    fn writer(&mut self) -> Option<&mut dyn SecretWritePort> {
        self.0.writer()
    }

    fn failure_class(&self, error: &ExecutionError) -> crate::execution::SecretClass {
        self.0.failure_class(error)
    }
}

/// Forwards `now`, `elapsed`, `sleep`, `jitter_unit` and `fork_for_worker`.
pub struct DynClock<'a>(pub &'a mut dyn Clock);

impl Clock for DynClock<'_> {
    fn now(&self) -> DateTime<Utc> {
        self.0.now()
    }

    fn elapsed(&self) -> Duration {
        self.0.elapsed()
    }

    fn sleep(&mut self, duration: Duration) {
        self.0.sleep(duration);
    }

    // Defaulted in the port: forwarded, so the inner clock's draws reach the retry waits.
    fn jitter_unit(&self) -> f64 {
        self.0.jitter_unit()
    }

    // Defaulted in the port: forwarded, so a forking inner clock keeps its shared origin.
    fn fork_for_worker(&self) -> Option<Box<dyn Clock + Send>> {
        self.0.fork_for_worker()
    }
}

/// Forwards `is_cancelled` and `fork_for_worker`.
pub struct DynCancellation<'a>(pub &'a dyn CancellationPort);

impl CancellationPort for DynCancellation<'_> {
    fn is_cancelled(&self) -> bool {
        self.0.is_cancelled()
    }

    // Defaulted in the port: forwarded, so a worker-safe inner signal stays worker-safe.
    fn fork_for_worker(&self) -> Option<Box<dyn CancellationPort + Send>> {
        self.0.fork_for_worker()
    }
}

#[cfg(test)]
#[path = "../../tests/unit/destinations/runtime/tests.rs"]
mod tests;
