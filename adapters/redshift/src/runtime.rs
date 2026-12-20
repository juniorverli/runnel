//! The Amazon Redshift `DestinationRuntime`: a run under the shared fenced commit protocol.
//!
//! The control records of the protocol (the commit pointer with the committed cursors, the run
//! receipts) live in a control table of the target schema. A run stages its rows in tables of its
//! own, and one `BatchExecuteStatement` publishes them together with the receipt and the pointer.
//! The service runs a batch as one transaction. The cursor a source proposed is stored by that
//! batch and by nothing else, so it advances exactly when the rows it covers were published.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use runnel_core::commit::{
    self, CommitControlPort, CommitError, CommitPointer, ExternalCommittedOutput, ExternalTableRef,
    LeasePolicy, ObjectRef, PriorRun, RunFailure, RunManifest, TerminalStatus,
};
use runnel_core::destinations::{
    ControlAccess, ControlHandle, ControlOpenError, ControlRequest, DestinationRuntime,
    DestinationStore, DynCancellation, DynClock, DynHttp, DynSecrets, Prepared, RepairCountRequest,
    RepairTableCounts, RunInvocation, RunOutputs, RunResult, StoreAccess, StoreRefusal,
    StoreRequest,
};
use runnel_core::digest::sha256_hex;
use runnel_core::execution::{
    CancellationPort, CommittedExecutionError, DestinationRunContext, ExecutionError,
};
use runnel_core::mapping::{OutputIdentity, RecordContext};
use runnel_core::output_contract::{ControlValues, RowInput, canonical_json};
use runnel_core::sources::failure::note_code;
use runnel_s3_client::DefaultCredentialsChain;
use runnel_s3_client::credentials::CredentialsProvider;
use serde_json::{Value, json};

use crate::columns::{Column, encode_row};
use crate::control::RedshiftDestinationConfig;
use crate::data_api::{RedshiftHttpPort, ReqwestRedshiftHttp};
use crate::publish::{PublishError, plan_tables};
use crate::receipt::Receipt;
use crate::sink::Sink;
use crate::store::{
    COMPONENT, Control, IO, Planned, STORAGE, Session, Settled, Shared, Transport, outcome_unknown,
    publication_statements,
};

/// What a session sends through and signs with.
pub struct Connector {
    pub http: Box<dyn RedshiftHttpPort + Send>,
    pub credentials: Arc<dyn CredentialsProvider>,
}

/// Builds the transport and the credentials of one session.
pub type ConnectorFactory = Arc<dyn Fn() -> Result<Connector, &'static str> + Send + Sync>;

fn default_connector() -> Result<Connector, &'static str> {
    let http = ReqwestRedshiftHttp::new(Duration::from_secs(60))
        .map_err(|_| "destination_control_unavailable")?;
    Ok(Connector {
        http: Box::new(http),
        credentials: Arc::new(DefaultCredentialsChain),
    })
}

/// The runtime of the `redshift` destination type.
pub struct RedshiftRuntime {
    connector: ConnectorFactory,
}

impl Default for RedshiftRuntime {
    fn default() -> Self {
        Self {
            connector: Arc::new(default_connector),
        }
    }
}

impl RedshiftRuntime {
    /// A runtime whose sessions send through `connector` instead of the HTTPS client and the AWS
    /// credential chain. The region still decides the URL of every request; only the carrier and
    /// the signing keys change. This is how a test stands in for the service.
    #[must_use]
    pub fn with_connector(connector: ConnectorFactory) -> Self {
        Self { connector }
    }
}

/// Note why the tables of a run were refused, as a registered diagnostic, and return the closed
/// outcome label.
fn refused(error: &PublishError) -> RunFailure {
    let (step, code) = match error {
        PublishError::TableNameInvalid => (
            "table_name_invalid",
            "RNL-REDSHIFT-DESTINATION-TABLE-NAME-INVALID",
        ),
        PublishError::TableNameConflict => (
            "table_name_conflict",
            "RNL-REDSHIFT-DESTINATION-TABLE-NAME-CONFLICT",
        ),
    };
    note_code(COMPONENT, step, code);
    RunFailure::Execution("destination_invalid")
}

/// Open a session on the cluster or workgroup the document names.
fn session(
    config: &RedshiftDestinationConfig,
    connector: &ConnectorFactory,
) -> Result<Shared, &'static str> {
    let cfg = config.api_config().ok_or("destination_invalid")?;
    let Connector { http, credentials } = connector()?;
    Ok(Arc::new(Mutex::new(Session::new(
        http as Transport,
        credentials,
        cfg,
        config.target_schema.clone(),
    ))))
}

/// Open the control table the run of `request.loaded` writes, for the operator commands. Creates
/// the table only for `CreateOrWrite`.
pub(crate) fn open_control(
    request: ControlRequest<'_>,
) -> Result<Option<ControlHandle>, ControlOpenError> {
    let config = RedshiftDestinationConfig::from_loaded(request.loaded)
        .ok_or(ControlOpenError::Invalid("destination_invalid"))?;
    let db = session(config, &(Arc::new(default_connector) as ConnectorFactory))
        .map_err(ControlOpenError::Invalid)?;
    let location = format!(
        "redshift://{}/{}/{}",
        config.region, config.database, config.target_schema
    );
    let store = match request.access {
        ControlAccess::ReadOnly | ControlAccess::ReadWrite => Control::open_existing(db),
        ControlAccess::CreateOrWrite => Control::open(db).map(Some),
    }
    .map_err(|_| ControlOpenError::Unavailable)?;
    Ok(store.map(|store| ControlHandle::new(store, location)))
}

/// Encode one record as the `VALUES` tuple of its row: the typed columns of `columns`, the
/// payload and the control values of the output contract. The control values come from
/// `context`, the durable context the run reserved on the control table; `record_index` is the
/// row's absolute position in the stream's extraction, as the sink computes it.
///
/// # Errors
/// Fails when the record has no canonical JSON form, when the contract values cannot be derived,
/// or when a value does not fit its declared column.
pub fn encode_redshift_row(
    columns: &[Column],
    record: &Value,
    context: &RecordContext,
    stream_index: usize,
    record_index: usize,
) -> Result<(String, ControlValues), ExecutionError> {
    let canonical = canonical_json(record).map_err(|_| ExecutionError::Response)?;
    let input = RowInput {
        stream_index,
        record_index,
        canonical: &canonical,
        extracted_at: context.extracted_at,
        context: Some(context),
        content_identity: false,
        changes: &[],
    };
    let ctrl = ControlValues::derive(&input).map_err(|_| ExecutionError::Response)?;
    let row = encode_row(columns, record, &ctrl).map_err(|_| {
        note_code(
            COMPONENT,
            "value_refused",
            "RNL-REDSHIFT-DESTINATION-VALUE-REFUSED",
        );
        ExecutionError::Response
    })?;
    Ok((row, ctrl))
}

impl DestinationRuntime for RedshiftRuntime {
    fn run(&self, invocation: RunInvocation<'_>, _: Option<&Prepared>) -> RunResult {
        run(invocation, &self.connector)
    }

    fn opens_store(&self) -> bool {
        true
    }

    /// The control table: a tool keeps its records in it, beside the records of the runs.
    fn open_store(
        &self,
        request: StoreRequest<'_>,
    ) -> Result<Option<DestinationStore>, StoreRefusal> {
        let invalid = StoreRefusal::Failed("destination_invalid");
        let document = runnel_core::destinations::destination_document(request.destination_bytes)
            .ok_or(invalid)?;
        let config = RedshiftDestinationConfig::parse(&document).map_err(|_| invalid)?;
        let db = session(&config, &self.connector).map_err(StoreRefusal::Failed)?;
        let store = match request.access {
            StoreAccess::Create => Control::open(db).map(Some),
            StoreAccess::ExistingOnly => Control::open_existing(db),
        }
        .map_err(|_| StoreRefusal::Failed("destination_control_unavailable"))?;
        Ok(store.map(DestinationStore::control_only))
    }

    /// A repair commits each window in one batch of the target schema, with the repair's progress
    /// in the commit pointer's control table.
    fn repair_support(
        &self,
        loaded: &runnel_core::ValidatedConfiguration,
    ) -> Result<(), &'static str> {
        RedshiftDestinationConfig::from_loaded(loaded)
            .ok_or("destination_invalid")?
            .repair_write_mode_supported()
    }

    fn repair_dedup_support(
        &self,
        loaded: &runnel_core::ValidatedConfiguration,
        dedup: commit::RepairDedup,
        cursor_field: &str,
        primary_key: &[Vec<String>],
    ) -> Result<(), &'static str> {
        RedshiftDestinationConfig::from_loaded(loaded)
            .ok_or("destination_invalid")?
            .repair_columns_supported(dedup, cursor_field, primary_key)
    }

    fn repair_cursor_column(
        &self,
        loaded: &runnel_core::ValidatedConfiguration,
        cursor_field: &str,
    ) -> Option<runnel_core::destinations::RepairCursorColumn> {
        RedshiftDestinationConfig::from_loaded(loaded)?.repair_cursor_column(cursor_field)
    }

    fn repair_table_counts(
        &self,
        request: RepairCountRequest<'_>,
    ) -> Result<Option<RepairTableCounts>, &'static str> {
        let config =
            RedshiftDestinationConfig::from_loaded(request.loaded).ok_or("destination_invalid")?;
        let columns = crate::columns::project_columns(&config.record_schema)
            .map_err(|_| "destination_invalid")?;
        // A repair that compares keys needs the total only: a cursor column that cannot be grouped
        // by day gives the total and no days.
        let kind = match crate::repair::cursor_kind(&columns, request.cursor_field) {
            Some(kind) => Some(kind),
            None if request.key_only => None,
            None => return Err("repair_cursor_column_unsupported"),
        };
        let db = session(config, &self.connector)?;
        let name = crate::publish::target_table(request.stream);
        let mut session = db.lock().map_err(|_| "storage_failed")?;
        let mut counts = RepairTableCounts::default();
        if session
            .inspect(&name, IO)
            .map_err(|_| "storage_failed")?
            .is_absent()
        {
            return Ok(Some(counts));
        }
        let target = session.qualified(&name);
        let total = session
            .query(&format!("SELECT COUNT(*) FROM {target}"), &[], IO)
            .map_err(|_| "storage_failed")?;
        counts.total_rows = total
            .first()
            .and_then(|row| row.first())
            .and_then(|cell| cell.as_deref())
            .and_then(|text| text.parse().ok())
            .ok_or("storage_failed")?;
        let Some(kind) = kind else {
            counts.daily_unavailable = true;
            return Ok(Some(counts));
        };
        let sql = crate::repair::count_by_day_sql(
            &target,
            request.cursor_field,
            kind,
            request.from,
            request.to,
        )?;
        for row in session
            .query(&sql, &[], IO)
            .map_err(|_| "storage_failed")?
            .iter()
        {
            let day = row
                .first()
                .and_then(|cell| cell.as_deref())
                .and_then(|text| chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").ok())
                .ok_or("storage_failed")?;
            let count = row
                .get(1)
                .and_then(|cell| cell.as_deref())
                .and_then(|text| text.parse::<u64>().ok())
                .ok_or("storage_failed")?;
            counts.days.insert(day, count);
        }
        Ok(Some(counts))
    }

    fn contract_migration(&self) -> runnel_core::destinations::ContractMigration {
        runnel_core::destinations::ContractMigration::Tables
    }

    /// `ALTER TABLE ... RENAME COLUMN` of every table in one Data API batch, which the service runs
    /// as one transaction. The tables are checked first: one with both the old and the new name
    /// is refused before anything changes, and a table with the new name is left as it is.
    fn rename_contract_columns(
        &self,
        request: runnel_core::destinations::ContractRenameRequest<'_>,
    ) -> Result<Vec<runnel_core::destinations::TableRename>, &'static str> {
        let config =
            RedshiftDestinationConfig::from_loaded(request.loaded).ok_or("destination_invalid")?;
        let db = session(config, &self.connector)?;
        let mut session = db.lock().map_err(|_| "storage_failed")?;
        let mut report = Vec::with_capacity(request.tables.len());
        let mut statements = Vec::new();
        for (stream, _) in request.tables {
            let name = crate::publish::target_table(stream);
            let inspected = session.inspect(&name, IO).map_err(|_| "storage_failed")?;
            let table = session.qualified(&name);
            if inspected.is_absent() {
                report.push(runnel_core::destinations::TableRename {
                    stream: stream.clone(),
                    table,
                    renamed: Vec::new(),
                    missing: true,
                });
                continue;
            }
            let mut renamed = Vec::new();
            for (from, to) in request.renames {
                // The catalog reports lower-case names.
                let has_old = inspected.columns.iter().any(|column| column.name == *from);
                let has_new = inspected.columns.iter().any(|column| column.name == *to);
                if has_old && has_new {
                    return Err("migrate_columns_conflict");
                }
                if has_old {
                    statements.push(format!(
                        "ALTER TABLE {table} RENAME COLUMN {} TO {}",
                        crate::planner::quote_ident(from),
                        crate::planner::quote_ident(to)
                    ));
                    renamed.push(((*from).to_owned(), (*to).to_owned()));
                }
            }
            report.push(runnel_core::destinations::TableRename {
                stream: stream.clone(),
                table,
                renamed,
                missing: false,
            });
        }
        if !request.dry_run && !statements.is_empty() {
            session
                .batch(&statements, IO)
                .map_err(|_| "storage_failed")?;
        }
        Ok(report)
    }

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs {
        let lines = if manifest.status == TerminalStatus::Succeeded {
            manifest
                .external_outputs
                .iter()
                .map(|o| {
                    format!(
                        "Wrote {} rows to Redshift table {}.{}.{}",
                        o.records, o.target.project, o.target.dataset, o.target.table
                    )
                })
                .collect()
        } else {
            Vec::new()
        };
        let rows = manifest
            .external_outputs
            .iter()
            .map(|o| {
                json!({
                    "stream": o.stream,
                    "database": o.target.project,
                    "schema": o.target.dataset,
                    "table": o.target.table,
                    "records": o.records,
                })
            })
            .collect();
        RunOutputs {
            lines,
            json: vec![("redshift_outputs", Value::Array(rows))],
        }
    }
}

fn run(invocation: RunInvocation<'_>, connector: &ConnectorFactory) -> RunResult {
    let RunInvocation {
        loaded,
        run_id,
        attempt_id,
        owner,
        limits,
        deadline_seconds,
        http,
        secrets,
        clock,
        cancellation,
        ..
    } = invocation;
    let config = RedshiftDestinationConfig::from_loaded(loaded)
        .ok_or(RunFailure::Execution("destination_invalid"))?;
    let identity = loaded
        .external_destination
        .as_ref()
        .map(|destination| destination.output_identity())
        .ok_or(RunFailure::Execution("destination_invalid"))?;
    // Every stream has a table of its own, decided before anything is sent or read.
    let stream_keys: Vec<String> = loaded
        .plan
        .selected_stream_descriptors()
        .iter()
        .map(|descriptor| descriptor.stream_key.clone())
        .collect();
    let tables = plan_tables(
        &stream_keys,
        &format!("{}:{attempt_id}", loaded.pipeline_id),
    )
    .map_err(|error| refused(&error))?;
    let mut secrets = DynSecrets(secrets);
    let open = || session(config, connector).map_err(RunFailure::Execution);
    let db = open()?;
    let mut store = Control::open(db.clone())?;
    let lease = LeasePolicy::new(
        Duration::from_secs(deadline_seconds.saturating_add(60)),
        IO,
        Duration::from_secs(2),
        Duration::from_secs(deadline_seconds),
        IO,
    )?;
    let expired = lease.expired_before(clock.now());
    let mut history = commit::HistoryReadContext::new(IO, Some(cancellation));
    match commit::prior_terminal_with_history(
        &mut store,
        &loaded.pipeline_id,
        run_id,
        expired,
        &mut history,
    )? {
        Some(PriorRun::Terminal(manifest)) if !commit::ended_by_expiry(&manifest) => {
            return Ok((*manifest, true));
        }
        Some(PriorRun::Terminal(_)) | None => {}
        Some(PriorRun::Active) => return Err(RunFailure::Execution("pipeline_active")),
        Some(_) => return Err(RunFailure::Execution("control_state_invalid")),
    }
    commit::recover_before_run_with_history(
        &mut store,
        &loaded.pipeline_id,
        expired,
        &mut history,
    )?;
    commit::record_external_output_schema(
        &mut store,
        &loaded.pipeline_id,
        &identity,
        &config.record_schema,
        IO,
    )?;
    commit::record_output_contract_version(
        &mut store,
        &loaded.pipeline_id,
        runnel_core::output_contract::CONTRACT_VERSION,
        IO,
    )?;
    let mut publisher = store.publisher();
    let sink = Sink::new(
        db.clone(),
        config,
        &loaded.plan,
        tables,
        &loaded.pipeline_id,
        loaded.plan.repair().map(|_| identity.clone()),
    )?
    .with_window_checkpoints(loaded.commit_granularity == runnel_core::CommitGranularity::Window);
    let stages = sink.stage_names();
    let result = loaded
        .plan
        .execute_or_resume_selected_streams_with_destination_pins(
            &mut store,
            &loaded.pipeline_id,
            run_id.into(),
            attempt_id.into(),
            owner,
            lease,
            &DynCancellation(cancellation),
            &mut DynHttp(http),
            &mut secrets,
            &mut DynClock(clock),
            sink,
            &loaded.remaining_execution_limits(limits),
            &loaded.resolver_secret_pins,
            None,
            &[],
            |control, context, cancellation| {
                let timeout = control
                    .supervise_lease(context.source_completed_at, context.publisher_budget)
                    .map_err(CommittedExecutionError::Commit)?;
                let now = context.source_completed_at;
                let result = publish(
                    &mut publisher,
                    config,
                    &identity,
                    context,
                    cancellation,
                    timeout,
                    control.generation(),
                );
                match &result {
                    Err(CommittedExecutionError::Commit(
                        CommitError::InvalidPreparedOutput
                        | CommitError::AppendIdentityMismatch
                        | CommitError::InvalidManifest
                        | CommitError::LeaseExpired,
                    )) => {
                        let _ = control.finish_failed(now, TerminalStatus::Failed, "commit_failed");
                    }
                    Err(CommittedExecutionError::Execution(ExecutionError::Cancelled)) => {
                        let _ = control.finish_failed(now, TerminalStatus::Cancelled, "cancelled");
                    }
                    Err(CommittedExecutionError::Execution(
                        ExecutionError::EmptyOverwriteRejected,
                    )) => {
                        let _ = control.finish_failed(
                            now,
                            TerminalStatus::Failed,
                            "empty_overwrite_rejected",
                        );
                    }
                    _ => {}
                }
                result
            },
        );
    drop(publisher);
    // The staging tables are read by the publication batch alone. Unless that batch may still be
    // running, they are not needed any more.
    let unknown = matches!(
        result,
        Err(CommittedExecutionError::Commit(CommitError::OutcomeUnknown))
    );
    // A batch whose outcome is unknown is asked about at the service, which cancels it when it
    // still runs. Until the service has said that the batch ended, the run is not failed: a
    // failed outcome written now could be followed by a commit of the batch.
    let settled = if unknown {
        db.lock()
            .map_or(Settled::Unknown, |mut session| session.settle_batch(IO))
    } else {
        Settled::RolledBack
    };
    if settled != Settled::Unknown
        && let Ok(mut session) = db.lock()
    {
        session.drop_tables(&stages);
    }
    match result {
        Ok(()) => Ok((
            commit::materialize_run_manifest(&mut store, &loaded.pipeline_id, run_id, IO)?,
            false,
        )),
        Err(CommittedExecutionError::Commit(
            CommitError::OutcomeUnknown | CommitError::StoreFailure,
        )) => {
            // The receipt says whether the publication landed. It is read on a new session.
            drop(store);
            let db = open().map_err(|_| RunFailure::from(CommitError::OutcomeUnknown))?;
            let mut store = Control::open(db.clone())
                .map_err(|_| RunFailure::from(CommitError::OutcomeUnknown))?;
            if let Some(PriorRun::Terminal(manifest)) =
                commit::prior_terminal_snapshot(&mut store, &loaded.pipeline_id, run_id)?
                && manifest.attempt_id == attempt_id
                && manifest.status == TerminalStatus::Succeeded
            {
                // The receipt exists, so the batch committed and no longer reads its staging.
                if let Ok(mut session) = db.lock() {
                    session.drop_tables(&stages);
                }
                return Ok((*manifest, false));
            }
            if settled != Settled::RolledBack {
                // No receipt, yet the batch may still commit, or the service says it did. The
                // pointer keeps this run as the active one: its lease runs out, the next run
                // recovers it, and the batch, fenced by the generation of the pointer, can no
                // longer land once the pointer has moved. Nothing is guessed, and no failed
                // outcome is written for a run whose publication may still land.
                return Err(CommitError::OutcomeUnknown.into());
            }
            let path = commit::pointer_path(&loaded.pipeline_id);
            if let Some(object) = store.read(&path, IO)?
                && let Ok(pointer) = serde_json::from_slice::<CommitPointer>(&object.bytes)
                && let Some(active) = pointer.active_run
                && active.run_id == run_id
                && active.attempt_id == attempt_id
                && active.owner == owner
            {
                commit::finish_failed_run(
                    &mut store,
                    &loaded.pipeline_id,
                    run_id,
                    attempt_id,
                    owner,
                    active.fence,
                    clock.now(),
                    TerminalStatus::Failed,
                    Some("commit_failed"),
                    IO,
                )?;
            }
            // The batch did not land, and the run is failed.
            Err(CommitError::StoreFailure.into())
        }
        Err(CommittedExecutionError::Commit(error)) => Err(error.into()),
        Err(error) => Err(RunFailure::Execution(commit::safe_execution_error(&error))),
    }
}

fn publish(
    store: &mut Control,
    config: &RedshiftDestinationConfig,
    identity: &OutputIdentity,
    context: DestinationRunContext<'_, Sink>,
    cancellation: &dyn CancellationPort,
    timeout: Duration,
    generation: u64,
) -> Result<(), CommittedExecutionError> {
    use CommittedExecutionError::{Commit, Execution};
    let started = context.clock.elapsed();
    let remaining = || {
        timeout
            .checked_sub(context.clock.elapsed().saturating_sub(started))
            .filter(|time| !time.is_zero())
            .ok_or(CommitError::LeaseExpired)
    };
    let sink = context.destination_input;
    // An empty answer never replaces a table. Nothing has been changed yet, so the refusal
    // leaves every table as it was.
    if sink.has_empty_overwrite() {
        return Err(Execution(ExecutionError::EmptyOverwriteRejected));
    }
    let path = commit::pointer_path(&context.pipeline_id);
    let current = store
        .read(&path, remaining().map_err(Commit)?)
        .map_err(Commit)?
        .ok_or(Commit(CommitError::InvalidPointer))?;
    commit::check_pointer_object(&current).map_err(Commit)?;
    if current.generation != generation {
        return Err(Commit(CommitError::FencedOwner));
    }
    let pointer: CommitPointer =
        serde_json::from_slice(&current.bytes).map_err(|_| Commit(CommitError::InvalidPointer))?;
    let active = pointer
        .active_run
        .as_ref()
        .filter(|active| {
            active.run_id == context.run_id
                && active.attempt_id == context.attempt_id
                && active.owner == context.owner
                && active.fence == context.fence
        })
        .cloned()
        .ok_or(Commit(CommitError::FencedOwner))?;
    let mut outputs = Vec::new();
    let mut checkpoints = BTreeMap::new();
    for (index, stream) in &sink.streams {
        let stream_key = &stream.descriptor.stream_key;
        let mode = stream.mode;
        let target = ExternalTableRef {
            project: config.database.clone(),
            dataset: config.target_schema.clone(),
            table: stream.target.clone(),
        };
        let mut evolution = None;
        if mode == commit::WriteMode::Append {
            // An append continues a table only under the identity it was written with: the
            // record schema, this destination's layout and the contract version.
            if let Some(previous) = pointer.external_streams.get(stream_key) {
                if previous.target != target {
                    return Err(Commit(CommitError::AppendIdentityMismatch));
                }
                if &previous.identity != identity {
                    evolution = Some(
                        commit::external_evolution_proof(
                            store,
                            &context.pipeline_id,
                            &previous.identity,
                            identity,
                            remaining().map_err(Commit)?,
                        )
                        .map_err(Commit)?
                        .ok_or(Commit(CommitError::AppendIdentityMismatch))?,
                    );
                }
            }
            if pointer
                .streams
                .get(stream_key)
                .is_some_and(|previous| &previous.identity != identity)
            {
                return Err(Commit(CommitError::AppendIdentityMismatch));
            }
        }
        if let Some(checkpoint) = context.cursor_checkpoints.get(index) {
            checkpoints.insert(stream_key.clone(), checkpoint.clone());
        }
        outputs.push(ExternalCommittedOutput {
            stream: stream_key.clone(),
            identity: identity.clone(),
            target,
            mode,
            source_mode: stream.descriptor.source_mode,
            records: stream.rows,
            evolution,
        });
    }
    // The physical tables are checked next, then the staged rows are read back against what was
    // sent.
    sink.prepare_tables(remaining().map_err(Commit)?)
        .map_err(Commit)?;
    sink.verify_staged(remaining().map_err(Commit)?)
        .map_err(Commit)?;
    if cancellation.is_cancelled() {
        return Err(Execution(ExecutionError::Cancelled));
    }
    let finished_at = context.clock.now();
    if finished_at >= active.lease_deadline {
        return Err(Commit(CommitError::LeaseExpired));
    }
    let receipt = Receipt {
        memory_estimate: Some(context.outcome.report.memory),
        source_schema_observations: sink
            .source_schema_observations
            .iter()
            .filter_map(|(index, value)| {
                sink.streams
                    .get(index)
                    .map(|stream| (stream.descriptor.stream_key.clone(), *value))
            })
            .collect(),
        schema_version: commit::POINTER_SCHEMA_VERSION,
        pipeline_id: context.pipeline_id,
        run_id: context.run_id,
        attempt_id: context.attempt_id,
        created_at: active
            .created_at
            .ok_or(Commit(CommitError::InvalidPreparedOutput))?,
        finished_at,
        manifest_inputs: active.manifest_inputs.clone(),
        cursor_boundaries: active.cursor_boundaries.clone(),
        resolved_secret_versions: active.resolved_secret_versions.clone(),
        total_records: outputs.iter().map(|output| output.records).sum(),
        outputs,
        windows_remaining: sink.windows_remaining,
        partition_states_evicted: sink.partition_states_evicted,
    };
    let bytes = serde_json::to_vec(&receipt).map_err(|_| Commit(CommitError::InvalidManifest))?;
    // The receipt and the pointer are recorded, not sent: they become statements of the one
    // batch that also moves the rows.
    let control_table = store.table.clone();
    let mut planned = Planned::new(store);
    let reference = ObjectRef {
        path: receipt.path(),
        bytes: bytes.len() as u64,
        sha256: sha256_hex(&bytes),
        records: receipt.total_records,
        generation: planned
            .create_immutable(&receipt.path(), bytes, remaining().map_err(Commit)?)
            .map_err(Commit)?,
    };
    if commit::compare_and_swap_external_publication(
        &mut planned,
        &path,
        pointer,
        generation,
        &receipt.run_id,
        &receipt.attempt_id,
        &context.owner,
        context.fence,
        &receipt.outputs,
        &checkpoints,
        &reference,
        remaining().map_err(Commit)?,
    )
    .map_err(Commit)?
    .is_none()
    {
        return Err(Commit(CommitError::ConcurrentModification));
    }
    let swap = planned
        .swap
        .take()
        .ok_or(Commit(CommitError::InvalidPreparedOutput))?;
    let statements = publication_statements(
        &control_table,
        &swap,
        &planned.creates,
        &sink.moves().map_err(Commit)?,
    )
    .map_err(Commit)?;
    let timeout = remaining().map_err(Commit)?;
    let sent = sink
        .db
        .lock()
        .map_err(|_| Commit(STORAGE))?
        .batch(&statements, timeout);
    match sent {
        Ok(()) => Ok(()),
        // The service ran the batch and a statement failed, so everything was rolled back:
        // nothing was published.
        Err(error) if !outcome_unknown(&error) => Err(Commit(STORAGE)),
        // No answer: the batch may still be running. The staging tables stay, and the receipt
        // decides.
        Err(_) => Err(Commit(CommitError::OutcomeUnknown)),
    }
}
