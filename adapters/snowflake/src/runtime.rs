//! The Snowflake `DestinationRuntime`: a run under the shared fenced commit protocol.
//!
//! The control records of the protocol (the commit pointer with the committed cursors, the run
//! receipts) live in a control table of the target schema. A run stages its rows in transient
//! tables, and one transaction publishes them together with the receipt and the pointer. The
//! cursor a source proposed is stored by that transaction and by nothing else, so it advances
//! exactly when the rows it covers were published.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use runnel_core::commit::{
    self, CommitControlPort, CommitError, CommitPointer, ExternalCommittedOutput, ExternalTableRef,
    LeasePolicy, ObjectRef, PriorRun, RunFailure, RunManifest, TerminalStatus,
};
use runnel_core::destinations::signals;
use runnel_core::destinations::{
    ControlAccess, ControlHandle, ControlOpenError, ControlRequest, DestinationRuntime,
    DestinationStore, DynCancellation, DynClock, DynHttp, DynSecrets, Prepared, RepairCountRequest,
    RepairTableCounts, RunInvocation, RunOutputs, RunResult, StoreAccess, StoreRefusal,
    StoreRequest,
};
use runnel_core::digest::sha256_hex;
use runnel_core::execution::{
    CancellationPort, CommittedExecutionError, DestinationRunContext, DestinationSecretPin,
    ExecutionError, SecretPort, resolve_destination_secret,
};
use serde_json::{Value, json};

use crate::auth::SnowflakeAuth;
use crate::control::{
    Config, Connection, Credential, SNOWFLAKE_DESTINATION_TYPE, account_base_url,
};
use crate::receipt::Receipt;
use crate::sink::Sink;
use crate::sql_api::{ReqwestSnowflakeHttp, SqlApiConfig};
use crate::store::{
    Control, IO, Planned, STORAGE, Session, Shared, Transport, certainly_failed,
    publication_statements,
};

/// The component a failed run names, and the label of every swallowed error of this destination.
pub(crate) const COMPONENT: &str = "snowflake";

/// Builds the transport of one session.
pub type TransportFactory =
    Arc<dyn Fn() -> Result<Box<dyn crate::SnowflakeHttpPort + Send>, &'static str> + Send + Sync>;

fn hardened_transport() -> Result<Transport, &'static str> {
    ReqwestSnowflakeHttp::hardened()
        .map(|http| Box::new(http) as Transport)
        .map_err(|_| "destination_control_unavailable")
}

/// The runtime of the `snowflake` destination type.
pub struct SnowflakeRuntime {
    transport: TransportFactory,
}

impl Default for SnowflakeRuntime {
    fn default() -> Self {
        Self {
            transport: Arc::new(hardened_transport),
        }
    }
}

impl SnowflakeRuntime {
    /// A runtime whose sessions send through `transport` instead of the hardened HTTPS client.
    /// The account identifier still decides the URL of every request; only the carrier changes.
    /// This is how a test stands in for the service.
    #[must_use]
    pub fn with_transport(transport: TransportFactory) -> Self {
        Self { transport }
    }
}

/// Resolve the credential and open a session. The account was checked when the document was
/// loaded; the URL is built from it again here, so a credential is resolved only for a host
/// inside Snowflake's domain.
fn session(
    connection: &Connection,
    secrets: &mut impl SecretPort,
    transport: Transport,
) -> Result<(Shared, String), &'static str> {
    let base_url = account_base_url(&connection.account).ok_or("destination_invalid")?;
    let resolved = resolve_destination_secret(secrets, connection.credential.secret(), None, IO)
        .map_err(|_| "secret_unavailable")?;
    let auth = match &connection.credential {
        Credential::OAuth { .. } => SnowflakeAuth::OAuth {
            token: resolved.value,
        },
        Credential::KeyPair {
            user, fingerprint, ..
        } => SnowflakeAuth::KeyPair {
            account: connection.account.clone(),
            user: user.clone(),
            private_key_pem: resolved.value,
            public_key_fingerprint: fingerprint.clone(),
        },
    };
    let cfg = SqlApiConfig {
        base_url,
        database: connection.database.clone(),
        schema: connection.target_schema.clone(),
        warehouse: connection.warehouse.clone(),
        role: connection.role.clone(),
        auth,
        poll_interval: Duration::from_millis(250),
        max_polls: 120,
    };
    Ok((
        Arc::new(Mutex::new(Session::new(transport, cfg))),
        resolved.version,
    ))
}

/// Open the control table the run of `request.loaded` writes, for the operator commands. Creates
/// the table only for `CreateOrWrite`.
pub(crate) fn open_control(
    request: ControlRequest<'_>,
) -> Result<Option<ControlHandle>, ControlOpenError> {
    let config = Config::from_loaded(request.loaded)
        .ok_or(ControlOpenError::Invalid("destination_invalid"))?;
    let connection = &config.connection;
    let transport = hardened_transport().map_err(|_| ControlOpenError::Unavailable)?;
    let (db, _) = session(connection, &mut DynSecrets(request.secrets), transport)
        .map_err(ControlOpenError::Invalid)?;
    let location = format!(
        "snowflake://{}/{}/{}",
        connection.account, connection.database, connection.target_schema
    );
    let store = match request.access {
        ControlAccess::ReadOnly | ControlAccess::ReadWrite => Control::open_existing(db),
        ControlAccess::CreateOrWrite => Control::open(db).map(Some),
    }
    .map_err(|_| ControlOpenError::Unavailable)?;
    Ok(store.map(|store| ControlHandle::new(store, location)))
}

impl DestinationRuntime for SnowflakeRuntime {
    fn run(&self, invocation: RunInvocation<'_>, _: Option<&Prepared>) -> RunResult {
        run(invocation, &self.transport)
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
        // Only where the account is and who connects are read here: the tables of a stream are
        // no setting of the store.
        let connection = Connection::parse(&document).map_err(|_| invalid)?;
        let mut backend = (request.secrets)().map_err(StoreRefusal::Failed)?;
        let transport = (self.transport)().map_err(StoreRefusal::Failed)?;
        let (db, _) = session(&connection, &mut DynSecrets(&mut *backend), transport)
            .map_err(StoreRefusal::Failed)?;
        let store = match request.access {
            StoreAccess::Create => Control::open(db).map(Some),
            StoreAccess::ExistingOnly => Control::open_existing(db),
        }
        .map_err(|_| StoreRefusal::Failed("destination_control_unavailable"))?;
        Ok(store.map(DestinationStore::control_only))
    }

    /// A repair commits each window in one transaction of the target schema, with the repair's
    /// progress in the commit pointer's control table.
    fn repair_support(
        &self,
        loaded: &runnel_core::ValidatedConfiguration,
    ) -> Result<(), &'static str> {
        Config::from_loaded(loaded)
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
        Config::from_loaded(loaded)
            .ok_or("destination_invalid")?
            .repair_columns_supported(dedup, cursor_field, primary_key)
    }

    fn repair_cursor_column(
        &self,
        loaded: &runnel_core::ValidatedConfiguration,
        cursor_field: &str,
    ) -> Option<runnel_core::destinations::RepairCursorColumn> {
        Config::from_loaded(loaded)?.repair_cursor_column(cursor_field)
    }

    fn repair_table_counts(
        &self,
        request: RepairCountRequest<'_>,
    ) -> Result<Option<RepairTableCounts>, &'static str> {
        let config = Config::from_loaded(request.loaded).ok_or("destination_invalid")?;
        let columns = crate::columns::columns(&config.schema).map_err(|_| "destination_invalid")?;
        // A repair that compares keys needs the total only: a cursor column that cannot be grouped
        // by day gives the total and no days.
        let kind = match crate::repair::cursor_kind(&columns, request.cursor_field) {
            Some(kind) => Some(kind),
            None if request.key_only => None,
            None => return Err("repair_cursor_column_unsupported"),
        };
        let transport = (self.transport)().map_err(|_| "destination_connection_failed")?;
        let (db, _) = session(
            &config.connection,
            &mut DynSecrets(&mut *request.secrets),
            transport,
        )?;
        let name = crate::sink::target_name(&config.prefix, request.stream);
        let mut session = db.lock().map_err(|_| "storage_failed")?;
        let mut counts = RepairTableCounts::default();
        if session
            .table_comment(&name, IO)
            .map_err(|_| "storage_failed")?
            .is_none()
        {
            return Ok(Some(counts));
        }
        let target = session.qualified(&name).map_err(|_| "storage_failed")?;
        let cell = |rows: &[Vec<Option<String>>], row: usize, column: usize| {
            rows.get(row)
                .and_then(|cells| cells.get(column))
                .and_then(|cell| cell.clone())
        };
        let total = session
            .query(&format!("SELECT COUNT(*) FROM {target}"), &[], IO)
            .map_err(|_| "storage_failed")?;
        counts.total_rows = cell(&total, 0, 0)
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

    /// `ALTER TABLE ... RENAME COLUMN` of every table. Snowflake commits DDL on its own, so the
    /// tables are checked first (a table with both names stops the migration before any change)
    /// and each rename is idempotent: a stopped migration is finished by running it again.
    fn rename_contract_columns(
        &self,
        request: runnel_core::destinations::ContractRenameRequest<'_>,
    ) -> Result<Vec<runnel_core::destinations::TableRename>, &'static str> {
        let config = Config::from_loaded(request.loaded).ok_or("destination_invalid")?;
        let transport = (self.transport)().map_err(|_| "destination_connection_failed")?;
        let (db, _) = session(
            &config.connection,
            &mut DynSecrets(&mut *request.secrets),
            transport,
        )?;
        let mut session = db.lock().map_err(|_| "storage_failed")?;
        let mut report = Vec::with_capacity(request.tables.len());
        let mut statements = Vec::new();
        for (stream, _) in request.tables {
            let name = crate::sink::target_name(&config.prefix, stream);
            let table = session.qualified(&name).map_err(|_| "storage_failed")?;
            if session
                .table_comment(&name, IO)
                .map_err(|_| "storage_failed")?
                .is_none()
            {
                report.push(runnel_core::destinations::TableRename {
                    stream: stream.clone(),
                    table,
                    renamed: Vec::new(),
                    missing: true,
                });
                continue;
            }
            let columns = session
                .table_columns(&name, IO)
                .map_err(|_| "storage_failed")?;
            let mut renamed = Vec::new();
            for (from, to) in request.renames {
                let has_old = columns.iter().any(|column| column.name == *from);
                let has_new = columns.iter().any(|column| column.name == *to);
                if has_old && has_new {
                    return Err("migrate_columns_conflict");
                }
                if has_old {
                    statements.push(format!(
                        "ALTER TABLE {table} RENAME COLUMN {} TO {}",
                        crate::planner::quote_ident(from).map_err(|_| "destination_invalid")?,
                        crate::planner::quote_ident(to).map_err(|_| "destination_invalid")?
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
        if !request.dry_run {
            for statement in &statements {
                session
                    .request(std::slice::from_ref(statement), IO)
                    .map_err(|_| "storage_failed")?;
            }
        }
        Ok(report)
    }

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs {
        let lines = if manifest.status == TerminalStatus::Succeeded {
            manifest
                .external_outputs
                .iter()
                .map(|output| {
                    format!(
                        "Committed Snowflake table {}.{}",
                        output.target.dataset, output.target.table
                    )
                })
                .collect()
        } else {
            Vec::new()
        };
        let rows = manifest
            .external_outputs
            .iter()
            .map(|output| {
                json!({
                    "stream": output.stream,
                    "schema": output.target.dataset,
                    "table": output.target.table,
                    "records": output.records,
                })
            })
            .collect();
        RunOutputs {
            lines,
            json: vec![("snowflake_outputs", Value::Array(rows))],
        }
    }
}

/// A run, with the step it stopped at noted when it fails (`session_open`, `control_open`,
/// `prior_run`, `recovery`, `record_contract`, `sink_open`, `execute`, then the steps of
/// [`publish`], `outcome_lookup`, `finish_failed` and `manifest`).
fn run(invocation: RunInvocation<'_>, transport: &TransportFactory) -> RunResult {
    signals::with_run_step(COMPONENT, "session_open", || {
        run_steps(invocation, transport)
    })
}

fn run_steps(invocation: RunInvocation<'_>, transport: &TransportFactory) -> RunResult {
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
    let config = Config::from_loaded(loaded).ok_or(RunFailure::Execution("destination_invalid"))?;
    let mut secrets = DynSecrets(secrets);
    let open = |secrets: &mut DynSecrets<'_>| {
        let transport = transport().map_err(RunFailure::Execution)?;
        session(&config.connection, secrets, transport).map_err(RunFailure::Execution)
    };
    let (db, version) = open(&mut secrets)?;
    let pin = DestinationSecretPin::new(
        "snowflake_credential",
        config.connection.credential.secret(),
        &version,
    )?;
    signals::set_step("control_open");
    let mut store = Control::open(db.clone())?;
    signals::set_step("prior_run");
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
    signals::set_step("recovery");
    commit::recover_before_run_with_history(
        &mut store,
        &loaded.pipeline_id,
        expired,
        &mut history,
    )?;
    signals::set_step("record_contract");
    let identity = config.identity()?;
    commit::record_external_output_schema(
        &mut store,
        &loaded.pipeline_id,
        &identity,
        &config.schema,
        IO,
    )?;
    commit::record_output_contract_version(
        &mut store,
        &loaded.pipeline_id,
        runnel_core::output_contract::CONTRACT_VERSION,
        IO,
    )?;
    let mut publisher = store.publisher();
    signals::set_step("sink_open");
    let sink = Sink::new(
        db.clone(),
        config,
        &loaded.plan,
        &loaded.pipeline_id,
        attempt_id,
        loaded.plan.repair().is_some(),
    )?
    .with_window_checkpoints(loaded.commit_granularity == runnel_core::CommitGranularity::Window);
    signals::set_step("execute");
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
            &[pin],
            |control, context, cancellation| {
                signals::set_step("lease_check");
                let timeout = control
                    .supervise_lease(context.source_completed_at, context.publisher_budget)
                    .map_err(CommittedExecutionError::Commit)
                    .inspect_err(|error| {
                        signals::note_committed_failure(COMPONENT, "lease_check", error)
                    })?;
                let now = context.source_completed_at;
                let result = publish(
                    &mut publisher,
                    config,
                    context,
                    cancellation,
                    timeout,
                    control.generation(),
                );
                if let Err(error) = &result {
                    signals::note_committed_failure(COMPONENT, signals::current_step(), error);
                }
                match &result {
                    Err(CommittedExecutionError::Commit(
                        CommitError::InvalidPreparedOutput
                        | CommitError::AppendIdentityMismatch
                        | CommitError::InvalidManifest
                        | CommitError::LeaseExpired,
                    )) => {
                        signals::swallowed_commit(
                            COMPONENT,
                            "finish_failed",
                            control.finish_failed(now, TerminalStatus::Failed, "commit_failed"),
                        );
                    }
                    Err(CommittedExecutionError::Execution(ExecutionError::Cancelled)) => {
                        signals::swallowed_commit(
                            COMPONENT,
                            "finish_failed",
                            control.finish_failed(now, TerminalStatus::Cancelled, "cancelled"),
                        );
                    }
                    Err(CommittedExecutionError::Execution(
                        ExecutionError::EmptyOverwriteRejected,
                    )) => {
                        signals::swallowed_commit(
                            COMPONENT,
                            "finish_failed",
                            control.finish_failed(
                                now,
                                TerminalStatus::Failed,
                                "empty_overwrite_rejected",
                            ),
                        );
                    }
                    _ => {}
                }
                result
            },
        );
    drop(publisher);
    match result {
        Ok(()) => {
            signals::set_step("manifest");
            Ok((
                commit::materialize_run_manifest(&mut store, &loaded.pipeline_id, run_id, IO)?,
                false,
            ))
        }
        Err(CommittedExecutionError::Commit(
            error @ (CommitError::OutcomeUnknown | CommitError::StoreFailure),
        )) => {
            // The receipt says whether the publication landed. It is read on a new session.
            signals::set_step("outcome_lookup");
            drop(store);
            let (db, _) =
                open(&mut secrets).map_err(|_| RunFailure::from(CommitError::OutcomeUnknown))?;
            let mut store =
                Control::open(db).map_err(|_| RunFailure::from(CommitError::OutcomeUnknown))?;
            if let Some(PriorRun::Terminal(manifest)) =
                commit::prior_terminal_snapshot(&mut store, &loaded.pipeline_id, run_id)?
                && manifest.attempt_id == attempt_id
                && manifest.status == TerminalStatus::Succeeded
            {
                return Ok((*manifest, false));
            }
            if error == CommitError::OutcomeUnknown {
                // The publication request got no answer, and its transaction may still be
                // running on the service. A receipt that is absent now does not say it will
                // stay absent: the transaction can commit the pointer, the receipt and the rows
                // after this look. Stamping the run failed here would race that commit, so the
                // run is left as it is. Its lease runs out, and the next run recovers it from
                // what the control table holds by then. The staging tables stay for the same
                // reason.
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
                signals::set_step("finish_failed");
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
            // The request certainly did not apply, or none was sent: the run is failed.
            Err(CommitError::StoreFailure.into())
        }
        Err(CommittedExecutionError::Commit(error)) => Err(error.into()),
        Err(error) => Err(RunFailure::Execution(commit::safe_execution_error(&error))),
    }
}

fn publish(
    store: &mut Control,
    config: &Config,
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
    signals::set_step("empty_overwrite_check");
    if sink.has_empty_overwrite() {
        sink.drop_stages();
        return Err(Execution(ExecutionError::EmptyOverwriteRejected));
    }
    signals::set_step("pointer_check");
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
    let identity = config.identity().map_err(Commit)?;
    let dataset = format!(
        "{}.{}",
        config.connection.database, config.connection.target_schema
    );
    let mut outputs = Vec::new();
    let mut checkpoints = BTreeMap::new();
    signals::set_step("identity_check");
    for (index, stream) in &sink.streams {
        let stream_key = &stream.descriptor.stream_key;
        let mode = stream.mode;
        let target = ExternalTableRef {
            project: SNOWFLAKE_DESTINATION_TYPE.into(),
            dataset: dataset.clone(),
            table: stream.target.clone(),
        };
        let mut evolution = None;
        if mode == commit::WriteMode::Append {
            // An append continues a view only under the identity the view was written with: the
            // record schema, this destination's layout and the contract version.
            if let Some(previous) = pointer.external_streams.get(stream_key) {
                if previous.target != target {
                    return Err(Commit(CommitError::AppendIdentityMismatch));
                }
                if previous.identity != identity {
                    evolution = Some(
                        commit::external_evolution_proof(
                            store,
                            &context.pipeline_id,
                            &previous.identity,
                            &identity,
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
                .is_some_and(|previous| previous.identity != identity)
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
    // The physical tables are checked next: their owner mark and the type of every column this
    // run writes. Then the staged rows are read back against what was sent.
    signals::set_step("table_check");
    sink.prepare_tables(remaining().map_err(Commit)?)
        .map_err(Commit)?;
    signals::set_step("staged_verify");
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
    signals::set_step("receipt");
    let bytes = serde_json::to_vec(&receipt).map_err(|_| Commit(CommitError::InvalidManifest))?;
    // The receipt and the pointer are recorded, not sent: they become statements of the one
    // transaction that also moves the rows.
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
    signals::set_step("publication");
    let timeout = remaining().map_err(Commit)?;
    let sent = sink
        .db
        .lock()
        .map_err(|_| Commit(STORAGE))?
        .request(&statements, timeout);
    match sent {
        Ok(()) => {
            sink.drop_stages();
            Ok(())
        }
        // A statement failed, so the request ended before `COMMIT`: nothing was published.
        Err(error) if certainly_failed(&error) => {
            sink.drop_stages();
            Err(Commit(STORAGE))
        }
        // No answer: the transaction may still be running. The staging tables stay, and the
        // receipt decides.
        Err(_) => Err(Commit(CommitError::OutcomeUnknown)),
    }
}
