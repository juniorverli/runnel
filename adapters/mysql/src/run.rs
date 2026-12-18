use crate::config::Config;
use crate::control::{Control, IO, STORAGE};
use crate::receipt::Receipt;
use crate::refusal;
use crate::sink::{Sink, overwrites};
use crate::sql;
use mysql_async::Opts;
use runnel_core::ValidatedConfiguration;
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
use runnel_core::execution::{
    CancellationPort, CommittedExecutionError, DestinationRunContext, DestinationSecretPin,
    ExecutionError, resolve_destination_secret,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::Duration;

pub struct MysqlRuntime;

impl DestinationRuntime for MysqlRuntime {
    fn run(&self, invocation: RunInvocation<'_>, _: Option<&Prepared>) -> RunResult {
        run(invocation)
    }

    fn opens_store(&self) -> bool {
        true
    }

    /// The control table in the database: a tool keeps its records in it, and its rows are written
    /// by runs of this runtime, each on a connection of its own.
    fn open_store(
        &self,
        request: StoreRequest<'_>,
    ) -> Result<Option<DestinationStore>, StoreRefusal> {
        let invalid = StoreRefusal::Failed("destination_invalid");
        let document = runnel_core::destinations::destination_document(request.destination_bytes)
            .ok_or(invalid)?;
        // Only where the server is and who connects are read here: the tables of a stage are no
        // setting of the store, so the fields of the pipeline's output block take a default.
        let mut settings = document.as_object().cloned().ok_or(invalid)?;
        settings.retain(|key, _| crate::config::FIELDS.contains(&key.as_str()));
        settings
            .entry("write_mode")
            .or_insert_with(|| json!("append"));
        settings
            .entry("schema")
            .or_insert_with(|| json!({"type": "object"}));
        let config = Config::parse(&Value::Object(settings)).map_err(|_| invalid)?;
        let mut backend = (request.secrets)().map_err(StoreRefusal::Failed)?;
        let credential = resolve_destination_secret(
            &mut DynSecrets(&mut *backend),
            &config.password_secret,
            None,
            IO,
        )
        .map_err(|_| StoreRefusal::Failed("secret_unavailable"))?;
        let options = config.options(credential.value);
        let store = match request.access {
            StoreAccess::Create => Control::open(options).map(Some),
            StoreAccess::ExistingOnly => Control::open_existing(options),
        }
        .map_err(|_| StoreRefusal::Failed("destination_control_unavailable"))?;
        Ok(store.map(DestinationStore::control_only))
    }

    /// A repair commits each window in one InnoDB transaction, with the repair's progress in the
    /// commit pointer's control table.
    fn repair_support(&self, loaded: &ValidatedConfiguration) -> Result<(), &'static str> {
        Config::from_loaded(loaded)
            .ok_or("destination_invalid")?
            .repair_write_mode_supported()
    }

    fn repair_dedup_support(
        &self,
        loaded: &ValidatedConfiguration,
        dedup: runnel_core::commit::RepairDedup,
        cursor_field: &str,
        primary_key: &[Vec<String>],
    ) -> Result<(), &'static str> {
        Config::from_loaded(loaded)
            .ok_or("destination_invalid")?
            .repair_columns_supported(dedup, cursor_field, primary_key)
    }

    fn repair_cursor_column(
        &self,
        loaded: &ValidatedConfiguration,
        cursor_field: &str,
    ) -> Option<runnel_core::destinations::RepairCursorColumn> {
        Config::from_loaded(loaded)?.repair_cursor_column(cursor_field)
    }

    fn repair_table_counts(
        &self,
        request: RepairCountRequest<'_>,
    ) -> Result<Option<RepairTableCounts>, &'static str> {
        let config = Config::from_loaded(request.loaded).ok_or("destination_invalid")?;
        let credential = resolve_destination_secret(
            &mut DynSecrets(&mut *request.secrets),
            &config.password_secret,
            None,
            IO,
        )
        .map_err(|_| "secret_unavailable")?;
        let Some(control) = Control::open_existing(config.options(credential.value))
            .map_err(|_| "destination_control_unavailable")?
        else {
            return Ok(Some(RepairTableCounts::default()));
        };
        let table = crate::sink::table_name(config, request.stream).ok_or("destination_invalid")?;
        let kind = sql::columns(&config.schema)
            .map_err(|_| "destination_invalid")?
            .into_iter()
            .find(|column| column.name == request.cursor_field)
            .map(|column| column.kind);
        // A repair that compares keys needs the total only: a cursor column that cannot be grouped
        // by day gives the total and no days.
        let query = match kind {
            Some(kind) => {
                match sql::repair_count_by_day(
                    &table,
                    request.cursor_field,
                    kind,
                    request.from,
                    request.to,
                ) {
                    Ok(query) => Some(query),
                    Err(_) if request.key_only => None,
                    Err(_) => return Err("repair_cursor_column_unsupported"),
                }
            }
            None if request.key_only => None,
            None => return Err("repair_cursor_column_unsupported"),
        };
        let mut db = control.db.lock().map_err(|_| "storage_failed")?;
        let mut counts = RepairTableCounts::default();
        if db.table(&table).map_err(|_| "storage_failed")?.is_none() {
            return Ok(Some(counts));
        }
        let total: Vec<i64> = db
            .query(
                &format!(
                    "SELECT CAST(COUNT(*) AS SIGNED) FROM {}",
                    sql::quote(&table)
                ),
                (),
                IO,
            )
            .map_err(|_| "storage_failed")?;
        counts.total_rows = total
            .first()
            .and_then(|total| u64::try_from(*total).ok())
            .ok_or("storage_failed")?;
        let Some(query) = query else {
            counts.daily_unavailable = true;
            return Ok(Some(counts));
        };
        let days: Vec<(String, i64)> = db.query(&query, (), IO).map_err(|_| "storage_failed")?;
        for (day, count) in days {
            let day = chrono::NaiveDate::parse_from_str(&day, "%Y-%m-%d")
                .map_err(|_| "storage_failed")?;
            counts
                .days
                .insert(day, u64::try_from(count).map_err(|_| "storage_failed")?);
        }
        Ok(Some(counts))
    }

    fn contract_migration(&self) -> runnel_core::destinations::ContractMigration {
        runnel_core::destinations::ContractMigration::Tables
    }

    /// `ALTER TABLE ... RENAME COLUMN` commits on its own in MySQL, so the tables are checked
    /// first (a conflict stops before any change) and each rename is idempotent: a stopped
    /// migration is finished by running it again.
    fn rename_contract_columns(
        &self,
        request: runnel_core::destinations::ContractRenameRequest<'_>,
    ) -> Result<Vec<runnel_core::destinations::TableRename>, &'static str> {
        let config = Config::from_loaded(request.loaded).ok_or("destination_invalid")?;
        let credential = resolve_destination_secret(
            &mut DynSecrets(&mut *request.secrets),
            &config.password_secret,
            None,
            IO,
        )
        .map_err(|_| "secret_unavailable")?;
        let Some(control) = Control::open_existing(config.options(credential.value))
            .map_err(|_| "destination_control_unavailable")?
        else {
            return Ok(Vec::new());
        };
        let mut db = control.db.lock().map_err(|_| "storage_failed")?;
        let mut report = Vec::with_capacity(request.tables.len());
        for (stream, _) in request.tables {
            let table = crate::sink::table_name(config, stream).ok_or("destination_invalid")?;
            if db.table(&table).map_err(|_| "storage_failed")?.is_none() {
                report.push(runnel_core::destinations::TableRename {
                    stream: stream.clone(),
                    table,
                    renamed: Vec::new(),
                    missing: true,
                });
                continue;
            }
            let columns: Vec<String> = db
                .query(
                    "SELECT CAST(COLUMN_NAME AS CHAR) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?",
                    (table.as_str(),),
                    IO,
                )
                .map_err(|_| "storage_failed")?;
            let mut renamed = Vec::new();
            for (from, to) in request.renames {
                let has_old = columns.iter().any(|column| column == from);
                let has_new = columns.iter().any(|column| column == to);
                if has_old && has_new {
                    return Err("migrate_columns_conflict");
                }
                if has_old {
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
        if request.dry_run {
            return Ok(report);
        }
        for table in &report {
            for (from, to) in &table.renamed {
                db.exec(
                    &format!(
                        "ALTER TABLE {} RENAME COLUMN {} TO {}",
                        sql::quote(&table.table),
                        sql::quote(from),
                        sql::quote(to)
                    ),
                    (),
                    IO,
                )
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
                        "Committed MySQL table {}.{}",
                        output.target.dataset, output.target.table
                    )
                })
                .collect()
        } else {
            Vec::new()
        };
        let rows = manifest.external_outputs.iter().map(|output| {
            json!({"stream": output.stream, "table": output.target.table, "records": output.records})
        }).collect();
        RunOutputs {
            lines,
            json: vec![("mysql_outputs", Value::Array(rows))],
        }
    }
}

/// Open the control table the run of `request.loaded` writes, for the operator commands: the same
/// account and database. Creates the table only for `CreateOrWrite`.
pub(crate) fn open_control(
    request: ControlRequest<'_>,
) -> Result<Option<ControlHandle>, ControlOpenError> {
    let config = Config::from_loaded(request.loaded)
        .ok_or(ControlOpenError::Invalid("destination_invalid"))?;
    let mut secrets = DynSecrets(request.secrets);
    let credential = resolve_destination_secret(&mut secrets, &config.password_secret, None, IO)
        .map_err(|_| ControlOpenError::Invalid("secret_unavailable"))?;
    let location = format!(
        "mysql://{}:{}/{}",
        config.host, config.port, config.database
    );
    let options = config.options(credential.value);
    let store = match request.access {
        ControlAccess::ReadOnly | ControlAccess::ReadWrite => Control::open_existing(options),
        ControlAccess::CreateOrWrite => Control::open(options).map(Some),
    }
    .map_err(|_| ControlOpenError::Unavailable)?;
    Ok(store.map(|store| ControlHandle::new(store, location)))
}

fn open(options: Opts) -> Result<Control, RunFailure> {
    Control::open(options).map_err(|error| {
        refusal::note("database_failed");
        error.into()
    })
}

fn run(invocation: RunInvocation<'_>) -> RunResult {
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
    let credential = resolve_destination_secret(&mut secrets, &config.password_secret, None, IO)?;
    let pin = DestinationSecretPin::new(
        "mysql_password",
        &config.password_secret,
        &credential.version,
    )?;
    let options = config.options(credential.value);
    let mut store = open(options.clone())?;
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
    let sink = Sink::new(store.db.clone(), config, &loaded.plan, &loaded.pipeline_id)?
        .with_window_checkpoints(
            loaded.commit_granularity == runnel_core::CommitGranularity::Window,
        );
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
                let timeout = control
                    .supervise_lease(context.source_completed_at, context.publisher_budget)
                    .map_err(CommittedExecutionError::Commit)?;
                let now = context.source_completed_at;
                let result = publish(
                    &mut publisher,
                    config,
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
    match result {
        Ok(()) => Ok((
            commit::materialize_run_manifest(&mut store, &loaded.pipeline_id, run_id, IO)?,
            false,
        )),
        Err(CommittedExecutionError::Commit(
            CommitError::OutcomeUnknown | CommitError::StoreFailure,
        )) => {
            drop(store);
            let mut store = Control::open(options).map_err(unknown_outcome)?;
            if let Some(manifest) = landed(&mut store, &loaded.pipeline_id, run_id, attempt_id)
                .map_err(unknown_outcome)?
            {
                return Ok((manifest, false));
            }
            let path = commit::pointer_path(&loaded.pipeline_id);
            if let Some(object) = store.read(&path, IO).map_err(unknown_outcome)?
                && let Ok(pointer) = serde_json::from_slice::<CommitPointer>(&object.bytes)
                && let Some(active) = pointer.active_run
                && active.run_id == run_id
                && active.attempt_id == attempt_id
                && active.owner == owner
                && let Err(error) = commit::finish_failed_run(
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
                )
            {
                // The run could not be ended as failed. A commit that was still being finished
                // when the connection was cut may have landed meanwhile and moved the pointer, so
                // the run's record is read before anything is reported.
                return match landed(&mut store, &loaded.pipeline_id, run_id, attempt_id) {
                    Ok(Some(manifest)) => Ok((manifest, false)),
                    Ok(None)
                        if !matches!(
                            error,
                            CommitError::StoreFailure | CommitError::OutcomeUnknown
                        ) =>
                    {
                        Err(error.into())
                    }
                    Ok(None) | Err(_) => Err(unknown_outcome(error)),
                };
            }
            // The receipt is absent: the commit did not land, and the run is failed.
            refusal::note("database_commit_failed");
            Err(CommitError::StoreFailure.into())
        }
        Err(CommittedExecutionError::Commit(error)) => Err(error.into()),
        Err(error) => Err(RunFailure::Execution(commit::safe_execution_error(&error))),
    }
}

/// What a run that cannot tell whether its commit landed reports: the outcome is unknown.
fn unknown_outcome(_: CommitError) -> RunFailure {
    CommitError::OutcomeUnknown.into()
}

/// The run's success as the control table records it for this attempt, when the commit landed.
fn landed(
    store: &mut Control,
    pipeline_id: &str,
    run_id: &str,
    attempt_id: &str,
) -> Result<Option<RunManifest>, CommitError> {
    Ok(
        match commit::prior_terminal_snapshot(store, pipeline_id, run_id)? {
            Some(PriorRun::Terminal(manifest))
                if manifest.attempt_id == attempt_id
                    && manifest.status == TerminalStatus::Succeeded =>
            {
                Some(*manifest)
            }
            _ => None,
        },
    )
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
    let sink = context.destination_input;
    let identity = config.identity().map_err(Commit)?;
    let mut outputs = Vec::new();
    let mut checkpoints = BTreeMap::new();
    // The column changes the schema drift policy approved, by stream index: a table that outlives
    // an overwrite takes a widening too, so the proof is read in every mode.
    let mut approved_changes = BTreeMap::new();
    for (index, stream) in &sink.streams {
        let stream_key = &stream.descriptor.stream_key;
        let target = ExternalTableRef {
            project: crate::DESTINATION_TYPE.into(),
            dataset: config.database.clone(),
            table: stream.target.clone(),
        };
        let mut evolution = None;
        if !overwrites(config.mode) {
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
        if overwrites(config.mode) {
            // An overwrite does not need the change to be additive, so a view that cannot be shown
            // to continue is no refusal here: the table check below finds the type difference.
            if let Some(previous) = pointer.external_streams.get(stream_key)
                && previous.target == target
                && previous.identity != identity
            {
                evolution = commit::external_evolution_proof(
                    store,
                    &context.pipeline_id,
                    &previous.identity,
                    &identity,
                    remaining().map_err(Commit)?,
                )
                .map_err(Commit)?;
            }
        }
        if let Some(proof) = &evolution {
            approved_changes.insert(*index, proof.changes().to_vec());
        }
        if let Some(checkpoint) = context.cursor_checkpoints.get(index) {
            checkpoints.insert(stream_key.clone(), checkpoint.clone());
        }
        outputs.push(ExternalCommittedOutput {
            stream: stream_key.clone(),
            identity: identity.clone(),
            target,
            mode: config.mode,
            source_mode: stream.descriptor.source_mode,
            records: stream.rows,
            evolution,
        });
    }
    // An empty answer must not replace a table when the destination was told to refuse that.
    // Nothing has been changed yet, so the refusal leaves everything as it was.
    if overwrites(config.mode) && config.reject_empty && sink.has_empty_stream() {
        refusal::note("empty_overwrite_rejected");
        return Err(Execution(ExecutionError::EmptyOverwriteRejected));
    }
    sink.prepare_tables(&approved_changes, remaining().map_err(Commit)?)
        .map_err(Commit)?;
    store
        .execute("START TRANSACTION", remaining().map_err(Commit)?)
        .map_err(Commit)?;
    let result = (|| {
        store
            .fence(&path, generation, remaining().map_err(Commit)?)
            .map_err(Commit)?;
        sink.move_rows(config.mode, remaining().map_err(Commit)?)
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
        let bytes =
            serde_json::to_vec(&receipt).map_err(|_| Commit(CommitError::InvalidManifest))?;
        let reference = ObjectRef {
            path: receipt.path(),
            bytes: bytes.len() as u64,
            sha256: crate::digest(&bytes),
            records: receipt.total_records,
            generation: store
                .create_immutable(&receipt.path(), bytes, remaining().map_err(Commit)?)
                .map_err(Commit)?,
        };
        if commit::compare_and_swap_external_publication(
            store,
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
        remaining().map_err(Commit)?;
        if cancellation.is_cancelled() {
            return Err(Execution(ExecutionError::Cancelled));
        }
        Ok(())
    })();
    if let Err(error) = result {
        let _ = store.execute("ROLLBACK", IO);
        return Err(error);
    }
    // One COMMIT publishes the rows, the receipt and the pointer together. If its answer is lost,
    // the receipt in the control table says whether it landed.
    let committed = store.db.lock().map_err(|_| Commit(STORAGE))?.commit();
    if let Err(error) = committed {
        refusal::note(if error == CommitError::OutcomeUnknown {
            "commit_outcome_unknown"
        } else {
            "database_commit_failed"
        });
        return Err(Commit(error));
    }
    Ok(())
}
