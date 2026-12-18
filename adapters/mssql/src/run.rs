//! Claim through the shared run coordinator, then publish rows and control state together.
use runnel_core::ValidatedConfiguration;
use runnel_core::commit::{
    self, CommitControlPort, CommitError, CommitPointer, ExternalCommittedOutput, ExternalTableRef,
    PriorRun, RunFailure, RunManifest, TerminalStatus, WriteMode,
};
use runnel_core::destinations::{
    ControlAccess, ControlHandle, ControlOpenError, ControlRequest, DynSecrets,
};
use runnel_core::execution::{
    CancellationPort, Clock, CommittedExecutionError, DestinationRunContext, DestinationSecretPin,
    ExecutionError, HttpPort, Limits, SecretPort, resolve_destination_secret,
};
use std::time::Duration;

use crate::control::{Connector, Control, Session, TIMEOUT};
use crate::receipt::{MssqlCommitRecord, object_ref, validate_commit_record};
use crate::staging::Staging;
use crate::{MSSQL_COMMIT_PREFIX, destination_config};

/// Open the control table the run of `request.loaded` writes, for the operator commands: the same
/// account and database. Creates the schema and table only for `CreateOrWrite`.
pub(crate) fn open_control(
    request: ControlRequest<'_>,
) -> Result<Option<ControlHandle>, ControlOpenError> {
    let settings = destination_config(request.loaded)
        .ok_or(ControlOpenError::Invalid("destination_invalid"))?;
    let mut secrets = DynSecrets(request.secrets);
    let credential =
        resolve_destination_secret(&mut secrets, &settings.credential_reference, None, TIMEOUT)
            .map_err(|_| ControlOpenError::Invalid("secret_unavailable"))?;
    let location = format!(
        "mssql://{}:{}/{}?schema={}",
        settings.host, settings.port, settings.database, settings.target_schema
    );
    let session = Session::new(Connector::new(settings, &credential.value))
        .map_err(|_| ControlOpenError::Unavailable)?;
    let store = match request.access {
        ControlAccess::ReadOnly | ControlAccess::ReadWrite => {
            Control::open_existing(session, &settings.target_schema)
        }
        ControlAccess::CreateOrWrite => {
            let mut control = Control::new(session, &settings.target_schema, false)
                .map_err(|_| ControlOpenError::Unavailable)?;
            control
                .initialize(&settings.target_schema)
                .map_err(|_| ControlOpenError::Unavailable)?;
            Ok(Some(control))
        }
    }
    .map_err(|_| ControlOpenError::Unavailable)?;
    Ok(store.map(|store| ControlHandle::new(store, location)))
}

#[allow(clippy::too_many_arguments)]
pub fn run(
    loaded: &ValidatedConfiguration,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    limits: &Limits,
    deadline_seconds: u64,
    http: &mut impl HttpPort,
    secrets: &mut impl SecretPort,
    clock: &mut impl Clock,
    cancellation: &impl CancellationPort,
) -> Result<(RunManifest, bool), RunFailure> {
    let settings =
        destination_config(loaded).ok_or(RunFailure::Execution("destination_invalid"))?;
    let credential =
        resolve_destination_secret(secrets, &settings.credential_reference, None, TIMEOUT)
            .map_err(|error| RunFailure::Execution(error.code()))?;
    let pin = DestinationSecretPin::new(
        "mssql-credential",
        &settings.credential_reference,
        &credential.version,
    )
    .map_err(|error| RunFailure::Execution(error.code()))?;
    let connector = Connector::new(settings, &credential.value);
    let mut store = Control::new(
        Session::new(connector.clone())?,
        &settings.target_schema,
        false,
    )?;
    store.initialize(&settings.target_schema)?;
    let policy = commit::LeasePolicy::new(
        Duration::from_secs(deadline_seconds.saturating_add(60)),
        TIMEOUT,
        Duration::from_secs(2),
        Duration::from_secs(deadline_seconds),
        TIMEOUT,
    )?;
    let expired = policy.expired_before(clock.now());
    let mut history = commit::HistoryReadContext::new(TIMEOUT, Some(cancellation));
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
        Some(PriorRun::Active) => return Err(RunFailure::Execution("pipeline_active")),
        Some(PriorRun::Terminal(_)) | None => {}
        Some(_) => return Err(RunFailure::Execution("control_state_invalid")),
    }
    commit::recover_before_run_with_history(
        &mut store,
        &loaded.pipeline_id,
        expired,
        &mut history,
    )?;
    let identity = settings
        .output_identity()
        .map_err(|_| CommitError::InvalidPreparedOutput)?;
    commit::record_external_output_schema(
        &mut store,
        &loaded.pipeline_id,
        &identity,
        &settings.schema,
        TIMEOUT,
    )?;
    commit::record_output_contract_version(
        &mut store,
        &loaded.pipeline_id,
        runnel_core::output_contract::CONTRACT_VERSION,
        TIMEOUT,
    )?;
    let streams = loaded.plan.selected_stream_descriptors();
    let resources = loaded.plan.resources();
    let buffer_limit = resources
        .memory_bytes
        .saturating_sub(2 * (resources.batch_bytes + resources.record_bytes))
        .min(
            resources
                .record_bytes
                .saturating_mul(16)
                .saturating_add(256 * 1024),
        );
    let mut sink = Staging::new(settings, connector, &streams, buffer_limit)?
        .with_window_checkpoints(
            loaded.commit_granularity == runnel_core::CommitGranularity::Window,
        );
    // A repair commits each window itself and never moves the live cursor: it stages nothing
    // between windows and reads no checkpoint of its own.
    if let Some(repair) = loaded.plan.repair() {
        sink = sink.with_repair(
            settings,
            &loaded.pipeline_id,
            repair.dedup != commit::RepairDedup::None,
            &streams,
        );
    }
    let result = loaded
        .plan
        .execute_or_resume_selected_streams_with_destination_pins(
            &mut store,
            &loaded.pipeline_id,
            run_id.to_owned(),
            attempt_id.to_owned(),
            owner,
            policy,
            cancellation,
            http,
            secrets,
            clock,
            sink,
            &loaded.remaining_execution_limits(limits),
            &loaded.resolver_secret_pins,
            None,
            &[pin],
            |control, context, cancellation| {
                if settings.reject_empty_overwrite.unwrap_or(true)
                    && context.destination_input.tables.values().any(|stage| {
                        stage.count == 0
                            && matches!(
                                stage.mode,
                                WriteMode::Overwrite | WriteMode::OverwriteDeduped
                            )
                    })
                {
                    return Err(CommittedExecutionError::Execution(
                        ExecutionError::EmptyOverwriteRejected,
                    ));
                }
                let time = control
                    .supervise_lease(context.source_completed_at, context.publisher_budget)
                    .map_err(CommittedExecutionError::Commit)?;
                let generation = control.generation();
                publish(settings, context, generation, time, cancellation)
                    .map_err(CommittedExecutionError::Commit)
            },
        );
    match result {
        Ok(()) => Ok((
            commit::materialize_run_manifest(&mut store, &loaded.pipeline_id, run_id, TIMEOUT)?,
            false,
        )),
        Err(error) => {
            let terminal = read_terminal(&mut store, &loaded.pipeline_id, run_id, attempt_id);
            let decision = recovery(terminal, attempt_id);
            match decision {
                Recovery::Committed(manifest) => return Ok((*manifest, false)),
                Recovery::Unknown
                    if matches!(
                        error,
                        CommittedExecutionError::Commit(CommitError::OutcomeUnknown)
                    ) =>
                {
                    return Err(CommitError::OutcomeUnknown.into());
                }
                _ => {}
            }
            if matches!(decision, Recovery::Absent) {
                let released = reconcile_failure(
                    &mut store,
                    &loaded.pipeline_id,
                    run_id,
                    attempt_id,
                    owner,
                    clock,
                    &error,
                )?;
                // The receipt is absent and the run is released at its own generation, so the
                // transaction that lost its connection can never commit: a definite failure, not
                // an unknown outcome.
                if released
                    && matches!(
                        error,
                        CommittedExecutionError::Commit(CommitError::OutcomeUnknown)
                    )
                {
                    return Err(CommitError::StoreFailure.into());
                }
            }
            match error {
                CommittedExecutionError::Commit(error) => Err(error.into()),
                _ => Err(RunFailure::Execution(commit::safe_execution_error(&error))),
            }
        }
    }
}

fn receipt_path(pipeline: &str, run: &str, attempt: &str) -> String {
    format!("{MSSQL_COMMIT_PREFIX}/{pipeline}/{run}/{attempt}.json")
}

fn read_terminal(
    store: &mut Control,
    pipeline: &str,
    run: &str,
    attempt: &str,
) -> Result<Option<PriorRun>, CommitError> {
    use runnel_core::commit::TerminalRecordReader;

    let path = receipt_path(pipeline, run, attempt);
    let Some(object) = store.read(&path, TIMEOUT)? else {
        return Ok(None);
    };
    let reference = object_ref(&path, object.generation, &object.bytes)?;
    let manifest = crate::receipt::MssqlTerminalRecords.run_manifest(
        &reference,
        &object.bytes,
        pipeline,
        run,
    )?;
    if manifest.attempt_id != attempt {
        return Err(CommitError::InvalidManifest);
    }
    Ok(Some(PriorRun::Terminal(Box::new(manifest))))
}

enum Recovery {
    Committed(Box<RunManifest>),
    Absent,
    Unknown,
}

fn recovery(observed: Result<Option<PriorRun>, CommitError>, attempt_id: &str) -> Recovery {
    match observed {
        Ok(Some(PriorRun::Terminal(manifest))) if manifest.attempt_id == attempt_id => {
            Recovery::Committed(manifest)
        }
        Ok(_) => Recovery::Absent,
        Err(_) => Recovery::Unknown,
    }
}

#[allow(clippy::too_many_arguments)]
fn reconcile_failure(
    store: &mut Control,
    pipeline: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    clock: &dyn Clock,
    error: &CommittedExecutionError,
) -> Result<bool, CommitError> {
    let Some(current) = store.read(&commit::pointer_path(pipeline), TIMEOUT)? else {
        return Ok(false);
    };
    commit::check_pointer_object(&current)?;
    let pointer: CommitPointer =
        serde_json::from_slice(&current.bytes).map_err(|_| CommitError::InvalidPointer)?;
    let now = clock.now();
    let Some(active) = pointer.active_run.filter(|active| {
        active.run_id == run_id
            && active.attempt_id == attempt_id
            && active.owner == owner
            && active.lease_deadline > now
    }) else {
        return Ok(false);
    };
    let mut released = false;
    match error {
        CommittedExecutionError::Commit(
            CommitError::StoreFailure | CommitError::OutcomeUnknown,
        ) => {
            commit::release_run_for_retry(
                store,
                pipeline,
                run_id,
                attempt_id,
                owner,
                active.fence,
                now,
                TIMEOUT,
            )?;
            released = true;
        }
        CommittedExecutionError::Commit(
            CommitError::InvalidPreparedOutput
            | CommitError::AppendIdentityMismatch
            | CommitError::Cancelled,
        )
        | CommittedExecutionError::Execution(_) => {
            let cancelled = matches!(
                error,
                CommittedExecutionError::Commit(CommitError::Cancelled)
                    | CommittedExecutionError::Execution(ExecutionError::Cancelled)
            );
            let (status, code) = if cancelled {
                (TerminalStatus::Cancelled, "cancelled")
            } else {
                (TerminalStatus::Failed, commit::safe_execution_error(error))
            };
            commit::finish_failed_run(
                store,
                pipeline,
                run_id,
                attempt_id,
                owner,
                active.fence,
                now,
                status,
                Some(code),
                TIMEOUT,
            )?;
            released = true;
        }
        _ => {}
    }
    Ok(released)
}

fn publish(
    settings: &crate::DestinationConfig,
    context: DestinationRunContext<'_, Staging>,
    expected_generation: u64,
    time: Duration,
    cancellation: &dyn CancellationPort,
) -> Result<(), CommitError> {
    let Staging {
        session,
        tables,
        buffer,
        ..
    } = context.destination_input;
    let mut tx = Control::new(session, &settings.target_schema, true)?;
    tx.session.deadline(time);
    tx.session.batch(
        "SET XACT_ABORT ON; SET TRANSACTION ISOLATION LEVEL READ COMMITTED; BEGIN TRANSACTION;",
        TIMEOUT,
    )?;
    // Taking the update lock in the staging session is essential. The pointer CAS,
    // receipt and table changes must all use its transaction descriptor.
    let path = commit::pointer_path(&context.pipeline_id);
    let current = tx
        .read(&path, TIMEOUT)?
        .ok_or(CommitError::InvalidPointer)?;
    commit::check_pointer_object(&current)?;
    let pointer: CommitPointer =
        serde_json::from_slice(&current.bytes).map_err(|_| CommitError::InvalidPointer)?;
    if current.generation != expected_generation || !pointer.has_valid_schema_version() {
        return Err(CommitError::ConcurrentModification);
    }
    let active = pointer
        .active_run
        .as_ref()
        .filter(|active| {
            active.run_id == context.run_id
                && active.attempt_id == context.attempt_id
                && active.owner == context.owner
                && active.fence == context.fence
        })
        .ok_or(CommitError::FencedOwner)?;
    let check = || {
        if cancellation.is_cancelled() {
            return Err(CommitError::Cancelled);
        }
        if context.clock.now() >= active.lease_deadline {
            return Err(CommitError::LeaseExpired);
        }
        Ok(())
    };
    check()?;
    let identity = settings
        .output_identity()
        .map_err(|_| CommitError::InvalidPreparedOutput)?;
    let mut outputs = Vec::new();
    for stream in &context.selected_streams {
        check()?;
        let stage = tables
            .get(&stream.source_index)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let target = ExternalTableRef {
            project: settings.database.clone(),
            dataset: settings.target_schema.clone(),
            table: stage.target.clone(),
        };
        let mut evolution = None;
        if matches!(stage.mode, WriteMode::Append | WriteMode::AppendDeduped)
            && let Some(previous) = pointer.external_streams.get(&stream.stream_key)
        {
            if previous.target != target {
                return Err(CommitError::AppendIdentityMismatch);
            }
            if previous.identity != identity {
                evolution = commit::external_evolution_proof(
                    &mut tx,
                    &context.pipeline_id,
                    &previous.identity,
                    &identity,
                    TIMEOUT,
                )?;
                if evolution.is_none() {
                    return Err(CommitError::AppendIdentityMismatch);
                }
            }
        }
        let records = stage.publish(&mut tx.session, settings, &context.pipeline_id)?;
        outputs.push(ExternalCommittedOutput {
            stream: stream.stream_key.clone(),
            source_mode: stream.source_mode,
            identity: identity.clone(),
            target,
            mode: stage.mode,
            records,
            evolution,
        });
    }
    let checkpoints = context
        .selected_streams
        .iter()
        .filter_map(|stream| {
            context
                .cursor_checkpoints
                .get(&stream.source_index)
                .filter(|_| {
                    outputs
                        .iter()
                        .any(|output| output.stream == stream.stream_key)
                })
                .map(|state| (stream.stream_key.clone(), state.clone()))
        })
        .collect();
    let report = &context.outcome.report;
    let record = MssqlCommitRecord {
        memory_estimate: Some(report.memory),
        destination_buffer_peak_bytes: Some(buffer.peak_buffered_bytes as u64),
        source_schema_observations: context
            .selected_streams
            .iter()
            .filter_map(|stream| {
                report
                    .source_schema_observations
                    .get(&stream.source_index)
                    .map(|value| (stream.stream_key.clone(), *value))
            })
            .collect(),
        schema_version: commit::POINTER_SCHEMA_VERSION,
        pipeline_id: context.pipeline_id.clone(),
        run_id: context.run_id.clone(),
        attempt_id: context.attempt_id.clone(),
        destination_identity: settings
            .commit_identity()
            .map_err(|_| CommitError::InvalidPreparedOutput)?,
        created_at: active.created_at.ok_or(CommitError::InvalidManifest)?,
        finished_at: context.clock.now(),
        manifest_inputs: active.manifest_inputs.clone(),
        cursor_boundaries: active.cursor_boundaries.clone(),
        resolved_secret_versions: active.resolved_secret_versions.clone(),
        total_records: outputs
            .iter()
            .try_fold(0_u64, |total, output| total.checked_add(output.records))
            .ok_or(CommitError::InvalidManifest)?,
        outputs,
        cursor_states: checkpoints,
        windows_remaining: report.windows_remaining,
        partition_states_evicted: report.partition_states_evicted,
    };
    let receipt_path = receipt_path(&context.pipeline_id, &context.run_id, &context.attempt_id);
    let bytes = serde_json::to_vec(&record).map_err(|_| CommitError::InvalidManifest)?;
    let generation = tx.create_immutable(&receipt_path, bytes.clone(), TIMEOUT)?;
    let reference = object_ref(&receipt_path, generation, &bytes)?;
    validate_commit_record(&record, &reference, &context.pipeline_id, &context.run_id)?;
    check()?;
    let lease_deadline = active.lease_deadline;
    commit::compare_and_swap_external_publication(
        &mut tx,
        &path,
        pointer,
        current.generation,
        &context.run_id,
        &context.attempt_id,
        &context.owner,
        context.fence,
        &record.outputs,
        &record.cursor_states,
        &reference,
        TIMEOUT,
    )?
    .ok_or(CommitError::ConcurrentModification)?;
    if cancellation.is_cancelled() {
        return Err(CommitError::Cancelled);
    }
    if context.clock.now() >= lease_deadline {
        return Err(CommitError::LeaseExpired);
    }
    tx.session
        .batch("COMMIT TRANSACTION;", TIMEOUT)
        .map_err(|_| CommitError::OutcomeUnknown)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn recovery_requires_a_readable_outcome() {
        let now = chrono::Utc::now();
        let manifest = commit::external_run_manifest(
            &commit::ExternalRecordFacts {
                schema_version: commit::POINTER_SCHEMA_VERSION,
                pipeline_id: "pipeline",
                run_id: "run",
                attempt_id: "attempt",
                created_at: now,
                finished_at: now,
                manifest_inputs: &commit::ManifestInputs::default(),
                cursor_boundaries: &Default::default(),
                resolved_secret_versions: &Default::default(),
                outputs: &[],
                source_schema_observations: &Default::default(),
                total_records: 0,
            },
            commit::ExternalRunExtras {
                memory_estimate: None,
                destination_buffer_peak_bytes: None,
                windows_remaining: false,
                partition_states_evicted: 0,
            },
        );
        assert!(matches!(
            recovery(
                Ok(Some(PriorRun::Terminal(Box::new(manifest.clone())))),
                "attempt"
            ),
            Recovery::Committed(_)
        ));
        assert!(matches!(
            recovery(
                Ok(Some(PriorRun::Terminal(Box::new(manifest)))),
                "older-attempt"
            ),
            Recovery::Absent
        ));
        assert!(matches!(recovery(Ok(None), "attempt"), Recovery::Absent));
        assert!(matches!(
            recovery(Ok(Some(PriorRun::Active)), "attempt"),
            Recovery::Absent
        ));
        assert!(matches!(
            recovery(Err(CommitError::StoreFailure), "attempt"),
            Recovery::Unknown
        ));
    }
}
