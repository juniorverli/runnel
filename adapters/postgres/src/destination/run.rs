//! One PostgreSQL run: claim the pipeline's lease, stage the source's pages, publish them in one
//! transaction, and report the run's manifest.
//!
//! The destination keeps no staging between processes. A run that fails before its transaction
//! committed leaves the destination exactly as it was and is recorded as failed, and the next run
//! extracts again. A run whose commit answer was lost is decided by its terminal record (see
//! [`super::publish`]), never by guessing.
use super::config::{DESTINATION_TYPE, DestinationConfig, destination_config};
use super::control::{OpenError, PgControlStore};
use super::publish::Attempt;
use runnel_core::commit::{
    CommitControlPort, CommitError, CommitPointer, EvolutionProof, ExternalTableRef, PriorRun,
    RunFailure, TerminalStatus, WriteMode, external_evolution_proof, finish_failed_run,
    materialize_run_manifest, record_external_output_schema, safe_commit_error,
    safe_execution_error,
};
use runnel_core::execution::{
    CancellationPort, Clock, CommittedExecutionError, DestinationSecretPin, ExecutionError,
    HttpPort, Limits, SecretPort, SelectedStreamDescriptor, resolve_destination_secret,
};
use std::collections::BTreeMap;
use std::time::Duration;

/// The key under which the resolved password version is pinned in the run's records.
const PASSWORD_PIN_KEY: &str = "destination-password";

/// Lease policy for a PostgreSQL run. The lease is not renewed during the publication
/// transaction, so the lease covers the whole run deadline plus a minute for the commit.
///
/// # Errors
/// [`CommitError::InvalidLeasePolicy`] when the deadline cannot be covered.
pub fn postgres_run_lease_policy(
    run_deadline_seconds: u64,
) -> Result<runnel_core::commit::LeasePolicy, CommitError> {
    runnel_core::commit::LeasePolicy::new(
        Duration::from_secs(run_deadline_seconds.saturating_add(60)),
        Duration::from_secs(10),
        Duration::from_secs(2),
        Duration::from_secs(run_deadline_seconds),
        Duration::from_secs(10),
    )
}

/// Execute one source run and publish its PostgreSQL tables through the shared commit pointer.
/// Returns the run's manifest and whether it was an earlier outcome of the same `run_id`.
///
/// # Errors
/// A [`RunFailure`] with a safe code. `commit_outcome_unknown` means the commit was sent and
/// neither its answer nor the record of the run could be read afterwards.
#[allow(clippy::too_many_arguments)]
pub fn run_postgres_with_ports(
    loaded: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    limits: &Limits,
    http: &mut impl HttpPort,
    secrets: &mut impl SecretPort,
    clock: &mut impl Clock,
    cancellation: &impl CancellationPort,
    lease_policy: runnel_core::commit::LeasePolicy,
) -> Result<(runnel_core::commit::RunManifest, bool), RunFailure> {
    if loaded.destination_type != DESTINATION_TYPE {
        return Err(RunFailure::Execution("destination_adapter_unavailable"));
    }
    if !lease_policy.covers_run_deadline() {
        return Err(RunFailure::Execution("lease_policy_invalid"));
    }
    let config = destination_config(loaded)
        .cloned()
        .ok_or(RunFailure::Execution("destination_invalid"))?;
    // The password is resolved before anything connects. Its version is pinned in the run's
    // records; its value lives only in the connector.
    let secret = resolve_destination_secret(
        secrets,
        &config.password_secret,
        None,
        Duration::from_secs(10),
    )
    .map_err(|error| {
        RunFailure::Execution(safe_execution_error(&CommittedExecutionError::Execution(
            error,
        )))
    })?;
    let pin = DestinationSecretPin::new(PASSWORD_PIN_KEY, &config.password_secret, &secret.version)
        .map_err(|error| {
            RunFailure::Execution(safe_execution_error(&CommittedExecutionError::Execution(
                error,
            )))
        })?;
    let mut control = PgControlStore::connect(&config, &secret.value).map_err(|error| {
        RunFailure::Execution(match error {
            OpenError::Connect => "destination_connection_failed",
            OpenError::ControlTable => "destination_control_unavailable",
        })
    })?;
    drop(secret);

    let expired_before = lease_policy.expired_before(clock.now());
    let mut history =
        runnel_core::commit::HistoryReadContext::new(Duration::from_secs(10), Some(cancellation));
    match runnel_core::commit::prior_terminal_with_history(
        &mut control,
        &loaded.pipeline_id,
        run_id,
        expired_before,
        &mut history,
    )? {
        // A run whose instance stopped before its end is run again, as a new attempt.
        Some(PriorRun::Terminal(manifest)) if !runnel_core::commit::ended_by_expiry(&manifest) => {
            return Ok((*manifest, true));
        }
        Some(PriorRun::Terminal(_)) => {}
        Some(PriorRun::Active) => return Err(RunFailure::Execution("pipeline_active")),
        Some(_) => return Err(RunFailure::Execution("control_state_invalid")),
        None => {}
    }
    runnel_core::commit::recover_before_run_with_history(
        &mut control,
        &loaded.pipeline_id,
        expired_before,
        &mut history,
    )?;

    let streams = loaded
        .plan
        .selected_stream_descriptors()
        .into_iter()
        .map(|stream| {
            (
                stream.source_index,
                stream.stream_key,
                stream.source_mode,
                stream.primary_key_paths,
                stream.cursor_field,
            )
        })
        .collect::<Vec<_>>();
    let identity = config
        .output_identity()
        .map_err(|_| RunFailure::Execution("destination_invalid"))?;
    // The schema document is recorded before any run writes under it, so a later run that only
    // adds optional columns can show that it continues this view.
    record_external_output_schema(
        &mut control,
        &loaded.pipeline_id,
        &identity,
        &config.schema,
        Duration::from_secs(10),
    )?;
    runnel_core::commit::record_output_contract_version(
        &mut control,
        &loaded.pipeline_id,
        runnel_core::output_contract::CONTRACT_VERSION,
        Duration::from_secs(10),
    )?;
    let mut sink = control
        .record_sink(&config, streams)
        .map_err(|_| RunFailure::Adapter)?
        .with_window_checkpoints(
            loaded.commit_granularity == runnel_core::CommitGranularity::Window,
        );
    // A repair commits each window itself and never moves the live cursor: it stages nothing
    // between windows and reads no checkpoint of its own.
    if let Some(repair) = loaded.plan.repair() {
        sink = sink.with_repair_commits(config.clone(), &loaded.pipeline_id);
        if repair.dedup != runnel_core::commit::RepairDedup::None {
            sink = sink.with_required_primary_keys(true);
        }
    }

    let execution = loaded
        .plan
        .execute_or_resume_selected_streams_with_destination_pins(
            &mut control,
            &loaded.pipeline_id,
            run_id.to_owned(),
            attempt_id.to_owned(),
            owner,
            lease_policy,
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
                if cancellation.is_cancelled() {
                    control
                        .finish_failed(
                            context.source_completed_at,
                            TerminalStatus::Cancelled,
                            "cancelled",
                        )
                        .map_err(CommittedExecutionError::Commit)?;
                    return Err(CommittedExecutionError::Execution(
                        ExecutionError::Cancelled,
                    ));
                }
                let publication_started_elapsed = context.clock.elapsed();
                let publication_timeout = control
                    .supervise_lease(context.source_completed_at, context.publisher_budget)
                    .map_err(CommittedExecutionError::Commit)?;
                let pointer_path = runnel_core::commit::pointer_path(&context.pipeline_id);
                let pointer_object = control
                    .read(&pointer_path, Duration::from_secs(10))
                    .map_err(CommittedExecutionError::Commit)?
                    .ok_or(CommittedExecutionError::Commit(CommitError::InvalidPointer))?;
                runnel_core::commit::check_pointer_object(&pointer_object)
                    .map_err(CommittedExecutionError::Commit)?;
                let pointer: CommitPointer = serde_json::from_slice(&pointer_object.bytes)
                    .map_err(|_| CommittedExecutionError::Commit(CommitError::InvalidPointer))?;
                if !pointer.has_valid_schema_version() {
                    return Err(CommittedExecutionError::Commit(CommitError::InvalidPointer));
                }
                let pipeline_id = context.pipeline_id.clone();
                let run_id = context.run_id.clone();
                let attempt_id = context.attempt_id.clone();
                let owner = context.owner.clone();
                let fence = context.fence;
                let checkpoints = context.cursor_checkpoints.clone();
                let clock = &*context.clock;
                let staged = context
                    .destination_input
                    .with_memory_estimate(context.outcome.report.memory);
                let streams = loaded.plan.selected_stream_descriptors();
                let proofs =
                    continuation_proofs(control, &pipeline_id, &pointer, &config, &streams)
                        .map_err(CommittedExecutionError::Commit)?;
                validate_append_targets(&pointer, &config, &streams, &proofs)
                    .map_err(CommittedExecutionError::Commit)?;
                let attempt = Attempt {
                    run_id: &run_id,
                    attempt_id: &attempt_id,
                    owner: &owner,
                    fence,
                };
                // The pointer advances inside the publication transaction, so nothing is left to
                // do afterwards but report.
                staged
                    .publish(
                        &config,
                        &pipeline_id,
                        &attempt,
                        &checkpoints,
                        &proofs,
                        cancellation,
                        clock,
                        publication_started_elapsed,
                        publication_timeout,
                    )
                    .map_err(|code| {
                        super::refusal::note(code);
                        match code {
                            "cancelled" => {
                                CommittedExecutionError::Execution(ExecutionError::Cancelled)
                            }
                            "empty_overwrite_rejected" => CommittedExecutionError::Execution(
                                ExecutionError::EmptyOverwriteRejected,
                            ),
                            "lease_expired" => {
                                CommittedExecutionError::Commit(CommitError::LeaseExpired)
                            }
                            "lease_lost" => {
                                CommittedExecutionError::Commit(CommitError::FencedOwner)
                            }
                            "append_identity_mismatch" => {
                                CommittedExecutionError::Commit(CommitError::AppendIdentityMismatch)
                            }
                            "commit_outcome_unknown" => {
                                CommittedExecutionError::Commit(CommitError::OutcomeUnknown)
                            }
                            _ => CommittedExecutionError::Execution(ExecutionError::Sink),
                        }
                    })
            },
        );

    match execution {
        Ok(_) => {
            let manifest = materialize_run_manifest(
                &mut control,
                &loaded.pipeline_id,
                run_id,
                Duration::from_secs(10),
            )?;
            if manifest.status != TerminalStatus::Succeeded {
                return Err(RunFailure::OutcomeMismatch);
            }
            Ok((manifest, false))
        }
        Err(CommittedExecutionError::Commit(error @ CommitError::HistoryRead(_))) => {
            Err(error.into())
        }
        Err(error) => {
            // The commit may have landed whatever the error says: the pointer is the authority.
            if let Ok(Some(PriorRun::Terminal(manifest))) =
                runnel_core::commit::prior_terminal_snapshot(
                    &mut control,
                    &loaded.pipeline_id,
                    run_id,
                )
                && !(runnel_core::commit::ended_by_expiry(&manifest)
                    && manifest.attempt_id != attempt_id)
            {
                return Ok((*manifest, false));
            }
            if let Some((status, code)) = match &error {
                CommittedExecutionError::Execution(ExecutionError::Cancelled) => {
                    Some((TerminalStatus::Cancelled, "cancelled"))
                }
                CommittedExecutionError::Execution(ExecutionError::EmptyOverwriteRejected) => {
                    Some((TerminalStatus::Failed, "empty_overwrite_rejected"))
                }
                CommittedExecutionError::Execution(_) => {
                    Some((TerminalStatus::Failed, "execution_failed"))
                }
                CommittedExecutionError::Commit(
                    CommitError::AppendIdentityMismatch
                    | CommitError::InvalidPreparedOutput
                    | CommitError::LeaseExpired,
                ) => Some((TerminalStatus::Failed, "commit_failed")),
                // An unknown outcome is left unrecorded: the next run reads the pointer first.
                CommittedExecutionError::Commit(_) => None,
            } {
                let pointer_path = runnel_core::commit::pointer_path(&loaded.pipeline_id);
                if let Some(pointer_object) =
                    control.read(&pointer_path, Duration::from_secs(10))?
                    && runnel_core::commit::pointer_bytes_ok(
                        pointer_object.generation,
                        pointer_object.bytes.len(),
                    )
                    && let Ok(pointer) =
                        serde_json::from_slice::<CommitPointer>(&pointer_object.bytes)
                    && pointer.has_valid_schema_version()
                    && let Some(active) = pointer.active_run.as_ref().filter(|active| {
                        active.run_id == run_id
                            && active.attempt_id == attempt_id
                            && active.owner == owner
                            && active.lease_deadline > clock.now()
                    })
                {
                    finish_failed_run(
                        &mut control,
                        &loaded.pipeline_id,
                        run_id,
                        attempt_id,
                        owner,
                        active.fence,
                        clock.now(),
                        status,
                        Some(code),
                        Duration::from_secs(10),
                    )?;
                }
            }
            let code = match &error {
                CommittedExecutionError::Execution(_) => safe_execution_error(&error),
                CommittedExecutionError::Commit(error) => safe_commit_error(error),
            };
            Err(RunFailure::Execution(code))
        }
    }
}

/// Whether a stream of this run appends into its table.
fn appends(
    config: &DestinationConfig,
    stream: &SelectedStreamDescriptor,
) -> Result<bool, CommitError> {
    let mode = config
        .mode_for_source(stream.source_mode)
        .map_err(|_| CommitError::InvalidPreparedOutput)?;
    Ok(matches!(mode, WriteMode::Append | WriteMode::AppendDeduped))
}

/// The proof, per stream, that this run's identity continues the view the pointer holds
/// under another identity. A change the core cannot show additive gets no proof, and
/// [`validate_append_targets`] refuses it.
fn continuation_proofs(
    control: &mut impl CommitControlPort,
    pipeline_id: &str,
    pointer: &CommitPointer,
    config: &DestinationConfig,
    streams: &[SelectedStreamDescriptor],
) -> Result<BTreeMap<String, EvolutionProof>, CommitError> {
    let identity = config
        .output_identity()
        .map_err(|_| CommitError::InvalidPreparedOutput)?;
    let mut proofs = BTreeMap::new();
    for stream in streams {
        // A table outlives an overwrite, so a change of its columns is carried in every mode.
        let Some(view) = pointer.external_streams.get(&stream.stream_key) else {
            continue;
        };
        if view.identity == identity {
            continue;
        }
        if let Some(proof) = external_evolution_proof(
            control,
            pipeline_id,
            &view.identity,
            &identity,
            Duration::from_secs(10),
        )? {
            proofs.insert(stream.stream_key.clone(), proof);
        }
    }
    Ok(proofs)
}

/// Refuse an append whose identity the pointer's view does not hold, unless the proof for its
/// stream continues that view. The target must match in every case.
fn validate_append_targets(
    pointer: &CommitPointer,
    config: &DestinationConfig,
    streams: &[SelectedStreamDescriptor],
    proofs: &BTreeMap<String, EvolutionProof>,
) -> Result<(), CommitError> {
    let identity = config
        .output_identity()
        .map_err(|_| CommitError::InvalidPreparedOutput)?;
    for stream in streams {
        if !appends(config, stream)? {
            continue;
        }
        if pointer
            .streams
            .get(&stream.stream_key)
            .is_some_and(|previous| previous.identity != identity)
        {
            return Err(CommitError::AppendIdentityMismatch);
        }
        let target = ExternalTableRef {
            project: config.database.clone(),
            dataset: config.target_schema.clone(),
            table: config
                .table_name(&stream.stream_key)
                .map_err(|_| CommitError::InvalidPreparedOutput)?,
        };
        if let Some(previous) = pointer.external_streams.get(&stream.stream_key) {
            let continues = previous.identity == identity
                || proofs.get(&stream.stream_key).is_some_and(|proof| {
                    proof.from() == &previous.identity && proof.to() == &identity
                });
            if !continues || previous.target != target {
                return Err(CommitError::AppendIdentityMismatch);
            }
        }
    }
    Ok(())
}
