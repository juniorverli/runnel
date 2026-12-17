//! Local DuckDB run orchestration using the shared fenced source coordinator.

use crate::{DuckDbControlStore, DuckDbPublishReceipt, destination_config};
use runnel_core::commit::{
    CommitControlPort, CommitError, CommitPointer, EvolutionProof, ExternalTableRef, PriorRun,
    RunFailure, TerminalStatus, WriteMode, compare_and_swap_external_publication,
    external_evolution_proof, finish_failed_run, materialize_run_manifest,
    record_external_output_schema, release_run_for_retry, safe_commit_error, safe_execution_error,
};
use runnel_core::execution::{
    CancellationPort, Clock, CommittedExecutionError, ExecutionError, HttpPort, Limits, SecretPort,
};
use std::{collections::BTreeMap, time::Duration};

/// Lease policy for a local DuckDB run. DuckDB publishes through one local
/// writer and does not renew the lease while it runs, so the TTL covers the whole
/// run deadline plus a minute for the final commit.
pub fn duckdb_run_lease_policy(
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

/// Execute one source run and publish its DuckDB tables through the shared
/// commit pointer. Terminal rows, data, and cursor checkpoints are first
/// written atomically to DuckDB; the registered terminal reader reconciles a
/// process exit between that transaction and pointer publication.
#[allow(clippy::too_many_arguments)]
pub fn run_duckdb_with_ports(
    loaded: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    limits: &Limits,
    control: &mut DuckDbControlStore,
    http: &mut impl HttpPort,
    secrets: &mut impl SecretPort,
    clock: &mut impl Clock,
    cancellation: &impl CancellationPort,
    lease_policy: runnel_core::commit::LeasePolicy,
) -> Result<(runnel_core::commit::RunManifest, bool), RunFailure> {
    let result = run_unnoted(
        loaded,
        run_id,
        attempt_id,
        owner,
        limits,
        control,
        http,
        secrets,
        clock,
        cancellation,
        lease_policy,
    );
    // A step noted where it happened is kept; this note names the step of a failure that left
    // without one.
    if let Err(failure) = &result {
        crate::refusal::note_failure(failure);
    }
    result
}

/// The run of [`run_duckdb_with_ports`], before a failure is noted under its step.
#[allow(clippy::too_many_arguments)]
fn run_unnoted(
    loaded: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    limits: &Limits,
    control: &mut DuckDbControlStore,
    http: &mut impl HttpPort,
    secrets: &mut impl SecretPort,
    clock: &mut impl Clock,
    cancellation: &impl CancellationPort,
    lease_policy: runnel_core::commit::LeasePolicy,
) -> Result<(runnel_core::commit::RunManifest, bool), RunFailure> {
    if loaded.destination_type != "duckdb" {
        return Err(RunFailure::Execution("destination_adapter_unavailable"));
    }
    if !lease_policy.covers_run_deadline() {
        return Err(RunFailure::Execution("lease_policy_invalid"));
    }
    let config = destination_config(loaded)
        .cloned()
        .ok_or(RunFailure::Execution("destination_invalid"))?;
    // Before any statement of the run, so the engine never works under its defaults.
    control
        .apply_resources(&config.resources)
        .map_err(|_| RunFailure::Execution("destination_invalid"))?;

    // A lease held by another instance counts as expired only past the tolerated clock skew.
    let expired_before = lease_policy.expired_before(clock.now());
    let mut history =
        runnel_core::commit::HistoryReadContext::new(Duration::from_secs(10), Some(cancellation));
    match runnel_core::commit::prior_terminal_with_history(
        control,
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
        control,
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
    let destination_identity = config
        .commit_identity()
        .map_err(|_| RunFailure::Execution("destination_invalid"))?;
    // The schema document is recorded before any run writes under it, so a later run
    // that only adds optional columns can show that it continues this view.
    let identity = config
        .output_identity()
        .map_err(|_| RunFailure::Execution("destination_invalid"))?;
    record_external_output_schema(
        control,
        &loaded.pipeline_id,
        &identity,
        &config.schema,
        Duration::from_secs(10),
    )?;
    let mut sink = control
        .record_sink(streams)
        .map_err(|_| RunFailure::Adapter)?
        .with_required_primary_keys(config.deduplicates());
    if config.deduplicates() {
        sink = sink.with_required_cursors(&config.schema);
    }
    // A repair commits each window itself, and never moves the live cursor: it keeps no staging
    // across runs and reads no checkpoint of its own.
    let repair = loaded.plan.repair().cloned();
    if let Some(repair) = &repair {
        sink = sink.with_repair_commits(config.clone(), &loaded.pipeline_id);
        if repair.dedup != runnel_core::commit::RepairDedup::None {
            sink = sink.with_required_primary_keys(true);
        }
    } else if loaded.commit_granularity == runnel_core::CommitGranularity::Window {
        // Checkpoints advance the views before the final publication, so their proofs are
        // read here, from the pointer as the run starts.
        let proofs = pointer_continuation_proofs(
            control,
            &loaded.pipeline_id,
            &config,
            &loaded.plan.selected_stream_descriptors(),
        )?;
        sink = sink
            .with_evolutions(proofs)
            .with_checkpoint_commits(config.clone(), &loaded.pipeline_id);
    }
    // A completed extraction of this run_id whose publication failed is reused
    // when its digest verifies; otherwise the run extracts again.
    let resumed = if repair.is_some() {
        None
    } else {
        sink.resume_staging(run_id, &destination_identity)
            .map_err(|error| {
                crate::refusal::note(&error);
                RunFailure::Adapter
            })?
    };
    let resume = resumed
        .as_ref()
        .map(|staging| staging.cursor_checkpoints.clone());
    // Set once the extraction is durable: a publication failure then releases
    // the run for retry instead of recording a terminal failure.
    let mut release_for_retry = false;
    // Why the publication failed, when it did; only a transient storage failure
    // is worth retrying from the staging.
    let mut publish_failure = String::new();
    // A checkpointed run already keeps its finished intervals and resumes from
    // the committed cursor, so it keeps no staging of its own.
    let checkpointed =
        repair.is_some() || loaded.commit_granularity == runnel_core::CommitGranularity::Window;
    let execution = loaded.plan.execute_or_resume_selected_streams(
        control,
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
        resume,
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
            if pointer_object.generation != control.generation()
                || !pointer.has_valid_schema_version()
            {
                return Err(CommittedExecutionError::Commit(
                    CommitError::ConcurrentModification,
                ));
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
                .cloned()
                .ok_or(CommittedExecutionError::Commit(CommitError::FencedOwner))?;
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
            let proofs = continuation_proofs(control, &pipeline_id, &pointer, &config, &streams)
                .map_err(CommittedExecutionError::Commit)?;
            validate_append_targets(&pointer, &config, &streams, &proofs)
                .map_err(CommittedExecutionError::Commit)?;
            // The publication retypes the columns of a widening the policy approved.
            let staged = staged.with_evolutions(proofs.clone());
            // A table written before the output contract has another layout and another
            // identity: it is refused with the same diagnostic as a changed identity.
            if staged.has_outdated_table(&config).map_err(|error| {
                crate::refusal::note(&error);
                CommittedExecutionError::Execution(ExecutionError::Sink)
            })? {
                return Err(CommittedExecutionError::Commit(
                    CommitError::AppendIdentityMismatch,
                ));
            }
            if !checkpointed {
                staged.discard_other_staging(&run_id).map_err(|error| {
                    crate::refusal::note(&error);
                    CommittedExecutionError::Execution(ExecutionError::Sink)
                })?;
                match &resumed {
                    Some(staging) if staging.cursor_boundaries != active.cursor_boundaries => {
                        // Committed state moved since the extraction; reusing its
                        // cursor would publish against newer state.
                        release_for_retry = true;
                        publish_failure = "database_staging_stale".to_owned();
                        crate::refusal::note(&publish_failure);
                        staged.discard_staging(&run_id).map_err(|error| {
                            crate::refusal::note(&error);
                            CommittedExecutionError::Execution(ExecutionError::Sink)
                        })?;
                        return Err(CommittedExecutionError::Execution(ExecutionError::Sink));
                    }
                    Some(_) => {}
                    None => staged
                        .persist_staging(
                            &run_id,
                            &destination_identity,
                            &active.cursor_boundaries,
                            &checkpoints,
                        )
                        .map_err(|error| {
                            crate::refusal::note(&error);
                            CommittedExecutionError::Execution(ExecutionError::Sink)
                        })?,
                }
                release_for_retry = true;
            }
            let mut receipt = staged
                .publish(
                    &config,
                    &pipeline_id,
                    &active,
                    &checkpoints,
                    limits,
                    cancellation,
                    clock,
                    publication_started_elapsed,
                    publication_timeout,
                )
                .inspect_err(|error| {
                    publish_failure.clone_from(error);
                    crate::refusal::note(error);
                })
                .map_err(|error| match error.as_str() {
                    "cancelled" => CommittedExecutionError::Execution(ExecutionError::Cancelled),
                    "lease_expired" => CommittedExecutionError::Commit(CommitError::LeaseExpired),
                    _ => CommittedExecutionError::Execution(ExecutionError::Sink),
                })?;
            // The proofs are not persisted with the record; the publication carries them.
            attach_proofs(&mut receipt, &proofs);
            publish_receipt(
                control,
                &pipeline_id,
                &run_id,
                &attempt_id,
                &owner,
                fence,
                clock,
                &receipt,
            )?;
            Ok(receipt)
        },
    );

    match execution {
        Ok(_) => {
            let manifest = materialize_run_manifest(
                control,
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
            if let Ok(Some(PriorRun::Terminal(manifest))) =
                runnel_core::commit::prior_terminal_snapshot(control, &loaded.pipeline_id, run_id)
                // An earlier attempt's expired outcome is not this attempt's result.
                && !(runnel_core::commit::ended_by_expiry(&manifest)
                    && manifest.attempt_id != attempt_id)
            {
                return Ok((*manifest, false));
            }
            if let Some(mut receipt) = crate::read_durable_receipt(
                control,
                &loaded.pipeline_id,
                run_id,
                attempt_id,
                Duration::from_secs(10),
            )? {
                let pointer_path = runnel_core::commit::pointer_path(&loaded.pipeline_id);
                if let Some(pointer_object) =
                    control.read(&pointer_path, Duration::from_secs(10))?
                {
                    if !runnel_core::commit::pointer_bytes_ok(
                        pointer_object.generation,
                        pointer_object.bytes.len(),
                    ) {
                        return Err(RunFailure::Execution("control_state_invalid"));
                    }
                    let pointer: CommitPointer = serde_json::from_slice(&pointer_object.bytes)
                        .map_err(|_| RunFailure::Execution("control_state_invalid"))?;
                    if !pointer.has_valid_schema_version() {
                        return Err(RunFailure::Execution("control_state_invalid"));
                    }
                    if let Some(active) = pointer
                        .active_run
                        .as_ref()
                        .filter(|active| {
                            active.run_id == run_id
                                && active.attempt_id == attempt_id
                                && active.owner == owner
                        })
                        .cloned()
                    {
                        let destination_identity = config
                            .commit_identity()
                            .map_err(|_| RunFailure::Execution("destination_invalid"))?;
                        if receipt.record.destination_identity != destination_identity
                            || receipt.record.manifest_inputs != active.manifest_inputs
                            || receipt.record.cursor_boundaries != active.cursor_boundaries
                            || receipt.record.resolved_secret_versions
                                != active.resolved_secret_versions
                            || active.created_at != Some(receipt.record.created_at)
                            || receipt.record.outputs.iter().any(|output| {
                                output.target.project != "local"
                                    || output.target.dataset != config.table_prefix
                                    || output.target.table != config.table_name(&output.stream)
                            })
                        {
                            return Err(RunFailure::Execution("control_state_invalid"));
                        }
                        // The receipt's proofs are re-derived from the pointer as it stands now.
                        let proofs = continuation_proofs(
                            control,
                            &loaded.pipeline_id,
                            &pointer,
                            &config,
                            &loaded.plan.selected_stream_descriptors(),
                        )?;
                        attach_proofs(&mut receipt, &proofs);
                        publish_receipt(
                            control,
                            &loaded.pipeline_id,
                            run_id,
                            attempt_id,
                            owner,
                            active.fence,
                            clock,
                            &receipt,
                        )
                        .map_err(|error| {
                            let code = match &error {
                                CommittedExecutionError::Execution(_) => {
                                    safe_execution_error(&error)
                                }
                                CommittedExecutionError::Commit(commit) => {
                                    safe_commit_error(commit)
                                }
                            };
                            RunFailure::Execution(code)
                        })?;
                        let manifest = materialize_run_manifest(
                            control,
                            &loaded.pipeline_id,
                            run_id,
                            Duration::from_secs(10),
                        )?;
                        if manifest.status == TerminalStatus::Succeeded {
                            return Ok((manifest, false));
                        }
                        return Err(RunFailure::OutcomeMismatch);
                    }
                }
            } else if let Some((status, code)) = match &error {
                CommittedExecutionError::Execution(ExecutionError::Cancelled) => {
                    Some((TerminalStatus::Cancelled, "cancelled"))
                }
                CommittedExecutionError::Execution(_) => {
                    Some((TerminalStatus::Failed, "execution_failed"))
                }
                CommittedExecutionError::Commit(
                    CommitError::AppendIdentityMismatch
                    | CommitError::InvalidPreparedOutput
                    | CommitError::LeaseExpired,
                ) => Some((TerminalStatus::Failed, "commit_failed")),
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
                    if release_for_retry
                        && status != TerminalStatus::Cancelled
                        && (publish_failure.starts_with("database_")
                            || publish_failure == "run_identity_write_failed")
                    {
                        release_run_for_retry(
                            control,
                            &loaded.pipeline_id,
                            run_id,
                            attempt_id,
                            owner,
                            active.fence,
                            clock.now(),
                            Duration::from_secs(10),
                        )?;
                    } else {
                        finish_failed_run(
                            control,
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
    config: &crate::DestinationConfig,
    stream: &runnel_core::execution::SelectedStreamDescriptor,
) -> Result<bool, CommitError> {
    let mode = config
        .mode_for_source(stream.source_mode)
        .map_err(|_| CommitError::InvalidPreparedOutput)?;
    Ok(matches!(mode, WriteMode::Append | WriteMode::AppendDeduped))
}

/// The proof, per stream, that this run's identity continues the view the pointer holds under
/// another identity. A table outlives an overwrite, so a change of its columns (an added column,
/// a widening the policy approved) is carried in every mode. A change the core cannot show
/// continues the view gets no proof, and [`validate_append_targets`] refuses it for an append.
fn continuation_proofs(
    control: &mut impl CommitControlPort,
    pipeline_id: &str,
    pointer: &CommitPointer,
    config: &crate::DestinationConfig,
    streams: &[runnel_core::execution::SelectedStreamDescriptor],
) -> Result<BTreeMap<String, EvolutionProof>, CommitError> {
    let identity = config
        .output_identity()
        .map_err(|_| CommitError::InvalidPreparedOutput)?;
    let mut proofs = BTreeMap::new();
    for stream in streams {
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

/// [`continuation_proofs`] for the pointer as it stands before the run. An absent or
/// unreadable pointer continues nothing; the publication refuses what it cannot continue.
fn pointer_continuation_proofs(
    control: &mut impl CommitControlPort,
    pipeline_id: &str,
    config: &crate::DestinationConfig,
    streams: &[runnel_core::execution::SelectedStreamDescriptor],
) -> Result<BTreeMap<String, EvolutionProof>, CommitError> {
    let pointer_path = runnel_core::commit::pointer_path(pipeline_id);
    let Some(object) = control.read(&pointer_path, Duration::from_secs(10))? else {
        return Ok(BTreeMap::new());
    };
    if runnel_core::commit::check_pointer_object(&object).is_err() {
        return Ok(BTreeMap::new());
    }
    let Ok(pointer) = serde_json::from_slice::<CommitPointer>(&object.bytes) else {
        return Ok(BTreeMap::new());
    };
    if !pointer.has_valid_schema_version() {
        return Ok(BTreeMap::new());
    }
    continuation_proofs(control, pipeline_id, &pointer, config, streams)
}

/// Carry the proofs on the receipt's records, which hold the outputs the pointer publishes.
fn attach_proofs(receipt: &mut DuckDbPublishReceipt, proofs: &BTreeMap<String, EvolutionProof>) {
    for output in &mut receipt.record.outputs {
        output.evolution = proofs.get(&output.stream).cloned();
    }
}

/// Refuse an append whose identity the pointer's view does not hold, unless the proof for
/// its stream continues that view. The target must match in every case.
fn validate_append_targets(
    pointer: &CommitPointer,
    config: &crate::DestinationConfig,
    streams: &[runnel_core::execution::SelectedStreamDescriptor],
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
            project: "local".to_owned(),
            dataset: config.table_prefix.clone(),
            table: config.table_name(&stream.stream_key),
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

#[allow(clippy::too_many_arguments)]
fn publish_receipt(
    control: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    clock: &dyn Clock,
    receipt: &DuckDbPublishReceipt,
) -> Result<(), CommittedExecutionError> {
    let pointer_path = runnel_core::commit::pointer_path(pipeline_id);
    for _ in 0..8 {
        let now = clock.now();
        let current = control
            .read(&pointer_path, Duration::from_secs(10))
            .map_err(CommittedExecutionError::Commit)?
            .ok_or(CommittedExecutionError::Commit(CommitError::InvalidPointer))?;
        runnel_core::commit::check_pointer_object(&current)
            .map_err(CommittedExecutionError::Commit)?;
        let pointer: CommitPointer = serde_json::from_slice(&current.bytes)
            .map_err(|_| CommittedExecutionError::Commit(CommitError::InvalidPointer))?;
        if !pointer.has_valid_schema_version() {
            return Err(CommittedExecutionError::Commit(CommitError::InvalidPointer));
        }
        if pointer
            .terminal_outcomes
            .iter()
            .any(|reference| reference.path == receipt.terminal_record.path)
        {
            return Ok(());
        }
        let active = pointer
            .active_run
            .as_ref()
            .filter(|active| {
                active.run_id == run_id
                    && active.attempt_id == attempt_id
                    && active.owner == owner
                    && active.fence == fence
            })
            .ok_or(CommittedExecutionError::Commit(CommitError::FencedOwner))?;
        if active.lease_deadline <= now {
            return Err(CommittedExecutionError::Commit(CommitError::LeaseExpired));
        }
        match compare_and_swap_external_publication(
            control,
            &pointer_path,
            pointer,
            current.generation,
            run_id,
            attempt_id,
            owner,
            fence,
            &receipt.record.outputs,
            &receipt.record.cursor_states,
            &receipt.terminal_record,
            Duration::from_secs(10),
        )
        .map_err(CommittedExecutionError::Commit)?
        {
            Some(_) => return Ok(()),
            None => continue,
        }
    }
    Err(CommittedExecutionError::Commit(
        CommitError::ConcurrentModification,
    ))
}

#[cfg(test)]
#[path = "../tests/unit/run/pointer_tests.rs"]
mod pointer_tests;
