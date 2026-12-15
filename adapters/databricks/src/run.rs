//! One run through the Databricks destination: recover what an earlier attempt left, stage the
//! extracted files, then publish them through the commit pointer.

use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

use runnel_core::ValidatedConfiguration;
use runnel_core::commit::POINTER_SCHEMA_VERSION;
use runnel_core::commit::{
    ActiveRun, CommitControlPort, CommitError, CommitPointer, ExternalCommittedOutput,
    ExternalTableRef, HistoryReadContext, LeasePolicy, PriorRun, RunFailure, RunManifest,
    TerminalStatus, WriteMode, check_pointer_object, ended_by_expiry, pointer_path,
    prior_terminal_with_history, record_external_output_schema, recover_before_run_with_history,
    safe_execution_error, terminal_finished_at,
};
use runnel_core::destinations::LoadedDestination;
use runnel_core::destinations::signals;
use runnel_core::execution::{
    CancellationPort, Clock, CommittedExecutionError, ExecutionError, HttpPort, Limits, ObjectPort,
    SecretPort, SelectedStreamDescriptor,
};

use crate::auth::connect;
use crate::control::{Config, DESTINATION_TYPE};
use crate::publication::{Intent, Publisher, StreamLoad};
use crate::receipt::{self, IO, Receipt};
use crate::staging;

/// The lease of a Databricks run. It lasts the whole run deadline plus a minute, so no lease
/// renewal happens during the publication.
pub fn databricks_run_lease_policy(run_deadline_seconds: u64) -> Result<LeasePolicy, CommitError> {
    LeasePolicy::new(
        Duration::from_secs(run_deadline_seconds.saturating_add(60)),
        IO,
        Duration::from_secs(2),
        Duration::from_secs(run_deadline_seconds),
        IO,
    )
}

/// Run one attempt. Returns the manifest and whether it was already terminal (`true`) or was
/// finished by this call (`false`).
#[allow(clippy::too_many_arguments)]
pub fn run_databricks<O: ObjectPort>(
    loaded: &ValidatedConfiguration,
    control: &mut impl CommitControlPort,
    objects: O,
    data: &mut impl CommitControlPort,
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
    let config = loaded
        .external_destination
        .as_ref()
        .and_then(|destination| destination.as_any().downcast_ref::<Config>())
        .ok_or(RunFailure::Execution("destination_invalid"))?;
    if loaded.destination_type != DESTINATION_TYPE || config.columns.is_empty() {
        return Err(RunFailure::Execution("destination_invalid"));
    }
    let deadline = Duration::from_secs(deadline_seconds);
    let policy = databricks_run_lease_policy(deadline_seconds)?;
    let pipeline = loaded.pipeline_id.as_str();
    let expired_before = policy.expired_before(clock.now());

    signals::set_step("prior_run");
    let mut history = HistoryReadContext::new(IO, Some(cancellation));
    match prior_terminal_with_history(control, pipeline, run_id, expired_before, &mut history)? {
        // An attempt whose instance stopped before its end is run again, as a new attempt.
        Some(PriorRun::Terminal(manifest)) if !ended_by_expiry(&manifest) => {
            return Ok((*manifest, true));
        }
        Some(PriorRun::Active) => return Err(RunFailure::Execution("pipeline_active")),
        Some(PriorRun::Terminal(_)) | None => {}
        // A prior-run state this build does not know: refuse the run rather than guess.
        Some(_) => return Err(RunFailure::Execution("pipeline_active")),
    }

    // An expired active run whose intent exists may have published. Finish its publication from
    // the intent before the pipeline is free for a new run.
    signals::set_step("pending_publication");
    if let Some((_, pointer)) = read_pointer(control, pipeline)?
        && let Some(active) = pointer.active_run.as_ref()
    {
        if active.lease_deadline > expired_before {
            return Err(RunFailure::Execution("pipeline_active"));
        }
        let path = receipt::intent_path(pipeline, &active.run_id, &active.attempt_id);
        if let Some((_, intent)) = receipt::read::<Intent>(control, &path)? {
            check_intent(&intent, active, loaded)?;
            let (mut client, _) =
                connect(config, secrets, Some(&active.resolved_secret_versions), IO)
                    .map_err(|error| RunFailure::Execution(error.code()))?;
            let mut publisher = Publisher {
                config,
                api: &mut client,
                end: Instant::now() + deadline,
                cancel: cancellation,
            };
            publisher
                .publish(control, data, &path, &intent)
                .map_err(|error| RunFailure::Execution(error.code()))?;
            let manifest = receipt::finish(control, &intent.receipt)?;
            if active.run_id == run_id {
                return Ok((manifest, true));
            }
        }
    }

    signals::set_step("recovery");
    let mut history = HistoryReadContext::new(IO, Some(cancellation));
    recover_before_run_with_history(control, pipeline, expired_before, &mut history)?;
    signals::set_step("connect");
    let (mut client, pins) =
        connect(config, secrets, None, IO).map_err(|error| RunFailure::Execution(error.code()))?;

    signals::set_step("plan_streams");
    let mut loads: BTreeMap<usize, StreamLoad> = BTreeMap::new();
    let mut outputs: BTreeMap<usize, ExternalCommittedOutput> = BTreeMap::new();
    for stream in loaded.plan.selected_stream_descriptors() {
        let mode = config
            .write_mode(stream.source_mode)
            .map_err(|_| RunFailure::Execution("destination_invalid"))?;
        let (keys, cursor) = dedup_options(config, &stream, mode)?;
        let table = config.target(pipeline, &stream.stream_key);
        loads.insert(
            stream.source_index,
            StreamLoad {
                keys,
                cursor,
                files: Vec::new(),
            },
        );
        outputs.insert(
            stream.source_index,
            ExternalCommittedOutput {
                stream: stream.stream_key.clone(),
                identity: config.output_identity(),
                target: ExternalTableRef {
                    project: config.catalog.clone(),
                    dataset: config.schema.clone(),
                    table,
                },
                mode,
                source_mode: stream.source_mode,
                records: 0,
                evolution: None,
            },
        );
    }
    if outputs.is_empty() {
        return Err(RunFailure::Execution("destination_invalid"));
    }
    signals::set_step("record_contract");
    record_external_output_schema(
        control,
        pipeline,
        &config.output_identity(),
        config.record_schema(),
        IO,
    )?;

    let effective_limits = loaded.remaining_execution_limits(limits);
    let primary_keys: BTreeMap<usize, Vec<String>> = loads
        .iter()
        .map(|(index, load)| (*index, load.keys.clone()))
        .collect();
    let stream_keys: BTreeMap<usize, String> = loaded
        .plan
        .selected_stream_descriptors()
        .into_iter()
        .map(|stream| (stream.source_index, stream.stream_key))
        .collect();
    let buffer = runnel_formats::buffer_limit_for_run_budget(loaded.plan.resources().memory_bytes);
    signals::set_step("sink_open");
    let sink = staging::Sink::new(
        objects,
        config,
        pipeline,
        run_id,
        attempt_id,
        primary_keys,
        stream_keys,
        buffer,
    )
    .map_err(|_| RunFailure::Adapter)?;

    let mut failure: Option<&'static str> = None;
    signals::set_step("execute");
    let execution = loaded
        .plan
        .execute_or_resume_selected_streams_with_destination_pins(
            control,
            pipeline,
            run_id.to_owned(),
            attempt_id.to_owned(),
            owner,
            policy,
            cancellation,
            http,
            secrets,
            clock,
            sink,
            &effective_limits,
            &loaded.resolver_secret_pins,
            None,
            &pins,
            |control, context, cancel| {
                let commit = CommittedExecutionError::Commit;
                signals::set_step("pointer_check");
                control
                    .verify_ownership(context.clock.now(), IO)
                    .map_err(commit)?;
                let (_, pointer) = read_pointer(control, pipeline)
                    .map_err(commit)?
                    .ok_or_else(|| commit(CommitError::InvalidPointer))?;
                let active = pointer
                    .active_run
                    .as_ref()
                    .filter(|active| {
                        active.run_id == run_id
                            && active.attempt_id == attempt_id
                            && active.owner == owner
                            && active.fence == context.fence
                    })
                    .ok_or_else(|| commit(CommitError::FencedOwner))?;

                signals::set_step("outputs");
                for object in context.destination_input.objects {
                    let index = object.stream_index;
                    let records = object.records as u64;
                    let output = outputs
                        .get_mut(&index)
                        .ok_or_else(|| commit(CommitError::InvalidPreparedOutput))?;
                    output.records = output
                        .records
                        .checked_add(records)
                        .ok_or_else(|| commit(CommitError::InvalidPreparedOutput))?;
                    let reference = object.object_ref();
                    loads
                        .get_mut(&index)
                        .ok_or_else(|| commit(CommitError::InvalidPreparedOutput))?
                        .files
                        .push(reference);
                }

                let mut cursor_states = BTreeMap::new();
                for (index, checkpoint) in context.cursor_checkpoints {
                    let stream = outputs
                        .get(&index)
                        .map(|output| output.stream.clone())
                        .ok_or_else(|| commit(CommitError::InvalidPreparedOutput))?;
                    if pointer.cursor_states.get(&stream).is_some_and(|previous| {
                        previous.identity != checkpoint.identity || previous.kind != checkpoint.kind
                    }) {
                        return Err(commit(CommitError::CursorIdentityMismatch));
                    }
                    cursor_states.insert(stream, checkpoint);
                }

                let mut outputs: Vec<ExternalCommittedOutput> = outputs.into_values().collect();
                receipt::additive(control, pipeline, &pointer, &mut outputs).map_err(commit)?;
                let total_records = outputs
                    .iter()
                    .try_fold(0_u64, |sum, output| sum.checked_add(output.records))
                    .ok_or_else(|| commit(CommitError::InvalidPreparedOutput))?;

                signals::set_step("empty_overwrite_check");
                if config.reject_empty_overwrite
                    && outputs.iter().any(|output| {
                        matches!(
                            output.mode,
                            WriteMode::Overwrite | WriteMode::OverwriteDeduped
                        ) && output.records == 0
                    })
                {
                    control
                        .finish_failed(
                            context.clock.now(),
                            TerminalStatus::Failed,
                            "empty_overwrite",
                        )
                        .map_err(commit)?;
                    failure = Some("empty_overwrite");
                    return Err(CommittedExecutionError::Execution(ExecutionError::Sink));
                }

                let budget = control
                    .supervise_lease(context.clock.now(), context.publisher_budget)
                    .map_err(commit)?;
                let mut publisher = Publisher {
                    config,
                    api: &mut client,
                    end: Instant::now() + budget,
                    cancel,
                };
                // Nothing is written to the data before this point: a failure here ends the run.
                signals::set_step("prepare_tables");
                let expected = match publisher.prepare(pipeline, &outputs) {
                    Ok(row) => row,
                    Err(error) => {
                        failure = Some(error.code());
                        control
                            .finish_failed(
                                context.clock.now(),
                                TerminalStatus::Failed,
                                error.code(),
                            )
                            .map_err(commit)?;
                        return Err(CommittedExecutionError::Execution(ExecutionError::Sink));
                    }
                };

                let created_at = active
                    .created_at
                    .ok_or_else(|| commit(CommitError::InvalidPointer))?;
                let terminal = Receipt {
                    schema_version: POINTER_SCHEMA_VERSION,
                    pipeline_id: pipeline.to_owned(),
                    run_id: run_id.to_owned(),
                    attempt_id: attempt_id.to_owned(),
                    created_at,
                    finished_at: terminal_finished_at(
                        active.created_at,
                        context.source_completed_at,
                    ),
                    inputs: active.manifest_inputs.clone(),
                    boundaries: active.cursor_boundaries.clone(),
                    pins: active.resolved_secret_versions.clone(),
                    observations: active.source_schema_observations.clone(),
                    cursor_states,
                    outputs,
                    total_records,
                    memory: context.outcome.report.memory,
                };
                let intent = Intent {
                    receipt: terminal,
                    loads: loads.into_values().collect(),
                    expected,
                };
                signals::set_step("intent");
                let path = receipt::intent_path(pipeline, run_id, attempt_id);
                control
                    .verify_ownership(context.clock.now(), IO)
                    .map_err(commit)?;
                receipt::cas(control, &path, None, &intent)
                    .map_err(commit)?
                    .ok_or_else(|| commit(CommitError::ConcurrentModification))?;
                control
                    .verify_ownership(context.clock.now(), IO)
                    .map_err(commit)?;

                signals::set_step("publication");
                if let Err(error) = publisher.publish(control, data, &path, &intent) {
                    // The active run and its intent stay in place. The next run finishes the
                    // publication from the intent, or leaves the run to its lease.
                    failure = Some(error.code());
                    return Err(CommittedExecutionError::Execution(ExecutionError::Sink));
                }
                signals::set_step("finish");
                let manifest = receipt::finish(control, &intent.receipt).map_err(commit)?;
                Ok((manifest, false))
            },
        );
    execution.map_err(|error| {
        RunFailure::Execution(failure.unwrap_or_else(|| safe_execution_error(&error)))
    })
}

/// The primary key and cursor of a stream's publication. A deduplicating stream needs a key of
/// one top-level column that is not a float, JSON or variant.
fn dedup_options(
    config: &Config,
    stream: &SelectedStreamDescriptor,
    mode: WriteMode,
) -> Result<(Vec<String>, Option<String>), RunFailure> {
    if !mode.is_deduplicated() {
        return Ok((Vec::new(), None));
    }
    let keys = stream
        .primary_key_paths
        .iter()
        .map(|path| match path.as_slice() {
            [name]
                if config
                    .columns
                    .iter()
                    .any(|column| column.name == *name && column.key_compatible()) =>
            {
                Ok(name.clone())
            }
            _ => Err(RunFailure::Execution("RNL-DATABRICKS-PRIMARY-KEY")),
        })
        .collect::<Result<Vec<String>, RunFailure>>()?;
    if keys.is_empty() {
        return Err(RunFailure::Execution("RNL-DATABRICKS-PRIMARY-KEY"));
    }
    let cursor = stream.cursor_field.clone();
    if let Some(name) = &cursor
        && !config
            .columns
            .iter()
            .any(|column| column.name == *name && column.key_compatible())
    {
        return Err(RunFailure::Execution("RNL-DATABRICKS-CURSOR-COLUMN"));
    }
    Ok((keys, cursor))
}

/// The pointer and its generation, when the pipeline has one. A malformed pointer is an error.
fn read_pointer(
    store: &mut impl CommitControlPort,
    pipeline: &str,
) -> Result<Option<(u64, CommitPointer)>, CommitError> {
    let Some(object) = store.read(&pointer_path(pipeline), IO)? else {
        return Ok(None);
    };
    check_pointer_object(&object)?;
    let pointer: CommitPointer =
        serde_json::from_slice(&object.bytes).map_err(|_| CommitError::InvalidPointer)?;
    Ok(Some((object.generation, pointer)))
}

/// An intent may be published only under the configuration that wrote it.
fn check_intent(
    intent: &Intent,
    active: &ActiveRun,
    loaded: &ValidatedConfiguration,
) -> Result<(), RunFailure> {
    if intent.receipt.run_id != active.run_id
        || intent.receipt.attempt_id != active.attempt_id
        || intent.receipt.pipeline_id != loaded.pipeline_id
        || intent.receipt.inputs != active.manifest_inputs
        || intent.receipt.pins != active.resolved_secret_versions
        || intent.loads.len() != intent.receipt.outputs.len()
        || active.manifest_inputs.destination_sha256 != loaded.report.destination_sha256
        || active.manifest_inputs.pipeline_sha256 != loaded.report.pipeline_sha256
    {
        return Err(RunFailure::Execution(
            "RNL-DATABRICKS-RECOVER-WITH-ORIGINAL-CONFIG",
        ));
    }
    Ok(())
}
