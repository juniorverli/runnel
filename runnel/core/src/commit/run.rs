//! Destination-neutral run orchestration shared by every entry point: the
//! prior-outcome lookup for a logical run, recovery before a new run, the object
//! run through the commit protocol, and the stable failure codes reported to
//! callers. Registered destinations build their own run on these pieces.
//!
//! Every run entry point here reads terminal records through the destination
//! registry. Register each destination adapter whose records the pipeline's
//! pointer may reference (`crate::destinations::register`) before calling one;
//! an unregistered record fails as `control_state_invalid`.
use std::time::Duration;

use crate::execution::{CancellationPort, Clock, ExecutionError, HttpPort, Limits, SecretPort};

/// Why a run produced no terminal manifest to report.
///
/// [`RunFailure::safe_code`] is the stable outcome code entry points report:
/// - `Execution(code)`: `code` is one of `cancelled`, `execution_failed`,
///   `lease_lost`, `pipeline_active`, `control_state_invalid`,
///   `storage_failed`, `lease_policy_invalid`, `commit_failed`,
///   `commit_concurrent_modification`, `commit_cursor_state_too_large`,
///   `commit_pointer_too_large`, `source_adapter_unavailable`, `destination_adapter_unavailable`,
///   `destination_invalid`, or a stable diagnostic code a registered
///   destination reports;
/// - `OutcomeMismatch`: `terminal_outcome_mismatch`;
/// - `Adapter`: `adapter_setup_failed`.
#[derive(Debug)]
#[non_exhaustive]
pub enum RunFailure {
    Execution(&'static str),
    Commit(crate::commit::CommitError),
    OutcomeMismatch,
    Adapter,
}

impl RunFailure {
    pub fn history_diagnostic(&self) -> Option<&crate::commit::HistoryReadDiagnostic> {
        match self {
            Self::Commit(crate::commit::CommitError::HistoryRead(diagnostic)) => Some(diagnostic),
            _ => None,
        }
    }

    /// The stable outcome code of this failure.
    pub fn safe_code(&self) -> &'static str {
        match self {
            Self::Execution(code) => code,
            Self::Commit(error) => safe_commit_error(error),
            Self::OutcomeMismatch => "terminal_outcome_mismatch",
            Self::Adapter => "adapter_setup_failed",
        }
    }
}

/// The lifecycle state (`reused`, `idle`, `succeeded`, `failed`, `cancelled`, or `unknown`) and
/// the outcome code a run result reports.
pub fn run_outcome_state(
    result: &Result<(crate::commit::RunManifest, bool), RunFailure>,
) -> (&'static str, Option<&str>) {
    let state = match result {
        Ok((_, true)) => "reused",
        Ok((manifest, false)) if manifest.idle.is_some() => "idle",
        Ok((manifest, false)) => match manifest.status {
            crate::commit::TerminalStatus::Succeeded => "succeeded",
            crate::commit::TerminalStatus::Failed => "failed",
            crate::commit::TerminalStatus::Cancelled => "cancelled",
        },
        Err(failure) => match failure.safe_code() {
            "cancelled" => "cancelled",
            "commit_outcome_unknown" => "unknown",
            _ => "failed",
        },
    };
    let error_code = match result {
        Err(failure) => Some(failure.safe_code()),
        Ok((manifest, _)) => manifest.safe_error_code.as_deref(),
    };
    (state, error_code)
}

/// The shortest run deadline, in seconds, a run accepts.
const MIN_RUN_DEADLINE_SECONDS: u64 = 20;

/// Whether a run may use a deadline of `seconds`.
pub fn valid_run_deadline(seconds: u64) -> bool {
    seconds >= MIN_RUN_DEADLINE_SECONDS
}

/// The lease policy of an object run with a `run_deadline_seconds` deadline. The
/// 90-second lease is renewed while the run executes, so it may be shorter
/// than the run deadline: object output is staged under attempt-scoped paths and
/// becomes visible only through a fenced pointer commit, so a lost lease can
/// never publish.
pub fn object_run_lease_policy(
    run_deadline_seconds: u64,
) -> Result<crate::commit::LeasePolicy, crate::commit::CommitError> {
    crate::commit::LeasePolicy::new(
        Duration::from_secs(90),
        Duration::from_secs(10),
        Duration::from_secs(2),
        Duration::from_secs(run_deadline_seconds),
        Duration::from_secs(10),
    )
}

/// A run's terminal outcome may contain many output objects. Keep the aggregate
/// lookup/materialization budget separate from each bounded storage operation.
fn object_run_history<'a>(
    policy: crate::commit::LeasePolicy,
    cancellation: &'a dyn CancellationPort,
) -> crate::commit::HistoryReadContext<'a> {
    crate::commit::HistoryReadContext::new(policy.run_deadline, Some(cancellation))
}

fn materialize_object_run_manifest(
    store: &mut impl crate::commit::CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    policy: crate::commit::LeasePolicy,
    cancellation: &dyn CancellationPort,
) -> Result<crate::commit::RunManifest, crate::commit::CommitError> {
    let mut history = object_run_history(policy, cancellation);
    crate::commit::materialize_run_manifest_with_history(
        store,
        pipeline_id,
        run_id,
        Duration::from_secs(10),
        &mut history,
    )
}

impl From<ExecutionError> for RunFailure {
    fn from(_: ExecutionError) -> Self {
        Self::Adapter
    }
}
impl From<crate::commit::CommitError> for RunFailure {
    fn from(error: crate::commit::CommitError) -> Self {
        if matches!(error, crate::commit::CommitError::HistoryRead(_)) {
            Self::Commit(error)
        } else {
            Self::Execution(safe_commit_error(&error))
        }
    }
}

/// The stable outcome code for a failed committed execution.
pub fn safe_execution_error(error: &crate::execution::CommittedExecutionError) -> &'static str {
    match error {
        crate::execution::CommittedExecutionError::Execution(error) => {
            match error.primary_error() {
                ExecutionError::Cancelled => "cancelled",
                ExecutionError::CheckpointCommit => "commit_failed",
                ExecutionError::DedupBufferExceeded => "RNL-EXECUTION-DEDUP-BUFFER-EXCEEDED",
                ExecutionError::SourceOriginMismatch => "RNL-EXECUTION-SOURCE-ORIGIN-MISMATCH",
                ExecutionError::CursorBeyondCeiling => "RNL-EXECUTION-CURSOR-BEYOND-CEILING",
                ExecutionError::RepairCursorMissing => "RNL-REPAIR-CURSOR-MISSING",
                ExecutionError::RepairDedupMemory(_) => "RNL-REPAIR-DEDUP-MEMORY",
                ExecutionError::RepairDedupRead => "RNL-REPAIR-DEDUP-READ",
                ExecutionError::RepairReplaceMemory(_) => "RNL-REPAIR-REPLACE-MEMORY",
                ExecutionError::RepairReplaceRead => "RNL-REPAIR-REPLACE-READ",
                ExecutionError::Mapping(mapping)
                    if mapping.code() == crate::dedup::PRIMARY_KEY_MISSING_CODE =>
                {
                    crate::dedup::PRIMARY_KEY_MISSING_CODE
                }
                ExecutionError::Mapping(mapping)
                    if mapping.code() == crate::schema_drift::CODE_UNDECLARED =>
                {
                    crate::schema_drift::CODE_UNDECLARED
                }
                // A record the mapper refused keeps its own registered code; the stream, field
                // and record ordinal travel in the run's terminal event.
                ExecutionError::Mapping(mapping) if error.source_http_diagnostic().is_none() => {
                    mapping.run_code().unwrap_or("execution_failed")
                }
                ExecutionError::EmptyOverwriteRejected => "empty_overwrite_rejected",
                ExecutionError::QualityCheckFailed => crate::quality::CODE_CHECK_FAILED,
                _ => "execution_failed",
            }
        }
        crate::execution::CommittedExecutionError::Commit(
            crate::commit::CommitError::FencedOwner | crate::commit::CommitError::LeaseExpired,
        ) => "lease_lost",
        crate::execution::CommittedExecutionError::Commit(
            crate::commit::CommitError::LeaseAlreadyHeld,
        ) => "pipeline_active",
        crate::execution::CommittedExecutionError::Commit(error) => safe_commit_error(error),
    }
}

/// The stable outcome code for a commit-protocol error.
pub fn safe_commit_error(error: &crate::commit::CommitError) -> &'static str {
    use crate::commit::CommitError;
    match error {
        CommitError::HistoryRead(diagnostic) => match diagnostic.failure {
            crate::commit::HistoryReadFailure::DeadlineExceeded => "history_deadline_exceeded",
            crate::commit::HistoryReadFailure::Cancelled => "cancelled",
            crate::commit::HistoryReadFailure::StorageFailed => "storage_failed",
            crate::commit::HistoryReadFailure::InvalidSegment
            | crate::commit::HistoryReadFailure::UnregisteredDestination => "control_state_invalid",
        },
        CommitError::Cancelled => "cancelled",
        CommitError::LeaseAlreadyHeld => "pipeline_active",
        CommitError::LeaseExpired | CommitError::FencedOwner => "lease_lost",
        CommitError::InvalidPointer
        | CommitError::InvalidManifest
        | CommitError::ManifestIntegrity => "control_state_invalid",
        CommitError::ProviderReconciliationRequired => "pipeline_active",
        CommitError::UnregisteredDestination => "control_state_invalid",
        CommitError::AdapterNotCompiled(_) => "adapter_not_compiled",
        CommitError::PointerWriteNotApplied => error.code(),
        CommitError::ConcurrentModification
        | CommitError::CursorStateTooLarge
        | CommitError::PointerTooLarge => distinct_commit_class(error).unwrap_or("commit_failed"),
        CommitError::OutcomeUnknown => "commit_outcome_unknown",
        CommitError::StoreFailure | CommitError::DurabilityUnconfirmed => "storage_failed",
        CommitError::InvalidLeasePolicy => "lease_policy_invalid",
        CommitError::StagingLimitExceeded => "gc_object_limit_exceeded",
        CommitError::RunIndexUnavailable => "run_index_unavailable",
        CommitError::SchemaDriftRefused(class) => class.code(),
        CommitError::ViewMaterializationLimitExceeded => "view_materialization_limit_exceeded",
        CommitError::RepairLimit => "RNL-REPAIR-LIMIT",
        CommitError::RepairOverlap => "RNL-REPAIR-OVERLAP",
        CommitError::RepairNotFound => "RNL-REPAIR-NOT-FOUND",
        CommitError::RepairRunning => "RNL-REPAIR-RUNNING",
        _ => "commit_failed",
    }
}

/// The code of the three commit failures that name their own cause: the pointer moved under the
/// write, the cursor state outgrew its limit, or the pointer outgrew its limit. `None` for every
/// other commit error, which keeps its code. The stored terminal record keeps the closed
/// `commit_failed`: these codes are what a run reports, not what the control store persists.
pub(crate) fn distinct_commit_class(error: &crate::commit::CommitError) -> Option<&'static str> {
    use crate::commit::CommitError;
    match error {
        CommitError::ConcurrentModification => Some("commit_concurrent_modification"),
        CommitError::CursorStateTooLarge => Some("commit_cursor_state_too_large"),
        CommitError::PointerTooLarge => Some("commit_pointer_too_large"),
        _ => None,
    }
}

/// The outcome codes the `error_class` label of `runnel.runs` may take. Any other code a run
/// reports (a registered diagnostic code of a destination, for one) counts as `other`.
pub const RUN_ERROR_CLASSES: [&str; 22] = [
    "cancelled",
    "execution_failed",
    "commit_failed",
    "commit_concurrent_modification",
    "commit_cursor_state_too_large",
    "commit_pointer_too_large",
    "commit_outcome_unknown",
    "lease_lost",
    "pipeline_active",
    "control_state_invalid",
    "storage_failed",
    "lease_policy_invalid",
    "history_deadline_exceeded",
    "gc_object_limit_exceeded",
    "adapter_not_compiled",
    "run_index_unavailable",
    "view_materialization_limit_exceeded",
    "source_adapter_unavailable",
    "destination_adapter_unavailable",
    "destination_invalid",
    "empty_overwrite_rejected",
    "terminal_outcome_mismatch",
];

/// The `error_class` label of a run that ended with `code`: the code when it is one of
/// [`RUN_ERROR_CLASSES`], `other` for any other, `none` when the run reported no code.
pub fn run_error_class(code: Option<&str>) -> &'static str {
    match code {
        None => "none",
        Some(code) => RUN_ERROR_CLASSES
            .iter()
            .copied()
            .find(|class| *class == code)
            .unwrap_or("other"),
    }
}

/// Run an immutable-object destination through the commit protocol: return a prior terminal
/// outcome of `run_id`, recover an expired owner, then execute every selected
/// stream into the sink `sink` builds and materialize the run record.
/// Registered destinations must be registered first (see the module docs).
#[allow(clippy::too_many_arguments)]
pub fn run_object_with_ports<S: crate::execution::CompletingRecordSink>(
    loaded: &crate::ValidatedConfiguration,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    limits: &Limits,
    sink: impl FnOnce(&crate::execution::DestinationConfig) -> Result<S, ExecutionError>,
    control: &mut impl crate::commit::CommitControlPort,
    http: &mut impl HttpPort,
    secrets: &mut impl SecretPort,
    clock: &mut impl Clock,
    cancellation: &impl CancellationPort,
    lease_policy: crate::commit::LeasePolicy,
) -> Result<(crate::commit::RunManifest, bool), RunFailure> {
    run_object_with_destination_pins(
        loaded,
        run_id,
        attempt_id,
        owner,
        limits,
        sink,
        control,
        http,
        secrets,
        clock,
        cancellation,
        lease_policy,
        &[],
    )
}

/// Object publication with pre-resolved destination credential versions.
#[allow(clippy::too_many_arguments)]
pub fn run_object_with_destination_pins<S: crate::execution::CompletingRecordSink>(
    loaded: &crate::ValidatedConfiguration,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    limits: &Limits,
    sink: impl FnOnce(&crate::execution::DestinationConfig) -> Result<S, ExecutionError>,
    control: &mut impl crate::commit::CommitControlPort,
    http: &mut impl HttpPort,
    secrets: &mut impl SecretPort,
    clock: &mut impl Clock,
    cancellation: &impl CancellationPort,
    lease_policy: crate::commit::LeasePolicy,
    destination_pins: &[crate::execution::DestinationSecretPin],
) -> Result<(crate::commit::RunManifest, bool), RunFailure> {
    crate::execution::destination_secret::pin_map(
        destination_pins,
        loaded.plan.secret_references(),
        &loaded.resolver_secret_pins,
    )
    .map_err(|_| RunFailure::Execution("destination_secret_pin"))?;
    let namespace = control.object_namespace().map(str::to_owned);
    for pin in destination_pins {
        let existing = crate::commit::pending_destination_secret_version(
            control,
            &loaded.pipeline_id,
            &loaded.destination_type,
            &pin.key,
            &pin.reference,
            namespace.as_deref(),
            Duration::from_secs(10),
        )?;
        if existing
            .as_ref()
            .is_some_and(|version| version != &pin.version)
        {
            return Err(RunFailure::Execution("destination_secret_pin"));
        }
    }
    if !crate::sources::supports(&loaded.source_type) {
        return Err(RunFailure::Execution("source_adapter_unavailable"));
    }
    // An object destination, or a stage on a table destination, whose input run writes no row
    // and whose plan carries the settings of a sink that holds nothing.
    if !crate::destinations::uses_object_storage(&loaded.destination_type)
        && loaded.plan.destination().is_none()
    {
        return Err(RunFailure::Execution("destination_adapter_unavailable"));
    }
    // A lease held by another instance counts as expired only past the tolerated clock skew.
    let expired_before = lease_policy.expired_before(clock.now());
    let mut history = object_run_history(lease_policy, cancellation);
    // The lookup hands the pointer it read to recovery and to the claim, which proves the run ID
    // fresh on it and claims with a swap on its generation (option E of the run index note).
    let (prior, observed) = prior_terminal_guarded_with_history(
        control,
        &loaded.pipeline_id,
        run_id,
        expired_before,
        &mut history,
        Some((&loaded.destination_type, destination_pins)),
        true,
    )?;
    match prior {
        // A run whose instance stopped before its end is run again, as a new attempt.
        Some(PriorRun::Terminal(manifest)) if !ended_by_expiry(&manifest) => {
            return Ok((*manifest, true));
        }
        Some(PriorRun::Terminal(_)) => {}
        Some(PriorRun::Active) => return Err(RunFailure::Execution("pipeline_active")),
        None => {}
    }
    let recovered = recover_before_run_guarded_with_history(
        control,
        &loaded.pipeline_id,
        expired_before,
        &mut history,
        Some((&loaded.destination_type, destination_pins)),
        observed.clone(),
    );
    if matches!(&recovered, Err(RunFailure::Execution("pipeline_active"))) {
        ask_repair_to_step_aside(
            control,
            &loaded.pipeline_id,
            clock.now(),
            expired_before,
            &mut history,
        );
    }
    recovered?;
    let destination = loaded.plan.destination().expect("validated destination");
    let sink = sink(destination)?;
    let execution_limits = loaded.remaining_execution_limits(limits);
    // A plan that carries a repair runs it: the same claim, lease, commit and terminal record as a
    // live run, reading the repair's windows and committing each one (`ExecutionPlan::set_repair`).
    let outcome = if loaded.plan.repair().is_some() {
        loaded
            .plan
            .execute_repair_and_commit(
                control,
                &loaded.pipeline_id,
                attempt_id.to_owned(),
                owner,
                lease_policy,
                cancellation,
                http,
                secrets,
                clock,
                sink,
                &execution_limits,
                &loaded.resolver_secret_pins,
                destination_pins,
            )
            .and_then(|outcome| match outcome {
                crate::execution::RepairRunOutcome::Ran(committed) => Ok(*committed),
                // The command answers a complete repair before it starts a run.
                crate::execution::RepairRunOutcome::AlreadyComplete { .. } => {
                    Err(crate::execution::CommittedExecutionError::Execution(
                        ExecutionError::Configuration,
                    ))
                }
            })
    } else {
        loaded.plan.execute_and_commit_allowing_idle_from_observed(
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
            &execution_limits,
            &loaded.resolver_secret_pins,
            destination_pins,
            observed,
        )
    };
    match outcome {
        Ok(committed) => {
            // An idle run has no durable record to materialize, but can still have retry
            // observations (for example, owed partitions postponed by the run budget).
            let mut manifest = if let Some(manifest) = committed.commit.idle {
                *manifest
            } else {
                materialize_object_run_manifest(
                    control,
                    &loaded.pipeline_id,
                    run_id,
                    lease_policy,
                    cancellation,
                )?
            };
            if manifest.status != crate::commit::TerminalStatus::Succeeded {
                return Err(RunFailure::OutcomeMismatch);
            }
            // What each stream's `partition_retry` did, keyed by the stream key the result names.
            manifest.repair_stop = committed
                .outcome
                .report
                .repair
                .as_ref()
                .and_then(|repair| repair.stopped);
            let streams = loaded.plan.selected_stream_descriptors();
            manifest.partition_retries = committed
                .outcome
                .report
                .partition_retries
                .into_iter()
                .filter_map(|(index, report)| {
                    streams
                        .iter()
                        .find(|stream| stream.source_index == index)
                        .map(|stream| (stream.stream_key.clone(), report))
                })
                .collect();
            Ok((manifest, false))
        }
        Err(crate::execution::CommittedExecutionError::Commit(
            crate::commit::CommitError::RunAlreadyTerminal,
        )) => {
            let manifest = materialize_object_run_manifest(
                control,
                &loaded.pipeline_id,
                run_id,
                lease_policy,
                cancellation,
            )?;
            Ok((manifest, true))
        }
        Err(crate::execution::CommittedExecutionError::Commit(
            error @ (crate::commit::CommitError::HistoryRead(_)
            | crate::commit::CommitError::PointerWriteNotApplied),
        )) => Err(RunFailure::Commit(error)),
        // Return the registered code so the caller can include the diagnosis for this invocation.
        Err(
            error @ crate::execution::CommittedExecutionError::Execution(
                ExecutionError::SourceOriginMismatch
                | ExecutionError::RepairCursorMissing
                | ExecutionError::RepairDedupMemory(_)
                | ExecutionError::RepairDedupRead
                | ExecutionError::RepairReplaceMemory(_)
                | ExecutionError::RepairReplaceRead
                | ExecutionError::QualityCheckFailed,
            ),
        ) => {
            if let crate::execution::CommittedExecutionError::Execution(
                inner @ ExecutionError::RepairDedupMemory(_),
            ) = &error
            {
                eprintln!("run {run_id}: {inner}");
            }
            Err(RunFailure::Execution(safe_execution_error(&error)))
        }
        Err(
            error
            @ crate::execution::CommittedExecutionError::Execution(ExecutionError::Mapping(_)),
        ) if loaded.plan.repair().is_some()
            && safe_execution_error(&error) == crate::dedup::PRIMARY_KEY_MISSING_CODE =>
        {
            Err(RunFailure::Execution(
                crate::dedup::PRIMARY_KEY_MISSING_CODE,
            ))
        }
        Err(error) => {
            // A record the mapper refused persists its own mapping code; the stream, field
            // and record ordinal (never the value) are in the run's terminal event.
            let materialized = crate::commit::materialize_run_manifest(
                control,
                &loaded.pipeline_id,
                run_id,
                Duration::from_secs(10),
            );
            match materialized {
                // An earlier attempt's expired outcome is not this attempt's result (it lost the
                // claim to a concurrent retry, or failed before claiming).
                Ok(mut manifest)
                    if !(ended_by_expiry(&manifest) && manifest.attempt_id != attempt_id) =>
                {
                    // The stored record keeps the closed `commit_failed`; this run reports the cause.
                    if manifest.safe_error_code.as_deref() == Some("commit_failed")
                        && let crate::execution::CommittedExecutionError::Commit(commit) = &error
                        && let Some(class) = distinct_commit_class(commit)
                    {
                        manifest.safe_error_code = Some(class.to_owned());
                    }
                    Ok((manifest, false))
                }
                _ => Err(RunFailure::Execution(safe_execution_error(&error))),
            }
        }
    }
}

/// Recover an expired run before claiming a new one; a live lease means the
/// pipeline is still active. `now` is the latest lease deadline treated as expired
/// (pass [`LeasePolicy::expired_before`](crate::commit::LeasePolicy::expired_before)).
/// Registered destinations must be registered first (see the module docs).
pub fn recover_before_run(
    store: &mut impl crate::commit::CommitControlPort,
    pipeline_id: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<(), RunFailure> {
    let mut history = crate::commit::HistoryReadContext::new(Duration::from_secs(10), None);
    recover_before_run_with_history(store, pipeline_id, now, &mut history)
}

/// A recovery phase sharing the lookup deadline and cancellation input.
pub fn recover_before_run_with_history(
    store: &mut impl crate::commit::CommitControlPort,
    pipeline_id: &str,
    now: chrono::DateTime<chrono::Utc>,
    history: &mut crate::commit::HistoryReadContext<'_>,
) -> Result<(), RunFailure> {
    recover_before_run_guarded_with_history(store, pipeline_id, now, history, None, None)
}

/// Recover with an exact destination credential binding on every observed active attempt.
pub fn recover_before_run_with_destination_pins(
    store: &mut impl crate::commit::CommitControlPort,
    pipeline_id: &str,
    now: chrono::DateTime<chrono::Utc>,
    destination_type: &str,
    pins: &[crate::execution::DestinationSecretPin],
) -> Result<(), RunFailure> {
    let mut history = crate::commit::HistoryReadContext::new(Duration::from_secs(10), None);
    recover_before_run_guarded_with_history(
        store,
        pipeline_id,
        now,
        &mut history,
        Some((destination_type, pins)),
        None,
    )
}

/// A live run that finds a repair holding the lease asks it to step aside at its next window
/// boundary (`repair-yield.json`, outside the pointer). The run is refused as before: the request
/// only makes the repair end between two windows, so the next live run can claim the pipeline.
/// A request that cannot be written changes nothing for the caller.
fn ask_repair_to_step_aside(
    store: &mut impl crate::commit::CommitControlPort,
    pipeline_id: &str,
    now: chrono::DateTime<chrono::Utc>,
    expired_before: chrono::DateTime<chrono::Utc>,
    history: &mut crate::commit::HistoryReadContext<'_>,
) {
    let Ok(Some(pointer)) = read_commit_pointer(store, pipeline_id, history) else {
        return;
    };
    if let Some(active) = &pointer.active_run
        && !active.lease_expired(expired_before)
        && let Some(repair_id) = &active.repair_id
    {
        let _ = crate::commit::write_yield_request(
            store,
            pipeline_id,
            repair_id,
            now,
            Duration::from_secs(10),
        );
    }
}

fn recover_before_run_guarded_with_history(
    store: &mut impl crate::commit::CommitControlPort,
    pipeline_id: &str,
    now: chrono::DateTime<chrono::Utc>,
    history: &mut crate::commit::HistoryReadContext<'_>,
    expected: Option<(&str, &[crate::execution::DestinationSecretPin])>,
    observed: Option<crate::commit::VersionedObject>,
) -> Result<(), RunFailure> {
    // Before anything is recovered or claimed: data of an older output contract version is not
    // written to. The version of a new destination is recorded only once recovery has accepted
    // the control store, so a store this run may not use is left exactly as it was.
    use super::contract_version::{
        DataVersion, MIGRATION_REQUIRED, VERSION_NEWER, read_data_version, record_version,
    };
    use crate::output_contract::CONTRACT_VERSION;
    let timeout = Duration::from_secs(10);
    let new = match read_data_version(store, pipeline_id, timeout)? {
        DataVersion::New => true,
        DataVersion::Version(version) if version == CONTRACT_VERSION => false,
        DataVersion::Version(version) if version < CONTRACT_VERSION => {
            return Err(RunFailure::Execution(MIGRATION_REQUIRED));
        }
        DataVersion::Version(_) => return Err(RunFailure::Execution(VERSION_NEWER)),
    };
    match super::recovery::recover_expired_run_guarded_with_history(
        store,
        pipeline_id,
        now,
        timeout,
        history,
        expected,
        observed,
    ) {
        Ok(_) => {
            if new {
                record_version(store, pipeline_id, CONTRACT_VERSION, timeout)?;
            }
            Ok(())
        }
        Err(crate::commit::CommitError::LeaseAlreadyHeld) => {
            Err(RunFailure::Execution("pipeline_active"))
        }
        Err(error) => Err(error.into()),
    }
}

/// Whether a run's terminal outcome is one recovery recorded for an expired lease: the run
/// never reached its own end, and the same `run_id` runs again as a new attempt.
pub fn ended_by_expiry(manifest: &crate::commit::RunManifest) -> bool {
    manifest.status == crate::commit::TerminalStatus::Failed && manifest.ended_by_expiry
}

/// What the pointer already records for a logical run.
#[derive(Debug)]
#[non_exhaustive]
pub enum PriorRun {
    Active,
    Terminal(Box<crate::commit::RunManifest>),
}

/// Read terminal identity without performing generic expiry recovery. A
/// registered destination's path must first reconcile any durable provider intent.
/// Registered destinations must be registered first (see the module docs).
pub fn prior_terminal_snapshot(
    store: &mut impl crate::commit::CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
) -> Result<Option<PriorRun>, crate::commit::CommitError> {
    let mut history = crate::commit::HistoryReadContext::new(Duration::from_secs(10), None);
    prior_terminal_snapshot_with_history(store, pipeline_id, run_id, &mut history)
        .map_err(super::history_read::compatibility_error)
}

/// A complete lookup phase with a shared monotonic deadline and real cancellation.
pub fn prior_terminal_snapshot_with_history(
    store: &mut impl crate::commit::CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    history: &mut crate::commit::HistoryReadContext<'_>,
) -> Result<Option<PriorRun>, crate::commit::CommitError> {
    history.check()?;
    let Some(pointer) = read_commit_pointer(store, pipeline_id, history)? else {
        return Ok(None);
    };
    if pointer.active_run.is_some() {
        return Ok(Some(PriorRun::Active));
    }
    prior_terminal_reference_with_history(store, pipeline_id, &pointer, run_id, history)
}

/// Materialize the terminal manifest of `run_id` when the pointer's inline
/// window or archive chain references one of its terminal records.
pub(crate) fn prior_terminal_reference_with_history(
    store: &mut impl crate::commit::CommitControlPort,
    pipeline_id: &str,
    pointer: &crate::commit::CommitPointer,
    run_id: &str,
    history: &mut crate::commit::HistoryReadContext<'_>,
) -> Result<Option<PriorRun>, crate::commit::CommitError> {
    let timeout = Duration::from_secs(10);
    let found = crate::commit::find_run_outcome_with_history(
        store,
        pipeline_id,
        pointer,
        run_id,
        timeout,
        history,
        |item| prior_terminal_record(item, pipeline_id, run_id),
    )?;
    if found.is_none() {
        return Ok(None);
    }
    crate::commit::materialize_run_manifest_with_history(
        store,
        pipeline_id,
        run_id,
        timeout,
        history,
    )
    .map(|manifest| Some(PriorRun::Terminal(Box::new(manifest))))
}

/// Whether `item` is a terminal record of `run_id` that a prior-outcome lookup returns.
fn prior_terminal_record(item: &crate::commit::ObjectRef, pipeline_id: &str, run_id: &str) -> bool {
    let parts = item.path.split('/').collect::<Vec<_>>();
    parts.len() == 4
        && crate::commit::is_terminal_record_prefix(parts[0])
        && parts[1] == pipeline_id
        && parts[2] == run_id
        && parts[3]
            .strip_suffix(".json")
            .is_some_and(|attempt_id| !attempt_id.is_empty())
        && item.generation > 0
        && item.sha256.len() == 64
}

/// Read the prior outcome of `run_id`, recovering an expired active run first.
/// Registered destinations must be registered first (see the module docs).
#[doc(hidden)]
pub fn prior_terminal(
    store: &mut impl crate::commit::CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Option<PriorRun>, crate::commit::CommitError> {
    let mut history = crate::commit::HistoryReadContext::new(Duration::from_secs(10), None);
    prior_terminal_with_history(store, pipeline_id, run_id, now, &mut history)
        .map_err(super::history_read::compatibility_error)
}

/// A complete lookup phase with a shared monotonic deadline and real cancellation.
pub fn prior_terminal_with_history(
    store: &mut impl crate::commit::CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    now: chrono::DateTime<chrono::Utc>,
    history: &mut crate::commit::HistoryReadContext<'_>,
) -> Result<Option<PriorRun>, crate::commit::CommitError> {
    prior_terminal_guarded_with_history(store, pipeline_id, run_id, now, history, None, false)
        .map(|(prior, _)| prior)
}

/// The prior outcome of `run_id`, and, when `hand_on` is set and the lookup found no active run,
/// the pointer it read. That lookup checks only the pointer's inline window: the caller hands the
/// pointer to the claim, which walks the archive on that same generation (option E of the run
/// index note), so the archive is walked once per run instead of twice. A run ID found only in
/// the archive is then answered by the claim (`RunAlreadyTerminal`), not by this lookup.
fn prior_terminal_guarded_with_history(
    store: &mut impl crate::commit::CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    now: chrono::DateTime<chrono::Utc>,
    history: &mut crate::commit::HistoryReadContext<'_>,
    expected: Option<(&str, &[crate::execution::DestinationSecretPin])>,
    hand_on: bool,
) -> Result<(Option<PriorRun>, Option<crate::commit::VersionedObject>), crate::commit::CommitError>
{
    history.check()?;
    for _ in 0..PRIOR_TERMINAL_ATTEMPTS {
        let Some((object, pointer)) = read_commit_pointer_object(store, pipeline_id, history)?
        else {
            return Ok((None, None));
        };
        if let Some(active) = pointer.active_run.as_ref() {
            if let Some((destination_type, pins)) = expected {
                super::destination_secret::require_recovery_pins(active, destination_type, pins)?;
            }
            if !active.lease_expired(now) {
                if active.run_id == run_id {
                    return Ok((Some(PriorRun::Active), None));
                }
            } else {
                let active_run_id = active.run_id.clone();
                let recovered = super::recovery::recover_expired_run_guarded_with_history(
                    store,
                    pipeline_id,
                    now,
                    Duration::from_secs(10),
                    history,
                    expected,
                    None,
                )?;
                if active_run_id == run_id {
                    return Ok((
                        recovered.map(|manifest| PriorRun::Terminal(Box::new(manifest))),
                        None,
                    ));
                }
                continue;
            }
        }
        if hand_on
            && pointer.active_run.is_none()
            && !pointer
                .terminal_outcomes
                .iter()
                .any(|item| prior_terminal_record(item, pipeline_id, run_id))
        {
            history.check()?;
            return Ok((None, Some(object)));
        }
        return prior_terminal_reference_with_history(
            store,
            pipeline_id,
            &pointer,
            run_id,
            history,
        )
        .map(|prior| (prior, None));
    }
    // Expired runs kept replacing one another; treat the pipeline as active.
    Err(crate::commit::CommitError::LeaseAlreadyHeld)
}

/// How many pointer reads `prior_terminal` makes, recovering one expired run
/// after each, before it reports the pipeline as active.
const PRIOR_TERMINAL_ATTEMPTS: usize = 3;

/// Read and parse the commit pointer, checking only its schema version.
fn read_commit_pointer(
    store: &mut impl crate::commit::CommitControlPort,
    pipeline_id: &str,
    history: &mut crate::commit::HistoryReadContext<'_>,
) -> Result<Option<crate::commit::CommitPointer>, crate::commit::CommitError> {
    read_commit_pointer_object(store, pipeline_id, history)
        .map(|read| read.map(|(_, pointer)| pointer))
}

/// [`read_commit_pointer`], keeping the stored object that was parsed.
fn read_commit_pointer_object(
    store: &mut impl crate::commit::CommitControlPort,
    pipeline_id: &str,
    history: &mut crate::commit::HistoryReadContext<'_>,
) -> Result<
    Option<(crate::commit::VersionedObject, crate::commit::CommitPointer)>,
    crate::commit::CommitError,
> {
    if !crate::commit::valid_segment(pipeline_id) {
        return Err(crate::commit::CommitError::InvalidPointer);
    }
    let pointer = history.complete(store.read(
        &crate::commit::pointer_path(pipeline_id),
        history.timeout(Duration::from_secs(10))?,
    ))?;
    history.check()?;
    let Some(pointer) = pointer else {
        return Ok(None);
    };
    crate::commit::check_pointer_object(&pointer)?;
    let decoded = crate::commit::decode_pointer(&pointer.bytes)?;
    Ok(Some((pointer, decoded)))
}

#[cfg(test)]
#[path = "../../tests/unit/commit/run/tests.rs"]
mod tests;
