//! Terminal recovery: failed and cancelled runs, and expired attempts.
use super::external::{known_destination, known_terminal_refs};
use super::object_revision::decode_pointer_for_write;
use super::{
    CasResult, CommitControlPort, CommitError, ExpiredRun, ExternalRecovery, MAX_POINTER_BYTES,
    ObjectRef, POINTER_SCHEMA_VERSION, RunManifest, TerminalOutcome, TerminalStatus, archive,
    check_pointer_object, manifest_inputs_complete, pointer_path, secret_versions_are_safe,
    valid_digest, valid_segment,
};
use chrono::{DateTime, Utc};
use sha2::Digest;

/// How many attempts of one run may end by an expired lease before its outcome is final: a run
/// that stops its instance every time (out of memory) is not run again forever.
pub const MAX_EXPIRED_ATTEMPTS: usize = 3;

/// Whether the newest terminal outcome of a run (at `reference`) lets the run be claimed
/// again: recovery ended it for an expired lease, and fewer than [`MAX_EXPIRED_ATTEMPTS`] of
/// the run's attempts ended that way.
pub(crate) fn retriable_after_expiry_with_history<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pipeline_id: &str,
    pointer: &super::CommitPointer,
    run_id: &str,
    reference: &ObjectRef,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<bool, CommitError> {
    if !expired(store, reference, timeout, history)? {
        return Ok(false);
    }
    // Expired outcomes of the run in `references`.
    let tally = |store: &mut S,
                 references: &[ObjectRef],
                 history: &mut super::HistoryReadContext<'_>|
     -> Result<usize, CommitError> {
        let mut count = 0;
        for reference in references
            .iter()
            .filter(|reference| super::archive::run_terminal_ref(reference, pipeline_id, run_id))
        {
            if expired(store, reference, timeout, history)? {
                count += 1;
                history.check()?;
            }
        }
        Ok(count)
    };
    let mut count = tally(store, &pointer.terminal_outcomes, history)?;
    // Through a current run index only the segments holding an outcome of the run are read; any
    // failure there counts the whole chain instead.
    let mut archived = 0;
    let indexed = match super::run_index::listed_segments(
        store,
        pipeline_id,
        pointer,
        run_id,
        timeout,
        history,
    )? {
        Some(super::run_index::Listed::Absent) => Ok(()),
        Some(super::run_index::Listed::Segments(segments)) => archive::visit_listed(
            store,
            pipeline_id,
            &segments,
            timeout,
            history,
            |store, segment, history| {
                archived += tally(store, &segment.terminal_outcomes, history)?;
                Ok(None::<()>)
            },
        )
        .map(|_| ()),
        None => Err(CommitError::InvalidPointer),
    };
    match indexed {
        Ok(()) => count += archived,
        Err(error) if super::run_index::stops(&error) => return Err(error),
        Err(_) => {
            archive::walk_with_history_store(
                store,
                pipeline_id,
                pointer.archive_head.as_ref(),
                timeout,
                history,
                |store, segment, history| {
                    count += tally(store, &segment.terminal_outcomes, history)?;
                    Ok(None::<()>)
                },
            )?;
        }
    }
    history.check()?;
    let limit = if pointer.schema_version >= super::POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE
        && super::continuation::maintenance_for_run(
            store,
            pipeline_id,
            pointer,
            run_id,
            timeout,
            history,
        )? {
        super::MAX_CONTINUATION_ATTEMPTS
    } else {
        MAX_EXPIRED_ATTEMPTS
    };
    Ok(count < limit)
}

fn expired<S: CommitControlPort + ?Sized>(
    store: &mut S,
    reference: &ObjectRef,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<bool, CommitError> {
    if !reference.path.starts_with("outcomes/") {
        return Ok(false);
    }
    let bytes = history.complete(super::read_verified_record(
        store,
        reference,
        history.timeout(timeout)?,
    ))?;
    let outcome: TerminalOutcome =
        serde_json::from_slice(&bytes).map_err(|_| CommitError::InvalidManifest)?;
    Ok(outcome.status == TerminalStatus::Failed && outcome.ended_by_expiry)
}

/// Release the active attempt without a terminal outcome, so the same `run_id`
/// can be claimed again. A destination uses this only when it kept complete,
/// verified staging of the run and its publication failed; no stream view,
/// cursor checkpoint or terminal record changes.
#[allow(clippy::too_many_arguments)]
pub fn release_run_for_retry(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    now: DateTime<Utc>,
    timeout: std::time::Duration,
) -> Result<u64, CommitError> {
    if !valid_segment(pipeline_id)
        || !valid_segment(run_id)
        || !valid_segment(attempt_id)
        || !valid_segment(owner)
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let pointer_path = pointer_path(pipeline_id);
    for _ in 0..3 {
        let current = store
            .read(&pointer_path, timeout)?
            .ok_or(CommitError::FencedOwner)?;
        check_pointer_object(&current)?;
        let mut pointer = decode_pointer_for_write(&current.bytes, store)?;
        let Some(active) = pointer.active_run.as_ref() else {
            // Already released by an earlier call of this attempt.
            return Ok(current.generation);
        };
        if active.run_id != run_id
            || active.attempt_id != attempt_id
            || active.owner != owner
            || active.fence != fence
        {
            return Err(CommitError::FencedOwner);
        }
        if active.lease_expired(now) {
            return Err(CommitError::LeaseExpired);
        }
        pointer.active_run = None;
        let bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
        match store.compare_and_swap(&pointer_path, Some(current.generation), bytes, timeout)? {
            CasResult::Written { generation } => return Ok(generation),
            CasResult::Conflict => {}
        }
    }
    Err(CommitError::ConcurrentModification)
}

/// Publish a failed or cancelled terminal outcome without changing any
/// committed stream view or cursor checkpoint.
#[allow(clippy::too_many_arguments)]
pub fn finish_failed_run(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    now: DateTime<Utc>,
    status: TerminalStatus,
    safe_error_code: Option<&str>,
    timeout: std::time::Duration,
) -> Result<u64, CommitError> {
    finish_failed_run_with_diagnostic(
        store,
        pipeline_id,
        run_id,
        attempt_id,
        owner,
        fence,
        now,
        status,
        safe_error_code,
        timeout,
        None,
        None,
    )
}

/// Publish a failed outcome with safe source HTTP evidence under the same fence.
/// Existing callers and records without diagnostics retain the diagnostic-free contract.
#[allow(clippy::too_many_arguments)]
pub fn finish_failed_run_with_diagnostic(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    now: DateTime<Utc>,
    status: TerminalStatus,
    safe_error_code: Option<&str>,
    timeout: std::time::Duration,
    http_error: Option<crate::execution::SourceHttpDiagnostic>,
    execution_failure: Option<crate::execution::ExecutionFailure>,
) -> Result<u64, CommitError> {
    finish_failed_run_with_evidence(
        store,
        super::Holder {
            pipeline_id,
            run_id,
            attempt_id,
            owner,
            fence,
        },
        now,
        status,
        safe_error_code,
        timeout,
        FailureEvidence {
            http_error: http_error.as_ref(),
            execution_failure,
            step_failure: None,
        },
    )
}

#[derive(Clone, Copy, Default)]
struct FailureEvidence<'a> {
    http_error: Option<&'a crate::execution::SourceHttpDiagnostic>,
    execution_failure: Option<crate::execution::ExecutionFailure>,
    step_failure: Option<&'a super::PersistedStepFailure>,
}

pub(crate) fn finish_schema_drift_refusal(
    store: &mut impl CommitControlPort,
    holder: super::Holder<'_>,
    now: DateTime<Utc>,
    class: crate::schema_drift::DriftClass,
    schema_changes: Vec<crate::schema_drift::DriftDiagnostic>,
    timeout: std::time::Duration,
) -> Result<u64, CommitError> {
    let step = super::PersistedStepFailure {
        step: "preflight".to_owned(),
        diagnostic_code: Some(class.code().to_owned()),
        component: Some("commit".to_owned()),
        schema_changes,
    };
    finish_failed_run_with_evidence(
        store,
        holder,
        now,
        TerminalStatus::Failed,
        Some(class.code()),
        timeout,
        FailureEvidence {
            step_failure: Some(&step),
            ..FailureEvidence::default()
        },
    )
}

fn finish_failed_run_with_evidence(
    store: &mut impl CommitControlPort,
    holder: super::Holder<'_>,
    now: DateTime<Utc>,
    status: TerminalStatus,
    safe_error_code: Option<&str>,
    timeout: std::time::Duration,
    evidence: FailureEvidence<'_>,
) -> Result<u64, CommitError> {
    if evidence.http_error.is_some_and(|error| {
        !error.is_valid()
            || status != TerminalStatus::Failed
            || safe_error_code != Some("execution_failed")
    }) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    if evidence.execution_failure.is_some()
        && (status != TerminalStatus::Failed
            || safe_error_code != Some("execution_failed")
            || evidence.http_error.is_some())
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    // A transient store failure is retried: an attempt whose write landed is recognized by
    // the outcome the pointer already references.
    let mut attempts = 0;
    let mut history = super::HistoryReadContext::new(timeout, None);
    loop {
        attempts += 1;
        match traced_finish_failed(|| {
            finish_failed_run_once(
                &mut *store,
                holder.pipeline_id,
                holder.run_id,
                holder.attempt_id,
                holder.owner,
                holder.fence,
                now,
                status,
                safe_error_code,
                timeout,
                attempts > 1,
                None,
                evidence,
                &mut history,
            )
        }) {
            Err(CommitError::StoreFailure) if attempts < 3 => {}
            result => return result,
        }
    }
}

pub(super) fn valid_terminal_error_code(code: &str) -> bool {
    matches!(
        code,
        "execution_failed"
            | "commit_failed"
            | "cancelled"
            | "empty_overwrite_rejected"
            | crate::quality::CODE_CHECK_FAILED
            | crate::schema_drift::CODE_UNDECLARED
    ) || crate::mapping::is_run_code(code)
        || crate::schema_drift::DriftClass::ALL
            .iter()
            .any(|class| class.code() == code)
}

/// Fence a failed checkpoint against the exact generation its publication could still change.
pub(super) fn finish_failed_checkpoint(
    store: &mut impl CommitControlPort,
    holder: &super::Holder<'_>,
    expected_generation: u64,
    now: DateTime<Utc>,
    timeout: std::time::Duration,
) -> Result<u64, CommitError> {
    traced_finish_failed(|| {
        finish_failed_run_once(
            &mut *store,
            holder.pipeline_id,
            holder.run_id,
            holder.attempt_id,
            holder.owner,
            holder.fence,
            now,
            TerminalStatus::Failed,
            Some("commit_failed"),
            timeout,
            false,
            Some(expected_generation),
            FailureEvidence::default(),
            &mut super::HistoryReadContext::new(timeout, None),
        )
    })
}

/// Run one write of a failed or cancelled run's terminal outcome inside the span
/// `runnel.commit.finish_failed`, so the write that records the failure is itself traced. A failed
/// write ends the span with Error status and the closed code of its error as `reason`; a retried
/// write is one span for each attempt.
fn traced_finish_failed(
    write: impl FnOnce() -> Result<u64, CommitError>,
) -> Result<u64, CommitError> {
    #[cfg(feature = "otel")]
    {
        let span = crate::telemetry::Phase::start("runnel.commit.finish_failed");
        let result = write();
        match &result {
            Ok(_) => span.finish(false),
            Err(error) => span.fail(super::safe_commit_error(error)),
        }
        result
    }
    #[cfg(not(feature = "otel"))]
    write()
}

#[allow(clippy::too_many_arguments)]
fn finish_failed_run_once(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    now: DateTime<Utc>,
    status: TerminalStatus,
    safe_error_code: Option<&str>,
    timeout: std::time::Duration,
    retrying: bool,
    expected_generation: Option<u64>,
    evidence: FailureEvidence<'_>,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<u64, CommitError> {
    if !valid_segment(pipeline_id)
        || !valid_segment(run_id)
        || !valid_segment(attempt_id)
        || !valid_segment(owner)
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    if !matches!(status, TerminalStatus::Failed | TerminalStatus::Cancelled)
        || safe_error_code.is_some_and(|code| !valid_terminal_error_code(code))
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let pointer_path = pointer_path(pipeline_id);
    let current = store.read(&pointer_path, history.timeout(timeout)?);
    history.check()?;
    let current = current?.ok_or(CommitError::FencedOwner)?;
    if expected_generation.is_some_and(|expected| expected != current.generation) {
        return Err(CommitError::ConcurrentModification);
    }
    check_pointer_object(&current)?;
    let mut pointer = decode_pointer_for_write(&current.bytes, store)?;
    let path = format!("outcomes/{pipeline_id}/{run_id}/{attempt_id}.json");
    // Retrying after a store failure: the failed attempt may have ended the run already.
    if retrying
        && pointer.active_run.is_none()
        && pointer
            .terminal_outcomes
            .iter()
            .any(|outcome| outcome.path == path)
    {
        return Ok(current.generation);
    }
    let active = pointer
        .active_run
        .as_ref()
        .ok_or(CommitError::FencedOwner)?;
    if active.run_id != run_id
        || active.attempt_id != attempt_id
        || active.owner != owner
        || active.fence != fence
    {
        return Err(CommitError::FencedOwner);
    }
    if active.lease_expired(now) {
        return Err(CommitError::LeaseExpired);
    }
    let resolved_secret_versions = active.resolved_secret_versions.clone();
    let outcome = TerminalOutcome {
        source_schema_observations: active.source_schema_observations.clone(),
        schema_version: POINTER_SCHEMA_VERSION,
        pipeline_id: pipeline_id.to_owned(),
        run_id: run_id.to_owned(),
        attempt_id: attempt_id.to_owned(),
        status,
        finished_at: super::terminal_finished_at(active.created_at, now),
        created_at: active.created_at,
        manifest_inputs: active.manifest_inputs.clone(),
        cursor_boundaries: active.cursor_boundaries.clone(),
        safe_error_code: safe_error_code.map(str::to_owned),
        http_error: evidence.http_error.cloned(),
        execution_failure: evidence.execution_failure,
        step_failure: evidence.step_failure.cloned(),
        resolved_secret_versions,
        ended_by_expiry: false,
    };
    let bytes = serde_json::to_vec(&outcome).map_err(|_| CommitError::InvalidPreparedOutput)?;
    let created = store.create_immutable(&path, bytes.clone(), history.timeout(timeout)?);
    history.check()?;
    // An adopted record is the one stored: its digest and size are the stored bytes', not ours.
    let (record_generation, record_bytes) = match created {
        Ok(generation) => (generation, bytes),
        Err(_) => match store.read(&path, history.timeout(timeout)?)? {
            Some(existing) if existing.generation > 0 && existing.bytes == bytes => {
                (existing.generation, existing.bytes)
            }
            _ => return Err(CommitError::StoreFailure),
        },
    };
    let reference = ObjectRef {
        path,
        generation: record_generation,
        sha256: hex::encode(sha2::Sha256::digest(&record_bytes)),
        bytes: record_bytes.len() as u64,
        records: 0,
    };
    pointer.terminal_outcomes.push(reference.clone());
    pointer.active_run = None;
    archive::archive_overflow_with_history(store, pipeline_id, &mut pointer, timeout, history)
        .map_err(super::history_read::compatibility_error)?;
    let pointer_bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
    if pointer_bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::PointerTooLarge);
    }
    match store.compare_and_swap(
        &pointer_path,
        Some(current.generation),
        pointer_bytes.clone(),
        history.timeout(timeout)?,
    ) {
        Ok(CasResult::Written { generation }) => Ok(generation),
        Ok(CasResult::Conflict) | Err(_) => {
            history.check()?;
            let current = store.read(&pointer_path, history.timeout(timeout)?);
            history.check()?;
            let current = current?.ok_or(CommitError::StoreFailure)?;
            check_pointer_object(&current)?;
            let mut latest = decode_pointer_for_write(&current.bytes, store)?;
            if current.bytes == pointer_bytes {
                return Ok(current.generation);
            }
            if latest
                .terminal_outcomes
                .iter()
                .any(|item| item == &reference)
            {
                return Ok(current.generation);
            }
            if expected_generation.is_some_and(|expected| expected != current.generation) {
                return Err(CommitError::ConcurrentModification);
            }
            let active = latest.active_run.as_ref().ok_or(CommitError::FencedOwner)?;
            if active.run_id != run_id
                || active.attempt_id != attempt_id
                || active.owner != owner
                || active.fence != fence
            {
                return Err(CommitError::FencedOwner);
            }
            if active.lease_expired(now) {
                return Err(CommitError::LeaseExpired);
            }
            latest.terminal_outcomes.push(reference.clone());
            latest.active_run = None;
            archive::archive_overflow_with_history(
                store,
                pipeline_id,
                &mut latest,
                timeout,
                history,
            )
            .map_err(super::history_read::compatibility_error)?;
            let retry_bytes =
                serde_json::to_vec(&latest).map_err(|_| CommitError::InvalidPointer)?;
            if retry_bytes.len() > MAX_POINTER_BYTES {
                return Err(CommitError::PointerTooLarge);
            }
            match store.compare_and_swap(
                &pointer_path,
                Some(current.generation),
                retry_bytes.clone(),
                history.timeout(timeout)?,
            ) {
                Ok(CasResult::Written { generation }) => Ok(generation),
                Ok(CasResult::Conflict) | Err(_) => {
                    history.check()?;
                    let authority = store.read(&pointer_path, history.timeout(timeout)?);
                    history.check()?;
                    let authority = authority?.ok_or(CommitError::StoreFailure)?;
                    check_pointer_object(&authority)?;
                    let pointer = decode_pointer_for_write(&authority.bytes, store)?;
                    if authority.bytes == retry_bytes
                        || pointer
                            .terminal_outcomes
                            .iter()
                            .any(|item| item == &reference)
                    {
                        Ok(authority.generation)
                    } else {
                        Err(CommitError::ConcurrentModification)
                    }
                }
            }
        }
    }
}

/// Reconcile an expired active attempt using only its exact deterministic paths.
/// An unreferenced prepared success is inspected but never made reachable.
pub fn recover_expired_run(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    now: DateTime<Utc>,
    timeout: std::time::Duration,
) -> Result<Option<RunManifest>, CommitError> {
    let mut history = super::HistoryReadContext::new(timeout, None);
    recover_expired_run_with_history(store, pipeline_id, now, timeout, &mut history)
        .map_err(super::history_read::compatibility_error)
}

/// Share one history deadline and cancellation signal with nested lookups.
pub fn recover_expired_run_with_history(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    now: DateTime<Utc>,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<Option<RunManifest>, CommitError> {
    recover_expired_run_guarded_with_history(store, pipeline_id, now, timeout, history, None, None)
}

/// `observed` is the pointer an earlier phase of the same run read: the first round uses it
/// instead of reading the pointer again. Every write here is a compare-and-swap on the generation
/// of the pointer it decided on, so a stale observation loses that swap and the next round reads
/// the pointer afresh.
pub(crate) fn recover_expired_run_guarded_with_history(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    now: DateTime<Utc>,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
    expected: Option<(&str, &[crate::execution::DestinationSecretPin])>,
    mut observed: Option<super::VersionedObject>,
) -> Result<Option<RunManifest>, CommitError> {
    history.check()?;
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    let mut target: Option<(String, String)> = None;
    for _ in 0..16 {
        history.check()?;
        let object = match observed.take() {
            Some(object) => Some(object),
            None => history
                .complete(store.read(&pointer_path(pipeline_id), history.timeout(timeout)?))?,
        };
        let Some(object) = object else {
            return Ok(None);
        };
        check_pointer_object(&object)?;
        history.check()?;
        let mut pointer = decode_pointer_for_write(&object.bytes, store)?;
        known_terminal_refs(&pointer.terminal_outcomes)?;
        if let Some((run_id, attempt_id)) = &target {
            let outcome_path = format!("outcomes/{pipeline_id}/{run_id}/{attempt_id}.json");
            if pointer
                .terminal_outcomes
                .iter()
                .any(|entry| entry.path == outcome_path)
            {
                return super::materialize_run_manifest_with_history(
                    store,
                    pipeline_id,
                    run_id,
                    timeout,
                    history,
                )
                .map(Some);
            }
        }
        let Some(active) = pointer.active_run.clone() else {
            let Some(last) = pointer.terminal_outcomes.last() else {
                return Ok(None);
            };
            let Some(run_id) = last.path.split('/').nth(2) else {
                return Err(CommitError::InvalidPointer);
            };
            // The newest outcome's manifest is normally written already: read it instead of
            // rebuilding it, which would re-read the run's record and outputs only to find the
            // same bytes. A missing one (a crash before it was written), or one of another
            // attempt, is materialized as before.
            if let Some(manifest) =
                stored_manifest_of(store, pipeline_id, &pointer, last, run_id, timeout, history)?
            {
                return Ok(Some(manifest));
            }
            return super::materialize_run_manifest_with_history(
                store,
                pipeline_id,
                run_id,
                timeout,
                history,
            )
            .map(Some);
        };
        if let Some((destination_type, pins)) = expected {
            super::destination_secret::require_recovery_pins(&active, destination_type, pins)?;
        }
        known_destination(&active.manifest_inputs.destination_type)?;
        if !valid_segment(&active.run_id)
            || !valid_segment(&active.attempt_id)
            || !valid_segment(&active.owner)
            || active.fence == 0
            || active.created_at.is_none()
            || active
                .created_at
                .is_some_and(|created| created > active.lease_deadline)
            || !manifest_inputs_complete(&active.manifest_inputs)
            || active.cursor_boundaries.iter().any(|(stream, digest)| {
                !active
                    .manifest_inputs
                    .selected_stream_names
                    .contains(stream)
                    || !valid_digest(digest)
            })
            || !secret_versions_are_safe(&active.resolved_secret_versions)
        {
            return Err(CommitError::InvalidPointer);
        }
        match &target {
            None => target = Some((active.run_id.clone(), active.attempt_id.clone())),
            Some((run_id, attempt_id))
                if run_id == &active.run_id && attempt_id == &active.attempt_id => {}
            Some(_) => return Err(CommitError::FencedOwner),
        }
        if !active.lease_expired(now) {
            return Err(CommitError::LeaseAlreadyHeld);
        }
        // The run's registered destination reconciles durable provider-side
        // state first: it may publish the attempt, or forbid terminalizing it.
        let reader = crate::destinations::registered(&active.manifest_inputs.destination_type)
            .and_then(|registration| registration.terminal_records.clone());
        if let Some(reader) = reader {
            let expired = ExpiredRun {
                pointer_generation: object.generation,
                active: &active,
            };
            let recovered = reader.recover_expired_with_history(
                &mut *store,
                pipeline_id,
                &expired,
                now,
                timeout,
                history,
            );
            match history.complete(recovered)? {
                ExternalRecovery::Committed => {
                    return super::materialize_run_manifest_with_history(
                        store,
                        pipeline_id,
                        &active.run_id,
                        timeout,
                        history,
                    )
                    .map(Some);
                }
                ExternalRecovery::ReconciliationRequired => {
                    return Err(CommitError::ProviderReconciliationRequired);
                }
                ExternalRecovery::NotApplicable => {}
            }
        }
        let commit_path = format!(
            "commits/{pipeline_id}/{}/{}.json",
            active.run_id, active.attempt_id
        );
        // This read is intentionally advisory: even a valid prepared success is never promoted.
        let _unreachable_success =
            history.complete(store.read(&commit_path, history.timeout(timeout)?))?;
        let outcome_path = format!(
            "outcomes/{pipeline_id}/{}/{}.json",
            active.run_id, active.attempt_id
        );
        let (outcome, bytes, outcome_generation) =
            match history.complete(store.read(&outcome_path, history.timeout(timeout)?))? {
                Some(existing) => {
                    if existing.generation == 0 {
                        return Err(CommitError::InvalidManifest);
                    }
                    let outcome: TerminalOutcome = serde_json::from_slice(&existing.bytes)
                        .map_err(|_| CommitError::InvalidManifest)?;
                    if outcome.pipeline_id != pipeline_id
                        || outcome.run_id != active.run_id
                        || outcome.attempt_id != active.attempt_id
                        || outcome.schema_version != POINTER_SCHEMA_VERSION
                        || !matches!(
                            outcome.status,
                            TerminalStatus::Failed | TerminalStatus::Cancelled
                        )
                        || outcome.created_at != active.created_at
                        || outcome.manifest_inputs != active.manifest_inputs
                        || outcome.cursor_boundaries != active.cursor_boundaries
                        || outcome.resolved_secret_versions != active.resolved_secret_versions
                        || !manifest_inputs_complete(&outcome.manifest_inputs)
                        || outcome
                            .safe_error_code
                            .as_deref()
                            .is_some_and(|code| !valid_terminal_error_code(code))
                        || !outcome.source_schema_observations_are_valid()
                        || outcome.source_schema_observations != active.source_schema_observations
                        || !outcome.http_error_is_valid()
                        || !outcome.execution_failure_is_valid()
                    {
                        return Err(CommitError::InvalidManifest);
                    }
                    (outcome, existing.bytes, existing.generation)
                }
                None => {
                    let outcome = TerminalOutcome {
                        source_schema_observations: active.source_schema_observations.clone(),
                        schema_version: POINTER_SCHEMA_VERSION,
                        pipeline_id: pipeline_id.into(),
                        run_id: active.run_id.clone(),
                        attempt_id: active.attempt_id.clone(),
                        status: TerminalStatus::Failed,
                        // Expiry is deterministic across recovery contenders. A lease deadline
                        // is already past `created_at`; the floor only keeps every terminal
                        // path on one rule.
                        finished_at: super::terminal_finished_at(
                            active.created_at,
                            active.lease_deadline,
                        ),
                        created_at: active.created_at,
                        manifest_inputs: active.manifest_inputs.clone(),
                        cursor_boundaries: active.cursor_boundaries.clone(),
                        safe_error_code: Some("execution_failed".into()),
                        http_error: None,
                        execution_failure: None,
                        step_failure: None,
                        resolved_secret_versions: active.resolved_secret_versions.clone(),
                        // Only destinations whose run claims a retried run ID say so.
                        ended_by_expiry: crate::destinations::retries_expired_runs(
                            &active.manifest_inputs.destination_type,
                        ),
                    };
                    let bytes =
                        serde_json::to_vec(&outcome).map_err(|_| CommitError::InvalidManifest)?;
                    match history.complete(store.create_immutable(
                        &outcome_path,
                        bytes.clone(),
                        history.timeout(timeout)?,
                    )) {
                        Ok(generation) => (outcome, bytes, generation),
                        Err(_) => continue,
                    }
                }
            };
        let reference = ObjectRef {
            path: outcome_path,
            generation: outcome_generation,
            sha256: hex::encode(sha2::Sha256::digest(&bytes)),
            bytes: bytes.len() as u64,
            records: 0,
        };
        if pointer
            .terminal_outcomes
            .iter()
            .any(|entry| entry.path == reference.path)
        {
            continue;
        }
        // Fence against the precise expired owner and epoch observed above.
        let still_active = pointer.active_run.as_ref().is_some_and(|current| {
            current.run_id == active.run_id
                && current.attempt_id == active.attempt_id
                && current.owner == active.owner
                && current.fence == active.fence
                && current.lease_expired(now)
        });
        if !still_active {
            continue;
        }
        pointer.terminal_outcomes.push(reference);
        pointer.active_run = None;
        archive::archive_overflow_with_history(store, pipeline_id, &mut pointer, timeout, history)?;
        history.check()?;
        let next = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
        if next.len() > MAX_POINTER_BYTES {
            return Err(CommitError::PointerTooLarge);
        }
        match history.complete(store.compare_and_swap(
            &pointer_path(pipeline_id),
            Some(object.generation),
            next.clone(),
            history.timeout(timeout)?,
        )) {
            Ok(CasResult::Written { .. }) => {
                return super::materialize_run_manifest_with_history(
                    store,
                    pipeline_id,
                    &outcome.run_id,
                    timeout,
                    history,
                )
                .map(Some);
            }
            Ok(CasResult::Conflict) => continue,
            Err(_) => {
                let latest = history
                    .complete(store.read(&pointer_path(pipeline_id), history.timeout(timeout)?))?
                    .ok_or_else(|| history.storage_error(CommitError::StoreFailure))?;
                if latest.bytes == next {
                    return super::materialize_run_manifest_with_history(
                        store,
                        pipeline_id,
                        &outcome.run_id,
                        timeout,
                        history,
                    )
                    .map(Some);
                }
                if latest.generation != object.generation {
                    continue;
                }
                match history.complete(store.compare_and_swap(
                    &pointer_path(pipeline_id),
                    Some(object.generation),
                    next.clone(),
                    history.timeout(timeout)?,
                )) {
                    Ok(CasResult::Written { .. }) => {
                        return super::materialize_run_manifest_with_history(
                            store,
                            pipeline_id,
                            &outcome.run_id,
                            timeout,
                            history,
                        )
                        .map(Some);
                    }
                    Ok(CasResult::Conflict) => continue,
                    Err(_) => {
                        let latest = history
                            .complete(
                                store.read(&pointer_path(pipeline_id), history.timeout(timeout)?),
                            )?
                            .ok_or_else(|| history.storage_error(CommitError::StoreFailure))?;
                        if latest.bytes == next {
                            return super::materialize_run_manifest_with_history(
                                store,
                                pipeline_id,
                                &outcome.run_id,
                                timeout,
                                history,
                            )
                            .map(Some);
                        }
                        if latest.generation == object.generation {
                            return history.complete(Err(CommitError::StoreFailure));
                        }
                        continue;
                    }
                }
            }
        }
    }
    Err(CommitError::ConcurrentModification)
}

/// The stored manifest of the terminal record `last`, when it exists, names the same pipeline,
/// run and attempt, and agrees with what the pointer holds of that record (see
/// [`agrees_with_pointer`]). `None` sends the caller to materialize it, which compares the stored
/// bytes with the rebuilt manifest.
fn stored_manifest_of<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pipeline_id: &str,
    pointer: &super::CommitPointer,
    last: &ObjectRef,
    run_id: &str,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<Option<RunManifest>, CommitError> {
    let parts = last.path.split('/').collect::<Vec<_>>();
    let Some(attempt_id) = (parts.len() == 4)
        .then(|| parts[3].strip_suffix(".json"))
        .flatten()
        .filter(|attempt_id| !attempt_id.is_empty())
    else {
        return Ok(None);
    };
    if !valid_segment(run_id) {
        return Ok(None);
    }
    let path = super::run_manifest_path(pipeline_id, run_id);
    let stored = history.complete(store.read(&path, history.timeout(timeout)?))?;
    history.check()?;
    Ok(stored
        .filter(|object| object.generation > 0 && object.bytes.len() <= MAX_POINTER_BYTES)
        .and_then(|object| serde_json::from_slice::<RunManifest>(&object.bytes).ok())
        .filter(|manifest| {
            manifest.pipeline_id == pipeline_id
                && manifest.run_id == run_id
                && manifest.attempt_id == attempt_id
                && agrees_with_pointer(manifest, pointer, last)
        }))
}

/// Whether a stored manifest agrees with what the pointer already holds of its terminal record,
/// without any read. No digest of the manifest exists in the pointer or in the record, so this is a
/// cross-check, not a proof: for a commit record, the status, the record count of the reference,
/// and each output's stream, generation, digest, size and record count against the history entries
/// that reference the record (when they are still inline; for a part a migration rewrote, the stream
/// and the record count only); for a failure or cancellation, no output.
/// Fields the pointer does not hold (timestamps, configuration digests, cursor boundaries, schema
/// observations, checkpoint outputs) are not checked. Any other record is always rebuilt.
fn agrees_with_pointer(
    manifest: &RunManifest,
    pointer: &super::CommitPointer,
    last: &ObjectRef,
) -> bool {
    if manifest.counts.output_objects != manifest.outputs.len() {
        return false;
    }
    if last.path.starts_with("outcomes/") {
        return manifest.status != TerminalStatus::Succeeded
            && manifest.outputs.is_empty()
            && manifest.counts.records == 0;
    }
    if !last.path.starts_with("commits/")
        || manifest.status != TerminalStatus::Succeeded
        || manifest.counts.records != last.records
    {
        return false;
    }
    let entries = pointer
        .history
        .iter()
        .filter(|entry| entry.prepared_record.as_ref() == Some(last))
        .collect::<Vec<_>>();
    if entries.is_empty() {
        // Archived out of the inline window: only the counts above are checked.
        return true;
    }
    let committed = entries.iter().flat_map(|entry| {
        entry
            .objects
            .iter()
            .map(move |object| (&entry.stream, object))
    });
    manifest.outputs.len()
        == entries
            .iter()
            .map(|entry| entry.objects.len())
            .sum::<usize>()
        && manifest
            .outputs
            .iter()
            .zip(committed)
            .all(|(output, (stream, object))| {
                &output.stream == stream
                    && output.records == object.records
                    // A part a migration rewrote replaced the one the run wrote, which is deleted
                    // by then: the manifest names that one, with its own generation, digest and
                    // size, and rebuilding the manifest would read it. The rows are the same.
                    && (super::contract_version::names_the_part_replaced_by(
                        &output.uri,
                        &object.path,
                    )
                        || (output.generation == object.generation
                            && output.sha256 == object.sha256
                            && output.bytes == object.bytes))
            })
}

#[cfg(test)]
#[path = "../../tests/unit/commit/recovery/tests.rs"]
mod tests;
