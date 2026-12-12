//! BigQuery terminal publication and expired-run recovery.
use super::{
    BIGQUERY_COMMIT_PREFIX, BIGQUERY_DESTINATION_TYPE, BigQueryCommitReceipt, BigQueryCommitRecord,
    BigQueryCommittedOutput, PendingBigQueryRecovery, read_bigquery_query_failure_with_history,
    read_bigquery_query_intent_with_history, read_bigquery_query_success_with_history,
    stream_evolution_proof, valid_bigquery_table_ref,
};
use chrono::{DateTime, Utc};
use runnel_core::commit::{
    ActiveRun, CommitControlPort, CommitError, CommitPointer, ExpiredRun, ExternalRecordFacts,
    ExternalRecordRules, ExternalRecovery, ExternalRunExtras, ObjectRef, POINTER_SCHEMA_VERSION,
    RunManifest, SourceSyncMode, TerminalRecordReader, TerminalRunStatus, check_pointer_object,
    external_run_manifest, manifest_inputs_complete, read_verified_record, valid_digest,
    valid_segment, validate_external_record,
};
use sha2::Digest;

/// Publish confirmed BigQuery outputs and their cursors through one pointer
/// CAS. The immutable record and pointer reference make a lost CAS response
/// retryable without treating destination tables as GCS objects.
#[allow(clippy::too_many_arguments)]
pub fn commit_bigquery_query_success<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    expected_generation: u64,
    now: DateTime<Utc>,
    timeout: std::time::Duration,
) -> Result<BigQueryCommitReceipt, CommitError> {
    let mut history = runnel_core::commit::HistoryReadContext::new(timeout, None);
    commit_bigquery_query_success_inner(
        store,
        connection_id,
        run_id,
        attempt_id,
        owner,
        fence,
        expected_generation,
        now,
        timeout,
        false,
        &mut history,
    )
    .map_err(runnel_core::commit::history_compatibility_error)
}

/// Recover an expired BigQuery attempt only when its recorded provider job
/// completed successfully; otherwise leave the ordinary failed-run recovery
/// path in control.
pub fn recover_bigquery_query_success<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    now: DateTime<Utc>,
    timeout: std::time::Duration,
) -> Result<Option<BigQueryCommitReceipt>, CommitError> {
    let mut history = runnel_core::commit::HistoryReadContext::new(timeout, None);
    recover_bigquery_query_success_with_history(store, connection_id, now, timeout, &mut history)
        .map_err(runnel_core::commit::history_compatibility_error)
}

pub fn recover_bigquery_query_success_with_history<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    now: DateTime<Utc>,
    timeout: std::time::Duration,
    history: &mut runnel_core::commit::HistoryReadContext<'_>,
) -> Result<Option<BigQueryCommitReceipt>, CommitError> {
    history.check()?;
    let pointer_path = runnel_core::commit::pointer_path(connection_id);
    let Some(current) = history.complete(store.read(&pointer_path, history.timeout(timeout)?))?
    else {
        return Ok(None);
    };
    check_pointer_object(&current)?;
    let pointer: CommitPointer =
        serde_json::from_slice(&current.bytes).map_err(|_| CommitError::InvalidPointer)?;
    if !pointer.has_valid_schema_version() {
        return Err(CommitError::InvalidPointer);
    }
    let Some(active) = pointer.active_run.as_ref() else {
        return Ok(None);
    };
    if active.lease_deadline > now {
        return Err(CommitError::LeaseAlreadyHeld);
    }
    promote_expired_success(
        store,
        connection_id,
        current.generation,
        active,
        now,
        timeout,
        history,
    )
}

/// Promote the observed expired attempt when its intent has matching success
/// evidence. The commit is fenced on the observed generation, owner, and fence.
fn promote_expired_success<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    pointer_generation: u64,
    active: &ActiveRun,
    now: DateTime<Utc>,
    timeout: std::time::Duration,
    history: &mut runnel_core::commit::HistoryReadContext<'_>,
) -> Result<Option<BigQueryCommitReceipt>, CommitError> {
    let (run_id, attempt_id) = (&active.run_id, &active.attempt_id);
    let Some(intent) = read_bigquery_query_intent_with_history(
        store,
        connection_id,
        run_id,
        attempt_id,
        timeout,
        history,
    )?
    else {
        return Ok(None);
    };
    if intent.proposed_streams.is_empty()
        || read_bigquery_query_success_with_history(
            store,
            connection_id,
            run_id,
            attempt_id,
            timeout,
            history,
        )?
        .is_none()
    {
        return Ok(None);
    }
    commit_bigquery_query_success_inner(
        store,
        connection_id,
        run_id,
        attempt_id,
        &active.owner,
        active.fence,
        pointer_generation,
        now,
        timeout,
        true,
        history,
    )
    .map(Some)
}

/// Read a stale active run's immutable BigQuery intent without terminalizing
/// it. Callers must reconcile the stable provider job before invoking generic
/// expired-run recovery, because an intent alone cannot prove the query failed.
pub fn pending_bigquery_recovery<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    now: DateTime<Utc>,
    timeout: std::time::Duration,
) -> Result<Option<PendingBigQueryRecovery>, CommitError> {
    let mut history = runnel_core::commit::HistoryReadContext::new(timeout, None);
    pending_bigquery_recovery_with_history(store, connection_id, now, timeout, &mut history)
        .map_err(runnel_core::commit::history_compatibility_error)
}

pub fn pending_bigquery_recovery_with_history<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    now: DateTime<Utc>,
    timeout: std::time::Duration,
    history: &mut runnel_core::commit::HistoryReadContext<'_>,
) -> Result<Option<PendingBigQueryRecovery>, CommitError> {
    history.check()?;
    if !valid_segment(connection_id) {
        return Err(CommitError::InvalidConnectionId);
    }
    let Some(object) = history.complete(store.read(
        &runnel_core::commit::pointer_path(connection_id),
        history.timeout(timeout)?,
    ))?
    else {
        return Ok(None);
    };
    check_pointer_object(&object)?;
    let pointer: CommitPointer =
        serde_json::from_slice(&object.bytes).map_err(|_| CommitError::InvalidPointer)?;
    if !pointer.has_valid_schema_version() {
        return Err(CommitError::InvalidPointer);
    }
    let Some(active_run) = pointer.active_run else {
        return Ok(None);
    };
    if active_run.lease_deadline > now {
        return Err(CommitError::LeaseAlreadyHeld);
    }
    let Some(intent) = read_bigquery_query_intent_with_history(
        store,
        connection_id,
        &active_run.run_id,
        &active_run.attempt_id,
        timeout,
        history,
    )?
    else {
        return Ok(None);
    };
    if intent.proposed_streams.is_empty() {
        return Err(CommitError::InvalidPointer);
    }
    if read_bigquery_query_success_with_history(
        store,
        connection_id,
        &active_run.run_id,
        &active_run.attempt_id,
        timeout,
        history,
    )?
    .is_some()
    {
        return Ok(None);
    }
    if read_bigquery_query_failure_with_history(
        store,
        connection_id,
        &active_run.run_id,
        &active_run.attempt_id,
        timeout,
        history,
    )?
    .is_some()
    {
        return Ok(None);
    }
    Ok(Some(PendingBigQueryRecovery {
        pointer_generation: object.generation,
        active_run,
        intent,
    }))
}

#[allow(clippy::too_many_arguments)]
fn commit_bigquery_query_success_inner<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    expected_generation: u64,
    now: DateTime<Utc>,
    timeout: std::time::Duration,
    allow_expired_lease: bool,
    history: &mut runnel_core::commit::HistoryReadContext<'_>,
) -> Result<BigQueryCommitReceipt, CommitError> {
    if !valid_segment(connection_id)
        || !valid_segment(run_id)
        || !valid_segment(attempt_id)
        || !valid_segment(owner)
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let intent = read_bigquery_query_intent_with_history(
        store,
        connection_id,
        run_id,
        attempt_id,
        timeout,
        history,
    )?
    .ok_or(CommitError::InvalidPreparedOutput)?;
    let success = read_bigquery_query_success_with_history(
        store,
        connection_id,
        run_id,
        attempt_id,
        timeout,
        history,
    )?
    .ok_or(CommitError::InvalidPreparedOutput)?;
    if intent.proposed_streams.is_empty() {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let pointer_path = runnel_core::commit::pointer_path(connection_id);
    let record_path =
        format!("{BIGQUERY_COMMIT_PREFIX}/{connection_id}/{run_id}/{attempt_id}.json");

    for _ in 0..8 {
        let current = history
            .complete(store.read(&pointer_path, history.timeout(timeout)?))?
            .ok_or(CommitError::FencedOwner)?;
        check_pointer_object(&current)?;
        let pointer: CommitPointer =
            serde_json::from_slice(&current.bytes).map_err(|_| CommitError::InvalidPointer)?;
        if !pointer.has_valid_schema_version() {
            return Err(CommitError::InvalidPointer);
        }
        let owned = pointer.active_run.as_ref().is_some_and(|active| {
            active.run_id == run_id
                && active.attempt_id == attempt_id
                && active.owner == owner
                && active.fence == fence
        });
        // An attempt that still owns the pointer cannot be published yet, so
        // only a replay walks the archive chain for its earlier publication.
        let published = match pointer
            .terminal_outcomes
            .iter()
            .find(|reference| reference.path == record_path)
        {
            Some(reference) => Some(reference.clone()),
            None if !owned => runnel_core::commit::find_terminal_outcome_with_history(
                store,
                connection_id,
                &pointer,
                timeout,
                history,
                |r| r.path == record_path,
            )?,
            None => None,
        };
        if let Some(reference) = &published {
            let bytes = history.complete(read_verified_record(
                store,
                reference,
                history.timeout(timeout)?,
            ))?;
            let record: BigQueryCommitRecord =
                serde_json::from_slice(&bytes).map_err(|_| CommitError::InvalidManifest)?;
            validate_bigquery_commit_record(&record, reference, connection_id, run_id)?;
            return Ok(BigQueryCommitReceipt {
                pointer_generation: current.generation,
                pointer_path,
                record_path,
            });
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
        if active.lease_deadline <= now && !allow_expired_lease {
            return Err(CommitError::LeaseExpired);
        }
        // Recovery must still own the exact pointer incarnation it observed before
        // inspecting the job. Generations are opaque identities, not an ordering.
        // Preserve the active publisher's existing retry behavior here.
        let wrong_generation = if allow_expired_lease {
            current.generation != expected_generation
        } else {
            current.generation < expected_generation
        };
        if wrong_generation
            || active.manifest_inputs.destination_type != BIGQUERY_DESTINATION_TYPE
            || !manifest_inputs_complete(&active.manifest_inputs)
            || intent.proposed_streams.len() != active.manifest_inputs.selected_streams
            || intent.proposed_streams.keys().any(|stream| {
                !active
                    .manifest_inputs
                    .selected_stream_names
                    .contains(stream)
            })
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        if active
            .manifest_inputs
            .selected_stream_names
            .iter()
            .any(|stream| !intent.proposed_streams.contains_key(stream))
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        if intent
            .proposed_cursor_states
            .iter()
            .any(|(stream, _checkpoint)| {
                intent
                    .proposed_streams
                    .get(stream)
                    .is_none_or(|publication| {
                        publication.source_mode != SourceSyncMode::Incremental
                    })
            })
        {
            return Err(CommitError::CursorIdentityMismatch);
        }

        // A stream whose view holds another identity publishes only with the proof the core
        // derives from the recorded schema documents; without one the CAS refuses it.
        let mut outputs = Vec::with_capacity(intent.proposed_streams.len());
        for (stream, publication) in &intent.proposed_streams {
            let evolution = stream_evolution_proof(
                store,
                connection_id,
                &pointer,
                stream,
                &publication.identity,
                history.timeout(timeout)?,
            )?;
            outputs.push(BigQueryCommittedOutput {
                stream: stream.clone(),
                identity: publication.identity.clone(),
                target: publication.target.clone(),
                mode: publication.mode,
                source_mode: publication.source_mode,
                records: publication.records,
                evolution,
            });
        }
        let total_records = outputs
            .iter()
            .try_fold(0_u64, |total, output| total.checked_add(output.records))
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let draft = BigQueryCommitRecord {
            source_schema_observations: intent
                .proposed_streams
                .iter()
                .filter_map(|(stream, publication)| {
                    publication
                        .source_schema_observation
                        .map(|value| (stream.clone(), value))
                })
                .collect(),
            schema_version: POINTER_SCHEMA_VERSION,
            connection_id: connection_id.to_owned(),
            run_id: run_id.to_owned(),
            attempt_id: attempt_id.to_owned(),
            job_id: success.job_id.clone(),
            query_sha256: success.query_sha256.clone(),
            created_at: active.created_at.ok_or(CommitError::InvalidPointer)?,
            finished_at: runnel_core::commit::terminal_finished_at(active.created_at, now),
            manifest_inputs: active.manifest_inputs.clone(),
            cursor_boundaries: active.cursor_boundaries.clone(),
            resolved_secret_versions: active.resolved_secret_versions.clone(),
            outputs: persisted_outputs(&outputs),
            total_records,
            windows_remaining: intent
                .proposed_streams
                .values()
                .any(|stream| stream.windows_remaining),
            partition_states_evicted: intent
                .proposed_streams
                .values()
                .fold(0usize, |total, stream| {
                    total.saturating_add(stream.partition_states_evicted)
                }),
        };
        let record_bytes = match history
            .complete(store.read(&record_path, history.timeout(timeout)?))?
        {
            Some(existing) if existing.generation > 0 => {
                let record: BigQueryCommitRecord = serde_json::from_slice(&existing.bytes)
                    .map_err(|_| CommitError::InvalidManifest)?;
                if record.connection_id != draft.connection_id
                    || record.run_id != draft.run_id
                    || record.attempt_id != draft.attempt_id
                    || record.job_id != draft.job_id
                    || record.query_sha256 != draft.query_sha256
                    || record.created_at != draft.created_at
                    || record.manifest_inputs != draft.manifest_inputs
                    || record.cursor_boundaries != draft.cursor_boundaries
                    || record.resolved_secret_versions != draft.resolved_secret_versions
                    || record.outputs != draft.outputs
                    || record.total_records != draft.total_records
                    || record.source_schema_observations != draft.source_schema_observations
                    || record.partition_states_evicted != draft.partition_states_evicted
                {
                    return Err(CommitError::ConcurrentModification);
                }
                existing.bytes
            }
            Some(_) => return Err(CommitError::InvalidManifest),
            None => {
                let bytes = serde_json::to_vec(&draft).map_err(|_| CommitError::InvalidManifest)?;
                match history.complete(store.create_immutable(
                    &record_path,
                    bytes.clone(),
                    history.timeout(timeout)?,
                )) {
                    Ok(_) => bytes,
                    Err(_) => continue,
                }
            }
        };
        let record: BigQueryCommitRecord =
            serde_json::from_slice(&record_bytes).map_err(|_| CommitError::InvalidManifest)?;
        let record_object = history
            .complete(store.read(&record_path, history.timeout(timeout)?))?
            .ok_or_else(|| {
                CommitError::HistoryRead(
                    history.diagnostic(runnel_core::commit::HistoryReadFailure::StorageFailed),
                )
            })?;
        let reference = ObjectRef {
            path: record_path.clone(),
            generation: record_object.generation,
            sha256: hex::encode(sha2::Sha256::digest(&record_bytes)),
            bytes: record_bytes.len() as u64,
            records: record.total_records,
        };
        validate_bigquery_commit_record(&record, &reference, connection_id, run_id)?;

        match runnel_core::commit::compare_and_swap_external_publication_with_history(
            store,
            &pointer_path,
            pointer,
            current.generation,
            run_id,
            attempt_id,
            owner,
            fence,
            &outputs,
            &intent.proposed_cursor_states,
            &reference,
            timeout,
            history,
        )? {
            Some(generation) => {
                return Ok(BigQueryCommitReceipt {
                    pointer_generation: generation,
                    pointer_path,
                    record_path,
                });
            }
            None => continue,
        }
    }
    Err(CommitError::ConcurrentModification)
}

/// The outputs as a terminal record holds them. An evolution proof is never persisted, so the
/// record and its replays compare without it.
fn persisted_outputs(outputs: &[BigQueryCommittedOutput]) -> Vec<BigQueryCommittedOutput> {
    outputs
        .iter()
        .map(|output| BigQueryCommittedOutput {
            evolution: None,
            ..output.clone()
        })
        .collect()
}

/// Validate a BigQuery terminal record: the rules every external table
/// destination shares, then this adapter's job and query checks.
fn validate_bigquery_commit_record(
    record: &BigQueryCommitRecord,
    reference: &ObjectRef,
    connection_id: &str,
    run_id: &str,
) -> Result<(), CommitError> {
    validate_external_record(
        &record_facts(record),
        reference,
        connection_id,
        run_id,
        &BIGQUERY_RECORD_RULES,
    )?;
    if !valid_segment(&record.job_id) || !valid_digest(&record.query_sha256) {
        return Err(CommitError::InvalidManifest);
    }
    Ok(())
}

/// BigQuery keeps the looser rules it had before the shared record check: a zero
/// reference generation, a non-empty bucket field, and any mode on a full refresh
/// are not refused here.
const BIGQUERY_RECORD_RULES: ExternalRecordRules<'static> = ExternalRecordRules {
    destination_type: BIGQUERY_DESTINATION_TYPE,
    record_prefix: BIGQUERY_COMMIT_PREFIX,
    require_nonzero_generation: false,
    require_empty_bucket: false,
    check_full_refresh_modes: false,
    target_ok: valid_bigquery_table_ref,
};

fn record_facts(record: &BigQueryCommitRecord) -> ExternalRecordFacts<'_> {
    ExternalRecordFacts {
        schema_version: record.schema_version,
        connection_id: &record.connection_id,
        run_id: &record.run_id,
        attempt_id: &record.attempt_id,
        created_at: record.created_at,
        finished_at: record.finished_at,
        manifest_inputs: &record.manifest_inputs,
        cursor_boundaries: &record.cursor_boundaries,
        resolved_secret_versions: &record.resolved_secret_versions,
        outputs: &record.outputs,
        source_schema_observations: &record.source_schema_observations,
        total_records: record.total_records,
    }
}

fn record_extras(record: &BigQueryCommitRecord) -> ExternalRunExtras {
    ExternalRunExtras {
        memory_estimate: None,
        destination_buffer_peak_bytes: None,
        windows_remaining: record.windows_remaining,
        partition_states_evicted: record.partition_states_evicted,
    }
}

/// Terminal-record reader and recovery hook the core calls for
/// `bigquery-commits/` records.
pub struct BigQueryTerminalRecords;

impl TerminalRecordReader for BigQueryTerminalRecords {
    fn record_prefix(&self) -> &'static str {
        BIGQUERY_COMMIT_PREFIX
    }

    fn run_manifest(
        &self,
        reference: &ObjectRef,
        bytes: &[u8],
        connection_id: &str,
        run_id: &str,
    ) -> Result<RunManifest, CommitError> {
        let record: BigQueryCommitRecord =
            serde_json::from_slice(bytes).map_err(|_| CommitError::InvalidManifest)?;
        validate_bigquery_commit_record(&record, reference, connection_id, run_id)?;
        Ok(external_run_manifest(
            &record_facts(&record),
            record_extras(&record),
        ))
    }

    fn run_status(
        &self,
        reference: &ObjectRef,
        bytes: &[u8],
        connection_id: &str,
        run_id: &str,
    ) -> Result<TerminalRunStatus, CommitError> {
        let record: BigQueryCommitRecord =
            serde_json::from_slice(bytes).map_err(|_| CommitError::InvalidManifest)?;
        validate_bigquery_commit_record(&record, reference, connection_id, run_id)?;
        Ok(
            external_run_manifest(&record_facts(&record), record_extras(&record))
                .external_terminal_status(BIGQUERY_DESTINATION_TYPE),
        )
    }

    fn recover_expired(
        &self,
        store: &mut dyn CommitControlPort,
        connection_id: &str,
        expired: &ExpiredRun<'_>,
        now: DateTime<Utc>,
        timeout: std::time::Duration,
    ) -> Result<ExternalRecovery, CommitError> {
        let mut history = runnel_core::commit::HistoryReadContext::new(timeout, None);
        self.recover_expired_with_history(store, connection_id, expired, now, timeout, &mut history)
            .map_err(runnel_core::commit::history_compatibility_error)
    }

    fn recover_expired_with_history(
        &self,
        store: &mut dyn CommitControlPort,
        connection_id: &str,
        expired: &ExpiredRun<'_>,
        now: DateTime<Utc>,
        timeout: std::time::Duration,
        history: &mut runnel_core::commit::HistoryReadContext<'_>,
    ) -> Result<ExternalRecovery, CommitError> {
        // Refuse, with no effect, unless the pointer is still the one the core
        // observed: same generation, attempt, owner, and fence.
        let path = runnel_core::commit::pointer_path(connection_id);
        let current = history
            .complete(store.read(&path, history.timeout(timeout)?))?
            .ok_or(CommitError::ConcurrentModification)?;
        check_pointer_object(&current)?;
        let pointer: CommitPointer =
            serde_json::from_slice(&current.bytes).map_err(|_| CommitError::InvalidPointer)?;
        if !pointer.has_valid_schema_version() {
            return Err(CommitError::InvalidPointer);
        }
        if !expired.is_observed(current.generation, pointer.active_run.as_ref()) {
            return Err(CommitError::ConcurrentModification);
        }
        let generation = expired.pointer_generation;
        if promote_expired_success(
            store,
            connection_id,
            generation,
            expired.active,
            now,
            timeout,
            history,
        )?
        .is_some()
        {
            return Ok(ExternalRecovery::Committed);
        }
        if pending_bigquery_recovery_with_history(store, connection_id, now, timeout, history)?
            .is_some()
        {
            return Ok(ExternalRecovery::ReconciliationRequired);
        }
        Ok(ExternalRecovery::NotApplicable)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/bigquery_control/publication/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "../../tests/unit/bigquery_control/publication/validator_pins.rs"]
mod validator_pins;
