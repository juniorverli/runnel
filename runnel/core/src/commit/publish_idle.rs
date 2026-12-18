//! The idle release: a run that staged nothing and changed nothing releases its lease without
//! writing a run record, in one conditional pointer write.
use super::object_revision::decode_pointer_for_write;
use super::publish::read_after_pointer_write;
use super::{
    CasResult, CommitControlPort, CommitError, CommitPointer, MAX_POINTER_BYTES,
    POINTER_SCHEMA_VERSION, PreparedStream, check_pointer_object,
};
use chrono::{DateTime, Utc};
use std::collections::BTreeMap;

/// The pointer an idle run releases, or `None` when the run must commit: it staged an object,
/// carried a continuation, left windows or evicted partition state, already published a
/// checkpoint, or its transitions change anything but the entries that record the run itself
/// (`history` and, at commit, `terminal_outcomes`). `observed` is the pointer the commit read,
/// `transitioned` the same pointer after the run's transitions.
pub(super) fn idle_release(
    observed: &CommitPointer,
    transitioned: &CommitPointer,
    prepared: &[PreparedStream],
    carried: &BTreeMap<String, Vec<super::AttemptScope>>,
    continuation: &BTreeMap<String, super::ContinuationSummary>,
) -> Option<CommitPointer> {
    let first = prepared.first()?;
    if !carried.is_empty()
        || !continuation.is_empty()
        || prepared.iter().any(|stream| {
            !stream.objects.is_empty()
                || stream.windows_remaining
                || stream.partition_states_evicted > 0
                || stream.dedup_delta
                || stream.evolves_from.is_some()
        })
    {
        return None;
    }
    // A checkpoint this attempt published, or a metadata generation it reserved, is a durable
    // effect that its terminal record must account for.
    if observed
        .history
        .iter()
        .any(|entry| entry.run_id == first.run_id && entry.attempt_id == first.attempt_id)
        || observed
            .metadata_generations
            .values()
            .any(|generation| generation.reservation.run_id == first.run_id)
    {
        return None;
    }
    let mut released = observed.clone();
    released.active_run = None;
    let mut after = transitioned.clone();
    after.active_run = None;
    if after.history.len() != released.history.len() + prepared.len() {
        return None;
    }
    after.history.truncate(released.history.len());
    (after == released).then_some(released)
}

/// The in-memory manifest of an idle run: succeeded, no output, never stored.
pub(super) fn idle_manifest(
    observed: &CommitPointer,
    prepared: &[PreparedStream],
    now: DateTime<Utc>,
) -> Result<super::RunManifest, CommitError> {
    let first = prepared.first().ok_or(CommitError::InvalidPreparedOutput)?;
    let active = observed
        .active_run
        .as_ref()
        .ok_or(CommitError::FencedOwner)?;
    Ok(super::RunManifest {
        source_schema_observations: prepared
            .iter()
            .filter_map(|stream| {
                stream
                    .source_schema_observation
                    .map(|value| (stream.stream.clone(), value))
            })
            .collect(),
        schema_version: POINTER_SCHEMA_VERSION,
        pipeline_id: first.pipeline_id.clone(),
        run_id: first.run_id.clone(),
        attempt_id: first.attempt_id.clone(),
        status: super::TerminalStatus::Succeeded,
        created_at: active.created_at.unwrap_or(now),
        finished_at: super::terminal_finished_at(active.created_at, now),
        configuration: active.manifest_inputs.clone(),
        counts: super::ManifestCounts::default(),
        outputs: Vec::new(),
        external_outputs: Vec::new(),
        cursor_boundaries: active.cursor_boundaries.clone(),
        safe_error_code: None,
        http_error: None,
        execution_failure: None,
        destination_buffer_peak_bytes: None,
        memory_estimate: None,
        continuation: BTreeMap::new(),
        ended_by_expiry: false,
        windows_remaining: false,
        partition_states_evicted: 0,
        checkpoint_outputs: Vec::new(),
        dedup_deltas: false,
        run_progress: None,
        idle: Some(super::IdleRun {
            newest_committed_run: observed.history.last().map(|entry| entry.run_id.clone()),
            ..super::IdleRun::default()
        }),
        publication_warnings: Vec::new(),
        partition_retries: Default::default(),
        repair_stop: None,
        step_failure: None,
        transport_kind: None,
    })
}

/// Write `released` (the observed pointer without this run's active run) over the observed
/// generation. A conflict is retried only when the pointer still holds this run, owner and fence
/// with a live lease, and nothing but the active run changed (this run's own lease renewal). A
/// write whose answer was lost is recognized by its bytes.
#[allow(clippy::too_many_arguments)]
pub(super) fn release_idle(
    store: &mut impl CommitControlPort,
    pointer_path: &str,
    mut generation: Option<u64>,
    released: CommitPointer,
    first: &PreparedStream,
    owner: &str,
    fence: u64,
    now: DateTime<Utc>,
    timeout: std::time::Duration,
    is_cancelled: &mut impl FnMut() -> bool,
) -> Result<u64, CommitError> {
    let bytes = serde_json::to_vec(&released).map_err(|_| CommitError::InvalidPointer)?;
    if bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::PointerTooLarge);
    }
    for attempt in 0..3 {
        if is_cancelled() {
            return Err(CommitError::Cancelled);
        }
        match store.compare_and_swap(pointer_path, generation, bytes.clone(), timeout) {
            Ok(CasResult::Written { generation }) => return Ok(generation),
            write @ (Ok(CasResult::Conflict) | Err(_)) => {
                let current = read_after_pointer_write(store, pointer_path, timeout, write)?
                    .ok_or(CommitError::StoreFailure)?;
                if current.bytes == bytes {
                    return Ok(current.generation);
                }
                check_pointer_object(&current)?;
                let mut pointer = decode_pointer_for_write(&current.bytes, store)?;
                let active = pointer.active_run.take().ok_or(CommitError::FencedOwner)?;
                if active.run_id != first.run_id
                    || active.attempt_id != first.attempt_id
                    || active.owner != owner
                    || active.fence != fence
                {
                    return Err(CommitError::FencedOwner);
                }
                if active.lease_expired(now) {
                    return Err(CommitError::LeaseExpired);
                }
                if pointer != released {
                    return Err(CommitError::ConcurrentModification);
                }
                if attempt == 2 && write.is_err() && generation == Some(current.generation) {
                    return Err(CommitError::PointerWriteNotApplied);
                }
                generation = Some(current.generation);
            }
        }
    }
    Err(CommitError::ConcurrentModification)
}
