//! Checkpoint publication: a running incremental `append` makes the objects it staged since
//! its last checkpoint visible, with the cursor they reach, and stays active.
use super::object_revision::decode_pointer_for_write;
use super::{
    CasResult, CommitControlPort, CommitError, CommitPointer, MAX_POINTER_BYTES, PreparedStream,
    SourceSyncMode, WriteMode, archive, check_pointer_object, pointer_path, valid_segment,
};
use chrono::{DateTime, Utc};

/// Publish one checkpoint of the active run in one pointer CAS: `prepared.objects` join the
/// stream's view and `prepared.cursor_checkpoint` becomes its committed cursor, while the run
/// keeps its lease, owner and fence (the final commit later terminalizes it). Only an
/// incremental `append` checkpoints: its committed view is the union of what each checkpoint
/// added, so a run that fails after a checkpoint leaves exactly that much published, and the
/// next run resumes from its cursor.
///
/// Every object is verified first, with the lease supervised (renewed when due) before each
/// verification and before the writes; `work_left` bounds each effect by the run's remaining
/// work time and returns `None` once the run must stop (cancelled or out of time), which
/// fails the checkpoint with `Cancelled` before any write. The checkpoint is fenced by the
/// pointer read after verification, which must still hold this run, owner and fence, and by
/// the CAS on that read's generation; `prepared.expected_pointer_generation` is not used,
/// because a renewal during verification moves it. Returns the new pointer generation, or
/// `None` when there was nothing to publish (no object and the cursor already committed).
pub fn commit_checkpoint(
    store: &mut impl CommitControlPort,
    prepared: PreparedStream,
    owner: &str,
    fence: u64,
    clock: &dyn Fn() -> DateTime<Utc>,
    work_left: &dyn Fn() -> Option<std::time::Duration>,
    timeout: std::time::Duration,
) -> Result<Option<u64>, CommitError> {
    let Some(checkpoint) = prepared.cursor_checkpoint.clone() else {
        return Err(CommitError::InvalidPreparedOutput);
    };
    if prepared.mode != WriteMode::Append || prepared.source_mode != SourceSyncMode::Incremental {
        return Err(CommitError::InvalidPreparedOutput);
    }
    swap_active_run(
        store,
        prepared,
        owner,
        fence,
        clock,
        work_left,
        timeout,
        &|pointer, prepared| {
            if prepared.objects.is_empty()
                && pointer
                    .cursor_states
                    .get(&prepared.stream)
                    .is_some_and(|state| state.value == checkpoint.value)
            {
                return Ok(None);
            }
            pointer.prepare_incremental(prepared).map(Some)
        },
    )
}

/// What builds the next pointer of a swap from the one read, or `None` when there is nothing to publish.
pub(super) type Transition<'a> =
    dyn Fn(&CommitPointer, PreparedStream) -> Result<Option<CommitPointer>, CommitError> + 'a;

/// The swap a checkpoint and a repair window share: verify every object with the lease
/// supervised, read the pointer, prove it still holds this run, owner and fence with a live lease,
/// let `transition` build the next pointer (`None`: nothing to publish), and write it with a
/// compare-and-swap on the generation that was read. A write whose answer was lost is recognized by
/// its bytes. The run keeps its lease, owner and fence.
#[allow(clippy::too_many_arguments)]
pub(super) fn swap_active_run(
    store: &mut impl CommitControlPort,
    prepared: PreparedStream,
    owner: &str,
    fence: u64,
    clock: &dyn Fn() -> DateTime<Utc>,
    work_left: &dyn Fn() -> Option<std::time::Duration>,
    timeout: std::time::Duration,
    transition: &Transition<'_>,
) -> Result<Option<u64>, CommitError> {
    if !valid_segment(&prepared.connection_id) {
        return Err(CommitError::InvalidConnectionId);
    }
    let bounded = |store: &mut _| -> Result<std::time::Duration, CommitError> {
        let left = work_left().ok_or(CommitError::Cancelled)?;
        CommitControlPort::supervise_lease(store, clock(), timeout.min(left))
    };
    for object in &prepared.objects {
        let timeout = bounded(&mut *store)?;
        store.verify_output(object, timeout)?;
    }
    let read_timeout = bounded(&mut *store)?;
    let pointer_path = pointer_path(&prepared.connection_id);
    let observed = store
        .read(&pointer_path, read_timeout)?
        .ok_or(CommitError::FencedOwner)?;
    check_pointer_object(&observed)?;
    let pointer = decode_pointer_for_write(&observed.bytes, store)?;
    let active = pointer
        .active_run
        .as_ref()
        .ok_or(CommitError::FencedOwner)?;
    if active.run_id != prepared.run_id
        || active.attempt_id != prepared.attempt_id
        || active.owner != owner
        || active.fence != fence
    {
        return Err(CommitError::FencedOwner);
    }
    if active.lease_expired(clock()) {
        return Err(CommitError::LeaseExpired);
    }
    let lease_deadline = active.lease_deadline;
    let connection_id = prepared.connection_id.clone();
    let mut prepared = [prepared];
    super::schema_docs::mark_evolutions(store, &pointer, &mut prepared, read_timeout)?;
    let [prepared] = prepared;
    let (run_id, attempt_id, stream_key) = (
        prepared.run_id.clone(),
        prepared.attempt_id.clone(),
        prepared.stream.clone(),
    );
    let Some(mut candidate) = transition(&pointer, prepared)? else {
        return Ok(None);
    };
    super::begin_next_metadata_unit(&mut candidate, &run_id, &stream_key, clock());
    archive::archive_overflow(store, &connection_id, &mut candidate, read_timeout)?;
    super::view_segments::segment_stream_views(
        store,
        &connection_id,
        &mut candidate,
        read_timeout,
    )?;
    let bytes = serde_json::to_vec(&candidate).map_err(|_| CommitError::InvalidPointer)?;
    if bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::PointerTooLarge);
    }
    // A failed response can leave the write in flight. Retry the same bytes, and settle
    // negative readbacks only by winning a fencing write against the same generation.
    let mut write_failed = false;
    for _ in 0..2 {
        // Renewing would change the expected generation. Bound the write by this lease.
        let lease_left = (lease_deadline - clock())
            .to_std()
            .ok()
            .filter(|duration| !duration.is_zero())
            .ok_or(CommitError::LeaseExpired);
        let write_timeout = lease_left.and_then(|lease_left| {
            let work_left = work_left().ok_or(CommitError::Cancelled)?;
            let time = read_timeout.min(lease_left).min(work_left);
            if time.is_zero() {
                return Err(CommitError::Cancelled);
            }
            Ok(time)
        });
        let write_timeout = write_timeout.map_err(|error| {
            if write_failed {
                CommitError::OutcomeUnknown
            } else {
                error
            }
        })?;
        match store.compare_and_swap(
            &pointer_path,
            Some(observed.generation),
            bytes.clone(),
            write_timeout,
        ) {
            Ok(CasResult::Written { generation }) => return Ok(Some(generation)),
            write @ (Ok(CasResult::Conflict) | Err(_)) => {
                write_failed |= write.is_err();
                let current = store.read(&pointer_path, write_timeout).map_err(|error| {
                    if write_failed {
                        CommitError::OutcomeUnknown
                    } else {
                        error
                    }
                })?;
                match current {
                    Some(current) if current.bytes == bytes && current.generation > 0 => {
                        return Ok(Some(current.generation));
                    }
                    Some(current) if current.generation == observed.generation => {}
                    _ if write_failed => return Err(CommitError::OutcomeUnknown),
                    _ => return Err(CommitError::ConcurrentModification),
                }
            }
        }
    }
    if !write_failed {
        return Err(CommitError::ConcurrentModification);
    }
    let holder = super::Holder {
        connection_id: &connection_id,
        run_id: &run_id,
        attempt_id: &attempt_id,
        owner,
        fence,
    };
    match super::recovery::finish_failed_checkpoint(
        store,
        &holder,
        observed.generation,
        clock(),
        read_timeout,
    ) {
        Ok(_) => Err(CommitError::PointerWriteNotApplied),
        Err(_) => Err(CommitError::OutcomeUnknown),
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commit/checkpoint/tests.rs"]
mod tests;
