//! Operator repair of the run index (`runnel-ops history index`): build the index of a chain the
//! writer cannot extend (written before the index existed, or whose index was dropped), and remove
//! it again as an explicit, fenced rollback step.
//!
//! Both write the pointer only with a compare-and-swap on the generation they read, and refuse a
//! pointer that holds an active run: a run's own fenced writes and lease renewals expect the
//! generation they last wrote. The chain is walked once; a pointer that moved on while the walk ran
//! is read again and only the segments added since are read before the next swap.
use super::{
    ArchiveRef, CommitControlPort, CommitError, IndexAdditions, POINTER_SCHEMA_VERSION_RUN_INDEX,
    RunIndexRef, encode_run_index, read_root,
};
use crate::commit::{
    CasResult, CommitPointer, HistoryReadContext, MAX_POINTER_BYTES,
    POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE, archive::read_archive_segment,
    check_pointer_object, object_revision::decode_pointer_for_write, pointer_path,
};
use serde::Serialize;

/// Pointer reads a repair or removal makes before it reports a concurrent modification.
const REPAIR_ATTEMPTS: usize = 8;

/// What a repair or removal found and did.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RunIndexStatus {
    /// The pointer now references an index covering its whole chain.
    Indexed,
    /// The pointer already referenced a current index: nothing was written.
    Current,
    /// The pointer has no archive chain yet: nothing to index, nothing was written.
    NotArchived,
    /// The pointer no longer references an index and is back at a version older binaries read.
    Removed,
    /// The pointer referenced no index and was already at an older version: nothing was written.
    NotIndexed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RunIndexReport {
    pub status: RunIndexStatus,
    /// The generation of the pointer this report describes: the one written, or the one read.
    pub pointer_generation: u64,
    pub pointer_schema_version: u32,
    pub head_sequence: Option<u64>,
    pub covers_through_sequence: Option<u64>,
    /// Archive segments read and verified.
    pub segments_verified: u64,
    pub elapsed_ms: u64,
}

fn report(
    status: RunIndexStatus,
    pointer: &CommitPointer,
    generation: u64,
    history: &HistoryReadContext<'_>,
) -> RunIndexReport {
    RunIndexReport {
        status,
        pointer_generation: generation,
        pointer_schema_version: pointer.schema_version,
        head_sequence: pointer.archive_head.as_ref().map(|head| head.sequence),
        covers_through_sequence: pointer
            .run_index
            .as_ref()
            .map(|index| index.covers_through_sequence),
        segments_verified: history.segments_verified(),
        elapsed_ms: history.elapsed().as_millis().min(u64::MAX as u128) as u64,
    }
}

/// Read the pointer for a repair step: `None` when it does not exist; a held lease refuses.
fn read_idle_pointer<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    timeout: std::time::Duration,
    history: &mut HistoryReadContext<'_>,
) -> Result<Option<(u64, CommitPointer)>, CommitError> {
    let Some(object) =
        history.complete(store.read(&pointer_path(connection_id), history.timeout(timeout)?))?
    else {
        return Ok(None);
    };
    check_pointer_object(&object)?;
    let pointer = decode_pointer_for_write(&object.bytes, store)?;
    if pointer.active_run.is_some() {
        return Err(CommitError::LeaseAlreadyHeld);
    }
    Ok(Some((object.generation, pointer)))
}

/// Swap the pointer to `pointer` on `generation`: the written generation, or `None` when another
/// writer moved it first. An ambiguous write is settled by reading the pointer back.
fn swap<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    generation: u64,
    pointer: &CommitPointer,
    timeout: std::time::Duration,
    history: &mut HistoryReadContext<'_>,
) -> Result<Option<u64>, CommitError> {
    let bytes = serde_json::to_vec(pointer).map_err(|_| CommitError::InvalidPointer)?;
    if bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::PointerTooLarge);
    }
    let path = pointer_path(connection_id);
    match history.complete(store.compare_and_swap(
        &path,
        Some(generation),
        bytes.clone(),
        history.timeout(timeout)?,
    )) {
        Ok(CasResult::Written { generation }) => Ok(Some(generation)),
        Ok(CasResult::Conflict) => Ok(None),
        Err(error) if super::stops(&error) => Err(error),
        Err(_) => Ok(history
            .complete(store.read(&path, history.timeout(timeout)?))?
            .filter(|current| current.bytes == bytes)
            .map(|current| current.generation)),
    }
}

/// Read the chain from `head` down to the segment after `base` (the whole chain without one) and
/// index every segment. `false` when the chain does not reach `base` exactly.
fn collect<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    head: &ArchiveRef,
    base: Option<&ArchiveRef>,
    timeout: std::time::Duration,
    history: &mut HistoryReadContext<'_>,
    additions: &mut IndexAdditions,
) -> Result<bool, CommitError> {
    let stop = base.map_or(0, |base| base.sequence);
    let mut next = Some(head.clone());
    while let Some(reference) = next {
        if reference.sequence <= stop {
            return Ok(Some(&reference) == base);
        }
        history.start_segment(reference.sequence)?;
        let read_timeout = history.timeout(timeout)?;
        let segment = read_archive_segment(store, connection_id, &reference, read_timeout);
        history.check()?;
        let mut segment = segment.map_err(|error| history.segment_error(error))?;
        history.verified_segment();
        next = segment.parent.take();
        additions.add_segment(connection_id, reference, &segment.terminal_outcomes);
    }
    Ok(base.is_none())
}

/// An index for the chain at `head`: `built` (made for an older head of the same chain) extended
/// with the segments added since, or, when the chain does not continue it, one from nothing.
fn index_for<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    head: &ArchiveRef,
    built: Option<(ArchiveRef, RunIndexRef)>,
    timeout: std::time::Duration,
    history: &mut HistoryReadContext<'_>,
) -> Result<RunIndexRef, CommitError> {
    if let Some((built_head, index)) = built {
        if built_head == *head {
            return Ok(index);
        }
        let root = read_root(store, connection_id, &index, timeout, history)?;
        let mut additions = IndexAdditions::default();
        if collect(
            store,
            connection_id,
            head,
            Some(&built_head),
            timeout,
            history,
            &mut additions,
        )? {
            return encode_run_index(
                store,
                connection_id,
                Some(&root),
                Some(index),
                additions,
                timeout,
                history,
            )
            .map(|(reference, _)| reference);
        }
    }
    let mut additions = IndexAdditions::default();
    collect(
        store,
        connection_id,
        head,
        None,
        timeout,
        history,
        &mut additions,
    )?;
    encode_run_index(
        store,
        connection_id,
        None,
        None,
        additions,
        timeout,
        history,
    )
    .map(|(reference, _)| reference)
}

/// Build the run index of a connection's whole archive chain, walking it once, and swap the pointer
/// to reference it. `None` when the connection has no pointer.
///
/// # Errors
/// `LeaseAlreadyHeld` while a run holds the connection, `ConcurrentModification` when the pointer
/// kept moving, and segment, index and store errors.
pub fn index_run_history<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    timeout: std::time::Duration,
    history: &mut HistoryReadContext<'_>,
) -> Result<Option<RunIndexReport>, CommitError> {
    if !crate::commit::valid_segment(connection_id) {
        return Err(CommitError::InvalidConnectionId);
    }
    let mut built = None;
    for _ in 0..REPAIR_ATTEMPTS {
        let Some((generation, mut pointer)) =
            read_idle_pointer(store, connection_id, timeout, history)?
        else {
            return Ok(None);
        };
        let Some(head) = pointer.archive_head.clone() else {
            return Ok(Some(report(
                RunIndexStatus::NotArchived,
                &pointer,
                generation,
                history,
            )));
        };
        if let Some(index) = pointer
            .run_index
            .as_ref()
            .filter(|index| index.covers_through_sequence == head.sequence)
        {
            match read_root(store, connection_id, index, timeout, history) {
                Ok(root) if root.head == head => {
                    return Ok(Some(report(
                        RunIndexStatus::Current,
                        &pointer,
                        generation,
                        history,
                    )));
                }
                Err(error) if super::stops(&error) => return Err(error),
                _ => {}
            }
        }
        let index = index_for(store, connection_id, &head, built.take(), timeout, history)?;
        built = Some((head, index.clone()));
        pointer.run_index = Some(index);
        pointer.schema_version = pointer.schema_version.max(POINTER_SCHEMA_VERSION_RUN_INDEX);
        if let Some(written) = swap(store, connection_id, generation, &pointer, timeout, history)? {
            return Ok(Some(report(
                RunIndexStatus::Indexed,
                &pointer,
                written,
                history,
            )));
        }
    }
    Err(CommitError::ConcurrentModification)
}

/// Write the pointer back without its run index, at the newest version the release before the
/// index reads ([`POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE`]), so that release can run the
/// connection again. The index objects stay, unreachable. `None` when the connection has no
/// pointer.
///
/// # Errors
/// `LeaseAlreadyHeld` while a run holds the connection, `ConcurrentModification` when the pointer
/// kept moving, and store errors.
pub fn remove_run_index<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    timeout: std::time::Duration,
    history: &mut HistoryReadContext<'_>,
) -> Result<Option<RunIndexReport>, CommitError> {
    if !crate::commit::valid_segment(connection_id) {
        return Err(CommitError::InvalidConnectionId);
    }
    for _ in 0..REPAIR_ATTEMPTS {
        let Some((generation, mut pointer)) =
            read_idle_pointer(store, connection_id, timeout, history)?
        else {
            return Ok(None);
        };
        if pointer.run_index.is_none() && pointer.schema_version < POINTER_SCHEMA_VERSION_RUN_INDEX
        {
            return Ok(Some(report(
                RunIndexStatus::NotIndexed,
                &pointer,
                generation,
                history,
            )));
        }
        pointer.run_index = None;
        pointer.schema_version = pointer
            .schema_version
            .min(POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE);
        if let Some(written) = swap(store, connection_id, generation, &pointer, timeout, history)? {
            return Ok(Some(report(
                RunIndexStatus::Removed,
                &pointer,
                written,
                history,
            )));
        }
    }
    Err(CommitError::ConcurrentModification)
}
