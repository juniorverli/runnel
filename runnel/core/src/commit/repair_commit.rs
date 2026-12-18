//! The commits of a repair: the claim that creates or continues its entry, the commit of one window
//! (rows and progress in one pointer swap), and the abandon of an open repair.
//!
//! The live cursor is never written here (R1). A window's rows and the entry's progress are one
//! pointer swap (R2), so a crash leaves both or neither. The run's own terminal commit adds no row
//! and no cursor to a repair: [`CommitPointer::prepare_incremental_with_view`] refuses both while
//! a repair run holds the lease.
use super::checkpoint::swap_active_run;
use super::lease::{ClaimRequest, StaleObservation, claim_once};
use super::object_revision::decode_pointer_for_write;
use super::{
    CasResult, CommitControlPort, CommitError, CommitPointer, CursorIdentity, LeasePolicy,
    MAX_POINTER_BYTES, MAX_REPAIR_ENTRIES, ManifestInputs, POINTER_SCHEMA_VERSION_REPAIRS,
    PreparedStream, REPAIR_ENTRY_SCHEMA_VERSION, RepairCounts, RepairDedup, RepairEntry,
    RepairPartitionProgress, RepairStatus, Repairs, SourceSyncMode, WriteMode,
    check_pointer_object, pointer_path, repair_id, repair_run_id, valid_segment,
};
use crate::mapping::OutputIdentity;
use chrono::{DateTime, Utc};
use std::collections::BTreeMap;

/// The repair a claim names: what the entry holds when it is created, and what the claim checks
/// on the pointer it takes the lease from.
#[derive(Clone, Debug)]
pub struct RepairClaimTarget<'a> {
    /// The repair key (`RepairKey::digest`).
    pub key: &'a str,
    /// The key an open repair written by 0.1.5 holds, when the resolution matched one (see
    /// `state_identity_legacy`); the claim rewrites the entry under `key`.
    pub replaces: Option<&'a str>,
    /// The stream key as the pointer stores it.
    pub stream: &'a str,
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    pub dedup: RepairDedup,
    pub cursor_identity: &'a CursorIdentity,
    pub output_identity: &'a OutputIdentity,
    /// The live cursor as the checkpoint stores it, as the resolution read it. The claim proceeds
    /// only on a pointer that still holds that value, so a repair never starts under a cursor the
    /// resolution did not judge.
    pub live_cursor: &'a str,
    /// The `--step` of this run: an ISO 8601 duration.
    pub step: &'a str,
}

/// A stream's live cursor as a repair entry keeps it: the stored text of a single value, and for a
/// stream whose cursor is kept per partition (an object of values) the SHA-256 of the object's
/// canonical JSON, 64 lowercase hex digits, so that the entry stays small and holds no partition
/// value. The resolution and the claim read the pointer through this one function, so a live run
/// that moved any partition's cursor between the two makes the claim fail and the caller resolve
/// again.
pub fn live_cursor_text(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(text) => text.clone(),
        serde_json::Value::Object(_) => {
            crate::digest::canonical_sha256_hex(value).unwrap_or_else(|_| value.to_string())
        }
        other => other.to_string(),
    }
}

/// Where the key stands on a pointer.
enum Located {
    Complete(String),
    /// An open entry, or the entry a claim creates, and the number its next run takes.
    Open {
        id: String,
        run: u64,
    },
}

impl RepairClaimTarget<'_> {
    fn locate(&self, pointer: &CommitPointer) -> Result<Located, CommitError> {
        let repairs = pointer.repairs.as_ref();
        if let Some(entry) =
            repairs.and_then(|repairs| repairs.entry_by_key_or(self.key, self.replaces))
        {
            return Ok(match entry.status {
                RepairStatus::Complete => Located::Complete(entry.id.clone()),
                RepairStatus::Open => Located::Open {
                    id: entry.id.clone(),
                    run: entry
                        .runs
                        .checked_add(1)
                        .ok_or(CommitError::InvalidPointer)?,
                },
            });
        }
        if repairs.is_some_and(|repairs| {
            repairs.entries.values().any(|entry| {
                entry.status == RepairStatus::Open
                    && entry.stream == self.stream
                    && entry.overlaps(self.from, self.to)
            })
        }) {
            return Err(CommitError::RepairOverlap);
        }
        if repairs.map_or(0, |repairs| repairs.entries.len()) >= MAX_REPAIR_ENTRIES {
            return Err(CommitError::RepairLimit);
        }
        Ok(Located::Open {
            id: repair_id(repairs.map_or(1, |repairs| repairs.next_sequence)),
            run: 1,
        })
    }

    /// Create or continue the entry on the pointer a claim is about to write, and return its ID.
    /// The run ID must be the one the entry's next run takes, and the stream's live cursor and
    /// view identity must be the ones the resolution judged; otherwise the claim lost a race and
    /// the caller resolves again.
    pub(super) fn apply(
        &self,
        pointer: &mut CommitPointer,
        run_id: &str,
        now: DateTime<Utc>,
    ) -> Result<String, CommitError> {
        let Located::Open { id, run } = self.locate(pointer)? else {
            return Err(CommitError::ConcurrentModification);
        };
        if run_id != repair_run_id(&id, run) {
            return Err(CommitError::ConcurrentModification);
        }
        let live = pointer.cursor_states.get(self.stream);
        let live_text = live.map(|checkpoint| live_cursor_text(&checkpoint.value));
        if live.is_none_or(|checkpoint| &checkpoint.identity != self.cursor_identity)
            || live_text.as_deref() != Some(self.live_cursor)
        {
            return Err(CommitError::ConcurrentModification);
        }
        if pointer
            .streams
            .get(self.stream)
            .is_some_and(|view| &view.identity != self.output_identity)
        {
            return Err(CommitError::AppendIdentityMismatch);
        }
        let repairs = pointer.repairs.get_or_insert_with(Repairs::new);
        match repairs.entries.get_mut(&id) {
            Some(entry) => {
                entry.runs = run;
                self.key.clone_into(&mut entry.key);
                entry.cursor_identity = self.cursor_identity.clone();
                entry.last_step = self.step.to_owned();
                entry.updated_at = now;
            }
            None => {
                repairs.next_sequence = repairs
                    .next_sequence
                    .checked_add(1)
                    .ok_or(CommitError::InvalidPointer)?;
                repairs.entries.insert(
                    id.clone(),
                    RepairEntry {
                        schema_version: REPAIR_ENTRY_SCHEMA_VERSION,
                        id: id.clone(),
                        key: self.key.to_owned(),
                        stream: self.stream.to_owned(),
                        from: self.from,
                        to: self.to,
                        dedup: self.dedup,
                        cursor_identity: self.cursor_identity.clone(),
                        output_identity: self.output_identity.clone(),
                        live_cursor_at_creation: self.live_cursor.to_owned(),
                        status: RepairStatus::Open,
                        done_through: self.from,
                        partition_progress: None,
                        windows_committed: 0,
                        last_step: self.step.to_owned(),
                        counts: RepairCounts::default(),
                        runs: 1,
                        created_at: now,
                        updated_at: now,
                        completed_at: None,
                    },
                );
            }
        }
        pointer.schema_version = pointer.schema_version.max(POINTER_SCHEMA_VERSION_REPAIRS);
        if !pointer.repair_state_is_valid() {
            return Err(CommitError::InvalidPointer);
        }
        Ok(id)
    }
}

/// Everything a repair claim needs besides the target.
#[derive(Clone, Debug)]
pub struct RepairClaimRequest<'a> {
    pub pipeline_id: &'a str,
    pub attempt_id: &'a str,
    pub owner: &'a str,
    pub now: DateTime<Utc>,
    pub policy: LeasePolicy,
    pub timeout: std::time::Duration,
    pub manifest_inputs: ManifestInputs,
    pub target: RepairClaimTarget<'a>,
    /// The run ID the caller named its staging area with, derived from the pointer it resolved
    /// against. A pointer that derives another ID is refused (`ConcurrentModification`) before
    /// the claim writes, so the run's objects are never staged under an ID the entry does not
    /// hold. `None` takes the derived ID.
    pub expected_run_id: Option<&'a str>,
}

/// The answer of [`claim_repair_run`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RepairClaim {
    /// The repair is complete: nothing was claimed and nothing was written.
    Complete { id: String },
    /// The lease is held, the entry created or continued, in one pointer swap.
    Claimed {
        generation: u64,
        fence: u64,
        run_id: String,
        repair_id: String,
        /// The first window starts here.
        done_through: DateTime<Utc>,
        /// For a stream with partitions, where the entry's partitions stand.
        partition_progress: Option<RepairPartitionProgress>,
        /// Whether this claim created the entry.
        created: bool,
    },
}

/// Claim the pipeline for the next run of a repair, creating the entry when no entry has the
/// key. The run ID is derived from the pointer (`repair-<id>-<n>`), so the caller learns it from
/// the answer. Refused with `RepairOverlap` when the range overlaps an open repair of the stream
/// and `RepairLimit` when the pipeline holds 64 entries; with `LeaseAlreadyHeld` or
/// `LeaseExpired` when a run holds the lease, as any claim.
///
/// # Errors
/// As described, and the claim's own errors.
pub fn claim_repair_run(
    store: &mut impl CommitControlPort,
    request: &RepairClaimRequest<'_>,
) -> Result<RepairClaim, CommitError> {
    let mut history = super::HistoryReadContext::new(request.timeout, None);
    claim_repair_run_with_history(store, request, &mut history)
        .map_err(super::history_read::compatibility_error)
}

fn claim_repair_run_with_history(
    store: &mut impl CommitControlPort,
    request: &RepairClaimRequest<'_>,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<RepairClaim, CommitError> {
    if !valid_segment(request.pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    let path = pointer_path(request.pipeline_id);
    let versions = BTreeMap::new();
    for attempt in 0..3 {
        let observed = history
            .complete(store.read(&path, history.timeout(request.timeout)?))?
            .ok_or(CommitError::InvalidPointer)?;
        check_pointer_object(&observed)?;
        let pointer = decode_pointer_for_write(&observed.bytes, store)?;
        let (id, run, created) = match request.target.locate(&pointer)? {
            Located::Complete(id) => return Ok(RepairClaim::Complete { id }),
            Located::Open { id, run } => {
                let created = run == 1
                    && pointer.repairs.as_ref().is_none_or(|repairs| {
                        repairs
                            .entry_by_key_or(request.target.key, request.target.replaces)
                            .is_none()
                    });
                (id, run, created)
            }
        };
        let located = pointer.repairs.as_ref().and_then(|repairs| {
            repairs.entry_by_key_or(request.target.key, request.target.replaces)
        });
        let done_through = located.map_or(request.target.from, |entry| entry.done_through);
        let partition_progress = located.and_then(|entry| entry.partition_progress.clone());
        let run_id = repair_run_id(&id, run);
        if request
            .expected_run_id
            .is_some_and(|expected| expected != run_id)
        {
            return Err(CommitError::ConcurrentModification);
        }
        let claim = ClaimRequest {
            pipeline_id: request.pipeline_id,
            run_id: &run_id,
            attempt_id: request.attempt_id,
            owner: request.owner,
            now: request.now,
            policy: request.policy,
            timeout: request.timeout,
            initial_versions: &versions,
            repair: Some(&request.target),
        };
        // The first try writes from the pointer just read; a later one reads for itself, so a lease
        // that is held answers as a held lease and not as a stale read.
        let observed = (attempt == 0).then_some(observed);
        match claim_once(
            store,
            &claim,
            request.manifest_inputs.clone(),
            observed,
            history,
        ) {
            Ok(Ok((generation, fence))) => {
                return Ok(RepairClaim::Claimed {
                    generation,
                    fence,
                    run_id,
                    repair_id: id,
                    done_through,
                    partition_progress,
                    created,
                });
            }
            Ok(Err(StaleObservation)) | Err(CommitError::ConcurrentModification) => {}
            Err(error) => return Err(error),
        }
    }
    Err(CommitError::ConcurrentModification)
}

/// What one window moves in the entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepairProgress {
    pub repair_id: String,
    /// Every window that ends at or before this instant is committed once the swap lands. For a
    /// stream with partitions (`partition` is set) it is the partition's own position.
    pub done_through: DateTime<Utc>,
    /// The key of the partition `done_through` belongs to, for a stream with partitions: 64
    /// lowercase hex digits. Partitions are read in the order of their keys, so it never sorts
    /// before the key the entry already holds.
    pub partition: Option<String>,
    /// The last partition is done: the repair is complete. Only for a stream with partitions.
    pub finished: bool,
    /// The windows this swap adds to `windows_committed`.
    pub windows: u64,
    /// The counts this swap adds.
    pub counts: RepairCounts,
}

/// Apply a window's progress to the entry. `Ok(false)` when there is nothing to record (no
/// window, no count, no movement).
fn apply_progress(
    pointer: &mut CommitPointer,
    progress: &RepairProgress,
    now: DateTime<Utc>,
) -> Result<bool, CommitError> {
    let active_repair = pointer
        .active_run
        .as_ref()
        .and_then(|run| run.repair_id.as_deref());
    if active_repair != Some(progress.repair_id.as_str()) {
        return Err(CommitError::FencedOwner);
    }
    let entry = pointer
        .repairs
        .as_mut()
        .and_then(|repairs| repairs.entries.get_mut(&progress.repair_id))
        .ok_or(CommitError::InvalidPointer)?;
    if entry.status != RepairStatus::Open
        || progress.done_through < entry.from
        || progress.done_through > entry.to
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let partition_progress = match (&progress.partition, progress.finished) {
        // The last partition is done: the entry is complete through the range, at the end of it.
        (_, true) => {
            if progress.done_through != entry.to {
                return Err(CommitError::InvalidPreparedOutput);
            }
            None
        }
        // A stream without partitions: the entry's own position never moves back, and a repair
        // that holds a partition's position is not one.
        (None, false) => {
            if progress.done_through < entry.done_through || entry.partition_progress.is_some() {
                return Err(CommitError::InvalidPreparedOutput);
            }
            None
        }
        (Some(partition), false) => {
            if !crate::digest::is_lowercase_sha256_hex(partition) {
                return Err(CommitError::InvalidPreparedOutput);
            }
            // Partitions are read in the order of their keys, each through the range.
            if let Some(held) = &entry.partition_progress
                && (partition.as_str() < held.partition.as_str()
                    || (*partition == held.partition && progress.done_through < held.done_through))
            {
                return Err(CommitError::InvalidPreparedOutput);
            }
            Some(RepairPartitionProgress {
                partition: partition.clone(),
                done_through: progress.done_through,
            })
        }
    };
    let nothing_moved = match (&progress.partition, progress.finished) {
        (_, true) => false,
        (None, false) => progress.done_through == entry.done_through,
        (Some(_), false) => partition_progress == entry.partition_progress,
    };
    if nothing_moved && progress.windows == 0 && progress.counts == RepairCounts::default() {
        return Ok(false);
    }
    match (&progress.partition, progress.finished) {
        (_, true) => {
            entry.done_through = entry.to;
            entry.partition_progress = None;
        }
        (None, false) => entry.done_through = progress.done_through,
        (Some(_), false) => entry.partition_progress = partition_progress,
    }
    entry.windows_committed = entry
        .windows_committed
        .checked_add(progress.windows)
        .ok_or(CommitError::InvalidPreparedOutput)?;
    entry.counts = entry
        .counts
        .checked_add(progress.counts)
        .ok_or(CommitError::InvalidPreparedOutput)?;
    entry.updated_at = now;
    if entry.done_through == entry.to {
        entry.status = RepairStatus::Complete;
        entry.completed_at = Some(now);
    }
    if !pointer.repair_state_is_valid() {
        return Err(CommitError::InvalidPointer);
    }
    Ok(true)
}

/// Commit one window of the active repair run in one pointer swap: `prepared.objects` join the
/// stream's view and the history (for an `append_deduped` stream they are the merged view and
/// replace it), and the entry's progress moves, while the live cursor, the run's
/// lease, owner and fence stay as they are. With no object the swap records progress alone (the
/// quiet windows a run carries until its next commit). Returns the new generation, or `None` when
/// there was nothing to record.
///
/// The swap is fenced as a checkpoint is: every object is verified with the lease supervised, and
/// the pointer read afterwards must still hold this run, owner and fence with a live lease.
///
/// # Errors
/// `InvalidPreparedOutput` for a prepared stream that carries a cursor checkpoint, is not an
/// incremental `append`, or progress that moves backwards or past the range; `FencedOwner` when the
/// run is not the entry's; the swap's own errors.
#[allow(clippy::too_many_arguments)]
pub fn commit_repair_window(
    store: &mut impl CommitControlPort,
    prepared: PreparedStream,
    progress: &RepairProgress,
    owner: &str,
    fence: u64,
    clock: &dyn Fn() -> DateTime<Utc>,
    work_left: &dyn Fn() -> Option<std::time::Duration>,
    timeout: std::time::Duration,
) -> Result<Option<u64>, CommitError> {
    if prepared.cursor_checkpoint.is_some()
        || !matches!(prepared.mode, WriteMode::Append | WriteMode::AppendDeduped)
        || prepared.source_mode != SourceSyncMode::Incremental
    {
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
            let now = clock();
            let mut next = if prepared.objects.is_empty() {
                pointer.clone()
            } else {
                pointer.prepare_repair_window(prepared)?
            };
            if !apply_progress(&mut next, progress, now)? {
                return Ok(None);
            }
            // R1: the live cursor is exactly what it was.
            if next.cursor_states != pointer.cursor_states {
                return Err(CommitError::InvalidPointer);
            }
            Ok(Some(next))
        },
    )
}

/// Advance the pointer for one window of a repair that a table destination committed in its own
/// transaction: the entry's progress moves, the stream's external view and its metadata unit
/// advance by the rows the window wrote, and the live cursor stays exactly as it was (R1). The run
/// keeps its lease, owner and fence, and no history entry is written: the repair run's final
/// publication does that. `Ok(false)` when there is nothing to record (no window, no count, no
/// movement), and the pointer is then unchanged.
///
/// # Errors
/// `FencedOwner` when the active run is not the repair's, `AppendIdentityMismatch` when the view
/// does not accept the output, `InvalidPreparedOutput` for progress that moves backwards or past the
/// range or for an output that is not an incremental append.
pub fn advance_external_repair_window(
    pointer: &mut CommitPointer,
    output: &super::ExternalCommittedOutput,
    progress: &RepairProgress,
    now: DateTime<Utc>,
) -> Result<bool, CommitError> {
    if !pointer.has_valid_schema_version() {
        return Err(CommitError::InvalidPointer);
    }
    if output.mode != WriteMode::Append || output.source_mode != SourceSyncMode::Incremental {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let run_id = pointer
        .active_run
        .as_ref()
        .ok_or(CommitError::FencedOwner)?
        .run_id
        .clone();
    let stream = &output.stream;
    if pointer
        .external_streams
        .get(stream)
        .is_some_and(|previous| !super::external::external_view_accepts(previous, output))
        || pointer
            .streams
            .get(stream)
            .is_some_and(|previous| previous.identity != output.identity)
    {
        return Err(CommitError::AppendIdentityMismatch);
    }
    let cursors = pointer.cursor_states.clone();
    let mut next = pointer.clone();
    if !apply_progress(&mut next, progress, now)? {
        return Ok(false);
    }
    if output.records > 0 {
        super::mark_metadata_published(&mut next, &run_id, [stream.as_str()])?;
        super::advance_metadata_ordinal(&mut next, &run_id, stream, output.records)?;
        super::begin_next_metadata_unit(&mut next, &run_id, stream, now);
        next.external_streams.insert(
            stream.clone(),
            super::ExternalStreamView {
                identity: output.identity.clone(),
                target: output.target.clone(),
            },
        );
        next.streams.remove(stream);
    }
    // R1: the live cursor is exactly what it was.
    if next.cursor_states != cursors {
        return Err(CommitError::InvalidPointer);
    }
    *pointer = next;
    Ok(true)
}

/// The pointer a table destination writes in the transaction of one repair window, from the
/// pointer row it locked: `Ok(None)` when there is nothing to record. The row must be the
/// generation the lease holder last saw (`expected_generation`), the active run must be the
/// repair's with a lease that has not expired, and the live cursor of every stream is what it was.
/// The returned pointer is also what the sink reads the next unit's record context from.
///
/// # Errors
/// `ConcurrentModification` when the row moved since the holder saw it, `LeaseExpired` and
/// `FencedOwner` as a checkpoint reports them, `InvalidPointer` for a row that does not decode, and
/// the errors of [`advance_external_repair_window`].
pub fn external_repair_window_pointer(
    row_generation: u64,
    row_bytes: &[u8],
    expected_generation: u64,
    output: &super::ExternalCommittedOutput,
    progress: &RepairProgress,
    now: DateTime<Utc>,
) -> Result<Option<(CommitPointer, Vec<u8>)>, CommitError> {
    if !super::pointer_bytes_ok(row_generation, row_bytes.len()) {
        return Err(CommitError::InvalidPointer);
    }
    if row_generation != expected_generation {
        return Err(CommitError::ConcurrentModification);
    }
    let mut pointer: CommitPointer =
        serde_json::from_slice(row_bytes).map_err(|_| CommitError::InvalidPointer)?;
    if pointer
        .active_run
        .as_ref()
        .is_none_or(|active| active.repair_id.as_deref() != Some(progress.repair_id.as_str()))
    {
        return Err(CommitError::FencedOwner);
    }
    if pointer
        .active_run
        .as_ref()
        .is_some_and(|active| active.lease_deadline <= now)
    {
        return Err(CommitError::LeaseExpired);
    }
    if !advance_external_repair_window(&mut pointer, output, progress, now)? {
        return Ok(None);
    }
    let bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
    if bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::PointerTooLarge);
    }
    Ok(Some((pointer, bytes)))
}

/// The commit pointer of `pipeline_id` as it is now, for a command that starts no run, or `None`
/// when the pipeline has none. The pointer is read as a run reads it, checked and decoded; nothing
/// is written.
///
/// # Errors
/// `InvalidPointer` for a pointer this build cannot read, and the store's error for a read that failed.
pub fn read_pointer_snapshot(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    timeout: std::time::Duration,
) -> Result<Option<CommitPointer>, CommitError> {
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    let Some(observed) = store.read(&pointer_path(pipeline_id), timeout)? else {
        return Ok(None);
    };
    check_pointer_object(&observed)?;
    super::decode_pointer(&observed.bytes).map(Some)
}

/// Remove an open or complete repair from the pointer, in one swap on an idle pointer. The rows it
/// committed stay in the view, and the counter that keeps identifiers unique stays in `repairs`.
/// An abandoned range may be repaired again, as a new repair with a new ID.
///
/// # Errors
/// `RepairNotFound` when no repair of the pipeline has the ID; `RepairRunning` when the repair's
/// run holds the lease; `LeaseAlreadyHeld` when another run does.
pub fn abandon_repair(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    id: &str,
    timeout: std::time::Duration,
) -> Result<u64, CommitError> {
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    let path = pointer_path(pipeline_id);
    for attempt in 0..2 {
        let observed = store
            .read(&path, timeout)?
            .ok_or(CommitError::RepairNotFound)?;
        check_pointer_object(&observed)?;
        let mut pointer = decode_pointer_for_write(&observed.bytes, store)?;
        if pointer
            .repairs
            .as_ref()
            .is_none_or(|repairs| !repairs.entries.contains_key(id))
        {
            return Err(CommitError::RepairNotFound);
        }
        if let Some(active) = &pointer.active_run {
            return Err(if active.repair_id.as_deref() == Some(id) {
                CommitError::RepairRunning
            } else {
                CommitError::LeaseAlreadyHeld
            });
        }
        if let Some(repairs) = pointer.repairs.as_mut() {
            repairs.entries.remove(id);
        }
        let bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
        if bytes.len() > MAX_POINTER_BYTES {
            return Err(CommitError::PointerTooLarge);
        }
        match store.compare_and_swap(&path, Some(observed.generation), bytes.clone(), timeout) {
            Ok(CasResult::Written { generation }) => return Ok(generation),
            write @ (Ok(CasResult::Conflict) | Err(_)) => {
                match super::publish::read_after_pointer_write(store, &path, timeout, write)? {
                    Some(current) if current.bytes == bytes && current.generation > 0 => {
                        return Ok(current.generation);
                    }
                    // Another writer moved the pointer: read it again once.
                    Some(current) if attempt == 0 && current.generation != observed.generation => {}
                    _ => return Err(CommitError::ConcurrentModification),
                }
            }
        }
    }
    Err(CommitError::ConcurrentModification)
}

#[cfg(test)]
#[path = "../../tests/unit/commit/repair_commit/tests.rs"]
mod tests;
