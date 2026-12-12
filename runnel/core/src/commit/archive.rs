//! Bounded inline run history for the connection commit pointer (AD-4).
//!
//! The pointer keeps only a recent window of `history`, `terminal_outcomes`,
//! and `state_reset_audits` inline. When any of those lists grows past its
//! window, the writer moves the oldest entries of every list beyond its keep
//! count into one immutable archive segment and records that segment as the
//! pointer's `archive_head`, all inside the pointer CAS that would otherwise
//! have grown the pointer. Segments chain newest to oldest through parent
//! refs. A segment is created before the CAS and is reachable only after it
//! succeeds; an unreferenced segment is an ignored orphan.
//!
//! Window sizes:
//!
//! | List | Inline maximum | Kept after archiving |
//! | --- | --- | --- |
//! | `history` | 512 | 256 |
//! | `terminal_outcomes` | 256 | 128 |
//! | `state_reset_audits` | 64 | 32 |
//!
//! The gap between maximum and keep makes every segment carry a batch of
//! entries, so the chain grows by one segment per ~128 runs rather than one
//! per run. Counts alone do not bound bytes, so a pointer serializing over
//! 512 KiB also archives, and keeps archiving the oldest history, then
//! outcomes (never the newest), then audits until it projects under 256 KiB.
//! Moved entries are split across as many chained segments as needed to keep
//! each under 1 MiB; one entry too large for any segment fails with
//! `ArchiveEntryTooLarge`. A pointer that stays within every limit serializes
//! exactly as it did before archiving existed, and writes no segment.
//!
//! Readers that look up a run, an outcome, or a reset by ID check the inline
//! window first and then walk the chain from the head. Each hop verifies the
//! segment's exact path, generation, size, digest, schema version, connection,
//! and sequence; the sequence strictly decreases to 1, so the walk is bounded
//! by the head's sequence. Any missing or corrupt segment fails closed.
use super::{
    CommitControlPort, CommitError, CommitPointer, CommittedRun, MAX_POINTER_BYTES, ObjectRef,
    StateResetAudit, read_verified_record, valid_digest, valid_segment,
};
use serde::{Deserialize, Serialize};
use sha2::Digest;

pub const ARCHIVE_SCHEMA_VERSION: u32 = 1;
/// Pointer schema version once `archive_head` is set. Binaries that predate
/// archiving accept only version 1, so they fail closed on an archived
/// pointer instead of ignoring its head and dropping it on their next write.
pub const POINTER_SCHEMA_VERSION_ARCHIVED: u32 = 2;
pub const INLINE_HISTORY_MAX: usize = 512;
pub const INLINE_HISTORY_KEEP: usize = 256;
pub const INLINE_TERMINAL_OUTCOMES_MAX: usize = 256;
pub const INLINE_TERMINAL_OUTCOMES_KEEP: usize = 128;
pub const INLINE_STATE_RESET_AUDITS_MAX: usize = 64;
pub const INLINE_STATE_RESET_AUDITS_KEEP: usize = 32;
/// Segments are read through the same capped control read as the pointer.
pub const MAX_ARCHIVE_SEGMENT_BYTES: usize = MAX_POINTER_BYTES;
/// A serialized pointer larger than this archives even within its entry
/// windows; archiving then continues until it projects under the target.
/// Entry counts alone cannot bound bytes: a history entry lists every
/// output object of its run.
pub const POINTER_ARCHIVE_TRIGGER_BYTES: usize = MAX_POINTER_BYTES / 2;
pub const POINTER_ARCHIVE_TARGET_BYTES: usize = MAX_POINTER_BYTES / 4;
/// Room reserved in each segment for everything except its entries.
const SEGMENT_HEADER_BUDGET_BYTES: usize = 4096;

/// Exact reference to one immutable archive segment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveRef {
    pub path: String,
    pub generation: u64,
    pub sha256: String,
    pub bytes: u64,
    /// 1 for the oldest segment; each newer segment adds one.
    pub sequence: u64,
}

/// Immutable batch of pointer entries moved out of the inline window, oldest
/// first within each list.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveSegment {
    pub schema_version: u32,
    pub connection_id: String,
    pub sequence: u64,
    pub parent: Option<ArchiveRef>,
    #[serde(default)]
    pub history: Vec<CommittedRun>,
    #[serde(default)]
    pub terminal_outcomes: Vec<ObjectRef>,
    #[serde(default)]
    pub state_reset_audits: Vec<StateResetAudit>,
}

/// Deterministic, content-addressed segment path under the connection prefix.
/// Identical content always lands on the same path, so a retry after a crash
/// reuses the orphan; different content never collides with it.
pub fn archive_segment_path(connection_id: &str, sequence: u64, sha256: &str) -> String {
    format!("connections/{connection_id}/pointer-archive/{sequence}-{sha256}.json")
}

impl CommitPointer {
    /// Whether the version matches the pointer's state: 1 with neither an `archive_head` nor a
    /// view segment, 2 with a head and no segment, 3 with view segments (a head or not). A view
    /// segment is safe only at 3: an older binary would drop it on its next write.
    pub fn has_valid_schema_version(&self) -> bool {
        self.schema_version_valid_through(super::POINTER_SCHEMA_VERSION_REPAIRS)
    }

    /// [`Self::has_valid_schema_version`] as a binary that knows the pointer versions up to
    /// `newest` decides it. Every version adds one arm, and a feature's field requires its version,
    /// so a binary refuses any pointer from a version it predates.
    pub(super) fn schema_version_valid_through(&self, newest: u32) -> bool {
        let has_segments = self.streams.values().any(|view| !view.segments.is_empty());
        self.schema_version <= newest
            && matches!(
                (self.schema_version, &self.archive_head, has_segments),
                (super::POINTER_SCHEMA_VERSION, None, false)
                    | (POINTER_SCHEMA_VERSION_ARCHIVED, Some(_), false)
                    | (super::POINTER_SCHEMA_VERSION_VIEW_SEGMENTS, _, _)
                    | (super::POINTER_SCHEMA_VERSION_CONTINUATIONS, _, _)
                    | (
                        super::metadata::POINTER_SCHEMA_VERSION_RECORD_METADATA,
                        _,
                        _
                    )
                    | (super::POINTER_SCHEMA_VERSION_OBJECT_NAMESPACE, _, _)
                    | (super::POINTER_SCHEMA_VERSION_MAINTENANCE, _, _)
                    | (super::POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE, _, _)
                    | (super::POINTER_SCHEMA_VERSION_RUN_INDEX, _, _)
                    | (super::POINTER_SCHEMA_VERSION_REPAIRS, _, _)
                    | (super::POINTER_SCHEMA_VERSION_LOADED_AT, _, _)
            )
            && (self.schema_version >= super::POINTER_SCHEMA_VERSION_LOADED_AT
                || !self.metadata_generations.values().any(|generation| {
                    generation.published_loaded_at.is_some()
                        || generation.reservation.loaded_at.is_some()
                }))
            && (self.continuations.is_empty()
                || self.schema_version >= super::POINTER_SCHEMA_VERSION_CONTINUATIONS)
            && (self.metadata_generations.is_empty()
                || self.schema_version >= super::metadata::POINTER_SCHEMA_VERSION_RECORD_METADATA)
            && match self.object_namespace.as_deref() {
                Some(namespace) => {
                    self.schema_version >= super::POINTER_SCHEMA_VERSION_OBJECT_NAMESPACE
                        && super::object_revision::valid_namespace(namespace)
                }
                None => self.schema_version != super::POINTER_SCHEMA_VERSION_OBJECT_NAMESPACE,
            }
            && (self.run_index.is_none()
                || self.schema_version >= super::POINTER_SCHEMA_VERSION_RUN_INDEX)
            && (!self.holds_repair_state()
                || self.schema_version >= super::POINTER_SCHEMA_VERSION_REPAIRS)
    }

    /// Whether any field that exists only from pointer version 11 is set: `repairs`, a repair
    /// run's `active_run.repair_id`, or the `repair_id` of an inline history entry. An older
    /// binary would drop each of them on its next write, so each requires the version.
    fn holds_repair_state(&self) -> bool {
        self.repairs.is_some()
            || self
                .active_run
                .as_ref()
                .is_some_and(|active| active.repair_id.is_some())
            || self.history.iter().any(|entry| entry.repair_id.is_some())
    }
}

/// Parse a pointer and require a schema version matching its archive state.
///
/// # Errors
/// `InvalidPointer` for malformed JSON or a version/head mismatch.
pub fn decode_pointer(bytes: &[u8]) -> Result<CommitPointer, CommitError> {
    let pointer: CommitPointer =
        serde_json::from_slice(bytes).map_err(|_| CommitError::InvalidPointer)?;
    if !pointer.has_valid_schema_version()
        || pointer
            .metadata_generations
            .iter()
            .any(|(stream, generation)| !super::valid_stream_key(stream) || !generation.is_valid())
        || pointer
            .active_run
            .as_ref()
            .is_some_and(|active| !active.source_schema_observations_are_valid())
        || pointer
            .continuations
            .iter()
            .any(|(stream, entry)| !super::valid_stream_key(stream) || !entry.is_valid())
        || !pointer.repair_state_is_valid()
    {
        return Err(CommitError::InvalidPointer);
    }
    Ok(pointer)
}

type Overflow = (Vec<CommittedRun>, Vec<ObjectRef>, Vec<StateResetAudit>);

fn json_len<T: Serialize + ?Sized>(value: &T) -> Result<usize, CommitError> {
    serde_json::to_vec(value)
        .map(|bytes| bytes.len())
        .map_err(|_| CommitError::InvalidPointer)
}

/// The largest ref a head can serialize to: longest connection ID and
/// sequence, widest numbers.
fn placeholder_head() -> ArchiveRef {
    ArchiveRef {
        path: archive_segment_path(
            &"x".repeat(super::MAX_CONTROL_SEGMENT_BYTES),
            u64::MAX,
            &"0".repeat(64),
        ),
        generation: u64::MAX,
        sha256: "0".repeat(64),
        bytes: u64::MAX,
        sequence: u64::MAX,
    }
}

/// How many of the oldest `entries` to move so `projected` drops to the byte
/// target, never touching the newest `floor` entries. Returns the count and
/// the remaining projection; each moved entry also frees its comma.
fn trim_by_bytes<T: Serialize>(
    entries: &[T],
    floor: usize,
    mut projected: usize,
) -> Result<(usize, usize), CommitError> {
    let mut count = 0;
    for entry in &entries[..entries.len().saturating_sub(floor)] {
        if projected <= POINTER_ARCHIVE_TARGET_BYTES {
            break;
        }
        projected = projected.saturating_sub(json_len(entry)? + 1);
        count += 1;
    }
    Ok((count, projected))
}

/// Remove the entries that must leave the inline window, oldest first, or
/// nothing when every list is within its maximum and the pointer within its
/// byte trigger. Beyond the entry windows, the oldest history, then terminal
/// outcomes (the newest always stays inline), then audits move until the
/// pointer projects under the byte target.
fn split_overflow(pointer: &mut CommitPointer) -> Result<Option<Overflow>, CommitError> {
    if pointer.history.len() <= INLINE_HISTORY_MAX
        && pointer.terminal_outcomes.len() <= INLINE_TERMINAL_OUTCOMES_MAX
        && pointer.state_reset_audits.len() <= INLINE_STATE_RESET_AUDITS_MAX
        && json_len(pointer)? <= POINTER_ARCHIVE_TRIGGER_BYTES
    {
        return Ok(None);
    }
    let excess = |len: usize, keep: usize| len.saturating_sub(keep);
    let history = excess(pointer.history.len(), INLINE_HISTORY_KEEP);
    let outcomes = excess(
        pointer.terminal_outcomes.len(),
        INLINE_TERMINAL_OUTCOMES_KEEP,
    );
    let audits = excess(
        pointer.state_reset_audits.len(),
        INLINE_STATE_RESET_AUDITS_KEEP,
    );
    let mut overflow: Overflow = (
        pointer.history.drain(..history).collect(),
        pointer.terminal_outcomes.drain(..outcomes).collect(),
        pointer.state_reset_audits.drain(..audits).collect(),
    );
    let head = pointer.archive_head.replace(placeholder_head());
    let index = pointer
        .run_index
        .replace(super::run_index::placeholder_index());
    let projected = json_len(pointer);
    pointer.archive_head = head;
    pointer.run_index = index;
    let (history, projected) = trim_by_bytes(&pointer.history, 0, projected?)?;
    overflow.0.extend(pointer.history.drain(..history));
    let (outcomes, projected) = trim_by_bytes(&pointer.terminal_outcomes, 1, projected)?;
    overflow
        .1
        .extend(pointer.terminal_outcomes.drain(..outcomes));
    let (audits, _) = trim_by_bytes(&pointer.state_reset_audits, 0, projected)?;
    overflow
        .2
        .extend(pointer.state_reset_audits.drain(..audits));
    Ok(
        (!overflow.0.is_empty() || !overflow.1.is_empty() || !overflow.2.is_empty())
            .then_some(overflow),
    )
}

/// Upper bound on the serialized pointer size once its overflow is archived.
/// Pure: used to reject an oversized candidate before any record is written.
pub(crate) fn bounded_pointer_len(pointer: &CommitPointer) -> Result<usize, CommitError> {
    let mut projected = pointer.clone();
    if split_overflow(&mut projected)?.is_some() {
        projected.schema_version = projected
            .schema_version
            .max(super::POINTER_SCHEMA_VERSION_RUN_INDEX);
        projected.archive_head = Some(placeholder_head());
        projected.run_index = Some(super::run_index::placeholder_index());
    }
    // As the writer does: archive first, then segment the views that still need it.
    super::view_segments::project_view_segments(&mut projected)?;
    json_len(&projected)
}

/// Split the overflow into consecutive batches that each fit one segment,
/// preserving oldest-first order within every list.
fn segment_batches(overflow: Overflow) -> Result<Vec<Overflow>, CommitError> {
    let budget = MAX_ARCHIVE_SEGMENT_BYTES - SEGMENT_HEADER_BUDGET_BYTES;
    let mut batches = vec![Overflow::default()];
    let mut used = 0;
    // The batch the next entry of `size` bytes belongs to.
    let mut next = |size: usize, batches: &mut Vec<Overflow>| {
        if size > budget {
            return Err(CommitError::ArchiveEntryTooLarge);
        }
        if used + size > budget {
            batches.push(Overflow::default());
            used = 0;
        }
        used += size;
        Ok(batches.len() - 1)
    };
    for entry in overflow.0 {
        let index = next(json_len(&entry)? + 1, &mut batches)?;
        batches[index].0.push(entry);
    }
    for entry in overflow.1 {
        let index = next(json_len(&entry)? + 1, &mut batches)?;
        batches[index].1.push(entry);
    }
    for entry in overflow.2 {
        let index = next(json_len(&entry)? + 1, &mut batches)?;
        batches[index].2.push(entry);
    }
    Ok(batches)
}

/// Move the pointer's overflow into new immutable segments chained to the
/// current head, and point `archive_head` at the newest. Call this on the
/// final candidate immediately before serializing it for its fenced CAS.
/// Segments are written oldest first, create-if-absent; an identical
/// existing segment (from a crashed or ambiguous earlier attempt) is reused.
///
/// # Errors
/// `ArchiveEntryTooLarge` when one entry cannot fit any segment,
/// `InvalidPointer` on a sequence overflow, and `StoreFailure` when a segment
/// cannot be stored.
pub fn archive_overflow<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    pointer: &mut CommitPointer,
    timeout: std::time::Duration,
) -> Result<(), CommitError> {
    let mut history = super::HistoryReadContext::new(timeout, None);
    archive_overflow_with_history(store, connection_id, pointer, timeout, &mut history)
        .map_err(super::history_read::compatibility_error)
}

pub fn archive_overflow_with_history<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    pointer: &mut CommitPointer,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<(), CommitError> {
    history.check()?;
    if !valid_segment(connection_id) {
        return Err(CommitError::InvalidConnectionId);
    }
    let Some(overflow) = split_overflow(pointer)? else {
        return Ok(());
    };
    let mut head = pointer.archive_head.clone();
    let mut additions = super::run_index::IndexAdditions::default();
    for (history_entries, terminal_outcomes, state_reset_audits) in segment_batches(overflow)? {
        let sequence = head
            .as_ref()
            .map_or(0, |parent| parent.sequence)
            .checked_add(1)
            .ok_or(CommitError::InvalidPointer)?;
        let segment = ArchiveSegment {
            schema_version: ARCHIVE_SCHEMA_VERSION,
            connection_id: connection_id.to_owned(),
            sequence,
            parent: head.take(),
            history: history_entries,
            terminal_outcomes,
            state_reset_audits,
        };
        let bytes = serde_json::to_vec(&segment).map_err(|_| CommitError::InvalidPointer)?;
        if bytes.len() > MAX_ARCHIVE_SEGMENT_BYTES {
            return Err(CommitError::ArchiveEntryTooLarge);
        }
        let sha256 = hex::encode(sha2::Sha256::digest(&bytes));
        let path = archive_segment_path(connection_id, sequence, &sha256);
        let generation = match history.complete(store.create_immutable(
            &path,
            bytes.clone(),
            history.timeout(timeout)?,
        )) {
            Ok(generation) => generation,
            Err(_) => match history.complete(store.read(&path, history.timeout(timeout)?))? {
                Some(existing) if existing.generation > 0 && existing.bytes == bytes => {
                    existing.generation
                }
                _ => return history.complete(Err(CommitError::StoreFailure)),
            },
        };
        let reference = ArchiveRef {
            path,
            generation,
            sha256,
            bytes: bytes.len() as u64,
            sequence,
        };
        additions.add_segment(connection_id, reference.clone(), &segment.terminal_outcomes);
        head = Some(reference);
    }
    // The run index covering the new head, written before the same CAS (see `run_index`).
    let index = super::run_index::extend_for_archive(
        store,
        connection_id,
        pointer.archive_head.as_ref(),
        pointer.run_index.clone(),
        additions,
        timeout,
        history,
    )?;
    // A pointer that holds view segments keeps their version, which also allows a head.
    history.check()?;
    pointer.schema_version = pointer.schema_version.max(POINTER_SCHEMA_VERSION_ARCHIVED);
    if index.is_some() {
        pointer.schema_version = pointer
            .schema_version
            .max(super::POINTER_SCHEMA_VERSION_RUN_INDEX);
    }
    pointer.archive_head = head;
    pointer.run_index = index;
    Ok(())
}

/// Read one segment and verify it against its exact ref: path, generation,
/// size, digest, schema version, connection identity, and parent sequence.
///
/// # Errors
/// `InvalidPointer` when the segment is missing, corrupt, or mismatched.
pub fn read_archive_segment<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    reference: &ArchiveRef,
    timeout: std::time::Duration,
) -> Result<ArchiveSegment, CommitError> {
    if !valid_segment(connection_id)
        || reference.sequence == 0
        || reference.generation == 0
        || !valid_digest(&reference.sha256)
        || reference.bytes > MAX_ARCHIVE_SEGMENT_BYTES as u64
        || reference.path
            != archive_segment_path(connection_id, reference.sequence, &reference.sha256)
    {
        return Err(CommitError::InvalidPointer);
    }
    let record = ObjectRef {
        path: reference.path.clone(),
        generation: reference.generation,
        sha256: reference.sha256.clone(),
        bytes: reference.bytes,
        records: 0,
    };
    let bytes = read_verified_record(store, &record, timeout)?;
    let segment: ArchiveSegment =
        serde_json::from_slice(&bytes).map_err(|_| CommitError::InvalidPointer)?;
    let expected_parent = Some(reference.sequence - 1).filter(|sequence| *sequence > 0);
    if segment.schema_version != ARCHIVE_SCHEMA_VERSION
        || segment.connection_id != connection_id
        || segment.sequence != reference.sequence
        || segment.parent.as_ref().map(|parent| parent.sequence) != expected_parent
        || (segment.history.is_empty()
            && segment.terminal_outcomes.is_empty()
            && segment.state_reset_audits.is_empty())
    {
        return Err(CommitError::InvalidPointer);
    }
    Ok(segment)
}

/// Visit segments newest to oldest until `visit` returns a value.
pub(super) fn walk_with_history<S, T>(
    store: &mut S,
    connection_id: &str,
    head: Option<&ArchiveRef>,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
    mut visit: impl FnMut(ArchiveSegment) -> Result<Option<T>, CommitError>,
) -> Result<Option<T>, CommitError>
where
    S: CommitControlPort + ?Sized,
{
    walk_with_history_store(
        store,
        connection_id,
        head,
        timeout,
        history,
        |_, segment, _| visit(segment),
    )
}

/// Store-aware traversal for nested record verification without retaining whole history.
pub(super) fn walk_with_history_store<S, T>(
    store: &mut S,
    connection_id: &str,
    head: Option<&ArchiveRef>,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
    mut visit: impl FnMut(
        &mut S,
        ArchiveSegment,
        &mut super::HistoryReadContext<'_>,
    ) -> Result<Option<T>, CommitError>,
) -> Result<Option<T>, CommitError>
where
    S: CommitControlPort + ?Sized,
{
    history.check()?;
    let mut next = head.cloned();
    while let Some(reference) = next {
        history.start_segment(reference.sequence)?;
        let read_timeout = history.timeout(timeout)?;
        let segment = read_archive_segment(store, connection_id, &reference, read_timeout);
        // A late completed read must never lead to a claim or an early-match success.
        history.check()?;
        let mut segment = segment.map_err(|error| history.segment_error(error))?;
        history.verified_segment();
        next = segment.parent.take();
        let found = visit(store, segment, history).map_err(|error| history.segment_error(error))?;
        history.check()?;
        if found.is_some() {
            return Ok(found);
        }
    }
    Ok(None)
}

/// Newest terminal outcome ref matching `matches`, from the inline window
/// first and then the archive chain. Archived refs face the same
/// registered-prefix check as inline ones.
///
/// # Errors
/// `UnregisteredDestination` for an archived ref no reader can read, and
/// segment read and verification errors.
pub fn find_terminal_outcome<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    timeout: std::time::Duration,
    matches: impl FnMut(&ObjectRef) -> bool,
) -> Result<Option<ObjectRef>, CommitError> {
    let mut history = super::HistoryReadContext::new(timeout, None);
    find_terminal_outcome_with_history(
        store,
        connection_id,
        pointer,
        timeout,
        &mut history,
        matches,
    )
    .map_err(super::history_read::compatibility_error)
}

/// The context-taking form shares a deadline and cancellation across nested lookups.
pub fn find_terminal_outcome_with_history<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
    mut matches: impl FnMut(&ObjectRef) -> bool,
) -> Result<Option<ObjectRef>, CommitError> {
    history.check()?;
    if let Some(found) = pointer.terminal_outcomes.iter().rev().find(|r| matches(r)) {
        history.check()?;
        return Ok(Some(found.clone()));
    }
    walk_with_history(
        store,
        connection_id,
        pointer.archive_head.as_ref(),
        timeout,
        history,
        |segment| newest_match(&segment, &mut matches),
    )
}

/// The newest ref in `segment` that `matches`, once every ref of the segment has a known reader.
fn newest_match(
    segment: &ArchiveSegment,
    matches: &mut impl FnMut(&ObjectRef) -> bool,
) -> Result<Option<ObjectRef>, CommitError> {
    super::known_terminal_refs(&segment.terminal_outcomes)?;
    Ok(segment
        .terminal_outcomes
        .iter()
        .rev()
        .find(|reference| matches(reference))
        .cloned())
}

/// Visit the listed segments, newest first, until `visit` returns a value. Each read is verified
/// against its exact ref and counted like a walk's.
pub(super) fn visit_listed<S, T>(
    store: &mut S,
    connection_id: &str,
    segments: &[ArchiveRef],
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
    mut visit: impl FnMut(
        &mut S,
        ArchiveSegment,
        &mut super::HistoryReadContext<'_>,
    ) -> Result<Option<T>, CommitError>,
) -> Result<Option<T>, CommitError>
where
    S: CommitControlPort + ?Sized,
{
    for reference in segments {
        history.start_segment(reference.sequence)?;
        let read_timeout = history.timeout(timeout)?;
        let segment = read_archive_segment(store, connection_id, reference, read_timeout);
        history.check()?;
        let segment = segment.map_err(|error| history.segment_error(error))?;
        history.verified_segment();
        let found = visit(store, segment, history).map_err(|error| history.segment_error(error))?;
        history.check()?;
        if found.is_some() {
            return Ok(found);
        }
    }
    Ok(None)
}

/// Newest terminal outcome ref of `run_id` that `matches`: the inline window, then, through a
/// current run index, only the segments it lists, or else the whole chain. A listed segment that
/// cannot be read or verified sends the lookup to the whole chain too: the index decides where to
/// look, never that a ref exists.
///
/// # Errors
/// As [`find_terminal_outcome`].
pub(crate) fn find_run_outcome_with_history<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    run_id: &str,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
    mut matches: impl FnMut(&ObjectRef) -> bool,
) -> Result<Option<ObjectRef>, CommitError> {
    history.check()?;
    if let Some(found) = pointer.terminal_outcomes.iter().rev().find(|r| matches(r)) {
        history.check()?;
        return Ok(Some(found.clone()));
    }
    match super::run_index::listed_segments(
        store,
        connection_id,
        pointer,
        run_id,
        timeout,
        history,
    )? {
        Some(super::run_index::Listed::Absent) => return Ok(None),
        Some(super::run_index::Listed::Segments(segments)) => {
            match visit_listed(
                store,
                connection_id,
                &segments,
                timeout,
                history,
                |_, segment, _| newest_match(&segment, &mut matches),
            ) {
                Ok(found) => return Ok(found),
                Err(error) if super::run_index::stops(&error) => return Err(error),
                Err(_) => {}
            }
        }
        None => {}
    }
    walk_with_history(
        store,
        connection_id,
        pointer.archive_head.as_ref(),
        timeout,
        history,
        |segment| newest_match(&segment, &mut matches),
    )
}

/// Newest terminal outcome ref for `run_id` under a registered record prefix.
///
/// # Errors
/// As [`find_terminal_outcome`].
pub fn find_run_terminal_outcome<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    run_id: &str,
    timeout: std::time::Duration,
) -> Result<Option<ObjectRef>, CommitError> {
    let mut history = super::HistoryReadContext::new(timeout, None);
    find_run_terminal_outcome_with_history(
        store,
        connection_id,
        pointer,
        run_id,
        timeout,
        &mut history,
    )
    .map_err(super::history_read::compatibility_error)
}

/// The context-taking form shares a deadline and cancellation across nested lookups.
pub fn find_run_terminal_outcome_with_history<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    run_id: &str,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<Option<ObjectRef>, CommitError> {
    history.check()?;
    find_run_outcome_with_history(
        store,
        connection_id,
        pointer,
        run_id,
        timeout,
        history,
        |reference| run_terminal_ref(reference, connection_id, run_id),
    )
}

/// Whether a ref is a terminal record of `run_id` under a known prefix.
pub(crate) fn run_terminal_ref(reference: &ObjectRef, connection_id: &str, run_id: &str) -> bool {
    let parts: Vec<_> = reference.path.split('/').collect();
    parts.len() == 4
        && super::is_terminal_record_prefix(parts[0])
        && parts[1] == connection_id
        && parts[2] == run_id
}

/// The state reset audit recorded under `reset_id`, inline or archived.
///
/// # Errors
/// Segment read and verification errors.
pub fn find_state_reset_audit<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    reset_id: &str,
    timeout: std::time::Duration,
) -> Result<Option<StateResetAudit>, CommitError> {
    let mut history = super::HistoryReadContext::new(timeout, None);
    find_state_reset_audit_with_history(
        store,
        connection_id,
        pointer,
        reset_id,
        timeout,
        &mut history,
    )
    .map_err(super::history_read::compatibility_error)
}

/// The context-taking form shares a deadline and cancellation across nested lookups.
pub fn find_state_reset_audit_with_history<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    reset_id: &str,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<Option<StateResetAudit>, CommitError> {
    history.check()?;
    let found = |audits: &[StateResetAudit]| {
        audits
            .iter()
            .rev()
            .find(|audit| audit.reset_id == reset_id)
            .cloned()
    };
    if let Some(audit) = found(&pointer.state_reset_audits) {
        history.check()?;
        return Ok(Some(audit));
    }
    walk_with_history(
        store,
        connection_id,
        pointer.archive_head.as_ref(),
        timeout,
        history,
        |segment| Ok(found(&segment.state_reset_audits)),
    )
}

/// Every committed-history entry of `run_id`, in commit order, gathered
/// from the inline window and then the chain. A run's entries are appended
/// contiguously by one CAS, so the walk stops at the first segment that ends
/// its contiguous block.
///
/// # Errors
/// Segment read and verification errors.
pub fn find_committed_runs<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    run_id: &str,
    timeout: std::time::Duration,
) -> Result<Vec<CommittedRun>, CommitError> {
    let mut history = super::HistoryReadContext::new(timeout, None);
    find_committed_runs_with_history(store, connection_id, pointer, run_id, timeout, &mut history)
        .map_err(super::history_read::compatibility_error)
}

/// The context-taking form shares a deadline and cancellation across nested lookups.
pub fn find_committed_runs_with_history<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    run_id: &str,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<Vec<CommittedRun>, CommitError> {
    history.check()?;
    let of_run = |history: &[CommittedRun]| -> Vec<CommittedRun> {
        history
            .iter()
            .filter(|entry| entry.run_id == run_id)
            .cloned()
            .collect()
    };
    let starts_with_run =
        |history: &[CommittedRun]| history.first().is_some_and(|first| first.run_id == run_id);
    let mut entries = of_run(&pointer.history);
    if !entries.is_empty() && !starts_with_run(&pointer.history) {
        history.check()?;
        return Ok(entries);
    }
    walk_with_history(
        store,
        connection_id,
        pointer.archive_head.as_ref(),
        timeout,
        history,
        |segment| {
            let mut found = of_run(&segment.history);
            if found.is_empty() {
                // A segment without history cannot end the run's block.
                return Ok((!entries.is_empty() && !segment.history.is_empty()).then_some(()));
            }
            found.append(&mut entries);
            entries = found;
            Ok((!starts_with_run(&segment.history)).then_some(()))
        },
    )?;
    Ok(entries)
}

#[cfg(test)]
#[path = "../../tests/unit/commit/archive/tests.rs"]
mod tests;
