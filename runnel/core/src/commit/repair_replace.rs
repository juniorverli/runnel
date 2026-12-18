//! A repair that replaces a period on an object store (`--dedup replace`): the window's objects
//! and the rewrites of the objects it only partly replaces are written and committed first, in one
//! pointer swap that also removes the superseded objects from the view; only after that swap are the
//! superseded objects deleted. Nothing is deleted before its replacement is committed.
//!
//! The objects a swap removes from the view are written to `pipelines/<id>/repair-superseded.json`
//! before the swap and deleted after it. A process that dies between the two leaves the record, and
//! the next repair run (or `abandon`) settles it: an object of the record that is no longer in the
//! stream's view is deleted, one that still is was not superseded (the swap never landed) and is
//! left alone. The record lies outside the commit pointer, like the yield request, because the
//! pointer's entries are bounded at [`super::MAX_REPAIR_ENTRY_BYTES`] and a window can supersede
//! many objects.
use std::collections::HashSet;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::checkpoint::swap_active_run;
use super::repair_commit::apply_progress;
use super::{
    CasResult, CommitControlPort, CommitError, CommitPointer, ObjectRef, PreparedStream,
    RepairDedup, RepairEntry, RepairProgress, SourceSyncMode, WriteMode, read_pointer_snapshot,
    valid_segment, view_objects,
};

/// The schema version of the record.
pub const REPAIR_SUPERSEDED_SCHEMA_VERSION: u32 = 1;
/// The most objects one record names; a window that supersedes more fails before it commits.
pub const MAX_SUPERSEDED_OBJECTS: usize = 20_000;

/// The objects a repair's swap removes from a stream's view, kept until they are deleted.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SupersededRecord {
    pub schema_version: u32,
    pub pipeline_id: String,
    /// The repair whose window superseded them.
    pub repair_id: String,
    /// The stream key as the pointer stores it.
    pub stream: String,
    pub objects: Vec<ObjectRef>,
}

/// What [`settle_superseded`] did with the record.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SettledSuperseded {
    /// Objects deleted (the generation the record names was still there).
    pub deleted: u64,
    /// Objects of the record that were already gone.
    pub already_gone: u64,
    /// Objects of the record the view still holds: their swap never landed, so they stay.
    pub still_in_view: u64,
}

/// `pipelines/<pipeline_id>/repair-superseded.json`.
pub fn repair_superseded_path(pipeline_id: &str) -> String {
    format!("pipelines/{pipeline_id}/repair-superseded.json")
}

fn read_record(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    timeout: Duration,
) -> Result<Option<(SupersededRecord, u64)>, CommitError> {
    let Some(object) = store.read(&repair_superseded_path(pipeline_id), timeout)? else {
        return Ok(None);
    };
    let record: SupersededRecord =
        serde_json::from_slice(&object.bytes).map_err(|_| CommitError::InvalidManifest)?;
    if record.schema_version != REPAIR_SUPERSEDED_SCHEMA_VERSION
        || record.pipeline_id != pipeline_id
    {
        return Err(CommitError::InvalidManifest);
    }
    Ok(Some((record, object.generation)))
}

/// Record that the swap about to land removes `objects` from the view of `stream`. Objects an
/// earlier record still names stay in it, so nothing pending is forgotten.
///
/// # Errors
/// `InvalidPipelineId`, `PointerTooLarge` for a record over the limit, and the store's errors.
pub fn write_superseded(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    repair_id: &str,
    stream: &str,
    objects: &[ObjectRef],
    timeout: Duration,
) -> Result<(), CommitError> {
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    let existing = read_record(store, pipeline_id, timeout)?;
    let expected = existing.as_ref().map(|(_, generation)| *generation);
    let mut record = SupersededRecord {
        schema_version: REPAIR_SUPERSEDED_SCHEMA_VERSION,
        pipeline_id: pipeline_id.to_owned(),
        repair_id: repair_id.to_owned(),
        stream: stream.to_owned(),
        objects: objects.to_vec(),
    };
    if let Some((earlier, _)) = existing {
        // A record of another stream cannot be merged into this one; the runner settles before it
        // writes, so this only keeps what a crashed window left.
        if earlier.stream != stream {
            return Err(CommitError::InvalidPreparedOutput);
        }
        let known = record
            .objects
            .iter()
            .map(|object| object.path.clone())
            .collect::<HashSet<_>>();
        record.objects.extend(
            earlier
                .objects
                .into_iter()
                .filter(|object| !known.contains(&object.path)),
        );
    }
    if record.objects.len() > MAX_SUPERSEDED_OBJECTS {
        return Err(CommitError::PointerTooLarge);
    }
    let bytes = serde_json::to_vec(&record).map_err(|_| CommitError::InvalidManifest)?;
    match store.compare_and_swap(
        &repair_superseded_path(pipeline_id),
        expected,
        bytes,
        timeout,
    )? {
        CasResult::Written { .. } => Ok(()),
        CasResult::Conflict => Err(CommitError::ConcurrentModification),
    }
}

/// Delete the objects the record names that the stream's view no longer holds, then empty the
/// record. Nothing is deleted that the view still names, so a swap that never landed loses nothing.
/// A failed delete leaves the record as it was, and the next settle tries again.
///
/// # Errors
/// `StoreFailure` when the store cannot delete objects or a delete failed, and the store's errors
/// for the reads and the write of the record.
pub fn settle_superseded(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    timeout: Duration,
) -> Result<SettledSuperseded, CommitError> {
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    let Some((record, generation)) = read_record(store, pipeline_id, timeout)? else {
        return Ok(SettledSuperseded::default());
    };
    if record.objects.is_empty() {
        return Ok(SettledSuperseded::default());
    }
    if !store.collects_objects() {
        return Err(CommitError::StoreFailure);
    }
    let pointer = read_pointer_snapshot(store, pipeline_id, timeout)?;
    let held = match pointer
        .as_ref()
        .and_then(|pointer| pointer.streams.get(&record.stream))
    {
        Some(view) => view_objects(store, pipeline_id, &record.stream, view, timeout)?
            .into_iter()
            .map(|object| object.path)
            .collect::<HashSet<_>>(),
        None => HashSet::new(),
    };
    let mut settled = SettledSuperseded::default();
    for object in &record.objects {
        if held.contains(&object.path) {
            settled.still_in_view += 1;
        } else if store.delete_object_generation(&object.path, object.generation, timeout)? {
            settled.deleted += 1;
        } else {
            settled.already_gone += 1;
        }
    }
    let emptied = SupersededRecord {
        objects: Vec::new(),
        ..record
    };
    let bytes = serde_json::to_vec(&emptied).map_err(|_| CommitError::InvalidManifest)?;
    match store.compare_and_swap(
        &repair_superseded_path(pipeline_id),
        Some(generation),
        bytes,
        timeout,
    )? {
        CasResult::Written { .. } => Ok(settled),
        CasResult::Conflict => Err(CommitError::ConcurrentModification),
    }
}

/// The most staged objects of one repair that `abandon` lists to find orphans.
const MAX_ORPHAN_LISTING: usize = 20_000;

/// What `abandon` did with the staged parts of a repair that no committed view holds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OrphanParts {
    /// Parts deleted.
    pub deleted: u64,
    /// Parts that could not be deleted, or a listing or a view that could not be read: nothing is
    /// deleted for a view that cannot be read, because what it holds cannot be told.
    pub failed: u64,
}

/// `<...>/staging/<pipeline>/` as the path of a staged object spells it, whatever its destination
/// prefix.
fn staging_root_of(path: &str, pipeline_id: &str) -> Option<String> {
    let marker = format!("staging/{pipeline_id}/");
    let mut from = 0;
    while let Some(found) = path[from..].find(&marker) {
        let at = from + found;
        if at == 0 || path[..at].ends_with('/') {
            return Some(path[..at + marker.len()].to_owned());
        }
        from = at + 1;
    }
    None
}

/// Delete the staged parts that runs of this repair wrote and that no stream's view holds: the
/// parts of a window that failed or was cut off before its commit. The committed windows are in the
/// view and stay. A repair of an `append_deduped` stream is left alone, because its merged views
/// leave earlier parts out of the view while the history still names them. The cleanup is
/// best effort: it never fails the abandon, and says what it could not do.
pub(super) fn collect_orphan_parts(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    entry: &RepairEntry,
    pointer: &CommitPointer,
    timeout: Duration,
) -> OrphanParts {
    let mut result = OrphanParts::default();
    if entry.dedup == RepairDedup::Merge || !store.collects_objects() {
        return result;
    }
    let mut held = HashSet::new();
    for (stream, view) in &pointer.streams {
        match view_objects(store, pipeline_id, stream, view, timeout) {
            Ok(objects) => held.extend(objects.into_iter().map(|object| object.path)),
            Err(_) => {
                result.failed += 1;
                return result;
            }
        }
    }
    let Some(root) = held
        .iter()
        .find_map(|path| staging_root_of(path, pipeline_id))
    else {
        return result;
    };
    let prefix = format!("{root}repair-{}-", entry.id);
    let Ok(listed) = store.list_objects(&prefix, MAX_ORPHAN_LISTING, timeout) else {
        result.failed += 1;
        return result;
    };
    for object in listed {
        if held.contains(&object.path) {
            continue;
        }
        match store.delete_object_generation(&object.path, object.generation, timeout) {
            Ok(true) => result.deleted += 1,
            Ok(false) => {}
            Err(_) => result.failed += 1,
        }
    }
    result
}

/// Commit one window of the active repair run that replaces a period: `prepared.objects` (the
/// window's rows and the rewrites of partly replaced objects) join `kept`, the objects of the view
/// that stay, and that is the stream's view after the swap; the entry's progress moves in the same
/// swap. The live cursor, the run's lease, owner and fence stay as they are.
///
/// # Errors
/// `InvalidPreparedOutput` for a prepared stream that carries a cursor checkpoint, no object, is
/// not an incremental `append`, or progress that moves backwards or past the range; the swap's own
/// errors, as [`super::commit_repair_window`]'s.
#[allow(clippy::too_many_arguments)]
pub fn commit_repair_replacement(
    store: &mut impl CommitControlPort,
    prepared: PreparedStream,
    kept: &[ObjectRef],
    progress: &RepairProgress,
    owner: &str,
    fence: u64,
    clock: &dyn Fn() -> DateTime<Utc>,
    work_left: &dyn Fn() -> Option<Duration>,
    timeout: Duration,
) -> Result<Option<u64>, CommitError> {
    if prepared.cursor_checkpoint.is_some()
        || prepared.mode != WriteMode::Append
        || prepared.source_mode != SourceSyncMode::Incremental
        || prepared.objects.is_empty()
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
            let mut next = pointer.prepare_repair_replacement(prepared, kept)?;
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
