//! Where a part a migration superseded went.
//!
//! `runnel-ops migrate` writes every part of a view again under a new name and deletes the old
//! part. Records written before it name the old part with its generation, digest and size: the
//! commit record and the manifest of each run, the archived history, and the cursor another
//! pipeline keeps over the view. Nothing rewrites those records, and nothing may: they are
//! immutable and the pointer holds their digests. The migration instead writes one small record
//! for each part, create-only and before it publishes the pointer, and keeps it for good:
//! `pipelines/<id>/contract-moved-v<N>/<sha256 of the old path>.json`. It names the old part, the
//! part that took its place, the stream, and the output identity before and after. A reader that
//! meets a part that is gone asks here before it concludes the part was lost.
//!
//! The record of a step is found by the path of the part the step replaced, so a later step finds
//! the record of the part it replaces under its own version, and a chain of steps is followed in
//! order.
use super::contract_version::{migrated_version, paths_before};
use super::{CasResult, CommitControlPort, CommitError, ObjectRef, STEPS, valid_segment};
use crate::mapping::OutputIdentity;
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// The version of the record's format.
const MOVED_PART_SCHEMA_VERSION: u32 = 1;

/// One part a migration replaced, and the part that took its place.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MovedPart {
    pub schema_version: u32,
    pub pipeline_id: String,
    /// The contract version the migration step ended at.
    pub to_version: u32,
    /// The key of the stream whose view held the part.
    pub stream: String,
    /// The part as the records written before the migration name it.
    pub old: ObjectRef,
    /// The part that holds the same rows under the new column names.
    pub new: ObjectRef,
    /// The output identity of the view before the step.
    pub old_identity: OutputIdentity,
    /// The output identity of the view after the step.
    pub new_identity: OutputIdentity,
}

impl MovedPart {
    pub(super) fn new_record(
        pipeline_id: &str,
        to_version: u32,
        stream: &str,
        old: &ObjectRef,
        new: &ObjectRef,
        identities: (&OutputIdentity, &OutputIdentity),
    ) -> Self {
        Self {
            schema_version: MOVED_PART_SCHEMA_VERSION,
            pipeline_id: pipeline_id.to_owned(),
            to_version,
            stream: stream.to_owned(),
            old: old.clone(),
            new: new.clone(),
            old_identity: identities.0.clone(),
            new_identity: identities.1.clone(),
        }
    }
}

/// The control-store path of the record of the part that was at `old_path` before the step that
/// ended at `to_version`.
#[must_use]
pub fn moved_part_path(pipeline_id: &str, to_version: u32, old_path: &str) -> String {
    format!(
        "pipelines/{pipeline_id}/contract-moved-v{to_version}/{}.json",
        crate::digest::sha256_hex(old_path)
    )
}

/// The record of the part that was at `old_path` before the step that ended at `to_version`;
/// `None` when that step moved no such part.
///
/// # Errors
/// `InvalidPipelineId`, `InvalidManifest` for a record that is not the one asked for, and the
/// store's errors.
pub fn read_moved_part(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    to_version: u32,
    old_path: &str,
    timeout: Duration,
) -> Result<Option<MovedPart>, CommitError> {
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    let Some(object) = store.read(&moved_part_path(pipeline_id, to_version, old_path), timeout)?
    else {
        return Ok(None);
    };
    let record: MovedPart =
        serde_json::from_slice(&object.bytes).map_err(|_| CommitError::InvalidManifest)?;
    if record.schema_version != MOVED_PART_SCHEMA_VERSION
        || record.pipeline_id != pipeline_id
        || record.to_version != to_version
        || record.old.path != old_path
    {
        return Err(CommitError::InvalidManifest);
    }
    Ok(Some(record))
}

/// Write the record create-only. A record that exists with the same content is kept; one with
/// other content (an earlier attempt that stopped before the pointer was published, and whose new
/// part has since been written again) is replaced, which is safe only because nothing names the
/// new part before the pointer is published.
pub(super) fn write_moved_part(
    store: &mut (impl CommitControlPort + ?Sized),
    record: &MovedPart,
    timeout: Duration,
) -> Result<(), CommitError> {
    let path = moved_part_path(&record.pipeline_id, record.to_version, &record.old.path);
    let bytes = serde_json::to_vec(record).map_err(|_| CommitError::InvalidManifest)?;
    match store.create_immutable(&path, bytes.clone(), timeout) {
        Ok(_) => Ok(()),
        Err(error) => match store.read(&path, timeout)? {
            Some(existing) if existing.bytes == bytes => Ok(()),
            Some(existing) => {
                match store.compare_and_swap(&path, Some(existing.generation), bytes, timeout)? {
                    CasResult::Written { .. } => Ok(()),
                    CasResult::Conflict => Err(CommitError::ConcurrentModification),
                }
            }
            None => Err(error),
        },
    }
}

/// The record of the move that made `part`, when `part` is one a migration wrote: the part it
/// replaced, as the records written before the migration name it, and the identity it had then.
/// `None` when `part` is not a migrated part, or no record says it replaced anything.
///
/// # Errors
/// As [`read_moved_part`].
pub fn moved_to(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    part: &ObjectRef,
    timeout: Duration,
) -> Result<Option<MovedPart>, CommitError> {
    let Some(version) = migrated_version(&part.path) else {
        return Ok(None);
    };
    for path in paths_before(&part.path, version) {
        if let Some(moved) = read_moved_part(store, pipeline_id, version, &path, timeout)?
            && moved.new == *part
        {
            return Ok(Some(moved));
        }
    }
    Ok(None)
}

/// The part that holds the rows of `object` today: `object` itself when no migration moved it,
/// else the part of the last step that did.
///
/// # Errors
/// As [`read_moved_part`].
pub fn current_part(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    object: &ObjectRef,
    timeout: Duration,
) -> Result<ObjectRef, CommitError> {
    let mut current = object.clone();
    for step in &STEPS {
        if let Some(moved) = read_moved_part(store, pipeline_id, step.to, &current.path, timeout)?
            && moved.old == current
        {
            current = moved.new;
        }
    }
    Ok(current)
}

/// Verify that the part a record written before a migration names is stored: the part itself,
/// else the part that took its place. Only a part that is gone is looked up, so a destination no
/// migration touched costs the one verification.
///
/// # Errors
/// `InvalidPreparedOutput` when neither is stored, and the store's errors.
pub fn verify_recorded_output(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    object: &ObjectRef,
    timeout: Duration,
) -> Result<(), CommitError> {
    match store.verify_output(object, timeout) {
        Err(CommitError::InvalidPreparedOutput) => {
            let current = current_part(store, pipeline_id, object, timeout)?;
            if current == *object {
                return Err(CommitError::InvalidPreparedOutput);
            }
            store.verify_output(&current, timeout)
        }
        other => other,
    }
}

/// [`verify_recorded_output`] for a batch. When the batch fails because a part is gone, the parts
/// are looked up in the records of the moves: if none was moved, the batch's own verdict stands and
/// nothing is verified again (a verification that failed is not asked a second time); if some were,
/// the batch of the parts that hold the rows today is verified.
///
/// # Errors
/// As [`verify_recorded_output`].
pub fn verify_recorded_outputs(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    objects: &[ObjectRef],
    timeout: Duration,
) -> Result<(), CommitError> {
    match store.verify_outputs(objects, timeout) {
        Err(CommitError::InvalidPreparedOutput) => {
            let mut current = Vec::with_capacity(objects.len());
            let mut moved = false;
            for object in objects {
                let part = current_part(store, pipeline_id, object, timeout)?;
                moved |= part != *object;
                current.push(part);
            }
            if !moved {
                return Err(CommitError::InvalidPreparedOutput);
            }
            store.verify_outputs(&current, timeout)
        }
        other => other,
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commit/moved_parts/tests.rs"]
mod tests;
