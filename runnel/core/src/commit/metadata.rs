//! Durable control-column generations. Allocation is fenced but does not publish a
//! generation: only the destination's atomic publication may advance `published_id`.
//!
//! Allocation records have indefinite retention. Retry identity has no expiry policy;
//! absence from the pointer/history never proves an allocation disposable. Inspection is
//! read-only and staging GC never selects these control records.
use super::object_revision::decode_pointer_for_write;
use super::{
    CasResult, CommitControlPort, CommitError, CommitPointer, MAX_POINTER_BYTES,
    check_pointer_object, pointer_path, valid_segment, valid_stream_key,
};
use crate::mapping::RecordContext;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, time::Duration};

/// Older readers must refuse pointers containing generation state rather than discard it.
pub const POINTER_SCHEMA_VERSION_RECORD_METADATA: u32 = 5;

/// Adds `RecordReservation::loaded_at` and `RecordGeneration::published_loaded_at`, which carry
/// `_runnel_loaded_at`. An older binary would drop them on its next write, and the next unit would
/// then no longer be later than the last, so it refuses a pointer at this version.
pub const POINTER_SCHEMA_VERSION_LOADED_AT: u32 = 10;

mod inspection;
pub use inspection::{
    RecordMetadataAllocationInspection, RecordMetadataAllocationObject, RecordMetadataInspection,
    RecordMetadataReference, RecordMetadataRetention, inspect_record_metadata_allocations,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordReservation {
    pub run_id: String,
    pub generation_id: i64,
    pub extracted_at: DateTime<Utc>,
    /// The next unused logical extraction position after published checkpoints.
    #[serde(default)]
    pub next_ordinal: u64,
    /// The `_runnel_loaded_at` of the unit now being written: chosen with the reservation (or
    /// by the previous unit's publication), reused by a retry. `None` on a pointer written
    /// before version 6; such a unit reads `extracted_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loaded_at: Option<DateTime<Utc>>,
}

impl RecordReservation {
    /// The value rows of the current unit carry.
    pub fn unit_loaded_at(&self) -> DateTime<Utc> {
        self.loaded_at.unwrap_or(self.extracted_at)
    }
}

/// `_runnel_loaded_at` is exact to the microsecond; the step between two units of a stream.
pub const LOADED_AT_STEP_MICROS: i64 = 1;

/// The first `_runnel_loaded_at` of a reservation made at `clock`: never earlier than the clock,
/// than the stream's `extracted_at`, or than the last published unit's value plus one step.
pub fn first_loaded_at(
    clock: DateTime<Utc>,
    extracted_at: DateTime<Utc>,
    published: Option<DateTime<Utc>>,
) -> DateTime<Utc> {
    let mut micros = clock
        .timestamp_micros()
        .max(extracted_at.timestamp_micros());
    if let Some(published) = published {
        micros = micros.max(
            published
                .timestamp_micros()
                .saturating_add(LOADED_AT_STEP_MICROS),
        );
    }
    DateTime::from_timestamp_micros(micros).unwrap_or(extracted_at)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordGeneration {
    /// Zero means no metadata-enabled publication has succeeded yet.
    pub published_id: i64,
    pub reservation: RecordReservation,
    /// The `loaded_at` of the last published unit of the stream, kept across generations: the
    /// next unit is never earlier than it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_loaded_at: Option<DateTime<Utc>>,
}

impl RecordGeneration {
    pub(super) fn is_valid(&self) -> bool {
        self.published_id >= 0
            && self.reservation.generation_id > 0
            && (self.reservation.generation_id == self.published_id
                || self.published_id.checked_add(1) == Some(self.reservation.generation_id))
            && valid_segment(&self.reservation.run_id)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Allocation {
    version: u32,
    pipeline_id: String,
    run_id: String,
    source_identity: String,
    pipeline_identity: String,
    destination_identity: String,
    refresh: BTreeMap<String, bool>,
    based_on: BTreeMap<String, i64>,
    streams: BTreeMap<String, RecordReservation>,
}

#[allow(clippy::too_many_arguments)]
fn active_pointer(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    now: DateTime<Utc>,
    timeout: Duration,
) -> Result<(u64, CommitPointer), CommitError> {
    if ![pipeline_id, run_id, attempt_id, owner]
        .into_iter()
        .all(valid_segment)
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let current = store
        .read(&pointer_path(pipeline_id), timeout)?
        .ok_or(CommitError::FencedOwner)?;
    check_pointer_object(&current)?;
    let pointer = decode_pointer_for_write(&current.bytes, store)?;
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
    Ok((current.generation, pointer))
}

/// Allocate a metadata generation for each opted-in stream under its current lease.
/// `true` denotes an authoritative refresh; incremental invocations retain the
/// last published generation. Immutable allocation records preserve the original
/// extraction clock and generation through lease expiry and retry.
#[allow(clippy::too_many_arguments)]
pub fn reserve_record_metadata(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    now: DateTime<Utc>,
    timeout: Duration,
    modes: BTreeMap<String, bool>,
) -> Result<(u64, BTreeMap<String, RecordContext>), CommitError> {
    let (generation, mut pointer) = active_pointer(
        store,
        pipeline_id,
        run_id,
        attempt_id,
        owner,
        fence,
        now,
        timeout,
    )?;
    let active = pointer
        .active_run
        .as_ref()
        .ok_or(CommitError::FencedOwner)?;
    if modes.iter().any(|(stream, _)| {
        !valid_stream_key(stream)
            || !active
                .manifest_inputs
                .selected_stream_names
                .contains(stream)
    }) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    if modes.is_empty() {
        return Ok((generation, BTreeMap::new()));
    }
    let based_on = modes
        .keys()
        .map(|stream| {
            (
                stream.clone(),
                pointer
                    .metadata_generations
                    .get(stream)
                    .map_or(0, |state| state.published_id),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let streams = modes
        .iter()
        .map(|(stream, refresh)| {
            let published = based_on[stream];
            let next = if *refresh || published == 0 {
                published
                    .checked_add(1)
                    .ok_or(CommitError::InvalidPointer)?
            } else {
                published
            };
            Ok((
                stream.clone(),
                RecordReservation {
                    run_id: run_id.to_owned(),
                    generation_id: next,
                    extracted_at: active.created_at.unwrap_or(now),
                    next_ordinal: 0,
                    loaded_at: Some(first_loaded_at(
                        now,
                        active.created_at.unwrap_or(now),
                        pointer
                            .metadata_generations
                            .get(stream)
                            .and_then(|state| state.published_loaded_at),
                    )),
                },
            ))
        })
        .collect::<Result<BTreeMap<_, _>, CommitError>>()?;
    let candidate = Allocation {
        version: 1,
        pipeline_id: pipeline_id.to_owned(),
        run_id: run_id.to_owned(),
        source_identity: active.manifest_inputs.source_semantic_sha256.clone(),
        pipeline_identity: active.manifest_inputs.pipeline_semantic_sha256.clone(),
        destination_identity: active.manifest_inputs.destination_semantic_sha256.clone(),
        refresh: modes,
        based_on,
        streams,
    };
    let record_path = allocation_path(pipeline_id, run_id);
    let allocation = if let Some(record) = store.read(&record_path, timeout)? {
        // A different invocation may have replaced this run's checkpoint ordinal.
        // Its immutable allocation predates those checkpoints, so resuming it would
        // reuse raw IDs. Refuse rather than guess an extraction position.
        if candidate.streams.keys().any(|stream| {
            pointer
                .metadata_generations
                .get(stream)
                .is_some_and(|state| state.reservation.run_id != run_id)
        }) {
            return Err(CommitError::InvalidPreparedOutput);
        }
        decode_allocation(record, &candidate)?
    } else {
        let bytes =
            serde_json::to_vec(&candidate).map_err(|_| CommitError::InvalidPreparedOutput)?;
        if bytes.len() > MAX_POINTER_BYTES {
            return Err(CommitError::PointerTooLarge);
        }
        match store.create_immutable(&record_path, bytes, timeout) {
            Ok(_) => candidate.clone(),
            Err(_) => {
                let record = store
                    .read(&record_path, timeout)?
                    .ok_or(CommitError::StoreFailure)?;
                decode_allocation(record, &candidate)?
            }
        }
    };
    for (stream, reservation) in &allocation.streams {
        let mut reservation = reservation.clone();
        let published_loaded_at = pointer
            .metadata_generations
            .get(stream)
            .and_then(|state| state.published_loaded_at);
        if let Some(previous) = pointer.metadata_generations.get(stream)
            && previous.reservation.run_id == run_id
        {
            reservation.next_ordinal = previous.reservation.next_ordinal;
            // A retry keeps the value recorded for the unit it resumes.
            if previous.reservation.loaded_at.is_some() {
                reservation.loaded_at = previous.reservation.loaded_at;
            }
        }
        pointer.metadata_generations.insert(
            stream.clone(),
            RecordGeneration {
                published_id: candidate.based_on[stream],
                reservation,
                published_loaded_at,
            },
        );
    }
    pointer.schema_version = pointer.schema_version.max(POINTER_SCHEMA_VERSION_LOADED_AT);
    let bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
    if bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::PointerTooLarge);
    }
    let path = pointer_path(pipeline_id);
    let written = match store.compare_and_swap(&path, Some(generation), bytes.clone(), timeout) {
        Ok(CasResult::Written { generation }) => generation,
        Ok(CasResult::Conflict) => {
            super::conflict::note(pipeline_id, super::ConflictStage::Reserve);
            return Err(CommitError::ConcurrentModification);
        }
        Err(_) => {
            let observed = store
                .read(&path, timeout)?
                .ok_or(CommitError::StoreFailure)?;
            if observed.bytes != bytes {
                super::conflict::note(pipeline_id, super::ConflictStage::Reserve);
                return Err(CommitError::ConcurrentModification);
            }
            observed.generation
        }
    };
    let contexts = allocation
        .streams
        .into_iter()
        .map(|(stream, record)| {
            (
                stream.clone(),
                RecordContext {
                    pipeline_id: pipeline_id.to_owned(),
                    record_offset: pointer.metadata_generations[&stream]
                        .reservation
                        .next_ordinal,
                    generation_id: record.generation_id,
                    extracted_at: record.extracted_at,
                    loaded_at: pointer.metadata_generations[&stream]
                        .reservation
                        .unit_loaded_at(),
                    stream_key: stream,
                    run_id: run_id.to_owned(),
                    attempt_id: attempt_id.to_owned(),
                },
            )
        })
        .collect();
    Ok((written, contexts))
}

fn allocation_path(pipeline_id: &str, run_id: &str) -> String {
    format!("pipelines/{pipeline_id}/record-metadata/{run_id}.json")
}

/// Validate the immutable format once, for both retry matching and lifecycle inspection.
fn read_allocation(record: super::VersionedObject) -> Result<Allocation, CommitError> {
    if record.generation == 0 || record.bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::InvalidPointer);
    }
    let allocation: Allocation =
        serde_json::from_slice(&record.bytes).map_err(|_| CommitError::InvalidPointer)?;
    if allocation.version != 1
        || !valid_segment(&allocation.pipeline_id)
        || !valid_segment(&allocation.run_id)
        || allocation.streams.is_empty()
        || allocation.streams.len() != allocation.refresh.len()
        || allocation.streams.len() != allocation.based_on.len()
        || allocation.streams.iter().any(|(stream, record)| {
            let expected = allocation.based_on.get(stream).and_then(|base| {
                if *base < 0 {
                    return None;
                }
                allocation.refresh.get(stream).and_then(|refresh| {
                    if *refresh || *base == 0 {
                        base.checked_add(1)
                    } else {
                        Some(*base)
                    }
                })
            });
            !valid_stream_key(stream)
                || record.run_id != allocation.run_id
                || record.next_ordinal != 0
                || expected != Some(record.generation_id)
        })
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    Ok(allocation)
}

fn decode_allocation(
    record: super::VersionedObject,
    candidate: &Allocation,
) -> Result<Allocation, CommitError> {
    let allocation = read_allocation(record)?;
    if allocation.pipeline_id != candidate.pipeline_id
        || allocation.run_id != candidate.run_id
        || allocation.source_identity != candidate.source_identity
        || allocation.pipeline_identity != candidate.pipeline_identity
        || allocation.destination_identity != candidate.destination_identity
        || allocation.refresh != candidate.refresh
        || allocation.streams.len() != candidate.streams.len()
        || allocation.based_on.len() != candidate.based_on.len()
        || allocation.streams.iter().any(|(stream, record)| {
            candidate.streams.get(stream).is_none_or(|expected| {
                record.run_id != expected.run_id
                    || record.generation_id != expected.generation_id
                    || (allocation.based_on.get(stream) != candidate.based_on.get(stream)
                        && (candidate.refresh[stream]
                            || record.generation_id != candidate.based_on[stream]))
            })
        })
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    Ok(allocation)
}

/// Read the allocation for a mapped batch, refusing stale or expired owners.
#[allow(clippy::too_many_arguments)]
pub fn read_record_context(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    now: DateTime<Utc>,
    stream: &str,
    timeout: Duration,
) -> Result<Option<RecordContext>, CommitError> {
    let (_, pointer) = active_pointer(
        store,
        pipeline_id,
        run_id,
        attempt_id,
        owner,
        fence,
        now,
        timeout,
    )?;
    record_context_in(&pointer, pipeline_id, run_id, attempt_id, stream)
}

/// The allocation of `stream` in a pointer a caller already holds: the context of the commit unit
/// the pointer's reservation is at. A sink that commits a unit takes the next unit's context from
/// the pointer it just wrote.
pub fn record_context_in(
    pointer: &CommitPointer,
    pipeline_id: &str,
    run_id: &str,
    attempt_id: &str,
    stream: &str,
) -> Result<Option<RecordContext>, CommitError> {
    let Some(state) = pointer.metadata_generations.get(stream) else {
        return Ok(None);
    };
    if state.reservation.run_id != run_id {
        return Err(CommitError::FencedOwner);
    }
    Ok(Some(RecordContext {
        pipeline_id: pipeline_id.to_owned(),
        stream_key: stream.to_owned(),
        record_offset: state.reservation.next_ordinal,
        generation_id: state.reservation.generation_id,
        extracted_at: state.reservation.extracted_at,
        loaded_at: state.reservation.unit_loaded_at(),
        run_id: run_id.to_owned(),
        attempt_id: attempt_id.to_owned(),
    }))
}

/// Advance a logical invocation's extraction position in the same candidate
/// pointer as its published rows. Other invocations' reservations are untouched.
pub fn advance_metadata_ordinal(
    pointer: &mut CommitPointer,
    run_id: &str,
    stream: &str,
    records: u64,
) -> Result<(), CommitError> {
    if let Some(state) = pointer.metadata_generations.get_mut(stream)
        && state.reservation.run_id == run_id
    {
        state.reservation.next_ordinal = state
            .reservation
            .next_ordinal
            .checked_add(records)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        // The next unit of the run is one step after the unit just published, whatever the
        // clock says: recorded here, in the publication's own write, so it needs no write of
        // its own and a retry finds it.
        if let Some(published) = state.published_loaded_at {
            let next = first_loaded_at(
                state.reservation.unit_loaded_at(),
                state.reservation.extracted_at,
                Some(published),
            );
            state.reservation.loaded_at = Some(next);
        }
    }
    Ok(())
}

/// Start the next unit of a run: after the publication of a unit, its successor carries the
/// instant it began, `max(clock, previous + one step)`. `now` is the clock the publication reads
/// once for its candidate pointer, so the value is fixed in that write and a retry reads it back.
pub fn begin_next_metadata_unit(
    pointer: &mut CommitPointer,
    run_id: &str,
    stream: &str,
    now: DateTime<Utc>,
) {
    if let Some(state) = pointer.metadata_generations.get_mut(stream)
        && state.reservation.run_id == run_id
        && let Some(published) = state.published_loaded_at
    {
        state.reservation.loaded_at = Some(first_loaded_at(
            now,
            state.reservation.extracted_at,
            Some(published),
        ));
    }
}

/// Apply the allocation to the candidate pointer inside the destination's atomic
/// publication. This function performs no storage write itself.
pub fn mark_metadata_published<'a>(
    pointer: &mut CommitPointer,
    run_id: &str,
    streams: impl IntoIterator<Item = &'a str>,
) -> Result<(), CommitError> {
    for stream in streams {
        if let Some(state) = pointer.metadata_generations.get_mut(stream) {
            // An explicit overwrite may migrate a stream back to metadata-free
            // output. The publication protocol independently validates its fence.
            if state.reservation.run_id == run_id {
                state.published_id = state.reservation.generation_id;
                state.published_loaded_at = Some(state.reservation.unit_loaded_at());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/unit/commit/metadata/tests.rs"]
mod tests;
