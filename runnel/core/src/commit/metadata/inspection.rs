//! Observational allocation inventory, deliberately separate from staging eligibility.
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use serde::Serialize;

use super::read_allocation;
use crate::commit::{
    CommitControlPort, CommitError, HistoryReadContext, ObjectRef, archive, check_pointer_object,
    decode_pointer, pointer_path, valid_segment,
};

/// There is no expiry policy for invocation identity evidence. No inspection result
/// authorizes deleting an allocation, including an allocation with no observed reference.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RecordMetadataRetention {
    Indefinite,
}

/// Evidence that a pointer snapshot names an invocation. These are references, not
/// statements about whether a retry is currently executable or a continuation is live.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RecordMetadataReference {
    ActiveRun,
    Reservation,
    /// Every registered attempt is conservatively included, without a second expiry rule.
    Continuation,
    InlineHistory,
    ArchivedHistory,
    InlineTerminal,
    ArchivedTerminal,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RecordMetadataAllocationObject {
    pub generation: u64,
    pub bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RecordMetadataAllocationInspection {
    pub run_id: String,
    /// None means the exact allocation path was absent at its read boundary.
    pub object: Option<RecordMetadataAllocationObject>,
    /// An empty set means no reference was observed, never proof of unreachability.
    /// Continuation and terminal payloads and destination objects are not inspected.
    pub references: BTreeSet<RecordMetadataReference>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RecordMetadataInspection {
    pub retention: RecordMetadataRetention,
    /// References describe this exact snapshot. The pointer may change during inspection.
    /// None means no pointer existed; references are then unknown, not unreachable.
    pub pointer_generation: Option<u64>,
    /// Unique requested invocations, sorted by ID. This is not a complete store listing.
    pub allocations: Vec<RecordMetadataAllocationInspection>,
    pub allocation_bytes: u64,
    pub allocation_reads: u64,
    pub archive_segments_verified: u64,
}

fn reference(
    allocations: &mut BTreeMap<String, RecordMetadataAllocationInspection>,
    run_id: &str,
    reason: RecordMetadataReference,
) {
    if let Some(allocation) = allocations.get_mut(run_id) {
        allocation.references.insert(reason);
    }
}

fn terminals(
    allocations: &mut BTreeMap<String, RecordMetadataAllocationInspection>,
    entries: &[ObjectRef],
    connection_id: &str,
    reason: RecordMetadataReference,
) {
    for entry in entries {
        if let Some(run) = entry.path.split('/').nth(2)
            && archive::run_terminal_ref(entry, connection_id, run)
        {
            reference(allocations, run, reason);
        }
    }
}

/// Inspect exact allocation paths for caller-supplied invocation IDs and report observed
/// reachability using one pointer snapshot and its complete verified archive chain.
///
/// Allocations are retained indefinitely: immutable creation can precede a failed pointer
/// CAS, reservations can be superseded, and terminal/retry identity has no configured TTL.
/// An allocation with no observed reference is still retained. This function performs only
/// reads; it neither fences concurrent writers nor produces deletion candidates.
///
/// The caller supplies a bounded inventory (or a batch from its listing). Memory is bounded
/// by those unique IDs and one archive segment. Reads cost one pointer, one per unique ID,
/// and one per reachable archive segment. Allocation contents are validated by the same
/// decoder used for retries; terminal and continuation payloads are outside this inspection.
/// Missing allocations are explicit. Any corruption, archive gap, cancellation, deadline or
/// storage failure returns an error without a partial report. `history` shares the budget and
/// cancellation with any surrounding listing; `timeout` caps each individual read.
pub fn inspect_record_metadata_allocations(
    store: &mut impl CommitControlPort,
    connection_id: &str,
    run_ids: &[String],
    timeout: Duration,
    history: &mut HistoryReadContext<'_>,
) -> Result<RecordMetadataInspection, CommitError> {
    history.check()?;
    if !valid_segment(connection_id) {
        return Err(CommitError::InvalidConnectionId);
    }
    if run_ids.iter().any(|run| !valid_segment(run)) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let mut allocations: BTreeMap<_, _> = run_ids
        .iter()
        .map(|run| {
            (
                run.clone(),
                RecordMetadataAllocationInspection {
                    run_id: run.clone(),
                    object: None,
                    references: BTreeSet::new(),
                },
            )
        })
        .collect();
    let before_segments = history.segments_verified();
    let observed =
        history.complete(store.read(&pointer_path(connection_id), history.timeout(timeout)?))?;
    let pointer_generation = observed.as_ref().map(|object| object.generation);
    if let Some(observed) = observed {
        check_pointer_object(&observed).map_err(|error| history.segment_error(error))?;
        let pointer =
            decode_pointer(&observed.bytes).map_err(|error| history.segment_error(error))?;
        if let Some(active) = &pointer.active_run {
            reference(
                &mut allocations,
                &active.run_id,
                RecordMetadataReference::ActiveRun,
            );
        }
        for state in pointer.metadata_generations.values() {
            reference(
                &mut allocations,
                &state.reservation.run_id,
                RecordMetadataReference::Reservation,
            );
        }
        for entry in pointer.continuations.values() {
            for attempt in &entry.attempts {
                reference(
                    &mut allocations,
                    &attempt.run_id,
                    RecordMetadataReference::Continuation,
                );
            }
        }
        for entry in &pointer.history {
            reference(
                &mut allocations,
                &entry.run_id,
                RecordMetadataReference::InlineHistory,
            );
        }
        terminals(
            &mut allocations,
            &pointer.terminal_outcomes,
            connection_id,
            RecordMetadataReference::InlineTerminal,
        );
        archive::walk_with_history(
            store,
            connection_id,
            pointer.archive_head.as_ref(),
            timeout,
            history,
            |segment| {
                for entry in &segment.history {
                    reference(
                        &mut allocations,
                        &entry.run_id,
                        RecordMetadataReference::ArchivedHistory,
                    );
                }
                terminals(
                    &mut allocations,
                    &segment.terminal_outcomes,
                    connection_id,
                    RecordMetadataReference::ArchivedTerminal,
                );
                Ok(None::<()>)
            },
        )?;
    }
    let mut allocation_bytes = 0_u64;
    for (run, allocation) in &mut allocations {
        let observed = history.complete(store.read(
            &super::allocation_path(connection_id, run),
            history.timeout(timeout)?,
        ))?;
        if let Some(observed) = observed {
            let object = RecordMetadataAllocationObject {
                generation: observed.generation,
                bytes: observed.bytes.len() as u64,
            };
            let decoded =
                read_allocation(observed).map_err(|error| history.segment_error(error))?;
            if decoded.connection_id != connection_id || decoded.run_id != *run {
                return Err(history.segment_error(CommitError::InvalidPointer));
            }
            allocation_bytes = allocation_bytes.saturating_add(object.bytes);
            allocation.object = Some(object);
        }
        history.check()?;
    }
    history.check()?;
    Ok(RecordMetadataInspection {
        retention: RecordMetadataRetention::Indefinite,
        pointer_generation,
        allocation_reads: allocations.len() as u64,
        allocations: allocations.into_values().collect(),
        allocation_bytes,
        archive_segments_verified: history.segments_verified().saturating_sub(before_segments),
    })
}
