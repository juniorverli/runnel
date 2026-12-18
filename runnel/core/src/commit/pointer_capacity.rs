//! Whether the commit pointer can hold what a run is about to add to it, checked after the claim
//! and before the first source request. The pointer is one object of at most
//! [`MAX_POINTER_BYTES`]; a run whose cursor states cannot fit would read everything and then
//! fail at the commit, and fail the same way on every run after.
use super::{
    CommitControlPort, CommitError, CommitPointer, MAX_CURSOR_STATE_BYTES, MAX_POINTER_BYTES,
    check_pointer_object, decode_pointer, pointer_path, valid_segment,
};
use std::time::Duration;

/// The least a cursor state is assumed to grow in one run, in bytes: a first state, or a value
/// that moves.
const MIN_CURSOR_STATE_GROWTH_BYTES: usize = 1_024;
/// How many of the largest cursor states the refusal names.
const LARGEST_STATES_NAMED: usize = 5;

/// The pointer's size as it is and as the run may leave it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct PointerProjection {
    /// The pointer's bytes now, with the run's claim in it.
    pub held_bytes: usize,
    /// `held_bytes` plus what the selected streams' cursor states may add.
    pub projected_bytes: usize,
    /// The selected streams whose cursor state is, or may grow to be, the largest, with that
    /// size in bytes, largest first.
    pub largest: Vec<(String, usize)>,
}

/// The size the pointer may reach when each of `streams` commits a new cursor state. A state is
/// taken to grow by a quarter in a run (a cursor value that moves keeps its size; boundary
/// records and partition maps grow), by at least [`MIN_CURSOR_STATE_GROWTH_BYTES`], and never past
/// [`MAX_CURSOR_STATE_BYTES`] in all: a state that is already at the ceiling adds nothing, and a
/// stream without a state adds one small one.
pub(crate) fn project_pointer_size(
    held_bytes: usize,
    pointer: &CommitPointer,
    streams: &[&str],
) -> PointerProjection {
    let mut projected_bytes = held_bytes;
    let mut sizes = Vec::with_capacity(streams.len());
    for stream in streams {
        let current = pointer
            .cursor_states
            .get(*stream)
            .and_then(|state| serde_json::to_vec(state).ok())
            .map_or(0, |bytes| bytes.len())
            .min(MAX_CURSOR_STATE_BYTES);
        let growth = (current / 4)
            .max(MIN_CURSOR_STATE_GROWTH_BYTES)
            .min(MAX_CURSOR_STATE_BYTES - current);
        // An entry is keyed by its stream name.
        let key = if current == 0 { stream.len() } else { 0 };
        projected_bytes = projected_bytes.saturating_add(growth + key);
        sizes.push(((*stream).to_owned(), current + growth));
    }
    sizes.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    sizes.truncate(LARGEST_STATES_NAMED);
    PointerProjection {
        held_bytes,
        projected_bytes,
        largest: sizes,
    }
}

/// Refuses with [`CommitError::PointerTooLarge`] when the pointer, with the cursor states of the
/// incremental `streams` this run selected, may not fit [`MAX_POINTER_BYTES`]. The refusal writes
/// one line to stderr: the bytes the pointer holds, the bytes it would reach, and the selected
/// streams with the largest cursor states. Nothing is written to the store. A pipeline with no
/// pointer yet, or no incremental stream, passes.
pub(crate) fn preflight_pointer_capacity(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    streams: &[&str],
    timeout: Duration,
) -> Result<(), CommitError> {
    if streams.is_empty() {
        return Ok(());
    }
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    let Some(object) = store.read(&pointer_path(pipeline_id), timeout)? else {
        return Ok(());
    };
    check_pointer_object(&object)?;
    let pointer = decode_pointer(&object.bytes)?;
    let projection = project_pointer_size(object.bytes.len(), &pointer, streams);
    if projection.projected_bytes <= MAX_POINTER_BYTES {
        return Ok(());
    }
    let largest = projection
        .largest
        .iter()
        .map(|(stream, bytes)| format!("{stream}={bytes}"))
        .collect::<Vec<_>>()
        .join(", ");
    eprintln!(
        "pointer preflight: the commit pointer holds {} bytes and may reach {} bytes with the \
         cursor states of {} selected incremental streams, past its limit of {MAX_POINTER_BYTES} \
         bytes; largest states: {largest}",
        projection.held_bytes,
        projection.projected_bytes,
        streams.len(),
    );
    Err(CommitError::PointerTooLarge)
}

#[cfg(test)]
#[path = "../../tests/unit/commit/pointer_capacity/tests.rs"]
mod tests;
