//! The yield request: how a live run tells a repair that holds the lease to step aside
//! (`docs/reference/repair-state.md`, "The yield request").
//!
//! A live claim that finds a repair run holding the lease leaves `connections/<id>/repair-yield.json`.
//! The object lies outside the commit pointer on purpose: a run that does not hold the lease must
//! not write the pointer, because the holder's next window commit swaps on the generation it read.
//! A repair run reads the request before each window it starts after its first, and a chain of
//! repair runs waits for it to be satisfied before it claims again.
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::{
    CasResult, CommitControlPort, CommitError, CommitPointer, is_terminal_record_prefix,
    read_run_manifest, repair_of_run_id, repair_sequence, valid_segment,
};

/// The schema version of the request object.
pub const REPAIR_YIELD_SCHEMA_VERSION: u32 = 1;

/// The request a live run leaves for the repair that holds the lease.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct YieldRequest {
    pub schema_version: u32,
    pub connection_id: String,
    /// The repair that held the lease when the live run asked.
    pub repair_id: String,
    /// When the live run found the lease held.
    pub requested_at: DateTime<Utc>,
}

/// `connections/<connection_id>/repair-yield.json`. No validation of the id.
pub fn repair_yield_path(connection_id: &str) -> String {
    format!("connections/{connection_id}/repair-yield.json")
}

/// The request the connection holds now, or `None` when there is none or the object is not a
/// request of this connection: a record that cannot be read never holds a repair back.
///
/// # Errors
/// The store's error for a read that failed.
pub fn read_yield_request(
    store: &mut impl CommitControlPort,
    connection_id: &str,
    timeout: Duration,
) -> Result<Option<YieldRequest>, CommitError> {
    if !valid_segment(connection_id) {
        return Err(CommitError::InvalidConnectionId);
    }
    let Some(object) = store.read(&repair_yield_path(connection_id), timeout)? else {
        return Ok(None);
    };
    Ok(decode_request(&object.bytes, connection_id))
}

fn decode_request(bytes: &[u8], connection_id: &str) -> Option<YieldRequest> {
    serde_json::from_slice::<YieldRequest>(bytes)
        .ok()
        .filter(|request| {
            request.schema_version == REPAIR_YIELD_SCHEMA_VERSION
                && request.connection_id == connection_id
                && repair_sequence(&request.repair_id).is_some()
        })
}

/// Leave a request for `repair_id` at `now`, replacing the one the connection holds. One
/// compare-and-swap on the generation read, or a create. A concurrent writer that wins the swap
/// has left a request of the same kind, so a lost swap is a success.
///
/// # Errors
/// The store's error for a read or write that failed.
pub fn write_yield_request(
    store: &mut impl CommitControlPort,
    connection_id: &str,
    repair_id: &str,
    now: DateTime<Utc>,
    timeout: Duration,
) -> Result<(), CommitError> {
    if !valid_segment(connection_id) {
        return Err(CommitError::InvalidConnectionId);
    }
    let path = repair_yield_path(connection_id);
    let expected = store.read(&path, timeout)?.map(|object| object.generation);
    let request = YieldRequest {
        schema_version: REPAIR_YIELD_SCHEMA_VERSION,
        connection_id: connection_id.to_owned(),
        repair_id: repair_id.to_owned(),
        requested_at: now,
    };
    let bytes = serde_json::to_vec(&request).map_err(|_| CommitError::InvalidManifest)?;
    match store.compare_and_swap(&path, expected, bytes, timeout)? {
        CasResult::Written { .. } | CasResult::Conflict => Ok(()),
    }
}

/// Whether a run that is not a repair has started since `request` was made: it holds the lease
/// now, or the newest outcome of such a run, from the pointer, was created after the request.
///
/// A record that cannot be read leaves the request unsatisfied; the waiting chain then ends at its
/// own deadline.
pub fn yield_satisfied(
    store: &mut impl CommitControlPort,
    connection_id: &str,
    pointer: &CommitPointer,
    request: &YieldRequest,
    timeout: Duration,
) -> bool {
    if let Some(active) = &pointer.active_run
        && active.repair_id.is_none()
        && active
            .created_at
            .is_some_and(|created| created > request.requested_at)
    {
        return true;
    }
    // Terminal records are listed oldest first; the newest run that was not a repair is the one
    // that can have started last.
    let newest = pointer
        .terminal_outcomes
        .iter()
        .rev()
        .find_map(|reference| {
            let parts: Vec<_> = reference.path.split('/').collect();
            (parts.len() == 4
                && is_terminal_record_prefix(parts[0])
                && parts[1] == connection_id
                && repair_of_run_id(parts[2]).is_none())
            .then(|| parts[2].to_owned())
        });
    let Some(run_id) = newest else {
        return false;
    };
    read_run_manifest(store, connection_id, &run_id, timeout)
        .is_ok_and(|manifest| manifest.created_at > request.requested_at)
}

/// Wait until the request the connection holds is satisfied, or `deadline` has passed on `elapsed`,
/// or `cancelled`. Returns whether the wait ended because the request was satisfied (or there was
/// none). `sleep` waits one poll; the caller supplies it so a test needs no real time.
///
/// # Errors
/// The store's error for a read that failed.
#[allow(clippy::too_many_arguments)]
pub fn wait_for_yield_satisfied(
    store: &mut impl CommitControlPort,
    connection_id: &str,
    timeout: Duration,
    deadline: Duration,
    poll: Duration,
    elapsed: &mut dyn FnMut() -> Duration,
    sleep: &mut dyn FnMut(Duration),
    cancelled: &dyn Fn() -> bool,
) -> Result<bool, CommitError> {
    let started = elapsed();
    loop {
        let Some(request) = read_yield_request(store, connection_id, timeout)? else {
            return Ok(true);
        };
        let Some(pointer) = super::read_pointer_snapshot(store, connection_id, timeout)? else {
            return Ok(true);
        };
        if yield_satisfied(store, connection_id, &pointer, &request, timeout) {
            return Ok(true);
        }
        if cancelled() || elapsed().saturating_sub(started) >= deadline {
            return Ok(false);
        }
        sleep(poll);
    }
}
