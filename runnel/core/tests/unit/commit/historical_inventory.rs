//! Bounded traversal of object references retained by committed history.
//!
//! This module is deliberately not registered in `commit.rs` yet. The caller must supply
//! a reader for the segmented inventory format and connect it only after the pointer,
//! terminal-record, and inventory schemas have been reviewed together.

use super::{
    CommitControlPort, CommitError, CommitPointer, CommittedRun, HistoryReadContext, ObjectRef,
    archive, valid_segment,
};
use std::{collections::HashSet, time::Duration};

/// Visit every inline and archived history entry, newest first, with a shared deadline and
/// cancellation. Within a commit the entries follow the reverse of their pointer order.
///
/// The visitor may read and verify an entry's segmented inventory with the supplied store and
/// context. Results produced by a visitor are provisional until this function returns `Ok`.
/// Callers that materialize a complete result must impose their own explicit output-size bound.
pub(super) fn visit_history_entries<S, F>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    timeout: Duration,
    history: &mut HistoryReadContext<'_>,
    mut visit: F,
) -> Result<(), CommitError>
where
    S: CommitControlPort + ?Sized,
    F: FnMut(
        &mut S,
        &CommittedRun,
        Duration,
        &mut HistoryReadContext<'_>,
    ) -> Result<(), CommitError>,
{
    history.check()?;
    if !valid_segment(connection_id) {
        return Err(CommitError::InvalidConnectionId);
    }
    let mut visit_entries = |store: &mut S,
                             entries: &[CommittedRun],
                             history: &mut HistoryReadContext<'_>|
     -> Result<(), CommitError> {
        for entry in entries.iter().rev() {
            history.check()?;
            visit(store, entry, timeout, history)?;
            history.check()?;
        }
        Ok(())
    };

    visit_entries(store, &pointer.history, history)?;
    let mut next = pointer.archive_head.clone();
    while let Some(reference) = next {
        history.start_segment(reference.sequence)?;
        let segment = archive::read_archive_segment(
            store,
            connection_id,
            &reference,
            history.timeout(timeout)?,
        );
        history.check()?;
        let segment = segment.map_err(|error| history.segment_error(error))?;
        history.verified_segment();
        next = segment.parent.clone();
        visit_entries(store, &segment.history, history)
            .map_err(|error| history.segment_error(error))?;
    }
    history.check()
}

/// Remove references reachable from history from an already bounded set of GC candidates.
///
/// Inline history is visited first, followed by the complete verified archive chain. Each
/// entry's legacy inline objects are struck automatically. `visit_inventory` must visit the
/// entry's additional segmented inventory, if any, using the same `history` context and the
/// callback. It must validate the entire inventory, even if every candidate was already struck.
///
/// The caller must authenticate the inventory descriptor and derive its expected connection,
/// run, attempt, stream and carried scopes from trusted records. In particular, a checkpoint
/// cannot authorize carried attempts merely because the descriptor names them. The adapter must
/// reject a mixed representation when the format requires inline objects to be empty.
///
/// Only one archive segment and the caller's current inventory segment need be held at once.
/// The returned set is private until all archive and inventory reads succeed, so an error or
/// cancellation cannot expose a partial GC decision. Candidate identity is intentionally by
/// path, conservatively retaining all listed generations when any generation is referenced.
pub(super) fn unreferenced_history_candidates<'candidate, S, F>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    candidates: &HashSet<&'candidate str>,
    timeout: Duration,
    history: &mut HistoryReadContext<'_>,
    mut visit_inventory: F,
) -> Result<HashSet<&'candidate str>, CommitError>
where
    S: CommitControlPort + ?Sized,
    F: FnMut(
        &mut S,
        &CommittedRun,
        Duration,
        &mut HistoryReadContext<'_>,
        &mut dyn FnMut(&[ObjectRef]),
    ) -> Result<(), CommitError>,
{
    let mut remaining = candidates.clone();
    visit_history_entries(
        store,
        connection_id,
        pointer,
        timeout,
        history,
        |store, entry, timeout, history| {
            for object in &entry.objects {
                remaining.remove(object.path.as_str());
            }
            let mut strike = |objects: &[ObjectRef]| {
                for object in objects {
                    remaining.remove(object.path.as_str());
                }
            };
            visit_inventory(store, entry, timeout, history, &mut strike)?;
            Ok(())
        },
    )?;
    Ok(remaining)
}

#[cfg(test)]
#[path = "historical_inventory/tests.rs"]
mod tests;
