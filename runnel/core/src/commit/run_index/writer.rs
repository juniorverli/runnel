//! The archive writer's half of the run index: in the same pointer CAS that adds segments, extend
//! the current index with them. The index objects are created before the CAS, create-if-absent,
//! and are reachable only once it lands, like the segments; a crash at any point leaves either the
//! old pointer (the new objects are ignored orphans) or the new one.
use super::auto::{Generations, collect_superseded};
use super::{
    ArchiveRef, CommitControlPort, CommitError, IndexAdditions, RunIndexRef, encode_run_index,
    read_root, run_index_root_path,
};

/// Whether an index error is a store failure or a spent budget, which fails the write as a failed
/// segment write does, rather than a problem of the index itself.
fn fails_the_write(error: &CommitError) -> bool {
    super::stops(error)
        || matches!(
            error,
            CommitError::StoreFailure
                | CommitError::HistoryRead(crate::commit::HistoryReadDiagnostic {
                    failure: crate::commit::HistoryReadFailure::StorageFailed,
                    ..
                })
        )
}

/// The index the pointer stores once `additions` (the segments this batch adds after `old_head`)
/// land. The first segment of a chain starts a new index. A current index is extended. A pointer
/// with a chain but no current index gets none: only a full walk could build one, and the writer
/// never walks (an operator repairs it with `runnel-ops history index`). An index whose own objects
/// fail their checks is dropped, so readers walk until it is repaired.
///
/// # Errors
/// Store failures and a spent history budget.
///
/// Extending an index that itself extended another also deletes the objects of the generation two
/// back, best effort (`auto.rs`).
pub(in crate::commit) fn extend_for_archive<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    old_head: Option<&ArchiveRef>,
    index: Option<RunIndexRef>,
    additions: IndexAdditions,
    timeout: std::time::Duration,
    history: &mut crate::commit::HistoryReadContext<'_>,
) -> Result<Option<RunIndexRef>, CommitError> {
    let (base, base_ref) = match (old_head, index) {
        (None, _) => (None, None),
        (Some(head), Some(index)) if index.covers_through_sequence == head.sequence => {
            match read_root(store, connection_id, &index, timeout, history) {
                Ok(root) if root.head == *head => (Some(root), Some(index)),
                Ok(_) => return Ok(None),
                Err(error) if fails_the_write(&error) => return Err(error),
                Err(_) => return Ok(None),
            }
        }
        _ => return Ok(None),
    };
    match encode_run_index(
        store,
        connection_id,
        base.as_ref(),
        base_ref.clone(),
        additions,
        timeout,
        history,
    ) {
        Ok((index, root)) => {
            if let (Some(base_ref), Some(base)) = (&base_ref, &base) {
                collect_superseded(
                    store,
                    connection_id,
                    &Generations {
                        replaced: (base_ref, base),
                        new: (&index, &root),
                    },
                    history,
                );
            }
            Ok(Some(index))
        }
        Err(error) if fails_the_write(&error) => Err(error),
        Err(_) => Ok(None),
    }
}

/// The largest reference a pointer can hold: longest connection ID, widest numbers.
pub(in crate::commit) fn placeholder_index() -> RunIndexRef {
    RunIndexRef {
        path: run_index_root_path(
            &"x".repeat(crate::commit::MAX_CONTROL_SEGMENT_BYTES),
            u64::MAX,
            &"0".repeat(64),
        ),
        generation: u64::MAX,
        sha256: "0".repeat(64),
        bytes: u64::MAX,
        covers_through_sequence: u64::MAX,
    }
}
