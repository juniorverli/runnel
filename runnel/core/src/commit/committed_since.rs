//! The commit history of one connection, read from the newest entry back to a run, for a publication
//! that must act on the committed runs it has not seen yet.
//!
//! The history is the pointer's inline window, oldest first, followed by the archive chain, which
//! the pointer reaches newest segment first. Nothing is dropped from it, so a run that committed long
//! ago is still found. Each entry is one stream of one commit: a run that wrote several streams or
//! checkpoints has several entries under one run ID, kept in commit order.
use super::archive;
use super::{
    CommitControlPort, CommitError, CommitPointer, CommittedRun, HistoryReadContext, ObjectRef,
    WriteMode,
};
use std::time::Duration;

/// Where a publication starts reading the history.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HistoryAnchor {
    /// The first entry the connection ever committed.
    Beginning,
    /// The entries committed after this run's last entry.
    AfterRun(String),
}

/// The committed entries after `anchor`, oldest first. `Ok(None)` when the anchor run is not in
/// the history, so the caller can refuse to guess which runs it has not published.
///
/// # Errors
/// The store's error when an archive segment cannot be read and verified.
pub fn committed_runs_after<S>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    anchor: &HistoryAnchor,
    timeout: Duration,
) -> Result<Option<Vec<CommittedRun>>, CommitError>
where
    S: CommitControlPort + ?Sized,
{
    let (newest_first, stopper) = walk(
        store,
        connection_id,
        pointer,
        timeout,
        |entry| match anchor {
            HistoryAnchor::Beginning => false,
            HistoryAnchor::AfterRun(run) => entry.run_id == *run,
        },
    )?;
    match anchor {
        HistoryAnchor::Beginning => Ok(Some(oldest_first(newest_first))),
        HistoryAnchor::AfterRun(_) if stopper.is_some() => Ok(Some(oldest_first(newest_first))),
        HistoryAnchor::AfterRun(_) => Ok(None),
    }
}

/// The run ID of the newest entry in the history, or `None` when the connection has no history.
///
/// # Errors
/// The store's error when an archive segment cannot be read and verified.
pub fn newest_committed_run<S>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    timeout: Duration,
) -> Result<Option<String>, CommitError>
where
    S: CommitControlPort + ?Sized,
{
    let (_, stopper) = walk(store, connection_id, pointer, timeout, |_| true)?;
    Ok(stopper)
}

/// The objects a stream's view held just before the first entry of run `run_id`, oldest first. The
/// view is rebuilt from the history the way the commit builds it: an `append` entry adds its objects
/// to the view, and any other mode replaces it, so the walk stops at the first such entry. A stream
/// that had no entry before the run has an empty view. The history is read from the newest entry
/// back, so the cost grows with the entries after the run, never with the whole history.
///
/// # Errors
/// The store's error when an archive segment cannot be read and verified.
pub fn stream_view_before_run<S>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    run_id: &str,
    stream: &str,
    timeout: Duration,
) -> Result<Vec<ObjectRef>, CommitError>
where
    S: CommitControlPort + ?Sized,
{
    let mut reached = false;
    let mut groups: Vec<Vec<ObjectRef>> = Vec::new();
    let mut visit = |entry: &CommittedRun| -> bool {
        if entry.run_id == run_id {
            reached = true;
            return false;
        }
        if !reached || entry.stream != stream {
            return false;
        }
        groups.push(entry.objects.clone());
        entry.mode != WriteMode::Append
    };
    visit_newest_first(store, connection_id, pointer, timeout, &mut visit)?;
    Ok(groups.into_iter().rev().flatten().collect())
}

/// Visits the entries from the newest back, the pointer's inline window first and then the archive
/// segments, until `visit` returns `true`.
fn visit_newest_first<S>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    timeout: Duration,
    visit: &mut impl FnMut(&CommittedRun) -> bool,
) -> Result<(), CommitError>
where
    S: CommitControlPort + ?Sized,
{
    if pointer.history.iter().rev().any(&mut *visit) {
        return Ok(());
    }
    let mut history = HistoryReadContext::new(timeout, None);
    archive::walk_with_history(
        store,
        connection_id,
        pointer.archive_head.as_ref(),
        timeout,
        &mut history,
        |segment| Ok(segment.history.iter().rev().any(&mut *visit).then_some(())),
    )?;
    Ok(())
}

/// Entries from the newest back, until `stop` holds for one of them. Returns the entries passed
/// (newest first) and the run ID of the entry that stopped the walk, if any.
fn walk<S>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    timeout: Duration,
    stop: impl Fn(&CommittedRun) -> bool,
) -> Result<(Vec<CommittedRun>, Option<String>), CommitError>
where
    S: CommitControlPort + ?Sized,
{
    let mut collected = Vec::new();
    for entry in pointer.history.iter().rev() {
        if stop(entry) {
            return Ok((collected, Some(entry.run_id.clone())));
        }
        collected.push(entry.clone());
    }
    let mut history = HistoryReadContext::new(timeout, None);
    let mut stopper = None;
    archive::walk_with_history(
        store,
        connection_id,
        pointer.archive_head.as_ref(),
        timeout,
        &mut history,
        |segment| {
            for entry in segment.history.iter().rev() {
                if stop(entry) {
                    stopper = Some(entry.run_id.clone());
                    return Ok(Some(()));
                }
                collected.push(entry.clone());
            }
            Ok(None)
        },
    )?;
    Ok((collected, stopper))
}

fn oldest_first(mut newest_first: Vec<CommittedRun>) -> Vec<CommittedRun> {
    newest_first.reverse();
    newest_first
}
