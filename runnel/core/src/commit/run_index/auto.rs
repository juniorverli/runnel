//! Automatic collection: while it writes the next run index generation, the archive writer deletes
//! the objects of the generation two back, best effort.
//!
//! Index generations: the pointer's root `N` replaced root `N - 1` when its swap landed. The batch
//! now writing root `N + 1` reads root `N` and finds `N - 1` as its `previous`. The objects of
//! `N - 1` (root, pages, directory chunks) that neither `N` nor `N + 1` reach became unreachable
//! when `N` landed, one batch ago, and are the ones deleted. Unchanged pages and full directory
//! chunks are shared between generations by their content-addressed names, so every path `N` or
//! `N + 1` reaches is kept. Whatever the swap of `N + 1` does, `N - 1` stays unreachable: a pointer
//! never goes back to an older index.
//!
//! A deletion happens only when root `N`, the write that made the objects unreachable, was stored at
//! least [`run_index_min_collect_age`] ago, counted from the longest lease TTL this process has
//! claimed with ([`observe_lease_ttl`]): twice the claim's history deadline plus that TTL. A faster
//! batch, or a process that never claimed, leaves the objects for the explicit command. A reader that
//! still holds the old reference finds an object gone and walks the chain (fail closed), so even then
//! the cost is time and never a wrong answer.
//!
//! The step never returns an error and cannot fail the write: it runs on its own history budget, at
//! most half of what the write has left, and skips itself when that is too little. A failure is
//! logged as a `WARNING` event, and `runnel-ops history index --collect` removes what it missed.
use super::collect::{RUN_INDEX_CLAIM_DEADLINE, objects_of, run_index_min_collect_age};
use super::{RunIndexRef, RunIndexRoot, read_root};
use crate::commit::{CommitControlPort, CommitError, HistoryReadContext, safe_commit_error};
use chrono::{DateTime, Utc};
use std::collections::BTreeSet;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// The least budget worth starting a collection with.
const MIN_COLLECT_BUDGET: Duration = Duration::from_secs(1);

/// The replaced generation and the one that replaces it, each as the pointer stores it and as the
/// root it names.
pub(super) struct Generations<'a> {
    pub(super) replaced: (&'a RunIndexRef, &'a RunIndexRoot),
    pub(super) new: (&'a RunIndexRef, &'a RunIndexRoot),
}

#[cfg(not(test))]
static LONGEST_LEASE_TTL_MS: AtomicU64 = AtomicU64::new(0);
#[cfg(test)]
thread_local! {
    static LONGEST_LEASE_TTL_MS: AtomicU64 = const { AtomicU64::new(0) };
    static CLOCK: std::cell::Cell<Option<DateTime<Utc>>> = const { std::cell::Cell::new(None) };
    pub(crate) static WARNINGS: std::cell::RefCell<Vec<serde_json::Value>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Note the lease TTL of a claim this process makes. The automatic collection waits out the longest
/// one seen; a process that has claimed nothing collects nothing.
pub(in crate::commit) fn observe_lease_ttl(ttl: Duration) {
    let millis = u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX);
    #[cfg(not(test))]
    LONGEST_LEASE_TTL_MS.fetch_max(millis, Ordering::Relaxed);
    #[cfg(test)]
    LONGEST_LEASE_TTL_MS.with(|longest| longest.fetch_max(millis, Ordering::Relaxed));
}

/// The longest lease TTL claimed with so far, when there is one.
pub(crate) fn longest_lease_ttl() -> Option<Duration> {
    #[cfg(not(test))]
    let millis = LONGEST_LEASE_TTL_MS.load(Ordering::Relaxed);
    #[cfg(test)]
    let millis = LONGEST_LEASE_TTL_MS.with(|longest| longest.load(Ordering::Relaxed));
    (millis > 0).then(|| Duration::from_millis(millis))
}

/// Run `body` with the wall clock of the automatic collection fixed to `now` on this thread.
#[cfg(test)]
pub(crate) fn with_clock<T>(now: DateTime<Utc>, body: impl FnOnce() -> T) -> T {
    let before = CLOCK.with(|clock| clock.replace(Some(now)));
    let result = body();
    CLOCK.with(|clock| clock.set(before));
    result
}

fn wall_clock() -> DateTime<Utc> {
    #[cfg(test)]
    if let Some(now) = CLOCK.with(std::cell::Cell::get) {
        return now;
    }
    Utc::now()
}

static WARNING_SINK: OnceLock<fn(&serde_json::Value)> = OnceLock::new();

/// Send the structured `WARNING` events of the automatic collection to `sink` (the process's
/// event emitter). Without a sink they are written to stderr as one JSON line each. Set once.
pub fn set_run_index_warning_sink(sink: fn(&serde_json::Value)) {
    let _ = WARNING_SINK.set(sink);
}

/// Sends one event, given as a JSON line, to the process's event sink: the path the collection
/// warnings take, so a crate that holds no JSON dependency (the object store client) reaches the
/// same level filter and export. A line that is not JSON, or a process with no sink, writes the
/// line to stderr unchanged.
pub fn emit_process_event_line(line: &str) {
    match serde_json::from_str::<serde_json::Value>(line) {
        Ok(event) => warn(&event),
        Err(_) => eprintln!("{line}"),
    }
}

fn warn(event: &serde_json::Value) {
    #[cfg(test)]
    WARNINGS.with(|warnings| warnings.borrow_mut().push(event.clone()));
    #[cfg(not(test))]
    match WARNING_SINK.get() {
        Some(sink) => sink(event),
        None => eprintln!("{event}"),
    }
}

/// Delete the objects of the generation two back, as far as the age rule and the budget allow.
/// Never fails, never panics on a store that cannot list or delete.
pub(super) fn collect_superseded<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pipeline_id: &str,
    generations: &Generations<'_>,
    write: &HistoryReadContext<'_>,
) {
    let Some(previous) = generations.replaced.1.previous.as_ref() else {
        return;
    };
    let Some(ttl) = longest_lease_ttl() else {
        return;
    };
    let budget = RUN_INDEX_CLAIM_DEADLINE.min(write.remaining() / 2);
    if !store.collects_objects() || budget < MIN_COLLECT_BUDGET {
        return;
    }
    let keep: BTreeSet<String> = objects_of(generations.replaced.0, generations.replaced.1)
        .into_iter()
        .chain(objects_of(generations.new.0, generations.new.1))
        .map(|object| object.path)
        .collect();
    let mut deleted = 0_u64;
    let mut failed = 0_u64;
    let result = collect(
        store,
        pipeline_id,
        &Plan {
            previous,
            replaced_root: &generations.replaced.0.path,
            keep: &keep,
            min_age: run_index_min_collect_age(ttl),
            now: wall_clock(),
            budget,
        },
        &mut deleted,
        &mut failed,
    );
    if failed > 0 || result.is_err() {
        let mut event = serde_json::json!({
            "severity": "WARNING",
            "message": "runnel_run_index_collection",
            "pipeline_id": pipeline_id,
            "deleted": deleted,
            "failed": failed,
            "operator_action": "Run `runnel-ops history index --collect --apply` for this pipeline to remove the superseded run index objects.",
        });
        if let Err(error) = result {
            event["error_code"] = safe_commit_error(&error).into();
        }
        warn(&event);
    }
}

struct Plan<'a> {
    previous: &'a RunIndexRef,
    replaced_root: &'a str,
    keep: &'a BTreeSet<String>,
    min_age: Duration,
    now: DateTime<Utc>,
    budget: Duration,
}

fn collect<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pipeline_id: &str,
    plan: &Plan<'_>,
    deleted: &mut u64,
    failed: &mut u64,
) -> Result<(), CommitError> {
    let mut history = HistoryReadContext::new(plan.budget, None);
    // How long ago the replaced root was stored says how long ago `previous` stopped being
    // reachable. The listing of one exact name returns that object alone.
    let listed = history.complete(store.list_objects(
        plan.replaced_root,
        2,
        history.timeout(RUN_INDEX_CLAIM_DEADLINE)?,
    ))?;
    let Some(stored) = listed
        .iter()
        .find(|object| object.path == plan.replaced_root)
    else {
        return Ok(());
    };
    let old_enough = plan
        .now
        .signed_duration_since(stored.updated_at)
        .to_std()
        .is_ok_and(|age| age >= plan.min_age);
    if !old_enough {
        return Ok(());
    }
    let root = match read_root(
        store,
        pipeline_id,
        plan.previous,
        RUN_INDEX_CLAIM_DEADLINE,
        &mut history,
    ) {
        Ok(root) => root,
        // Already collected (by the command, or by an earlier attempt of this step): nothing left.
        Err(CommitError::InvalidPointer) => return Ok(()),
        Err(error) => return Err(error),
    };
    for object in objects_of(plan.previous, &root) {
        if plan.keep.contains(&object.path) {
            continue;
        }
        let timeout = history.timeout(RUN_INDEX_CLAIM_DEADLINE)?;
        match store.delete_object_generation(&object.path, object.generation, timeout) {
            Ok(true) => *deleted += 1,
            Ok(false) => {}
            Err(_) => *failed += 1,
        }
    }
    Ok(())
}
