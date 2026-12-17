//! Collecting the run-index objects no pointer reaches (`runnel-ops history index --collect`).
//!
//! Every archive batch writes a new root, new pages and new directory chunks and leaves the
//! previous ones unreachable. The writer deletes the generation two back as it goes (`auto.rs`);
//! this collector lists everything under `pipelines/<id>/run-index/`, keeps whatever the
//! pointer's `run_index` reaches (the root, its pages, its directory chunks) and deletes the rest
//! once it is older than a safety age.
//!
//! A reader that still holds an older reference and finds an object gone falls back to the full
//! walk, which fails closed, so a deletion can cost a claim time but never a wrong answer. The safety
//! age exists to keep that cost away from healthy runs: it is never less than twice the claim's
//! history deadline plus the lease TTL ([`run_index_min_collect_age`]), the longest a reader can
//! hold a reference to an object that stopped being reachable. The age is taken from the object
//! store's own write time, never from a name.
//!
//! Safety of the reachable set: the pointer is read before the listing and again before every
//! bounded batch of deletions. A changed `run_index` reference makes the collector recompute what
//! is reachable and drop every candidate the new reference reaches. Deletion names the exact
//! generation listed, so an object rewritten since is kept.
use super::{RunIndexRef, RunIndexRoot, read_root, run_index_prefix};
use crate::commit::{
    CommitControlPort, CommitError, CommitPointer, HistoryReadContext, HistoryReadDiagnostic,
    ListedObject, ListingFailure, POINTER_SCHEMA_VERSION_RUN_INDEX, check_pointer_object,
    decode_pointer, pointer_path, valid_segment,
};
use chrono::{DateTime, Utc};
use serde::Serialize;
use std::collections::BTreeMap;
use std::time::Duration;

/// The history budget of one claim: no reader of an index object holds a reference longer than
/// this.
pub const RUN_INDEX_CLAIM_DEADLINE: Duration = Duration::from_secs(10);
/// The age an object must reach, counted from when the store last wrote it, before the command
/// deletes it unless the operator names another.
pub const RUN_INDEX_DEFAULT_COLLECT_AGE: Duration = Duration::from_secs(24 * 60 * 60);
/// Deletions between two reads of the pointer.
const DELETE_BATCH: usize = 16;
/// Times the collector recomputes the reachable set before the pointer's reference stops moving.
const REACHABLE_ATTEMPTS: usize = 8;

/// The least age at which an unreachable object may be deleted: twice the claim's history
/// deadline, so a claim that started on the previous generation and its retry are both over, plus
/// the lease TTL, so any run that could still hold the reference has expired.
pub fn run_index_min_collect_age(lease_ttl: Duration) -> Duration {
    RUN_INDEX_CLAIM_DEADLINE * 2 + lease_ttl
}

/// What one collection may do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CollectOptions {
    /// Only unreachable objects last written at least this long ago are deleted.
    pub min_age: Duration,
    /// The longest lease any run of the pipeline can hold; with the claim deadline it sets the
    /// least `min_age` allowed.
    pub lease_ttl: Duration,
    /// Delete the objects found; without it they are only counted.
    pub apply: bool,
    /// The most objects one run deletes; run again to continue.
    pub max_deletes: usize,
    /// The most objects the listing may hold; more fails before any deletion.
    pub max_listed: usize,
}

impl CollectOptions {
    fn validate(&self) -> Result<(), CommitError> {
        if self.min_age < run_index_min_collect_age(self.lease_ttl)
            || self.max_deletes == 0
            || self.max_listed == 0
        {
            return Err(CommitError::InvalidLeasePolicy);
        }
        Ok(())
    }
}

/// What a collection found and, with `apply`, did. Counts are objects; bytes are stored sizes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct CollectReport {
    pub applied: bool,
    pub pointer_generation: u64,
    pub pointer_schema_version: u32,
    /// What the pointer's reference reaches, and how many of those objects the listing holds.
    pub reachable_objects: u64,
    pub reachable_bytes: u64,
    pub listed_objects: u64,
    pub listed_bytes: u64,
    /// Listed objects that are not the index's own (kept, never deleted).
    pub unrecognized_objects: u64,
    /// Unreachable but younger than the safety age (kept for now).
    pub too_young_objects: u64,
    pub too_young_bytes: u64,
    /// Unreachable and old enough, before the cap on deletions.
    pub eligible_objects: u64,
    pub eligible_bytes: u64,
    pub deleted_objects: u64,
    pub deleted_bytes: u64,
    /// Already gone, or rewritten since listed.
    pub skipped_objects: u64,
    pub failed_objects: u64,
    /// Eligible objects left for another run: over the cap, after a stop, or reachable by a
    /// reference that changed while the collection ran.
    pub remaining_objects: u64,
    /// How many times the pointer's index reference changed while the collection ran.
    pub reference_changes: u64,
    /// Why deletion stopped early, when it did.
    pub stopped: Option<HistoryReadDiagnostic>,
}

/// One object an index reference reaches.
pub(super) struct IndexObject {
    pub(super) path: String,
    pub(super) generation: u64,
    pub(super) bytes: u64,
}

/// The root `reference` names, its pages and its directory chunks.
pub(super) fn objects_of(reference: &RunIndexRef, root: &RunIndexRoot) -> Vec<IndexObject> {
    std::iter::once(IndexObject {
        path: reference.path.clone(),
        generation: reference.generation,
        bytes: reference.bytes,
    })
    .chain(root.pages.iter().map(|page| IndexObject {
        path: page.path.clone(),
        generation: page.generation,
        bytes: page.bytes,
    }))
    .chain(root.segment_directory.iter().map(|chunk| IndexObject {
        path: chunk.path.clone(),
        generation: chunk.generation,
        bytes: chunk.bytes,
    }))
    .collect()
}

/// Whether `path` has the name of an object the index writes under its prefix.
fn is_index_object(prefix: &str, path: &str) -> bool {
    path.strip_prefix(prefix).is_some_and(|name| {
        !name.contains('/')
            && name.ends_with(".json")
            && ["root-", "page-", "segments-"]
                .iter()
                .any(|kind| name.starts_with(kind))
    })
}

struct Observed {
    generation: u64,
    schema_version: u32,
    index: Option<RunIndexRef>,
}

/// Read the pointer and refuse one that predates the index or cannot be read.
fn observe<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pipeline_id: &str,
    timeout: Duration,
    history: &mut HistoryReadContext<'_>,
) -> Result<Option<Observed>, CommitError> {
    let Some(object) =
        history.complete(store.read(&pointer_path(pipeline_id), history.timeout(timeout)?))?
    else {
        return Ok(None);
    };
    check_pointer_object(&object)?;
    let pointer: CommitPointer = decode_pointer(&object.bytes)?;
    if pointer.schema_version < POINTER_SCHEMA_VERSION_RUN_INDEX {
        return Err(CommitError::RunIndexUnavailable);
    }
    Ok(Some(Observed {
        generation: object.generation,
        schema_version: pointer.schema_version,
        index: pointer.run_index,
    }))
}

/// The paths a reference reaches, with their sizes. A reference whose root cannot be read leaves the reachable set
/// unknown, so nothing is deleted: the error stops the collection.
fn reachable<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pipeline_id: &str,
    index: Option<&RunIndexRef>,
    timeout: Duration,
    history: &mut HistoryReadContext<'_>,
) -> Result<BTreeMap<String, u64>, CommitError> {
    let Some(index) = index else {
        return Ok(BTreeMap::new());
    };
    let root = read_root(store, pipeline_id, index, timeout, history)?;
    Ok(objects_of(index, &root)
        .into_iter()
        .map(|object| (object.path, object.bytes))
        .collect())
}

/// Collect the pipeline's superseded run-index objects. `None` when the pipeline has no
/// pointer.
///
/// # Errors
/// `RunIndexUnavailable` for a pointer at a version that predates the index, `InvalidPointer` for
/// an unreadable pointer or an unreadable current root, `InvalidLeasePolicy` for options below the
/// safety age, `StagingLimitExceeded` for a listing over the cap, `ConcurrentModification` when
/// the reference kept moving, and store and history errors. Nothing is deleted on an error that
/// precedes the first deletion.
pub fn collect_run_index<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pipeline_id: &str,
    options: &CollectOptions,
    now: DateTime<Utc>,
    timeout: Duration,
    history: &mut HistoryReadContext<'_>,
) -> Result<Option<CollectReport>, CommitError> {
    collect_run_index_counted(store, pipeline_id, options, now, timeout, history)
        .map_err(|failure| failure.error)
}

/// As [`collect_run_index`]; a failure also carries how many objects the listing held before it,
/// so a maintenance pass can report that number for a collection that failed as a whole. A
/// failure before the listing finished reports `0`.
pub fn collect_run_index_counted<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pipeline_id: &str,
    options: &CollectOptions,
    now: DateTime<Utc>,
    timeout: Duration,
    history: &mut HistoryReadContext<'_>,
) -> Result<Option<CollectReport>, ListingFailure> {
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId.into());
    }
    options.validate()?;
    if !store.collects_objects() {
        return Err(CommitError::StoreFailure.into());
    }
    let cutoff = chrono::Duration::from_std(options.min_age)
        .ok()
        .and_then(|age| now.checked_sub_signed(age))
        .ok_or(CommitError::InvalidLeasePolicy)?;
    let Some(first) = observe(store, pipeline_id, timeout, history)? else {
        return Ok(None);
    };
    let mut keeping = first.index.clone();
    let mut keep = reachable(store, pipeline_id, keeping.as_ref(), timeout, history)?;
    let prefix = run_index_prefix(pipeline_id);
    let listed = history.complete(store.list_objects(
        &prefix,
        options.max_listed,
        history.timeout(timeout)?,
    ))?;
    let listed_count = listed.len() as u64;
    let after_listing = |error: CommitError| ListingFailure::new(error, listed_count);
    let mut report = CollectReport {
        applied: options.apply,
        pointer_generation: first.generation,
        pointer_schema_version: first.schema_version,
        listed_objects: listed_count,
        listed_bytes: listed.iter().map(|object| object.bytes).sum(),
        ..CollectReport::default()
    };
    // The pointer again, after the listing: the reachable set is the one of the reference that is
    // current now, and the reference must stop moving before it is trusted.
    for attempt in 0.. {
        let (changed, generation) = refresh(
            store,
            pipeline_id,
            &mut keeping,
            &mut keep,
            timeout,
            history,
        )
        .map_err(after_listing)?;
        report.pointer_generation = generation;
        if !changed {
            break;
        }
        if attempt + 1 == REACHABLE_ATTEMPTS {
            return Err(after_listing(CommitError::ConcurrentModification));
        }
        report.reference_changes += 1;
    }
    report.reachable_objects = keep.len() as u64;
    report.reachable_bytes = keep.values().sum();
    let mut eligible: Vec<ListedObject> = Vec::new();
    for object in listed {
        if keep.contains_key(&object.path) {
            continue;
        }
        if !is_index_object(&prefix, &object.path) {
            report.unrecognized_objects += 1;
        } else if object.updated_at > cutoff {
            report.too_young_objects += 1;
            report.too_young_bytes += object.bytes;
        } else {
            report.eligible_objects += 1;
            report.eligible_bytes += object.bytes;
            eligible.push(object);
        }
    }
    if !options.apply {
        report.remaining_objects = report.eligible_objects;
        return Ok(Some(report));
    }
    // Oldest first, so the cap leaves the youngest for the next run.
    eligible.sort_by(|a, b| (a.updated_at, &a.path).cmp(&(b.updated_at, &b.path)));
    let (mut next, mut attempted) = (0, 0);
    'batches: while next < eligible.len() && attempted < options.max_deletes {
        // Fence: the reference the batch is checked against is read right before it.
        match refresh(
            store,
            pipeline_id,
            &mut keeping,
            &mut keep,
            timeout,
            history,
        ) {
            Ok((changed, generation)) => {
                report.reference_changes += u64::from(changed);
                report.pointer_generation = generation;
            }
            Err(CommitError::HistoryRead(diagnostic)) => {
                report.stopped = Some(diagnostic);
                break;
            }
            Err(error) => return Err(after_listing(error)),
        }
        let batch_end = (next + DELETE_BATCH).min(eligible.len());
        while next < batch_end && attempted < options.max_deletes {
            let object = &eligible[next];
            next += 1;
            if keep.contains_key(&object.path) {
                // Reached by a reference that appeared since the listing: never deleted.
                continue;
            }
            let per_delete = match history.timeout(timeout) {
                Ok(per_delete) => per_delete,
                Err(CommitError::HistoryRead(diagnostic)) => {
                    report.stopped = Some(diagnostic);
                    break 'batches;
                }
                Err(error) => return Err(after_listing(error)),
            };
            attempted += 1;
            match store.delete_object_generation(&object.path, object.generation, per_delete) {
                Ok(true) => {
                    report.deleted_objects += 1;
                    report.deleted_bytes += object.bytes;
                }
                Ok(false) => report.skipped_objects += 1,
                Err(_) => report.failed_objects += 1,
            }
        }
    }
    report.remaining_objects = report.eligible_objects
        - report.deleted_objects
        - report.skipped_objects
        - report.failed_objects;
    Ok(Some(report))
}

/// Read the pointer and, when its index reference is not `keeping`, recompute `keep` for the
/// reference that is current now. Returns whether it changed and the pointer's generation.
fn refresh<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pipeline_id: &str,
    keeping: &mut Option<RunIndexRef>,
    keep: &mut BTreeMap<String, u64>,
    timeout: Duration,
    history: &mut HistoryReadContext<'_>,
) -> Result<(bool, u64), CommitError> {
    let current =
        observe(store, pipeline_id, timeout, history)?.ok_or(CommitError::InvalidPointer)?;
    if current.index == *keeping {
        return Ok((false, current.generation));
    }
    *keep = reachable(store, pipeline_id, current.index.as_ref(), timeout, history)?;
    *keeping = current.index;
    Ok((true, current.generation))
}
