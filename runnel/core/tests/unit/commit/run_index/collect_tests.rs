//! The explicit collection of run-index objects no pointer reaches: what it keeps, what it deletes,
//! and that a reader holding an older reference still gets the right answer.
use super::tests::{pointer_of, put_pointer};
use super::*;
use crate::commit::tests::*;
use crate::commit::{
    CasResult, HistoryReadContext, ListedObject, POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE,
    VersionedObject, find_run_terminal_outcome,
};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use std::collections::BTreeSet;
use std::time::Duration;

const T: Duration = Duration::from_secs(60);
const POINTER: &str = "connections/conn/commit-pointer.json";
const LEASE_TTL: Duration = Duration::from_secs(30);
const RUNS: usize = 3_000;

fn options(min_age_hours: u64, apply: bool) -> CollectOptions {
    CollectOptions {
        min_age: Duration::from_secs(min_age_hours * 3600),
        lease_ttl: LEASE_TTL,
        apply,
        max_deletes: 100_000,
        max_listed: 1_000_000,
    }
}

fn collect<S: CommitControlPort>(
    store: &mut S,
    now: DateTime<Utc>,
    options: &CollectOptions,
) -> Result<Option<CollectReport>, CommitError> {
    let mut history = HistoryReadContext::new(T, None);
    collect_run_index(store, "conn", options, now, T, &mut history)
}

fn stored_index_paths(store: &MemoryStore) -> BTreeSet<String> {
    store
        .objects
        .keys()
        .filter(|path| path.contains("/run-index/"))
        .cloned()
        .collect()
}

/// The paths the index `reference` reaches.
fn reach(store: &mut MemoryStore, reference: &RunIndexRef) -> BTreeSet<String> {
    let mut history = HistoryReadContext::new(T, None);
    let root = read_root(store, "conn", reference, T, &mut history).unwrap();
    objects_of_root(reference, &root)
}

fn objects_of_root(reference: &RunIndexRef, root: &RunIndexRoot) -> BTreeSet<String> {
    std::iter::once(reference.path.clone())
        .chain(root.pages.iter().map(|page| page.path.clone()))
        .chain(
            root.segment_directory
                .iter()
                .map(|chunk| chunk.path.clone()),
        )
        .collect()
}

fn reachable(store: &mut MemoryStore) -> BTreeSet<String> {
    let reference = pointer_of(store).run_index.unwrap();
    reach(store, &reference)
}

/// A history with a dozen superseded generations, each stamped an hour after the last.
fn history_store() -> MemoryStore {
    let mut store = synthetic_history_store(RUNS);
    store.collects = true;
    assert!(
        stored_index_paths(&store).len() > 3 * reachable(&mut store).len(),
        "many generations are stored"
    );
    store
}

/// Every lookup of a sample of runs, through the pointer's index.
fn assert_lookups_are_right(store: &mut MemoryStore) {
    let pointer = pointer_of(store);
    for index in (0..RUNS).step_by(211) {
        let run = synthetic_run(index);
        assert!(
            find_run_terminal_outcome(store, "conn", &pointer, &run, T)
                .unwrap()
                .is_some(),
            "{run}"
        );
    }
    assert_eq!(
        find_run_terminal_outcome(store, "conn", &pointer, "fresh-run", T),
        Ok(None)
    );
}

#[test]
fn a_dry_run_counts_and_bytes_what_it_would_delete_and_deletes_nothing() {
    let mut store = history_store();
    let at = store.clock;
    let before = stored_index_paths(&store);
    let report = collect(&mut store, at, &options(10, false))
        .unwrap()
        .unwrap();
    assert!(!report.applied);
    assert_eq!(stored_index_paths(&store), before);
    assert!(store.deleted.is_empty());
    assert_eq!(report.listed_objects, before.len() as u64);
    assert_eq!(
        report.listed_bytes,
        before
            .iter()
            .map(|path| store.objects[path].bytes.len() as u64)
            .sum::<u64>()
    );
    assert_eq!(report.reachable_objects, reachable(&mut store).len() as u64);
    assert!(report.eligible_objects > 0 && report.eligible_bytes > 0);
    assert!(report.too_young_objects > 0 && report.too_young_bytes > 0);
    assert_eq!(report.deleted_objects, 0);
    assert_eq!(report.remaining_objects, report.eligible_objects);
    assert_eq!(
        report.reachable_objects + report.eligible_objects + report.too_young_objects,
        report.listed_objects
    );
}

#[test]
fn it_deletes_exactly_the_unreachable_objects_older_than_the_age() {
    let mut store = history_store();
    let keep = reachable(&mut store);
    let at = store.clock;
    let cutoff = at - ChronoDuration::hours(10);
    let expected: BTreeSet<String> = stored_index_paths(&store)
        .into_iter()
        .filter(|path| !keep.contains(path) && store.written_at[path] <= cutoff)
        .collect();
    let younger: BTreeSet<String> = stored_index_paths(&store)
        .into_iter()
        .filter(|path| !keep.contains(path) && store.written_at[path] > cutoff)
        .collect();
    assert!(!expected.is_empty() && !younger.is_empty());
    let report = collect(&mut store, at, &options(10, true))
        .unwrap()
        .unwrap();
    assert_eq!(report.deleted_objects, expected.len() as u64);
    assert_eq!(report.remaining_objects, 0);
    assert_eq!(
        store.deleted.iter().cloned().collect::<BTreeSet<_>>(),
        expected
    );
    let left = stored_index_paths(&store);
    assert_eq!(left, keep.union(&younger).cloned().collect());
    assert_lookups_are_right(&mut store);
    // Nothing is left to do for this age.
    let again = collect(&mut store, at, &options(10, true))
        .unwrap()
        .unwrap();
    assert_eq!(again.deleted_objects, 0);
}

#[test]
fn what_the_pointer_reaches_is_never_deleted_however_old() {
    let mut store = history_store();
    let keep = reachable(&mut store);
    // A week after the last write, everything is old.
    let at = store.clock + ChronoDuration::days(7);
    let report = collect(&mut store, at, &options(24, true))
        .unwrap()
        .unwrap();
    assert_eq!(report.too_young_objects, 0);
    assert_eq!(stored_index_paths(&store), keep);
    assert_eq!(report.reachable_objects, keep.len() as u64);
    assert_lookups_are_right(&mut store);
    // The index is still the one the claim reads three objects of.
    store.read_calls = 0;
    claim_run(
        &mut store,
        "conn",
        "fresh-run",
        "attempt",
        "owner",
        now(),
        lease_policy(),
        T,
    )
    .unwrap();
    assert_eq!(store.read_calls, 3);
}

#[test]
fn the_cap_bounds_one_run_and_running_again_continues() {
    let mut store = history_store();
    let keep = reachable(&mut store);
    let at = store.clock + ChronoDuration::days(7);
    let total = (stored_index_paths(&store).len() - keep.len()) as u64;
    let capped = CollectOptions {
        max_deletes: 25,
        ..options(24, true)
    };
    let (mut passes, mut deleted) = (0, 0);
    loop {
        let before = stored_index_paths(&store);
        let stamps: std::collections::BTreeMap<_, _> = before
            .iter()
            .map(|path| (path.clone(), store.written_at[path]))
            .collect();
        let report = collect(&mut store, at, &capped).unwrap().unwrap();
        assert!(report.deleted_objects <= 25, "{report:?}");
        passes += 1;
        deleted += report.deleted_objects;
        let after = stored_index_paths(&store);
        // A pass takes the oldest first: nothing it deleted is younger than what it left.
        let newest_deleted = before.difference(&after).map(|path| stamps[path]).max();
        let oldest_left = after
            .iter()
            .filter(|path| !keep.contains(*path))
            .map(|path| stamps[path])
            .min();
        if let (Some(deleted), Some(left)) = (newest_deleted, oldest_left) {
            assert!(deleted <= left);
        }
        if report.remaining_objects == 0 {
            break;
        }
        assert_eq!(report.deleted_objects, 25);
        assert_eq!(report.remaining_objects, total - deleted);
    }
    assert_eq!(deleted, total);
    assert_eq!(passes, total.div_ceil(25));
    assert_eq!(stored_index_paths(&store), keep);
}

#[test]
fn a_pointer_that_changes_between_the_listing_and_the_deletes_never_loses_a_reachable_object() {
    let store = history_store();
    let at = store.clock + ChronoDuration::days(7);
    // An older generation's root, unreachable now: its objects are candidates.
    let older = older_root_reference(&mut copy_store(&store));
    let older_objects = reach(&mut copy_store(&store), &older);
    let current_objects = reachable(&mut copy_store(&store));
    assert!(older_objects != current_objects);
    let before = stored_index_paths(&store);
    // The pointer is read at the start, again after the listing, and again before each batch of
    // deletions: it moves to the older reference on the third read.
    let mut racing = Racing::new(store);
    racing.move_on = (3, older.clone());
    let report = collect(&mut racing, at, &options(24, true))
        .unwrap()
        .unwrap();
    assert_eq!(report.reference_changes, 1, "{report:?}");
    assert!(report.deleted_objects > 0);
    let deleted: BTreeSet<_> = racing.inner.deleted.iter().cloned().collect();
    assert!(
        deleted.is_disjoint(&older_objects),
        "reachable by the new reference"
    );
    assert!(
        deleted.is_disjoint(&current_objects),
        "eligible only when it was reachable"
    );
    // What the moved pointer reaches is intact, and so is what it just left.
    let left = stored_index_paths(&racing.inner);
    assert!(older_objects.is_subset(&left) && current_objects.is_subset(&left));
    assert_eq!(left.len() + deleted.len(), before.len());
}

#[test]
fn a_reference_that_keeps_moving_stops_the_collection_before_any_deletion() {
    let store = history_store();
    let at = store.clock + ChronoDuration::days(7);
    let older = older_root_reference(&mut copy_store(&store));
    let current = pointer_of(&store).run_index.unwrap();
    let before = stored_index_paths(&store);
    let mut racing = Racing::new(store);
    racing.cycle = vec![older, current];
    assert_eq!(
        collect(&mut racing, at, &options(24, true)),
        Err(CommitError::ConcurrentModification)
    );
    assert_eq!(stored_index_paths(&racing.inner), before);
}

#[test]
fn it_refuses_a_pointer_that_predates_the_index_or_cannot_be_read() {
    let mut store = history_store();
    let before = stored_index_paths(&store);
    let at = store.clock + ChronoDuration::days(7);
    // Written back by `history index --remove`: version 8, no index. Everything is unreferenced
    // but the command must not guess.
    let mut pointer = pointer_of(&store);
    pointer.run_index = None;
    pointer.schema_version = POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE;
    put_pointer(&mut store, &pointer);
    assert_eq!(
        collect(&mut store, at, &options(24, true)),
        Err(CommitError::RunIndexUnavailable)
    );
    assert_eq!(stored_index_paths(&store), before);
    // An unreadable pointer.
    store.objects.get_mut(POINTER).unwrap().bytes = b"{not json".to_vec();
    assert_eq!(
        collect(&mut store, at, &options(24, true)),
        Err(CommitError::InvalidPointer)
    );
    assert_eq!(stored_index_paths(&store), before);
    // No pointer at all.
    store.objects.remove(POINTER);
    assert_eq!(collect(&mut store, at, &options(24, true)), Ok(None));
    assert_eq!(stored_index_paths(&store), before);
}

#[test]
fn a_current_root_that_cannot_be_read_fails_closed_and_deletes_nothing() {
    let mut store = history_store();
    let before = stored_index_paths(&store);
    let at = store.clock + ChronoDuration::days(7);
    let root = pointer_of(&store).run_index.unwrap().path;
    store.objects.get_mut(&root).unwrap().bytes = b"{}".to_vec();
    assert_eq!(
        collect(&mut store, at, &options(24, true)),
        Err(CommitError::InvalidPointer)
    );
    store.objects.remove(&root);
    assert_eq!(
        collect(&mut store, at, &options(24, true)),
        Err(CommitError::InvalidPointer)
    );
    assert_eq!(stored_index_paths(&store).len(), before.len() - 1);
    assert!(store.deleted.is_empty());
}

#[test]
fn the_age_never_goes_below_twice_the_claim_deadline_plus_the_lease() {
    let mut store = history_store();
    let at = store.clock;
    let floor = run_index_min_collect_age(LEASE_TTL);
    assert_eq!(floor, RUN_INDEX_CLAIM_DEADLINE * 2 + LEASE_TTL);
    let with_age = |min_age| CollectOptions {
        min_age,
        ..options(24, true)
    };
    assert_eq!(
        collect(&mut store, at, &with_age(floor - Duration::from_secs(1))),
        Err(CommitError::InvalidLeasePolicy)
    );
    assert!(collect(&mut store, at, &with_age(floor)).is_ok());
    // A longer lease raises the floor.
    let long_lease = CollectOptions {
        lease_ttl: Duration::from_secs(7200),
        min_age: Duration::from_secs(3600),
        ..options(24, true)
    };
    assert_eq!(
        collect(&mut store, at, &long_lease),
        Err(CommitError::InvalidLeasePolicy)
    );
    let no_deletes = CollectOptions {
        max_deletes: 0,
        ..options(24, true)
    };
    assert_eq!(
        collect(&mut store, at, &no_deletes),
        Err(CommitError::InvalidLeasePolicy)
    );
}

#[test]
fn objects_that_are_not_the_indexs_own_are_kept_and_a_failed_delete_does_not_stop_the_rest() {
    let mut store = history_store();
    let keep = reachable(&mut store);
    let at = store.clock + ChronoDuration::days(7);
    let stray = "connections/conn/run-index/notes.txt".to_owned();
    store.objects.insert(
        stray.clone(),
        VersionedObject {
            bytes: b"keep me".to_vec(),
            generation: 9_999,
        },
    );
    let victim = stored_index_paths(&store)
        .into_iter()
        .find(|path| !keep.contains(path) && *path != stray)
        .unwrap();
    store.fail_delete_of.insert(victim.clone());
    let report = collect(&mut store, at, &options(24, true))
        .unwrap()
        .unwrap();
    assert_eq!(report.unrecognized_objects, 1);
    assert_eq!((report.failed_objects, report.remaining_objects), (1, 0));
    let left = stored_index_paths(&store);
    assert!(left.contains(&stray) && left.contains(&victim));
    assert_eq!(left.len(), keep.len() + 2);
    // The next run, with the store healthy again, finishes.
    store.fail_delete_of.clear();
    let report = collect(&mut store, at, &options(24, true))
        .unwrap()
        .unwrap();
    assert_eq!((report.deleted_objects, report.failed_objects), (1, 0));
}

#[test]
fn a_reader_holding_an_older_reference_finds_its_objects_gone_and_walks_to_the_right_answer() {
    let mut store = history_store();
    // The pointer a claim read one generation earlier, still reading the old root.
    let held = {
        let older = older_root_reference(&mut copy_store(&store));
        let mut pointer = pointer_of(&store);
        let head = pointer.archive_head.clone().unwrap();
        // An index that covers the whole chain: generation N - 1 covers up to one segment less.
        assert!(older.covers_through_sequence < head.sequence);
        pointer.run_index = Some(older);
        pointer
    };
    let one_back = held.run_index.clone().unwrap();
    let one_back_objects = reach(&mut store, &one_back);
    let at = store.clock + ChronoDuration::days(7);
    collect(&mut store, at, &options(24, true)).unwrap();
    for path in one_back_objects.difference(&reachable(&mut store)) {
        assert!(!store.objects.contains_key(path), "{path}");
    }
    // Its reference is stale (it covers less than the head) and its objects are gone; the walk
    // over the intact archive chain answers, as it would with no index at all.
    let mut stale = held.clone();
    stale.archive_head = pointer_of(&store).archive_head;
    for index in (0..RUNS).step_by(307) {
        let run = synthetic_run(index);
        let found = find_run_terminal_outcome(&mut store, "conn", &stale, &run, T)
            .unwrap()
            .unwrap();
        assert!(found.path.contains(&run), "{run}");
    }
    assert_eq!(
        find_run_terminal_outcome(&mut store, "conn", &stale, "fresh-run", T),
        Ok(None)
    );
    // With a covering reference whose objects are gone the answer is the same.
    let mut covering = pointer_of(&store);
    let current = covering.run_index.clone().unwrap();
    let covering_objects = reach(&mut store, &current);
    for path in &covering_objects {
        store.objects.remove(path);
    }
    for index in (0..RUNS).step_by(307) {
        let run = synthetic_run(index);
        assert!(
            find_run_terminal_outcome(&mut store, "conn", &covering, &run, T)
                .unwrap()
                .is_some(),
            "{run}"
        );
    }
    assert_eq!(
        find_run_terminal_outcome(&mut store, "conn", &covering, "fresh-run", T),
        Ok(None)
    );
    // Fail closed: when the walk cannot finish either, there is no answer, never "absent".
    let head = covering.archive_head.clone().unwrap();
    store.objects.remove(&head.path);
    covering.run_index = Some(current);
    assert!(
        find_run_terminal_outcome(&mut store, "conn", &covering, "fresh-run", T).is_err(),
        "an unreadable chain with an unreadable index is an error"
    );
    assert!(
        claim_run(
            &mut store,
            "conn",
            "fresh-run",
            "attempt",
            "owner",
            now(),
            lease_policy(),
            T
        )
        .is_err()
    );
}

/// The reference to the root one generation before the pointer's, followed through `previous`.
fn older_root_reference(store: &mut MemoryStore) -> RunIndexRef {
    let current = pointer_of(store).run_index.unwrap();
    let mut history = HistoryReadContext::new(T, None);
    let root = read_root(store, "conn", &current, T, &mut history).unwrap();
    root.previous.unwrap()
}

fn copy_store(store: &MemoryStore) -> MemoryStore {
    MemoryStore {
        objects: store.objects.clone(),
        next_generation: store.next_generation,
        written_at: store.written_at.clone(),
        clock: store.clock,
        collects: store.collects,
        ..MemoryStore::default()
    }
}

/// A store whose pointer changes under the collector: on the read numbered `move_on.0` of the
/// pointer its index reference becomes `move_on.1`; with a `cycle`, every read of the pointer sets
/// the next reference of the cycle, so the reference never settles.
struct Racing {
    inner: MemoryStore,
    pointer_reads: usize,
    move_on: (usize, RunIndexRef),
    cycle: Vec<RunIndexRef>,
}

impl Racing {
    fn new(inner: MemoryStore) -> Self {
        let placeholder = pointer_of(&inner).run_index.unwrap();
        Self {
            inner,
            pointer_reads: 0,
            move_on: (0, placeholder),
            cycle: Vec::new(),
        }
    }
}

impl CommitControlPort for Racing {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        if path == POINTER {
            self.pointer_reads += 1;
            let target = if self.cycle.is_empty() {
                (self.move_on.0 == self.pointer_reads).then(|| self.move_on.1.clone())
            } else {
                Some(self.cycle[self.pointer_reads % self.cycle.len()].clone())
            };
            if let Some(reference) = target {
                let mut pointer = pointer_of(&self.inner);
                pointer.run_index = Some(reference);
                put_pointer(&mut self.inner, &pointer);
            }
        }
        self.inner.read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.inner.create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.inner.compare_and_swap(path, expected, bytes, timeout)
    }

    fn collects_objects(&self) -> bool {
        self.inner.collects_objects()
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        self.inner.list_objects(prefix, max_objects, timeout)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.inner
            .delete_object_generation(path, generation, timeout)
    }
}
