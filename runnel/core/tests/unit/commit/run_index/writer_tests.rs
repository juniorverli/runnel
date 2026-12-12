//! The run index writer and its operator repair: the archive writer extends the index in the CAS
//! that adds a segment, a crash before that CAS leaves only unreachable objects, and the repair
//! and removal commands are fenced by the pointer generation.
use super::tests::{index_chain, pointer_of, put_pointer};
use super::*;
use crate::commit::tests::*;
use crate::commit::{
    CasResult, HistoryReadContext, POINTER_SCHEMA_VERSION_ARCHIVED,
    POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE, TerminalStatus, VersionedObject,
    archive_overflow, decode_pointer, find_run_terminal_outcome, finish_failed_run,
};
use std::time::Duration;

const T: Duration = Duration::from_secs(60);

/// Claim and fail `runs` new runs, as real runs end, archiving whenever the window overflows.
fn fail_runs(store: &mut MemoryStore, prefix: &str, runs: usize) {
    for index in 0..runs {
        let run = format!("{prefix}-{index}");
        let (_, fence) =
            claim_run(store, "conn", &run, "a", "owner", now(), lease_policy(), T).expect("claim");
        finish_failed_run(
            store,
            "conn",
            &run,
            "a",
            "owner",
            fence,
            now(),
            TerminalStatus::Failed,
            Some("execution_failed"),
            T,
        )
        .unwrap();
    }
}

fn head_sequence(store: &MemoryStore) -> u64 {
    pointer_of(store)
        .archive_head
        .map_or(0, |head| head.sequence)
}

/// The same chain without its index, as a writer before the index left it.
fn strip_index(store: &mut MemoryStore) {
    let mut pointer = pointer_of(store);
    pointer.run_index = None;
    pointer.schema_version = POINTER_SCHEMA_VERSION_ARCHIVED;
    put_pointer(store, &pointer);
}

fn fresh_claim_reads(store: &mut MemoryStore) -> usize {
    store.read_calls = 0;
    claim_run(
        store,
        "conn",
        "fresh-run",
        "a",
        "owner",
        now(),
        lease_policy(),
        T,
    )
    .unwrap();
    store.read_calls
}

/// Two indexes with the same pages, directory and head: only a root the writer extended records
/// the root before it, so that field is the one difference allowed.
fn assert_same_index(store: &mut MemoryStore, left: &RunIndexRef, right: &RunIndexRef) {
    let mut history = HistoryReadContext::new(T, None);
    let mut left = read_root(store, "conn", left, T, &mut history).unwrap();
    let mut right = read_root(store, "conn", right, T, &mut history).unwrap();
    left.previous = None;
    right.previous = None;
    assert_eq!(left, right);
}

#[test]
fn the_writer_extends_the_index_in_the_cas_that_adds_each_segment() {
    let mut store = MemoryStore::default();
    let mut covered = Vec::new();
    for batch in 0..5 {
        fail_runs(&mut store, &format!("batch{batch}"), 130);
        let pointer = pointer_of(&store);
        if let (Some(head), Some(index)) = (&pointer.archive_head, &pointer.run_index) {
            assert_eq!(index.covers_through_sequence, head.sequence);
            covered.push(head.sequence);
        }
    }
    assert!(covered.len() >= 3 && covered.windows(2).all(|pair| pair[0] < pair[1]));
    // Extended batch by batch, the index is the one a single walk of the chain builds.
    let extended = pointer_of(&store).run_index.unwrap();
    let rebuilt = index_chain(&mut store);
    assert_same_index(&mut store, &rebuilt, &extended);
    for batch in 0..5 {
        let run = format!("batch{batch}-0");
        let pointer = pointer_of(&store);
        assert!(
            find_run_terminal_outcome(&mut store, "conn", &pointer, &run, T)
                .unwrap()
                .is_some(),
            "{run}"
        );
    }
}

#[test]
fn an_archive_batch_writes_its_segment_the_pages_it_touched_the_directory_and_the_root() {
    let mut store = MemoryStore::default();
    fail_runs(&mut store, "first", 300);
    assert_eq!(head_sequence(&store), 1);
    let mut pointer = pointer_of(&store);
    let objects = store.objects.len();
    for index in 0..200 {
        pointer.terminal_outcomes.push(ObjectRef {
            path: format!("outcomes/conn/extra-{index}/a.json"),
            generation: 1,
            sha256: "a".repeat(64),
            bytes: 10,
            records: 0,
        });
    }
    store.create_calls = 0;
    store.read_calls = 0;
    archive_overflow(&mut store, "conn", &mut pointer, T).unwrap();
    // One segment, 16 pages (a batch of this size touches them all), one directory chunk, the root.
    assert_eq!(store.create_calls, 1 + 16 + 1 + 1);
    assert_eq!(store.objects.len(), objects + 19);
    // To merge, the root, the 16 pages and the partial directory chunk it extends.
    assert_eq!(store.read_calls, 1 + 16 + 1);
    assert_eq!(
        pointer.run_index.unwrap().covers_through_sequence,
        pointer.archive_head.unwrap().sequence
    );
}

#[test]
fn a_crash_between_writing_the_index_and_the_cas_leaves_the_old_pointer_working() {
    let mut store = MemoryStore::default();
    fail_runs(&mut store, "old", 300);
    let before = store.objects["connections/conn/commit-pointer.json"].clone();
    let mut candidate = pointer_of(&store);
    for index in 0..200 {
        candidate.terminal_outcomes.push(ObjectRef {
            path: format!("outcomes/conn/late-{index}/a.json"),
            generation: 1,
            sha256: "a".repeat(64),
            bytes: 10,
            records: 0,
        });
    }
    let retry = candidate.clone();
    // The writer stores the segment and the new index, then the instance stops before its CAS.
    archive_overflow(&mut store, "conn", &mut candidate, T).unwrap();
    let crashed = candidate.run_index.clone().unwrap();
    assert!(store.objects.contains_key(&crashed.path));
    assert_eq!(
        store.objects["connections/conn/commit-pointer.json"], before,
        "nothing reachable changed"
    );
    // The old pointer and its index still answer: the new objects are unreachable orphans.
    assert_eq!(fresh_claim_reads(&mut store), 3);
    let pointer = pointer_of(&store);
    assert!(
        find_run_terminal_outcome(&mut store, "conn", &pointer, "old-0", T)
            .unwrap()
            .is_some()
    );
    // A retry of the same batch on the old pointer adopts the identical objects and lands.
    let mut store = MemoryStore {
        objects: store.objects.clone(),
        next_generation: store.next_generation,
        ..MemoryStore::default()
    };
    store
        .objects
        .insert("connections/conn/commit-pointer.json".into(), before);
    let objects = store.objects.len();
    let mut retried = retry;
    archive_overflow(&mut store, "conn", &mut retried, T).unwrap();
    assert_eq!(store.objects.len(), objects, "every object was adopted");
    assert_eq!(retried.run_index, Some(crashed));
    put_pointer(&mut store, &retried);
    assert!(
        find_run_terminal_outcome(&mut store, "conn", &retried, "late-0", T)
            .unwrap()
            .is_some()
    );
}

#[test]
fn the_writer_drops_a_corrupt_index_and_fails_on_a_store_failure() {
    let mut store = MemoryStore::default();
    fail_runs(&mut store, "first", 300);
    let index = pointer_of(&store).run_index.unwrap();
    // A store failure while reading the index fails the write, as a failed segment write does.
    let mut failing = MemoryStore {
        objects: store.objects.clone(),
        next_generation: store.next_generation,
        ..MemoryStore::default()
    };
    let mut candidate = pointer_of(&failing);
    for index in 0..200 {
        candidate.terminal_outcomes.push(ObjectRef {
            path: format!("outcomes/conn/more-{index}/a.json"),
            generation: 1,
            sha256: "a".repeat(64),
            bytes: 10,
            records: 0,
        });
    }
    let mut copy = candidate.clone();
    failing.fail_read_on = Some(1);
    assert!(archive_overflow(&mut failing, "conn", &mut copy, T).is_err());
    // A root that fails its digest is dropped: the pointer then has no index and lookups walk.
    store.objects.get_mut(&index.path).unwrap().bytes.push(b' ');
    archive_overflow(&mut store, "conn", &mut candidate, T).unwrap();
    assert_eq!(candidate.run_index, None);
    assert_eq!(
        candidate.schema_version,
        crate::commit::POINTER_SCHEMA_VERSION_RUN_INDEX
    );
    put_pointer(&mut store, &candidate);
    assert_eq!(fresh_claim_reads(&mut store), 1 + 2);
}

/// What another writer does to the store.
type Race = Box<dyn FnOnce(&mut MemoryStore) + Send>;

/// A control store that lets another writer act just before the first pointer CAS.
struct Racing {
    inner: MemoryStore,
    race: Option<Race>,
}

impl CommitControlPort for Racing {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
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
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        if let Some(race) = self.race.take() {
            race(&mut self.inner);
        }
        self.inner
            .compare_and_swap(path, expected_generation, bytes, timeout)
    }
}

#[test]
fn the_repair_indexes_a_chain_written_before_the_index_in_one_walk() {
    let mut store = synthetic_history_store(3_000);
    let indexed = pointer_of(&store).run_index.unwrap();
    strip_index(&mut store);
    let chain = head_sequence(&store);
    let walk = fresh_claim_reads(&mut MemoryStore {
        objects: store.objects.clone(),
        next_generation: store.next_generation,
        ..MemoryStore::default()
    });
    assert_eq!(walk, 1 + chain as usize);
    let mut history = HistoryReadContext::new(T, None);
    let report = index_run_history(&mut store, "conn", T, &mut history)
        .unwrap()
        .unwrap();
    assert_eq!(report.status, RunIndexStatus::Indexed);
    assert_eq!(report.segments_verified, chain);
    assert_eq!(report.covers_through_sequence, Some(chain));
    assert_eq!(
        report.pointer_schema_version,
        POINTER_SCHEMA_VERSION_RUN_INDEX
    );
    // The same index the writer would have built.
    let repaired = pointer_of(&store).run_index.unwrap();
    assert_same_index(&mut store, &repaired, &indexed);
    assert_eq!(
        store.objects["connections/conn/commit-pointer.json"].generation,
        report.pointer_generation
    );
    // Run again, it finds the index current and writes nothing.
    let generation = report.pointer_generation;
    let mut history = HistoryReadContext::new(T, None);
    let again = index_run_history(&mut store, "conn", T, &mut history)
        .unwrap()
        .unwrap();
    assert_eq!(again.status, RunIndexStatus::Current);
    assert_eq!(again.segments_verified, 0);
    assert_eq!(again.pointer_generation, generation);
    assert_eq!(fresh_claim_reads(&mut store), 3);
}

#[test]
fn the_repair_that_loses_its_swap_reads_only_the_segments_added_since() {
    let mut store = synthetic_history_store(1_000);
    strip_index(&mut store);
    let chain = head_sequence(&store);
    let mut racing = Racing {
        inner: store,
        // A run archives a new segment while the repair walks: the writer adds no index to a
        // chain without one.
        race: Some(Box::new(|store: &mut MemoryStore| {
            fail_runs(store, "racer", 140);
        })),
    };
    let mut history = HistoryReadContext::new(T, None);
    let report = index_run_history(&mut racing, "conn", T, &mut history)
        .unwrap()
        .unwrap();
    let head = head_sequence(&racing.inner);
    assert!(head > chain);
    assert_eq!(report.status, RunIndexStatus::Indexed);
    assert_eq!(report.covers_through_sequence, Some(head));
    assert_eq!(report.segments_verified, head, "every segment read once");
    let mut store = racing.inner;
    let pointer = pointer_of(&store);
    assert!(
        find_run_terminal_outcome(&mut store, "conn", &pointer, "racer-0", T)
            .unwrap()
            .is_some()
    );
    assert_eq!(fresh_claim_reads(&mut store), 3);
}

#[test]
fn the_repair_and_the_removal_refuse_a_connection_a_run_holds() {
    let mut store = synthetic_history_store(1_000);
    strip_index(&mut store);
    claim_run(
        &mut store,
        "conn",
        "holder",
        "a",
        "owner",
        now(),
        lease_policy(),
        T,
    )
    .unwrap();
    let before = store.objects["connections/conn/commit-pointer.json"].clone();
    let mut history = HistoryReadContext::new(T, None);
    assert_eq!(
        index_run_history(&mut store, "conn", T, &mut history),
        Err(CommitError::LeaseAlreadyHeld)
    );
    assert_eq!(
        remove_run_index(&mut store, "conn", T, &mut history),
        Err(CommitError::LeaseAlreadyHeld)
    );
    assert_eq!(
        store.objects["connections/conn/commit-pointer.json"],
        before
    );
    let mut empty = MemoryStore::default();
    assert_eq!(
        index_run_history(&mut empty, "conn", T, &mut history),
        Ok(None)
    );
    assert_eq!(
        remove_run_index(&mut empty, "conn", T, &mut history),
        Ok(None)
    );
}

#[test]
fn removal_writes_the_pointer_back_at_version_8_and_the_repair_restores_the_index() {
    let mut store = synthetic_history_store(1_000);
    let mut history = HistoryReadContext::new(T, None);
    let report = remove_run_index(&mut store, "conn", T, &mut history)
        .unwrap()
        .unwrap();
    assert_eq!(report.status, RunIndexStatus::Removed);
    let pointer = pointer_of(&store);
    assert_eq!(pointer.run_index, None);
    assert_eq!(
        pointer.schema_version,
        POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE
    );
    // The release before the index reads it again.
    assert!(pointer.schema_version_valid_through(POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE));
    assert!(decode_pointer(&serde_json::to_vec(&pointer).unwrap()).is_ok());
    let again = remove_run_index(&mut store, "conn", T, &mut history)
        .unwrap()
        .unwrap();
    assert_eq!(again.status, RunIndexStatus::NotIndexed);
    assert_eq!(again.pointer_generation, report.pointer_generation);
    // Without the index, claims walk; the writer adds none to the chain.
    fail_runs(&mut store, "after", 140);
    assert_eq!(pointer_of(&store).run_index, None);
    let chain = head_sequence(&store) as usize;
    assert!(chain > 0);
    let mut copy = MemoryStore {
        objects: store.objects.clone(),
        next_generation: store.next_generation,
        ..MemoryStore::default()
    };
    assert_eq!(fresh_claim_reads(&mut copy), 1 + chain);
    let mut history = HistoryReadContext::new(T, None);
    let restored = index_run_history(&mut store, "conn", T, &mut history)
        .unwrap()
        .unwrap();
    assert_eq!(restored.status, RunIndexStatus::Indexed);
    assert_eq!(
        pointer_of(&store).schema_version,
        POINTER_SCHEMA_VERSION_RUN_INDEX
    );
    assert_eq!(fresh_claim_reads(&mut store), 3);
}

#[test]
fn a_pointer_without_a_chain_has_nothing_to_index() {
    let mut store = MemoryStore::default();
    fail_runs(&mut store, "few", 3);
    let mut history = HistoryReadContext::new(T, None);
    let report = index_run_history(&mut store, "conn", T, &mut history)
        .unwrap()
        .unwrap();
    assert_eq!(report.status, RunIndexStatus::NotArchived);
    assert_eq!(report.head_sequence, None);
}
