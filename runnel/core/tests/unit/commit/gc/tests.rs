use super::*;
use crate::commit::tests::*;
use crate::commit::*;

const POINTER: &str = "pipelines/conn/commit-pointer.json";
/// The budget of every control read in these tests. A history budget is monotonic wall time, so a
/// budget a loaded machine can spend makes the tests flaky; this one is long enough that no test
/// spends it. Deadlines are tested in `history_read.rs` and `run/tests.rs`, by a clock that jumps.
const T: std::time::Duration = std::time::Duration::from_secs(3600);
const DAY: std::time::Duration = std::time::Duration::from_secs(24 * 3600);

#[test]
fn the_test_budget_survives_a_stall_of_ten_minutes() {
    // These tests commit thousands of runs through an in-memory store. A history budget is monotonic
    // time, so a budget of a second makes them depend on how loaded the machine is. `T` must be a
    // budget no test can spend; deadlines are tested in `history_read.rs` and `run/tests.rs`.
    let mut history = HistoryReadContext::new(T, None);
    history.simulate_elapsed(std::time::Duration::from_secs(600));
    history.check().unwrap();
}

fn part(run: &str, index: usize) -> String {
    format!("staging/conn/{run}/attempt/stream-00000/part-{index:05}.avro")
}

fn listing(path: &str, hours_old: i64) -> StagedListing {
    StagedListing {
        path: path.into(),
        generation: 1,
        updated_at: now() - chrono::Duration::hours(hours_old),
        bytes: 1,
    }
}

fn garbage(store: &mut MemoryStore, listed: &[StagedListing]) -> Vec<String> {
    unreferenced_staging(store, "conn", listed, now(), DAY, T)
        .unwrap()
        .into_iter()
        .map(|object| object.path)
        .collect()
}

#[test]
fn only_old_unreferenced_staging_outside_the_active_attempt_is_garbage() {
    let mut store = MemoryStore::default();
    commit_for_test(
        &mut store,
        prepared("r1", "items", WriteMode::Append, &part("r1", 0)),
        T,
    )
    .unwrap();
    // An overwrite replaces the view; the first part stays in the history.
    commit_for_test(
        &mut store,
        prepared("r2", "items", WriteMode::Overwrite, &part("r2", 0)),
        T,
    )
    .unwrap();
    // A run in progress.
    claim_run(
        &mut store,
        "conn",
        "r4",
        "attempt",
        "owner",
        now(),
        lease_policy(),
        T,
    )
    .unwrap();
    let listed = [
        listing(&part("r1", 0), 48),
        listing(&part("r2", 0), 48),
        // A failed run's part, never published.
        listing(&part("r3", 0), 48),
        // The same, written an hour ago: too recent to be sure.
        listing(&part("r3", 1), 1),
        // The active attempt's part.
        listing(&part("r4", 0), 48),
        // Another pipeline's part.
        listing("staging/other/r9/attempt/stream-00000/part-00000.avro", 48),
        // Another pipeline whose destination prefix nests this one's staging path.
        listing(
            "staging/conn/staging/other/r9/attempt/stream-00000/part-00000.avro",
            48,
        ),
        // Not a staged part.
        listing("staging/conn/r3/attempt/notes.txt", 48),
        // A failed run's part staged under its stream's name, and a malformed name.
        listing(
            "staging/conn/r3/attempt/stream=sales.orders%20v2/part-00000.avro",
            48,
        ),
        listing("staging/conn/r3/attempt/stream=/part-00000.avro", 48),
        listing("staging/conn/r3/attempt/stream=a b/part-00000.avro", 48),
    ];
    assert_eq!(
        garbage(&mut store, &listed),
        [
            part("r3", 0),
            "staging/conn/r3/attempt/stream=sales.orders%20v2/part-00000.avro".to_owned()
        ]
    );
}

#[test]
fn a_part_a_migration_wrote_is_garbage_only_when_the_migration_is_complete_and_nothing_names_it() {
    let mut store = MemoryStore::default();
    let moved = |run: &str, index: usize| {
        format!("staging/conn/{run}/attempt/stream-00000/contract-3-part-{index:05}.avro")
    };
    // r1 was written before the migration and is named under its old name by the history; its
    // migrated part has the name that follows. r2's history names the migrated part itself.
    commit_for_test(
        &mut store,
        prepared("r1", "items", WriteMode::Append, &part("r1", 0)),
        T,
    )
    .unwrap();
    commit_for_test(
        &mut store,
        prepared("r2", "items", WriteMode::Append, &moved("r2", 0)),
        T,
    )
    .unwrap();
    let listed = [
        listing(&moved("r1", 0), 48),
        listing(&moved("r2", 0), 48),
        // Named by no record: left by a run that failed, or by a migration that stopped.
        listing(&moved("r3", 0), 48),
        // Not a part of a migration: the number is missing.
        listing(
            "staging/conn/r3/attempt/stream-00000/contract-3-part-.avro",
            48,
        ),
        listing(
            "staging/conn/r3/attempt/stream-00000/contract-x-part-00001.avro",
            48,
        ),
    ];
    // The version is not recorded: a part may be one the migration will publish.
    assert!(garbage(&mut store, &listed).is_empty());
    record_version(&mut store, "conn", 3, T).unwrap();
    assert_eq!(garbage(&mut store, &listed), [moved("r3", 0)]);
}

#[test]
fn an_old_unreferenced_csv_part_is_garbage_but_a_lookalike_is_not() {
    let mut store = MemoryStore::default();
    let csv = |run: &str, index: usize| {
        format!("staging/conn/{run}/attempt/stream-00000/part-{index:05}.csv")
    };
    commit_for_test(
        &mut store,
        prepared("r1", "items", WriteMode::Append, &csv("r1", 0)),
        T,
    )
    .unwrap();
    let listed = [
        // A failed run's CSV part, never published.
        listing(&csv("r3", 0), 48),
        // The same, written an hour ago: too recent to be sure.
        listing(&csv("r3", 1), 1),
        // No part number.
        listing("staging/conn/r3/attempt/stream-00000/part-.csv", 48),
        // A longer extension.
        listing("staging/conn/r3/attempt/stream-00000/part-00002.csvx", 48),
    ];
    assert_eq!(garbage(&mut store, &listed), [csv("r3", 0)]);
}

#[test]
fn a_part_referenced_only_by_archived_history_or_a_view_segment_is_kept() {
    let mut store = MemoryStore::default();
    // Overwrites: each replaces the view, so every earlier part is referenced only by the
    // history, which archiving moves out of the pointer.
    let runs = archive::INLINE_HISTORY_MAX + 20;
    for run in 0..runs {
        let name = format!("o{run:05}");
        commit_for_test(
            &mut store,
            prepared(&name, "items", WriteMode::Overwrite, &part(&name, 0)),
            T,
        )
        .unwrap();
    }
    let pointer: CommitPointer = serde_json::from_slice(&store.objects[POINTER].bytes).unwrap();
    assert!(pointer.archive_head.is_some(), "history was archived");
    assert!(!pointer.history.iter().any(|entry| entry.run_id == "o00000"));
    // Appends past the inline view bound move a view's objects into segments.
    for run in 0..(VIEW_INLINE_OBJECTS_MAX + 10) {
        let name = format!("a{run:05}");
        commit_for_test(
            &mut store,
            prepared(&name, "events", WriteMode::Append, &part(&name, 0)),
            T,
        )
        .unwrap();
    }
    let pointer: CommitPointer = serde_json::from_slice(&store.objects[POINTER].bytes).unwrap();
    assert!(
        !pointer.streams["events"].segments.is_empty(),
        "the view was segmented"
    );
    let listed = [
        listing(&part("o00000", 0), 48),
        listing(&part("a00000", 0), 48),
        listing(&part("never", 0), 48),
    ];
    assert_eq!(garbage(&mut store, &listed), [part("never", 0)]);
}

#[test]
fn a_missing_archive_segment_fails_the_whole_collection() {
    let mut store = MemoryStore::default();
    for run in 0..(archive::INLINE_HISTORY_MAX + 20) {
        let name = format!("o{run:05}");
        commit_for_test(
            &mut store,
            prepared(&name, "items", WriteMode::Overwrite, &part(&name, 0)),
            T,
        )
        .unwrap();
    }
    let segments = store
        .objects
        .keys()
        .filter(|path| path.contains("pointer-archive"))
        .cloned()
        .collect::<Vec<_>>();
    assert!(!segments.is_empty());
    for path in segments {
        store.objects.remove(&path);
    }
    assert!(
        unreferenced_staging(
            &mut store,
            "conn",
            &[listing(&part("o00000", 0), 48)],
            now(),
            DAY,
            T
        )
        .is_err()
    );
}

#[test]
fn without_a_commit_pointer_nothing_is_garbage() {
    let mut store = MemoryStore::default();
    assert!(garbage(&mut store, &[listing(&part("r1", 0), 48)]).is_empty());
}

#[test]
fn partitioned_parts_obey_history_active_attempt_and_age_protection() {
    let mut store = MemoryStore::default();
    let path = |run: &str, part: usize| {
        format!(
            "prefix/staging/conn/{run}/attempt/stream=items/partition_date=2024-02-29/part-{part:05}.parquet"
        )
    };
    for run in ["old", "current"] {
        commit_for_test(
            &mut store,
            prepared(run, "items", WriteMode::Overwrite, &path(run, 0)),
            T,
        )
        .unwrap();
    }
    claim_run(
        &mut store,
        "conn",
        "active",
        "attempt",
        "owner",
        now(),
        lease_policy(),
        T,
    )
    .unwrap();
    let listed = [
        listing(&path("old", 0), 48),
        listing(&path("current", 0), 48),
        listing(&path("active", 0), 48),
        listing(&path("abandoned", 0), 1),
        listing(&path("abandoned", 1), 48),
        listing(&path("abandoned", 100_000), 48),
    ];
    assert_eq!(
        garbage(&mut store, &listed),
        [path("abandoned", 1), path("abandoned", 100_000)]
    );
}

#[test]
fn malformed_partition_paths_and_other_pipelines_never_become_candidates() {
    let base = "staging/conn/run/attempt/stream=items";
    for suffix in [
        "partition_date=2023-02-29/part-00000.avro",
        "partition_date=0000-01-01/part-00000.avro",
        "partition_date=2024-2-29/part-00000.avro",
        "partition_date=2024-02-29/extra/part-00000.avro",
        "partition_date=2024-02-29/part-18446744073709551616.avro",
        "partition_date=2024-02-29/part-0000.avro",
        "partition_date=2024-02-29/part-000000.avro",
        "partition_date=2024-02-29/part-00000.json",
    ] {
        assert_eq!(
            staged_part_attempt(&format!("{base}/{suffix}"), "conn"),
            None
        );
    }
    assert_eq!(
        staged_part_attempt(
            "staging/conn/run/attempt/stream-000000/part-00000.avro",
            "conn"
        ),
        None
    );
    assert_eq!(
        staged_part_attempt(
            "staging/conn/staging/other/run/attempt/stream=items/partition_date=2024-02-29/part-00000.avro",
            "conn"
        ),
        None
    );
    assert_eq!(
        staged_part_attempt(
            "prefix/staging/conn/run/attempt/stream-100000/partition_date=2024-02-29/part-100000.avro",
            "conn"
        ),
        Some(("run", "attempt"))
    );
}

type Flag = std::sync::Arc<std::sync::atomic::AtomicBool>;

struct Signal(Flag);

impl crate::execution::CancellationPort for Signal {
    fn is_cancelled(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// A store that counts reads, can slow each one, and can raise a cancellation signal after a
/// given number of them: the call path of a real collection, with deterministic effects.
struct Probe {
    inner: MemoryStore,
    reads: usize,
    delay: std::time::Duration,
    cancel_after_reads: Option<usize>,
    cancelled: Flag,
}

impl Probe {
    fn new(inner: MemoryStore) -> Self {
        Self {
            inner,
            reads: 0,
            delay: std::time::Duration::ZERO,
            cancel_after_reads: None,
            cancelled: Flag::default(),
        }
    }
}

impl CommitControlPort for Probe {
    fn read(
        &mut self,
        path: &str,
        timeout: std::time::Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.reads += 1;
        std::thread::sleep(self.delay);
        let result = self.inner.read(path, timeout);
        if self.cancel_after_reads == Some(self.reads) {
            self.cancelled
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        result
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<u64, CommitError> {
        self.inner.create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<CasResult, CommitError> {
        self.inner
            .compare_and_swap(path, expected_generation, bytes, timeout)
    }
}

/// Several archive segments of overwrite history, built without a claim per run.
fn archived_store(runs: usize) -> MemoryStore {
    synthetic_history_store(runs)
}

fn archive_length(store: &MemoryStore) -> u64 {
    let pointer: CommitPointer = serde_json::from_slice(&store.objects[POINTER].bytes).unwrap();
    pointer.archive_head.map_or(0, |head| head.sequence)
}

fn run_with(
    probe: &mut Probe,
    listed: &[StagedListing],
    budget: std::time::Duration,
) -> Result<Vec<StagedListing>, CommitError> {
    let signal = Signal(probe.cancelled.clone());
    let mut history = HistoryReadContext::new(budget, Some(&signal));
    unreferenced_staging_with_history(
        probe,
        "conn",
        listed,
        now(),
        DAY,
        std::time::Duration::from_secs(60),
        &mut history,
    )
}

fn failure(result: Result<Vec<StagedListing>, CommitError>) -> HistoryReadFailure {
    match result {
        Err(CommitError::HistoryRead(diagnostic)) => diagnostic.failure,
        other => panic!("expected a history failure, got {other:?}"),
    }
}

const MINUTE: std::time::Duration = std::time::Duration::from_secs(60);

#[test]
fn the_traversal_stops_once_every_candidate_is_referenced() {
    let runs = archive::INLINE_HISTORY_MAX + 20;
    // The newest run's part sits in the inline history: the pointer read alone settles it.
    let mut probe = Probe::new(archived_store(runs));
    assert!(archive_length(&probe.inner) >= 1);
    let newest = synthetic_run(runs - 1);
    let found = run_with(&mut probe, &[listing(&part(&newest, 0), 48)], MINUTE).unwrap();
    assert!(found.is_empty());
    assert_eq!(probe.reads, 1, "pointer only, no archive segment");
    // Nothing old enough to consider: no history read beyond the pointer either.
    let mut probe = Probe::new(archived_store(runs));
    let found = run_with(&mut probe, &[listing(&part("never", 0), 1)], MINUTE).unwrap();
    assert!(found.is_empty());
    assert_eq!(probe.reads, 1);
    // The oldest part forces the whole chain, and is still found referenced.
    let mut probe = Probe::new(archived_store(runs));
    let chain = archive_length(&probe.inner);
    let found = run_with(
        &mut probe,
        &[listing(&part(&synthetic_run(0), 0), 48)],
        MINUTE,
    )
    .unwrap();
    assert!(found.is_empty());
    assert_eq!(probe.reads as u64, 1 + chain);
}

#[test]
fn a_deadline_spent_across_several_reads_fails_without_a_list() {
    let mut probe = Probe::new(archived_store(archive::INLINE_HISTORY_MAX * 3));
    let chain = archive_length(&probe.inner) as usize;
    assert!(chain >= 3);
    probe.delay = std::time::Duration::from_millis(40);
    // Each read is well inside the budget; together they are not.
    let result = run_with(
        &mut probe,
        &[
            listing(&part(&synthetic_run(0), 0), 48),
            listing(&part("never", 0), 48),
        ],
        std::time::Duration::from_millis(100),
    );
    assert_eq!(failure(result), HistoryReadFailure::DeadlineExceeded);
    assert!(probe.reads < 1 + chain, "the walk stopped early");
}

#[test]
fn cancellation_after_a_successful_read_phase_returns_no_candidates() {
    let listed = [
        listing(&part(&synthetic_run(0), 0), 48),
        listing(&part("never", 0), 48),
    ];
    // Cancelled right after the pointer read succeeded: nothing is proven unreferenced, and
    // no segment read starts.
    let mut probe = Probe::new(archived_store(archive::INLINE_HISTORY_MAX * 3));
    probe.cancel_after_reads = Some(1);
    assert_eq!(
        failure(run_with(&mut probe, &listed, MINUTE)),
        HistoryReadFailure::Cancelled
    );
    assert_eq!(probe.reads, 1);
    // Cancelled mid-walk, after one segment verified.
    let mut probe = Probe::new(archived_store(archive::INLINE_HISTORY_MAX * 3));
    probe.cancel_after_reads = Some(2);
    assert_eq!(
        failure(run_with(&mut probe, &listed, MINUTE)),
        HistoryReadFailure::Cancelled
    );
    assert_eq!(probe.reads, 2);
    // Already cancelled: not even the pointer is read.
    let mut probe = Probe::new(archived_store(archive::INLINE_HISTORY_MAX + 20));
    probe
        .cancelled
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        failure(run_with(&mut probe, &listed, MINUTE)),
        HistoryReadFailure::Cancelled
    );
    assert_eq!(probe.reads, 0);
}

#[test]
fn a_corrupt_segment_reached_by_the_walk_fails_instead_of_listing() {
    let mut store = archived_store(archive::INLINE_HISTORY_MAX + 20);
    let segment = store
        .objects
        .keys()
        .find(|path| path.contains("pointer-archive"))
        .cloned()
        .unwrap();
    store.objects.get_mut(&segment).unwrap().bytes.push(b' ');
    let mut probe = Probe::new(store);
    // The part is in the corrupt segment, so it can neither be called referenced nor not.
    assert_eq!(
        failure(run_with(
            &mut probe,
            &[listing(&part(&synthetic_run(0), 0), 48)],
            MINUTE,
        )),
        HistoryReadFailure::InvalidSegment
    );
}

/// A store whose `events` view lists `segments` view segments: the first holds the published
/// run's part, each other one a part `s<index>` that no history entry names.
fn segmented_store(segments: usize) -> MemoryStore {
    use crate::commit::view_segments::{
        POINTER_SCHEMA_VERSION_VIEW_SEGMENTS, ViewSegment, ViewSegmentRef, view_segment_path,
    };
    use sha2::Digest;
    let mut store = MemoryStore::default();
    commit_for_test(
        &mut store,
        prepared("a00000", "events", WriteMode::Append, &part("a00000", 0)),
        T,
    )
    .unwrap();
    let mut pointer: CommitPointer = serde_json::from_slice(&store.objects[POINTER].bytes).unwrap();
    let generation = store.objects[POINTER].generation;
    let view = pointer.streams.get_mut("events").unwrap();
    let moved = std::mem::take(&mut view.objects);
    for index in 0..segments {
        let objects = if index == 0 {
            moved.clone()
        } else {
            vec![object(&part(&format!("s{index:02}"), 0), 1)]
        };
        let count = objects.len() as u64;
        let bytes = serde_json::to_vec(&ViewSegment {
            schema_version: 1,
            pipeline_id: "conn".into(),
            stream: "events".into(),
            objects,
        })
        .unwrap();
        let sha256 = hex::encode(sha2::Sha256::digest(&bytes));
        let path = view_segment_path("conn", &sha256);
        let generation = store.create_immutable(&path, bytes.clone(), T).unwrap();
        view.segments.push(ViewSegmentRef {
            path,
            generation,
            sha256,
            bytes: bytes.len() as u64,
            objects: count,
        });
    }
    pointer.schema_version = POINTER_SCHEMA_VERSION_VIEW_SEGMENTS;
    store
        .compare_and_swap(
            POINTER,
            Some(generation),
            serde_json::to_vec(&pointer).unwrap(),
            T,
        )
        .unwrap();
    store
}

#[test]
fn cancellation_while_visiting_view_segments_returns_no_candidates() {
    // The oldest candidate is in the first view segment but a second one is never referenced, so
    // the walk cannot stop early and must read every segment of the view.
    let listed = [listing(&part("s03", 0), 48), listing(&part("never", 0), 48)];
    let segments = 4;
    let mut probe = Probe::new(segmented_store(segments));
    // Cancelled once the first segment was read: the next segment is never read and no list of
    // candidates comes back, so nothing can be deleted from an incomplete scan.
    probe.cancel_after_reads = Some(2);
    assert_eq!(
        failure(run_with(&mut probe, &listed, MINUTE)),
        HistoryReadFailure::Cancelled
    );
    assert_eq!(probe.reads, 2, "pointer and one view segment only");
    // Without the signal the same call reads the pointer and every view segment, and then the
    // archive chain (none here), and names exactly the unreferenced part.
    let mut probe = Probe::new(segmented_store(segments));
    let found = run_with(&mut probe, &listed, MINUTE).unwrap();
    assert_eq!(
        found
            .iter()
            .map(|object| object.path.as_str())
            .collect::<Vec<_>>(),
        [part("never", 0)]
    );
    // The closing read of the pointer confirms nothing was published during the walk.
    assert_eq!(probe.reads, 1 + segments + 1);
}

#[test]
fn a_deadline_spent_across_view_segment_reads_returns_no_candidates() {
    let listed = [listing(&part("s03", 0), 48), listing(&part("never", 0), 48)];
    let segments = 4;
    let mut probe = Probe::new(segmented_store(segments));
    probe.delay = std::time::Duration::from_millis(40);
    // Each read fits the budget; the pointer and the segments together do not.
    assert_eq!(
        failure(run_with(
            &mut probe,
            &listed,
            std::time::Duration::from_millis(100)
        )),
        HistoryReadFailure::DeadlineExceeded
    );
    assert!(probe.reads < 1 + segments, "the view walk stopped early");
}

#[test]
fn maintenance_version_reads_each_archive_segment_at_most_once() {
    let runs = archive::INLINE_HISTORY_MAX * 3;
    let mut store = archived_store(runs);
    let mut pointer = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    pointer.schema_version = pointer
        .schema_version
        .max(POINTER_SCHEMA_VERSION_MAINTENANCE);
    store.objects.get_mut(POINTER).unwrap().bytes = serde_json::to_vec(&pointer).unwrap();
    let chain = archive_length(&store);
    assert!(chain >= 2);
    let mut probe = Probe::new(store);
    let found = run_with(&mut probe, &[listing(&part("never", 0), 48)], MINUTE).unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(
        probe.reads as u64,
        1 + chain + 1,
        "pointer, one read per archive segment, and the closing pointer read"
    );

    let mut store = archived_store(runs);
    let mut pointer = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    pointer.schema_version = pointer
        .schema_version
        .max(POINTER_SCHEMA_VERSION_MAINTENANCE);
    store.objects.get_mut(POINTER).unwrap().bytes = serde_json::to_vec(&pointer).unwrap();
    let mut probe = Probe::new(store);
    let latest = synthetic_run(runs - 1);
    assert!(
        run_with(&mut probe, &[listing(&part(&latest, 0), 48)], MINUTE)
            .unwrap()
            .is_empty()
    );
    assert_eq!(probe.reads, 1, "inline reference avoids the archive");
}
