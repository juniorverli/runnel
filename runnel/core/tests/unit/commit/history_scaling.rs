//! How the cost of claiming a run grows with a connection's terminal history (P5).
//!
//! A claim must prove the run ID is not already terminal. A new ID is absent from the inline
//! window and from every archive segment. Without a run index, proving it reads the pointer and
//! then the whole chain, one segment after another (each segment names its parent, so the reads
//! cannot overlap). Through a current run index it reads the pointer, the index root and one page,
//! whatever the chain's length (`run_index`). The tests here pin the deterministic part of both
//! costs, the number of control reads, and `measure_claim_growth` prints the measurement the
//! operations guide cites; see `docs/operations/commit-history-claim-scaling.md`. Timings in this
//! module come from an in-memory store: they are CPU cost only, never provider latency.
use super::tests::*;
use super::*;
use crate::commit::{HistoryReadContext, claim_run_with_manifest_inputs_with_history};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

const T: Duration = Duration::from_secs(120);

/// A clock that only the test moves: each read of a store with a `pause` advances it by the pause,
/// so a budget is spent by counting reads and not by the runner's wall clock.
#[derive(Clone, Default)]
struct VirtualClock(Arc<AtomicU64>);

impl VirtualClock {
    fn advance(&self, by: Duration) {
        let nanos = u64::try_from(by.as_nanos()).unwrap();
        self.0.fetch_add(nanos, Ordering::SeqCst);
    }
}

impl crate::commit::history_read::MonotonicClock for VirtualClock {
    fn elapsed(&self) -> Duration {
        Duration::from_nanos(self.0.load(Ordering::SeqCst))
    }
}

/// Control reads and bytes returned by them, with an optional pause per read standing in for
/// round-trip latency. The pause moves `clock`; nothing sleeps.
struct Counting {
    inner: MemoryStore,
    reads: usize,
    bytes: usize,
    pause: Duration,
    clock: VirtualClock,
}

impl Counting {
    fn new(inner: MemoryStore) -> Self {
        Self {
            inner,
            reads: 0,
            bytes: 0,
            pause: Duration::ZERO,
            clock: VirtualClock::default(),
        }
    }

    fn reset(&mut self) {
        self.reads = 0;
        self.bytes = 0;
    }
}

impl CommitControlPort for Counting {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.reads += 1;
        self.clock.advance(self.pause);
        let read = self.inner.read(path, timeout)?;
        self.bytes += read.as_ref().map_or(0, |object| object.bytes.len());
        Ok(read)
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
        self.inner
            .compare_and_swap(path, expected_generation, bytes, timeout)
    }
}

fn pointer_of(store: &Counting) -> CommitPointer {
    decode_pointer(&store.inner.objects["connections/conn/commit-pointer.json"].bytes).unwrap()
}

/// A second store holding the same objects.
fn copy_of(store: &MemoryStore) -> MemoryStore {
    MemoryStore {
        objects: store.objects.clone(),
        next_generation: store.next_generation,
        ..MemoryStore::default()
    }
}

/// The same history as a writer before the run index left it: no index, so lookups walk.
fn walk_only(mut store: MemoryStore) -> MemoryStore {
    let path = "connections/conn/commit-pointer.json";
    let mut pointer = decode_pointer(&store.objects[path].bytes).unwrap();
    // The writer indexes every chain from its first segment.
    assert_eq!(pointer.run_index.is_some(), pointer.archive_head.is_some());
    if pointer.run_index.take().is_some() {
        pointer.schema_version = archive::POINTER_SCHEMA_VERSION_ARCHIVED;
    }
    store.objects.get_mut(path).unwrap().bytes = serde_json::to_vec(&pointer).unwrap();
    store
}

/// A claim of `run` whose history budget is `budget` of the store's virtual time.
fn claim_within(
    store: &mut Counting,
    run: &str,
    budget: Duration,
) -> Result<(u64, u64), CommitError> {
    let clock = store.clock.clone();
    let mut history = HistoryReadContext::with_clock(budget, None, &clock);
    claim_run_with_manifest_inputs_with_history(
        store,
        "conn",
        run,
        "attempt",
        "owner",
        now(),
        lease_policy(),
        T,
        test_manifest_inputs(vec!["items".into()]),
        &mut history,
    )
}

/// Control reads of a claim of `run`.
fn claim_reads(store: &mut Counting, run: &str) -> usize {
    store.reset();
    claim_run(
        store,
        "conn",
        run,
        "attempt",
        "owner",
        now(),
        lease_policy(),
        T,
    )
    .unwrap();
    store.reads
}

fn chain_length(store: &Counting) -> usize {
    pointer_of(store)
        .archive_head
        .map_or(0, |head| head.sequence as usize)
}

/// Reads the lookup of `run` makes: the pointer, then segments until the run's ref is found.
fn lookup_reads(store: &mut Counting, run: &str) -> (usize, bool) {
    store.reset();
    let pointer = decode_pointer(
        &store
            .read("connections/conn/commit-pointer.json", T)
            .unwrap()
            .unwrap()
            .bytes,
    )
    .unwrap();
    let found = find_run_terminal_outcome(store, "conn", &pointer, run, T)
        .unwrap()
        .is_some();
    (store.reads, found)
}

#[test]
fn a_fresh_claim_reads_the_pointer_and_the_whole_chain() {
    for runs in [100, 1_000, 3_000] {
        let mut store = Counting::new(walk_only(synthetic_history_store(runs)));
        let chain = chain_length(&store);
        // A segment holds about INLINE_TERMINAL_OUTCOMES_KEEP..MAX runs.
        assert!(
            chain.abs_diff(runs / archive::INLINE_TERMINAL_OUTCOMES_KEEP) <= 2,
            "{runs}: {chain}"
        );
        store.reset();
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
        assert_eq!(store.reads, 1 + chain, "{runs} runs");
    }
}

#[test]
fn a_hit_costs_its_distance_from_the_newest_history() {
    let runs = 3_000;
    let mut store = Counting::new(walk_only(synthetic_history_store(runs)));
    let chain = chain_length(&store);
    assert!(chain >= 15);
    // Newest run: inline window, the pointer read alone.
    assert_eq!(
        lookup_reads(&mut store, &synthetic_run(runs - 1)),
        (1, true)
    );
    // The oldest run is at the far end of the chain.
    assert_eq!(
        lookup_reads(&mut store, &synthetic_run(0)),
        (1 + chain, true)
    );
    // A run in the middle costs about half the chain.
    let (middle, found) = lookup_reads(&mut store, &synthetic_run(runs / 2));
    assert!(found);
    assert!(middle.abs_diff(1 + chain / 2) <= 2, "{middle} of {chain}");
}

#[test]
fn a_published_old_run_is_refused_but_an_orphan_manifest_is_not_proof() {
    let mut store = Counting::new(walk_only(synthetic_history_store(1_000)));
    // The oldest run is a real commit whose terminal record exists: claiming it again is refused
    // after the walk, however old it is.
    assert_eq!(
        claim_run(
            &mut store,
            "conn",
            &synthetic_run(0),
            "again",
            "owner",
            now(),
            lease_policy(),
            T
        ),
        Err(CommitError::RunAlreadyTerminal)
    );
    // A manifest object with no terminal outcome in the pointer's chain proves nothing: the run
    // never published, so its ID is still claimable.
    store.inner.objects.insert(
        "runs/conn/orphan-run.json".into(),
        VersionedObject {
            bytes: b"{}".to_vec(),
            generation: 77,
        },
    );
    store.reset();
    claim_run(
        &mut store,
        "conn",
        "orphan-run",
        "attempt",
        "owner",
        now(),
        lease_policy(),
        T,
    )
    .unwrap();
    assert_eq!(store.reads, 1 + chain_length(&store));
}

#[test]
fn a_chain_too_long_for_the_claim_budget_fails_closed_without_claiming() {
    let mut store = Counting::new(walk_only(synthetic_history_store(1_500)));
    assert!(chain_length(&store) >= 10);
    store.pause = Duration::from_millis(20);
    let before = store.inner.objects["connections/conn/commit-pointer.json"].generation;
    // Reads are quick one by one; the walk is not. The budget covers the whole claim.
    let result = claim_within(&mut store, "fresh-run", Duration::from_millis(100));
    assert!(matches!(
        result,
        Err(CommitError::HistoryRead(HistoryReadDiagnostic {
            failure: HistoryReadFailure::DeadlineExceeded,
            ..
        }))
    ));
    assert_eq!(
        store.inner.objects["connections/conn/commit-pointer.json"].generation, before,
        "no claim was written"
    );
}

#[test]
fn a_fresh_claim_through_the_index_reads_three_objects_at_any_history_length() {
    for runs in [1_000, 3_000, 6_000] {
        let mut store = Counting::new(synthetic_history_store(runs));
        assert!(chain_length(&store) > 0);
        // The pointer, the index root, one page.
        assert_eq!(claim_reads(&mut store, "fresh-run"), 3, "{runs} runs");
    }
}

#[test]
fn the_index_lets_a_claim_fit_the_budget_a_walk_exceeds() {
    let mut store = Counting::new(synthetic_history_store(1_500));
    assert!(chain_length(&store) >= 10);
    store.pause = Duration::from_millis(20);
    // The walk's 1 + S reads take longer than this budget; the index's 3 do not.
    store.reset();
    claim_within(&mut store, "fresh-run", Duration::from_millis(150)).unwrap();
    assert_eq!(store.reads, 3);
    // The same history, read as a walk, spends the budget: the walk's reads cost more virtual time.
    let mut walk = Counting::new(walk_only(synthetic_history_store(1_500)));
    walk.pause = Duration::from_millis(20);
    assert!(1 + chain_length(&walk) > 150 / 20);
    assert!(matches!(
        claim_within(&mut walk, "fresh-run", Duration::from_millis(150)),
        Err(CommitError::HistoryRead(HistoryReadDiagnostic {
            failure: HistoryReadFailure::DeadlineExceeded,
            ..
        }))
    ));
}

/// The scaling test of the run index: 10,000 terminal runs. A fresh claim through the index makes 3
/// reads, the walk 1 + S; the index answers every archived run as the walk does.
#[test]
fn ten_thousand_runs_keep_a_fresh_claim_at_three_reads_while_the_walk_grows() {
    let runs = 10_000;
    let indexed = synthetic_history_store(runs);
    let mut walked = Counting::new(walk_only(copy_of(&indexed)));
    let mut indexed = Counting::new(indexed);
    let chain = chain_length(&indexed);
    assert!(chain >= 70, "{chain}");
    assert_eq!(claim_reads(&mut indexed, "fresh-run"), 3);
    assert_eq!(claim_reads(&mut walked, "fresh-run"), 1 + chain);
    // Every 97th run, through the index and through the walk: the same newest terminal record.
    for index in (0..runs).step_by(97) {
        let run = synthetic_run(index);
        let pointer = pointer_of(&indexed);
        let through_index = find_run_terminal_outcome(&mut indexed, "conn", &pointer, &run, T)
            .unwrap()
            .unwrap();
        let pointer = pointer_of(&walked);
        let through_walk = find_run_terminal_outcome(&mut walked, "conn", &pointer, &run, T)
            .unwrap()
            .unwrap();
        assert_eq!(through_index, through_walk, "{run}");
    }
    // An archived run costs its page and the one segment that holds it, not its distance.
    let (oldest, found) = lookup_reads(&mut indexed, &synthetic_run(0));
    assert!(found);
    assert_eq!(oldest, 5, "pointer, root, page, directory chunk, segment");
    assert_eq!(
        lookup_reads(&mut walked, &synthetic_run(0)),
        (1 + chain, true)
    );
}

/// `cargo test -p runnel-core --lib commit::history_scaling::measure_claim_growth -- --ignored --nocapture`
///
/// Prints, per history size, the deterministic read counts and the in-memory CPU time of a fresh
/// claim and of lookups that hit. Set `RTT_MS` (a list such as `25,50,100`) to change the
/// assumed round trips used for the modeled sequential latency column, and `RUNS` (a list such as
/// `10000,50000`) to change the history sizes. `index stored KiB` is every index object stored
/// without collection; `collected stored KiB` is the same history written with the automatic
/// collection of the generation two back (one batch an hour apart).
#[test]
#[ignore = "measurement, run by hand"]
fn measure_claim_growth() {
    let rtts: Vec<u64> = std::env::var("RTT_MS")
        .unwrap_or_else(|_| "25,50,100".into())
        .split(',')
        .map(|ms| ms.trim().parse().unwrap())
        .collect();
    let sizes: Vec<usize> = std::env::var("RUNS")
        .unwrap_or_else(|_| "1,1000,10000,50000,100000".into())
        .split(',')
        .map(|runs| runs.trim().parse().unwrap())
        .collect();
    println!(
        "| runs | segments | pointer KiB | chain MiB | index KiB | index stored KiB | collected stored KiB | build s | indexed fresh claim reads | indexed fresh cpu ms | indexed hit oldest reads | fresh claim reads | fresh cpu ms | hit newest reads | hit middle reads | hit oldest reads | hit oldest cpu ms |{}",
        rtts.iter()
            .map(|rtt| format!(" modeled fresh s @{rtt}ms |"))
            .collect::<String>()
    );
    println!("|{}", "---|".repeat(17 + rtts.len()));
    for runs in sizes {
        let built = Instant::now();
        let history = synthetic_history_store(runs);
        let build = built.elapsed();
        // Every index object stored, superseded ones included, and the index the pointer reaches.
        let index_bytes: usize = history
            .objects
            .iter()
            .filter(|(path, _)| path.contains("/run-index/"))
            .map(|(_, object)| object.bytes.len())
            .sum();
        let collected_bytes: usize = synthetic_history_store_with(runs, true)
            .objects
            .iter()
            .filter(|(path, _)| path.contains("/run-index/"))
            .map(|(_, object)| object.bytes.len())
            .sum();
        let reachable_bytes =
            decode_pointer(&history.objects["connections/conn/commit-pointer.json"].bytes)
                .unwrap()
                .run_index
                .map_or(0, |index| {
                    let root: RunIndexRoot =
                        serde_json::from_slice(&history.objects[&index.path].bytes).unwrap();
                    index.bytes
                        + root.pages.iter().map(|page| page.bytes).sum::<u64>()
                        + root
                            .segment_directory
                            .iter()
                            .map(|chunk| chunk.bytes)
                            .sum::<u64>()
                });
        let indexed_store = copy_of(&history);
        let mut store = Counting::new(if runs > 1 {
            walk_only(history)
        } else {
            history
        });
        let (indexed_reads, indexed_cpu, indexed_oldest) = {
            let mut indexed = Counting::new(indexed_store);
            let (oldest, _) = lookup_reads(&mut indexed, &synthetic_run(0));
            let started = Instant::now();
            let reads = claim_reads(&mut indexed, "fresh-run");
            (reads, started.elapsed(), oldest)
        };
        let chain = chain_length(&store);
        let pointer_kib = store.inner.objects["connections/conn/commit-pointer.json"]
            .bytes
            .len()
            / 1024;
        let chain_bytes: usize = store
            .inner
            .objects
            .iter()
            .filter(|(path, _)| path.contains("pointer-archive"))
            .map(|(_, object)| object.bytes.len())
            .sum();
        let (newest, _) = lookup_reads(&mut store, &synthetic_run(runs - 1));
        let (middle, _) = lookup_reads(&mut store, &synthetic_run(runs / 2));
        let started = Instant::now();
        let (oldest, found) = lookup_reads(&mut store, &synthetic_run(0));
        let oldest_cpu = started.elapsed();
        assert!(found);
        store.reset();
        let started = Instant::now();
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
        let fresh_cpu = started.elapsed();
        let reads = store.reads;
        println!(
            "| {runs} | {chain} | {pointer_kib} | {:.1} | {} | {} | {} | {:.1} | {indexed_reads} | {} | {indexed_oldest} | {reads} | {} | {newest} | {middle} | {oldest} | {} |{}",
            chain_bytes as f64 / 1048576.0,
            reachable_bytes / 1024,
            index_bytes / 1024,
            collected_bytes / 1024,
            build.as_secs_f64(),
            indexed_cpu.as_millis(),
            fresh_cpu.as_millis(),
            oldest_cpu.as_millis(),
            rtts.iter()
                .map(|rtt| format!(" {:.1} |", reads as f64 * *rtt as f64 / 1000.0))
                .collect::<String>()
        );
    }
}

/// A store shared by a collector and readers on different threads; each control operation takes
/// the lock, so they interleave between operations, as separate clients of one bucket do.
#[derive(Clone)]
struct Shared(std::sync::Arc<std::sync::Mutex<MemoryStore>>);

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, MemoryStore> {
        self.0.lock().unwrap()
    }
}

impl CommitControlPort for Shared {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.lock().read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.lock().create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.lock()
            .compare_and_swap(path, expected_generation, bytes, timeout)
    }

    fn collects_objects(&self) -> bool {
        self.lock().collects_objects()
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        self.lock().list_objects(prefix, max_objects, timeout)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.lock()
            .delete_object_generation(path, generation, timeout)
    }
}

/// Every run-index object stored, and their bytes.
fn index_objects(store: &MemoryStore) -> (usize, usize) {
    store
        .objects
        .iter()
        .filter(|(path, _)| path.contains("/run-index/"))
        .fold((0, 0), |(count, bytes), (_, object)| {
            (count + 1, bytes + object.bytes.len())
        })
}

/// The runs a reader samples: about `SAMPLED_RUNS` of them, spread over the whole history.
const SAMPLED_RUNS: usize = 200;

/// `RUNS=100000 cargo test --release -p runnel-core --lib commit::history_scaling::measure_index_collection -- --ignored --nocapture`
///
/// Builds a history written without collection (every superseded generation stored), then prints
/// the object counts and bytes before and after, the time of the collector's dry run and of its
/// deletion, and whether two readers on other threads (one on the current pointer, one holding the
/// reference of the generation before it) found every sampled committed run while the collector
/// deleted. Use `/usr/bin/time -l` for the process's peak memory, which includes the history.
#[test]
#[ignore = "measurement, run by hand"]
fn measure_index_collection() {
    use super::run_index::{CollectOptions, collect_run_index, read_root};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let runs: usize = std::env::var("RUNS")
        .unwrap_or_else(|_| "100000".into())
        .parse()
        .unwrap();
    let built = Instant::now();
    let mut store = synthetic_history_store(runs);
    let build = built.elapsed();
    store.collects = true;
    let (objects_before, bytes_before) = index_objects(&store);
    let pointer =
        decode_pointer(&store.objects["connections/conn/commit-pointer.json"].bytes).unwrap();
    let current = pointer.run_index.clone().unwrap();
    let held = {
        let mut history = HistoryReadContext::new(T, None);
        read_root(&mut store, "conn", &current, T, &mut history)
            .unwrap()
            .previous
            .unwrap()
    };
    let mut stale = pointer.clone();
    stale.run_index = Some(held);
    let at = store.clock + chrono::Duration::days(7);
    let options = |apply| CollectOptions {
        min_age: Duration::from_secs(24 * 3600),
        lease_ttl: Duration::from_secs(30),
        apply,
        max_deletes: usize::MAX,
        max_listed: usize::MAX,
    };
    let shared = Shared(std::sync::Arc::new(std::sync::Mutex::new(store)));
    let step = (runs / SAMPLED_RUNS).max(1);
    let sample: Vec<String> = (0..runs).step_by(step).map(synthetic_run).collect();
    let started = Instant::now();
    let dry = collect_run_index(
        &mut shared.clone(),
        "conn",
        &options(false),
        at,
        T,
        &mut HistoryReadContext::new(T, None),
    )
    .unwrap()
    .unwrap();
    let dry_run = started.elapsed();
    let done = AtomicBool::new(false);
    let (lookups, misses) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let (applied, apply_time) = std::thread::scope(|scope| {
        for (reference, every) in [(pointer.clone(), 1), (stale.clone(), 10)] {
            let (reader, sample, done) = (shared.clone(), &sample, &done);
            let (lookups, misses) = (&lookups, &misses);
            scope.spawn(move || {
                let mut reader = reader;
                let mut round = 0;
                // At least one full pass, and passes until the collector has finished.
                while round == 0 || !done.load(Ordering::SeqCst) {
                    for run in sample.iter().step_by(every) {
                        let found =
                            find_run_terminal_outcome(&mut reader, "conn", &reference, run, T);
                        lookups.fetch_add(1, Ordering::SeqCst);
                        if !matches!(found, Ok(Some(_))) {
                            misses.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                    round += 1;
                }
            });
        }
        let started = Instant::now();
        let report = collect_run_index(
            &mut shared.clone(),
            "conn",
            &options(true),
            at,
            T,
            &mut HistoryReadContext::new(T, None),
        )
        .unwrap()
        .unwrap();
        let elapsed = started.elapsed();
        done.store(true, Ordering::SeqCst);
        (report, elapsed)
    });
    let mut store = shared.lock();
    let (objects_after, bytes_after) = index_objects(&store);
    let mut reach = HistoryReadContext::new(T, None);
    let reachable = {
        let root = read_root(&mut *store, "conn", &current, T, &mut reach).unwrap();
        1 + root.pages.len() + root.segment_directory.len()
    };
    println!(
        "| runs | build s | stored objects before | stored KiB before | reachable objects | dry run listed | dry run eligible | dry run s | deleted | failed | remaining | apply s | stored objects after | stored KiB after | lookups during collection | lookups missed |"
    );
    println!(
        "| {runs} | {:.1} | {objects_before} | {} | {reachable} | {} | {} | {:.2} | {} | {} | {} | {:.2} | {objects_after} | {} | {} | {} |",
        build.as_secs_f64(),
        bytes_before / 1024,
        dry.listed_objects,
        dry.eligible_objects,
        dry_run.as_secs_f64(),
        applied.deleted_objects,
        applied.failed_objects,
        applied.remaining_objects,
        apply_time.as_secs_f64(),
        bytes_after / 1024,
        lookups.load(Ordering::SeqCst),
        misses.load(Ordering::SeqCst),
    );
    assert_eq!(misses.load(Ordering::SeqCst), 0, "a reader lost a run");
    assert_eq!(objects_after, reachable);
    // Every sampled run is still found through the pointer after the collection.
    for run in &sample {
        assert!(
            matches!(
                find_run_terminal_outcome(&mut *store, "conn", &pointer, run, T),
                Ok(Some(_))
            ),
            "{run}"
        );
    }
}
