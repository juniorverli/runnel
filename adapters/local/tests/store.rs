//! The local store against the shared store contract, and against what only a directory shared by
//! processes can break: racing writers, a crashed lock holder, leftovers, torn files.
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use runnel_core::commit::store_contract;
use runnel_core::commit::{CasResult, CommitControlPort, CommitError, MAX_POINTER_BYTES};
use runnel_core::execution::ObjectPort;
use runnel_local::{LocalObjectStore, MAX_OBJECT_NAME_BYTES};

const TIMEOUT: Duration = Duration::from_secs(30);
const CHILD_ENV: &str = "RUNNEL_LOCAL_TEST_CHILD";
const ROOT_ENV: &str = "RUNNEL_LOCAL_TEST_ROOT";
const ID_ENV: &str = "RUNNEL_LOCAL_TEST_ID";
const ROUNDS: usize = 40;

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// A fresh directory under the system temporary directory, removed on drop.
struct Dir(PathBuf);

impl Dir {
    fn new() -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "runnel-local-test-{}-{}-{nanos}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path.canonicalize().unwrap())
    }

    fn store(&self) -> LocalObjectStore {
        LocalObjectStore::new(self.0.join("store")).unwrap()
    }

    fn root(&self) -> PathBuf {
        self.0.join("store")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn local_store_meets_the_store_contract() {
    let dir = Dir::new();
    let count = NEXT.fetch_add(1, Ordering::SeqCst);
    store_contract::run(|| {
        let root = dir.0.join(format!(
            "contract-{count}-{}",
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        LocalObjectStore::new(root).unwrap()
    });
}

#[test]
fn relative_and_missing_roots_are_refused() {
    let dir = Dir::new();
    assert!(LocalObjectStore::new(PathBuf::from("relative/store")).is_err());
    assert!(LocalObjectStore::open_existing(PathBuf::from("relative")).is_err());
    assert!(LocalObjectStore::open_existing(dir.0.join("absent")).is_err());
    let file = dir.0.join("file");
    fs::write(&file, b"x").unwrap();
    assert!(LocalObjectStore::open_existing(file.clone()).is_err());
    assert!(LocalObjectStore::new(file.join("under-a-file")).is_err());
}

#[test]
fn new_creates_the_directory_tree_and_a_reader_creates_nothing() {
    let dir = Dir::new();
    let nested = dir.0.join("a/b/c");
    let mut store = LocalObjectStore::new(nested.clone()).unwrap();
    assert!(nested.join("objects").is_dir());
    store.create_immutable("x", b"1".to_vec(), TIMEOUT).unwrap();

    let reader_root = dir.0.join("reader");
    fs::create_dir(&reader_root).unwrap();
    let mut reader = LocalObjectStore::open_existing(reader_root.clone()).unwrap();
    assert_eq!(reader.read("x", TIMEOUT), Ok(None));
    assert_eq!(
        reader.create_immutable("x", b"1".to_vec(), TIMEOUT),
        Err(CommitError::StoreFailure),
        "a store opened for reading refuses writes"
    );
    assert_eq!(
        fs::read_dir(&reader_root).unwrap().count(),
        0,
        "and creates nothing"
    );
    let mut shared = LocalObjectStore::open_existing(nested).unwrap();
    assert_eq!(shared.read("x", TIMEOUT).unwrap().unwrap().bytes, b"1");
}

#[test]
fn object_names_are_safe_on_any_file_system() {
    let dir = Dir::new();
    let mut store = dir.store();
    // Names that differ only by case, or look like paths, are different objects.
    for name in [
        "A",
        "a",
        "../escape",
        "x/./y",
        "a\\b",
        "ünï/çode",
        " spaced ",
    ] {
        store
            .create_immutable(name, name.as_bytes().to_vec(), TIMEOUT)
            .unwrap();
    }
    for name in [
        "A",
        "a",
        "../escape",
        "x/./y",
        "a\\b",
        "ünï/çode",
        " spaced ",
    ] {
        assert_eq!(
            store.read(name, TIMEOUT).unwrap().unwrap().bytes,
            name.as_bytes()
        );
    }
    assert!(!dir.0.join("escape").exists());
    assert_eq!(
        store.create_immutable("", vec![], TIMEOUT),
        Err(CommitError::StoreFailure)
    );
    let long = "n".repeat(MAX_OBJECT_NAME_BYTES + 1);
    assert_eq!(
        store.create_immutable(&long, vec![], TIMEOUT),
        Err(CommitError::StoreFailure)
    );
    let longest = "n".repeat(MAX_OBJECT_NAME_BYTES);
    store.create_immutable(&longest, vec![], TIMEOUT).unwrap();
}

#[test]
fn crash_leftovers_are_ignored_and_then_cleaned() {
    let dir = Dir::new();
    let mut store = dir.store();
    let generation = store
        .create_immutable("kept", b"whole".to_vec(), TIMEOUT)
        .unwrap();
    // A crash between creating the temporary file and renaming it leaves these behind.
    let object_leftover = dir.root().join("objects/.runnel-tmp");
    let root_leftover = dir.root().join(".runnel-tmp");
    fs::write(&object_leftover, b"partial object").unwrap();
    fs::write(&root_leftover, b"par").unwrap();
    fs::write(dir.root().join("objects/.DS_Store"), b"finder").unwrap();
    assert_eq!(store.read(".runnel-tmp", TIMEOUT), Ok(None));
    let listed = runnel_local::LocalObjectStore::list(&store, "", TIMEOUT).unwrap();
    assert_eq!(listed.len(), 1, "a leftover is never an object");
    assert_eq!(listed[0].generation, generation);
    // Opening the store removes them when no writer is active.
    let mut reopened = dir.store();
    assert!(!object_leftover.exists() && !root_leftover.exists());
    // A leftover that appears while the store is open is removed by the next write.
    fs::write(&object_leftover, b"partial object").unwrap();
    fs::write(&root_leftover, b"par").unwrap();
    reopened
        .create_immutable("next", b"n".to_vec(), TIMEOUT)
        .unwrap();
    assert!(!object_leftover.exists() && !root_leftover.exists());
    assert_eq!(
        reopened.read("kept", TIMEOUT).unwrap().unwrap().bytes,
        b"whole"
    );
}

#[test]
fn a_torn_object_file_is_a_failure_and_never_a_value() {
    let dir = Dir::new();
    let mut store = dir.store();
    store
        .create_immutable("o", b"payload".to_vec(), TIMEOUT)
        .unwrap();
    let file = fs::read_dir(dir.root().join("objects"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| !path.file_name().unwrap().to_string_lossy().starts_with('.'))
        .unwrap();
    let whole = fs::read(&file).unwrap();
    for keep in [0, 5, 11, 19, 20, 21, 25, whole.len() - 1] {
        fs::write(&file, &whole[..keep]).unwrap();
        assert_eq!(
            store.read("o", TIMEOUT),
            Err(CommitError::StoreFailure),
            "{keep} bytes"
        );
        assert!(runnel_local::LocalObjectStore::list(&store, "", TIMEOUT).is_err());
    }
}

#[test]
fn a_lost_counter_is_refused_and_a_gap_is_harmless() {
    let dir = Dir::new();
    let mut store = dir.store();
    let first = store.create_immutable("a", b"1".to_vec(), TIMEOUT).unwrap();
    // A crash after the counter was persisted and before the object was written leaves a gap.
    fs::write(dir.root().join("generation"), (first + 50).to_be_bytes()).unwrap();
    let second = store.create_immutable("b", b"2".to_vec(), TIMEOUT).unwrap();
    assert_eq!(second, first + 51);
    assert!(
        matches!(store.compare_and_swap("a", Some(first), b"3".to_vec(), TIMEOUT), Ok(CasResult::Written { generation }) if generation > second)
    );
    // Without its counter a store holding objects could hand out a number a caller still holds.
    fs::remove_file(dir.root().join("generation")).unwrap();
    assert_eq!(
        store.create_immutable("c", b"3".to_vec(), TIMEOUT),
        Err(CommitError::StoreFailure)
    );
    // A counter behind the object it would replace is refused, and left as it was.
    fs::write(dir.root().join("generation"), 1u64.to_be_bytes()).unwrap();
    let current = store.read("a", TIMEOUT).unwrap().unwrap();
    assert_eq!(
        store.compare_and_swap("a", Some(current.generation), b"4".to_vec(), TIMEOUT),
        Err(CommitError::StoreFailure)
    );
    assert_eq!(
        fs::read(dir.root().join("generation")).unwrap(),
        1u64.to_be_bytes()
    );
    assert_eq!(store.read("a", TIMEOUT).unwrap().unwrap().bytes, b"3");
}

#[test]
fn threads_with_their_own_handles_never_lose_an_update() {
    let dir = Dir::new();
    let root = dir.root();
    let mut store = dir.store();
    store
        .create_immutable("counter", b"0".to_vec(), TIMEOUT)
        .unwrap();
    let handles: Vec<_> = (0..4)
        .map(|_| {
            let root = root.clone();
            std::thread::spawn(move || {
                let mut store = LocalObjectStore::new(root).unwrap();
                let mut wins = Vec::new();
                for _ in 0..ROUNDS {
                    let current = store.read("counter", TIMEOUT).unwrap().unwrap();
                    let number: u64 = std::str::from_utf8(&current.bytes)
                        .unwrap()
                        .parse()
                        .unwrap();
                    if let CasResult::Written { .. } = store
                        .compare_and_swap(
                            "counter",
                            Some(current.generation),
                            (number + 1).to_string().into_bytes(),
                            TIMEOUT,
                        )
                        .unwrap()
                    {
                        wins.push(current.generation);
                    }
                }
                wins
            })
        })
        .collect();
    let mut expected_generations: Vec<u64> = handles
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect();
    let total = expected_generations.len();
    expected_generations.sort_unstable();
    expected_generations.dedup();
    assert_eq!(
        expected_generations.len(),
        total,
        "no generation was replaced twice"
    );
    let last = store.read("counter", TIMEOUT).unwrap().unwrap();
    assert_eq!(
        last.bytes,
        total.to_string().into_bytes(),
        "every win is in the counter"
    );
    assert!(total >= ROUNDS, "the writers made progress");
}

/// Re-run this test binary as one worker of a process-level test.
fn spawn_worker(kind: &str, root: &Path, id: usize) -> std::process::Child {
    Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_worker", "--nocapture", "--test-threads=1"])
        .env(CHILD_ENV, kind)
        .env(ROOT_ENV, root)
        .env(ID_ENV, id.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap()
}

fn wait_for(path: &Path) {
    let started = std::time::Instant::now();
    while !path.exists() {
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "waiting for {path:?}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn lines(path: &Path) -> Vec<String> {
    fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

/// The worker half of the process-level tests. It does nothing in a normal run.
#[test]
fn child_worker() {
    let Ok(kind) = std::env::var(CHILD_ENV) else {
        return;
    };
    let root = PathBuf::from(std::env::var(ROOT_ENV).unwrap());
    let id: usize = std::env::var(ID_ENV).unwrap().parse().unwrap();
    let results = root.parent().unwrap().to_path_buf();
    let mut store = LocalObjectStore::new(root).unwrap();
    // Both workers start together, so the races are real.
    fs::write(results.join(format!("ready-{id}")), b"").unwrap();
    for other in 0..2 {
        wait_for(&results.join(format!("ready-{other}")));
    }
    match kind.as_str() {
        "cas" => {
            let (mut won, mut lost) = (Vec::new(), 0usize);
            for _ in 0..ROUNDS {
                let current = store.read("counter", TIMEOUT).unwrap().unwrap();
                let number: u64 = std::str::from_utf8(&current.bytes)
                    .unwrap()
                    .parse()
                    .unwrap();
                match store
                    .compare_and_swap(
                        "counter",
                        Some(current.generation),
                        (number + 1).to_string().into_bytes(),
                        TIMEOUT,
                    )
                    .unwrap()
                {
                    CasResult::Written { .. } => won.push(current.generation.to_string()),
                    CasResult::Conflict => lost += 1,
                }
            }
            fs::write(results.join(format!("won-{id}")), won.join("\n")).unwrap();
            fs::write(results.join(format!("lost-{id}")), lost.to_string()).unwrap();
        }
        "create" => {
            let mut created = Vec::new();
            for index in 0..ROUNDS {
                let name = format!("create/{index}");
                if store
                    .create_immutable(&name, id.to_string().into_bytes(), TIMEOUT)
                    .is_ok()
                {
                    created.push(index.to_string());
                }
            }
            fs::write(results.join(format!("created-{id}")), created.join("\n")).unwrap();
        }
        "hold" => {
            // Take the store's lock as a writer inside its critical section does, and keep it
            // until killed.
            store
                .create_immutable("held", b"1".to_vec(), TIMEOUT)
                .unwrap();
            let lock = fs::OpenOptions::new()
                .write(true)
                .open(store.root().join("lock"))
                .unwrap();
            lock.lock().unwrap();
            fs::write(results.join("holding"), b"").unwrap();
            std::thread::sleep(Duration::from_secs(600));
            drop(lock);
        }
        other => panic!("unknown worker {other}"),
    }
}

#[test]
fn two_processes_racing_compare_and_swap_have_one_winner_per_generation() {
    let dir = Dir::new();
    let mut store = dir.store();
    store
        .create_immutable("counter", b"0".to_vec(), TIMEOUT)
        .unwrap();
    let workers: Vec<_> = (0..2)
        .map(|id| spawn_worker("cas", &dir.root(), id))
        .collect();
    for mut worker in workers {
        assert!(worker.wait().unwrap().success());
    }
    let mut wins = Vec::new();
    let mut losses = 0;
    for id in 0..2 {
        wins.extend(
            lines(&dir.0.join(format!("won-{id}")))
                .into_iter()
                .filter(|l| !l.is_empty()),
        );
        losses += lines(&dir.0.join(format!("lost-{id}")))[0]
            .parse::<usize>()
            .unwrap();
    }
    assert_eq!(
        wins.len() + losses,
        2 * ROUNDS,
        "every attempt had one outcome"
    );
    let mut distinct = wins.clone();
    distinct.sort();
    distinct.dedup();
    assert_eq!(
        distinct.len(),
        wins.len(),
        "no generation was won by two writers"
    );
    let last = store.read("counter", TIMEOUT).unwrap().unwrap();
    assert_eq!(
        last.bytes,
        wins.len().to_string().into_bytes(),
        "no winning update was lost"
    );
    assert!(!wins.is_empty());
}

#[test]
fn two_processes_racing_create_only_have_one_creator_per_name() {
    let dir = Dir::new();
    dir.store();
    let workers: Vec<_> = (0..2)
        .map(|id| spawn_worker("create", &dir.root(), id))
        .collect();
    for mut worker in workers {
        assert!(worker.wait().unwrap().success());
    }
    let mut created: Vec<usize> = (0..2)
        .flat_map(|id| lines(&dir.0.join(format!("created-{id}"))))
        .filter(|l| !l.is_empty())
        .map(|l| l.parse().unwrap())
        .collect();
    created.sort_unstable();
    assert_eq!(
        created,
        (0..ROUNDS).collect::<Vec<_>>(),
        "each name has exactly one creator"
    );
    let mut store = dir.store();
    for index in 0..ROUNDS {
        let stored = store
            .read(&format!("create/{index}"), TIMEOUT)
            .unwrap()
            .unwrap();
        assert!(stored.bytes == b"0" || stored.bytes == b"1");
    }
}

#[test]
fn a_killed_lock_holder_leaves_no_stale_lock() {
    let dir = Dir::new();
    let mut store = dir.store();
    // A second worker id satisfies the start barrier of the worker.
    fs::write(dir.0.join("ready-1"), b"").unwrap();
    let mut holder = spawn_worker("hold", &dir.root(), 0);
    wait_for(&dir.0.join("holding"));
    holder.kill().unwrap();
    holder.wait().unwrap();
    // The kernel released the lock with the process: no timeout, no manual cleanup.
    let held = store.read("held", TIMEOUT).unwrap().unwrap();
    let result = store
        .compare_and_swap(
            "held",
            Some(held.generation),
            b"2".to_vec(),
            Duration::from_secs(5),
        )
        .unwrap();
    assert!(matches!(result, CasResult::Written { .. }));
}

#[test]
fn a_live_lock_holder_makes_a_writer_time_out_and_a_reader_proceed() {
    let dir = Dir::new();
    let mut store = dir.store();
    fs::write(dir.0.join("ready-1"), b"").unwrap();
    let mut holder = spawn_worker("hold", &dir.root(), 0);
    wait_for(&dir.0.join("holding"));
    let mut other = dir.store();
    // The holder wrote "held" and keeps the lock for ten minutes, as far as this test goes.
    assert!(
        other.read("held", TIMEOUT).unwrap().is_some(),
        "reads take no lock"
    );
    let started = std::time::Instant::now();
    assert_eq!(
        store.create_immutable("blocked", b"x".to_vec(), Duration::from_millis(300)),
        Err(CommitError::StoreFailure)
    );
    assert!(started.elapsed() >= Duration::from_millis(300));
    assert_eq!(store.read("blocked", TIMEOUT), Ok(None));
    holder.kill().unwrap();
    holder.wait().unwrap();
    store
        .create_immutable("blocked", b"x".to_vec(), TIMEOUT)
        .unwrap();
}

#[test]
fn a_reader_sees_a_whole_object_while_a_writer_replaces_it() {
    let dir = Dir::new();
    let root = dir.root();
    let mut store = dir.store();
    let size = MAX_POINTER_BYTES - 100;
    let mut generation = store
        .create_immutable("big", vec![0u8; size], TIMEOUT)
        .unwrap();
    let reader_root = root.clone();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reader_stop = stop.clone();
    let reader = std::thread::spawn(move || {
        let mut reader = LocalObjectStore::open_existing(reader_root).unwrap();
        let mut reads = 0usize;
        while !reader_stop.load(Ordering::SeqCst) {
            let object = reader.read("big", TIMEOUT).unwrap().unwrap();
            assert_eq!(object.bytes.len(), size, "never a prefix");
            assert!(
                object.bytes.iter().all(|byte| *byte == object.bytes[0]),
                "never a mix of two incarnations"
            );
            reads += 1;
        }
        reads
    });
    for round in 1..=25u8 {
        match store
            .compare_and_swap("big", Some(generation), vec![round; size], TIMEOUT)
            .unwrap()
        {
            CasResult::Written { generation: next } => generation = next,
            CasResult::Conflict => panic!("the only writer lost"),
        }
    }
    stop.store(true, Ordering::SeqCst);
    assert!(reader.join().unwrap() > 0);
}

#[test]
fn listing_is_bounded_and_refuses_files_the_store_did_not_write() {
    let dir = Dir::new();
    let mut store = dir.store();
    for index in 0..5 {
        store
            .put(&format!("staging/{index}"), vec![index], TIMEOUT)
            .unwrap();
    }
    assert_eq!(
        runnel_local::LocalObjectStore::list(&store, "staging/", TIMEOUT)
            .unwrap()
            .len(),
        5
    );
    assert_eq!(
        store.list_limited("staging/", 4, TIMEOUT),
        Err(CommitError::StagingLimitExceeded)
    );
    assert_eq!(store.list_limited("staging/", 5, TIMEOUT).unwrap().len(), 5);
    assert_eq!(store.list_limited("other/", 0, TIMEOUT).unwrap().len(), 0);
    let listed = store.list_limited("", 10, TIMEOUT).unwrap();
    assert!(
        listed.windows(2).all(|pair| pair[0].path < pair[1].path),
        "ordered by name"
    );
    assert!(listed.iter().all(|object| object.generation > 0));
    fs::write(dir.root().join("objects/not-an-object"), b"x").unwrap();
    assert!(runnel_local::LocalObjectStore::list(&store, "", TIMEOUT).is_err());
}

#[test]
fn put_is_the_object_port_and_retries_a_crashed_staging() {
    let dir = Dir::new();
    let mut store = dir.store();
    let first = ObjectPort::put(
        &mut store,
        "staging/run/part-00000.parquet",
        b"rows".to_vec(),
        TIMEOUT,
    )
    .unwrap();
    // A rerun after a crash stages the same object again, with the same bytes.
    let mut again = dir.store();
    assert_eq!(
        ObjectPort::put(
            &mut again,
            "staging/run/part-00000.parquet",
            b"rows".to_vec(),
            TIMEOUT
        ),
        Ok(first)
    );
}

#[test]
fn the_port_lists_with_sizes_and_deletes_one_exact_generation() {
    let dir = Dir::new();
    let mut store = dir.store();
    assert!(store.collects_objects());
    let first = store
        .create_immutable("connections/c/run-index/root-1-a.json", vec![0; 7], TIMEOUT)
        .unwrap();
    store
        .create_immutable(
            "connections/c/run-index/page-16-0-b.json",
            vec![0; 3],
            TIMEOUT,
        )
        .unwrap();
    store
        .create_immutable("connections/d/run-index/root-1-c.json", vec![0; 1], TIMEOUT)
        .unwrap();
    let listed = store
        .list_objects("connections/c/run-index/", 10, TIMEOUT)
        .unwrap();
    assert_eq!(
        listed
            .iter()
            .map(|object| (object.path.as_str(), object.bytes))
            .collect::<Vec<_>>(),
        vec![
            ("connections/c/run-index/page-16-0-b.json", 3),
            ("connections/c/run-index/root-1-a.json", 7)
        ]
    );
    assert_eq!(
        store.list_objects("connections/c/run-index/", 1, TIMEOUT),
        Err(CommitError::StagingLimitExceeded)
    );
    let path = "connections/c/run-index/root-1-a.json";
    assert_eq!(
        store.delete_object_generation(path, first + 100, TIMEOUT),
        Ok(false)
    );
    assert_eq!(
        store.delete_object_generation(path, first, TIMEOUT),
        Ok(true)
    );
    assert_eq!(
        store.delete_object_generation(path, first, TIMEOUT),
        Ok(false)
    );
    assert_eq!(
        store
            .list_objects("connections/c/run-index/", 10, TIMEOUT)
            .unwrap()
            .len(),
        1
    );
}
