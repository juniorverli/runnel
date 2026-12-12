//! The run index reader: what a lookup reads through a current index, and that every missing,
//! corrupt, inconsistent or stale index falls back to the full walk and never answers "absent".
use super::*;
use crate::commit::tests::*;
use crate::commit::{
    HistoryReadContext, POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE, TerminalStatus,
    VersionedObject, archive, decode_pointer, find_run_terminal_outcome, finish_failed_run,
    recover_expired_run,
};
use std::time::Duration;

const T: Duration = Duration::from_secs(60);
const POINTER: &str = "connections/conn/commit-pointer.json";

pub(in crate::commit) fn pointer_of(store: &MemoryStore) -> CommitPointer {
    decode_pointer(&store.objects[POINTER].bytes).unwrap()
}

pub(in crate::commit) fn put_pointer(store: &mut MemoryStore, pointer: &CommitPointer) {
    store.next_generation += 1;
    let generation = store.next_generation;
    store.objects.insert(
        POINTER.into(),
        VersionedObject {
            bytes: serde_json::to_vec(pointer).unwrap(),
            generation,
        },
    );
}

fn chain_length(store: &MemoryStore) -> usize {
    pointer_of(store)
        .archive_head
        .map_or(0, |head| head.sequence as usize)
}

/// Index the store's whole chain from nothing, walking it once, and store the reference.
pub(in crate::commit) fn index_chain(store: &mut MemoryStore) -> RunIndexRef {
    let mut pointer = pointer_of(store);
    let mut history = HistoryReadContext::new(T, None);
    let mut additions = IndexAdditions::default();
    let mut next = pointer.archive_head.clone();
    while let Some(reference) = next {
        let segment = archive::read_archive_segment(store, "conn", &reference, T).unwrap();
        next = segment.parent.clone();
        additions.add_segment("conn", reference, &segment.terminal_outcomes);
    }
    let (index, _) =
        encode_run_index(store, "conn", None, None, additions, T, &mut history).unwrap();
    pointer.run_index = Some(index.clone());
    pointer.schema_version = pointer.schema_version.max(POINTER_SCHEMA_VERSION_RUN_INDEX);
    put_pointer(store, &pointer);
    index
}

/// Control reads of one lookup of `run` on the stored pointer (the pointer read excluded).
fn reads_of(store: &mut MemoryStore, run: &str) -> (usize, bool) {
    let pointer = pointer_of(store);
    store.read_calls = 0;
    let found = find_run_terminal_outcome(store, "conn", &pointer, run, T)
        .unwrap()
        .is_some();
    (store.read_calls, found)
}

fn fresh_claim_reads(store: &mut MemoryStore) -> usize {
    store.read_calls = 0;
    claim_run(
        store,
        "conn",
        "fresh-run",
        "attempt",
        "owner",
        now(),
        lease_policy(),
        T,
    )
    .unwrap();
    store.read_calls
}

fn root_of(store: &mut MemoryStore) -> RunIndexRoot {
    let pointer = pointer_of(store);
    let mut history = HistoryReadContext::new(T, None);
    read_root(
        store,
        "conn",
        pointer.run_index.as_ref().unwrap(),
        T,
        &mut history,
    )
    .unwrap()
}

/// A run whose outcome sits in the head segment.
fn run_in_head_segment(store: &mut MemoryStore) -> String {
    let head = pointer_of(store).archive_head.unwrap();
    let segment = archive::read_archive_segment(store, "conn", &head, T).unwrap();
    segment.terminal_outcomes[0]
        .path
        .split('/')
        .nth(2)
        .unwrap()
        .to_owned()
}

#[test]
fn a_fresh_run_id_costs_the_root_and_one_page_at_any_chain_length() {
    for runs in [1_000, 3_000] {
        let mut store = synthetic_history_store(runs);
        index_chain(&mut store);
        assert!(chain_length(&store) >= 6);
        assert_eq!(reads_of(&mut store, "fresh-run"), (2, false), "{runs}");
        // The pointer, the root, one page.
        assert_eq!(fresh_claim_reads(&mut store), 3, "{runs}");
    }
}

#[test]
fn a_known_run_id_reads_only_the_segments_its_entry_lists() {
    let runs = 3_000;
    let mut store = synthetic_history_store(runs);
    index_chain(&mut store);
    // The oldest run: the root, its page, its directory chunk and its one segment.
    assert_eq!(reads_of(&mut store, &synthetic_run(0)), (4, true));
    // A run in the head segment needs no directory: the pointer names that segment.
    let newest = run_in_head_segment(&mut store);
    assert_eq!(reads_of(&mut store, &newest), (3, true));
    // A run in the inline window reads nothing beyond the pointer.
    assert_eq!(reads_of(&mut store, &synthetic_run(runs - 1)), (0, true));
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
}

#[test]
fn a_digest_collision_costs_reads_and_never_a_wrong_answer() {
    with_digest_bytes(1, || {
        let mut store = synthetic_history_store(1_000);
        index_chain(&mut store);
        let archived = synthetic_run(0);
        let digest = run_index_digest("conn", &archived);
        assert_eq!(digest.len(), 2);
        let colliding = (0..)
            .map(|n| format!("fresh-{n}"))
            .find(|run| run_index_digest("conn", run) == digest)
            .unwrap();
        // The fresh ID shares the archived ID's entry: its listed segments are read and do not
        // hold it, so it is still fresh.
        let (reads, found) = reads_of(&mut store, &colliding);
        assert!(!found);
        assert!(reads > 2, "{reads}");
        assert!(reads_of(&mut store, &archived).1);
        claim_run(
            &mut store,
            "conn",
            &colliding,
            "attempt",
            "owner",
            now(),
            lease_policy(),
            T,
        )
        .unwrap();
    });
}

/// A broken index answers like no index: the walk, so a fresh ID is still fresh and an archived
/// one is still found. `index_reads` are the reads spent on the index before giving up.
fn assert_falls_back_to_the_walk(store: &mut MemoryStore, index_reads: usize) {
    let chain = chain_length(store);
    assert_eq!(reads_of(store, "fresh-run"), (index_reads + chain, false));
    assert!(reads_of(store, &synthetic_run(0)).1);
    assert_eq!(
        claim_run(
            store,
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
    assert_eq!(fresh_claim_reads(store), 1 + index_reads + chain);
}

#[test]
fn a_corrupted_page_falls_back_to_the_walk() {
    let mut store = synthetic_history_store(1_000);
    index_chain(&mut store);
    let root = root_of(&mut store);
    let digest = run_index_digest("conn", &synthetic_run(0));
    for page in [
        page_of(&digest, 16),
        page_of(&run_index_digest("conn", "fresh-run"), 16),
    ] {
        let path = &root.pages[page].path;
        let mut content: RunIndexPage = serde_json::from_slice(&store.objects[path].bytes).unwrap();
        content.entries.retain(|entry| entry.digest != digest);
        content.entries.pop();
        store.objects.get_mut(path).unwrap().bytes = serde_json::to_vec(&content).unwrap();
    }
    // The root, then the page that fails its digest.
    assert_falls_back_to_the_walk(&mut store, 2);
}

#[test]
fn a_root_that_does_not_match_its_sha256_falls_back_to_the_walk() {
    let mut store = synthetic_history_store(1_000);
    let index = index_chain(&mut store);
    let mut root: serde_json::Value =
        serde_json::from_slice(&store.objects[&index.path].bytes).unwrap();
    root["pages"][0]["entries"] = serde_json::json!(0);
    store.objects.get_mut(&index.path).unwrap().bytes = serde_json::to_vec(&root).unwrap();
    assert_falls_back_to_the_walk(&mut store, 1);
    // A pointer reference naming another digest fails before any read of the index.
    let mut store = synthetic_history_store(1_000);
    index_chain(&mut store);
    let mut pointer = pointer_of(&store);
    pointer.run_index.as_mut().unwrap().sha256 = "0".repeat(64);
    put_pointer(&mut store, &pointer);
    assert_falls_back_to_the_walk(&mut store, 0);
}

#[test]
fn a_stale_index_falls_back_to_the_walk() {
    let mut store = synthetic_history_store(1_000);
    let index = index_chain(&mut store);
    // The chain grew past the index: the pointer still names the old root.
    let mut pointer = pointer_of(&store);
    let mut stale = index.clone();
    stale.covers_through_sequence -= 1;
    stale.path = run_index_root_path("conn", stale.covers_through_sequence, &stale.sha256);
    pointer.run_index = Some(stale);
    put_pointer(&mut store, &pointer);
    assert_falls_back_to_the_walk(&mut store, 0);
}

#[test]
fn a_missing_root_falls_back_to_the_walk() {
    let mut store = synthetic_history_store(1_000);
    let index = index_chain(&mut store);
    store.objects.remove(&index.path);
    assert_falls_back_to_the_walk(&mut store, 1);
}

/// Rewrite one page so its digest and every reference above it agree, as a writer with a bug
/// would: only the reader's own checks can refuse it.
fn rewrite_page(store: &mut MemoryStore, page: usize, change: impl FnOnce(&mut serde_json::Value)) {
    let mut root = root_of(store);
    let item = &root.pages[page];
    let mut content: serde_json::Value =
        serde_json::from_slice(&store.objects[&item.path].bytes).unwrap();
    change(&mut content);
    let bytes = serde_json::to_vec(&content).unwrap();
    let sha256 = crate::digest::sha256_hex(&bytes);
    let path = run_index_page_path("conn", 16, page as u64, &sha256);
    store.next_generation += 1;
    let generation = store.next_generation;
    store.objects.insert(
        path.clone(),
        VersionedObject {
            bytes: bytes.clone(),
            generation,
        },
    );
    root.pages[page] = RunIndexPageRef {
        path,
        generation,
        sha256,
        bytes: bytes.len() as u64,
        entries: content["entries"].as_array().map_or(0, Vec::len) as u64,
    };
    let bytes = serde_json::to_vec(&root).unwrap();
    let sha256 = crate::digest::sha256_hex(&bytes);
    let path = run_index_root_path("conn", root.covers_through_sequence, &sha256);
    store.next_generation += 1;
    let generation = store.next_generation;
    store.objects.insert(
        path.clone(),
        VersionedObject {
            bytes: bytes.clone(),
            generation,
        },
    );
    let mut pointer = pointer_of(store);
    pointer.run_index = Some(RunIndexRef {
        path,
        generation,
        sha256,
        bytes: bytes.len() as u64,
        covers_through_sequence: root.covers_through_sequence,
    });
    put_pointer(store, &pointer);
}

#[test]
fn a_page_that_breaks_any_rule_is_refused_even_when_its_digest_matches() {
    type Change = fn(&mut serde_json::Value);
    let changes: [(&str, Change); 5] = [
        ("unsorted", |page| {
            page["entries"].as_array_mut().unwrap().reverse();
        }),
        ("entry on another page", |page| {
            // Still sorted: the smallest digest first, or the largest last.
            if page["page"] == 15 {
                page["entries"][0]["digest"] = serde_json::json!("0".repeat(32));
            } else {
                let entries = page["entries"].as_array_mut().unwrap();
                let last = entries.len() - 1;
                entries[last]["digest"] = serde_json::json!("f".repeat(32));
            }
        }),
        ("sequence beyond the index", |page| {
            page["entries"][0]["sequences"] = serde_json::json!([1, 999]);
        }),
        ("unknown field", |page| {
            page["extra"] = serde_json::json!(true);
        }),
        ("another connection", |page| {
            page["connection_id"] = serde_json::json!("other");
        }),
    ];
    let fresh_page = page_of(&run_index_digest("conn", "fresh-run"), 16);
    for (rule, change) in changes {
        let mut store = synthetic_history_store(1_000);
        index_chain(&mut store);
        rewrite_page(&mut store, fresh_page, change);
        let chain = chain_length(&store);
        assert_eq!(
            reads_of(&mut store, "fresh-run"),
            (2 + chain, false),
            "{rule}"
        );
    }
}

#[test]
fn expiry_retries_count_the_outcomes_in_every_segment_the_index_lists() {
    let mut store = MemoryStore::default();
    let policy = lease_policy();
    let ttl = chrono::Duration::from_std(policy.ttl).unwrap() + chrono::Duration::seconds(5);
    let mut at = now();
    let mut fillers = 0;
    let mut fill = |store: &mut MemoryStore, at| {
        for _ in 0..300 {
            let run = format!("filler-{fillers}");
            fillers += 1;
            let (_, fence) = claim_run(store, "conn", &run, "a", "owner", at, policy, T).unwrap();
            finish_failed_run(
                store,
                "conn",
                &run,
                "a",
                "owner",
                fence,
                at,
                TerminalStatus::Failed,
                Some("execution_failed"),
                T,
            )
            .unwrap();
        }
    };
    for attempt in 0..2 {
        claim_run(
            &mut store,
            "conn",
            "run",
            &format!("a{attempt}"),
            "owner",
            at,
            policy,
            T,
        )
        .unwrap();
        at += ttl;
        recover_expired_run(&mut store, "conn", at, T).unwrap();
        fill(&mut store, at);
    }
    index_chain(&mut store);
    let pointer = pointer_of(&store);
    let mut history = HistoryReadContext::new(T, None);
    let Some(Listed::Segments(segments)) =
        listed_segments(&mut store, "conn", &pointer, "run", T, &mut history).unwrap()
    else {
        panic!("the run's expired outcomes are archived");
    };
    assert_eq!(segments.len(), 2, "one segment per expired attempt");
    assert!(segments[0].sequence > segments[1].sequence);
    // Two expired attempts, both archived: a third may run, and its expiry makes the outcome final.
    claim_run(&mut store, "conn", "run", "a2", "owner", at, policy, T).unwrap();
    at += ttl;
    recover_expired_run(&mut store, "conn", at, T).unwrap();
    assert_eq!(
        claim_run(&mut store, "conn", "run", "a3", "owner", at, policy, T),
        Err(CommitError::RunAlreadyTerminal)
    );
    // A broken index counts through the walk instead, and reaches the same answer.
    let index = pointer_of(&store).run_index.unwrap();
    store.objects.get_mut(&index.path).unwrap().bytes.push(b' ');
    assert_eq!(
        claim_run(&mut store, "conn", "run", "a3", "owner", at, policy, T),
        Err(CommitError::RunAlreadyTerminal)
    );
}

#[test]
fn a_binary_that_predates_the_index_refuses_an_indexed_pointer() {
    let mut store = synthetic_history_store(1_000);
    index_chain(&mut store);
    let pointer = pointer_of(&store);
    assert_eq!(pointer.schema_version, POINTER_SCHEMA_VERSION_RUN_INDEX);
    assert!(pointer.has_valid_schema_version());
    // The accepted-versions check of the release before the index stops at version 8.
    assert!(!pointer.schema_version_valid_through(POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE));
    let mut without_field = pointer.clone();
    without_field.run_index = None;
    assert!(
        !without_field.schema_version_valid_through(POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE)
    );
    // The field needs version 9, and no reader accepts a version it does not know.
    let mut early = pointer.clone();
    early.schema_version = POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE;
    assert!(decode_pointer(&serde_json::to_vec(&early).unwrap()).is_err());
    let mut later = pointer;
    later.schema_version = crate::commit::POINTER_SCHEMA_VERSION_REPAIRS + 1;
    assert!(decode_pointer(&serde_json::to_vec(&later).unwrap()).is_err());
}

#[test]
fn digests_pages_and_paths_follow_the_format() {
    let digest = run_index_digest("conn", "run-1");
    assert_eq!(digest.len(), 2 * RUN_INDEX_DIGEST_BYTES);
    assert_eq!(
        digest,
        crate::digest::sha256_hex("conn/run-1")[..32].to_owned()
    );
    assert_eq!(page_of("0fffffff", 16), 0);
    assert_eq!(page_of("f0000000", 16), 15);
    assert_eq!(page_of("abcd0000", 1024), 0xabcd >> 6);
    assert_eq!(
        run_index_root_path("conn", 7, "ab"),
        "connections/conn/run-index/root-7-ab.json"
    );
    assert_eq!(
        run_index_page_path("conn", 16, 3, "ab"),
        "connections/conn/run-index/page-16-3-ab.json"
    );
    assert_eq!(
        run_index_directory_path("conn", 2, "ab"),
        "connections/conn/run-index/segments-2-ab.json"
    );
}
