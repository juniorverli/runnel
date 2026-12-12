//! Automatic collection: the archive writer deletes the run index generation two back as it goes.
use super::tests::pointer_of;
use super::*;
use crate::commit::HistoryReadContext;
use crate::commit::tests::*;
use std::collections::BTreeSet;
use std::time::Duration;

const T: Duration = Duration::from_secs(60);

fn index_paths(store: &MemoryStore) -> BTreeSet<String> {
    store
        .objects
        .keys()
        .filter(|path| path.contains("/run-index/"))
        .cloned()
        .collect()
}

fn root_at(store: &mut MemoryStore, reference: &RunIndexRef) -> RunIndexRoot {
    let mut history = HistoryReadContext::new(T, None);
    read_root(store, "conn", reference, T, &mut history).unwrap()
}

fn reach(reference: &RunIndexRef, root: &RunIndexRoot) -> BTreeSet<String> {
    std::iter::once(reference.path.clone())
        .chain(root.pages.iter().map(|page| page.path.clone()))
        .chain(
            root.segment_directory
                .iter()
                .map(|chunk| chunk.path.clone()),
        )
        .collect()
}

/// The paths of the pointer's generation and of the one before it.
fn newest_two_generations(store: &mut MemoryStore) -> BTreeSet<String> {
    let current = pointer_of(store).run_index.unwrap();
    let root = root_at(store, &current);
    let mut keep = reach(&current, &root);
    let previous = root.previous.clone().unwrap();
    let before = root_at(store, &previous);
    keep.extend(reach(&previous, &before));
    keep
}

fn bytes_of(store: &MemoryStore) -> usize {
    index_paths(store)
        .iter()
        .map(|path| store.objects[path].bytes.len())
        .sum()
}

#[test]
fn the_writer_keeps_the_two_newest_generations_and_deletes_the_rest() {
    let mut store = synthetic_history_store_with(3_000, true);
    let uncollected = synthetic_history_store(3_000);
    assert!(chain_length(&store) >= 20);
    assert_eq!(longest_lease_ttl(), Some(lease_policy().ttl));
    let keep = newest_two_generations(&mut store);
    assert_eq!(index_paths(&store), keep);
    assert!(index_paths(&uncollected).len() > 5 * keep.len());
    // The index is intact: a fresh claim reads three objects, every archived run is found.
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
    let pointer = pointer_of(&store);
    for index in (0..3_000).step_by(97) {
        let run = synthetic_run(index);
        assert!(
            crate::commit::find_run_terminal_outcome(&mut store, "conn", &pointer, &run, T)
                .unwrap()
                .is_some(),
            "{run}"
        );
    }
}

fn chain_length(store: &MemoryStore) -> usize {
    pointer_of(store)
        .archive_head
        .map_or(0, |head| head.sequence as usize)
}

#[test]
fn a_batch_sooner_than_the_safety_age_after_the_last_deletes_nothing() {
    let floor = run_index_min_collect_age(lease_policy().ttl);
    let uncollected = synthetic_history_store(1_500);
    let too_fast =
        synthetic_history_store_spaced(1_500, true, floor - Duration::from_secs(1), |_| {});
    assert_eq!(index_paths(&too_fast), index_paths(&uncollected));
    // At the age exactly, the generation two back goes.
    let mut at_floor = synthetic_history_store_spaced(1_500, true, floor, |_| {});
    assert_eq!(
        index_paths(&at_floor),
        newest_two_generations(&mut at_floor)
    );
}

#[test]
fn a_store_that_does_not_collect_keeps_everything() {
    let uncollected = synthetic_history_store(1_500);
    assert!(!uncollected.collects);
    let mut other = synthetic_history_store(1_500);
    assert!(index_paths(&other).len() > 2 * newest_two_generations(&mut other).len());
}

#[test]
fn a_deletion_that_fails_is_logged_and_never_fails_the_write() {
    WARNINGS.with(|warnings| warnings.borrow_mut().clear());
    let uncollected = synthetic_history_store(1_500);
    // Every deletion fails; the build unwraps every write.
    let mut failing =
        synthetic_history_store_spaced(1_500, true, SYNTHETIC_BATCH_INTERVAL, |store| {
            store.fail_deletes = true;
        });
    assert_eq!(index_paths(&failing), index_paths(&uncollected));
    let warnings = WARNINGS.with(|warnings| warnings.borrow().clone());
    assert!(!warnings.is_empty());
    for event in &warnings {
        assert_eq!(event["severity"], "WARNING");
        assert_eq!(event["message"], "runnel_run_index_collection");
        assert_eq!(event["connection_id"], "conn");
        assert_eq!(event["deleted"], 0);
        assert!(event["failed"].as_u64().unwrap() > 0);
        assert!(
            event["operator_action"]
                .as_str()
                .unwrap()
                .contains("history index --collect --apply")
        );
    }
    // The index still answers.
    let pointer = pointer_of(&failing);
    assert!(
        crate::commit::find_run_terminal_outcome(
            &mut failing,
            "conn",
            &pointer,
            &synthetic_run(0),
            T
        )
        .unwrap()
        .is_some()
    );
    // A listing that fails is the same: logged with its code, the write is untouched.
    WARNINGS.with(|warnings| warnings.borrow_mut().clear());
    let listing = synthetic_history_store_spaced(1_500, true, SYNTHETIC_BATCH_INTERVAL, |store| {
        store.fail_listing = true;
    });
    assert_eq!(index_paths(&listing), index_paths(&uncollected));
    let warnings = WARNINGS.with(|warnings| warnings.borrow().clone());
    assert!(!warnings.is_empty());
    assert!(
        warnings
            .iter()
            .all(|event| event["error_code"] == "storage_failed")
    );
    // The next batch with a healthy store collects what the failed ones left, since each batch
    // looks at the generation two back only: the explicit command catches the rest.
}

#[test]
fn stored_bytes_stay_linear_with_automatic_collection() {
    let runs = [2_000, 4_000, 8_000];
    let (mut before, mut after) = (Vec::new(), Vec::new());
    for runs in runs {
        before.push(bytes_of(&synthetic_history_store(runs)));
        after.push(bytes_of(&synthetic_history_store_with(runs, true)));
    }
    // Without it, doubling the history roughly quadruples the stored bytes; with it, doubles.
    assert!(before[2] as f64 / before[1] as f64 > 3.0, "{before:?}");
    assert!((after[2] as f64 / after[1] as f64) < 2.6, "{after:?}");
    assert!(after[2] * 4 < before[2], "{before:?} {after:?}");
}

#[test]
fn a_root_may_only_name_an_older_root_as_its_previous() {
    let mut store = synthetic_history_store(1_500);
    let current = pointer_of(&store).run_index.unwrap();
    let root = root_at(&mut store, &current);
    let mut forged = root.clone();
    let mut previous = forged.previous.clone().unwrap();
    previous.covers_through_sequence = root.covers_through_sequence;
    forged.previous = Some(previous);
    let bytes = serde_json::to_vec(&forged).unwrap();
    let sha256 = crate::digest::sha256_hex(&bytes);
    let path = run_index_root_path("conn", forged.covers_through_sequence, &sha256);
    let generation = store.create_immutable(&path, bytes.clone(), T).unwrap();
    let reference = RunIndexRef {
        path,
        generation,
        sha256,
        bytes: bytes.len() as u64,
        covers_through_sequence: forged.covers_through_sequence,
    };
    let mut history = HistoryReadContext::new(T, None);
    assert_eq!(
        read_root(&mut store, "conn", &reference, T, &mut history),
        Err(CommitError::InvalidPointer)
    );
}
