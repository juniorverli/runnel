use super::*;
use crate::{
    commit::{
        ARCHIVE_SCHEMA_VERSION, ArchiveRef, ArchiveSegment, CasResult, HistoryReadFailure,
        POINTER_SCHEMA_VERSION_ARCHIVED, SourceSyncMode, StreamView, VersionedObject, WriteMode,
        archive_segment_path, read_verified_record,
    },
    execution::CancellationPort,
    mapping::OutputIdentity,
};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Default)]
struct Store {
    objects: HashMap<String, VersionedObject>,
    generation: u64,
    cancel_on_read: Option<(String, Arc<AtomicBool>)>,
}

impl Store {
    fn put_record(&mut self, path: &str, bytes: Vec<u8>) -> ObjectRef {
        self.generation += 1;
        let reference = ObjectRef {
            path: path.into(),
            generation: self.generation,
            sha256: hex::encode(Sha256::digest(&bytes)),
            bytes: bytes.len() as u64,
            records: 0,
        };
        self.objects.insert(
            path.into(),
            VersionedObject {
                bytes,
                generation: self.generation,
            },
        );
        reference
    }
}

impl CommitControlPort for Store {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        if let Some((watched, flag)) = &self.cancel_on_read
            && watched == path
        {
            flag.store(true, Ordering::SeqCst);
        }
        Ok(self.objects.get(path).cloned())
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, CommitError> {
        if self.objects.contains_key(path) {
            return Err(CommitError::StoreFailure);
        }
        Ok(self.put_record(path, bytes).generation)
    }

    fn compare_and_swap(
        &mut self,
        _: &str,
        _: Option<u64>,
        _: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        Err(CommitError::StoreFailure)
    }
}

struct Signal(Arc<AtomicBool>);

impl CancellationPort for Signal {
    fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

fn data(run: &str, index: usize) -> ObjectRef {
    ObjectRef {
        path: format!("staging/conn/{run}/attempt/stream-00000/part-{index:05}.parquet"),
        generation: 1,
        sha256: "a".repeat(64),
        bytes: 4,
        records: 1,
    }
}

// Stand-in reader for the separately implemented run-inventory format. It stores one
// verified batch at the entry's prepared-record reference and exercises the adapter
// contract without binding this isolated module to a schema that is not connected yet.
fn visit_test_inventory(
    store: &mut Store,
    entry: &CommittedRun,
    timeout: Duration,
    history: &mut HistoryReadContext<'_>,
    visit: &mut dyn FnMut(&[ObjectRef]),
) -> Result<(), CommitError> {
    if let Some(reference) = &entry.prepared_record {
        let bytes = history.complete(read_verified_record(
            store,
            reference,
            history.timeout(timeout)?,
        ))?;
        let objects: Vec<ObjectRef> =
            serde_json::from_slice(&bytes).map_err(|_| CommitError::InvalidManifest)?;
        visit(&objects);
        history.check()?;
    }
    Ok(())
}

fn entry(store: &mut Store, run: &str, objects: &[ObjectRef]) -> CommittedRun {
    let reference = store.put_record(
        &format!("test-inventory/{run}.json"),
        serde_json::to_vec(objects).unwrap(),
    );
    CommittedRun {
        repair_id: None,
        source_schema_observation: None,
        run_id: run.into(),
        attempt_id: "attempt".into(),
        stream: "items".into(),
        mode: WriteMode::Overwrite,
        source_mode: SourceSyncMode::FullRefresh,
        objects: Vec::new(),
        prepared_record: Some(reference),
    }
}

fn overwritten_history() -> (Store, CommitPointer, ObjectRef, ObjectRef, ObjectRef) {
    let mut store = Store::default();
    let old = data("old", 0);
    let current = data("current", 0);
    let lost = data("lost", 0);
    let old_entry = entry(&mut store, "old", std::slice::from_ref(&old));
    let current_entry = entry(&mut store, "current", std::slice::from_ref(&current));
    let archive = ArchiveSegment {
        schema_version: ARCHIVE_SCHEMA_VERSION,
        pipeline_id: "conn".into(),
        sequence: 1,
        parent: None,
        history: vec![old_entry],
        terminal_outcomes: Vec::new(),
        state_reset_audits: Vec::new(),
    };
    let bytes = serde_json::to_vec(&archive).unwrap();
    let digest = hex::encode(Sha256::digest(&bytes));
    let path = archive_segment_path("conn", 1, &digest);
    let reference = store.put_record(&path, bytes);
    let mut pointer = CommitPointer::empty();
    pointer.schema_version = POINTER_SCHEMA_VERSION_ARCHIVED;
    pointer.archive_head = Some(ArchiveRef {
        path,
        generation: reference.generation,
        sha256: reference.sha256,
        bytes: reference.bytes,
        sequence: 1,
    });
    pointer.history.push(current_entry);
    pointer.streams.insert(
        "items".into(),
        StreamView {
            identity: OutputIdentity {
                schema: "1".repeat(64),
                format: "2".repeat(64),
            },
            objects: vec![current.clone()],
            segments: Vec::new(),
            previous_identities: Vec::new(),
            identity_reset: false,
        },
    );
    (store, pointer, old, current, lost)
}

fn candidates<'a>(objects: &[&'a ObjectRef]) -> HashSet<&'a str> {
    objects.iter().map(|object| object.path.as_str()).collect()
}

#[test]
fn overwrite_keeps_archived_inventory_and_returns_only_unpublished_paths() {
    let (mut store, pointer, old, current, lost) = overwritten_history();
    let listed = [&old, &current, &lost];
    let input = candidates(&listed);
    let mut history = HistoryReadContext::new(TIMEOUT, None);
    let remaining = unreferenced_history_candidates(
        &mut store,
        "conn",
        &pointer,
        &input,
        TIMEOUT,
        &mut history,
        visit_test_inventory,
    )
    .unwrap();
    assert_eq!(remaining, HashSet::from([lost.path.as_str()]));
    assert_eq!(input.len(), 3, "the caller's input was never modified");
    assert_eq!(history.segments_verified(), 1);
}

#[test]
fn history_visits_newest_entries_first_across_archive_boundary() {
    let (mut store, mut pointer, _, _, _) = overwritten_history();
    pointer.history.push(entry(&mut store, "latest", &[]));
    let mut runs = Vec::new();
    visit_history_entries(
        &mut store,
        "conn",
        &pointer,
        TIMEOUT,
        &mut HistoryReadContext::new(TIMEOUT, None),
        |_, entry, _, _| {
            runs.push(entry.run_id.clone());
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(runs, ["latest", "current", "old"]);
}

#[test]
fn inline_history_objects_remain_protected_without_an_inventory() {
    let mut store = Store::default();
    let kept = data("legacy", 0);
    let lost = data("lost", 0);
    let mut inline_entry = entry(&mut store, "legacy", &[]);
    inline_entry.objects = vec![kept.clone()];
    inline_entry.prepared_record = None;
    let mut pointer = CommitPointer::empty();
    pointer.history.push(inline_entry);
    let listed = [&kept, &lost];
    let input = candidates(&listed);
    let remaining = unreferenced_history_candidates(
        &mut store,
        "conn",
        &pointer,
        &input,
        TIMEOUT,
        &mut HistoryReadContext::new(TIMEOUT, None),
        visit_test_inventory,
    )
    .unwrap();
    assert_eq!(remaining, HashSet::from([lost.path.as_str()]));
}

#[test]
fn missing_or_corrupt_historical_inventory_never_returns_partial_candidates() {
    for corrupt in [false, true] {
        let (mut store, pointer, _old, current, lost) = overwritten_history();
        let path = "test-inventory/old.json";
        if corrupt {
            store.objects.get_mut(path).unwrap().bytes.push(b' ');
        } else {
            store.objects.remove(path);
        }
        let listed = [&current, &lost];
        let input = candidates(&listed);
        let mut history = HistoryReadContext::new(TIMEOUT, None);
        assert!(
            unreferenced_history_candidates(
                &mut store,
                "conn",
                &pointer,
                &input,
                TIMEOUT,
                &mut history,
                visit_test_inventory,
            )
            .is_err()
        );
        assert_eq!(input.len(), 2);
    }
}

#[test]
fn missing_archive_fails_even_after_all_candidates_were_struck() {
    let (mut store, pointer, _old, current, _lost) = overwritten_history();
    store
        .objects
        .remove(&pointer.archive_head.as_ref().unwrap().path);
    let listed = [&current];
    let input = candidates(&listed);
    let mut history = HistoryReadContext::new(TIMEOUT, None);
    assert!(
        unreferenced_history_candidates(
            &mut store,
            "conn",
            &pointer,
            &input,
            TIMEOUT,
            &mut history,
            visit_test_inventory,
        )
        .is_err()
    );
    assert_eq!(input.len(), 1);
}

#[test]
fn cancellation_during_inventory_read_does_not_return_a_gc_decision() {
    let (mut store, pointer, old, current, _lost) = overwritten_history();
    let flag = Arc::new(AtomicBool::new(false));
    store.cancel_on_read = Some(("test-inventory/old.json".into(), flag.clone()));
    let signal = Signal(flag);
    let listed = [&old, &current];
    let input = candidates(&listed);
    let mut history = HistoryReadContext::new(TIMEOUT, Some(&signal));
    let result = unreferenced_history_candidates(
        &mut store,
        "conn",
        &pointer,
        &input,
        TIMEOUT,
        &mut history,
        visit_test_inventory,
    );
    assert!(matches!(
        result,
        Err(CommitError::HistoryRead(diagnostic))
            if diagnostic.failure == HistoryReadFailure::Cancelled
    ));
    assert_eq!(input.len(), 2);
}

#[test]
fn one_deadline_covers_all_inventory_callbacks() {
    let (mut store, pointer, old, current, _lost) = overwritten_history();
    let listed = [&old, &current];
    let input = candidates(&listed);
    let mut history = HistoryReadContext::new(TIMEOUT, None);
    let result = unreferenced_history_candidates(
        &mut store,
        "conn",
        &pointer,
        &input,
        TIMEOUT,
        &mut history,
        |store, entry, timeout, history, visit| {
            visit_test_inventory(store, entry, timeout, history, visit)?;
            history.simulate_elapsed(TIMEOUT);
            Ok(())
        },
    );
    assert!(matches!(
        result,
        Err(CommitError::HistoryRead(diagnostic))
            if diagnostic.failure == HistoryReadFailure::DeadlineExceeded
    ));
    assert_eq!(input.len(), 2);
}

#[test]
fn inventories_are_visited_as_individual_batches() {
    let mut store = Store::default();
    let mut pointer = CommitPointer::empty();
    for index in 0..128 {
        let run = format!("run{index}");
        pointer
            .history
            .push(entry(&mut store, &run, &[data(&run, 0)]));
    }
    let input = HashSet::new();
    let mut history = HistoryReadContext::new(TIMEOUT, None);
    let mut batches = 0;
    let mut largest_batch = 0;
    let result = unreferenced_history_candidates(
        &mut store,
        "conn",
        &pointer,
        &input,
        TIMEOUT,
        &mut history,
        |store, entry, timeout, history, visit| {
            visit_test_inventory(store, entry, timeout, history, &mut |objects| {
                batches += 1;
                largest_batch = largest_batch.max(objects.len());
                visit(objects);
            })
        },
    )
    .unwrap();
    assert!(result.is_empty());
    assert_eq!((batches, largest_batch), (128, 1));
}

#[test]
fn real_segmented_inventory_protects_overwritten_objects_and_fails_closed() {
    use crate::commit::run_inventory::{RunInventory, RunInventoryIdentity, visit_inventory};

    let (mut store, pointer, old, current, lost) = overwritten_history();
    let mut inventories: HashMap<String, RunInventory> = HashMap::new();
    for (run, objects) in [
        (
            "old",
            (0..130).map(|index| data("old", index)).collect::<Vec<_>>(),
        ),
        ("current", vec![current.clone()]),
    ] {
        let identity = RunInventoryIdentity {
            pipeline_id: "conn".into(),
            run_id: run.into(),
            attempt_id: "attempt".into(),
            stream: "items".into(),
            carried: Vec::new(),
        };
        let inventory = crate::commit::run_inventory::write_inventory(
            &mut store,
            &identity,
            &objects,
            TIMEOUT,
            &mut HistoryReadContext::new(TIMEOUT, None),
            &chrono::Utc::now,
        )
        .unwrap();
        inventories.insert(run.into(), inventory);
    }
    assert!(inventories["old"].segments.len() > 1);
    let listed = [&old, &current, &lost];
    let input = candidates(&listed);
    let run = |store: &mut Store, history: &mut HistoryReadContext<'_>| {
        unreferenced_history_candidates(
            store,
            "conn",
            &pointer,
            &input,
            TIMEOUT,
            history,
            |store, entry, timeout, history, strike| {
                // The production caller must obtain this descriptor from the authenticated
                // entry, and prove carried scopes rather than copying them from it.
                let inventory = inventories
                    .get(&entry.run_id)
                    .ok_or(CommitError::InvalidManifest)?;
                let expected = RunInventoryIdentity {
                    pipeline_id: "conn".into(),
                    run_id: entry.run_id.clone(),
                    attempt_id: entry.attempt_id.clone(),
                    stream: entry.stream.clone(),
                    carried: Vec::new(),
                };
                visit_inventory(
                    store,
                    &expected,
                    inventory,
                    timeout,
                    history,
                    |_, objects, _| {
                        strike(objects);
                        Ok(false)
                    },
                )?;
                Ok(())
            },
        )
    };

    let result = run(&mut store, &mut HistoryReadContext::new(TIMEOUT, None)).unwrap();
    assert_eq!(result, HashSet::from([lost.path.as_str()]));

    let path = inventories["old"]
        .segments
        .last()
        .unwrap()
        .data
        .path
        .clone();
    let last = store.objects.remove(&path).unwrap();
    assert!(run(&mut store, &mut HistoryReadContext::new(TIMEOUT, None)).is_err());
    store.objects.insert(path.clone(), last);
    store.objects.get_mut(&path).unwrap().bytes.push(b'!');
    assert!(run(&mut store, &mut HistoryReadContext::new(TIMEOUT, None)).is_err());
    assert_eq!(input.len(), 3);
}
