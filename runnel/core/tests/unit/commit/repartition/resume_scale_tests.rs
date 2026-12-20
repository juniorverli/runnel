//! Synthetic references exercise scale and lifecycle, without allocating object payloads.
use super::*;
use crate::commit::tests::{
    MemoryStore, checkpoint, commit_for_test, identity, lease_policy, now, object, prepared,
    test_manifest_inputs,
};
use crate::commit::*;
use crate::execution::NeverCancelled;
use serde_json::json;

pub(super) const TIMEOUT: Duration = Duration::from_secs(240);
const COUNT: usize = 4097;
const INPUT_BYTES: u64 = 1024 * 1024;
pub(super) const POINTER: &str = "pipelines/conn/commit-pointer.json";

struct SegmentReadMeter<'a> {
    inner: &'a mut MemoryStore,
    reads: usize,
    by_path: std::collections::BTreeMap<String, usize>,
}

/// Fail only when publication re-verifies an already confirmed output.
struct FinalCapacityFault<'a> {
    inner: &'a mut MemoryStore,
    error: CommitError,
    output_checks: usize,
    fail_reconciliation: bool,
}

impl CommitControlPort for FinalCapacityFault<'_> {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        if self.fail_reconciliation && self.output_checks == 2 {
            self.fail_reconciliation = false;
            return Err(CommitError::StoreFailure);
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
    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        if object.path == output("first", 0).path {
            self.output_checks += 1;
            if self.output_checks == 2 {
                return Err(self.error);
            }
        }
        self.inner.verify_output(object, timeout)
    }
}

struct AdvancingStore<'a> {
    inner: &'a mut MemoryStore,
    clock: std::sync::Arc<std::sync::Mutex<DateTime<Utc>>>,
    source_paths: std::collections::BTreeSet<String>,
    source_reads: std::sync::Arc<std::sync::Mutex<std::collections::BTreeMap<String, usize>>>,
    renewals: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl CommitControlPort for AdvancingStore<'_> {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        *self.clock.lock().unwrap() += chrono::Duration::milliseconds(250);
        if self.source_paths.contains(path) {
            *self
                .source_reads
                .lock()
                .unwrap()
                .entry(path.to_owned())
                .or_default() += 1;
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
        let extended = if path == POINTER {
            let old = self
                .inner
                .objects
                .get(path)
                .and_then(|object| decode_pointer(&object.bytes).ok());
            let new = decode_pointer(&bytes).ok();
            old.and_then(|p| p.active_run)
                .zip(new.and_then(|p| p.active_run))
                .is_some_and(|(old, new)| {
                    old.owner == new.owner && new.lease_deadline > old.lease_deadline
                })
        } else {
            false
        };
        let result = self
            .inner
            .compare_and_swap(path, expected, bytes, timeout)?;
        if extended && matches!(result, CasResult::Written { .. }) {
            self.renewals
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        Ok(result)
    }
    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.inner.verify_output(object, timeout)
    }
}

impl CommitControlPort for SegmentReadMeter<'_> {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        if path.starts_with("pipelines/conn/view-segments/") {
            self.reads += 1;
            *self.by_path.entry(path.to_owned()).or_default() += 1;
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

    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.inner.verify_output(object, timeout)
    }
}

pub(super) fn fixture(count: usize) -> (MemoryStore, RepartitionPlan, CommitPointer) {
    fixture_with(count, "", false)
}

/// `prefix` nests the destination (producer objects live under it); `with_other` adds a second,
/// unselected stream whose view and metadata a maintenance run must leave alone.
pub(super) fn fixture_with(
    count: usize,
    prefix: &str,
    with_other: bool,
) -> (MemoryStore, RepartitionPlan, CommitPointer) {
    let prefix_path = if prefix.is_empty() {
        String::new()
    } else {
        format!("{prefix}/")
    };
    let mut store = MemoryStore::default();
    let source_doc = json!({"type":"record", "name":"source"});
    let target_doc = json!({"type":"record", "name":"target"});
    let mut source = identity("source", "avro");
    source.schema = crate::mapping::schema_document_identity(&source_doc).unwrap();
    let mut target = source.clone();
    target.schema = crate::mapping::schema_document_identity(&target_doc).unwrap();
    record_output_schema(&mut store, "conn", &source, &source_doc, TIMEOUT).unwrap();
    record_output_schema(&mut store, "conn", &target, &target_doc, TIMEOUT).unwrap();

    // Commit small producer batches, then make equivalent small view segments so
    // each bounded traversal reads a small batch rather than the entire inventory.
    let mut segments = Vec::new();
    for (batch, start) in (0..count).step_by(128).enumerate() {
        let run = format!("source-{batch:03}");
        let first_path = format!(
            "{prefix_path}_runnel/staging/conn/{run}/attempt/stream=items/part-{start:05}.avro"
        );
        let mut produced = prepared(&run, "items", WriteMode::Append, &first_path);
        produced.identity = source.clone();
        produced.objects = (start..(start + 128).min(count))
            .map(|index| {
                let mut item = object(
                    &format!(
                        "{prefix_path}_runnel/staging/conn/{run}/attempt/stream=items/part-{index:05}.avro"
                    ),
                    index as u64 + 1,
                );
                item.bytes = INPUT_BYTES;
                item
            })
            .collect();
        let segment = ViewSegment {
            schema_version: VIEW_SEGMENT_SCHEMA_VERSION,
            pipeline_id: "conn".into(),
            stream: "items".into(),
            objects: produced.objects.clone(),
        };
        commit_for_test(&mut store, produced, TIMEOUT).unwrap();
        let bytes = serde_json::to_vec(&segment).unwrap();
        let sha256 = hex::encode(Sha256::digest(&bytes));
        let path = view_segment_path("conn", &sha256);
        let generation = match store.create_immutable(&path, bytes.clone(), TIMEOUT) {
            Ok(generation) => generation,
            Err(_) => store.read(&path, TIMEOUT).unwrap().unwrap().generation,
        };
        segments.push(ViewSegmentRef {
            path,
            generation,
            sha256,
            bytes: bytes.len() as u64,
            objects: segment.objects.len() as u64,
        });
    }
    let current = store.read(POINTER, TIMEOUT).unwrap().unwrap();
    let mut pointer = decode_pointer(&current.bytes).unwrap();
    pointer.streams.insert(
        "items".into(),
        StreamView {
            identity: source,
            objects: Vec::new(),
            segments,
            previous_identities: Vec::new(),
            identity_reset: false,
        },
    );
    pointer
        .cursor_states
        .insert("items".into(), checkpoint("cursor"));
    pointer.metadata_generations.insert(
        "items".into(),
        RecordGeneration {
            published_id: 1,
            reservation: RecordReservation {
                run_id: "source-000".into(),
                generation_id: 1,
                extracted_at: now(),
                next_ordinal: count as u64,
                loaded_at: None,
            },
            published_loaded_at: None,
        },
    );
    if with_other {
        pointer
            .streams
            .insert("other".into(), pointer.streams["items"].clone());
        pointer.metadata_generations.insert(
            "other".into(),
            pointer.metadata_generations["items"].clone(),
        );
    }
    pointer.schema_version = pointer
        .schema_version
        .max(POINTER_SCHEMA_VERSION_RECORD_METADATA);
    assert!(matches!(
        store
            .compare_and_swap(
                POINTER,
                Some(current.generation),
                serde_json::to_vec(&pointer).unwrap(),
                TIMEOUT
            )
            .unwrap(),
        CasResult::Written { .. }
    ));
    let plan = plan_repartition_segmented(
        &mut store,
        "conn",
        "items",
        &"b".repeat(64),
        &"d".repeat(64),
        &"f".repeat(64),
        "gcs",
        "test-bucket",
        prefix,
        WriteMode::Append,
        target,
        TIMEOUT,
    )
    .unwrap();
    (store, plan, pointer)
}

pub(super) fn output_for(run: &str, attempt: &str, index: u64) -> ObjectRef {
    object(
        &format!(
            "_runnel/staging/conn/{run}/{attempt}/stream=items/partition_date=2026-01-01/part-{index:05}.avro"
        ),
        index + 1,
    )
}

pub(super) fn output(attempt: &str, index: u64) -> ObjectRef {
    output_for("maintenance", attempt, index)
}

fn add_fixture_segments(
    store: &mut MemoryStore,
    objects: &[ObjectRef],
    chunk_size: usize,
    segments: &mut Vec<ViewSegmentRef>,
) -> Result<(), CommitError> {
    for chunk in objects.chunks(chunk_size) {
        let segment = ViewSegment {
            schema_version: VIEW_SEGMENT_SCHEMA_VERSION,
            pipeline_id: "conn".into(),
            stream: "items".into(),
            objects: chunk.to_vec(),
        };
        let bytes = serde_json::to_vec(&segment).map_err(|_| CommitError::InvalidPointer)?;
        let sha256 = hex::encode(Sha256::digest(&bytes));
        let path = view_segment_path("conn", &sha256);
        let generation = match store.create_immutable(&path, bytes.clone(), TIMEOUT) {
            Ok(generation) => generation,
            Err(_) => {
                store
                    .read(&path, TIMEOUT)?
                    .ok_or(CommitError::StoreFailure)?
                    .generation
            }
        };
        segments.push(ViewSegmentRef {
            path,
            generation,
            sha256,
            bytes: bytes.len() as u64,
            objects: chunk.len() as u64,
        });
    }
    Ok(())
}

#[test]
fn segmented_snapshot_resume_and_publish_more_than_old_bounds() {
    let (mut store, plan, before) = fixture(COUNT);
    assert_eq!(plan.source_object_count(), COUNT as u64);
    assert_eq!(plan.source_byte_count(), Some(COUNT as u64 * INPUT_BYTES));
    assert!(plan.source_byte_count().unwrap() > 4 * 1024 * 1024 * 1024);
    assert!(plan.source_objects.is_empty());
    assert!(serde_json::to_vec(&plan).unwrap().len() < 32 * 1024);

    let binding = "c".repeat(64);
    let error = run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "first",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding,
        |control, plan, handle, mut position| {
            assert_eq!(position, MaintenancePosition::default());
            let input = next_repartition_input(control, plan, 0, TIMEOUT)?.unwrap();
            let invalid = MaintenancePosition {
                next_input: 1,
                input_bytes: input.bytes - 1,
                input_records: input.records,
                output_objects: 1,
            };
            assert!(
                confirm_repartition_input(
                    control,
                    handle,
                    invalid,
                    vec![output("first", 0)],
                    &now,
                    TIMEOUT
                )
                .is_err()
            );
            assert!(handle.maintenance_position().is_none());
            for index in 0..33 {
                let input = next_repartition_input(control, plan, index, TIMEOUT)?.unwrap();
                position.next_input += 1;
                position.input_bytes += input.bytes;
                position.input_records += input.records;
                position.output_objects += 1;
                confirm_repartition_input(
                    control,
                    handle,
                    position.clone(),
                    vec![output("first", index)],
                    &now,
                    TIMEOUT,
                )?;
            }
            Err(CommitError::StoreFailure)
        },
    );
    assert!(error.is_err());
    let failed = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    assert_eq!(failed.streams, before.streams);
    assert_eq!(failed.cursor_states, before.cursor_states);
    assert_eq!(failed.metadata_generations, before.metadata_generations);
    assert!(failed.continuations.contains_key("items"));

    let wrong_binding = "e".repeat(64);
    assert!(
        run_repartition_resumable(
            &mut store,
            &plan,
            "maintenance",
            "wrong",
            "owner",
            &now,
            &NeverCancelled,
            lease_policy(),
            TIMEOUT,
            test_manifest_inputs(vec!["items".into()]),
            &wrong_binding,
            |_, _, _, _| panic!("changed limits binding must not invoke rewrite")
        )
        .is_err()
    );
    assert_eq!(
        decode_pointer(&store.objects[POINTER].bytes)
            .unwrap()
            .streams,
        before.streams
    );

    let result = run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "second",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding,
        |control, plan, handle, mut position| {
            assert_eq!(position.next_input, 33);
            assert_eq!(position.input_bytes, 33 * INPUT_BYTES);
            assert_eq!(position.output_objects, 33);
            let start = position.next_input;
            let mut cursor = RepartitionCursor::new(plan)?;
            cursor.seek(start)?;
            while position.next_input < plan.source_object_count() {
                let batch = cursor.next_batch(control, TIMEOUT)?;
                assert!(!batch.is_empty());
                for input in batch {
                    let index = position.next_input;
                    position.next_input += 1;
                    position.input_bytes = position.input_bytes.checked_add(input.bytes).unwrap();
                    position.input_records += input.records;
                    position.output_objects += 1;
                    confirm_repartition_input(
                        control,
                        handle,
                        position.clone(),
                        vec![output("second", index - start)],
                        &now,
                        TIMEOUT,
                    )?;
                }
            }
            Ok(())
        },
    )
    .unwrap();
    assert!(!result.reused);
    let after = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    assert_eq!(after.cursor_states, before.cursor_states);
    assert_eq!(after.metadata_generations, before.metadata_generations);
    assert_eq!(after.streams["items"].identity, plan.target_identity);
    assert!(after.streams["items"].objects.is_empty());
    assert!(!after.continuations.contains_key("items"));
    let mut count = 0_u64;
    let mut largest_batch_bytes = 0;
    assert!(
        visit_stream_view_for_read(&mut store, "conn", "items", TIMEOUT, |_, _, batch, _| {
            largest_batch_bytes = largest_batch_bytes.max(serde_json::to_vec(batch).unwrap().len());
            for item in batch {
                let expected = if count < 33 {
                    output("first", count)
                } else {
                    output("second", count - 33)
                };
                assert_eq!(*item, expected);
                count += 1;
            }
            Ok(())
        })
        .unwrap()
    );
    assert_eq!(count, COUNT as u64);
    assert!(largest_batch_bytes <= MAX_POINTER_BYTES);
    assert!(
        repartition_completed_resumable(&mut store, &plan, "maintenance", &binding, TIMEOUT)
            .unwrap()
    );

    // The next run proves provenance against this large v2 terminal. Instrument
    // the shared store: a complete rescan for every source batch is quadratic.
    // Seed a valid historical v2 terminal and view with the same exact ordered
    // refs but different boundaries: source chunks of 128 and terminal chunks
    // of 64. This models earlier small-segment publication without assuming
    // today's packing and exposes a full terminal rescan per source batch.
    let mut split_segments = Vec::new();
    let mut terminal_segments = Vec::new();
    let mut source_buffer = Vec::new();
    let mut terminal_buffer = Vec::new();
    visit_stream_view_for_read(&mut store, "conn", "items", TIMEOUT, |store, _, refs, _| {
        for reference in refs {
            source_buffer.push(reference.clone());
            terminal_buffer.push(reference.clone());
            if source_buffer.len() == 128 {
                add_fixture_segments(store, &source_buffer, 128, &mut split_segments)?;
                source_buffer.clear();
            }
            if terminal_buffer.len() == 64 {
                add_fixture_segments(store, &terminal_buffer, 64, &mut terminal_segments)?;
                terminal_buffer.clear();
            }
        }
        Ok(())
    })
    .unwrap();
    add_fixture_segments(&mut store, &source_buffer, 128, &mut split_segments).unwrap();
    add_fixture_segments(&mut store, &terminal_buffer, 64, &mut terminal_segments).unwrap();
    let current = store.read(POINTER, TIMEOUT).unwrap().unwrap();
    let mut split_pointer = decode_pointer(&current.bytes).unwrap();
    split_pointer.streams.get_mut("items").unwrap().segments = split_segments;
    let reference = split_pointer
        .terminal_outcomes
        .iter_mut()
        .find(|reference| reference.path.starts_with("maintenance/conn/maintenance/"))
        .unwrap();
    let terminal = &mut store.objects.get_mut(&reference.path).unwrap().bytes;
    let mut record: RepartitionRecord = serde_json::from_slice(terminal).unwrap();
    assert_eq!(record.version, 2);
    record.output_segments = terminal_segments;
    *terminal = serde_json::to_vec(&record).unwrap();
    reference.bytes = terminal.len() as u64;
    reference.sha256 = hex::encode(Sha256::digest(&*terminal));
    decode_repartition_record(reference, terminal).unwrap();
    let terminal_segment_count = record.output_segments.len();
    assert!(matches!(
        store
            .compare_and_swap(
                POINTER,
                Some(current.generation),
                serde_json::to_vec(&split_pointer).unwrap(),
                TIMEOUT
            )
            .unwrap(),
        CasResult::Written { .. }
    ));
    let source_segments = split_pointer.streams["items"].segments.len();
    assert!(source_segments > 30);
    assert!(terminal_segment_count > 30);
    assert_ne!(source_segments, terminal_segment_count);

    // A same-path object with a changed generation is not a member of the
    // producer terminal, even though this synthetic store accepts its bytes.
    let first = &split_pointer.streams["items"].segments[0];
    let original_segment = store.read(&first.path, TIMEOUT).unwrap().unwrap();
    let mut tampered: ViewSegment = serde_json::from_slice(&original_segment.bytes).unwrap();
    tampered.objects[0].generation += 1;
    let mut replacement = Vec::new();
    add_fixture_segments(&mut store, &tampered.objects, 128, &mut replacement).unwrap();
    let mut bad_pointer = split_pointer.clone();
    bad_pointer.streams.get_mut("items").unwrap().segments[0] = replacement.remove(0);
    let generation = store.read(POINTER, TIMEOUT).unwrap().unwrap().generation;
    assert!(matches!(
        store
            .compare_and_swap(
                POINTER,
                Some(generation),
                serde_json::to_vec(&bad_pointer).unwrap(),
                TIMEOUT
            )
            .unwrap(),
        CasResult::Written { .. }
    ));
    assert!(
        plan_repartition_segmented(
            &mut store,
            "conn",
            "items",
            &"b".repeat(64),
            &"d".repeat(64),
            &"f".repeat(64),
            "gcs",
            "test-bucket",
            "",
            WriteMode::Append,
            plan.source_identity.clone(),
            TIMEOUT,
        )
        .is_err()
    );
    let generation = store.read(POINTER, TIMEOUT).unwrap().unwrap().generation;
    assert!(matches!(
        store
            .compare_and_swap(
                POINTER,
                Some(generation),
                serde_json::to_vec(&split_pointer).unwrap(),
                TIMEOUT
            )
            .unwrap(),
        CasResult::Written { .. }
    ));
    let mut metered = SegmentReadMeter {
        inner: &mut store,
        reads: 0,
        by_path: Default::default(),
    };
    let second_plan = plan_repartition_segmented(
        &mut metered,
        "conn",
        "items",
        &"b".repeat(64),
        &"d".repeat(64),
        &"f".repeat(64),
        "gcs",
        "test-bucket",
        "",
        WriteMode::Append,
        plan.source_identity.clone(),
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(second_plan.source_object_count(), COUNT as u64);
    run_repartition_resumable(
        &mut metered,
        &second_plan,
        "maintenance2",
        "attempt",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding,
        |control, plan, handle, mut position| {
            let mut cursor = RepartitionCursor::new(plan)?;
            cursor.seek(position.next_input)?;
            while position.next_input < plan.source_object_count() {
                let batch = cursor.next_batch(control, TIMEOUT)?;
                assert!(!batch.is_empty());
                for input in batch {
                    let index = position.next_input;
                    position.next_input += 1;
                    position.input_bytes += input.bytes;
                    position.input_records += input.records;
                    position.output_objects += 1;
                    confirm_repartition_input(
                        control,
                        handle,
                        position.clone(),
                        vec![output_for("maintenance2", "attempt", index)],
                        &now,
                        TIMEOUT,
                    )?;
                }
            }
            Ok(())
        },
    )
    .unwrap();
    let reads = metered.reads;
    assert!(
        reads <= 20 * (source_segments + terminal_segment_count) + 256,
        "second maintenance made {reads} segment reads for {source_segments} source segments"
    );
    let hottest = metered.by_path.values().copied().max().unwrap_or(0);
    assert!(
        hottest <= 15,
        "a view or terminal segment was read {hottest} times for {source_segments} source segments"
    );
    let final_pointer = decode_pointer(&metered.inner.objects[POINTER].bytes).unwrap();
    assert_eq!(final_pointer.cursor_states, before.cursor_states);
    assert_eq!(
        final_pointer.metadata_generations,
        before.metadata_generations
    );
    let mut second_count = 0_u64;
    visit_stream_view_for_read(&mut metered, "conn", "items", TIMEOUT, |_, _, refs, _| {
        for item in refs {
            assert_eq!(*item, output_for("maintenance2", "attempt", second_count));
            second_count += 1;
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(second_count, COUNT as u64);
}

#[test]
fn resume_reconciles_adoption_checks_evidence_and_reuses_cross_attempt_provenance() {
    let (mut store, plan, before) = fixture(3);
    let binding = "c".repeat(64);
    let inputs = || test_manifest_inputs(vec!["items".into()]);
    let first = run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "first",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        inputs(),
        &binding,
        |control, plan, handle, mut position| {
            let source = next_repartition_input(control, plan, 0, TIMEOUT)?.unwrap();
            position.next_input = 1;
            position.input_bytes = source.bytes;
            position.input_records = source.records;
            position.output_objects = 1;
            confirm_repartition_input(
                control,
                handle,
                position.clone(),
                vec![output("first", 0)],
                &now,
                TIMEOUT,
            )?;

            let next = next_repartition_input(control, plan, 1, TIMEOUT)?.unwrap();
            let candidate = MaintenancePosition {
                next_input: 2,
                input_bytes: position.input_bytes + next.bytes,
                input_records: position.input_records + next.records,
                output_objects: 2,
            };
            for invalid in [output("first", 0), output("first", 2)] {
                assert!(
                    confirm_repartition_input(
                        control,
                        handle,
                        candidate.clone(),
                        vec![invalid],
                        &now,
                        TIMEOUT
                    )
                    .is_err()
                );
                assert_eq!(handle.maintenance_position(), Some(&position));
            }
            Err(CommitError::StoreFailure)
        },
    );
    assert!(first.is_err());
    assert_eq!(
        decode_pointer(&store.objects[POINTER].bytes)
            .unwrap()
            .streams,
        before.streams
    );

    // A confirmed output must still be verified when adopted, before any rewrite.
    for corrupt in [false, true] {
        let path = output("first", 0).path;
        if corrupt {
            store.corrupt_outputs.insert(path.clone());
        } else {
            store.missing_outputs.insert(path.clone());
        }
        let attempt = if corrupt { "corrupt" } else { "missing" };
        assert!(
            run_repartition_resumable(
                &mut store,
                &plan,
                "maintenance",
                attempt,
                "owner",
                &now,
                &NeverCancelled,
                lease_policy(),
                TIMEOUT,
                inputs(),
                &binding,
                |_, _, _, _| panic!("must not rewrite with invalid confirmed output"),
            )
            .is_err()
        );
        store.missing_outputs.remove(&path);
        store.corrupt_outputs.remove(&path);
        assert_eq!(
            decode_pointer(&store.objects[POINTER].bytes)
                .unwrap()
                .streams,
            before.streams
        );
    }

    // Claim pointer CAS, record adoption CAS, then fail the registry CAS.
    // The continuation record is newer than the registered attempt list.
    store.conflict_on_cas = Some(store.cas_calls + 3);
    assert!(
        run_repartition_resumable(
            &mut store,
            &plan,
            "maintenance",
            "interrupted-adoption",
            "owner",
            &now,
            &NeverCancelled,
            lease_policy(),
            TIMEOUT,
            inputs(),
            &binding,
            |_, _, _, _| panic!("registry CAS must fail before rewrite"),
        )
        .is_err()
    );
    store.conflict_on_cas = None;
    let interrupted = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    assert_eq!(interrupted.streams, before.streams);
    let entry = &interrupted.continuations["items"];
    assert_eq!(entry.attempts.len(), 1);
    let record_path = format!("pipelines/conn/continuations/{}.json", entry.key);
    let record: ContinuationRecord =
        serde_json::from_slice(&store.objects[&record_path].bytes).unwrap();
    assert_eq!(record.attempts.len(), 2);
    assert_eq!(record.attempts[1].attempt_id, "interrupted-adoption");
    assert_eq!(record.maintenance_position.unwrap().next_input, 1);

    run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "final",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        inputs(),
        &binding,
        |control, plan, handle, mut position| {
            assert_eq!(position.next_input, 1);
            while position.next_input < plan.source_object_count() {
                let source =
                    next_repartition_input(control, plan, position.next_input, TIMEOUT)?.unwrap();
                let part = position.next_input - 1;
                position.next_input += 1;
                position.input_bytes += source.bytes;
                position.input_records += source.records;
                position.output_objects += 1;
                confirm_repartition_input(
                    control,
                    handle,
                    position.clone(),
                    vec![output("final", part)],
                    &now,
                    TIMEOUT,
                )?;
            }
            Ok(())
        },
    )
    .unwrap();
    let published = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    assert_eq!(published.cursor_states, before.cursor_states);
    assert_eq!(published.metadata_generations, before.metadata_generations);
    let mut first_outputs = Vec::new();
    visit_stream_view_for_read(&mut store, "conn", "items", TIMEOUT, |_, _, refs, _| {
        first_outputs.extend_from_slice(refs);
        Ok(())
    })
    .unwrap();
    assert_eq!(
        first_outputs,
        vec![output("first", 0), output("final", 0), output("final", 1)]
    );

    // The new planner must prove every producer against the segmented v2 terminal,
    // including refs produced by the earlier attempt, before a second rewrite.
    let next_plan = plan_repartition_segmented(
        &mut store,
        "conn",
        "items",
        &"b".repeat(64),
        &"d".repeat(64),
        &"f".repeat(64),
        "gcs",
        "test-bucket",
        "",
        WriteMode::Append,
        plan.source_identity.clone(),
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(next_plan.source_object_count(), 3);
    run_repartition_resumable(
        &mut store,
        &next_plan,
        "maintenance2",
        "attempt",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        inputs(),
        &binding,
        |control, plan, handle, mut position| {
            while position.next_input < plan.source_object_count() {
                let index = position.next_input;
                let source = next_repartition_input(control, plan, index, TIMEOUT)?.unwrap();
                assert_eq!(source, first_outputs[index as usize]);
                position.next_input += 1;
                position.input_bytes += source.bytes;
                position.input_records += source.records;
                position.output_objects += 1;
                confirm_repartition_input(
                    control,
                    handle,
                    position.clone(),
                    vec![output_for("maintenance2", "attempt", index)],
                    &now,
                    TIMEOUT,
                )?;
            }
            Ok(())
        },
    )
    .unwrap();
    let final_pointer = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    assert_eq!(final_pointer.cursor_states, before.cursor_states);
    assert_eq!(
        final_pointer.metadata_generations,
        before.metadata_generations
    );
    let mut index = 0;
    visit_stream_view_for_read(&mut store, "conn", "items", TIMEOUT, |_, _, refs, _| {
        for reference in refs {
            assert_eq!(*reference, output_for("maintenance2", "attempt", index));
            index += 1;
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(index, 3);
}

#[test]
fn deterministic_rewrite_failure_closes_generation_and_allows_new_plan() {
    let (mut store, plan, before) = fixture(2);
    let binding = "c".repeat(64);
    let result = run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "first",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding,
        |control, plan, handle, mut position| {
            let input = next_repartition_input(control, plan, 0, TIMEOUT)?.unwrap();
            position.next_input = 1;
            position.input_bytes = input.bytes;
            position.input_records = input.records;
            position.output_objects = 1;
            confirm_repartition_input(
                control,
                handle,
                position,
                vec![output("first", 0)],
                &now,
                TIMEOUT,
            )?;
            Err(CommitError::InvalidPreparedOutput)
        },
    );
    assert!(matches!(result, Err(CommitError::InvalidPreparedOutput)));
    let failed = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    assert_eq!(failed.streams, before.streams);
    assert_eq!(failed.cursor_states, before.cursor_states);
    assert_eq!(failed.metadata_generations, before.metadata_generations);
    assert!(failed.active_run.is_none());
    assert!(matches!(
        inspect_run_status(&mut store, "conn", "maintenance", TIMEOUT).unwrap(),
        Some(RunInspection::Terminal(status)) if status.status == TerminalStatus::Failed
    ));
    // A closed continuation may remain registered after a cleanup interruption;
    // either way it must no longer block a newly planned maintenance run.
    let new_plan = plan_repartition_segmented(
        &mut store,
        "conn",
        "items",
        &"b".repeat(64),
        &"d".repeat(64),
        &"f".repeat(64),
        "gcs",
        "test-bucket",
        "",
        WriteMode::Append,
        plan.target_identity.clone(),
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(new_plan.source_object_count(), 2);
    assert_eq!(new_plan.view_sha256, plan.view_sha256);
    assert_eq!(new_plan.checkpoint_sha256, plan.checkpoint_sha256);
    assert_eq!(new_plan.metadata_sha256, plan.metadata_sha256);
}

pub(super) fn rewrite_one<S: CommitControlPort>(
    control: &mut crate::execution::DestinationRunControl<'_, S>,
    plan: &RepartitionPlan,
    handle: &mut ContinuationHandle,
    mut position: MaintenancePosition,
) -> Result<(), CommitError> {
    assert_eq!(position, MaintenancePosition::default());
    let input = next_repartition_input(control, plan, 0, TIMEOUT)?.unwrap();
    position.next_input = 1;
    position.input_bytes = input.bytes;
    position.input_records = input.records;
    position.output_objects = 1;
    confirm_repartition_input(
        control,
        handle,
        position,
        vec![output("first", 0)],
        &now,
        TIMEOUT,
    )
}

#[test]
fn final_capacity_failure_closes_confirmed_generation_and_allows_a_new_plan() {
    for capacity_error in [
        CommitError::PointerTooLarge,
        CommitError::ArchiveEntryTooLarge,
    ] {
        let (mut store, plan, before) = fixture(1);
        let binding = "c".repeat(64);
        let mut fault = FinalCapacityFault {
            inner: &mut store,
            error: capacity_error,
            output_checks: 0,
            fail_reconciliation: false,
        };
        let result = run_repartition_resumable(
            &mut fault,
            &plan,
            "maintenance",
            "first",
            "owner",
            &now,
            &NeverCancelled,
            lease_policy(),
            TIMEOUT,
            test_manifest_inputs(vec!["items".into()]),
            &binding,
            rewrite_one,
        );
        assert!(matches!(result, Err(error) if error == capacity_error));
        assert_eq!(
            fault.output_checks, 2,
            "failure occurs after confirmation, during final verification"
        );

        let failed = decode_pointer(&store.objects[POINTER].bytes).unwrap();
        assert_eq!(failed.streams, before.streams);
        assert_eq!(failed.cursor_states, before.cursor_states);
        assert_eq!(failed.metadata_generations, before.metadata_generations);
        assert!(failed.active_run.is_none());
        assert!(
            matches!(inspect_run_status(&mut store, "conn", "maintenance", TIMEOUT).unwrap(),
            Some(RunInspection::Terminal(status)) if status.status == TerminalStatus::Failed)
        );
        assert!(matches!(
            run_repartition_resumable(
                &mut store,
                &plan,
                "maintenance",
                "retry",
                "owner",
                &now,
                &NeverCancelled,
                lease_policy(),
                TIMEOUT,
                test_manifest_inputs(vec!["items".into()]),
                &binding,
                |_, _, _, _| panic!(
                    "a terminal capacity failure must not rewrite the same inventory"
                ),
            ),
            Err(CommitError::RunAlreadyTerminal)
        ));

        let new_plan = plan_repartition_segmented(
            &mut store,
            "conn",
            "items",
            &"b".repeat(64),
            &"d".repeat(64),
            &"f".repeat(64),
            "gcs",
            "test-bucket",
            "",
            WriteMode::Append,
            plan.target_identity.clone(),
            TIMEOUT,
        )
        .unwrap();
        assert_eq!(new_plan.view_sha256, plan.view_sha256);
        assert_eq!(new_plan.checkpoint_sha256, plan.checkpoint_sha256);
        assert_eq!(new_plan.metadata_sha256, plan.metadata_sha256);
    }
}

#[test]
fn ambiguous_final_failures_preserve_confirmed_progress_for_retry() {
    for (error, fail_reconciliation) in [
        (CommitError::StoreFailure, false),
        (CommitError::PointerTooLarge, true),
    ] {
        let (mut store, plan, before) = fixture(1);
        let binding = "c".repeat(64);
        let mut fault = FinalCapacityFault {
            inner: &mut store,
            error,
            output_checks: 0,
            fail_reconciliation,
        };
        let result = run_repartition_resumable(
            &mut fault,
            &plan,
            "maintenance",
            "first",
            "owner",
            &now,
            &NeverCancelled,
            lease_policy(),
            TIMEOUT,
            test_manifest_inputs(vec!["items".into()]),
            &binding,
            rewrite_one,
        );
        assert!(matches!(result, Err(actual) if actual == error));
        assert_eq!(fault.output_checks, 2);
        let pointer = decode_pointer(&store.objects[POINTER].bytes).unwrap();
        assert_eq!(pointer.streams, before.streams);
        assert!(pointer.continuations.contains_key("items"));
        assert!(pointer.active_run.is_none());
        let result = run_repartition_resumable(
            &mut store,
            &plan,
            "maintenance",
            "retry",
            "owner",
            &now,
            &NeverCancelled,
            lease_policy(),
            TIMEOUT,
            test_manifest_inputs(vec!["items".into()]),
            &binding,
            |_, _, _, position| {
                assert_eq!(position.next_input, 1);
                assert_eq!(position.output_objects, 1);
                Ok(())
            },
        )
        .unwrap();
        assert!(!result.reused);
        let published = decode_pointer(&store.objects[POINTER].bytes).unwrap();
        assert_eq!(published.streams["items"].identity, plan.target_identity);
        assert_eq!(published.cursor_states, before.cursor_states);
        assert_eq!(published.metadata_generations, before.metadata_generations);
    }
}

#[test]
fn lost_final_cas_ack_reconciles_without_rewriting_or_republication() {
    let (mut store, plan, before) = fixture(1);
    // Claim, continuation record, registry, confirmed input, final pointer.
    let final_cas = store.cas_calls + 5;
    store.lose_cas_response_on = Some(final_cas);
    let binding = "c".repeat(64);
    let run = run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "first",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding,
        rewrite_one,
    )
    .unwrap();
    assert!(run.receipt.is_some());
    assert_eq!(store.cas_calls, final_cas);
    let published = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    assert_eq!(published.streams["items"].identity, plan.target_identity);
    assert_eq!(published.cursor_states, before.cursor_states);
    assert_eq!(published.metadata_generations, before.metadata_generations);
    assert!(published.active_run.is_none());
    assert_eq!(
        published
            .terminal_outcomes
            .iter()
            .filter(|r| r.path.starts_with("maintenance/conn/maintenance/"))
            .count(),
        1
    );
    let pointer_generation = store.objects[POINTER].generation;
    let cas_calls = store.cas_calls;
    let result = run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "retry",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding,
        |_, _, _, _| panic!("a committed retry must not rewrite"),
    )
    .unwrap();
    assert!(result.reused);
    assert_eq!(store.cas_calls, cas_calls);
    assert_eq!(store.objects[POINTER].generation, pointer_generation);
    let mut actual = Vec::new();
    visit_stream_view_for_read(&mut store, "conn", "items", TIMEOUT, |_, _, refs, _| {
        actual.extend_from_slice(refs);
        Ok(())
    })
    .unwrap();
    assert_eq!(actual, vec![output("first", 0)]);
}

#[test]
fn competing_owner_at_final_cas_fences_stale_publication() {
    let (mut store, plan, before) = fixture(1);
    let final_cas = store.cas_calls + 5;
    store.fence_on_conflict_call = Some(final_cas);
    let binding = "c".repeat(64);
    let result = run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "first",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding,
        rewrite_one,
    );
    assert!(result.is_err());
    assert!(store.cas_calls >= final_cas);
    let after = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    assert_eq!(after.streams, before.streams);
    assert_eq!(after.cursor_states, before.cursor_states);
    assert_eq!(after.metadata_generations, before.metadata_generations);
    assert_eq!(after.active_run.as_ref().unwrap().owner, "new-owner");
    assert!(
        after
            .terminal_outcomes
            .iter()
            .all(|r| !r.path.starts_with("maintenance/conn/maintenance/"))
    );
    assert!(
        !repartition_completed_resumable(&mut store, &plan, "maintenance", &binding, TIMEOUT)
            .unwrap()
    );
}

#[test]
fn expired_maintenance_resumes_past_three_attempts_but_refuses_after_eight() {
    for expiry_count in [3usize, MAX_CONTINUATION_ATTEMPTS] {
        let (mut store, plan, before) = fixture(expiry_count + 1);
        let clock = std::sync::Mutex::new(now());
        let clock_fn = || *clock.lock().unwrap();
        let binding = "c".repeat(64);
        for index in 0..expiry_count {
            let attempt = format!("expired-{index}");
            let result = run_repartition_resumable(
                &mut store,
                &plan,
                "maintenance",
                &attempt,
                "owner",
                &clock_fn,
                &NeverCancelled,
                lease_policy(),
                TIMEOUT,
                test_manifest_inputs(vec!["items".into()]),
                &binding,
                |control, plan, handle, mut position| {
                    assert_eq!(position.next_input, index as u64);
                    let input =
                        next_repartition_input(control, plan, position.next_input, TIMEOUT)?
                            .unwrap();
                    position.next_input += 1;
                    position.input_bytes += input.bytes;
                    position.input_records += input.records;
                    position.output_objects += 1;
                    confirm_repartition_input(
                        control,
                        handle,
                        position,
                        vec![output(&attempt, 0)],
                        &clock_fn,
                        TIMEOUT,
                    )?;
                    // Simulate a worker disappearing beyond TTL and tolerated skew.
                    let mut time = clock.lock().unwrap();
                    *time += chrono::Duration::seconds(35);
                    Err(CommitError::StoreFailure)
                },
            );
            assert!(result.is_err(), "attempt {index}");
            let pointer = decode_pointer(&store.objects[POINTER].bytes).unwrap();
            assert_eq!(pointer.streams, before.streams);
            assert_eq!(pointer.cursor_states, before.cursor_states);
            assert_eq!(pointer.metadata_generations, before.metadata_generations);
            assert!(
                pointer.active_run.is_some(),
                "expired owner remains for recovery"
            );
        }
        let result = run_repartition_resumable(
            &mut store,
            &plan,
            "maintenance",
            "last",
            "owner",
            &clock_fn,
            &NeverCancelled,
            lease_policy(),
            TIMEOUT,
            test_manifest_inputs(vec!["items".into()]),
            &binding,
            |control, plan, handle, mut position| {
                assert_eq!(position.next_input, expiry_count as u64);
                let input =
                    next_repartition_input(control, plan, position.next_input, TIMEOUT)?.unwrap();
                position.next_input += 1;
                position.input_bytes += input.bytes;
                position.input_records += input.records;
                position.output_objects += 1;
                confirm_repartition_input(
                    control,
                    handle,
                    position,
                    vec![output("last", 0)],
                    &clock_fn,
                    TIMEOUT,
                )
            },
        );
        let pointer = decode_pointer(&store.objects[POINTER].bytes).unwrap();
        assert_eq!(pointer.cursor_states, before.cursor_states);
        assert_eq!(pointer.metadata_generations, before.metadata_generations);
        if expiry_count == 3 {
            assert!(
                result.is_ok(),
                "matching maintenance must resume after three expiries"
            );
            assert_eq!(pointer.streams["items"].identity, plan.target_identity);
            let mut outputs = Vec::new();
            visit_stream_view_for_read(&mut store, "conn", "items", TIMEOUT, |_, _, refs, _| {
                outputs.extend_from_slice(refs);
                Ok(())
            })
            .unwrap();
            assert_eq!(outputs.len(), 4);
            for (index, item) in outputs.iter().take(3).enumerate() {
                assert_eq!(*item, output(&format!("expired-{index}"), 0));
            }
            assert_eq!(outputs[3], output("last", 0));
        } else {
            assert!(result.is_err(), "eight exhausted attempts must not restart");
            assert_eq!(pointer.streams, before.streams);
            assert!(pointer.active_run.is_none());
        }
    }
}

#[test]
fn slow_preflight_and_confirmed_prefix_replay_renew_the_lease() {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    let (mut store, initial_plan, before) = fixture(65);
    let mut segments = Vec::new();
    visit_stream_view_for_read(&mut store, "conn", "items", TIMEOUT, |store, _, refs, _| {
        add_fixture_segments(store, refs, 1, &mut segments)
    })
    .unwrap();
    assert_eq!(segments.len(), 65);
    let source_paths = segments
        .iter()
        .map(|segment| segment.path.clone())
        .collect();
    let pointer = store.read(POINTER, TIMEOUT).unwrap().unwrap();
    let mut split = decode_pointer(&pointer.bytes).unwrap();
    split.streams.get_mut("items").unwrap().segments = segments;
    assert!(matches!(
        store
            .compare_and_swap(
                POINTER,
                Some(pointer.generation),
                serde_json::to_vec(&split).unwrap(),
                TIMEOUT
            )
            .unwrap(),
        CasResult::Written { .. }
    ));
    let plan = plan_repartition_segmented(
        &mut store,
        "conn",
        "items",
        &"b".repeat(64),
        &"d".repeat(64),
        &"f".repeat(64),
        "gcs",
        "test-bucket",
        "",
        WriteMode::Append,
        initial_plan.target_identity.clone(),
        TIMEOUT,
    )
    .unwrap();
    let clock = Arc::new(Mutex::new(now()));
    let clock_fn = || *clock.lock().unwrap();
    let source_reads = Arc::new(Mutex::new(std::collections::BTreeMap::new()));
    let renewals = Arc::new(AtomicUsize::new(0));
    let mut slow = AdvancingStore {
        inner: &mut store,
        clock: clock.clone(),
        source_paths,
        source_reads: source_reads.clone(),
        renewals: renewals.clone(),
    };
    let binding = "c".repeat(64);
    let start = clock_fn();
    let first = run_repartition_resumable(
        &mut slow,
        &plan,
        "maintenance",
        "first",
        "owner",
        &clock_fn,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding,
        |control, plan, handle, mut position| {
            assert!(clock_fn() - start >= chrono::Duration::seconds(10));
            assert!(
                renewals.load(Ordering::SeqCst) > 0,
                "preflight must renew the lease"
            );
            let mut cursor = RepartitionCursor::new(plan)?;
            while position.next_input < 64 {
                let batch = cursor.next_batch(control, TIMEOUT)?;
                for input in batch {
                    let part = position.next_input;
                    position.next_input += 1;
                    position.input_bytes += input.bytes;
                    position.input_records += input.records;
                    position.output_objects += 1;
                    confirm_repartition_input(
                        control,
                        handle,
                        position.clone(),
                        vec![output("first", part)],
                        &clock_fn,
                        TIMEOUT,
                    )?;
                }
            }
            Err(CommitError::StoreFailure)
        },
    );
    assert!(first.is_err());
    let prior_reads = source_reads.lock().unwrap().clone();
    let prior_renewals = renewals.load(Ordering::SeqCst);
    let second_start = clock_fn();
    run_repartition_resumable(
        &mut slow,
        &plan,
        "maintenance",
        "second",
        "owner",
        &clock_fn,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding,
        |control, plan, handle, mut position| {
            assert_eq!(position.next_input, 64);
            let reads = source_reads.lock().unwrap();
            let reread_twice = reads
                .iter()
                .filter(|(path, count)| **count >= prior_reads.get(*path).copied().unwrap_or(0) + 2)
                .count();
            assert!(
                reread_twice >= 64,
                "preflight and confirmed prefix should each read their source segments"
            );
            assert!(clock_fn() - second_start >= chrono::Duration::seconds(20));
            assert!(
                renewals.load(Ordering::SeqCst) >= prior_renewals + 2,
                "preflight and prefix replay must each have time to renew"
            );
            drop(reads);
            let input =
                next_repartition_input(control, plan, position.next_input, TIMEOUT)?.unwrap();
            position.next_input += 1;
            position.input_bytes += input.bytes;
            position.input_records += input.records;
            position.output_objects += 1;
            confirm_repartition_input(
                control,
                handle,
                position,
                vec![output("second", 0)],
                &clock_fn,
                TIMEOUT,
            )
        },
    )
    .unwrap();
    let after = decode_pointer(&slow.inner.objects[POINTER].bytes).unwrap();
    assert_eq!(after.cursor_states, before.cursor_states);
    assert_eq!(after.metadata_generations, before.metadata_generations);
    assert_eq!(after.streams["items"].identity, plan.target_identity);
    assert!(after.active_run.is_none());
}

#[test]
fn a_resumable_repartition_whose_clock_stepped_back_stays_readable() {
    let (mut store, plan, _) = fixture(1);
    let clock = std::sync::Mutex::new(now());
    let clock_fn = || *clock.lock().unwrap();
    let binding = "c".repeat(64);
    let run = run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "first",
        "owner",
        &clock_fn,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding,
        |control, plan, handle, position| {
            rewrite_one(control, plan, handle, position)?;
            // The wall clock steps back an hour before the final publication.
            *clock.lock().unwrap() -= chrono::Duration::hours(1);
            Ok(())
        },
    )
    .unwrap();
    assert!(run.receipt.is_some());
    let manifest = read_run_manifest(&mut store, "conn", "maintenance", TIMEOUT).unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(manifest.created_at, now());
    assert_eq!(manifest.finished_at, manifest.created_at);
    assert!(
        repartition_completed_resumable(&mut store, &plan, "maintenance", &binding, TIMEOUT)
            .unwrap()
    );
}

#[test]
fn a_repartition_record_whose_output_a_migration_moved_stays_readable() {
    let (mut store, plan, _) = fixture(1);
    let binding = "c".repeat(64);
    run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "first",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding,
        rewrite_one,
    )
    .unwrap();
    let before = read_run_manifest(&mut store, "conn", "maintenance", TIMEOUT).unwrap();
    // A migration replaced the output: the record still names it, and it is gone.
    let old = output("first", 0);
    let new = ObjectRef {
        path: old.path.replace("part-", "contract-3-part-"),
        generation: old.generation + 50,
        sha256: "d".repeat(64),
        bytes: old.bytes + 3,
        records: old.records,
    };
    store.missing_outputs.insert(old.path.clone());
    assert!(
        read_run_manifest(&mut store, "conn", "maintenance", TIMEOUT).is_err(),
        "without a record of the move the output is lost"
    );
    let identity = identity("source", "avro");
    crate::commit::moved_parts::write_moved_part(
        &mut store,
        &crate::commit::MovedPart::new_record(
            "conn",
            3,
            "items",
            &old,
            &new,
            (&identity, &identity),
        ),
        TIMEOUT,
    )
    .unwrap();
    let after = read_run_manifest(&mut store, "conn", "maintenance", TIMEOUT).unwrap();
    assert_eq!(
        serde_json::to_vec(&after).unwrap(),
        serde_json::to_vec(&before).unwrap(),
        "the manifest names the output as the run wrote it"
    );
}
