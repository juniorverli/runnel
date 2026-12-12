use super::*;
use crate::commit::{
    CasResult, POINTER_SCHEMA_VERSION, PreparedStream, SourceSyncMode, VersionedObject, WriteMode,
    archive_overflow, decode_pointer, resolve_stream_view,
};
use crate::mapping::OutputIdentity;
use std::collections::HashMap;
use std::time::Duration;

/// The budget of every control read in these tests. A history budget is monotonic wall time, so a
/// budget a loaded machine can spend makes the tests flaky; this one is long enough that no test
/// spends it. Deadlines are tested in `history_read.rs` and `run/tests.rs`, by a clock that jumps.
const T: Duration = Duration::from_secs(3600);
const CONN: &str = "conn";

#[test]
fn the_test_budget_survives_a_stall_of_ten_minutes() {
    // These tests build views of thousands of objects through an in-memory store. A history budget is
    // monotonic time, so a budget of a second makes them depend on how loaded the machine is. `T`
    // must be a budget no test can spend; deadlines are tested in `history_read.rs` and `run/tests.rs`.
    let mut history = crate::commit::HistoryReadContext::new(T, None);
    history.simulate_elapsed(Duration::from_secs(600));
    history.check().unwrap();
}

#[derive(Default)]
struct Store {
    objects: HashMap<String, VersionedObject>,
    next_generation: u64,
}

impl CommitControlPort for Store {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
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
        self.next_generation += 1;
        let generation = self.next_generation;
        self.objects
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(generation)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        _: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        self.next_generation += 1;
        let generation = self.next_generation;
        self.objects
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(CasResult::Written { generation })
    }

    fn verify_output(&mut self, _: &ObjectRef, _: Duration) -> Result<(), CommitError> {
        Ok(())
    }
}

fn identity() -> OutputIdentity {
    OutputIdentity {
        schema: "1".repeat(64),
        format: "2".repeat(64),
    }
}

fn object(run: usize, part: usize) -> ObjectRef {
    ObjectRef {
        path: format!("staging/{CONN}/run-{run:05}/attempt/stream-00000/part-{part:05}.parquet"),
        generation: 1_790_000_000_000_000 + run as u64,
        sha256: hex::encode(sha2::Sha256::digest(format!("{run}-{part}"))),
        bytes: 104_857_600,
        records: 250_000,
    }
}

fn append(pointer: &CommitPointer, run: usize, parts: usize) -> CommitPointer {
    pointer
        .prepare_full_refresh(PreparedStream {
            source_schema_observation: None,
            connection_id: CONN.into(),
            run_id: format!("run-{run:05}"),
            attempt_id: "attempt".into(),
            stream: "items".into(),
            identity: identity(),
            mode: WriteMode::Append,
            source_mode: SourceSyncMode::FullRefresh,
            cursor_checkpoint: None,
            expected_pointer_generation: None,
            objects: (0..parts).map(|part| object(run, part)).collect(),
            evolves_from: None,
            windows_remaining: false,
            partition_states_evicted: 0,
            dedup_delta: false,
            kept_objects: Vec::new(),
        })
        .unwrap()
}

fn store_pointer(store: &mut Store, pointer: &CommitPointer) {
    store
        .compare_and_swap(
            &format!("connections/{CONN}/commit-pointer.json"),
            None,
            serde_json::to_vec(pointer).unwrap(),
            T,
        )
        .unwrap();
}

#[test]
fn materialized_view_refuses_count_and_encoded_byte_limits_before_segment_reads() {
    let mut store = Store::default();
    let mut view = StreamView {
        identity: identity(),
        objects: Vec::new(),
        segments: vec![ViewSegmentRef {
            path: "missing".into(),
            generation: 1,
            sha256: "0".repeat(64),
            bytes: 1,
            objects: MAX_MATERIALIZED_VIEW_OBJECTS as u64 + 1,
        }],
        previous_identities: Vec::new(),
        identity_reset: false,
    };
    assert_eq!(
        view_objects(&mut store, CONN, "items", &view, T),
        Err(CommitError::ViewMaterializationLimitExceeded)
    );
    view.segments[0].objects = 1;
    view.segments[0].bytes = MAX_MATERIALIZED_VIEW_BYTES + 1;
    assert_eq!(
        view_objects(&mut store, CONN, "items", &view, T),
        Err(CommitError::ViewMaterializationLimitExceeded)
    );
    // Under the limits the missing segment must still be detected, rather than
    // returning a partial or empty view.
    view.segments[0].bytes = 1;
    assert!(view_objects(&mut store, CONN, "items", &view, T).is_err());
}

#[test]
fn large_ordered_inventory_segments_reuse_and_verify_exact_contents() {
    let mut store = Store::default();
    let expected: Vec<_> = (0..5_460).map(|part| object(1, part)).collect();
    let chunks = split_objects(expected.clone()).unwrap();
    assert!(chunks.len() > 1);
    let refs = write_segments(&mut store, CONN, "items", chunks.clone(), T).unwrap();
    assert_eq!(
        refs,
        write_segments(&mut store, CONN, "items", chunks, T).unwrap()
    );
    let view = StreamView {
        identity: identity(),
        objects: Vec::new(),
        segments: refs.clone(),
        previous_identities: Vec::new(),
        identity_reset: false,
    };
    assert_eq!(
        view_objects(&mut store, CONN, "items", &view, T).unwrap(),
        expected
    );
    store
        .objects
        .get_mut(&refs[0].path)
        .unwrap()
        .bytes
        .push(b' ');
    assert!(view_objects(&mut store, CONN, "items", &view, T).is_err());
}

#[test]
fn scoped_segment_visitor_checks_later_segments_after_early_stop() {
    let mut store = Store::default();
    let objects: Vec<_> = (0..5_460).map(|part| object(1, part)).collect();
    let expected_records = objects.iter().map(|object| object.records).sum();
    let segments = write_segments(
        &mut store,
        CONN,
        "items",
        split_objects(objects).unwrap(),
        T,
    )
    .unwrap();
    assert!(segments.len() > 1);
    store
        .objects
        .get_mut(&segments[1].path)
        .unwrap()
        .bytes
        .push(b' ');
    let mut history = crate::commit::HistoryReadContext::new(T, None);
    let attempts = [crate::commit::AttemptScope {
        run_id: "run-00001".into(),
        attempt_id: "attempt".into(),
    }];
    assert!(
        visit_scoped_segments(
            &mut store,
            CONN,
            "items",
            &segments,
            &attempts,
            Some(expected_records),
            T,
            &mut history,
            |_, _, _| Ok(true)
        )
        .is_err()
    );
}

#[test]
fn a_view_past_its_inline_bound_moves_its_objects_into_a_segment_in_order() {
    let mut store = Store::default();
    let mut pointer = CommitPointer::empty();
    for run in 0..=VIEW_INLINE_OBJECTS_MAX {
        pointer = append(&pointer, run, 1);
        segment_stream_views(&mut store, CONN, &mut pointer, T).unwrap();
    }
    let view = &pointer.streams["items"];
    assert!(view.objects.is_empty());
    assert_eq!(view.segments.len(), 1);
    assert_eq!(view.segments[0].objects, VIEW_INLINE_OBJECTS_MAX as u64 + 1);
    // The next overflow fills that segment rather than adding a second one.
    let first_segment = view.segments[0].path.clone();
    for run in 1_000..=1_000 + VIEW_INLINE_OBJECTS_MAX {
        pointer = append(&pointer, run, 1);
        segment_stream_views(&mut store, CONN, &mut pointer, T).unwrap();
    }
    let view = &pointer.streams["items"];
    assert_eq!(view.segments.len(), 1);
    assert_ne!(view.segments[0].path, first_segment);
    assert_eq!(
        view.segments[0].objects,
        2 * (VIEW_INLINE_OBJECTS_MAX as u64 + 1)
    );
    assert_eq!(pointer.schema_version, POINTER_SCHEMA_VERSION_VIEW_SEGMENTS);
    // Later appends stay inline after the segment, and reading keeps the order.
    pointer = append(&pointer, 9_999, 2);
    let expected: Vec<ObjectRef> = (0..=VIEW_INLINE_OBJECTS_MAX)
        .chain(1_000..=1_000 + VIEW_INLINE_OBJECTS_MAX)
        .map(|run| object(run, 0))
        .chain([object(9_999, 0), object(9_999, 1)])
        .collect();
    assert_eq!(
        view_objects(&mut store, CONN, "items", &pointer.streams["items"], T).unwrap(),
        expected
    );
    // Through the pointer, as every reader resolves a view.
    store_pointer(&mut store, &pointer);
    let visible = resolve_stream_view(&mut store, CONN, "items", T)
        .unwrap()
        .unwrap();
    assert_eq!(visible.objects, expected);
    // A pointer with segments decodes, and only at its own schema version: as version 1 or 2
    // an older binary would read it and drop the segments.
    let bytes = serde_json::to_vec(&pointer).unwrap();
    assert_eq!(decode_pointer(&bytes).unwrap(), pointer);
    for older in [
        POINTER_SCHEMA_VERSION,
        crate::commit::POINTER_SCHEMA_VERSION_ARCHIVED,
    ] {
        let mut older_pointer = pointer.clone();
        older_pointer.schema_version = older;
        assert!(decode_pointer(&serde_json::to_vec(&older_pointer).unwrap()).is_err());
    }
}

#[test]
fn version_three_holds_view_segments_with_or_without_an_archive_head() {
    let mut pointer = CommitPointer::empty();
    pointer.schema_version = POINTER_SCHEMA_VERSION_VIEW_SEGMENTS;
    assert!(pointer.has_valid_schema_version());
    pointer.archive_head = Some(crate::commit::ArchiveRef {
        path: "connections/conn/pointer-archive/1-x.json".into(),
        generation: 1,
        sha256: "0".repeat(64),
        bytes: 1,
        sequence: 1,
    });
    assert!(pointer.has_valid_schema_version());
}

#[test]
fn a_large_overwrite_view_is_segmented_and_readable() {
    let mut store = Store::default();
    let mut pointer = CommitPointer::empty()
        .prepare_full_refresh(PreparedStream {
            source_schema_observation: None,
            connection_id: CONN.into(),
            run_id: "run-00001".into(),
            attempt_id: "attempt".into(),
            stream: "items".into(),
            identity: identity(),
            mode: WriteMode::Overwrite,
            source_mode: SourceSyncMode::FullRefresh,
            cursor_checkpoint: None,
            expected_pointer_generation: None,
            objects: (0..=VIEW_INLINE_OBJECTS_MAX)
                .map(|part| object(1, part))
                .collect(),
            evolves_from: None,
            windows_remaining: false,
            partition_states_evicted: 0,
            dedup_delta: false,
            kept_objects: Vec::new(),
        })
        .unwrap();
    segment_stream_views(&mut store, CONN, &mut pointer, T).unwrap();
    assert_eq!(pointer.streams["items"].segments.len(), 1);
    assert_eq!(
        view_objects(&mut store, CONN, "items", &pointer.streams["items"], T).unwrap(),
        (0..=VIEW_INLINE_OBJECTS_MAX)
            .map(|part| object(1, part))
            .collect::<Vec<_>>()
    );
}

#[test]
fn a_view_is_segmented_even_after_its_inline_history_was_archived() {
    let mut store = Store::default();
    let mut pointer = append(&CommitPointer::empty(), 1, VIEW_INLINE_OBJECTS_MAX + 1);
    pointer.history.clear();
    segment_stream_views(&mut store, CONN, &mut pointer, T).unwrap();
    let view = &pointer.streams["items"];
    assert_eq!(view.segments.len(), 1);
    assert_eq!(
        view_objects(&mut store, CONN, "items", view, T)
            .unwrap()
            .len(),
        VIEW_INLINE_OBJECTS_MAX + 1
    );
}

#[test]
fn an_incremental_append_carries_its_segments_and_a_dedup_run_drops_them() {
    let mut store = Store::default();
    let incremental = |pointer: &CommitPointer, run: usize, mode: WriteMode| {
        pointer
            .prepare_incremental(PreparedStream {
                source_schema_observation: None,
                connection_id: CONN.into(),
                run_id: format!("run-{run:05}"),
                attempt_id: "attempt".into(),
                stream: "items".into(),
                identity: identity(),
                mode,
                source_mode: SourceSyncMode::Incremental,
                cursor_checkpoint: None,
                expected_pointer_generation: None,
                // No records, so no cursor checkpoint is needed for this view-only check.
                objects: (0..=VIEW_INLINE_OBJECTS_MAX)
                    .map(|part| ObjectRef {
                        records: 0,
                        ..object(run, part)
                    })
                    .collect(),
                evolves_from: None,
                windows_remaining: false,
                partition_states_evicted: 0,
                dedup_delta: false,
                kept_objects: Vec::new(),
            })
            .unwrap()
    };
    let mut pointer = incremental(&CommitPointer::empty(), 1, WriteMode::Append);
    segment_stream_views(&mut store, CONN, &mut pointer, T).unwrap();
    let pointer = incremental(&pointer, 2, WriteMode::Append);
    assert_eq!(pointer.streams["items"].segments.len(), 1);
    let pointer = incremental(&pointer, 3, WriteMode::AppendDeduped);
    assert!(pointer.streams["items"].segments.is_empty());
}

#[test]
fn an_identical_orphan_is_reused_and_a_different_one_is_refused() {
    let mut store = Store::default();
    let base = append(&CommitPointer::empty(), 0, VIEW_INLINE_OBJECTS_MAX + 1);
    let mut first = base.clone();
    segment_stream_views(&mut store, CONN, &mut first, T).unwrap();
    // A retry after a crash writes the same segment again: the orphan is reused.
    let mut retry = base.clone();
    segment_stream_views(&mut store, CONN, &mut retry, T).unwrap();
    assert_eq!(retry, first);
    // Other bytes at the segment's path are not taken for it.
    let path = first.streams["items"].segments[0].path.clone();
    store.objects.get_mut(&path).unwrap().bytes = b"{}".to_vec();
    let mut again = base;
    assert_eq!(
        segment_stream_views(&mut store, CONN, &mut again, T).err(),
        Some(CommitError::StoreFailure)
    );
}

#[test]
fn a_segment_that_does_not_match_its_reference_fails_closed() {
    let mut store = Store::default();
    let mut pointer = CommitPointer::empty();
    pointer = append(&pointer, 0, VIEW_INLINE_OBJECTS_MAX + 1);
    segment_stream_views(&mut store, CONN, &mut pointer, T).unwrap();
    let view = pointer.streams["items"].clone();
    let path = view.segments[0].path.clone();
    let original = store.objects[&path].clone();
    // Changed bytes, another stream's name, or a wrong count are all refused.
    store.objects.get_mut(&path).unwrap().bytes.push(b' ');
    assert_eq!(
        view_objects(&mut store, CONN, "items", &view, T).err(),
        Some(CommitError::InvalidPointer)
    );
    store.objects.insert(path.clone(), original);
    assert_eq!(
        view_objects(&mut store, CONN, "other", &view, T).err(),
        Some(CommitError::InvalidPointer)
    );
    assert_eq!(
        view_objects(&mut store, "other-conn", "items", &view, T).err(),
        Some(CommitError::InvalidPointer)
    );
    let mut miscounted = view.clone();
    miscounted.segments[0].objects += 1;
    assert_eq!(
        view_objects(&mut store, CONN, "items", &miscounted, T).err(),
        Some(CommitError::InvalidPointer)
    );
    store.objects.remove(&path);
    assert_eq!(
        view_objects(&mut store, CONN, "items", &view, T).err(),
        Some(CommitError::InvalidPointer)
    );
}

#[test]
fn thousands_of_append_runs_keep_the_pointer_bounded_and_every_object_readable() {
    // Before segments, each run's objects stayed inline: 6,000 of them pass the pointer's 1 MiB
    // limit, and every commit then failed.
    let mut store = Store::default();
    let mut pointer = CommitPointer::empty();
    let runs = 500;
    let parts = 12;
    let mut peak = 0;
    for run in 0..runs {
        pointer = append(&pointer, run, parts);
        segment_stream_views(&mut store, CONN, &mut pointer, T).unwrap();
        archive_overflow(&mut store, CONN, &mut pointer, T).unwrap();
        peak = peak.max(serde_json::to_vec(&pointer).unwrap().len());
    }
    assert!(peak < MAX_POINTER_BYTES / 2, "peak {peak}");
    let objects = view_objects(&mut store, CONN, "items", &pointer.streams["items"], T).unwrap();
    assert_eq!(objects.len(), runs * parts);
    assert!(serde_json::to_vec(&objects).unwrap().len() > MAX_POINTER_BYTES);
    assert_eq!(objects[0], object(0, 0));
    assert_eq!(objects[runs * parts - 1], object(runs - 1, parts - 1));
}

#[test]
fn pointer_captured_visitor_traverses_large_views_one_segment_at_a_time() {
    let mut store = Store::default();
    let mut pointer = append(&CommitPointer::empty(), 1, 3_000);
    segment_stream_views(&mut store, CONN, &mut pointer, T).unwrap();
    archive_overflow(&mut store, CONN, &mut pointer, T).unwrap();
    pointer = append(&pointer, 2, 3_000);
    segment_stream_views(&mut store, CONN, &mut pointer, T).unwrap();
    archive_overflow(&mut store, CONN, &mut pointer, T).unwrap();
    assert!(pointer.streams["items"].segments.len() >= 2);
    assert!(serde_json::to_vec(&pointer).unwrap().len() <= MAX_POINTER_BYTES);
    store_pointer(&mut store, &pointer);
    let mut replacement = pointer.clone();
    replacement
        .streams
        .get_mut("items")
        .unwrap()
        .segments
        .clear();
    replacement
        .streams
        .get_mut("items")
        .unwrap()
        .objects
        .clear();
    let mut count = 0;
    let mut max_batch = 0;
    let found = crate::commit::visit_stream_view_for_read(
        &mut store,
        CONN,
        "items",
        T,
        |store, seen_identity, batch, _| {
            assert_eq!(*seen_identity, identity());
            if count == 0 {
                // A later publication must not switch the in-flight visitor to a new view.
                store_pointer(store, &replacement);
            }
            max_batch = max_batch.max(batch.len());
            for seen in batch {
                let expected = if count < 3_000 {
                    object(1, count)
                } else {
                    object(2, count - 3_000)
                };
                assert_eq!(*seen, expected);
                count += 1;
            }
            Ok(())
        },
    )
    .unwrap();
    assert!(found);
    assert_eq!(count, 6_000);
    assert!(max_batch < count);
    store_pointer(&mut store, &pointer);
    let path = pointer.streams["items"].segments[0].path.clone();
    let original = store.objects.remove(&path).unwrap();
    assert!(
        crate::commit::visit_stream_view_for_read(
            &mut store,
            CONN,
            "items",
            T,
            |_, _, _, _| Ok(())
        )
        .is_err()
    );
    store.objects.insert(path.clone(), original);
    store.objects.get_mut(&path).unwrap().bytes.push(b' ');
    assert!(
        crate::commit::visit_stream_view_for_read(
            &mut store,
            CONN,
            "items",
            T,
            |_, _, _, _| Ok(())
        )
        .is_err()
    );
}

#[test]
fn a_replacing_mode_drops_the_segments_with_the_view() {
    let mut store = Store::default();
    let mut pointer = append(&CommitPointer::empty(), 0, VIEW_INLINE_OBJECTS_MAX + 1);
    segment_stream_views(&mut store, CONN, &mut pointer, T).unwrap();
    let pointer = pointer
        .prepare_full_refresh(PreparedStream {
            source_schema_observation: None,
            connection_id: CONN.into(),
            run_id: "run-00077".into(),
            attempt_id: "attempt".into(),
            stream: "items".into(),
            identity: identity(),
            mode: WriteMode::Overwrite,
            source_mode: SourceSyncMode::FullRefresh,
            cursor_checkpoint: None,
            expected_pointer_generation: None,
            objects: vec![object(77, 0)],
            evolves_from: None,
            windows_remaining: false,
            partition_states_evicted: 0,
            dedup_delta: false,
            kept_objects: Vec::new(),
        })
        .unwrap();
    let view = &pointer.streams["items"];
    assert!(view.segments.is_empty());
    assert_eq!(view.objects, vec![object(77, 0)]);
}

#[test]
fn a_range_reads_only_the_segments_that_hold_it_and_matches_the_whole_view() {
    let mut store = Store::default();
    let expected: Vec<_> = (0..5_460).map(|part| object(1, part)).collect();
    let chunks = split_objects(expected[..5_000].to_vec()).unwrap();
    assert!(chunks.len() > 1, "the range must span several segments");
    let refs = write_segments(&mut store, CONN, "items", chunks, T).unwrap();
    let view = StreamView {
        identity: identity(),
        objects: expected[5_000..].to_vec(),
        segments: refs.clone(),
        previous_identities: Vec::new(),
        identity_reset: false,
    };
    assert_eq!(view_len(&view), Some(5_460));
    let whole = view_objects(&mut store, CONN, "items", &view, T).unwrap();
    for (from, to) in [
        (0, 5_460),
        (0, 1),
        (5_459, 5_460),
        (4_990, 5_010),
        (5_000, 9_999),
    ] {
        assert_eq!(
            view_objects_range(&mut store, CONN, "items", &view, from, to, T).unwrap(),
            whole[from as usize..(to as usize).min(whole.len())],
            "{from}..{to}"
        );
    }
    assert!(
        view_objects_range(&mut store, CONN, "items", &view, 9_000, 9_999, T)
            .unwrap()
            .is_empty()
    );
    // The first segment is never read for a range past it: corrupt it, and the newer range
    // still reads, while a range that needs it fails closed.
    let first_end = refs[0].objects;
    store
        .objects
        .get_mut(&refs[0].path)
        .unwrap()
        .bytes
        .push(b' ');
    assert_eq!(
        view_objects_range(&mut store, CONN, "items", &view, first_end, 5_460, T).unwrap(),
        whole[first_end as usize..]
    );
    assert!(view_objects_range(&mut store, CONN, "items", &view, 0, 1, T).is_err());
}
