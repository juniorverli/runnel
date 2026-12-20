use super::*;
use crate::commit::moved_parts::write_moved_part;
use crate::commit::tests::{
    MemoryStore, checkpoint, commit_for_test, incremental_prepared, prepared,
};
use crate::commit::{
    MovedPart, POINTER_SCHEMA_VERSION_VIEW_SEGMENTS, VIEW_INLINE_OBJECTS_MAX,
    VIEW_SEGMENT_SCHEMA_VERSION, VersionedObject, ViewSegment, ViewSegmentRef, WriteMode,
    decode_pointer, migrated_part_path, pointer_path, view_segment_path,
};
use serde_json::json;
use sha2::{Digest, Sha256};

const TIMEOUT: Duration = Duration::from_secs(1);

/// Commit one append run to `items`. The first run creates the pointer; later runs
/// continue from its generation.
fn commit_append(store: &mut MemoryStore, run: &str) {
    let path = format!("staging/conn/{run}/attempt/part.avro");
    let generation = store
        .objects
        .get(&pointer_path("conn"))
        .map(|object| object.generation);
    let prepared = match generation {
        None => prepared(run, "items", WriteMode::Append, &path),
        Some(generation) => incremental_prepared(
            run,
            &path,
            Some(checkpoint("cursor-a")),
            Some(generation),
            1,
        ),
    };
    commit_for_test(store, prepared, TIMEOUT).unwrap();
}

/// One read of the test origin: the objects visited, in order, and the step taken.
fn read(
    store: &mut MemoryStore,
    cursor: Option<&ViewCursor>,
) -> Option<(Vec<ObjectRef>, ViewStep)> {
    let mut visited = Vec::new();
    let step = read_view_increment(
        store,
        "conn",
        "items",
        TIMEOUT,
        cursor,
        |_, _, batch| -> Result<(), CommitError> {
            visited.extend_from_slice(batch);
            Ok(())
        },
        |error| error,
    )
    .unwrap()?;
    Some((visited, step))
}

/// The scan a read makes before it visits anything.
fn scan(store: &mut MemoryStore, cursor: Option<&ViewCursor>) -> Option<ViewScan> {
    let mut history = HistoryReadContext::new(TIMEOUT, None);
    let at = ViewRef {
        pipeline_id: "conn",
        stream: "items",
        timeout: TIMEOUT,
    };
    scan_stream(store, at, &mut history, cursor)
        .unwrap()
        .map(|located| located.scan)
}

/// Replace the origin's visible `items` objects, as compaction does, keeping the pointer's
/// generation.
fn replace_view(store: &mut MemoryStore, objects: &[ObjectRef]) {
    let pointer = store.objects.get_mut(&pointer_path("conn")).unwrap();
    let mut value: serde_json::Value = serde_json::from_slice(&pointer.bytes).unwrap();
    let view = value["streams"]["items"].as_object_mut().unwrap();
    view.insert("objects".into(), serde_json::to_value(objects).unwrap());
    view.remove("segments");
    pointer.bytes = serde_json::to_vec(&value).unwrap();
}

/// Publish the origin's `items` view as immutable segments of `per_segment` objects each,
/// with no inline objects. This is the shape a long-lived view has.
fn publish_segmented(store: &mut MemoryStore, objects: &[ObjectRef], per_segment: usize) {
    let mut segments = Vec::new();
    for chunk in objects.chunks(per_segment) {
        let bytes = serde_json::to_vec(&ViewSegment {
            schema_version: VIEW_SEGMENT_SCHEMA_VERSION,
            pipeline_id: "conn".into(),
            stream: "items".into(),
            objects: chunk.to_vec(),
        })
        .unwrap();
        let sha256 = hex::encode(Sha256::digest(&bytes));
        let path = view_segment_path("conn", &sha256);
        // Content-addressed: an identical segment published before keeps its generation.
        let generation = match store.read(&path, TIMEOUT).unwrap() {
            Some(existing) => existing.generation,
            None => store
                .create_immutable(&path, bytes.clone(), TIMEOUT)
                .unwrap(),
        };
        segments.push(ViewSegmentRef {
            path,
            generation,
            sha256,
            bytes: bytes.len() as u64,
            objects: chunk.len() as u64,
        });
    }
    let pointer = json!({
        "schema_version": POINTER_SCHEMA_VERSION_VIEW_SEGMENTS,
        "streams": {"items": {
            "identity": {"schema": "1".repeat(64), "format": "2".repeat(64)},
            "objects": [],
            "segments": segments,
        }},
    });
    store.next_generation += 1;
    store.objects.insert(
        pointer_path("conn"),
        VersionedObject {
            bytes: serde_json::to_vec(&pointer).unwrap(),
            generation: store.next_generation,
        },
    );
}

/// A synthetic origin object, distinct for each `run`.
fn synthetic(run: usize) -> ObjectRef {
    ObjectRef {
        path: format!("staging/conn/r{run:06}/attempt/part.avro"),
        generation: 1 + run as u64,
        sha256: format!("{:064x}", run + 1),
        bytes: 10,
        records: 1,
    }
}

/// The digest the cursor format defines, computed in one pass over a list of objects.
fn reference_digest(objects: &[ObjectRef]) -> String {
    let mut hasher = Sha256::new();
    for object in objects {
        hasher.update(object.path.as_bytes());
        hasher.update([0]);
        hasher.update(object.generation.to_be_bytes());
        hasher.update(object.sha256.as_bytes());
        hasher.update([0]);
    }
    hex::encode(hasher.finalize())
}

fn visible_paths(objects: &[ObjectRef]) -> Vec<String> {
    objects.iter().map(|object| object.path.clone()).collect()
}

#[test]
fn an_origin_without_a_pointer_or_stream_has_nothing_to_read() {
    let mut store = MemoryStore::default();
    assert_eq!(read(&mut store, None), None);
    commit_append(&mut store, "r0");
    let other = read_view_increment(
        &mut store,
        "conn",
        "other",
        TIMEOUT,
        None,
        |_, _, _| -> Result<(), CommitError> { Ok(()) },
        |error| error,
    )
    .unwrap();
    assert_eq!(other, None);
}

#[test]
fn each_origin_commit_is_read_once_and_the_cursor_follows_the_view() {
    let mut store = MemoryStore::default();
    commit_append(&mut store, "r0");
    let (mut seen, mut step) = read(&mut store, None).unwrap();
    assert!(!step.rewritten);
    assert_eq!(seen.len(), 1);
    for run in ["r1", "r2"] {
        commit_append(&mut store, run);
        // An interrupted run never persists its cursor, so the same objects come back.
        let (interrupted, _) = read(&mut store, Some(&step.cursor)).unwrap();
        let (retried, retried_step) = read(&mut store, Some(&step.cursor)).unwrap();
        assert_eq!(interrupted, retried);
        assert_eq!(retried.len(), 1);
        assert!(!retried_step.rewritten);
        let fresh = visible_paths(&retried);
        assert!(
            !seen.iter().any(|object| object.path == fresh[0]),
            "{fresh:?} was read before"
        );
        seen.extend(retried.clone());
        step = retried_step;
        // A run with no new commit reads nothing.
        let (idle, idle_step) = read(&mut store, Some(&step.cursor)).unwrap();
        assert!(idle.is_empty());
        step = idle_step;
    }
    assert_eq!(seen.len(), 3);
}

#[test]
fn a_compacted_view_is_read_whole_and_flagged_for_deduplication() {
    let mut store = MemoryStore::default();
    commit_append(&mut store, "r0");
    commit_append(&mut store, "r1");
    let (before, before_step) = read(&mut store, None).unwrap();
    assert_eq!(before.len(), 2);
    let merged = ObjectRef {
        path: before[0].path.clone(),
        generation: 9,
        sha256: "c".repeat(64),
        bytes: 10,
        records: 2,
    };
    replace_view(&mut store, std::slice::from_ref(&merged));
    let (after, after_step) = read(&mut store, Some(&before_step.cursor)).unwrap();
    assert!(after_step.rewritten);
    assert_eq!(after, vec![merged.clone()]);
    // The cursor now follows the compacted view: a later append reads only itself.
    commit_append(&mut store, "r2");
    let (next, next_step) = read(&mut store, Some(&after_step.cursor)).unwrap();
    assert!(!next_step.rewritten);
    assert_eq!(next.len(), 1);
    assert_ne!(next[0], merged);
}

#[test]
fn the_cursor_size_does_not_grow_with_the_view() {
    let mut store = MemoryStore::default();
    commit_append(&mut store, "r0");
    let (_, first) = read(&mut store, None).unwrap();
    let first_size = serde_json::to_vec(&first.cursor).unwrap().len();
    for run in 1..=20 {
        commit_append(&mut store, &format!("r{run}"));
    }
    let (later_objects, later) = read(&mut store, None).unwrap();
    assert_eq!(later_objects.len(), 21);
    // Only the two counters gain digits; the digest is fixed-length.
    let later_size = serde_json::to_vec(&later.cursor).unwrap().len();
    assert!(later_size <= first_size + 4, "{first_size} -> {later_size}");
}

#[test]
fn a_cursor_of_another_schema_version_is_refused() {
    let mut store = MemoryStore::default();
    commit_append(&mut store, "r0");
    let mut cursor = read(&mut store, None).unwrap().1.cursor;
    cursor.schema_version = VIEW_CURSOR_SCHEMA_VERSION + 1;
    assert_eq!(
        read_view_increment(
            &mut store,
            "conn",
            "items",
            TIMEOUT,
            Some(&cursor),
            |_, _, _| -> Result<(), CommitError> { Ok(()) },
            |error| error,
        ),
        Err(CommitError::InvalidPointer)
    );
}

#[test]
fn a_view_past_its_inline_bound_is_read_in_committed_order_across_segments_and_inline() {
    let mut store = MemoryStore::default();
    let runs: Vec<String> = (0..=VIEW_INLINE_OBJECTS_MAX)
        .map(|run| format!("r{run}"))
        .collect();
    for run in &runs[..VIEW_INLINE_OBJECTS_MAX + 1] {
        commit_append(&mut store, run);
    }
    let pointer = decode_pointer(&store.objects[&pointer_path("conn")].bytes).unwrap();
    let view = &pointer.streams["items"];
    assert!(
        !view.segments.is_empty(),
        "past the inline bound the view holds a segment"
    );
    assert!(view.objects.len() <= VIEW_INLINE_OBJECTS_MAX);
    let committed = |range: std::ops::Range<usize>| -> Vec<String> {
        range
            .map(|index| format!("staging/conn/{}/attempt/part.avro", runs[index]))
            .collect()
    };
    // Consume the first 257 objects: the cursor ends just past the segment boundary.
    let (first, first_step) = read(&mut store, None).unwrap();
    assert_eq!(visible_paths(&first), committed(0..257));
    assert!(!first_step.rewritten);
    // Commit 43 more, so the next read starts inside the segment and runs into the inline list.
    for run in 0..43 {
        commit_append(&mut store, &format!("s{run}"));
    }
    let (later, later_step) = read(&mut store, Some(&first_step.cursor)).unwrap();
    let expected: Vec<String> = (0..43)
        .map(|run| format!("staging/conn/s{run}/attempt/part.avro"))
        .collect();
    assert_eq!(visible_paths(&later), expected);
    assert!(!later_step.rewritten);
    assert_eq!(later_step.cursor.consumed_objects, 257 + 43);
}

#[test]
fn a_long_view_holds_only_the_objects_past_the_cursor() {
    let mut store = MemoryStore::default();
    let early: Vec<ObjectRef> = (0..4000).map(synthetic).collect();
    publish_segmented(&mut store, &early, 256);
    let (_, step) = read(&mut store, None).unwrap();
    let all: Vec<ObjectRef> = (0..5000).map(synthetic).collect();
    publish_segmented(&mut store, &all, 256);
    let scanned = scan(&mut store, Some(&step.cursor)).unwrap();
    assert!(!scanned.rewritten);
    assert_eq!(
        scanned.pending.len(),
        1000,
        "only the unconsumed objects are retained"
    );
    assert_eq!(scanned.pending, all[4000..]);
    assert_eq!(scanned.cursor.consumed_objects, 5000);
    assert_eq!(scanned.cursor.consumed_sha256, reference_digest(&all));
}

#[test]
fn a_rewritten_long_view_is_visited_one_segment_at_a_time_and_in_order() {
    let mut store = MemoryStore::default();
    let before: Vec<ObjectRef> = (0..1000).map(synthetic).collect();
    publish_segmented(&mut store, &before, 256);
    let (_, step) = read(&mut store, None).unwrap();
    let mut after = before.clone();
    after[3].generation = 99;
    publish_segmented(&mut store, &after, 256);
    let mut batches = Vec::new();
    let mut visited = Vec::new();
    let rewritten = read_view_increment(
        &mut store,
        "conn",
        "items",
        TIMEOUT,
        Some(&step.cursor),
        |_, _, batch| -> Result<(), CommitError> {
            batches.push(batch.len());
            visited.extend_from_slice(batch);
            Ok(())
        },
        |error| error,
    )
    .unwrap()
    .unwrap();
    assert!(rewritten.rewritten);
    assert_eq!(batches, [256, 256, 256, 232]);
    assert_eq!(visited, after);
    assert_eq!(rewritten.cursor.consumed_sha256, reference_digest(&after));
}

#[test]
fn a_stored_cursor_round_trips_through_its_committed_state() {
    let mut store = MemoryStore::default();
    commit_append(&mut store, "r0");
    commit_append(&mut store, "r1");
    let (_, first) = read(&mut store, None).unwrap();
    // The committed state is the cursor's own JSON; decode it as a run does before the next read.
    let committed: ViewCursor =
        serde_json::from_str(&serde_json::to_string(&first.cursor).unwrap()).unwrap();
    commit_append(&mut store, "r2");
    let (next, _) = read(&mut store, Some(&committed)).unwrap();
    assert_eq!(visible_paths(&next), ["staging/conn/r2/attempt/part.avro"]);
}

#[test]
fn a_path_with_a_nul_byte_is_refused_so_the_digest_input_stays_unambiguous() {
    let mut store = MemoryStore::default();
    commit_append(&mut store, "r0");
    let (before, _) = read(&mut store, None).unwrap();
    // The last segment of a path may be any text, so only the NUL rule refuses this one.
    let mut hostile = before[0].clone();
    hostile.path = "staging/conn/r0/attempt/part\0.avro".into();
    replace_view(&mut store, &[hostile]);
    let outcome = read_view_increment(
        &mut store,
        "conn",
        "items",
        TIMEOUT,
        None,
        |_, _, _| -> Result<(), CommitError> { Ok(()) },
        |error| error,
    );
    assert_eq!(outcome, Err(CommitError::InvalidPreparedOutput));
}

#[test]
fn a_cursor_with_an_unknown_field_is_refused_when_decoded() {
    let cursor = json!({
        "schema_version": 1,
        "pointer_generation": 3,
        "consumed_objects": 0,
        "consumed_sha256": digest_hex(&BodyDigest::new()),
        "extra": true,
    });
    assert!(serde_json::from_value::<ViewCursor>(cursor).is_err());
}

/// What a migration does to the origin's visible objects: each moves to the part that takes its
/// place, and `record` says whether the move is written down.
fn migrate_view(store: &mut MemoryStore, old: &[ObjectRef], record: bool) -> Vec<ObjectRef> {
    let before = OutputIdentity {
        schema: "1".repeat(64),
        format: "2".repeat(64),
    };
    let after = OutputIdentity {
        schema: "3".repeat(64),
        format: "2".repeat(64),
    };
    let moved: Vec<ObjectRef> = old
        .iter()
        .map(|object| ObjectRef {
            path: migrated_part_path(&object.path, 3),
            generation: object.generation + 100,
            sha256: format!("{:064x}", object.generation + 100),
            bytes: object.bytes + 1,
            records: object.records,
        })
        .collect();
    if record {
        for (was, now) in old.iter().zip(&moved) {
            let part = MovedPart::new_record("conn", 3, "items", was, now, (&before, &after));
            write_moved_part(store, &part, TIMEOUT).unwrap();
        }
    }
    replace_view(store, &moved);
    moved
}

#[test]
fn a_migration_does_not_make_the_reader_visit_the_whole_view_again() {
    let mut store = MemoryStore::default();
    commit_append(&mut store, "r0");
    commit_append(&mut store, "r1");
    let (before, taken) = read(&mut store, None).unwrap();
    assert_eq!(before.len(), 2);
    assert!(!taken.cursor.migrated);
    let moved = migrate_view(&mut store, &before, true);

    // The cursor was taken over the parts as they were named: they are one prefix still.
    let (idle, idle_step) = read(&mut store, Some(&taken.cursor)).unwrap();
    assert!(idle.is_empty());
    assert!(!idle_step.rewritten);
    assert_eq!(idle_step.cursor.consumed_objects, 2);
    assert_eq!(idle_step.cursor.consumed_sha256, reference_digest(&moved));
    assert!(idle_step.cursor.migrated);

    // A run after the migration reads only itself, and so does the one after that.
    commit_append(&mut store, "r2");
    let (fresh, fresh_step) = read(&mut store, Some(&taken.cursor)).unwrap();
    assert!(!fresh_step.rewritten);
    assert_eq!(fresh.len(), 1);
    assert!(fresh_step.cursor.migrated);
    let (again, again_step) = read(&mut store, Some(&fresh_step.cursor)).unwrap();
    assert!(again.is_empty());
    assert!(!again_step.rewritten);
}

#[test]
fn a_cursor_taken_over_migrated_parts_follows_them_as_they_are_named() {
    let mut store = MemoryStore::default();
    commit_append(&mut store, "r0");
    let (before, _) = read(&mut store, None).unwrap();
    let moved = migrate_view(&mut store, &before, true);
    let (seen, step) = read(&mut store, None).unwrap();
    assert_eq!(seen, moved);
    assert!(step.cursor.migrated);
    let (idle, idle_step) = read(&mut store, Some(&step.cursor)).unwrap();
    assert!(idle.is_empty());
    assert!(!idle_step.rewritten);
}

#[test]
fn a_migration_without_a_record_of_a_part_is_a_rewrite_for_a_cursor_taken_before_it() {
    let mut store = MemoryStore::default();
    commit_append(&mut store, "r0");
    commit_append(&mut store, "r1");
    let (before, taken) = read(&mut store, None).unwrap();
    let moved = migrate_view(&mut store, &before, false);
    // Without the record the reader cannot tell the parts are the ones it consumed, and takes the
    // view whole, which its consumers deduplicate.
    let (seen, step) = read(&mut store, Some(&taken.cursor)).unwrap();
    assert!(step.rewritten);
    assert_eq!(seen, moved);
}

#[test]
fn a_cursor_without_the_migrated_mark_decodes_and_does_not_write_it_unless_set() {
    let mut cursor: ViewCursor = serde_json::from_value(json!({
        "schema_version": 1,
        "pointer_generation": 3,
        "consumed_objects": 0,
        "consumed_sha256": digest_hex(&BodyDigest::new()),
    }))
    .unwrap();
    assert!(!cursor.migrated);
    assert!(!serde_json::to_string(&cursor).unwrap().contains("migrated"));
    cursor.migrated = true;
    let text = serde_json::to_string(&cursor).unwrap();
    assert!(text.contains("\"migrated\":true"));
    assert_eq!(serde_json::from_str::<ViewCursor>(&text).unwrap(), cursor);
}
