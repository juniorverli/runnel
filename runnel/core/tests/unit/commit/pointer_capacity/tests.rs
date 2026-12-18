use super::*;
use crate::commit::{
    CURSOR_STATE_SCHEMA_VERSION, CursorCheckpoint, CursorIdentity, CursorStateKind, MemoryStore,
    SourceSyncMode, VersionedObject,
};
use std::time::Duration;

fn checkpoint(value_bytes: usize) -> CursorCheckpoint {
    CursorCheckpoint {
        schema_version: CURSOR_STATE_SCHEMA_VERSION,
        kind: CursorStateKind::Datetime,
        identity: CursorIdentity {
            manifest_version: "1".to_owned(),
            manifest_sha256: "a".repeat(64),
            cursor_definition_sha256: "b".repeat(64),
            cursor_meaning: None,
            accepts: None,
        },
        sync_mode: SourceSyncMode::Incremental,
        value: serde_json::Value::String("x".repeat(value_bytes)),
        boundary_records: Default::default(),
        http_validators: None,
        previous: None,
    }
}

fn pointer_with_states(states: usize, value_bytes: usize) -> CommitPointer {
    let mut pointer = CommitPointer::empty();
    for index in 0..states {
        pointer
            .cursor_states
            .insert(format!("stream-{index}"), checkpoint(value_bytes));
    }
    pointer
}

fn stored(pointer: &CommitPointer) -> MemoryStore {
    let mut store = MemoryStore::default();
    store.objects.insert(
        pointer_path("conn"),
        VersionedObject {
            bytes: serde_json::to_vec(pointer).unwrap(),
            generation: 1,
        },
    );
    store
}

#[test]
fn a_state_grows_by_a_quarter_and_never_past_its_ceiling() {
    let pointer = pointer_with_states(2, 60_000);
    let held = serde_json::to_vec(&pointer).unwrap().len();
    let projection = project_pointer_size(held, &pointer, &["stream-0", "stream-1", "new"]);
    let state = serde_json::to_vec(&pointer.cursor_states["stream-0"])
        .unwrap()
        .len();
    let first = MAX_CURSOR_STATE_BYTES - state;
    assert_eq!(
        projection.projected_bytes,
        held + 2 * first + MIN_CURSOR_STATE_GROWTH_BYTES + "new".len()
    );
    assert_eq!(
        projection.largest,
        vec![
            ("stream-0".to_owned(), MAX_CURSOR_STATE_BYTES),
            ("stream-1".to_owned(), MAX_CURSOR_STATE_BYTES),
            ("new".to_owned(), MIN_CURSOR_STATE_GROWTH_BYTES),
        ]
    );
}

#[test]
fn a_pointer_that_has_room_passes() {
    let mut store = stored(&pointer_with_states(200, 100));
    let streams: Vec<String> = (0..200).map(|index| format!("stream-{index}")).collect();
    let streams: Vec<&str> = streams.iter().map(String::as_str).collect();
    assert_eq!(
        preflight_pointer_capacity(&mut store, "conn", &streams, Duration::from_secs(1)),
        Ok(())
    );
}

#[test]
fn a_pointer_without_a_stored_object_or_without_streams_passes() {
    let mut empty = MemoryStore::default();
    assert_eq!(
        preflight_pointer_capacity(&mut empty, "conn", &["a"], Duration::from_secs(1)),
        Ok(())
    );
    let mut full = stored(&pointer_with_states(17, 60_000));
    assert_eq!(
        preflight_pointer_capacity(&mut full, "conn", &[], Duration::from_secs(1)),
        Ok(())
    );
}

#[test]
fn a_nearly_full_pointer_is_refused_before_any_request() {
    let pointer = pointer_with_states(17, 60_000);
    let held = serde_json::to_vec(&pointer).unwrap().len();
    assert!(
        held < MAX_POINTER_BYTES,
        "the stored pointer is still valid"
    );
    let mut store = stored(&pointer);
    let streams: Vec<String> = (0..17).map(|index| format!("stream-{index}")).collect();
    let streams: Vec<&str> = streams.iter().map(String::as_str).collect();
    assert_eq!(
        preflight_pointer_capacity(&mut store, "conn", &streams, Duration::from_secs(1)),
        Err(CommitError::PointerTooLarge)
    );
    // The preflight only reads: the pointer is the object it was.
    assert_eq!(store.objects[&pointer_path("conn")].generation, 1);
}
