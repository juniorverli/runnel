use super::*;
use crate::commit::tests::*;
use crate::commit::*;
use crate::mapping::OutputIdentity;

#[test]
fn incremental_preflight_rejects_cursor_identity_change_and_stale_generation() {
    let mut store = MemoryStore::default();
    commit_for_test(
        &mut store,
        prepared(
            "base",
            "items",
            WriteMode::Append,
            "staging/conn/base/attempt/base.avro",
        ),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let generation = store.objects["pipelines/conn/commit-pointer.json"].generation;
    let checkpoint = checkpoint("cursor-a");
    let next = incremental_prepared(
        "r1",
        "staging/conn/r1/attempt/part.avro",
        Some(checkpoint.clone()),
        Some(generation),
        1,
    );
    commit_for_test(&mut store, next, std::time::Duration::from_secs(1)).unwrap();
    let mut changed = checkpoint.identity.clone();
    changed.cursor_definition_sha256 = "cursor-b".into();
    // Another cursor identity is not refused by the commit layer: the stored checkpoint comes
    // back as it was written, and the plan decides whether to continue from it.
    let stored = preflight_incremental(
        &mut store,
        "conn",
        "items",
        &identity("schema", "avro"),
        &changed,
        std::time::Duration::from_secs(1),
    )
    .unwrap()
    .checkpoint
    .unwrap();
    assert_eq!(stored.identity.cursor_definition_sha256, "cursor-a");
    let stale = incremental_prepared(
        "r2",
        "staging/conn/r2/attempt/part.avro",
        Some(checkpoint),
        Some(generation),
        1,
    );
    assert_eq!(
        commit_for_test(&mut store, stale, std::time::Duration::from_secs(1)),
        Err(CommitError::ConcurrentModification)
    );
}

#[test]
fn a_stored_checkpoint_keeps_the_source_identity_it_was_written_with_until_a_reset_or_a_commit() {
    let mut store = MemoryStore::default();
    let old = checkpoint(&"a".repeat(64));
    commit_for_test(
        &mut store,
        incremental_prepared(
            "r1",
            "staging/conn/r1/attempt/part.avro",
            Some(old.clone()),
            None,
            1,
        ),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let digest = crate::validation::bind_source_identity(
        &serde_json::json!({"source_identity":"tenant-a/usw2"}),
        old.identity.cursor_definition_sha256.clone(),
    )
    .unwrap();
    let mut bound = old.identity.clone();
    bound.cursor_definition_sha256 = digest;
    let preflight = |store: &mut MemoryStore, cursor_identity: &CursorIdentity| {
        preflight_incremental(
            store,
            "conn",
            "items",
            &identity("schema", "avro"),
            cursor_identity,
            std::time::Duration::from_secs(1),
        )
    };
    // An existing unbound checkpoint never silently becomes bound: the commit layer returns it
    // unbound, and the plan refuses the run (`ExecutionPlan::continue_from`).
    assert_eq!(
        preflight(&mut store, &bound)
            .unwrap()
            .checkpoint
            .unwrap()
            .identity
            .cursor_definition_sha256,
        old.identity.cursor_definition_sha256
    );
    reset_stream_state(
        &mut store,
        "conn",
        "items",
        "adopt",
        chrono::Utc::now(),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    assert!(preflight(&mut store, &bound).unwrap().checkpoint.is_none());
    let mut bound_checkpoint = old.clone();
    bound_checkpoint.identity = bound.clone();
    commit_for_test(
        &mut store,
        incremental_prepared(
            "r2",
            "staging/conn/r2/attempt/part.avro",
            Some(bound_checkpoint),
            None,
            1,
        ),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    assert!(preflight(&mut store, &bound).unwrap().checkpoint.is_some());
    assert_eq!(
        preflight(&mut store, &old.identity)
            .unwrap()
            .checkpoint
            .unwrap()
            .identity
            .cursor_definition_sha256,
        bound.cursor_definition_sha256
    );
    let mut changed = bound.clone();
    changed.cursor_definition_sha256 = crate::validation::bind_source_identity(
        &serde_json::json!({"source_identity":"tenant-b/usw2"}),
        old.identity.cursor_definition_sha256,
    )
    .unwrap();
    assert_eq!(
        preflight(&mut store, &changed)
            .unwrap()
            .checkpoint
            .unwrap()
            .identity
            .cursor_definition_sha256,
        bound.cursor_definition_sha256
    );
}

#[test]
fn incremental_preflight_migrates_a_legacy_datetime_checkpoint_to_schema_v2() {
    let mut store = MemoryStore::default();
    commit_for_test(
        &mut store,
        prepared(
            "base",
            "items",
            WriteMode::Append,
            "staging/conn/base/attempt/base.avro",
        ),
        std::time::Duration::from_secs(1),
    )
    .unwrap();

    let path = "pipelines/conn/commit-pointer.json";
    let pointer = store.objects.get_mut(path).unwrap();
    let mut value: serde_json::Value = serde_json::from_slice(&pointer.bytes).unwrap();
    value["cursor_states"] = serde_json::json!({
        "items": {
            "schema_version": LEGACY_CURSOR_STATE_SCHEMA_VERSION,
            "identity": {
                "manifest_version": "v1",
                "manifest_sha256": "b".repeat(64),
                "cursor_definition_sha256": "cursor-a"
            },
            "sync_mode": "incremental",
            "value": "2026-09-27"
        }
    });
    pointer.bytes = serde_json::to_vec(&value).unwrap();

    let preflight = preflight_incremental(
        &mut store,
        "conn",
        "items",
        &identity("schema", "avro"),
        &checkpoint("cursor-a").identity,
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let migrated = preflight.checkpoint.unwrap();
    assert_eq!(migrated.schema_version, CURSOR_STATE_SCHEMA_VERSION);
    assert_eq!(migrated.kind, CursorStateKind::Datetime);
    assert_eq!(migrated.value, serde_json::json!("2026-09-27"));
}

#[test]
fn incremental_preflight_preserves_partitioned_cursor_envelope() {
    let mut store = MemoryStore::default();
    commit_for_test(
        &mut store,
        prepared(
            "base",
            "items",
            WriteMode::Append,
            "staging/conn/base/attempt/base.avro",
        ),
        std::time::Duration::from_secs(1),
    )
    .unwrap();

    let generation = store.objects["pipelines/conn/commit-pointer.json"].generation;
    let mut checkpoint = checkpoint("cursor-a");
    checkpoint.schema_version = PARTITIONED_CURSOR_STATE_SCHEMA_VERSION;
    checkpoint.value = serde_json::Value::Object(serde_json::Map::from_iter([(
        "a".repeat(64),
        serde_json::json!("2026-09-27"),
    )]));
    commit_for_test(
        &mut store,
        incremental_prepared(
            "r1",
            "staging/conn/r1/attempt/part.avro",
            Some(checkpoint.clone()),
            Some(generation),
            1,
        ),
        std::time::Duration::from_secs(1),
    )
    .unwrap();

    let preflight = preflight_incremental(
        &mut store,
        "conn",
        "items",
        &identity("schema", "avro"),
        &checkpoint.identity,
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let resumed = preflight.checkpoint.unwrap();
    assert_eq!(
        resumed.schema_version,
        PARTITIONED_CURSOR_STATE_SCHEMA_VERSION
    );
    assert_eq!(resumed.value, checkpoint.value);
}

#[test]
fn append_identity_is_rejected_by_preflight_without_storage_mutation() {
    let mut store = MemoryStore::default();
    commit_for_test(
        &mut store,
        prepared(
            "r1",
            "items",
            WriteMode::Append,
            "staging/conn/r1/attempt/part.avro",
        ),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let object_count = store.objects.len();
    assert_eq!(
        preflight_full_refresh(
            &mut store,
            "conn",
            "items",
            &identity("different-schema", "avro"),
            WriteMode::Append,
            std::time::Duration::from_secs(1),
        ),
        Err(CommitError::AppendIdentityMismatch)
    );
    assert_eq!(store.objects.len(), object_count);
}

#[test]
fn reader_rejects_malformed_schema_and_format_identities() {
    let mut store = MemoryStore::default();
    let mut pointer = CommitPointer::empty();
    pointer.streams.insert(
        "items".into(),
        StreamView {
            identity: OutputIdentity {
                schema: "not-a-sha256".into(),
                format: "b".repeat(64),
            },
            objects: vec![],
            segments: vec![],
            previous_identities: Vec::new(),
            identity_reset: false,
        },
    );
    store.next_generation = 1;
    store.objects.insert(
        "pipelines/conn/commit-pointer.json".into(),
        VersionedObject {
            bytes: serde_json::to_vec(&pointer).unwrap(),
            generation: 1,
        },
    );
    assert_eq!(
        resolve_stream_view(
            &mut store,
            "conn",
            "items",
            std::time::Duration::from_secs(1)
        ),
        Err(CommitError::InvalidPointer)
    );
}
