use super::*;
use crate::commit::tests::*;
use crate::commit::*;

#[test]
fn append_modes_reference_the_original_staged_object() {
    use crate::execution::{ExecutionError, ObjectPort, write_immutable_part};
    use std::time::Duration;

    struct PartWriter<'a> {
        store: &'a mut MemoryStore,
        writes: usize,
    }

    impl ObjectPort for PartWriter<'_> {
        fn put(
            &mut self,
            path: &str,
            data: Vec<u8>,
            timeout: Duration,
        ) -> Result<u64, ExecutionError> {
            self.writes += 1;
            self.store
                .create_immutable(path, data, timeout)
                .map_err(|_| ExecutionError::Sink)
        }
    }

    let timeout = Duration::from_secs(1);
    for mode in [WriteMode::Append, WriteMode::AppendDeduped] {
        let mut store = MemoryStore::default();
        let path = "staging/conn/r1/attempt/part.avro";
        let mut writer = PartWriter {
            store: &mut store,
            writes: 0,
        };
        let bytes = b"encoded rows";
        let original =
            write_immutable_part(&mut writer, path.into(), bytes.to_vec(), 1, timeout).unwrap();
        assert_eq!(writer.writes, 1);
        assert_eq!(original.sha256, crate::digest::sha256_hex(bytes));

        let mut output = prepared("r1", "items", mode, path);
        output.objects = vec![original.clone()];
        commit_for_test(&mut store, output, timeout).unwrap();

        let view = resolve_stream_view_for_read(&mut store, "conn", "items", timeout)
            .unwrap()
            .unwrap();
        assert_eq!(view.objects, vec![original.clone()]);
        assert_eq!(store.objects[path].generation, original.generation);
        assert_eq!(
            store
                .objects
                .iter()
                .filter(|(_, object)| object.bytes.as_slice() == bytes)
                .count(),
            1
        );
    }
}

#[test]
fn immutable_part_rejects_missing_generation_and_write_errors() {
    use crate::execution::{ExecutionError, ObjectPort, write_immutable_part};
    use std::time::Duration;

    struct Writer(Result<u64, ExecutionError>);
    impl ObjectPort for Writer {
        fn put(&mut self, _: &str, _: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
            self.0.clone()
        }
    }

    for result in [Ok(0), Err(ExecutionError::Sink)] {
        assert!(
            write_immutable_part(
                &mut Writer(result),
                "part".into(),
                b"rows".to_vec(),
                1,
                Duration::from_secs(1),
            )
            .is_err()
        );
    }
}

#[test]
fn incremental_commit_advances_cursor_atomically_and_empty_run_retains_it() {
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
    let pointer_path = "pipelines/conn/commit-pointer.json";
    let generation = store.objects[pointer_path].generation;
    let first = incremental_prepared(
        "r1",
        "staging/conn/r1/attempt/part.avro",
        Some(checkpoint("cursor-a")),
        Some(generation),
        1,
    );
    commit_for_test(&mut store, first, std::time::Duration::from_secs(1)).unwrap();
    let current = store.objects[pointer_path].clone();
    let pointer: CommitPointer = serde_json::from_slice(&current.bytes).unwrap();
    assert_eq!(pointer.cursor_states["items"], checkpoint("cursor-a"));
    let prepared_record = &store.objects["commits/conn/r1/attempt.json"].bytes;
    assert!(!String::from_utf8_lossy(prepared_record).contains("2026-09-27"));
    assert_eq!(pointer.streams["items"].objects.len(), 2);

    let empty = incremental_prepared(
        "r2",
        "staging/conn/r2/attempt/empty.avro",
        None,
        Some(current.generation),
        0,
    );
    commit_for_test(&mut store, empty, std::time::Duration::from_secs(1)).unwrap();
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
    assert_eq!(pointer.cursor_states["items"], checkpoint("cursor-a"));
    assert_eq!(pointer.streams["items"].objects.len(), 3);
}

#[test]
fn incremental_count_checkpoint_rejects_non_integer_state_before_pointer_update() {
    for invalid in [
        serde_json::Value::String("4.2".into()),
        serde_json::json!(4.2),
        serde_json::Value::Null,
    ] {
        let mut checkpoint = checkpoint("count-cursor");
        checkpoint.kind = CursorStateKind::Incrementing;
        checkpoint.value = invalid;
        let prepared = incremental_prepared(
            "count-run",
            "staging/conn/count-run/attempt/count.avro",
            Some(checkpoint),
            None,
            1,
        );
        assert!(matches!(
            CommitPointer::empty().prepare_incremental(prepared),
            Err(CommitError::InvalidPreparedOutput)
        ));
    }
}

#[test]
fn sync_token_publication_validates_shape_and_kind_without_comparing_tokens() {
    for value in [
        serde_json::json!({"state_type":"sync_token"}),
        serde_json::json!({"state_type":"sync_token","token":"a"}),
    ] {
        let mut candidate = checkpoint("sync");
        candidate.kind = CursorStateKind::SyncToken;
        candidate.value = value.clone();
        let mut previous = candidate.clone();
        previous.value = serde_json::json!({"state_type":"sync_token","token":"z"});
        let mut pointer = CommitPointer::empty();
        pointer.cursor_states.insert("items".into(), previous);
        let output = incremental_prepared(
            "sync",
            "staging/conn/sync/attempt/sync.avro",
            Some(candidate.clone()),
            None,
            1,
        );
        let next = pointer.prepare_incremental(output).unwrap();
        assert_eq!(next.cursor_states["items"].value, value);
        for (kind, value, version) in [
            (
                CursorStateKind::SyncToken,
                serde_json::json!({"state_type":"sync_token","token":false}),
                CURSOR_STATE_SCHEMA_VERSION,
            ),
            (
                CursorStateKind::SyncToken,
                serde_json::json!({"state_type":"sync_token","token":"a"}),
                PARTITIONED_CURSOR_STATE_SCHEMA_VERSION,
            ),
        ] {
            candidate.kind = kind;
            candidate.value = value;
            candidate.schema_version = version;
            let output = incremental_prepared(
                "sync",
                "staging/conn/sync/attempt/sync.avro",
                Some(candidate.clone()),
                None,
                1,
            );
            assert!(pointer.prepare_incremental(output).is_err());
        }
        // Another kind than the stored one is a cursor change: it never stops the stream, and the
        // checkpoint keeps the one it replaced.
        candidate.kind = CursorStateKind::Datetime;
        candidate.value = serde_json::json!("2026-11-01");
        candidate.schema_version = CURSOR_STATE_SCHEMA_VERSION;
        let output = incremental_prepared(
            "sync",
            "staging/conn/sync/attempt/sync.avro",
            Some(candidate.clone()),
            None,
            1,
        );
        let next = pointer.prepare_incremental(output).unwrap();
        assert_eq!(
            next.cursor_states["items"]
                .previous
                .as_ref()
                .map(|p| p.kind),
            Some(CursorStateKind::SyncToken)
        );
    }
}

#[test]
fn selected_streams_share_one_prepared_record_and_one_pointer_cas() {
    let mut store = MemoryStore::default();
    commit_for_test(
        &mut store,
        prepared(
            "seed",
            "untouched",
            WriteMode::Append,
            "staging/conn/seed/attempt/old.avro",
        ),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let pointer_path = "pipelines/conn/commit-pointer.json";
    let (lease_generation, fence) = claim_run(
        &mut store,
        "conn",
        "batch",
        "attempt",
        "worker-a",
        now(),
        lease_policy(),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let expected = Some(lease_generation);
    let make = |stream: &str| PreparedStream {
        source_schema_observation: None,
        pipeline_id: "conn".into(),
        run_id: "batch".into(),
        attempt_id: "attempt".into(),
        stream: stream.into(),
        identity: identity("schema", "avro"),
        mode: WriteMode::Overwrite,
        source_mode: SourceSyncMode::FullRefresh,
        cursor_checkpoint: None,
        expected_pointer_generation: expected,
        objects: vec![object(
            &format!("staging/conn/batch/attempt/{stream}.avro"),
            1,
        )],
        evolves_from: None,
        windows_remaining: false,
        partition_states_evicted: 0,
        dedup_delta: false,
        kept_objects: Vec::new(),
    };
    let before_cas = store.cas_calls;
    let receipt = commit_selected_streams(
        &mut store,
        vec![make("one"), make("two")],
        "worker-a",
        fence,
        now(),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    assert_eq!(store.cas_calls, before_cas + 1);
    assert_eq!(receipt.prepared_path, "commits/conn/batch/attempt.json");
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
    assert!(pointer.streams.contains_key("one"));
    assert!(pointer.streams.contains_key("two"));
    assert!(pointer.streams.contains_key("untouched"));
    assert_eq!(
        pointer.history[1].prepared_record,
        pointer.history[2].prepared_record
    );
    let record: PreparedCommitRecord =
        serde_json::from_slice(&store.objects[&receipt.prepared_path].bytes).unwrap();
    assert_eq!(record.streams.len(), 2);
}

#[test]
fn selected_streams_resolve_a_lost_cas_response_from_pointer_authority() {
    let mut store = MemoryStore {
        lose_cas_response_on: Some(2),
        lose_create_response_on: Some(1),
        ..MemoryStore::default()
    };
    let (lease_generation, fence) = claim_run(
        &mut store,
        "conn",
        "r1",
        "a1",
        "worker-a",
        now(),
        lease_policy(),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let prepared = PreparedStream {
        source_schema_observation: None,
        pipeline_id: "conn".into(),
        run_id: "r1".into(),
        attempt_id: "a1".into(),
        stream: "items".into(),
        identity: identity("schema", "avro"),
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::FullRefresh,
        cursor_checkpoint: None,
        expected_pointer_generation: Some(lease_generation),
        objects: vec![object("staging/conn/r1/a1/data.avro", 1)],
        evolves_from: None,
        windows_remaining: false,
        partition_states_evicted: 0,
        dedup_delta: false,
        kept_objects: Vec::new(),
    };
    let receipt = commit_selected_streams(
        &mut store,
        vec![prepared],
        "worker-a",
        fence,
        now(),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    assert!(receipt.pointer_generation > 0);
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["pipelines/conn/commit-pointer.json"].bytes).unwrap();
    assert!(pointer.streams.contains_key("items"));
}

#[test]
fn data_integrity_applied_cas_with_failed_readback_has_unknown_outcome() {
    let mut store = MemoryStore {
        lose_cas_response_on: Some(2),
        fail_read_after_lost_cas: true,
        ..MemoryStore::default()
    };
    let (lease_generation, fence) = claim_run(
        &mut store,
        "conn",
        "r1",
        "a1",
        "worker-a",
        now(),
        lease_policy(),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let prepared = PreparedStream {
        source_schema_observation: None,
        pipeline_id: "conn".into(),
        run_id: "r1".into(),
        attempt_id: "a1".into(),
        stream: "items".into(),
        identity: identity("schema", "avro"),
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::FullRefresh,
        cursor_checkpoint: None,
        expected_pointer_generation: Some(lease_generation),
        objects: vec![object("staging/conn/r1/a1/data.avro", 1)],
        evolves_from: None,
        windows_remaining: false,
        partition_states_evicted: 0,
        dedup_delta: false,
        kept_objects: Vec::new(),
    };
    let error = commit_selected_streams(
        &mut store,
        vec![prepared],
        "worker-a",
        fence,
        now(),
        std::time::Duration::from_secs(1),
    )
    .unwrap_err();
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["pipelines/conn/commit-pointer.json"].bytes).unwrap();
    assert!(pointer.streams.contains_key("items"));
    assert_eq!(error.code(), "RNL-COMMIT-OUTCOME-UNKNOWN");
    let result = Err(crate::commit::RunFailure::from(error));
    assert_eq!(
        crate::commit::run_outcome_state(&result),
        ("unknown", Some("commit_outcome_unknown"))
    );
    let manifest = crate::commit::materialize_run_manifest(
        &mut store,
        "conn",
        "r1",
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    assert_eq!(manifest.status, crate::commit::TerminalStatus::Succeeded);
}

#[test]
fn cancellation_after_prepare_leaves_the_prepared_record_unreferenced() {
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    let (generation, fence) = claim_run(
        &mut store,
        "conn",
        "r1",
        "a1",
        "worker-a",
        now(),
        lease_policy(),
        timeout,
    )
    .unwrap();
    let cas_calls = store.cas_calls;
    let mut stream = prepared(
        "r1",
        "items",
        WriteMode::Overwrite,
        "staging/conn/r1/a1/part.avro",
    );
    stream.attempt_id = "a1".into();
    stream.expected_pointer_generation = Some(generation);
    // Not cancelled during or just after verification, then cancelled before the CAS.
    let mut checks = 0;
    let result = commit_selected_streams_cancellable(
        &mut store,
        vec![stream],
        "worker-a",
        fence,
        now(),
        timeout,
        move || {
            checks += 1;
            checks > 2
        },
    );
    assert_eq!(result, Err(CommitError::Cancelled));
    assert_eq!(store.cas_calls, cas_calls);
    assert!(store.objects.contains_key("commits/conn/r1/a1.json"));
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["pipelines/conn/commit-pointer.json"].bytes).unwrap();
    assert!(pointer.streams.is_empty());
    assert!(pointer.active_run.is_some());
}

#[test]
fn incremental_cas_conflict_retries_while_fence_is_current() {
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
    let pointer_path = "pipelines/conn/commit-pointer.json";
    let generation = store.objects[pointer_path].generation;
    let initial = checkpoint("cursor-a");
    let first = incremental_prepared(
        "r1",
        "staging/conn/r1/attempt/part.avro",
        Some(initial.clone()),
        Some(generation),
        1,
    );
    commit_for_test(&mut store, first, std::time::Duration::from_secs(1)).unwrap();
    let before = store.objects[pointer_path].clone();
    let current: CommitPointer = serde_json::from_slice(&before.bytes).unwrap();
    store.conflict_on_cas_twice = Some(store.cas_calls + 2);
    let mut advanced = checkpoint("cursor-a");
    advanced.value = serde_json::json!("2026-09-28");
    let next = incremental_prepared(
        "r2",
        "staging/conn/r2/attempt/part.avro",
        Some(advanced),
        Some(before.generation),
        1,
    );
    commit_for_test(&mut store, next, std::time::Duration::from_secs(1)).unwrap();
    let after = &store.objects[pointer_path];
    let pointer: CommitPointer = serde_json::from_slice(&after.bytes).unwrap();
    assert_eq!(
        pointer.streams["items"].objects.len(),
        current.streams["items"].objects.len() + 1
    );
    assert_eq!(
        pointer.cursor_states["items"].value,
        serde_json::json!("2026-09-28")
    );
}

#[test]
fn full_refresh_overwrite_clears_the_replaced_stream_cursor() {
    let mut pointer = CommitPointer::empty();
    pointer
        .cursor_states
        .insert("items".into(), checkpoint("cursor-a"));
    let next = pointer
        .prepare_full_refresh(prepared(
            "overwrite",
            "items",
            WriteMode::Overwrite,
            "staging/conn/overwrite/attempt/replacement.avro",
        ))
        .unwrap();
    assert!(!next.cursor_states.contains_key("items"));
}

#[test]
fn full_refresh_dedup_modes_publish_replacement_views_with_mode_specific_cursor_rules() {
    let prior = CommitPointer::empty()
        .prepare_full_refresh(prepared(
            "r0",
            "items",
            WriteMode::Append,
            "staging/conn/r0/attempt/old.avro",
        ))
        .unwrap();
    let mut prior_with_cursor = prior;
    prior_with_cursor
        .cursor_states
        .insert("items".into(), checkpoint("cursor-a"));

    let appended = prior_with_cursor
        .prepare_full_refresh(prepared(
            "r1",
            "items",
            WriteMode::AppendDeduped,
            "staging/conn/r1/attempt/merged.avro",
        ))
        .unwrap();
    assert_eq!(
        appended.streams["items"].objects,
        vec![object("staging/conn/r1/attempt/merged.avro", 1)]
    );
    assert_eq!(appended.cursor_states["items"], checkpoint("cursor-a"));

    let overwritten = prior_with_cursor
        .prepare_full_refresh(prepared(
            "r2",
            "items",
            WriteMode::OverwriteDeduped,
            "staging/conn/r2/attempt/merged.avro",
        ))
        .unwrap();
    assert_eq!(
        overwritten.streams["items"].objects,
        vec![object("staging/conn/r2/attempt/merged.avro", 1)]
    );
    assert!(!overwritten.cursor_states.contains_key("items"));
}

#[test]
fn incremental_append_deduped_replaces_view_and_advances_cursor_atomically() {
    let mut pointer = CommitPointer::empty()
        .prepare_full_refresh(prepared(
            "r0",
            "items",
            WriteMode::Append,
            "staging/conn/r0/attempt/old.avro",
        ))
        .unwrap();
    pointer
        .cursor_states
        .insert("items".into(), checkpoint("cursor-a"));

    let mut advanced = checkpoint("cursor-a");
    advanced.value = serde_json::json!("2026-09-28");
    let mut compacted = incremental_prepared(
        "r1",
        "staging/conn/r1/attempt/merged.avro",
        Some(advanced.clone()),
        None,
        2,
    );
    compacted.mode = WriteMode::AppendDeduped;
    let next = pointer.prepare_incremental(compacted).unwrap();
    let mut merged_ref = object("staging/conn/r1/attempt/merged.avro", 1);
    merged_ref.records = 2;
    assert_eq!(next.streams["items"].objects, vec![merged_ref]);
    assert_eq!(next.cursor_states["items"], advanced);
}

#[test]
fn append_deduped_requires_the_existing_output_identity() {
    let prior = CommitPointer::empty()
        .prepare_full_refresh(prepared(
            "r0",
            "items",
            WriteMode::Append,
            "staging/conn/r0/attempt/old.avro",
        ))
        .unwrap();
    let mut changed = prepared(
        "r1",
        "items",
        WriteMode::AppendDeduped,
        "staging/conn/r1/attempt/merged.avro",
    );
    changed.identity = identity("different-schema", "parquet");
    assert_eq!(
        prior.prepare_full_refresh(changed),
        Err(CommitError::AppendIdentityMismatch)
    );
}

#[test]
fn commit_publishes_only_after_prepared_record_and_pointer_cas() {
    let mut store = MemoryStore::default();
    let receipt = commit_for_test(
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
    assert_eq!(receipt.pointer_path, "pipelines/conn/commit-pointer.json");
    assert_eq!(receipt.prepared_path, "commits/conn/r1/attempt.json");
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects[&receipt.pointer_path].bytes).unwrap();
    assert_eq!(
        pointer.streams["items"].objects[0].path,
        "staging/conn/r1/attempt/part.avro"
    );
    assert_eq!(pointer.history[0].attempt_id, "attempt");
    assert_eq!(
        pointer.history[0].prepared_record.as_ref().unwrap().path,
        receipt.prepared_path
    );
    assert!(store.objects.contains_key(&receipt.prepared_path));
}

#[test]
fn failed_pointer_cas_leaves_prepared_record_unreachable() {
    let mut store = MemoryStore {
        fence_on_conflict_call: Some(2),
        ..MemoryStore::default()
    };
    let result = commit_for_test(
        &mut store,
        prepared(
            "r1",
            "items",
            WriteMode::Append,
            "staging/conn/r1/attempt/part.avro",
        ),
        std::time::Duration::from_secs(1),
    );
    assert_eq!(result, Err(CommitError::FencedOwner));
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["pipelines/conn/commit-pointer.json"].bytes).unwrap();
    assert!(pointer.history.is_empty());
    assert!(store.objects.contains_key("commits/conn/r1/attempt.json"));
}

#[test]
fn generation_conflict_retries_while_owner_and_fence_match() {
    let mut store = MemoryStore::default();
    let first = prepared(
        "r1",
        "items",
        WriteMode::Append,
        "staging/conn/r1/attempt/part.avro",
    );
    commit_for_test(&mut store, first, std::time::Duration::from_secs(1)).unwrap();
    let pointer_path = "pipelines/conn/commit-pointer.json";
    let before: CommitPointer = serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
    store.conflict_on_cas_twice = Some(store.cas_calls + 2);

    let second = prepared(
        "r2",
        "items",
        WriteMode::Append,
        "staging/conn/r2/attempt/part.avro",
    );
    commit_for_test(&mut store, second, std::time::Duration::from_secs(1)).unwrap();
    let after: CommitPointer = serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
    assert_eq!(
        after.streams["items"].objects.len(),
        before.streams["items"].objects.len() + 1
    );
    assert!(after.active_run.is_none());
}

#[test]
fn append_extends_only_selected_stream_and_keeps_run_history() {
    let first = CommitPointer::empty()
        .prepare_full_refresh(prepared(
            "r1",
            "items",
            WriteMode::Append,
            "staging/conn/r1/attempt/old.avro",
        ))
        .unwrap();
    let first = first
        .prepare_full_refresh(prepared(
            "r2",
            "items",
            WriteMode::Append,
            "staging/conn/r2/attempt/part.avro",
        ))
        .unwrap();
    let next = first
        .prepare_full_refresh(prepared(
            "r3",
            "other",
            WriteMode::Overwrite,
            "staging/conn/r3/attempt/part.avro",
        ))
        .unwrap();
    assert_eq!(next.streams["items"].objects.len(), 2);
    assert_eq!(next.streams["other"].objects.len(), 1);
    assert_eq!(next.history.len(), 3);
}

#[test]
fn overwrite_replaces_only_stream_view_but_preserves_history() {
    let first = CommitPointer::empty()
        .prepare_full_refresh(prepared(
            "r1",
            "items",
            WriteMode::Append,
            "staging/conn/r1/attempt/old.avro",
        ))
        .unwrap();
    let next = first
        .prepare_full_refresh(prepared(
            "r2",
            "items",
            WriteMode::Overwrite,
            "staging/conn/r2/attempt/new.avro",
        ))
        .unwrap();
    assert_eq!(
        next.streams["items"].objects,
        vec![object("staging/conn/r2/attempt/new.avro", 1)]
    );
    assert_eq!(next.history.len(), 2);
}

#[test]
fn append_rejects_identity_change_without_mutating_pointer() {
    let first = CommitPointer::empty()
        .prepare_full_refresh(prepared(
            "r1",
            "items",
            WriteMode::Append,
            "staging/conn/r1/attempt/old.avro",
        ))
        .unwrap();
    let mut mismatched = prepared(
        "r2",
        "items",
        WriteMode::Append,
        "staging/conn/r2/attempt/new.avro",
    );
    mismatched.identity = identity("other-schema", "avro");
    assert_eq!(
        first.prepare_full_refresh(mismatched),
        Err(CommitError::AppendIdentityMismatch)
    );
    assert_eq!(first.streams["items"].objects.len(), 1);
}

#[test]
fn malformed_refs_and_unsupported_pointer_versions_fail_closed() {
    let mut invalid = prepared(
        "r1",
        "items",
        WriteMode::Append,
        "staging/conn/r1/attempt/part.avro",
    );
    invalid.objects[0].generation = 0;
    assert_eq!(
        CommitPointer::empty().prepare_full_refresh(invalid),
        Err(CommitError::InvalidPreparedOutput)
    );
    let mut pointer = CommitPointer::empty();
    pointer.schema_version += 1;
    assert_eq!(
        pointer.prepare_full_refresh(prepared(
            "r1",
            "items",
            WriteMode::Append,
            "staging/conn/r1/attempt/part.avro"
        )),
        Err(CommitError::InvalidPointer)
    );

    let mut escaped = prepared(
        "r1",
        "items",
        WriteMode::Append,
        "staging/conn/r1/attempt/../other.avro",
    );
    escaped.objects[0].generation = 1;
    assert_eq!(
        CommitPointer::empty().prepare_full_refresh(escaped),
        Err(CommitError::InvalidPreparedOutput)
    );
}

/// A store whose lease supervision is observed, and refused from the `refuse_at`-th call on.
struct Supervised<'a> {
    store: &'a mut MemoryStore,
    calls: usize,
    refuse_at: Option<usize>,
}

struct VerificationFailures {
    failures: Vec<CommitError>,
    calls: usize,
    lease_checks: usize,
    refuse_lease_at: Option<usize>,
}
impl CommitControlPort for VerificationFailures {
    fn read(
        &mut self,
        _: &str,
        _: std::time::Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        unreachable!()
    }
    fn create_immutable(
        &mut self,
        _: &str,
        _: Vec<u8>,
        _: std::time::Duration,
    ) -> Result<u64, CommitError> {
        unreachable!()
    }
    fn compare_and_swap(
        &mut self,
        _: &str,
        _: Option<u64>,
        _: Vec<u8>,
        _: std::time::Duration,
    ) -> Result<CasResult, CommitError> {
        unreachable!()
    }
    fn supervise_lease(
        &mut self,
        _: chrono::DateTime<chrono::Utc>,
        timeout: std::time::Duration,
    ) -> Result<std::time::Duration, CommitError> {
        self.lease_checks += 1;
        if self.refuse_lease_at == Some(self.lease_checks) {
            Err(CommitError::LeaseExpired)
        } else {
            Ok(timeout)
        }
    }
    fn verify_output(&mut self, _: &ObjectRef, _: std::time::Duration) -> Result<(), CommitError> {
        self.calls += 1;
        if self.failures.is_empty() {
            Ok(())
        } else {
            Err(self.failures.remove(0))
        }
    }
}

#[test]
fn staged_verification_retries_only_store_failures_and_checks_fencing() {
    let object = prepared(
        "r1",
        "items",
        WriteMode::Append,
        "staging/conn/r1/attempt/p.avro",
    )
    .objects
    .remove(0);
    let timeout = std::time::Duration::from_secs(1);
    for (failures, refused, expected, calls, leases) in [
        (
            vec![CommitError::StoreFailure, CommitError::StoreFailure],
            None,
            Ok(()),
            3,
            3,
        ),
        (
            vec![CommitError::StoreFailure; 3],
            None,
            Err(CommitError::StoreFailure),
            3,
            3,
        ),
        (
            vec![CommitError::InvalidPreparedOutput],
            None,
            Err(CommitError::InvalidPreparedOutput),
            1,
            1,
        ),
        (
            vec![CommitError::StoreFailure],
            Some(2),
            Err(CommitError::LeaseExpired),
            1,
            2,
        ),
    ] {
        let mut store = VerificationFailures {
            failures,
            calls: 0,
            lease_checks: 0,
            refuse_lease_at: refused,
        };
        assert_eq!(
            verify_staged_output(
                &mut store,
                std::slice::from_ref(&object),
                &now,
                timeout,
                &mut || false
            ),
            expected
        );
        assert_eq!((store.calls, store.lease_checks), (calls, leases));
    }
    let mut store = VerificationFailures {
        failures: vec![CommitError::StoreFailure],
        calls: 0,
        lease_checks: 0,
        refuse_lease_at: None,
    };
    let mut checks = 0;
    assert_eq!(
        verify_staged_output(
            &mut store,
            std::slice::from_ref(&object),
            &now,
            timeout,
            &mut || {
                checks += 1;
                checks == 2
            }
        ),
        Err(CommitError::Cancelled)
    );
    assert_eq!((store.calls, store.lease_checks), (1, 1));
}

impl CommitControlPort for Supervised<'_> {
    fn read(
        &mut self,
        path: &str,
        timeout: std::time::Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.store.read(path, timeout)
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<u64, CommitError> {
        self.store.create_immutable(path, bytes, timeout)
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<CasResult, CommitError> {
        self.store.compare_and_swap(path, expected, bytes, timeout)
    }
    fn supervise_lease(
        &mut self,
        _: chrono::DateTime<chrono::Utc>,
        timeout: std::time::Duration,
    ) -> Result<std::time::Duration, CommitError> {
        self.calls += 1;
        if self.refuse_at.is_some_and(|at| self.calls >= at) {
            return Err(CommitError::LeaseExpired);
        }
        Ok(timeout)
    }
    fn verify_output(
        &mut self,
        object: &ObjectRef,
        timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        self.store.verify_output(object, timeout)
    }
}

struct Batched<'a> {
    inner: Supervised<'a>,
    batches: Vec<usize>,
    fail_on: Option<usize>,
}
impl CommitControlPort for Batched<'_> {
    fn read(
        &mut self,
        path: &str,
        timeout: std::time::Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.inner.read(path, timeout)
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<u64, CommitError> {
        self.inner.create_immutable(path, bytes, timeout)
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<CasResult, CommitError> {
        self.inner.compare_and_swap(path, expected, bytes, timeout)
    }
    fn supervise_lease(
        &mut self,
        now: chrono::DateTime<chrono::Utc>,
        timeout: std::time::Duration,
    ) -> Result<std::time::Duration, CommitError> {
        self.inner.supervise_lease(now, timeout)
    }
    fn output_verification_batch_size(&self) -> usize {
        8
    }
    fn verify_outputs(
        &mut self,
        objects: &[ObjectRef],
        timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        self.batches.push(objects.len());
        for object in objects {
            self.inner.verify_output(object, timeout)?;
        }
        if self.fail_on == Some(self.batches.len()) {
            Err(CommitError::InvalidPreparedOutput)
        } else {
            Ok(())
        }
    }
}

#[test]
fn batched_verification_covers_every_object_before_publication() {
    let timeout = std::time::Duration::from_secs(1);
    for fail_on in [None, Some(2)] {
        let mut store = MemoryStore::default();
        let mut stream = prepared(
            "run-1",
            "items",
            WriteMode::Append,
            "staging/conn/run-1/attempt/part-0.avro",
        );
        for i in 1..10 {
            let mut object = stream.objects[0].clone();
            object.path = format!("staging/conn/run-1/attempt/part-{i}.avro");
            stream.objects.push(object);
        }
        let (generation, fence) = claim_run_with_manifest_inputs(
            &mut store,
            "conn",
            "run-1",
            "attempt",
            "test-owner",
            now(),
            lease_policy(),
            timeout,
            test_manifest_inputs(vec!["items".into()]),
        )
        .unwrap();
        stream.expected_pointer_generation = Some(generation);
        let before = store.objects["pipelines/conn/commit-pointer.json"].clone();
        let mut control = Batched {
            inner: Supervised {
                store: &mut store,
                calls: 0,
                refuse_at: None,
            },
            batches: Vec::new(),
            fail_on,
        };
        let result = commit_selected_streams_supervised(
            &mut control,
            vec![stream],
            "test-owner",
            fence,
            &now,
            timeout,
            || false,
        );
        assert_eq!(control.batches, vec![8, 2]);
        if fail_on.is_some() {
            assert_eq!(result.err(), Some(CommitError::InvalidPreparedOutput));
            assert_eq!(store.objects["pipelines/conn/commit-pointer.json"], before);
        } else {
            result.unwrap();
            let pointer: CommitPointer =
                serde_json::from_slice(&store.objects["pipelines/conn/commit-pointer.json"].bytes)
                    .unwrap();
            assert_eq!(pointer.streams["items"].objects.len(), 10);
        }
    }
}

#[test]
fn a_supervised_commit_checks_the_lease_before_each_verification_and_its_writes() {
    let t = std::time::Duration::from_secs(1);
    for refuse_at in [None, Some(2)] {
        let mut store = MemoryStore::default();
        let mut prepared = prepared(
            "run-1",
            "items",
            WriteMode::Append,
            "staging/conn/run-1/attempt/part-0.avro",
        );
        let mut second = prepared.objects[0].clone();
        second.path = "staging/conn/run-1/attempt/part-1.avro".into();
        prepared.objects.push(second);
        let (generation, fence) = claim_run_with_manifest_inputs(
            &mut store,
            "conn",
            "run-1",
            "attempt",
            "test-owner",
            now(),
            lease_policy(),
            t,
            test_manifest_inputs(vec!["items".into()]),
        )
        .unwrap();
        prepared.expected_pointer_generation = Some(generation);
        let pointer_path = "pipelines/conn/commit-pointer.json";
        let before = store.objects[pointer_path].clone();
        let mut control = Supervised {
            store: &mut store,
            calls: 0,
            refuse_at,
        };
        let result = commit_selected_streams_supervised(
            &mut control,
            vec![prepared],
            "test-owner",
            fence,
            &now,
            t,
            || false,
        );
        let calls = control.calls;
        match refuse_at {
            // Once per staged object, then once before the writes.
            None => {
                result.unwrap();
                assert_eq!(calls, 3);
            }
            // A lease refused on the second object publishes nothing.
            Some(_) => {
                assert_eq!(result.err(), Some(CommitError::LeaseExpired));
                assert_eq!(calls, 2);
                assert_eq!(store.objects[pointer_path], before);
                assert!(
                    !store
                        .objects
                        .contains_key("commits/conn/run-1/attempt.json")
                );
            }
        }
    }
}

/// A store with a run lease of `remaining` left, whose every call takes `delay` and fails as a
/// timeout, without reaching the store, when its timeout is shorter.
struct SlowLeased<'a> {
    store: &'a mut MemoryStore,
    remaining: std::time::Duration,
    delay: std::time::Duration,
    /// Calls that completed once the commit had asked what the lease has left.
    reached: usize,
    /// When the commit asked what the lease has left: the writes that share it start there.
    asked_at: std::cell::Cell<Option<std::time::Instant>>,
}

impl SlowLeased<'_> {
    fn take(&mut self, timeout: std::time::Duration) -> Result<(), CommitError> {
        if timeout < self.delay {
            std::thread::sleep(timeout);
            return Err(CommitError::StoreFailure);
        }
        std::thread::sleep(self.delay);
        if self.asked_at.get().is_some() {
            self.reached += 1;
        }
        Ok(())
    }
}

impl CommitControlPort for SlowLeased<'_> {
    fn read(
        &mut self,
        path: &str,
        timeout: std::time::Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.take(timeout)?;
        self.store.read(path, timeout)
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<u64, CommitError> {
        self.take(timeout)?;
        self.store.create_immutable(path, bytes, timeout)
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<CasResult, CommitError> {
        self.take(timeout)?;
        self.store.compare_and_swap(path, expected, bytes, timeout)
    }
    fn lease_remaining(&self, _: chrono::DateTime<chrono::Utc>) -> Option<std::time::Duration> {
        self.asked_at.set(Some(std::time::Instant::now()));
        Some(self.remaining)
    }
    fn verify_output(
        &mut self,
        object: &ObjectRef,
        timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        self.store.verify_output(object, timeout)
    }
}

/// The writes of a commit (its record, its archive, its pointer, and the reads that settle each)
/// are several calls. Each used to take the whole timeout of the first, so a lease with 150 ms
/// left saw writes that went on for longer and a pointer written after the lease had ended.
#[test]
fn the_writes_of_a_commit_end_together_by_the_lease_that_is_left() {
    let t = std::time::Duration::from_secs(10);
    let mut store = MemoryStore::default();
    let mut stream = prepared(
        "run-1",
        "items",
        WriteMode::Append,
        "staging/conn/run-1/attempt/part-0.avro",
    );
    let (generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "run-1",
        "attempt",
        "test-owner",
        now(),
        lease_policy(),
        t,
        test_manifest_inputs(vec!["items".into()]),
    )
    .unwrap();
    stream.expected_pointer_generation = Some(generation);
    let pointer_path = "pipelines/conn/commit-pointer.json";
    let before = store.objects[pointer_path].clone();
    let remaining = std::time::Duration::from_millis(150);
    let mut control = SlowLeased {
        store: &mut store,
        remaining,
        delay: std::time::Duration::from_millis(120),
        reached: 0,
        asked_at: std::cell::Cell::new(None),
    };
    let result = commit_selected_streams_supervised(
        &mut control,
        vec![stream],
        "test-owner",
        fence,
        &now,
        t,
        || false,
    );
    assert!(
        control.asked_at.get().is_some(),
        "the commit asked what the lease has left: {result:?}"
    );
    assert!(
        result.is_err(),
        "the commit needed more calls than the lease had time for: {result:?}"
    );
    // Each call takes 120 ms of a lease with 150 ms left. Writes that share the lease get 30 ms
    // for the second, so only the first completes; with a whole timeout each, three or more
    // would. The count does not depend on how late a loaded machine wakes a sleeping thread.
    assert!(
        control.reached <= 1,
        "{} writes completed against a lease with {remaining:?} left",
        control.reached
    );
    assert_eq!(
        store.objects[pointer_path], before,
        "no pointer was written"
    );
}

#[test]
fn a_commit_cancelled_while_it_verifies_writes_nothing() {
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    let (generation, fence) = claim_run(
        &mut store,
        "conn",
        "r1",
        "a1",
        "worker-a",
        now(),
        lease_policy(),
        timeout,
    )
    .unwrap();
    let mut stream = prepared(
        "r1",
        "items",
        WriteMode::Overwrite,
        "staging/conn/r1/a1/part.avro",
    );
    stream.attempt_id = "a1".into();
    stream.expected_pointer_generation = Some(generation);
    let result = commit_selected_streams_cancellable(
        &mut store,
        vec![stream],
        "worker-a",
        fence,
        now(),
        timeout,
        || true,
    );
    assert_eq!(result, Err(CommitError::Cancelled));
    assert!(!store.objects.contains_key("commits/conn/r1/a1.json"));
}

mod idle_release {
    use super::*;
    use std::time::Duration;

    const T: Duration = Duration::from_secs(1);
    const POINTER: &str = "pipelines/conn/commit-pointer.json";

    /// A pointer with an incremental view of `items` at cursor `checkpoint("cursor-a")`.
    fn committed() -> MemoryStore {
        let mut store = MemoryStore::default();
        let seed = incremental_prepared(
            "seed",
            "staging/conn/seed/attempt/part.avro",
            Some(checkpoint("cursor-a")),
            None,
            1,
        );
        commit_for_test(&mut store, seed, T).unwrap();
        store
    }

    fn claim(store: &mut MemoryStore, run: &str) -> (u64, u64) {
        claim_run(
            store,
            "conn",
            run,
            "attempt",
            "test-owner",
            now(),
            lease_policy(),
            T,
        )
        .unwrap()
    }

    /// An incremental stream of `run` that staged nothing.
    fn empty(run: &str, generation: u64, cursor: Option<CursorCheckpoint>) -> PreparedStream {
        let mut stream = incremental_prepared(run, "unused", cursor, Some(generation), 0);
        stream.objects.clear();
        stream
    }

    fn commit_or_release(
        store: &mut MemoryStore,
        stream: PreparedStream,
        fence: u64,
    ) -> Result<CommitReceipt, CommitError> {
        commit_selected_streams_or_release_idle(
            store,
            vec![stream],
            "test-owner",
            fence,
            &now,
            T,
            || false,
            None,
            None,
            BTreeMap::new(),
        )
    }

    fn pointer(store: &MemoryStore) -> CommitPointer {
        serde_json::from_slice(&store.objects[POINTER].bytes).unwrap()
    }

    #[test]
    fn an_unchanged_cursor_and_no_object_release_the_lease_without_a_record() {
        let mut store = committed();
        let before = pointer(&store);
        let (generation, fence) = claim(&mut store, "empty");
        let creates = store.create_calls;
        let receipt = commit_or_release(
            &mut store,
            empty("empty", generation, Some(checkpoint("cursor-a"))),
            fence,
        )
        .unwrap();
        let manifest = receipt.idle.expect("idle");
        assert!(manifest.idle.is_some());
        assert_eq!(manifest.run_id, "empty");
        assert_eq!(store.create_calls, creates, "no record");
        let mut after = pointer(&store);
        assert_eq!(after.fencing_epoch, before.fencing_epoch + 1);
        after.fencing_epoch = before.fencing_epoch;
        assert_eq!(after, before);
        assert!(
            !store
                .objects
                .contains_key("commits/conn/empty/attempt.json")
        );
    }

    #[test]
    fn a_cursor_that_advances_without_objects_commits() {
        let mut store = committed();
        let (generation, fence) = claim(&mut store, "cursor-only");
        let mut advanced = checkpoint("cursor-a");
        advanced.value = serde_json::json!("2026-09-28");
        let receipt = commit_or_release(
            &mut store,
            empty("cursor-only", generation, Some(advanced.clone())),
            fence,
        )
        .unwrap();
        assert!(receipt.idle.is_none());
        assert!(
            store
                .objects
                .contains_key("commits/conn/cursor-only/attempt.json")
        );
        let after = pointer(&store);
        assert_eq!(after.cursor_states["items"], advanced);
        assert_eq!(
            after.terminal_outcomes.last().unwrap().path,
            receipt.prepared_path
        );
    }

    #[test]
    fn the_first_run_of_a_stream_commits_even_with_nothing() {
        let mut store = MemoryStore::default();
        let (generation, fence) = claim(&mut store, "first");
        let receipt =
            commit_or_release(&mut store, empty("first", generation, None), fence).unwrap();
        assert!(receipt.idle.is_none(), "the view's identity is new state");
        assert!(pointer(&store).streams.contains_key("items"));
    }

    #[test]
    fn a_run_with_an_object_commits() {
        let mut store = committed();
        let (generation, fence) = claim(&mut store, "data");
        let stream = incremental_prepared(
            "data",
            "staging/conn/data/attempt/part.avro",
            Some(checkpoint("cursor-a")),
            Some(generation),
            1,
        );
        let receipt = commit_or_release(&mut store, stream, fence).unwrap();
        assert!(receipt.idle.is_none());
    }

    #[test]
    fn a_run_that_published_a_checkpoint_commits() {
        let mut store = committed();
        let (generation, fence) = claim(&mut store, "checkpointed");
        // A checkpoint of this attempt is in the history: its final record must list it.
        let mut written = pointer(&store);
        let mut entry = written.history.last().unwrap().clone();
        entry.run_id = "checkpointed".into();
        entry.attempt_id = "attempt".into();
        written.history.push(entry);
        store.objects.get_mut(POINTER).unwrap().bytes = serde_json::to_vec(&written).unwrap();
        let receipt = commit_or_release(
            &mut store,
            empty("checkpointed", generation, Some(checkpoint("cursor-a"))),
            fence,
        )
        .unwrap();
        assert!(receipt.idle.is_none());
    }

    #[test]
    fn a_release_after_this_runs_own_renewal_lands() {
        let mut store = committed();
        let before = pointer(&store);
        let (generation, fence) = claim(&mut store, "renewed");
        // The lease is renewed between the commit's read and its write.
        let mut renewed = pointer(&store);
        renewed.active_run.as_mut().unwrap().lease_deadline += chrono::Duration::seconds(10);
        store.conflict_on_cas = Some(store.cas_calls + 1);
        store.next_generation += 1;
        let next = store.next_generation;
        store.objects.insert(
            POINTER.into(),
            VersionedObject {
                bytes: serde_json::to_vec(&renewed).unwrap(),
                generation: next,
            },
        );
        let stream = empty("renewed", generation, Some(checkpoint("cursor-a")));
        // The read happens on the renewed generation, so the commit sees no conflict at first;
        // force one on its write to exercise the retry.
        let mut stream = stream;
        stream.expected_pointer_generation = Some(next);
        let receipt = commit_or_release(&mut store, stream, fence).unwrap();
        assert!(receipt.idle.is_some());
        let mut after = pointer(&store);
        after.fencing_epoch = before.fencing_epoch;
        assert_eq!(after, before);
    }

    #[test]
    fn a_release_refuses_a_pointer_another_owner_took() {
        let mut store = committed();
        let (generation, fence) = claim(&mut store, "fenced");
        store.fence_on_conflict_call = Some(store.cas_calls + 1);
        let result = commit_or_release(
            &mut store,
            empty("fenced", generation, Some(checkpoint("cursor-a"))),
            fence,
        );
        assert_eq!(result, Err(CommitError::FencedOwner));
        assert_eq!(pointer(&store).active_run.unwrap().owner, "new-owner");
    }

    #[test]
    fn a_release_refuses_a_pointer_whose_state_changed() {
        let mut store = committed();
        let (generation, fence) = claim(&mut store, "moved");
        store.replace_view_on_cas = Some((store.cas_calls + 1, "items".into()));
        let result = commit_or_release(
            &mut store,
            empty("moved", generation, Some(checkpoint("cursor-a"))),
            fence,
        );
        assert_eq!(result, Err(CommitError::ConcurrentModification));
    }

    #[test]
    fn a_lost_release_answer_is_recognized_by_its_bytes() {
        let mut store = committed();
        let (generation, fence) = claim(&mut store, "lost");
        store.lose_cas_response_on = Some(store.cas_calls + 1);
        let receipt = commit_or_release(
            &mut store,
            empty("lost", generation, Some(checkpoint("cursor-a"))),
            fence,
        )
        .unwrap();
        assert!(receipt.idle.is_some());
        assert!(pointer(&store).active_run.is_none());
    }

    #[test]
    fn the_plain_commit_still_commits_a_run_with_nothing() {
        let mut store = committed();
        let (generation, fence) = claim(&mut store, "plain");
        let receipt = commit_selected_streams(
            &mut store,
            vec![empty("plain", generation, Some(checkpoint("cursor-a")))],
            "test-owner",
            fence,
            now(),
            T,
        )
        .unwrap();
        assert!(receipt.idle.is_none());
        assert!(
            store
                .objects
                .contains_key("commits/conn/plain/attempt.json")
        );
    }
}

mod incremental_merge {
    use super::*;
    use sha2::{Digest, Sha256};
    use std::time::Duration;

    const T: Duration = Duration::from_secs(1);
    const POINTER: &str = "pipelines/conn/commit-pointer.json";

    fn claim(store: &mut MemoryStore, run: &str) -> (u64, u64) {
        claim_run(
            store,
            "conn",
            run,
            "attempt",
            "test-owner",
            now(),
            lease_policy(),
            T,
        )
        .unwrap()
    }

    fn pointer(store: &MemoryStore) -> CommitPointer {
        serde_json::from_slice(&store.objects[POINTER].bytes).unwrap()
    }

    fn commit_or_release(
        store: &mut MemoryStore,
        stream: PreparedStream,
        fence: u64,
    ) -> Result<CommitReceipt, CommitError> {
        commit_selected_streams_or_release_idle(
            store,
            vec![stream],
            "test-owner",
            fence,
            &now,
            T,
            || false,
            None,
            None,
            BTreeMap::new(),
        )
    }

    fn object_ref(store: &mut MemoryStore, path: &str, bytes: &[u8]) -> ObjectRef {
        let sha256 = hex::encode(Sha256::digest(bytes));
        let generation = store.create_immutable(path, bytes.to_vec(), T).unwrap();
        ObjectRef {
            path: path.to_owned(),
            generation,
            bytes: bytes.len() as u64,
            records: 1,
            sha256,
        }
    }

    fn checkpoint_at(value: &str) -> CursorCheckpoint {
        let mut cp = checkpoint("cursor-a");
        cp.value = serde_json::json!(value);
        cp
    }

    #[test]
    fn kept_objects_plus_staged_commit_view_and_store_only_staged_in_history() {
        let mut store = MemoryStore::default();
        // Initial baseline commit with two objects o1, o2.
        let mut seed = incremental_prepared(
            "seed",
            "staging/conn/seed/attempt/part-0.parquet",
            Some(checkpoint_at("2026-09-27")),
            None,
            10,
        );
        let o1 = object_ref(
            &mut store,
            "staging/conn/seed/attempt/part-0.parquet",
            b"one",
        );
        let o2 = object_ref(
            &mut store,
            "staging/conn/seed/attempt/part-1.parquet",
            b"two",
        );
        seed.objects = vec![o1.clone(), o2.clone()];
        seed.mode = WriteMode::AppendDeduped;
        commit_for_test(&mut store, seed, T).unwrap();

        // Next run keeps o1 by reference (drops o2) and stages o3.
        let (generation, fence) = claim(&mut store, "r2");
        let o3 = object_ref(
            &mut store,
            "staging/conn/r2/attempt/part-0.parquet",
            b"three",
        );
        let mut r2 = incremental_prepared(
            "r2",
            &o3.path,
            Some(checkpoint_at("2026-09-28")),
            Some(generation),
            3,
        );
        r2.mode = WriteMode::AppendDeduped;
        r2.kept_objects = vec![o1.clone()];
        r2.objects = vec![o3.clone()];

        let receipt = commit_or_release(&mut store, r2, fence).unwrap();
        assert!(receipt.idle.is_none());
        let ptr = pointer(&store);
        assert_eq!(ptr.streams["items"].objects, vec![o1, o3.clone()]);
        assert_eq!(ptr.history.len(), 2);
        assert_eq!(
            ptr.history[1].objects,
            vec![o3],
            "history stores only newly staged objects, not kept_objects"
        );
    }

    #[test]
    fn unchanged_incremental_merge_releases_idle_with_all_kept_objects_on_inline_and_segmented_view()
     {
        // Inline view case: kept_objects == full view, 0 staged, unchanged cursor -> idle release.
        let mut store = MemoryStore::default();
        let o1 = object_ref(
            &mut store,
            "staging/conn/seed/attempt/part-0.parquet",
            b"one",
        );
        let o2 = object_ref(
            &mut store,
            "staging/conn/seed/attempt/part-1.parquet",
            b"two",
        );
        let mut seed =
            incremental_prepared("seed", &o1.path, Some(checkpoint_at("2026-09-27")), None, 2);
        seed.mode = WriteMode::AppendDeduped;
        seed.objects = vec![o1.clone(), o2.clone()];
        commit_for_test(&mut store, seed, T).unwrap();

        let before = pointer(&store);
        let (generation, fence) = claim(&mut store, "idle-inline");
        let mut unchanged = incremental_prepared(
            "idle-inline",
            "unused",
            Some(checkpoint_at("2026-09-27")),
            Some(generation),
            0,
        );
        unchanged.mode = WriteMode::AppendDeduped;
        unchanged.kept_objects = vec![o1.clone(), o2.clone()];
        unchanged.objects.clear();
        let receipt = commit_or_release(&mut store, unchanged, fence).unwrap();
        assert!(receipt.idle.is_some());
        let mut after = pointer(&store);
        after.fencing_epoch = before.fencing_epoch;
        assert_eq!(after, before);

        // Segmented view case: move o1 into a view segment, keep o2 inline.
        let seg_bytes = serde_json::to_vec(&ViewSegment {
            schema_version: VIEW_SEGMENT_SCHEMA_VERSION,
            pipeline_id: "conn".into(),
            stream: "items".into(),
            objects: vec![o1.clone()],
        })
        .unwrap();
        let seg_sha = hex::encode(Sha256::digest(&seg_bytes));
        let seg_path = view_segment_path("conn", &seg_sha);
        let seg_gen = store
            .create_immutable(&seg_path, seg_bytes.clone(), T)
            .unwrap();
        let mut seg_ptr = pointer(&store);
        seg_ptr.schema_version = POINTER_SCHEMA_VERSION_VIEW_SEGMENTS;
        let seg_view = seg_ptr.streams.get_mut("items").unwrap();
        seg_view.segments = vec![ViewSegmentRef {
            path: seg_path,
            generation: seg_gen,
            sha256: seg_sha,
            bytes: seg_bytes.len() as u64,
            objects: 1,
        }];
        seg_view.objects = vec![o2.clone()];
        let seg_ptr_gen = store
            .compare_and_swap(
                POINTER,
                Some(store.objects[POINTER].generation),
                serde_json::to_vec(&seg_ptr).unwrap(),
                T,
            )
            .unwrap();
        let _ = match seg_ptr_gen {
            CasResult::Written { generation } => generation,
            other => panic!("unexpected cas: {other:?}"),
        };
        let before_seg = pointer(&store);
        let (seg_claim_gen, fence) = claim(&mut store, "idle-seg");
        let mut unchanged_seg = incremental_prepared(
            "idle-seg",
            "unused",
            Some(checkpoint_at("2026-09-27")),
            Some(seg_claim_gen),
            0,
        );
        unchanged_seg.mode = WriteMode::AppendDeduped;
        unchanged_seg.kept_objects = vec![o1.clone(), o2.clone()];
        unchanged_seg.objects.clear();
        let receipt = commit_or_release(&mut store, unchanged_seg, fence).unwrap();
        assert!(
            receipt.idle.is_some(),
            "segmented full kept_objects releases idle"
        );
        let mut after_seg = pointer(&store);
        after_seg.fencing_epoch = before_seg.fencing_epoch;
        assert_eq!(after_seg, before_seg);

        // Replacing o1 in segmented view (keeping only o2) commits and clears stale segment.
        let (gen2, fence2) = claim(&mut store, "replace-seg");
        let o3 = object_ref(
            &mut store,
            "staging/conn/replace-seg/attempt/part-0.parquet",
            b"three",
        );
        let mut replace_seg = incremental_prepared(
            "replace-seg",
            &o3.path,
            Some(checkpoint_at("2026-09-28")),
            Some(gen2),
            1,
        );
        replace_seg.mode = WriteMode::AppendDeduped;
        replace_seg.kept_objects = vec![o2.clone()];
        replace_seg.objects = vec![o3.clone()];
        let receipt = commit_or_release(&mut store, replace_seg, fence2).unwrap();
        assert!(receipt.idle.is_none());
        let final_ptr = pointer(&store);
        assert!(final_ptr.streams["items"].segments.is_empty());
        assert_eq!(final_ptr.streams["items"].objects, vec![o2, o3]);
    }

    #[test]
    fn stale_or_forged_kept_objects_are_refused_and_commit_nothing() {
        let mut store = MemoryStore::default();
        let o1 = object_ref(
            &mut store,
            "staging/conn/seed/attempt/part-0.parquet",
            b"one",
        );
        let o2 = object_ref(
            &mut store,
            "staging/conn/seed/attempt/part-1.parquet",
            b"two",
        );
        let mut seed =
            incremental_prepared("seed", &o1.path, Some(checkpoint_at("2026-09-27")), None, 2);
        seed.mode = WriteMode::AppendDeduped;
        seed.objects = vec![o1.clone(), o2.clone()];
        commit_for_test(&mut store, seed, T).unwrap();

        // Another writer replaces the view under our feet (view now holds o3 instead of o1, o2).
        let o3 = object_ref(
            &mut store,
            "staging/conn/other/attempt/part-0.parquet",
            b"other",
        );
        let mut moved = incremental_prepared(
            "other",
            &o3.path,
            Some(checkpoint_at("2026-09-28")),
            Some(store.objects[POINTER].generation),
            1,
        );
        moved.mode = WriteMode::AppendDeduped;
        moved.objects = vec![o3.clone()];
        commit_for_test(&mut store, moved, T).unwrap();

        // Stale kept ref (o1 is no longer in the current view): refused, commits nothing.
        let before = pointer(&store);
        let (gen_stale, fence) = claim(&mut store, "stale-run");
        let o4 = object_ref(
            &mut store,
            "staging/conn/stale-run/attempt/part-0.parquet",
            b"four",
        );
        let mut stale = incremental_prepared(
            "stale-run",
            &o4.path,
            Some(checkpoint_at("2026-09-29")),
            Some(gen_stale),
            1,
        );
        stale.mode = WriteMode::AppendDeduped;
        stale.kept_objects = vec![o1.clone()];
        stale.objects = vec![o4.clone()];
        let err = commit_or_release(&mut store, stale, fence).unwrap_err();
        assert_eq!(err, CommitError::InvalidPreparedOutput);
        assert_eq!(pointer(&store).streams, before.streams);
        assert!(
            !store
                .objects
                .contains_key("commits/conn/stale-run/attempt.json")
        );

        // Tampered sha256 on an otherwise current view object is refused.
        let mut tampered_ref = o3.clone();
        tampered_ref.sha256 = "f".repeat(64);
        let mut tampered = incremental_prepared(
            "tampered-run",
            &o4.path,
            Some(checkpoint_at("2026-09-29")),
            Some(store.objects[POINTER].generation),
            1,
        );
        tampered.mode = WriteMode::AppendDeduped;
        tampered.kept_objects = vec![tampered_ref];
        tampered.objects = vec![o4];
        assert_eq!(
            pointer(&store).prepare_incremental(tampered),
            Err(CommitError::InvalidPreparedOutput)
        );

        // Non-AppendDeduped or dedup_delta with kept_objects is refused.
        let mut wrong_mode = prepared(
            "wrong-mode",
            "items",
            WriteMode::Append,
            "staging/conn/w/a/p.avro",
        );
        wrong_mode.kept_objects = vec![o3.clone()];
        assert_eq!(
            pointer(&store).prepare_incremental(wrong_mode),
            Err(CommitError::InvalidPreparedOutput)
        );
        let mut delta = incremental_prepared("delta", "staging/conn/d/a/p.avro", None, None, 1);
        delta.mode = WriteMode::AppendDeduped;
        delta.dedup_delta = true;
        delta.kept_objects = vec![o3];
        assert_eq!(
            pointer(&store).prepare_incremental(delta),
            Err(CommitError::InvalidPreparedOutput)
        );
    }
}

#[cfg(feature = "otel")]
#[test]
fn a_publication_that_rebases_counts_a_publish_rebase_conflict() {
    use crate::commit::tests::conflict_metrics::{attached, conflicts};
    let (exporter, provider, _guard) = attached();
    let mut store = MemoryStore::default();
    let first = prepared(
        "r1",
        "items",
        WriteMode::Append,
        "staging/conn/r1/attempt/part.avro",
    );
    commit_for_test(&mut store, first, std::time::Duration::from_secs(1)).unwrap();
    store.conflict_on_cas_twice = Some(store.cas_calls + 2);
    let second = prepared(
        "r2",
        "items",
        WriteMode::Append,
        "staging/conn/r2/attempt/part.avro",
    );
    commit_for_test(&mut store, second, std::time::Duration::from_secs(1)).unwrap();
    let points = conflicts(&exporter, &provider);
    assert!(!points.is_empty(), "the rebase was counted");
    for (pipeline, stage, value) in points {
        assert_eq!(
            (pipeline.as_str(), stage.as_str()),
            ("conn", "publish_rebase")
        );
        assert!(value >= 1);
    }
}
