use super::*;
use crate::commit::tests::*;

fn cursor_identity() -> CursorIdentity {
    CursorIdentity {
        manifest_version: "0.1.0".into(),
        manifest_sha256: "b".repeat(64),
        cursor_definition_sha256: "c".repeat(64),
    }
}

fn imported_values(value: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([(r#"[null,"items"]"#.into(), Value::String(value.into()))])
}

#[test]
fn real_loader_identity_controls_import_and_incremental_preflight() {
    let root = std::env::temp_dir().join(format!(
        "runnel-bound-import-{}-{}",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let source = root.join("source.json");
    let manifest = serde_json::json!({
        "api_version": "runnel/v1", "kind": "manifest", "id": "bound-import", "version": "0.1.0",
        "base_url": "https://example.invalid/", "check": {"stream_names": ["items"]},
        "streams": [{
            "name": "items", "path": "items", "records_path": ["items"],
            "incremental": {"cursor_field": "date", "format": "%Y-%m-%d", "start": "2020-01-01"},
            "schema": {"type": "object"}
        }]
    });
    std::fs::write(&source, serde_json::to_vec(&manifest).unwrap()).unwrap();
    let mut connection =
        serde_json::json!({"id":"conn","streams":[{"name":"items","sync_mode":"incremental"}]});
    let old = crate::load_source_execution(&source, connection.clone())
        .unwrap()
        .plan
        .cursor_identity()
        .unwrap()
        .clone();
    connection["source_identity"] = "tenant-a/usw2".into();
    let bound = crate::load_source_execution(&source, connection.clone())
        .unwrap()
        .plan
        .cursor_identity()
        .unwrap()
        .clone();
    connection["source_identity"] = "tenant-b/usw2".into();
    let changed = crate::load_source_execution(&source, connection)
        .unwrap()
        .plan
        .cursor_identity()
        .unwrap()
        .clone();
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    let values = imported_values("2026-09-27");
    import_stream_cursor_states(
        &mut store,
        "conn",
        "old-import",
        now(),
        &old,
        &values,
        false,
        timeout,
    )
    .unwrap();
    let check = |store: &mut MemoryStore, identity: &CursorIdentity| {
        crate::commit::preflight_incremental(
            store,
            "conn",
            r#"[null,"items"]"#,
            &crate::commit::tests::identity("schema", "avro"),
            identity,
            timeout,
        )
    };
    assert_eq!(
        check(&mut store, &bound),
        Err(CommitError::CursorIdentityMismatch)
    );
    assert_eq!(
        import_stream_cursor_states(
            &mut store,
            "conn",
            "without-replace",
            now(),
            &bound,
            &values,
            false,
            timeout
        ),
        Err(CommitError::CursorStateAlreadyExists)
    );
    import_stream_cursor_states(
        &mut store,
        "conn",
        "explicit-replace",
        now(),
        &bound,
        &values,
        true,
        timeout,
    )
    .unwrap();
    assert_eq!(
        check(&mut store, &bound).unwrap().checkpoint.unwrap().value,
        values[r#"[null,"items"]"#]
    );
    assert_eq!(
        check(&mut store, &old),
        Err(CommitError::CursorIdentityMismatch)
    );
    assert_eq!(
        check(&mut store, &changed),
        Err(CommitError::CursorIdentityMismatch)
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn import_publishes_all_cursors_and_references_a_redacted_immutable_event() {
    let mut store = MemoryStore::default();
    let values = imported_values("2026-09-27T12:30:00Z");
    let receipt = import_stream_cursor_states(
        &mut store,
        "conn",
        "import-1",
        now(),
        &cursor_identity(),
        &values,
        false,
        std::time::Duration::from_secs(1),
    )
    .unwrap();

    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["connections/conn/commit-pointer.json"].bytes)
            .unwrap();
    let checkpoint = &pointer.cursor_states[r#"[null,"items"]"#];
    assert_eq!(&checkpoint.value, values.get(r#"[null,"items"]"#).unwrap());
    assert_eq!(checkpoint.sync_mode, SourceSyncMode::Incremental);
    assert_eq!(checkpoint.kind, CursorStateKind::Datetime);
    assert_eq!(pointer.state_import_audits, vec![receipt.audit.clone()]);

    let event = &store.objects[&receipt.audit.event.path].bytes;
    assert_eq!(
        receipt.audit.event.sha256,
        hex::encode(sha2::Sha256::digest(event))
    );
    let event: Value = serde_json::from_slice(event).unwrap();
    assert!(!event.to_string().contains("2026-09-27T12:30:00Z"));
    let value_bytes = serde_json::to_vec(values.get(r#"[null,"items"]"#).unwrap()).unwrap();
    assert_eq!(
        event["streams"][0]["cursor_value_sha256"],
        hex::encode(sha2::Sha256::digest(value_bytes))
    );
}

#[test]
fn partitioned_import_uses_versioned_checkpoint_and_one_fenced_pointer_cas() {
    let mut store = MemoryStore::default();
    let partition_key = "a".repeat(64);
    let partition_state = Value::Object(serde_json::Map::from_iter([(
        partition_key,
        serde_json::json!("2026-09-27"),
    )]));
    let values = BTreeMap::from([
        (r#"[null,"items"]"#.into(), partition_state.clone()),
        (
            r#"[null,"users"]"#.into(),
            Value::String("2026-09-26".into()),
        ),
    ]);

    import_stream_cursor_states(
        &mut store,
        "conn",
        "import-partitioned",
        now(),
        &cursor_identity(),
        &values,
        false,
        std::time::Duration::from_secs(1),
    )
    .unwrap();

    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["connections/conn/commit-pointer.json"].bytes)
            .unwrap();
    assert_eq!(store.cas_calls, 1);
    let partitioned = &pointer.cursor_states[r#"[null,"items"]"#];
    assert_eq!(
        partitioned.schema_version,
        crate::commit::PARTITIONED_CURSOR_STATE_SCHEMA_VERSION
    );
    assert_eq!(partitioned.value, partition_state);
    assert_eq!(
        pointer.cursor_states[r#"[null,"users"]"#].schema_version,
        crate::commit::CURSOR_STATE_SCHEMA_VERSION
    );
}

#[test]
fn existing_state_requires_replace_and_replacement_changes_only_imported_cursors() {
    let mut store = MemoryStore::default();
    import_stream_cursor_states(
        &mut store,
        "conn",
        "import-1",
        now(),
        &cursor_identity(),
        &imported_values("2026-09-27"),
        false,
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let objects_before = store.objects.len();
    assert_eq!(
        import_stream_cursor_states(
            &mut store,
            "conn",
            "import-2",
            now(),
            &cursor_identity(),
            &imported_values("2026-09-28"),
            false,
            std::time::Duration::from_secs(1),
        ),
        Err(CommitError::CursorStateAlreadyExists)
    );
    assert_eq!(store.objects.len(), objects_before);

    import_stream_cursor_states(
        &mut store,
        "conn",
        "import-3",
        now(),
        &cursor_identity(),
        &imported_values("2026-09-28"),
        true,
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["connections/conn/commit-pointer.json"].bytes)
            .unwrap();
    let checkpoint: &CursorCheckpoint = pointer.cursor_states.get(r#"[null,"items"]"#).unwrap();
    let expected = Value::String("2026-09-28".into());
    assert_eq!(checkpoint.value, expected);
}

#[test]
fn active_run_is_rejected_before_creating_an_import_event() {
    let mut store = MemoryStore::default();
    claim_run(
        &mut store,
        "conn",
        "run-1",
        "attempt-1",
        "owner-1",
        now(),
        lease_policy(),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let objects_before = store.objects.len();
    let creates_before = store.create_calls;
    assert_eq!(
        import_stream_cursor_states(
            &mut store,
            "conn",
            "import-1",
            now(),
            &cursor_identity(),
            &imported_values("2026-09-27"),
            false,
            std::time::Duration::from_secs(1),
        ),
        Err(CommitError::LeaseAlreadyHeld)
    );
    assert_eq!(store.objects.len(), objects_before);
    assert_eq!(store.create_calls, creates_before);
}

#[test]
fn an_import_keeps_the_repairs_of_the_pointer_it_writes() {
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    let path = "connections/conn/commit-pointer.json";
    let entry = crate::commit::RepairEntry {
        schema_version: crate::commit::REPAIR_ENTRY_SCHEMA_VERSION,
        id: "r1".into(),
        key: "a".repeat(64),
        stream: r#"[null,"items"]"#.into(),
        from: now(),
        to: now() + chrono::Duration::days(1),
        dedup: crate::commit::RepairDedup::None,
        cursor_identity: cursor_identity(),
        output_identity: crate::commit::tests::identity("schema", "avro"),
        live_cursor_at_creation: "2026-09-27".into(),
        status: crate::commit::RepairStatus::Open,
        done_through: now(),
        windows_committed: 0,
        last_step: "P1D".into(),
        counts: crate::commit::RepairCounts::default(),
        runs: 1,
        created_at: now(),
        updated_at: now(),
        completed_at: None,
    };
    let repairs = crate::commit::Repairs {
        next_sequence: 2,
        entries: BTreeMap::from([("r1".into(), entry)]),
    };
    let pointer = CommitPointer {
        schema_version: crate::commit::POINTER_SCHEMA_VERSION_REPAIRS,
        repairs: Some(repairs.clone()),
        ..CommitPointer::default()
    };
    store.objects.insert(
        path.into(),
        crate::commit::VersionedObject {
            bytes: serde_json::to_vec(&pointer).unwrap(),
            generation: 1,
        },
    );
    store.next_generation = 1;
    import_stream_cursor_states(
        &mut store,
        "conn",
        "import-1",
        now(),
        &cursor_identity(),
        &imported_values("2026-09-27"),
        false,
        timeout,
    )
    .unwrap();
    let after: CommitPointer = serde_json::from_slice(&store.objects[path].bytes).unwrap();
    assert_eq!(after.repairs, Some(repairs));
    assert_eq!(
        after.schema_version,
        crate::commit::POINTER_SCHEMA_VERSION_REPAIRS
    );
    // The import wrote the live cursor and nothing of the repair.
    assert!(after.cursor_states.contains_key(r#"[null,"items"]"#));
}
