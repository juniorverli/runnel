use super::*;
use crate::commit::tests::*;
use crate::commit::*;
use crate::mapping::OutputIdentity;
use chrono::Duration as ChronoDuration;
use std::collections::BTreeMap;

#[test]
fn reset_stream_state_clears_only_selected_cursor_and_references_audit() {
    let mut store = MemoryStore::default();
    let mut pointer = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION,
        cursor_states: BTreeMap::from([
            (r#"[null,"items"]"#.into(), checkpoint(&"1".repeat(64))),
            (r#"[null,"other"]"#.into(), checkpoint(&"2".repeat(64))),
        ]),
        ..CommitPointer::default()
    };
    pointer.history.push(CommittedRun {
        repair_id: None,
        source_schema_observation: None,
        run_id: "run-1".into(),
        attempt_id: "attempt-1".into(),
        stream: "items".into(),
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::Incremental,
        objects: vec![ObjectRef {
            path: "outputs/conn/items/data.avro".into(),
            generation: 9,
            sha256: "a".repeat(64),
            bytes: 12,
            records: 1,
        }],
        prepared_record: None,
    });
    let pointer_path = "connections/conn/commit-pointer.json";
    store.objects.insert(
        pointer_path.into(),
        VersionedObject {
            bytes: serde_json::to_vec(&pointer).unwrap(),
            generation: 1,
        },
    );
    store.next_generation = 1;
    pointer.external_streams.insert(
        r#"[null,"items"]"#.into(),
        ExternalStreamView {
            identity: OutputIdentity {
                schema: "a".repeat(64),
                format: "b".repeat(64),
            },
            target: ExternalTableRef {
                project: "project".into(),
                dataset: "dataset".into(),
                table: "runnel_legacy".into(),
            },
        },
    );
    store.objects.get_mut(pointer_path).unwrap().bytes = serde_json::to_vec(&pointer).unwrap();
    let history_before = pointer.history.clone();
    let stream_views_before = pointer.streams.clone();

    let receipt = reset_stream_state(
        &mut store,
        "conn",
        r#"[null,"items"]"#,
        "reset-1",
        now(),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    assert_eq!(
        receipt.cleared,
        Some(StateResetCleared {
            cursor: true,
            external_table: true,
            identity: None,
        })
    );
    let after: CommitPointer = serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
    assert!(!after.cursor_states.contains_key(r#"[null,"items"]"#));
    assert!(!after.external_streams.contains_key(r#"[null,"items"]"#));

    // A later full-refresh run re-commits the external view; replaying
    // the same reset is idempotent and leaves that newer view in place.
    let mut recommitted = after.clone();
    recommitted.external_streams.insert(
        r#"[null,"items"]"#.into(),
        ExternalStreamView {
            identity: OutputIdentity {
                schema: "c".repeat(64),
                format: "d".repeat(64),
            },
            target: ExternalTableRef {
                project: "project".into(),
                dataset: "dataset".into(),
                table: "runnel_scoped".into(),
            },
        },
    );
    store.objects.get_mut(pointer_path).unwrap().bytes = serde_json::to_vec(&recommitted).unwrap();
    let replay = reset_stream_state(
        &mut store,
        "conn",
        r#"[null,"items"]"#,
        "reset-1",
        now(),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    assert_eq!(replay.audit, receipt.audit);
    // The replay finds the audit already written, so it cannot report what that attempt cleared.
    assert_eq!(replay.cleared, None);
    let replayed: CommitPointer =
        serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
    assert_eq!(replayed, recommitted);
    assert_eq!(
        after.cursor_states[r#"[null,"other"]"#],
        checkpoint(&"2".repeat(64))
    );
    assert_eq!(after.history, history_before);
    assert_eq!(after.streams, stream_views_before);
    assert_eq!(after.state_reset_audits, vec![receipt.audit.clone()]);
    assert_eq!(receipt.audit.stream_key, r#"[null,"items"]"#);
    let audit_json = serde_json::to_value(&receipt.audit).unwrap();
    assert!(audit_json.get("cursor_state_was_present").is_none());
    assert!(audit_json.get("value").is_none());
}

#[test]
fn reset_refuses_active_and_expired_run_without_writing_audit_or_pointer() {
    let mut store = MemoryStore::default();
    claim_run(
        &mut store,
        "conn",
        "r1",
        "attempt-1",
        "worker-1",
        now(),
        lease_policy(),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let pointer_path = "connections/conn/commit-pointer.json";
    let mut pointer: CommitPointer =
        serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
    let active = pointer.active_run.as_mut().unwrap();
    active.lease_deadline = now() - ChronoDuration::seconds(1);
    active.created_at = Some(active.lease_deadline - ChronoDuration::seconds(1));
    store.objects.get_mut(pointer_path).unwrap().bytes = serde_json::to_vec(&pointer).unwrap();
    let before = store.objects[pointer_path].clone();
    let create_calls_before = store.create_calls;
    assert_eq!(
        reset_stream_state(
            &mut store,
            "conn",
            "items",
            "reset-1",
            now(),
            std::time::Duration::from_secs(1),
        ),
        Err(CommitError::LeaseAlreadyHeld)
    );
    assert_eq!(store.objects[pointer_path], before);
    assert_eq!(store.create_calls, create_calls_before);
}

#[test]
fn reset_cannot_clear_state_when_a_run_claim_wins_the_pointer_race() {
    let mut store = MemoryStore::default();
    let mut pointer = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION,
        cursor_states: BTreeMap::from([(r#"[null,"items"]"#.into(), checkpoint(&"1".repeat(64)))]),
        ..CommitPointer::default()
    };
    let pointer_path = "connections/conn/commit-pointer.json";
    store.objects.insert(
        pointer_path.into(),
        VersionedObject {
            bytes: serde_json::to_vec(&pointer).unwrap(),
            generation: 1,
        },
    );
    store.next_generation = 1;
    store.activate_on_conflict_call = Some(1);
    assert_eq!(
        reset_stream_state(
            &mut store,
            "conn",
            r#"[null,"items"]"#,
            "reset-1",
            now(),
            std::time::Duration::from_secs(1),
        ),
        Err(CommitError::LeaseAlreadyHeld)
    );
    pointer = serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
    assert!(pointer.active_run.is_some());
    assert!(pointer.cursor_states.contains_key(r#"[null,"items"]"#));
    assert!(pointer.state_reset_audits.is_empty());
}

#[test]
fn reset_retries_pointer_conflict_and_audits_repeated_resets() {
    let mut store = MemoryStore::default();
    claim_run(
        &mut store,
        "conn",
        "seed",
        "attempt-1",
        "worker-1",
        now(),
        lease_policy(),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    finish_failed_run(
        &mut store,
        "conn",
        "seed",
        "attempt-1",
        "worker-1",
        1,
        now(),
        TerminalStatus::Failed,
        Some("execution_failed"),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let before: CommitPointer =
        serde_json::from_slice(&store.objects["connections/conn/commit-pointer.json"].bytes)
            .unwrap();
    store.conflict_on_cas = Some(store.cas_calls + 1);
    reset_stream_state(
        &mut store,
        "conn",
        r#"[null,"items"]"#,
        "reset-1",
        now(),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    reset_stream_state(
        &mut store,
        "conn",
        r#"[null,"items"]"#,
        "reset-2",
        now(),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let after: CommitPointer =
        serde_json::from_slice(&store.objects["connections/conn/commit-pointer.json"].bytes)
            .unwrap();
    assert_eq!(after.history, before.history);
    assert_eq!(after.terminal_outcomes, before.terminal_outcomes);
    assert_eq!(after.state_reset_audits.len(), 2);
    assert!(!after.cursor_states.contains_key(r#"[null,"items"]"#));
}

#[test]
fn reset_reconciles_a_lost_cas_response_without_duplicating_audit() {
    let mut store = MemoryStore {
        lose_cas_response_on: Some(1),
        ..MemoryStore::default()
    };
    let receipt = reset_stream_state(
        &mut store,
        "conn",
        r#"[null,"items"]"#,
        "reset-1",
        now(),
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["connections/conn/commit-pointer.json"].bytes)
            .unwrap();
    assert_eq!(pointer.state_reset_audits, vec![receipt.audit]);
    assert_eq!(store.cas_calls, 1);
}

const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);
const ITEMS: &str = "items";
const POINTER: &str = "connections/conn/commit-pointer.json";

/// A partition-composed output identity: the columns and their policy (`base_output`), and the
/// scope the stream reads (`composition`). A window backfill and its live continuation differ in
/// the composition only.
fn composed_identity(columns: &str, scope: &str) -> (OutputIdentity, serde_json::Value) {
    let document = serde_json::json!({
        "mapping_policy": "policy-v1",
        "base_output": {"mapping_policy": "policy-v1", "columns": columns},
        "composition": {"scope": scope},
    });
    let schema = crate::mapping::schema_document_identity(&document).unwrap();
    let format = identity("schema", "avro").format;
    (OutputIdentity { schema, format }, document)
}

/// An incremental append for `stream` under `output`, one record in one object.
fn append(stream: &str, output: &OutputIdentity, run: &str) -> PreparedStream {
    let path = format!("staging/conn/{run}/attempt/part.avro");
    let mut prepared = incremental_prepared(run, &path, Some(checkpoint(&"1".repeat(64))), None, 1);
    prepared.stream = stream.into();
    prepared.identity = output.clone();
    prepared
}

fn pointer_of(store: &MemoryStore) -> CommitPointer {
    serde_json::from_slice(&store.objects[POINTER].bytes).unwrap()
}

/// Every control object except the pointer, with its generation: the schema documents and raw
/// owner markers a reset must leave alone.
fn control_objects(store: &MemoryStore) -> BTreeMap<String, u64> {
    store
        .objects
        .iter()
        .filter(|(path, _)| path.as_str() != POINTER)
        .map(|(path, object)| (path.clone(), object.generation))
        .collect()
}

/// A store holding one stream committed under `backfill`, with both schema documents recorded.
fn backfilled_store(
    backfill: &(OutputIdentity, serde_json::Value),
    live: &(OutputIdentity, serde_json::Value),
) -> MemoryStore {
    let mut store = MemoryStore::default();
    record_output_schema(&mut store, "conn", &backfill.0, &backfill.1, TIMEOUT).unwrap();
    record_output_schema(&mut store, "conn", &live.0, &live.1, TIMEOUT).unwrap();
    commit_for_test(&mut store, append(ITEMS, &backfill.0, "r1"), TIMEOUT).unwrap();
    store
}

#[test]
fn reset_releases_identity_and_the_next_append_continues_the_same_view() {
    let backfill = composed_identity("columns-v1", "end-date-set");
    let live = composed_identity("columns-v1", "end-date-unset");
    let mut store = backfilled_store(&backfill, &live);
    let raw_owner = BTreeMap::from([(ITEMS.to_owned(), ITEMS.to_owned())]);
    crate::raw_names::claim_raw_folders(&mut store, "conn", "conn", &raw_owner, TIMEOUT).unwrap();
    let before = pointer_of(&store);
    let before_controls = control_objects(&store);
    let committed_before = before.streams[ITEMS].objects.clone();

    // Without a reset, the live identity is refused before and during the commit.
    let cursor = checkpoint(&"1".repeat(64)).identity;
    assert_eq!(
        preflight_incremental(&mut store, "conn", ITEMS, &live.0, &cursor, TIMEOUT),
        Err(CommitError::AppendIdentityMismatch)
    );
    assert_eq!(
        commit_for_test(&mut store, append(ITEMS, &live.0, "r2"), TIMEOUT),
        Err(CommitError::AppendIdentityMismatch)
    );

    let receipt = reset_stream_state(&mut store, "conn", ITEMS, "reset-1", now(), TIMEOUT).unwrap();
    assert_eq!(
        receipt.cleared,
        Some(StateResetCleared {
            cursor: true,
            external_table: false,
            identity: Some(backfill.0.clone()),
        })
    );
    // The reset itself changes no object: the view still reads under the backfill identity.
    let released = pointer_of(&store);
    assert_eq!(released.streams[ITEMS].objects, committed_before);
    assert_eq!(released.streams[ITEMS].identity, backfill.0);
    assert!(released.streams[ITEMS].identity_reset);
    assert!(
        preflight_incremental(&mut store, "conn", ITEMS, &live.0, &cursor, TIMEOUT)
            .unwrap()
            .checkpoint
            .is_none()
    );

    // The refused attempt terminalized run r2, so the adopting commit is a new run.
    commit_for_test(&mut store, append(ITEMS, &live.0, "r3"), TIMEOUT).unwrap();
    let after = pointer_of(&store);
    let view = &after.streams[ITEMS];
    assert_eq!(view.identity, live.0);
    assert!(!view.identity_reset);
    assert_eq!(view.previous_identities, vec![backfill.0.clone()]);
    // Every part committed before the reset is still in the view, in order, then the new part.
    assert_eq!(view.objects[..committed_before.len()], committed_before[..]);
    assert_eq!(view.objects.len(), committed_before.len() + 1);
    assert!(
        view.objects
            .last()
            .unwrap()
            .path
            .starts_with("staging/conn/r3/")
    );
    assert_eq!(after.history[..before.history.len()], before.history[..]);
    // No object was removed, and the raw owner marker still names this stream.
    let after_controls = control_objects(&store);
    for (path, generation) in &before_controls {
        assert_eq!(after_controls.get(path), Some(generation), "{path}");
    }
    crate::raw_names::claim_raw_folders(&mut store, "conn", "conn", &raw_owner, TIMEOUT).unwrap();
}

#[test]
fn reset_refuses_an_identity_whose_columns_changed() {
    let backfill = composed_identity("columns-v1", "end-date-set");
    let changed = composed_identity("columns-v2", "end-date-unset");
    let mut store = backfilled_store(&backfill, &changed);
    reset_stream_state(&mut store, "conn", ITEMS, "reset-1", now(), TIMEOUT).unwrap();
    let released = pointer_of(&store);

    assert_eq!(
        commit_for_test(&mut store, append(ITEMS, &changed.0, "r2"), TIMEOUT),
        Err(CommitError::AppendIdentityMismatch)
    );
    assert_eq!(pointer_of(&store).streams, released.streams);
    assert_eq!(pointer_of(&store).history, released.history);
}

#[test]
fn reset_refuses_an_identity_whose_schema_document_is_not_recorded() {
    let backfill = composed_identity("columns-v1", "end-date-set");
    let live = composed_identity("columns-v1", "end-date-unset");
    let mut store = MemoryStore::default();
    record_output_schema(&mut store, "conn", &backfill.0, &backfill.1, TIMEOUT).unwrap();
    commit_for_test(&mut store, append(ITEMS, &backfill.0, "r1"), TIMEOUT).unwrap();
    reset_stream_state(&mut store, "conn", ITEMS, "reset-1", now(), TIMEOUT).unwrap();

    assert_eq!(
        commit_for_test(&mut store, append(ITEMS, &live.0, "r2"), TIMEOUT),
        Err(CommitError::AppendIdentityMismatch)
    );
}

#[test]
fn reset_refuses_an_identity_with_another_output_format() {
    let backfill = composed_identity("columns-v1", "end-date-set");
    let (mut live, document) = composed_identity("columns-v1", "end-date-unset");
    live.format = identity("schema", "parquet").format;
    let mut store = backfilled_store(&backfill, &(live.clone(), document));
    reset_stream_state(&mut store, "conn", ITEMS, "reset-1", now(), TIMEOUT).unwrap();

    assert_eq!(
        commit_for_test(&mut store, append(ITEMS, &live, "r2"), TIMEOUT),
        Err(CommitError::AppendIdentityMismatch)
    );
}

#[test]
fn reset_of_one_stream_does_not_release_another_streams_identity() {
    let backfill = composed_identity("columns-v1", "end-date-set");
    let live = composed_identity("columns-v1", "end-date-unset");
    let mut store = backfilled_store(&backfill, &live);
    commit_for_test(&mut store, append("other", &backfill.0, "r3"), TIMEOUT).unwrap();
    let before = pointer_of(&store);

    let receipt = reset_stream_state(&mut store, "conn", ITEMS, "reset-1", now(), TIMEOUT).unwrap();
    let after = pointer_of(&store);
    assert_eq!(after.streams["other"], before.streams["other"]);
    assert!(!after.streams["other"].identity_reset);
    assert_eq!(receipt.cleared.unwrap().identity, Some(backfill.0.clone()));
    assert_eq!(
        commit_for_test(&mut store, append("other", &live.0, "r4"), TIMEOUT),
        Err(CommitError::AppendIdentityMismatch)
    );
}

#[test]
fn reset_reports_nothing_released_for_a_stream_without_a_view() {
    let mut store = MemoryStore::default();
    let receipt = reset_stream_state(&mut store, "conn", ITEMS, "reset-1", now(), TIMEOUT).unwrap();
    assert_eq!(
        receipt.cleared,
        Some(StateResetCleared {
            cursor: false,
            external_table: false,
            identity: None,
        })
    );
    assert!(pointer_of(&store).streams.is_empty());
}

#[test]
fn overwrite_after_reset_replaces_the_view_and_drops_released_history() {
    let backfill = composed_identity("columns-v1", "end-date-set");
    let live = composed_identity("columns-v1", "end-date-unset");
    let mut store = backfilled_store(&backfill, &live);
    reset_stream_state(&mut store, "conn", ITEMS, "reset-1", now(), TIMEOUT).unwrap();
    commit_for_test(&mut store, append(ITEMS, &live.0, "r2"), TIMEOUT).unwrap();
    assert_eq!(
        pointer_of(&store).streams[ITEMS].previous_identities.len(),
        1
    );

    let mut overwrite = prepared(
        "r3",
        ITEMS,
        WriteMode::Overwrite,
        "staging/conn/r3/attempt/part.avro",
    );
    overwrite.identity = live.0.clone();
    commit_for_test(&mut store, overwrite, TIMEOUT).unwrap();
    let view = &pointer_of(&store).streams[ITEMS];
    assert_eq!(view.identity, live.0);
    assert!(view.previous_identities.is_empty());
    assert!(!view.identity_reset);
    assert_eq!(view.objects.len(), 1);
}

#[test]
fn view_continuation_under_a_new_identity_needs_the_release_and_the_same_columns() {
    let backfill = composed_identity("columns-v1", "end-date-set");
    let live = composed_identity("columns-v1", "end-date-unset");
    let changed = composed_identity("columns-v2", "end-date-unset");
    let mut store = MemoryStore::default();
    for (identity, document) in [&backfill, &live, &changed] {
        record_output_schema(&mut store, "conn", identity, document, TIMEOUT).unwrap();
    }
    let view = &backfill.0;
    assert!(
        view_continues_under(&mut store, "conn", view, false, view, TIMEOUT).unwrap(),
        "the same identity always continues"
    );
    assert!(
        !view_continues_under(&mut store, "conn", view, false, &live.0, TIMEOUT).unwrap(),
        "a stream that was never reset keeps refusing a mismatching identity"
    );
    assert!(
        view_continues_under(&mut store, "conn", view, true, &live.0, TIMEOUT).unwrap(),
        "a released view continues under the same columns"
    );
    assert!(
        !view_continues_under(&mut store, "conn", view, true, &changed.0, TIMEOUT).unwrap(),
        "a released view refuses changed columns"
    );
}
