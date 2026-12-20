use super::*;
use crate::commit::tests::*;
use crate::commit::*;
use crate::mapping::OutputIdentity;
use std::collections::BTreeMap;

const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);

fn context() -> HistoryReadContext<'static> {
    HistoryReadContext::new(std::time::Duration::from_secs(5), None)
}

/// Claim and finish one run of `conn` that did not succeed.
fn finished_run(store: &mut MemoryStore, run_id: &str, status: TerminalStatus, code: &str) {
    let (_, fence) = claim_run(
        store,
        "conn",
        run_id,
        "attempt-1",
        "worker-1",
        now(),
        lease_policy(),
        TIMEOUT,
    )
    .unwrap();
    finish_failed_run(
        store,
        "conn",
        run_id,
        "attempt-1",
        "worker-1",
        fence,
        now(),
        status,
        Some(code),
        TIMEOUT,
    )
    .unwrap();
}

fn committed_run(run_id: &str, stream: &str) -> CommittedRun {
    CommittedRun {
        repair_id: None,
        source_schema_observation: None,
        run_id: run_id.into(),
        attempt_id: "attempt-1".into(),
        stream: stream.into(),
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::Incremental,
        objects: Vec::new(),
        prepared_record: None,
    }
}

#[test]
fn a_pipeline_without_a_pointer_has_neither_state_nor_runs() {
    let mut store = MemoryStore::default();
    assert_eq!(
        inspect_pipeline_state(&mut store, "conn", TIMEOUT, &mut context()).unwrap(),
        None
    );
    assert_eq!(
        list_recent_runs(&mut store, "conn", 10, TIMEOUT, &mut context()).unwrap(),
        None
    );
}

#[test]
fn state_names_the_cursor_identity_and_newest_run_of_each_stream() {
    let mut store = MemoryStore::default();
    let items = r#"[null,"items"]"#;
    let other = r#"["ns","other"]"#;
    let mut pointer = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION,
        cursor_states: BTreeMap::from([
            (items.to_owned(), checkpoint(&"1".repeat(64))),
            (other.to_owned(), checkpoint(&"2".repeat(64))),
        ]),
        ..CommitPointer::default()
    };
    pointer.streams.insert(
        items.to_owned(),
        StreamView {
            identity: identity("schema", "format"),
            objects: Vec::new(),
            segments: Vec::new(),
            identity_reset: false,
            previous_identities: Vec::new(),
        },
    );
    pointer.external_streams.insert(
        other.to_owned(),
        ExternalStreamView {
            identity: OutputIdentity {
                schema: "a".repeat(64),
                format: "b".repeat(64),
            },
            target: ExternalTableRef {
                project: "p".into(),
                dataset: "d".into(),
                table: "t".into(),
            },
        },
    );
    pointer.history.push(committed_run("run-1", items));
    pointer.history.push(committed_run("run-2", items));
    pointer.history.push(committed_run("run-3", other));
    store.objects.insert(
        "pipelines/conn/commit-pointer.json".into(),
        VersionedObject {
            bytes: serde_json::to_vec(&pointer).unwrap(),
            generation: 4,
        },
    );
    store.next_generation = 4;

    let mut view = inspect_pipeline_state(&mut store, "conn", TIMEOUT, &mut context())
        .unwrap()
        .unwrap();
    assert_eq!(view.pipeline_id, "conn");
    assert_eq!(view.pointer_generation, 4);
    assert_eq!(view.pointer_schema_version, POINTER_SCHEMA_VERSION);
    assert!(view.active_run.is_none());
    assert_eq!(view.streams.len(), 2);

    // Streams come back in key order, and `["ns",...]` sorts before `[null,...]`.
    let first = &view.streams[1];
    assert_eq!(first.stream_key, items);
    assert_eq!(first.stream, "items");
    assert_eq!(first.last_commit.as_ref().unwrap().run_id, "run-2");
    assert_eq!(first.last_commit.as_ref().unwrap().write_mode, "append");
    assert_eq!(
        first.last_commit.as_ref().unwrap().source_mode,
        "incremental"
    );
    let output = first.output.as_ref().unwrap();
    assert_eq!(output.schema, identity("schema", "format").schema);
    assert_eq!(output.table, None);
    let cursor = first.cursor.as_ref().unwrap();
    assert_eq!(cursor.kind, "datetime");
    assert_eq!(cursor.sync_mode, "incremental");
    assert_eq!(cursor.manifest_version, "v1");
    assert_eq!(cursor.value, Some(serde_json::json!("2026-09-27")));
    assert!(!cursor.redacted);

    let second = &view.streams[0];
    assert_eq!(second.stream, "ns/other");
    assert_eq!(second.last_commit.as_ref().unwrap().run_id, "run-3");
    assert_eq!(
        second.output.as_ref().unwrap().table.as_deref(),
        Some("p.d.t")
    );

    view.redact_cursor_values();
    let cursor = view.streams[1].cursor.as_ref().unwrap();
    assert_eq!(cursor.value, None);
    assert!(cursor.redacted);
    assert_eq!(cursor.kind, "datetime");
    let text = serde_json::to_string(&view).unwrap();
    assert!(!text.contains("2026-09-27"), "{text}");
}

#[test]
fn a_stream_with_only_a_cursor_still_appears_and_has_no_last_commit() {
    let mut store = MemoryStore::default();
    let key = r#"[null,"items"]"#;
    let pointer = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION,
        cursor_states: BTreeMap::from([(key.to_owned(), checkpoint(&"1".repeat(64)))]),
        ..CommitPointer::default()
    };
    store.objects.insert(
        "pipelines/conn/commit-pointer.json".into(),
        VersionedObject {
            bytes: serde_json::to_vec(&pointer).unwrap(),
            generation: 1,
        },
    );
    store.next_generation = 1;
    let view = inspect_pipeline_state(&mut store, "conn", TIMEOUT, &mut context())
        .unwrap()
        .unwrap();
    assert_eq!(view.streams.len(), 1);
    assert!(view.streams[0].output.is_none());
    assert!(view.streams[0].last_commit.is_none());
    assert!(view.streams[0].cursor.is_some());
}

#[test]
fn the_cursor_a_change_replaced_is_shown_and_redacted_with_the_current_one() {
    let mut store = MemoryStore::default();
    let key = r#"[null,"items"]"#;
    let mut current = checkpoint(&"2".repeat(64));
    current.value = serde_json::json!("2026-10-01");
    current.previous = Some(PreviousCursor {
        kind: CursorStateKind::Incrementing,
        identity: checkpoint(&"1".repeat(64)).identity,
        value: serde_json::json!("earlier-cursor-41"),
    });
    let pointer = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION,
        cursor_states: BTreeMap::from([(key.to_owned(), current)]),
        ..CommitPointer::default()
    };
    store.objects.insert(
        "pipelines/conn/commit-pointer.json".into(),
        VersionedObject {
            bytes: serde_json::to_vec(&pointer).unwrap(),
            generation: 1,
        },
    );
    store.next_generation = 1;
    let mut view = inspect_pipeline_state(&mut store, "conn", TIMEOUT, &mut context())
        .unwrap()
        .unwrap();
    let previous = view.streams[0]
        .cursor
        .as_ref()
        .unwrap()
        .previous
        .clone()
        .unwrap();
    assert_eq!(previous.kind, "incrementing");
    assert_eq!(previous.definition, "1".repeat(12));
    assert_eq!(previous.manifest_version, "v1");
    assert_eq!(previous.value, Some(serde_json::json!("earlier-cursor-41")));
    assert!(previous.value_kept && !previous.redacted);

    view.redact_cursor_values();
    let previous = view.streams[0]
        .cursor
        .as_ref()
        .unwrap()
        .previous
        .clone()
        .unwrap();
    assert_eq!(previous.value, None);
    assert!(previous.redacted);
    let text = serde_json::to_string(&view).unwrap();
    assert!(!text.contains("earlier-cursor-41"), "{text}");
}

#[test]
fn recent_runs_come_newest_first_with_outcome_and_a_limit() {
    let mut store = MemoryStore::default();
    finished_run(
        &mut store,
        "run-a",
        TerminalStatus::Failed,
        "execution_failed",
    );
    finished_run(&mut store, "run-b", TerminalStatus::Cancelled, "cancelled");
    finished_run(
        &mut store,
        "run-c",
        TerminalStatus::Failed,
        "execution_failed",
    );

    let all = list_recent_runs(&mut store, "conn", 10, TIMEOUT, &mut context())
        .unwrap()
        .unwrap();
    let ids: Vec<&str> = all.runs.iter().map(|run| run.run_id.as_str()).collect();
    assert_eq!(ids, ["run-c", "run-b", "run-a"]);
    assert!(!all.more);
    assert!(all.active_run.is_none());
    assert_eq!(all.runs[0].state, "failed");
    assert_eq!(all.runs[0].error_code.as_deref(), Some("execution_failed"));
    assert_eq!(all.runs[0].attempt_id, "attempt-1");
    assert_eq!(all.runs[0].rows, 0);
    assert_eq!(all.runs[1].state, "cancelled");
    assert!(all.runs[0].started_at <= all.runs[0].finished_at);

    let two = list_recent_runs(&mut store, "conn", 2, TIMEOUT, &mut context())
        .unwrap()
        .unwrap();
    assert_eq!(two.runs.len(), 2);
    assert_eq!(two.runs[0].run_id, "run-c");
    assert!(two.more);

    // A limit of zero is held to one run, never to an empty list that hides the newest.
    let one = list_recent_runs(&mut store, "conn", 0, TIMEOUT, &mut context())
        .unwrap()
        .unwrap();
    assert_eq!(one.runs.len(), 1);
    assert!(one.more);
}

#[test]
fn a_run_that_holds_the_lease_is_listed_apart_from_the_finished_runs() {
    let mut store = MemoryStore::default();
    finished_run(
        &mut store,
        "run-a",
        TerminalStatus::Failed,
        "execution_failed",
    );
    claim_run(
        &mut store,
        "conn",
        "run-live",
        "attempt-1",
        "worker-2",
        now(),
        lease_policy(),
        TIMEOUT,
    )
    .unwrap();
    let list = list_recent_runs(&mut store, "conn", 10, TIMEOUT, &mut context())
        .unwrap()
        .unwrap();
    assert_eq!(list.runs.len(), 1);
    assert_eq!(list.runs[0].run_id, "run-a");
    let active = list.active_run.unwrap();
    assert_eq!(active.run_id, "run-live");
    assert_eq!(active.started_at, Some(now()));
}

#[test]
fn each_stream_names_the_run_that_last_committed_it_and_when_that_run_finished() {
    let mut store = MemoryStore::default();
    assert_eq!(
        last_progress_by_stream(&mut store, "conn", TIMEOUT, &mut context(), &[]).unwrap(),
        None
    );
    let items = r#"[null,"items"]"#;
    let quiet = r#"[null,"quiet"]"#;
    let mut pointer = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION,
        cursor_states: BTreeMap::from([
            (items.to_owned(), checkpoint(&"1".repeat(64))),
            (quiet.to_owned(), checkpoint(&"2".repeat(64))),
        ]),
        ..CommitPointer::default()
    };
    pointer.history.push(committed_run("run-1", items));
    pointer.history.push(committed_run("run-2", items));
    store.objects.insert(
        "pipelines/conn/commit-pointer.json".into(),
        VersionedObject {
            bytes: serde_json::to_vec(&pointer).unwrap(),
            generation: 4,
        },
    );
    store.next_generation = 4;
    let listed = [RunSummary {
        run_id: "run-2".into(),
        attempt_id: "attempt-1".into(),
        state: "succeeded",
        started_at: now(),
        finished_at: now(),
        rows: 0,
        error_code: None,
    }];

    let streams = last_progress_by_stream(&mut store, "conn", TIMEOUT, &mut context(), &listed)
        .unwrap()
        .unwrap();
    assert_eq!(streams.len(), 2);
    // The newest commit of `items` is run-2, a run the caller already listed: no further read.
    assert_eq!(streams[0].stream, "items");
    assert_eq!(streams[0].last_progress_run_id.as_deref(), Some("run-2"));
    assert_eq!(streams[0].last_progress_at, Some(now()));
    // A stream that holds a cursor and no commit has never made progress that a run committed.
    assert_eq!(streams[1].stream, "quiet");
    assert_eq!(streams[1].last_progress_run_id, None);
    assert_eq!(streams[1].last_progress_at, None);

    // A run that is neither listed nor readable names the run and leaves the time empty.
    let streams = last_progress_by_stream(&mut store, "conn", TIMEOUT, &mut context(), &[])
        .unwrap()
        .unwrap();
    assert_eq!(streams[0].last_progress_run_id.as_deref(), Some("run-2"));
    assert_eq!(streams[0].last_progress_at, None);
}
