use super::*;
use crate::commit::tests::*;
use crate::commit::*;

const POINTER: &str = "connections/conn/commit-pointer.json";
const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);

fn unbounded() -> Option<std::time::Duration> {
    Some(std::time::Duration::MAX)
}

fn pointer(store: &MemoryStore) -> CommitPointer {
    serde_json::from_slice(&store.objects[POINTER].bytes).unwrap()
}

fn claimed(store: &mut MemoryStore) -> (u64, u64) {
    claim_run(
        store,
        "conn",
        "run",
        "attempt",
        "test-owner",
        now(),
        lease_policy(),
        TIMEOUT,
    )
    .unwrap()
}

/// A cursor checkpoint at `value`, under one cursor identity.
fn cursor(value: &str) -> CursorCheckpoint {
    CursorCheckpoint {
        value: serde_json::json!(value),
        ..checkpoint("cursor")
    }
}

fn part(path: &str, value: &str) -> PreparedStream {
    incremental_prepared("run", path, Some(cursor(value)), None, 1)
}

#[test]
fn checkpoints_publish_objects_and_cursor_while_the_run_stays_active() {
    let mut store = MemoryStore::default();
    let (_, fence) = claimed(&mut store);
    let mut prepared = part("staging/conn/run/attempt/part-0.avro", "2026-01-01");
    let mut first_cursor = cursor("2026-01-01");
    first_cursor.boundary_records.insert("c".repeat(64), 2);
    prepared.cursor_checkpoint = Some(first_cursor.clone());
    let first = commit_checkpoint(
        &mut store,
        prepared,
        "test-owner",
        fence,
        &now,
        &unbounded,
        TIMEOUT,
    )
    .unwrap()
    .unwrap();
    let after_first = pointer(&store);
    assert_eq!(store.objects[POINTER].generation, first);
    assert_eq!(after_first.cursor_states["items"], first_cursor);
    assert_eq!(after_first.streams["items"].objects.len(), 1);
    assert_eq!(after_first.active_run.as_ref().unwrap().fence, fence);
    commit_checkpoint(
        &mut store,
        part("staging/conn/run/attempt/part-1.avro", "2026-01-02"),
        "test-owner",
        fence,
        &now,
        &unbounded,
        TIMEOUT,
    )
    .unwrap()
    .unwrap();
    // The final commit adds what is left after the last checkpoint and ends the run.
    let mut last = part("staging/conn/run/attempt/part-2.avro", "2026-01-03");
    last.expected_pointer_generation = Some(store.objects[POINTER].generation);
    commit_selected_streams(&mut store, vec![last], "test-owner", fence, now(), TIMEOUT).unwrap();
    let done = pointer(&store);
    assert!(done.active_run.is_none());
    assert_eq!(done.cursor_states["items"], cursor("2026-01-03"));
    let paths = done.streams["items"]
        .objects
        .iter()
        .map(|object| object.path.rsplit('/').next().unwrap().to_owned())
        .collect::<Vec<_>>();
    assert_eq!(paths, ["part-0.avro", "part-1.avro", "part-2.avro"]);
}

#[test]
fn a_checkpoint_that_expires_after_reading_the_pointer_publishes_nothing() {
    let mut store = MemoryStore::default();
    let (generation, fence) = claimed(&mut store);
    let lease_deadline = pointer(&store).active_run.unwrap().lease_deadline;
    let calls = std::cell::Cell::new(0);
    let clock = || {
        let call = calls.get();
        calls.set(call + 1);
        if call < 3 { now() } else { lease_deadline }
    };
    assert_eq!(
        commit_checkpoint(
            &mut store,
            part("staging/conn/run/attempt/part-0.avro", "2026-01-01"),
            "test-owner",
            fence,
            &clock,
            &unbounded,
            TIMEOUT,
        ),
        Err(CommitError::LeaseExpired)
    );
    assert_eq!(store.objects[POINTER].generation, generation);
    assert!(pointer(&store).cursor_states.is_empty());
}

#[test]
fn a_checkpoint_after_a_takeover_publishes_nothing() {
    let mut store = MemoryStore::default();
    let (_, fence) = claimed(&mut store);
    let mut taken = pointer(&store);
    let active = taken.active_run.as_mut().unwrap();
    active.owner = "other-owner".into();
    active.fence += 1;
    store.objects.get_mut(POINTER).unwrap().bytes = serde_json::to_vec(&taken).unwrap();
    let before = store.objects[POINTER].clone();
    assert_eq!(
        commit_checkpoint(
            &mut store,
            part("staging/conn/run/attempt/part-0.avro", "2026-01-01"),
            "test-owner",
            fence,
            &now,
            &unbounded,
            TIMEOUT,
        ),
        Err(CommitError::FencedOwner)
    );
    assert_eq!(store.objects[POINTER], before);
}

#[test]
fn an_empty_checkpoint_at_the_committed_cursor_writes_nothing() {
    let mut store = MemoryStore::default();
    let (_, fence) = claimed(&mut store);
    commit_checkpoint(
        &mut store,
        part("staging/conn/run/attempt/part-0.avro", "2026-01-01"),
        "test-owner",
        fence,
        &now,
        &unbounded,
        TIMEOUT,
    )
    .unwrap();
    let calls = store.cas_calls;
    let mut empty = part("staging/conn/run/attempt/unused.avro", "2026-01-01");
    empty.objects.clear();
    assert_eq!(
        commit_checkpoint(
            &mut store,
            empty,
            "test-owner",
            fence,
            &now,
            &unbounded,
            TIMEOUT
        ),
        Ok(None)
    );
    assert_eq!(store.cas_calls, calls);
    // A window without records still moves the cursor.
    let mut window = part("staging/conn/run/attempt/unused.avro", "2026-01-02");
    window.objects.clear();
    assert!(
        commit_checkpoint(
            &mut store,
            window,
            "test-owner",
            fence,
            &now,
            &unbounded,
            TIMEOUT
        )
        .unwrap()
        .is_some()
    );
    assert_eq!(pointer(&store).cursor_states["items"], cursor("2026-01-02"));
}

#[test]
fn only_an_incremental_append_with_a_cursor_checkpoints() {
    let mut store = MemoryStore::default();
    let (_, fence) = claimed(&mut store);
    let mut deduped = part("staging/conn/run/attempt/part-0.avro", "2026-01-01");
    deduped.mode = WriteMode::AppendDeduped;
    let mut no_cursor = part("staging/conn/run/attempt/part-0.avro", "2026-01-01");
    no_cursor.cursor_checkpoint = None;
    for prepared in [deduped, no_cursor] {
        assert_eq!(
            commit_checkpoint(
                &mut store,
                prepared,
                "test-owner",
                fence,
                &now,
                &unbounded,
                TIMEOUT
            ),
            Err(CommitError::InvalidPreparedOutput)
        );
    }
    assert_eq!(store.cas_calls, 1);
}

#[test]
fn a_checkpoint_write_that_did_not_land_is_retried_and_one_that_landed_is_kept() {
    // The first CAS conflicts without writing: the pointer is unchanged, so it is retried.
    let mut store = MemoryStore::default();
    let (_, fence) = claimed(&mut store);
    store.conflict_on_cas = Some(store.cas_calls + 1);
    let generation = commit_checkpoint(
        &mut store,
        part("staging/conn/run/attempt/part-0.avro", "2026-01-01"),
        "test-owner",
        fence,
        &now,
        &unbounded,
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(generation, Some(store.objects[POINTER].generation));
    assert_eq!(pointer(&store).cursor_states["items"], cursor("2026-01-01"));
    // The write lands but its response is lost: the pointer holds its bytes, so it succeeded.
    store.lose_cas_response_on = Some(store.cas_calls + 1);
    let calls = store.cas_calls;
    let generation = commit_checkpoint(
        &mut store,
        part("staging/conn/run/attempt/part-1.avro", "2026-01-02"),
        "test-owner",
        fence,
        &now,
        &unbounded,
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(store.cas_calls, calls + 1);
    assert_eq!(generation, Some(store.objects[POINTER].generation));
    assert_eq!(pointer(&store).cursor_states["items"], cursor("2026-01-02"));
}

#[test]
fn a_run_that_must_stop_publishes_no_checkpoint() {
    let mut store = MemoryStore::default();
    let (_, fence) = claimed(&mut store);
    let before = store.objects[POINTER].clone();
    assert_eq!(
        commit_checkpoint(
            &mut store,
            part("staging/conn/run/attempt/part-0.avro", "2026-01-01"),
            "test-owner",
            fence,
            &now,
            &|| None,
            TIMEOUT,
        ),
        Err(CommitError::Cancelled)
    );
    assert_eq!(store.objects[POINTER], before);
}

#[test]
fn cancellation_after_preparing_objects_keeps_the_previous_checkpoint() {
    let mut store = MemoryStore::default();
    let (generation, fence) = claimed(&mut store);
    let calls = std::cell::Cell::new(0);
    let budget = || {
        let call = calls.get();
        calls.set(call + 1);
        (call < 2).then_some(TIMEOUT)
    };
    assert_eq!(
        commit_checkpoint(
            &mut store,
            part("staging/conn/run/attempt/part-0.avro", "2026-01-01"),
            "test-owner",
            fence,
            &now,
            &budget,
            TIMEOUT,
        ),
        Err(CommitError::Cancelled)
    );
    assert_eq!(store.objects[POINTER].generation, generation);
    assert!(pointer(&store).cursor_states.is_empty());
}

#[test]
fn r10_checkpoint_reports_not_applied_only_after_fencing() {
    for (failed_writes, expected) in [
        (2, CommitError::PointerWriteNotApplied),
        (4, CommitError::OutcomeUnknown),
    ] {
        let mut store = MemoryStore::default();
        let (generation, fence) = claimed(&mut store);
        let first = store.cas_calls + 1;
        store.fail_cas_calls = first..first + failed_writes;
        assert_eq!(
            commit_checkpoint(
                &mut store,
                part("staging/conn/run/attempt/part-0.avro", "2026-01-01"),
                "test-owner",
                fence,
                &now,
                &unbounded,
                TIMEOUT,
            ),
            Err(expected)
        );
        let after = pointer(&store);
        assert!(after.cursor_states.is_empty());
        assert_eq!(after.active_run.is_none(), failed_writes == 2);
        assert_eq!(
            store.objects[POINTER].generation == generation,
            failed_writes > 2
        );
    }
}
