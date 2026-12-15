use super::*;
use crate::commit::{tests::*, *};
use chrono::Duration as ChronoDuration;

const TIMEOUT: Duration = Duration::from_secs(1);
const POINTER: &str = "pipelines/conn/commit-pointer.json";

fn reserve(
    store: &mut MemoryStore,
    run: &str,
    attempt: &str,
    fence: u64,
    at: DateTime<Utc>,
    refresh: bool,
) -> Result<(u64, BTreeMap<String, RecordContext>), CommitError> {
    reserve_record_metadata(
        store,
        "conn",
        run,
        attempt,
        "worker",
        fence,
        at,
        TIMEOUT,
        BTreeMap::from([("items".into(), refresh)]),
    )
}

fn pointer(store: &MemoryStore) -> CommitPointer {
    decode_pointer(&store.objects[POINTER].bytes).unwrap()
}

fn claim(store: &mut MemoryStore, run: &str, attempt: &str, at: DateTime<Utc>) -> u64 {
    claim_run(
        store,
        "conn",
        run,
        attempt,
        "worker",
        at,
        lease_policy(),
        TIMEOUT,
    )
    .unwrap()
    .1
}

#[allow(clippy::too_many_arguments)]
fn publish(
    store: &mut MemoryStore,
    run: &str,
    attempt: &str,
    fence: u64,
    generation: u64,
    at: DateTime<Utc>,
    mode: WriteMode,
) {
    let mut output = prepared(
        run,
        "items",
        mode,
        &format!("staging/conn/{run}/{attempt}/data.avro"),
    );
    output.attempt_id = attempt.into();
    output.expected_pointer_generation = Some(generation);
    if mode == WriteMode::Append {
        output.source_mode = SourceSyncMode::Incremental;
        output.cursor_checkpoint = Some(checkpoint(&"c".repeat(64)));
    }
    commit_selected_streams(store, vec![output], "worker", fence, at, TIMEOUT).unwrap();
}

#[test]
fn refresh_retry_incremental_and_second_refresh_use_durable_publication_generations() {
    let mut store = MemoryStore::default();
    let first = now();
    let fence = claim(&mut store, "refresh-1", "attempt-1", first);
    let (generation, contexts) =
        reserve(&mut store, "refresh-1", "attempt-1", fence, first, true).unwrap();
    assert_eq!(contexts["items"].generation_id, 1);
    assert_eq!(
        pointer(&store).metadata_generations["items"].published_id,
        0
    );
    publish(
        &mut store,
        "refresh-1",
        "attempt-1",
        fence,
        generation,
        first,
        WriteMode::Overwrite,
    );
    assert_eq!(
        pointer(&store).metadata_generations["items"].published_id,
        1
    );

    let later = first + ChronoDuration::seconds(60);
    let fence = claim(&mut store, "incremental-1", "attempt-1", later);
    let (_, original) = reserve(
        &mut store,
        "incremental-1",
        "attempt-1",
        fence,
        later,
        false,
    )
    .unwrap();
    assert_eq!(original["items"].generation_id, 1);
    release_run_for_retry(
        &mut store,
        "conn",
        "incremental-1",
        "attempt-1",
        "worker",
        fence,
        later,
        TIMEOUT,
    )
    .unwrap();
    let retry_at = later + ChronoDuration::seconds(10);
    let retry_fence = claim(&mut store, "incremental-1", "attempt-2", retry_at);
    let (generation, retried) = reserve(
        &mut store,
        "incremental-1",
        "attempt-2",
        retry_fence,
        retry_at,
        false,
    )
    .unwrap();
    assert_eq!(
        retried["items"].generation_id,
        original["items"].generation_id
    );
    assert_eq!(
        retried["items"].extracted_at,
        original["items"].extracted_at
    );
    assert_eq!(retried["items"].run_id, "incremental-1");
    assert_eq!(retried["items"].attempt_id, "attempt-2");
    publish(
        &mut store,
        "incremental-1",
        "attempt-2",
        retry_fence,
        generation,
        retry_at,
        WriteMode::Append,
    );

    let last = retry_at + ChronoDuration::seconds(60);
    let fence = claim(&mut store, "refresh-2", "attempt-1", last);
    let (_, original) = reserve(&mut store, "refresh-2", "attempt-1", fence, last, true).unwrap();
    assert_eq!(original["items"].generation_id, 2);
    release_run_for_retry(
        &mut store,
        "conn",
        "refresh-2",
        "attempt-1",
        "worker",
        fence,
        last,
        TIMEOUT,
    )
    .unwrap();
    let fence = claim(
        &mut store,
        "refresh-2",
        "attempt-2",
        last + ChronoDuration::seconds(1),
    );
    let (generation, retried) = reserve(
        &mut store,
        "refresh-2",
        "attempt-2",
        fence,
        last + ChronoDuration::seconds(1),
        true,
    )
    .unwrap();
    assert_eq!(retried["items"].generation_id, 2);
    assert_eq!(
        retried["items"].extracted_at,
        original["items"].extracted_at
    );
    publish(
        &mut store,
        "refresh-2",
        "attempt-2",
        fence,
        generation,
        last + ChronoDuration::seconds(1),
        WriteMode::Overwrite,
    );
    assert_eq!(
        pointer(&store).metadata_generations["items"].published_id,
        2
    );
}

#[test]
fn failed_refresh_does_not_change_incremental_generation_or_visible_state() {
    let mut store = MemoryStore::default();
    let fence = claim(&mut store, "initial", "attempt", now());
    let (generation, _) = reserve(&mut store, "initial", "attempt", fence, now(), true).unwrap();
    publish(
        &mut store,
        "initial",
        "attempt",
        fence,
        generation,
        now(),
        WriteMode::Overwrite,
    );
    let initial = pointer(&store);
    let fence = claim(&mut store, "failed-refresh", "attempt", now());
    let (_, reserved) =
        reserve(&mut store, "failed-refresh", "attempt", fence, now(), true).unwrap();
    assert_eq!(reserved["items"].generation_id, 2);
    finish_failed_run(
        &mut store,
        "conn",
        "failed-refresh",
        "attempt",
        "worker",
        fence,
        now(),
        TerminalStatus::Cancelled,
        Some("cancelled"),
        TIMEOUT,
    )
    .unwrap();
    let failed = pointer(&store);
    assert_eq!(failed.streams, initial.streams);
    assert_eq!(failed.cursor_states, initial.cursor_states);
    assert_eq!(failed.metadata_generations["items"].published_id, 1);
    let fence = claim(&mut store, "next-incremental", "attempt", now());
    let (_, context) = reserve(
        &mut store,
        "next-incremental",
        "attempt",
        fence,
        now(),
        false,
    )
    .unwrap();
    assert_eq!(context["items"].generation_id, 1);
}

#[test]
fn reservation_and_reads_refuse_stale_owner_and_expired_lease() {
    let mut store = MemoryStore::default();
    let fence = claim(&mut store, "run", "attempt", now());
    let original = store.objects[POINTER].bytes.clone();
    assert_eq!(
        reserve(&mut store, "run", "attempt", fence + 1, now(), true).unwrap_err(),
        CommitError::FencedOwner
    );
    assert_eq!(store.objects[POINTER].bytes, original);
    assert_eq!(
        reserve(
            &mut store,
            "run",
            "attempt",
            fence,
            now() + ChronoDuration::seconds(60),
            true
        )
        .unwrap_err(),
        CommitError::LeaseExpired
    );
    let (_, context) = reserve(&mut store, "run", "attempt", fence, now(), true).unwrap();
    let read = read_record_context(
        &mut store,
        "conn",
        "run",
        "attempt",
        "worker",
        fence,
        now(),
        "items",
        TIMEOUT,
    )
    .unwrap()
    .unwrap();
    assert_eq!(read.generation_id, context["items"].generation_id);
    assert_eq!(read.pipeline_id, "conn");
    assert_eq!(read.stream_key, "items");
    assert_eq!(context["items"].pipeline_id, "conn");
    assert_eq!(context["items"].stream_key, "items");
    assert_eq!(read.record_offset, 0);
    assert_eq!(context["items"].record_offset, 0);
    assert_eq!(
        read_record_context(
            &mut store,
            "conn",
            "run",
            "attempt",
            "worker",
            fence + 1,
            now(),
            "items",
            TIMEOUT
        )
        .unwrap_err(),
        CommitError::FencedOwner
    );
}

#[test]
fn opt_out_preserves_pointer_version_and_metadata_requires_explicit_migration() {
    let mut store = MemoryStore::default();
    let fence = claim(&mut store, "run", "attempt", now());
    let old = store.objects[POINTER].clone();
    reserve_record_metadata(
        &mut store,
        "conn",
        "run",
        "attempt",
        "worker",
        fence,
        now(),
        TIMEOUT,
        BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(store.objects[POINTER], old);
    reserve(&mut store, "run", "attempt", fence, now(), true).unwrap();
    let mut migrated = pointer(&store);
    assert_eq!(migrated.schema_version, POINTER_SCHEMA_VERSION_LOADED_AT);
    migrated.schema_version = POINTER_SCHEMA_VERSION_CONTINUATIONS;
    assert_eq!(
        decode_pointer(&serde_json::to_vec(&migrated).unwrap()),
        Err(CommitError::InvalidPointer)
    );
}

#[test]
fn lost_allocation_and_pointer_write_responses_are_reconciled_without_new_generation() {
    let mut store = MemoryStore::default();
    let fence = claim(&mut store, "run", "attempt", now());
    store.lose_create_response_on = Some(store.create_calls + 1);
    store.lose_cas_response_on = Some(store.cas_calls + 1);
    let (_, first) = reserve(&mut store, "run", "attempt", fence, now(), true).unwrap();
    let (_, retry) = reserve(
        &mut store,
        "run",
        "attempt",
        fence,
        now() + ChronoDuration::seconds(1),
        true,
    )
    .unwrap();
    assert_eq!(first["items"].generation_id, retry["items"].generation_id);
    assert_eq!(first["items"].extracted_at, retry["items"].extracted_at);
    assert_eq!(
        store
            .objects
            .keys()
            .filter(|path| path.contains("record-metadata/"))
            .count(),
        1
    );
}

#[test]
fn lease_expiry_recovery_retains_the_original_refresh_allocation() {
    let mut store = MemoryStore::default();
    let fence = claim(&mut store, "refresh", "attempt-1", now());
    let (_, original) = reserve(&mut store, "refresh", "attempt-1", fence, now(), true).unwrap();
    let retry_at = now() + ChronoDuration::seconds(61);
    let terminal = recover_expired_run(&mut store, "conn", retry_at, TIMEOUT)
        .unwrap()
        .unwrap();
    assert!(terminal.ended_by_expiry);
    assert_eq!(
        pointer(&store).metadata_generations["items"].published_id,
        0
    );
    assert!(pointer(&store).streams.is_empty());
    assert!(pointer(&store).cursor_states.is_empty());
    let fence = claim(&mut store, "refresh", "attempt-2", retry_at);
    let (_, retried) = reserve(&mut store, "refresh", "attempt-2", fence, retry_at, true).unwrap();
    assert_eq!(
        retried["items"].generation_id,
        original["items"].generation_id
    );
    assert_eq!(
        retried["items"].extracted_at,
        original["items"].extracted_at
    );
}

#[test]
fn metadata_state_survives_pointer_history_archival_and_rejects_corruption() {
    let mut store = MemoryStore::default();
    let fence = claim(&mut store, "run", "attempt", now());
    reserve(&mut store, "run", "attempt", fence, now(), true).unwrap();
    let mut state = pointer(&store);
    let metadata = state.metadata_generations.clone();
    for index in 0..=INLINE_HISTORY_MAX {
        state.history.push(CommittedRun {
            repair_id: None,
            source_schema_observation: None,
            run_id: format!("older-{index}"),
            attempt_id: "attempt".into(),
            stream: "items".into(),
            mode: WriteMode::Append,
            source_mode: SourceSyncMode::Incremental,
            objects: Vec::new(),
            prepared_record: None,
        });
    }
    archive_overflow(&mut store, "conn", &mut state, TIMEOUT).unwrap();
    assert!(state.archive_head.is_some());
    assert!(state.history.len() < INLINE_HISTORY_MAX);
    let decoded = decode_pointer(&serde_json::to_vec(&state).unwrap()).unwrap();
    // The reservation wrote the newest version, and archiving a segment keeps it.
    assert_eq!(
        decoded.schema_version,
        crate::commit::POINTER_SCHEMA_VERSION_LOADED_AT
    );
    assert_eq!(decoded.metadata_generations, metadata);
    state
        .metadata_generations
        .get_mut("items")
        .unwrap()
        .reservation
        .generation_id = 0;
    assert_eq!(
        decode_pointer(&serde_json::to_vec(&state).unwrap()),
        Err(CommitError::InvalidPointer)
    );
}

#[test]
fn incompatible_invocation_reconfiguration_cannot_reuse_its_pinned_allocation() {
    let mut store = MemoryStore::default();
    let fence = claim(&mut store, "run", "attempt-1", now());
    reserve(&mut store, "run", "attempt-1", fence, now(), true).unwrap();
    release_run_for_retry(
        &mut store,
        "conn",
        "run",
        "attempt-1",
        "worker",
        fence,
        now(),
        TIMEOUT,
    )
    .unwrap();
    let fence = claim(&mut store, "run", "attempt-2", now());
    let before = store.objects[POINTER].bytes.clone();
    assert_eq!(
        reserve(&mut store, "run", "attempt-2", fence, now(), false).unwrap_err(),
        CommitError::InvalidPreparedOutput
    );
    assert_eq!(store.objects[POINTER].bytes, before);
}

#[test]
fn allocation_uses_original_run_start_when_preflight_has_advanced_the_clock() {
    let mut store = MemoryStore::default();
    let fence = claim(&mut store, "run", "attempt", now());
    let (_, context) = reserve(
        &mut store,
        "run",
        "attempt",
        fence,
        now() + ChronoDuration::seconds(3),
        true,
    )
    .unwrap();
    assert_eq!(context["items"].extracted_at, now());
}

#[test]
fn first_incremental_checkpoint_and_retry_keep_the_initial_allocation() {
    let mut store = MemoryStore::default();
    let fence = claim(&mut store, "incremental", "attempt-1", now());
    let (_, original) =
        reserve(&mut store, "incremental", "attempt-1", fence, now(), false).unwrap();
    let mut output = incremental_prepared(
        "incremental",
        "staging/conn/incremental/attempt-1/part.avro",
        Some(checkpoint(&"c".repeat(64))),
        None,
        1,
    );
    output.attempt_id = "attempt-1".into();
    commit_checkpoint(
        &mut store,
        output,
        "worker",
        fence,
        &now,
        &|| Some(Duration::MAX),
        TIMEOUT,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        pointer(&store).metadata_generations["items"]
            .reservation
            .next_ordinal,
        1
    );
    assert_eq!(
        pointer(&store).metadata_generations["items"].published_id,
        1
    );
    release_run_for_retry(
        &mut store,
        "conn",
        "incremental",
        "attempt-1",
        "worker",
        fence,
        now(),
        TIMEOUT,
    )
    .unwrap();
    let retry_at = now() + ChronoDuration::seconds(1);
    let fence = claim(&mut store, "incremental", "attempt-2", retry_at);
    let (_, retried) = reserve(
        &mut store,
        "incremental",
        "attempt-2",
        fence,
        retry_at,
        false,
    )
    .unwrap();
    assert_eq!(
        retried["items"].generation_id,
        original["items"].generation_id
    );
    assert_eq!(
        retried["items"].extracted_at,
        original["items"].extracted_at
    );
    assert_eq!(
        pointer(&store).metadata_generations["items"].published_id,
        1
    );
    assert_eq!(original["items"].record_offset, 0);
    assert_eq!(retried["items"].record_offset, 1);
    let mapper = crate::mapping::Mapper::compile_with_metadata(
        &serde_json::json!({"type":"object","properties":{"id":{"type":"integer"}}}),
        "avro",
    )
    .unwrap();
    let before = mapper
        .map_record_with_context(0, 0, &serde_json::json!({"id":1}), &original["items"], &[])
        .unwrap();
    let after = mapper
        .map_record_with_context(0, 1, &serde_json::json!({"id":2}), &retried["items"], &[])
        .unwrap();
    assert_ne!(before["_runnel_raw_id"], after["_runnel_raw_id"]);
}

#[test]
fn ordinal_advance_is_bounded_and_scoped_to_the_allocating_invocation() {
    let mut store = MemoryStore::default();
    let fence = claim(&mut store, "run", "attempt", now());
    reserve(&mut store, "run", "attempt", fence, now(), false).unwrap();
    let mut candidate = pointer(&store);
    advance_metadata_ordinal(&mut candidate, "different-run", "items", 9).unwrap();
    assert_eq!(
        candidate.metadata_generations["items"]
            .reservation
            .next_ordinal,
        0
    );
    advance_metadata_ordinal(&mut candidate, "run", "items", u64::MAX).unwrap();
    assert_eq!(
        advance_metadata_ordinal(&mut candidate, "run", "items", 1),
        Err(CommitError::InvalidPreparedOutput)
    );
}

#[test]
fn an_intervening_invocation_cannot_reset_an_old_checkpoint_ordinal() {
    let mut store = MemoryStore::default();
    let fence = claim(&mut store, "old", "attempt", now());
    reserve(&mut store, "old", "attempt", fence, now(), false).unwrap();
    let output = incremental_prepared(
        "old",
        "staging/conn/old/attempt/part.avro",
        Some(checkpoint(&"c".repeat(64))),
        None,
        1,
    );
    commit_checkpoint(
        &mut store,
        output,
        "worker",
        fence,
        &now,
        &|| Some(Duration::MAX),
        TIMEOUT,
    )
    .unwrap()
    .unwrap();
    release_run_for_retry(
        &mut store,
        "conn",
        "old",
        "attempt",
        "worker",
        fence,
        now(),
        TIMEOUT,
    )
    .unwrap();
    let fence = claim(&mut store, "intervening", "attempt", now());
    let (generation, _) =
        reserve(&mut store, "intervening", "attempt", fence, now(), false).unwrap();
    publish(
        &mut store,
        "intervening",
        "attempt",
        fence,
        generation,
        now(),
        WriteMode::Append,
    );
    let fence = claim(&mut store, "old", "retry", now());
    assert_eq!(
        reserve(&mut store, "old", "retry", fence, now(), false).unwrap_err(),
        CommitError::InvalidPreparedOutput
    );
}

#[test]
fn takeover_between_allocation_creation_and_reservation_cas_fences_the_old_holder() {
    struct InterleavingStore {
        inner: MemoryStore,
        takeover: bool,
        winning_pointer: Option<VersionedObject>,
    }
    impl CommitControlPort for InterleavingStore {
        fn read(
            &mut self,
            path: &str,
            timeout: Duration,
        ) -> Result<Option<VersionedObject>, CommitError> {
            self.inner.read(path, timeout)
        }
        fn create_immutable(
            &mut self,
            path: &str,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<u64, CommitError> {
            let generation = self.inner.create_immutable(path, bytes, timeout)?;
            if self.takeover && path.contains("/record-metadata/") {
                self.takeover = false;
                // A competing recovery/claim wins after the old holder has
                // persisted its immutable allocation, before its pointer CAS.
                let observed = self.inner.objects[POINTER].clone();
                let mut candidate = decode_pointer(&observed.bytes)?;
                candidate.fencing_epoch += 1;
                let new_fence = candidate.fencing_epoch;
                let active = candidate.active_run.as_mut().unwrap();
                active.run_id = "winning-run".into();
                active.attempt_id = "winning-attempt".into();
                active.owner = "winning-worker".into();
                active.fence = new_fence;
                assert!(matches!(
                    self.inner.compare_and_swap(
                        POINTER,
                        Some(observed.generation),
                        serde_json::to_vec(&candidate).unwrap(),
                        timeout
                    )?,
                    CasResult::Written { .. }
                ));
                self.winning_pointer = Some(self.inner.objects[POINTER].clone());
            }
            Ok(generation)
        }
        fn compare_and_swap(
            &mut self,
            path: &str,
            expected_generation: Option<u64>,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<CasResult, CommitError> {
            self.inner
                .compare_and_swap(path, expected_generation, bytes, timeout)
        }
    }

    let mut initial_store = MemoryStore::default();
    let fence = claim(&mut initial_store, "initial", "attempt", now());
    let (generation, _) = reserve(
        &mut initial_store,
        "initial",
        "attempt",
        fence,
        now(),
        false,
    )
    .unwrap();
    publish(
        &mut initial_store,
        "initial",
        "attempt",
        fence,
        generation,
        now(),
        WriteMode::Append,
    );
    let before = pointer(&initial_store);
    assert!(!before.cursor_states.is_empty());
    assert!(!before.streams.is_empty());
    let stale_fence = claim(&mut initial_store, "stale-run", "stale-attempt", now());
    let mut store = InterleavingStore {
        inner: initial_store,
        takeover: true,
        winning_pointer: None,
    };
    assert_eq!(
        reserve_record_metadata(
            &mut store,
            "conn",
            "stale-run",
            "stale-attempt",
            "worker",
            stale_fence,
            now(),
            TIMEOUT,
            BTreeMap::from([("items".into(), true)])
        )
        .unwrap_err(),
        CommitError::ConcurrentModification
    );
    let winner = store.winning_pointer.clone().unwrap();
    assert_eq!(store.inner.objects[POINTER], winner);
    let won = pointer(&store.inner);
    assert_eq!(won.streams, before.streams);
    assert_eq!(won.cursor_states, before.cursor_states);
    assert_eq!(won.metadata_generations, before.metadata_generations);
    assert_eq!(won.active_run.as_ref().unwrap().owner, "winning-worker");
    assert!(
        store
            .inner
            .objects
            .contains_key("pipelines/conn/record-metadata/stale-run.json")
    );

    let (generation, contexts) = reserve_record_metadata(
        &mut store,
        "conn",
        "winning-run",
        "winning-attempt",
        "winning-worker",
        won.fencing_epoch,
        now(),
        TIMEOUT,
        BTreeMap::from([("items".into(), true)]),
    )
    .unwrap();
    assert!(generation > winner.generation);
    assert_eq!(contexts["items"].generation_id, 2);
    let after = pointer(&store.inner);
    assert_eq!(after.streams, before.streams);
    assert_eq!(after.cursor_states, before.cursor_states);
    assert_eq!(after.metadata_generations["items"].published_id, 1);
    assert_eq!(
        after.metadata_generations["items"].reservation.run_id,
        "winning-run"
    );
}

#[path = "tests/inspection.rs"]
mod inspection;

fn micros(at: DateTime<Utc>) -> i64 {
    at.timestamp_micros()
}

fn recorded(store: &MemoryStore) -> RecordGeneration {
    pointer(store).metadata_generations["items"].clone()
}

fn checkpoint_unit(store: &mut MemoryStore, fence: u64, marker: &str, clock: DateTime<Utc>) {
    let mut cursor = checkpoint(&"c".repeat(64));
    cursor.value = serde_json::json!(marker);
    let mut output = incremental_prepared(
        "incremental",
        &format!("staging/conn/incremental/attempt-1/{marker}.avro"),
        Some(cursor),
        None,
        1,
    );
    output.attempt_id = "attempt-1".into();
    commit_checkpoint(
        store,
        output,
        "worker",
        fence,
        &move || clock,
        &|| Some(Duration::MAX),
        TIMEOUT,
    )
    .unwrap()
    .unwrap();
}

#[test]
fn loaded_at_never_precedes_extraction_and_starts_at_the_reservation_clock() {
    let t0 = now();
    let mut store = MemoryStore::default();
    let fence = claim(&mut store, "incremental", "attempt-1", t0);
    let at = t0 + ChronoDuration::seconds(3);
    let (_, contexts) = reserve(&mut store, "incremental", "attempt-1", fence, at, false).unwrap();
    let context = &contexts["items"];
    assert_eq!(context.extracted_at, t0);
    assert_eq!(context.loaded_at, at);
    assert!(context.loaded_at >= context.extracted_at);
    assert_eq!(recorded(&store).published_loaded_at, None);
}

#[test]
fn each_unit_of_a_run_begins_at_the_publication_clock_or_one_step_after_the_last_unit() {
    let t0 = now();
    let mut store = MemoryStore::default();
    let fence = claim(&mut store, "incremental", "attempt-1", t0);
    let (_, contexts) = reserve(&mut store, "incremental", "attempt-1", fence, t0, false).unwrap();
    let first_unit = contexts["items"].loaded_at;
    // The first unit publishes at t1: the next one carries the instant it began, the clock there.
    let t1 = t0 + ChronoDuration::seconds(5);
    checkpoint_unit(&mut store, fence, "c", t1);
    let state = recorded(&store);
    assert_eq!(state.published_loaded_at, Some(first_unit));
    assert_eq!(state.reservation.unit_loaded_at(), t1);
    // A clock that stands still, or runs backwards, still puts the next unit after the last.
    let t2 = t1 - ChronoDuration::seconds(2);
    checkpoint_unit(&mut store, fence, "d", t2);
    let state = recorded(&store);
    assert_eq!(state.published_loaded_at, Some(t1));
    assert_eq!(micros(state.reservation.unit_loaded_at()), micros(t1) + 1);
    checkpoint_unit(&mut store, fence, "e", t2);
    let state = recorded(&store);
    assert_eq!(micros(state.published_loaded_at.unwrap()), micros(t1) + 1);
    assert_eq!(micros(state.reservation.unit_loaded_at()), micros(t1) + 2);
    // No unit is earlier than the row's extraction.
    assert!(state.reservation.unit_loaded_at() >= state.reservation.extracted_at);
}

#[test]
fn a_retry_of_an_interrupted_unit_writes_the_value_recorded_for_it() {
    let t0 = now();
    let mut store = MemoryStore::default();
    let fence = claim(&mut store, "incremental", "attempt-1", t0);
    reserve(&mut store, "incremental", "attempt-1", fence, t0, false).unwrap();
    let t1 = t0 + ChronoDuration::seconds(5);
    checkpoint_unit(&mut store, fence, "c", t1);
    let begun = recorded(&store).reservation.unit_loaded_at();
    assert_eq!(begun, t1);
    release_run_for_retry(
        &mut store,
        "conn",
        "incremental",
        "attempt-1",
        "worker",
        fence,
        t1,
        TIMEOUT,
    )
    .unwrap();
    // The retry runs an hour later: the unit it resumes keeps the instant recorded for it.
    let retry_at = t1 + ChronoDuration::hours(1);
    let fence = claim(&mut store, "incremental", "attempt-2", retry_at);
    let (_, retried) = reserve(
        &mut store,
        "incremental",
        "attempt-2",
        fence,
        retry_at,
        false,
    )
    .unwrap();
    assert_eq!(retried["items"].loaded_at, begun);
    assert_eq!(retried["items"].extracted_at, t0);
    let after = recorded(&store);
    assert_eq!(after.reservation.unit_loaded_at(), begun);
    let read = read_record_context(
        &mut store,
        "conn",
        "incremental",
        "attempt-2",
        "worker",
        fence,
        retry_at,
        "items",
        TIMEOUT,
    )
    .unwrap()
    .unwrap();
    assert_eq!(read.loaded_at, begun);
}

#[test]
fn a_later_run_is_after_the_last_published_unit_whatever_its_clock_says() {
    let first = now();
    let mut store = MemoryStore::default();
    let fence = claim(&mut store, "refresh-1", "attempt-1", first);
    let (generation, contexts) =
        reserve(&mut store, "refresh-1", "attempt-1", fence, first, true).unwrap();
    let published = contexts["items"].loaded_at;
    publish(
        &mut store,
        "refresh-1",
        "attempt-1",
        fence,
        generation,
        first,
        WriteMode::Overwrite,
    );
    assert_eq!(recorded(&store).published_loaded_at, Some(published));
    // The next run's clock reads earlier than the last publication.
    let earlier = first - ChronoDuration::seconds(10);
    let fence = claim(&mut store, "refresh-2", "attempt-1", earlier);
    let (_, contexts) =
        reserve(&mut store, "refresh-2", "attempt-1", fence, earlier, true).unwrap();
    let context = &contexts["items"];
    assert_eq!(micros(context.loaded_at), micros(published) + 1);
    assert!(context.loaded_at >= context.extracted_at);
    // The high-water survives the new generation.
    assert_eq!(recorded(&store).published_loaded_at, Some(published));
}

#[test]
fn first_loaded_at_takes_the_latest_of_clock_extraction_and_last_value_plus_one_step() {
    let at = now();
    let step = ChronoDuration::microseconds(LOADED_AT_STEP_MICROS);
    assert_eq!(first_loaded_at(at, at, None), at);
    assert_eq!(
        first_loaded_at(at - ChronoDuration::seconds(1), at, None),
        at
    );
    assert_eq!(
        first_loaded_at(at, at - ChronoDuration::seconds(1), None),
        at
    );
    assert_eq!(first_loaded_at(at, at, Some(at)), at + step);
    assert_eq!(
        first_loaded_at(at, at, Some(at + ChronoDuration::seconds(1))),
        at + ChronoDuration::seconds(1) + step
    );
    assert_eq!(
        first_loaded_at(at + ChronoDuration::seconds(2), at, Some(at)),
        at + ChronoDuration::seconds(2)
    );
}

#[test]
fn a_pointer_that_holds_loaded_at_needs_the_version_that_names_it() {
    let t0 = now();
    let mut store = MemoryStore::default();
    let fence = claim(&mut store, "incremental", "attempt-1", t0);
    reserve(&mut store, "incremental", "attempt-1", fence, t0, false).unwrap();
    let mut state = pointer(&store);
    assert_eq!(state.schema_version, POINTER_SCHEMA_VERSION_LOADED_AT);
    assert!(state.has_valid_schema_version());
    state.schema_version = POINTER_SCHEMA_VERSION_RECORD_METADATA;
    assert!(!state.has_valid_schema_version());
    // A pointer written before the field has none, and keeps its version.
    let state = pointer(&store);
    let mut older = state.clone();
    older.schema_version = POINTER_SCHEMA_VERSION_RECORD_METADATA;
    for generation in older.metadata_generations.values_mut() {
        generation.reservation.loaded_at = None;
        generation.published_loaded_at = None;
    }
    assert!(older.has_valid_schema_version());
    let item = &older.metadata_generations["items"];
    assert_eq!(
        item.reservation.unit_loaded_at(),
        item.reservation.extracted_at
    );
}

#[cfg(feature = "otel")]
#[test]
fn a_reservation_that_loses_the_pointer_write_counts_a_reserve_conflict() {
    use crate::commit::tests::conflict_metrics::{attached, conflicts};
    let (exporter, provider, _guard) = attached();
    let mut store = MemoryStore::default();
    let fence = claim(&mut store, "run", "attempt", now());
    store.conflict_on_cas = Some(store.cas_calls + 1);
    assert_eq!(
        reserve(&mut store, "run", "attempt", fence, now(), true).unwrap_err(),
        CommitError::ConcurrentModification
    );
    assert_eq!(
        conflicts(&exporter, &provider),
        [("conn".to_owned(), "reserve".to_owned(), 1)]
    );
}
