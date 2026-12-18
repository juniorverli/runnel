//! The commits of a repair, on the in-memory store: the claim, one window's rows and progress in a
//! single swap, the live cursor left alone (R1), the crash cases with exact multiplicities, and
//! abandon.
use super::*;
use crate::commit::ObjectRef;
use crate::commit::tests::*;
use crate::commit::{
    CommitControlPort, REPAIR_YIELD_SCHEMA_VERSION, TerminalStatus, YieldRequest,
    finish_failed_run, read_yield_request, repair_yield_path, wait_for_yield_satisfied,
    write_yield_request, yield_satisfied,
};
use crate::commit::{
    CommitReceipt, CursorCheckpoint, StagedListing, VersionedObject, commit_selected_streams,
    commit_selected_streams_or_release_idle, unreferenced_staging,
};
use chrono::Duration as Days;

const POINTER: &str = "pipelines/conn/commit-pointer.json";
const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);
const LIVE_CURSOR: &str = "2026-09-27";
/// The stream key as the pointer stores it.
const KEY: &str = "[null,\"items\"]";

/// The live cursor's checkpoint, under an identity that is valid state (hex digests).
fn live_checkpoint() -> CursorCheckpoint {
    checkpoint(&"c".repeat(64))
}

fn unbounded() -> Option<std::time::Duration> {
    Some(std::time::Duration::MAX)
}

fn pointer(store: &MemoryStore) -> CommitPointer {
    serde_json::from_slice(&store.objects[POINTER].bytes).unwrap()
}

fn day(offset: i64) -> DateTime<Utc> {
    "2026-03-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap() + Days::days(offset)
}

/// A pipeline whose live run committed one part and the cursor `2026-09-27`.
fn seeded() -> MemoryStore {
    let mut store = MemoryStore::default();
    let (generation, fence) = claim_run(
        &mut store,
        "conn",
        "live",
        "attempt",
        "live-owner",
        now(),
        lease_policy(),
        TIMEOUT,
    )
    .unwrap();
    let mut live = incremental_prepared(
        "live",
        "staging/conn/live/attempt/stream-00000/part-00000.avro",
        Some(live_checkpoint()),
        Some(generation),
        3,
    );
    live.stream = KEY.into();
    commit_selected_streams(&mut store, vec![live], "live-owner", fence, now(), TIMEOUT).unwrap();
    store
}

/// What a repair of days 0 to 3 of March names on that pipeline.
struct World {
    cursor_identity: CursorIdentity,
    output_identity: OutputIdentity,
    key: String,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
}

impl World {
    fn new() -> Self {
        Self {
            cursor_identity: live_checkpoint().identity,
            output_identity: identity("schema", "avro"),
            key: "d".repeat(64),
            from: day(0),
            to: day(3),
        }
    }

    fn target(&self) -> RepairClaimTarget<'_> {
        RepairClaimTarget {
            key: &self.key,
            stream: KEY,
            from: self.from,
            to: self.to,
            dedup: RepairDedup::Replace,
            cursor_identity: &self.cursor_identity,
            output_identity: &self.output_identity,
            live_cursor: LIVE_CURSOR,
            step: "P1D",
        }
    }

    fn request(&self) -> RepairClaimRequest<'_> {
        RepairClaimRequest {
            pipeline_id: "conn",
            attempt_id: "attempt",
            owner: "repair-owner",
            now: now(),
            policy: lease_policy(),
            timeout: TIMEOUT,
            manifest_inputs: test_manifest_inputs(vec![KEY.into()]),
            target: self.target(),
            expected_run_id: None,
        }
    }

    fn claim(&self, store: &mut MemoryStore) -> Result<RepairClaim, CommitError> {
        claim_repair_run(store, &self.request())
    }
}

fn claimed(world: &World, store: &mut MemoryStore) -> (String, u64, String, DateTime<Utc>) {
    match world.claim(store).unwrap() {
        RepairClaim::Claimed {
            fence,
            run_id,
            repair_id,
            done_through,
            ..
        } => (run_id, fence, repair_id, done_through),
        other => panic!("{other:?}"),
    }
}

/// The rows of window `n` (a day), staged under the run that read them.
fn window(run_id: &str, n: u32, records: u64) -> PreparedStream {
    let mut prepared = prepared(
        run_id,
        KEY,
        WriteMode::Append,
        &format!("staging/conn/{run_id}/attempt/stream-00000/part-{n:05}.avro"),
    );
    prepared.source_mode = SourceSyncMode::Incremental;
    prepared.objects[0].records = records;
    prepared
}

fn progress(id: &str, done_through: DateTime<Utc>, windows: u64, rows: u64) -> RepairProgress {
    RepairProgress {
        repair_id: id.into(),
        done_through,
        windows,
        counts: RepairCounts {
            rows_written: rows,
            ..RepairCounts::default()
        },
    }
}

fn commit(
    store: &mut MemoryStore,
    prepared: PreparedStream,
    progress: &RepairProgress,
    fence: u64,
) -> Result<Option<u64>, CommitError> {
    commit_repair_window(
        store,
        prepared,
        progress,
        "repair-owner",
        fence,
        &now,
        &unbounded,
        TIMEOUT,
    )
}

/// End the run that holds the lease: its terminal commit adds no row and no cursor.
fn end_run(store: &mut MemoryStore, run_id: &str, fence: u64) -> CommitReceipt {
    let mut terminal = window(run_id, 0, 0);
    terminal.objects.clear();
    terminal.expected_pointer_generation = Some(store.objects[POINTER].generation);
    commit_selected_streams(store, vec![terminal], "repair-owner", fence, now(), TIMEOUT).unwrap()
}

/// The numbers of the window parts in the view, in order.
fn view_windows(pointer: &CommitPointer) -> Vec<u32> {
    pointer.streams[KEY]
        .objects
        .iter()
        .filter(|object| object.path.contains("/repair-"))
        .map(|object| {
            let name = object.path.rsplit('/').next().unwrap();
            name.trim_start_matches("part-")
                .trim_end_matches(".avro")
                .parse()
                .unwrap()
        })
        .collect()
}

fn cursor_bytes(pointer: &CommitPointer) -> Vec<u8> {
    serde_json::to_vec(&pointer.cursor_states).unwrap()
}

fn entry(pointer: &CommitPointer, id: &str) -> RepairEntry {
    pointer.repairs.as_ref().unwrap().entries[id].clone()
}

#[test]
fn a_claim_creates_the_entry_and_takes_the_lease_in_one_swap() {
    let mut store = seeded();
    let before = pointer(&store);
    let world = World::new();
    let RepairClaim::Claimed {
        generation,
        fence,
        run_id,
        repair_id,
        done_through,
        created,
    } = world.claim(&mut store).unwrap()
    else {
        panic!("claimed")
    };
    assert_eq!(
        (run_id.as_str(), repair_id.as_str(), created),
        ("repair-r1-1", "r1", true)
    );
    assert_eq!(done_through, world.from);
    assert_eq!(store.objects[POINTER].generation, generation);
    let after = pointer(&store);
    assert_eq!(after.schema_version, POINTER_SCHEMA_VERSION_REPAIRS);
    assert_eq!(after.fencing_epoch, before.fencing_epoch + 1);
    let active = after.active_run.as_ref().unwrap();
    assert_eq!(
        (
            active.run_id.as_str(),
            active.repair_id.as_deref(),
            active.fence
        ),
        ("repair-r1-1", Some("r1"), fence)
    );
    let repairs = after.repairs.as_ref().unwrap();
    assert_eq!(repairs.next_sequence, 2);
    let created = &repairs.entries["r1"];
    assert_eq!(created.key, world.key);
    assert_eq!(
        (
            created.status,
            created.done_through,
            created.runs,
            created.windows_committed
        ),
        (RepairStatus::Open, world.from, 1, 0)
    );
    assert_eq!(created.live_cursor_at_creation, LIVE_CURSOR);
    assert_eq!(created.counts, RepairCounts::default());
    // R1: the claim leaves the live cursor and the view as they were.
    assert_eq!(cursor_bytes(&after), cursor_bytes(&before));
    assert_eq!(after.streams, before.streams);
}

#[test]
fn a_claim_that_expects_another_run_id_is_refused_without_a_write() {
    let mut store = seeded();
    let world = World::new();
    let before = store.objects[POINTER].clone();
    let mut request = world.request();
    request.expected_run_id = Some("repair-r2-1");
    assert_eq!(
        claim_repair_run(&mut store, &request),
        Err(CommitError::ConcurrentModification)
    );
    assert_eq!(store.objects[POINTER], before);
    // The ID the pointer derives is the one a caller can name its staging area with.
    request.expected_run_id = Some("repair-r1-1");
    assert!(matches!(
        claim_repair_run(&mut store, &request),
        Ok(RepairClaim::Claimed { .. })
    ));
}

#[test]
fn the_next_run_continues_the_entry_at_its_last_boundary() {
    let mut store = seeded();
    let world = World::new();
    let (run, fence, id, _) = claimed(&world, &mut store);
    commit(
        &mut store,
        window(&run, 1, 2),
        &progress(&id, day(1), 1, 2),
        fence,
    )
    .unwrap();
    end_run(&mut store, &run, fence);
    assert!(pointer(&store).active_run.is_none());
    let RepairClaim::Claimed {
        run_id,
        repair_id,
        done_through,
        created,
        ..
    } = world.claim(&mut store).unwrap()
    else {
        panic!("claimed")
    };
    assert_eq!(
        (run_id.as_str(), repair_id.as_str(), done_through, created),
        ("repair-r1-2", "r1", day(1), false)
    );
    let continued = entry(&pointer(&store), "r1");
    assert_eq!((continued.runs, continued.windows_committed), (2, 1));
    assert_eq!(pointer(&store).repairs.unwrap().next_sequence, 2);
}

#[test]
fn a_complete_repair_is_answered_without_a_claim_or_a_write() {
    let mut store = seeded();
    let world = World::new();
    let (run, fence, id, _) = claimed(&world, &mut store);
    commit(
        &mut store,
        window(&run, 1, 2),
        &progress(&id, day(3), 3, 2),
        fence,
    )
    .unwrap();
    end_run(&mut store, &run, fence);
    assert_eq!(entry(&pointer(&store), "r1").status, RepairStatus::Complete);
    let generation = store.objects[POINTER].generation;
    assert_eq!(
        world.claim(&mut store).unwrap(),
        RepairClaim::Complete { id: "r1".into() }
    );
    assert_eq!(store.objects[POINTER].generation, generation);
}

#[test]
fn a_claim_refuses_an_overlap_a_full_pointer_and_a_pointer_that_moved() {
    // An open repair of another key overlaps.
    let mut store = seeded();
    let other = World {
        key: "e".repeat(64),
        from: day(2),
        to: day(6),
        ..World::new()
    };
    let (run, fence, _, _) = claimed(&other, &mut store);
    end_run(&mut store, &run, fence);
    let world = World::new();
    let before = store.objects[POINTER].clone();
    assert_eq!(world.claim(&mut store), Err(CommitError::RepairOverlap));
    assert_eq!(store.objects[POINTER], before);

    // 64 entries are the most a pointer carries.
    let mut store = seeded();
    let mut full = pointer(&store);
    let mut repairs = Repairs::new();
    for index in 0..MAX_REPAIR_ENTRIES as u64 {
        let id = repair_id(index + 1);
        let mut entry = entry_at(&World::new(), &id, &format!("{index:064x}"));
        entry.from = day(10 + 3 * index as i64);
        entry.to = entry.from + Days::days(2);
        entry.done_through = entry.from + Days::days(1);
        repairs.entries.insert(id, entry);
    }
    repairs.next_sequence = MAX_REPAIR_ENTRIES as u64 + 1;
    full.repairs = Some(repairs);
    full.schema_version = POINTER_SCHEMA_VERSION_REPAIRS;
    store.objects.get_mut(POINTER).unwrap().bytes = serde_json::to_vec(&full).unwrap();
    assert_eq!(world.claim(&mut store), Err(CommitError::RepairLimit));

    // A live cursor the resolution did not judge, and a view under another identity.
    let mut store = seeded();
    let moved = World::new();
    let mut request = moved.request();
    request.target.live_cursor = "2026-09-28";
    let before = store.objects[POINTER].clone();
    assert_eq!(
        claim_repair_run(&mut store, &request),
        Err(CommitError::ConcurrentModification)
    );
    let other_output = identity("another-schema", "avro");
    let mut request = moved.request();
    request.target.output_identity = &other_output;
    assert_eq!(
        claim_repair_run(&mut store, &request),
        Err(CommitError::AppendIdentityMismatch)
    );
    assert_eq!(store.objects[POINTER], before);
}

/// A valid open entry for tests that build pointers by hand.
fn entry_at(world: &World, id: &str, key: &str) -> RepairEntry {
    RepairEntry {
        schema_version: REPAIR_ENTRY_SCHEMA_VERSION,
        id: id.into(),
        key: key.into(),
        stream: KEY.into(),
        from: world.from,
        to: world.to,
        dedup: RepairDedup::Replace,
        cursor_identity: world.cursor_identity.clone(),
        output_identity: world.output_identity.clone(),
        live_cursor_at_creation: LIVE_CURSOR.into(),
        status: RepairStatus::Open,
        done_through: world.from + Days::days(1),
        windows_committed: 1,
        last_step: "P1D".into(),
        counts: RepairCounts::default(),
        runs: 1,
        created_at: now(),
        updated_at: now(),
        completed_at: None,
    }
}

#[test]
fn a_claim_refuses_a_pipeline_a_run_holds() {
    let mut store = seeded();
    let world = World::new();
    claimed(&world, &mut store);
    let held = store.objects[POINTER].clone();
    let other = World {
        key: "e".repeat(64),
        from: day(10),
        to: day(12),
        ..World::new()
    };
    assert_eq!(other.claim(&mut store), Err(CommitError::LeaseAlreadyHeld));
    assert_eq!(store.objects[POINTER], held);
    // The same repair, while its own run holds the lease, is refused the same way.
    assert_eq!(world.claim(&mut store), Err(CommitError::LeaseAlreadyHeld));
}

#[test]
fn a_window_commits_its_rows_and_its_progress_in_one_swap_and_leaves_the_live_cursor_alone() {
    let mut store = seeded();
    let world = World::new();
    let (run, fence, id, _) = claimed(&world, &mut store);
    let before = pointer(&store);
    let generation = commit(
        &mut store,
        window(&run, 1, 2),
        &progress(&id, day(1), 1, 2),
        fence,
    )
    .unwrap()
    .unwrap();
    assert_eq!(store.objects[POINTER].generation, generation);
    let after = pointer(&store);
    assert_eq!(cursor_bytes(&after), cursor_bytes(&before), "R1");
    assert_eq!(after.streams[KEY].objects.len(), 2);
    assert_eq!(view_windows(&after), [1]);
    let moved = entry(&after, "r1");
    assert_eq!(
        (
            moved.done_through,
            moved.windows_committed,
            moved.counts.rows_written,
            moved.status
        ),
        (day(1), 1, 2, RepairStatus::Open)
    );
    let committed = after.history.last().unwrap();
    assert_eq!(committed.repair_id.as_deref(), Some("r1"));
    assert_eq!(committed.run_id, run);
    // The run still holds the lease, owner and fence.
    let active = after.active_run.as_ref().unwrap();
    assert_eq!(
        (active.owner.as_str(), active.fence),
        ("repair-owner", fence)
    );
}

#[test]
fn quiet_windows_are_recorded_by_a_progress_only_swap() {
    let mut store = seeded();
    let world = World::new();
    let (run, fence, id, _) = claimed(&world, &mut store);
    let before = pointer(&store);
    let mut quiet = window(&run, 1, 0);
    quiet.objects.clear();
    commit(
        &mut store,
        quiet.clone(),
        &progress(&id, day(2), 2, 0),
        fence,
    )
    .unwrap()
    .unwrap();
    let after = pointer(&store);
    assert_eq!(after.streams, before.streams, "no object, no view change");
    assert_eq!(after.history, before.history, "no row, no history entry");
    let moved = entry(&after, "r1");
    assert_eq!((moved.done_through, moved.windows_committed), (day(2), 2));
    assert_eq!(cursor_bytes(&after), cursor_bytes(&before));
    // Nothing to record is not written.
    let generation = store.objects[POINTER].generation;
    assert_eq!(
        commit(&mut store, quiet, &progress(&id, day(2), 0, 0), fence),
        Ok(None)
    );
    assert_eq!(store.objects[POINTER].generation, generation);
}

#[test]
fn the_last_window_completes_the_entry_in_its_own_swap() {
    let mut store = seeded();
    let world = World::new();
    let (run, fence, id, _) = claimed(&world, &mut store);
    commit(
        &mut store,
        window(&run, 3, 1),
        &progress(&id, day(3), 3, 1),
        fence,
    )
    .unwrap();
    let done = entry(&pointer(&store), "r1");
    assert_eq!(done.status, RepairStatus::Complete);
    assert_eq!(
        (done.done_through, done.completed_at),
        (day(3), Some(now()))
    );
    // The run's terminal commit adds nothing to it.
    end_run(&mut store, &run, fence);
    let ended = pointer(&store);
    assert!(ended.active_run.is_none());
    assert_eq!(entry(&ended, "r1"), done);
    assert_eq!(view_windows(&ended), [3]);
}

#[test]
fn the_live_cursor_a_claim_records_is_a_text_as_it_is_and_a_map_as_its_digest() {
    use serde_json::json;
    assert_eq!(live_cursor_text(&json!("2026-05-01")), "2026-05-01");
    let one = live_cursor_text(&json!({"x": "2026-05-01", "y": "2026-04-01"}));
    let same = live_cursor_text(&json!({"y": "2026-04-01", "x": "2026-05-01"}));
    let moved = live_cursor_text(&json!({"x": "2026-05-02", "y": "2026-04-01"}));
    assert_eq!(one.len(), 64);
    assert_eq!(one, same, "the order of the keys is not the cursor's");
    assert_ne!(one, moved, "a partition that moved is a cursor that moved");
}

#[test]
fn a_window_commit_refuses_what_would_break_the_rules() {
    let mut store = seeded();
    let world = World::new();
    let (run, fence, id, _) = claimed(&world, &mut store);
    let held = store.objects[POINTER].clone();
    // A cursor checkpoint would move the live cursor (R1).
    let mut with_cursor = window(&run, 1, 2);
    with_cursor.cursor_checkpoint = Some(live_checkpoint());
    // A full refresh, an overwrite and a deduplicated append are not repair windows.
    let mut full_refresh = window(&run, 1, 2);
    full_refresh.source_mode = SourceSyncMode::FullRefresh;
    let mut overwrite = window(&run, 1, 2);
    overwrite.mode = WriteMode::Overwrite;
    for prepared in [with_cursor, full_refresh, overwrite] {
        assert_eq!(
            commit(&mut store, prepared, &progress(&id, day(1), 1, 2), fence),
            Err(CommitError::InvalidPreparedOutput)
        );
    }
    // Progress backwards or past the range, and progress of another repair.
    commit(
        &mut store,
        window(&run, 1, 2),
        &progress(&id, day(2), 2, 2),
        fence,
    )
    .unwrap();
    let held_after = store.objects[POINTER].clone();
    assert_eq!(
        commit(
            &mut store,
            window(&run, 2, 1),
            &progress(&id, day(1), 1, 1),
            fence
        ),
        Err(CommitError::InvalidPreparedOutput)
    );
    assert_eq!(
        commit(
            &mut store,
            window(&run, 2, 1),
            &progress(&id, day(4), 1, 1),
            fence
        ),
        Err(CommitError::InvalidPreparedOutput)
    );
    assert_eq!(
        commit(
            &mut store,
            window(&run, 2, 1),
            &progress("r9", day(3), 1, 1),
            fence
        ),
        Err(CommitError::FencedOwner)
    );
    assert_eq!(store.objects[POINTER], held_after);
    assert_ne!(held, held_after);
    // A takeover fences the run out.
    assert_eq!(
        commit(
            &mut store,
            window(&run, 2, 1),
            &progress(&id, day(3), 3, 1),
            fence + 1
        ),
        Err(CommitError::FencedOwner)
    );
}

#[test]
fn the_terminal_commit_of_a_repair_run_takes_no_row_and_no_cursor() {
    let mut store = seeded();
    let world = World::new();
    let (run, fence, _, _) = claimed(&world, &mut store);
    let held = store.objects[POINTER].clone();
    let generation = Some(store.objects[POINTER].generation);
    let mut with_rows = window(&run, 1, 2);
    with_rows.expected_pointer_generation = generation;
    let mut with_cursor = window(&run, 1, 2);
    with_cursor.objects.clear();
    with_cursor.cursor_checkpoint = Some(live_checkpoint());
    with_cursor.expected_pointer_generation = generation;
    let mut full_refresh = window(&run, 1, 2);
    full_refresh.source_mode = SourceSyncMode::FullRefresh;
    full_refresh.expected_pointer_generation = generation;
    for prepared in [with_rows, with_cursor, full_refresh] {
        assert_eq!(
            commit_selected_streams(
                &mut store,
                vec![prepared],
                "repair-owner",
                fence,
                now(),
                TIMEOUT
            )
            .map(|_| ()),
            Err(CommitError::InvalidPreparedOutput)
        );
        assert_eq!(store.objects[POINTER], held);
    }
}

#[test]
fn a_run_that_committed_no_window_releases_the_pipeline_with_no_terminal_record() {
    let mut store = seeded();
    let world = World::new();
    let (run, fence, _, _) = claimed(&world, &mut store);
    let mut terminal = window(&run, 0, 0);
    terminal.objects.clear();
    terminal.expected_pointer_generation = Some(store.objects[POINTER].generation);
    let receipt = commit_selected_streams_or_release_idle(
        &mut store,
        vec![terminal],
        "repair-owner",
        fence,
        &now,
        TIMEOUT,
        || false,
        None,
        None,
        Default::default(),
    )
    .unwrap();
    assert!(
        receipt.idle.is_some(),
        "an idle repair run leaves no record"
    );
    let after = pointer(&store);
    assert!(after.active_run.is_none());
    assert_eq!(entry(&after, "r1").windows_committed, 0);
    assert_eq!(after.terminal_outcomes.len(), 1, "only the live run's");
}

/// One window of the crash table: what stops the commit of window 2.
#[derive(Clone, Copy, Debug)]
enum Stop {
    /// The swap does not apply: another writer's conflict, twice.
    SwapRefused,
    /// The swap applies and its answer is lost, and the read that would settle it fails.
    AnswerLost,
    /// The swap applies and its answer is lost, but the read settles it.
    AnswerLostAndSettled,
    /// The run is cancelled between staging and the swap.
    Cancelled,
    /// The lease ends while the window was read.
    LeaseLost,
}

/// Window 2 of a three-window repair stops as `stop` says; recovery ends the attempt; the next run
/// of the same repair finishes. Returns the final pointer and the number of window 2 in the view.
fn crash_table_case(stop: Stop) -> (MemoryStore, CommitPointer) {
    let mut store = seeded();
    store.collects = true;
    let world = World::new();
    let (run, fence, id, _) = claimed(&world, &mut store);
    commit(
        &mut store,
        window(&run, 1, 2),
        &progress(&id, day(1), 1, 2),
        fence,
    )
    .unwrap();
    let start = pointer(&store);
    let lease_deadline = start.active_run.as_ref().unwrap().lease_deadline;
    let failed_part = format!("staging/conn/{run}/attempt/stream-00000/part-00002.avro");
    store.objects.insert(
        failed_part.clone(),
        VersionedObject {
            bytes: vec![2],
            generation: 1,
        },
    );
    store
        .written_at
        .insert(failed_part.clone(), now() - Days::hours(48));
    let window_2 = || (window(&run, 2, 2), progress(&id, day(2), 1, 2));
    let (prepared, moved) = window_2();
    let result = match stop {
        Stop::SwapRefused => {
            store.conflict_on_cas_twice = Some(store.cas_calls + 1);
            commit(&mut store, prepared, &moved, fence)
        }
        Stop::AnswerLost => {
            store.lose_cas_response_on = Some(store.cas_calls + 1);
            store.fail_read_after_lost_cas = true;
            commit(&mut store, prepared, &moved, fence)
        }
        Stop::AnswerLostAndSettled => {
            store.lose_cas_response_on = Some(store.cas_calls + 1);
            commit(&mut store, prepared, &moved, fence)
        }
        Stop::Cancelled => commit_repair_window(
            &mut store,
            prepared,
            &moved,
            "repair-owner",
            fence,
            &now,
            &|| None,
            TIMEOUT,
        ),
        Stop::LeaseLost => {
            let calls = std::cell::Cell::new(0);
            let clock = || {
                calls.set(calls.get() + 1);
                if calls.get() < 3 {
                    now()
                } else {
                    lease_deadline
                }
            };
            commit_repair_window(
                &mut store,
                prepared,
                &moved,
                "repair-owner",
                fence,
                &clock,
                &unbounded,
                TIMEOUT,
            )
        }
    };
    let landed = matches!(stop, Stop::AnswerLost | Stop::AnswerLostAndSettled);
    let after = pointer(&store);
    // R1 at every step: the live cursor is byte-identical to what it was before the repair.
    assert_eq!(cursor_bytes(&after), cursor_bytes(&start), "{stop:?}");
    match stop {
        Stop::AnswerLostAndSettled => {
            assert!(matches!(result, Ok(Some(_))), "{stop:?}: {result:?}")
        }
        Stop::AnswerLost => assert!(result.is_err(), "{stop:?}: {result:?}"),
        Stop::SwapRefused => assert_eq!(result, Err(CommitError::ConcurrentModification)),
        Stop::Cancelled => assert_eq!(result, Err(CommitError::Cancelled)),
        Stop::LeaseLost => assert_eq!(result, Err(CommitError::LeaseExpired)),
    }
    let at_stop = entry(&after, "r1");
    if landed {
        // Applied: window 2 is in the view once and the progress moved with it.
        assert_eq!(
            (at_stop.done_through, view_windows(&after)),
            (day(2), vec![1, 2]),
            "{stop:?}"
        );
    } else {
        // Not applied: window 2 is not in the view, `done_through` is its start, and its staged
        // object is unreferenced.
        assert_eq!(
            (at_stop.done_through, view_windows(&after)),
            (day(1), vec![1]),
            "{stop:?}"
        );
    }

    // Recovery ends the attempt (its lease is gone); the next run of the same repair continues.
    let mut recovered = after.clone();
    recovered.active_run = None;
    store.objects.get_mut(POINTER).unwrap().bytes = serde_json::to_vec(&recovered).unwrap();
    let RepairClaim::Claimed {
        run_id,
        fence,
        done_through,
        created,
        ..
    } = world.claim(&mut store).unwrap()
    else {
        panic!("{stop:?}: claimed")
    };
    assert_eq!(run_id, "repair-r1-2");
    assert!(!created);
    assert_eq!(
        done_through,
        if landed { day(2) } else { day(1) },
        "{stop:?}"
    );
    let mut position = done_through;
    while position < day(3) {
        let n = u32::try_from((position - day(0)).num_days()).unwrap() + 1;
        let end = position + Days::days(1);
        commit(
            &mut store,
            window(&run_id, n, 2),
            &progress("r1", end, 1, 2),
            fence,
        )
        .unwrap();
        position = end;
    }
    end_run(&mut store, &run_id, fence);
    let done = pointer(&store);
    assert_eq!(cursor_bytes(&done), cursor_bytes(&start), "{stop:?}");
    (store, done)
}

#[test]
fn every_crash_case_ends_with_each_window_in_the_view_once_and_the_live_cursor_untouched() {
    for stop in [
        Stop::SwapRefused,
        Stop::AnswerLost,
        Stop::AnswerLostAndSettled,
        Stop::Cancelled,
        Stop::LeaseLost,
    ] {
        let (_, done) = crash_table_case(stop);
        // Each row of each window is in the committed view once: windows 1, 2 and 3, each once.
        assert_eq!(view_windows(&done), [1, 2, 3], "{stop:?}");
        let finished = entry(&done, "r1");
        assert_eq!(finished.status, RepairStatus::Complete, "{stop:?}");
        assert_eq!(finished.done_through, day(3));
        assert_eq!(
            finished.counts.rows_written, 6,
            "{stop:?}: three windows of two rows"
        );
        assert_eq!(finished.runs, 2);
        assert_eq!(finished.windows_committed, 3);
    }
}

#[test]
fn the_staged_objects_of_a_window_that_did_not_land_are_garbage_after_the_minimum_age() {
    for stop in [Stop::SwapRefused, Stop::Cancelled, Stop::LeaseLost] {
        let (mut store, done) = crash_table_case(stop);
        let failed_part =
            "staging/conn/repair-r1-1/attempt/stream-00000/part-00002.avro".to_owned();
        let listed = vec![StagedListing {
            path: failed_part.clone(),
            generation: 1,
            updated_at: now() - Days::hours(48),
            bytes: 1,
        }];
        let garbage = unreferenced_staging(
            &mut store,
            "conn",
            &listed,
            now(),
            std::time::Duration::from_secs(3600),
            TIMEOUT,
        )
        .unwrap();
        assert_eq!(
            garbage
                .iter()
                .map(|part| part.path.as_str())
                .collect::<Vec<_>>(),
            [failed_part.as_str()],
            "{stop:?}"
        );
        // The rows that landed are referenced, and collection never selects them.
        assert!(
            done.streams[KEY]
                .objects
                .iter()
                .all(|object| object.path != failed_part),
            "{stop:?}"
        );
    }
}

#[test]
fn a_window_that_landed_is_not_garbage() {
    let (mut store, done) = crash_table_case(Stop::AnswerLostAndSettled);
    let landed = "staging/conn/repair-r1-1/attempt/stream-00000/part-00002.avro".to_owned();
    assert!(
        done.streams[KEY]
            .objects
            .iter()
            .any(|object| object.path == landed)
    );
    let listed = vec![StagedListing {
        path: landed,
        generation: 1,
        updated_at: now() - Days::hours(48),
        bytes: 1,
    }];
    let garbage = unreferenced_staging(
        &mut store,
        "conn",
        &listed,
        now(),
        std::time::Duration::from_secs(3600),
        TIMEOUT,
    )
    .unwrap();
    assert!(garbage.is_empty());
}

#[test]
fn abandon_removes_an_open_repair_and_keeps_its_rows_and_its_counter() {
    let mut store = seeded();
    let world = World::new();
    let (run, fence, id, _) = claimed(&world, &mut store);
    commit(
        &mut store,
        window(&run, 1, 2),
        &progress(&id, day(1), 1, 2),
        fence,
    )
    .unwrap();
    end_run(&mut store, &run, fence);
    let before = pointer(&store);
    let generation = abandon_repair(&mut store, "conn", "r1", TIMEOUT).unwrap();
    assert_eq!(store.objects[POINTER].generation, generation);
    let after = pointer(&store);
    let repairs = after.repairs.as_ref().unwrap();
    assert!(repairs.entries.is_empty());
    assert_eq!(repairs.next_sequence, 2, "the identifier is never reused");
    assert_eq!(after.streams, before.streams, "the rows stay");
    assert_eq!(cursor_bytes(&after), cursor_bytes(&before));
    assert_eq!(after.schema_version, POINTER_SCHEMA_VERSION_REPAIRS);
    // The same command starts a new repair with a new ID.
    let RepairClaim::Claimed {
        run_id,
        repair_id,
        created,
        done_through,
        ..
    } = world.claim(&mut store).unwrap()
    else {
        panic!("claimed")
    };
    assert_eq!(
        (run_id.as_str(), repair_id.as_str(), created, done_through),
        ("repair-r2-1", "r2", true, world.from)
    );
}

#[test]
fn abandon_refuses_an_unknown_repair_and_one_a_run_holds() {
    let mut store = seeded();
    assert_eq!(
        abandon_repair(&mut store, "conn", "r1", TIMEOUT),
        Err(CommitError::RepairNotFound)
    );
    let world = World::new();
    let (run, fence, _, _) = claimed(&world, &mut store);
    end_run(&mut store, &run, fence);
    let second = World {
        key: "e".repeat(64),
        from: day(10),
        to: day(12),
        ..World::new()
    };
    claimed(&second, &mut store);
    let held = store.objects[POINTER].clone();
    // r2's run holds the lease: r2 is running, and r1 cannot be changed while the pipeline is
    // active.
    assert_eq!(
        abandon_repair(&mut store, "conn", "r2", TIMEOUT),
        Err(CommitError::RepairRunning)
    );
    assert_eq!(
        abandon_repair(&mut store, "conn", "r1", TIMEOUT),
        Err(CommitError::LeaseAlreadyHeld)
    );
    assert_eq!(
        abandon_repair(&mut store, "conn", "r9", TIMEOUT),
        Err(CommitError::RepairNotFound)
    );
    assert_eq!(store.objects[POINTER], held);
}

#[test]
fn the_codes_of_the_repair_errors_are_registered() {
    for error in [
        CommitError::RepairLimit,
        CommitError::RepairOverlap,
        CommitError::RepairNotFound,
        CommitError::RepairRunning,
    ] {
        assert!(
            crate::diagnostic_registry::lookup(error.code()).is_some(),
            "{} is not registered",
            error.code()
        );
        assert_eq!(error.to_string(), error.code());
    }
}

// ---- The yield request (L-19) ----

fn yield_request(store: &mut MemoryStore) -> Option<YieldRequest> {
    read_yield_request(store, "conn", TIMEOUT).unwrap()
}

#[test]
fn a_live_claim_that_meets_a_repair_leaves_a_yield_request_and_is_refused() {
    let world = World::new();
    let mut store = seeded();
    let (_, _, repair_id, _) = claimed(&world, &mut store);
    let held = store.objects[POINTER].clone();
    let later = now() + Days::seconds(10);
    let refused = claim_run(
        &mut store,
        "conn",
        "live-2",
        "attempt-2",
        "live-owner",
        later,
        lease_policy(),
        TIMEOUT,
    );
    assert!(matches!(refused, Err(CommitError::LeaseAlreadyHeld)));
    let request = yield_request(&mut store).expect("the live claim asked");
    assert_eq!(
        (request.repair_id.as_str(), request.requested_at),
        (repair_id.as_str(), later)
    );
    // The holder's pointer is as it was: the request lies outside it, so the holder's next window
    // commit swaps on the generation it read.
    assert_eq!(store.objects[POINTER].bytes, held.bytes);
    assert_eq!(store.objects[POINTER].generation, held.generation);
    // A second ask replaces the first.
    let again = later + Days::seconds(10);
    let _ = claim_run(
        &mut store,
        "conn",
        "live-3",
        "attempt-3",
        "live-owner",
        again,
        lease_policy(),
        TIMEOUT,
    );
    assert_eq!(yield_request(&mut store).unwrap().requested_at, again);
}

#[test]
fn a_claim_that_meets_a_live_run_or_an_expired_repair_leaves_no_request() {
    let mut store = seeded();
    claim_run(
        &mut store,
        "conn",
        "live-2",
        "attempt-2",
        "live-owner",
        now(),
        lease_policy(),
        TIMEOUT,
    )
    .unwrap();
    let refused = claim_run(
        &mut store,
        "conn",
        "live-3",
        "attempt-3",
        "other",
        now(),
        lease_policy(),
        TIMEOUT,
    );
    assert!(matches!(refused, Err(CommitError::LeaseAlreadyHeld)));
    assert_eq!(yield_request(&mut store), None);
    // A repair whose lease ran out is not asked to yield: the claim meets an expired lease.
    let world = World::new();
    let mut store = seeded();
    claimed(&world, &mut store);
    let far = now() + Days::days(1);
    let refused = claim_run(
        &mut store,
        "conn",
        "live-2",
        "attempt-2",
        "live-owner",
        far,
        lease_policy(),
        TIMEOUT,
    );
    assert!(matches!(refused, Err(CommitError::LeaseExpired)));
    assert_eq!(yield_request(&mut store), None);
    // A repair that meets a repair leaves none either.
    let mut store = seeded();
    claimed(&world, &mut store);
    let _ = world.claim(&mut store);
    assert_eq!(yield_request(&mut store), None);
}

#[test]
fn an_unreadable_request_holds_no_repair_back() {
    let mut store = seeded();
    store
        .create_immutable(&repair_yield_path("conn"), b"not json".to_vec(), TIMEOUT)
        .unwrap();
    assert_eq!(yield_request(&mut store), None);
}

#[test]
fn a_request_is_satisfied_by_a_live_run_that_holds_the_lease_and_started_after_it() {
    let world = World::new();
    let mut store = seeded();
    let (run_id, fence, _, _) = claimed(&world, &mut store);
    end_run(&mut store, &run_id, fence);
    let request = |at| YieldRequest {
        schema_version: REPAIR_YIELD_SCHEMA_VERSION,
        pipeline_id: "conn".into(),
        repair_id: "r1".into(),
        requested_at: at,
    };
    let asked = now() + Days::seconds(1);
    // Nothing started since: the repair's own outcome never counts, so the request waits.
    let snapshot = pointer(&store);
    assert!(!yield_satisfied(
        &mut store,
        "conn",
        &snapshot,
        &request(asked),
        TIMEOUT
    ));
    // A live run that holds the lease now, created after the request, satisfies it.
    claim_run(
        &mut store,
        "conn",
        "live-2",
        "attempt-2",
        "live-owner",
        now() + Days::seconds(2),
        lease_policy(),
        TIMEOUT,
    )
    .unwrap();
    let snapshot = pointer(&store);
    assert!(yield_satisfied(
        &mut store,
        "conn",
        &snapshot,
        &request(asked),
        TIMEOUT
    ));
    // One created before the request does not.
    assert!(!yield_satisfied(
        &mut store,
        "conn",
        &snapshot,
        &request(now() + Days::seconds(3)),
        TIMEOUT
    ));
}

#[test]
fn a_request_is_satisfied_by_the_outcome_of_a_live_run_that_has_ended() {
    let world = World::new();
    let mut store = seeded();
    let (run_id, fence, _, _) = claimed(&world, &mut store);
    end_run(&mut store, &run_id, fence);
    let (_, live_fence) = claim_run(
        &mut store,
        "conn",
        "live-2",
        "attempt-2",
        "live-owner",
        now() + Days::seconds(2),
        lease_policy(),
        TIMEOUT,
    )
    .unwrap();
    finish_failed_run(
        &mut store,
        "conn",
        "live-2",
        "attempt-2",
        "live-owner",
        live_fence,
        now() + Days::seconds(3),
        TerminalStatus::Failed,
        Some("execution_failed"),
        TIMEOUT,
    )
    .unwrap();
    let snapshot = pointer(&store);
    assert!(snapshot.active_run.is_none());
    let request = |at| YieldRequest {
        schema_version: REPAIR_YIELD_SCHEMA_VERSION,
        pipeline_id: "conn".into(),
        repair_id: "r1".into(),
        requested_at: at,
    };
    // The newest run that is not a repair was created two seconds after the base instant.
    assert!(yield_satisfied(
        &mut store,
        "conn",
        &snapshot,
        &request(now() + Days::seconds(1)),
        TIMEOUT
    ));
    assert!(!yield_satisfied(
        &mut store,
        "conn",
        &snapshot,
        &request(now() + Days::seconds(4)),
        TIMEOUT
    ));
}

#[test]
fn the_wait_ends_when_the_request_is_satisfied_at_its_deadline_or_when_cancelled() {
    let world = World::new();
    let mut store = seeded();
    let poll = std::time::Duration::from_secs(2);
    let deadline = std::time::Duration::from_secs(10);
    let run = |store: &mut MemoryStore, cancelled_after: Option<u32>| {
        let clock = std::cell::Cell::new(std::time::Duration::ZERO);
        let sleeps = std::cell::Cell::new(0u32);
        let ended = wait_for_yield_satisfied(
            store,
            "conn",
            TIMEOUT,
            deadline,
            poll,
            &mut || clock.get(),
            &mut |wait| {
                sleeps.set(sleeps.get() + 1);
                clock.set(clock.get() + wait);
            },
            &|| cancelled_after.is_some_and(|after| sleeps.get() >= after),
        )
        .unwrap();
        (ended, sleeps.get())
    };
    // No request: nothing to wait for.
    assert_eq!(run(&mut store, None), (true, 0));
    // A request no run has answered: the wait polls until one deadline has passed.
    let (_, _, repair_id, _) = claimed(&world, &mut store);
    write_yield_request(
        &mut store,
        "conn",
        &repair_id,
        now() + Days::days(1),
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(run(&mut store, None), (false, 5));
    // A cancelled chain stops waiting at once.
    assert_eq!(run(&mut store, Some(1)), (false, 1));
}

use crate::commit::{
    OrphanParts, SettledSuperseded, SupersededRecord, commit_repair_replacement,
    repair_superseded_path, settle_superseded, write_superseded,
};

/// The window of day `n` as a replacement: the view becomes `kept` followed by the window's parts.
fn replace_commit(
    store: &mut MemoryStore,
    prepared: PreparedStream,
    kept: &[ObjectRef],
    progress: &RepairProgress,
    fence: u64,
) -> Result<Option<u64>, CommitError> {
    commit_repair_replacement(
        store,
        prepared,
        kept,
        progress,
        "repair-owner",
        fence,
        &now,
        &unbounded,
        TIMEOUT,
    )
}

/// A repair whose first window was committed as an append, so the view holds the live part and the
/// window's part 1. Both exist in the store, as written objects do, and the store collects objects.
fn repaired_once() -> (MemoryStore, String, u64, String, ObjectRef, ObjectRef) {
    let mut store = seeded();
    store.collects = true;
    let world = World::new();
    let (run, fence, id, _) = claimed(&world, &mut store);
    commit(
        &mut store,
        window(&run, 1, 2),
        &progress(&id, day(1), 1, 2),
        fence,
    )
    .unwrap();
    let view = pointer(&store);
    let (live, first) = (
        view.streams[KEY].objects[0].clone(),
        view.streams[KEY].objects[1].clone(),
    );
    for object in [&live, &first] {
        store.objects.insert(
            object.path.clone(),
            VersionedObject {
                bytes: vec![1],
                generation: object.generation,
            },
        );
    }
    (store, run, fence, id, live, first)
}

#[test]
fn a_replacement_swaps_the_view_in_one_commit_and_deletes_nothing() {
    let (mut store, run, fence, id, live, first) = repaired_once();
    let before = pointer(&store);
    // Window 2 supersedes part 1 and keeps the live part: the view is the kept part and the new one.
    // The progress adds one window, so the entry holds two.
    let generation = replace_commit(
        &mut store,
        window(&run, 2, 3),
        std::slice::from_ref(&live),
        &progress(&id, day(2), 1, 3),
        fence,
    )
    .unwrap()
    .unwrap();
    assert_eq!(store.objects[POINTER].generation, generation);
    let after = pointer(&store);
    let paths = after.streams[KEY]
        .objects
        .iter()
        .map(|object| object.path.as_str())
        .collect::<Vec<_>>();
    assert_eq!(paths.len(), 2);
    assert_eq!(paths[0], live.path);
    assert!(paths[1].ends_with("part-00002.avro"), "{paths:?}");
    assert!(!paths.contains(&first.path.as_str()));
    // R1: the live cursor is what it was; the entry moved with the swap.
    assert_eq!(cursor_bytes(&after), cursor_bytes(&before));
    assert_eq!(entry(&after, "r1").windows_committed, 2);
    // The swap deletes nothing: the superseded part is still in the store.
    assert!(store.deleted.is_empty());
    assert!(store.objects.contains_key(&first.path));
}

#[test]
fn a_replacement_refuses_a_kept_object_that_is_no_staged_part_of_the_pipeline() {
    let (mut store, run, fence, id, _, _) = repaired_once();
    let before = store.objects[POINTER].clone();
    let stranger = object("elsewhere/part-00000.avro", 9);
    assert!(
        replace_commit(
            &mut store,
            window(&run, 2, 3),
            &[stranger],
            &progress(&id, day(2), 2, 5),
            fence,
        )
        .is_err()
    );
    assert_eq!(
        store.objects[POINTER], before,
        "a refused swap writes nothing"
    );
}

#[test]
fn the_record_names_what_the_swap_removes_and_the_settle_deletes_only_what_left_the_view() {
    let (mut store, run, fence, id, live, first) = repaired_once();
    // The record names part 1, which the swap removes, and the live part, which it keeps.
    write_superseded(
        &mut store,
        "conn",
        &id,
        KEY,
        &[first.clone(), live.clone()],
        TIMEOUT,
    )
    .unwrap();
    replace_commit(
        &mut store,
        window(&run, 2, 3),
        std::slice::from_ref(&live),
        &progress(&id, day(2), 2, 5),
        fence,
    )
    .unwrap();
    let settled = settle_superseded(&mut store, "conn", TIMEOUT).unwrap();
    assert_eq!(
        settled,
        SettledSuperseded {
            deleted: 1,
            already_gone: 0,
            still_in_view: 1
        }
    );
    assert_eq!(store.deleted, std::slice::from_ref(&first.path));
    assert!(store.objects.contains_key(&live.path));
    let record: SupersededRecord =
        serde_json::from_slice(&store.objects[&repair_superseded_path("conn")].bytes).unwrap();
    assert!(record.objects.is_empty(), "the record is emptied");
    // A second settle finds nothing to do.
    assert_eq!(
        settle_superseded(&mut store, "conn", TIMEOUT).unwrap(),
        SettledSuperseded::default()
    );
}

#[test]
fn a_swap_that_never_landed_loses_nothing() {
    let (mut store, _, _, id, live, first) = repaired_once();
    // The record was written and the process died before the swap: both parts are in the view.
    write_superseded(
        &mut store,
        "conn",
        &id,
        KEY,
        &[first.clone(), live.clone()],
        TIMEOUT,
    )
    .unwrap();
    let settled = settle_superseded(&mut store, "conn", TIMEOUT).unwrap();
    assert_eq!((settled.deleted, settled.still_in_view), (0, 2));
    assert!(store.deleted.is_empty());
    assert!(store.objects.contains_key(&first.path));
}

#[test]
fn a_delete_that_fails_leaves_the_record_for_the_next_settle() {
    let (mut store, run, fence, id, live, first) = repaired_once();
    write_superseded(
        &mut store,
        "conn",
        &id,
        KEY,
        std::slice::from_ref(&first),
        TIMEOUT,
    )
    .unwrap();
    replace_commit(
        &mut store,
        window(&run, 2, 3),
        std::slice::from_ref(&live),
        &progress(&id, day(2), 2, 5),
        fence,
    )
    .unwrap();
    store.fail_delete_of.insert(first.path.clone());
    assert_eq!(
        settle_superseded(&mut store, "conn", TIMEOUT),
        Err(CommitError::StoreFailure)
    );
    let record: SupersededRecord =
        serde_json::from_slice(&store.objects[&repair_superseded_path("conn")].bytes).unwrap();
    assert_eq!(
        record.objects,
        std::slice::from_ref(&first),
        "the record keeps it"
    );
    assert!(store.objects.contains_key(&first.path));
    // The store answers again: the next settle deletes it and empties the record.
    store.fail_delete_of.clear();
    assert_eq!(
        settle_superseded(&mut store, "conn", TIMEOUT)
            .unwrap()
            .deleted,
        1
    );
    assert!(!store.objects.contains_key(&first.path));
}

#[test]
fn a_record_that_a_second_window_adds_to_keeps_what_the_first_left() {
    let (mut store, _, _, id, live, first) = repaired_once();
    write_superseded(
        &mut store,
        "conn",
        &id,
        KEY,
        std::slice::from_ref(&first),
        TIMEOUT,
    )
    .unwrap();
    write_superseded(
        &mut store,
        "conn",
        &id,
        KEY,
        std::slice::from_ref(&live),
        TIMEOUT,
    )
    .unwrap();
    let record: SupersededRecord =
        serde_json::from_slice(&store.objects[&repair_superseded_path("conn")].bytes).unwrap();
    let paths = record
        .objects
        .iter()
        .map(|object| object.path.as_str())
        .collect::<Vec<_>>();
    assert_eq!(paths.len(), 2);
    assert!(paths.contains(&first.path.as_str()) && paths.contains(&live.path.as_str()));
}

#[test]
fn abandon_deletes_the_objects_a_crashed_window_superseded() {
    let (mut store, run, fence, id, live, first) = repaired_once();
    write_superseded(
        &mut store,
        "conn",
        &id,
        KEY,
        std::slice::from_ref(&first),
        TIMEOUT,
    )
    .unwrap();
    replace_commit(
        &mut store,
        window(&run, 2, 3),
        std::slice::from_ref(&live),
        &progress(&id, day(2), 2, 5),
        fence,
    )
    .unwrap();
    // The process died before the delete: its run ended and the repair is open.
    end_run(&mut store, &run, fence);
    abandon_repair(&mut store, "conn", &id, TIMEOUT).unwrap();
    assert_eq!(store.deleted, std::slice::from_ref(&first.path));
    let record: SupersededRecord =
        serde_json::from_slice(&store.objects[&repair_superseded_path("conn")].bytes).unwrap();
    assert!(record.objects.is_empty());
    // The committed view keeps what the replacement put in it.
    assert_eq!(pointer(&store).streams[KEY].objects.len(), 2);
}

/// An unfinished window's part, staged under the repair's run and in no view.
fn orphan_part(store: &mut MemoryStore, run: &str, n: u32) -> String {
    let path = format!("staging/conn/{run}/attempt/stream-00000/part-{n:05}.avro");
    store.objects.insert(
        path.clone(),
        VersionedObject {
            bytes: vec![1],
            generation: 40 + u64::from(n),
        },
    );
    path
}

#[test]
fn abandon_deletes_the_parts_of_windows_that_never_committed_and_no_other() {
    let (mut store, run, fence, _, live, first) = repaired_once();
    let orphan = orphan_part(&mut store, &run, 9);
    // The staged part of another repair's run and a live attempt's: not this repair's.
    let other = orphan_part(&mut store, "repair-r2-1", 3);
    let live_orphan = orphan_part(&mut store, "live", 4);
    end_run(&mut store, &run, fence);
    let abandoned = abandon_repair_cleaning(&mut store, "conn", "r1", TIMEOUT).unwrap();
    assert_eq!(
        abandoned.orphans,
        OrphanParts {
            deleted: 1,
            failed: 0
        }
    );
    assert_eq!(abandoned.superseded, SettledSuperseded::default());
    assert_eq!(store.deleted, std::slice::from_ref(&orphan));
    assert!(!store.objects.contains_key(&orphan));
    // The committed parts, and the parts of other runs, stay.
    for kept in [&live.path, &first.path, &other, &live_orphan] {
        assert!(store.objects.contains_key(kept), "{kept}");
    }
    assert!(pointer(&store).repairs.unwrap().entries.is_empty());
}

#[test]
fn a_cleanup_that_cannot_list_does_not_stop_the_abandon() {
    let (mut store, run, fence, _, _, _) = repaired_once();
    let orphan = orphan_part(&mut store, &run, 9);
    end_run(&mut store, &run, fence);
    store.fail_listing = true;
    let abandoned = abandon_repair_cleaning(&mut store, "conn", "r1", TIMEOUT).unwrap();
    assert_eq!(
        abandoned.orphans,
        OrphanParts {
            deleted: 0,
            failed: 1
        }
    );
    assert!(store.objects.contains_key(&orphan), "nothing was deleted");
    assert!(pointer(&store).repairs.unwrap().entries.is_empty());
}
