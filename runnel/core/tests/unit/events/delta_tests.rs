//! Events for an `append_deduped` stream publish only the rows that are new to the table, and a
//! publication killed inside a run resumes from a saved position. The commit history is written
//! the way `append_deduped` runs write it: each run's entry holds the complete merged table, under
//! objects of its own.
use super::*;

/// The rows `from..=to`, each an inbound call whose version is `raw-<id>`.
fn table(from: u64, to: u64) -> Vec<Value> {
    (from..=to)
        .map(|id| call(id, "inbound", &format!("raw-{id}")))
        .collect()
}

/// A connection whose runs commit `append_deduped` tables.
fn deduped() -> (FakeControl, FakeDecoder, Pointer) {
    let mut control = FakeControl::default();
    let decoder = FakeDecoder::default();
    let mut pointer = Pointer::new();
    pointer.mode = "append_deduped";
    prepare(&mut control);
    (control, decoder, pointer)
}

#[test]
fn a_second_run_publishes_only_the_keys_the_table_did_not_hold() {
    let (mut control, mut decoder, mut pointer) = deduped();
    pointer.commit(&mut control, &mut decoder, "run-1", &[("o1", table(1, 3))]);
    let mut first = FakePublisher::accepting();
    assert_eq!(
        publish(&mut control, &mut decoder, &mut first, "run-1").published,
        3
    );
    // The merged table of run-2 holds the three earlier rows, unchanged, and two new ones.
    pointer.commit(&mut control, &mut decoder, "run-2", &[("o2", table(1, 5))]);
    let mut second = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut second, "run-2");

    assert_eq!(accepted_keys(&second), ["4", "5"]);
    assert_eq!(report.published, 2);
    assert!(report.error.is_none());
    assert_eq!(control.cursor()["run_id"], "run-2");
}

#[test]
fn a_run_with_no_new_rows_publishes_nothing_and_the_cursor_still_moves() {
    let (mut control, mut decoder, mut pointer) = deduped();
    pointer.commit(&mut control, &mut decoder, "run-1", &[("o1", table(1, 4))]);
    let mut first = FakePublisher::accepting();
    publish(&mut control, &mut decoder, &mut first, "run-1");
    // The empty tick rewrites the same table under new objects.
    pointer.commit(&mut control, &mut decoder, "run-2", &[("o2", table(1, 4))]);
    let mut tick = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut tick, "run-2");

    assert_eq!(tick.calls, 0, "no publish call was made");
    assert_eq!(report.published, 0);
    assert!(report.cursor_advanced);
    assert_eq!(report.cursor_run_id.as_deref(), Some("run-2"));
    assert_eq!(control.cursor()["run_id"], "run-2");
}

#[test]
fn an_update_of_an_existing_key_publishes_nothing() {
    let (mut control, mut decoder, mut pointer) = deduped();
    pointer.commit(&mut control, &mut decoder, "run-1", &[("o1", table(1, 3))]);
    let mut first = FakePublisher::accepting();
    publish(&mut control, &mut decoder, &mut first, "run-1");
    // Key 2 is updated: it keeps its key and gets a version written by run-2.
    let mut merged = table(1, 3);
    merged[1] = call(2, "inbound", "raw-2-updated");
    pointer.commit(&mut control, &mut decoder, "run-2", &[("o2", merged)]);
    let mut second = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut second, "run-2");

    assert_eq!(second.calls, 0, "the update has no event");
    assert_eq!(report.published, 0);
    assert!(report.cursor_advanced);
}

#[test]
fn a_run_that_mixes_updates_and_new_keys_publishes_only_the_new_ones() {
    let (mut control, mut decoder, mut pointer) = deduped();
    pointer.commit(&mut control, &mut decoder, "run-1", &[("o1", table(1, 3))]);
    let mut first = FakePublisher::accepting();
    publish(&mut control, &mut decoder, &mut first, "run-1");
    let mut merged = table(1, 4);
    merged[0] = call(1, "inbound", "raw-1-updated");
    merged[3] = call(4, "inbound", "raw-4");
    // An outbound row is new but the condition leaves it out.
    merged.push(call(5, "outbound", "raw-5"));
    pointer.commit(&mut control, &mut decoder, "run-2", &[("o2", merged)]);
    let mut second = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut second, "run-2");

    assert_eq!(accepted_keys(&second), ["4"]);
    assert_eq!(report.published, 1);
    assert_eq!(report.skipped, 0);
}

#[test]
fn the_first_run_of_a_stream_publishes_every_row() {
    let (mut control, mut decoder, mut pointer) = deduped();
    pointer.commit(&mut control, &mut decoder, "run-1", &[("o1", table(1, 3))]);
    let mut publisher = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert_eq!(accepted_keys(&publisher), ["1", "2", "3"]);
    assert_eq!(report.published, 3);
}

#[test]
fn pending_runs_each_publish_their_own_delta_once() {
    let (mut control, mut decoder, mut pointer) = deduped();
    pointer.commit(&mut control, &mut decoder, "run-1", &[("o1", table(1, 2))]);
    let mut first = FakePublisher::accepting();
    publish(&mut control, &mut decoder, &mut first, "run-1");
    // Three runs commit before the next publication.
    pointer.commit(&mut control, &mut decoder, "run-2", &[("o2", table(1, 4))]);
    pointer.commit(&mut control, &mut decoder, "run-3", &[("o3", table(1, 4))]);
    pointer.commit(&mut control, &mut decoder, "run-4", &[("o4", table(1, 7))]);
    let mut second = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut second, "run-4");

    assert_eq!(accepted_keys(&second), ["3", "4", "5", "6", "7"]);
    assert_eq!(report.published, 5);
    assert_eq!(control.cursor()["run_id"], "run-4");
}

#[test]
fn a_plain_append_still_publishes_every_row_of_every_run() {
    let (mut control, mut decoder, mut pointer) = deduped();
    pointer.mode = "append";
    pointer.commit(&mut control, &mut decoder, "run-1", &[("o1", table(1, 2))]);
    pointer.commit(&mut control, &mut decoder, "run-2", &[("o2", table(1, 3))]);
    let mut publisher = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-2");

    assert_eq!(accepted_keys(&publisher), ["1", "2", "1", "2", "3"]);
    assert_eq!(report.published, 5);
}

/// The measured sequence: a table of 1,351 rows, then 2,702, then 4,053, then an empty tick on the
/// last table. Before the change each run republished its whole table.
#[test]
fn the_measured_sequence_publishes_each_row_once() {
    let (mut control, mut decoder, mut pointer) = deduped();
    let mut counts = Vec::new();
    for (index, rows) in [1351_u64, 2702, 4053, 4053].into_iter().enumerate() {
        let run = format!("run-{}", index + 1);
        let object = format!("o{}", index + 1);
        pointer.commit(
            &mut control,
            &mut decoder,
            &run,
            &[(&object, table(1, rows))],
        );
        let mut publisher = FakePublisher::accepting();
        counts.push(publish(&mut control, &mut decoder, &mut publisher, &run).published);
    }
    eprintln!("events published per run: {counts:?}");
    assert_eq!(counts, [1351, 1351, 1351, 0]);
}

/// A publisher that takes at most `batch` messages per call, so a table spans several calls.
fn small_batches(batch: usize) -> FakePublisher {
    let mut publisher = FakePublisher::accepting();
    publisher.limits.max_messages = batch;
    publisher
}

/// The keys a series of publishers accepted, in order.
fn keys_accepted(publishers: &[&FakePublisher]) -> Vec<String> {
    publishers
        .iter()
        .flat_map(|publisher| accepted_keys(publisher))
        .collect()
}

fn numbers(from: u64, to: u64) -> Vec<String> {
    (from..=to).map(|id| id.to_string()).collect()
}

#[test]
fn a_publication_killed_after_some_batches_resumes_and_sends_the_rest_once() {
    let (mut control, mut decoder, mut pointer) = deduped();
    pointer.commit(&mut control, &mut decoder, "run-1", &[("o1", table(1, 35))]);
    // The third call fails, as a kill during it: the first two batches of ten were accepted.
    let mut killed = small_batches(10);
    killed.fail_calls = vec![3];

    let report = publish(&mut control, &mut decoder, &mut killed, "run-1");

    assert_eq!(report.published, 20);
    assert_eq!(
        report.error,
        Some(EventError::Publish(PublishFailure::Unavailable))
    );
    assert!(!report.cursor_advanced, "the run is not covered yet");
    let cursor = control.cursor();
    assert_eq!(cursor["schema_version"], CURSOR_SCHEMA_VERSION_POSITION);
    assert!(cursor.get("run_id").is_none());
    assert_eq!(cursor["position"]["run_id"], "run-1");
    assert_eq!(cursor["position"]["object"], 0);
    assert_eq!(cursor["position"]["row"], 20);
    assert_eq!(cursor["position"]["records"], 35);

    let mut resumed = small_batches(10);
    let report = publish(&mut control, &mut decoder, &mut resumed, "run-1");

    assert_eq!(report.published, 15);
    assert!(report.error.is_none());
    assert_eq!(
        report.resumed_from.as_ref().map(|position| position.row),
        Some(20)
    );
    assert_eq!(keys_accepted(&[&killed, &resumed]), numbers(1, 35));
    let cursor = control.cursor();
    assert_eq!(cursor["run_id"], "run-1");
    assert!(cursor.get("position").is_none());
    assert_eq!(
        cursor["schema_version"], CURSOR_SCHEMA_VERSION,
        "a cursor with no position is the version earlier builds wrote"
    );
}

#[test]
fn a_resumed_publication_does_not_read_the_objects_before_the_position() {
    let (mut control, mut decoder, mut pointer) = deduped();
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[
            ("o1", table(1, 10)),
            ("o2", table(11, 20)),
            ("o3", table(21, 30)),
        ],
    );
    let mut killed = small_batches(10);
    killed.fail_calls = vec![2];
    publish(&mut control, &mut decoder, &mut killed, "run-1");
    let cursor = control.cursor();
    assert_eq!(cursor["position"]["object"], 1, "the first object is done");
    assert_eq!(cursor["position"]["row"], 0);
    // The previous table of the first run is empty, so it reads nothing; count from here.
    control.output_reads = 0;
    let mut resumed = small_batches(10);

    publish(&mut control, &mut decoder, &mut resumed, "run-1");

    assert_eq!(keys_accepted(&[&killed, &resumed]), numbers(1, 30));
    assert_eq!(
        control.output_reads, 2,
        "only the second and third objects are read"
    );
}

#[test]
fn a_plain_append_run_resumes_too() {
    let (mut control, mut decoder, mut pointer) = deduped();
    pointer.mode = "append";
    pointer.commit(&mut control, &mut decoder, "run-1", &[("o1", table(1, 25))]);
    let mut killed = small_batches(10);
    killed.fail_calls = vec![3];
    publish(&mut control, &mut decoder, &mut killed, "run-1");
    let mut resumed = small_batches(10);

    publish(&mut control, &mut decoder, &mut resumed, "run-1");

    assert_eq!(keys_accepted(&[&killed, &resumed]), numbers(1, 25));
}

#[test]
fn a_failed_cursor_write_stops_the_walk_and_the_batch_in_flight_is_sent_again() {
    let (mut control, mut decoder, mut pointer) = deduped();
    pointer.commit(&mut control, &mut decoder, "run-1", &[("o1", table(1, 25))]);
    control.fail_cursor_writes = true;
    let mut first = small_batches(10);

    let report = publish(&mut control, &mut decoder, &mut first, "run-1");

    assert_eq!(first.calls, 1, "no batch is sent after the failed save");
    assert_eq!(report.published, 10);
    assert_eq!(report.error, Some(EventError::CursorUnavailable));
    control.fail_cursor_writes = false;
    let mut second = small_batches(10);

    publish(&mut control, &mut decoder, &mut second, "run-1");

    // The duplicate window is the one batch whose position was not saved: at most 1000 messages.
    assert_eq!(keys_accepted(&[&second]), numbers(1, 25));
    assert_eq!(keys_accepted(&[&first, &second]).len(), 35);
}

#[test]
fn a_version_one_cursor_still_works() {
    let (mut control, mut decoder, mut pointer) = deduped();
    pointer.commit(&mut control, &mut decoder, "run-1", &[("o1", table(1, 2))]);
    let mut publisher = FakePublisher::accepting();
    publish(&mut control, &mut decoder, &mut publisher, "run-1");
    // The cursor an earlier build wrote.
    let stored = control.objects[&event_cursor_path(CONNECTION)].generation;
    control.objects.insert(
        event_cursor_path(CONNECTION),
        crate::commit::VersionedObject {
            bytes: serde_json::to_vec(&json!({
                "schema_version": 1,
                "connection_id": CONNECTION,
                "run_id": "run-1",
                "pointer_generation": 1
            }))
            .expect("json"),
            generation: stored,
        },
    );
    pointer.commit(&mut control, &mut decoder, "run-2", &[("o2", table(1, 4))]);
    let mut next = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut next, "run-2");

    assert!(report.error.is_none());
    assert_eq!(accepted_keys(&next), ["3", "4"]);
    assert_eq!(control.cursor()["schema_version"], CURSOR_SCHEMA_VERSION);
}

#[test]
fn a_version_one_cursor_that_holds_a_position_is_invalid() {
    let (mut control, mut decoder, mut pointer) = deduped();
    pointer.commit(&mut control, &mut decoder, "run-1", &[("o1", table(1, 2))]);
    let stored = control.objects[&event_cursor_path(CONNECTION)].generation;
    control.objects.insert(
        event_cursor_path(CONNECTION),
        crate::commit::VersionedObject {
            bytes: serde_json::to_vec(&position_cursor("run-1", 0, "o1", 2, 1, 1)).expect("json"),
            generation: stored,
        },
    );
    let mut publisher = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert_eq!(report.error, Some(EventError::CursorInvalid));
    assert_eq!(publisher.calls, 0);
}

/// A cursor that holds a position in `run`, at `object` (the object written at path `path`, of
/// `records` rows), after `row` rows, in the given schema version.
fn position_cursor(
    run: &str,
    object: usize,
    path: &str,
    records: u64,
    row: u64,
    version: u32,
) -> Value {
    json!({
        "schema_version": version,
        "connection_id": CONNECTION,
        "pointer_generation": 1,
        "position": {
            "run_id": run,
            "object": object,
            "object_sha256": crate::digest::sha256_hex(path.as_bytes()),
            "records": records,
            "row": row,
        }
    })
}

/// Replaces the stored cursor with `cursor`.
fn put_cursor(control: &mut FakeControl, cursor: &Value) {
    let stored = control.objects[&event_cursor_path(CONNECTION)].generation;
    control.objects.insert(
        event_cursor_path(CONNECTION),
        crate::commit::VersionedObject {
            bytes: serde_json::to_vec(cursor).expect("json"),
            generation: stored,
        },
    );
}

/// A stale position refuses with its diagnostic, names the run and leaves the cursor in place.
fn assert_refused(cursor: Value, pointer_rows: u64) {
    let (mut control, mut decoder, mut pointer) = deduped();
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("o1", table(1, pointer_rows))],
    );
    put_cursor(&mut control, &cursor);
    let before = control.cursor();
    let mut publisher = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert_eq!(report.error, Some(EventError::CursorPositionStale));
    assert_eq!(
        report.error.map(EventError::code),
        Some("RNL-EVENTS-CURSOR-POSITION-STALE")
    );
    assert_eq!(
        report.error_run.as_deref(),
        cursor["position"]["run_id"].as_str(),
        "the log names the run the position names"
    );
    assert_eq!(publisher.calls, 0, "nothing is published");
    assert_eq!(control.cursor(), before, "the cursor stays in place");
    assert!(!report.cursor_advanced);
}

#[test]
fn a_position_in_an_object_the_run_no_longer_holds_is_refused() {
    assert_refused(position_cursor("run-1", 1, "o2", 5, 1, 2), 5);
}

#[test]
fn a_position_whose_object_has_another_digest_is_refused() {
    assert_refused(position_cursor("run-1", 0, "other", 5, 1, 2), 5);
}

#[test]
fn a_position_whose_object_changed_its_row_count_is_refused() {
    assert_refused(position_cursor("run-1", 0, "o1", 9, 1, 2), 5);
}

#[test]
fn a_position_past_the_end_of_its_object_is_refused() {
    assert_refused(position_cursor("run-1", 0, "o1", 5, 6, 2), 5);
}

#[test]
fn a_position_in_a_run_other_than_the_first_pending_one_is_refused() {
    assert_refused(position_cursor("run-0", 0, "o1", 5, 1, 2), 5);
}

#[test]
fn a_previous_table_under_another_schema_publishes_the_whole_entry_once() {
    let (mut control, mut decoder, mut pointer) = deduped();
    pointer.commit(&mut control, &mut decoder, "run-1", &[("o1", table(1, 3))]);
    let mut first = FakePublisher::accepting();
    publish(&mut control, &mut decoder, &mut first, "run-1");
    // The schema changed: the earlier table cannot be decoded under the current one.
    pointer.commit(&mut control, &mut decoder, "run-2", &[("o2", table(1, 5))]);
    decoder
        .identities
        .insert("o1".to_owned(), "schema-0".to_owned());
    let mut second = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut second, "run-2");

    assert!(report.error.is_none(), "the connection is not stuck");
    assert_eq!(accepted_keys(&second), ["1", "2", "3", "4", "5"]);
    assert_eq!(control.cursor()["run_id"], "run-2");
}

#[test]
fn the_view_before_a_run_includes_the_appended_deltas() {
    let (mut control, mut decoder, mut pointer) = deduped();
    pointer.commit(&mut control, &mut decoder, "run-1", &[("o1", table(1, 3))]);
    let mut first = FakePublisher::accepting();
    publish(&mut control, &mut decoder, &mut first, "run-1");
    // A run between compactions appends its own rows, then the compacting run merges the view.
    pointer.mode = "append";
    pointer.commit(&mut control, &mut decoder, "run-2", &[("o2", table(4, 5))]);
    pointer.mode = "append_deduped";
    pointer.commit(&mut control, &mut decoder, "run-3", &[("o3", table(1, 6))]);
    let mut second = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut second, "run-3");

    assert_eq!(
        accepted_keys(&second),
        ["4", "5", "6"],
        "the appended rows once, and the compacting run's one new key"
    );
    assert_eq!(report.published, 3);
}

#[test]
fn a_kill_inside_the_second_pending_run_covers_the_first_and_resumes_in_the_second() {
    let (mut control, mut decoder, mut pointer) = deduped();
    pointer.commit(&mut control, &mut decoder, "run-1", &[("o1", table(1, 5))]);
    let mut first = FakePublisher::accepting();
    publish(&mut control, &mut decoder, &mut first, "run-1");
    pointer.commit(&mut control, &mut decoder, "run-2", &[("o2", table(1, 12))]);
    pointer.commit(&mut control, &mut decoder, "run-3", &[("o3", table(1, 30))]);
    // Run-2 adds seven rows and run-3 eighteen. The batch of ten fills in run-3.
    let mut killed = small_batches(10);
    killed.fail_calls = vec![2];

    let report = publish(&mut control, &mut decoder, &mut killed, "run-3");

    assert_eq!(report.published, 10);
    let cursor = control.cursor();
    assert_eq!(cursor["run_id"], "run-2", "run-2 is covered whole");
    assert_eq!(cursor["position"]["run_id"], "run-3");
    let mut resumed = small_batches(10);

    publish(&mut control, &mut decoder, &mut resumed, "run-3");

    assert_eq!(keys_accepted(&[&killed, &resumed]), numbers(6, 30));
    assert_eq!(control.cursor()["run_id"], "run-3");
}
