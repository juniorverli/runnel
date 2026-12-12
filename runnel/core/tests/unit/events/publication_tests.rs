//! Publication after a commit, over an in-memory control store, a publisher that fails on chosen calls,
//! and a decoder that returns each committed object's rows. The commit history is written the way the
//! commit protocol writes it: one entry per stream of each run, in the pointer's history.
use super::*;
use crate::commit::{
    CasResult, CommitControlPort, CommitError, ObjectRef, POINTER_SCHEMA_VERSION, VersionedObject,
};
use crate::mapping::OutputIdentity;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::Duration;

const CONNECTION: &str = "herbarium-memos";
const STREAM: &str = "surveys";
const TOPIC: &str = "projects/example-project/topics/call-events";
const SOURCE: &str = "urn:runnel:example-org:connections:example-connection";

#[derive(Default)]
struct FakeControl {
    objects: BTreeMap<String, VersionedObject>,
    /// Committed output bytes by object path. A missing path fails the read.
    outputs: BTreeMap<String, Vec<u8>>,
    next_generation: u64,
    /// Committed objects read so far, to show what a publication did not read.
    output_reads: usize,
    /// The next cursor compare-and-swap reports a conflict, as if another writer moved the cursor.
    conflict_cursor_once: bool,
    /// Every read and write of the cursor fails, as an unavailable control store does.
    fail_cursor_io: bool,
    /// Every write of the cursor fails, while reads still succeed.
    fail_cursor_writes: bool,
}

impl FakeControl {
    fn put(&mut self, path: &str, bytes: Vec<u8>) -> u64 {
        self.next_generation += 1;
        let generation = self.next_generation;
        self.objects
            .insert(path.to_owned(), VersionedObject { bytes, generation });
        generation
    }

    fn cursor(&self) -> Value {
        let stored = self
            .objects
            .get(&event_cursor_path(CONNECTION))
            .expect("the cursor is written");
        serde_json::from_slice(&stored.bytes).expect("the cursor is json")
    }

    fn has_cursor(&self) -> bool {
        self.objects.contains_key(&event_cursor_path(CONNECTION))
    }
}

impl CommitControlPort for FakeControl {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        if self.fail_cursor_io && path == event_cursor_path(CONNECTION) {
            return Err(CommitError::StoreFailure);
        }
        Ok(self.objects.get(path).cloned())
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, CommitError> {
        if self.objects.contains_key(path) {
            return Err(CommitError::StoreFailure);
        }
        Ok(self.put(path, bytes))
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        if path == event_cursor_path(CONNECTION) && (self.fail_cursor_io || self.fail_cursor_writes)
        {
            return Err(CommitError::StoreFailure);
        }
        if path == event_cursor_path(CONNECTION) && self.conflict_cursor_once {
            self.conflict_cursor_once = false;
            return Ok(CasResult::Conflict);
        }
        if self.objects.get(path).map(|object| object.generation) != expected_generation {
            return Ok(CasResult::Conflict);
        }
        Ok(CasResult::Written {
            generation: self.put(path, bytes),
        })
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        _: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.output_reads += 1;
        match self.outputs.get(&object.path) {
            Some(bytes) if bytes.len() <= max_bytes => Ok(bytes.clone()),
            _ => Err(CommitError::StoreFailure),
        }
    }
}

/// The rows of each committed object, by object path. The bytes are opaque to this fake.
#[derive(Default)]
struct FakeDecoder {
    rows: BTreeMap<String, Vec<Value>>,
    /// Objects whose decode exceeds the memory budget, as the format decoder reports it.
    too_large: Vec<String>,
    /// The schema each object was committed under, by path. Decoding under another schema is a
    /// mismatch, as the format decoder reports it when the columns differ.
    identities: BTreeMap<String, String>,
}

impl RowDecoder<FakeControl> for FakeDecoder {
    fn rows(
        &mut self,
        _: &mut FakeControl,
        _: &str,
        identity: &OutputIdentity,
        object: &ObjectRef,
        _: &[u8],
    ) -> Result<Vec<Value>, EventError> {
        if self
            .identities
            .get(&object.path)
            .is_some_and(|committed| *committed != identity.schema)
        {
            return Err(EventError::SchemaMismatch);
        }
        if self.too_large.contains(&object.path) {
            return Err(EventError::ObjectTooLarge);
        }
        self.rows
            .get(&object.path)
            .cloned()
            .ok_or(EventError::DecodeFailed)
    }
}

/// A publisher that records every call and fails the calls whose numbers (from 1) it is given.
struct FakePublisher {
    limits: PublishLimits,
    calls: usize,
    fail_calls: Vec<usize>,
    failure: PublishFailure,
    /// Every call's messages, including the failed ones, in call order.
    attempts: Vec<Vec<EventMessage>>,
    /// The topic of each call.
    topics: Vec<String>,
}

/// The key of an event, read from its payload.
fn key_of(message: &EventMessage) -> String {
    let payload: Value = serde_json::from_slice(&message.payload).expect("json payload");
    payload["key"].as_str().expect("a key").to_owned()
}

/// The encoding this fake publisher measures: the message as a JSON entry of a request. It is larger
/// than the raw bytes whenever the payload or an attribute holds characters JSON must escape.
fn fake_encoding(message: &EventMessage) -> usize {
    serde_json::to_vec(&json!({
        "data": String::from_utf8_lossy(&message.payload),
        "attributes": message.attributes,
        "orderingKey": message.ordering_key,
    }))
    .expect("json")
    .len()
        + 1
}

impl FakePublisher {
    fn accepting() -> Self {
        Self {
            limits: PublishLimits {
                max_messages: 1000,
                max_bytes: 8 * 1024 * 1024,
                request_overhead: 14,
            },
            calls: 0,
            fail_calls: Vec::new(),
            failure: PublishFailure::Unavailable,
            attempts: Vec::new(),
            topics: Vec::new(),
        }
    }

    fn failing_on(calls: &[usize]) -> Self {
        Self {
            fail_calls: calls.to_vec(),
            ..Self::accepting()
        }
    }

    /// The messages the publisher accepted, in order.
    fn accepted(&self) -> Vec<&EventMessage> {
        self.attempts
            .iter()
            .enumerate()
            .filter(|(index, _)| !self.fail_calls.contains(&(index + 1)))
            .flat_map(|(_, messages)| messages)
            .collect()
    }
}

impl EventPublisher for FakePublisher {
    fn limits(&self) -> PublishLimits {
        self.limits
    }

    fn encoded_bytes(&self, message: &EventMessage) -> usize {
        fake_encoding(message)
    }

    fn publish(&mut self, topic: &str, messages: &[EventMessage]) -> Result<(), PublishFailure> {
        self.calls += 1;
        self.attempts.push(messages.to_vec());
        self.topics.push(topic.to_owned());
        if self.fail_calls.contains(&self.calls) {
            return Err(self.failure);
        }
        Ok(())
    }
}

/// One history entry of a test run: its stream, the schema its objects were written under, and the objects.
type HistoryEntry<'a> = (&'a str, &'a str, &'a [(&'a str, Vec<Value>)]);

/// The commit history and the stream view of one connection, written through the control store as
/// the commit protocol writes them.
struct Pointer {
    history: Vec<Value>,
    generation: u64,
    /// The write mode the history entries carry: `append` unless a test sets `append_deduped`.
    mode: &'static str,
}

impl Pointer {
    fn new() -> Self {
        Self {
            history: Vec::new(),
            generation: 0,
            mode: "append",
        }
    }

    /// Commit `run` with one stream object per entry of `objects`, each object with its rows.
    fn commit(
        &mut self,
        control: &mut FakeControl,
        decoder: &mut FakeDecoder,
        run: &str,
        objects: &[(&str, Vec<Value>)],
    ) {
        self.commit_run(
            control,
            decoder,
            run,
            &[(STREAM, "schema-1", objects)],
            &[(STREAM, "schema-1")],
        );
    }

    /// Commit `run`: one history entry per `(stream, schema, objects)`, each object written under that
    /// schema. The pointer's stream views are `views`, as `(stream, schema)`: a stream they leave out
    /// has left the pointer.
    fn commit_run(
        &mut self,
        control: &mut FakeControl,
        decoder: &mut FakeDecoder,
        run: &str,
        entries: &[HistoryEntry<'_>],
        views: &[(&str, &str)],
    ) {
        for (stream, schema, objects) in entries {
            let mut refs = Vec::new();
            for (path, rows) in objects.iter() {
                control.outputs.insert((*path).to_owned(), vec![1, 2, 3]);
                decoder.rows.insert((*path).to_owned(), rows.clone());
                decoder
                    .identities
                    .insert((*path).to_owned(), (*schema).to_owned());
                refs.push(json!({
                    "path": path,
                    "generation": 1,
                    "sha256": crate::digest::sha256_hex(path.as_bytes()),
                    "bytes": 3,
                    "records": rows.len(),
                }));
            }
            self.history.push(json!({
                "run_id": run,
                "attempt_id": format!("{run}-attempt"),
                "stream": stream,
                "mode": self.mode,
                "source_mode": "incremental",
                "objects": refs,
            }));
        }
        let streams: serde_json::Map<String, Value> = views
            .iter()
            .map(|(stream, schema)| {
                (
                    (*stream).to_owned(),
                    json!({"identity": {"schema": schema, "format": "parquet"}, "objects": []}),
                )
            })
            .collect();
        let pointer = json!({
            "schema_version": POINTER_SCHEMA_VERSION,
            "streams": streams,
            "history": self.history,
        });
        let bytes = serde_json::to_vec(&pointer).expect("pointer json");
        let key = crate::commit::pointer_path(CONNECTION);
        let expected = control.objects.get(&key).map(|object| object.generation);
        match control.compare_and_swap(&key, expected, bytes, Duration::from_secs(1)) {
            Ok(CasResult::Written { generation }) => self.generation = generation,
            other => panic!("the pointer moved: {other:?}"),
        }
    }
}

fn spec() -> EventSpec {
    let document = json!({
        "type": "objects",
        "bucket": "example-bucket",
        "format": "parquet",
        "write_mode": "append",
        "schema": {"type": "object"},
        "events": {
            "topic": TOPIC,
            "source": SOURCE,
            "condition": "{{ record['direction'] == 'inbound' }}",
            "key": "{{ record['id'] }}",
            "attributes": {"direction": "{{ record['direction'] }}"}
        }
    });
    EventSpec::from_destination(&document)
        .expect("valid")
        .expect("declared")
}

/// The events block of `spec`, with the given events fields, under the same destination as `spec`.
fn spec_with(events: &Value) -> EventSpec {
    let document = json!({
        "type": "objects",
        "bucket": "example-bucket",
        "format": "parquet",
        "write_mode": "append",
        "schema": {"type": "object"},
        "events": events
    });
    EventSpec::from_destination(&document)
        .expect("valid")
        .expect("declared")
}

fn call(id: u64, direction: &str, version: &str) -> Value {
    json!({
        "id": id,
        "direction": direction,
        "_runnel_raw_id": version,
        "_runnel_extracted_at": "2026-11-16T10:00:00Z"
    })
}

/// Run one publication for `run`, against `control`, `decoder` and `publisher`.
/// The publication after a commit. The run's name is kept at the call sites for readability only: the
/// publication covers every committed run after the cursor, whichever run committed last.
fn publish(
    control: &mut FakeControl,
    decoder: &mut FakeDecoder,
    publisher: &mut FakePublisher,
    _run: &str,
) -> EventReport {
    publish_through(control, decoder, publisher, None)
}

/// The publication after a commit, when the destination's snapshot covers the runs up to `through`.
fn publish_through(
    control: &mut FakeControl,
    decoder: &mut FakeDecoder,
    publisher: &mut FakePublisher,
    through: Option<&str>,
) -> EventReport {
    publish_after_commit(
        control,
        publisher,
        decoder,
        &spec(),
        CONNECTION,
        PublicationBudget::default(),
        through,
    )
}

/// Records the connection's baseline, as the run's preparation does before it commits.
fn prepare(control: &mut FakeControl) {
    prepare_run(control, CONNECTION).expect("the baseline is recorded before the commit");
}

#[test]
fn a_committed_run_publishes_exactly_its_matching_rows_with_their_identity() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[(
            "staging/o1",
            vec![
                call(1, "inbound", "raw-1"),
                call(2, "outbound", "raw-2"),
                call(3, "inbound", "raw-3"),
            ],
        )],
    );
    let mut publisher = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert_eq!(
        report,
        EventReport {
            published: 2,
            skipped: 0,
            skip_reason: None,
            pending_runs: 0,
            pending_rows: 0,
            error: None,
            cursor_advanced: true,
            cursor_run_id: Some("run-1".to_owned()),
            error_object: None,
            error_run: None,
            resumed_from: None,
        }
    );
    assert_eq!(publisher.topics, vec![TOPIC.to_owned()]);
    let accepted = publisher.accepted();
    let keys: Vec<String> = accepted.iter().map(|message| key_of(message)).collect();
    assert_eq!(keys, vec!["1", "3"]);
    for (message, version) in accepted.iter().zip(["raw-1", "raw-3"]) {
        let key = key_of(message);
        assert_eq!(
            message
                .attributes
                .get(EVENT_ID_ATTRIBUTE)
                .map(String::as_str),
            Some(event_id(STREAM, &key, version).as_str())
        );
        assert_eq!(
            message.attributes.get("direction").map(String::as_str),
            Some("inbound")
        );
        assert_eq!(
            message.attributes.get("ce-source").map(String::as_str),
            Some(SOURCE),
            "every published event names the block's source"
        );
        let payload: Value = serde_json::from_slice(&message.payload).expect("json");
        assert_eq!(payload["table"], STREAM);
        assert_eq!(payload["version"], version);
        assert_eq!(payload["event_type"], EVENT_TYPE);
    }
    assert_eq!(
        control.cursor()["run_id"],
        "run-1",
        "the cursor moved to the run"
    );
    assert_eq!(control.cursor()["schema_version"], CURSOR_SCHEMA_VERSION);
}

#[test]
fn an_empty_run_publishes_nothing_and_moves_the_cursor_past_its_entry() {
    // Production writes a history entry for every successful run, even one with no new rows.
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("o1", vec![call(1, "inbound", "r1")])],
    );
    let mut publisher = FakePublisher::accepting();
    assert_eq!(
        publish(&mut control, &mut decoder, &mut publisher, "run-1").published,
        1
    );
    pointer.commit(&mut control, &mut decoder, "run-2", &[]);

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-2");

    assert_eq!(report.published, 0);
    assert_eq!(report.pending_rows, 0);
    assert!(report.error.is_none());
    assert!(report.cursor_advanced, "the empty entry is covered");
    assert_eq!(publisher.calls, 1, "the empty run sent nothing");
    assert_eq!(control.cursor()["run_id"], "run-2");
}

#[test]
fn a_publication_with_no_new_history_changes_nothing() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("o1", vec![call(1, "inbound", "r1")])],
    );
    let mut publisher = FakePublisher::accepting();
    publish(&mut control, &mut decoder, &mut publisher, "run-1");
    let cursor_before = control.cursor();

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert_eq!(report.published, 0);
    assert!(report.error.is_none());
    assert!(!report.cursor_advanced);
    assert_eq!(publisher.calls, 1, "no call was made without new history");
    assert_eq!(control.cursor(), cursor_before);
}

#[test]
fn a_publication_without_a_baseline_refuses_and_writes_no_cursor() {
    // The run was never prepared: no cursor exists, so the publication must not invent one.
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("o1", vec![call(1, "inbound", "r1")])],
    );
    let mut publisher = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert_eq!(report.error, Some(EventError::CursorInvalid));
    assert_eq!(report.published, 0);
    assert_eq!(publisher.calls, 0);
    assert!(
        !control.has_cursor(),
        "the cursor is not created after the commit"
    );
}

#[test]
fn history_written_before_events_were_configured_is_not_published() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    pointer.commit(
        &mut control,
        &mut decoder,
        "old-run",
        &[("o0", vec![call(9, "inbound", "old")])],
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "new-run",
        &[("o1", vec![call(1, "inbound", "new")])],
    );
    let mut publisher = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut publisher, "new-run");

    assert_eq!(report.published, 1);
    let keys: Vec<String> = publisher
        .accepted()
        .iter()
        .map(|message| key_of(message))
        .collect();
    assert_eq!(keys, vec!["1"]);
}

#[test]
fn a_crash_between_commit_and_publish_is_repaired_by_the_next_run() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    // Run 1 commits, and the process dies before any event is accepted: the publisher fails.
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[(
            "o1",
            vec![call(1, "inbound", "r1-a"), call(2, "inbound", "r1-b")],
        )],
    );
    let mut failing = FakePublisher::failing_on(&[1]);
    let first = publish(&mut control, &mut decoder, &mut failing, "run-1");
    assert_eq!(
        first.error,
        Some(EventError::Publish(PublishFailure::Unavailable))
    );
    assert_eq!(first.published, 0);
    assert_eq!(first.pending_rows, 2);
    assert_eq!(first.pending_runs, 1);
    assert!(!first.cursor_advanced);
    assert_eq!(
        control.cursor()["run_id"],
        Value::Null,
        "the cursor stays before run 1"
    );

    // Run 2 commits and publishes: it covers run 1 as well as itself.
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-2",
        &[("o2", vec![call(3, "inbound", "r2-a")])],
    );
    let mut healthy = FakePublisher::accepting();
    let second = publish(&mut control, &mut decoder, &mut healthy, "run-2");

    assert_eq!(second.published, 3);
    assert_eq!(second.pending_rows, 0);
    assert!(second.error.is_none());
    assert!(second.cursor_advanced);
    assert_eq!(control.cursor()["run_id"], "run-2");
    // Run 1's events are the ones the failed call tried, sent again with the same identity.
    let retried: Vec<String> = healthy.attempts[0].iter().map(key_of).collect();
    assert_eq!(retried, vec!["1", "2", "3"]);
    assert_eq!(
        healthy.attempts[0][0].attributes, failing.attempts[0][0].attributes,
        "a repeated event keeps its event_id"
    );
}

#[test]
fn a_failure_part_way_keeps_the_rest_pending_and_the_cursor_where_it_was() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[(
            "o1",
            vec![
                call(1, "inbound", "a"),
                call(2, "inbound", "b"),
                call(3, "inbound", "c"),
                call(4, "outbound", "d"),
            ],
        )],
    );
    let mut publisher = FakePublisher::failing_on(&[2]);
    publisher.limits.max_messages = 1;

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert_eq!(report.published, 1, "the first call was accepted");
    assert_eq!(
        report.pending_rows, 4,
        "run 1 is owed, counted from the history"
    );
    assert_eq!(report.pending_runs, 1);
    assert_eq!(
        report.error,
        Some(EventError::Publish(PublishFailure::Unavailable))
    );
    assert!(!report.cursor_advanced);
    assert_eq!(publisher.calls, 2, "nothing is sent after the failure");
    assert_eq!(control.cursor()["run_id"], Value::Null);
}

#[test]
fn batches_never_exceed_the_publisher_limits() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    let rows: Vec<Value> = (0..2_500)
        .map(|index| call(index, "inbound", &format!("raw-{index}")))
        .collect();
    prepare(&mut control);
    pointer.commit(&mut control, &mut decoder, "run-1", &[("o1", rows)]);
    let mut publisher = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert_eq!(report.published, 2_500);
    let sizes: Vec<usize> = publisher.attempts.iter().map(Vec::len).collect();
    assert_eq!(sizes, vec![1000, 1000, 500]);
}

#[test]
fn batches_also_split_on_the_byte_limit() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    let rows: Vec<Value> = (0..10)
        .map(|index| call(index, "inbound", &format!("raw-{index}")))
        .collect();
    prepare(&mut control);
    pointer.commit(&mut control, &mut decoder, "run-1", &[("o1", rows)]);
    let mut publisher = FakePublisher::accepting();
    let one_event = spec()
        .message(STREAM, &call(0, "inbound", "raw-0"))
        .expect("row")
        .expect("the condition holds");
    let one = publisher.encoded_bytes(&one_event);
    publisher.limits.max_bytes = publisher.limits.request_overhead + one * 3;

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert_eq!(report.published, 10);
    assert!(publisher.attempts.iter().all(|batch| batch.len() <= 3));
    assert!(publisher.attempts.len() >= 4);
}

#[test]
fn a_request_never_exceeds_the_limit_in_the_publisher_own_measure() {
    // The publisher's measure counts escaped characters, so the raw bytes of a batch understate it.
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    let escaped = "\u{1}".repeat(900);
    let rows: Vec<Value> = (0..40)
        .map(|index| {
            let mut row = call(index, "inbound", &format!("raw-{index}"));
            row["_runnel_extracted_at"] = json!(escaped.clone());
            row
        })
        .collect();
    prepare(&mut control);
    pointer.commit(&mut control, &mut decoder, "run-1", &[("o1", rows)]);
    let mut publisher = FakePublisher::accepting();
    publisher.limits.max_bytes = 40_000;

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert!(report.error.is_none());
    assert_eq!(report.published, 40);
    for batch in &publisher.attempts {
        let measured: usize = publisher.limits.request_overhead
            + batch
                .iter()
                .map(|message| publisher.encoded_bytes(message))
                .sum::<usize>();
        assert!(measured <= 40_000, "a batch measures {measured} bytes");
        assert!(
            batch.len() > 1,
            "the escaped payloads force several batches"
        );
    }
}

#[test]
fn a_row_that_cannot_become_an_event_is_skipped_counted_and_the_cursor_moves_past_it() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    let mut missing_version = call(2, "inbound", "unused");
    missing_version
        .as_object_mut()
        .expect("object")
        .remove("_runnel_raw_id");
    let mut null_key = call(4, "inbound", "d");
    null_key["id"] = Value::Null;
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[(
            "o1",
            vec![
                call(1, "inbound", "a"),
                missing_version,
                call(3, "inbound", "c"),
                null_key,
            ],
        )],
    );
    let mut publisher = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert_eq!(report.error, None, "a bad row does not stop the connection");
    assert_eq!(report.published, 2);
    assert_eq!(report.skipped, 2, "both bad rows are counted");
    assert_eq!(report.skip_reason, Some(EventError::RowInvalid));
    assert_eq!(report.pending_runs, 0);
    assert_eq!(report.pending_rows, 0);
    assert!(
        report.cursor_advanced,
        "the cursor moves past the skipped rows"
    );
    assert_eq!(control.cursor()["run_id"], "run-1");
    let keys: Vec<String> = publisher
        .accepted()
        .iter()
        .map(|message| key_of(message))
        .collect();
    assert_eq!(keys, vec!["1", "3"]);
}

#[test]
fn a_row_whose_condition_cannot_be_evaluated_is_skipped_under_its_own_reason() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    let ordered = spec_with(&json!({
        "topic": TOPIC,
        "source": SOURCE,
        "condition": "{{ record['id'] > 1 }}",
        "key": "{{ record['id'] }}"
    }));
    let mut text_id = call(2, "inbound", "raw-2");
    text_id["id"] = json!("two");
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[(
            "o1",
            vec![
                call(3, "inbound", "raw-3"),
                text_id,
                call(5, "inbound", "raw-5"),
            ],
        )],
    );
    let mut publisher = FakePublisher::accepting();

    let report = publish_after_commit(
        &mut control,
        &mut publisher,
        &mut decoder,
        &ordered,
        CONNECTION,
        PublicationBudget::default(),
        None,
    );

    assert_eq!(
        report.error, None,
        "a row whose condition fails does not stop the connection"
    );
    assert_eq!(report.published, 2);
    assert_eq!(report.skipped, 1);
    assert_eq!(
        report.skip_reason.map(EventError::code),
        Some("RNL-EVENTS-CONDITION-INVALID")
    );
    assert!(
        report.cursor_advanced,
        "the cursor moves past the skipped row"
    );
    assert_eq!(control.cursor()["run_id"], "run-1");
}

#[test]
fn an_object_too_large_to_decode_stops_the_publication_and_names_the_object() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[
            ("o1", vec![call(1, "inbound", "raw-1")]),
            ("o2", vec![call(2, "inbound", "raw-2")]),
        ],
    );
    decoder.too_large.push("o2".to_owned());
    let mut publisher = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert_eq!(report.error, Some(EventError::ObjectTooLarge));
    assert_eq!(
        report.error.map(EventError::code),
        Some("RNL-EVENTS-OBJECT-TOO-LARGE")
    );
    assert_eq!(
        report.error_object,
        Some(crate::digest::sha256_hex(b"o2")),
        "the report names the object by its digest, which the log can carry"
    );
    assert_eq!(
        report.published, 1,
        "the rows of the object before it are sent"
    );
    assert!(
        !report.cursor_advanced,
        "run-1 is not covered, so the cursor stays where it was"
    );
    assert_eq!(control.cursor()["run_id"], Value::Null);
}

#[test]
fn a_later_run_is_published_after_an_earlier_run_had_a_skipped_row() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    let mut missing_version = call(1, "inbound", "unused");
    missing_version
        .as_object_mut()
        .expect("object")
        .remove("_runnel_raw_id");
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("o1", vec![missing_version])],
    );
    let mut publisher = FakePublisher::accepting();
    let first = publish(&mut control, &mut decoder, &mut publisher, "run-1");
    assert_eq!(first.skipped, 1);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-2",
        &[("o2", vec![call(2, "inbound", "b")])],
    );

    let second = publish(&mut control, &mut decoder, &mut publisher, "run-2");

    assert_eq!(second.published, 1, "run 2 is not held back by run 1");
    assert_eq!(control.cursor()["run_id"], "run-2");
}

#[test]
fn a_row_larger_than_one_request_is_skipped_as_too_large() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("o1", vec![call(1, "inbound", "a"), call(2, "inbound", "b")])],
    );
    let mut publisher = FakePublisher::accepting();
    publisher.limits.max_bytes = 100;

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert_eq!(report.error, None);
    assert_eq!(report.published, 0);
    assert_eq!(report.skipped, 2);
    assert_eq!(report.skip_reason, Some(EventError::MessageTooLarge));
    assert_eq!(publisher.calls, 0, "nothing too large is ever sent");
    assert!(report.cursor_advanced);
}

#[test]
fn a_failed_publish_reads_no_further_committed_objects() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    for run in ["run-1", "run-2", "run-3"] {
        pointer.commit(
            &mut control,
            &mut decoder,
            run,
            &[(run, vec![call(1, "inbound", run)])],
        );
    }
    let mut publisher = FakePublisher::failing_on(&[1]);
    publisher.limits.max_messages = 1;

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-3");

    assert_eq!(
        control.output_reads, 2,
        "run 3 is never read: the failure stops the walk"
    );
    assert_eq!(
        report.error,
        Some(EventError::Publish(PublishFailure::Unavailable))
    );
    assert_eq!(report.pending_runs, 3);
    assert_eq!(report.pending_rows, 3, "counted from the history");
    assert!(!report.cursor_advanced);
    assert_eq!(control.cursor()["run_id"], Value::Null);
}

#[test]
fn a_failed_call_keeps_the_cursor_at_the_last_run_it_fully_accepted() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    for run in ["run-1", "run-2", "run-3"] {
        pointer.commit(
            &mut control,
            &mut decoder,
            run,
            &[(run, vec![call(1, "inbound", run)])],
        );
    }
    let mut publisher = FakePublisher::failing_on(&[2]);
    publisher.limits.max_messages = 1;

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-3");

    assert_eq!(report.published, 1, "run 1's event was accepted");
    assert_eq!(report.pending_runs, 2, "runs 2 and 3 are owed");
    assert_eq!(report.pending_rows, 2);
    assert!(report.cursor_advanced, "run 1 is fully covered");
    assert_eq!(control.cursor()["run_id"], "run-1");
}

fn publish_within(
    control: &mut FakeControl,
    decoder: &mut FakeDecoder,
    publisher: &mut FakePublisher,
    budget: PublicationBudget,
) -> EventReport {
    publish_after_commit(
        control,
        publisher,
        decoder,
        &spec(),
        CONNECTION,
        budget,
        None,
    )
}

#[test]
fn the_object_budget_takes_whole_runs_and_leaves_the_rest_for_the_next_publication() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    for index in 1..=5 {
        let run = format!("run-{index}");
        pointer.commit(
            &mut control,
            &mut decoder,
            &run,
            &[(run.as_str(), vec![call(index, "inbound", &run)])],
        );
    }
    let budget = PublicationBudget {
        max_objects: 2,
        max_events: u64::MAX,
    };
    let mut publisher = FakePublisher::accepting();

    let first = publish_within(&mut control, &mut decoder, &mut publisher, budget);
    assert_eq!(first.published, 2);
    assert_eq!(first.pending_runs, 3);
    assert_eq!(first.pending_rows, 3);
    assert_eq!(control.cursor()["run_id"], "run-2");

    let second = publish_within(&mut control, &mut decoder, &mut publisher, budget);
    assert_eq!(second.published, 2);
    assert_eq!(control.cursor()["run_id"], "run-4");

    let third = publish_within(&mut control, &mut decoder, &mut publisher, budget);
    assert_eq!(third.published, 1);
    assert_eq!(third.pending_runs, 0);
    assert_eq!(control.cursor()["run_id"], "run-5");
}

#[test]
fn a_run_larger_than_the_object_budget_is_still_published_whole() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[
            ("o1", vec![call(1, "inbound", "a")]),
            ("o2", vec![call(2, "inbound", "b")]),
            ("o3", vec![call(3, "inbound", "c")]),
        ],
    );
    let mut publisher = FakePublisher::accepting();
    let budget = PublicationBudget {
        max_objects: 1,
        max_events: u64::MAX,
    };

    let report = publish_within(&mut control, &mut decoder, &mut publisher, budget);

    assert_eq!(report.published, 3, "the run is never split");
    assert_eq!(report.pending_runs, 0);
    assert_eq!(control.cursor()["run_id"], "run-1");
}

#[test]
fn the_event_budget_defers_the_next_run_to_the_next_publication() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("o1", vec![call(1, "inbound", "a"), call(2, "inbound", "b")])],
    );
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-2",
        &[("o2", vec![call(3, "inbound", "c"), call(4, "inbound", "d")])],
    );
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-3",
        &[("o3", vec![call(5, "inbound", "e")])],
    );
    let budget = PublicationBudget {
        max_objects: 256,
        max_events: 2,
    };
    let mut publisher = FakePublisher::accepting();

    let first = publish_within(&mut control, &mut decoder, &mut publisher, budget);
    assert_eq!(first.published, 2);
    assert_eq!(first.pending_runs, 2, "runs 2 and 3 wait");
    assert_eq!(control.cursor()["run_id"], "run-1");

    let second = publish_within(&mut control, &mut decoder, &mut publisher, budget);
    assert_eq!(second.published, 2);
    assert_eq!(control.cursor()["run_id"], "run-2");

    let third = publish_within(&mut control, &mut decoder, &mut publisher, budget);
    assert_eq!(third.published, 1);
    assert_eq!(control.cursor()["run_id"], "run-3");
}

#[test]
fn an_object_that_cannot_be_read_stops_the_run_without_advancing() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("o1", vec![call(1, "inbound", "a")])],
    );
    control.outputs.remove("o1");
    let mut publisher = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert_eq!(report.error, Some(EventError::ReadFailed));
    assert_eq!(
        report.pending_runs, 1,
        "the run is owed, counted from the history"
    );
    assert_eq!(publisher.calls, 0);
    assert!(!report.cursor_advanced);
}

#[test]
fn a_cursor_that_names_a_run_the_history_does_not_hold_is_refused() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("o1", vec![call(1, "inbound", "a")])],
    );
    let bytes = serde_json::to_vec(&json!({
        "schema_version": CURSOR_SCHEMA_VERSION,
        "connection_id": CONNECTION,
        "run_id": "run-gone",
        "pointer_generation": 1,
    }))
    .expect("json");
    control
        .compare_and_swap(
            &event_cursor_path(CONNECTION),
            None,
            bytes,
            Duration::from_secs(1),
        )
        .expect("write the cursor");
    let mut publisher = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert_eq!(report.error, Some(EventError::CursorInvalid));
    assert_eq!(publisher.calls, 0);
}

#[test]
fn a_cursor_of_another_connection_or_format_is_refused() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("o1", vec![call(1, "inbound", "a")])],
    );
    let bytes = serde_json::to_vec(&json!({
        "schema_version": CURSOR_SCHEMA_VERSION,
        "connection_id": "someone-else",
        "pointer_generation": 1,
    }))
    .expect("json");
    control
        .compare_and_swap(
            &event_cursor_path(CONNECTION),
            None,
            bytes,
            Duration::from_secs(1),
        )
        .expect("write the cursor");
    let mut publisher = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert_eq!(report.error, Some(EventError::CursorInvalid));
    assert_eq!(publisher.calls, 0);
}

#[test]
fn the_cursor_moves_to_the_newest_covered_run_only() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("o1", vec![call(1, "inbound", "a")])],
    );
    let mut publisher = FakePublisher::accepting();
    publish(&mut control, &mut decoder, &mut publisher, "run-1");
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-2",
        &[("o2", vec![call(2, "outbound", "b")])],
    );

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-2");

    assert_eq!(report.published, 0, "run 2 has no matching row");
    assert!(report.cursor_advanced, "the cursor still moves past run 2");
    assert_eq!(control.cursor()["run_id"], "run-2");
}

#[test]
fn a_cursor_moved_by_another_writer_is_a_conflict_not_an_overwrite() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("o1", vec![call(1, "inbound", "a")])],
    );
    let mut publisher = FakePublisher::accepting();
    publish(&mut control, &mut decoder, &mut publisher, "run-1");
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-2",
        &[("o2", vec![call(2, "inbound", "b")])],
    );
    // The next compare-and-swap on the cursor finds another writer's generation.
    control.conflict_cursor_once = true;

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-2");

    assert_eq!(
        report.published, 1,
        "the event was accepted before the cursor moved"
    );
    assert_eq!(report.error, Some(EventError::CursorConflict));
    assert!(!report.cursor_advanced);
    assert_eq!(
        control.cursor()["run_id"],
        "run-1",
        "the cursor was not overwritten"
    );
}

#[test]
fn an_identity_is_the_same_for_the_same_row_however_often_it_is_read() {
    let first = spec()
        .message(STREAM, &call(4, "inbound", "raw-4"))
        .expect("row")
        .expect("matches");
    let again = spec()
        .message(STREAM, &call(4, "inbound", "raw-4"))
        .expect("row")
        .expect("matches");
    assert_eq!(
        first.attributes[EVENT_ID_ATTRIBUTE],
        again.attributes[EVENT_ID_ATTRIBUTE]
    );
    assert_eq!(first, again);
}

#[test]
fn a_crash_after_the_commit_is_repaired_by_an_empty_rerun() {
    // Run 1 commits its rows and the process dies before publishing. Run 2 has no rows, and its
    // history entry is empty, as production writes it. Run 2's publication must still send run 1.
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[(
            "o1",
            vec![call(1, "inbound", "r1-a"), call(2, "inbound", "r1-b")],
        )],
    );
    prepare(&mut control);
    pointer.commit(&mut control, &mut decoder, "run-2", &[]);
    let mut publisher = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-2");

    assert_eq!(report.published, 2, "run 1's events are sent by run 2");
    assert!(report.error.is_none());
    assert!(report.cursor_advanced);
    assert_eq!(control.cursor()["run_id"], "run-2");
}

#[test]
fn an_iceberg_pending_first_run_is_published_by_the_next_success() {
    // Run 1 commits, but its Iceberg snapshot is pending, so its publication is not attempted.
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("o1", vec![call(1, "inbound", "r1")])],
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-2",
        &[("o2", vec![call(2, "inbound", "r2")])],
    );
    let mut publisher = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-2");

    assert_eq!(report.published, 2);
    let keys: Vec<String> = publisher
        .accepted()
        .iter()
        .map(|message| key_of(message))
        .collect();
    assert_eq!(keys, vec!["1", "2"], "the pending run goes out first");
}

#[test]
fn a_fresh_connection_is_prepared_at_the_beginning_of_its_history() {
    let mut control = FakeControl::default();
    prepare_run(&mut control, CONNECTION).expect("prepared");
    assert_eq!(control.cursor()["run_id"], Value::Null);
}

#[test]
fn a_connection_with_history_is_prepared_at_its_newest_run() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    pointer.commit(&mut control, &mut decoder, "run-a", &[]);
    pointer.commit(&mut control, &mut decoder, "run-b", &[]);

    prepare_run(&mut control, CONNECTION).expect("prepared");

    assert_eq!(control.cursor()["run_id"], "run-b");
}

#[test]
fn preparing_keeps_an_existing_cursor_where_it_is() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("o1", vec![call(1, "inbound", "r1")])],
    );
    let mut publisher = FakePublisher::accepting();
    publish(&mut control, &mut decoder, &mut publisher, "run-1");
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-2",
        &[("o2", vec![call(2, "inbound", "r2")])],
    );

    prepare(&mut control);

    assert_eq!(
        control.cursor()["run_id"],
        "run-1",
        "preparing never moves the cursor"
    );
    let report = publish(&mut control, &mut decoder, &mut publisher, "run-2");
    assert_eq!(report.published, 1, "run 2 is still owed");
}

#[test]
fn a_cursor_the_store_cannot_be_read_or_created_refuses_the_run_as_transient() {
    let mut control = FakeControl {
        fail_cursor_io: true,
        ..FakeControl::default()
    };
    assert_eq!(
        prepare_run(&mut control, CONNECTION),
        Err(EventError::CursorUnavailable)
    );
    assert!(!control.has_cursor());
}

#[test]
fn a_cursor_write_that_fails_after_publishing_is_transient_and_repeats_the_events() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("o1", vec![call(1, "inbound", "r1")])],
    );
    let mut publisher = FakePublisher::accepting();
    control.fail_cursor_writes = true;

    let first = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert_eq!(first.published, 1, "the service accepted the event");
    assert_eq!(first.error, Some(EventError::CursorUnavailable));
    assert!(!first.cursor_advanced);

    control.fail_cursor_writes = false;
    let second = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert_eq!(second.published, 1, "the next publication sends it again");
    assert!(second.cursor_advanced);
    let ids: Vec<String> = publisher
        .attempts
        .iter()
        .flatten()
        .map(|message| message.attributes[EVENT_ID_ATTRIBUTE].clone())
        .collect();
    assert_eq!(ids[0], ids[1], "the repeat carries the same event_id");
}

/// Finding 2 of the lease review, Pub/Sub: the service accepted the batch and the answer did not arrive
/// before the timeout. The publisher reports a transport failure, the cursor stays where it was, and the
/// next publication sends the same events again with the same ids: a consumer that removes repeats by
/// `ce-id` sees each event once, and none is lost.
#[test]
fn a_batch_the_service_accepted_before_the_timeout_is_sent_again_with_the_same_ids() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[(
            "o1",
            vec![call(1, "inbound", "r1"), call(2, "inbound", "r2")],
        )],
    );
    let mut cut = FakePublisher::failing_on(&[1]);
    cut.failure = PublishFailure::Transport;

    let first = publish(&mut control, &mut decoder, &mut cut, "run-1");

    assert_eq!(
        first.published, 0,
        "the publisher cannot count what it was not told"
    );
    assert!(matches!(
        first.error,
        Some(EventError::Publish(PublishFailure::Transport))
    ));
    assert!(
        !first.cursor_advanced,
        "the cursor does not move past an unacknowledged batch"
    );
    assert_eq!(cut.attempts.len(), 1, "the service did receive the batch");

    let mut next = FakePublisher::accepting();
    let second = publish(&mut control, &mut decoder, &mut next, "run-1");

    assert!(second.error.is_none());
    assert_eq!(second.published, 2, "no event is lost");
    assert!(second.cursor_advanced);
    let ids = |messages: &[EventMessage]| -> Vec<String> {
        messages
            .iter()
            .map(|message| message.attributes[EVENT_ID_ATTRIBUTE].clone())
            .collect()
    };
    assert_eq!(
        ids(&cut.attempts[0]),
        ids(&next.attempts[0]),
        "the repeat carries the ids of the batch the service already took"
    );
    let unique: std::collections::BTreeSet<_> = ids(&next.attempts[0]).into_iter().collect();
    assert_eq!(unique.len(), 2, "one id for each event");
}

#[test]
fn a_cursor_the_store_cannot_read_publishes_nothing_and_is_transient() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("o1", vec![call(1, "inbound", "r1")])],
    );
    control.fail_cursor_io = true;
    let mut publisher = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert_eq!(report.error, Some(EventError::CursorUnavailable));
    assert_eq!(publisher.calls, 0);
}

#[test]
fn a_cursor_that_is_not_a_cursor_is_invalid_and_untouched() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("o1", vec![call(1, "inbound", "r1")])],
    );
    control
        .compare_and_swap(
            &event_cursor_path(CONNECTION),
            None,
            b"not json".to_vec(),
            Duration::from_secs(1),
        )
        .expect("the test writes the corrupt cursor");
    let mut publisher = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-1");

    assert_eq!(report.error, Some(EventError::CursorInvalid));
    assert_eq!(publisher.calls, 0);
    assert_eq!(
        control.objects[&event_cursor_path(CONNECTION)].bytes,
        b"not json".to_vec(),
        "the corrupt cursor is left for an operator"
    );
}

#[test]
fn a_schema_change_after_a_run_names_that_run_and_leaves_the_cursor_where_it_was() {
    // Run-1's object was written under schema-1 and its events are still pending when run-2 moves
    // the stream to schema-2. Run-1's rows do not decode under the stream's current schema.
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("staging/o1", vec![call(1, "inbound", "raw-1")])],
    );
    pointer.commit_run(
        &mut control,
        &mut decoder,
        "run-2",
        &[(
            STREAM,
            "schema-2",
            &[("staging/o2", vec![call(2, "inbound", "raw-2")])],
        )],
        &[(STREAM, "schema-2")],
    );
    let mut publisher = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-2");

    assert_eq!(report.error, Some(EventError::SchemaMismatch));
    assert_eq!(
        report.error_run.as_deref(),
        Some("run-1"),
        "the refusal names the run whose rows do not decode"
    );
    assert!(publisher.accepted().is_empty(), "no event passes run-1");
    assert!(!report.cursor_advanced);
    assert_eq!(report.cursor_run_id, None, "the cursor stays where it was");
    assert_eq!(report.pending_runs, 2, "both runs stay pending");
    assert_eq!(control.cursor()["run_id"], Value::Null);
}

#[test]
fn a_stream_that_left_the_pointer_names_its_run_and_leaves_the_cursor_where_it_was() {
    // Run-1 wrote the stream; run-2 wrote another stream, and the pointer no longer holds the first.
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("staging/o1", vec![call(1, "inbound", "raw-1")])],
    );
    pointer.commit_run(
        &mut control,
        &mut decoder,
        "run-2",
        &[(
            "other",
            "schema-1",
            &[("staging/o2", vec![call(2, "inbound", "raw-2")])],
        )],
        &[("other", "schema-1")],
    );
    let mut publisher = FakePublisher::accepting();

    let report = publish(&mut control, &mut decoder, &mut publisher, "run-2");

    assert_eq!(report.error, Some(EventError::StreamRemoved));
    assert_eq!(report.error_run.as_deref(), Some("run-1"));
    assert!(publisher.accepted().is_empty());
    assert_eq!(report.cursor_run_id, None, "the cursor stays where it was");
}
/// The keys of the events a publisher accepted, in order.
fn accepted_keys(publisher: &FakePublisher) -> Vec<String> {
    publisher
        .accepted()
        .iter()
        .map(|message| key_of(message))
        .collect()
}

#[test]
fn a_publication_covers_no_run_past_the_snapshot_it_was_given() {
    // Run-2 commits after run-1's snapshot was taken, and before run-1's events are published.
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("staging/o1", vec![call(1, "inbound", "raw-1")])],
    );
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-2",
        &[("staging/o2", vec![call(2, "inbound", "raw-2")])],
    );
    let mut publisher = FakePublisher::accepting();

    let report = publish_through(&mut control, &mut decoder, &mut publisher, Some("run-1"));

    assert_eq!(
        accepted_keys(&publisher),
        ["1"],
        "only run-1's event goes out"
    );
    assert_eq!(report.cursor_run_id.as_deref(), Some("run-1"));
    assert_eq!(report.pending_runs, 1, "run-2 waits for its own snapshot");
    assert_eq!(report.pending_rows, 1);

    let mut later = FakePublisher::accepting();
    let report = publish_through(&mut control, &mut decoder, &mut later, Some("run-2"));

    assert_eq!(accepted_keys(&later), ["2"]);
    assert_eq!(report.cursor_run_id.as_deref(), Some("run-2"));
    assert_eq!(report.pending_runs, 0);
}

#[test]
fn a_snapshot_the_cursor_already_passed_publishes_nothing_and_moves_nothing() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("staging/o1", vec![call(1, "inbound", "raw-1")])],
    );
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-2",
        &[("staging/o2", vec![call(2, "inbound", "raw-2")])],
    );
    let mut publisher = FakePublisher::accepting();
    publish(&mut control, &mut decoder, &mut publisher, "run-2");
    let mut again = FakePublisher::accepting();

    let report = publish_through(&mut control, &mut decoder, &mut again, Some("run-1"));

    assert!(again.accepted().is_empty());
    assert!(!report.cursor_advanced);
    assert_eq!(
        report.cursor_run_id.as_deref(),
        Some("run-2"),
        "the cursor is not moved back"
    );
}

#[test]
fn preparing_says_where_the_cursor_stood_so_an_idle_run_knows_what_is_pending() {
    use crate::events::CursorBefore;
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    pointer.commit(&mut control, &mut decoder, "run-a", &[]);
    // Created at the newest run: nothing waits.
    let created = prepare_run(&mut control, CONNECTION).expect("prepared");
    assert_eq!(created, CursorBefore::At(Some("run-a".into())));
    assert!(!created.pending(Some("run-a")));
    pointer.commit(&mut control, &mut decoder, "run-b", &[]);
    // Read where it is, without moving it: run-b's events wait.
    let stood = prepare_run(&mut control, CONNECTION).expect("prepared");
    assert_eq!(stood, CursorBefore::At(Some("run-a".into())));
    assert!(stood.pending(Some("run-b")));
    assert!(
        stood.pending(None),
        "an unknown history is treated as pending"
    );
    // A cursor that does not decode is left to the publication, which reports it.
    control.put(&event_cursor_path(CONNECTION), b"not json".to_vec());
    let unknown = prepare_run(&mut control, CONNECTION).expect("prepared");
    assert_eq!(unknown, CursorBefore::Unknown);
    assert!(unknown.pending(Some("run-b")));
}

#[test]
fn an_idle_run_publishes_pending_events_once_and_then_finds_nothing_pending() {
    use crate::events::CursorBefore;
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "run-1",
        &[("o1", vec![call(1, "inbound", "r1")])],
    );
    // The committing run's publication failed: its event waits.
    let mut failing = FakePublisher::failing_on(&[1]);
    let report = publish(&mut control, &mut decoder, &mut failing, "run-1");
    assert_eq!(report.published, 0);
    // An idle run reads the cursor in its baseline and sees run-1 pending, so it publishes.
    let before = prepare_run(&mut control, CONNECTION).expect("prepared");
    assert_eq!(before, CursorBefore::At(None));
    assert!(before.pending(Some("run-1")));
    let mut publisher = FakePublisher::accepting();
    let report = publish(&mut control, &mut decoder, &mut publisher, "idle-1");
    assert_eq!(report.published, 1);
    assert_eq!(report.cursor_run_id.as_deref(), Some("run-1"));
    // The next idle run finds the cursor at the newest committed run: nothing to publish, and it
    // makes no publication call.
    let before = prepare_run(&mut control, CONNECTION).expect("prepared");
    assert_eq!(before, CursorBefore::At(Some("run-1".into())));
    assert!(!before.pending(Some("run-1")));
    assert_eq!(publisher.accepted().len(), 1, "the event went out once");
}

#[path = "delta_tests.rs"]
mod delta_tests;

#[test]
fn opted_in_commit_notification_retries_after_rows_are_acknowledged() {
    use crate::downstream_trigger::{CommitNotification, RUN_COMMITTED_EVENT_TYPE};

    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    let spec = spec_with(&json!({
        "topic": TOPIC,
        "source": SOURCE,
        "key": "{{ record['id'] }}",
        "commit_notifications": true,
    }));
    prepare(&mut control);
    pointer.commit(
        &mut control,
        &mut decoder,
        "new-run",
        &[("o1", vec![call(1, "inbound", "new")])],
    );
    let mut publisher = FakePublisher::failing_on(&[2]);
    publisher.limits.max_messages = 1;
    let publish =
        |control: &mut FakeControl, decoder: &mut FakeDecoder, publisher: &mut FakePublisher| {
            publish_after_commit(
                control,
                publisher,
                decoder,
                &spec,
                CONNECTION,
                PublicationBudget::default(),
                None,
            )
        };

    let first = publish(&mut control, &mut decoder, &mut publisher);
    assert_eq!(first.published, 1);
    assert_eq!(first.pending_runs, 1);
    let second = publish(&mut control, &mut decoder, &mut publisher);
    assert_eq!(second.published, 1);
    assert_eq!(second.pending_runs, 0);
    assert_eq!(publisher.attempts[1], publisher.attempts[2]);
    let message = &publisher.attempts[2][0];
    assert_eq!(message.attributes["ce-type"], RUN_COMMITTED_EVENT_TYPE);
    let notification: CommitNotification = serde_json::from_slice(&message.payload).unwrap();
    assert_eq!(notification.connection_id, CONNECTION);
    assert_eq!(notification.run_id, "new-run");
    assert_eq!(notification.streams, vec![STREAM.to_owned()]);
    assert_eq!(
        publish(&mut control, &mut decoder, &mut publisher).published,
        0
    );
}

#[test]
fn empty_run_notification_is_retried_before_cursor_advances() {
    let (mut control, mut decoder, mut pointer) = (
        FakeControl::default(),
        FakeDecoder::default(),
        Pointer::new(),
    );
    let spec = spec_with(&json!({
        "topic": TOPIC, "source": SOURCE, "key": "{{ record['id'] }}",
        "commit_notifications": true,
    }));
    prepare(&mut control);
    pointer.commit(&mut control, &mut decoder, "empty-run", &[]);
    let mut publisher = FakePublisher::failing_on(&[1]);
    let publish =
        |control: &mut FakeControl, decoder: &mut FakeDecoder, publisher: &mut FakePublisher| {
            publish_after_commit(
                control,
                publisher,
                decoder,
                &spec,
                CONNECTION,
                PublicationBudget::default(),
                None,
            )
        };
    let first = publish(&mut control, &mut decoder, &mut publisher);
    assert_eq!(first.pending_runs, 1);
    assert!(!first.cursor_advanced);
    let second = publish(&mut control, &mut decoder, &mut publisher);
    assert_eq!(second.pending_runs, 0);
    assert_eq!(second.published, 1);
    assert_eq!(publisher.attempts[0], publisher.attempts[1]);
    assert_eq!(control.cursor()["run_id"], "empty-run");
}
