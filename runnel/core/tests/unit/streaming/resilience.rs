//! Quiet connections, record caps and the reconnect budget, against real feeds where the
//! failure was in how a feed and the committer count a connection that ended.
use super::{ModelFeed, QUICK, ScriptLink, Wire, control, limits, opened, pipe, session};
use crate::execution::ExecutionError;
use crate::streaming::{
    BatchEnd, BatchLimits, Committer, EventDecoder, EventStreamFeed, FeedError, FeedPoll, LineFeed,
    OnClose, PositionSource, Reconnect, RecordFeed, SessionLimits,
};
use serde_json::json;
use std::time::{Duration, Instant};

fn ndjson() -> LineFeed {
    LineFeed::new(
        EventDecoder::new(
            vec!["items".into()],
            PositionSource::Field(vec!["seq".into()]),
            Vec::new(),
        ),
        Duration::from_secs(30),
        4096,
        OnClose::Reconnect,
    )
}

fn events(idle: Duration) -> EventStreamFeed {
    EventStreamFeed::new(
        EventDecoder::new(vec!["items".into()], PositionSource::EventId, Vec::new()),
        idle,
        4096,
        OnClose::Reconnect,
    )
}

fn exhausted() -> FeedError {
    FeedError::Host(ExecutionError::StreamReconnectsExhausted)
}

#[test]
fn a_long_polling_endpoint_that_answers_empty_again_and_again_never_exhausts_the_attempts() {
    let mut link = ScriptLink::default();
    // Eight empty answers in a row, twice the attempts the session allows.
    for _ in 0..8 {
        let (wire, body) = pipe();
        drop(wire);
        link.answers
            .push_back(Ok(opened("application/x-ndjson", body)));
    }
    let (wire, body) = pipe();
    link.answers
        .push_back(Ok(opened("application/x-ndjson", body)));
    wire.send(Wire::Bytes(
        b"{\"seq\": 1, \"items\": [{\"a\": 1}]}\n".to_vec(),
    ))
    .unwrap();
    let mut committer = Committer::new(ndjson(), limits(1, 1_000), session(30_000));
    let started = Instant::now();
    let batch = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(batch.records, [json!({"a": 1})]);
    assert_eq!(
        link.opens.len(),
        9,
        "every completed answer opens the next request"
    );
    // Nothing is hammered: a connection opens at least the initial delay (5 ms) after the last.
    assert!(started.elapsed() >= Duration::from_millis(40));
}

#[test]
fn keep_alive_bytes_then_the_request_timeout_are_a_clean_reconnect_and_not_a_failure() {
    let mut link = ScriptLink::default();
    let mut wires = Vec::new();
    for _ in 0..6 {
        let (wire, body) = pipe();
        wire.send(Wire::Bytes(b": keep-alive\n\n".to_vec()))
            .unwrap();
        wire.send(Wire::TimedOut).unwrap();
        wires.push(wire);
        link.answers
            .push_back(Ok(opened("text/event-stream", body)));
    }
    let (wire, body) = pipe();
    wire.send(Wire::Bytes(
        b"id: 7\ndata: {\"items\": [{\"a\": 1}]}\n\n".to_vec(),
    ))
    .unwrap();
    link.answers
        .push_back(Ok(opened("text/event-stream", body)));
    let mut committer = Committer::new(
        events(Duration::from_secs(30)),
        limits(1, 1_000),
        session(30_000),
    );
    let batch = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(batch.position.as_deref(), Some("7"));
    assert_eq!(link.opens.len(), 7);
}

#[test]
fn a_timeout_before_any_byte_and_a_reset_are_failures_and_still_count() {
    for timed_out in [true, false] {
        let mut link = ScriptLink::default();
        for _ in 0..4 {
            let (wire, body) = pipe();
            // A timeout after bytes is clean; these connections carried none, or were reset.
            wire.send(if timed_out {
                Wire::TimedOut
            } else {
                Wire::Reset
            })
            .unwrap();
            link.answers
                .push_back(Ok(opened("text/event-stream", body)));
        }
        let mut committer = Committer::new(
            events(Duration::from_secs(30)),
            limits(1, 1_000),
            session(30_000),
        );
        assert_eq!(
            committer.next_batch(&mut link, &control()).unwrap_err(),
            exhausted()
        );
    }
}

#[test]
fn time_the_consumer_spends_publishing_does_not_make_a_connection_idle() {
    let (wire, body) = pipe();
    let mut link = ScriptLink::default();
    link.answers
        .push_back(Ok(opened("text/event-stream", body)));
    let mut feed = events(Duration::from_millis(100));
    feed.connect(None, &mut link).unwrap();
    wire.send(Wire::Bytes(
        b"id: 1\ndata: {\"items\": [{\"a\": 1}]}\n\n".to_vec(),
    ))
    .unwrap();
    // The destination takes three times the idle timeout to commit the last batch.
    std::thread::sleep(Duration::from_millis(300));
    match feed.poll(Duration::from_secs(5)) {
        Ok(FeedPoll::Item(item)) => assert_eq!(item.position.as_deref(), Some("1")),
        other => panic!("the queued event is read before the connection can be idle: {other:?}"),
    }
    // A connection that really is silent for the timeout still ends.
    assert_eq!(
        feed.poll(Duration::from_secs(5)),
        Err(FeedError::Disconnected)
    );
}

#[test]
fn an_event_is_never_split_and_a_record_cap_is_a_hard_bound_for_a_batch() {
    let feed = ModelFeed::with(6);
    {
        let mut model = feed.0.lock().unwrap();
        model.fan = 3;
        model.end_after = Some(6);
    }
    let mut committer = Committer::new(feed, limits(1_000, 1_000), session(30_000));
    let mut link = ScriptLink::default();
    let mut control = control();
    control.max_records = Some(5);
    control.max_event_records = Some(5);
    let mut numbers = Vec::new();
    loop {
        let batch = committer.next_batch(&mut link, &control).unwrap();
        assert!(batch.records.len() <= 5, "no batch passes the cap");
        numbers.extend(batch.records.iter().map(|r| r["n"].as_i64().unwrap()));
        committer.confirm(&batch).unwrap();
        if batch.end.is_final() {
            break;
        }
        assert_eq!(batch.end, BatchEnd::Records);
    }
    assert_eq!(
        numbers,
        [1, 1, 1, 2, 2, 2, 3, 3, 3, 4, 4, 4, 5, 5, 5, 6, 6, 6],
        "every event comes once, whole and in order"
    );
}

#[test]
fn an_event_with_more_records_than_the_run_may_ever_read_fails_with_a_named_error() {
    let feed = ModelFeed::with(1);
    feed.0.lock().unwrap().fan = 7;
    let mut committer = Committer::new(feed, limits(1_000, 1_000), session(30_000));
    let mut link = ScriptLink::default();
    let mut control = control();
    control.max_records = Some(5);
    control.max_event_records = Some(5);
    assert_eq!(
        committer.next_batch(&mut link, &control).unwrap_err(),
        FeedError::EventTooManyRecords
    );
    assert_eq!(
        ExecutionError::from(FeedError::EventTooManyRecords).code(),
        "RNL-EXECUTION-STREAM-EVENT-TOO-MANY-RECORDS"
    );
}

#[test]
fn an_event_that_only_the_rest_of_this_run_cannot_hold_waits_for_the_next_run() {
    let feed = ModelFeed::with(1);
    feed.0.lock().unwrap().fan = 3;
    let mut committer = Committer::new(feed, limits(1_000, 1_000), session(30_000));
    let mut link = ScriptLink::default();
    // The run has room for two records, and may read five in all.
    let mut tight = control();
    tight.max_records = Some(2);
    tight.max_event_records = Some(5);
    let first = committer.next_batch(&mut link, &tight).unwrap();
    assert!(first.records.is_empty());
    assert_eq!(first.end, BatchEnd::Records);
    // The next run starts with its whole room, and the event is the first of its batch.
    let mut roomy = control();
    roomy.max_records = Some(5);
    roomy.max_event_records = Some(5);
    let second = committer.next_batch(&mut link, &roomy).unwrap();
    assert_eq!(second.records.len(), 3);
    assert_eq!(second.position.as_deref(), Some("1"));
}

#[test]
fn an_abandoned_batch_takes_the_held_back_event_with_it_and_reads_it_again_from_the_position() {
    let feed = ModelFeed::with(3);
    feed.0.lock().unwrap().fan = 3;
    let mut committer = Committer::new(feed.clone(), limits(1_000, 1_000), session(30_000));
    let mut link = ScriptLink::default();
    let mut control = control();
    control.max_records = Some(5);
    control.max_event_records = Some(5);
    let first = committer.next_batch(&mut link, &control).unwrap();
    assert_eq!(first.position.as_deref(), Some("1"));
    // The destination fails: event 2 was held back, and nothing is committed.
    committer.abandon();
    let again = committer.next_batch(&mut link, &control).unwrap();
    assert_eq!(
        again.position.as_deref(),
        Some("1"),
        "event 1 comes again, not event 2"
    );
    assert_eq!(feed.0.lock().unwrap().connects, [None, None]);
}

#[test]
fn with_one_attempt_the_whole_events_read_before_a_drop_are_published_first() {
    let feed = ModelFeed::with(6);
    feed.0.lock().unwrap().drop_after = Some(3);
    let one_attempt = SessionLimits {
        max_duration: Duration::from_secs(30),
        reconnect: Reconnect {
            initial: Duration::from_millis(5),
            max: Duration::from_millis(20),
            attempts: 1,
        },
    };
    let mut committer = Committer::new(feed, limits(100, 10_000), one_attempt);
    let mut link = ScriptLink::default();
    let first = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(
        first.records.len(),
        3,
        "the three whole events are returned"
    );
    assert_eq!(first.end, BatchEnd::Disconnected);
    committer.confirm(&first).unwrap();
    // The drop counts against the one attempt when the next connection is due.
    assert_eq!(
        committer.next_batch(&mut link, &control()).unwrap_err(),
        exhausted()
    );
}

#[test]
fn a_deadline_that_passes_while_the_server_is_down_ends_the_call_and_not_the_session() {
    let feed = ModelFeed::with(1);
    feed.0.lock().unwrap().refuse_connects = 100;
    let slow = SessionLimits {
        max_duration: Duration::from_secs(30),
        reconnect: Reconnect {
            initial: Duration::from_millis(200),
            max: Duration::from_millis(200),
            attempts: 4,
        },
    };
    let mut committer = Committer::new(
        feed,
        BatchLimits {
            max_records: 10,
            window: Duration::from_secs(1),
            max_bytes: 1 << 20,
        },
        slow,
    );
    let mut link = ScriptLink::default();
    let mut control = control();
    control.until = Some(Instant::now() + Duration::from_millis(60) + QUICK);
    let batch = committer.next_batch(&mut link, &control).unwrap();
    assert_eq!(batch.end, BatchEnd::HostDeadline);
    assert!(batch.records.is_empty());
}

#[test]
fn a_reconnect_waits_as_long_as_the_server_asked_and_not_by_its_own_backoff() {
    // The session's own backoff is 5 ms to 20 ms; the server asked for 300 ms after the refusal.
    let feed = ModelFeed::with(1);
    feed.0.lock().unwrap().refuse_connects = 1;
    let mut committer = Committer::new(feed, limits(1, 1_000), session(30_000));
    let mut link = ScriptLink::default();
    link.asked.push_back(Duration::from_millis(300));
    let started = Instant::now();
    let batch = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(batch.records, [json!({"n": 1})]);
    assert!(
        started.elapsed() >= Duration::from_millis(300),
        "the connection came back before the wait the server asked for"
    );
}

#[test]
fn a_refusal_that_asked_for_nothing_keeps_the_sessions_own_backoff() {
    let feed = ModelFeed::with(1);
    feed.0.lock().unwrap().refuse_connects = 1;
    let mut committer = Committer::new(feed, limits(1, 1_000), session(30_000));
    let mut link = ScriptLink::default();
    let started = Instant::now();
    let batch = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(batch.records, [json!({"n": 1})]);
    assert!(started.elapsed() < Duration::from_millis(300));
}
