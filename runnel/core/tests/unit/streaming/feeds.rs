//! The event stream and NDJSON feeds over connections the test writes into by hand.
use super::{QUICK, ScriptLink, Wire, opened, pipe};
use crate::streaming::{
    EventDecoder, EventStreamFeed, FeedError, FeedPoll, LineFeed, OnClose, PositionSource,
    RecordFeed,
};
use serde_json::json;
use std::time::Duration;

fn events(on_close: OnClose, max_event_bytes: usize) -> EventStreamFeed {
    EventStreamFeed::new(
        EventDecoder::new(vec!["items".into()], PositionSource::EventId, Vec::new()),
        Duration::from_secs(30),
        max_event_bytes,
        on_close,
    )
}

fn lines(on_close: OnClose, max_event_bytes: usize) -> LineFeed {
    LineFeed::new(
        EventDecoder::new(
            vec!["items".into()],
            PositionSource::Field(vec!["seq".into()]),
            Vec::new(),
        ),
        Duration::from_secs(30),
        max_event_bytes,
        on_close,
    )
}

fn item(poll: FeedPoll) -> crate::streaming::FeedItem {
    match poll {
        FeedPoll::Item(item) => item,
        other => panic!("expected an item, got {other:?}"),
    }
}

#[test]
fn an_event_stream_yields_records_and_the_event_id_as_position() {
    let (wire, body) = pipe();
    let mut link = ScriptLink::default();
    link.answers
        .push_back(Ok(opened("text/event-stream; charset=utf-8", body)));
    let mut feed = events(OnClose::Reconnect, 4096);
    feed.connect(None, &mut link).unwrap();
    assert_eq!(link.opens, [None]);

    assert_eq!(
        feed.poll(QUICK).unwrap(),
        FeedPoll::Idle,
        "nothing has arrived"
    );
    wire.send(Wire::Bytes(
        b": hello\nid: 41\ndata: {\"items\": [{\"a\": 1}, {\"a\": 2}]}\n\n".to_vec(),
    ))
    .unwrap();
    let first = item(feed.poll(Duration::from_secs(5)).unwrap());
    assert_eq!(first.records, [json!({"a": 1}), json!({"a": 2})]);
    assert_eq!(first.position.as_deref(), Some("41"));
}

#[test]
fn an_event_type_the_manifest_does_not_read_moves_the_position_and_yields_no_record() {
    let (wire, body) = pipe();
    let mut link = ScriptLink::default();
    link.answers
        .push_back(Ok(opened("text/event-stream", body)));
    let mut feed = EventStreamFeed::new(
        EventDecoder::new(
            vec!["items".into()],
            PositionSource::EventId,
            vec!["update".into()],
        ),
        Duration::from_secs(30),
        4096,
        OnClose::Reconnect,
    );
    feed.connect(None, &mut link).unwrap();
    wire.send(Wire::Bytes(
        b"id: 1\nevent: heartbeat\ndata: {}\n\nid: 2\nevent: update\ndata: {\"items\": [{\"a\": 1}]}\n\n"
            .to_vec(),
    ))
    .unwrap();
    let skipped = item(feed.poll(Duration::from_secs(5)).unwrap());
    assert!(skipped.records.is_empty());
    assert_eq!(skipped.position.as_deref(), Some("1"));
    let read = item(feed.poll(Duration::from_secs(5)).unwrap());
    assert_eq!(read.records.len(), 1);
    assert_eq!(read.position.as_deref(), Some("2"));
}

#[test]
fn a_lost_connection_reports_a_disconnect_and_reopens_from_the_committed_position() {
    let (wire, body) = pipe();
    let (wire_again, body_again) = pipe();
    let mut link = ScriptLink::default();
    link.answers
        .push_back(Ok(opened("text/event-stream", body)));
    link.answers
        .push_back(Ok(opened("text/event-stream", body_again)));
    let mut feed = events(OnClose::Reconnect, 4096);
    feed.connect(None, &mut link).unwrap();
    wire.send(Wire::Bytes(
        b"id: 1\ndata: {\"items\": [{\"a\": 1}]}\n\nid: 2\ndata: {\"items\": [{\"a\": 2}]}\n\nid: 3\ndata: {\"it".to_vec(),
    ))
    .unwrap();
    wire.send(Wire::Reset).unwrap();
    assert_eq!(
        item(feed.poll(Duration::from_secs(5)).unwrap())
            .position
            .as_deref(),
        Some("1")
    );
    assert_eq!(
        item(feed.poll(Duration::from_secs(5)).unwrap())
            .position
            .as_deref(),
        Some("2")
    );
    // The event cut off at `id: 3` is not delivered.
    assert_eq!(
        feed.poll(Duration::from_secs(5)),
        Err(FeedError::Disconnected)
    );

    // The host committed through 1 only: the next connection asks from 1.
    feed.abandon();
    feed.connect(Some("1"), &mut link).unwrap();
    assert_eq!(link.opens, [None, Some("1".to_owned())]);
    wire_again
        .send(Wire::Bytes(
            b"id: 2\ndata: {\"items\": [{\"a\": 2}]}\n\n".to_vec(),
        ))
        .unwrap();
    assert_eq!(
        item(feed.poll(Duration::from_secs(5)).unwrap())
            .position
            .as_deref(),
        Some("2")
    );
}

#[test]
fn a_clean_end_reconnects_for_an_event_stream_and_finishes_when_the_manifest_says_so() {
    for (on_close, expected) in [
        // The server finished a response: the protocol working, not a failure.
        (OnClose::Reconnect, Err(FeedError::Reconnect)),
        (OnClose::Finish, Ok(FeedPoll::End)),
    ] {
        let (wire, body) = pipe();
        let mut link = ScriptLink::default();
        link.answers
            .push_back(Ok(opened("text/event-stream", body)));
        let mut feed = events(on_close, 4096);
        feed.connect(None, &mut link).unwrap();
        drop(wire);
        assert_eq!(feed.poll(Duration::from_secs(5)), expected);
    }
}

#[test]
fn an_answer_that_is_not_an_event_stream_is_refused_and_204_ends_the_stream() {
    let (_wire, body) = pipe();
    let mut link = ScriptLink::default();
    link.answers.push_back(Ok(opened("text/html", body)));
    let mut feed = events(OnClose::Reconnect, 4096);
    assert_eq!(feed.connect(None, &mut link), Err(FeedError::Refused));

    let (_wire, body) = pipe();
    let mut no_content = opened("text/event-stream", body);
    no_content.status = 204;
    link.answers.push_back(Ok(no_content));
    feed.connect(None, &mut link).unwrap();
    assert_eq!(feed.poll(QUICK), Ok(FeedPoll::End));
}

#[test]
fn an_event_over_the_maximum_is_refused_and_not_delivered() {
    let (wire, body) = pipe();
    let mut link = ScriptLink::default();
    link.answers
        .push_back(Ok(opened("text/event-stream", body)));
    let mut feed = events(OnClose::Reconnect, 64);
    feed.connect(None, &mut link).unwrap();
    let big = format!(
        "data: {{\"items\": [{{\"a\": \"{}\"}}]}}\n\n",
        "x".repeat(200)
    );
    wire.send(Wire::Bytes(big.into_bytes())).unwrap();
    assert_eq!(
        feed.poll(Duration::from_secs(5)),
        Err(FeedError::EventTooLarge)
    );
}

#[test]
fn an_event_that_is_not_json_is_malformed() {
    let (wire, body) = pipe();
    let mut link = ScriptLink::default();
    link.answers
        .push_back(Ok(opened("text/event-stream", body)));
    let mut feed = events(OnClose::Reconnect, 4096);
    feed.connect(None, &mut link).unwrap();
    wire.send(Wire::Bytes(b"data: not json\n\n".to_vec()))
        .unwrap();
    assert_eq!(feed.poll(Duration::from_secs(5)), Err(FeedError::Malformed));
}

#[test]
fn a_connection_that_stays_silent_for_the_idle_timeout_is_dropped() {
    let (_wire, body) = pipe();
    let mut link = ScriptLink::default();
    link.answers
        .push_back(Ok(opened("text/event-stream", body)));
    let mut feed = EventStreamFeed::new(
        EventDecoder::new(Vec::new(), PositionSource::EventId, Vec::new()),
        Duration::from_millis(60),
        4096,
        OnClose::Reconnect,
    );
    feed.connect(None, &mut link).unwrap();
    assert_eq!(
        feed.poll(Duration::from_secs(5)),
        Err(FeedError::Disconnected)
    );
}

#[test]
fn a_body_that_stopped_at_its_byte_limit_is_a_disconnect_even_when_the_manifest_finishes() {
    let (wire, body) = pipe();
    let mut link = ScriptLink::default();
    let mut stream = opened("text/event-stream", body);
    stream.byte_limit = Some(8);
    link.answers.push_back(Ok(stream));
    let mut feed = events(OnClose::Finish, 4096);
    feed.connect(None, &mut link).unwrap();
    wire.send(Wire::Bytes(b"id: 1\ndata: {}\n\n".to_vec()))
        .unwrap();
    drop(wire);
    // The whole event arrived, then the body ended past its limit: not the end of the stream.
    assert_eq!(
        item(feed.poll(Duration::from_secs(5)).unwrap())
            .position
            .as_deref(),
        Some("1")
    );
    assert_eq!(
        feed.poll(Duration::from_secs(5)),
        Err(FeedError::Disconnected)
    );
}

#[test]
fn lines_of_json_yield_records_and_a_field_of_the_line_as_position() {
    let (wire, body) = pipe();
    let mut link = ScriptLink::default();
    link.answers
        .push_back(Ok(opened("application/x-ndjson", body)));
    let mut feed = lines(OnClose::Finish, 4096);
    feed.connect(Some("9"), &mut link).unwrap();
    assert_eq!(link.opens, [Some("9".to_owned())]);
    wire.send(Wire::Bytes(
        b"{\"seq\": 10, \"items\": [{\"a\": 1}]}\r\n\n  \n{\"seq\": \"11\", \"items\": []}\n{\"seq\": 12, \"it"
            .to_vec(),
    ))
    .unwrap();
    let first = item(feed.poll(Duration::from_secs(5)).unwrap());
    assert_eq!(first.records, [json!({"a": 1})]);
    assert_eq!(first.position.as_deref(), Some("10"));
    let second = item(feed.poll(Duration::from_secs(5)).unwrap());
    assert!(second.records.is_empty());
    assert_eq!(second.position.as_deref(), Some("11"));
    drop(wire);
    // The line cut off before its line feed is dropped, and the stream ends.
    assert_eq!(feed.poll(Duration::from_secs(5)), Ok(FeedPoll::End));
}

#[test]
fn a_line_over_the_maximum_or_not_json_fails_the_stream() {
    let (wire, body) = pipe();
    let mut link = ScriptLink::default();
    link.answers
        .push_back(Ok(opened("application/x-ndjson", body)));
    let mut feed = lines(OnClose::Finish, 32);
    feed.connect(None, &mut link).unwrap();
    wire.send(Wire::Bytes(
        format!("{{\"seq\": 1, \"pad\": \"{}\"}}\n", "x".repeat(64)).into_bytes(),
    ))
    .unwrap();
    assert_eq!(
        feed.poll(Duration::from_secs(5)),
        Err(FeedError::EventTooLarge)
    );

    let (wire, body) = pipe();
    link.answers
        .push_back(Ok(opened("application/x-ndjson", body)));
    let mut feed = lines(OnClose::Finish, 4096);
    feed.connect(None, &mut link).unwrap();
    wire.send(Wire::Bytes(b"not json\n".to_vec())).unwrap();
    assert_eq!(feed.poll(Duration::from_secs(5)), Err(FeedError::Malformed));
}
