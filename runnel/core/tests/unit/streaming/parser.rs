//! The event stream parser against the rules of the standard it follows.
use crate::streaming::FeedError;
use crate::streaming::event_stream::EventParser;

fn parse(input: &[u8]) -> Vec<(Option<String>, Option<String>, String)> {
    let mut parser = EventParser::new(1024, None);
    parser.push(input).unwrap();
    std::iter::from_fn(|| parser.pop())
        .map(|event| {
            (
                event.id,
                event.event_type,
                String::from_utf8(event.data).unwrap(),
            )
        })
        .collect()
}

#[test]
fn a_blank_line_dispatches_an_event_and_data_lines_join_with_a_line_feed() {
    let events = parse(b"data: one\ndata: two\n\ndata: three\n\n");
    assert_eq!(
        events,
        vec![
            (None, None, "one\ntwo".to_owned()),
            (None, None, "three".to_owned())
        ]
    );
}

#[test]
fn all_three_line_endings_end_a_line() {
    let events = parse(b"data: a\r\n\r\ndata: b\r\rdata: c\n\n");
    let data: Vec<&str> = events.iter().map(|event| event.2.as_str()).collect();
    assert_eq!(data, ["a", "b", "c"]);
}

#[test]
fn comments_unknown_fields_and_events_without_data_are_not_dispatched() {
    let events = parse(b": keep-alive\nfoo: bar\nevent: ping\n\nid: 7\n\ndata: x\n\n");
    assert_eq!(events.len(), 1);
    // The id of the data-less event stays in force: the standard keeps the last event id.
    assert_eq!(events[0].0.as_deref(), Some("7"));
    assert_eq!(events[0].1, None);
}

#[test]
fn one_leading_space_after_the_colon_is_dropped_and_a_bare_field_is_empty() {
    let events = parse(b"data:  two spaces\n\ndata\n\n");
    assert_eq!(events[0].2, " two spaces");
    assert_eq!(events[1].2, "");
}

#[test]
fn the_last_event_id_persists_and_an_id_with_a_nul_is_ignored() {
    let events = parse(b"id: 1\ndata: a\n\ndata: b\n\nid: 2\0x\ndata: c\n\nid: 3\ndata: d\n\n");
    let ids: Vec<Option<&str>> = events.iter().map(|event| event.0.as_deref()).collect();
    assert_eq!(ids, [Some("1"), Some("1"), Some("1"), Some("3")]);
}

#[test]
fn an_event_type_applies_to_one_event_only() {
    let events = parse(b"event: tick\ndata: a\n\nevent: tick\nevent:\ndata: b\n\n");
    assert_eq!(events[0].1.as_deref(), Some("tick"));
    assert_eq!(events[1].1, None);
}

#[test]
fn a_byte_order_mark_at_the_start_is_dropped() {
    let events = parse(b"\xEF\xBB\xBFdata: a\n\n");
    assert_eq!(events[0].2, "a");
}

#[test]
fn bytes_in_any_split_give_the_same_events() {
    let input = b"id: 1\r\ndata: a\r\n\r\n: c\r\nevent: x\r\ndata: b\r\ndata: c\r\n\r\n";
    let whole = parse(input);
    let mut parser = EventParser::new(1024, None);
    for byte in input {
        parser.push(&[*byte]).unwrap();
    }
    let split: Vec<_> = std::iter::from_fn(|| parser.pop())
        .map(|event| {
            (
                event.id,
                event.event_type,
                String::from_utf8(event.data).unwrap(),
            )
        })
        .collect();
    assert_eq!(whole, split);
    assert_eq!(whole.len(), 2);
}

#[test]
fn an_event_cut_off_before_its_blank_line_is_never_dispatched() {
    let mut parser = EventParser::new(1024, None);
    parser.push(b"data: whole\n\ndata: partial\n").unwrap();
    parser.finish();
    assert_eq!(parser.pop().unwrap().data, b"whole");
    assert!(parser.pop().is_none());
}

#[test]
fn a_retry_field_of_digits_sets_the_reconnection_time() {
    let mut parser = EventParser::new(1024, None);
    parser.push(b"retry: 1500\n\nretry: soon\n\n").unwrap();
    assert_eq!(parser.retry(), Some(std::time::Duration::from_millis(1500)));
}

#[test]
fn an_event_or_a_line_over_the_maximum_fails_the_stream() {
    let mut parser = EventParser::new(16, None);
    assert_eq!(
        parser.push(b"data: 0123456789\ndata: 0123456789\n\n"),
        Err(FeedError::EventTooLarge)
    );
    let mut parser = EventParser::new(16, None);
    assert_eq!(
        parser.push(&[b'x'; 17]),
        Err(FeedError::EventTooLarge),
        "a line with no end is bounded too"
    );
}
