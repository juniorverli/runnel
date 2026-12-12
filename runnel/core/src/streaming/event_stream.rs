//! Server-sent events: the parser and the feed.
//!
//! The parser follows the event stream format of the WHATWG HTML Living Standard (section
//! "Server-sent events", the parsing and the processing model):
//!
//! * the stream is UTF-8; a leading byte order mark is dropped;
//! * a line ends with CRLF, LF or CR, and an empty line dispatches the event being built;
//! * a line that starts with `:` is a comment (keep-alive servers send them) and is ignored;
//! * a line is `field: value` (one space after the colon is dropped) or a field name alone;
//! * the fields are `event`, `data`, `id` and `retry`, and an unknown field is ignored;
//! * several `data` lines join with a line feed, and one trailing line feed is removed;
//! * an event with no `data` line is not dispatched, and an `id` that contains a NUL is ignored;
//! * the last event id persists from event to event and across reconnects, and is what a client
//!   sends in the `Last-Event-ID` header when it reconnects;
//! * a `retry` field made of digits is the reconnection time in milliseconds;
//! * an event the connection cut off before its empty line is discarded, never dispatched.
//!
//! Where the standard says "reconnect" the feed reports [`FeedError::Reconnect`] for a response
//! the server ended (or the request timeout ended after bytes arrived) and
//! [`FeedError::Disconnected`] for a failure, and the committer reconnects from the committed
//! position, which is the last event id the destination
//! confirmed (an id read after it is sent again by the server). A `204` answer means the server
//! does not want the client back: the stream ends. Any other answer than `200` with
//! `text/event-stream` is refused.
use super::connection::{Closed, Connection, Pulled};
use super::decoder::{EventDecoder, RawEvent};
use super::feed::{FeedError, FeedLink, FeedPoll, RecordFeed};
use super::settings::OnClose;
use std::{collections::VecDeque, time::Duration, time::Instant};

/// A byte order mark, which the first line of a stream may start with.
const BOM: &[u8] = &[0xEF, 0xBB, 0xBF];

/// Incremental parser for one connection's bytes.
pub(crate) struct EventParser {
    line: Vec<u8>,
    skip_line_feed: bool,
    first_line: bool,
    data: Vec<u8>,
    has_data: bool,
    event_type: Option<String>,
    last_id: Option<String>,
    event_bytes: usize,
    max_event_bytes: usize,
    retry: Option<Duration>,
    ready: VecDeque<RawEvent>,
}

impl EventParser {
    pub(crate) fn new(max_event_bytes: usize, last_id: Option<String>) -> Self {
        Self {
            line: Vec::new(),
            skip_line_feed: false,
            first_line: true,
            data: Vec::new(),
            has_data: false,
            event_type: None,
            last_id,
            event_bytes: 0,
            max_event_bytes,
            retry: None,
            ready: VecDeque::new(),
        }
    }

    /// Feed a chunk. An event or a line over the maximum fails the whole stream.
    pub(crate) fn push(&mut self, bytes: &[u8]) -> Result<(), FeedError> {
        for &byte in bytes {
            if std::mem::take(&mut self.skip_line_feed) && byte == b'\n' {
                continue;
            }
            match byte {
                b'\n' => self.end_line()?,
                b'\r' => {
                    self.end_line()?;
                    self.skip_line_feed = true;
                }
                _ => {
                    self.line.push(byte);
                    if self.line.len() > self.max_event_bytes {
                        return Err(FeedError::EventTooLarge);
                    }
                }
            }
        }
        Ok(())
    }

    /// The connection ended: a line or an event that was not finished is dropped.
    pub(crate) fn finish(&mut self) {
        self.line.clear();
        self.data.clear();
        self.has_data = false;
        self.event_type = None;
        self.event_bytes = 0;
    }

    pub(crate) fn pop(&mut self) -> Option<RawEvent> {
        self.ready.pop_front()
    }

    pub(crate) fn retry(&self) -> Option<Duration> {
        self.retry
    }

    pub(crate) fn clear_ready(&mut self) {
        self.ready.clear();
    }

    fn end_line(&mut self) -> Result<(), FeedError> {
        let mut line = std::mem::take(&mut self.line);
        if std::mem::take(&mut self.first_line) && line.starts_with(BOM) {
            line.drain(..BOM.len());
        }
        if line.is_empty() {
            self.dispatch();
            return Ok(());
        }
        if line[0] == b':' {
            return Ok(());
        }
        let (name, value) = match line.iter().position(|&byte| byte == b':') {
            Some(colon) => {
                let value = &line[colon + 1..];
                (&line[..colon], value.strip_prefix(b" ").unwrap_or(value))
            }
            None => (&line[..], &line[..0]),
        };
        self.event_bytes = self.event_bytes.saturating_add(line.len() + 1);
        if self.event_bytes > self.max_event_bytes {
            return Err(FeedError::EventTooLarge);
        }
        match name {
            b"event" => self.event_type = Some(String::from_utf8_lossy(value).into_owned()),
            b"data" => {
                self.data.extend_from_slice(value);
                self.data.push(b'\n');
                self.has_data = true;
            }
            b"id" => {
                if !value.contains(&0) {
                    self.last_id = Some(String::from_utf8_lossy(value).into_owned());
                }
            }
            // Digits only, so a failed parse is an overflow: a very long wait, which the
            // committer bounds.
            b"retry" if !value.is_empty() && value.iter().all(u8::is_ascii_digit) => {
                self.retry = Some(Duration::from_millis(
                    String::from_utf8_lossy(value).parse().unwrap_or(u64::MAX),
                ));
            }
            _ => {}
        }
        Ok(())
    }

    fn dispatch(&mut self) {
        let bytes = std::mem::take(&mut self.event_bytes);
        let event_type = self.event_type.take().filter(|name| !name.is_empty());
        if !std::mem::take(&mut self.has_data) {
            self.data.clear();
            return;
        }
        let mut data = std::mem::take(&mut self.data);
        data.pop();
        self.ready.push_back(RawEvent {
            id: self.last_id.clone().filter(|id| !id.is_empty()),
            event_type,
            data,
            bytes,
        });
    }
}

/// Whether a `Content-Type` value names an event stream.
fn is_event_stream(content_type: &str) -> bool {
    content_type
        .split(';')
        .next()
        .is_some_and(|media| media.trim().eq_ignore_ascii_case("text/event-stream"))
}

/// A feed that reads server-sent events.
pub struct EventStreamFeed {
    decoder: EventDecoder,
    idle_timeout: Duration,
    max_event_bytes: usize,
    on_close: OnClose,
    connection: Option<Connection>,
    /// The connection ended the way the protocol allows (the server finished a response, or
    /// the request timeout ended an exchange that had delivered bytes), not by a failure.
    clean_end: bool,
    parser: EventParser,
    ended: bool,
    retry: Option<Duration>,
}

impl EventStreamFeed {
    pub fn new(
        decoder: EventDecoder,
        idle_timeout: Duration,
        max_event_bytes: usize,
        on_close: OnClose,
    ) -> Self {
        Self {
            decoder,
            idle_timeout,
            max_event_bytes,
            on_close,
            connection: None,
            clean_end: false,
            parser: EventParser::new(max_event_bytes, None),
            ended: false,
            retry: None,
        }
    }

    fn drop_connection(&mut self) {
        self.connection = None;
        self.retry = self.parser.retry().or(self.retry);
        self.parser.finish();
    }
}

impl RecordFeed for EventStreamFeed {
    fn connect(
        &mut self,
        committed: Option<&str>,
        link: &mut dyn FeedLink,
    ) -> Result<(), FeedError> {
        if self.connection.is_some() || self.ended {
            return Ok(());
        }
        let stream = link.open_http(committed)?;
        match stream.status {
            204 => {
                self.ended = true;
                return Ok(());
            }
            200 => {}
            _ => return Err(FeedError::Refused),
        }
        if !stream
            .headers
            .get("content-type")
            .is_some_and(|value| is_event_stream(value))
        {
            return Err(FeedError::Refused);
        }
        // The last event id lives on across reconnects: the first event of the new connection
        // that carries no id of its own still stands after the committed position.
        self.parser = EventParser::new(self.max_event_bytes, committed.map(str::to_owned));
        self.connection = Some(Connection::start(stream, self.idle_timeout));
        Ok(())
    }

    fn poll(&mut self, wait: Duration) -> Result<FeedPoll, FeedError> {
        let until = Instant::now() + wait;
        loop {
            if let Some(event) = self.parser.pop() {
                return self.decoder.decode(&event).map(FeedPoll::Item);
            }
            let Some(connection) = self.connection.as_mut() else {
                return if self.ended {
                    Ok(FeedPoll::End)
                } else if std::mem::take(&mut self.clean_end) {
                    Err(FeedError::Reconnect)
                } else {
                    Err(FeedError::Disconnected)
                };
            };
            match connection.pull(until.saturating_duration_since(Instant::now())) {
                Pulled::Data(bytes) => {
                    if let Err(error) = self.parser.push(&bytes) {
                        self.drop_connection();
                        return Err(error);
                    }
                }
                Pulled::Quiet => {
                    if Instant::now() >= until {
                        return Ok(FeedPoll::Idle);
                    }
                }
                Pulled::Closed(reason) => {
                    // Events the connection delivered whole are still queued and are read
                    // first; a partial event is dropped, and the server sends it again from
                    // the committed id.
                    self.drop_connection();
                    if reason == Closed::Ended && self.on_close == OnClose::Finish {
                        self.ended = true;
                    }
                    self.clean_end = matches!(reason, Closed::Ended | Closed::TimedOut);
                }
            }
        }
    }

    fn abandon(&mut self) {
        self.connection = None;
        self.clean_end = false;
        self.ended = false;
        self.parser.finish();
        self.parser.clear_ready();
    }

    fn retry_hint(&self) -> Option<Duration> {
        self.parser.retry().or(self.retry)
    }

    fn close(&mut self) {
        self.connection = None;
        self.clean_end = false;
        self.parser.finish();
        self.parser.clear_ready();
    }
}
