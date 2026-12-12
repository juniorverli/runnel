//! A long-lived response of newline-delimited JSON.
//!
//! The server keeps one response open (chunked transfer, which the HTTP client undoes) and
//! writes one JSON value per line. A line ends with LF, and a CR before it is dropped; an empty
//! line is a keep-alive and is ignored. A line over the maximum event size fails the stream, and
//! a line that is not JSON does too: a stream that cannot be read is not guessed at. A line the
//! connection cut off before its LF is discarded, and the server sends it again from the
//! committed position.
//!
//! Newline-delimited JSON has no event id, so the position is always a field of the line.
use super::connection::{Closed, Connection, Pulled};
use super::decoder::EventDecoder;
use super::feed::{FeedError, FeedLink, FeedPoll, RecordFeed};
use super::settings::OnClose;
use std::{collections::VecDeque, time::Duration, time::Instant};

/// Splits a byte stream into lines.
pub(crate) struct LineSplitter {
    line: Vec<u8>,
    max_line_bytes: usize,
    ready: VecDeque<Vec<u8>>,
}

impl LineSplitter {
    pub(crate) fn new(max_line_bytes: usize) -> Self {
        Self {
            line: Vec::new(),
            max_line_bytes,
            ready: VecDeque::new(),
        }
    }

    pub(crate) fn push(&mut self, bytes: &[u8]) -> Result<(), FeedError> {
        for &byte in bytes {
            if byte == b'\n' {
                let mut line = std::mem::take(&mut self.line);
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                if !line.iter().all(u8::is_ascii_whitespace) {
                    self.ready.push_back(line);
                }
            } else {
                self.line.push(byte);
                if self.line.len() > self.max_line_bytes {
                    return Err(FeedError::EventTooLarge);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn discard_partial(&mut self) {
        self.line.clear();
    }

    pub(crate) fn pop(&mut self) -> Option<Vec<u8>> {
        self.ready.pop_front()
    }

    pub(crate) fn clear(&mut self) {
        self.line.clear();
        self.ready.clear();
    }
}

/// A feed that reads newline-delimited JSON.
pub struct LineFeed {
    decoder: EventDecoder,
    idle_timeout: Duration,
    max_event_bytes: usize,
    on_close: OnClose,
    connection: Option<Connection>,
    /// The connection ended the way the protocol allows (the server finished a response, or
    /// the request timeout ended an exchange that had delivered bytes), not by a failure.
    clean_end: bool,
    lines: LineSplitter,
    ended: bool,
}

impl LineFeed {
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
            lines: LineSplitter::new(max_event_bytes),
            ended: false,
        }
    }
}

impl RecordFeed for LineFeed {
    fn connect(
        &mut self,
        committed: Option<&str>,
        link: &mut dyn FeedLink,
    ) -> Result<(), FeedError> {
        if self.connection.is_some() || self.ended {
            return Ok(());
        }
        let stream = link.open_http(committed)?;
        if !(200..300).contains(&stream.status) {
            return Err(FeedError::Refused);
        }
        self.lines = LineSplitter::new(self.max_event_bytes);
        self.connection = Some(Connection::start(stream, self.idle_timeout));
        Ok(())
    }

    fn poll(&mut self, wait: Duration) -> Result<FeedPoll, FeedError> {
        let until = Instant::now() + wait;
        loop {
            if let Some(line) = self.lines.pop() {
                let payload = crate::parse_strict_json(&line).map_err(|_| FeedError::Malformed)?;
                return self
                    .decoder
                    .item(&payload, None, line.len() + 1)
                    .map(FeedPoll::Item);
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
                    if let Err(error) = self.lines.push(&bytes) {
                        self.connection = None;
                        self.lines.clear();
                        return Err(error);
                    }
                }
                Pulled::Quiet => {
                    if Instant::now() >= until {
                        return Ok(FeedPoll::Idle);
                    }
                }
                Pulled::Closed(reason) => {
                    // Whole lines already read come first; a partial line is dropped.
                    self.connection = None;
                    self.lines.discard_partial();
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
        self.lines.clear();
    }

    fn close(&mut self) {
        self.connection = None;
        self.clean_end = false;
        self.lines.clear();
    }
}
