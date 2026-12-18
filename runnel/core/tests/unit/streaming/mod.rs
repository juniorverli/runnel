//! Tests of the streaming module: the event stream parser, the feeds over scripted connections,
//! the settings, and the committer against a model of a server that replays from a position.
mod committer;
mod feeds;
mod parser;
mod resilience;
mod settings;
mod webhook;
mod websocket;

use crate::streaming::BatchReceipt;
use crate::streaming::{
    BatchEnd, BatchLimits, Control, FeedError, FeedItem, FeedLink, FeedPoll, OpenedStream,
    Reconnect, RecordFeed, SessionLimits,
};
use serde_json::json;
use std::{
    collections::{BTreeMap, VecDeque},
    io::Read,
    sync::{
        Arc, Mutex,
        mpsc::{Receiver, Sender, channel},
    },
    time::Duration,
};

pub(super) const QUICK: Duration = Duration::from_millis(20);

pub(super) fn limits(max_records: usize, window_ms: u64) -> BatchLimits {
    BatchLimits {
        max_records,
        window: Duration::from_millis(window_ms),
        max_bytes: 1024 * 1024,
    }
}

pub(super) fn session(max_duration_ms: u64) -> SessionLimits {
    SessionLimits {
        max_duration: Duration::from_millis(max_duration_ms),
        reconnect: Reconnect {
            initial: Duration::from_millis(5),
            max: Duration::from_millis(20),
            attempts: 4,
        },
    }
}

pub(super) static NEVER: fn() -> bool = || false;

pub(super) fn control() -> Control<'static> {
    Control::new(&NEVER)
}

/// What a test writes into a connection.
pub(super) enum Wire {
    Bytes(Vec<u8>),
    Reset,
    /// The transport's request timeout ends the exchange.
    TimedOut,
}

/// A connection the test feeds by hand: it blocks like a socket until bytes arrive, ends when
/// the sender is dropped, and fails on `Wire::Reset`.
pub(super) struct Pipe(Receiver<Wire>);

impl Read for Pipe {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        match self.0.recv() {
            Ok(Wire::Bytes(bytes)) => {
                buffer[..bytes.len()].copy_from_slice(&bytes);
                Ok(bytes.len())
            }
            Ok(Wire::Reset) => Err(std::io::Error::other("connection reset")),
            Ok(Wire::TimedOut) => Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "response body timed out",
            )),
            Err(_) => Ok(0),
        }
    }
}

pub(super) fn pipe() -> (Sender<Wire>, Pipe) {
    let (sender, receiver) = channel();
    (sender, Pipe(receiver))
}

pub(super) fn opened(content_type: &str, body: Pipe) -> OpenedStream {
    OpenedStream {
        status: 200,
        headers: BTreeMap::from([("content-type".to_owned(), content_type.to_owned())]),
        body: Box::new(body),
        byte_limit: None,
        on_close: None,
    }
}

/// A link that hands out scripted connections and records the position each open asked from.
#[derive(Default)]
pub(super) struct ScriptLink {
    pub(super) opens: Vec<Option<String>>,
    pub(super) answers: VecDeque<Result<OpenedStream, FeedError>>,
    /// The waits the server asked for, one per failed open that is asked about.
    pub(super) asked: VecDeque<Duration>,
}

impl FeedLink for ScriptLink {
    fn open_http(&mut self, from: Option<&str>) -> Result<OpenedStream, FeedError> {
        self.opens.push(from.map(str::to_owned));
        self.answers
            .pop_front()
            .unwrap_or(Err(FeedError::Disconnected))
    }

    fn retry_after(&mut self) -> Option<Duration> {
        self.asked.pop_front()
    }
}

/// A server that replays from a position, as a feed. Event `n` has the position `n` and the one
/// record `{"n": n}`. `released` events exist so far; a connection delivers them in order,
/// starting after the position it was opened from, and can be told to drop after some number.
#[derive(Default)]
pub(super) struct Model {
    pub(super) released: usize,
    pub(super) next: usize,
    pub(super) connected: bool,
    /// Drop the connection after this many more deliveries.
    pub(super) drop_after: Option<usize>,
    pub(super) connects: Vec<Option<String>>,
    pub(super) acknowledged: Vec<BatchReceipt>,
    pub(super) abandons: usize,
    pub(super) refuse_connects: usize,
    pub(super) end_after: Option<usize>,
    /// Records in each event (at least one).
    pub(super) fan: usize,
}

#[derive(Clone, Default)]
pub(super) struct ModelFeed(pub(super) Arc<Mutex<Model>>);

impl ModelFeed {
    pub(super) fn with(released: usize) -> Self {
        let feed = Self::default();
        feed.0.lock().unwrap().released = released;
        feed
    }

    pub(super) fn release(&self, more: usize) {
        self.0.lock().unwrap().released += more;
    }
}

impl RecordFeed for ModelFeed {
    fn connect(
        &mut self,
        committed: Option<&str>,
        _link: &mut dyn FeedLink,
    ) -> Result<(), FeedError> {
        let mut model = self.0.lock().unwrap();
        if model.connected {
            return Ok(());
        }
        if model.refuse_connects > 0 {
            model.refuse_connects -= 1;
            return Err(FeedError::Disconnected);
        }
        model.connects.push(committed.map(str::to_owned));
        model.next = committed.map_or(0, |position| position.parse().unwrap());
        model.connected = true;
        Ok(())
    }

    fn poll(&mut self, wait: Duration) -> Result<FeedPoll, FeedError> {
        let mut model = self.0.lock().unwrap();
        if !model.connected {
            return Err(FeedError::Disconnected);
        }
        if model.end_after.is_some_and(|end| model.next >= end) {
            return Ok(FeedPoll::End);
        }
        if model.drop_after == Some(0) {
            model.drop_after = None;
            model.connected = false;
            return Err(FeedError::Disconnected);
        }
        if model.next < model.released {
            model.next += 1;
            let n = model.next;
            if let Some(left) = model.drop_after.as_mut() {
                *left -= 1;
            }
            return Ok(FeedPoll::Item(FeedItem {
                records: (0..model.fan.max(1)).map(|_| json!({"n": n})).collect(),
                position: Some(n.to_string()),
                bytes: 10,
            }));
        }
        drop(model);
        std::thread::sleep(wait.min(QUICK));
        Ok(FeedPoll::Idle)
    }

    fn acknowledge(&mut self, receipt: &BatchReceipt) -> Result<(), FeedError> {
        self.0.lock().unwrap().acknowledged.push(receipt.clone());
        Ok(())
    }

    fn abandon(&mut self) {
        let mut model = self.0.lock().unwrap();
        model.connected = false;
        model.abandons += 1;
    }

    fn close(&mut self) {
        self.0.lock().unwrap().connected = false;
    }
}

pub(super) fn ends(batches: &[crate::streaming::Batch]) -> Vec<BatchEnd> {
    batches.iter().map(|batch| batch.end).collect()
}
