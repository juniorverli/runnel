//! The record feed: what the micro-batch committer reads, and what a feed needs from its host.
use crate::execution::{BidirectionalStream, ExecutionError};
use serde_json::Value;
use std::{collections::BTreeMap, io::Read, time::Duration};

/// The records of one event, and where the stream is after it.
#[derive(Clone, Debug, PartialEq)]
pub struct FeedItem {
    /// The records the event carried, already picked out of it. Empty for an event that carries
    /// none (a heartbeat that still names a position).
    pub records: Vec<Value>,
    /// The resumption position after this event, when the event names one. A later event's
    /// position replaces it.
    pub position: Option<String>,
    /// What the event weighs, for the batch's byte bound.
    pub bytes: usize,
}

/// What [`RecordFeed::poll`] found.
#[derive(Clone, Debug, PartialEq)]
pub enum FeedPoll {
    Item(FeedItem),
    /// Nothing arrived within the wait. The feed is still connected.
    Idle,
    /// The stream ended and will deliver nothing more.
    End,
}

/// Why a feed could not deliver.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedError {
    /// The connection is lost, idle for too long or at its byte limit. Reconnecting from the
    /// committed position is the remedy; the committer does so with a backoff.
    Disconnected,
    /// The connection ended the way the protocol allows: the server finished a response (long
    /// polling, or a server that closes its stream now and then) or the request timeout ended
    /// an exchange that had delivered bytes. It is not a failure: the committer opens the next
    /// connection from the committed position after at most the initial reconnect delay, and
    /// the failures in a row start again from zero.
    Reconnect,
    /// One event is larger than the configured maximum. Never retried: the same event comes back.
    EventTooLarge,
    /// One event holds more records than the run may read at all. Never retried: the same event
    /// comes back.
    EventTooManyRecords,
    /// An event is not what the manifest says it is (not JSON, a record that is not an object,
    /// a position that cannot be sent).
    Malformed,
    /// The server answered something a stream cannot be read from (another content type).
    Refused,
    /// A WebSocket handshake was answered `401`: the server did not accept the credential. The
    /// host may refresh the credential once and open the connection again; a second refusal is
    /// [`Refused`](Self::Refused).
    Unauthorized,
    /// The run was cancelled while the feed waited.
    Cancelled,
    /// A failure of the host's request machinery, not a retryable disconnect: a budget, a
    /// deadline, a refused host, a failed rule.
    Host(ExecutionError),
}

/// A connection the host opened for a feed.
pub struct OpenedStream {
    pub status: u16,
    /// Response headers by lower-case name.
    pub headers: BTreeMap<String, String>,
    pub body: Box<dyn Read + Send>,
    /// The most bytes the body will hand out. A body that stops after this many ended because of
    /// the limit, not because the server ended the stream.
    pub byte_limit: Option<usize>,
    /// Called once with the bytes the connection carried when it closes, so the host can settle
    /// what it reserved for it.
    pub on_close: Option<Box<dyn FnOnce(usize) + Send>>,
}

/// A bidirectional stream opened and upgraded to WebSocket (RFC 6455).
pub struct OpenedWebSocket {
    pub stream: Box<dyn BidirectionalStream>,
    /// Any bytes read past the HTTP/1.1 Upgrade response head before framing begins.
    pub leftover: Vec<u8>,
}

/// What a pull feed needs from its host to connect. Everything a request needs (the URL, the
/// headers, the credentials, the retry rules, the rate and byte budgets, the host and
/// plain-HTTP rules) stays with the host.
pub trait FeedLink {
    /// Open the stream's request with `from` as the resumption position (none: the stream's
    /// first start). A failure that is a lost or refused connection is
    /// [`FeedError::Disconnected`]; the committer reconnects after a backoff.
    fn open_http(&mut self, from: Option<&str>) -> Result<OpenedStream, FeedError>;

    /// Open a gRPC server-streaming call with `from` as the resumption position, for a feed of
    /// the `grpc` form. A host without a gRPC transport keeps this default, which refuses.
    fn open_grpc(
        &mut self,
        from: Option<&str>,
    ) -> Result<Box<dyn crate::execution::GrpcMessages>, FeedError> {
        let _ = from;
        Err(FeedError::Host(ExecutionError::Unsupported))
    }

    /// Open and upgrade a WebSocket connection for the stream with `from` as the resumption
    /// position. A transport or transient failure is [`FeedError::Disconnected`].
    fn open_websocket(&mut self, from: Option<&str>) -> Result<OpenedWebSocket, FeedError> {
        let _ = from;
        Err(FeedError::Host(ExecutionError::Unsupported))
    }

    /// The wait the server asked for with the answer that just failed an open (`Retry-After` of
    /// a `429` or `503`), once. The committer waits that long before it connects again, instead
    /// of by its own backoff. A host that does not read it keeps this default.
    fn retry_after(&mut self) -> Option<Duration> {
        None
    }

    /// Called between waits for an item, so the host can renew what a long wait would let
    /// lapse (the run's lease). A failure ends the call.
    fn keep_alive(&mut self) -> Result<(), FeedError> {
        Ok(())
    }
}

/// What the committer tells a feed once a batch is durable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchReceipt {
    /// The position of the batch's last event that named one.
    pub position: Option<String>,
    /// How many items the batch took from the feed, position-only events included.
    pub items: usize,
    /// How many records the batch held.
    pub records: usize,
}

/// A source of records with resumption positions over time.
pub trait RecordFeed: Send {
    /// Make the feed ready to deliver everything after `committed` (none: from the start of the
    /// stream). A pull feed that holds no live connection opens one through `link`; a feed that
    /// is connected does nothing. A push feed does nothing.
    fn connect(
        &mut self,
        committed: Option<&str>,
        link: &mut dyn FeedLink,
    ) -> Result<(), FeedError>;

    /// The next item, waiting up to `wait` for one.
    fn poll(&mut self, wait: Duration) -> Result<FeedPoll, FeedError>;

    /// The batch ending at `receipt` is durable: the committed position is now
    /// `receipt.position`. A feed whose sender waits for an answer answers now.
    fn acknowledge(&mut self, receipt: &BatchReceipt) -> Result<(), FeedError> {
        let _ = receipt;
        Ok(())
    }

    /// The batch handed out last was not published. Everything after the last acknowledged
    /// position will be delivered again: a pull feed drops its connection (the next
    /// [`connect`](Self::connect) starts from the committed position), a push feed re-queues
    /// what it holds or refuses its senders so that they retry.
    fn abandon(&mut self);

    /// The reconnect delay the server asked for, when it asked for one (the `retry` field of an
    /// event stream). The committer bounds it by its own limits.
    fn retry_hint(&self) -> Option<Duration> {
        None
    }

    /// Release the connection. A closed feed can be connected again.
    fn close(&mut self);
}

impl RecordFeed for Box<dyn RecordFeed> {
    fn connect(
        &mut self,
        committed: Option<&str>,
        link: &mut dyn FeedLink,
    ) -> Result<(), FeedError> {
        (**self).connect(committed, link)
    }
    fn poll(&mut self, wait: Duration) -> Result<FeedPoll, FeedError> {
        (**self).poll(wait)
    }
    fn acknowledge(&mut self, receipt: &BatchReceipt) -> Result<(), FeedError> {
        (**self).acknowledge(receipt)
    }
    fn abandon(&mut self) {
        (**self).abandon();
    }
    fn retry_hint(&self) -> Option<Duration> {
        (**self).retry_hint()
    }
    fn close(&mut self) {
        (**self).close();
    }
}

impl From<FeedError> for ExecutionError {
    fn from(error: FeedError) -> Self {
        match error {
            FeedError::Disconnected | FeedError::Reconnect => Self::Http,
            FeedError::EventTooLarge => Self::StreamEventTooLarge,
            FeedError::EventTooManyRecords => Self::StreamEventTooManyRecords,
            FeedError::Malformed | FeedError::Refused | FeedError::Unauthorized => Self::Response,
            FeedError::Cancelled => Self::Cancelled,
            FeedError::Host(error) => error,
        }
    }
}
