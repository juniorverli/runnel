//! Streaming reads: a record feed, one micro-batch committer, and the feeds that read a stream
//! the server keeps open. Experimental.
//!
//! # Why
//!
//! Runnel pulls. Where an API offers a stream (server-sent events, a long-lived response of
//! newline-delimited JSON, or WebSocket messages) Runnel reads that stream instead of asking again
//! and again. Every other read stays request, response, paginate. This module is the part of the
//! design that does not depend on the wire form, so another form (a gRPC server stream, a listener
//! for inbound webhooks) is one more [`RecordFeed`], not a second commit model.
//!
//! # The abstraction
//!
//! * A [`RecordFeed`] yields [`FeedItem`]s over time: the records of one event and the
//!   resumption position after it. It does not assume that Runnel opened the connection.
//!   A pull feed (event stream, NDJSON, WebSocket) is given a [`FeedLink`] when it has to connect,
//!   and opens its connection through the host's HTTP client, so the host and secret rules, the
//!   rate and budget limits and the retry rules of every other request apply unchanged. A push
//!   feed (a webhook listener) ignores the link: its records arrive on their own.
//! * The [`Committer`] owns one feed and cuts its items into micro-batches. A batch ends when a
//!   record count, a byte count or a time window is reached (all configurable, see
//!   [`BatchLimits`]); the time window starts at the first record of the batch, so a quiet
//!   stream makes no empty batches. A batch also ends when the connection drops, when the
//!   stream ends, when the maximum duration of the session passes and when the run is
//!   cancelled.
//! * A batch is published by the host: the committed state moves to the batch's position only
//!   after the destination confirms ([`Committer::confirm`]), and only then is the feed told
//!   ([`RecordFeed::acknowledge`]), so a feed whose sender waits for an answer can answer after
//!   the batch that holds the record is durable. When publication fails ([`Committer::abandon`])
//!   the committed position does not move and the feed is told to deliver again everything after
//!   it ([`RecordFeed::abandon`]); a pull feed drops its connection, and the next
//!   [`Committer::begin`] reconnects from the committed position.
//!
//! # Delivery
//!
//! Delivery is at least once. A reconnect resumes from the last committed position, so a record
//! that was read but not yet committed when the connection dropped is read again, and a
//! destination that applies a batch but does not confirm it makes the same batch arrive twice.
//! Nothing here deduplicates: a destination that deduplicates by key (`append_deduped`)
//! absorbs the repeats. A server that does not replay from the position it is sent makes the
//! records that arrived while Runnel was disconnected unrecoverable by any client; that is a
//! property of the server, and the manifest declares the position because the server offers it.
//!
//! # Bounds
//!
//! Memory is bounded by the batch: at most [`BatchLimits::max_bytes`] of events plus one event
//! of at most `max_event_bytes`. A pull feed reads its connection on one thread that hands
//! chunks through a small bounded queue ([`connection`]); while a batch is being published nobody
//! takes from the queue, the thread blocks, the socket is not read and the TCP window closes:
//! a slow destination slows the sender down instead of growing a buffer. An event larger than
//! `max_event_bytes` is refused (the session fails; it is never truncated), a connection that
//! carries no byte for `idle_timeout` is dropped and reconnected with the same backoff as any
//! other drop, and reconnecting stops after `max_attempts` failures in a row.
//!
//! # How a run uses it
//!
//! A manifest stream with a `streaming` block is read, in a run, by one micro-batch (see
//! `execution::streaming_read`): the run asks the plan's [`Committer`] for the next batch, hands
//! the batch's records to the ordinary record pipeline (record selection, transformations,
//! schema checks, mapping, the sink) as one page, and the resumption position becomes the
//! stream's cursor candidate. The cursor is a sync token (the `SyncTokenCursor` component), so
//! the commit protocol, the destination capability checks and the state format are the ones
//! that already exist, and a destination that refuses an incremental stream refuses a
//! streaming stream the same way. The run commits as it always does. When it commits, the plan
//! confirms the batch; when it fails, the plan abandons it. `runnel run` keeps running while a
//! run leaves the stream open (`windows_remaining`), so one process makes many commits, and
//! `serve` simply starts the connection again at its next interval.

pub mod committer;
pub(crate) mod connection;
pub mod decoder;
pub mod event_stream;
pub mod feed;
pub mod grpc;
pub mod grpc_settings;
pub mod lines;
pub mod settings;
pub mod webhook;
pub mod webhook_auth;
pub mod webhook_feed;
pub mod websocket;

pub use committer::{
    Batch, BatchEnd, BatchLimits, BatchPublisher, Committer, Control, DriveError, DriveReport,
    PublishFailed, Reconnect, SessionLimits,
};
pub use decoder::{EventDecoder, PositionSource, RawEvent};
pub use event_stream::EventStreamFeed;
pub use feed::{
    BatchReceipt, FeedError, FeedItem, FeedLink, FeedPoll, OpenedStream, OpenedWebSocket,
    RecordFeed,
};
pub use grpc::GrpcFeed;
pub use grpc_settings::GrpcSettings;
pub use lines::LineFeed;
pub use settings::{Form, OnClose, SendAs, StreamingSettings};
pub use webhook::WebhookSettings;
pub use webhook_feed::{WebhookEndpoint, WebhookFeed};
pub use websocket::WebSocketFeed;

#[cfg(test)]
#[path = "../tests/unit/streaming/mod.rs"]
mod tests;
