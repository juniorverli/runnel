//! A gRPC server stream: the server keeps one call open and sends one response message per
//! event.
//!
//! The call is opened by the host through [`FeedLink::open_grpc`], so the endpoint, the
//! metadata, the TLS and host rules and the conversion between protobuf and JSON are the
//! transport's (see [`crate::execution::GrpcMessages`]). This feed only reads JSON values off the
//! open call and applies the stream's `records_path` and `position` to each, with the same
//! decoder as every other form.
//!
//! A call that fails with a transient status (unavailable, deadline exceeded and the like) is a
//! lost connection: the committer reconnects from the committed position after a backoff. A
//! status that a retry cannot change (unauthenticated, permission denied) fails the run as a
//! configuration error. A call that ends with a success status is the end of the stream when
//! the manifest says `on_close: finish`, and a connection to open again otherwise. A call that
//! delivers no message for `idle_timeout` is dropped and reconnected.
use super::connection::IdleClock;
use super::decoder::EventDecoder;
use super::feed::{FeedError, FeedLink, FeedPoll, RecordFeed};
use super::settings::OnClose;
use crate::execution::{ExecutionError, GrpcFailure, GrpcMessages, GrpcPoll};
use std::time::{Duration, Instant};

/// A feed that reads a gRPC server stream.
pub struct GrpcFeed {
    decoder: EventDecoder,
    on_close: OnClose,
    call: Option<Box<dyn GrpcMessages>>,
    idle: IdleClock,
    /// The call ended with a success status and the manifest says to open it again.
    reopen: bool,
    ended: bool,
}

impl GrpcFeed {
    pub fn new(decoder: EventDecoder, idle_timeout: Duration, on_close: OnClose) -> Self {
        Self {
            decoder,
            on_close,
            call: None,
            idle: IdleClock::new(idle_timeout),
            reopen: false,
            ended: false,
        }
    }
}

impl From<GrpcFailure> for FeedError {
    fn from(failure: GrpcFailure) -> Self {
        match failure {
            GrpcFailure::Transient => Self::Disconnected,
            GrpcFailure::Configuration => Self::Host(ExecutionError::Configuration),
            GrpcFailure::MethodUnknown => Self::Host(ExecutionError::StreamGrpcMethod),
            GrpcFailure::Descriptor => Self::Host(ExecutionError::StreamGrpcDescriptor),
            GrpcFailure::TooLarge => Self::EventTooLarge,
            GrpcFailure::Refused => Self::Refused,
            GrpcFailure::Host(error) => Self::Host(error),
        }
    }
}

impl RecordFeed for GrpcFeed {
    fn connect(
        &mut self,
        committed: Option<&str>,
        link: &mut dyn FeedLink,
    ) -> Result<(), FeedError> {
        if self.call.is_some() || self.ended {
            return Ok(());
        }
        self.call = Some(link.open_grpc(committed)?);
        self.idle.active();
        Ok(())
    }

    fn poll(&mut self, wait: Duration) -> Result<FeedPoll, FeedError> {
        let until = Instant::now() + wait;
        loop {
            let Some(call) = self.call.as_mut() else {
                return if self.ended {
                    Ok(FeedPoll::End)
                } else if std::mem::take(&mut self.reopen) {
                    Err(FeedError::Reconnect)
                } else {
                    Err(FeedError::Disconnected)
                };
            };
            let idle_left = self.idle.left();
            if idle_left.is_zero() {
                self.call = None;
                return Err(FeedError::Disconnected);
            }
            let slice = until
                .saturating_duration_since(Instant::now())
                .min(idle_left);
            let waited_from = Instant::now();
            match call.next(slice) {
                Ok(GrpcPoll::Message { json, bytes }) => {
                    self.idle.active();
                    let item = self.decoder.item(&json, None, bytes)?;
                    // Each message carries its own position: a batch is never admitted on a
                    // position that a later message supplies.
                    if item.position.is_none() && self.decoder.requires_position_field() {
                        return Err(FeedError::Malformed);
                    }
                    return Ok(FeedPoll::Item(item));
                }
                Ok(GrpcPoll::Idle) => {
                    if self.idle.quiet_for(waited_from.elapsed()) {
                        self.call = None;
                        return Err(FeedError::Disconnected);
                    }
                    if Instant::now() >= until {
                        return Ok(FeedPoll::Idle);
                    }
                }
                Ok(GrpcPoll::End) => {
                    self.call = None;
                    if self.on_close == OnClose::Finish {
                        self.ended = true;
                    } else {
                        self.reopen = true;
                    }
                }
                Err(failure) => {
                    self.call = None;
                    return Err(failure.into());
                }
            }
        }
    }

    fn abandon(&mut self) {
        self.call = None;
        self.ended = false;
        self.reopen = false;
    }

    fn close(&mut self) {
        self.call = None;
        self.reopen = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::streaming::PositionSource;
    use serde_json::json;
    use std::collections::VecDeque;

    struct Messages(VecDeque<GrpcPoll>);

    impl GrpcMessages for Messages {
        fn next(&mut self, _wait: Duration) -> Result<GrpcPoll, GrpcFailure> {
            Ok(self.0.pop_front().unwrap_or(GrpcPoll::End))
        }
    }

    #[test]
    fn r14_grpc_rejects_an_event_without_its_position_before_batch_admission() {
        let decoder = EventDecoder::new(
            vec!["readings".into()],
            PositionSource::Field(vec!["resume".into(), "seq".into()]),
            Vec::new(),
        );
        let mut feed = GrpcFeed::new(decoder, Duration::from_secs(30), OnClose::Finish);
        feed.call = Some(Box::new(Messages(VecDeque::from([
            GrpcPoll::Message {
                json: json!({"readings": [{"value": 1}]}),
                bytes: 20,
            },
            GrpcPoll::Message {
                json: json!({"readings": [{"value": 2}], "resume": {"seq": 42}}),
                bytes: 30,
            },
        ]))));
        assert_eq!(feed.poll(Duration::from_secs(1)), Err(FeedError::Malformed));
    }
}
