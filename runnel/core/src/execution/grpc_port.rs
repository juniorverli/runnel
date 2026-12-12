//! The port of a gRPC server stream: what the core asks of a transport to read one, and what the
//! transport hands back. Experimental.
//!
//! The core never opens a socket. A streaming read whose form is `grpc` evaluates the manifest
//! (the endpoint, the metadata, the request message with the resumption position in it) and hands
//! the transport one [`GrpcCall`]. The transport owns everything that is specific to the wire:
//! the message types, the conversion between protobuf and JSON, TLS and the host and address
//! rules. It answers with a [`GrpcMessages`] reader that yields one JSON value per response
//! message, so the record feed never sees a protobuf type.
//!
//! A transport that does not speak gRPC keeps the default of [`HttpPort::open_grpc_stream`],
//! which refuses.
use super::ExecutionError;
use serde_json::Value;
use std::{collections::BTreeMap, sync::Arc, time::Duration};

/// Where the message types of a call come from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GrpcSchema {
    /// A compiled `FileDescriptorSet` (the output of `protoc --descriptor_set_out
    /// --include_imports`) the operator supplied with the manifest.
    Descriptor(Arc<[u8]>),
    /// Ask the server's reflection service for the descriptors.
    Reflection,
}

/// HTTP/2 keep-alive pings on an open call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GrpcKeepAlive {
    pub interval: Duration,
    pub timeout: Duration,
}

/// One server-streaming call, fully evaluated.
pub struct GrpcCall {
    /// `https://host:port` for TLS, `http://host:port` for plain text. Only the scheme, the host
    /// and the port are used; the transport applies its host and plain-text rules to it.
    pub url: String,
    /// Request metadata by lower-case name (credentials included). Never logged.
    pub metadata: BTreeMap<String, String>,
    /// The fully qualified method, `package.Service/Method`.
    pub method: String,
    pub schema: GrpcSchema,
    /// The request message as proto3 JSON, with the resumption position in it.
    pub request: Value,
    /// The largest response message accepted. A larger one fails the call with
    /// [`GrpcFailure::TooLarge`]; it is never truncated.
    pub max_message_bytes: usize,
    pub connect_timeout: Duration,
    /// The deadline of the whole call, when the manifest sets one.
    pub deadline: Option<Duration>,
    pub keep_alive: Option<GrpcKeepAlive>,
}

/// What [`GrpcMessages::next`] found.
pub enum GrpcPoll {
    /// One response message as JSON, and what it weighed on the wire.
    Message { json: Value, bytes: usize },
    /// Nothing arrived within the wait. The call is still open.
    Idle,
    /// The server ended the call with a success status.
    End,
}

/// Why a call could not be opened or read. The variants are the classes the host acts on, not
/// the wire's status codes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GrpcFailure {
    /// The server or the network is not available now (unavailable, deadline exceeded, aborted,
    /// resource exhausted, a reset or a lost connection). Reconnecting from the committed
    /// position is the remedy.
    Transient,
    /// The credentials or the request are refused (unauthenticated, permission denied, invalid
    /// argument, not found, failed precondition). A retry fails the same way.
    Configuration,
    /// The method is not in the descriptor, is not server-streaming, or the server does not
    /// offer it.
    MethodUnknown,
    /// The descriptor is unusable, the request does not fit the method's request message, or a
    /// response message does not decode as the method's response message.
    Descriptor,
    /// A response message is larger than the call's maximum.
    TooLarge,
    /// Any other status the server ended the call with.
    Refused,
    /// A refusal of the transport's own rules: the host, the address, plain text, a certificate.
    Host(ExecutionError),
}

/// An open call.
pub trait GrpcMessages: Send {
    /// The next response message, waiting up to `wait` for one. Backpressure: a transport reads
    /// ahead a bounded number of messages and stops reading the connection when it is full, so a
    /// caller that does not call `next` slows the server down.
    fn next(&mut self, wait: Duration) -> Result<GrpcPoll, GrpcFailure>;
}
