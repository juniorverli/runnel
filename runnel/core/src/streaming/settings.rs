//! The `streaming` block of a manifest stream, read once when the plan is compiled.
//!
//! Every value has a default and a range. A value outside its range is a configuration error,
//! never clamped: a manifest that asks for a one-millisecond window or a gigabyte event says
//! something the run cannot honour.
use super::committer::{BatchLimits, Reconnect, SessionLimits};
use super::decoder::PositionSource;
use crate::execution::ExecutionError;
use serde_json::{Map, Value};
use std::time::Duration;

/// How the server delivers the stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Form {
    /// Server-sent events (`text/event-stream`), resumed with the last event id.
    EventStream,
    /// A long-lived response of newline-delimited JSON.
    Lines,
    /// A gRPC server stream, one response message per event (see [`super::grpc`]).
    Grpc,
    /// The sender pushes records to a listener Runnel runs (see [`super::webhook`]).
    Webhook,
    /// WebSocket messages (RFC 6455).
    WebSocket,
}

/// What a closed connection means.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OnClose {
    /// The server closes connections now and then and expects the client to come back (the
    /// event stream standard says so). The session reconnects from the committed position.
    Reconnect,
    /// The response ends when the stream ends. The session ends with it.
    Finish,
}

/// Where the resumption position is sent on a reconnect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendAs {
    Header,
    RequestParameter,
    /// A field of the request message (the `grpc` form).
    RequestMessage,
}

pub const DEFAULT_MAX_RECORDS: usize = 1_000;
pub const MAX_RECORDS: RangeLimits = RangeLimits::new(1, 100_000);
pub const DEFAULT_WINDOW_SECONDS: u64 = 5;
pub const WINDOW_SECONDS: RangeLimits = RangeLimits::new(1, 300);
pub const DEFAULT_MAX_BATCH_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_BATCH_BYTES: RangeLimits = RangeLimits::new(1_024, 64 * 1024 * 1024);
pub const DEFAULT_MAX_EVENT_BYTES: usize = 1024 * 1024;
pub const MAX_EVENT_BYTES: RangeLimits = RangeLimits::new(1_024, 16 * 1024 * 1024);
pub const DEFAULT_IDLE_SECONDS: u64 = 60;
pub const IDLE_SECONDS: RangeLimits = RangeLimits::new(5, 3_600);
pub const DEFAULT_MAX_DURATION_SECONDS: u64 = 3_600;
pub const MAX_DURATION_SECONDS: RangeLimits = RangeLimits::new(1, 86_400);
pub const DEFAULT_RECONNECT_INITIAL_MS: u64 = 1_000;
pub const RECONNECT_INITIAL_MS: RangeLimits = RangeLimits::new(10, 60_000);
pub const DEFAULT_RECONNECT_MAX_SECONDS: u64 = 60;
pub const RECONNECT_MAX_SECONDS: RangeLimits = RangeLimits::new(1, 3_600);
pub const DEFAULT_RECONNECT_ATTEMPTS: u32 = 5;
pub const RECONNECT_ATTEMPTS: RangeLimits = RangeLimits::new(1, 100);

/// An inclusive range a setting must lie in.
#[derive(Clone, Copy, Debug)]
pub struct RangeLimits {
    pub min: u64,
    pub max: u64,
}

impl RangeLimits {
    pub(super) const fn new(min: u64, max: u64) -> Self {
        Self { min, max }
    }

    pub(super) fn read(
        self,
        block: &Map<String, Value>,
        key: &str,
        default: u64,
    ) -> Result<u64, ExecutionError> {
        let Some(value) = block.get(key) else {
            return Ok(default);
        };
        let number = value.as_u64().ok_or(ExecutionError::Configuration)?;
        if (self.min..=self.max).contains(&number) {
            Ok(number)
        } else {
            Err(ExecutionError::Configuration)
        }
    }
}

/// Everything a stream's `streaming` block says.
#[derive(Clone, Debug)]
pub struct StreamingSettings {
    pub form: Form,
    /// Where the records are inside each event's JSON; empty: the event itself.
    pub records_path: Vec<String>,
    pub position: PositionSource,
    /// The event types an event stream reads; empty: every type. An event of another type is
    /// skipped, and its id still moves the position.
    pub event_types: Vec<String>,
    pub on_close: OnClose,
    pub send_as: SendAs,
    pub idle_timeout: Duration,
    pub max_event_bytes: usize,
    pub batch: BatchLimits,
    pub session: SessionLimits,
    /// The `grpc` block, for the `grpc` form.
    pub grpc: Option<super::GrpcSettings>,
    /// The webhook block, for the webhook form only.
    pub webhook: Option<super::webhook::WebhookSettings>,
}

pub(super) fn path(value: &Value) -> Result<Vec<String>, ExecutionError> {
    value
        .as_array()
        .filter(|parts| parts.len() <= 16)
        .ok_or(ExecutionError::Configuration)?
        .iter()
        .map(|part| {
            part.as_str()
                .filter(|part| !part.is_empty() && part.len() <= 256)
                .map(str::to_owned)
                .ok_or(ExecutionError::Configuration)
        })
        .collect()
}

pub(super) fn only(block: &Map<String, Value>, allowed: &[&str]) -> Result<(), ExecutionError> {
    if block.keys().all(|key| allowed.contains(&key.as_str())) {
        Ok(())
    } else {
        Err(ExecutionError::Configuration)
    }
}

impl StreamingSettings {
    /// Read the block. `form`, and a position that names where it comes from, are required.
    pub fn parse(block: &Value) -> Result<Self, ExecutionError> {
        let block = block.as_object().ok_or(ExecutionError::Configuration)?;
        if block.get("form").and_then(Value::as_str) == Some("webhook") {
            return super::webhook::parse_block(block);
        }
        only(
            block,
            &[
                "form",
                "records_path",
                "position",
                "event_types",
                "on_close",
                "batch",
                "max_duration_seconds",
                "idle_timeout_seconds",
                "max_event_bytes",
                "reconnect",
                "grpc",
            ],
        )?;
        let form = match block.get("form").and_then(Value::as_str) {
            Some("event_stream") => Form::EventStream,
            Some("ndjson") => Form::Lines,
            Some("grpc") => Form::Grpc,
            Some("websocket") => Form::WebSocket,
            _ => return Err(ExecutionError::Configuration),
        };
        let records_path = block.get("records_path").map_or(Ok(Vec::new()), path)?;
        let position = block
            .get("position")
            .and_then(Value::as_object)
            .ok_or(ExecutionError::Configuration)?;
        only(position, &["event_id", "field", "send_as", "name", "start"])?;
        let source = match (position.get("event_id"), position.get("field")) {
            (Some(Value::Bool(true)), None) if form == Form::EventStream => PositionSource::EventId,
            (None, Some(field)) => PositionSource::Field(path(field)?),
            // An event id exists only in an event stream, and exactly one source is named.
            _ => return Err(ExecutionError::Configuration),
        };
        if matches!(&source, PositionSource::Field(field) if field.is_empty()) {
            return Err(ExecutionError::Configuration);
        }
        let send_as = match position.get("send_as").and_then(Value::as_str) {
            // The position goes into the request message, at `grpc.request.position_field`.
            None if form == Form::Grpc && !position.contains_key("name") => SendAs::RequestMessage,
            Some("header") if form != Form::Grpc => SendAs::Header,
            Some("request_parameter") if form != Form::Grpc => SendAs::RequestParameter,
            _ => return Err(ExecutionError::Configuration),
        };
        // The `grpc` block belongs to the `grpc` form, and the form needs it.
        let grpc = match (form, block.contains_key("grpc")) {
            (Form::Grpc, true) => Some(super::GrpcSettings::parse(block)?),
            (Form::Grpc, false) | (_, true) => return Err(ExecutionError::Configuration),
            _ => None,
        };
        let event_types = match block.get("event_types") {
            None => Vec::new(),
            Some(_) if form != Form::EventStream => return Err(ExecutionError::Configuration),
            Some(types) => types
                .as_array()
                .filter(|types| types.len() <= 32)
                .ok_or(ExecutionError::Configuration)?
                .iter()
                .map(|name| {
                    name.as_str()
                        .filter(|name| !name.is_empty() && name.len() <= 128)
                        .map(str::to_owned)
                        .ok_or(ExecutionError::Configuration)
                })
                .collect::<Result<_, _>>()?,
        };
        let on_close = match block.get("on_close").and_then(Value::as_str) {
            None | Some("reconnect") => OnClose::Reconnect,
            Some("finish") => OnClose::Finish,
            Some(_) => return Err(ExecutionError::Configuration),
        };
        let empty = Map::new();
        let batch = match block.get("batch") {
            None => &empty,
            Some(batch) => batch.as_object().ok_or(ExecutionError::Configuration)?,
        };
        only(batch, &["max_records", "window_seconds", "max_bytes"])?;
        let reconnect = match block.get("reconnect") {
            None => &empty,
            Some(reconnect) => reconnect.as_object().ok_or(ExecutionError::Configuration)?,
        };
        only(
            reconnect,
            &["initial_delay_ms", "max_delay_seconds", "max_attempts"],
        )?;
        let max_event_bytes =
            MAX_EVENT_BYTES.read(block, "max_event_bytes", DEFAULT_MAX_EVENT_BYTES as u64)?
                as usize;
        let batch = BatchLimits {
            max_records: MAX_RECORDS.read(batch, "max_records", DEFAULT_MAX_RECORDS as u64)?
                as usize,
            window: Duration::from_secs(WINDOW_SECONDS.read(
                batch,
                "window_seconds",
                DEFAULT_WINDOW_SECONDS,
            )?),
            max_bytes: MAX_BATCH_BYTES.read(batch, "max_bytes", DEFAULT_MAX_BATCH_BYTES as u64)?
                as usize,
        };
        // A batch holds whole events: the byte bound must leave room for one.
        if batch.max_bytes < max_event_bytes {
            return Err(ExecutionError::Configuration);
        }
        let session = SessionLimits {
            max_duration: Duration::from_secs(MAX_DURATION_SECONDS.read(
                block,
                "max_duration_seconds",
                DEFAULT_MAX_DURATION_SECONDS,
            )?),
            reconnect: Reconnect {
                initial: Duration::from_millis(RECONNECT_INITIAL_MS.read(
                    reconnect,
                    "initial_delay_ms",
                    DEFAULT_RECONNECT_INITIAL_MS,
                )?),
                max: Duration::from_secs(RECONNECT_MAX_SECONDS.read(
                    reconnect,
                    "max_delay_seconds",
                    DEFAULT_RECONNECT_MAX_SECONDS,
                )?),
                attempts: RECONNECT_ATTEMPTS.read(
                    reconnect,
                    "max_attempts",
                    u64::from(DEFAULT_RECONNECT_ATTEMPTS),
                )? as u32,
            },
        };
        let idle_timeout = Duration::from_secs(IDLE_SECONDS.read(
            block,
            "idle_timeout_seconds",
            DEFAULT_IDLE_SECONDS,
        )?);
        Ok(Self {
            form,
            records_path,
            position: source,
            event_types,
            on_close,
            send_as,
            idle_timeout,
            max_event_bytes,
            batch,
            session,
            grpc,
            webhook: None,
        })
    }
}

impl StreamingSettings {
    /// The feed that reads this stream, for a form Runnel opens itself. A form whose records
    /// arrive on their own (a push form) has no feed to build: its host attaches one.
    pub fn build_feed(&self) -> Result<Box<dyn super::RecordFeed>, ExecutionError> {
        let decoder = super::EventDecoder::new(
            self.records_path.clone(),
            self.position.clone(),
            self.event_types.clone(),
        );
        match self.form {
            Form::EventStream => Ok(Box::new(super::EventStreamFeed::new(
                decoder,
                self.idle_timeout,
                self.max_event_bytes,
                self.on_close,
            ))),
            Form::Lines => Ok(Box::new(super::LineFeed::new(
                decoder,
                self.idle_timeout,
                self.max_event_bytes,
                self.on_close,
            ))),
            Form::Grpc => Ok(Box::new(super::GrpcFeed::new(
                decoder,
                self.idle_timeout,
                self.on_close,
            ))),
            // Nothing posts to a feed built here: a read that has no listener (`read`, `check`,
            // a dry run) sees an empty stream.
            Form::Webhook => Ok(Box::new(super::WebhookFeed::detached())),
            Form::WebSocket => Ok(Box::new(super::WebSocketFeed::new(
                decoder,
                self.idle_timeout,
                self.max_event_bytes,
                self.on_close,
            ))),
        }
    }
}
