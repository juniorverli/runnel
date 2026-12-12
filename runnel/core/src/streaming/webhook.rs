//! The `webhook` form of a streaming stream: the sender pushes records to a listener Runnel
//! runs, instead of Runnel holding a connection open. Experimental.
//!
//! The manifest declares everything specific to the sender: the path it posts to, where the
//! records are inside the body, the field that orders them (when the sender has one), how the
//! sender proves who it is, the verification handshake it performs when a subscription is
//! created, and the status codes it is answered with. This module reads that block; the feed and
//! the request rules are in [`super::webhook_feed`], the signature checks in
//! [`super::webhook_auth`].
use super::committer::{BatchLimits, Reconnect, SessionLimits};
use super::decoder::PositionSource;
use super::settings::{
    DEFAULT_IDLE_SECONDS, DEFAULT_MAX_BATCH_BYTES, DEFAULT_MAX_DURATION_SECONDS,
    DEFAULT_MAX_EVENT_BYTES, DEFAULT_MAX_RECORDS, DEFAULT_RECONNECT_ATTEMPTS,
    DEFAULT_RECONNECT_INITIAL_MS, DEFAULT_RECONNECT_MAX_SECONDS, DEFAULT_WINDOW_SECONDS, Form,
    MAX_BATCH_BYTES, MAX_DURATION_SECONDS, MAX_EVENT_BYTES, MAX_RECORDS, OnClose, RangeLimits,
    SendAs, StreamingSettings, WINDOW_SECONDS, only, path,
};
use super::webhook_auth::{
    HmacAlgorithm, HmacRule, PayloadPart, SignatureEncoding, TimestampFormat, TimestampRule,
    WebhookAuth, parse_payload,
};
use crate::execution::ExecutionError;
use serde_json::{Map, Value};
use std::time::Duration;

pub const DEFAULT_QUEUE_LIMIT: usize = 1_000;
pub const QUEUE_LIMIT: RangeLimits = RangeLimits::new(1, 100_000);
pub const DEFAULT_MAX_CONCURRENT_REQUESTS: usize = 64;
pub const MAX_CONCURRENT_REQUESTS: RangeLimits = RangeLimits::new(1, 1_024);
pub const DEFAULT_REQUEST_TIMEOUT_SECONDS: u64 = 30;
pub const REQUEST_TIMEOUT_SECONDS: RangeLimits = RangeLimits::new(1, 300);
/// How much longer than `batch.window_seconds` a request must be allowed to wait. A request is
/// answered when the batch that holds it is committed, which is at the earliest one window after
/// the batch took its first event and then takes the time of the destination's commit. A request
/// that gives up before that is answered with the retry status although its records are
/// committed, and its resend repeats them.
pub const COMMIT_MARGIN_SECONDS: u64 = 10;
pub const DEFAULT_TOLERANCE_SECONDS: u64 = 300;
pub const TOLERANCE_SECONDS: RangeLimits = RangeLimits::new(1, 86_400);
/// The longest challenge a handshake echoes.
pub const MAX_CHALLENGE_BYTES: usize = 256;

/// The method of the verification handshake request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandshakeMethod {
    /// A signed `POST` whose body says it is a challenge.
    Post,
    /// An unsigned `GET` whose query says it is a challenge; it must carry the verify token.
    Get,
}

/// Where a handshake value is found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Locator {
    /// A field of the JSON body.
    Field(Vec<String>),
    /// A query parameter.
    Param(String),
}

/// How the challenge is answered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Echo {
    /// The challenge as `text/plain`.
    Text,
    /// A JSON object with the challenge in this field.
    Json(String),
}

/// The verification handshake a sender performs when a subscription is created.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Handshake {
    pub method: HandshakeMethod,
    /// What marks a request as a challenge: a value at a location.
    pub when: Locator,
    pub equals: String,
    pub challenge: Locator,
    /// A `GET` handshake carries a token the receiver compares: the query parameter and the
    /// config field that holds the secret.
    pub verify: Option<(String, String)>,
    pub echo: Echo,
}

/// The `webhook` block of a stream.
#[derive(Clone, Debug)]
pub struct WebhookSettings {
    /// The path the sender posts to, starting with `/`.
    pub path: String,
    pub auth: WebhookAuth,
    pub handshake: Option<Handshake>,
    /// The status of a request whose records are committed.
    pub accepted_status: u16,
    /// The status of a request the sender must send again.
    pub retry_status: u16,
    /// Requests held in the queue, not yet taken by a batch.
    pub queue_limit: usize,
    pub max_concurrent_requests: usize,
    /// How long a request may take, from its head to its answer; it covers the wait for the
    /// batch that holds its records to commit.
    pub request_timeout: Duration,
}

impl WebhookSettings {
    /// The config fields whose secret values the host resolves before the listener starts.
    pub fn secret_keys(&self) -> Vec<&str> {
        let mut keys = self.auth.secret_keys();
        if let Some((_, secret)) = self
            .handshake
            .as_ref()
            .and_then(|handshake| handshake.verify.as_ref())
        {
            keys.push(secret.as_str());
        }
        keys.sort_unstable();
        keys.dedup();
        keys
    }
}

fn text(
    block: &Map<String, Value>,
    key: &str,
    max: usize,
) -> Result<Option<String>, ExecutionError> {
    match block.get(key) {
        None => Ok(None),
        Some(Value::String(value)) if !value.is_empty() && value.len() <= max => {
            Ok(Some(value.clone()))
        }
        Some(_) => Err(ExecutionError::Configuration),
    }
}

fn required(block: &Map<String, Value>, key: &str, max: usize) -> Result<String, ExecutionError> {
    text(block, key, max)?.ok_or(ExecutionError::Configuration)
}

fn object<'a>(
    block: &'a Map<String, Value>,
    key: &str,
) -> Result<Option<&'a Map<String, Value>>, ExecutionError> {
    block
        .get(key)
        .map(|value| value.as_object().ok_or(ExecutionError::Configuration))
        .transpose()
}

/// A header name: lower-cased, token characters only.
fn header_name(block: &Map<String, Value>, key: &str) -> Result<String, ExecutionError> {
    let name = required(block, key, 128)?;
    name.bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte))
        .then(|| name.to_ascii_lowercase())
        .ok_or(ExecutionError::Configuration)
}

/// The config field a secret is read from, written as the template every manifest uses for a
/// secret reference: `{{ config.signing_secret }}`. Nothing else is accepted, so a literal secret
/// cannot be written here.
fn secret_name(block: &Map<String, Value>, key: &str) -> Result<String, ExecutionError> {
    let text = required(block, key, 160)?;
    let name = text
        .strip_prefix("{{")
        .and_then(|rest| rest.strip_suffix("}}"))
        .map(str::trim)
        .and_then(|inner| inner.strip_prefix("config."))
        .ok_or(ExecutionError::Configuration)?;
    (!name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-'))
    .then(|| name.to_owned())
    .ok_or(ExecutionError::Configuration)
}

fn status(
    block: &Map<String, Value>,
    key: &str,
    allowed: &[u16],
    default: u16,
) -> Result<u16, ExecutionError> {
    match block.get(key) {
        None => Ok(default),
        Some(value) => value
            .as_u64()
            .and_then(|code| u16::try_from(code).ok())
            .filter(|code| allowed.contains(code))
            .ok_or(ExecutionError::Configuration),
    }
}

fn request_path(value: &str) -> bool {
    value.len() <= 256
        && value.starts_with('/')
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"/-._~".contains(&byte))
        && !value.split('/').any(|segment| segment == "..")
}

fn locator(block: &Map<String, Value>, allow_param: bool) -> Result<Locator, ExecutionError> {
    only(block, &["field", "param", "equals"])?;
    match (block.get("field"), block.get("param")) {
        (Some(field), None) => Ok(Locator::Field(path(field)?)),
        (None, Some(Value::String(name)))
            if allow_param && !name.is_empty() && name.len() <= 128 =>
        {
            Ok(Locator::Param(name.clone()))
        }
        _ => Err(ExecutionError::Configuration),
    }
}

fn parse_auth(block: &Map<String, Value>) -> Result<WebhookAuth, ExecutionError> {
    match block.get("scheme").and_then(Value::as_str) {
        Some("bearer") => {
            only(block, &["scheme", "secret"])?;
            Ok(WebhookAuth::Bearer {
                secret: secret_name(block, "secret")?,
            })
        }
        Some("hmac") => {
            only(
                block,
                &[
                    "scheme",
                    "secret",
                    "header",
                    "algorithm",
                    "encoding",
                    "prefix",
                    "timestamp",
                    "signed_payload",
                ],
            )?;
            let algorithm = match block.get("algorithm").and_then(Value::as_str) {
                None | Some("sha256") => HmacAlgorithm::Sha256,
                Some("sha512") => HmacAlgorithm::Sha512,
                Some(_) => return Err(ExecutionError::Configuration),
            };
            let encoding = match block.get("encoding").and_then(Value::as_str) {
                None | Some("hex") => SignatureEncoding::Hex,
                Some("base64") => SignatureEncoding::Base64,
                Some("base64url") => SignatureEncoding::Base64Url,
                Some(_) => return Err(ExecutionError::Configuration),
            };
            let timestamp = object(block, "timestamp")?
                .map(|timestamp| -> Result<TimestampRule, ExecutionError> {
                    only(timestamp, &["header", "tolerance_seconds", "format"])?;
                    Ok(TimestampRule {
                        header: header_name(timestamp, "header")?,
                        tolerance_seconds: TOLERANCE_SECONDS.read(
                            timestamp,
                            "tolerance_seconds",
                            DEFAULT_TOLERANCE_SECONDS,
                        )?,
                        format: match timestamp.get("format").and_then(Value::as_str) {
                            None | Some("unix_seconds") => TimestampFormat::UnixSeconds,
                            Some("rfc3339") => TimestampFormat::Rfc3339,
                            Some(_) => return Err(ExecutionError::Configuration),
                        },
                    })
                })
                .transpose()?;
            let template = text(block, "signed_payload", 256)?.unwrap_or_else(|| {
                if timestamp.is_some() {
                    "{timestamp}.{body}".to_owned()
                } else {
                    "{body}".to_owned()
                }
            });
            let payload = parse_payload(&template).ok_or(ExecutionError::Configuration)?;
            // A timestamp outside the signed bytes could be replaced by a replaying sender; one
            // that is not declared cannot be filled in.
            if timestamp.is_some() != payload.contains(&PayloadPart::Timestamp) {
                return Err(ExecutionError::Configuration);
            }
            Ok(WebhookAuth::Hmac(HmacRule {
                secret: secret_name(block, "secret")?,
                header: header_name(block, "header")?,
                algorithm,
                encoding,
                prefix: text(block, "prefix", 64)?,
                timestamp,
                payload,
            }))
        }
        _ => Err(ExecutionError::Configuration),
    }
}

fn parse_handshake(block: &Map<String, Value>) -> Result<Handshake, ExecutionError> {
    only(
        block,
        &["method", "when", "challenge", "verification", "respond"],
    )?;
    let method = match block.get("method").and_then(Value::as_str) {
        None | Some("POST") => HandshakeMethod::Post,
        Some("GET") => HandshakeMethod::Get,
        Some(_) => return Err(ExecutionError::Configuration),
    };
    let allow_param = method == HandshakeMethod::Get;
    let when = object(block, "when")?.ok_or(ExecutionError::Configuration)?;
    let equals = required(when, "equals", 256)?;
    let challenge = object(block, "challenge")?.ok_or(ExecutionError::Configuration)?;
    if challenge.contains_key("equals") {
        return Err(ExecutionError::Configuration);
    }
    let (when, challenge) = (
        locator(when, allow_param)?,
        locator(challenge, allow_param)?,
    );
    // A body locator needs a body and a parameter needs a query: one method, one place.
    let in_query = |locator: &Locator| matches!(locator, Locator::Param(_));
    if in_query(&when) != allow_param || in_query(&challenge) != allow_param {
        return Err(ExecutionError::Configuration);
    }
    let verify = match (method, object(block, "verification")?) {
        // An unsigned request that makes the receiver echo something must prove it knows a
        // secret first.
        (HandshakeMethod::Get, Some(verify)) => {
            only(verify, &["param", "secret"])?;
            Some((
                required(verify, "param", 128)?,
                secret_name(verify, "secret")?,
            ))
        }
        (HandshakeMethod::Post, None) => None,
        _ => return Err(ExecutionError::Configuration),
    };
    let echo = match object(block, "respond")? {
        None => Echo::Text,
        Some(respond) => {
            only(respond, &["as", "field"])?;
            match respond.get("as").and_then(Value::as_str) {
                Some("text") if !respond.contains_key("field") => Echo::Text,
                Some("json") => Echo::Json(
                    text(respond, "field", 128)?.unwrap_or_else(|| "challenge".to_owned()),
                ),
                _ => return Err(ExecutionError::Configuration),
            }
        }
    };
    Ok(Handshake {
        method,
        when,
        equals,
        challenge,
        verify,
        echo,
    })
}

fn parse_webhook(
    block: &Map<String, Value>,
) -> Result<(WebhookSettings, PositionSource), ExecutionError> {
    only(
        block,
        &[
            "path",
            "position_field",
            "auth",
            "handshake",
            "responses",
            "queue_limit",
            "max_concurrent_requests",
            "request_timeout_seconds",
        ],
    )?;
    let route = required(block, "path", 256)?;
    if !request_path(&route) {
        return Err(ExecutionError::Configuration);
    }
    let position = block
        .get("position_field")
        .map_or(Ok(PositionSource::None), |field| {
            let field = path(field)?;
            (!field.is_empty())
                .then_some(PositionSource::Field(field))
                .ok_or(ExecutionError::Configuration)
        })?;
    let auth = parse_auth(object(block, "auth")?.ok_or(ExecutionError::Configuration)?)?;
    let handshake = object(block, "handshake")?
        .map(parse_handshake)
        .transpose()?;
    let empty = Map::new();
    let responses = object(block, "responses")?.unwrap_or(&empty);
    only(responses, &["accepted", "retry"])?;
    let settings = WebhookSettings {
        path: route,
        auth,
        handshake,
        // `202` would say the records were taken for later: this answer says they are durable.
        accepted_status: status(responses, "accepted", &[200, 201, 204], 200)?,
        retry_status: status(responses, "retry", &[429, 500, 502, 503, 504], 503)?,
        queue_limit: QUEUE_LIMIT.read(block, "queue_limit", DEFAULT_QUEUE_LIMIT as u64)? as usize,
        max_concurrent_requests: MAX_CONCURRENT_REQUESTS.read(
            block,
            "max_concurrent_requests",
            DEFAULT_MAX_CONCURRENT_REQUESTS as u64,
        )? as usize,
        request_timeout: Duration::from_secs(REQUEST_TIMEOUT_SECONDS.read(
            block,
            "request_timeout_seconds",
            DEFAULT_REQUEST_TIMEOUT_SECONDS,
        )?),
    };
    Ok((settings, position))
}

/// Read the whole `streaming` block of a webhook stream. The shared keys are the ones of every
/// form that keeps its limits in the block (`records_path`, `batch`, `max_event_bytes`,
/// `max_duration_seconds`); here `max_event_bytes` is the largest request body.
pub fn parse_block(block: &Map<String, Value>) -> Result<StreamingSettings, ExecutionError> {
    only(
        block,
        &[
            "form",
            "records_path",
            "webhook",
            "batch",
            "max_duration_seconds",
            "max_event_bytes",
        ],
    )?;
    let (webhook, position) = parse_webhook(
        block
            .get("webhook")
            .and_then(Value::as_object)
            .ok_or(ExecutionError::Configuration)?,
    )?;
    let records_path = block.get("records_path").map_or(Ok(Vec::new()), path)?;
    let empty = Map::new();
    let batch = match block.get("batch") {
        None => &empty,
        Some(batch) => batch.as_object().ok_or(ExecutionError::Configuration)?,
    };
    only(batch, &["max_records", "window_seconds", "max_bytes"])?;
    let max_event_bytes =
        MAX_EVENT_BYTES.read(block, "max_event_bytes", DEFAULT_MAX_EVENT_BYTES as u64)? as usize;
    let batch = BatchLimits {
        max_records: MAX_RECORDS.read(batch, "max_records", DEFAULT_MAX_RECORDS as u64)? as usize,
        window: Duration::from_secs(WINDOW_SECONDS.read(
            batch,
            "window_seconds",
            DEFAULT_WINDOW_SECONDS,
        )?),
        max_bytes: MAX_BATCH_BYTES.read(batch, "max_bytes", DEFAULT_MAX_BATCH_BYTES as u64)?
            as usize,
    };
    if batch.max_bytes < max_event_bytes {
        return Err(ExecutionError::Configuration);
    }
    if webhook.request_timeout < batch.window + Duration::from_secs(COMMIT_MARGIN_SECONDS) {
        return Err(ExecutionError::Configuration);
    }
    Ok(StreamingSettings {
        form: Form::Webhook,
        records_path,
        position,
        event_types: Vec::new(),
        // None of the three below applies to a form that holds no connection.
        on_close: OnClose::Reconnect,
        send_as: SendAs::Header,
        idle_timeout: Duration::from_secs(DEFAULT_IDLE_SECONDS),
        max_event_bytes,
        batch,
        session: SessionLimits {
            max_duration: Duration::from_secs(MAX_DURATION_SECONDS.read(
                block,
                "max_duration_seconds",
                DEFAULT_MAX_DURATION_SECONDS,
            )?),
            reconnect: Reconnect {
                initial: Duration::from_millis(DEFAULT_RECONNECT_INITIAL_MS),
                max: Duration::from_secs(DEFAULT_RECONNECT_MAX_SECONDS),
                attempts: DEFAULT_RECONNECT_ATTEMPTS,
            },
        },
        grpc: None,
        webhook: Some(webhook),
    })
}

/// Whether a webhook `streaming` block waits for a request for less time than its batch needs
/// to commit it: `request_timeout_seconds` (default 30) below `batch.window_seconds` (default
/// 5) plus [`COMMIT_MARGIN_SECONDS`]. Read leniently, so that the manifest check can name this
/// cause when [`parse_block`] refuses the block.
pub fn request_timeout_too_short(block: &Value) -> bool {
    let seconds = |parent: Option<&Value>, key: &str, default: u64| {
        parent
            .and_then(|parent| parent.get(key))
            .map_or(Some(default), Value::as_u64)
    };
    let (Some(timeout), Some(window)) = (
        seconds(
            block.get("webhook"),
            "request_timeout_seconds",
            DEFAULT_REQUEST_TIMEOUT_SECONDS,
        ),
        seconds(block.get("batch"), "window_seconds", DEFAULT_WINDOW_SECONDS),
    ) else {
        return false;
    };
    timeout < window.saturating_add(COMMIT_MARGIN_SECONDS)
}
