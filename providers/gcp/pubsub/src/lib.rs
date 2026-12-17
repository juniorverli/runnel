//! The Pub/Sub publisher for domain events: the REST `topics:publish` call behind the
//! core's publish port, with the Google credentials the adapter already uses (ADC).
//!
//! A publish call is one HTTP request of at most [`MAX_MESSAGES_PER_REQUEST`] messages and
//! [`MAX_REQUEST_BYTES`] bytes. A 429 or 5xx answer is retried a bounded number of times with
//! doubling waits; any other refusal, or a transport failure, is a typed error at once. A transport
//! failure is not retried, because a publish that was accepted but not answered would then repeat.
use base64::Engine as _;
use runnel_core::Diagnostic;
use runnel_core::events::{EventMessage, EventPublisher, EventSpec, PublishFailure, PublishLimits};
use runnel_gcp_auth::{GoogleAccessToken, GoogleAdcTokenProvider, GoogleTokenPort};
use runnel_http::{HardenedOptions, hardened_blocking_client};
use serde_json::{Value, json};
use std::time::Duration;

pub mod destination;
mod steps;

/// The Pub/Sub REST root. Production calls go here, over HTTPS only.
pub const PUBSUB_API_ROOT: &str = "https://pubsub.googleapis.com/v1";
/// The OAuth scope a publish needs.
pub const PUBSUB_SCOPE: &str = "https://www.googleapis.com/auth/pubsub";
/// Pub/Sub accepts 1000 messages and 10 MB per publish request. The adapter stays under 8 MiB, so
/// the framing of the request never crosses the service's limit.
pub const MAX_MESSAGES_PER_REQUEST: usize = 1000;
/// The most request bytes one publish call may send.
pub const MAX_REQUEST_BYTES: usize = 8 * 1024 * 1024;
/// The bytes of a request body outside its entries: `{"messages":[` and `]}`, less the comma that
/// each entry counts for itself in `encoded_bytes`.
pub const REQUEST_OVERHEAD_BYTES: usize = 14;
/// Attempts of a throttled or unavailable request: the first try and three retries.
const ATTEMPTS: u32 = 4;
/// The first wait between two attempts. Each later wait doubles it.
const FIRST_BACKOFF: Duration = Duration::from_millis(250);
/// The longest one request may take, token included.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// The largest acknowledgement the adapter reads.
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
/// Attribute names beginning with this prefix are reserved by Pub/Sub.
const RESERVED_ATTRIBUTE_PREFIX: &str = "goog";

/// One HTTP answer from the Pub/Sub boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PubSubHttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

/// The injectable HTTP boundary. Production uses [`ReqwestPubSubHttp`]; tests inject a fake.
pub trait PubSubHttpPort {
    /// Send one JSON `POST` with a bearer token.
    ///
    /// # Errors
    /// `Transport` when the request cannot be sent or answered within `timeout`.
    fn post(
        &mut self,
        url: &str,
        token: &GoogleAccessToken,
        body: &[u8],
        timeout: Duration,
    ) -> Result<PubSubHttpResponse, PublishFailure>;
}

/// The production HTTP port: the hardened blocking client, HTTPS only. Built with
/// [`ReqwestPubSubHttp::production`], or for a loopback test fixture by [`PubSubPublisher::loopback`].
pub struct ReqwestPubSubHttp {
    client: Option<reqwest::blocking::Client>,
    https_only: bool,
}

impl ReqwestPubSubHttp {
    /// The production port: HTTPS only.
    pub fn production() -> Self {
        Self {
            client: None,
            https_only: true,
        }
    }
}

impl PubSubHttpPort for ReqwestPubSubHttp {
    fn post(
        &mut self,
        url: &str,
        token: &GoogleAccessToken,
        body: &[u8],
        timeout: Duration,
    ) -> Result<PubSubHttpResponse, PublishFailure> {
        use std::io::Read;
        if timeout.is_zero() {
            return Err(PublishFailure::Transport);
        }
        if self.client.is_none() {
            let options = HardenedOptions {
                https_only: self.https_only,
                ..HardenedOptions::https()
            };
            self.client =
                Some(hardened_blocking_client(&options).map_err(|_| PublishFailure::Transport)?);
        }
        let client = self.client.as_ref().ok_or(PublishFailure::Transport)?;
        let mut response = client
            .post(url)
            .timeout(timeout)
            .bearer_auth(token.expose_to_authorization_header())
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body.to_vec())
            .send()
            .map_err(|_| PublishFailure::Transport)?;
        let status = response.status().as_u16();
        let mut bytes = Vec::new();
        response
            .by_ref()
            .take((MAX_RESPONSE_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(|_| PublishFailure::Transport)?;
        if bytes.len() > MAX_RESPONSE_BYTES {
            return Err(PublishFailure::InvalidResponse);
        }
        Ok(PubSubHttpResponse {
            status,
            body: bytes,
        })
    }
}

/// The Pub/Sub publisher. `H` is the HTTP boundary and `A` the token source.
pub struct PubSubPublisher<H = ReqwestPubSubHttp, A = GoogleAdcTokenProvider> {
    http: H,
    auth: A,
    root: String,
    backoff: Duration,
    /// No call runs past this instant: each request and each wait is cut to what is left.
    deadline: Option<std::time::Instant>,
}

impl PubSubPublisher {
    /// The production publisher: ADC credentials with the Pub/Sub scope, against the public API.
    pub fn production() -> Self {
        Self::with_parts(
            ReqwestPubSubHttp::production(),
            GoogleAdcTokenProvider::with_scopes(&[PUBSUB_SCOPE]),
            PUBSUB_API_ROOT,
        )
    }
}

impl<A: GoogleTokenPort> PubSubPublisher<ReqwestPubSubHttp, A> {
    /// A publisher bound to a loopback endpoint, for tests of the adapter against a fake service.
    /// `endpoint` must pass [`runnel_gcp_auth::loopback_endpoint`]; anything else, including the public API,
    /// is refused, and the request goes over plain HTTP only to that loopback address.
    pub fn loopback(endpoint: &str, auth: A) -> Option<Self> {
        let endpoint = runnel_gcp_auth::loopback_endpoint(endpoint)?;
        Some(Self {
            http: ReqwestPubSubHttp {
                client: None,
                https_only: false,
            },
            auth,
            root: format!("{endpoint}/v1"),
            backoff: FIRST_BACKOFF,
            deadline: None,
        })
    }
}

impl<H: PubSubHttpPort, A: GoogleTokenPort> PubSubPublisher<H, A> {
    /// A publisher over the given HTTP port, token source and API root (without a trailing slash).
    pub fn with_parts(http: H, auth: A, root: &str) -> Self {
        Self {
            http,
            auth,
            root: root.trim_end_matches('/').to_owned(),
            backoff: FIRST_BACKOFF,
            deadline: None,
        }
    }

    /// The first wait between attempts. Tests shorten it; production keeps [`FIRST_BACKOFF`].
    pub fn with_backoff(mut self, backoff: Duration) -> Self {
        self.backoff = backoff;
        self
    }

    /// The time one request may take: [`REQUEST_TIMEOUT`], cut to what is left before the deadline.
    /// `Transport` when nothing is left, so no request starts past it.
    fn request_timeout(&self) -> Result<Duration, PublishFailure> {
        match self.deadline {
            None => Ok(REQUEST_TIMEOUT),
            Some(deadline) => Some(
                deadline
                    .saturating_duration_since(std::time::Instant::now())
                    .min(REQUEST_TIMEOUT),
            )
            .filter(|left| !left.is_zero())
            .ok_or(PublishFailure::Transport),
        }
    }

    /// A wait cut to what is left before the deadline.
    fn bounded(&self, wait: Duration) -> Duration {
        self.deadline.map_or(wait, |deadline| {
            wait.min(deadline.saturating_duration_since(std::time::Instant::now()))
        })
    }
}

impl<H: PubSubHttpPort, A: GoogleTokenPort> EventPublisher for PubSubPublisher<H, A> {
    fn limits(&self) -> PublishLimits {
        PublishLimits {
            max_messages: MAX_MESSAGES_PER_REQUEST,
            max_bytes: MAX_REQUEST_BYTES,
            request_overhead: REQUEST_OVERHEAD_BYTES,
        }
    }

    fn encoded_bytes(&self, message: &EventMessage) -> usize {
        // The entry as it appears in the body, followed by the comma that separates it from the next.
        encode_message(message).len() + 1
    }

    fn stop_by(&mut self, deadline: Option<std::time::Instant>) {
        self.deadline = deadline;
    }

    fn publish(&mut self, topic: &str, messages: &[EventMessage]) -> Result<(), PublishFailure> {
        if !valid_pubsub_topic(topic)
            || messages.is_empty()
            || messages.len() > MAX_MESSAGES_PER_REQUEST
        {
            return Err(PublishFailure::Rejected);
        }
        let body = publish_body(messages);
        // The body is the envelope plus the measured entries. Measured in the body itself, so the
        // limit holds for the bytes the service receives, escapes included.
        let measured = REQUEST_OVERHEAD_BYTES
            + messages
                .iter()
                .map(|message| self.encoded_bytes(message))
                .sum::<usize>();
        if body.len() != measured || body.len() > MAX_REQUEST_BYTES {
            return Err(PublishFailure::Rejected);
        }
        let url = format!("{}/{topic}:publish", self.root);
        let mut wait = self.backoff;
        for attempt in 1..=ATTEMPTS {
            let request_timeout = self.request_timeout()?;
            let token = self
                .auth
                .access_token(request_timeout)
                .map_err(|_| PublishFailure::Credentials)?;
            let request_timeout = self.request_timeout()?;
            let response = self.http.post(&url, &token, &body, request_timeout)?;
            match response.status {
                200 => return acknowledged(&response.body, messages.len()),
                401 => return Err(PublishFailure::Credentials),
                429 | 500..=599 if attempt < ATTEMPTS => {
                    std::thread::sleep(self.bounded(wait));
                    wait = wait.saturating_mul(2);
                }
                429 | 500..=599 => return Err(PublishFailure::Unavailable),
                _ => return Err(PublishFailure::Rejected),
            }
        }
        Err(PublishFailure::Unavailable)
    }
}

/// The JSON entry of one message: its payload in base64, its attributes, and its ordering key when
/// the block asked for ordering. Each entry is encoded once, so its measured size is its real size.
fn encode_message(message: &EventMessage) -> Vec<u8> {
    let mut entry = serde_json::Map::new();
    entry.insert(
        "data".to_owned(),
        Value::String(base64::engine::general_purpose::STANDARD.encode(&message.payload)),
    );
    #[cfg(not(feature = "otel"))]
    entry.insert("attributes".to_owned(), json!(message.attributes));
    #[cfg(feature = "otel")]
    {
        use opentelemetry::trace::TraceContextExt;
        use runnel_core::events::{TRACEPARENT_ATTRIBUTE, TRACESTATE_ATTRIBUTE};
        let mut attributes = message.attributes.clone();
        let context = opentelemetry::Context::current();
        let span = context.span();
        let sc = span.span_context();
        if sc.is_valid() {
            attributes.insert(
                TRACEPARENT_ATTRIBUTE.to_owned(),
                format!(
                    "00-{}-{}-{:02x}",
                    sc.trace_id(),
                    sc.span_id(),
                    sc.trace_flags().to_u8() & 1
                ),
            );
            let state = sc.trace_state().header();
            if !state.is_empty() {
                attributes.insert(TRACESTATE_ATTRIBUTE.to_owned(), state);
            }
        }
        entry.insert("attributes".to_owned(), json!(attributes));
    }
    if let Some(key) = &message.ordering_key {
        entry.insert("orderingKey".to_owned(), Value::String(key.clone()));
    }
    serde_json::to_vec(&Value::Object(entry)).unwrap_or_default()
}

/// The JSON body of a publish request: the envelope with the entries separated by commas. Its length
/// is `REQUEST_OVERHEAD_BYTES` plus the encoded size of each entry, as `encoded_bytes` reports them.
fn publish_body(messages: &[EventMessage]) -> Vec<u8> {
    let mut body = b"{\"messages\":[".to_vec();
    for (index, message) in messages.iter().enumerate() {
        if index > 0 {
            body.push(b',');
        }
        body.extend_from_slice(&encode_message(message));
    }
    body.extend_from_slice(b"]}");
    body
}

/// The acknowledgement of a publish: one message ID per message sent.
fn acknowledged(body: &[u8], sent: usize) -> Result<(), PublishFailure> {
    let answer: Value =
        serde_json::from_slice(body).map_err(|_| PublishFailure::InvalidResponse)?;
    let ids = answer
        .get("messageIds")
        .and_then(Value::as_array)
        .ok_or(PublishFailure::InvalidResponse)?;
    if ids.len() == sent
        && ids
            .iter()
            .all(|id| id.as_str().is_some_and(|id| !id.is_empty()))
    {
        Ok(())
    } else {
        Err(PublishFailure::InvalidResponse)
    }
}

/// Whether `topic` is a full topic path, `projects/PROJECT/topics/TOPIC`. The project is a project
/// ID, optionally scoped to a domain (`example.com:PROJECT`). The topic is 3 to 255 bytes, starts
/// with a letter, uses letters, digits and `-._~+` (a percent sign is refused, so no encoded separator
/// can reach the URL path), and does not start with `goog`.
pub fn valid_pubsub_topic(topic: &str) -> bool {
    let parts: Vec<&str> = topic.split('/').collect();
    let [projects, project, topics, name] = parts[..] else {
        return false;
    };
    projects == "projects" && topics == "topics" && valid_project(project) && valid_topic(name)
}

fn valid_project(project: &str) -> bool {
    let id = match project.split_once(':') {
        Some((domain, id)) => {
            if domain.is_empty()
                || !domain.bytes().all(|byte| {
                    byte.is_ascii_lowercase()
                        || byte.is_ascii_digit()
                        || matches!(byte, b'.' | b'-')
                })
            {
                return false;
            }
            id
        }
        None => project,
    };
    (6..=30).contains(&id.len())
        && id.as_bytes()[0].is_ascii_lowercase()
        && id
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        && !id.ends_with('-')
}

fn valid_topic(name: &str) -> bool {
    (3..=255).contains(&name.len())
        && name.as_bytes()[0].is_ascii_alphabetic()
        && name.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~' | b'+')
        })
        && !name.starts_with(RESERVED_ATTRIBUTE_PREFIX)
}

/// The `events` block's refusals that need the provider's rules: the topic's form, and attribute
/// names Pub/Sub reserves. The core's own rules run first, through [`EventSpec::from_destination`].
pub fn validate_events_for_pubsub(destination: &Value) -> Vec<Diagnostic> {
    match EventSpec::from_destination(destination) {
        Err(errors) => errors,
        Ok(None) => Vec::new(),
        Ok(Some(spec)) => {
            let mut errors = Vec::new();
            if !valid_pubsub_topic(spec.topic()) {
                errors.push(runnel_core::diagnostic(
                    "RNL-DESTINATION-EVENTS-TOPIC-INVALID",
                    "destination",
                    "/events/topic",
                    "events topic must be projects/PROJECT/topics/TOPIC.",
                ));
            }
            if spec
                .attribute_names()
                .any(|name| name.starts_with(RESERVED_ATTRIBUTE_PREFIX))
            {
                errors.push(runnel_core::diagnostic(
                    "RNL-DESTINATION-EVENTS-ATTRIBUTES-INVALID",
                    "destination",
                    "/events/attributes",
                    "events attribute names must not start with goog, which Pub/Sub reserves.",
                ));
            }
            errors
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/pubsub_tests.rs"]
mod tests;
