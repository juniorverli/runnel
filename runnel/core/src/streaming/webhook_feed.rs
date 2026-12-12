//! The push feed of the `webhook` form, and the rules a request of a webhook listener follows.
//!
//! Two halves share one queue. The [`WebhookEndpoint`] is what a listener calls for each inbound
//! request: it checks who is posting, reads the body into records and puts them in the queue. The
//! [`WebhookFeed`] is the [`RecordFeed`] the micro-batch committer reads: it hands out the queued
//! requests in arrival order.
//!
//! A request is answered with success only after the batch that holds its records is committed.
//! The committer tells the feed when that happened ([`RecordFeed::acknowledge`]) and the request,
//! which has been waiting, answers. When the batch is not published ([`RecordFeed::abandon`]) or
//! the feed is closed, the waiting requests are answered with the retryable status, and the
//! sender posts them again. A full queue gets the same status at once and nothing is taken. A
//! request that runs out of time while its records are still queued is withdrawn, so its resend
//! cannot repeat it; one that runs out of time after a batch took it may still commit, and its
//! resend then repeats the records (delivery is at least once, and a destination that
//! deduplicates by key absorbs the repeat).
//!
//! Nothing here logs. A body, a header value or a secret is never in an error, a counter or a
//! `Debug` output.
use super::decoder::EventDecoder;
use super::feed::{BatchReceipt, FeedError, FeedItem, FeedLink, FeedPoll, RecordFeed};
use super::settings::StreamingSettings;
use super::webhook::{
    Echo, Handshake, HandshakeMethod, Locator, MAX_CHALLENGE_BYTES, WebhookSettings,
};
use super::webhook_auth::{Presented, Secrets, constant_time_eq};
use crate::execution::ExecutionError;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    sync::{
        Arc, Condvar, Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

/// How long a sender is told to wait before it posts again.
const RETRY_AFTER_SECONDS: u32 = 2;

/// What the listener read of a request's head.
pub struct InboundHead<'a> {
    pub method: &'a str,
    /// The path without its query.
    pub path: &'a str,
    /// The raw query string, without the `?`.
    pub query: &'a str,
    /// Looks a header up by lower-case name.
    pub header: &'a dyn Fn(&str) -> Option<&'a str>,
    /// The declared body length, when the request declares one.
    pub content_length: Option<u64>,
    /// Seconds since the epoch.
    pub now: i64,
}

/// What a listener sends back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reply {
    pub status: u16,
    pub content_type: &'static str,
    pub body: Vec<u8>,
    /// Seconds for a `Retry-After` header.
    pub retry_after: Option<u32>,
    /// The value of an `Allow` header.
    pub allow: Option<&'static str>,
}

impl Reply {
    fn json(status: u16, code: &str) -> Self {
        Self {
            status,
            content_type: "application/json",
            body: json!({ "code": code }).to_string().into_bytes(),
            retry_after: None,
            allow: None,
        }
    }

    fn retry(settings: &WebhookSettings, code: &str) -> Self {
        Self {
            retry_after: Some(RETRY_AFTER_SECONDS),
            ..Self::json(settings.retry_status, code)
        }
    }
}

/// What a head leaves to do.
#[derive(Debug, PartialEq, Eq)]
pub enum Head {
    /// The head is complete and the body is to be read.
    ReadBody,
    /// The request is answered without a body (a refusal, or a handshake that has none).
    Answered(Reply),
}

/// A request whose records wait for their batch.
#[derive(Debug)]
pub struct Ticket {
    id: u64,
    records: usize,
}

/// What a body leaves to do.
#[derive(Debug)]
pub enum Submitted {
    Answered(Reply),
    /// Wait for the commit with [`WebhookEndpoint::wait`].
    Waiting(Ticket),
}

/// Counters of what the endpoint has done, for status and metrics. No count carries a value.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WebhookStats {
    pub received: u64,
    /// Requests answered with success after their batch committed.
    pub committed_requests: u64,
    pub committed_records: u64,
    pub refused_unauthenticated: u64,
    pub refused_invalid: u64,
    pub refused_too_large: u64,
    pub retry_queue_full: u64,
    pub retry_not_committed: u64,
    pub handshakes: u64,
    pub queued: u64,
}

#[derive(Default)]
struct Counters {
    received: AtomicU64,
    committed_requests: AtomicU64,
    committed_records: AtomicU64,
    refused_unauthenticated: AtomicU64,
    refused_invalid: AtomicU64,
    refused_too_large: AtomicU64,
    retry_queue_full: AtomicU64,
    retry_not_committed: AtomicU64,
    handshakes: AtomicU64,
}

fn bump(counter: &AtomicU64) {
    counter.fetch_add(1, Ordering::Relaxed);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Committed,
    NotCommitted,
}

struct Queued {
    id: u64,
    item: FeedItem,
}

struct State {
    queue: VecDeque<Queued>,
    queued_bytes: usize,
    /// Handed to the committer, not yet settled, in order.
    in_flight: VecDeque<u64>,
    /// Requests that still wait for their answer.
    waiting: HashSet<u64>,
    settled: HashMap<u64, Outcome>,
    next_id: u64,
    open: bool,
}

struct Shared {
    state: Mutex<State>,
    /// A request was queued.
    queued: Condvar,
    /// A request was settled.
    settled: Condvar,
    counters: Counters,
}

impl Shared {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                queue: VecDeque::new(),
                queued_bytes: 0,
                in_flight: VecDeque::new(),
                waiting: HashSet::new(),
                settled: HashMap::new(),
                next_id: 1,
                open: true,
            }),
            queued: Condvar::new(),
            settled: Condvar::new(),
            counters: Counters::default(),
        })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl State {
    fn settle(&mut self, id: u64, outcome: Outcome) {
        if self.waiting.remove(&id) {
            self.settled.insert(id, outcome);
        }
    }
}

/// The side of the listener: one per declared path.
pub struct WebhookEndpoint {
    settings: WebhookSettings,
    decoder: EventDecoder,
    secrets: Secrets,
    max_body_bytes: usize,
    queue_bytes: usize,
    shared: Arc<Shared>,
}

impl std::fmt::Debug for WebhookEndpoint {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WebhookEndpoint")
            .field("path", &self.settings.path)
            .finish_non_exhaustive()
    }
}

impl WebhookEndpoint {
    /// The endpoint and the feed of one webhook stream. `secrets` holds the resolved value of
    /// every config field [`WebhookSettings::secret_keys`] names; an empty or missing one is a
    /// configuration error, never an open endpoint.
    pub fn new(
        settings: &StreamingSettings,
        secrets: BTreeMap<String, String>,
    ) -> Result<(Self, WebhookFeed), ExecutionError> {
        let webhook = settings
            .webhook
            .clone()
            .ok_or(ExecutionError::Configuration)?;
        if webhook
            .secret_keys()
            .iter()
            .any(|key| secrets.get(*key).is_none_or(String::is_empty))
        {
            return Err(ExecutionError::Configuration);
        }
        let shared = Shared::new();
        let endpoint = Self {
            decoder: EventDecoder::new(
                settings.records_path.clone(),
                settings.position.clone(),
                Vec::new(),
            ),
            settings: webhook,
            secrets: Secrets::new(secrets),
            max_body_bytes: settings.max_event_bytes,
            queue_bytes: settings.batch.max_bytes,
            shared: Arc::clone(&shared),
        };
        Ok((endpoint, WebhookFeed { shared }))
    }

    pub fn path(&self) -> &str {
        &self.settings.path
    }

    pub fn max_body_bytes(&self) -> usize {
        self.max_body_bytes
    }

    pub fn request_timeout(&self) -> Duration {
        self.settings.request_timeout
    }

    pub fn max_concurrent_requests(&self) -> usize {
        self.settings.max_concurrent_requests
    }

    pub fn stats(&self) -> WebhookStats {
        let counters = &self.shared.counters;
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        WebhookStats {
            received: load(&counters.received),
            committed_requests: load(&counters.committed_requests),
            committed_records: load(&counters.committed_records),
            refused_unauthenticated: load(&counters.refused_unauthenticated),
            refused_invalid: load(&counters.refused_invalid),
            refused_too_large: load(&counters.refused_too_large),
            retry_queue_full: load(&counters.retry_queue_full),
            retry_not_committed: load(&counters.retry_not_committed),
            handshakes: load(&counters.handshakes),
            queued: self.shared.lock().queue.len() as u64,
        }
    }

    /// Release every waiting request with the retryable answer and refuse new ones. A listener
    /// that is stopping calls this so that no sender waits for a commit that will not come.
    pub fn close(&self) {
        close_shared(&self.shared);
    }

    fn unauthenticated(&self) -> Reply {
        bump(&self.shared.counters.refused_unauthenticated);
        Reply::json(401, "unauthorized")
    }

    fn invalid(&self, code: &str) -> Reply {
        bump(&self.shared.counters.refused_invalid);
        Reply::json(400, code)
    }

    /// Decide what the head alone decides: the method, the declared length, a bearer token, the
    /// presence and the range of a signature's headers, and a `GET` handshake. Nothing of the
    /// body has been read when this is called.
    pub fn check_head(&self, head: &InboundHead<'_>) -> Head {
        bump(&self.shared.counters.received);
        let handshake_get = self
            .settings
            .handshake
            .as_ref()
            .filter(|handshake| handshake.method == HandshakeMethod::Get);
        if head.method == "GET"
            && let Some(handshake) = handshake_get
        {
            return Head::Answered(self.answer_get_handshake(handshake, head.query));
        }
        if head.method != "POST" {
            bump(&self.shared.counters.refused_invalid);
            return Head::Answered(Reply {
                allow: Some(if handshake_get.is_some() {
                    "GET, POST"
                } else {
                    "POST"
                }),
                ..Reply::json(405, "method_not_allowed")
            });
        }
        let presented = Presented {
            header: head.header,
            now: head.now,
        };
        if !self.settings.auth.check_head(&self.secrets, &presented) {
            return Head::Answered(self.unauthenticated());
        }
        match head.content_length {
            Some(length) if length > self.max_body_bytes as u64 => {
                bump(&self.shared.counters.refused_too_large);
                Head::Answered(Reply::json(413, "body_too_large"))
            }
            _ => Head::ReadBody,
        }
    }

    /// The answer to a request the listener has no room for (its concurrent requests are all in
    /// use): the same retryable status as a full queue.
    pub fn overloaded(&self) -> Reply {
        bump(&self.shared.counters.retry_queue_full);
        Reply::retry(&self.settings, "overloaded")
    }

    /// The answer to a request that could not be handled (a handler that failed).
    pub fn unavailable(&self) -> Reply {
        bump(&self.shared.counters.retry_not_committed);
        Reply::retry(&self.settings, "unavailable")
    }

    /// The answer to a body that was not complete in time.
    pub fn body_timeout(&self) -> Reply {
        bump(&self.shared.counters.refused_invalid);
        Reply::json(408, "body_timeout")
    }

    /// A body that grew past the limit while it was read.
    pub fn too_large(&self) -> Reply {
        bump(&self.shared.counters.refused_too_large);
        Reply::json(413, "body_too_large")
    }

    /// Check the signature over the whole body, read the records out of it and queue them.
    pub fn submit(&self, head: &InboundHead<'_>, body: &[u8]) -> Submitted {
        let presented = Presented {
            header: head.header,
            now: head.now,
        };
        if body.len() > self.max_body_bytes {
            return Submitted::Answered(self.too_large());
        }
        if !self
            .settings
            .auth
            .check_body(&self.secrets, &presented, body)
        {
            return Submitted::Answered(self.unauthenticated());
        }
        let Ok(payload) = crate::parse_strict_json(body) else {
            return Submitted::Answered(self.invalid("body_not_json"));
        };
        if let Some(handshake) = self
            .settings
            .handshake
            .as_ref()
            .filter(|handshake| handshake.method == HandshakeMethod::Post)
            && let Some(reply) = self.answer_post_handshake(handshake, &payload)
        {
            return Submitted::Answered(reply);
        }
        let Ok(item) = self.decoder.item(&payload, None, body.len()) else {
            return Submitted::Answered(self.invalid("body_not_records"));
        };
        let records = item.records.len();
        if records == 0 {
            // Nothing to commit: the request is as durable as it will ever be.
            return Submitted::Answered(self.accepted(0));
        }
        let mut state = self.shared.lock();
        let full = state.queue.len() >= self.settings.queue_limit
            || (!state.queue.is_empty() && state.queued_bytes + item.bytes > self.queue_bytes);
        if !state.open || full {
            drop(state);
            bump(&self.shared.counters.retry_queue_full);
            return Submitted::Answered(Reply::retry(&self.settings, "queue_full"));
        }
        let id = state.next_id;
        state.next_id += 1;
        state.queued_bytes += item.bytes;
        state.queue.push_back(Queued { id, item });
        state.waiting.insert(id);
        drop(state);
        self.shared.queued.notify_one();
        Submitted::Waiting(Ticket { id, records })
    }

    /// Wait until the batch that holds the request's records is committed or given up, or
    /// until `deadline`.
    pub fn wait(&self, ticket: Ticket, deadline: Instant) -> Reply {
        let mut state = self.shared.lock();
        loop {
            match state.settled.remove(&ticket.id) {
                Some(Outcome::Committed) => {
                    drop(state);
                    bump(&self.shared.counters.committed_requests);
                    self.shared
                        .counters
                        .committed_records
                        .fetch_add(ticket.records as u64, Ordering::Relaxed);
                    return self.accepted(ticket.records);
                }
                Some(Outcome::NotCommitted) => {
                    drop(state);
                    bump(&self.shared.counters.retry_not_committed);
                    return Reply::retry(&self.settings, "not_committed");
                }
                None => {}
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                state.waiting.remove(&ticket.id);
                if let Some(at) = state.queue.iter().position(|queued| queued.id == ticket.id) {
                    // Still queued: withdrawn, so the sender's resend cannot repeat it.
                    if let Some(queued) = state.queue.remove(at) {
                        state.queued_bytes = state.queued_bytes.saturating_sub(queued.item.bytes);
                    }
                }
                drop(state);
                bump(&self.shared.counters.retry_not_committed);
                return Reply::retry(&self.settings, "not_committed");
            }
            state = self
                .shared
                .settled
                .wait_timeout(state, left)
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .0;
        }
    }

    fn accepted(&self, records: usize) -> Reply {
        Reply {
            status: self.settings.accepted_status,
            content_type: "application/json",
            body: if self.settings.accepted_status == 204 {
                Vec::new()
            } else {
                json!({ "code": "committed", "records": records })
                    .to_string()
                    .into_bytes()
            },
            retry_after: None,
            allow: None,
        }
    }

    fn echo(&self, handshake: &Handshake, challenge: &str) -> Option<Reply> {
        let printable = challenge.len() <= MAX_CHALLENGE_BYTES
            && !challenge.is_empty()
            && challenge.bytes().all(|byte| (0x20..0x7f).contains(&byte));
        if !printable {
            return None;
        }
        bump(&self.shared.counters.handshakes);
        let (content_type, body) = match &handshake.echo {
            Echo::Text => ("text/plain; charset=utf-8", challenge.as_bytes().to_vec()),
            Echo::Json(field) => (
                "application/json",
                json!({ field.as_str(): challenge })
                    .to_string()
                    .into_bytes(),
            ),
        };
        Some(Reply {
            status: 200,
            content_type,
            body,
            retry_after: None,
            allow: None,
        })
    }

    fn answer_post_handshake(&self, handshake: &Handshake, payload: &Value) -> Option<Reply> {
        let (Locator::Field(when), Locator::Field(challenge)) =
            (&handshake.when, &handshake.challenge)
        else {
            return None;
        };
        if scalar_text(at(payload, when))? != handshake.equals {
            return None;
        }
        Some(
            scalar_text(at(payload, challenge))
                .and_then(|challenge| self.echo(handshake, &challenge))
                .unwrap_or_else(|| self.invalid("challenge_invalid")),
        )
    }

    fn answer_get_handshake(&self, handshake: &Handshake, query: &str) -> Reply {
        let parameters = parse_query(query);
        let (Locator::Param(when), Locator::Param(challenge), Some((token_param, token_key))) =
            (&handshake.when, &handshake.challenge, &handshake.verify)
        else {
            return self.invalid("not_a_handshake");
        };
        let token_ok = parameters
            .get(token_param.as_str())
            .zip(self.secrets.get(token_key))
            .is_some_and(|(sent, expected)| constant_time_eq(sent.as_bytes(), expected.as_bytes()));
        if !token_ok {
            return self.unauthenticated();
        }
        if parameters.get(when.as_str()) != Some(&handshake.equals) {
            return self.invalid("not_a_handshake");
        }
        parameters
            .get(challenge.as_str())
            .and_then(|challenge| self.echo(handshake, challenge))
            .unwrap_or_else(|| self.invalid("challenge_invalid"))
    }
}

fn at<'a>(value: &'a Value, path: &[String]) -> Option<&'a Value> {
    path.iter().try_fold(value, |value, key| value.get(key))
}

fn scalar_text(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::String(text) => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

fn percent_decode(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        match bytes[at] {
            b'+' => out.push(b' '),
            b'%' => {
                let pair = text.get(at + 1..at + 3)?;
                out.push(u8::from_str_radix(pair, 16).ok()?);
                at += 2;
            }
            byte => out.push(byte),
        }
        at += 1;
    }
    String::from_utf8(out).ok()
}

/// The parameters of a query string; a parameter that repeats keeps its first value.
fn parse_query(query: &str) -> BTreeMap<String, String> {
    let mut parameters = BTreeMap::new();
    for pair in query.split('&').take(32) {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        if let (Some(name), Some(value)) = (percent_decode(name), percent_decode(value)) {
            parameters.entry(name).or_insert(value);
        }
    }
    parameters
}

fn close_shared(shared: &Shared) {
    let mut state = shared.lock();
    state.open = false;
    let mut doomed: Vec<u64> = state.in_flight.drain(..).collect();
    doomed.extend(state.queue.drain(..).map(|queued| queued.id));
    state.queued_bytes = 0;
    for id in doomed {
        state.settle(id, Outcome::NotCommitted);
    }
    drop(state);
    shared.settled.notify_all();
}

/// The feed of one webhook stream: the queued requests, in arrival order.
pub struct WebhookFeed {
    shared: Arc<Shared>,
}

impl WebhookFeed {
    /// A feed nothing posts to: a read that has no listener sees an empty stream.
    pub fn detached() -> Self {
        Self {
            shared: Shared::new(),
        }
    }
}

impl RecordFeed for WebhookFeed {
    fn connect(
        &mut self,
        _committed: Option<&str>,
        _link: &mut dyn FeedLink,
    ) -> Result<(), FeedError> {
        self.shared.lock().open = true;
        Ok(())
    }

    fn poll(&mut self, wait: Duration) -> Result<FeedPoll, FeedError> {
        let deadline = Instant::now() + wait;
        let mut state = self.shared.lock();
        loop {
            if let Some(queued) = state.queue.pop_front() {
                state.queued_bytes = state.queued_bytes.saturating_sub(queued.item.bytes);
                state.in_flight.push_back(queued.id);
                return Ok(FeedPoll::Item(queued.item));
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Ok(FeedPoll::Idle);
            }
            state = self
                .shared
                .queued
                .wait_timeout(state, left)
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .0;
        }
    }

    fn acknowledge(&mut self, receipt: &BatchReceipt) -> Result<(), FeedError> {
        let mut state = self.shared.lock();
        for _ in 0..receipt.items {
            let Some(id) = state.in_flight.pop_front() else {
                break;
            };
            state.settle(id, Outcome::Committed);
        }
        drop(state);
        self.shared.settled.notify_all();
        Ok(())
    }

    fn abandon(&mut self) {
        let mut state = self.shared.lock();
        while let Some(id) = state.in_flight.pop_front() {
            state.settle(id, Outcome::NotCommitted);
        }
        drop(state);
        self.shared.settled.notify_all();
    }

    fn close(&mut self) {
        close_shared(&self.shared);
    }
}
