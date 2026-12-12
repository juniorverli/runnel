//! Events cloud proof: domain events published to a real Pub/Sub topic in a development
//! project, with PokeAPI rows as the event source.
//!
//! Ignored by default. Each test writes to that project, so run it only with
//! `RUNNEL_LIVE_EVENTS=1` and ADC credentials that may publish to and pull from the
//! `runnel-e2e-*` topics and subscriptions:
//!
//! `RUNNEL_LIVE_EVENTS=1 cargo test -p runnel-runtime --features events --test events_live -- --ignored --test-threads=1 --nocapture`
//!
//! The operator creates the topics and subscriptions first and removes them after, with
//! `dev/scripts/cloud-events-proof.sh`. Every object the tests write lives under
//! `e2e-events/` in the test bucket. The control state (commit pointer, event cursor) is
//! kept under `e2e-events/control/`, not at the bucket root, because the product's own
//! control paths at the root are shared with other data in that bucket.
#![cfg(feature = "events")]

use base64::Engine as _;
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, ObjectRef, VersionedObject, pointer_path,
};
use runnel_core::events::{
    EventError, EventMessage, EventPublisher, EventReport, EventSpec, PublicationBudget,
    PublishFailure, PublishLimits, RowDecoder, prepare_run, publish_after_commit,
};
use runnel_core::mapping::OutputIdentity;
use runnel_gcp_auth::{GoogleAccessToken, GoogleAdcTokenProvider, GoogleTokenPort};
use runnel_gcs::GcsObjectStore;
use runnel_gcs_client::GoogleStorageClient;
use runnel_pubsub::{
    PUBSUB_API_ROOT, PUBSUB_SCOPE, PubSubHttpPort, PubSubPublisher, ReqwestPubSubHttp,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const PROJECT: &str = "example-project";
const BUCKET: &str = "example-bucket";
const DATA_PREFIX: &str = "e2e-events/data/";
const CONTROL_PREFIX: &str = "e2e-events/control/";
const STREAM: &str = "pokemon";
const TOPIC: &str = "runnel-e2e-main";
const SUB_UNORDERED: &str = "runnel-e2e-main-sub";
const SUB_ORDERED: &str = "runnel-e2e-main-ordered-sub";
const TOPIC_LATE: &str = "runnel-e2e-late";
const SUB_LATE: &str = "runnel-e2e-late-sub";
const TIMEOUT: Duration = Duration::from_secs(120);
const CHILD_TAG_ENV: &str = "CLOUD_PROOF_CHILD_TAG";

// ---------------------------------------------------------------------------------------------
// Guards and names
// ---------------------------------------------------------------------------------------------

/// Refuses to run unless the operator opted in and every name is a proof test name.
fn guard() {
    assert_eq!(
        std::env::var("RUNNEL_LIVE_EVENTS").as_deref(),
        Ok("1"),
        "set RUNNEL_LIVE_EVENTS=1 to write to the dev project"
    );
    for name in [TOPIC, SUB_UNORDERED, SUB_ORDERED, TOPIC_LATE, SUB_LATE] {
        assert!(
            name.starts_with("runnel-e2e-"),
            "{name} is not a proof test name"
        );
    }
}

fn topic_path(topic: &str) -> String {
    format!("projects/{PROJECT}/topics/{topic}")
}

/// A run tag unique to this process, so repeated runs never share a cursor or a history.
fn fresh_tag() -> String {
    std::env::var(CHILD_TAG_ENV).unwrap_or_else(|_| {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("the clock is after 1970")
            .as_millis();
        format!("{now}")
    })
}

// ---------------------------------------------------------------------------------------------
// Pub/Sub REST access for pulls and acknowledgements. The token comes from the adapter's ADC
// provider; the request uses a plain client. The adapter's publish port caps every answer at one
// mebibyte, and a pull of a backlog of large messages is larger than that.
// ---------------------------------------------------------------------------------------------

enum TokenSource {
    Adc(GoogleAdcTokenProvider),
    Fixed(String),
}

struct Api {
    root: String,
    token: TokenSource,
    client: reqwest::blocking::Client,
}

impl Api {
    fn new() -> Self {
        Self {
            root: PUBSUB_API_ROOT.to_owned(),
            token: TokenSource::Adc(GoogleAdcTokenProvider::with_scopes(&[PUBSUB_SCOPE])),
            client: reqwest::blocking::Client::new(),
        }
    }

    /// An API over `root` with a fixed bearer token, for the offline proof with a loopback server.
    fn at(root: &str, token: &str) -> Self {
        Self {
            root: root.trim_end_matches('/').to_owned(),
            token: TokenSource::Fixed(token.to_owned()),
            client: reqwest::blocking::Client::new(),
        }
    }

    fn bearer(&mut self) -> String {
        match &mut self.token {
            TokenSource::Adc(provider) => {
                let token: GoogleAccessToken = provider
                    .access_token(TIMEOUT)
                    .expect("ADC yields a token for the Pub/Sub scope");
                token.expose_to_authorization_header().to_owned()
            }
            TokenSource::Fixed(token) => token.clone(),
        }
    }

    fn post(&mut self, path: &str, body: &Value) -> (u16, Value) {
        let token = self.bearer();
        let response = self
            .client
            .post(format!("{}/{path}", self.root))
            .bearer_auth(token)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(serde_json::to_vec(body).expect("json"))
            .timeout(TIMEOUT)
            .send()
            .expect("the request is sent and answered");
        let status = response.status().as_u16();
        let bytes = response.bytes().expect("the answer is read in full");
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    /// One pull and its acknowledgement: the messages the pull returned.
    fn pull_once(&mut self, subscription: &str) -> Vec<Value> {
        let (status, answer) = self.post(
            &format!("projects/{PROJECT}/subscriptions/{subscription}:pull"),
            &json!({"maxMessages": 1000}),
        );
        assert_eq!(status, 200, "pull of {subscription} answered {status}");
        let received = answer["receivedMessages"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        if received.is_empty() {
            return Vec::new();
        }
        let ack_ids: Vec<Value> = received.iter().map(|item| item["ackId"].clone()).collect();
        let (status, _) = self.post(
            &format!("projects/{PROJECT}/subscriptions/{subscription}:acknowledge"),
            &json!({"ackIds": ack_ids}),
        );
        assert_eq!(
            status, 200,
            "acknowledge of {subscription} answered {status}"
        );
        received
            .into_iter()
            .map(|item| item["message"].clone())
            .collect()
    }

    /// Pulls and acknowledges messages until two pulls in a row come back empty. For clearing a
    /// subscription before a test, when the number of messages waiting is not known.
    fn drain(&mut self, subscription: &str) -> Vec<Value> {
        let mut out = Vec::new();
        let mut empty_in_row = 0;
        while empty_in_row < 2 {
            let batch = self.pull_once(subscription);
            if batch.is_empty() {
                empty_in_row += 1;
            } else {
                empty_in_row = 0;
                out.extend(batch);
            }
        }
        out
    }

    /// Pulls until `expected` messages have arrived. Pub/Sub makes a published message visible after a
    /// short delay, so an empty pull does not end the wait. Gives up after four minutes.
    fn collect(&mut self, subscription: &str, expected: usize) -> Vec<Value> {
        let deadline = std::time::Instant::now() + Duration::from_secs(240);
        let mut out = Vec::new();
        while out.len() < expected && std::time::Instant::now() < deadline {
            let batch = self.pull_once(subscription);
            if batch.is_empty() {
                std::thread::sleep(Duration::from_secs(2));
            }
            out.extend(batch);
        }
        out
    }

    /// For a check that nothing arrives: waits a quiet period, then drains what is there.
    fn quiet_drain(&mut self, subscription: &str) -> Vec<Value> {
        std::thread::sleep(Duration::from_secs(10));
        self.drain(subscription)
    }
}

/// The decoded payload of a pulled message.
fn payload_of(message: &Value) -> Value {
    let data = message["data"].as_str().unwrap_or_default();
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(data)
        .expect("the data is base64");
    serde_json::from_slice(&bytes).expect("the payload is JSON")
}

fn event_id_of(message: &Value) -> String {
    message["attributes"]["ce-id"]
        .as_str()
        .expect("every event carries ce-id")
        .to_owned()
}

// ---------------------------------------------------------------------------------------------
// The event source: PokeAPI rows, fetched with one public request.
// ---------------------------------------------------------------------------------------------

/// The Pokémon catalog as `(name, url)` pairs, from one public request.
fn pokeapi_rows() -> Vec<(String, String)> {
    let body: Value = reqwest::blocking::get("https://pokeapi.co/api/v2/pokemon?limit=2000")
        .expect("PokeAPI answers")
        .error_for_status()
        .expect("PokeAPI answers 200")
        .json()
        .expect("PokeAPI answers JSON");
    body["results"]
        .as_array()
        .expect("results array")
        .iter()
        .map(|row| {
            (
                row["name"].as_str().expect("name").to_owned(),
                row["url"].as_str().expect("url").to_owned(),
            )
        })
        .collect()
}

// ---------------------------------------------------------------------------------------------
// Control store under the test prefix, and committed data objects
// ---------------------------------------------------------------------------------------------

/// The product's control paths, moved under `CONTROL_PREFIX`. Output objects are not moved: they
/// already carry their full path under `DATA_PREFIX`.
struct PrefixedControl {
    inner: GcsObjectStore<GoogleStorageClient>,
}

impl PrefixedControl {
    fn new() -> Self {
        Self {
            inner: GcsObjectStore::new(BUCKET.to_owned(), GoogleStorageClient::default()),
        }
    }

    fn moved(path: &str) -> String {
        format!("{CONTROL_PREFIX}{path}")
    }
}

impl CommitControlPort for PrefixedControl {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.inner.read(&Self::moved(path), timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.inner
            .create_immutable(&Self::moved(path), bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.inner
            .compare_and_swap(&Self::moved(path), expected_generation, bytes, timeout)
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.inner.read_output(object, max_bytes, timeout)
    }
}

/// Reads a committed object's rows: each object holds a JSON array of rows.
struct JsonRows;

impl RowDecoder<PrefixedControl> for JsonRows {
    fn rows(
        &mut self,
        _control: &mut PrefixedControl,
        _stream: &str,
        _identity: &OutputIdentity,
        _object: &ObjectRef,
        bytes: &[u8],
    ) -> Result<Vec<Value>, EventError> {
        match serde_json::from_slice(bytes) {
            Ok(Value::Array(rows)) => Ok(rows),
            _ => Err(EventError::DecodeFailed),
        }
    }
}

/// The publisher of the cloud run, with a record of every call's size.
struct Measured {
    inner: PubSubPublisher,
    calls: Vec<(usize, usize)>,
}

impl Measured {
    fn new() -> Self {
        Self {
            inner: PubSubPublisher::production(),
            calls: Vec::new(),
        }
    }
}

impl EventPublisher for Measured {
    fn limits(&self) -> PublishLimits {
        self.inner.limits()
    }

    fn encoded_bytes(&self, message: &EventMessage) -> usize {
        self.inner.encoded_bytes(message)
    }

    fn publish(&mut self, topic: &str, messages: &[EventMessage]) -> Result<(), PublishFailure> {
        let bytes: usize = messages.iter().map(|m| self.inner.encoded_bytes(m)).sum();
        self.calls.push((messages.len(), bytes));
        self.inner.publish(topic, messages)
    }
}

/// The destination document of the test: events on `topic`, keyed by the PokeAPI name, with the
/// given attributes.
fn destination_with(topic: &str, attributes: Value) -> Value {
    json!({
        "type": "gcs",
        "bucket": BUCKET,
        "prefix": DATA_PREFIX,
        "format": "parquet",
        "write_mode": "append",
        "schema": {"type": "object"},
        "events": {
            "topic": topic_path(topic),
            "source": "urn:runnel:example-org:connections:example-connection",
            "key": "{{ record['name'] }}",
            "attributes": attributes
        }
    })
}

fn spec_with(topic: &str, attributes: Value) -> EventSpec {
    EventSpec::from_destination(&destination_with(topic, attributes))
        .expect("the block is valid")
        .expect("the block is declared")
}

fn spec(topic: &str) -> EventSpec {
    spec_with(topic, json!({"pokemon_url": "{{ record['url'] }}"}))
}

/// The rows of one committed object: each PokeAPI row with its version and extraction time.
fn object_rows(rows: &[(String, String)], run: &str) -> Vec<Value> {
    rows.iter()
        .enumerate()
        .map(|(index, (name, url))| {
            json!({
                "name": name,
                "url": url,
                "_runnel_raw_id": format!("{run}-row-{index:05}"),
                "_runnel_extracted_at": "2026-11-17T10:00:00Z",
            })
        })
        .collect()
}

/// Writes one run's rows, as JSON arrays, under `DATA_PREFIX`, then records the run in the commit
/// pointer. Returns after the commit, before any publication.
fn commit_run(control: &mut PrefixedControl, connection: &str, run: &str, objects: &[Vec<Value>]) {
    let raw: Vec<(Vec<u8>, usize)> = objects
        .iter()
        .map(|rows| (serde_json::to_vec(rows).expect("json"), rows.len()))
        .collect();
    commit_objects(control, connection, run, raw);
}

/// Writes one run's objects, each given as its bytes and the record count the history states for it,
/// then records the run in the commit pointer. The bytes need not decode: a test uses them to make a
/// committed object that the publication cannot read or decode.
fn commit_objects(
    control: &mut PrefixedControl,
    connection: &str,
    run: &str,
    objects: Vec<(Vec<u8>, usize)>,
) {
    let mut refs = Vec::new();
    for (index, (bytes, records)) in objects.into_iter().enumerate() {
        let path = format!("{DATA_PREFIX}{connection}/{run}/{STREAM}-{index:03}.json");
        let sha256 = hex::encode(Sha256::digest(&bytes));
        let length = bytes.len();
        let generation = control
            .inner
            .create_immutable(&path, bytes, TIMEOUT)
            .expect("the object is written");
        refs.push(json!({
            "path": path,
            "generation": generation,
            "sha256": sha256,
            "bytes": length,
            "records": records,
        }));
    }
    let key = pointer_path(connection);
    let (mut pointer, expected) = match control.read(&key, TIMEOUT).expect("the pointer reads") {
        Some(stored) => (
            serde_json::from_slice::<Value>(&stored.bytes).expect("pointer json"),
            Some(stored.generation),
        ),
        None => (
            json!({
                "schema_version": 1,
                "streams": {STREAM: {
                    "identity": {"schema": "schema-1", "format": "parquet"},
                    "objects": [],
                }},
                "history": [],
            }),
            None,
        ),
    };
    pointer["history"]
        .as_array_mut()
        .expect("history array")
        .push(json!({
            "run_id": run,
            "attempt_id": format!("{run}-attempt"),
            "stream": STREAM,
            "mode": "append",
            "source_mode": "full_refresh",
            "objects": refs,
        }));
    let bytes = serde_json::to_vec(&pointer).expect("pointer json");
    match control
        .compare_and_swap(&key, expected, bytes, TIMEOUT)
        .expect("the pointer is written")
    {
        CasResult::Written { .. } => {}
        CasResult::Conflict => panic!("the pointer moved during the test"),
    }
}

/// One publication after the commit: the core's publication, the real publisher, the PokeAPI rows.
fn publish(connection: &str, topic: &str) -> (EventReport, Measured) {
    publish_spec(connection, &spec(topic))
}

fn publish_spec(connection: &str, spec: &EventSpec) -> (EventReport, Measured) {
    let mut control = PrefixedControl::new();
    let mut publisher = Measured::new();
    let report = publish_after_commit(
        &mut control,
        &mut publisher,
        &mut JsonRows,
        spec,
        connection,
        PublicationBudget::default(),
        None,
    );
    (report, publisher)
}

// ---------------------------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------------------------

/// Offline: a pull whose answer is larger than one mebibyte is read in full, and drained to the end.
/// The live tests pull backlogs of large messages, so the harness must not share the publish port's cap.
#[test]
fn a_pull_answer_larger_than_one_mebibyte_is_read_in_full() {
    let server = tiny_http::Server::http("127.0.0.1:0").expect("a loopback listener");
    let root = format!("http://{}/v1", server.server_addr());
    let worker = std::thread::spawn(move || {
        let mut pulls = 0;
        while let Ok(Some(mut request)) = server.recv_timeout(Duration::from_secs(5)) {
            let url = request.url().to_owned();
            let mut body = Vec::new();
            let _ = std::io::Read::read_to_end(request.as_reader(), &mut body);
            let answer = if url.ends_with(":pull") {
                pulls += 1;
                if pulls == 1 {
                    let received: Vec<Value> = (0..20)
                        .map(|index| {
                            json!({
                                "ackId": format!("ack-{index}"),
                                "message": {
                                    "data": "e30=",
                                    "attributes": {
                                        "event_id": format!("large-{index}"),
                                        "padding": "x".repeat(100_000),
                                    },
                                    "messageId": format!("message-{index}"),
                                },
                            })
                        })
                        .collect();
                    json!({"receivedMessages": received})
                } else {
                    json!({})
                }
            } else {
                json!({})
            };
            let _ = request.respond(
                tiny_http::Response::from_string(answer.to_string()).with_status_code(200),
            );
        }
    });
    let mut api = Api::at(&root, "offline-token");
    let messages = api.drain("runnel-e2e-offline-sub");
    assert_eq!(
        messages.len(),
        20,
        "every message of the large answer is read"
    );
    assert!(
        messages
            .iter()
            .all(|m| m["attributes"]["padding"].as_str().map(str::len) == Some(100_000))
    );
    worker.join().expect("the loopback server stops");
}

/// Offline: a published message can become visible after a few empty pulls. A collection waits for the
/// messages it expects, instead of stopping at the first two empty pulls.
#[test]
fn a_collection_waits_for_messages_that_arrive_after_empty_pulls() {
    let server = tiny_http::Server::http("127.0.0.1:0").expect("a loopback listener");
    let root = format!("http://{}/v1", server.server_addr());
    let worker = std::thread::spawn(move || {
        let mut pulls = 0;
        while let Ok(Some(mut request)) = server.recv_timeout(Duration::from_secs(3)) {
            let url = request.url().to_owned();
            let mut body = Vec::new();
            let _ = std::io::Read::read_to_end(request.as_reader(), &mut body);
            let answer = if url.ends_with(":pull") {
                pulls += 1;
                if pulls == 3 {
                    let received: Vec<Value> = (0..3)
                        .map(|index| {
                            json!({
                                "ackId": format!("ack-{index}"),
                                "message": {
                                    "data": "e30=",
                                    "attributes": {"event_id": format!("late-{index}")},
                                    "messageId": format!("late-message-{index}"),
                                },
                            })
                        })
                        .collect();
                    json!({"receivedMessages": received})
                } else {
                    json!({})
                }
            } else {
                json!({})
            };
            let _ = request.respond(
                tiny_http::Response::from_string(answer.to_string()).with_status_code(200),
            );
        }
    });
    let mut api = Api::at(&root, "offline-token");
    let messages = api.collect("runnel-e2e-offline-sub", 3);
    assert_eq!(messages.len(), 3, "the three late messages are collected");
    worker.join().expect("the loopback server stops");
}

/// Many runs of PokeAPI rows, published in one publication: the core's batches cross the
/// 1000-message request limit, every event carries its identity, and the cursor moves once.
#[test]
#[ignore = "writes to example-project; run with RUNNEL_LIVE_EVENTS=1"]
fn pokeapi_rows_cross_the_request_limit_and_publish_once() {
    guard();
    let mut api = Api::new();
    api.drain(SUB_UNORDERED);
    let tag = fresh_tag();
    let connection = format!("e2e-rows-{tag}");
    let rows = pokeapi_rows();
    assert!(rows.len() > 1000, "PokeAPI returned {} rows", rows.len());

    let mut control = PrefixedControl::new();
    prepare_run(&mut control, &connection).expect("the baseline is recorded");
    let runs = 3;
    for run in 0..runs {
        let run_id = format!("{tag}-run-{run:02}");
        commit_run(
            &mut control,
            &connection,
            &run_id,
            &[object_rows(&rows, &run_id)],
        );
    }
    let expected = runs * rows.len();

    let (report, publisher) = publish(&connection, TOPIC);
    eprintln!("REPORT {report:?}");
    eprintln!("CALLS {:?}", publisher.calls);
    assert_eq!(report.error, None);
    assert_eq!(report.skipped, 0);
    assert_eq!(report.published as usize, expected);
    assert!(report.cursor_advanced);
    assert_eq!(report.pending_runs, 0);
    assert!(
        publisher.calls.len() >= 2,
        "more than one thousand messages go out in more than one request"
    );
    for (messages, bytes) in &publisher.calls {
        assert!(*messages <= 1000, "a request holds at most 1000 messages");
        assert!(*bytes <= 8 * 1024 * 1024, "a request stays under 8 MiB");
    }

    let received = api.collect(SUB_UNORDERED, expected);
    let ids: BTreeSet<String> = received.iter().map(event_id_of).collect();
    assert_eq!(received.len(), expected, "every event arrived once");
    assert_eq!(ids.len(), expected, "every event identity is distinct");
    let attributes = &received[0]["attributes"];
    assert_eq!(attributes["ce-specversion"], "1.0", "CloudEvents 1.0");
    assert_eq!(
        attributes["ce-source"],
        "urn:runnel:example-org:connections:example-connection"
    );
    assert_eq!(attributes["ce-type"], "runnel.row_written");
    assert_eq!(attributes["content-type"], "application/json");
    let sample = payload_of(&received[0]);
    assert_eq!(sample["event_type"], "runnel.row_written");
    assert_eq!(sample["table"], STREAM);
    assert!(sample["version"].as_str().unwrap().starts_with(&tag));

    let (again, second) = publish(&connection, TOPIC);
    assert_eq!(again.published, 0, "a second publication sends nothing");
    assert!(second.calls.is_empty());
    assert!(api.quiet_drain(SUB_UNORDERED).is_empty());
}

/// The publisher's message contract: body, attributes, event identity, and what the service does
/// with the boundary values. Prints a table of what the service accepts. Each probe that the service
/// accepts leaves a message, which this test drains.
#[test]
#[ignore = "writes to example-project; run with RUNNEL_LIVE_EVENTS=1"]
fn service_limits_and_message_contract() {
    guard();
    let mut api = Api::new();
    api.drain(SUB_UNORDERED);
    api.drain(SUB_ORDERED);
    let mut publisher = PubSubPublisher::production();
    let mut results: Vec<(String, String)> = Vec::new();

    let message =
        |attributes: BTreeMap<String, String>, ordering_key: Option<String>| EventMessage {
            payload: br#"{"probe":true}"#.to_vec(),
            attributes,
            ordering_key,
        };
    let attrs = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    };
    let mut probe = |label: &str, msg: EventMessage| {
        let outcome = match publisher.publish(&topic_path(TOPIC), &[msg]) {
            Ok(()) => "accepted".to_owned(),
            Err(failure) => format!("refused: {failure:?}"),
        };
        results.push((label.to_owned(), outcome));
    };

    probe(
        "content: payload with event_id and a unicode value",
        message(
            attrs(&[("event_id", "probe-content"), ("city", "São Paulo ✓")]),
            None,
        ),
    );
    probe(
        "empty attribute value",
        message(attrs(&[("event_id", "probe-empty"), ("empty", "")]), None),
    );
    let key256 = "k".repeat(256);
    let key257 = "k".repeat(257);
    let value1024 = "x".repeat(1024);
    let value1025 = "x".repeat(1025);
    probe(
        "attribute key of 256 bytes",
        message(
            attrs(&[("event_id", "probe-key-256"), (key256.as_str(), "v")]),
            None,
        ),
    );
    probe(
        "attribute key of 257 bytes",
        message(
            attrs(&[("event_id", "probe-key-257"), (key257.as_str(), "v")]),
            None,
        ),
    );
    probe(
        "attribute value of 1024 bytes",
        message(
            attrs(&[("event_id", "probe-value-1024"), ("v", value1024.as_str())]),
            None,
        ),
    );
    probe(
        "attribute value of 1025 bytes",
        message(
            attrs(&[("event_id", "probe-value-1025"), ("v", value1025.as_str())]),
            None,
        ),
    );
    let hundred: Vec<(String, String)> =
        std::iter::once(("event_id".to_owned(), "probe-100".to_owned()))
            .chain((0..99).map(|i| (format!("a{i:03}"), "v".to_owned())))
            .collect();
    probe(
        "100 attributes",
        message(hundred.into_iter().collect(), None),
    );
    let hundred_one: Vec<(String, String)> =
        std::iter::once(("event_id".to_owned(), "probe-101".to_owned()))
            .chain((0..100).map(|i| (format!("a{i:03}"), "v".to_owned())))
            .collect();
    probe(
        "101 attributes",
        message(hundred_one.into_iter().collect(), None),
    );
    probe(
        "attribute key starting with goog",
        message(attrs(&[("event_id", "probe-goog"), ("goog_x", "v")]), None),
    );
    probe(
        "ordering key of 1024 bytes, unordered subscription",
        message(
            attrs(&[("event_id", "probe-ok-1024")]),
            Some("o".repeat(1024)),
        ),
    );
    probe(
        "ordering key of 1025 bytes",
        message(
            attrs(&[("event_id", "probe-ok-1025")]),
            Some("o".repeat(1025)),
        ),
    );

    for (label, outcome) in &results {
        eprintln!("PROBE {label} => {outcome}");
    }
    let received = api.drain(SUB_UNORDERED);
    eprintln!(
        "DRAINED {} probe messages from the unordered subscription",
        received.len()
    );
    let ordered = api.drain(SUB_ORDERED);
    eprintln!(
        "DRAINED {} probe messages from the ordered subscription",
        ordered.len()
    );

    // Service-level checks that bypass the adapter's own checks.
    let one_thousand_one: Vec<Value> = (0..1001)
        .map(|i| json!({"data": "e30=", "attributes": {"event_id": format!("raw-{i}")}}))
        .collect();
    let token = GoogleAdcTokenProvider::with_scopes(&[PUBSUB_SCOPE])
        .access_token(TIMEOUT)
        .expect("ADC token");
    let mut http = ReqwestPubSubHttp::production();
    let url = format!("{}/{}:publish", PUBSUB_API_ROOT, topic_path(TOPIC));
    let body = serde_json::to_vec(&json!({"messages": one_thousand_one})).unwrap();
    let raw = http.post(&url, &token, &body, TIMEOUT).expect("sent");
    eprintln!(
        "RAW 1001 messages => HTTP {} {}",
        raw.status,
        String::from_utf8_lossy(&raw.body)
            .chars()
            .take(160)
            .collect::<String>()
    );
    let drained_after_raw = api.drain(SUB_UNORDERED);
    eprintln!(
        "DRAINED {} messages after the 1001-message request",
        drained_after_raw.len()
    );
}

/// The row count of a committed child's marker line. Libtest prints the test's name before the test's own
/// output, so the marker can follow that text on the same line.
fn commit_marker_rows(line: &str) -> Option<usize> {
    let (_, count) = line.split_once("CLOUD_PROOF_COMMITTED ")?;
    count.trim().parse().ok()
}

#[test]
fn the_commit_marker_is_found_after_libtest_status_text() {
    assert_eq!(commit_marker_rows("CLOUD_PROOF_COMMITTED 1351"), Some(1351));
    assert_eq!(
        commit_marker_rows(
            "test killed_between_commit_and_publish_is_published_once_by_the_next_publication ... CLOUD_PROOF_COMMITTED 1351"
        ),
        Some(1351)
    );
    assert_eq!(commit_marker_rows("unrelated output"), None);
}

/// A process that dies after its commit and before its publication. The next publication sends
/// each committed event once, and a repeat sends nothing.
#[test]
#[ignore = "writes to example-project; run with RUNNEL_LIVE_EVENTS=1"]
fn killed_between_commit_and_publish_is_published_once_by_the_next_publication() {
    guard();
    if let Ok(tag) = std::env::var(CHILD_TAG_ENV) {
        // The child: prepares, commits, reports, and then waits to be killed. It never publishes.
        let connection = format!("e2e-kill-{tag}");
        let rows = pokeapi_rows();
        let mut control = PrefixedControl::new();
        prepare_run(&mut control, &connection).expect("the baseline is recorded");
        let run_id = format!("{tag}-kill-run");
        commit_run(
            &mut control,
            &connection,
            &run_id,
            &[object_rows(&rows, &run_id)],
        );
        println!("CLOUD_PROOF_COMMITTED {}", rows.len());
        std::io::stdout().flush().expect("stdout");
        std::thread::sleep(Duration::from_secs(600));
        return;
    }

    let mut api = Api::new();
    api.drain(SUB_UNORDERED);
    let tag = fresh_tag();
    let exe = std::env::current_exe().expect("the test binary");
    let mut child = Command::new(exe)
        .args([
            "--ignored",
            "--exact",
            "killed_between_commit_and_publish_is_published_once_by_the_next_publication",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_TAG_ENV, &tag)
        .env("RUNNEL_LIVE_EVENTS", "1")
        .stdout(Stdio::piped())
        .spawn()
        .expect("the child starts");
    let stdout = child.stdout.take().expect("piped stdout");
    let mut committed_rows = None;
    for line in BufReader::new(stdout).lines() {
        let line = line.expect("a line of child output");
        if let Some(count) = commit_marker_rows(&line) {
            committed_rows = Some(count);
            break;
        }
    }
    let committed_rows = committed_rows.expect("the child committed before it was killed");
    child.kill().expect("the child is killed");
    child.wait().expect("the child is reaped");

    let before = api.quiet_drain(SUB_UNORDERED);
    assert!(
        before.is_empty(),
        "nothing was published before the kill: {} messages",
        before.len()
    );

    let connection = format!("e2e-kill-{tag}");
    let (report, _) = publish(&connection, TOPIC);
    eprintln!("REPORT after kill {report:?}");
    assert_eq!(report.error, None);
    assert_eq!(report.published as usize, committed_rows);
    let received = api.collect(SUB_UNORDERED, committed_rows);
    let ids: BTreeSet<String> = received.iter().map(event_id_of).collect();
    assert_eq!(
        received.len(),
        committed_rows,
        "each committed event arrives once"
    );
    assert_eq!(ids.len(), committed_rows);

    let (again, _) = publish(&connection, TOPIC);
    assert_eq!(again.published, 0);
    assert!(api.quiet_drain(SUB_UNORDERED).is_empty());
}

/// A missing topic keeps the events pending and the cursor where it was. Creating the topic and
/// publishing again sends the pending events once.
#[test]
#[ignore = "writes to example-project; run with RUNNEL_LIVE_EVENTS=1"]
fn a_missing_topic_keeps_events_pending_until_the_next_publication() {
    guard();
    let mut api = Api::new();
    let existence = gcloud(&["pubsub", "topics", "describe", TOPIC_LATE]);
    assert!(
        !existence.status.success(),
        "{TOPIC_LATE} must not exist before this test"
    );
    let tag = fresh_tag();
    let connection = format!("e2e-late-{tag}");
    let rows = pokeapi_rows();
    let mut control = PrefixedControl::new();
    prepare_run(&mut control, &connection).expect("the baseline is recorded");
    let run_id = format!("{tag}-late-run");
    commit_run(
        &mut control,
        &connection,
        &run_id,
        &[object_rows(&rows, &run_id)],
    );

    let (first, _) = publish(&connection, TOPIC_LATE);
    eprintln!("REPORT missing topic {first:?}");
    assert_eq!(first.published, 0);
    assert_eq!(
        first.error,
        Some(EventError::Publish(PublishFailure::Rejected))
    );
    assert!(!first.cursor_advanced);
    assert_eq!(first.pending_runs, 1);

    let created = gcloud(&["pubsub", "topics", "create", TOPIC_LATE]);
    assert!(
        created.status.success(),
        "topic created: {}",
        String::from_utf8_lossy(&created.stderr)
    );
    let subscribed = gcloud(&[
        "pubsub",
        "subscriptions",
        "create",
        SUB_LATE,
        "--topic",
        TOPIC_LATE,
        "--ack-deadline",
        "60",
    ]);
    assert!(subscribed.status.success(), "subscription created");

    let (second, _) = publish(&connection, TOPIC_LATE);
    eprintln!("REPORT after topic exists {second:?}");
    assert_eq!(second.error, None);
    assert_eq!(second.published as usize, rows.len());
    assert!(second.cursor_advanced);
    let received = api.collect(SUB_LATE, rows.len());
    assert_eq!(received.len(), rows.len(), "the pending events arrive once");
}

/// The adapter over a fault-injecting proxy to the real service: two throttled answers are retried
/// and the publication succeeds. Four unavailable answers are a typed failure, and nothing arrives.
#[test]
#[ignore = "writes to example-project; run with RUNNEL_LIVE_EVENTS=1"]
fn throttling_is_retried_through_the_real_service_and_exhaustion_is_typed() {
    guard();
    let mut api = Api::new();
    api.drain(SUB_UNORDERED);

    let (endpoint, seen, _proxy) = fault_proxy(2);
    let mut publisher = PubSubPublisher::loopback(
        &endpoint,
        GoogleAdcTokenProvider::with_scopes(&[PUBSUB_SCOPE]),
    )
    .expect("loopback endpoint")
    .with_backoff(Duration::from_millis(250));
    let message = EventMessage {
        payload: br#"{"proxy":"retried"}"#.to_vec(),
        attributes: BTreeMap::from([("event_id".to_owned(), "proxy-retry-1".to_owned())]),
        ordering_key: None,
    };
    let outcome = publisher.publish(&topic_path(TOPIC), std::slice::from_ref(&message));
    eprintln!(
        "PROXY two 503 then forward => {outcome:?}, requests {}",
        seen.load(Ordering::SeqCst)
    );
    assert_eq!(outcome, Ok(()));
    assert_eq!(
        seen.load(Ordering::SeqCst),
        3,
        "two faults and one forwarded request"
    );
    let received = api.collect(SUB_UNORDERED, 1);
    assert_eq!(received.len(), 1, "the retried message arrives once");

    let (endpoint, seen, _proxy) = fault_proxy(usize::MAX);
    let mut publisher = PubSubPublisher::loopback(
        &endpoint,
        GoogleAdcTokenProvider::with_scopes(&[PUBSUB_SCOPE]),
    )
    .expect("loopback endpoint")
    .with_backoff(Duration::from_millis(250));
    let outcome = publisher.publish(&topic_path(TOPIC), &[message]);
    eprintln!(
        "PROXY always 503 => {outcome:?}, requests {}",
        seen.load(Ordering::SeqCst)
    );
    assert_eq!(outcome, Err(PublishFailure::Unavailable));
    assert_eq!(seen.load(Ordering::SeqCst), 4, "one try and three retries");
    assert!(
        api.quiet_drain(SUB_UNORDERED).is_empty(),
        "a refused call delivers nothing"
    );
}

/// Messages with one ordering key, published in one call, arrive in publication order on the
/// ordered subscription. The unordered subscription is only observed, not relied on.
#[test]
#[ignore = "writes to example-project; run with RUNNEL_LIVE_EVENTS=1"]
fn ordering_keys_keep_order_on_an_ordered_subscription() {
    guard();
    let mut api = Api::new();
    api.drain(SUB_ORDERED);
    api.drain(SUB_UNORDERED);
    let mut publisher = PubSubPublisher::production();
    let messages: Vec<EventMessage> = (0..200)
        .map(|i| EventMessage {
            payload: format!(r#"{{"seq":{i}}}"#).into_bytes(),
            attributes: BTreeMap::from([
                ("event_id".to_owned(), format!("order-{i:04}")),
                ("seq".to_owned(), format!("{i:04}")),
            ]),
            ordering_key: Some("pokemon-order-key".to_owned()),
        })
        .collect();
    let outcome = publisher.publish(&topic_path(TOPIC), &messages);
    eprintln!("ORDERING publish of 200 keyed messages => {outcome:?}");
    assert_eq!(outcome, Ok(()));

    let ordered: Vec<String> = api
        .collect(SUB_ORDERED, 200)
        .iter()
        .map(|m| {
            m["attributes"]["seq"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
        .collect();
    let in_order = ordered.windows(2).all(|pair| pair[0] <= pair[1]);
    eprintln!(
        "ORDERING ordered subscription got {} messages, in order: {in_order}",
        ordered.len()
    );
    assert_eq!(ordered.len(), 200);
    assert!(
        in_order,
        "the ordered subscription keeps publication order for one key"
    );

    let unordered = api.drain(SUB_UNORDERED);
    eprintln!(
        "ORDERING unordered subscription got {} messages (observed only)",
        unordered.len()
    );
}

/// A row whose attribute template cannot be read is skipped and counted, and the cursor moves past it.
/// The rows that pass are published, each once.
#[test]
#[ignore = "writes to example-project; run with RUNNEL_LIVE_EVENTS=1"]
fn a_row_with_a_template_error_is_skipped_and_the_cursor_moves_past_it() {
    guard();
    let mut api = Api::new();
    api.drain(SUB_UNORDERED);
    let tag = fresh_tag();
    let connection = format!("e2e-tpl-{tag}");
    let run = format!("{tag}-tpl-run");
    let rows: Vec<(String, String)> = pokeapi_rows().into_iter().take(200).collect();
    let mut objects = object_rows(&rows, &run);
    // Every even row has the field the attribute reads; the odd rows do not, so their template fails.
    for (index, row) in objects.iter_mut().enumerate() {
        if index % 2 == 0 {
            row["maybe"] = json!("yes");
        }
    }
    let mut control = PrefixedControl::new();
    prepare_run(&mut control, &connection).expect("the baseline is recorded");
    commit_run(&mut control, &connection, &run, &[objects]);

    let attributes =
        json!({"pokemon_url": "{{ record['url'] }}", "maybe": "{{ record['maybe'] }}"});
    let (report, _) = publish_spec(&connection, &spec_with(TOPIC, attributes));
    eprintln!("REPORT template errors {report:?}");
    assert_eq!(report.error, None, "a template error is not a stop");
    assert_eq!(
        report.skipped, 100,
        "each row without the field is skipped and counted"
    );
    assert_eq!(
        report.published, 100,
        "each row with the field is published"
    );
    assert!(report.skip_reason.is_some());
    assert!(
        report.cursor_advanced,
        "the cursor moves past the skipped rows"
    );
    assert_eq!(report.pending_runs, 0);
    let received = api.collect(SUB_UNORDERED, 100);
    assert_eq!(received.len(), 100);
    assert!(received.iter().all(|m| m["attributes"]["maybe"] == "yes"));
}

/// A committed object that cannot be decoded stops the publication. The run before it is published,
/// the cursor covers only that run, and the run after it is not sent. A repeat changes nothing.
#[test]
#[ignore = "writes to example-project; run with RUNNEL_LIVE_EVENTS=1"]
fn a_committed_object_that_cannot_be_decoded_stops_the_publication_and_holds_the_cursor() {
    guard();
    let mut api = Api::new();
    api.drain(SUB_UNORDERED);
    let tag = fresh_tag();
    let connection = format!("e2e-dec-{tag}");
    let rows: Vec<(String, String)> = pokeapi_rows().into_iter().take(50).collect();
    let mut control = PrefixedControl::new();
    prepare_run(&mut control, &connection).expect("the baseline is recorded");
    let first_run = format!("{tag}-dec-1");
    let broken_run = format!("{tag}-dec-2");
    let last_run = format!("{tag}-dec-3");
    commit_run(
        &mut control,
        &connection,
        &first_run,
        &[object_rows(&rows, &first_run)],
    );
    commit_objects(
        &mut control,
        &connection,
        &broken_run,
        vec![(b"this is not a JSON array".to_vec(), 50)],
    );
    commit_run(
        &mut control,
        &connection,
        &last_run,
        &[object_rows(&rows, &last_run)],
    );

    let (first, _) = publish(&connection, TOPIC);
    eprintln!("REPORT decode stop {first:?}");
    assert_eq!(first.error, Some(EventError::DecodeFailed));
    assert_eq!(
        first.published, 50,
        "the run before the broken object is published"
    );
    assert!(
        first.cursor_advanced,
        "the cursor covers the run before the broken object"
    );
    assert_eq!(
        first.pending_runs, 2,
        "the broken run and the run after it stay pending"
    );
    assert_eq!(
        api.collect(SUB_UNORDERED, 50).len(),
        50,
        "nothing after the broken object is sent"
    );

    let (second, _) = publish(&connection, TOPIC);
    assert_eq!(second.error, Some(EventError::DecodeFailed));
    assert_eq!(second.published, 0);
    assert!(
        !second.cursor_advanced,
        "the cursor holds at the broken object"
    );
    assert!(api.quiet_drain(SUB_UNORDERED).is_empty());
}

/// A committed object larger than the publication reads stops it before any read, and the cursor is
/// not rewritten: the object's events stay pending and none is skipped.
#[test]
#[ignore = "writes to example-project; run with RUNNEL_LIVE_EVENTS=1"]
fn an_object_too_large_to_read_stops_without_moving_the_cursor() {
    guard();
    let mut api = Api::new();
    api.drain(SUB_UNORDERED);
    let tag = fresh_tag();
    let connection = format!("e2e-big-{tag}");
    let run = format!("{tag}-big-run");
    let mut control = PrefixedControl::new();
    prepare_run(&mut control, &connection).expect("the baseline is recorded");
    let cursor_key = format!("connections/{connection}/event-cursor.json");
    let before = control
        .read(&cursor_key, TIMEOUT)
        .expect("the cursor reads")
        .expect("the baseline cursor exists");

    let big = vec![b'x'; 64 * 1024 * 1024 + 1];
    let sha256 = hex::encode(Sha256::digest(&big));
    commit_objects(&mut control, &connection, &run, vec![(big, 1)]);

    let (report, publisher) = publish(&connection, TOPIC);
    eprintln!("REPORT object too large {report:?}");
    assert_eq!(report.error, Some(EventError::ObjectTooLarge));
    assert_eq!(report.error_object.as_deref(), Some(sha256.as_str()));
    assert_eq!(report.published, 0);
    assert_eq!(
        report.skipped, 0,
        "an object too large is not a skipped row"
    );
    assert!(!report.cursor_advanced);
    assert!(publisher.calls.is_empty(), "nothing is sent");
    let after = control
        .read(&cursor_key, TIMEOUT)
        .expect("the cursor reads")
        .expect("the cursor still exists");
    assert_eq!(
        after.generation, before.generation,
        "the cursor was not rewritten"
    );
    assert_eq!(
        after.bytes, before.bytes,
        "the cursor holds the same content"
    );
    assert!(api.quiet_drain(SUB_UNORDERED).is_empty());
}

/// The adapter's own limit: one request of about 7.6 MB, under the 8 MiB the adapter sends, is
/// accepted with all its messages. A request of more than 10 MB is refused by the service.
#[test]
#[ignore = "writes to example-project; run with RUNNEL_LIVE_EVENTS=1"]
fn a_request_near_the_byte_limit_is_accepted_and_one_over_10_mb_is_refused() {
    guard();
    let mut api = Api::new();
    api.drain(SUB_UNORDERED);
    let padding: BTreeMap<String, String> = (0..98)
        .map(|index| (format!("a{index:03}"), "x".repeat(1024)))
        .collect();
    let messages: Vec<EventMessage> = (0..75)
        .map(|index| {
            let mut attributes = padding.clone();
            attributes.insert("event_id".to_owned(), format!("bytes-limit-{index:03}"));
            EventMessage {
                payload: br#"{"probe":"bytes"}"#.to_vec(),
                attributes,
                ordering_key: None,
            }
        })
        .collect();
    let mut publisher = PubSubPublisher::production();
    let outcome = publisher.publish(&topic_path(TOPIC), &messages);
    eprintln!("BYTES 75 messages of about 101 KB each => {outcome:?}");
    assert_eq!(
        outcome,
        Ok(()),
        "a request under the adapter's 8 MiB is accepted"
    );
    let received = api.collect(SUB_UNORDERED, 75);
    assert_eq!(received.len(), 75, "every message of the request arrives");

    let token = GoogleAdcTokenProvider::with_scopes(&[PUBSUB_SCOPE])
        .access_token(TIMEOUT)
        .expect("ADC token");
    let mut http = ReqwestPubSubHttp::production();
    let url = format!("{}/{}:publish", PUBSUB_API_ROOT, topic_path(TOPIC));
    let data = base64::engine::general_purpose::STANDARD.encode(vec![b'z'; 7_900_000]);
    let body = serde_json::to_vec(&json!({"messages": [{"data": data}]})).expect("json");
    let raw = http
        .post(&url, &token, &body, TIMEOUT)
        .expect("the request is sent");
    eprintln!(
        "RAW request of {} bytes => HTTP {} {}",
        body.len(),
        raw.status,
        String::from_utf8_lossy(&raw.body)
            .chars()
            .take(160)
            .collect::<String>()
    );
    assert_ne!(raw.status, 200, "the service refuses a request over 10 MB");
    assert!(
        api.quiet_drain(SUB_UNORDERED).is_empty(),
        "a refused request delivers nothing"
    );
}

// ---------------------------------------------------------------------------------------------
// Helpers: gcloud for topic lifecycle, and the fault proxy
// ---------------------------------------------------------------------------------------------

/// Runs `gcloud` against the dev project only. The default project of the operator is another one.
fn gcloud(args: &[&str]) -> std::process::Output {
    Command::new("gcloud")
        .args(args)
        .args(["--project", PROJECT])
        .env("GOOGLE_CLOUD_PROJECT", PROJECT)
        .output()
        .expect("gcloud runs")
}

/// A loopback server that answers the first `faults` publish calls with 503 and forwards the rest,
/// with their authorization header, to the real Pub/Sub API. Returns its endpoint, the count of
/// requests it received, and a guard that stops it when dropped.
fn fault_proxy(faults: usize) -> (String, Arc<AtomicUsize>, ProxyGuard) {
    let server = tiny_http::Server::http("127.0.0.1:0").expect("a loopback listener");
    let endpoint = format!("http://{}", server.server_addr());
    let seen = Arc::new(AtomicUsize::new(0));
    let counter = seen.clone();
    let stop = Arc::new(Mutex::new(false));
    let stopper = stop.clone();
    let handle = std::thread::spawn(move || {
        let client = reqwest::blocking::Client::new();
        loop {
            if *stopper.lock().expect("lock") {
                break;
            }
            let Ok(Some(mut request)) = server.recv_timeout(Duration::from_millis(200)) else {
                continue;
            };
            let index = counter.fetch_add(1, Ordering::SeqCst);
            let mut body = Vec::new();
            std::io::Read::read_to_end(request.as_reader(), &mut body).expect("body");
            if index < faults {
                let _ = request.respond(
                    tiny_http::Response::from_string("{\"error\":\"injected\"}")
                        .with_status_code(503),
                );
                continue;
            }
            let path = request.url().to_owned();
            let authorization = request
                .headers()
                .iter()
                .find(|header| header.field.equiv("Authorization"))
                .map(|header| header.value.as_str().to_owned())
                .expect("the publisher sends a bearer token");
            let upstream = client
                .post(format!("https://pubsub.googleapis.com{path}"))
                .header("Authorization", authorization)
                .header("Content-Type", "application/json")
                .body(body)
                .send()
                .expect("the real service answers");
            let status = upstream.status().as_u16();
            let answer = upstream.bytes().expect("the answer body").to_vec();
            let _ =
                request.respond(tiny_http::Response::from_data(answer).with_status_code(status));
        }
    });
    (
        endpoint,
        seen,
        ProxyGuard {
            stop,
            handle: Some(handle),
        },
    )
}

struct ProxyGuard {
    stop: Arc<Mutex<bool>>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl Drop for ProxyGuard {
    fn drop(&mut self) {
        if let Ok(mut stop) = self.stop.lock() {
            *stop = true;
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}
