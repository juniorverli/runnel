//! The webhook form: its block, its signatures, and the rules of a request against a committer.
use super::{ScriptLink, control, limits, session};
use crate::execution::ExecutionError;
use crate::streaming::webhook_auth::{HmacAlgorithm, constant_time_eq, hmac};
use crate::streaming::webhook_feed::{Head, InboundHead, Reply, Submitted};
use crate::streaming::{BatchEnd, Committer, Form, StreamingSettings, WebhookEndpoint};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

const SECRET: &str = "shared-secret-value";
const NOW: i64 = 1_800_000_000;

fn block() -> Value {
    json!({
        "form": "webhook",
        "records_path": ["events"],
        "max_event_bytes": 2048,
        "batch": {"max_records": 100, "window_seconds": 1, "max_bytes": 4096},
        "webhook": {
            "path": "/hooks/events",
            "position_field": ["sequence"],
            "auth": {
                "scheme": "hmac",
                "secret": "{{ config.signing_secret }}",
                "header": "X-Signature",
                "prefix": "sha256=",
                "timestamp": {"header": "X-Timestamp", "tolerance_seconds": 300}
            },
            "handshake": {
                "when": {"field": ["type"], "equals": "verify"},
                "challenge": {"field": ["challenge"]},
                "respond": {"as": "json"}
            },
            "queue_limit": 2,
            "request_timeout_seconds": 15
        }
    })
}

fn parse(block: Value) -> Result<StreamingSettings, ExecutionError> {
    StreamingSettings::parse(&block)
}

fn endpoint_from(block: Value) -> (WebhookEndpoint, crate::streaming::WebhookFeed) {
    let settings = parse(block).unwrap();
    let secrets = BTreeMap::from([
        ("signing_secret".to_owned(), SECRET.to_owned()),
        ("token".to_owned(), SECRET.to_owned()),
        ("verify".to_owned(), "verify-token".to_owned()),
    ]);
    WebhookEndpoint::new(&settings, secrets).unwrap()
}

fn sign(timestamp: &str, body: &[u8]) -> String {
    let digest = hmac(
        HmacAlgorithm::Sha256,
        SECRET.as_bytes(),
        &[timestamp.as_bytes(), b".", body],
    );
    format!("sha256={}", hex::encode(digest))
}

struct Request {
    headers: Vec<(&'static str, String)>,
    body: Vec<u8>,
    method: &'static str,
    query: String,
}

impl Request {
    fn signed(body: &Value) -> Self {
        let body = serde_json::to_vec(body).unwrap();
        let timestamp = NOW.to_string();
        Self {
            headers: vec![
                ("x-signature", sign(&timestamp, &body)),
                ("x-timestamp", timestamp),
            ],
            body,
            method: "POST",
            query: String::new(),
        }
    }

    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.as_str())
    }
}

fn head<'a>(request: &'a Request, lookup: &'a dyn Fn(&str) -> Option<&'a str>) -> InboundHead<'a> {
    InboundHead {
        method: request.method,
        path: "/hooks/events",
        query: &request.query,
        header: lookup,
        content_length: Some(request.body.len() as u64),
        now: NOW,
    }
}

/// What the endpoint does with a request up to its queue: the answer, or the ticket.
fn submit(endpoint: &WebhookEndpoint, request: &Request) -> Submitted {
    let lookup = |name: &str| request.header(name);
    let head = head(request, &lookup);
    match endpoint.check_head(&head) {
        Head::Answered(reply) => Submitted::Answered(reply),
        Head::ReadBody => endpoint.submit(&head, &request.body),
    }
}

fn answered(submitted: Submitted) -> Reply {
    match submitted {
        Submitted::Answered(reply) => reply,
        Submitted::Waiting(_) => panic!("the request was queued"),
    }
}

fn event(sequence: u64) -> Value {
    json!({"sequence": sequence, "events": [{"n": sequence}]})
}

fn soon() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

#[test]
fn hmac_matches_the_published_test_vectors() {
    // RFC 4231, test case 1.
    let key = [0x0b; 20];
    assert_eq!(
        hex::encode(hmac(HmacAlgorithm::Sha256, &key, &[b"Hi ", b"There"])),
        "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
    );
    assert_eq!(
        hex::encode(hmac(HmacAlgorithm::Sha512, &key, &[b"Hi There"])),
        "87aa7cdea5ef619d4ff0b4241a1d6cb02379f4e2ce4ec2787ad0b30545e17cde\
         daa833b7d6b8a702038b274eaea3f4e4be9d914eeb61f1702e696c203a126854"
    );
    // A key longer than the block is hashed first (RFC 4231, test case 6).
    assert_eq!(
        hex::encode(hmac(
            HmacAlgorithm::Sha256,
            &[0xaa; 131],
            &[b"Test Using Larger Than Block-Size Key - Hash Key First"]
        )),
        "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"
    );
}

#[test]
fn comparison_needs_equal_bytes_of_equal_length() {
    assert!(constant_time_eq(b"abc", b"abc"));
    assert!(!constant_time_eq(b"abc", b"abd"));
    assert!(!constant_time_eq(b"abc", b"abcd"));
}

#[test]
fn the_block_is_read_with_its_defaults() {
    let settings = parse(block()).unwrap();
    assert_eq!(settings.form, Form::Webhook);
    let webhook = settings.webhook.unwrap();
    assert_eq!(webhook.path, "/hooks/events");
    assert_eq!((webhook.accepted_status, webhook.retry_status), (200, 503));
    assert_eq!(webhook.secret_keys(), ["signing_secret"]);
    assert_eq!(webhook.request_timeout, Duration::from_secs(15));
    assert_eq!(webhook.max_concurrent_requests, 64);
}

#[test]
fn a_block_that_could_leave_the_listener_open_or_replayable_is_refused() {
    let edit = |change: &dyn Fn(&mut Value)| {
        let mut value = block();
        change(&mut value);
        parse(value)
    };
    // No authentication.
    assert!(
        edit(&|v| {
            v["webhook"].as_object_mut().unwrap().remove("auth");
        })
        .is_err()
    );
    // A timestamp that is not in the signed payload could be swapped by a replaying sender.
    assert!(edit(&|v| v["webhook"]["auth"]["signed_payload"] = json!("{body}")).is_err());
    // A payload that names a timestamp nobody declared.
    assert!(
        edit(&|v| {
            v["webhook"]["auth"]
                .as_object_mut()
                .unwrap()
                .remove("timestamp");
            v["webhook"]["auth"]["signed_payload"] = json!("{timestamp}{body}");
        })
        .is_err()
    );
    // The body twice, an unknown placeholder, an unknown algorithm, a relative path.
    assert!(
        edit(&|v| v["webhook"]["auth"]["signed_payload"] = json!("{timestamp}{body}{body}"))
            .is_err()
    );
    assert!(
        edit(&|v| v["webhook"]["auth"]["signed_payload"] = json!("{timestamp}{secret}{body}"))
            .is_err()
    );
    assert!(edit(&|v| v["webhook"]["auth"]["algorithm"] = json!("md5")).is_err());
    assert!(edit(&|v| v["webhook"]["path"] = json!("hooks")).is_err());
    assert!(edit(&|v| v["webhook"]["path"] = json!("/a/../b")).is_err());
    // `202` would say the records are not durable yet.
    assert!(edit(&|v| v["webhook"]["responses"] = json!({"accepted": 202})).is_err());
    // A key of another form, and a position block (the field is `position_field`).
    assert!(edit(&|v| v["on_close"] = json!("finish")).is_err());
    assert!(
        edit(&|v| v["position"] = json!({"field": ["x"], "send_as": "header", "name": "x"}))
            .is_err()
    );
    // A GET handshake echoes an unsigned request, so it must carry a token.
    assert!(
        edit(&|v| {
            v["webhook"]["handshake"] = json!({
                "method": "GET",
                "when": {"param": "mode", "equals": "subscribe"},
                "challenge": {"param": "challenge"}
            });
        })
        .is_err()
    );
    // A body locator in a GET handshake has no body to read.
    assert!(
        edit(&|v| {
            v["webhook"]["handshake"]["method"] = json!("GET");
            v["webhook"]["handshake"]["verification"] =
                json!({"param": "t", "secret": "{{ config.verify }}"});
        })
        .is_err()
    );
}

#[test]
fn an_endpoint_without_a_secret_value_is_never_built() {
    let settings = parse(block()).unwrap();
    for secrets in [
        BTreeMap::new(),
        BTreeMap::from([("signing_secret".to_owned(), String::new())]),
    ] {
        assert!(WebhookEndpoint::new(&settings, secrets).is_err());
    }
}

#[test]
fn a_signed_request_is_answered_only_after_its_batch_is_committed() {
    let (endpoint, feed) = endpoint_from(block());
    let endpoint = Arc::new(endpoint);
    let senders: Vec<_> = (1..=2u64)
        .map(|sequence| {
            let endpoint = Arc::clone(&endpoint);
            std::thread::spawn(move || {
                let request = Request::signed(&event(sequence));
                match submit(&endpoint, &request) {
                    Submitted::Waiting(ticket) => endpoint.wait(ticket, soon()),
                    Submitted::Answered(reply) => reply,
                }
            })
        })
        .collect();
    let mut committer = Committer::new(feed, limits(2, 5_000), session(60_000));
    let mut link = ScriptLink::default();
    let batch = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(batch.end, BatchEnd::Records);
    assert_eq!(batch.records.len(), 2);
    assert!(batch.position.is_some());
    // Taken, not committed: nobody has been answered.
    std::thread::sleep(Duration::from_millis(100));
    assert!(senders.iter().all(|sender| !sender.is_finished()));
    committer.confirm(&batch).unwrap();
    for sender in senders {
        let reply = sender.join().unwrap();
        assert_eq!(reply.status, 200);
    }
    let stats = endpoint.stats();
    assert_eq!((stats.committed_requests, stats.committed_records), (2, 2));
}

#[test]
fn a_batch_that_is_not_published_is_answered_with_the_retry_status() {
    let (endpoint, feed) = endpoint_from(block());
    let endpoint = Arc::new(endpoint);
    let sender = {
        let endpoint = Arc::clone(&endpoint);
        std::thread::spawn(move || {
            let request = Request::signed(&event(1));
            let Submitted::Waiting(ticket) = submit(&endpoint, &request) else {
                panic!("queued");
            };
            endpoint.wait(ticket, soon())
        })
    };
    let mut committer = Committer::new(feed, limits(1, 5_000), session(60_000));
    let mut link = ScriptLink::default();
    let batch = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(batch.records.len(), 1);
    committer.abandon();
    let reply = sender.join().unwrap();
    assert_eq!(reply.status, 503);
    assert!(reply.retry_after.is_some());
    // The sender posts it again; the next batch commits it, once.
    let again = Arc::clone(&endpoint);
    let resend = std::thread::spawn(move || {
        let request = Request::signed(&event(1));
        let Submitted::Waiting(ticket) = submit(&again, &request) else {
            panic!("queued");
        };
        again.wait(ticket, soon())
    });
    let batch = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(batch.records, vec![json!({"n": 1})]);
    committer.confirm(&batch).unwrap();
    assert_eq!(resend.join().unwrap().status, 200);
}

#[test]
fn a_full_queue_is_answered_at_once_and_nothing_queued_is_lost() {
    let (endpoint, feed) = endpoint_from(block());
    let mut tickets = Vec::new();
    for sequence in 1..=2 {
        match submit(&endpoint, &Request::signed(&event(sequence))) {
            Submitted::Waiting(ticket) => tickets.push(ticket),
            Submitted::Answered(reply) => panic!("not queued: {}", reply.status),
        }
    }
    let refused = answered(submit(&endpoint, &Request::signed(&event(3))));
    assert_eq!(refused.status, 503);
    assert_eq!(endpoint.stats().retry_queue_full, 1);
    // The two that were taken are still there, in order, and commit.
    let mut committer = Committer::new(feed, limits(10, 50), session(60_000));
    let mut link = ScriptLink::default();
    let batch = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(batch.records, vec![json!({"n": 1}), json!({"n": 2})]);
    assert_eq!(batch.position.as_deref(), Some("2"));
    committer.confirm(&batch).unwrap();
    for ticket in tickets {
        assert_eq!(endpoint.wait(ticket, soon()).status, 200);
    }
    // The queue has room again for the resend.
    assert!(matches!(
        submit(&endpoint, &Request::signed(&event(3))),
        Submitted::Waiting(_)
    ));
}

#[test]
fn a_request_that_runs_out_of_time_while_queued_is_withdrawn() {
    let (endpoint, mut feed) = endpoint_from(block());
    let Submitted::Waiting(ticket) = submit(&endpoint, &Request::signed(&event(1))) else {
        panic!("queued");
    };
    let reply = endpoint.wait(ticket, Instant::now() + Duration::from_millis(30));
    assert_eq!(reply.status, 503);
    // Nothing is left to take, so the resend cannot repeat it.
    use crate::streaming::{FeedPoll, RecordFeed};
    assert_eq!(
        feed.poll(Duration::from_millis(10)).unwrap(),
        FeedPoll::Idle
    );
}

#[test]
fn a_wrong_or_missing_signature_is_refused_before_anything_is_queued() {
    let (endpoint, _feed) = endpoint_from(block());
    let mut wrong = Request::signed(&event(1));
    wrong.headers[0].1 = format!("sha256={}", "00".repeat(32));
    assert_eq!(answered(submit(&endpoint, &wrong)).status, 401);
    // A body altered after signing.
    let mut altered = Request::signed(&event(1));
    altered.body = serde_json::to_vec(&event(2)).unwrap();
    assert_eq!(answered(submit(&endpoint, &altered)).status, 401);
    // No signature header: refused from the head, the body is never needed.
    let mut unsigned = Request::signed(&event(1));
    unsigned.headers.clear();
    assert_eq!(answered(submit(&endpoint, &unsigned)).status, 401);
    // A signature that is not hex, and one with the wrong prefix.
    let mut garbage = Request::signed(&event(1));
    garbage.headers[0].1 = "sha256=zz".to_owned();
    assert_eq!(answered(submit(&endpoint, &garbage)).status, 401);
    let mut bare = Request::signed(&event(1));
    bare.headers[0].1 = bare.headers[0].1.replace("sha256=", "");
    assert_eq!(answered(submit(&endpoint, &bare)).status, 401);
    let stats = endpoint.stats();
    assert_eq!(stats.refused_unauthenticated, 5);
    assert_eq!(stats.queued, 0);
    // The answer says nothing about which check failed.
    let reply = answered(submit(&endpoint, &wrong));
    assert_eq!(reply.body, br#"{"code":"unauthorized"}"#);
}

#[test]
fn a_timestamp_outside_the_tolerance_is_refused_even_when_signed() {
    let (endpoint, _feed) = endpoint_from(block());
    for stale in [NOW - 301, NOW + 301, 0] {
        let body = serde_json::to_vec(&event(1)).unwrap();
        let timestamp = stale.to_string();
        let request = Request {
            headers: vec![
                ("x-signature", sign(&timestamp, &body)),
                ("x-timestamp", timestamp),
            ],
            body,
            method: "POST",
            query: String::new(),
        };
        assert_eq!(answered(submit(&endpoint, &request)).status, 401, "{stale}");
    }
    // At the edge of the tolerance a request is still taken.
    let body = serde_json::to_vec(&event(1)).unwrap();
    let timestamp = (NOW - 300).to_string();
    let request = Request {
        headers: vec![
            ("x-signature", sign(&timestamp, &body)),
            ("x-timestamp", timestamp),
        ],
        body,
        method: "POST",
        query: String::new(),
    };
    assert!(matches!(submit(&endpoint, &request), Submitted::Waiting(_)));
}

#[test]
fn a_body_over_the_limit_is_refused_by_its_declared_length_and_by_its_size() {
    let (endpoint, _feed) = endpoint_from(block());
    let mut request = Request::signed(&event(1));
    let lookup = |name: &str| request.header(name);
    let mut declared = head(&request, &lookup);
    declared.content_length = Some(2049);
    assert!(matches!(endpoint.check_head(&declared), Head::Answered(reply) if reply.status == 413));
    // A sender that lies about its length is stopped by the size of what it sent.
    request.body = vec![b' '; 2049];
    let lookup = |name: &str| request.header(name);
    let honest = head(&request, &lookup);
    assert!(
        matches!(endpoint.submit(&honest, &request.body), Submitted::Answered(reply) if reply.status == 413)
    );
    assert_eq!(endpoint.stats().refused_too_large, 2);
}

#[test]
fn only_post_is_taken_and_a_body_must_be_records() {
    let (endpoint, _feed) = endpoint_from(block());
    let mut get = Request::signed(&event(1));
    get.method = "GET";
    let reply = answered(submit(&endpoint, &get));
    assert_eq!((reply.status, reply.allow), (405, Some("POST")));
    let not_json = {
        let mut request = Request::signed(&event(1));
        request.body = b"not json".to_vec();
        request.headers[0].1 = sign(NOW.to_string().as_str(), &request.body);
        request
    };
    assert_eq!(answered(submit(&endpoint, &not_json)).status, 400);
    let not_objects = Request::signed(&json!({"events": [1, 2]}));
    assert_eq!(answered(submit(&endpoint, &not_objects)).status, 400);
    // A body with no records is as committed as it will ever be.
    let empty = answered(submit(&endpoint, &Request::signed(&json!({"events": []}))));
    assert_eq!(empty.status, 200);
}

#[test]
fn a_request_must_be_allowed_to_wait_for_its_batch_plus_the_commit_time() {
    let with = |window: u64, timeout: Option<u64>| {
        let mut value = block();
        value["batch"]["window_seconds"] = json!(window);
        match timeout {
            Some(timeout) => value["webhook"]["request_timeout_seconds"] = json!(timeout),
            None => {
                value["webhook"]
                    .as_object_mut()
                    .unwrap()
                    .remove("request_timeout_seconds");
            }
        }
        value
    };
    // A window of 60 seconds under the default timeout of 30: every request would be answered
    // with the retry status while its records commit, and every resend would repeat them.
    assert!(parse(with(60, None)).is_err());
    assert!(parse(with(30, Some(30))).is_err(), "equal is not enough");
    assert!(
        parse(with(21, Some(30))).is_err(),
        "the commit needs its margin"
    );
    assert!(parse(with(20, Some(30))).is_ok());
    assert!(parse(with(5, None)).is_ok(), "the defaults agree");
    assert!(parse(with(290, Some(300))).is_ok());
    assert!(parse(with(291, Some(300))).is_err());
    // The manifest check can name the cause.
    assert!(crate::streaming::webhook::request_timeout_too_short(&with(
        60, None
    )));
    assert!(!crate::streaming::webhook::request_timeout_too_short(
        &with(20, Some(30))
    ));
}

#[test]
fn the_manifest_names_the_webhook_timing_conflict_by_its_path() {
    let mut streaming = block();
    streaming["batch"]["window_seconds"] = json!(60);
    streaming["webhook"]["request_timeout_seconds"] = json!(30);
    let document = json!({
        "api_version": "runnel/v1",
        "kind": "manifest",
        "id": "hooks",
        "version": "0.1.0",
        "base_url": "https://api.example.com/",
        "config_schema": {
            "type": "object",
            "additionalProperties": false,
            "properties": {"signing_secret": {"type": "string", "secret": true}}
        },
        "streams": [{
            "name": "events",
            "schema": {"type": "object", "properties": {"id": {"type": "integer"}}},
            "streaming": streaming
        }]
    });
    let failure = crate::native_manifest::lower(&document).unwrap_err();
    let diagnostic = &failure.0[0];
    assert_eq!(diagnostic.code, "RNL-MANIFEST-INVALID");
    assert_eq!(
        diagnostic.path,
        "/streams/0/streaming/webhook/request_timeout_seconds"
    );
    assert!(diagnostic.message.contains("batch.window_seconds"));
}

#[test]
fn a_bearer_scheme_is_matched_without_regard_to_case() {
    let mut value = block();
    value["webhook"]["auth"] = json!({"scheme": "bearer", "secret": "{{ config.token }}"});
    for scheme in ["Bearer", "bearer", "BEARER"] {
        // A fresh endpoint each time: the queue of the fixture holds two requests.
        let (endpoint, _feed) = endpoint_from(value.clone());
        let request = Request {
            headers: vec![("authorization", format!("{scheme} {SECRET}"))],
            body: serde_json::to_vec(&event(1)).unwrap(),
            method: "POST",
            query: String::new(),
        };
        assert!(
            matches!(submit(&endpoint, &request), Submitted::Waiting(_)),
            "{scheme} is the Bearer scheme"
        );
    }
    let (endpoint, _feed) = endpoint_from(value);
    let other = Request {
        headers: vec![("authorization", format!("Basic {SECRET}"))],
        body: serde_json::to_vec(&event(1)).unwrap(),
        method: "POST",
        query: String::new(),
    };
    assert_eq!(answered(submit(&endpoint, &other)).status, 401);
}

#[test]
fn a_bearer_token_is_settled_from_the_head() {
    let mut value = block();
    value["webhook"]["auth"] = json!({"scheme": "bearer", "secret": "{{ config.token }}"});
    let (endpoint, _feed) = endpoint_from(value);
    let request = |token: Option<&str>| Request {
        headers: token
            .map(|token| vec![("authorization", format!("Bearer {token}"))])
            .unwrap_or_default(),
        body: serde_json::to_vec(&event(1)).unwrap(),
        method: "POST",
        query: String::new(),
    };
    for bad in [None, Some("wrong"), Some("")] {
        assert_eq!(answered(submit(&endpoint, &request(bad))).status, 401);
    }
    assert!(matches!(
        submit(&endpoint, &request(Some(SECRET))),
        Submitted::Waiting(_)
    ));
}

#[test]
fn a_signed_post_handshake_echoes_the_challenge_and_queues_nothing() {
    let (endpoint, _feed) = endpoint_from(block());
    let request = Request::signed(&json!({"type": "verify", "challenge": "abc123"}));
    let reply = answered(submit(&endpoint, &request));
    assert_eq!(reply.status, 200);
    assert_eq!(reply.content_type, "application/json");
    assert_eq!(reply.body, br#"{"challenge":"abc123"}"#);
    assert_eq!(endpoint.stats().handshakes, 1);
    // Unsigned, it is not echoed.
    let mut unsigned = Request::signed(&json!({"type": "verify", "challenge": "abc123"}));
    unsigned.headers.clear();
    assert_eq!(answered(submit(&endpoint, &unsigned)).status, 401);
    // A challenge that is not printable text is refused, not echoed.
    let hostile = Request::signed(&json!({"type": "verify", "challenge": "<script>\u{7}"}));
    assert_eq!(answered(submit(&endpoint, &hostile)).status, 400);
}

#[test]
fn a_get_handshake_needs_its_token_and_echoes_plain_text() {
    let mut value = block();
    value["webhook"]["handshake"] = json!({
        "method": "GET",
        "when": {"param": "hub.mode", "equals": "subscribe"},
        "challenge": {"param": "hub.challenge"},
        "verification": {"param": "hub.verify_token", "secret": "{{ config.verify }}"}
    });
    let (endpoint, _feed) = endpoint_from(value);
    let get = |query: &str| {
        let mut request = Request::signed(&event(1));
        request.headers.clear();
        request.method = "GET";
        request.query = query.to_owned();
        answered(submit(&endpoint, &request))
    };
    let reply = get("hub.mode=subscribe&hub.challenge=hello%20world&hub.verify_token=verify-token");
    assert_eq!(
        (reply.status, reply.body.as_slice()),
        (200, b"hello world".as_slice())
    );
    assert_eq!(reply.content_type, "text/plain; charset=utf-8");
    assert_eq!(
        get("hub.mode=subscribe&hub.challenge=x&hub.verify_token=wrong").status,
        401
    );
    assert_eq!(get("hub.mode=subscribe&hub.challenge=x").status, 401);
    assert_eq!(
        get("hub.mode=other&hub.challenge=x&hub.verify_token=verify-token").status,
        400
    );
}

#[test]
fn closing_releases_every_waiting_request_with_the_retry_status() {
    let (endpoint, _feed) = endpoint_from(block());
    let endpoint = Arc::new(endpoint);
    let waiter = {
        let endpoint = Arc::clone(&endpoint);
        std::thread::spawn(move || {
            let Submitted::Waiting(ticket) = submit(&endpoint, &Request::signed(&event(1))) else {
                panic!("queued");
            };
            endpoint.wait(ticket, soon())
        })
    };
    while endpoint.stats().queued == 0 {
        std::thread::sleep(Duration::from_millis(5));
    }
    endpoint.close();
    assert_eq!(waiter.join().unwrap().status, 503);
    // New requests are refused until the feed is connected again.
    assert_eq!(
        answered(submit(&endpoint, &Request::signed(&event(2)))).status,
        503
    );
}

#[test]
fn a_request_the_record_cap_holds_back_is_committed_and_answered_with_its_own_batch() {
    let (endpoint, feed) = endpoint_from(block());
    let three = |sequence: u64| json!({"sequence": sequence, "events": [{"n": sequence}, {"n": sequence}, {"n": sequence}]});
    let mut tickets = Vec::new();
    for sequence in 1..=2 {
        match submit(&endpoint, &Request::signed(&three(sequence))) {
            Submitted::Waiting(ticket) => tickets.push(ticket),
            Submitted::Answered(reply) => panic!("not queued: {}", reply.status),
        }
    }
    let mut committer = Committer::new(feed, limits(1_000, 50), session(60_000));
    let mut link = ScriptLink::default();
    let mut capped = control();
    capped.max_records = Some(5);
    capped.max_event_records = Some(5);
    let first = committer.next_batch(&mut link, &capped).unwrap();
    assert_eq!(first.end, BatchEnd::Records);
    assert_eq!(first.records.len(), 3, "the second request does not fit");
    assert_eq!(first.position.as_deref(), Some("1"));
    committer.confirm(&first).unwrap();
    let second = committer.next_batch(&mut link, &capped).unwrap();
    assert_eq!(second.records.len(), 3);
    assert_eq!(second.position.as_deref(), Some("2"));
    committer.confirm(&second).unwrap();
    for ticket in tickets {
        assert_eq!(endpoint.wait(ticket, soon()).status, 200);
    }
    let stats = endpoint.stats();
    assert_eq!((stats.committed_requests, stats.committed_records), (2, 6));
}

#[test]
fn a_request_that_runs_out_of_time_after_its_batch_took_it_still_commits_and_its_resend_repeats_it()
{
    let (endpoint, feed) = endpoint_from(block());
    let Submitted::Waiting(ticket) = submit(&endpoint, &Request::signed(&event(1))) else {
        panic!("queued");
    };
    let mut committer = Committer::new(feed, limits(10, 50), session(60_000));
    let mut link = ScriptLink::default();
    // The batch takes the request, and the sender gives up before the batch is committed.
    let batch = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(batch.records, vec![json!({"n": 1})]);
    let reply = endpoint.wait(ticket, Instant::now() + Duration::from_millis(30));
    assert_eq!(reply.status, 503, "the sender is told to send it again");
    // The records are no longer withdrawable: the batch commits them all the same.
    committer.confirm(&batch).unwrap();
    assert_eq!(endpoint.stats().retry_not_committed, 1);
    assert_eq!(endpoint.stats().committed_requests, 0);
    // The resend is a new request and commits again: the repeat the document describes.
    let Submitted::Waiting(resend) = submit(&endpoint, &Request::signed(&event(1))) else {
        panic!("queued");
    };
    let again = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(again.records, vec![json!({"n": 1})]);
    committer.confirm(&again).unwrap();
    assert_eq!(endpoint.wait(resend, soon()).status, 200);
}
