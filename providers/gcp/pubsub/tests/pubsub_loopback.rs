//! The Pub/Sub publisher over real HTTP, against a fake service on the loopback address. The
//! endpoint must pass `loopback_endpoint`, so nothing reaches the public API, and the production
//! port refuses plain HTTP before it connects.

use runnel_core::events::{EventMessage, EventPublisher, PublishFailure, PublishLimits};
use runnel_gcp_auth::{GoogleAccessToken, GoogleAuthError, GoogleTokenPort};
use runnel_pubsub::{PubSubHttpPort, PubSubPublisher, ReqwestPubSubHttp};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use tiny_http::{Response, Server, StatusCode};

const TOPIC: &str = "projects/example-project/topics/call-events";
const SOURCE: &str = "urn:runnel:example-org:connections:example-connection";

struct Token;

impl GoogleTokenPort for Token {
    fn access_token(&mut self, _: Duration) -> Result<GoogleAccessToken, GoogleAuthError> {
        GoogleAccessToken::from_value("loopback-token")
    }
}

/// One request the fake service received.
#[derive(Clone, Debug)]
struct Seen {
    method: String,
    path: String,
    authorization: Option<String>,
    body: Value,
}

type Log = Arc<Mutex<Vec<Seen>>>;

/// Serve one scripted answer per request. An answer of 200 acknowledges every message of the
/// request, as the service does. Returns the endpoint, the requests, and the server thread.
fn serve(statuses: Vec<u16>) -> (String, Log, thread::JoinHandle<()>) {
    let server = Server::http("127.0.0.1:0").expect("bind a loopback listener");
    let endpoint = format!("http://{}", server.server_addr());
    let log: Log = Arc::default();
    let record = log.clone();
    let worker = thread::spawn(move || {
        for status in statuses {
            let mut request = server
                .recv_timeout(Duration::from_secs(5))
                .expect("a request arrives")
                .expect("the request is not empty");
            let mut bytes = Vec::new();
            request
                .as_reader()
                .read_to_end(&mut bytes)
                .expect("the body is read");
            let body: Value = serde_json::from_slice(&bytes).expect("a JSON body");
            let authorization = request
                .headers()
                .iter()
                .find(|header| header.field.equiv("Authorization"))
                .map(|header| header.value.to_string());
            record.lock().expect("log").push(Seen {
                method: request.method().to_string(),
                path: request.url().to_owned(),
                authorization,
                body: body.clone(),
            });
            let answer = if status == 200 {
                let count = body["messages"].as_array().map_or(0, Vec::len);
                let ids: Vec<String> = (0..count).map(|index| format!("id-{index}")).collect();
                json!({ "messageIds": ids }).to_string()
            } else {
                "{\"error\":{\"message\":\"scripted\"}}".to_owned()
            };
            request
                .respond(Response::from_string(answer).with_status_code(StatusCode(status)))
                .expect("the answer is sent");
        }
    });
    (endpoint, log, worker)
}

/// An event's attributes as the core builds them in binary content mode.
fn message(key: &str) -> EventMessage {
    let attributes: BTreeMap<String, String> = [
        ("ce-specversion", "1.0".to_owned()),
        ("ce-id", format!("event-{key}")),
        ("ce-source", SOURCE.to_owned()),
        ("ce-type", "runnel.row_written".to_owned()),
        ("content-type", "application/json".to_owned()),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_owned(), value))
    .collect();
    EventMessage {
        payload: format!("{{\"key\":\"{key}\"}}").into_bytes(),
        attributes,
        ordering_key: Some(key.to_owned()),
    }
}

fn publisher(endpoint: &str) -> PubSubPublisher<ReqwestPubSubHttp, Token> {
    PubSubPublisher::loopback(endpoint, Token)
        .expect("the endpoint is loopback")
        .with_backoff(Duration::from_millis(1))
}

#[test]
fn one_publish_is_one_authorised_request_to_the_topic_path() {
    let (endpoint, log, worker) = serve(vec![200]);

    publisher(&endpoint)
        .publish(TOPIC, &[message("1"), message("2")])
        .expect("accepted");
    worker.join().expect("the fake service finishes");

    let seen = log.lock().expect("log").clone();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].method, "POST");
    assert_eq!(
        seen[0].path,
        "/v1/projects/example-project/topics/call-events:publish"
    );
    assert_eq!(
        seen[0].authorization.as_deref(),
        Some("Bearer loopback-token")
    );
    let sent = seen[0].body["messages"].as_array().expect("messages");
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[1]["orderingKey"], "2");
    assert_eq!(
        sent[1]["attributes"],
        json!({
            "ce-specversion": "1.0",
            "ce-id": "event-2",
            "ce-source": SOURCE,
            "ce-type": "runnel.row_written",
            "content-type": "application/json"
        }),
        "the binding attributes arrive as sent, with no other attribute"
    );
}

#[test]
fn throttling_and_unavailable_answers_are_retried_until_accepted() {
    let (endpoint, log, worker) = serve(vec![429, 503, 200]);

    publisher(&endpoint)
        .publish(TOPIC, &[message("1")])
        .expect("accepted on the third attempt");
    worker.join().expect("the fake service finishes");

    assert_eq!(log.lock().expect("log").len(), 3);
}

#[test]
fn a_service_that_stays_unavailable_is_a_typed_error_after_four_attempts() {
    let (endpoint, log, worker) = serve(vec![500, 500, 500, 500]);

    let result = publisher(&endpoint).publish(TOPIC, &[message("1")]);
    worker.join().expect("the fake service finishes");

    assert_eq!(result, Err(PublishFailure::Unavailable));
    assert_eq!(log.lock().expect("log").len(), 4);
}

#[test]
fn a_refusal_is_typed_and_sent_once() {
    let (endpoint, log, worker) = serve(vec![403]);

    let result = publisher(&endpoint).publish(TOPIC, &[message("1")]);
    worker.join().expect("the fake service finishes");

    assert_eq!(result, Err(PublishFailure::Rejected));
    assert_eq!(log.lock().expect("log").len(), 1);
}

#[test]
fn a_full_call_of_one_thousand_messages_is_one_request() {
    let (endpoint, log, worker) = serve(vec![200]);
    let messages: Vec<EventMessage> = (0..1000).map(|index| message(&index.to_string())).collect();
    let limits: PublishLimits = publisher(&endpoint).limits();
    assert_eq!(limits.max_messages, 1000);

    publisher(&endpoint)
        .publish(TOPIC, &messages)
        .expect("accepted");
    worker.join().expect("the fake service finishes");

    let seen = log.lock().expect("log").clone();
    assert_eq!(seen.len(), 1);
    assert_eq!(
        seen[0].body["messages"].as_array().map(Vec::len),
        Some(1000)
    );
}

#[test]
fn the_production_port_refuses_plain_http_without_connecting() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    listener.set_nonblocking(true).expect("nonblocking");
    let url = format!(
        "http://127.0.0.1:{}/",
        listener.local_addr().expect("addr").port()
    );
    let token = GoogleAccessToken::from_value("t").expect("token");

    let result = ReqwestPubSubHttp::production().post(&url, &token, b"{}", Duration::from_secs(2));

    assert_eq!(result.err(), Some(PublishFailure::Transport));
    match listener.accept() {
        Err(error) => assert_eq!(error.kind(), ErrorKind::WouldBlock),
        Ok((_, peer)) => panic!("a connection reached the listener from {peer}"),
    }
}

#[test]
fn the_loopback_constructor_refuses_the_public_endpoint() {
    assert!(PubSubPublisher::loopback("https://pubsub.googleapis.com", Token).is_none());
    assert!(PubSubPublisher::loopback("http://pubsub.googleapis.com:8080", Token).is_none());
}
