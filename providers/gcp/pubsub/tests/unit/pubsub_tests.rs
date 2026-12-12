use super::*;
use runnel_core::events::{EVENT_ID_ATTRIBUTE, EventMessage};
use runnel_gcp_auth::{GoogleAccessToken, GoogleAuthError};
use serde_json::json;
use std::collections::{BTreeMap, VecDeque};

const TOPIC: &str = "projects/example-project/topics/call-events";
const SOURCE: &str = "urn:runnel:example-org:connections:example-connection";
const ROOT: &str = "https://pubsub.example.test/v1";

struct FakeToken {
    fail: bool,
}

impl GoogleTokenPort for FakeToken {
    fn access_token(&mut self, _: Duration) -> Result<GoogleAccessToken, GoogleAuthError> {
        if self.fail {
            return Err(GoogleAuthError::Credentials);
        }
        GoogleAccessToken::from_value("test-token")
    }
}

/// Scripted answers, in call order, and the requests received.
#[derive(Default)]
struct FakeHttp {
    answers: VecDeque<Result<PubSubHttpResponse, PublishFailure>>,
    requests: Vec<(String, Vec<u8>)>,
}

impl FakeHttp {
    fn answering(answers: Vec<Result<PubSubHttpResponse, PublishFailure>>) -> Self {
        Self {
            answers: answers.into(),
            requests: Vec::new(),
        }
    }
}

impl PubSubHttpPort for FakeHttp {
    fn post(
        &mut self,
        url: &str,
        token: &GoogleAccessToken,
        body: &[u8],
        _: Duration,
    ) -> Result<PubSubHttpResponse, PublishFailure> {
        assert_eq!(token.expose_to_authorization_header(), "test-token");
        self.requests.push((url.to_owned(), body.to_vec()));
        self.answers
            .pop_front()
            .expect("a scripted answer for each request")
    }
}

fn status(code: u16, body: &str) -> Result<PubSubHttpResponse, PublishFailure> {
    Ok(PubSubHttpResponse {
        status: code,
        body: body.as_bytes().to_vec(),
    })
}

fn ack(count: usize) -> Result<PubSubHttpResponse, PublishFailure> {
    let ids: Vec<String> = (0..count).map(|index| format!("id-{index}")).collect();
    status(200, &json!({ "messageIds": ids }).to_string())
}

/// The five attributes every event carries in binary content mode, for an event with identity `id`.
fn cloudevents_attributes(id: &str) -> BTreeMap<String, String> {
    [
        ("ce-specversion", "1.0"),
        (EVENT_ID_ATTRIBUTE, id),
        ("ce-source", SOURCE),
        ("ce-type", "runnel.row_written"),
        ("content-type", "application/json"),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_owned(), value.to_owned()))
    .collect()
}

fn message(key: &str, direction: &str) -> EventMessage {
    let mut attributes = cloudevents_attributes(&format!("event-{key}"));
    attributes.insert("direction".to_owned(), direction.to_owned());
    EventMessage {
        payload: format!("{{\"key\":\"{key}\"}}").into_bytes(),
        attributes,
        ordering_key: Some(key.to_owned()),
    }
}

fn publisher(http: FakeHttp) -> PubSubPublisher<FakeHttp, FakeToken> {
    PubSubPublisher::with_parts(http, FakeToken { fail: false }, ROOT)
        .with_backoff(Duration::from_millis(1))
}

#[test]
fn a_publish_is_one_request_with_base64_payloads_attributes_and_ordering_keys() {
    let mut publisher = publisher(FakeHttp::answering(vec![ack(2)]));
    let messages = [message("1", "inbound"), message("2", "inbound")];

    publisher.publish(TOPIC, &messages).expect("accepted");

    let requests = &publisher.http.requests;
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].0,
        "https://pubsub.example.test/v1/projects/example-project/topics/call-events:publish"
    );
    let body: Value = serde_json::from_slice(&requests[0].1).expect("json body");
    let sent = body["messages"].as_array().expect("messages");
    assert_eq!(sent.len(), 2);
    let data = base64::engine::general_purpose::STANDARD
        .decode(sent[0]["data"].as_str().expect("data"))
        .expect("base64");
    assert_eq!(data, b"{\"key\":\"1\"}");
    assert_eq!(sent[0]["orderingKey"], "1");
    assert_eq!(sent[0]["attributes"][EVENT_ID_ATTRIBUTE], "event-1");
    assert_eq!(sent[1]["attributes"]["direction"], "inbound");
    assert_eq!(
        sent[0]["attributes"],
        json!(messages[0].attributes),
        "the request carries the message's attributes and nothing else"
    );
}

#[test]
fn a_message_keeps_its_cloudevents_attributes_and_its_payload_as_sent() {
    let mut publisher = publisher(FakeHttp::answering(vec![ack(1)]));
    let message = message("7", "inbound");

    publisher
        .publish(TOPIC, std::slice::from_ref(&message))
        .expect("accepted");

    let body: Value = serde_json::from_slice(&publisher.http.requests[0].1).expect("json body");
    let entry = &body["messages"][0];
    let attributes = entry["attributes"].as_object().expect("attributes");
    assert_eq!(attributes["ce-specversion"], "1.0");
    assert_eq!(attributes["ce-id"], "event-7");
    assert_eq!(attributes["ce-source"], SOURCE);
    assert_eq!(attributes["ce-type"], "runnel.row_written");
    assert_eq!(attributes["content-type"], "application/json");
    assert_eq!(
        attributes.len(),
        6,
        "five CloudEvents attributes and one configured"
    );
    let data = base64::engine::general_purpose::STANDARD
        .decode(entry["data"].as_str().expect("data"))
        .expect("base64");
    assert_eq!(data, message.payload, "the payload is sent byte for byte");
}

#[test]
fn throttling_and_server_errors_are_retried_until_the_service_accepts() {
    let mut publisher = publisher(FakeHttp::answering(vec![
        status(429, "{}"),
        status(503, "{}"),
        ack(1),
    ]));

    publisher
        .publish(TOPIC, &[message("1", "inbound")])
        .expect("accepted on the third attempt");

    assert_eq!(publisher.http.requests.len(), 3);
}

#[test]
fn a_service_that_stays_unavailable_is_a_typed_error_after_the_bounded_attempts() {
    let mut publisher = publisher(FakeHttp::answering(vec![
        status(500, "{}"),
        status(500, "{}"),
        status(500, "{}"),
        status(500, "{}"),
    ]));

    let result = publisher.publish(TOPIC, &[message("1", "inbound")]);

    assert_eq!(result, Err(PublishFailure::Unavailable));
    assert_eq!(publisher.http.requests.len(), ATTEMPTS as usize);
}

#[test]
fn a_refusal_is_typed_and_not_retried() {
    for (code, expected) in [
        (400, PublishFailure::Rejected),
        (403, PublishFailure::Rejected),
        (404, PublishFailure::Rejected),
        (401, PublishFailure::Credentials),
    ] {
        let mut publisher = publisher(FakeHttp::answering(vec![status(code, "{}")]));
        let result = publisher.publish(TOPIC, &[message("1", "inbound")]);
        assert_eq!(result, Err(expected), "HTTP {code}");
        assert_eq!(
            publisher.http.requests.len(),
            1,
            "HTTP {code} is not retried"
        );
    }
}

#[test]
fn a_transport_failure_is_typed_and_not_retried() {
    let mut publisher = publisher(FakeHttp::answering(vec![Err(PublishFailure::Transport)]));

    let result = publisher.publish(TOPIC, &[message("1", "inbound")]);

    assert_eq!(result, Err(PublishFailure::Transport));
    assert_eq!(publisher.http.requests.len(), 1);
}

#[test]
fn an_acknowledgement_that_does_not_match_the_request_is_invalid() {
    let mut count_mismatch = publisher(FakeHttp::answering(vec![ack(1)]));
    assert_eq!(
        count_mismatch.publish(TOPIC, &[message("1", "a"), message("2", "b")]),
        Err(PublishFailure::InvalidResponse)
    );
    let mut not_json = publisher(FakeHttp::answering(vec![status(200, "not json")]));
    assert_eq!(
        not_json.publish(TOPIC, &[message("1", "a")]),
        Err(PublishFailure::InvalidResponse)
    );
    let mut empty_id = publisher(FakeHttp::answering(vec![status(
        200,
        r#"{"messageIds":[""]}"#,
    )]));
    assert_eq!(
        empty_id.publish(TOPIC, &[message("1", "a")]),
        Err(PublishFailure::InvalidResponse)
    );
}

#[test]
fn a_missing_credential_fails_before_any_request() {
    let mut publisher =
        PubSubPublisher::with_parts(FakeHttp::default(), FakeToken { fail: true }, ROOT);

    let result = publisher.publish(TOPIC, &[message("1", "inbound")]);

    assert_eq!(result, Err(PublishFailure::Credentials));
    assert!(publisher.http.requests.is_empty());
}

#[test]
fn a_bad_topic_or_an_oversized_call_is_refused_without_a_request() {
    let mut publisher = publisher(FakeHttp::default());
    assert_eq!(
        publisher.publish("call-events", &[message("1", "a")]),
        Err(PublishFailure::Rejected)
    );
    let many: Vec<EventMessage> = (0..=MAX_MESSAGES_PER_REQUEST)
        .map(|index| message(&index.to_string(), "a"))
        .collect();
    assert_eq!(
        publisher.publish(TOPIC, &many),
        Err(PublishFailure::Rejected)
    );
    assert_eq!(publisher.publish(TOPIC, &[]), Err(PublishFailure::Rejected));
    assert!(publisher.http.requests.is_empty());
}

/// A message whose attributes are full of control characters: each one takes six bytes in JSON.
fn escaped_message(key: &str, attributes: usize, characters: usize) -> EventMessage {
    let mut message = message(key, "inbound");
    message.attributes.clear();
    for index in 0..attributes {
        message
            .attributes
            .insert(format!("a{index:03}"), "\u{1}".repeat(characters));
    }
    message
}

#[test]
fn the_measured_size_of_a_batch_is_its_request_body_exactly() {
    let mut publisher = publisher(FakeHttp::answering(vec![ack(3)]));
    let messages = [
        escaped_message("1", 4, 300),
        message("2", "plain \"quoted\" \\ text"),
        escaped_message("3", 2, 900),
    ];
    let measured = publisher.limits().request_overhead
        + messages
            .iter()
            .map(|message| publisher.encoded_bytes(message))
            .sum::<usize>();

    publisher.publish(TOPIC, &messages).expect("accepted");

    let body = &publisher.http.requests[0].1;
    assert_eq!(
        body.len(),
        measured,
        "the measure is the body, byte for byte"
    );
    let parsed: Value = serde_json::from_slice(body).expect("json body");
    assert_eq!(parsed["messages"].as_array().map(Vec::len), Some(3));
}

#[test]
fn a_message_at_the_attribute_limit_is_measured_exactly_with_its_cloudevents_attributes() {
    // The largest attribute set a block can produce: 95 configured attributes of 1 KiB control
    // characters, plus the five CloudEvents attributes, which makes the limit of 100 per message.
    let mut full = message("1", "inbound");
    full.attributes = cloudevents_attributes("event-1");
    for index in 0..95 {
        full.attributes
            .insert(format!("a{index:03}"), "\u{1}".repeat(1024));
    }
    assert_eq!(full.attributes.len(), 100);
    let mut publisher = publisher(FakeHttp::answering(vec![ack(1)]));
    let measured = publisher.limits().request_overhead + publisher.encoded_bytes(&full);

    publisher
        .publish(TOPIC, std::slice::from_ref(&full))
        .expect("accepted");

    let body = &publisher.http.requests[0].1;
    assert_eq!(
        body.len(),
        measured,
        "the measure is the body, byte for byte"
    );
    let parsed: Value = serde_json::from_slice(body).expect("json body");
    assert_eq!(
        parsed["messages"][0]["attributes"]
            .as_object()
            .map(|map| map.len()),
        Some(100)
    );
}

#[test]
fn an_escaped_batch_over_the_request_limit_is_refused_before_any_request() {
    // Twenty messages of 95 configured attributes of 1 KiB control characters: about 12 MB of JSON.
    let messages: Vec<EventMessage> = (0..20)
        .map(|index| escaped_message(&index.to_string(), 95, 1024))
        .collect();
    let mut publisher = publisher(FakeHttp::default());
    let measured = publisher.limits().request_overhead
        + messages
            .iter()
            .map(|message| publisher.encoded_bytes(message))
            .sum::<usize>();
    assert!(
        measured > MAX_REQUEST_BYTES,
        "the batch is over the limit: {measured}"
    );

    let result = publisher.publish(TOPIC, &messages);

    assert_eq!(result, Err(PublishFailure::Rejected));
    assert!(publisher.http.requests.is_empty());
}

#[test]
fn the_ordering_key_is_sent_only_when_the_message_carries_one() {
    let mut without = message("1", "inbound");
    without.ordering_key = None;
    let mut publisher = publisher(FakeHttp::answering(vec![ack(1)]));

    publisher.publish(TOPIC, &[without]).expect("accepted");

    let body: Value = serde_json::from_slice(&publisher.http.requests[0].1).expect("json");
    assert!(body["messages"][0].get("orderingKey").is_none());
}

#[test]
fn the_limits_are_the_service_limits_with_margin() {
    let publisher = publisher(FakeHttp::default());
    assert_eq!(
        publisher.limits(),
        PublishLimits {
            max_messages: 1000,
            max_bytes: 8 * 1024 * 1024,
            request_overhead: 14,
        }
    );
}

#[test]
fn topic_paths_are_checked_for_their_form() {
    for valid in [
        "projects/example-project/topics/call-events",
        "projects/example-project/topics/a-b.c_d~e+f",
        "projects/example.com:team-1/topics/abc",
    ] {
        assert!(valid_pubsub_topic(valid), "{valid}");
    }
    for invalid in [
        // A percent sign is refused: an encoded slash in the name would reach the URL path as a
        // separator, so the name could select another resource.
        "projects/example-project/topics/a%2F..%2Fother",
        "projects/example-project/topics/a%41bc",
        "projects/example-project/topics/a-b.c_d~e+f%g",
        "projects/x/topics/t",
        "projects/Upper-case-1/topics/t",
        "projects/example-project-/topics/t1",
        "projects/example-project/topics/1abc",
        "projects/example-project/topics/ab",
        "projects/example-project/topics/goog-x",
        "projects/example-project/topic/t1",
        "projects/example-project/topics/x/y",
        "projects/example-project/topics/",
        "projects/example-project/subscriptions/t1",
        "https://pubsub.googleapis.com/projects/example-project/topics/t1",
        "projects/example-project/topics/has space",
        "projects//topics/t1",
        "",
    ] {
        assert!(!valid_pubsub_topic(invalid), "{invalid:?}");
    }
}

#[test]
fn the_loopback_constructor_accepts_only_a_loopback_endpoint() {
    let token = || FakeToken { fail: false };
    assert!(PubSubPublisher::loopback("http://127.0.0.1:9000", token()).is_some());
    assert!(PubSubPublisher::loopback("http://localhost:9000", token()).is_some());
    for refused in [
        "https://pubsub.googleapis.com",
        "http://pubsub.googleapis.com:80",
        "http://10.0.0.5:9000",
        "http://127.0.0.1",
    ] {
        assert!(
            PubSubPublisher::loopback(refused, token()).is_none(),
            "{refused}"
        );
    }
}

#[test]
fn the_production_port_is_https_only() {
    assert!(ReqwestPubSubHttp::production().https_only);
}

fn events_destination(events: Value) -> Value {
    json!({
        "type": "gcs",
        "bucket": "example-bucket",
        "format": "parquet",
        "write_mode": "append",
        "schema": {"type": "object"},
        "events": events
    })
}

fn codes(errors: &[Diagnostic]) -> Vec<&'static str> {
    errors.iter().map(|error| error.code).collect()
}

#[test]
fn the_events_block_is_checked_against_the_provider_rules() {
    let valid = events_destination(json!({
        "topic": TOPIC,
        "source": SOURCE,
        "key": "{{ record['id'] }}",
        "attributes": {"direction": "{{ record['direction'] }}"}
    }));
    assert!(validate_events_for_pubsub(&valid).is_empty());

    let malformed = events_destination(json!({
        "topic": "projects/x/topics/t",
        "source": SOURCE,
        "key": "{{ record['id'] }}"
    }));
    assert_eq!(
        codes(&validate_events_for_pubsub(&malformed)),
        vec!["RNL-DESTINATION-EVENTS-TOPIC-INVALID"]
    );

    let reserved = events_destination(json!({
        "topic": TOPIC,
        "source": SOURCE,
        "key": "{{ record['id'] }}",
        "attributes": {"goog_x": "{{ record['id'] }}"}
    }));
    assert_eq!(
        codes(&validate_events_for_pubsub(&reserved)),
        vec!["RNL-DESTINATION-EVENTS-ATTRIBUTES-INVALID"]
    );

    let no_source = events_destination(json!({"topic": TOPIC, "key": "{{ record['id'] }}"}));
    assert_eq!(
        codes(&validate_events_for_pubsub(&no_source)),
        vec!["RNL-DESTINATION-EVENTS-SOURCE-REQUIRED"]
    );

    let no_key = events_destination(json!({"topic": TOPIC, "source": SOURCE}));
    assert_eq!(
        codes(&validate_events_for_pubsub(&no_key)),
        vec!["RNL-DESTINATION-EVENTS-KEY-REQUIRED"]
    );

    let without_block = events_destination(Value::Null);
    let mut without_block = without_block;
    without_block
        .as_object_mut()
        .expect("object")
        .remove("events");
    assert!(validate_events_for_pubsub(&without_block).is_empty());
}

#[cfg(feature = "otel")]
#[test]
fn published_binary_events_carry_the_current_run_context_and_sizes_include_it() {
    use opentelemetry::Context;
    use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId};
    let context = Context::new().with_remote_span_context(SpanContext::new(
        TraceId::from_hex("4bf92f3577b34da6a3ce929d0e0e4736").unwrap(),
        SpanId::from_hex("00f067aa0ba902b7").unwrap(),
        TraceFlags::SAMPLED,
        false,
        "vendor=value".parse().unwrap(),
    ));
    let _guard = context.attach();
    let mut publisher = publisher(FakeHttp::answering(vec![ack(1)]));
    let event = message("1", "inbound");
    let size = publisher.encoded_bytes(&event);
    publisher.publish(TOPIC, &[event]).unwrap();
    let body = &publisher.http.requests[0].1;
    assert_eq!(body.len(), REQUEST_OVERHEAD_BYTES + size);
    let body: Value = serde_json::from_slice(body).unwrap();
    assert_eq!(
        body["messages"][0]["attributes"]["traceparent"],
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    );
    assert_eq!(
        body["messages"][0]["attributes"]["tracestate"],
        "vendor=value"
    );
    assert_eq!(body["messages"][0]["attributes"]["ce-specversion"], "1.0");
    assert_eq!(
        body["messages"][0]["data"],
        base64::engine::general_purpose::STANDARD.encode(b"{\"key\":\"1\"}")
    );
}

#[test]
fn no_request_starts_past_the_deadline_it_was_asked_to_keep() {
    let mut publisher = publisher(FakeHttp::answering(vec![ack(1)]));
    publisher.stop_by(Some(std::time::Instant::now()));

    let failure = publisher
        .publish(TOPIC, &[message("1", "inbound")])
        .expect_err("no time is left");

    assert_eq!(failure, PublishFailure::Transport);
    assert!(
        publisher.http.requests.is_empty(),
        "an expired deadline sends nothing"
    );
    // Lifting the bound restores the publisher.
    publisher.stop_by(None);
    publisher
        .publish(TOPIC, &[message("1", "inbound")])
        .expect("accepted");
}

#[test]
fn a_request_is_given_no_more_than_the_time_before_the_deadline() {
    struct Timed(Vec<Duration>);
    impl PubSubHttpPort for Timed {
        fn post(
            &mut self,
            _: &str,
            _: &GoogleAccessToken,
            _: &[u8],
            timeout: Duration,
        ) -> Result<PubSubHttpResponse, PublishFailure> {
            self.0.push(timeout);
            ack(1)
        }
    }
    let mut publisher =
        PubSubPublisher::with_parts(Timed(Vec::new()), FakeToken { fail: false }, ROOT);
    publisher.stop_by(Some(std::time::Instant::now() + Duration::from_secs(5)));

    publisher
        .publish(TOPIC, &[message("1", "inbound")])
        .expect("accepted");

    // The request timeout is thirty seconds; five remain.
    assert!(
        publisher.http.0[0] <= Duration::from_secs(5),
        "{:?}",
        publisher.http.0
    );
    assert!(
        publisher.http.0[0] > Duration::from_secs(3),
        "{:?}",
        publisher.http.0
    );
}

#[test]
fn a_retry_wait_does_not_run_past_the_deadline() {
    // Throttled once, then accepted; the wait between them is a full minute.
    let mut publisher = PubSubPublisher::with_parts(
        FakeHttp::answering(vec![status(429, "{}"), ack(1)]),
        FakeToken { fail: false },
        ROOT,
    )
    .with_backoff(Duration::from_secs(60));
    publisher.stop_by(Some(std::time::Instant::now() + Duration::from_millis(300)));

    let started = std::time::Instant::now();
    let outcome = publisher.publish(TOPIC, &[message("1", "inbound")]);

    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the wait ran {:?}",
        started.elapsed()
    );
    // The wait was cut to the deadline, so the second attempt has no time: the call fails.
    assert_eq!(outcome, Err(PublishFailure::Transport));
}
