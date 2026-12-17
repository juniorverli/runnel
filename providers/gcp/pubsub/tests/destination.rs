use std::collections::BTreeMap;
use std::time::Duration;

use base64::Engine as _;
use chrono::DateTime;
use runnel_core::commit::WriteMode;
use runnel_core::destinations::StreamSelection;
use runnel_core::execution::{ExecutionError, HttpMethod, HttpPort, HttpRequest, HttpResponse};
use runnel_core::mapping::RecordContext;
use runnel_core::output_contract::{
    EXTRACTED_AT_COLUMN, GENERATION_ID_COLUMN, LOADED_AT_COLUMN, META_COLUMN, RAW_ID_COLUMN,
    RunLoad,
};
use runnel_pubsub::destination::{PubSubDestinationConfig, encode_pubsub_message, publish_batches};
use serde_json::{Value, json};

/// Confirms every batch with one message ID per message, except the batch whose position is
/// `fail_at` (counted over the life of the fake), which the service refuses, and the batch at
/// `short_at`, which it answers with one ID too few.
#[derive(Default)]
struct RecordingHttp {
    batches: Vec<(HttpMethod, String, Value)>,
    fail_at: Option<usize>,
    short_at: Option<usize>,
}

impl HttpPort for RecordingHttp {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let body: Value = request
            .body
            .as_deref()
            .and_then(|b| serde_json::from_slice(b).ok())
            .unwrap_or(Value::Null);
        let position = self.batches.len();
        let mut count = body["messages"].as_array().map_or(0, Vec::len);
        self.batches
            .push((request.method, request.url.clone(), body));
        if self.short_at == Some(position) {
            count -= 1;
        }
        let ids: Vec<String> = (0..count).map(|i| format!("{position}-{i}")).collect();
        Ok(HttpResponse {
            status: if self.fail_at == Some(position) {
                503
            } else {
                200
            },
            headers: BTreeMap::new(),
            body: json!({ "messageIds": ids }).to_string().into_bytes(),
        })
    }
}

fn config() -> PubSubDestinationConfig {
    PubSubDestinationConfig {
        project: "acme-gcp".into(),
        topic: "raw-events".into(),
        api_root: "http://127.0.0.1:9002/v1".into(),
        access_token_secret: None,
        batch_size: 2,
        ordering_key_field: None,
        control: None,
        mode: WriteMode::Append,
        schema: None,
    }
}

fn instant(text: &str) -> chrono::DateTime<chrono::Utc> {
    DateTime::parse_from_rfc3339(text)
        .unwrap()
        .with_timezone(&chrono::Utc)
}

/// The load of a run that started at `extracted_at` and began its load five seconds later, as a
/// run does when it reads its clock after the configuration and before the first record.
fn load(run_id: &str, attempt_id: &str, extracted_at: &str) -> RunLoad {
    let started = instant(extracted_at);
    RunLoad::new(
        "conn-pubsub",
        run_id,
        attempt_id,
        started,
        started + chrono::Duration::seconds(5),
    )
}

fn context(load: &RunLoad) -> RecordContext {
    load.start_context("[null,\"events\"]")
}

fn messages(run_id: &str, extracted_at: &str) -> Vec<Value> {
    let context = context(&load(run_id, "attempt-1", extracted_at));
    (0..3)
        .map(|i| {
            encode_pubsub_message(&json!({"id": i}), &context, 0, i, None)
                .unwrap()
                .0
        })
        .collect()
}

fn record_ids(batch: &Value) -> Vec<String> {
    batch["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["attributes"][RAW_ID_COLUMN].as_str().unwrap().to_owned())
        .collect()
}

/// A batch is published only when the service names one message ID for each of its messages.
#[test]
fn a_batch_without_one_message_id_per_message_is_not_confirmed() {
    let mut http = RecordingHttp {
        short_at: Some(0),
        ..RecordingHttp::default()
    };
    let sent = messages("run-1", "2026-06-01T00:00:00Z");
    assert_eq!(
        publish_batches(&mut http, &config(), "ya29.tok", &sent, 65_536),
        Err(ExecutionError::Response)
    );
    // The run stops at the unconfirmed batch.
    assert_eq!(http.batches.len(), 1);
}

/// A failed publish notes the step and the closed class of the answer for the run's event, and
/// nothing the document, the token or the service held.
#[test]
fn a_refused_batch_notes_its_step_and_reason_class_and_no_text() {
    use runnel_core::destinations::signals::Reason;
    use runnel_core::sources::failure::take_failure;
    let _ = take_failure();
    let mut http = RecordingHttp {
        fail_at: Some(1),
        ..RecordingHttp::default()
    };
    let sent = messages("run-1", "2026-06-01T00:00:00Z");
    assert_eq!(
        publish_batches(&mut http, &config(), "ya29.tok", &sent, 65_536),
        Err(ExecutionError::Http)
    );
    let noted = take_failure().expect("the failure is noted");
    assert_eq!(noted.component, "pubsub");
    assert_eq!(noted.step, "batch_publish");
    assert_eq!(noted.reason, Some("server"));
    assert_eq!(noted.code, "RNL-EXECUTION-SINK");
    assert!(Reason::of_label("server").is_some());
    let text = format!("{noted:?}");
    for value in ["acme-gcp", "raw-events", "ya29", "127.0.0.1", "messageIds"] {
        assert!(!text.contains(value), "the note holds {value}: {text}");
    }
}

/// A batch the service did not confirm message by message is its own class, not a status class.
#[test]
fn an_unconfirmed_batch_notes_the_unconfirmed_class() {
    use runnel_core::sources::failure::take_failure;
    let _ = take_failure();
    let mut http = RecordingHttp {
        short_at: Some(0),
        ..RecordingHttp::default()
    };
    let sent = messages("run-1", "2026-06-01T00:00:00Z");
    assert_eq!(
        publish_batches(&mut http, &config(), "ya29.tok", &sent, 65_536),
        Err(ExecutionError::Response)
    );
    let noted = take_failure().expect("the failure is noted");
    assert_eq!(noted.step, "batch_publish");
    assert_eq!(noted.reason, Some("unconfirmed"));
}

/// Publication is at-least-once: a retry after a failed later batch sends the confirmed first
/// batch again. The repeats carry the record IDs of the first attempt, although the retry
/// started at another time, so a subscriber can drop them.
#[test]
fn a_retry_resends_the_confirmed_batch_with_the_same_record_ids() {
    let mut http = RecordingHttp {
        fail_at: Some(1),
        ..RecordingHttp::default()
    };
    let first = messages("run-1", "2026-06-01T00:00:00Z");
    assert_eq!(
        publish_batches(&mut http, &config(), "ya29.tok", &first, 65_536),
        Err(ExecutionError::Http)
    );
    let retry = messages("run-1", "2026-06-01T00:05:00Z");
    assert_eq!(
        publish_batches(&mut http, &config(), "ya29.tok", &retry, 65_536),
        Ok(3)
    );
    // Batches 0 and 1 are the first attempt, 2 and 3 the retry.
    assert_eq!(http.batches.len(), 4);
    assert_eq!(
        record_ids(&http.batches[2].2),
        record_ids(&http.batches[0].2)
    );
    assert_eq!(
        record_ids(&http.batches[3].2),
        record_ids(&http.batches[1].2)
    );
    // Another run is another identity: the record ID is scoped to the run.
    let other = messages("run-2", "2026-06-01T00:00:00Z");
    assert_ne!(
        other[0]["attributes"][RAW_ID_COLUMN],
        first[0]["attributes"][RAW_ID_COLUMN]
    );
}

#[test]
fn an_incremental_selection_without_a_control_location_is_refused_at_validation() {
    let _ = runnel_pubsub::destination::register_destination();
    let contract = &runnel_core::destinations::registered("pubsub")
        .expect("registered")
        .contract;
    let selection = |mode: &str| StreamSelection {
        index: 0,
        name: Some("events".into()),
        sync_mode: Some(mode.into()),
        primary_key: Ok(None),
        cursor: None,
    };
    let destination = json!({ "type": "pubsub", "project": "acme-gcp", "topic": "raw-events" });
    assert!(
        contract
            .validate(&destination, &[selection("full_refresh")])
            .is_empty()
    );
    let refused = contract.validate(&destination, &[selection("incremental")]);
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].code, "RNL-SYNC-DESTINATION-INCOMPATIBLE");

    // With append, the refusal names the control location that is missing.
    let mut appending = destination.clone();
    appending["write_mode"] = json!("append");
    let refused = contract.validate(&appending, &[selection("incremental")]);
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].code, "RNL-SYNC-DESTINATION-INCOMPATIBLE");
    assert!(
        refused[0].message.contains("control"),
        "the message names the setting: {}",
        refused[0].message
    );
}

#[test]
fn the_encoded_message_carries_the_contract_attributes() {
    let load = load("run-1", "attempt-1", "2026-06-01T00:00:00Z");
    let (msg, ctrl) = encode_pubsub_message(
        &json!({"id": 42, "tenant": "acme"}),
        &context(&load),
        0,
        0,
        Some("tenant"),
    )
    .expect("encode pubsub message");
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(msg["data"].as_str().unwrap())
        .unwrap();
    assert_eq!(String::from_utf8(decoded).unwrap(), ctrl.payload);
    assert_eq!(msg["orderingKey"], json!("acme"));
    let attrs = msg["attributes"].as_object().unwrap();
    assert_eq!(attrs[RAW_ID_COLUMN], json!(ctrl.raw_id.to_string()));
    assert!(attrs.contains_key(EXTRACTED_AT_COLUMN));
    assert!(attrs.contains_key(LOADED_AT_COLUMN));
    assert_eq!(
        attrs[GENERATION_ID_COLUMN],
        json!(load.start_generation().to_string())
    );
    assert_eq!(attrs[META_COLUMN], json!(ctrl.meta));
}

/// Two runs of the destination, which keeps no state of the stream, get the generation of their
/// start instant: the second run's is higher, and neither is the constant of a default.
#[test]
fn two_runs_carry_different_generations_and_the_attribute_is_always_there() {
    let generation = |run_id: &str, attempt_id: &str, started: &str| {
        let (msg, _) = encode_pubsub_message(
            &json!({"id": 1}),
            &context(&load(run_id, attempt_id, started)),
            0,
            0,
            None,
        )
        .unwrap();
        msg["attributes"][GENERATION_ID_COLUMN]
            .as_str()
            .expect("the generation attribute is always present")
            .parse::<i64>()
            .unwrap()
    };
    let first = generation("run-1", "attempt-1", "2026-06-01T00:00:00Z");
    let second = generation("run-2", "attempt-2", "2026-06-01T00:10:00.250Z");
    assert!(first > 1, "the generation is not the constant 1");
    assert_eq!(
        (second >> 20) - (first >> 20),
        600_250,
        "the high bits are the start in milliseconds"
    );
    assert_ne!(
        first,
        generation("run-3", "attempt-1", "2026-06-01T00:00:00Z"),
        "two runs in one millisecond differ"
    );
    assert_eq!(
        first,
        generation("run-1", "attempt-9", "2026-06-01T00:00:00Z")
    );
}

/// The record's position in the extraction is its offset: it moves the id of each record, and
/// the id is the one the shared derivation gives for that position.
#[test]
fn the_offset_of_a_record_within_the_run_increases_and_is_part_of_its_identity() {
    let sent = messages("run-1", "2026-06-01T00:00:00Z");
    let ids = record_ids(&json!({"messages": sent}));
    assert_eq!(ids.len(), 3);
    assert_eq!(
        ids.iter().collect::<std::collections::BTreeSet<_>>().len(),
        3,
        "each offset has its own id"
    );
    let context = context(&load("run-1", "attempt-1", "2026-06-01T00:00:00Z"));
    for (offset, id) in ids.iter().enumerate() {
        let (_, ctrl) =
            encode_pubsub_message(&json!({"id": offset}), &context, 0, offset, None).unwrap();
        assert_eq!(*id, ctrl.raw_id.to_string());
    }
}

/// `_runnel_loaded_at` is the load instant of the run, not a copy of `_runnel_extracted_at`, and
/// the attempt that writes is the real one.
#[test]
fn the_load_instant_is_not_the_extraction_instant_and_the_attempt_is_the_real_one() {
    let load = load("run-1", "attempt-7", "2026-06-01T00:00:00Z");
    let context = context(&load);
    assert_eq!(context.attempt_id, "attempt-7");
    let (msg, ctrl) = encode_pubsub_message(&json!({"id": 1}), &context, 0, 0, None).unwrap();
    assert_eq!(
        msg["attributes"][EXTRACTED_AT_COLUMN],
        json!("2026-06-01T00:00:00.000Z")
    );
    assert_eq!(
        msg["attributes"][LOADED_AT_COLUMN],
        json!("2026-06-01T00:00:05.000Z")
    );
    assert!(ctrl.loaded_at > ctrl.extracted_at);
    // A clock that stepped back never puts the load before the extraction.
    let stepped = RunLoad::new(
        "conn-pubsub",
        "run-1",
        "attempt-1",
        instant("2026-06-01T00:00:00Z"),
        instant("2026-05-31T23:59:00Z"),
    );
    assert_eq!(stepped.loaded_at(), instant("2026-06-01T00:00:00Z"));
}

#[test]
fn publishes_records_in_configured_batches() {
    let messages = messages("run-1", "2026-06-01T00:00:00Z");
    let cfg = PubSubDestinationConfig {
        project: "acme-gcp".into(),
        topic: "raw-events".into(),
        api_root: "http://127.0.0.1:9002/v1".into(),
        access_token_secret: None,
        batch_size: 2,
        ordering_key_field: None,
        control: None,
        mode: WriteMode::Append,
        schema: None,
    };
    let mut http = RecordingHttp::default();
    let published = publish_batches(&mut http, &cfg, "ya29.tok", &messages, 65_536).unwrap();
    assert_eq!(published, 3);
    assert_eq!(http.batches.len(), 2);
    assert_eq!(http.batches[0].0, HttpMethod::Post);
    assert!(
        http.batches[0]
            .1
            .ends_with("/projects/acme-gcp/topics/raw-events:publish")
    );
    assert_eq!(http.batches[0].2["messages"].as_array().unwrap().len(), 2);
    assert_eq!(http.batches[1].2["messages"].as_array().unwrap().len(), 1);
}

/// A name that only starts with a loopback host is another host: the root is refused, so the
/// bearer token is never sent there.
#[test]
fn an_api_root_that_only_looks_like_a_loopback_host_is_refused() {
    let document = |root: &str| {
        json!({
            "type": "pubsub",
            "project": "acme-gcp",
            "topic": "raw-events",
            "api_root": root,
        })
    };
    for root in [
        "http://127.0.0.1.attacker.example/",
        "http://localhost.attacker.example/v1",
        "http://localhost@attacker.example/",
    ] {
        assert_eq!(
            PubSubDestinationConfig::parse(&document(root)).err(),
            Some("/api_root"),
            "{root}"
        );
    }
    for root in [
        "http://127.0.0.1:9002/v1",
        "http://localhost:9002",
        "https://pubsub.example/v1",
    ] {
        assert!(
            PubSubDestinationConfig::parse(&document(root)).is_ok(),
            "{root}"
        );
    }
}
