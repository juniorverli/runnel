//! A whole run of the Pub/Sub destination against a stand-in service, to prove that the messages it
//! publishes carry the context of the run: the generation (always present), the load instant and
//! the offset of each record in the extraction.

#[path = "../../../../dev/test-fixtures/src/buffered_run.rs"]
mod buffered_run;
#[path = "../../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};

use buffered_run::{RunHttp, Sent, at, properties, raw_id, records, run};
use runnel_core::output_contract::{
    EXTRACTED_AT_COLUMN, GENERATION_ID_COLUMN, LOADED_AT_COLUMN, RAW_ID_COLUMN,
};
use runnel_pubsub::destination::PubSubDestinationRuntime;
use serde_json::{Value, json};

/// The attributes of every message the run published, in order.
fn published(sent: &[Sent]) -> Vec<Value> {
    sent.iter()
        .filter(|call| call.url.ends_with(":publish"))
        .flat_map(|call| {
            let body: Value = serde_json::from_str(&call.body).unwrap();
            body["messages"].as_array().unwrap().clone()
        })
        .map(|message| message["attributes"].clone())
        .collect()
}

fn run_once(
    loaded: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    attempt_id: &str,
    start: i64,
    ids: &[i64],
) -> Vec<Value> {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let mut http = RunHttp {
        records: records(ids),
        requests: AtomicUsize::new(0),
        sent: sent.clone(),
        destination: Box::new(|request| {
            // One message ID for each message of the batch, as the service answers.
            let body: Value =
                serde_json::from_slice(request.body.as_deref().unwrap_or(b"{}")).unwrap();
            let count = body["messages"].as_array().map_or(0, Vec::len);
            let ids: Vec<String> = (0..count).map(|n| format!("id-{n}")).collect();
            (200, json!({ "messageIds": ids }).to_string().into_bytes())
        }),
    };
    run(
        &PubSubDestinationRuntime,
        loaded,
        run_id,
        attempt_id,
        start,
        &mut http,
    );
    let calls = sent.lock().unwrap().clone();
    published(&calls)
}

/// Each run takes the generation of its start instant, a load instant the run read after its
/// start, and the offset of each record in the extraction; the generation attribute is on every
/// message.
#[test]
fn the_messages_of_two_runs_carry_the_context_of_their_run() {
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let _ = runnel_pubsub::destination::register_destination();
    let documents = buffered_run::Documents::new("pubsub");
    let loaded = documents.load(&format!(
        "type: pubsub\nproject: acme-gcp\ntopic: raw-events\napi_root: https://pubsub.example/v1\naccess_token_secret: env:RUNNEL_TEST_PUBSUB_TOKEN\nbatch_size: 2\nwrite_mode: append\nschema: {}\n",
        json!({"type": "object", "properties": properties()})
    ));
    const FIRST: i64 = 1_780_000_000;
    const SECOND: i64 = 1_780_000_600;
    let first = run_once(&loaded, "run-1", "attempt-1", FIRST, &[1, 2, 3]);
    let second = run_once(&loaded, "run-2", "attempt-2", SECOND, &[4]);
    assert_eq!((first.len(), second.len()), (3, 1));

    let text = |attributes: &Value, name: &str| {
        attributes[name]
            .as_str()
            .unwrap_or_else(|| panic!("the attribute {name} is on every message"))
            .to_owned()
    };
    for (messages, run_id, start) in [(&first, "run-1", FIRST), (&second, "run-2", SECOND)] {
        for (offset, attributes) in messages.iter().enumerate() {
            assert_eq!(
                text(attributes, RAW_ID_COLUMN),
                raw_id(run_id, offset),
                "{run_id} {offset}"
            );
            assert_eq!(
                text(attributes, EXTRACTED_AT_COLUMN),
                at(start).to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
            );
            assert_eq!(
                text(attributes, LOADED_AT_COLUMN),
                at(start + 1).to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                "the load instant is the clock's reading when the load began"
            );
            assert_eq!(
                text(attributes, GENERATION_ID_COLUMN)
                    .parse::<i64>()
                    .map(|generation| generation >> 20)
                    .ok(),
                Some(start * 1000),
                "the high bits of the generation are the start in milliseconds"
            );
        }
    }
    assert_ne!(
        text(&first[0], GENERATION_ID_COLUMN),
        text(&second[0], GENERATION_ID_COLUMN),
        "two runs, two generations"
    );
    assert_ne!(
        text(&first[0], RAW_ID_COLUMN),
        text(&first[1], RAW_ID_COLUMN)
    );
}

/// A topic has no typed columns: the run does not compare the schema of its stream with the
/// committed one, so a declared type that changes is not refused with advice the destination
/// cannot follow.
#[test]
fn a_topic_is_not_compared_for_schema_drift() {
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let _ = runnel_pubsub::destination::register_destination();
    let documents = buffered_run::Documents::new("pubsub-drift");
    let loaded = documents.load(&format!(
        "type: pubsub\nproject: acme-gcp\ntopic: raw-events\napi_root: https://pubsub.example/v1\naccess_token_secret: env:RUNNEL_TEST_PUBSUB_TOKEN\nbatch_size: 2\nwrite_mode: append\nschema: {}\n",
        json!({"type": "object", "properties": properties()})
    ));
    assert!(!loaded.plan.schema_drift_checked());
}
