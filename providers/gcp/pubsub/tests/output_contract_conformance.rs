//! The output contract of the Pub/Sub destination, judged by the shared conformance check.
//!
//! A whole run publishes the conformance records to a stand-in service. A message is the row: its
//! data is the record's payload and its attributes are the control columns, as a subscriber reads
//! them. A message has no typed columns, so the declared fields are read from the payload.

#[path = "../../../../dev/test-fixtures/src/buffered_run.rs"]
mod buffered_run;
#[path = "../../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use buffered_run::{RunHttp, Sent, at};
use chrono::DateTime;
use runnel_core::output_contract::{
    CONTROL_COLUMNS, LogicalType, PAYLOAD, PAYLOAD_COLUMN, conformance,
};
use runnel_pubsub::destination::PubSubDestinationRuntime;
use serde_json::{Value, json};

/// An attribute or a payload text, read into the normalized value of its column: instants in
/// microseconds, integers from their text, JSON columns parsed.
fn normalized_text(column: &str, text: &str) -> Value {
    let logical = if column == PAYLOAD.name {
        Some(LogicalType::Json)
    } else {
        CONTROL_COLUMNS
            .iter()
            .find(|control| control.name == column)
            .map(|control| control.logical_type)
    };
    match logical {
        Some(LogicalType::Timestamp) => json!(
            DateTime::parse_from_rfc3339(text)
                .expect("an instant")
                .timestamp_micros()
        ),
        Some(LogicalType::Integer) => json!(text.parse::<i64>().expect("an integer")),
        Some(LogicalType::Json) => serde_json::from_str(text).expect("JSON text"),
        _ => Value::String(text.to_owned()),
    }
}

/// The messages the run published, each read as the row a subscriber sees.
fn published_rows(sent: &[Sent]) -> Vec<conformance::NormalizedRow> {
    let mut rows = Vec::new();
    for call in sent.iter().filter(|call| call.url.ends_with(":publish")) {
        let body: Value = serde_json::from_str(&call.body).unwrap();
        for message in body["messages"].as_array().unwrap() {
            let data = base64::engine::general_purpose::STANDARD
                .decode(message["data"].as_str().unwrap())
                .unwrap();
            let payload = normalized_text(PAYLOAD_COLUMN, std::str::from_utf8(&data).unwrap());
            let mut columns = vec![
                ("id".to_owned(), payload["id"].clone()),
                ("name".to_owned(), payload["name"].clone()),
                (PAYLOAD_COLUMN.to_owned(), payload),
            ];
            for column in CONTROL_COLUMNS {
                let text = message["attributes"][column.name]
                    .as_str()
                    .unwrap_or_else(|| panic!("the attribute {} is on the message", column.name));
                columns.push((column.name.to_owned(), normalized_text(column.name, text)));
            }
            rows.push(conformance::normalized(columns));
        }
    }
    rows
}

/// The conformance stream: its declared fields are `id` and `name`, and one record has an
/// undeclared field that the payload keeps.
#[test]
fn conforms_to_output_contract() {
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let _ = runnel_pubsub::destination::register_destination();
    let documents = buffered_run::Documents::new("pubsub-conformance");
    let loaded = documents.load(&format!(
        "type: pubsub\nproject: acme-gcp\ntopic: raw-events\napi_root: https://pubsub.example/v1\naccess_token_secret: env:RUNNEL_TEST_PUBSUB_TOKEN\nbatch_size: 2\nwrite_mode: append\nschema: {}\n",
        conformance::schema()
    ));
    let sent = Arc::new(Mutex::new(Vec::new()));
    let mut http = RunHttp {
        records: conformance::records(),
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
    const START: i64 = 1_780_000_000;
    buffered_run::run(
        &PubSubDestinationRuntime,
        &loaded,
        "run-1",
        "attempt-1",
        START,
        &mut http,
    );
    let rows = published_rows(&sent.lock().unwrap());
    let facts = conformance::RunFacts {
        connection_id: "items-connection".to_owned(),
        run_id: "run-1".to_owned(),
        stream_key: "[null,\"items\"]".to_owned(),
        records: conformance::records(),
        record_offset: 0,
        not_before_micros: at(START).timestamp_micros(),
        not_after_micros: at(START + 1).timestamp_micros(),
    };
    conformance::verify(&facts, &rows).unwrap_or_else(|violation| panic!("{violation}"));
}
