//! The output contract of the Kafka destination, judged by the shared conformance check.
//!
//! A whole run produces the conformance records to a recording stand-in for the brokers. A message
//! is the row: its value is the JSON row of the contract, with the control columns and the whole
//! record, as a consumer reads it. A message has no typed columns, so the declared fields are read
//! from the payload.

#[path = "../../../dev/test-fixtures/src/buffered_run.rs"]
mod buffered_run;
#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};

use buffered_run::{RunHttp, at};
use chrono::DateTime;
use runnel_core::output_contract::{
    CONTROL_COLUMNS, LogicalType, PAYLOAD, PAYLOAD_COLUMN, conformance,
};
use runnel_kafka::{
    KafkaDestinationConfig, KafkaDestinationRuntime, OutgoingMessage, ProduceFailure, TopicProducer,
};
use serde_json::{Value, json};

/// Keeps every message it is given, in the order it is given them.
struct Recording {
    sent: Arc<Mutex<Vec<OutgoingMessage>>>,
}

impl TopicProducer for Recording {
    fn partitions(&mut self, _: &str) -> Result<Vec<i32>, ProduceFailure> {
        Ok(vec![0, 1, 2])
    }

    fn send(&mut self, _: &str, _: i32, batch: &[&OutgoingMessage]) -> Result<(), ProduceFailure> {
        self.sent
            .lock()
            .unwrap()
            .extend(batch.iter().map(|message| (*message).clone()));
        Ok(())
    }
}

/// A value of a column, read into the normalized value of the column: instants in microseconds.
fn normalized_value(column: &str, value: &Value) -> Value {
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
            DateTime::parse_from_rfc3339(value.as_str().expect("an instant as text"))
                .expect("an instant")
                .timestamp_micros()
        ),
        _ => value.clone(),
    }
}

/// The messages the run produced, each read as the row a consumer sees.
fn produced_rows(sent: &[OutgoingMessage]) -> Vec<conformance::NormalizedRow> {
    let mut rows = Vec::new();
    for message in sent {
        let row: Value = serde_json::from_slice(&message.value).expect("the value is JSON");
        let payload = row[PAYLOAD_COLUMN].clone();
        let mut columns = vec![
            ("id".to_owned(), payload["id"].clone()),
            ("name".to_owned(), payload["name"].clone()),
            (PAYLOAD_COLUMN.to_owned(), payload.clone()),
        ];
        for column in CONTROL_COLUMNS {
            let value = row
                .get(column.name)
                .unwrap_or_else(|| panic!("the column {} is in the row", column.name));
            columns.push((column.name.to_owned(), normalized_value(column.name, value)));
        }
        rows.push(conformance::normalized(columns));
        // The key is the primary key of the stream, `id`, as its JSON text.
        let expected_key = payload["id"].as_i64().map(|id| id.to_string().into_bytes());
        assert_eq!(message.key, expected_key, "the key of {payload}");
    }
    rows
}

/// The conformance stream: its declared fields are `id` and `name`, and one record has an
/// undeclared field that the payload keeps.
#[test]
fn conforms_to_output_contract() {
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let _ = runnel_kafka::register_destination();
    let documents = buffered_run::Documents::new("kafka-conformance");
    let loaded = documents.load(&format!(
        "type: kafka\nbootstrap_servers: [\"broker.example:9092\"]\ntopic: raw-events\nbatch_max_records: 2\nwrite_mode: append\nschema: {}\n",
        conformance::schema()
    ));
    let sent = Arc::new(Mutex::new(Vec::new()));
    let recorded = sent.clone();
    let runtime = KafkaDestinationRuntime::with_producer_factory(Arc::new(
        move |_: &KafkaDestinationConfig,
              _: Option<&str>|
              -> Result<Box<dyn TopicProducer>, ProduceFailure> {
            Ok(Box::new(Recording {
                sent: recorded.clone(),
            }))
        },
    ));
    let mut http = RunHttp {
        records: conformance::records(),
        requests: AtomicUsize::new(0),
        sent: Arc::new(Mutex::new(Vec::new())),
        destination: Box::new(|_| panic!("the destination sent an HTTP request")),
    };
    const START: i64 = 1_780_000_000;
    buffered_run::run(&runtime, &loaded, "run-1", "attempt-1", START, &mut http);
    let rows = produced_rows(&sent.lock().unwrap());
    let facts = conformance::RunFacts {
        pipeline_id: "items-pipeline".to_owned(),
        run_id: "run-1".to_owned(),
        stream_key: "[null,\"items\"]".to_owned(),
        records: conformance::records(),
        record_offset: 0,
        not_before_micros: at(START).timestamp_micros(),
        not_after_micros: at(START + 1).timestamp_micros(),
    };
    conformance::verify(&facts, &rows).unwrap_or_else(|violation| panic!("{violation}"));
}
