//! The output contract of the devnull destination, judged by the shared conformance check.
//!
//! Devnull writes no rows: its runtime derives the contract values of each record and discards the
//! record. The check therefore judges the values the runtime's sink derives for the conformance
//! records, one record at a time, each read into the columns a destination would store.

use std::collections::BTreeMap;

use chrono::{DateTime, Duration, Utc};
use runnel_core::execution::RecordSink;
use runnel_core::output_contract::{
    ControlValues, EXTRACTED_AT_COLUMN, GENERATION_ID_COLUMN, LOADED_AT_COLUMN, META_COLUMN,
    PAYLOAD_COLUMN, RAW_ID_COLUMN, RunLoad, conformance,
};
use runnel_destinations::devnull::DevNullSink;
use serde_json::{Value, json};

const CONNECTION: &str = "conn-devnull";
const RUN: &str = "run-1";
const STREAM_KEY: &str = "[null,\"items\"]";

fn instant(text: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(text)
        .unwrap()
        .with_timezone(&Utc)
}

/// The sink of a run as the runtime builds it: the load begins five seconds after the extraction.
fn sink(started: DateTime<Utc>) -> DevNullSink {
    DevNullSink {
        load: RunLoad::new(
            CONNECTION,
            RUN,
            "attempt-1",
            started,
            started + Duration::seconds(5),
        ),
        stream_keys: BTreeMap::from([(0, STREAM_KEY.into())]),
        logging: false,
        records_by_stream: BTreeMap::new(),
        bytes_processed: 0,
        last_control_values: None,
    }
}

/// The row a destination would store for `record`, from the values derived for it. The payload and
/// the metadata are JSON, and the instants are microseconds since the epoch.
fn stored_row(record: &Value, derived: &ControlValues) -> conformance::NormalizedRow {
    conformance::normalized([
        (
            "id".to_owned(),
            record.get("id").cloned().unwrap_or(Value::Null),
        ),
        (
            "name".to_owned(),
            record.get("name").cloned().unwrap_or(Value::Null),
        ),
        (
            PAYLOAD_COLUMN.to_owned(),
            serde_json::from_str(&derived.payload).unwrap(),
        ),
        (RAW_ID_COLUMN.to_owned(), json!(derived.raw_id.to_string())),
        (
            EXTRACTED_AT_COLUMN.to_owned(),
            json!(derived.extracted_at.timestamp_micros()),
        ),
        (
            LOADED_AT_COLUMN.to_owned(),
            json!(derived.loaded_at.timestamp_micros()),
        ),
        (
            GENERATION_ID_COLUMN.to_owned(),
            json!(derived.generation_id),
        ),
        (
            META_COLUMN.to_owned(),
            serde_json::from_str(&derived.meta).unwrap(),
        ),
    ])
}

#[test]
fn conforms_to_output_contract() {
    let started = instant("2026-06-01T00:00:00Z");
    let records = conformance::records();
    let mut sink = sink(started);
    let mut rows = Vec::new();
    for record in &records {
        sink.page(0, std::slice::from_ref(record))
            .expect("the devnull sink derives the row");
        let derived = sink
            .last_control_values
            .clone()
            .expect("the sink keeps the values of the row it derived");
        rows.push(stored_row(record, &derived));
    }
    let facts = conformance::RunFacts {
        connection_id: CONNECTION.to_owned(),
        run_id: RUN.to_owned(),
        stream_key: STREAM_KEY.to_owned(),
        records,
        record_offset: 0,
        not_before_micros: started.timestamp_micros(),
        not_after_micros: (started + Duration::seconds(5)).timestamp_micros(),
    };
    conformance::verify(&facts, &rows).unwrap_or_else(|violation| panic!("{violation}"));
}
