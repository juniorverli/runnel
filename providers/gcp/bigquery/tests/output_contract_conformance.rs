//! The rows the BigQuery destination stages, read back by name, pass
//! `runnel_core::output_contract::conformance::verify`, and a retried attempt of a run stages the
//! raw ids of one that was not retried. The test runs offline: it judges the REST rows the sink
//! hands to the load job, which are what the table holds.
use chrono::NaiveDateTime;
use runnel_bigquery::bigquery_planner::{OutputMetadata, map_output_record};
use runnel_core::{
    mapping::RecordContext,
    output_contract::{
        PAYLOAD_COLUMN,
        conformance::{self, NormalizedRow, RunFacts},
    },
};
use serde_json::{Value, json};

/// The staged REST rows of the conformance records under `context`.
fn staged(context: &RecordContext) -> Vec<Value> {
    let schema = conformance::schema();
    conformance::records()
        .iter()
        .enumerate()
        .map(|(ordinal, record)| {
            let metadata = OutputMetadata::from_context(context, &context.stream_key, ordinal)
                .expect("the conformance context is valid");
            map_output_record(&schema, record, &metadata, &[]).unwrap()
        })
        .collect()
}

/// One staged row in no destination's native types: `INT64` strings as numbers, `TIMESTAMP`
/// strings as microseconds since the epoch, the payload text parsed.
fn normalized(row: &Value) -> NormalizedRow {
    let columns = row.as_object().unwrap().iter().map(|(name, value)| {
        let value = match (name.as_str(), value) {
            (PAYLOAD_COLUMN, Value::String(text)) => serde_json::from_str(text).unwrap(),
            ("id" | "_runnel_generation_id", Value::String(text)) => {
                json!(text.parse::<i64>().unwrap())
            }
            (name, Value::String(text)) if name.ends_with("_at") => json!(
                NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f")
                    .unwrap()
                    .and_utc()
                    .timestamp_micros()
            ),
            _ => value.clone(),
        };
        (name.clone(), value)
    });
    conformance::normalized(columns)
}

fn facts(context: &RecordContext) -> RunFacts {
    let micros = context.extracted_at.timestamp_micros();
    RunFacts {
        connection_id: context.connection_id.clone(),
        run_id: context.run_id.clone(),
        stream_key: context.stream_key.clone(),
        records: conformance::records(),
        record_offset: 0,
        not_before_micros: micros,
        not_after_micros: micros,
    }
}

fn raw_ids(rows: &[Value]) -> Vec<Value> {
    rows.iter()
        .map(|row| row["_runnel_raw_id"].clone())
        .collect()
}

#[test]
fn conforms_to_output_contract() {
    let context = conformance::context();
    let rows: Vec<NormalizedRow> = staged(&context).iter().map(normalized).collect();
    conformance::verify(&facts(&context), &rows).unwrap_or_else(|violation| panic!("{violation}"));
}

#[test]
fn a_retried_attempt_stages_the_raw_ids_of_a_run_that_was_not_retried() {
    let first = conformance::context();
    let retry = RecordContext {
        attempt_id: "conformance-attempt-2".to_owned(),
        ..first.clone()
    };
    let (clean, retried) = (staged(&first), staged(&retry));
    assert_eq!(raw_ids(&clean), raw_ids(&retried));
    let rows: Vec<NormalizedRow> = retried.iter().map(normalized).collect();
    conformance::verify(&facts(&retry), &rows).unwrap_or_else(|violation| panic!("{violation}"));
}
