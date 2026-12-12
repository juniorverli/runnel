//! The output contract of the Amazon Redshift destination, for one encoded row. The conformance
//! check of a whole run, and the live check against a Serverless workgroup, are in `runs.rs`.

use chrono::DateTime;
use runnel_core::mapping::RecordContext;
use runnel_core::output_contract::{CONTROL_COLUMNS, PAYLOAD_COLUMN};
use runnel_redshift::{encode_redshift_row, project_columns};
use serde_json::{Value, json};

fn schema() -> Value {
    json!({
        "type": "object",
        "properties": {"event": {"type": "string"}, "id": {"type": "integer"}}
    })
}

#[test]
fn the_encoded_row_has_the_contract_columns_in_order() {
    // The typed columns of the schema come first, then the payload and the control columns, in
    // the order and under the names of the contract.
    let columns = project_columns(&schema()).unwrap();
    let names: Vec<&str> = columns.iter().map(|column| column.name.as_str()).collect();
    let mut expected = vec!["event", "id", PAYLOAD_COLUMN];
    expected.extend(CONTROL_COLUMNS.iter().map(|column| column.name));
    assert_eq!(names, expected);

    // A context as the run reserves it: its own generation, an attempt of its own, and a load
    // instant later than the extraction instant. Nothing here is the fixed value of a default.
    let extracted_at = DateTime::parse_from_rfc3339("2026-06-01T00:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let loaded_at = DateTime::parse_from_rfc3339("2026-06-01T00:00:05Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let context = RecordContext {
        connection_id: "conn-rs".to_owned(),
        stream_key: "[null,\"events\"]".to_owned(),
        record_offset: 0,
        generation_id: 7,
        extracted_at,
        loaded_at,
        run_id: "run-1".to_owned(),
        attempt_id: "attempt-3".to_owned(),
    };
    let record = json!({"id": 99, "event": "signup", "extra": [1, 2]});
    let encode_at = |record_index: usize| {
        encode_redshift_row(&columns, &record, &context, 0, record_index).expect("encode row")
    };
    let encode = || encode_at(0);
    let (row, control) = encode();
    // The payload is the whole record, undeclared fields included, and the derived values are
    // the ones of the shared contract module. A retry writes the same row.
    assert_eq!(
        control.payload,
        "{\"event\":\"signup\",\"extra\":[1,2],\"id\":99}"
    );
    assert_eq!(
        row,
        format!(
            "('signup', 99, '{}', '{}', \
             CAST('2026-06-01T00:00:00.000000Z' AS TIMESTAMPTZ), \
             CAST('2026-06-01T00:00:05.000000Z' AS TIMESTAMPTZ), 7, '{}')",
            control.payload, control.raw_id, control.meta
        )
    );
    assert_eq!(encode().0, row);
    // The position of the row is part of its identity, and the load instant is not the
    // extraction instant.
    assert_ne!(encode_at(1).1.raw_id, control.raw_id);
    assert_eq!(control.generation_id, Some(7));
    assert_ne!(control.loaded_at, control.extracted_at);
}
