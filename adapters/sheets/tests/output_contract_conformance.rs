//! The output contract of the Google Sheets destination, judged by the shared conformance check.
//!
//! A whole run writes the conformance records into a stand-in service. The rows are the cells the
//! run sent in its batch update, read back by the names of the header row, so the check judges what
//! the runtime emits and not a function that encodes one row.

#[path = "../../../dev/test-fixtures/src/buffered_run.rs"]
mod buffered_run;
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};

use buffered_run::{RunHttp, Sent, at};
use chrono::DateTime;
use runnel_core::execution::HttpMethod;
use runnel_core::output_contract::{CONTROL_COLUMNS, LogicalType, PAYLOAD, conformance};
use runnel_sheets::destination::SheetsDestinationRuntime;
use serde_json::{Value, json};

/// The value a cell holds, read into the normalized value of its column: instants in
/// microseconds, JSON columns parsed. Sheets keeps an instant and a JSON text as text.
fn normalized_cell(column: &str, value: Value) -> Value {
    let logical = if column == PAYLOAD.name {
        Some(LogicalType::Json)
    } else {
        CONTROL_COLUMNS
            .iter()
            .find(|control| control.name == column)
            .map(|control| control.logical_type)
    };
    match (logical, value) {
        (Some(LogicalType::Timestamp), Value::String(text)) => json!(
            DateTime::parse_from_rfc3339(&text)
                .expect("an instant")
                .timestamp_micros()
        ),
        (Some(LogicalType::Json), Value::String(text)) => {
            serde_json::from_str(&text).expect("JSON text")
        }
        (_, value) => value,
    }
}

/// The rows the run wrote into the tab: the header row names the columns, and each following row
/// holds one value per column.
fn written_rows(sent: &[Sent]) -> Vec<conformance::NormalizedRow> {
    let batch = sent
        .iter()
        .find(|call| call.url.ends_with(":batchUpdate"))
        .expect("the tab was written");
    let body: Value = serde_json::from_str(&batch.body).unwrap();
    let rows = body["requests"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|request| request["updateCells"]["rows"].as_array())
        .expect("one updateCells request");
    let cell = |entry: &Value| {
        let value = &entry["userEnteredValue"];
        value
            .get("stringValue")
            .or_else(|| value.get("numberValue"))
            .cloned()
            .unwrap_or(Value::Null)
    };
    let names: Vec<String> = rows[0]["values"]
        .as_array()
        .unwrap()
        .iter()
        .map(|header| cell(header).as_str().expect("a column name").to_owned())
        .collect();
    rows.iter()
        .skip(1)
        .map(|row| {
            let values = row["values"].as_array().unwrap();
            assert_eq!(values.len(), names.len(), "a row has one cell per column");
            conformance::normalized(
                names
                    .iter()
                    .zip(values)
                    .map(|(name, value)| (name.clone(), normalized_cell(name, cell(value)))),
            )
        })
        .collect()
}

/// The conformance stream: its declared fields are `id` and `name`, and one record has an
/// undeclared field that the payload keeps.
#[test]
fn conforms_to_output_contract() {
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let _ = runnel_sheets::destination::register_destination();
    let documents = buffered_run::Documents::new("sheets-conformance");
    let loaded = documents.load(&format!(
        "type: sheets\nspreadsheet_id: sheet_1\napi_root: https://sheets.example/v4\naccess_token_secret: env:RUNNEL_TEST_SHEETS_TOKEN\nwrite_mode: overwrite\nschema: {}\n",
        conformance::schema()
    ));
    let sent = Arc::new(Mutex::new(Vec::new()));
    let mut http = RunHttp {
        records: conformance::records(),
        requests: AtomicUsize::new(0),
        sent: sent.clone(),
        destination: Box::new(|request| {
            let body = if request.method == HttpMethod::Get {
                json!({ "sheets": [] })
            } else {
                json!({})
            };
            (200, body.to_string().into_bytes())
        }),
    };
    const START: i64 = 1_780_000_000;
    buffered_run::run(
        &SheetsDestinationRuntime,
        &loaded,
        "run-1",
        "attempt-1",
        START,
        &mut http,
    );
    let rows = written_rows(&sent.lock().unwrap());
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
