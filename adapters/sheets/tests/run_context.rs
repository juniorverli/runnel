//! A whole run of the Google Sheets destination against a stand-in service, to prove that the rows
//! it writes carry the context of the run: the generation, the load instant and the offset of each
//! row in the extraction.

#[path = "../../../dev/test-fixtures/src/buffered_run.rs"]
mod buffered_run;
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};

use buffered_run::{RunHttp, Sent, at, properties, raw_id, records, run};
use runnel_core::execution::HttpMethod;
use runnel_sheets::destination::SheetsDestinationRuntime;
use serde_json::{Value, json};

/// The rows the run wrote into the tab, as cells: the declared columns, the payload and the
/// control columns, in the order of the header.
fn written_rows(sent: &[Sent]) -> Vec<Vec<Value>> {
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
    rows.iter()
        .skip(1)
        .map(|row| {
            row["values"]
                .as_array()
                .unwrap()
                .iter()
                .map(|cell| {
                    let value = &cell["userEnteredValue"];
                    value
                        .get("stringValue")
                        .or_else(|| value.get("numberValue"))
                        .cloned()
                        .unwrap_or(Value::Null)
                })
                .collect()
        })
        .collect()
}

fn run_once(
    loaded: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    attempt_id: &str,
    start: i64,
    ids: &[i64],
) -> Vec<Vec<Value>> {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let mut http = RunHttp {
        records: records(ids),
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
    run(
        &SheetsDestinationRuntime,
        loaded,
        run_id,
        attempt_id,
        start,
        &mut http,
    );
    let calls = sent.lock().unwrap().clone();
    written_rows(&calls)
}

/// Each run takes the generation of its start instant, a load instant the run read after its
/// start, and the offset of each row in the extraction.
#[test]
fn the_rows_of_two_runs_carry_the_context_of_their_run() {
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let _ = runnel_sheets::destination::register_destination();
    let documents = buffered_run::Documents::new("sheets");
    let loaded = documents.load(&format!(
        "type: sheets\nspreadsheet_id: sheet_1\napi_root: https://sheets.example/v4\naccess_token_secret: env:RUNNEL_TEST_SHEETS_TOKEN\nwrite_mode: overwrite\nschema: {}\n",
        json!({"type": "object", "properties": properties()})
    ));
    const FIRST: i64 = 1_780_000_000;
    const SECOND: i64 = 1_780_000_600;
    let first = run_once(&loaded, "run-1", "attempt-1", FIRST, &[1, 2, 3]);
    let second = run_once(&loaded, "run-2", "attempt-2", SECOND, &[4]);
    assert_eq!((first.len(), second.len()), (3, 1));

    // Columns: id, name, payload, raw id, extracted at, loaded at, generation, metadata.
    for (rows, run_id, start) in [(&first, "run-1", FIRST), (&second, "run-2", SECOND)] {
        for (offset, row) in rows.iter().enumerate() {
            assert_eq!(
                row[3],
                json!(raw_id(run_id, offset)),
                "{run_id} row {offset}"
            );
            assert_eq!(
                row[4],
                json!(at(start).to_rfc3339_opts(chrono::SecondsFormat::Millis, true)),
                "the extraction instant is the start of the run"
            );
            assert_eq!(
                row[5],
                json!(at(start + 1).to_rfc3339_opts(chrono::SecondsFormat::Millis, true)),
                "the load instant is the clock's reading when the load began"
            );
            assert_eq!(
                row[6].as_i64().map(|generation| generation >> 20),
                Some(start * 1000),
                "the high bits of the generation are the start in milliseconds"
            );
        }
    }
    assert_ne!(first[0][3], first[1][3], "offsets change the id");
    assert_ne!(first[0][3], second[0][3]);
    assert_ne!(first[0][6], second[0][6], "two runs, two generations");
}

/// A tab has no typed columns: the run does not compare the schema of its stream with the
/// committed one, so no drift decision stands in front of the tab's own header rule, and no
/// policy can be set for it.
#[test]
fn a_tab_is_not_compared_for_schema_drift() {
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let _ = runnel_sheets::destination::register_destination();
    let documents = buffered_run::Documents::new("sheets-drift");
    let loaded = documents.load(&format!(
        "type: sheets\nspreadsheet_id: sheet_1\napi_root: https://sheets.example/v4\naccess_token_secret: env:RUNNEL_TEST_SHEETS_TOKEN\nwrite_mode: overwrite\nschema: {}\n",
        json!({"type": "object", "properties": properties()})
    ));
    assert!(!loaded.plan.schema_drift_checked());
}
