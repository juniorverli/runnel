//! The output contract of the ClickHouse destination, judged by the shared conformance check.
//!
//! A whole run of the destination runs against a stand-in server. The rows judged are the rows the
//! runtime inserts into its staging table: an overwrite exchanges that table with the target, and
//! an append copies its columns by name, so the rows the target holds are these rows.

#[path = "../../../dev/test-fixtures/src/buffered_run.rs"]
mod buffered_run;
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};

use buffered_run::{RunHttp, at};
use chrono::DateTime;
use runnel_clickhouse::run::ClickHouseRuntime;
use runnel_core::output_contract::{CONTROL_COLUMNS, LogicalType, PAYLOAD, conformance};
use serde_json::{Value, json};

/// A staged value read into the normalized value of its column: instants in microseconds, JSON
/// text parsed. ClickHouse receives an instant and a JSON column as text.
fn normalized_value(column: &str, value: &Value) -> Value {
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
            DateTime::parse_from_rfc3339(text)
                .expect("an instant")
                .timestamp_micros()
        ),
        (Some(LogicalType::Json), Value::String(text)) => {
            serde_json::from_str(text).expect("JSON text")
        }
        _ => value.clone(),
    }
}

/// The conformance stream: its declared fields are `id` and `name`, and one record has an
/// undeclared field that the payload keeps.
#[test]
fn conforms_to_output_contract() {
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let _ = runnel_clickhouse::register();
    let documents = buffered_run::Documents::new("clickhouse-conformance");
    let loaded = documents.load(&format!(
        "type: clickhouse\nurl: https://clickhouse.example:8443\ndatabase: db\ntable_prefix: runnel\nuser_secret: env:RUNNEL_TEST_CLICKHOUSE_USER\npassword_secret: env:RUNNEL_TEST_CLICKHOUSE_PASSWORD\nwrite_mode: overwrite\nschema: {}\n",
        conformance::schema()
    ));
    // The staged rows, as the server received them, one object per row.
    let staged: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let state = staged.clone();
    let mut http = RunHttp {
        records: conformance::records(),
        requests: AtomicUsize::new(0),
        sent: Arc::new(Mutex::new(Vec::new())),
        destination: Box::new(move |request| {
            let url = url::Url::parse(&request.url).unwrap();
            let body = String::from_utf8(request.body.clone().unwrap_or_default()).unwrap();
            let statement = url
                .query_pairs()
                .find(|(key, _)| key == "query")
                .map_or_else(|| body.clone(), |(_, value)| value.into_owned());
            let answer = if statement.starts_with("INSERT INTO `db`.`runnel_stg_") {
                state
                    .lock()
                    .unwrap()
                    .extend(body.lines().map(|line| serde_json::from_str(line).unwrap()));
                String::new()
            } else if statement.starts_with("SELECT count() FROM `db`.`runnel_stg_") {
                format!("{}\n", state.lock().unwrap().len())
            } else if statement.contains("uniqExact(run_id)")
                || statement.starts_with("SELECT count() FROM `db`.`runnel_control`")
                || statement.starts_with("SELECT count() FROM (SELECT run_id")
            {
                // No run of the stream was published before this one and no rival holds the lease.
                "0\n".to_owned()
            } else {
                String::new()
            };
            (200, answer.into_bytes())
        }),
    };
    const START: i64 = 1_780_000_000;
    buffered_run::run(
        &ClickHouseRuntime,
        &loaded,
        "run-1",
        "attempt-1",
        START,
        &mut http,
    );
    let rows: Vec<conformance::NormalizedRow> = staged
        .lock()
        .unwrap()
        .iter()
        .map(|object| {
            let columns = object
                .as_object()
                .expect("a staged row is an object")
                .iter()
                .map(|(column, value)| (column.clone(), normalized_value(column, value)));
            conformance::normalized(columns)
        })
        .collect();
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
