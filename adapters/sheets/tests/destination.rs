use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use chrono::DateTime;
use runnel_core::commit::WriteMode;
use runnel_core::destinations::StreamSelection;
use runnel_core::execution::{ExecutionError, HttpMethod, HttpPort, HttpRequest, HttpResponse};
use runnel_core::mapping::RecordContext;
use runnel_core::output_contract::{
    CONTROL_COLUMNS, PAYLOAD_COLUMN, RETIRED_PAYLOAD_COLUMN, RunLoad,
};
use runnel_sheets::destination::{
    MAX_REQUEST_BYTES, MAX_ROWS_PER_REQUEST, SheetsDestinationConfig, SheetsWriteError, TabWrite,
    encode_sheet_row, publish_tabs, rename_header_cells, sheet_headers, tab_name_for_stream,
};
use serde_json::{Value, json};

/// Scripted answers by call order, and every request received: method, URL and JSON body.
#[derive(Default)]
struct RecordingHttp {
    answers: VecDeque<(u16, Value)>,
    calls: Vec<(HttpMethod, String, Value)>,
}

impl RecordingHttp {
    fn answering(answers: Vec<Value>) -> Self {
        Self {
            answers: answers.into_iter().map(|body| (200, body)).collect(),
            calls: Vec::new(),
        }
    }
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
        self.calls.push((request.method, request.url.clone(), body));
        let (status, body) = self.answers.pop_front().ok_or(ExecutionError::Http)?;
        Ok(HttpResponse {
            status,
            headers: BTreeMap::new(),
            body: body.to_string().into_bytes(),
        })
    }
}

const ROOT: &str = "http://127.0.0.1:9001/v4/spreadsheets/sheet_12345";

fn config(mode: WriteMode) -> SheetsDestinationConfig {
    SheetsDestinationConfig {
        spreadsheet_id: "sheet_12345".into(),
        sheet_prefix: String::new(),
        api_root: "http://127.0.0.1:9001/v4".into(),
        access_token_secret: None,
        control: None,
        mode,
        schema: None,
    }
}

fn headers() -> Vec<String> {
    vec!["id".into(), PAYLOAD_COLUMN.to_owned()]
}

/// A spreadsheet with one tab `users` (id 7) of `rows` by `columns` cells.
fn one_tab(rows: u64, columns: u64) -> Value {
    json!({ "sheets": [{ "properties": {
        "sheetId": 7,
        "title": "users",
        "gridProperties": { "rowCount": rows, "columnCount": columns },
    }}]})
}

#[test]
fn the_encoded_row_has_the_contract_columns_in_header_order() {
    let schema = json!({
        "type": "object",
        "properties": {
            "id": { "type": "integer" },
            "name": { "type": "string" }
        }
    });
    let headers = sheet_headers(Some(&schema));
    assert_eq!(headers.len(), 2 + 1 + CONTROL_COLUMNS.len());
    assert_eq!(headers[2], PAYLOAD_COLUMN);
    for (idx, col) in CONTROL_COLUMNS.iter().enumerate() {
        assert_eq!(headers[3 + idx], col.name);
    }

    let data_cols = vec!["id".to_owned(), "name".to_owned()];
    let load = load("run-1", "attempt-1", "2026-06-01T00:00:00Z");
    let (row, ctrl) = encode_sheet_row(
        &json!({"id": 7, "name": "Alice"}),
        &data_cols,
        &context(&load),
        0,
        0,
    )
    .expect("encode row");
    assert_eq!(row.len(), headers.len());
    assert_eq!(row[0], json!(7));
    assert_eq!(row[1], json!("Alice"));
    assert_eq!(row[2], json!(ctrl.payload));
    assert_eq!(row[3], json!(ctrl.raw_id.to_string()));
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
        "conn-sheets",
        run_id,
        attempt_id,
        started,
        started + chrono::Duration::seconds(5),
    )
}

fn context(load: &RunLoad) -> RecordContext {
    load.start_context("[null,\"users\"]")
}

fn encode(load: &RunLoad, offset: usize) -> Vec<Value> {
    encode_sheet_row(
        &json!({"id": offset, "name": "n"}),
        &["id".to_owned(), "name".to_owned()],
        &context(load),
        0,
        offset,
    )
    .expect("encode row")
    .0
}

/// Two runs of the destination, which keeps no state of the stream, get the generation of their
/// start instant: the second run's is higher, and neither is the constant of a default.
#[test]
fn two_runs_carry_different_generations() {
    let first = load("run-1", "attempt-1", "2026-06-01T00:00:00Z");
    let second = load("run-2", "attempt-2", "2026-06-01T00:10:00.250Z");
    let generation = |load: &RunLoad| encode(load, 0)[6].as_i64().expect("an integer cell");
    assert!(
        generation(&first) > 1,
        "the generation is not the constant 1"
    );
    assert_eq!(
        (generation(&second) >> 20) - (generation(&first) >> 20),
        600_250
    );
    let same_ms = load("run-3", "attempt-1", "2026-06-01T00:00:00Z");
    assert_ne!(
        generation(&first),
        generation(&same_ms),
        "two runs in one millisecond differ"
    );
    assert_eq!(generation(&first), first.start_generation());
}

/// The record's position in the extraction is its offset: it moves the id of each row, and the id
/// is the one the shared derivation gives for that position.
#[test]
fn the_offset_of_a_row_within_the_run_increases_and_is_part_of_its_identity() {
    let load = load("run-1", "attempt-1", "2026-06-01T00:00:00Z");
    let ids: Vec<Value> = (0..3)
        .map(|offset| encode(&load, offset)[3].clone())
        .collect();
    assert_eq!(
        ids.iter()
            .map(Value::to_string)
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        3,
        "each offset has its own id"
    );
    let (_, ctrl) = encode_sheet_row(
        &json!({"id": 2, "name": "n"}),
        &["id".to_owned(), "name".to_owned()],
        &context(&load),
        0,
        2,
    )
    .unwrap();
    assert_eq!(ids[2], json!(ctrl.raw_id.to_string()));
}

/// `_runnel_loaded_at` is the load instant of the run, not a copy of `_runnel_extracted_at`, and
/// a clock that stepped back never puts the load before the extraction.
#[test]
fn the_load_instant_is_not_the_extraction_instant() {
    let load = load("run-1", "attempt-7", "2026-06-01T00:00:00Z");
    assert_eq!(context(&load).attempt_id, "attempt-7");
    let row = encode(&load, 0);
    assert_eq!(row[4], json!("2026-06-01T00:00:00.000Z"));
    assert_eq!(row[5], json!("2026-06-01T00:00:05.000Z"));
    let stepped = RunLoad::new(
        "conn-sheets",
        "run-1",
        "attempt-1",
        instant("2026-06-01T00:00:00Z"),
        instant("2026-05-31T23:59:00Z"),
    );
    assert_eq!(stepped.loaded_at(), instant("2026-06-01T00:00:00Z"));
}

#[test]
fn overwrite_replaces_every_tab_in_one_batch_update_that_clears_the_retired_range() {
    let mut http = RecordingHttp::answering(vec![one_tab(1, 1), json!({})]);
    let users = vec![vec![json!(1), json!("{\"id\":1}")]];
    let orders = vec![vec![json!(2), json!("")]];
    let tabs = [
        TabWrite {
            tab_name: "users".into(),
            rows: &users,
        },
        TabWrite {
            tab_name: "sales.orders".into(),
            rows: &orders,
        },
    ];
    publish_tabs(
        &mut http,
        &config(WriteMode::Overwrite),
        "ya29.tok",
        &headers(),
        &tabs,
        65_536,
    )
    .expect("overwrite");
    // One read of the tab list, then one request that carries the whole replacement.
    assert_eq!(http.calls.len(), 2);
    assert_eq!(
        (http.calls[0].0, http.calls[0].1.as_str()),
        (
            HttpMethod::Get,
            format!("{ROOT}?fields=sheets.properties").as_str()
        )
    );
    assert_eq!(
        (http.calls[1].0, http.calls[1].1.as_str()),
        (HttpMethod::Post, format!("{ROOT}:batchUpdate").as_str())
    );
    let header = json!({ "values": [
        { "userEnteredValue": { "stringValue": "id" } },
        { "userEnteredValue": { "stringValue": PAYLOAD_COLUMN } },
    ]});
    assert_eq!(
        http.calls[1].2,
        json!({ "requests": [
            { "appendDimension": { "sheetId": 7, "dimension": "ROWS", "length": 1 } },
            { "appendDimension": { "sheetId": 7, "dimension": "COLUMNS", "length": 1 } },
            // The range is the whole tab, so every cell the rows do not cover is cleared.
            { "updateCells": {
                "range": { "sheetId": 7 },
                "rows": [header, { "values": [
                    { "userEnteredValue": { "numberValue": 1 } },
                    { "userEnteredValue": { "stringValue": "{\"id\":1}" } },
                ]}],
                "fields": "userEnteredValue",
            }},
            { "addSheet": { "properties": {
                "sheetId": 9,
                "title": "sales.orders",
                "gridProperties": { "rowCount": 2, "columnCount": 2 },
            }}},
            { "updateCells": {
                "range": { "sheetId": 9 },
                "rows": [header, { "values": [
                    { "userEnteredValue": { "numberValue": 2 } },
                    {},
                ]}],
                "fields": "userEnteredValue",
            }},
        ]})
    );
}

#[test]
fn overwrite_with_an_empty_stream_sends_nothing() {
    let mut http = RecordingHttp::answering(vec![one_tab(10, 10), json!({})]);
    let users = vec![vec![json!(1), json!("{\"id\":1}")]];
    let tabs = [
        TabWrite {
            tab_name: "users".into(),
            rows: &users,
        },
        TabWrite {
            tab_name: "orders".into(),
            rows: &[],
        },
    ];
    assert_eq!(
        publish_tabs(
            &mut http,
            &config(WriteMode::Overwrite),
            "ya29.tok",
            &headers(),
            &tabs,
            65_536,
        ),
        Err(SheetsWriteError::EmptyOverwrite)
    );
    assert!(http.calls.is_empty());
    assert_eq!(
        SheetsWriteError::EmptyOverwrite.safe_code(),
        "empty_overwrite_rejected"
    );
}

#[test]
fn append_checks_the_header_before_it_appends() {
    let rows = vec![vec![json!(1), json!("{\"id\":1}")]];
    let tabs = [TabWrite {
        tab_name: "users".into(),
        rows: &rows,
    }];
    let mut http = RecordingHttp::answering(vec![
        one_tab(10, 10),
        json!({ "values": [["id", PAYLOAD_COLUMN]] }),
        json!({}),
    ]);
    publish_tabs(
        &mut http,
        &config(WriteMode::Append),
        "ya29.tok",
        &headers(),
        &tabs,
        65_536,
    )
    .expect("append");
    let seen: Vec<(HttpMethod, &str)> = http
        .calls
        .iter()
        .map(|call| (call.0, call.1.as_str()))
        .collect();
    assert_eq!(
        seen,
        vec![
            (HttpMethod::Get, format!("{ROOT}?fields=sheets.properties").as_str()),
            (HttpMethod::Get, format!("{ROOT}/values/%27users%27!1:1").as_str()),
            (
                HttpMethod::Post,
                format!(
                    "{ROOT}/values/%27users%27!A1:append?valueInputOption=RAW&insertDataOption=INSERT_ROWS"
                )
                .as_str()
            ),
        ]
    );
    assert_eq!(http.calls[2].2, json!({ "values": rows }));

    // A first row in another order is another layout: nothing is written.
    let mut http = RecordingHttp::answering(vec![
        one_tab(10, 10),
        json!({ "values": [[PAYLOAD_COLUMN, "id"]] }),
        json!({}),
    ]);
    assert_eq!(
        publish_tabs(
            &mut http,
            &config(WriteMode::Append),
            "ya29.tok",
            &headers(),
            &tabs,
            65_536,
        ),
        Err(SheetsWriteError::LayoutMismatch)
    );
    assert!(http.calls.iter().all(|call| call.0 == HttpMethod::Get));

    // No first row, and values further down: not an empty target either.
    let mut http = RecordingHttp::answering(vec![
        one_tab(10, 10),
        json!({}),
        json!({ "values": [[], ["stale"]] }),
        json!({}),
    ]);
    assert_eq!(
        publish_tabs(
            &mut http,
            &config(WriteMode::Append),
            "ya29.tok",
            &headers(),
            &tabs,
            65_536,
        ),
        Err(SheetsWriteError::LayoutMismatch)
    );
    assert!(http.calls.iter().all(|call| call.0 == HttpMethod::Get));
}

#[test]
fn append_initialises_the_header_of_a_new_or_empty_tab() {
    let rows = vec![vec![json!(1), json!("{\"id\":1}")]];
    let update = |sheet_id: i64| {
        json!({ "updateCells": {
            "range": { "sheetId": sheet_id },
            "rows": [
                { "values": [
                    { "userEnteredValue": { "stringValue": "id" } },
                    { "userEnteredValue": { "stringValue": PAYLOAD_COLUMN } },
                ]},
                { "values": [
                    { "userEnteredValue": { "numberValue": 1 } },
                    { "userEnteredValue": { "stringValue": "{\"id\":1}" } },
                ]},
            ],
            "fields": "userEnteredValue",
        }})
    };
    // The tab does not exist: it is created with its header and rows in one request.
    let mut http = RecordingHttp::answering(vec![one_tab(10, 10), json!({})]);
    let tabs = [TabWrite {
        tab_name: "it's new".into(),
        rows: &rows,
    }];
    publish_tabs(
        &mut http,
        &config(WriteMode::Append),
        "ya29.tok",
        &headers(),
        &tabs,
        65_536,
    )
    .expect("append to a new tab");
    assert_eq!(http.calls.len(), 2);
    assert_eq!(http.calls[1].1, format!("{ROOT}:batchUpdate"));
    assert_eq!(
        http.calls[1].2,
        json!({ "requests": [
            { "addSheet": { "properties": {
                "sheetId": 8,
                "title": "it's new",
                "gridProperties": { "rowCount": 2, "columnCount": 2 },
            }}},
            update(8),
        ]})
    );

    // The tab exists and holds no value: the header is written with the rows.
    let mut http = RecordingHttp::answering(vec![one_tab(10, 10), json!({}), json!({}), json!({})]);
    let tabs = [TabWrite {
        tab_name: "Users".into(),
        rows: &rows,
    }];
    publish_tabs(
        &mut http,
        &config(WriteMode::Append),
        "ya29.tok",
        &headers(),
        &tabs,
        65_536,
    )
    .expect("append to an empty tab");
    assert_eq!(http.calls.len(), 4);
    assert_eq!(http.calls[2].1, format!("{ROOT}/values/%27Users%27"));
    assert_eq!(http.calls[3].2, json!({ "requests": [update(7)] }));
}

#[test]
fn the_namespace_is_part_of_the_tab_and_a_shared_tab_is_refused() {
    assert_eq!(
        tab_name_for_stream("raw_", "[null,\"orders\"]"),
        "raw_orders"
    );
    assert_eq!(
        tab_name_for_stream("raw_", "[\"sales\",\"orders\"]"),
        "raw_sales.orders"
    );
    assert_ne!(
        tab_name_for_stream("", "[\"sales\",\"orders\"]"),
        tab_name_for_stream("", "[\"audit\",\"orders\"]")
    );
    // A quote in a tab name is doubled inside the quoted range.
    let rows = vec![vec![json!(1), json!("{}")]];
    let mut http = RecordingHttp::answering(vec![one_tab(10, 10)]);
    let tabs = [
        TabWrite {
            tab_name: "a.b".into(),
            rows: &rows,
        },
        TabWrite {
            tab_name: "A.B".into(),
            rows: &rows,
        },
    ];
    assert_eq!(
        publish_tabs(
            &mut http,
            &config(WriteMode::Append),
            "ya29.tok",
            &headers(),
            &tabs,
            65_536,
        ),
        Err(SheetsWriteError::TabCollision)
    );
    assert!(http.calls.is_empty());
}

#[test]
fn an_incremental_selection_without_a_control_location_is_refused_at_validation() {
    let _ = runnel_sheets::destination::register_destination();
    let contract = &runnel_core::destinations::registered("sheets")
        .expect("registered")
        .contract;
    let selection = |mode: &str| StreamSelection {
        index: 0,
        name: Some("users".into()),
        sync_mode: Some(mode.into()),
        primary_key: Ok(None),
        cursor: None,
    };
    let destination = json!({ "type": "sheets", "spreadsheet_id": "sheet_12345" });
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

fn two_tabs() -> Value {
    json!({ "sheets": [
        { "properties": { "sheetId": 7, "title": "users",
            "gridProperties": { "rowCount": 10, "columnCount": 10 } } },
        { "properties": { "sheetId": 9, "title": "orders",
            "gridProperties": { "rowCount": 10, "columnCount": 10 } } },
    ]})
}

/// A header mismatch on a later tab stops the run before an earlier tab is appended to.
#[test]
fn append_validates_every_tab_before_it_writes_to_any() {
    let rows = vec![vec![json!(1), json!("{\"id\":1}")]];
    let tabs = [
        TabWrite {
            tab_name: "users".into(),
            rows: &rows,
        },
        TabWrite {
            tab_name: "orders".into(),
            rows: &rows,
        },
    ];
    let mut http = RecordingHttp::answering(vec![
        two_tabs(),
        json!({ "values": [["id", PAYLOAD_COLUMN]] }),
        json!({ "values": [["other", "layout"]] }),
        json!({}),
    ]);
    assert_eq!(
        publish_tabs(
            &mut http,
            &config(WriteMode::Append),
            "ya29.tok",
            &headers(),
            &tabs,
            65_536,
        ),
        Err(SheetsWriteError::LayoutMismatch)
    );
    assert!(
        http.calls.iter().all(|call| call.0 == HttpMethod::Get),
        "nothing is written to the first tab"
    );
}

/// A new tab never takes an id above the signed 32-bit range Google accepts.
#[test]
fn a_new_tab_never_takes_a_sheet_id_above_the_signed_32_bit_range() {
    let rows = vec![vec![json!(1), json!("{\"id\":1}")]];
    let tabs = [TabWrite {
        tab_name: "fresh".into(),
        rows: &rows,
    }];
    let full = json!({ "sheets": [{ "properties": {
        "sheetId": 2_147_483_647_i64,
        "title": "users",
        "gridProperties": { "rowCount": 10, "columnCount": 10 },
    }}]});
    let mut http = RecordingHttp::answering(vec![full, json!({})]);
    publish_tabs(
        &mut http,
        &config(WriteMode::Append),
        "ya29.tok",
        &headers(),
        &tabs,
        65_536,
    )
    .expect("append to a new tab");
    let id = &http.calls[1].2["requests"][0]["addSheet"]["properties"]["sheetId"];
    assert_eq!(id, &json!(1));
}

/// A name that only starts with a loopback host is another host: the root is refused, so the
/// bearer token is never sent there.
#[test]
fn an_api_root_that_only_looks_like_a_loopback_host_is_refused() {
    let document = |root: &str| {
        serde_json::json!({
            "type": "sheets",
            "spreadsheet_id": "sheet_1",
            "api_root": root,
        })
    };
    for root in [
        "http://127.0.0.1.attacker.example/",
        "http://localhost.attacker.example/v4",
        "http://localhost@attacker.example/",
    ] {
        assert_eq!(
            runnel_sheets::destination::SheetsDestinationConfig::parse(&document(root)).err(),
            Some("/api_root"),
            "{root}"
        );
    }
    for root in [
        "http://127.0.0.1:9001/v4",
        "http://localhost:9001",
        "https://sheets.example/v4",
    ] {
        assert!(
            runnel_sheets::destination::SheetsDestinationConfig::parse(&document(root)).is_ok(),
            "{root}"
        );
    }
}

fn numbered_rows(count: usize, filler: usize) -> Vec<Vec<Value>> {
    (0..count)
        .map(|n| vec![json!(n), json!("x".repeat(filler))])
        .collect()
}

/// The ids of the rows a request carried: an `:append` body holds raw rows, a `batchUpdate`
/// holds the header and then the rows.
fn ids_of(call: &(HttpMethod, String, Value)) -> Vec<u64> {
    if let Some(rows) = call.2["values"].as_array() {
        return rows.iter().map(|row| row[0].as_u64().unwrap()).collect();
    }
    let rows = call.2["requests"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|request| request["updateCells"]["rows"].as_array())
        .unwrap();
    rows.iter()
        .skip(1)
        .map(|row| {
            row["values"][0]["userEnteredValue"]["numberValue"]
                .as_u64()
                .unwrap()
        })
        .collect()
}

/// A catch-up run can hold far more rows than the service takes in one request: an append is
/// sent in requests of a bounded row count, in order, and every row goes out once.
#[test]
fn an_append_to_a_tab_with_its_header_goes_out_in_bounded_requests() {
    let rows = numbered_rows(MAX_ROWS_PER_REQUEST * 2 + 1, 4);
    let mut answers = vec![
        one_tab(10, 2),
        json!({ "values": [["id", PAYLOAD_COLUMN]] }),
    ];
    answers.extend((0..3).map(|_| json!({})));
    let mut http = RecordingHttp::answering(answers);
    let tabs = [TabWrite {
        tab_name: "users".into(),
        rows: &rows,
    }];
    publish_tabs(
        &mut http,
        &config(WriteMode::Append),
        "ya29.tok",
        &headers(),
        &tabs,
        65_536,
    )
    .expect("append in chunks");
    let appends: Vec<_> = http
        .calls
        .iter()
        .filter(|call| call.1.contains(":append"))
        .collect();
    assert_eq!(appends.len(), 3);
    let sizes: Vec<usize> = appends.iter().map(|call| ids_of(call).len()).collect();
    assert_eq!(sizes, vec![MAX_ROWS_PER_REQUEST, MAX_ROWS_PER_REQUEST, 1]);
    let sent: Vec<u64> = appends.iter().flat_map(|call| ids_of(call)).collect();
    assert_eq!(sent, (0..rows.len() as u64).collect::<Vec<_>>());
}

/// A new tab gets its header and the first rows in one request, and the rest are appended after
/// it, so no request is larger than the bound.
#[test]
fn a_new_tab_is_created_with_the_first_rows_and_the_rest_are_appended() {
    let rows = numbered_rows(MAX_ROWS_PER_REQUEST + 5, 4);
    let mut http = RecordingHttp::answering(vec![json!({ "sheets": [] }), json!({}), json!({})]);
    let tabs = [TabWrite {
        tab_name: "users".into(),
        rows: &rows,
    }];
    publish_tabs(
        &mut http,
        &config(WriteMode::Append),
        "ya29.tok",
        &headers(),
        &tabs,
        65_536,
    )
    .expect("create then append");
    assert_eq!(http.calls.len(), 3);
    assert!(http.calls[1].1.ends_with(":batchUpdate"));
    assert_eq!(ids_of(&http.calls[1]).len(), MAX_ROWS_PER_REQUEST);
    assert!(http.calls[2].1.contains(":append"));
    assert_eq!(
        ids_of(&http.calls[2]),
        (MAX_ROWS_PER_REQUEST as u64..rows.len() as u64).collect::<Vec<_>>()
    );
}

/// The bound is on the size of the request as well: wide rows are split before the row count is
/// reached, and a row that alone is over the bound still goes out, on its own.
#[test]
fn rows_are_split_by_the_size_of_the_request_too() {
    let wide = MAX_REQUEST_BYTES / 4;
    let rows = numbered_rows(9, wide);
    let mut answers = vec![
        one_tab(10, 2),
        json!({ "values": [["id", PAYLOAD_COLUMN]] }),
    ];
    answers.extend((0..9).map(|_| json!({})));
    let mut http = RecordingHttp::answering(answers);
    let tabs = [TabWrite {
        tab_name: "users".into(),
        rows: &rows,
    }];
    publish_tabs(
        &mut http,
        &config(WriteMode::Append),
        "ya29.tok",
        &headers(),
        &tabs,
        65_536,
    )
    .expect("append in chunks");
    let appends: Vec<_> = http
        .calls
        .iter()
        .filter(|call| call.1.contains(":append"))
        .collect();
    assert!(appends.len() >= 3, "{} requests", appends.len());
    for call in &appends {
        assert!(call.2.to_string().len() <= MAX_REQUEST_BYTES + wide);
        assert!(!ids_of(call).is_empty());
    }
    let sent: Vec<u64> = appends.iter().flat_map(|call| ids_of(call)).collect();
    assert_eq!(sent, (0..9).collect::<Vec<u64>>());
}

// ---- the failure a run notes ----------------------------------------------------------------------

/// What the thread noted for the run that just failed, with the note cleared first so a note of an
/// earlier call cannot stand in for this one.
fn publish_and_take(
    answers: Vec<(u16, Value)>,
    rows: &[Vec<Value>],
) -> (
    Result<(), SheetsWriteError>,
    Option<runnel_core::sources::failure::StepFailure>,
) {
    let _ = runnel_core::sources::failure::take_failure();
    let mut http = RecordingHttp {
        answers: answers.into(),
        calls: Vec::new(),
    };
    let tabs = [TabWrite {
        tab_name: "users".into(),
        rows,
    }];
    let result = publish_tabs(
        &mut http,
        &config(WriteMode::Append),
        "ya29.tok",
        &headers(),
        &tabs,
        65_536,
    );
    (result, runnel_core::sources::failure::take_failure())
}

/// A note holds a component, a step, a code and a closed reason, and nothing of the spreadsheet,
/// the tab, the header or the credential.
fn assert_no_value_in(noted: &runnel_core::sources::failure::StepFailure) {
    let text = format!("{noted:?}");
    for value in ["sheet_12345", "users", "ya29", "127.0.0.1", PAYLOAD_COLUMN] {
        assert!(!text.contains(value), "the note holds {value}: {text}");
    }
    assert_eq!(noted.component, "sheets");
}

#[test]
fn an_append_the_service_throttles_notes_its_step_and_reason_class_and_no_text() {
    let rows = vec![vec![json!(1), json!("{\"id\":1}")]];
    let (result, noted) = publish_and_take(
        vec![
            (200, one_tab(10, 10)),
            (200, json!({ "values": [["id", PAYLOAD_COLUMN]] })),
            (429, json!({ "error": "quota text that must not leak" })),
        ],
        &rows,
    );
    assert_eq!(result, Err(SheetsWriteError::Transport));
    let noted = noted.expect("the failure is noted");
    assert_eq!(noted.step, "rows_append");
    assert_eq!(noted.reason, Some("rate_limited"));
    assert_eq!(noted.code, "RNL-EXECUTION-SINK");
    assert_no_value_in(&noted);
    assert!(!format!("{noted:?}").contains("quota"));
}

#[test]
fn a_tab_listing_the_service_refuses_notes_the_forbidden_class() {
    let rows = vec![vec![json!(1), json!("{\"id\":1}")]];
    let (result, noted) = publish_and_take(vec![(403, json!({}))], &rows);
    assert_eq!(result, Err(SheetsWriteError::Transport));
    let noted = noted.expect("the failure is noted");
    assert_eq!(noted.step, "tabs_read");
    assert_eq!(noted.reason, Some("forbidden"));
    assert_no_value_in(&noted);
}

#[test]
fn a_call_that_gets_no_answer_notes_the_transport_class() {
    let rows = vec![vec![json!(1), json!("{\"id\":1}")]];
    // No scripted answer: the port fails the call itself.
    let (result, noted) = publish_and_take(Vec::new(), &rows);
    assert_eq!(result, Err(SheetsWriteError::Transport));
    let noted = noted.expect("the failure is noted");
    assert_eq!(noted.step, "tabs_read");
    assert_eq!(noted.reason, Some("transport"));
}

#[test]
fn a_tab_with_another_header_notes_the_layout_step_and_no_reason() {
    let rows = vec![vec![json!(1), json!("{\"id\":1}")]];
    let (result, noted) = publish_and_take(
        vec![
            (200, one_tab(10, 10)),
            (200, json!({ "values": [["someone", "else"]] })),
        ],
        &rows,
    );
    assert_eq!(result, Err(SheetsWriteError::LayoutMismatch));
    let noted = noted.expect("the refusal is noted");
    assert_eq!(noted.step, "layout_mismatch");
    assert_eq!(noted.reason, None);
    assert_no_value_in(&noted);
    assert!(!format!("{noted:?}").contains("someone"));
}

const RENAMES: &[(&str, &str)] = &[(RETIRED_PAYLOAD_COLUMN, PAYLOAD_COLUMN)];

fn users_tab() -> Vec<(String, String)> {
    vec![("users".to_owned(), "users".to_owned())]
}

#[test]
fn the_migration_renames_the_header_cell_with_one_update_of_the_first_row() {
    let mut http = RecordingHttp::answering(vec![
        one_tab(10, 4),
        json!({"values": [["id", RETIRED_PAYLOAD_COLUMN]]}),
        json!({}),
    ]);
    let renamed = rename_header_cells(
        &mut http,
        &config(WriteMode::Append),
        "token",
        &users_tab(),
        RENAMES,
        false,
    )
    .unwrap();
    assert_eq!(
        renamed[0].renamed,
        vec![(RETIRED_PAYLOAD_COLUMN.to_owned(), PAYLOAD_COLUMN.to_owned())]
    );
    let (method, url, body) = http.calls.last().unwrap();
    assert!(matches!(method, HttpMethod::Put));
    assert!(url.contains("valueInputOption=RAW"), "{url}");
    assert_eq!(body, &json!({"values": [["id", PAYLOAD_COLUMN]]}));
}

#[test]
fn a_header_that_has_the_new_name_is_left_alone() {
    let mut http = RecordingHttp::answering(vec![
        one_tab(10, 4),
        json!({"values": [["id", PAYLOAD_COLUMN]]}),
    ]);
    let renamed = rename_header_cells(
        &mut http,
        &config(WriteMode::Append),
        "token",
        &users_tab(),
        RENAMES,
        false,
    )
    .unwrap();
    assert!(renamed[0].renamed.is_empty());
    assert_eq!(http.calls.len(), 2, "a write was sent");
}

#[test]
fn a_dry_run_and_a_missing_tab_write_nothing() {
    let mut http = RecordingHttp::answering(vec![
        one_tab(10, 4),
        json!({"values": [["id", RETIRED_PAYLOAD_COLUMN]]}),
    ]);
    let tabs = vec![
        ("users".to_owned(), "users".to_owned()),
        ("orders".to_owned(), "orders".to_owned()),
    ];
    let planned = rename_header_cells(
        &mut http,
        &config(WriteMode::Append),
        "token",
        &tabs,
        RENAMES,
        true,
    )
    .unwrap();
    assert_eq!(planned[0].renamed.len(), 1);
    assert!(planned[1].missing);
    assert!(
        http.calls
            .iter()
            .all(|(method, _, _)| matches!(method, HttpMethod::Get))
    );
}

#[test]
fn a_header_with_both_names_is_refused_before_any_write() {
    let mut http = RecordingHttp::answering(vec![
        one_tab(10, 4),
        json!({"values": [[RETIRED_PAYLOAD_COLUMN, PAYLOAD_COLUMN]]}),
    ]);
    let refused = rename_header_cells(
        &mut http,
        &config(WriteMode::Append),
        "token",
        &users_tab(),
        RENAMES,
        false,
    );
    assert_eq!(refused.unwrap_err(), "migrate_columns_conflict");
    assert_eq!(http.calls.len(), 2);
}
