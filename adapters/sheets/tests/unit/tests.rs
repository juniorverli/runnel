use super::*;
use chrono::{DateTime, TimeZone, Utc};
use runnel_core::execution::HttpResponse;
use runnel_gcp_auth::GoogleAccessToken;
use std::collections::VecDeque;

const SHEET_ID: &str = "1AbCdEfGhIjKlMnOpQrStUvWxYz0123456789";

struct FakeHttp {
    responses: VecDeque<HttpResponse>,
    /// The URL and the authorization header of each request, in order.
    requests: Vec<(String, String)>,
}
impl HttpPort for FakeHttp {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.requests.push((
            request.url.clone(),
            request
                .headers
                .get("authorization")
                .cloned()
                .unwrap_or_default(),
        ));
        self.responses.pop_front().ok_or(ExecutionError::Http)
    }
}

struct FakeClock {
    slept: Vec<Duration>,
}
impl Clock for FakeClock {
    fn now(&self) -> DateTime<Utc> {
        Utc.timestamp_opt(0, 0).unwrap()
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, duration: Duration) {
        self.slept.push(duration);
    }
}

#[derive(Default)]
struct FakeSink {
    pages: Vec<Vec<Value>>,
}
impl RecordSink for FakeSink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<(), ExecutionError> {
        self.pages.push(records.to_vec());
        Ok(())
    }
}

struct FakeToken;
impl GoogleTokenPort for FakeToken {
    fn access_token(&mut self, _: Duration) -> Result<GoogleAccessToken, GoogleAuthError> {
        GoogleAccessToken::from_value("token-abc")
    }
}

struct Run {
    result: Result<ExecutionOutcome, ExecutionError>,
    requests: Vec<(String, String)>,
    slept: Vec<Duration>,
    pages: Vec<Vec<Value>>,
}

fn ok(body: Value) -> HttpResponse {
    HttpResponse {
        status: 200,
        headers: BTreeMap::new(),
        body: serde_json::to_vec(&body).unwrap(),
    }
}

fn status(code: u16) -> HttpResponse {
    HttpResponse {
        status: code,
        headers: BTreeMap::new(),
        body: Vec::new(),
    }
}

fn compiled(tab: &str, columns: &[&str], batch: u64) -> Value {
    let document = json!({"sheets": [{"name": tab, "columns": columns}]});
    let connection = json!({
        "config": {"spreadsheet": SHEET_ID, "batch_size": batch},
        "streams": [{"name": tab, "sync_mode": "full_refresh"}],
    });
    GoogleSheetsSource
        .compile_source_document(&document, &connection)
        .unwrap()
        .adapter_plan
}

fn drive(plan: &Value, responses: Vec<HttpResponse>) -> Run {
    let mut http = FakeHttp {
        responses: responses.into(),
        requests: Vec::new(),
    };
    let mut clock = FakeClock { slept: Vec::new() };
    let mut sink = FakeSink::default();
    let result = {
        let mut reader = Reader {
            http: &mut http,
            clock: &mut clock,
            sink: &mut sink,
            lease: None,
            cancellation: None,
            deadline: Duration::from_secs(3600),
            token: FakeToken,
        };
        read_selected(&mut reader, plan, &[0])
    };
    Run {
        result,
        requests: http.requests,
        slept: clock.slept,
        pages: sink.pages,
    }
}

#[test]
fn compiles_a_declared_tab_with_the_connection_selection() {
    let document = json!({"sheets": [{"name": "Orders", "columns": ["id", "name"]}]});
    let connection = json!({
        "config": {"spreadsheet": format!("https://docs.google.com/spreadsheets/d/{SHEET_ID}/edit#gid=0")},
        "streams": [{"name": "Orders", "sync_mode": "full_refresh"}],
    });
    let plan = GoogleSheetsSource
        .compile_source_document(&document, &connection)
        .unwrap();
    assert_eq!(plan.streams[0].name, "Orders");
    assert_eq!(
        plan.streams[0].supported_sync_modes,
        vec![SyncMode::FullRefresh]
    );
    assert_eq!(plan.selected_streams[0].source_index, 0);
    assert_eq!(plan.adapter_plan["spreadsheet_id"], SHEET_ID);
    assert_eq!(plan.adapter_plan["batch_rows"], DEFAULT_BATCH_ROWS);
}

#[test]
fn refuses_incremental_unknown_fields_and_malformed_ids() {
    let good_document = json!({"sheets": [{"name": "Orders", "columns": ["id"]}]});
    let good_connection = json!({
        "config": {"spreadsheet": SHEET_ID},
        "streams": [{"name": "Orders", "sync_mode": "full_refresh"}],
    });
    let cases = [
        (
            good_document.clone(),
            json!({
                "config": {"spreadsheet": SHEET_ID},
                "streams": [{"name": "Orders", "sync_mode": "incremental"}],
            }),
        ),
        (
            good_document.clone(),
            json!({
                "config": {"spreadsheet": "not a sheet id!"},
                "streams": [{"name": "Orders", "sync_mode": "full_refresh"}],
            }),
        ),
        (
            json!({"sheets": [{"name": "Orders", "columns": ["id"], "range": "A:B"}]}),
            good_connection.clone(),
        ),
        (
            json!({"sheets": [
                {"name": "Orders", "columns": ["id"]},
                {"name": "Orders", "columns": ["id"]},
            ]}),
            good_connection.clone(),
        ),
        (
            good_document.clone(),
            json!({
                "config": {"spreadsheet": SHEET_ID},
                "streams": [{"name": "Unknown", "sync_mode": "full_refresh"}],
            }),
        ),
    ];
    for (document, connection) in cases {
        assert!(
            GoogleSheetsSource
                .compile_source_document(&document, &connection)
                .is_err(),
            "case should be refused: {document} {connection}"
        );
    }
}

#[test]
fn reads_batches_with_the_header_checked_and_the_range_encoded() {
    let plan = compiled("Orders", &["id", "name"], 2);
    let run = drive(
        &plan,
        vec![
            ok(json!({"values": [["id", "name"]]})),
            ok(json!({"values": [["1", "a"], ["2", "b"]]})),
            ok(json!({"values": [["3", "c"]]})),
        ],
    );
    let outcome = run.result.unwrap();
    assert_eq!(outcome.report.records, 3);
    assert_eq!(outcome.report.pages, 2);
    assert_eq!(
        run.pages.iter().map(Vec::len).collect::<Vec<_>>(),
        vec![2, 1]
    );
    assert_eq!(run.pages[0][0], json!({"id": "1", "name": "a"}));
    assert_eq!(run.requests.len(), 3);
    assert!(run.requests[0].0.contains("%27Orders%27%21A1%3AB1"));
    assert!(run.requests[1].0.contains("%27Orders%27%21A2%3AB3"));
    assert!(run.requests[2].0.contains("%27Orders%27%21A4%3AB5"));
    assert!(
        run.requests
            .iter()
            .all(|(_, auth)| auth == "Bearer token-abc")
    );
}

#[test]
fn short_rows_are_null_and_blank_rows_are_skipped() {
    let plan = compiled("Orders", &["id", "name"], 10);
    let run = drive(
        &plan,
        vec![
            ok(json!({"values": [["id", "name"]]})),
            ok(json!({"values": [["1"], ["2", "b"], []]})),
        ],
    );
    run.result.unwrap();
    assert_eq!(
        run.pages[0],
        vec![
            json!({"id": "1", "name": null}),
            json!({"id": "2", "name": "b"}),
        ]
    );
}

#[test]
fn a_header_that_differs_from_the_declaration_fails_before_any_data() {
    let plan = compiled("Orders", &["id", "name"], 10);
    let run = drive(&plan, vec![ok(json!({"values": [["id", "title"]]}))]);
    assert!(matches!(run.result, Err(ExecutionError::Configuration)));
    assert_eq!(run.requests.len(), 1);
    assert!(run.pages.is_empty());
}

#[test]
fn an_empty_tab_yields_no_records() {
    let plan = compiled("Orders", &["id"], 10);
    let run = drive(&plan, vec![ok(json!({"range": "Orders!A1:A1"}))]);
    let outcome = run.result.unwrap();
    assert_eq!(outcome.report.records, 0);
    assert!(run.pages.is_empty());
}

#[test]
fn throttling_waits_for_retry_after_and_then_succeeds() {
    let plan = compiled("Orders", &["id"], 10);
    let mut throttled = status(429);
    throttled
        .headers
        .insert("retry-after".to_owned(), "3".to_owned());
    let run = drive(
        &plan,
        vec![throttled, ok(json!({"values": [["id"]]})), ok(json!({}))],
    );
    run.result.unwrap();
    assert_eq!(run.slept, vec![Duration::from_secs(3)]);
    assert_eq!(run.requests.len(), 3);
}

#[test]
fn forbidden_access_is_a_configuration_failure_without_retry() {
    let plan = compiled("Orders", &["id"], 10);
    let run = drive(&plan, vec![status(403)]);
    assert!(matches!(run.result, Err(ExecutionError::Configuration)));
    assert_eq!(run.requests.len(), 1);
    assert!(run.slept.is_empty());
}

#[test]
fn server_errors_back_off_exponentially_and_then_fail() {
    let plan = compiled("Orders", &["id"], 10);
    let run = drive(&plan, (0..MAX_ATTEMPTS).map(|_| status(500)).collect());
    assert!(matches!(run.result, Err(ExecutionError::Http)));
    assert_eq!(run.requests.len(), MAX_ATTEMPTS as usize);
    assert_eq!(
        run.slept,
        vec![
            Duration::from_secs(1),
            Duration::from_secs(2),
            Duration::from_secs(4),
            Duration::from_secs(8),
        ]
    );
}

#[test]
fn tab_names_with_quotes_are_escaped_in_the_range() {
    let plan = compiled("Tab's", &["a"], 10);
    let run = drive(&plan, vec![ok(json!({}))]);
    run.result.unwrap();
    assert!(run.requests[0].0.contains("%27Tab%27%27s%27%21A1%3AA1"));
}

#[test]
fn column_letters_extend_past_z() {
    assert_eq!(column_letter(1), "A");
    assert_eq!(column_letter(26), "Z");
    assert_eq!(column_letter(27), "AA");
    assert_eq!(column_letter(702), "ZZ");
    assert_eq!(column_letter(703), "AAA");
}
