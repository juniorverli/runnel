//! Transport-level tests of the change-capture reader. The fake answers a
//! scripted sequence and records every request, so each test asserts the exact
//! statements, their order, and what was proposed as the next position.

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration as StdDuration;

use chrono::{DateTime, Utc};
use runnel_core::commit::SourceSyncMode;
use runnel_core::execution::{
    Clock, ExecutionError, ExecutionOutcome, HttpMethod, HttpPort, HttpRequest, HttpResponse,
    Limits, Mode, RecordSink, SecretPort, SecretValue, SelectedStreamDescriptor,
};
use runnel_core::sources::SourceRunContext;
use serde_json::{Value, json};

use super::*;

const API_ROOT: &str = "http://127.0.0.1:9050/bigquery/v2";
const NOW: &str = "2026-06-10T12:00:00Z";

fn instant(text: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(text)
        .unwrap()
        .with_timezone(&Utc)
}

struct FixedClock;
impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        instant(NOW)
    }
    fn elapsed(&self) -> StdDuration {
        StdDuration::ZERO
    }
    fn sleep(&mut self, _: StdDuration) {}
}

struct NoSecrets;
impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: StdDuration) -> Result<SecretValue, ExecutionError> {
        Err(ExecutionError::Configuration)
    }
}

#[derive(Default)]
struct CollectSink(Vec<Value>);
impl RecordSink for CollectSink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<(), ExecutionError> {
        self.0.extend(records.iter().cloned());
        Ok(())
    }
    fn owned_page(&mut self, _: usize, records: Vec<Value>) -> Result<(), ExecutionError> {
        self.0.extend(records);
        Ok(())
    }
}

/// One recorded request: `POST <statement>` for a submitted query, or
/// `GET <path and query string>` for a poll or a further page.
struct ScriptedHttp {
    replies: VecDeque<Result<Value, ExecutionError>>,
    seen: Vec<String>,
}

impl ScriptedHttp {
    fn new(replies: Vec<Result<Value, ExecutionError>>) -> Self {
        Self {
            replies: replies.into(),
            seen: Vec::new(),
        }
    }
}

impl HttpPort for ScriptedHttp {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: StdDuration,
    ) -> Result<HttpResponse, ExecutionError> {
        let line = match request.method {
            HttpMethod::Post => {
                let body: Value = serde_json::from_slice(request.body.as_deref().unwrap()).unwrap();
                assert!(body.get("queryParameters").is_none());
                format!("POST {}", body["query"].as_str().unwrap())
            }
            _ => format!("GET {}", request.url.trim_start_matches(API_ROOT)),
        };
        self.seen.push(line);
        let payload = self
            .replies
            .pop_front()
            .expect("the reader sent more requests than the script answers")?;
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&payload).unwrap(),
        })
    }
}

fn schema() -> Value {
    json!({ "fields": [{ "name": "id", "type": "INT64", "mode": "REQUIRED" }] })
}

fn change_schema() -> Value {
    json!({ "fields": [
        { "name": "id", "type": "INT64", "mode": "REQUIRED" },
        { "name": "_CHANGE_TYPE", "type": "STRING", "mode": "NULLABLE" },
        { "name": "_CHANGE_TIMESTAMP", "type": "TIMESTAMP", "mode": "NULLABLE" }
    ] })
}

fn committed(timestamp: &str) -> BTreeMap<usize, Value> {
    let token = json!({ "mode": "cdc", "timestamp": timestamp }).to_string();
    BTreeMap::from([(0, json!({ "state_type": "sync_token", "token": token }))])
}

fn proposed_timestamp(outcome: &ExecutionOutcome) -> Option<String> {
    let token = outcome.next_cursor_states.get(&0)?["token"].as_str()?;
    let parsed: Value = serde_json::from_str(token).unwrap();
    Some(parsed["timestamp"].as_str().unwrap().to_owned())
}

struct Run {
    result: Result<(), ExecutionError>,
    outcome: ExecutionOutcome,
    seen: Vec<String>,
    records: Vec<Value>,
}

fn run(committed_states: BTreeMap<usize, Value>, http: ScriptedHttp) -> Run {
    run_with(committed_states, http, true, SourceSyncMode::Incremental)
}

fn run_with(
    committed_states: BTreeMap<usize, Value>,
    http: ScriptedHttp,
    allow_incremental: bool,
    source_mode: SourceSyncMode,
) -> Run {
    let mut http = http;
    let mut sink = CollectSink::default();
    let config = serde_json::Map::new();
    let secret_references = BTreeMap::new();
    let limits = Limits::default();
    let pins = BTreeMap::new();
    let plan = [json!({ "project": "acme-data", "dataset": "sales", "table": "orders" })];
    let mut outcome = ExecutionOutcome::default();
    let mut requests_used = 0usize;
    let result = {
        let mut context = SourceRunContext {
            config: &config,
            secret_references: &secret_references,
            selected_streams: vec![SelectedStreamDescriptor {
                source_index: 0,
                stream_key: "[sales,\"orders\"]".into(),
                source_mode,
                primary_key_paths: Vec::new(),
                cursor_field: Some(CDC_CURSOR_COLUMN.into()),
            }],
            adapter_plan: None,
            committed_cursor_states: committed_states,
            limits: &limits,
            mode: Mode::Extract,
            allow_incremental,
            pins: &pins,
            http: &mut http,
            secrets: &mut NoSecrets,
            clock: &mut FixedClock,
            sink: &mut sink,
            lease_supervisor: None,
            cancellation: None,
        };
        execute_cdc(
            &mut context,
            &plan,
            API_ROOT,
            "token",
            Some("US"),
            500,
            &mut requests_used,
            &mut outcome,
        )
    };
    Run {
        result,
        outcome,
        seen: http.seen,
        records: sink.0,
    }
}

const SNAPSHOT_SQL: &str = "POST SELECT * FROM `acme-data.sales.orders` \
     FOR SYSTEM_TIME AS OF TIMESTAMP '2026-06-10 11:50:00.000000+00:00'";

#[test]
fn snapshot_is_pinned_polled_and_read_through_its_last_page() {
    let http = ScriptedHttp::new(vec![
        Ok(json!({
            "jobComplete": false,
            "jobReference": { "jobId": "job-7", "location": "US" }
        })),
        Ok(json!({
            "jobComplete": true,
            "jobReference": { "jobId": "job-7", "location": "US" },
            "schema": schema(),
            "pageToken": "next-1",
            "rows": [{ "f": [{ "v": "1" }] }]
        })),
        Ok(json!({
            "jobComplete": true,
            "rows": [{ "f": [{ "v": "2" }] }]
        })),
    ]);
    let run = run(BTreeMap::new(), http);
    run.result.expect("snapshot");
    assert_eq!(
        run.seen,
        vec![
            SNAPSHOT_SQL.to_owned(),
            "GET /projects/acme-data/queries/job-7?maxResults=500&location=US".to_owned(),
            "GET /projects/acme-data/queries/job-7?maxResults=500&pageToken=next-1&location=US"
                .to_owned(),
        ]
    );
    let ids: Vec<_> = run.records.iter().map(|r| r["id"].clone()).collect();
    assert_eq!(ids, vec![json!(1), json!(2)]);
    for record in &run.records {
        assert_eq!(record["_runnel_cdc_op"], json!("r"));
        assert_eq!(
            record[CDC_CURSOR_COLUMN],
            json!("2026-06-10T11:50:00.000000Z")
        );
    }
    assert_eq!(
        proposed_timestamp(&run.outcome).as_deref(),
        Some("2026-06-10T11:50:00.000000Z")
    );
    assert_eq!(run.outcome.report.pages, 2);
    assert_eq!(run.outcome.report.requests, 3);
}

#[test]
fn no_position_is_proposed_when_a_later_page_cannot_be_read() {
    let http = ScriptedHttp::new(vec![
        Ok(json!({
            "jobComplete": true,
            "jobReference": { "jobId": "job-8", "location": "US" },
            "schema": schema(),
            "pageToken": "next-1",
            "rows": [{ "f": [{ "v": "1" }] }]
        })),
        Err(ExecutionError::Http),
    ]);
    let run = run(BTreeMap::new(), http);
    assert!(matches!(run.result, Err(ExecutionError::Http)));
    assert_eq!(run.seen.len(), 2);
    assert!(run.outcome.next_cursor_states.is_empty());
}

#[test]
fn unfinished_job_without_a_job_reference_is_refused() {
    let http = ScriptedHttp::new(vec![Ok(json!({ "jobComplete": false }))]);
    let run = run(BTreeMap::new(), http);
    assert!(matches!(run.result, Err(ExecutionError::Response)));
    assert!(run.outcome.next_cursor_states.is_empty());
}

#[test]
fn resume_reads_half_open_intervals_of_at_most_one_day() {
    let change_page = |id: &str, kind: &str, seconds: &str| {
        json!({
            "jobComplete": true,
            "jobReference": { "jobId": "job-9", "location": "US" },
            "schema": change_schema(),
            "rows": [{ "f": [{ "v": id }, { "v": kind }, { "v": seconds }] }]
        })
    };
    // 2026-06-08T06:00:00Z is 1780898400 seconds after the epoch.
    let http = ScriptedHttp::new(vec![
        Ok(change_page("1", "INSERT", "1780898400")),
        Ok(json!({ "jobComplete": true, "schema": change_schema() })),
        Ok(change_page("1", "DELETE", "1781090000")),
    ]);
    let run = run(committed("2026-06-08T00:00:00.000000Z"), http);
    run.result.expect("resume");
    let changes = |lower: &str, upper: &str| {
        format!(
            "POST SELECT * FROM CHANGES(TABLE `acme-data.sales.orders`, \
             TIMESTAMP '{lower}+00:00', TIMESTAMP '{upper}+00:00') \
             ORDER BY _CHANGE_TIMESTAMP ASC"
        )
    };
    assert_eq!(
        run.seen,
        vec![
            changes("2026-06-08 00:00:00.000000", "2026-06-09 00:00:00.000000"),
            changes("2026-06-09 00:00:00.000000", "2026-06-10 00:00:00.000000"),
            changes("2026-06-10 00:00:00.000000", "2026-06-10 11:50:00.000000"),
        ]
    );
    assert_eq!(run.records.len(), 2);
    assert_eq!(run.records[0]["_runnel_cdc_op"], json!("c"));
    assert_eq!(
        run.records[0][CDC_CURSOR_COLUMN],
        json!("2026-06-08T06:00:00.000000Z")
    );
    assert_eq!(run.records[0]["_runnel_cdc_deleted_at"], Value::Null);
    assert_eq!(run.records[1]["_runnel_cdc_op"], json!("d"));
    assert_eq!(
        run.records[1]["_runnel_cdc_deleted_at"],
        run.records[1][CDC_CURSOR_COLUMN]
    );
    assert!(run.records[0].get("_CHANGE_TYPE").is_none());
    assert_eq!(
        proposed_timestamp(&run.outcome).as_deref(),
        Some("2026-06-10T11:50:00.000000Z")
    );
}

#[test]
fn resume_inside_the_settle_margin_sends_nothing() {
    let run = run(
        committed("2026-06-10T11:55:00.000000Z"),
        ScriptedHttp::new(Vec::new()),
    );
    run.result.expect("nothing to read yet");
    assert!(run.seen.is_empty());
    assert!(run.records.is_empty());
    assert!(run.outcome.next_cursor_states.is_empty());
}

#[test]
fn failed_interval_keeps_the_committed_position() {
    let http = ScriptedHttp::new(vec![
        Ok(json!({ "jobComplete": true, "schema": change_schema() })),
        Err(ExecutionError::Http),
    ]);
    let run = run(committed("2026-06-08T00:00:00.000000Z"), http);
    assert!(matches!(run.result, Err(ExecutionError::Http)));
    assert!(run.outcome.next_cursor_states.is_empty());
}

#[test]
fn committed_position_that_is_not_a_timestamp_is_refused() {
    let run = run(committed("yesterday"), ScriptedHttp::new(Vec::new()));
    assert!(matches!(
        run.result,
        Err(ExecutionError::SourceCursorInvalid)
    ));
    assert!(run.seen.is_empty());
}

#[test]
fn intervals_are_contiguous_and_bounded() {
    let start = instant("2026-06-01T00:00:00Z");
    let horizon = instant("2026-06-03T12:00:00Z");
    let intervals = change_intervals(start, horizon);
    assert_eq!(intervals.len(), 3);
    assert_eq!(intervals[0].0, start);
    assert_eq!(intervals[2].1, horizon);
    for pair in intervals.windows(2) {
        assert_eq!(pair[0].1, pair[1].0);
    }
    assert!(intervals.iter().all(|(a, b)| *b - *a <= CHANGE_WINDOW));
    assert!(change_intervals(horizon, start).is_empty());
    assert!(change_intervals(start, start).is_empty());
}

#[test]
fn a_page_token_is_percent_encoded_in_the_next_request() {
    let http = ScriptedHttp::new(vec![
        Ok(json!({
            "jobComplete": true,
            "jobReference": { "jobId": "job-7", "location": "US" },
            "schema": schema(),
            "pageToken": "ab+c/d==",
            "rows": [{ "f": [{ "v": "1" }] }]
        })),
        Ok(json!({ "jobComplete": true, "rows": [{ "f": [{ "v": "2" }] }] })),
    ]);
    let run = run(BTreeMap::new(), http);
    run.result.expect("snapshot");
    assert_eq!(
        run.seen[1],
        "GET /projects/acme-data/queries/job-7?maxResults=500&pageToken=ab%2Bc%2Fd%3D%3D&location=US"
    );
}

fn one_snapshot_page() -> ScriptedHttp {
    ScriptedHttp::new(vec![Ok(json!({
        "jobComplete": true,
        "jobReference": { "jobId": "job-1", "location": "US" },
        "schema": schema(),
        "rows": [{ "f": [{ "v": "1" }] }]
    }))])
}

#[test]
fn a_full_refresh_selection_reads_a_snapshot_and_not_the_changes_after_a_committed_position() {
    let run = run_with(
        committed("2026-06-08T00:00:00.000000Z"),
        one_snapshot_page(),
        true,
        SourceSyncMode::FullRefresh,
    );
    run.result.expect("full refresh");
    assert_eq!(run.seen, vec![SNAPSHOT_SQL.to_owned()]);
    assert_eq!(run.records[0]["_runnel_cdc_op"], json!("r"));
}

#[test]
fn a_run_that_may_not_read_incrementally_reads_a_snapshot() {
    let run = run_with(
        committed("2026-06-08T00:00:00.000000Z"),
        one_snapshot_page(),
        false,
        SourceSyncMode::Incremental,
    );
    run.result.expect("snapshot");
    assert_eq!(run.seen, vec![SNAPSHOT_SQL.to_owned()]);
}
