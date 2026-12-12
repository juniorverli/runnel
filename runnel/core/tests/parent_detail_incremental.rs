//! A detail stream that reads one request per listed parent id: incremental resume from the
//! parent listing, replay after a failed run, the rule that combines a flag with `start_date`,
//! and the response shapes of both the listing and the detail request. Everything runs against
//! a scripted fake transport.
mod common;

use common::scripted::{Documents, Rows, Secrets, Time, reply};
use runnel_core::{
    SourceExecutionConfiguration,
    execution::{
        ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, SourceHttpAction, SyncMode,
    },
    load_source_execution,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};

const START: &str = "2026-10-01T00:00:00.000000Z";
const PAGE_TOKEN: &str = "next-parent-page";

/// How the detail response carries its record.
#[derive(Clone, Copy)]
enum Shape {
    /// The record is the whole body, and a guard rejects any other body.
    Guarded,
    /// The record is the whole body, with no guard.
    Object,
    /// The record sits under `data`.
    Wrapped,
}

/// The cursor of the listing and of the detail stream, floored at the configured start date.
fn cursor(extra: Value) -> Value {
    let mut cursor = json!({
        "cursor_field": "updated_at",
        "format": "%Y-%m-%dT%H:%M:%S.%fZ",
        "read_formats": ["%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S.%fZ"],
        "start": {
            "datetime": "{{ config.get('start_date', '1970-01-01T00:00:00Z') }}",
            "format": "%Y-%m-%dT%H:%M:%SZ"
        },
        "lookback": "{{ config.get('lookback_window', 'P2D') }}"
    });
    cursor
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    cursor
}

/// The order listing, named `name`: the stream `orders` or the hidden parent of the details.
fn listing(name: &str, incremental: bool) -> Value {
    let mut stream = json!({
        "name": name,
        "path": "orders",
        "params": {"per_page": "100"},
        "records_path": ["records"],
        "pagination": {"type": "cursor", "cursor_path": ["next_cursor"], "param": "start_cursor"},
        "schema": {"type": "object", "additionalProperties": true}
    });
    if incremental {
        stream["params"]["sort"] = json!("asc");
        stream["retry"] = json!({"rules": [
            {"action": "retry", "http_codes": [429, 500, 502, 503, 504]},
            {
                "action": "fail",
                "predicate": "{{ response is not mapping or response.get('records') is not sequence or response.get('records') is string or response.get('records') is mapping }}"
            }
        ]});
        stream["incremental"] = cursor(json!({"start_param": "updated_since"}));
    }
    stream
}

fn detail(incremental: bool, shape: Shape) -> Value {
    let records_path = if matches!(shape, Shape::Wrapped) {
        json!(["data"])
    } else {
        json!([])
    };
    let mut resolve = json!({
        "parent_stream": "orders_listing",
        "parent_key": "id",
        "param": "id",
        "inject_into": "path"
    });
    let mut stream = json!({
        "name": "order_details",
        "path": "orders/{{ stream_partition.id }}",
        "records_path": records_path,
        "schema": {"type": "object", "additionalProperties": true}
    });
    if matches!(shape, Shape::Guarded) {
        stream["retry"] = json!({"rules": [
            {"action": "retry", "http_codes": [429, 500, 502, 503, 504]},
            {
                "action": "fail",
                "predicate": "{{ response is not mapping or not request_url.endswith('/' ~ (response.get('id') | string)) or response.get('updated_at') is not string }}"
            }
        ]});
    }
    if incremental {
        resolve["incremental_dependency"] = json!(true);
        stream["primary_key"] = json!("id");
        stream["incremental"] = cursor(json!({}));
    }
    stream["partitions"] = json!({"resolve": resolve});
    stream
}

/// The `order_details` stream is incremental only when the flag is on and `start_date` is set.
/// A native manifest cannot declare one stream name twice under exclusive `when` conditions, so
/// each variant is its own manifest and `incremental_selected` picks the one a connection with
/// that config reads.
fn source_manifest(shape: Shape, incremental: bool) -> Value {
    json!({
        "api_version": "runnel/v1",
        "kind": "manifest",
        "id": "order-details-example",
        "version": "0.1.0",
        "base_url": "https://api.example.com/v1/",
        "config_schema": {
            "type": "object",
            "additionalProperties": false,
            "required": ["api_key"],
            "properties": {
                "api_key": {"type": "string", "secret": true},
                "start_date": {"type": "string", "format": "date-time"},
                "lookback_window": {"type": "string", "default": "P2D"},
                "order_details_incremental": {"type": "boolean", "default": false}
            }
        },
        "auth": {"type": "api_key", "token": "{{ config['api_key'] }}", "header": "Authorization", "prefix": "Token "},
        "check": {"stream_names": ["orders"]},
        "parent_streams": [listing("orders_listing", incremental)],
        "streams": [listing("orders", false), detail(incremental, shape)]
    })
}

/// True when the connection's config turns the incremental detail stream on.
fn incremental_selected(connection: &Value) -> bool {
    let config = &connection["config"];
    config["order_details_incremental"] == json!(true) && config.get("start_date").is_some()
}

fn connection() -> Value {
    json!({
        "id": "order-details-example",
        "streams": [{"name": "order_details", "sync_mode": "incremental"}],
        "config": {
            "order_details_incremental": true,
            "start_date": "2026-10-01T00:00:00Z",
            "lookback_window": "P2D"
        },
        "secrets": {"api_key": "projects/12345/secrets/example-api-key/versions/latest"}
    })
}

struct Loaded {
    _documents: Documents,
    configuration: SourceExecutionConfiguration,
    child: usize,
}

fn try_load(shape: Shape, connection: Value) -> Result<Loaded, runnel_core::ValidationFailure> {
    let documents = Documents::new();
    let source = documents.write(
        "source",
        &source_manifest(shape, incremental_selected(&connection)),
    );
    let configuration = load_source_execution(&source, connection)?;
    let child = configuration
        .plan
        .discover_streams()
        .iter()
        .position(|stream| stream.name == "order_details")
        .unwrap();
    Ok(Loaded {
        _documents: documents,
        configuration,
        child,
    })
}

fn load(shape: Shape, connection: Value) -> Loaded {
    try_load(shape, connection).unwrap_or_else(|failure| panic!("load failed: {failure:?}"))
}

#[derive(Clone, Copy, Debug)]
enum Phase {
    First,
    Second,
    Third,
    NoChanges,
    Empty,
    Failure,
    Full,
    BoundedFull,
}

/// A paged order listing and one detail request per listed id.
struct Orders {
    phase: Phase,
    parent_pages: usize,
    details: Vec<u32>,
    bad_parent: Option<Value>,
    bad_parent_envelope: Option<Value>,
    bad_detail: Option<Value>,
    empty_detail_body: bool,
    wrap_details: bool,
}

impl Orders {
    fn new(phase: Phase) -> Self {
        Self {
            phase,
            parent_pages: 0,
            details: Vec::new(),
            bad_parent: None,
            bad_parent_envelope: None,
            bad_detail: None,
            empty_detail_body: false,
            wrap_details: false,
        }
    }

    fn parents(&self) -> Vec<Value> {
        match self.phase {
            Phase::First | Phase::Full | Phase::BoundedFull => vec![
                self.bad_parent
                    .clone()
                    .unwrap_or_else(|| json!({"id":101,"updated_at":"2026-10-02T00:00:00Z"})),
                json!({"id":102,"updated_at":"2026-10-02T00:00:00Z"}),
            ],
            Phase::Second | Phase::Failure => vec![
                json!({"id":101,"updated_at":"2026-10-02T00:00:00Z"}),
                json!({"id":102,"updated_at":"2026-10-02T00:00:00Z"}),
                json!({"id":103,"updated_at":"2026-10-05T00:00:00Z"}),
            ],
            Phase::Third => vec![
                json!({"id":103,"updated_at":"2026-10-05T00:00:00Z"}),
                json!({"id":104,"updated_at":"2026-10-08T00:00:00Z"}),
            ],
            Phase::NoChanges => vec![json!({"id":104,"updated_at":"2026-10-08T00:00:00Z"})],
            Phase::Empty => vec![],
        }
    }

    /// The `updated_since` value the listing must carry, or `None` for no bound at all.
    fn expected_bound(&self) -> Option<&'static str> {
        match self.phase {
            Phase::First | Phase::Second | Phase::Failure | Phase::BoundedFull => Some(START),
            Phase::Third => Some("2026-10-03T00:00:00.000000Z"),
            Phase::NoChanges | Phase::Empty => Some("2026-10-06T00:00:00.000000Z"),
            Phase::Full => None,
        }
    }
}

fn order(id: u32) -> Value {
    let updated_at = match id {
        101 => "2026-10-01T12:00:00Z",
        102 => "2026-10-02T00:00:00Z",
        103 => "2026-10-05T00:00:00Z",
        104 => "2026-10-08T00:00:00Z",
        _ => panic!("unexpected order {id}"),
    };
    json!({"id":id,"updated_at":updated_at,"unlisted":{"keep":[true,null,"raw"]}})
}

impl HttpPort for Orders {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let url = url::Url::parse(&request.url).unwrap();
        let q: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
        if url.path() == "/v1/orders" {
            assert_eq!(q.get("per_page").map(String::as_str), Some("100"));
            assert_eq!(
                q.get("updated_since").map(String::as_str),
                self.expected_bound()
            );
            assert_eq!(
                q.get("sort").map(String::as_str),
                self.expected_bound().map(|_| "asc")
            );
            self.parent_pages += 1;
            if let Some(body) = self.bad_parent_envelope.take() {
                return Ok(reply(200, body));
            }
            let parents = self.parents();
            if parents.is_empty() {
                assert!(!q.contains_key("start_cursor"));
                return Ok(reply(200, json!({"records":[]})));
            }
            if parents.len() == 1 {
                assert!(!q.contains_key("start_cursor"));
                return Ok(reply(200, json!({"records":parents})));
            }
            if !q.contains_key("start_cursor") {
                Ok(reply(
                    200,
                    json!({"records":[parents[0].clone()],"next_cursor":PAGE_TOKEN}),
                ))
            } else {
                assert_eq!(q["start_cursor"], PAGE_TOKEN);
                Ok(reply(200, json!({"records":parents[1..]})))
            }
        } else {
            let parts: Vec<_> = url.path().trim_start_matches('/').split('/').collect();
            assert_eq!(parts.len(), 3, "unexpected detail path: {}", url.path());
            assert_eq!(&parts[..2], &["v1", "orders"]);
            let id: u32 = parts[2].parse().unwrap();
            assert!(self.parents().iter().any(|parent| parent["id"] == id));
            assert!(q.is_empty(), "a detail request carries no listing filters");
            self.details.push(id);
            if matches!(self.phase, Phase::Failure) && id == 103 {
                return Ok(reply(400, json!({"error":"synthetic detail failure"})));
            }
            if self.empty_detail_body {
                return Ok(HttpResponse {
                    status: 200,
                    headers: BTreeMap::new(),
                    body: Vec::new(),
                });
            }
            let body = match (id, self.bad_detail.clone()) {
                (101, Some(bad)) => bad,
                _ => order(id),
            };
            Ok(reply(
                200,
                if self.wrap_details {
                    json!({"data": body})
                } else {
                    body
                },
            ))
        }
    }
}

fn read(
    loaded: &Loaded,
    http: &mut Orders,
    state: BTreeMap<usize, Value>,
) -> (BTreeMap<usize, Value>, Rows) {
    let mut rows = Rows::default();
    let outcome = loaded
        .configuration
        .plan
        .execute_from_state(
            http,
            &mut Secrets,
            &mut Time::default(),
            &mut rows,
            &Limits::default(),
            state,
        )
        .unwrap();
    (outcome.next_cursor_states, rows)
}

/// The failure a manifest `FAIL` filter produces on an answer that is not what the stream
/// declares valid: status 200, no retry, one attempt.
fn assert_filter_failure(error: &ExecutionError, context: impl std::fmt::Display) {
    match error {
        ExecutionError::SourceHttp(diagnostic) => {
            assert_eq!(diagnostic.status, Some(200), "{context}");
            assert_eq!(diagnostic.action, SourceHttpAction::Fail, "{context}");
            assert_eq!(diagnostic.attempts, 1, "{context}");
            assert!(!diagnostic.retry_exhausted, "{context}");
        }
        other => panic!("{context}: expected a filter failure, got {other:?}"),
    }
}

/// Runs from empty state and returns the error together with every row delivered before it.
fn fails(loaded: &Loaded, http: &mut Orders) -> (ExecutionError, Rows) {
    let mut rows = Rows::default();
    let error = loaded
        .configuration
        .plan
        .execute_from_state(
            http,
            &mut Secrets,
            &mut Time::default(),
            &mut rows,
            &Limits::default(),
            BTreeMap::new(),
        )
        .err()
        .expect("the run must fail");
    (error, rows)
}

/// The saved cursor timestamps of the detail stream, sorted. The keys are opaque partition
/// hashes: one entry per listed id plus the parent listing's own cursor.
fn cursor_values(state: &BTreeMap<usize, Value>, child: usize) -> Vec<String> {
    let mut values: Vec<String> = state[&child]
        .as_object()
        .unwrap()
        .values()
        .map(|value| value.as_str().unwrap().to_owned())
        .collect();
    values.sort();
    values
}

#[test]
fn detail_resume_uses_paged_parent_overlap_and_only_fetches_listed_ids() {
    let loaded = load(Shape::Guarded, connection());
    let child = loaded.child;
    let discovered = loaded.configuration.plan.discover_streams();
    assert_eq!(discovered[child].primary_key, vec![vec!["id".to_owned()]]);
    assert_eq!(
        discovered[child].cursor_field.as_deref(),
        Some("updated_at")
    );
    assert!(
        discovered[child]
            .supported_sync_modes
            .contains(&SyncMode::Incremental)
    );

    let mut first = Orders::new(Phase::First);
    let (first_state, rows) = read(&loaded, &mut first, BTreeMap::new());
    assert_eq!(
        first.parent_pages, 2,
        "tied parent timestamps span both pages"
    );
    assert_eq!(first.details, vec![101, 102]);
    assert_eq!(rows.0[&child], vec![order(101), order(102)]);
    // Ids 101 and 102 plus the parent listing's own cursor, which reached October 2.
    assert_eq!(
        cursor_values(&first_state, child),
        [
            "2026-10-01T12:00:00Z",
            "2026-10-02T00:00:00Z",
            "2026-10-02T00:00:00Z"
        ]
    );

    // The saved parent cursor is October 2. Its two-day overlap would predate the configured
    // start, so the second query must be floored at October 1.
    let mut second = Orders::new(Phase::Second);
    let (second_state, rows) = read(&loaded, &mut second, first_state);
    assert_eq!(second.parent_pages, 2);
    assert_eq!(second.details, vec![101, 102, 103]);
    assert_eq!(rows.0[&child], vec![order(101), order(102), order(103)]);
    // Id 102 and the parent cursor advanced to October 5; id 103 is new.
    assert_eq!(
        cursor_values(&second_state, child),
        [
            "2026-10-01T12:00:00Z",
            "2026-10-02T00:00:00Z",
            "2026-10-05T00:00:00Z",
            "2026-10-05T00:00:00Z"
        ]
    );

    // October 5 minus the overlap gives October 3: ids 101 and 102 are now outside the window,
    // while id 103 is replayed and id 104 is new.
    let mut third = Orders::new(Phase::Third);
    let (third_state, rows) = read(&loaded, &mut third, second_state);
    assert_eq!(third.parent_pages, 2);
    assert_eq!(third.details, vec![103, 104]);
    assert_eq!(rows.0[&child], vec![order(103), order(104)]);
    assert_eq!(
        cursor_values(&third_state, child),
        [
            "2026-10-01T12:00:00Z",
            "2026-10-02T00:00:00Z",
            "2026-10-05T00:00:00Z",
            "2026-10-08T00:00:00Z",
            "2026-10-08T00:00:00Z"
        ]
    );

    // A no-change scan still replays ids inside the lookback window.
    let mut unchanged = Orders::new(Phase::NoChanges);
    let (next, rows) = read(&loaded, &mut unchanged, third_state.clone());
    assert_eq!(unchanged.parent_pages, 1);
    assert_eq!(unchanged.details, vec![104]);
    assert_eq!(rows.0[&child], vec![order(104)]);
    assert_eq!(next[&child], third_state[&child]);

    // An empty listing causes no detail request and does not advance or discard the saved state.
    let mut empty = Orders::new(Phase::Empty);
    let (next, rows) = read(&loaded, &mut empty, third_state.clone());
    assert_eq!(empty.parent_pages, 1);
    assert!(empty.details.is_empty());
    assert!(rows.0.values().all(Vec::is_empty));
    assert_eq!(next[&child], third_state[&child]);
}

#[test]
fn failed_detail_aborts_the_run_and_replay_reads_the_same_changed_ids() {
    let loaded = load(Shape::Guarded, connection());
    let child = loaded.child;
    let (state, _) = read(&loaded, &mut Orders::new(Phase::First), BTreeMap::new());

    // Id 103 answers 400: the run fails at once, with no retry and no cursor outcome.
    let mut failed = Orders::new(Phase::Failure);
    let mut failed_rows = Rows::default();
    let error = loaded
        .configuration
        .plan
        .execute_from_state(
            &mut failed,
            &mut Secrets,
            &mut Time::default(),
            &mut failed_rows,
            &Limits::default(),
            state.clone(),
        )
        .err()
        .expect("a detail error must not produce a cursor outcome");
    match error {
        ExecutionError::SourceHttp(diagnostic) => {
            assert_eq!(diagnostic.status, Some(400));
            assert_eq!(diagnostic.action, SourceHttpAction::Fail);
            assert_eq!(diagnostic.attempts, 1);
        }
        other => panic!("expected the 400 as a source failure, got {other:?}"),
    }
    assert_eq!(failed.parent_pages, 2);
    assert_eq!(failed.details, vec![101, 102, 103], "no retry of a 400");
    let delivered = failed_rows.0.get(&child).cloned().unwrap_or_default();
    assert!(
        !delivered.contains(&order(103)),
        "the failing id delivers nothing: {delivered:?}"
    );

    // The caller still holds the saved state, so replay lists and reads the same changed ids.
    let mut replay = Orders::new(Phase::Second);
    let (next, rows) = read(&loaded, &mut replay, state.clone());
    assert_eq!(replay.parent_pages, 2);
    assert_eq!(replay.details, vec![101, 102, 103]);
    assert_eq!(rows.0[&child], vec![order(101), order(102), order(103)]);

    // The replay equals an uninterrupted run from the same state on a fresh plan: the failed
    // run left nothing behind.
    let fresh = load(Shape::Guarded, connection());
    let (control, control_rows) = read(&fresh, &mut Orders::new(Phase::Second), state);
    assert_eq!(next[&child], control[&child]);
    assert_eq!(rows.0[&child], control_rows.0[&fresh.child]);
    assert_eq!(
        cursor_values(&next, child),
        [
            "2026-10-01T12:00:00Z",
            "2026-10-02T00:00:00Z",
            "2026-10-05T00:00:00Z",
            "2026-10-05T00:00:00Z"
        ]
    );
}

#[test]
fn incremental_requires_both_the_flag_and_start_date_and_full_refresh_fallback_scans_all() {
    for config in [
        json!({"start_date":"2026-10-01T00:00:00Z"}),
        json!({"order_details_incremental":false,"start_date":"2026-10-01T00:00:00Z"}),
        json!({"order_details_incremental":true}),
    ] {
        let mut selected = connection();
        selected["config"] = config.clone();
        let failure = try_load(Shape::Guarded, selected)
            .err()
            .unwrap_or_else(|| panic!("incremental selection must be refused for {config}"));
        let codes: Vec<_> = failure
            .0
            .iter()
            .map(|d| (d.code.to_string(), d.path.to_string()))
            .collect();
        assert_eq!(
            codes,
            vec![(
                "RNL-SYNC-MODE-INCOMPATIBLE".to_owned(),
                "/streams/0/sync_mode".to_owned()
            )],
            "{config}"
        );
    }

    let mut config = connection();
    config["config"]["order_details_incremental"] = json!(false);
    config["streams"][0]["sync_mode"] = json!("full_refresh");
    let loaded = load(Shape::Guarded, config);
    let child = loaded.child;
    let discovered = loaded.configuration.plan.discover_streams();
    assert!(discovered[child].primary_key.is_empty());
    assert!(
        !discovered[child]
            .supported_sync_modes
            .contains(&SyncMode::Incremental)
    );
    assert_eq!(
        discovered[child].json_schema.as_ref().unwrap(),
        &json!({"type":"object","additionalProperties":true})
    );
    let mut full = Orders::new(Phase::Full);
    let (state, rows) = read(&loaded, &mut full, BTreeMap::new());
    assert_eq!(full.parent_pages, 2);
    assert_eq!(full.details, vec![101, 102]);
    assert_eq!(rows.0[&child], vec![order(101), order(102)]);
    assert!(state.is_empty());
}

#[test]
fn full_refresh_with_the_flag_still_bounds_the_parent_listing() {
    let mut config = connection();
    config["streams"][0]["sync_mode"] = json!("full_refresh");
    let loaded = load(Shape::Guarded, config);
    let child = loaded.child;
    let mut bounded = Orders::new(Phase::BoundedFull);
    let (state, rows) = read(&loaded, &mut bounded, BTreeMap::new());
    assert_eq!(bounded.parent_pages, 2);
    assert_eq!(bounded.details, vec![101, 102]);
    assert_eq!(rows.0[&child], vec![order(101), order(102)]);
    assert!(state.is_empty());
}

#[test]
fn malformed_detail_timestamp_strings_are_delivered_without_a_cursor() {
    let loaded = load(Shape::Guarded, connection());
    let child = loaded.child;
    let bad_row = json!({"id":101,"updated_at":"not-a-timestamp"});
    let mut http = Orders::new(Phase::First);
    http.bad_detail = Some(bad_row.clone());
    let (state, rows) = read(&loaded, &mut http, BTreeMap::new());
    assert_eq!(http.parent_pages, 2);
    assert_eq!(http.details, vec![101, 102]);
    assert_eq!(rows.0[&child], vec![bad_row, order(102)]);
    // The malformed detail creates no partition cursor, while the valid sibling still advances
    // the saved parent and its own partition.
    assert_eq!(
        cursor_values(&state, child),
        ["2026-10-02T00:00:00Z", "2026-10-02T00:00:00Z"]
    );
}

#[test]
fn guarded_detail_responses_that_are_not_one_matching_object_fail_before_a_cursor_outcome() {
    let loaded = load(Shape::Guarded, connection());
    let invalid = [
        json!({}),
        Value::Null,
        json!([]),
        json!([order(101)]),
        json!({"id":102,"updated_at":"2026-10-02T00:00:00Z"}),
        json!({"id":null,"updated_at":"2026-10-02T00:00:00Z"}),
        json!({"id":101}),
        json!({"id":101,"updated_at":null}),
        json!({"id":101,"updated_at":7}),
    ];
    for body in invalid {
        let mut http = Orders::new(Phase::First);
        http.bad_detail = Some(body.clone());
        let (error, rows) = fails(&loaded, &mut http);
        assert_filter_failure(&error, format!("bad detail response {body}"));
        assert_eq!(http.parent_pages, 2);
        assert_eq!(http.details, vec![101]);
        assert!(rows.0.is_empty(), "nothing is delivered: {body}");
    }
    let mut http = Orders::new(Phase::First);
    http.empty_detail_body = true;
    let (error, rows) = fails(&loaded, &mut http);
    assert_filter_failure(&error, "an empty detail body");
    assert!(rows.0.is_empty());
    assert_eq!(http.details, vec![101]);
}

fn unguarded_read(shape: Shape, bad_detail: Option<Value>, wrap: bool) -> Rows {
    let mut config = connection();
    config["streams"][0]["sync_mode"] = json!("full_refresh");
    config["config"] = json!({});
    let loaded = load(shape, config);
    let mut http = Orders::new(Phase::Full);
    http.bad_detail = bad_detail;
    http.wrap_details = wrap;
    let mut rows = Rows::default();
    loaded
        .configuration
        .plan
        .execute_from_state(
            &mut http,
            &mut Secrets,
            &mut Time::default(),
            &mut rows,
            &Limits::default(),
            BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(http.details, vec![101, 102]);
    rows
}

#[test]
fn unguarded_detail_extraction_accepts_object_wrapped_object_and_list_of_one() {
    let delivered = |rows: Rows| rows.0.into_values().next().unwrap_or_default();
    // The body is the record.
    assert_eq!(
        delivered(unguarded_read(Shape::Object, None, false)),
        vec![order(101), order(102)]
    );
    // The record sits under `data`.
    assert_eq!(
        delivered(unguarded_read(Shape::Wrapped, None, true)),
        vec![order(101), order(102)]
    );
    // A list of one record yields that record.
    assert_eq!(
        delivered(unguarded_read(
            Shape::Object,
            Some(json!([order(101)])),
            false
        )),
        vec![order(101), order(102)]
    );
}

#[test]
fn unguarded_detail_extraction_of_an_empty_list_yields_no_record_for_that_id() {
    let rows = unguarded_read(Shape::Object, Some(json!([])), false);
    assert_eq!(
        rows.0.into_values().next().unwrap_or_default(),
        vec![order(102)]
    );
}

#[test]
fn malformed_parent_envelopes_fail_before_any_detail_request() {
    let loaded = load(Shape::Guarded, connection());
    for body in [
        Value::Null,
        json!([]),
        json!({}),
        json!({"records":null}),
        json!({"records":{}}),
        json!({"records":"not-an-array"}),
    ] {
        let mut http = Orders::new(Phase::First);
        http.bad_parent_envelope = Some(body.clone());
        let (error, rows) = fails(&loaded, &mut http);
        assert_filter_failure(&error, format!("bad parent response {body}"));
        assert_eq!(http.parent_pages, 1);
        assert!(http.details.is_empty());
        assert!(rows.0.is_empty());
    }
}

#[test]
fn incremental_parent_rejects_missing_null_and_invalid_cursor_before_details() {
    let loaded = load(Shape::Guarded, connection());
    for value in [None, Some(Value::Null), Some(json!("not-a-timestamp"))] {
        let mut bad_row = json!({"id":101});
        if let Some(value) = value {
            bad_row["updated_at"] = value;
        }
        let mut http = Orders::new(Phase::First);
        http.bad_parent = Some(bad_row);
        let (error, rows) = fails(&loaded, &mut http);
        assert_eq!(error, ExecutionError::Response);
        assert!(http.details.is_empty());
        assert!(rows.0.is_empty());
    }
}
