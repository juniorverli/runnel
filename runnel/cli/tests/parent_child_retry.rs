#![cfg(all(feature = "http", feature = "gcs"))]

//! Retry of parent and detail requests on 429 and 5xx in a parent/child (substream)
//! read through the object commit path, alongside incremental dedup and failure rollback.

#[path = "unit/tests.rs"]
#[allow(dead_code)]
mod support;

use chrono::{DateTime, Utc};
use runnel_core::{
    commit::{self, CommitControlPort, LeasePolicy, TerminalStatus},
    execution::{
        Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, NeverCancelled,
        SecretPort, SecretValue, safe_url,
    },
};
use runnel_formats::{BatchLimits, ConfiguredRecordSink};
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};
use support::{FixtureDir, Store};

const CONNECTION: &str = "order-details-incremental-retry";
const STREAM: &str = "[null,\"order_details\"]";
const PAGE_TOKEN: &str = "next-orders";
/// The cursors a first run commits: orders 101 and 102 and the listing.
const FIRST_DATES: [&str; 3] = [
    "2026-10-10T00:00:00Z",
    "2026-10-15T00:00:00Z",
    "2026-10-15T00:00:00Z",
];
/// The cursors after the second run: 102 and the listing advanced, 103 is new.
const SECOND_DATES: [&str; 4] = [
    "2026-10-10T00:00:00Z",
    "2026-10-16T00:00:00Z",
    "2026-10-19T00:00:00Z",
    "2026-10-19T00:00:00Z",
];
const TIMEOUT: Duration = Duration::from_secs(5);
const MAX_BYTES: usize = 2 * 1024 * 1024;

// The shared support module calls these two items by crate path.
// The same signature as the binary's `register_destinations`, so the shared support module
// (`tests/unit/tests.rs`) compiles against either one.
fn register_destinations() -> Result<(), &'static str> {
    runnel_gcs::register_gcs().unwrap();
    Ok(())
}

fn register_rules() {
    use runnel_core::secrets::{Segment, SlashPathSyntax, register_syntax};
    const SECRET_MANAGER: SlashPathSyntax = SlashPathSyntax::new(
        "secret-manager",
        &[
            Segment::Literal("projects"),
            Segment::Any,
            Segment::Literal("secrets"),
            Segment::Any,
            Segment::Literal("versions"),
            Segment::Any,
        ],
        Some(1),
    );
    register_syntax(std::sync::Arc::new(SECRET_MANAGER));
}

fn source_manifest() -> Value {
    let retry = |rules: Value| {
        json!({
            "rules": [
                {"action": "retry", "http_codes": [408, 429, 500, 502, 503, 504]},
                rules
            ]
        })
    };
    let auth = json!({
        "type": "api_key",
        "header": "Authorization",
        "token": "Token {{ config['api_key'] }}"
    });
    let cursor = json!({
        "cursor_field": "updated_at",
        "format": "%Y-%m-%dT%H:%M:%S.%fZ",
        "read_formats": ["%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S.%fZ"],
        "start": {"template": "{{ config['start_date'] }}"},
        "lookback": "{{ config.get('lookback_window', 'P2D') }}"
    });
    let mut parent_cursor = cursor.clone();
    parent_cursor["start_param"] = json!("updated_since");
    parent_cursor["inject_into"] = json!("request_parameter");
    let parent = json!({
        "name": "orders",
        "path": "orders",
        "method": "GET",
        "params": {"per_page": "100", "sort": "asc"},
        "auth": auth.clone(),
        "incremental": parent_cursor,
        "pagination": {
            "type": "cursor",
            "expression": "{{ response.get('next_cursor') }}",
            "stop_condition": "{{ not response.get('next_cursor') }}",
            "inject_into": "request_parameter",
            "param": "start_cursor"
        },
        "records_path": ["records"],
        "retry": retry(json!({
            "action": "fail",
            "predicate": "{{ response is not mapping or response.get('records') is not sequence or response.get('records') is string }}"
        })),
        "schema": {
            "type": "object",
            "additionalProperties": true,
            "properties": {"id": {"type": "integer"}, "updated_at": {"type": "string"}}
        }
    });
    // The detail stream keeps one cursor for each order: native manifests do not share one
    // cursor across the partitions of a child (`global_substream_cursor` is always off).
    let detail = json!({
        "name": "order_details",
        "path": "orders/{{ stream_partition['id'] }}",
        "method": "GET",
        "primary_key": [["id"]],
        "auth": auth,
        "incremental": cursor,
        "partitions": {"resolve": {
            "parent_stream": "orders",
            "parent_key": "id",
            "param": "id",
            "inject_into": "path",
            "incremental_dependency": true
        }},
        "records_path": [],
        "retry": retry(json!({
            "action": "fail",
            "predicate": "{{ response is not mapping or not response or response.get('id') is none or response.get('id') | string != request_url.split('/')[-1] or response.get('updated_at') is not string }}"
        })),
        "schema": {
            "type": "object",
            "additionalProperties": true,
            "required": ["id", "updated_at"],
            "properties": {"id": {"type": "integer"}, "updated_at": {"type": "string"}}
        }
    });
    json!({
        "api_version": "runnel/v1",
        "kind": "manifest",
        "id": "orders-api",
        "version": "0.1.0",
        "base_url": "https://api.example.invalid/v1/",
        "config_schema": {
            "type": "object",
            "additionalProperties": false,
            "required": ["api_key", "start_date"],
            "properties": {
                "api_key": {"type": "string", "secret": true},
                "start_date": {"type": "string", "format": "date-time"},
                "lookback_window": {"type": "string", "default": "P2D"}
            }
        },
        "check": {"stream_names": ["orders"]},
        "streams": [parent, detail]
    })
}

fn load(dir: &FixtureDir) -> runnel_core::ValidatedConfiguration {
    let source = dir.write("source.json", &source_manifest().to_string());
    let connection = dir.write(
        "connection.yaml",
        &format!(
            "id: {CONNECTION}\nstreams:\n- name: order_details\n  sync_mode: incremental\nconfig:\n  start_date: '2026-10-01T00:00:00Z'\n  lookback_window: P2D\nsecrets:\n  api_key: projects/12345/secrets/example-api-key/versions/latest\n"
        ),
    );
    let destination = dir.write(
        "destination.yaml",
        r#"
type: gcs
bucket: example-bucket
prefix: fixture/order-details/
format: parquet
write_mode: append_deduped
date_partitioning:
  source_path: [updated_at]
  source_type: date-time
schema:
  type: object
  additionalProperties: true
  required: [id, updated_at]
  properties:
    id: {type: integer}
    updated_at: {type: string, format: date-time}
"#,
    );
    support::load_files(&source, &connection, &destination)
        .unwrap_or_else(|error| panic!("parent/child retry fixture must load: {error:?}"))
}

#[derive(Default)]
struct Time(Duration);
impl Clock for Time {
    fn now(&self) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-11-05T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
            + chrono::Duration::from_std(self.0).unwrap()
    }
    fn elapsed(&self) -> Duration {
        self.0
    }
    fn sleep(&mut self, delay: Duration) {
        self.0 += delay;
    }
}

struct Secrets;
impl SecretPort for Secrets {
    fn access(&mut self, reference: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        let (secret, _) = reference.rsplit_once("/versions/").unwrap();
        Ok(SecretValue {
            version: format!("{secret}/versions/1"),
            value: "fixture-secret".into(),
        })
    }
}

#[derive(Clone, Copy, Debug)]
enum Phase {
    First,
    Second,
    MissingTimestamp,
    NullTimestamp,
    InvalidTimestamp,
    FailedDetail,
    EmptyDetail,
    NullDetail,
    ArrayDetail,
    MismatchedDetailId,
    MissingParentTimestamp,
    NullParentTimestamp,
    InvalidParentTimestamp,
    NullParentRecords,
    MissingParentRecords,
    TransientParent(u16),
    TransientDetail(u16),
    Retry,
}

struct OrdersApi {
    phase: Phase,
    parent_pages: usize,
    details: Vec<u32>,
    transient_failures: usize,
}

impl OrdersApi {
    fn new(phase: Phase) -> Self {
        Self {
            phase,
            parent_pages: 0,
            details: Vec::new(),
            transient_failures: 0,
        }
    }

    fn parents(&self) -> Vec<Value> {
        let mut parents = match self.phase {
            Phase::First => vec![
                json!({"id":101,"updated_at":"2026-10-10T00:00:00Z"}),
                json!({"id":102,"updated_at":"2026-10-15T00:00:00Z"}),
            ],
            Phase::Second | Phase::TransientParent(_) | Phase::TransientDetail(_) => vec![
                json!({"id":102,"updated_at":"2026-10-16T00:00:00Z"}),
                json!({"id":103,"updated_at":"2026-10-19T00:00:00Z"}),
            ],
            _ => vec![
                json!({"id":102,"updated_at":"2026-10-20T00:00:00Z"}),
                json!({"id":104,"updated_at":"2026-10-22T00:00:00Z"}),
            ],
        };
        match self.phase {
            Phase::MissingParentTimestamp => {
                parents[1].as_object_mut().unwrap().remove("updated_at");
            }
            Phase::NullParentTimestamp => parents[1]["updated_at"] = Value::Null,
            Phase::InvalidParentTimestamp => {
                parents[1]["updated_at"] = json!("not-a-timestamp");
            }
            _ => {}
        }
        parents
    }

    fn expected_bound(&self) -> &'static str {
        match self.phase {
            Phase::First => "2026-10-01T00:00:00.000000Z",
            Phase::Second | Phase::TransientParent(_) | Phase::TransientDetail(_) => {
                "2026-10-13T00:00:00.000000Z"
            }
            _ => "2026-10-17T00:00:00.000000Z",
        }
    }

    fn detail(&self, id: u32) -> Value {
        let (updated_at, name) = match (self.phase, id) {
            (Phase::First, 101) => ("2026-10-10T00:00:00Z", "first-101"),
            (Phase::First, 102) => ("2026-10-15T00:00:00Z", "first-102"),
            (Phase::Second | Phase::TransientParent(_) | Phase::TransientDetail(_), 102) => {
                ("2026-10-16T00:00:00Z", "second-102")
            }
            (Phase::Second | Phase::TransientParent(_) | Phase::TransientDetail(_), 103) => {
                ("2026-10-19T00:00:00Z", "second-103")
            }
            (_, 102) => ("2026-10-20T00:00:00Z", "retry-102"),
            (_, 104) => ("2026-10-22T00:00:00Z", "retry-104"),
            _ => panic!("unexpected detail {id} in {:?}", self.phase),
        };
        let mut detail = json!({
            "id": id,
            "updated_at": updated_at,
            "name": name,
            "attributes": {"preserved": [true, null, "example"]}
        });
        if id == 104 {
            match self.phase {
                Phase::EmptyDetail => return json!({}),
                Phase::NullDetail => return Value::Null,
                Phase::ArrayDetail => return json!([]),
                Phase::MismatchedDetailId => detail["id"] = json!(999),
                Phase::MissingTimestamp => {
                    detail.as_object_mut().unwrap().remove("updated_at");
                }
                Phase::NullTimestamp => detail["updated_at"] = Value::Null,
                Phase::InvalidTimestamp => detail["updated_at"] = json!("not-a-timestamp"),
                _ => {}
            }
        }
        detail
    }
}

fn reply(status: u16, body: Value) -> HttpResponse {
    HttpResponse {
        status,
        headers: BTreeMap::new(),
        body: serde_json::to_vec(&body).unwrap(),
    }
}

impl HttpPort for OrdersApi {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let url = safe_url(&request.url).unwrap();
        let pairs: Vec<_> = url.query_pairs().into_owned().collect();
        let query: BTreeMap<_, _> = pairs.iter().cloned().collect();
        assert_eq!(pairs.len(), query.len(), "duplicate query parameters");
        if url.path() == "/v1/orders" {
            assert_eq!(query["per_page"], "100");
            assert_eq!(query["sort"], "asc");
            assert_eq!(query["updated_since"], self.expected_bound());
            self.parent_pages += 1;
            let parents = self.parents();
            if let Some(cursor) = query.get("start_cursor") {
                assert_eq!(cursor, PAGE_TOKEN);
                let body = match self.phase {
                    Phase::NullParentRecords => json!({"records":null}),
                    Phase::MissingParentRecords => json!({"unexpected":"missing records"}),
                    _ => json!({"records":[parents[1].clone()]}),
                };
                Ok(reply(200, body))
            } else {
                if let Phase::TransientParent(status) = self.phase
                    && self.transient_failures == 0
                {
                    self.transient_failures += 1;
                    // Invalid as a successful listing so the first retry filter must win.
                    return Ok(reply(status, json!({})));
                }
                Ok(reply(
                    200,
                    json!({"records":[parents[0].clone()],"next_cursor":PAGE_TOKEN}),
                ))
            }
        } else {
            let id: u32 = url
                .path()
                .strip_prefix("/v1/orders/")
                .expect("unexpected request path")
                .parse()
                .unwrap();
            assert!(self.parents().iter().any(|parent| parent["id"] == id));
            assert!(query.is_empty(), "detail must not receive listing filters");
            self.details.push(id);
            if let Phase::TransientDetail(status) = self.phase
                && id == 102
                && self.transient_failures == 0
            {
                self.transient_failures += 1;
                // Invalid as a successful detail so the first retry filter must win.
                return Ok(reply(status, json!({})));
            }
            if matches!(self.phase, Phase::FailedDetail) && id == 104 {
                return Ok(reply(400, json!({"error":"fixture detail failure"})));
            }
            Ok(reply(200, self.detail(id)))
        }
    }
}

fn run(
    loaded: &runnel_core::ValidatedConfiguration,
    store: &mut Store,
    run_id: &str,
    http: &mut OrdersApi,
) -> Result<(commit::RunManifest, bool), commit::RunFailure> {
    let objects = store.clone();
    commit::run_object_with_ports(
        loaded,
        run_id,
        "attempt",
        "worker",
        &Limits {
            requests: 32,
            pages: 32,
            records: 64,
            response_bytes: MAX_BYTES,
            total_bytes: MAX_BYTES,
            retries: 1,
            ..Limits::default()
        },
        |destination| {
            let selected = loaded
                .plan
                .selected_stream_descriptors()
                .iter()
                .map(|stream| stream.source_index)
                .collect::<Vec<_>>();
            ConfiguredRecordSink::new_for_selection(
                objects,
                destination,
                CONNECTION.into(),
                run_id.into(),
                "attempt".into(),
                BatchLimits {
                    records: 1,
                    bytes: MAX_BYTES,
                    upload_timeout: TIMEOUT,
                },
                &selected,
            )
        },
        store,
        http,
        &mut Secrets,
        &mut Time::default(),
        &NeverCancelled,
        LeasePolicy::new(
            Duration::from_secs(30),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(300),
            Duration::from_secs(10),
        )
        .unwrap(),
    )
}

fn succeeded(result: Result<(commit::RunManifest, bool), commit::RunFailure>) {
    let (manifest, reused) = result.expect("object run must complete");
    assert!(!reused);
    assert_eq!(manifest.status, TerminalStatus::Succeeded, "{manifest:?}");
}

fn pointer(store: &mut Store) -> commit::CommitPointer {
    let object = store
        .read(
            &format!("connections/{CONNECTION}/commit-pointer.json"),
            TIMEOUT,
        )
        .unwrap()
        .unwrap();
    commit::decode_pointer(&object.bytes).unwrap()
}

/// The committed cursor timestamps of the stream, sorted. The keys are opaque partition hashes.
fn cursor_dates(pointer: &commit::CommitPointer) -> Vec<String> {
    let mut dates: Vec<String> = pointer.cursor_states[STREAM]
        .value
        .as_object()
        .unwrap()
        .values()
        .map(|value| value.as_str().unwrap().to_owned())
        .collect();
    dates.sort();
    dates
}

fn rows(store: &mut Store) -> BTreeMap<i64, Value> {
    let view = commit::resolve_stream_view(store, CONNECTION, STREAM, TIMEOUT)
        .unwrap()
        .expect("published stream view");
    assert!(!view.objects.is_empty());
    let mut rows = BTreeMap::new();
    for object in view.objects {
        assert!(object.path.ends_with(".parquet"), "{}", object.path);
        let bytes = store.read_output(&object, MAX_BYTES, TIMEOUT).unwrap();
        for row in runnel_formats::decode_parquet_records(&bytes, MAX_BYTES, 64).unwrap() {
            let updated_at = row["updated_at"].as_str().unwrap();
            assert!(
                object
                    .path
                    .contains(&format!("/partition_date={}/", &updated_at[..10])),
                "object {} has record with updated_at {updated_at}",
                object.path
            );
            let payload: Value =
                serde_json::from_str(row["_runnel_data_json"].as_str().unwrap()).unwrap();
            assert_eq!(
                payload["attributes"]["preserved"],
                json!([true, null, "example"])
            );
            let id = row["id"].as_i64().unwrap();
            assert!(rows.insert(id, payload).is_none(), "duplicate order {id}");
        }
    }
    rows
}

fn names(rows: &BTreeMap<i64, Value>) -> BTreeMap<i64, String> {
    rows.iter()
        .map(|(id, row)| (*id, row["name"].as_str().unwrap().to_owned()))
        .collect()
}

#[test]
fn parent_detail_commits_incrementally_and_failures_preserve_the_published_view() {
    register_rules();
    let dir = FixtureDir::new();
    let loaded = load(&dir);
    let mut store = Store::default();

    let mut first = OrdersApi::new(Phase::First);
    succeeded(run(&loaded, &mut store, "first", &mut first));
    assert_eq!((first.parent_pages, first.details), (2, vec![101, 102]));
    let first_pointer = pointer(&mut store);
    assert_eq!(cursor_dates(&first_pointer), FIRST_DATES);
    assert_eq!(
        names(&rows(&mut store)),
        BTreeMap::from([(101, "first-101".into()), (102, "first-102".into())])
    );

    let mut second = OrdersApi::new(Phase::Second);
    succeeded(run(&loaded, &mut store, "second", &mut second));
    assert_eq!((second.parent_pages, second.details), (2, vec![102, 103]));
    let before_failure = pointer(&mut store);
    assert_eq!(cursor_dates(&before_failure), SECOND_DATES);
    let published = rows(&mut store);
    assert_eq!(
        names(&published),
        BTreeMap::from([
            (101, "first-101".into()),
            (102, "second-102".into()),
            (103, "second-103".into()),
        ])
    );

    for (run_id, phase) in [
        ("missing-timestamp", Phase::MissingTimestamp),
        ("null-timestamp", Phase::NullTimestamp),
        ("invalid-timestamp", Phase::InvalidTimestamp),
        ("failed-detail", Phase::FailedDetail),
        ("empty-detail", Phase::EmptyDetail),
        ("null-detail", Phase::NullDetail),
        ("array-detail", Phase::ArrayDetail),
        ("mismatched-detail-id", Phase::MismatchedDetailId),
        ("missing-parent-timestamp", Phase::MissingParentTimestamp),
        ("null-parent-timestamp", Phase::NullParentTimestamp),
        ("invalid-parent-timestamp", Phase::InvalidParentTimestamp),
        ("null-parent-records", Phase::NullParentRecords),
        ("missing-parent-records", Phase::MissingParentRecords),
    ] {
        let mut failed = OrdersApi::new(phase);
        let result = run(&loaded, &mut store, run_id, &mut failed);
        assert_eq!(commit::run_outcome_state(&result).0, "failed", "{phase:?}");
        let expected_details = if matches!(
            phase,
            Phase::MissingParentTimestamp
                | Phase::NullParentTimestamp
                | Phase::InvalidParentTimestamp
                | Phase::NullParentRecords
                | Phase::MissingParentRecords
        ) {
            vec![]
        } else {
            vec![102, 104]
        };
        assert_eq!((failed.parent_pages, failed.details), (2, expected_details));
        let after_failure = pointer(&mut store);
        assert_eq!(after_failure.streams, before_failure.streams, "{phase:?}");
        assert_eq!(
            after_failure.cursor_states, before_failure.cursor_states,
            "{phase:?}"
        );
        assert_eq!(rows(&mut store), published, "{phase:?}");
    }

    let mut retry = OrdersApi::new(Phase::Retry);
    succeeded(run(&loaded, &mut store, "retry", &mut retry));
    assert_eq!((retry.parent_pages, retry.details), (2, vec![102, 104]));
    let recovered = pointer(&mut store);
    assert_eq!(
        cursor_dates(&recovered),
        [
            "2026-10-10T00:00:00Z",
            "2026-10-19T00:00:00Z",
            "2026-10-20T00:00:00Z",
            "2026-10-22T00:00:00Z",
            "2026-10-22T00:00:00Z"
        ]
    );
    assert_eq!(
        names(&rows(&mut store)),
        BTreeMap::from([
            (101, "first-101".into()),
            (102, "retry-102".into()),
            (103, "second-103".into()),
            (104, "retry-104".into()),
        ])
    );
}

#[test]
fn response_guards_retry_transient_parent_and_detail_errors() {
    register_rules();
    let dir = FixtureDir::new();
    let loaded = load(&dir);
    for status in [429, 500, 502, 503, 504] {
        for parent in [true, false] {
            let mut store = Store::default();
            let mut first = OrdersApi::new(Phase::First);
            succeeded(run(&loaded, &mut store, "first", &mut first));
            let before = pointer(&mut store);

            let phase = if parent {
                Phase::TransientParent(status)
            } else {
                Phase::TransientDetail(status)
            };
            let mut transient = OrdersApi::new(phase);
            succeeded(run(&loaded, &mut store, "transient", &mut transient));
            assert_eq!(transient.transient_failures, 1, "{phase:?}");
            assert_eq!(
                transient.parent_pages,
                if parent { 3 } else { 2 },
                "{phase:?}"
            );
            assert_eq!(
                transient.details,
                if parent {
                    vec![102, 103]
                } else {
                    vec![102, 102, 103]
                },
                "{phase:?}"
            );
            assert_eq!(cursor_dates(&before), FIRST_DATES, "{phase:?}");
            assert_eq!(
                cursor_dates(&pointer(&mut store)),
                SECOND_DATES,
                "{phase:?}"
            );
            assert_eq!(
                names(&rows(&mut store)),
                BTreeMap::from([
                    (101, "first-101".into()),
                    (102, "second-102".into()),
                    (103, "second-103".into()),
                ]),
                "{phase:?}"
            );
        }
    }
}
