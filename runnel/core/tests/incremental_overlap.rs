//! A server-side bounded incremental listing that pages: the overlap window re-reads late
//! rows, the saved cursor is the first maximum in the listing and never moves backwards,
//! an empty read proposes no cursor, and a saved cursor near the configured start cannot
//! widen the request before it. A listing with no sort parameter pages in any order.
//! Everything runs against a scripted fake transport.
mod common;

use common::scripted::{Documents, Rows, Secrets, Time, reply};
use runnel_core::{
    SourceExecutionConfiguration,
    execution::{ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits},
    load_source_execution,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};

const SORTED: &str = "orders";
const UNSORTED: &str = "archived_orders";
const CURSOR: &str = "opaque+/=&? #ü%2F";
const CURSOR_THIRD_PAGE: &str = "different-opaque-token+/=?";
const START: &str = "2026-10-01T00:00:00.000000Z";

fn listing(name: &str, sorted: bool) -> Value {
    let mut parameters = json!({"per_page": "100"});
    if sorted {
        parameters["sort"] = json!("asc");
    }
    json!({
        "type": "DeclarativeStream",
        "name": name,
        "primary_key": "id",
        "retriever": {
            "type": "SimpleRetriever",
            "requester": {
                "type": "HttpRequester",
                "url_base": "https://api.example.com/v1/",
                "path": name,
                "http_method": "GET",
                "request_parameters": parameters,
                "authenticator": {
                    "type": "ApiKeyAuthenticator",
                    "api_token": "Token {{ config['api_key'] }}",
                    "inject_into": {"type": "RequestOption", "inject_into": "header", "field_name": "Authorization"}
                }
            },
            "paginator": {
                "type": "DefaultPaginator",
                "pagination_strategy": {
                    "type": "CursorPagination",
                    "cursor_value": "{{ response.get('next_cursor') }}",
                    "stop_condition": "{{ not response.get('next_cursor') }}"
                },
                "page_token_option": {"type": "RequestOption", "inject_into": "request_parameter", "field_name": "start_cursor"}
            },
            "record_selector": {
                "type": "RecordSelector",
                "extractor": {"type": "DpathExtractor", "field_path": ["records"]}
            }
        },
        "incremental_sync": {
            "type": "DatetimeBasedCursor",
            "cursor_field": "updated_at",
            "datetime_format": "%Y-%m-%dT%H:%M:%S.%fZ",
            "cursor_datetime_formats": ["%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%dT%H:%M:%S.%f%z"],
            "start_datetime": "{{ config['start_date'] }}",
            "lookback_window": "PT30M",
            "start_time_option": {
                "type": "RequestOption",
                "inject_into": "request_parameter",
                "field_name": "updated_since"
            }
        },
        "schema_loader": {
            "type": "InlineSchemaLoader",
            "schema": {"type": "object", "additionalProperties": true}
        }
    })
}

fn source_manifest() -> Value {
    json!({
        "type": "DeclarativeSource",
        "version": "0.1.0",
        "spec": {
            "type": "Spec",
            "connection_specification": {
                "type": "object",
                "additionalProperties": false,
                "required": ["api_key", "start_date"],
                "properties": {
                    "api_key": {"type": "string", "secret": true},
                    "start_date": {"type": "string", "format": "date-time"}
                }
            }
        },
        "check": {"type": "CheckStream", "stream_names": [SORTED]},
        "streams": [listing(SORTED, true), listing(UNSORTED, false)]
    })
}

struct Project {
    _documents: Documents,
    loaded: SourceExecutionConfiguration,
    stream: usize,
    sorted: bool,
}

fn load(name: &str) -> Project {
    let documents = Documents::new();
    let source = documents.write("source", &source_manifest());
    let loaded = load_source_execution(
        &source,
        json!({
            "id": "incremental-overlap-example",
            "streams": [{"name": name, "sync_mode": "incremental"}],
            "config": {"start_date": "2026-10-01T00:00:00Z"},
            "secrets": {
                "api_key": "projects/12345/secrets/example-api-key/versions/latest"
            }
        }),
    )
    .unwrap();
    let stream = loaded
        .plan
        .discover_streams()
        .iter()
        .position(|stream| stream.name == name)
        .unwrap();
    Project {
        _documents: documents,
        loaded,
        stream,
        sorted: name == SORTED,
    }
}

/// Serves the given pages in order, and checks the lower bound, the sort parameter and the
/// page token of every request.
struct Delta {
    resource: &'static str,
    sorted: bool,
    lower_bound: &'static str,
    pages: Vec<Value>,
    requests: usize,
}

impl Delta {
    fn new(project: &Project, lower_bound: &'static str, pages: Vec<Value>) -> Self {
        Self {
            resource: if project.sorted { SORTED } else { UNSORTED },
            sorted: project.sorted,
            lower_bound,
            pages,
            requests: 0,
        }
    }
}

impl HttpPort for Delta {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let url = url::Url::parse(&request.url).unwrap();
        assert_eq!(url.path(), format!("/v1/{}", self.resource));
        let query: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
        assert_eq!(query["updated_since"], self.lower_bound);
        assert_eq!(
            query.get("sort").map(String::as_str),
            self.sorted.then_some("asc")
        );
        assert_eq!(query["per_page"], "100");
        let token = match self.requests {
            0 => None,
            1 => Some(CURSOR),
            2 => Some(CURSOR_THIRD_PAGE),
            _ => panic!("no extra pages"),
        };
        assert_eq!(query.get("start_cursor").map(String::as_str), token);
        let body = self
            .pages
            .get(self.requests)
            .expect("no extra pages")
            .clone();
        self.requests += 1;
        Ok(reply(200, body))
    }
}

fn read(
    project: &Project,
    http: &mut Delta,
    state: BTreeMap<usize, Value>,
) -> (BTreeMap<usize, Value>, Vec<Value>) {
    let mut rows = Rows::default();
    let outcome = project
        .loaded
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
    (
        outcome.next_cursor_states,
        rows.0.remove(&project.stream).unwrap_or_default(),
    )
}

#[test]
fn paged_overlap_keeps_late_rows_the_first_maximum_and_a_cursor_that_never_regresses() {
    let project = load(SORTED);
    let index = project.stream;
    let first_rows = vec![
        json!({"id":1,"updated_at":"2026-10-29T10:00:00Z","extra":{"kept":[true,null]}}),
        json!({"id":2,"updated_at":"2026-10-29T11:00:00.123456+01:00"}),
        json!({"id":3,"updated_at":"2026-10-29T10:00:00.123456Z"}),
    ];
    let mut http = Delta::new(
        &project,
        START,
        vec![
            json!({"records": first_rows[..2], "next_cursor": CURSOR}),
            json!({"records": first_rows[2..]}),
        ],
    );
    let (first_state, rows) = read(&project, &mut http, BTreeMap::new());
    assert_eq!(http.requests, 2);
    assert_eq!(rows, first_rows);
    // Rows 2 and 3 are the same instant in different zones. Both are delivered, and the saved
    // cursor is the text of the first maximum.
    assert_eq!(
        first_state,
        BTreeMap::from([(index, first_rows[1]["updated_at"].clone())])
    );

    // The next read starts 30 minutes before that instant and re-reads what the overlap
    // covers: a late row older than the cursor and an older row that changed.
    let second_rows = vec![
        json!({"id":4,"updated_at":"2026-10-29T09:45:00Z","late":true}),
        json!({"id":1,"updated_at":"2026-10-29T10:00:00Z","extra":{"changed":true}}),
    ];
    let mut second = Delta::new(
        &project,
        "2026-10-29T09:30:00.123456Z",
        vec![json!({"records": second_rows})],
    );
    let (second_state, rows) = read(&project, &mut second, first_state.clone());
    assert_eq!(second.requests, 1);
    assert_eq!(
        rows, second_rows,
        "late rows inside the overlap reach the destination"
    );
    assert_eq!(
        second_state, first_state,
        "the cursor does not move backwards"
    );

    // An empty read proposes no cursor, so the committed one stays as it is.
    let mut empty = Delta::new(
        &project,
        "2026-10-29T09:30:00.123456Z",
        vec![json!({"records": []})],
    );
    let (empty_state, rows) = read(&project, &mut empty, second_state);
    assert!(empty_state.is_empty());
    assert!(rows.is_empty());

    // A saved cursor ten minutes past the start cannot widen the request before the start.
    let near_start = BTreeMap::from([(index, json!("2026-10-01T00:10:00Z"))]);
    let boundary_rows = vec![json!({"id":7,"updated_at":"2026-10-01T00:00:00Z"})];
    let mut boundary = Delta::new(&project, START, vec![json!({"records": boundary_rows})]);
    let (boundary_state, rows) = read(&project, &mut boundary, near_start.clone());
    assert_eq!(boundary.requests, 1);
    assert_eq!(rows, boundary_rows);
    assert_eq!(boundary_state, near_start);
}

#[test]
fn a_listing_without_sort_pages_in_any_order_and_resumes_from_the_maximum() {
    let project = load(UNSORTED);
    let index = project.stream;
    let first_rows = vec![
        json!({"id":6,"updated_at":"2026-10-29T10:00:00Z"}),
        json!({"id":5,"updated_at":"2026-10-29T11:00:00Z"}),
        json!({"id":4,"updated_at":"2026-10-29T13:00:00Z"}),
        json!({"id":3,"updated_at":"2026-10-29T12:00:00Z"}),
        json!({"id":2,"updated_at":"2026-10-29T10:30:00Z"}),
        json!({"id":1,"updated_at":"2026-10-29T11:30:00Z"}),
    ];
    let mut first = Delta::new(
        &project,
        START,
        vec![
            json!({"records": first_rows[..2], "next_cursor": CURSOR}),
            json!({"records": first_rows[2..4], "next_cursor": CURSOR_THIRD_PAGE}),
            json!({"records": first_rows[4..]}),
        ],
    );
    let (first_state, rows) = read(&project, &mut first, BTreeMap::new());
    assert_eq!(first.requests, 3);
    assert_eq!(rows, first_rows);
    // The maximum sits on the second of three pages, not at the end.
    assert_eq!(first_state[&index], json!("2026-10-29T13:00:00Z"));

    let second_rows = vec![
        json!({"id":6,"updated_at":"2026-10-29T12:30:00Z","boundary":true}),
        json!({"id":5,"updated_at":"2026-10-29T13:00:00Z"}),
        json!({"id":4,"updated_at":"2026-10-29T14:00:00Z","changed":true}),
        json!({"id":3,"updated_at":"2026-10-29T13:20:00Z"}),
        json!({"id":2,"updated_at":"2026-10-29T13:30:00Z"}),
        json!({"id":1,"updated_at":"2026-10-29T12:35:00Z"}),
    ];
    let mut second = Delta::new(
        &project,
        "2026-10-29T12:30:00.000000Z",
        vec![
            json!({"records": second_rows[..2], "next_cursor": CURSOR}),
            json!({"records": second_rows[2..4], "next_cursor": CURSOR_THIRD_PAGE}),
            json!({"records": second_rows[4..]}),
        ],
    );
    let (second_state, rows) = read(&project, &mut second, first_state);
    assert_eq!(second.requests, 3);
    assert_eq!(rows, second_rows);
    assert_eq!(second_state[&index], json!("2026-10-29T14:00:00Z"));
}
