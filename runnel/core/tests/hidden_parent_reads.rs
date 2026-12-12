//! What a child stream reads from its hidden parent listing when the saved state names an
//! incremental parent: the listing is never narrowed for the child, whether the parent stream
//! is selected beside it or not, for every response shape of the child request and across
//! three levels. Everything runs against a scripted fake transport.
mod common;

use common::scripted::{Documents, Rows, Secrets, Time, reply};
use runnel_core::{
    SourceExecutionConfiguration,
    execution::{ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits},
    load_source_execution,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};

/// The saved parent cursor, and the bound the incremental listing derives from it with the
/// 30 minute lookback.
const SAVED: &str = "2026-10-28T00:00:00Z";
const BOUND: &str = "2026-10-27T23:30:00.000000Z";

#[derive(Clone, Copy)]
enum Shape {
    Envelope,
    Array,
    Object,
}

const SHAPES: [(Shape, &str, &str); 3] = [
    (
        Shape::Envelope,
        "order_details_envelope",
        "records_envelope",
    ),
    (Shape::Array, "order_details_array", "array"),
    (Shape::Object, "order_details_object", "object"),
];

/// The listing as a hidden parent reads it: no cursor, no sort. A parent that no connection
/// selects is declared under `parent_streams`, and its name differs from every stream name.
fn hidden_listing(name: &str) -> Value {
    json!({
        "name": name,
        "path": "orders",
        "params": {"per_page": "100"},
        "records_path": ["records"],
        "pagination": {"type": "cursor", "cursor_path": ["next_cursor"], "param": "start_cursor"}
    })
}

/// The same listing as a selected stream with a server-side bound.
fn incremental_listing() -> Value {
    let mut stream = hidden_listing("orders");
    stream["params"]["sort"] = json!("asc");
    stream["incremental"] = json!({
        "cursor_field": "updated_at",
        "format": "%Y-%m-%dT%H:%M:%S.%fZ",
        "read_formats": ["%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S.%fZ"],
        "start": "2026-10-01T00:00:00Z",
        "lookback": "PT30M",
        "start_param": "updated_since"
    });
    stream
}

/// One request per listed order. The shape decides where the record sits in the answer.
fn details(name: &str, records_path: &[&str]) -> Value {
    json!({
        "name": name,
        "path": "orders/{{ stream_partition.id }}",
        "records_path": records_path,
        "partitions": {"resolve": {
            "parent_stream": "orders_listing",
            "parent_key": "id",
            "param": "id",
            "inject_into": "path"
        }}
    })
}

/// Lines of one order, read once per listed order. It is a hidden parent of `line_details`
/// and has a hidden parent of its own.
fn lines_listing() -> Value {
    json!({
        "name": "lines",
        "path": "orders/{{ stream_partition.id }}/lines",
        "records_path": ["records"],
        "pagination": {"type": "cursor", "cursor_path": ["next_cursor"], "param": "start_cursor"},
        "partitions": {"resolve": {
            "parent_stream": "orders_listing",
            "parent_key": "id",
            "param": "id",
            "inject_into": "path"
        }},
        "transformations": {"add_fields": {"_runnel_order_id": "{{ stream_partition.id }}"}}
    })
}

/// One request per line of every order. The order id travels from the hidden lines listing.
fn line_details() -> Value {
    json!({
        "name": "line_details",
        "path": "orders/{{ stream_slice.extra_fields['_runnel_order_id'] }}/lines/{{ stream_partition.id }}",
        "records_path": [],
        "partitions": {"resolve": {
            "parent_stream": "lines",
            "parent_key": "id",
            "param": "id",
            "inject_into": "path",
            "extra_fields": [["_runnel_order_id"]]
        }}
    })
}

fn source_manifest() -> Value {
    let mut streams = vec![incremental_listing()];
    for (shape, name, _) in SHAPES {
        let path: &[&str] = if matches!(shape, Shape::Envelope) {
            &["records"]
        } else {
            &[]
        };
        streams.push(details(name, path));
    }
    streams.push(line_details());
    json!({
        "api_version": "runnel/v1",
        "kind": "manifest",
        "id": "hidden-parent-example",
        "version": "0.1.0",
        "base_url": "https://api.example.com/v1/",
        "config_schema": {
            "type": "object",
            "additionalProperties": false,
            "required": ["api_key"],
            "properties": {"api_key": {"type": "string", "secret": true}}
        },
        "auth": {"type": "api_key", "token": "{{ config['api_key'] }}", "header": "Authorization", "prefix": "Token "},
        "check": {"stream_names": ["orders"]},
        "parent_streams": [hidden_listing("orders_listing"), lines_listing()],
        "streams": streams
    })
}

/// Answers the order listing, an order's detail in one shape, an order's lines and a line.
struct Orders {
    shape: Shape,
    requests: Vec<(String, BTreeMap<String, String>)>,
}

impl Orders {
    fn new(shape: Shape) -> Self {
        Self {
            shape,
            requests: Vec::new(),
        }
    }

    fn paths(&self) -> Vec<&str> {
        self.requests
            .iter()
            .map(|(path, _)| path.as_str())
            .collect()
    }
}

fn detail_row(id: u32) -> Value {
    json!({"id": id, "extra": {"preserved": true}})
}

impl HttpPort for Orders {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let url = url::Url::parse(&request.url).unwrap();
        let query: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
        self.requests.push((url.path().to_owned(), query.clone()));
        let parts: Vec<&str> = url.path().trim_start_matches("/v1/").split('/').collect();
        let body = match parts.as_slice() {
            ["orders"] => {
                assert_eq!(query["per_page"], "100");
                if let Some(bound) = query.get("updated_since") {
                    assert_eq!(bound, BOUND);
                    assert_eq!(query["sort"], "asc");
                    json!({"records": [{"id": 102, "updated_at": "2026-10-29T00:00:00Z"}]})
                } else {
                    assert!(!query.contains_key("sort"));
                    json!({"records": [
                        {"id": 101, "updated_at": "2026-10-01T00:00:00Z"},
                        {"id": 102, "updated_at": "2026-10-29T00:00:00Z"}
                    ]})
                }
            }
            ["orders", id] => {
                assert!(query.is_empty());
                let row = detail_row(id.parse().unwrap());
                match self.shape {
                    Shape::Envelope => json!({"records": [row]}),
                    Shape::Array => json!([row]),
                    Shape::Object => row,
                }
            }
            ["orders", order, "lines"] => {
                let order: u32 = order.parse().unwrap();
                json!({"records": [{"id": order * 10 + 1}, {"id": order * 10 + 2}]})
            }
            ["orders", order, "lines", line] => {
                let order: u32 = order.parse().unwrap();
                let line: u32 = line.parse().unwrap();
                assert!(
                    [order * 10 + 1, order * 10 + 2].contains(&line),
                    "crossed scope"
                );
                json!({"id": line, "order_id": order, "extra": {"kept": true}})
            }
            other => panic!("unexpected route {other:?}"),
        };
        Ok(reply(200, body))
    }
}

fn load(streams: &[(&str, &str)]) -> SourceExecutionConfiguration {
    let documents = Documents::new();
    let source = documents.write("source", &source_manifest());
    load_source_execution(
        &source,
        json!({
            "id": "hidden-parent-example",
            "streams": streams
                .iter()
                .map(|(name, mode)| json!({"name": name, "sync_mode": mode}))
                .collect::<Vec<_>>(),
            "config": {},
            "secrets": {
                "api_key": "projects/12345/secrets/example-api-key/versions/latest"
            }
        }),
    )
    .unwrap()
}

fn index(loaded: &SourceExecutionConfiguration, name: &str) -> usize {
    loaded
        .plan
        .discover_streams()
        .iter()
        .position(|stream| stream.name == name)
        .unwrap()
}

fn read(
    loaded: &SourceExecutionConfiguration,
    http: &mut Orders,
    state: BTreeMap<usize, Value>,
) -> (BTreeMap<usize, Value>, Rows) {
    let mut rows = Rows::default();
    let outcome = loaded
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

fn listing_query() -> BTreeMap<String, String> {
    BTreeMap::from([("per_page".to_owned(), "100".to_owned())])
}

#[test]
fn a_full_refresh_child_reads_its_hidden_parent_unfiltered_beside_an_incremental_parent() {
    let loaded = load(&[
        ("orders", "incremental"),
        ("order_details_object", "full_refresh"),
    ]);
    let parent = index(&loaded, "orders");
    let child = index(&loaded, "order_details_object");
    let mut http = Orders::new(Shape::Object);
    let (state, rows) = read(&loaded, &mut http, BTreeMap::from([(parent, json!(SAVED))]));

    // The selected parent reads from its saved cursor; the child's own copy of the listing
    // reads every order, old and new. The two reads are independent.
    let listings: Vec<_> = http
        .requests
        .iter()
        .filter(|(path, _)| path == "/v1/orders")
        .map(|(_, query)| query.contains_key("updated_since"))
        .collect();
    assert_eq!(listings.iter().filter(|bounded| **bounded).count(), 1);
    assert_eq!(listings.iter().filter(|bounded| !**bounded).count(), 1);
    let mut details: Vec<_> = http
        .paths()
        .into_iter()
        .filter(|path| path.starts_with("/v1/orders/"))
        .collect();
    details.sort_unstable();
    assert_eq!(details, ["/v1/orders/101", "/v1/orders/102"]);
    assert_eq!(
        rows.0[&parent],
        vec![json!({"id": 102, "updated_at": "2026-10-29T00:00:00Z"})]
    );
    assert_eq!(rows.0[&child], vec![detail_row(101), detail_row(102)]);
    // The incremental parent moves its own cursor; the full-refresh child persists nothing.
    assert_eq!(state[&parent], json!("2026-10-29T00:00:00Z"));
    assert!(!state.contains_key(&child));
}

#[test]
fn saved_state_of_an_unselected_parent_never_narrows_a_child_in_any_response_shape() {
    for (shape, name, label) in SHAPES {
        let loaded = load(&[(name, "full_refresh")]);
        let parent = index(&loaded, "orders");
        let child = index(&loaded, name);
        let mut http = Orders::new(shape);
        let (state, rows) = read(&loaded, &mut http, BTreeMap::from([(parent, json!(SAVED))]));
        assert_eq!(
            http.requests,
            vec![
                ("/v1/orders".to_owned(), listing_query()),
                ("/v1/orders/101".to_owned(), BTreeMap::new()),
                ("/v1/orders/102".to_owned(), BTreeMap::new()),
            ],
            "{label}"
        );
        assert_eq!(
            rows.0[&child],
            vec![detail_row(101), detail_row(102)],
            "{label}"
        );
        assert!(state.is_empty(), "{label}");
    }
}

#[test]
fn nested_details_enumerate_every_parent_and_line_despite_saved_parent_state() {
    let loaded = load(&[("line_details", "full_refresh")]);
    let parent = index(&loaded, "orders");
    let child = index(&loaded, "line_details");
    let mut http = Orders::new(Shape::Object);
    let (state, rows) = read(&loaded, &mut http, BTreeMap::from([(parent, json!(SAVED))]));

    let root_reads = http
        .requests
        .iter()
        .filter(|(path, _)| path == "/v1/orders")
        .count();
    assert_eq!(root_reads, 1, "the order listing is read once");
    for (path, query) in &http.requests {
        assert!(
            !query.contains_key("updated_since") && !query.contains_key("sort"),
            "nested traversal must not narrow a parent or a child: {path}"
        );
    }
    let mut lists: Vec<_> = http
        .paths()
        .into_iter()
        .filter(|path| path.ends_with("/lines"))
        .collect();
    lists.sort_unstable();
    assert_eq!(lists, ["/v1/orders/101/lines", "/v1/orders/102/lines"]);
    let mut lines: Vec<_> = http
        .paths()
        .into_iter()
        .filter(|path| path.contains("/lines/"))
        .collect();
    lines.sort_unstable();
    assert_eq!(
        lines,
        [
            "/v1/orders/101/lines/1011",
            "/v1/orders/101/lines/1012",
            "/v1/orders/102/lines/1021",
            "/v1/orders/102/lines/1022"
        ]
    );
    let mut delivered: Vec<_> = rows.0[&child]
        .iter()
        .map(|row| {
            (
                row["order_id"].as_u64().unwrap(),
                row["id"].as_u64().unwrap(),
            )
        })
        .collect();
    delivered.sort_unstable();
    assert_eq!(
        delivered,
        [(101, 1011), (101, 1012), (102, 1021), (102, 1022)]
    );
    assert!(
        rows.0[&child]
            .iter()
            .all(|row| row["extra"] == json!({"kept": true}))
    );
    assert!(state.is_empty());
}
