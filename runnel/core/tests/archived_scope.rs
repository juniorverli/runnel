//! A list request parameter that includes archived records changes what the parent listing
//! returns and how many pages it has. The detail requests that follow carry the same scope.
//! Everything runs against a scripted fake transport.
mod common;

use common::scripted::{Documents, Rows, Secrets, Time, reply};
use runnel_core::{
    execution::{ExecutionError, HttpMethod, HttpPort, HttpRequest, HttpResponse, Limits},
    load_source_execution,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};

const NEXT_PAGE: &str = "page-2";

fn auth() -> Value {
    json!({
        "type": "ApiKeyAuthenticator",
        "api_token": "Token {{ config['api_key'] }}",
        "inject_into": {"type": "RequestOption", "inject_into": "header", "field_name": "Authorization"}
    })
}

/// A paged listing of `orders`. With `archived` the request asks for archived records too.
fn listing(name: &str, archived: bool) -> Value {
    let mut parameters = json!({"per_page": "100"});
    if archived {
        parameters["include_archived"] = json!("1");
    }
    json!({
        "type": "DeclarativeStream",
        "name": name,
        "retriever": {
            "type": "SimpleRetriever",
            "requester": {
                "type": "HttpRequester",
                "url_base": "https://api.example.com/v1/",
                "path": "orders",
                "http_method": "GET",
                "request_parameters": parameters,
                "authenticator": auth()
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
        "schema_loader": {
            "type": "InlineSchemaLoader",
            "schema": {"type": "object", "additionalProperties": true}
        }
    })
}

/// One detail request per listed order. Its hidden parent listing and its own requests carry
/// the same `include_archived` scope.
fn details() -> Value {
    json!({
        "type": "DeclarativeStream",
        "name": "order_details",
        "retriever": {
            "type": "SimpleRetriever",
            "requester": {
                "type": "HttpRequester",
                "url_base": "https://api.example.com/v1/",
                "path": "orders/{{ stream_partition['id'] }}",
                "http_method": "GET",
                "request_parameters": {"include_archived": "1"},
                "authenticator": auth()
            },
            "record_selector": {
                "type": "RecordSelector",
                "extractor": {"type": "DpathExtractor", "field_path": []}
            },
            "partition_router": {
                "type": "SubstreamPartitionRouter",
                "parent_stream_configs": [{
                    "type": "ParentStreamConfig",
                    "stream": listing("orders", true),
                    "parent_key": "id",
                    "partition_field": "id"
                }]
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
                "required": ["api_key"],
                "properties": {
                    "api_key": {"type": "string", "secret": true},
                    "start_date": {"type": "string", "format": "date-time"}
                }
            }
        },
        "check": {"type": "CheckStream", "stream_names": ["orders"]},
        "streams": [
            listing("orders", true),
            listing("active_orders", false),
            details()
        ]
    })
}

/// A list endpoint whose archived orders exist only for requests that ask for them, and a
/// detail endpoint that serves any order. It records every request in arrival order.
#[derive(Default)]
struct Orders {
    requests: Vec<(String, BTreeMap<String, String>)>,
}

impl Orders {
    fn listing_pages(&self) -> usize {
        self.requests
            .iter()
            .filter(|(path, _)| path == "/v1/orders")
            .count()
    }

    fn detail_ids(&self) -> Vec<String> {
        self.requests
            .iter()
            .filter_map(|(path, _)| path.strip_prefix("/v1/orders/").map(str::to_owned))
            .collect()
    }
}

impl HttpPort for Orders {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        assert_eq!(request.method, HttpMethod::Get);
        let url = url::Url::parse(&request.url).unwrap();
        let query: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
        self.requests.push((url.path().to_owned(), query.clone()));
        let archived = query.get("include_archived").map(String::as_str) == Some("1");
        let body = if url.path() == "/v1/orders" {
            assert_eq!(query.get("per_page").map(String::as_str), Some("100"));
            match query.get("start_cursor").map(String::as_str) {
                None if archived => json!({
                    "records": [{"id": 101, "archived_at": null}],
                    "next_cursor": NEXT_PAGE
                }),
                None => json!({"records": [{"id": 101, "archived_at": null}]}),
                Some(NEXT_PAGE) if archived => json!({
                    "records": [{"id": 202, "archived_at": "2026-01-01T00:00:00Z"}],
                    "next_cursor": null
                }),
                other => panic!("unexpected listing cursor {other:?}, archived {archived}"),
            }
        } else {
            let id: u64 = url
                .path()
                .strip_prefix("/v1/orders/")
                .expect("only order endpoints")
                .parse()
                .unwrap();
            json!({"id": id, "complete": true})
        };
        Ok(reply(200, body))
    }
}

fn run(selected: &str, with_start: bool) -> (Orders, Rows, BTreeMap<usize, Value>, usize) {
    let documents = Documents::new();
    let source = documents.write("source", &source_manifest());
    let loaded = load_source_execution(
        &source,
        json!({
            "id": "archived-scope-example",
            "streams": [{"name": selected, "sync_mode": "full_refresh"}],
            "config": if with_start {
                json!({"start_date": "2026-10-01T00:00:00Z"})
            } else {
                json!({})
            },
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
        .position(|stream| stream.name == selected)
        .unwrap();
    let mut http = Orders::default();
    let mut rows = Rows::default();
    let outcome = loaded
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
    (http, rows, outcome.next_cursor_states, stream)
}

fn query(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect()
}

#[test]
fn a_listing_that_includes_archived_pages_to_the_archived_record_and_ignores_start_date() {
    for with_start in [false, true] {
        let (http, rows, state, stream) = run("orders", with_start);
        let context = format!("start={with_start}");
        // Both pages carry the scope; only the second carries a page token. A start date adds
        // no cursor filter to a stream that declares no cursor.
        assert_eq!(
            http.requests,
            vec![
                (
                    "/v1/orders".to_owned(),
                    query(&[("include_archived", "1"), ("per_page", "100")])
                ),
                (
                    "/v1/orders".to_owned(),
                    query(&[
                        ("include_archived", "1"),
                        ("per_page", "100"),
                        ("start_cursor", NEXT_PAGE)
                    ])
                ),
            ],
            "{context}"
        );
        assert_eq!(
            rows.0[&stream],
            vec![
                json!({"id": 101, "archived_at": null}),
                json!({"id": 202, "archived_at": "2026-01-01T00:00:00Z"})
            ],
            "{context}"
        );
        assert!(state.is_empty(), "{context}");
    }
}

#[test]
fn the_same_listing_without_the_parameter_never_reaches_the_archived_record() {
    // The control: the fake serves the archived record only to a request that asks for it, so
    // the test above proves the parameter, not the fixture.
    let (http, rows, state, stream) = run("active_orders", true);
    assert_eq!(
        http.requests,
        vec![("/v1/orders".to_owned(), query(&[("per_page", "100")]))]
    );
    assert_eq!(
        rows.0[&stream],
        vec![json!({"id": 101, "archived_at": null})]
    );
    assert!(state.is_empty());
}

#[test]
fn details_of_archived_parents_keep_the_scope_on_the_hidden_listing_and_on_each_detail() {
    for with_start in [false, true] {
        let (http, rows, state, stream) = run("order_details", with_start);
        let context = format!("start={with_start}");
        assert_eq!(http.listing_pages(), 2, "{context}");
        assert_eq!(http.detail_ids(), ["101", "202"], "{context}");
        for (path, query) in &http.requests {
            assert_eq!(
                query.get("include_archived").map(String::as_str),
                Some("1"),
                "{path} {context}"
            );
            assert!(!query.contains_key("updated_since"), "{path} {context}");
        }
        // A detail request carries the scope and nothing else.
        for (_, query_pairs) in http.requests.iter().skip(2) {
            assert_eq!(
                *query_pairs,
                query(&[("include_archived", "1")]),
                "{context}"
            );
        }
        assert_eq!(
            rows.0[&stream],
            vec![
                json!({"id": 101, "complete": true}),
                json!({"id": 202, "complete": true})
            ],
            "{context}"
        );
        assert!(state.is_empty(), "{context}");
    }
}
