//! One run over several full-refresh resources: every request carries the same credentials
//! and static header, each secret is read once for the whole run, an opaque page cursor
//! survives encoding, a terminal null or missing cursor ends paging, and records keep every
//! field. Everything runs against a scripted fake transport.
mod common;

use common::scripted::{Documents, Rows, Time, reply};
use runnel_core::{
    execution::{
        ExecutionError, HttpMethod, HttpPort, HttpRequest, HttpResponse, Limits, SecretPort,
        SecretValue,
    },
    load_source_execution,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};

const RESOURCES: [&str; 4] = ["orders", "customers", "products", "invoices"];
const CURSOR: &str = "opaque+/=&? #ü%2F";
const API_KEY: &str = "projects/12345/secrets/example-api-key/versions/latest";
const ACCOUNT_TOKEN: &str = "projects/12345/secrets/example-account-token/versions/latest";

fn stream(name: &str) -> Value {
    json!({
        "type": "DeclarativeStream",
        "name": name,
        "retriever": {
            "type": "SimpleRetriever",
            "requester": {
                "type": "HttpRequester",
                "url_base": "https://api.example.com/v1/",
                "path": name,
                "http_method": "GET",
                "authenticator": {"type": "NoAuth"},
                "request_headers": {
                    "Authorization": "Token {{ config['api_key'] }}",
                    "Account-Token": "{{ config['account_token'] }}",
                    "X-Api-Version": "2025-05-05"
                },
                "request_parameters": {"per_page": "100"}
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

fn source_manifest() -> Value {
    json!({
        "type": "DeclarativeSource",
        "version": "0.1.0",
        "spec": {
            "type": "Spec",
            "connection_specification": {
                "type": "object",
                "additionalProperties": false,
                "required": ["api_key", "account_token"],
                "properties": {
                    "api_key": {"type": "string", "secret": true},
                    "account_token": {"type": "string", "secret": true}
                }
            }
        },
        "check": {"type": "CheckStream", "stream_names": ["orders"]},
        "streams": RESOURCES.iter().map(|name| stream(name)).collect::<Vec<_>>()
    })
}

/// Serves two distinct values and counts every access.
#[derive(Default)]
struct CountingSecrets {
    reads: Vec<String>,
}

impl SecretPort for CountingSecrets {
    fn access(&mut self, resource: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        self.reads.push(resource.to_owned());
        let value = match resource {
            API_KEY => "fixture-api-key",
            ACCOUNT_TOKEN => "fixture-account-token",
            other => panic!("undeclared secret {other}"),
        };
        let (secret, _) = resource.rsplit_once("/versions/").unwrap();
        Ok(SecretValue {
            version: format!("{secret}/versions/1"),
            value: value.into(),
        })
    }
}

fn record(resource: &str, page: usize) -> Value {
    json!({
        "id": page,
        "resource": resource,
        "unlisted_field": "kept exactly",
        "nested": {"custom_fields": [{"name": "ü", "value": [true, null, {"more": 7}]}]}
    })
}

/// Two pages per resource. The first names the cursor; the second ends with a null cursor for
/// even resources and with no cursor key for odd ones.
#[derive(Default)]
struct Catalog {
    pages: BTreeMap<String, usize>,
    raw_urls: Vec<String>,
}

impl HttpPort for Catalog {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        assert_eq!(request.method, HttpMethod::Get);
        assert!(request.body.is_none());
        let url = url::Url::parse(&request.url).unwrap();
        assert_eq!(url.scheme(), "https");
        assert_eq!(url.host_str(), Some("api.example.com"));
        assert!(url.fragment().is_none(), "the cursor's `#` must be encoded");
        let index = RESOURCES
            .iter()
            .position(|name| url.path() == format!("/v1/{name}"))
            .expect("only the declared resources may be requested");
        let resource = RESOURCES[index];
        let page = self.pages.entry(resource.to_owned()).or_default();
        assert!(*page < 2, "a null or missing cursor must stop paging");
        let query: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
        assert_eq!(query["per_page"], "100");
        assert_eq!(
            query.get("start_cursor").map(String::as_str),
            (*page == 1).then_some(CURSOR)
        );
        assert_eq!(query.len(), 1 + usize::from(*page == 1));
        let header = |name: &str| {
            request
                .headers
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .map(|(_, value)| value.as_str())
        };
        assert_eq!(header("Authorization"), Some("Token fixture-api-key"));
        assert_eq!(header("Account-Token"), Some("fixture-account-token"));
        assert_eq!(header("X-Api-Version"), Some("2025-05-05"));
        self.raw_urls.push(request.url.clone());
        *page += 1;
        let mut body = json!({"records": [record(resource, *page)]});
        if *page == 1 {
            body["next_cursor"] = CURSOR.into();
        } else if index % 2 == 0 {
            body["next_cursor"] = Value::Null;
        }
        Ok(reply(200, body))
    }
}

#[test]
fn every_resource_pages_with_the_same_credentials_and_every_secret_is_read_once() {
    common::register_objects();
    let documents = Documents::new();
    let source = documents.write("source", &source_manifest());
    let loaded = load_source_execution(
        &source,
        json!({
            "id": "multi-resource-example",
            "streams": RESOURCES
                .iter()
                .map(|name| json!({"name": name, "sync_mode": "full_refresh"}))
                .collect::<Vec<_>>(),
            "config": {},
            "secrets": {"api_key": API_KEY, "account_token": ACCOUNT_TOKEN}
        }),
    )
    .unwrap();
    let discovered = loaded.plan.discover_streams();
    assert_eq!(
        discovered
            .iter()
            .map(|s| s.name.as_str())
            .collect::<Vec<_>>(),
        RESOURCES
    );
    assert_eq!(loaded.plan.selected_stream_keys().len(), 4);

    let mut http = Catalog::default();
    let mut secrets = CountingSecrets::default();
    let mut rows = Rows::default();
    let outcome = loaded
        .plan
        .execute_from_state(
            &mut http,
            &mut secrets,
            &mut Time::default(),
            &mut rows,
            &Limits::default(),
            BTreeMap::new(),
        )
        .unwrap();

    assert_eq!(outcome.report.requests, 8);
    assert_eq!(outcome.report.pages, 8);
    assert_eq!(outcome.report.records, 8);
    assert!(
        outcome.next_cursor_states.is_empty(),
        "full refresh persists no cursor"
    );
    assert_eq!(rows.0.len(), 4);
    for (index, resource) in RESOURCES.iter().enumerate() {
        assert_eq!(http.pages[*resource], 2, "{resource}");
        assert_eq!(rows.0[&index], [record(resource, 1), record(resource, 2)]);
    }
    // Eight requests, two secrets: each reference is resolved once for the whole run.
    secrets.reads.sort();
    assert_eq!(secrets.reads, [ACCOUNT_TOKEN, API_KEY]);
    // The cursor reached the wire percent-encoded, never raw.
    let second_pages = http
        .raw_urls
        .iter()
        .filter(|url| url.contains("start_cursor="))
        .count();
    assert_eq!(second_pages, 4);
    assert!(
        http.raw_urls
            .iter()
            .all(|url| !url.contains(CURSOR) && !url.contains(' ') && !url.contains('#'))
    );
}
