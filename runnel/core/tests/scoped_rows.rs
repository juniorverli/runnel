//! Rows of child streams that stage the request scope: a transformation keeps the whole
//! original record under one field and writes the scope under another, even when the record
//! itself already carries fields of those names. Big integers and exact decimals stay exact,
//! a list parameter taken from the parent record reaches the list and the detail rows, and
//! an empty parent adds no row. Everything runs against a scripted fake transport.
mod common;

use common::scripted::{Documents, Rows, Secrets, Time, reply};
use runnel_core::{
    execution::{ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits},
    load_source_execution,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};

const CUSTOMER_ONE: u64 = 9_007_199_254_740_993;
const CUSTOMER_TWO: u64 = 9_007_199_254_740_994;
const CHILD: u64 = 900;
const NEXT: &str = "scope-next";

/// A record whose fields collide with both generated fields, with an integer outside `i64`, an
/// exact decimal, and a nested collection.
fn raw_record() -> Value {
    serde_json::from_str(
        r#"{"id":900,"_record":{"provider":"raw"},"_scope":["provider",null],"huge":18446744073709551615,"decimal":0.1234567890123456789,"nested":{"rows":[true,null,{"value":"kept"}]}}"#,
    )
    .unwrap()
}

fn schema() -> Value {
    json!({"type": "object", "additionalProperties": true})
}

/// A paged listing, optionally one read per parent. `parent` is the `resolve` block.
fn collection(name: &str, path: &str, params: Value, parent: Option<Value>) -> Value {
    let mut stream = json!({
        "name": name,
        "path": path,
        "params": params,
        "records_path": ["records"],
        "pagination": {"type": "cursor", "cursor_path": ["next_cursor"], "param": "start_cursor"},
        "schema": schema()
    });
    if let Some(resolve) = parent {
        stream["partitions"] = json!({"resolve": resolve});
    }
    stream
}

/// Keeps the whole original record in `_record` and writes the scope into `_scope`. The fields
/// are added in key order: `_record` and `_scope` first, then the paths below `_scope`.
fn stage_scope(fields: Value) -> Value {
    let mut all = json!({
        "_record": "{{ record }}",
        "_scope": "{{ {'version': 1} }}"
    });
    all.as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    json!({"add_fields": all})
}

fn customers() -> Value {
    collection("customers", "customers", json!({"per_page": "100"}), None)
}

fn customer_resolve() -> Value {
    json!({
        "parent_stream": "customers",
        "parent_key": "id",
        "param": "customer_id",
        "inject_into": "path"
    })
}

fn addresses(name: &str) -> Value {
    collection(
        name,
        "customers/{{ stream_partition['customer_id'] }}/addresses",
        json!({"per_page": "100"}),
        Some(customer_resolve()),
    )
}

fn customer_addresses() -> Value {
    let mut stream = addresses("customer_addresses");
    stream["transformations"] = stage_scope(json!({
        "_scope.customer_id": {
            "value": "{{ stream_partition['customer_id'] }}", "value_type": "integer"
        }
    }));
    stream
}

/// The hidden parent of `customer_address_details`: one read per customer, with the customer id
/// staged on each address so that the detail path and the detail row can both carry it.
fn addresses_detail_parent() -> Value {
    let mut parent = addresses("addresses_detail_parent");
    parent["transformations"] = json!({"add_fields": {
        "_runnel_customer_id": "{{ stream_partition['customer_id'] }}"
    }});
    parent
}

/// One read per address.
fn address_details() -> Value {
    let mut stream = json!({
        "name": "customer_address_details",
        "path": "customers/{{ stream_slice.extra_fields['_runnel_customer_id'] }}/addresses/{{ stream_partition['address_id'] }}",
        "records_path": [],
        "partitions": {"resolve": {
            "parent_stream": "addresses_detail_parent",
            "parent_key": "id",
            "param": "address_id",
            "inject_into": "path",
            "extra_fields": [["_runnel_customer_id"]]
        }},
        "schema": schema()
    });
    stream["transformations"] = stage_scope(json!({
        "_scope.customer_id": {
            "value": "{{ stream_slice.extra_fields['_runnel_customer_id'] }}",
            "value_type": "integer"
        },
        "_scope.address_id": {
            "value": "{{ stream_partition['address_id'] }}", "value_type": "integer"
        }
    }));
    stream
}

fn templates() -> Value {
    collection("templates", "templates", json!({"per_page": "100"}), None)
}

/// A list whose request parameter `key` comes from the parent record.
fn objects(name: &str) -> Value {
    collection(
        name,
        "objects",
        json!({"key": "{{ stream_partition['key'] }}"}),
        Some(json!({
            "parent_stream": "templates",
            "parent_key": "key",
            "param": "key",
            "inject_into": "path"
        })),
    )
}

fn template_objects() -> Value {
    let mut stream = objects("template_objects");
    stream["transformations"] = stage_scope(json!({
        "_scope.template_key": {
            "value": "{{ stream_partition['key'] }}", "value_type": "string"
        }
    }));
    stream
}

/// The hidden parent of `template_object_details`: the key that the list request carried is
/// staged on each object.
fn objects_detail_parent() -> Value {
    let mut parent = objects("objects_detail_parent");
    parent["transformations"] = json!({"add_fields": {
        "_runnel_scope_key": {"value": "{{ stream_partition['key'] }}", "value_type": "string"}
    }});
    parent
}

/// One read per listed object. The key that the list request carried must survive into the
/// detail row, although the detail request has no query parameter of its own.
fn template_object_details() -> Value {
    let mut stream = json!({
        "name": "template_object_details",
        "path": "objects/{{ stream_partition['id'] }}",
        "records_path": [],
        "partitions": {"resolve": {
            "parent_stream": "objects_detail_parent",
            "parent_key": "id",
            "param": "id",
            "inject_into": "path",
            "extra_fields": [["_runnel_scope_key"]]
        }},
        "schema": schema()
    });
    stream["transformations"] = stage_scope(json!({
        "_scope.template_key": {
            "value": "{{ stream_slice.extra_fields['_runnel_scope_key'] }}",
            "value_type": "string"
        },
        "_scope.object_id": {
            "value": "{{ stream_partition['id'] }}", "value_type": "integer"
        }
    }));
    stream
}

fn source_manifest() -> Value {
    json!({
        "api_version": "runnel/v1",
        "kind": "manifest",
        "id": "scoped-rows-example",
        "version": "0.1.0",
        "base_url": "https://api.example.com/v1/",
        "config_schema": {
            "type": "object",
            "additionalProperties": false,
            "required": ["api_key", "account_token"],
            "properties": {
                "api_key": {"type": "string", "secret": true},
                "account_token": {"type": "string", "secret": true}
            }
        },
        "auth": {"type": "none"},
        "headers": {
            "Authorization": "Token {{ config['api_key'] }}",
            "Account-Token": "{{ config['account_token'] }}",
            "X-Api-Version": "2025-05-05"
        },
        "check": {"stream_names": ["customers"]},
        "parent_streams": [addresses_detail_parent(), objects_detail_parent()],
        "streams": [
            customers(),
            templates(),
            customer_addresses(),
            address_details(),
            template_objects(),
            template_object_details()
        ]
    })
}

/// The parents of both scopes: a pair of ids past 2^53 and a pair of string keys, one of which
/// reads like a number and one like a JSON null.
#[derive(Default)]
struct Scoped {
    /// Every request in arrival order: path and sorted query.
    requests: Vec<(String, BTreeMap<String, String>)>,
    /// The second parent lists nothing.
    empty_second_parent: bool,
}

impl HttpPort for Scoped {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let url = url::Url::parse(&request.url).unwrap();
        let query: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
        let header = |name: &str| {
            request
                .headers
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .map(|(_, value)| value.as_str())
        };
        assert_eq!(header("Authorization"), Some("Token synthetic"), "{}", url);
        assert_eq!(header("Account-Token"), Some("synthetic"), "{}", url);
        assert_eq!(header("X-Api-Version"), Some("2025-05-05"), "{}", url);
        self.requests.push((url.path().to_owned(), query.clone()));
        let parts: Vec<&str> = url.path().trim_start_matches("/v1/").split('/').collect();
        let body = match parts.as_slice() {
            ["customers"] => json!({"records": [{"id": CUSTOMER_ONE}, {"id": CUSTOMER_TWO}]}),
            ["templates"] => json!({"records": [{"key": "001"}, {"key": "null"}]}),
            ["customers", customer, "addresses"] => {
                if self.empty_second_parent && *customer == CUSTOMER_TWO.to_string() {
                    json!({"records": []})
                } else if query.contains_key("start_cursor") {
                    assert_eq!(query["start_cursor"], NEXT);
                    json!({"records": [], "next_cursor": null})
                } else {
                    json!({"records": [raw_record()], "next_cursor": NEXT})
                }
            }
            ["customers", _, "addresses", id] => {
                assert_eq!(*id, CHILD.to_string());
                raw_record()
            }
            ["objects"] => {
                assert!(["001", "null"].contains(&query["key"].as_str()));
                if query.contains_key("start_cursor") {
                    assert_eq!(query["start_cursor"], NEXT);
                    json!({"records": [], "next_cursor": null})
                } else {
                    json!({"records": [raw_record()], "next_cursor": NEXT})
                }
            }
            ["objects", id] => {
                assert_eq!(*id, CHILD.to_string());
                assert!(query.is_empty(), "a detail request has no list parameter");
                raw_record()
            }
            other => panic!("unexpected route {other:?}"),
        };
        Ok(reply(200, body))
    }
}

fn run(selected: &str, fixture: &mut Scoped) -> Vec<Value> {
    let documents = Documents::new();
    let source = documents.write("source", &source_manifest());
    let loaded = load_source_execution(
        &source,
        json!({
            "id": "scoped-rows-example",
            "streams": [{"name": selected, "sync_mode": "full_refresh"}],
            "config": {},
            "secrets": {
                "api_key": "projects/12345/secrets/example-api-key/versions/latest",
                "account_token": "projects/12345/secrets/example-account-token/versions/latest"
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
    let mut rows = Rows::default();
    let outcome = loaded
        .plan
        .execute_from_state(
            fixture,
            &mut Secrets,
            &mut Time::default(),
            &mut rows,
            &Limits::default(),
            BTreeMap::new(),
        )
        .unwrap();
    assert!(outcome.next_cursor_states.is_empty());
    rows.0.remove(&stream).unwrap_or_default()
}

fn query(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect()
}

fn request(path: &str, pairs: &[(&str, &str)]) -> (String, BTreeMap<String, String>) {
    (path.to_owned(), query(pairs))
}

/// Checks one delivered row: the original record is intact under `_record`, the generated
/// scope replaced the record's own `_scope` field, and nothing else was lost or rounded.
fn assert_row(row: &Value, scope: Value) {
    assert_eq!(row["_record"], raw_record());
    assert_eq!(row["_scope"], scope);
    assert_eq!(row["id"], json!(CHILD));
    assert_eq!(row["huge"].to_string(), "18446744073709551615");
    assert_eq!(row["decimal"].to_string(), "0.1234567890123456789");
    assert_eq!(row["nested"]["rows"][2]["value"], "kept");
    // The colliding original `_scope` array survives only inside the staged copy.
    assert_eq!(row["_record"]["_scope"], json!(["provider", null]));
}

fn customer_scope(customer: u64) -> Value {
    json!({"version": 1, "customer_id": customer})
}

#[test]
fn collection_rows_keep_the_raw_record_beside_the_generated_scope() {
    let mut fixture = Scoped::default();
    let rows = run("customer_addresses", &mut fixture);
    assert_eq!(
        fixture.requests,
        vec![
            request("/v1/customers", &[("per_page", "100")]),
            request(
                &format!("/v1/customers/{CUSTOMER_ONE}/addresses"),
                &[("per_page", "100")]
            ),
            request(
                &format!("/v1/customers/{CUSTOMER_ONE}/addresses"),
                &[("per_page", "100"), ("start_cursor", NEXT)]
            ),
            request(
                &format!("/v1/customers/{CUSTOMER_TWO}/addresses"),
                &[("per_page", "100")]
            ),
            request(
                &format!("/v1/customers/{CUSTOMER_TWO}/addresses"),
                &[("per_page", "100"), ("start_cursor", NEXT)]
            ),
        ]
    );
    assert_eq!(rows.len(), 2);
    assert_row(&rows[0], customer_scope(CUSTOMER_ONE));
    assert_row(&rows[1], customer_scope(CUSTOMER_TWO));
}

#[test]
fn an_empty_parent_adds_no_row_and_no_synthetic_membership() {
    let mut fixture = Scoped {
        empty_second_parent: true,
        ..Scoped::default()
    };
    let rows = run("customer_addresses", &mut fixture);
    assert_eq!(rows.len(), 1);
    assert_row(&rows[0], customer_scope(CUSTOMER_ONE));
    // The empty parent was still asked, once, and no second page followed it.
    let second: Vec<_> = fixture
        .requests
        .iter()
        .filter(|(path, _)| path == &format!("/v1/customers/{CUSTOMER_TWO}/addresses"))
        .collect();
    assert_eq!(second.len(), 1);
}

#[test]
fn nested_details_keep_the_root_scope_and_the_child_id() {
    let mut fixture = Scoped::default();
    let rows = run("customer_address_details", &mut fixture);
    let details: Vec<_> = fixture
        .requests
        .iter()
        .filter(|(path, _)| path.contains("/addresses/"))
        .map(|(path, query)| (path.clone(), query.clone()))
        .collect();
    assert_eq!(
        details,
        vec![
            request(
                &format!("/v1/customers/{CUSTOMER_ONE}/addresses/{CHILD}"),
                &[]
            ),
            request(
                &format!("/v1/customers/{CUSTOMER_TWO}/addresses/{CHILD}"),
                &[]
            ),
        ]
    );
    assert_eq!(rows.len(), 2);
    for (row, customer) in rows.iter().zip([CUSTOMER_ONE, CUSTOMER_TWO]) {
        assert_row(
            row,
            json!({"version": 1, "customer_id": customer, "address_id": CHILD}),
        );
    }
}

#[test]
fn a_parent_derived_list_parameter_reaches_list_rows_as_the_exact_string() {
    let mut fixture = Scoped::default();
    let rows = run("template_objects", &mut fixture);
    assert_eq!(
        fixture.requests,
        vec![
            request("/v1/templates", &[("per_page", "100")]),
            request("/v1/objects", &[("key", "001")]),
            request("/v1/objects", &[("key", "001"), ("start_cursor", NEXT)]),
            request("/v1/objects", &[("key", "null")]),
            request("/v1/objects", &[("key", "null"), ("start_cursor", NEXT)]),
        ]
    );
    assert_eq!(rows.len(), 2);
    // "001" stays a string with its zeros, and "null" stays a string, not a JSON null.
    assert_row(&rows[0], json!({"version": 1, "template_key": "001"}));
    assert_row(&rows[1], json!({"version": 1, "template_key": "null"}));
}

#[test]
fn a_parent_derived_list_parameter_survives_into_the_detail_rows() {
    let mut fixture = Scoped::default();
    let rows = run("template_object_details", &mut fixture);
    let details: Vec<_> = fixture
        .requests
        .iter()
        .filter(|(path, _)| path.starts_with("/v1/objects/"))
        .cloned()
        .collect();
    assert_eq!(
        details,
        vec![
            request(&format!("/v1/objects/{CHILD}"), &[]),
            request(&format!("/v1/objects/{CHILD}"), &[]),
        ]
    );
    assert_eq!(rows.len(), 2);
    assert_row(
        &rows[0],
        json!({"version": 1, "template_key": "001", "object_id": CHILD}),
    );
    assert_row(
        &rows[1],
        json!({"version": 1, "template_key": "null", "object_id": CHILD}),
    );
}
