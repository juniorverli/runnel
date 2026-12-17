//! The manifest schema declares only what the loader accepts.
//!
//! The test walks `schemas/runnel-manifest.schema.json` and collects every enum value and every
//! optional property. Each one needs a case here: a small manifest that uses it and that
//! `runnel validate` accepts (the offline load of a pipeline over every stream). A value the
//! schema gains without a case fails the test, and so does a case the schema no longer has.
#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
mod common;

use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

fn schema() -> Value {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schemas/runnel-manifest.schema.json");
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

/// Every enum value (`<pointer>=<value>`) and every optional property (`<pointer>/<name>`) of
/// `node`, found at `pointer`.
fn sites(node: &Value, pointer: &str, found: &mut BTreeSet<String>) {
    match node {
        Value::Object(object) => {
            if let Some(values) = object.get("enum").and_then(Value::as_array) {
                for value in values {
                    found.insert(format!("{pointer}={}", value.as_str().unwrap()));
                }
            }
            if let Some(properties) = object.get("properties").and_then(Value::as_object) {
                let required: BTreeSet<&str> = object
                    .get("required")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .collect();
                for name in properties.keys() {
                    if !required.contains(name.as_str()) {
                        found.insert(format!("{pointer}/properties/{name}"));
                    }
                }
            }
            for (key, child) in object {
                // A condition (`if`) names a property without declaring it.
                if key == "enum" || key == "required" || key == "if" {
                    continue;
                }
                // The children of `properties` are property schemas, whatever their names are:
                // a property called `properties` is not a map of properties.
                if key == "properties" {
                    for (name, schema) in child.as_object().into_iter().flatten() {
                        sites(schema, &format!("{pointer}/properties/{name}"), found);
                    }
                } else {
                    sites(child, &format!("{pointer}/{key}"), found);
                }
            }
        }
        Value::Array(items) => {
            for (index, child) in items.iter().enumerate() {
                sites(child, &format!("{pointer}/{index}"), found);
            }
        }
        _ => {}
    }
}

/// The smallest manifest: one stream of one request.
fn base() -> Value {
    json!({
        "api_version": "runnel/v1",
        "kind": "manifest",
        "id": "coverage",
        "version": "0.1.0",
        "base_url": "https://api.example.com/",
        "streams": [{
            "name": "items",
            "path": "items",
            "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
        }]
    })
}

/// `base()` with `edit` applied to the whole manifest.
fn manifest(edit: impl FnOnce(&mut Value)) -> Value {
    let mut manifest = base();
    edit(&mut manifest);
    manifest
}

/// `base()` with `fields` set on its stream.
fn stream(fields: Value) -> Value {
    manifest(|manifest| {
        for (key, value) in fields.as_object().unwrap() {
            manifest["streams"][0][key] = value.clone();
        }
    })
}

/// `base()` with `fields` set at its top level.
fn top(fields: Value) -> Value {
    manifest(|manifest| {
        for (key, value) in fields.as_object().unwrap() {
            manifest[key] = value.clone();
        }
    })
}

/// A manifest with one group of dynamic streams over `instances` and a template that reads the
/// instance, `edit` applied to the group.
fn dynamic(instances: Value, edit: impl FnOnce(&mut Value)) -> Value {
    let mut group = json!({
        "name": "groups",
        "instances": instances,
        "template": {
            "name": "group_{{ instance.id }}", "path": "groups/{{ instance.id }}",
            "schema": {"type": "object"}
        }
    });
    edit(&mut group);
    top(json!({"dynamic_streams": [group]}))
}

/// The request of a group whose instances come from the API, `extra` set on it.
fn instances_request(extra: Value) -> Value {
    let mut request = json!({"path": "groups"});
    for (key, value) in extra.as_object().unwrap() {
        request[key] = value.clone();
    }
    dynamic(json!({"request": request}), |_| {})
}

const DYNAMIC_REQUEST: &str =
    "/properties/dynamic_streams/items/properties/instances/oneOf/2/properties/request/properties";

/// A manifest with `rule` as its one config normalization; its config schema declares `region`
/// (which the staged Pipeline sets) and an untyped `zone`.
fn normalizing(rule: Value) -> Value {
    top(json!({
        "config_schema": {"properties": {"region": {"type": "string"}, "zone": {}}},
        "config_normalization": [rule]
    }))
}

const CONFIG_VALUE_TYPE: &str = "/properties/config_normalization/items/oneOf/0/properties/add_fields/additionalProperties/oneOf/3/properties/value_type";

fn auth(auth: Value) -> Value {
    top(json!({ "auth": auth }))
}

fn pagination(pagination: Value) -> Value {
    stream(json!({ "pagination": pagination }))
}

fn incremental(extra: Value) -> Value {
    let mut incremental = json!({
        "cursor_field": "updated_at",
        "format": "%Y-%m-%dT%H:%M:%SZ",
        "start": "2026-01-01T00:00:00Z"
    });
    for (key, value) in extra.as_object().unwrap() {
        incremental[key] = value.clone();
    }
    stream(json!({
        "incremental": incremental,
        "schema": {"type": "object", "properties": {"updated_at": {"type": "string"}}}
    }))
}

/// A stream that counts: `incrementing_count` with `extra` set on the cursor.
fn counting(extra: Value) -> Value {
    let mut cursor = json!({"type": "incrementing_count", "cursor_field": "seq", "start": 0});
    for (key, value) in extra.as_object().unwrap() {
        cursor[key] = value.clone();
    }
    stream(json!({
        "incremental": cursor,
        "schema": {"type": "object", "properties": {"seq": {"type": "integer"}}}
    }))
}

/// A stream with a `sync_token` cursor, `extra` set on it.
fn token(extra: Value) -> Value {
    let mut cursor = json!({
        "type": "sync_token", "token_path": ["next_token"], "token_param": "token"
    });
    for (key, value) in extra.as_object().unwrap() {
        cursor[key] = value.clone();
    }
    stream(json!({"incremental": cursor}))
}

/// `base()` with a parent stream that is only declared under `parent_streams`, and a stream
/// that reads one partition per record of it.
fn hidden_parent() -> Value {
    manifest(|manifest| {
        manifest["parent_streams"] = json!([{
            "name": "catalog", "path": "catalog",
            "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
        }]);
        manifest["streams"].as_array_mut().unwrap().push(json!({
            "name": "details", "path": "details",
            "partitions": {"resolve": {
                "parent_stream": "catalog", "parent_key": "id", "param": "item_id"
            }},
            "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
        }));
    })
}

/// `base()` with a second stream that reads one partition per record of the first.
fn child(partitions: Value) -> Value {
    manifest(|manifest| {
        manifest["streams"].as_array_mut().unwrap().push(json!({
            "name": "details",
            "path": "details",
            "partitions": partitions,
            "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
        }));
    })
}

const AUTH: &str = "/$defs/auth/properties";
const RETRY: &str = "/$defs/retry/properties";
const STREAM: &str = "/$defs/stream/properties";
const PAGE: &str = "/$defs/stream/properties/pagination/properties";
const INCREMENTAL: &str = "/$defs/stream/properties/incremental/properties";
const PARTITIONS: &str = "/$defs/stream/properties/partitions/oneOf";
const BACKOFF: &str = "/$defs/backoff_strategy/oneOf";
const RULE: &str = "/$defs/retry_rule/properties";
const HANDLER: &str = "/$defs/retry_handler/properties";
const POLICY: &str = "/properties/api_budget/properties/policies/items/properties";
const QUERY: &str = "/$defs/stream/properties/query_properties/properties";
const TRANSFORMS: &str = "/$defs/stream/properties/transformations/properties";
const SECRET: &str = "{{ config['api_key'] }}";

/// One manifest for each enum value and each optional property of the schema.
fn cases() -> BTreeMap<String, Value> {
    let oauth = |extra: Value, kind: &str| {
        let mut oauth = json!({
            "type": kind,
            "token_url": "https://api.example.com/oauth/token",
            "client_id": "{{ config['client_id'] }}",
            "client_secret": SECRET
        });
        for (key, value) in extra.as_object().unwrap() {
            oauth[key] = value.clone();
        }
        auth(oauth)
    };
    let client = |extra: Value| oauth(extra, "oauth2_client_credentials");
    let offset = |extra: Value| {
        let mut offset = json!({"type": "offset", "offset_param": "offset"});
        for (key, value) in extra.as_object().unwrap() {
            offset[key] = value.clone();
        }
        pagination(offset)
    };
    let cursor = |extra: Value| {
        let mut cursor = json!({"type": "cursor", "cursor_path": ["next"], "param": "cursor"});
        for (key, value) in extra.as_object().unwrap() {
            cursor[key] = value.clone();
        }
        pagination(cursor)
    };
    let with = |mut base: Value, extra: Value| {
        for (key, value) in extra.as_object().unwrap() {
            base[key] = value.clone();
        }
        base
    };
    let session_login =
        json!({"base_url": "https://api.example.com", "path": "/login", "method": "POST"});
    let session = |extra: Value| {
        auth(with(
            json!({
                "type": "session_token", "login": session_login.clone(),
                "session_token_path": ["token"], "inject": {"bearer": true}
            }),
            extra,
        ))
    };
    let pool = |extra: Value| {
        auth(with(
            json!({
                "type": "token_pool",
                "credentials": [SECRET, "{{ config['refresh_token'] }}"]
            }),
            extra,
        ))
    };
    let login = |extra: Value| session(json!({"login": with(session_login.clone(), extra)}));
    let jwt = |extra: Value| {
        auth(with(
            json!({"type": "jwt", "secret_key": SECRET, "algorithm": "HS256"}),
            extra,
        ))
    };
    let selective = auth(json!({
        "type": "selective", "selection_path": ["region"],
        "authenticators": {"eu": {"type": "none"}}
    }));
    let selective = manifest(|manifest| {
        manifest["auth"] = selective["auth"].clone();
        manifest["config_schema"] =
            json!({"type": "object", "properties": {"region": {"type": "string"}}});
    });
    let retry = |retry: Value| top(json!({"retry": retry}));
    let rules = |rule: Value| retry(json!({"rules": [rule]}));
    let handlers = |handler: Value| retry(json!({"handlers": [handler]}));
    let backoff = |strategy: Value| retry(json!({"backoff": [strategy]}));
    // A manifest on which every response action has something to act on.
    let recover = |action: &str| {
        manifest(|manifest| {
            manifest["auth"] = json!({
                "type": "oauth2_client_credentials",
                "token_url": "https://api.example.com/oauth/token",
                "client_id": "{{ config['client_id'] }}",
                "client_secret": SECRET
            });
            manifest["retry"] = json!({"rules": [{"action": action, "http_codes": [413]}]});
            let stream = &mut manifest["streams"][0];
            stream["pagination"] = json!({
                "type": "offset", "offset_param": "offset", "limit_param": "limit",
                "page_size": 10, "reduce_page_size": {"min_page_size": 1}, "reset": {"after_records": 2}
            });
            stream["incremental"] = json!({
                "cursor_field": "updated_at", "format": "%Y-%m-%dT%H:%M:%SZ",
                "start": "2026-01-01T00:00:00Z", "step": "P10D", "granularity": "PT1S",
                "start_param": "from", "end_param": "to", "split_window": {"min_window": "P1D"}
            });
            stream["schema"] =
                json!({"type": "object", "properties": {"updated_at": {"type": "string"}}});
        })
    };
    let reduction = |extra: Value| {
        manifest(|manifest| {
            *manifest = recover("reduce_page_size");
            for (key, value) in extra.as_object().unwrap() {
                manifest["streams"][0]["pagination"]["reduce_page_size"][key] = value.clone();
            }
        })
    };
    let budget = |policy: Value| top(json!({"api_budget": {"policies": [policy]}}));
    let matcher = |matcher: Value| budget(json!({"type": "unlimited", "matchers": [matcher]}));
    let query = |query: Value| stream(json!({"query_properties": query}));
    let transform = |transformations: Value| stream(json!({"transformations": transformations}));
    let mut list: Vec<(String, Value)> = vec![
        // Top level.
        (
            "/properties/description".into(),
            top(json!({"description": "A covered manifest."})),
        ),
        (
            "/properties/config_schema".into(),
            top(
                json!({"config_schema": {"type": "object", "properties": {"region": {"type": "string"}}}}),
            ),
        ),
        ("/properties/base_url".into(), base()),
        ("/properties/auth".into(), auth(json!({"type": "none"}))),
        (
            "/properties/headers".into(),
            top(json!({"headers": {"Accept": "application/json"}})),
        ),
        (
            "/properties/retry".into(),
            top(json!({"retry": {"max_attempts": 3}})),
        ),
        (
            "/properties/api_budget".into(),
            top(json!({"api_budget": {"max_requests": 10, "window_seconds": 60}})),
        ),
        (
            "/properties/api_budget/properties/max_requests".into(),
            top(json!({"api_budget": {"max_requests": 10, "window_seconds": 60}})),
        ),
        (
            "/properties/api_budget/properties/window_seconds".into(),
            top(json!({"api_budget": {"max_requests": 10, "window_seconds": 60}})),
        ),
        (
            "/properties/api_budget/properties/max_concurrency".into(),
            top(json!({"api_budget": {"max_concurrency": 2}})),
        ),
        (
            "/properties/check".into(),
            top(json!({"check": {"stream_names": ["items"]}})),
        ),
        // Config normalization.
        (
            "/properties/config_normalization".into(),
            normalizing(json!({"remove_fields": ["zone"]})),
        ),
        (
            "/properties/config_normalization/items/oneOf/0/properties/when".into(),
            normalizing(json!({
                "add_fields": {"zone": "{{ config.region }}"},
                "when": "{{ config.get('zone') is none }}"
            })),
        ),
        (
            "/properties/config_normalization/items/oneOf/2/properties/when".into(),
            normalizing(json!({"remove_fields": ["zone"], "when": "{{ config.region }}"})),
        ),
        (
            CONFIG_VALUE_TYPE.into(),
            normalizing(json!({"add_fields": {"zone": {"value": "a", "value_type": "string"}}})),
        ),
        (
            format!("{CONFIG_VALUE_TYPE}=string"),
            normalizing(json!({"add_fields": {"zone": {"value": "a", "value_type": "string"}}})),
        ),
        (
            format!("{CONFIG_VALUE_TYPE}=integer"),
            normalizing(json!({"add_fields": {"zone": {"value": "1", "value_type": "integer"}}})),
        ),
        (
            format!("{CONFIG_VALUE_TYPE}=number"),
            normalizing(json!({"add_fields": {"zone": {"value": "1.5", "value_type": "number"}}})),
        ),
        (
            format!("{CONFIG_VALUE_TYPE}=boolean"),
            normalizing(
                json!({"add_fields": {"zone": {"value": "true", "value_type": "boolean"}}}),
            ),
        ),
        // Dynamic streams.
        (
            "/properties/dynamic_streams".into(),
            dynamic(json!({"values": [{"id": "a"}, {"id": "b"}]}), |_| {}),
        ),
        (
            "/properties/dynamic_streams/items/properties/check".into(),
            dynamic(json!({"values": [{"id": "a"}]}), |group| {
                group["check"] = json!({})
            }),
        ),
        (
            "/properties/dynamic_streams/items/properties/check/properties/stream_count".into(),
            dynamic(json!({"values": [{"id": "a"}]}), |group| {
                group["check"] = json!({"stream_count": 1});
            }),
        ),
        (
            format!("{DYNAMIC_REQUEST}/path"),
            instances_request(json!({})),
        ),
        (
            format!("{DYNAMIC_REQUEST}/base_url"),
            instances_request(json!({"base_url": "https://api.example.com/v2/"})),
        ),
        (
            format!("{DYNAMIC_REQUEST}/url"),
            dynamic(
                json!({"request": {"url": "https://api.example.com/groups"}}),
                |_| {},
            ),
        ),
        (
            format!("{DYNAMIC_REQUEST}/method"),
            instances_request(json!({"method": "GET"})),
        ),
        (
            format!("{DYNAMIC_REQUEST}/params"),
            instances_request(json!({"params": {"kind": "all"}})),
        ),
        (
            format!("{DYNAMIC_REQUEST}/headers"),
            instances_request(json!({"headers": {"X-Scope": "all"}})),
        ),
        (
            format!("{DYNAMIC_REQUEST}/body"),
            instances_request(json!({"method": "POST", "body": {"kind": "all"}})),
        ),
        (
            format!("{DYNAMIC_REQUEST}/records_path"),
            instances_request(json!({"records_path": ["groups"]})),
        ),
        (
            format!("{DYNAMIC_REQUEST}/decoder"),
            instances_request(json!({"decoder": "json"})),
        ),
        (
            format!("{DYNAMIC_REQUEST}/auth"),
            instances_request(json!({"auth": {"type": "none"}})),
        ),
        (
            format!("{DYNAMIC_REQUEST}/retry"),
            instances_request(json!({"retry": {"max_attempts": 2}})),
        ),
        (
            format!("{DYNAMIC_REQUEST}/pagination"),
            instances_request(json!({"pagination": {
                "type": "offset", "offset_param": "offset", "limit_param": "limit", "page_size": 10
            }})),
        ),
        // Datetime bounds.
        (
            "/$defs/datetime_bound/oneOf/2/properties/format".into(),
            incremental(json!({"start": {"datetime": "2026-01-01", "format": "%Y-%m-%d"}})),
        ),
        // Authentication.
        (format!("{AUTH}/type=none"), auth(json!({"type": "none"}))),
        (
            format!("{AUTH}/type=bearer"),
            auth(json!({"type": "bearer", "token": SECRET})),
        ),
        (
            format!("{AUTH}/type=api_key"),
            auth(json!({"type": "api_key", "token": SECRET, "header": "X-Api-Key"})),
        ),
        (
            format!("{AUTH}/type=basic"),
            auth(json!({"type": "basic", "username": "{{ config['username'] }}"})),
        ),
        (
            format!("{AUTH}/type=oauth2_client_credentials"),
            client(json!({})),
        ),
        (
            format!("{AUTH}/type=oauth2_refresh_token"),
            oauth(
                json!({"refresh_token": "{{ config['refresh_token'] }}"}),
                "oauth2_refresh_token",
            ),
        ),
        (format!("{AUTH}/type=session_token"), session(json!({}))),
        (format!("{AUTH}/type=token_pool"), pool(json!({}))),
        (
            format!("{AUTH}/credentials"),
            pool(
                json!({"credentials": [SECRET, "{{ config['username'] }}", "{{ config['client_id'] }}"]}),
            ),
        ),
        (
            format!("{AUTH}/default_rest_seconds"),
            pool(json!({"default_rest_seconds": 30, "header": "X-Api-Key", "prefix": ""})),
        ),
        // `custom` carries an authenticator an import could not express; it runs when the carried
        // component is one the runtime has.
        (
            format!("{AUTH}/type=custom"),
            auth(json!({"type": "custom", "raw": {"type": "NoAuth"}})),
        ),
        (
            format!("{AUTH}/token"),
            auth(json!({"type": "bearer", "token": SECRET})),
        ),
        (
            format!("{AUTH}/raw"),
            auth(json!({"type": "custom", "raw": {"type": "NoAuth"}})),
        ),
        (
            format!("{AUTH}/header"),
            auth(json!({"type": "api_key", "token": SECRET, "header": "X-Api-Key"})),
        ),
        (
            format!("{AUTH}/param"),
            auth(json!({"type": "api_key", "token": SECRET, "param": "api_key"})),
        ),
        (
            format!("{AUTH}/body_json"),
            manifest(|manifest| {
                manifest["auth"] =
                    json!({"type": "api_key", "token": SECRET, "body_json": "api_key"});
                manifest["streams"][0]["method"] = json!("POST");
            }),
        ),
        (
            format!("{AUTH}/prefix"),
            auth(
                json!({"type": "api_key", "token": SECRET, "header": "Authorization", "prefix": "Token "}),
            ),
        ),
        (
            format!("{AUTH}/username"),
            auth(json!({"type": "basic", "username": "{{ config['username'] }}"})),
        ),
        (
            format!("{AUTH}/password"),
            auth(
                json!({"type": "basic", "username": "{{ config['username'] }}", "password": SECRET}),
            ),
        ),
        (format!("{AUTH}/token_url"), client(json!({}))),
        (format!("{AUTH}/client_id"), client(json!({}))),
        (format!("{AUTH}/client_secret"), client(json!({}))),
        (
            format!("{AUTH}/refresh_token"),
            oauth(
                json!({"refresh_token": "{{ config['refresh_token'] }}"}),
                "oauth2_refresh_token",
            ),
        ),
        (
            format!("{AUTH}/scopes"),
            client(json!({"scopes": ["read"]})),
        ),
        (
            format!("{AUTH}/refresh_request_body"),
            client(json!({"refresh_request_body": {"audience": "api"}})),
        ),
        (
            format!("{AUTH}/access_token_name"),
            client(json!({"access_token_name": "token"})),
        ),
        (
            format!("{AUTH}/expires_in_name"),
            client(json!({"expires_in_name": "expires"})),
        ),
        (
            format!("{AUTH}/token_expiry_date_format"),
            client(json!({"token_expiry_date_format": "%Y-%m-%dT%H:%M:%SZ"})),
        ),
        // Retry.
        (
            format!("{RETRY}/max_attempts"),
            top(json!({"retry": {"max_attempts": 3}})),
        ),
        // Streams.
        (
            format!("{STREAM}/namespace"),
            stream(json!({"namespace": "shop"})),
        ),
        (
            format!("{STREAM}/base_url"),
            stream(json!({"base_url": "https://other.example.com/"})),
        ),
        (
            format!("{STREAM}/url"),
            manifest(|manifest| {
                manifest.as_object_mut().unwrap().remove("base_url");
                let stream = manifest["streams"][0].as_object_mut().unwrap();
                stream.remove("path");
                stream.insert("url".into(), json!("https://api.example.com/items"));
            }),
        ),
        (format!("{STREAM}/path"), base()),
        (
            format!("{STREAM}/method=GET"),
            stream(json!({"method": "GET"})),
        ),
        (
            format!("{STREAM}/method=POST"),
            stream(json!({"method": "POST"})),
        ),
        (format!("{STREAM}/method"), stream(json!({"method": "GET"}))),
        (
            format!("{STREAM}/params"),
            stream(json!({"params": {"expand": "all"}})),
        ),
        (
            format!("{STREAM}/headers"),
            stream(json!({"headers": {"Accept": "application/json"}})),
        ),
        (
            format!("{STREAM}/body"),
            stream(json!({"method": "POST", "body": {"query": "all"}})),
        ),
        (
            format!("{STREAM}/records_path"),
            stream(json!({"records_path": ["data"]})),
        ),
        (
            format!("{STREAM}/primary_key"),
            stream(json!({"primary_key": "id"})),
        ),
        (
            format!("{STREAM}/decoder"),
            stream(json!({"decoder": "json"})),
        ),
        (
            "/$defs/parser/oneOf/0=json".to_owned(),
            stream(json!({"decoder": "json"})),
        ),
        (
            "/$defs/parser/oneOf/0=jsonl".to_owned(),
            stream(json!({"decoder": "jsonl"})),
        ),
        (
            "/$defs/parser/oneOf/0=csv".to_owned(),
            stream(json!({"decoder": "csv"})),
        ),
        (
            format!("{STREAM}/decoder/oneOf/0=xml"),
            stream(json!({"decoder": "xml"})),
        ),
        (
            format!("{STREAM}/decoder/oneOf/0=default"),
            stream(json!({"decoder": "default"})),
        ),
        (
            format!("{STREAM}/auth"),
            stream(json!({"auth": {"type": "none"}})),
        ),
        (
            format!("{STREAM}/auth_header_shorthand"),
            stream(json!({
                "auth": {"type": "api_key", "token": SECRET, "header": "X-Api-Key"},
                "auth_header_shorthand": true
            })),
        ),
        (
            format!("{STREAM}/retry"),
            stream(json!({"retry": {"max_attempts": 2}})),
        ),
        (
            format!("{STREAM}/pagination"),
            pagination(json!({"type": "none"})),
        ),
        (format!("{STREAM}/incremental"), incremental(json!({}))),
        (
            format!("{STREAM}/partitions"),
            child(json!({"values": ["a", "b"], "param": "kind"})),
        ),
        (
            format!("{STREAM}/transformations"),
            stream(json!({"transformations": {"remove_fields": ["secret"]}})),
        ),
        (format!("{STREAM}/schema"), base()),
        // Pagination.
        (
            format!("{PAGE}/type=none"),
            pagination(json!({"type": "none"})),
        ),
        (format!("{PAGE}/type=offset"), offset(json!({}))),
        (
            format!("{PAGE}/type=page_number"),
            pagination(json!({"type": "page_number", "page_param": "page"})),
        ),
        (format!("{PAGE}/type=cursor"), cursor(json!({}))),
        (
            format!("{PAGE}/type=next_url"),
            pagination(json!({"type": "next_url", "next_url_path": ["next"]})),
        ),
        (
            format!("{PAGE}/type=link_header"),
            pagination(json!({"type": "link_header"})),
        ),
        (
            format!("{PAGE}/page_size"),
            offset(json!({"page_size": 100})),
        ),
        (format!("{PAGE}/offset_param"), offset(json!({}))),
        (
            format!("{PAGE}/limit_param"),
            offset(json!({"page_size": 100, "limit_param": "limit"})),
        ),
        (
            format!("{PAGE}/page_param"),
            pagination(json!({"type": "page_number", "page_param": "page"})),
        ),
        (
            format!("{PAGE}/limit_inject_into"),
            offset(
                json!({"page_size": 100, "limit_param": "limit", "limit_inject_into": "header"}),
            ),
        ),
        (
            format!("{PAGE}/limit_inject_into=request_parameter"),
            offset(json!({
                "page_size": 100, "limit_param": "limit", "limit_inject_into": "request_parameter"
            })),
        ),
        (
            format!("{PAGE}/limit_inject_into=header"),
            offset(
                json!({"page_size": 100, "limit_param": "limit", "limit_inject_into": "header"}),
            ),
        ),
        // The page number and the page size under a nested key of the JSON body.
        (
            format!("{PAGE}/limit_inject_into=body_json"),
            manifest(|manifest| {
                manifest["streams"][0]["method"] = json!("POST");
                manifest["streams"][0]["body"] = json!({"paging": {"sortOrder": "asc"}});
                manifest["streams"][0]["pagination"] = json!({
                    "type": "page_number", "page_param": ["paging", "pageNumber"],
                    "start_page": 1, "page_size": 100,
                    "limit_param": ["paging", "pageSize"],
                    "inject_into": "body_json", "limit_inject_into": "body_json"
                });
            }),
        ),
        (
            format!("{PAGE}/explicit"),
            pagination(json!({"type": "none", "explicit": true})),
        ),
        (
            format!("{PAGE}/inject_on_first_request"),
            offset(json!({"inject_on_first_request": false})),
        ),
        (
            format!("{PAGE}/expression"),
            pagination(
                json!({"type": "cursor", "expression": "{{ response['next'] }}", "param": "cursor"}),
            ),
        ),
        (
            format!("{PAGE}/stop_condition"),
            cursor(json!({"stop_condition": "{{ not response['next'] }}"})),
        ),
        (
            format!("{PAGE}/start_page"),
            pagination(json!({"type": "page_number", "page_param": "page", "start_page": 1})),
        ),
        (format!("{PAGE}/cursor_path"), cursor(json!({}))),
        (
            format!("{PAGE}/next_url_path"),
            pagination(json!({"type": "next_url", "next_url_path": ["next"]})),
        ),
        (format!("{PAGE}/param"), cursor(json!({}))),
        (
            format!("{PAGE}/inject_into"),
            cursor(json!({"inject_into": "request_parameter"})),
        ),
        (
            format!("{PAGE}/inject_into=request_parameter"),
            cursor(json!({"inject_into": "request_parameter"})),
        ),
        (
            format!("{PAGE}/inject_into=header"),
            cursor(json!({"inject_into": "header"})),
        ),
        (
            format!("{PAGE}/inject_into=body_json"),
            manifest(|manifest| {
                manifest["streams"][0]["method"] = json!("POST");
                manifest["streams"][0]["pagination"] = json!({
                    "type": "cursor", "cursor_path": ["next"], "param": "cursor",
                    "inject_into": "body_json"
                });
            }),
        ),
        (
            format!("{PAGE}/inject_into=path"),
            pagination(json!({"type": "cursor", "cursor_path": ["next"], "inject_into": "path"})),
        ),
        (
            format!("{PAGE}/stop_on_empty"),
            cursor(json!({"stop_on_empty": true})),
        ),
        // Incremental reads.
        (
            format!("{INCREMENTAL}/end"),
            incremental(json!({"end": "2026-02-01T00:00:00Z"})),
        ),
        (
            format!("{INCREMENTAL}/read_formats"),
            incremental(json!({"read_formats": ["%Y-%m-%dT%H:%M:%S.%fZ"]})),
        ),
        (
            format!("{INCREMENTAL}/step"),
            incremental(json!({"step": "P1D", "granularity": "PT1S"})),
        ),
        (
            format!("{INCREMENTAL}/lookback"),
            incremental(json!({"lookback": "P1D"})),
        ),
        (
            format!("{INCREMENTAL}/granularity"),
            incremental(json!({"step": "P1D", "granularity": "PT1S"})),
        ),
        (
            format!("{INCREMENTAL}/start_param"),
            incremental(json!({"start_param": "since"})),
        ),
        (
            format!("{INCREMENTAL}/end_param"),
            incremental(json!({"end": "2026-02-01T00:00:00Z", "end_param": "until"})),
        ),
        (
            format!("{INCREMENTAL}/inject_into"),
            incremental(json!({"start_param": "since", "inject_into": "request_parameter"})),
        ),
        (
            format!("{INCREMENTAL}/inject_into=request_parameter"),
            incremental(json!({"start_param": "since", "inject_into": "request_parameter"})),
        ),
        (
            format!("{INCREMENTAL}/inject_into=header"),
            incremental(json!({"start_param": "X-Since", "inject_into": "header"})),
        ),
        (
            format!("{INCREMENTAL}/inject_into=body_json"),
            manifest(|manifest| {
                manifest["streams"][0]["method"] = json!("POST");
                manifest["streams"][0]["incremental"] = json!({
                    "cursor_field": "updated_at",
                    "format": "%Y-%m-%dT%H:%M:%SZ",
                    "start": "2026-01-01T00:00:00Z",
                    "start_param": "since",
                    "inject_into": "body_json"
                });
            }),
        ),
        // Cursor kinds.
        (
            format!("{INCREMENTAL}/cursor_field"),
            incremental(json!({})),
        ),
        (format!("{INCREMENTAL}/format"), incremental(json!({}))),
        (format!("{INCREMENTAL}/start"), incremental(json!({}))),
        (
            format!("{INCREMENTAL}/type"),
            incremental(json!({"type": "datetime"})),
        ),
        (
            format!("{INCREMENTAL}/type=datetime"),
            incremental(json!({"type": "datetime"})),
        ),
        (
            format!("{INCREMENTAL}/type=incrementing_count"),
            counting(json!({})),
        ),
        (format!("{INCREMENTAL}/type=sync_token"), token(json!({}))),
        (
            format!("{INCREMENTAL}/token_path"),
            token(json!({"token_path": ["meta", "next"]})),
        ),
        (
            format!("{INCREMENTAL}/token_param"),
            token(json!({"token_param": "since_token"})),
        ),
        (
            format!("{INCREMENTAL}/completion_condition"),
            token(json!({"completion_condition": "{{ not response.more }}"})),
        ),
        (
            format!("{INCREMENTAL}/initial_token"),
            token(json!({"initial_token": "*"})),
        ),
        (
            format!("{INCREMENTAL}/inject_into=body_data"),
            manifest(|manifest| {
                manifest["streams"][0]["method"] = json!("POST");
                manifest["streams"][0]["incremental"] = json!({
                    "type": "incrementing_count", "cursor_field": "seq", "start": 0,
                    "start_param": "after", "inject_into": "body_data"
                });
                manifest["streams"][0]["schema"] =
                    json!({"type": "object", "properties": {"seq": {"type": "integer"}}});
            }),
        ),
        // Parent streams that no pipeline selects.
        ("/properties/parent_streams".to_owned(), hidden_parent()),
        (
            format!("{PARTITIONS}/0/properties/partition_field"),
            child(json!({"values": ["a", "b"], "param": "kind", "partition_field": "type_name"})),
        ),
        (
            format!("{PARTITIONS}/0/properties/resolve/properties/partition_field"),
            child(json!({"resolve": {
                "parent_stream": "items", "parent_key": "id", "param": "item_id",
                "partition_field": "parent_item"
            }})),
        ),
        // Rate limit signals.
        (
            "/properties/api_budget/properties/reset_header".to_owned(),
            top(
                json!({"api_budget": {"max_requests": 10, "window_seconds": 60,
                                      "reset_header": "x-reset"}}),
            ),
        ),
        (
            "/properties/api_budget/properties/remaining_header".to_owned(),
            top(
                json!({"api_budget": {"max_requests": 10, "window_seconds": 60,
                                      "remaining_header": "x-remaining"}}),
            ),
        ),
        (
            "/properties/api_budget/properties/rate_limit_statuses".to_owned(),
            top(
                json!({"api_budget": {"max_requests": 10, "window_seconds": 60,
                                      "rate_limit_statuses": [429, 503]}}),
            ),
        ),
        // Partitions.
        (
            format!("{PARTITIONS}/0/properties/resolve"),
            child(
                json!({"resolve": {"parent_stream": "items", "parent_key": "id", "param": "item_id"}}),
            ),
        ),
        (
            format!("{PARTITIONS}/0/properties/resolve/properties/inject_into"),
            child(json!({"resolve": {
                "parent_stream": "items", "parent_key": "id", "param": "item_id",
                "inject_into": "request_parameter"
            }})),
        ),
        (
            format!("{PARTITIONS}/0/properties/resolve/properties/inject_into=request_parameter"),
            child(json!({"resolve": {
                "parent_stream": "items", "parent_key": "id", "param": "item_id",
                "inject_into": "request_parameter"
            }})),
        ),
        (
            format!("{PARTITIONS}/0/properties/resolve/properties/inject_into=header"),
            child(json!({"resolve": {
                "parent_stream": "items", "parent_key": "id", "param": "X-Item",
                "inject_into": "header"
            }})),
        ),
        (
            format!("{PARTITIONS}/0/properties/resolve/properties/inject_into=path"),
            manifest(|manifest| {
                manifest["streams"].as_array_mut().unwrap().push(json!({
                    "name": "details",
                    "path": "items/{{ stream_partition.item_id }}/details",
                    "partitions": {"resolve": {
                        "parent_stream": "items", "parent_key": "id", "param": "item_id",
                        "inject_into": "path"
                    }},
                    "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
                }));
            }),
        ),
        (
            format!("{PARTITIONS}/0/properties/values"),
            child(json!({"values": ["a", "b"], "param": "kind"})),
        ),
        (
            format!("{PARTITIONS}/0/properties/param"),
            child(json!({"values": ["a", "b"], "param": "kind"})),
        ),
        // Transformations.
        (
            format!("{STREAM}/transformations/properties/add_fields"),
            stream(json!({"transformations": {"add_fields": {"origin": "api"}}})),
        ),
        (
            format!("{STREAM}/transformations/properties/remove_fields"),
            stream(json!({"transformations": {"remove_fields": ["secret"]}})),
        ),
        (
            format!("{STREAM}/transformations/properties/filter"),
            stream(json!({"transformations": {"filter": "{{ record['id'] > 0 }}"}})),
        ),
        // A1: Decoders and typed request bodies.
        (
            format!("{STREAM}/decoder/oneOf/0=iterable"),
            stream(json!({"decoder": "iterable"})),
        ),
        (
            "/$defs/parser/oneOf/2/properties/delimiter".to_owned(),
            stream(json!({"decoder": {"type": "csv", "delimiter": ";"}})),
        ),
        (
            "/$defs/parser/oneOf/2/properties/encoding".to_owned(),
            stream(json!({"decoder": {"type": "csv", "encoding": "utf-8"}})),
        ),
        (
            "/$defs/parser/oneOf/4/properties/carry".to_owned(),
            stream(json!({"decoder": {
                "type": "protobuf",
                "descriptor": "feed.pb",
                "message": "feed.v1.Feed",
                "carry": [{"from": ["header", "timestamp"], "into": ["entity"], "as": "taken_at"}]
            }})),
        ),
        (
            format!("{STREAM}/body/anyOf/2/properties/graphql/properties/variables"),
            stream(
                json!({"method": "POST", "body": {"graphql": {"query": "{ items { id } }", "variables": {"limit": 10}}}}),
            ),
        ),
        // A2: Requester cache, selector options, and shared schemas.
        (
            "/properties/schemas".to_owned(),
            top(json!({"schemas": {"Item": {"type": "object"}}})),
        ),
        (
            format!("{STREAM}/use_cache"),
            stream(json!({"use_cache": true})),
        ),
        (
            format!("{STREAM}/transform_before_filtering"),
            stream(json!({"transform_before_filtering": true})),
        ),
        (
            format!("{STREAM}/conditional_get"),
            manifest(|manifest| {
                manifest["streams"][0]["conditional_get"] = json!(true);
                manifest["streams"][0]["incremental"] =
                    json!({"type": "incrementing_count", "cursor_field": "seq", "start": 0});
                manifest["streams"][0]["schema"] =
                    json!({"type": "object", "properties": {"seq": {"type": "integer"}}});
            }),
        ),
        (
            format!("{STREAM}/schema_normalization=none"),
            stream(json!({"schema_normalization": "none"})),
        ),
        (
            format!("{STREAM}/schema_normalization=default"),
            stream(json!({"schema_normalization": "default"})),
        ),
        // A3: Transforms, partitions, and cursor options.
        (
            format!("{STREAM}/incremental/properties/is_data_feed"),
            stream(
                json!({"incremental": {"cursor_field": "updated_at", "format": "%Y-%m-%d", "start": "2026-01-01", "is_data_feed": true}}),
            ),
        ),
        (
            format!("{STREAM}/incremental/properties/is_client_side_incremental"),
            stream(
                json!({"incremental": {"cursor_field": "updated_at", "format": "%Y-%m-%d", "start": "2026-01-01", "is_client_side_incremental": true}}),
            ),
        ),
        (
            format!("{PARTITIONS}/0/properties/inject_into=request_parameter"),
            child(json!({"values": ["a"], "param": "kind", "inject_into": "request_parameter"})),
        ),
        (
            format!("{PARTITIONS}/0/properties/inject_into=header"),
            child(json!({"values": ["a"], "param": "kind", "inject_into": "header"})),
        ),
        (
            format!("{PARTITIONS}/0/properties/inject_into=body_json"),
            child(json!({"values": ["a"], "param": "kind", "inject_into": "body_json"})),
        ),
        (
            format!("{PARTITIONS}/0/properties/inject_into=body_data"),
            child(json!({"values": ["a"], "param": "kind", "inject_into": "body_data"})),
        ),
        (
            format!("{PARTITIONS}/0/properties/inject_into=path"),
            child(json!({"values": ["a"], "param": "kind", "inject_into": "path"})),
        ),
        (
            format!("{PARTITIONS}/0/properties/resolve/properties/incremental_dependency"),
            child(
                json!({"resolve": {"parent_stream": "items", "parent_key": "id", "param": "user_id", "incremental_dependency": true}}),
            ),
        ),
        (
            format!("{PARTITIONS}/0/properties/resolve/properties/extra_fields"),
            child(
                json!({"resolve": {"parent_stream": "items", "parent_key": "id", "param": "user_id", "extra_fields": [["org_id"]]}}),
            ),
        ),
        (
            format!("{STREAM}/transformations/properties/add_fields_condition"),
            stream(
                json!({"transformations": {"add_fields": {"origin": "api"}, "add_fields_condition": "{{ record.active }}"}}),
            ),
        ),
        (
            format!(
                "{STREAM}/transformations/properties/add_fields/additionalProperties/oneOf/3/properties/value_type=string"
            ),
            stream(
                json!({"transformations": {"add_fields": {"origin": {"value": "api", "value_type": "string"}}}}),
            ),
        ),
        (
            format!(
                "{STREAM}/transformations/properties/add_fields/additionalProperties/oneOf/3/properties/value_type=integer"
            ),
            stream(
                json!({"transformations": {"add_fields": {"count": {"value": "1", "value_type": "integer"}}}}),
            ),
        ),
        (
            format!(
                "{STREAM}/transformations/properties/add_fields/additionalProperties/oneOf/3/properties/value_type=number"
            ),
            stream(
                json!({"transformations": {"add_fields": {"score": {"value": "1.5", "value_type": "number"}}}}),
            ),
        ),
        (
            format!(
                "{STREAM}/transformations/properties/add_fields/additionalProperties/oneOf/3/properties/value_type=boolean"
            ),
            stream(
                json!({"transformations": {"add_fields": {"active": {"value": "true", "value_type": "boolean"}}}}),
            ),
        ),
        // JWT, selective and password authentication, and the session token.
        (format!("{AUTH}/type=jwt"), jwt(json!({}))),
        (format!("{AUTH}/algorithm"), jwt(json!({}))),
        (format!("{AUTH}/secret_key"), jwt(json!({}))),
        (
            format!("{AUTH}/base64_encode_secret_key"),
            jwt(json!({"base64_encode_secret_key": true})),
        ),
        (
            format!("{AUTH}/token_duration"),
            jwt(json!({"token_duration": 600})),
        ),
        (
            format!("{AUTH}/jwt_headers"),
            jwt(json!({"jwt_headers": {"kid": "key-1"}})),
        ),
        (
            format!("{AUTH}/jwt_payload"),
            jwt(json!({"jwt_payload": {"iss": "runnel"}})),
        ),
        (
            format!("{AUTH}/header_prefix"),
            jwt(json!({"header_prefix": "Token"})),
        ),
        (
            format!("{AUTH}/type=oauth2_password"),
            oauth(
                json!({"username": "{{ config['username'] }}", "password": SECRET}),
                "oauth2_password",
            ),
        ),
        (format!("{AUTH}/type=selective"), selective.clone()),
        (format!("{AUTH}/selection_path"), selective.clone()),
        (format!("{AUTH}/authenticators"), selective),
        (format!("{AUTH}/session_token_path"), session(json!({}))),
        (
            format!("{AUTH}/expiration_duration"),
            session(json!({"expiration_duration": "PT30M"})),
        ),
        (format!("{AUTH}/inject"), session(json!({}))),
        (
            format!("{AUTH}/inject/properties/bearer"),
            session(json!({"inject": {"bearer": true}})),
        ),
        (
            format!("{AUTH}/inject/properties/header"),
            session(json!({"inject": {"header": "X-Session"}})),
        ),
        (
            format!("{AUTH}/inject/properties/param"),
            session(json!({"inject": {"param": "session"}})),
        ),
        (
            format!("{AUTH}/inject/properties/token"),
            session(
                json!({"inject": {"header": "Authorization", "token": "Token {{ session_token }}"}}),
            ),
        ),
        (format!("{AUTH}/login"), session(json!({}))),
        (
            format!("{AUTH}/login/properties/url"),
            session(json!({"login": {"url": "https://api.example.com/login", "method": "POST"}})),
        ),
        (
            format!("{AUTH}/login/properties/base_url"),
            login(json!({})),
        ),
        (format!("{AUTH}/login/properties/path"), login(json!({}))),
        (format!("{AUTH}/login/properties/method"), login(json!({}))),
        (
            format!("{AUTH}/login/properties/method=GET"),
            login(json!({"method": "GET"})),
        ),
        (
            format!("{AUTH}/login/properties/method=POST"),
            login(json!({"method": "POST"})),
        ),
        (
            format!("{AUTH}/login/properties/params"),
            login(json!({"method": "GET", "params": {"scope": "read"}})),
        ),
        (
            format!("{AUTH}/login/properties/headers"),
            login(json!({"headers": {"Accept": "application/json"}})),
        ),
        (
            format!("{AUTH}/login/properties/body"),
            login(json!({"body": {"grant": "client"}})),
        ),
        (
            format!("{AUTH}/login/properties/auth"),
            login(
                json!({"auth": {"type": "basic", "username": "{{ config['username'] }}", "password": SECRET}}),
            ),
        ),
        // Retry handlers, rules and backoff strategies.
        (
            format!("{RETRY}/backoff"),
            backoff(json!({"constant": {"delay_seconds": 1}})),
        ),
        (
            format!("{RETRY}/rules"),
            rules(json!({"action": "retry", "http_codes": [429]})),
        ),
        (
            format!("{RETRY}/handlers"),
            handlers(json!({"max_attempts": 2})),
        ),
        (
            format!("{HANDLER}/max_attempts"),
            handlers(json!({"max_attempts": 2})),
        ),
        (
            format!("{HANDLER}/backoff"),
            handlers(json!({"backoff": [{"exponential": {}}]})),
        ),
        (
            format!("{HANDLER}/rules"),
            handlers(json!({"rules": [{"action": "ignore", "http_codes": [404]}]})),
        ),
        (
            format!("{BACKOFF}/0/properties/constant/properties/jitter_seconds"),
            backoff(json!({"constant": {"delay_seconds": 1, "jitter_seconds": 0.5}})),
        ),
        (
            format!("{BACKOFF}/1/properties/exponential/properties/factor"),
            backoff(json!({"exponential": {"factor": 2}})),
        ),
        (
            format!("{BACKOFF}/1/properties/exponential/properties/jitter_seconds"),
            backoff(json!({"exponential": {"jitter_seconds": 0.5}})),
        ),
        (
            format!("{BACKOFF}/2/properties/from_header/properties/regex"),
            backoff(json!({"from_header": {"header": "Retry-After", "regex": "(\\d+)"}})),
        ),
        (
            format!("{BACKOFF}/2/properties/from_header/properties/max_wait_seconds"),
            backoff(json!({"from_header": {"header": "Retry-After", "max_wait_seconds": 60}})),
        ),
        (
            format!("{BACKOFF}/3/properties/until_header/properties/regex"),
            backoff(json!({"until_header": {"header": "X-Reset", "regex": "(\\d+)"}})),
        ),
        (
            format!("{BACKOFF}/3/properties/until_header/properties/min_wait"),
            backoff(json!({"until_header": {"header": "X-Reset", "min_wait": 1}})),
        ),
        (
            format!("{BACKOFF}/3/properties/until_header/properties/max_wait_seconds"),
            backoff(json!({"until_header": {"header": "X-Reset", "max_wait_seconds": 60}})),
        ),
        (
            format!("{BACKOFF}/4/properties/from_response/properties/max_wait_seconds"),
            backoff(
                json!({"from_response": {"wait_seconds": "{{ response.retry_in }}", "max_wait_seconds": 60}}),
            ),
        ),
        (format!("{RULE}/action=success"), recover("success")),
        (format!("{RULE}/action=fail"), recover("fail")),
        (format!("{RULE}/action=retry"), recover("retry")),
        (format!("{RULE}/action=ignore"), recover("ignore")),
        (
            format!("{RULE}/action=rate_limited"),
            recover("rate_limited"),
        ),
        (
            format!("{RULE}/action=refresh_token_then_retry"),
            recover("refresh_token_then_retry"),
        ),
        (
            format!("{RULE}/action=reset_pagination"),
            recover("reset_pagination"),
        ),
        (
            format!("{RULE}/action=reduce_page_size"),
            recover("reduce_page_size"),
        ),
        (
            format!("{RULE}/action=split_request_window"),
            recover("split_request_window"),
        ),
        (
            format!("{RULE}/failure_type"),
            rules(json!({"action": "fail", "http_codes": [400], "failure_type": "config_error"})),
        ),
        (
            format!("{RULE}/failure_type=config_error"),
            rules(json!({"action": "fail", "http_codes": [400], "failure_type": "config_error"})),
        ),
        (
            format!("{RULE}/failure_type=system_error"),
            rules(json!({"action": "fail", "http_codes": [500], "failure_type": "system_error"})),
        ),
        (
            format!("{RULE}/failure_type=transient_error"),
            rules(
                json!({"action": "fail", "http_codes": [503], "failure_type": "transient_error"}),
            ),
        ),
        (
            format!("{RULE}/http_codes"),
            rules(json!({"action": "retry", "http_codes": [429]})),
        ),
        (
            format!("{RULE}/error_message_contains"),
            rules(json!({"action": "ignore", "error_message_contains": "not found"})),
        ),
        (
            format!("{RULE}/error_message"),
            rules(json!({"action": "fail", "error_message": "bad request"})),
        ),
        (
            format!("{RULE}/predicate"),
            rules(json!({"action": "retry", "predicate": "{{ 'rate_limited' in response }}"})),
        ),
        // Rate policies, concurrency and stream groups.
        (
            format!("{POLICY}/type=fixed_window"),
            budget(json!({"type": "fixed_window", "max_requests": 5, "window_seconds": 60})),
        ),
        (
            format!("{POLICY}/type=moving_window"),
            budget(json!({"type": "moving_window", "rates": [{"limit": 5, "window": "PT1M"}]})),
        ),
        (
            format!("{POLICY}/type=unlimited"),
            budget(json!({"type": "unlimited"})),
        ),
        (
            "/properties/api_budget/properties/policies".to_owned(),
            budget(json!({"type": "unlimited"})),
        ),
        (
            format!("{POLICY}/max_requests"),
            budget(json!({"type": "fixed_window", "max_requests": 5, "window": "PT1M"})),
        ),
        (
            format!("{POLICY}/window_seconds"),
            budget(json!({"type": "fixed_window", "max_requests": 5, "window_seconds": 60})),
        ),
        (
            format!("{POLICY}/window"),
            budget(json!({"type": "fixed_window", "max_requests": 5, "window": "PT1M"})),
        ),
        (
            format!("{POLICY}/rates"),
            budget(json!({"type": "moving_window", "rates": [{"limit": 5, "window": "PT1M"}]})),
        ),
        (
            format!("{POLICY}/matchers"),
            matcher(json!({"method": "GET"})),
        ),
        (
            format!("{POLICY}/matchers/items/properties/method"),
            matcher(json!({"method": "GET"})),
        ),
        (
            format!("{POLICY}/matchers/items/properties/url_base"),
            matcher(json!({"url_base": "https://api.example.com"})),
        ),
        (
            format!("{POLICY}/matchers/items/properties/path_pattern"),
            matcher(json!({"path_pattern": "/items.*"})),
        ),
        (
            format!("{POLICY}/matchers/items/properties/params"),
            matcher(json!({"params": {"kind": "all"}})),
        ),
        (
            format!("{POLICY}/matchers/items/properties/headers"),
            matcher(json!({"headers": {"Accept": "application/json"}})),
        ),
        (
            format!("{POLICY}/matchers/items/properties/weight"),
            matcher(json!({"weight": 2})),
        ),
        (
            "/properties/concurrency".to_owned(),
            top(json!({"concurrency": {"default": 2}})),
        ),
        (
            "/properties/concurrency/properties/max".to_owned(),
            top(json!({"concurrency": {"default": 2, "max": 4}})),
        ),
        (
            "/properties/stream_groups".to_owned(),
            top(json!({"stream_groups": [{"name": "exclusive", "streams": ["items"]}]})),
        ),
        // Decoders, selector options, recovery, transformations and queries.
        (
            format!("{TRANSFORMS}/add_fields/additionalProperties/oneOf/3/properties/value_type"),
            transform(json!({"add_fields": {"origin": {"value": "api", "value_type": "string"}}})),
        ),
        (
            "/$defs/parser/oneOf/2/properties/set_values_to_none".to_owned(),
            stream(json!({"decoder": {"type": "csv", "set_values_to_none": ["NULL", "N/A"]}})),
        ),
        (
            format!("{STREAM}/schema_normalization"),
            stream(json!({"schema_normalization": "default"})),
        ),
        (
            format!("{STREAM}/when"),
            manifest(|manifest| {
                manifest["config_schema"] =
                    json!({"type": "object", "properties": {"region": {"type": "string"}}});
                manifest["streams"][0]["when"] = json!("{{ config['region'] == 'eu' }}");
            }),
        ),
        (
            format!("{INCREMENTAL}/split_window"),
            recover("split_request_window"),
        ),
        (
            format!("{INCREMENTAL}/split_window/properties/min_window"),
            recover("split_request_window"),
        ),
        (
            format!("{INCREMENTAL}/split_window/properties/failure_message"),
            manifest(|manifest| {
                *manifest = recover("split_request_window");
                manifest["streams"][0]["incremental"]["split_window"]["failure_message"] =
                    json!("window too small");
            }),
        ),
        (
            format!("{PAGE}/reduce_page_size"),
            recover("reduce_page_size"),
        ),
        (
            format!("{PAGE}/reduce_page_size/properties/min_page_size"),
            recover("reduce_page_size"),
        ),
        (
            format!("{PAGE}/reduce_page_size/properties/divisor"),
            reduction(json!({"divisor": 4})),
        ),
        (
            format!("{PAGE}/reduce_page_size/properties/max_attempts"),
            reduction(json!({"max_attempts": 3})),
        ),
        (
            format!("{PAGE}/reduce_page_size/properties/backoff_seconds"),
            reduction(json!({"backoff_seconds": 1.5})),
        ),
        (
            format!("{PAGE}/reduce_page_size/properties/retries_at_min_page_size"),
            reduction(json!({"retries_at_min_page_size": 2})),
        ),
        (
            format!("{PAGE}/reduce_page_size/properties/failure_message"),
            reduction(json!({"failure_message": "Narrow the filter."})),
        ),
        (
            format!("{PAGE}/reduce_page_size/properties/reset_policy"),
            reduction(json!({"reset_policy": "never"})),
        ),
        (
            format!("{PAGE}/reduce_page_size/properties/reset_policy=never"),
            reduction(json!({"reset_policy": "never"})),
        ),
        (
            format!("{PAGE}/reduce_page_size/properties/reset_policy=after_successful_page"),
            reduction(json!({"reset_policy": "after_successful_page"})),
        ),
        (format!("{PAGE}/reset"), recover("reset_pagination")),
        (
            format!("{PAGE}/reset/properties/after_records"),
            recover("reset_pagination"),
        ),
        (
            format!("{PARTITIONS}/0/properties/group_size"),
            child(json!({"values": ["a", "b", "c"], "param": "kind", "group_size": 2})),
        ),
        (
            format!("{PARTITIONS}/0/properties/deduplicate"),
            child(
                json!({"values": ["a", "a"], "param": "kind", "group_size": 2, "deduplicate": true}),
            ),
        ),
        (
            format!("{PARTITIONS}/0/properties/inject_into"),
            child(json!({"values": ["a"], "param": "kind", "inject_into": "header"})),
        ),
        (
            format!("{TRANSFORMS}/flatten"),
            transform(json!({"flatten": {}})),
        ),
        (
            format!("{TRANSFORMS}/flatten/properties/flatten_lists"),
            transform(json!({"flatten": {"flatten_lists": false}})),
        ),
        (
            format!("{TRANSFORMS}/keys"),
            transform(json!({"keys": {"to_lower": true}})),
        ),
        (
            format!("{TRANSFORMS}/keys/properties/to_lower"),
            transform(json!({"keys": {"to_lower": true}})),
        ),
        (
            format!("{TRANSFORMS}/keys/properties/to_snake_case"),
            transform(json!({"keys": {"to_snake_case": true}})),
        ),
        (
            format!("{TRANSFORMS}/keys/properties/replace"),
            transform(json!({"keys": {"replace": {"old": "@", "new": ""}}})),
        ),
        (
            format!("{TRANSFORMS}/expand"),
            transform(json!({"expand": {"field_path": ["items"]}})),
        ),
        (
            format!("{TRANSFORMS}/expand/properties/keep_original"),
            transform(json!({"expand": {"field_path": ["items"], "keep_original": true}})),
        ),
        (
            format!("{TRANSFORMS}/expand/properties/merge_parent"),
            transform(json!({"expand": {"field_path": ["items"], "merge_parent": true}})),
        ),
        (
            format!("{TRANSFORMS}/expand/properties/on_no_records"),
            transform(json!({"expand": {"field_path": ["items"], "on_no_records": "skip"}})),
        ),
        (
            format!("{TRANSFORMS}/expand/properties/on_no_records=skip"),
            transform(json!({"expand": {"field_path": ["items"], "on_no_records": "skip"}})),
        ),
        (
            format!("{TRANSFORMS}/expand/properties/on_no_records=emit_parent"),
            transform(json!({"expand": {"field_path": ["items"], "on_no_records": "emit_parent"}})),
        ),
        (
            format!("{TRANSFORMS}/expand/properties/parent_fields"),
            transform(json!({"expand": {"field_path": ["items"],
                "parent_fields": [{"parent_path": ["id"], "record_path": ["parent_id"]}]}})),
        ),
        (
            format!("{STREAM}/query_properties"),
            query(json!({"properties": ["id", "name"]})),
        ),
        (
            format!("{QUERY}/properties"),
            query(json!({"properties": ["id", "name"]})),
        ),
        (
            format!("{QUERY}/always_include"),
            query(json!({"properties": ["id", "name"], "always_include": ["id"]})),
        ),
        (
            format!("{QUERY}/from_endpoint"),
            query(json!({"from_endpoint": {"path": "fields", "property_field_path": ["fields"]}})),
        ),
        (
            format!("{QUERY}/from_endpoint/properties/method"),
            query(
                json!({"from_endpoint": {"path": "fields", "method": "GET", "property_field_path": ["fields"]}}),
            ),
        ),
        (
            format!("{QUERY}/from_endpoint/properties/method=GET"),
            query(
                json!({"from_endpoint": {"path": "fields", "method": "GET", "property_field_path": ["fields"]}}),
            ),
        ),
        (
            format!("{QUERY}/from_endpoint/properties/method=POST"),
            query(
                json!({"from_endpoint": {"path": "fields", "method": "POST", "property_field_path": ["fields"]}}),
            ),
        ),
        (
            format!("{QUERY}/chunking"),
            query(
                json!({"properties": ["id", "name"], "chunking": {"limit_type": "property_count", "limit": 1}}),
            ),
        ),
        (
            format!("{QUERY}/chunking/properties/limit_type=property_count"),
            query(
                json!({"properties": ["id", "name"], "chunking": {"limit_type": "property_count", "limit": 1}}),
            ),
        ),
        (
            format!("{QUERY}/chunking/properties/limit_type=characters"),
            query(
                json!({"properties": ["id", "name"], "chunking": {"limit_type": "characters", "limit": 20}}),
            ),
        ),
        (
            format!("{QUERY}/chunking/properties/limit"),
            query(
                json!({"properties": ["id", "name"], "chunking": {"limit_type": "property_count", "limit": 1}}),
            ),
        ),
        (
            format!("{QUERY}/chunking/properties/merge_key"),
            query(
                json!({"properties": ["id", "name"], "chunking": {"limit_type": "property_count", "limit": 1, "merge_key": "id"}}),
            ),
        ),
    ];
    let flatten_object = transform(json!({"flatten_object": {
        "path": ["details"], "remove_original": true, "replace_record": false,
        "prefix": "detail_", "suffix": "_value"
    }}));
    list.push((
        format!("{TRANSFORMS}/flatten_object"),
        flatten_object.clone(),
    ));
    for key in ["remove_original", "replace_record", "prefix", "suffix"] {
        list.push((
            format!("{TRANSFORMS}/flatten_object/properties/{key}"),
            flatten_object.clone(),
        ));
    }
    add_job_cases(&mut list);
    add_file_cases(&mut list);
    add_quality_cases(&mut list);
    add_streaming_cases(&mut list);
    add_webhook_cases(&mut list);
    let count = list.len();
    let cases: BTreeMap<String, Value> = list.into_iter().collect();
    assert_eq!(cases.len(), count, "a site has two cases");
    cases
}

/// Stage `manifest` with a Source, a `gcs` Destination and a Pipeline over all its streams.
fn add_job_cases(cases: &mut Vec<(String, Value)>) {
    let job = json!({
        "create": {
            "url": "https://api.example.com/jobs",
            "method": "POST",
            "params": {"scope": "all"},
            "headers": {"accept": "application/json"},
            "body": {"scope": "all"},
            "auth": {"type": "api_key", "header": "X-Api-Key", "token": SECRET},
            "auth_header_shorthand": true,
            "retry": {"max_attempts": 2}
        },
        "poll": {
            "request": {"base_url": "https://api.example.com/", "path": "jobs/{{ creation_response.id }}"},
            "status_path": ["status"],
            "statuses": {
                "running": ["PENDING"], "completed": ["READY"], "failed": ["ERROR"],
                "timeout": [], "skipped": ["EMPTY"]
            },
            "timeout_minutes": 10
        },
        "resolve_target": {"url": "https://api.example.com/results/lookup", "params": {"id": "{{ polling_response.id }}"}},
        "target_path": ["result"],
        "download": {
            "request": {"url": "{{ download_target }}"},
            "records_path": ["items"],
            "decoder": "json",
            "pagination": {"type": "cursor", "cursor_path": ["next"], "param": "cursor"}
        },
        "abort": {"path": "jobs/{{ creation_response.id }}/abort", "method": "POST"},
        "delete": {"path": "jobs/{{ creation_response.id }}/delete", "method": "POST"},
        "response_decoder": "json",
        "failed_retry_wait_seconds": 1
    });
    let with_job = |job| {
        manifest(|manifest| {
            let stream = manifest["streams"][0].as_object_mut().unwrap();
            stream.remove("path");
            stream.insert("job".into(), job);
        })
    };
    for (definition, keys) in [
        ("stream", &["job"][..]),
        (
            "job",
            &[
                "target_path",
                "resolve_target",
                "abort",
                "delete",
                "response_decoder",
                "failed_retry_wait_seconds",
            ],
        ),
        (
            "job_request",
            &[
                "url",
                "base_url",
                "path",
                "method",
                "params",
                "headers",
                "body",
                "auth",
                "auth_header_shorthand",
                "retry",
            ],
        ),
        ("job_poll", &["timeout_minutes"]),
        ("job_statuses", &["skipped"]),
        ("job_download", &["records_path", "decoder", "pagination"]),
    ] {
        for key in keys {
            cases.push((
                format!("/$defs/{definition}/properties/{key}"),
                with_job(job.clone()),
            ));
        }
    }
    let mut csv_job = job.clone();
    csv_job["download"] = json!({
        "request": {"url": "{{ download_target }}"},
        "csv_result": {"preserve_na_values": true}
    });
    for suffix in ["", "/properties/preserve_na_values"] {
        cases.push((
            format!("/$defs/job_download/properties/csv_result{suffix}"),
            with_job(csv_job.clone()),
        ));
    }
    for decoder in ["json", "xml", "gzip_json"] {
        let mut job = job.clone();
        job["response_decoder"] = json!(decoder);
        cases.push((
            format!("/$defs/job/properties/response_decoder={decoder}"),
            with_job(job),
        ));
    }
    for decoder in ["json", "jsonl", "csv", "xml"] {
        let mut job = job.clone();
        job["download"]
            .as_object_mut()
            .unwrap()
            .remove("pagination");
        job["download"]["decoder"] = json!(decoder);
        cases.push((
            format!("/$defs/job_download/properties/decoder={decoder}"),
            with_job(job),
        ));
    }
}

fn add_file_cases(cases: &mut Vec<(String, Value)>) {
    let url = "https://media.example.com/files/{{ record.id }}.bin";
    let by_path = stream(json!({"files": {
        "url_path": ["file", "url"],
        "filename": "{{ record.id }}.bin"
    }}));
    let by_request = |request| {
        stream(json!({"files": {
            "filename": "{{ record.id }}.bin",
            "request": request
        }}))
    };
    cases.push(("/$defs/stream/properties/files".into(), by_path.clone()));
    cases.push(("/$defs/files/properties/url_path".into(), by_path));
    cases.push((
        "/$defs/files/properties/method".into(),
        stream(json!({"files": {
            "url_path": ["file", "url"],
            "method": "GET",
            "filename": "{{ record.id }}.bin"
        }})),
    ));
    cases.push((
        "/$defs/files/properties/list_path".into(),
        stream(json!({"files": {
            "url_path": ["url"],
            "list_path": ["attachments"],
            "filename": "{{ record.id }}.bin"
        }})),
    ));
    cases.push((
        "/$defs/files/properties/request".into(),
        by_request(json!({"url": url})),
    ));
    cases.push((
        "/$defs/files_request/properties/method".into(),
        by_request(json!({"url": url, "method": "GET"})),
    ));
    cases.push((
        "/$defs/files_request/properties/params".into(),
        by_request(json!({"url": url, "params": {"fmt": "opus"}})),
    ));
    cases.push((
        "/$defs/files_request/properties/headers".into(),
        by_request(json!({"url": url, "headers": {"X-Trace": "{{ record.id }}"}})),
    ));
    cases.push((
        "/$defs/files/properties/auth".into(),
        stream(json!({"files": {
            "filename": "{{ record.id }}.bin",
            "request": {"url": url},
            "auth": {"type": "none"}
        }})),
    ));
}

fn add_quality_cases(cases: &mut Vec<(String, Value)>) {
    let min_records = json!({"count": 10});
    let not_null = json!({"fields": ["id"]});
    let freshness = json!({"field": "updated_at", "max_age": "PT6H"});
    cases.push((
        "/$defs/stream/properties/quality".into(),
        stream(json!({"quality": {"min_records": min_records.clone()}})),
    ));
    for (check, block) in [
        ("min_records", min_records),
        ("not_null", not_null),
        ("freshness", freshness),
    ] {
        cases.push((
            format!("/$defs/quality/properties/{check}"),
            stream(json!({"quality": {check: block.clone()}})),
        ));
        cases.push((
            format!("/$defs/quality/properties/{check}/properties/on_fail"),
            stream(json!({"quality": {check: with_on_fail(&block, "fail")}})),
        ));
        for on_fail in ["fail", "warn"] {
            cases.push((
                format!("/$defs/quality/properties/{check}/properties/on_fail={on_fail}"),
                stream(json!({"quality": {check: with_on_fail(&block, on_fail)}})),
            ));
        }
    }
}

fn with_on_fail(block: &Value, on_fail: &str) -> Value {
    let mut block = block.clone();
    block["on_fail"] = json!(on_fail);
    block
}

fn add_streaming_cases(cases: &mut Vec<(String, Value)>) {
    let event_stream = |extra: Value| {
        let mut block = json!({
            "form": "event_stream",
            "position": {"event_id": true, "send_as": "header", "name": "Last-Event-ID"}
        });
        for (key, value) in extra.as_object().unwrap() {
            block[key] = value.clone();
        }
        stream(json!({"streaming": block}))
    };
    let ndjson = stream(json!({"streaming": {
        "form": "ndjson",
        "position": {
            "field": ["seq"],
            "send_as": "request_parameter",
            "name": "after",
            "start": "0"
        }
    }}));
    let websocket = stream(json!({"streaming": {
        "form": "websocket",
        "position": {
            "field": ["seq"],
            "send_as": "header",
            "name": "X-Resume-After"
        }
    }}));
    let full = event_stream(json!({
        "records_path": ["items"],
        "event_types": ["update"],
        "on_close": "reconnect",
        "batch": {"max_records": 500, "window_seconds": 5, "max_bytes": 2_097_152},
        "max_duration_seconds": 300,
        "idle_timeout_seconds": 30,
        "max_event_bytes": 262_144,
        "reconnect": {"initial_delay_ms": 500, "max_delay_seconds": 30, "max_attempts": 4}
    }));
    cases.push(("/$defs/stream/properties/streaming".into(), full.clone()));
    cases.push((
        "/$defs/streaming/properties/form=event_stream".into(),
        full.clone(),
    ));
    cases.push((
        "/$defs/streaming/properties/form=ndjson".into(),
        ndjson.clone(),
    ));
    cases.push((
        "/$defs/streaming/properties/form=websocket".into(),
        websocket,
    ));
    cases.push((
        "/$defs/streaming/properties/records_path".into(),
        full.clone(),
    ));
    cases.push((
        "/$defs/streaming/properties/position/properties/event_id".into(),
        full.clone(),
    ));
    cases.push((
        "/$defs/streaming/properties/position/properties/field".into(),
        ndjson.clone(),
    ));
    cases.push((
        "/$defs/streaming/properties/position/properties/send_as=header".into(),
        full.clone(),
    ));
    cases.push((
        "/$defs/streaming/properties/position/properties/send_as=request_parameter".into(),
        ndjson.clone(),
    ));
    cases.push((
        "/$defs/streaming/properties/position/properties/start".into(),
        ndjson,
    ));
    cases.push((
        "/$defs/streaming/properties/event_types".into(),
        full.clone(),
    ));
    cases.push(("/$defs/streaming/properties/on_close".into(), full.clone()));
    cases.push((
        "/$defs/streaming/properties/on_close=reconnect".into(),
        full.clone(),
    ));
    cases.push((
        "/$defs/streaming/properties/on_close=finish".into(),
        event_stream(json!({"on_close": "finish"})),
    ));
    for suffix in [
        "",
        "/properties/max_records",
        "/properties/window_seconds",
        "/properties/max_bytes",
    ] {
        cases.push((
            format!("/$defs/streaming/properties/batch{suffix}"),
            full.clone(),
        ));
    }
    cases.push((
        "/$defs/streaming/properties/max_duration_seconds".into(),
        full.clone(),
    ));
    cases.push((
        "/$defs/streaming/properties/idle_timeout_seconds".into(),
        full.clone(),
    ));
    cases.push((
        "/$defs/streaming/properties/max_event_bytes".into(),
        full.clone(),
    ));
    for suffix in [
        "",
        "/properties/initial_delay_ms",
        "/properties/max_delay_seconds",
        "/properties/max_attempts",
    ] {
        cases.push((
            format!("/$defs/streaming/properties/reconnect{suffix}"),
            full.clone(),
        ));
    }
    cases.push((
        "/$defs/streaming/properties/position/properties/send_as".into(),
        full.clone(),
    ));
    cases.push((
        "/$defs/streaming/properties/position/properties/name".into(),
        full.clone(),
    ));
    add_grpc_streaming_cases(cases);
}

/// A gRPC stream is addressed by its url alone: no path, and a position that goes into the request.
fn grpc_stream(grpc: Value) -> Value {
    manifest(|manifest| {
        let stream = manifest["streams"][0].as_object_mut().unwrap();
        stream.remove("path");
        stream.insert("url".into(), json!("https://grpc.example.com:443"));
        stream.insert(
            "streaming".into(),
            json!({
                "form": "grpc",
                "records_path": ["items"],
                "position": {"field": ["seq"], "start": "0"},
                "grpc": grpc
            }),
        );
    })
}

fn add_grpc_streaming_cases(cases: &mut Vec<(String, Value)>) {
    let request = json!({
        "message": {"topic": "readings", "after": "0"},
        "position_field": ["after"]
    });
    let reflection = grpc_stream(json!({
        "method": "feed.v1.Feed/Subscribe",
        "reflection": true,
        "request": request,
        "deadline_seconds": 600,
        "connect_timeout_seconds": 5,
        "keep_alive": {"interval_seconds": 30, "timeout_seconds": 10}
    }));
    let descriptor = grpc_stream(json!({
        "method": "feed.v1.Feed/Subscribe",
        "descriptor_file": "feed.pb",
        "request": request
    }));
    for site in [
        "/$defs/streaming/properties/form=grpc",
        "/$defs/streaming/properties/grpc",
        "/$defs/streaming/properties/grpc/properties/reflection",
        "/$defs/streaming/properties/grpc/properties/request",
        "/$defs/streaming/properties/grpc/properties/request/properties/message",
        "/$defs/streaming/properties/grpc/properties/request/properties/position_field",
        "/$defs/streaming/properties/grpc/properties/deadline_seconds",
        "/$defs/streaming/properties/grpc/properties/connect_timeout_seconds",
        "/$defs/streaming/properties/grpc/properties/keep_alive",
        "/$defs/streaming/properties/grpc/properties/keep_alive/properties/timeout_seconds",
    ] {
        cases.push((site.into(), reflection.clone()));
    }
    cases.push((
        "/$defs/streaming/properties/grpc/properties/descriptor_file".into(),
        descriptor,
    ));
}

fn add_webhook_cases(cases: &mut Vec<(String, Value)>) {
    // A webhook stream reads a secret from the config, so the manifest declares it; the case
    // manifests carry their own config schema, which `stage` keeps.
    let webhook = |streaming: Value| {
        manifest(|manifest| {
            manifest["config_schema"] = json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "signing_secret": {"type": "string", "secret": true},
                    "verify_token": {"type": "string", "secret": true}
                }
            });
            manifest["streams"][0]["streaming"] = streaming;
        })
    };
    let hmac = |extra: Value| {
        let mut auth = json!({
            "scheme": "hmac",
            "secret": "{{ config.signing_secret }}",
            "header": "X-Example-Signature"
        });
        for (key, value) in extra.as_object().unwrap() {
            auth[key] = value.clone();
        }
        auth
    };
    let block = |webhook_settings: Value| {
        let mut settings = json!({"path": "/hooks/items"});
        for (key, value) in webhook_settings.as_object().unwrap() {
            settings[key] = value.clone();
        }
        webhook(json!({"form": "webhook", "records_path": ["items"], "webhook": settings}))
    };
    let full = block(json!({
        "position_field": ["sequence"],
        "auth": hmac(json!({
            "algorithm": "sha256",
            "encoding": "hex",
            "prefix": "sha256=",
            "timestamp": {
                "header": "X-Example-Timestamp",
                "format": "unix_seconds",
                "tolerance_seconds": 300
            },
            "signed_payload": "{timestamp}.{body}"
        })),
        "handshake": {
            "method": "POST",
            "when": {"field": ["type"], "equals": "url_verification"},
            "challenge": {"field": ["challenge"]},
            "respond": {"as": "json", "field": "challenge"}
        },
        "responses": {"accepted": 200, "retry": 503},
        "queue_limit": 1000,
        "max_concurrent_requests": 64,
        "request_timeout_seconds": 30
    }));
    let sha512 = block(json!({"auth": hmac(json!({
        "algorithm": "sha512",
        "encoding": "base64",
        "timestamp": {"header": "X-Example-Timestamp", "format": "rfc3339"}
    }))}));
    let base64url = block(json!({"auth": hmac(json!({"encoding": "base64url"}))}));
    let get_handshake = block(json!({
        "auth": hmac(json!({})),
        "handshake": {
            "method": "GET",
            "when": {"param": "hub.mode", "equals": "subscribe"},
            "challenge": {"param": "hub.challenge"},
            "verification": {"param": "hub.verify_token", "secret": "{{ config.verify_token }}"},
            "respond": {"as": "text"}
        }
    }));
    let streaming = "/$defs/streaming/properties";
    let hook = "/$defs/webhook/properties";
    let auth = format!("{hook}/auth/oneOf/0/properties");
    let handshake = format!("{hook}/handshake/properties");
    let sites: Vec<(String, &Value)> = vec![
        (format!("{streaming}/form=webhook"), &full),
        (format!("{streaming}/webhook"), &full),
        (format!("{hook}/position_field"), &full),
        (format!("{hook}/queue_limit"), &full),
        (format!("{hook}/max_concurrent_requests"), &full),
        (format!("{hook}/request_timeout_seconds"), &full),
        (format!("{hook}/responses"), &full),
        (format!("{hook}/responses/properties/accepted"), &full),
        (format!("{hook}/responses/properties/retry"), &full),
        (format!("{hook}/handshake"), &full),
        (format!("{auth}/algorithm"), &full),
        (format!("{auth}/algorithm=sha256"), &full),
        (format!("{auth}/algorithm=sha512"), &sha512),
        (format!("{auth}/encoding"), &full),
        (format!("{auth}/encoding=hex"), &full),
        (format!("{auth}/encoding=base64"), &sha512),
        (format!("{auth}/encoding=base64url"), &base64url),
        (format!("{auth}/prefix"), &full),
        (format!("{auth}/signed_payload"), &full),
        (format!("{auth}/timestamp"), &full),
        (format!("{auth}/timestamp/properties/format"), &full),
        (
            format!("{auth}/timestamp/properties/format=unix_seconds"),
            &full,
        ),
        (
            format!("{auth}/timestamp/properties/format=rfc3339"),
            &sha512,
        ),
        (
            format!("{auth}/timestamp/properties/tolerance_seconds"),
            &full,
        ),
        (format!("{handshake}/method"), &full),
        (format!("{handshake}/method=POST"), &full),
        (format!("{handshake}/method=GET"), &get_handshake),
        (format!("{handshake}/when/properties/field"), &full),
        (format!("{handshake}/when/properties/param"), &get_handshake),
        (format!("{handshake}/challenge/properties/field"), &full),
        (
            format!("{handshake}/challenge/properties/param"),
            &get_handshake,
        ),
        (format!("{handshake}/verification"), &get_handshake),
        (format!("{handshake}/respond"), &full),
        (format!("{handshake}/respond/properties/as=json"), &full),
        (
            format!("{handshake}/respond/properties/as=text"),
            &get_handshake,
        ),
        (format!("{handshake}/respond/properties/field"), &full),
    ];
    for (site, case) in sites {
        cases.push((site, case.clone()));
    }
    // `position` is optional now that a form without a position exists: the other forms still
    // carry it, and a webhook stream names none.
    cases.push((
        "/$defs/streaming/properties/position".into(),
        stream(json!({"streaming": {
            "form": "ndjson",
            "position": {"field": ["seq"], "send_as": "request_parameter", "name": "after"}
        }})),
    ));
}

fn stage(tag: usize, manifest: &Value) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("manifest-schema-coverage")
        .join(tag.to_string());
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("manifests/coverage")).unwrap();
    std::fs::create_dir_all(dir.join("pipelines")).unwrap();
    let write = |name: &str, value: &Value| {
        std::fs::write(dir.join(name), serde_json::to_vec_pretty(value).unwrap()).unwrap();
    };
    // A manifest declares every value its templates read: the case manifests name the secrets
    // below without a config_schema of their own, so the staged copy declares them, closed.
    let mut staged = manifest.clone();
    let text = manifest.to_string();
    let read: Vec<&str> = [
        "api_key",
        "refresh_token",
        "client_id",
        "username",
        "signing_secret",
        "verify_token",
    ]
    .into_iter()
    .filter(|name| {
        text.contains(&format!("config['{name}']")) || text.contains(&format!("config.{name}"))
    })
    .collect();
    if !read.is_empty() || staged.get("config_schema").is_some() {
        let schema = &mut staged["config_schema"];
        schema["type"] = json!("object");
        schema["additionalProperties"] = json!(false);
        for name in &read {
            schema["properties"][*name] = json!({"type": "string", "secret": true});
        }
    }
    let manifest = &staged;
    write("manifests/coverage/manifest.yaml", manifest);
    // A gRPC stream's descriptor file sits next to the manifest.
    if manifest.to_string().contains("feed.pb") {
        // A build with the `protobuf` feature reads the descriptor and finds the message in it
        // when the manifest loads, so it gets a real one; the others only need the file.
        #[cfg(feature = "protobuf")]
        let descriptor = common::protobuf_descriptor::feed_descriptor();
        #[cfg(not(feature = "protobuf"))]
        let descriptor = vec![0x0a, 0x00];
        std::fs::write(dir.join("manifests/coverage/feed.pb"), descriptor).unwrap();
    }
    let incremental =
        |stream: &Value| stream.get("incremental").is_some() || stream.get("streaming").is_some();
    let streams: Vec<Value> = manifest["streams"]
        .as_array()
        .unwrap()
        .iter()
        .map(|stream| {
            let mut selected = json!({
                "name": stream["name"],
                "sync_mode": if incremental(stream) { "incremental" } else { "full_refresh" }
            });
            if let Some(namespace) = stream.get("namespace") {
                selected["namespace"] = namespace.clone();
            }
            if stream.get("files").is_some() {
                selected["files"] = json!({
                    "allowed_origins": ["https://files.example.com"],
                    "content_types": ["application/octet-stream"],
                    "max_file_bytes": 1000,
                    "max_run_bytes": 1000,
                    "max_files_per_run": 10
                });
            }
            selected
        })
        .collect();
    // A source names only the secrets its manifest reads.
    let text = manifest.to_string();
    let secrets: serde_json::Map<String, Value> = [
        "api_key",
        "refresh_token",
        "client_id",
        "username",
        "signing_secret",
        "verify_token",
    ]
    .into_iter()
    .filter(|name| {
        text.contains(&format!("config['{name}']")) || text.contains(&format!("config.{name}"))
    })
    .map(|name| {
        (
            name.to_owned(),
            json!(format!("projects/12345/secrets/{name}/versions/latest")),
        )
    })
    .collect();
    let mut source = json!({"manifest": "coverage"});
    if manifest
        .pointer("/config_schema/properties/region")
        .is_some()
    {
        source["config"] = json!({"region": "eu"});
    }
    if !secrets.is_empty() {
        source["secrets"] = Value::Object(secrets);
    }
    write(
        "pipelines/pipeline.json",
        &json!({
            "api_version": "runnel/v1", "kind": "pipeline", "id": "coverage",
            "source": source,
            "destination": {
                "manifest": "gcs", "config": {"bucket": "example-bucket", "format": "parquet"}
            },
            "streams": streams,
            "output": {"write_mode": "append"}
        }),
    );
    dir.join("pipelines/pipeline.json")
}

#[test]
fn every_enum_value_and_optional_field_of_the_manifest_schema_validates() {
    common::register_objects();
    let mut declared = BTreeSet::new();
    sites(&schema(), "", &mut declared);
    let cases = cases();
    let covered: BTreeSet<String> = cases.keys().cloned().collect();
    let missing: Vec<&String> = declared.difference(&covered).collect();
    let stale: Vec<&String> = covered.difference(&declared).collect();
    assert!(
        missing.is_empty() && stale.is_empty(),
        "the schema declares sites without a case: {missing:#?}\ncases the schema no longer declares: {stale:#?}"
    );
    let mut refused = Vec::new();
    for (index, (site, manifest)) in cases.iter().enumerate() {
        let pipeline = stage(index, manifest);
        if let Err(failure) =
            runnel_core::load_pipeline(&pipeline, runnel_core::LoadScope::All, None)
        {
            refused.push(format!("{site}: {failure}"));
        }
    }
    assert!(
        refused.is_empty(),
        "the schema accepts what validate refuses:\n{}",
        refused.join("\n")
    );
}

#[derive(Clone, Copy)]
enum Disposition {
    /// Expressed natively; `pointer` is a JSON Pointer into `schemas/runnel-manifest.schema.json`.
    Native { pointer: &'static str },
    /// Deliberately not offered in the native manifest contract, with a non-empty reason.
    NotOffered { reason: &'static str },
}

const CUSTOM_CODE_REASON: &str = "Runnel never executes connector code that a manifest names.";

const NATIVE_PARITY: &[(&str, Disposition)] = &[
    (
        "AddFields",
        Disposition::Native {
            pointer: "/$defs/stream/properties/transformations/properties/add_fields",
        },
    ),
    (
        "AddedFieldDefinition",
        Disposition::Native {
            pointer: "/$defs/stream/properties/transformations/properties/add_fields/additionalProperties",
        },
    ),
    (
        "ApiKeyAuthenticator",
        Disposition::Native {
            pointer: "/$defs/auth/properties/header",
        },
    ),
    (
        "AsyncJobStatusMap",
        Disposition::Native {
            pointer: "/$defs/job_statuses",
        },
    ),
    (
        "AsyncRetriever",
        Disposition::Native {
            pointer: "/$defs/job",
        },
    ),
    (
        "AuthFlow",
        Disposition::NotOffered {
            reason: "Airbyte UI OAuth consent metadata; inert in the engine.",
        },
    ),
    (
        "BasicHttpAuthenticator",
        Disposition::Native {
            pointer: "/$defs/auth/properties/username",
        },
    ),
    (
        "BearerAuthenticator",
        Disposition::Native {
            pointer: "/$defs/auth/properties/token",
        },
    ),
    (
        "BlockSimultaneousSyncsAction",
        Disposition::Native {
            pointer: "/properties/stream_groups",
        },
    ),
    (
        "CheckDynamicStream",
        Disposition::NotOffered {
            reason: "Checks cannot select generated streams.",
        },
    ),
    (
        "CheckStream",
        Disposition::Native {
            pointer: "/properties/check/properties/stream_names",
        },
    ),
    (
        "CombineMode",
        Disposition::NotOffered {
            reason: "Record selection cannot combine several extractors with a union or first-match policy.",
        },
    ),
    (
        "CombinedExtractor",
        Disposition::NotOffered {
            reason: "Record selection cannot combine several extractors with a union or first-match policy.",
        },
    ),
    (
        "ComplexFieldType",
        Disposition::Native {
            pointer: "/$defs/stream/properties/schema",
        },
    ),
    (
        "ComponentMappingDefinition",
        Disposition::Native {
            pointer: "/properties/dynamic_streams/items/properties/template",
        },
    ),
    (
        "CompositeErrorHandler",
        Disposition::Native {
            pointer: "/$defs/retry/properties/handlers",
        },
    ),
    (
        "ConcurrencyLevel",
        Disposition::Native {
            pointer: "/properties/concurrency",
        },
    ),
    (
        "ConditionalStreams",
        Disposition::Native {
            pointer: "/$defs/stream/properties/when",
        },
    ),
    (
        "ConfigAddFields",
        Disposition::Native {
            pointer: "/properties/config_normalization/items/oneOf/0",
        },
    ),
    (
        "ConfigComponentsResolver",
        Disposition::Native {
            pointer: "/properties/dynamic_streams/items/properties/instances/oneOf/1",
        },
    ),
    (
        "ConfigMigration",
        Disposition::NotOffered {
            reason: "Stored configuration migrations are outside the manifest contract.",
        },
    ),
    (
        "ConfigRemapField",
        Disposition::Native {
            pointer: "/properties/config_normalization/items/oneOf/1",
        },
    ),
    (
        "ConfigRemoveFields",
        Disposition::Native {
            pointer: "/properties/config_normalization/items/oneOf/2",
        },
    ),
    (
        "ConstantBackoffStrategy",
        Disposition::Native {
            pointer: "/$defs/backoff_strategy/oneOf/0/properties/constant",
        },
    ),
    (
        "CsvDecoder",
        Disposition::Native {
            pointer: "/$defs/parser/oneOf/2",
        },
    ),
    (
        "CursorPagination",
        Disposition::Native {
            pointer: "/$defs/stream/properties/pagination/properties/cursor_path",
        },
    ),
    (
        "CustomAuthenticator",
        Disposition::NotOffered {
            reason: CUSTOM_CODE_REASON,
        },
    ),
    (
        "CustomBackoffStrategy",
        Disposition::NotOffered {
            reason: CUSTOM_CODE_REASON,
        },
    ),
    (
        "CustomConfigTransformation",
        Disposition::NotOffered {
            reason: CUSTOM_CODE_REASON,
        },
    ),
    (
        "CustomDecoder",
        Disposition::NotOffered {
            reason: CUSTOM_CODE_REASON,
        },
    ),
    (
        "CustomErrorHandler",
        Disposition::NotOffered {
            reason: CUSTOM_CODE_REASON,
        },
    ),
    (
        "CustomPaginationStrategy",
        Disposition::NotOffered {
            reason: CUSTOM_CODE_REASON,
        },
    ),
    (
        "CustomPartitionRouter",
        Disposition::NotOffered {
            reason: CUSTOM_CODE_REASON,
        },
    ),
    (
        "CustomRecordExtractor",
        Disposition::NotOffered {
            reason: CUSTOM_CODE_REASON,
        },
    ),
    (
        "CustomRecordFilter",
        Disposition::NotOffered {
            reason: CUSTOM_CODE_REASON,
        },
    ),
    (
        "CustomRequester",
        Disposition::NotOffered {
            reason: CUSTOM_CODE_REASON,
        },
    ),
    (
        "CustomRetriever",
        Disposition::NotOffered {
            reason: CUSTOM_CODE_REASON,
        },
    ),
    (
        "CustomSchemaLoader",
        Disposition::NotOffered {
            reason: CUSTOM_CODE_REASON,
        },
    ),
    (
        "CustomSchemaNormalization",
        Disposition::NotOffered {
            reason: CUSTOM_CODE_REASON,
        },
    ),
    (
        "CustomStateMigration",
        Disposition::NotOffered {
            reason: CUSTOM_CODE_REASON,
        },
    ),
    (
        "CustomTransformation",
        Disposition::NotOffered {
            reason: CUSTOM_CODE_REASON,
        },
    ),
    (
        "CustomValidationStrategy",
        Disposition::NotOffered {
            reason: CUSTOM_CODE_REASON,
        },
    ),
    (
        "DatetimeBasedCursor",
        Disposition::Native {
            pointer: "/$defs/stream/properties/incremental",
        },
    ),
    (
        "DeclarativeStream",
        Disposition::Native {
            pointer: "/$defs/stream",
        },
    ),
    (
        "DeclarativeStream.file_uploader",
        Disposition::Native {
            pointer: "/$defs/stream/properties/files",
        },
    ),
    (
        "DefaultErrorHandler",
        Disposition::Native {
            pointer: "/$defs/retry",
        },
    ),
    (
        "DefaultPaginator",
        Disposition::Native {
            pointer: "/$defs/stream/properties/pagination",
        },
    ),
    (
        "DpathExtractor",
        Disposition::Native {
            pointer: "/$defs/stream/properties/records_path",
        },
    ),
    (
        "DpathFlattenFields",
        Disposition::Native {
            pointer: "/$defs/stream/properties/transformations/properties/flatten_object",
        },
    ),
    (
        "DpathValidator",
        Disposition::NotOffered {
            reason: "Declare configuration constraints in config_schema.",
        },
    ),
    (
        "DynamicDeclarativeStream",
        Disposition::Native {
            pointer: "/properties/dynamic_streams",
        },
    ),
    (
        "DynamicSchemaLoader",
        Disposition::Native {
            pointer: "/$defs/stream/properties/schema",
        },
    ),
    (
        "DynamicStreamCheckConfig",
        Disposition::Native {
            pointer: "/properties/dynamic_streams/items/properties/check",
        },
    ),
    (
        "ExponentialBackoffStrategy",
        Disposition::Native {
            pointer: "/$defs/backoff_strategy/oneOf/1/properties/exponential",
        },
    ),
    (
        "FixedWindowCallRatePolicy",
        Disposition::Native {
            pointer: "/properties/api_budget/properties/policies",
        },
    ),
    (
        "FlattenFields",
        Disposition::Native {
            pointer: "/$defs/stream/properties/transformations/properties/flatten",
        },
    ),
    (
        "GroupByKeyMergeStrategy",
        Disposition::Native {
            pointer: "/$defs/stream/properties/query_properties/properties/chunking/properties/merge_key",
        },
    ),
    (
        "GroupingPartitionRouter",
        Disposition::Native {
            pointer: "/$defs/stream/properties/partitions/oneOf/0/properties/group_size",
        },
    ),
    (
        "GzipDecoder",
        Disposition::Native {
            pointer: "/$defs/parser/oneOf/3",
        },
    ),
    (
        "HTTPAPIBudget",
        Disposition::Native {
            pointer: "/properties/api_budget",
        },
    ),
    (
        "HttpComponentsResolver",
        Disposition::Native {
            pointer: "/properties/dynamic_streams/items/properties/instances/oneOf/2",
        },
    ),
    (
        "HttpRequestRegexMatcher",
        Disposition::Native {
            pointer: "/properties/api_budget/properties/policies/items/properties/matchers",
        },
    ),
    (
        "HttpRequester",
        Disposition::Native {
            pointer: "/$defs/stream/properties/path",
        },
    ),
    (
        "HttpResponseFilter",
        Disposition::Native {
            pointer: "/$defs/retry_rule",
        },
    ),
    (
        "IncrementingCountCursor",
        Disposition::Native {
            pointer: "/$defs/stream/properties/incremental/properties/type",
        },
    ),
    (
        "InlineSchemaLoader",
        Disposition::Native {
            pointer: "/$defs/stream/properties/schema",
        },
    ),
    (
        "IterableDecoder",
        Disposition::Native {
            pointer: "/$defs/stream/properties/decoder",
        },
    ),
    (
        "JsonDecoder",
        Disposition::Native {
            pointer: "/$defs/parser",
        },
    ),
    (
        "JsonFileSchemaLoader",
        Disposition::Native {
            pointer: "/$defs/stream/properties/schema",
        },
    ),
    (
        "JsonItemsDecoder",
        Disposition::Native {
            pointer: "/$defs/parser/oneOf/1",
        },
    ),
    (
        "JsonSchemaPropertySelector",
        Disposition::NotOffered {
            reason: "Query properties cannot be selected by catalog columns.",
        },
    ),
    (
        "JsonlDecoder",
        Disposition::Native {
            pointer: "/$defs/parser",
        },
    ),
    (
        "JwtAuthenticator",
        Disposition::Native {
            pointer: "/$defs/auth/properties/algorithm",
        },
    ),
    (
        "KeyTransformation",
        Disposition::Native {
            pointer: "/$defs/stream/properties/transformations/properties/flatten_object/properties/prefix",
        },
    ),
    (
        "KeysReplace",
        Disposition::Native {
            pointer: "/$defs/stream/properties/transformations/properties/keys/properties/replace",
        },
    ),
    (
        "KeysToLower",
        Disposition::Native {
            pointer: "/$defs/stream/properties/transformations/properties/keys/properties/to_lower",
        },
    ),
    (
        "KeysToSnakeCase",
        Disposition::Native {
            pointer: "/$defs/stream/properties/transformations/properties/keys/properties/to_snake_case",
        },
    ),
    (
        "LegacySessionTokenAuthenticator",
        Disposition::NotOffered {
            reason: "Deprecated in Airbyte CDK v7.45.0; superseded by SessionTokenAuthenticator (auth.type: session_token).",
        },
    ),
    (
        "LegacyToPerPartitionStateMigration",
        Disposition::NotOffered {
            reason: "Migrates legacy Airbyte state; belongs to state import, not the native manifest contract.",
        },
    ),
    (
        "ListPartitionRouter",
        Disposition::Native {
            pointer: "/$defs/stream/properties/partitions/oneOf/0/properties/values",
        },
    ),
    (
        "MinMaxDatetime",
        Disposition::Native {
            pointer: "/$defs/datetime_bound",
        },
    ),
    (
        "MovingWindowCallRatePolicy",
        Disposition::Native {
            pointer: "/properties/api_budget/properties/policies/items/properties/rates",
        },
    ),
    (
        "NoAuth",
        Disposition::Native {
            pointer: "/$defs/auth/properties/type",
        },
    ),
    (
        "NoPagination",
        Disposition::Native {
            pointer: "/$defs/stream/properties/pagination/properties/type",
        },
    ),
    (
        "OAuthAuthenticator",
        Disposition::Native {
            pointer: "/$defs/auth/properties/token_url",
        },
    ),
    (
        "OAuthConfigSpecification",
        Disposition::NotOffered {
            reason: "Airbyte UI OAuth specification metadata; inert in the engine.",
        },
    ),
    (
        "OffsetIncrement",
        Disposition::Native {
            pointer: "/$defs/stream/properties/pagination/properties/offset_param",
        },
    ),
    (
        "PageIncrement",
        Disposition::Native {
            pointer: "/$defs/stream/properties/pagination/properties/page_param",
        },
    ),
    (
        "PageSizeReduction",
        Disposition::Native {
            pointer: "/$defs/stream/properties/pagination/properties/reduce_page_size",
        },
    ),
    (
        "PaginationReset",
        Disposition::Native {
            pointer: "/$defs/stream/properties/pagination/properties/reset",
        },
    ),
    (
        "PaginationResetLimits",
        Disposition::Native {
            pointer: "/$defs/stream/properties/pagination/properties/reset/properties/after_records",
        },
    ),
    (
        "ParametrizedComponentsResolver",
        Disposition::Native {
            pointer: "/properties/dynamic_streams/items/properties/instances/oneOf/0",
        },
    ),
    (
        "ParentFieldPath",
        Disposition::Native {
            pointer: "/$defs/stream/properties/transformations/properties/expand/properties/parent_fields",
        },
    ),
    (
        "ParentStreamConfig",
        Disposition::Native {
            pointer: "/$defs/stream/properties/partitions/oneOf/0/properties/resolve",
        },
    ),
    (
        "PredicateValidator",
        Disposition::NotOffered {
            reason: "Configuration validation does not evaluate arbitrary values before applying constraints.",
        },
    ),
    (
        "PrimaryKey",
        Disposition::Native {
            pointer: "/$defs/stream/properties/primary_key",
        },
    ),
    (
        "PropertiesFromEndpoint",
        Disposition::Native {
            pointer: "/$defs/stream/properties/query_properties/properties/from_endpoint",
        },
    ),
    (
        "PropertyChunking",
        Disposition::Native {
            pointer: "/$defs/stream/properties/query_properties/properties/chunking",
        },
    ),
    (
        "QueryProperties",
        Disposition::Native {
            pointer: "/$defs/stream/properties/query_properties",
        },
    ),
    (
        "QuotaStatusSource",
        Disposition::NotOffered {
            reason: "A native token_pool rests a credential on its rate-limit response; it does not query a quota endpoint.",
        },
    ),
    (
        "Rate",
        Disposition::Native {
            pointer: "/properties/api_budget/properties/policies/items/properties/rates/items",
        },
    ),
    (
        "RateLimitedMultipleTokenAuthenticator",
        Disposition::NotOffered {
            reason: "A native token_pool (auth.type: token_pool) rotates secret references and rests a rate-limited one; it does not read quota from an endpoint.",
        },
    ),
    (
        "RecordExpander",
        Disposition::Native {
            pointer: "/$defs/stream/properties/transformations/properties/expand",
        },
    ),
    (
        "RecordFilter",
        Disposition::Native {
            pointer: "/$defs/stream/properties/transformations/properties/filter",
        },
    ),
    (
        "RecordSelector",
        Disposition::Native {
            pointer: "/$defs/stream/properties/records_path",
        },
    ),
    (
        "RemoveFields",
        Disposition::Native {
            pointer: "/$defs/stream/properties/transformations/properties/remove_fields",
        },
    ),
    (
        "RequestBodyGraphQL",
        Disposition::Native {
            pointer: "/$defs/stream/properties/body/anyOf/2/properties/graphql",
        },
    ),
    (
        "RequestBodyGraphQlQuery",
        Disposition::Native {
            pointer: "/$defs/stream/properties/body/anyOf/2/properties/graphql/properties/query",
        },
    ),
    (
        "RequestBodyJsonObject",
        Disposition::Native {
            pointer: "/$defs/stream/properties/body/anyOf/3",
        },
    ),
    (
        "RequestBodyPlainText",
        Disposition::Native {
            pointer: "/$defs/stream/properties/body/anyOf/0",
        },
    ),
    (
        "RequestBodyUrlEncodedForm",
        Disposition::Native {
            pointer: "/$defs/stream/properties/body/anyOf/1/properties/form",
        },
    ),
    (
        "RequestOption",
        Disposition::Native {
            pointer: "/$defs/stream/properties/pagination/properties/inject_into",
        },
    ),
    (
        "RequestPath",
        Disposition::Native {
            pointer: "/$defs/stream/properties/pagination/properties/inject_into",
        },
    ),
    (
        "RequestWindowSplitting",
        Disposition::Native {
            pointer: "/$defs/stream/properties/incremental/properties/split_window",
        },
    ),
    (
        "ResponseToFileExtractor",
        Disposition::Native {
            pointer: "/$defs/job_download/properties/csv_result",
        },
    ),
    (
        "SchemaNormalization",
        Disposition::Native {
            pointer: "/$defs/stream/properties/schema_normalization",
        },
    ),
    (
        "SchemaTypeIdentifier",
        Disposition::Native {
            pointer: "/$defs/stream/properties/schema",
        },
    ),
    (
        "Schemas",
        Disposition::Native {
            pointer: "/properties/schemas",
        },
    ),
    (
        "SelectiveAuthenticator",
        Disposition::Native {
            pointer: "/$defs/auth/properties/selection_path",
        },
    ),
    (
        "SessionTokenAuthenticator",
        Disposition::Native {
            pointer: "/$defs/auth/properties/session_token_path",
        },
    ),
    (
        "SessionTokenRequestApiKeyAuthenticator",
        Disposition::Native {
            pointer: "/$defs/auth/properties/inject/properties/header",
        },
    ),
    (
        "SessionTokenRequestBearerAuthenticator",
        Disposition::Native {
            pointer: "/$defs/auth/properties/inject/properties/bearer",
        },
    ),
    (
        "SimpleRetriever",
        Disposition::Native {
            pointer: "/$defs/stream",
        },
    ),
    (
        "Spec",
        Disposition::Native {
            pointer: "/properties/config_schema",
        },
    ),
    (
        "StateDelegatingStream",
        Disposition::NotOffered {
            reason: "A stream cannot switch request definitions based on committed state.",
        },
    ),
    (
        "StreamConfig",
        Disposition::Native {
            pointer: "/properties/dynamic_streams/items/properties/instances/oneOf/1",
        },
    ),
    (
        "StreamGroup",
        Disposition::Native {
            pointer: "/properties/stream_groups",
        },
    ),
    (
        "StreamParametersDefinition",
        Disposition::Native {
            pointer: "/properties/dynamic_streams/items/properties/instances/oneOf/0",
        },
    ),
    (
        "SubstreamPartitionRouter",
        Disposition::Native {
            pointer: "/$defs/stream/properties/partitions/oneOf/0/properties/resolve",
        },
    ),
    (
        "SyncTokenCursor",
        Disposition::Native {
            pointer: "/$defs/stream/properties/incremental/properties/token_path",
        },
    ),
    (
        "TokenQuota",
        Disposition::NotOffered {
            reason: "Authentication cannot track per-token quota pools.",
        },
    ),
    (
        "TypesMap",
        Disposition::Native {
            pointer: "/$defs/stream/properties/schema",
        },
    ),
    (
        "UnionPartitionRouter",
        Disposition::NotOffered {
            reason: "A stream cannot combine partitions from several routers.",
        },
    ),
    (
        "UnlimitedCallRatePolicy",
        Disposition::Native {
            pointer: "/properties/api_budget/properties/policies",
        },
    ),
    (
        "ValidateAdheresToSchema",
        Disposition::NotOffered {
            reason: "Configuration validation cannot take its schema from an expression or apply a schema as a normalization step.",
        },
    ),
    (
        "ValueType",
        Disposition::Native {
            pointer: "/$defs/stream/properties/transformations/properties/add_fields/additionalProperties/oneOf/3/properties/value_type",
        },
    ),
    (
        "WaitTimeFromHeader",
        Disposition::Native {
            pointer: "/$defs/backoff_strategy/oneOf/2/properties/from_header",
        },
    ),
    (
        "WaitTimeFromResponse",
        Disposition::Native {
            pointer: "/$defs/backoff_strategy/oneOf/4/properties/from_response",
        },
    ),
    (
        "WaitUntilTimeFromHeader",
        Disposition::Native {
            pointer: "/$defs/backoff_strategy/oneOf/3/properties/until_header",
        },
    ),
    (
        "XmlDecoder",
        Disposition::Native {
            pointer: "/$defs/stream/properties/decoder",
        },
    ),
    (
        "ZipfileDecoder",
        Disposition::Native {
            pointer: "/$defs/stream/properties/decoder/oneOf/2",
        },
    ),
];

fn validate_native_parity(
    pinned: &Value,
    native_schema: &Value,
    table: &[(&str, Disposition)],
) -> Vec<String> {
    let mut errors = Vec::new();
    let mut expected: BTreeSet<String> = pinned["definitions"]
        .as_object()
        .expect("pinned schema has definitions")
        .keys()
        .cloned()
        .collect();
    if pinned
        .pointer("/definitions/DeclarativeStream/properties/file_uploader")
        .is_some()
    {
        expected.insert("DeclarativeStream.file_uploader".to_owned());
    }

    let mut seen = BTreeSet::new();
    for &(name, disposition) in table {
        if !seen.insert(name.to_owned()) {
            errors.push(format!("duplicate disposition entry: {name}"));
        }
        if !expected.contains(name) {
            errors.push(format!("entry names unknown definition: {name}"));
        }
        match disposition {
            Disposition::Native { pointer } => {
                if pointer.is_empty() || native_schema.pointer(pointer).is_none() {
                    errors.push(format!(
                        "native pointer does not resolve for {name}: {pointer}"
                    ));
                }
            }
            Disposition::NotOffered { reason } => {
                if reason.trim().is_empty() {
                    errors.push(format!("not-offered entry has empty reason: {name}"));
                }
            }
        }
    }

    for missing in expected.difference(&seen) {
        errors.push(format!("pinned definition has no disposition: {missing}"));
    }
    errors
}

#[cfg(feature = "airbyte-import")]
#[test]
fn every_pinned_definition_has_a_native_disposition() {
    let pinned = runnel_core::pinned_schema();
    let native_schema = schema();
    let errors = validate_native_parity(&pinned, &native_schema, NATIVE_PARITY);
    assert!(
        errors.is_empty(),
        "native parity guard failed:\n{}",
        errors.join("\n")
    );

    // Adding a new definition to the pinned schema without a disposition must fail.
    let mut expanded = pinned.clone();
    expanded["definitions"]["FutureComponent"] = json!({"type": "object"});
    let missing_errors = validate_native_parity(&expanded, &native_schema, NATIVE_PARITY);
    assert!(
        missing_errors
            .iter()
            .any(|msg| msg.contains("FutureComponent")),
        "guard must fail when the pinned schema gains an unlisted definition"
    );

    // An unknown entry, an unresolved native pointer, and an empty reason must each fail.
    let mut bad_table = NATIVE_PARITY.to_vec();
    bad_table.push((
        "NotARealDefinition",
        Disposition::Native {
            pointer: "/properties/does_not_exist",
        },
    ));
    bad_table[0].1 = Disposition::NotOffered { reason: "   " };
    let bad_errors = validate_native_parity(&pinned, &native_schema, &bad_table);
    assert!(
        bad_errors
            .iter()
            .any(|msg| msg.contains("unknown definition: NotARealDefinition")),
        "guard must reject entries not in the pinned schema"
    );
    assert!(
        bad_errors
            .iter()
            .any(|msg| msg.contains("pointer does not resolve")),
        "guard must reject unresolved native schema pointers"
    );
    assert!(
        bad_errors.iter().any(|msg| msg.contains("empty reason")),
        "guard must reject NotOffered entries with an empty reason"
    );
}

#[test]
fn custom_auth_without_raw_is_refused_at_load_time() {
    common::register_objects();
    let manifest = auth(json!({"type": "custom"}));
    let pipeline = stage(99_001, &manifest);
    let failure = match runnel_core::load_pipeline(&pipeline, runnel_core::LoadScope::All, None) {
        Err(failure) => failure,
        Ok(_) => panic!("custom auth without raw must be refused at load time"),
    };
    assert!(
        failure
            .0
            .iter()
            .any(|diag| diag.code == "RNL-MANIFEST-INVALID" && diag.path == "/auth/raw"),
        "expected RNL-MANIFEST-INVALID at /auth/raw, got {failure}"
    );
}
