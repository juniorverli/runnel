//! A smoke run of an accepted manifest: the compiled plan runs in process against a stand-in
//! transport, so the request pipeline (path, query, body, authentication, pagination) is driven
//! for real and not only validated. Responses and records are generated from the manifest,
//! so counts, record/state digests and second reads are execution observations, not an
//! independent semantic reference or proof of equivalence with the CDK.
use chrono::{DateTime, Utc};
use runnel_core::execution::{
    Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, HttpTransportOptions, Limits, Mode,
    RecordSink, SecretPort, SecretValue, SecretWritePort,
};
use serde::Serialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::Path, time::Duration};

/// What every request is answered with: the token names the common authenticators read, and empty
/// lists where a record selector looks.
const ANSWER: &str = r#"{"access_token":"t0ken","token":"t0ken","session_token":"t0ken","tenant_access_token":"t0ken","id":"t0ken","expires_in":3600,"data":[],"items":[],"results":[],"records":[],"values":[]}"#;
const MAX_REQUESTS: usize = 6_000;

struct Transport {
    sent: usize,
    /// The answer to a sign-in: the generic token object, with a token where the manifest's own
    /// `session_token_path` and `access_token_name` look for one.
    sign_in: Vec<u8>,
    routes: Vec<(String, Route)>,
    selected: String,
    /// The manifest decodes responses as XML.
    xml: bool,
    /// The paths already answered with records: a page after the first is empty, so a paginator
    /// that follows the last record's key (the same two records again) stops, as a real one does.
    served: std::collections::BTreeSet<String>,
    /// The last request and what it was answered with, for `SMOKE_VERBOSE`.
    last: String,
}

/// Whether a request is a sign-in: the path of its URL names a token, a login, a session or an
/// OAuth step (never the host or the query, which hold `api_token=` and `gologin.com`).
fn signs_in(request: &HttpRequest) -> bool {
    let path = url::Url::parse(&request.url)
        .map(|url| url.path().to_ascii_lowercase())
        .unwrap_or_default();
    // An OAuth grant sent to an endpoint the config names carries `grant_type` in its form or JSON.
    let grant = request
        .body
        .as_deref()
        .is_some_and(|body| String::from_utf8_lossy(body).contains("grant_type"));
    grant
        || ["token", "login", "auth", "session", "signin", "sign_in"]
            .iter()
            .any(|word| path.contains(word))
}

/// How many streams were read a second time from the state their first run committed.
pub static FROM_STATE_RUNS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

impl HttpPort for Transport {
    // This synthetic port models the request boundary; it performs no network timing.
    fn supports_transport_options(&self, options: &HttpTransportOptions) -> bool {
        options.validate()
    }

    fn send(
        &mut self,
        request: &HttpRequest,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.sent += 1;
        if self.sent > MAX_REQUESTS {
            return Err(ExecutionError::Http);
        }
        let body = if signs_in(request) {
            self.sign_in.clone()
        } else {
            let first = self.served.insert(
                url::Url::parse(&request.url)
                    .map(|url| url.path().to_owned())
                    .unwrap_or_default(),
            );
            answer(&self.routes, &self.selected, request, self.xml, first)
        };
        self.last = format!(
            "{} {} -> {}",
            request.method.as_str(),
            request.url,
            String::from_utf8_lossy(&body)
                .chars()
                .take(120)
                .collect::<String>()
        );
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body,
        })
    }
}

/// Every reference answers with a value its option's constraints accept (one URL component where
/// no constraint says otherwise), at the version it names.
struct Secrets(BTreeMap<String, String>, Writer);

/// A runtime allowed to add secret versions, so a rotating refresh token has somewhere to go.
struct Writer {
    values: BTreeMap<String, SecretValue>,
    active: std::collections::BTreeSet<String>,
}

impl Writer {
    fn new(values: &BTreeMap<String, String>) -> Self {
        Self {
            values: values
                .iter()
                .map(|(resource, value)| {
                    let secret = resource
                        .rsplit_once("/versions/")
                        .map_or(resource.as_str(), |(secret, _)| secret);
                    (
                        secret.to_owned(),
                        SecretValue {
                            version: resource.clone(),
                            value: value.clone(),
                        },
                    )
                })
                .collect(),
            active: Default::default(),
        }
    }
}

impl SecretWritePort for Writer {
    fn begin_rotation(&mut self, secret: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        if !self.active.insert(secret.to_owned()) {
            return Err(ExecutionError::Secret);
        }
        self.values
            .get(secret)
            .cloned()
            .ok_or(ExecutionError::Secret)
    }
    fn finish_rotation(
        &mut self,
        secret: &str,
        _: &str,
        _: Duration,
    ) -> Result<(), ExecutionError> {
        self.active
            .remove(secret)
            .then_some(())
            .ok_or(ExecutionError::Secret)
    }
    fn add_version(
        &mut self,
        secret: &str,
        value: &str,
        _timeout: Duration,
    ) -> Result<String, ExecutionError> {
        let version = format!("{secret}/versions/2");
        self.values.insert(
            secret.to_owned(),
            SecretValue {
                version: version.clone(),
                value: value.to_owned(),
            },
        );
        Ok(version)
    }
}

impl SecretPort for Secrets {
    fn writer(&mut self) -> Option<&mut dyn SecretWritePort> {
        Some(&mut self.1)
    }

    fn access(
        &mut self,
        resource: &str,
        _timeout: Duration,
    ) -> Result<SecretValue, ExecutionError> {
        Ok(SecretValue {
            version: resource.to_owned(),
            value: self
                .0
                .get(resource)
                .cloned()
                .unwrap_or_else(|| "s3cret-value-1".to_owned()),
        })
    }
}

/// A clock that never waits: a sleep only moves it forward.
struct Time(Duration);

impl Clock for Time {
    fn now(&self) -> DateTime<Utc> {
        DateTime::from_timestamp(1_790_000_000, 0).expect("a valid instant")
            + chrono::Duration::from_std(self.0).expect("a small span")
    }
    fn elapsed(&self) -> Duration {
        self.0
    }
    fn sleep(&mut self, duration: Duration) {
        self.0 += duration;
    }
}

/// The node a `$ref` names, with the siblings of the reference laid over it.
fn follow(manifest: &Value, node: &Value) -> Value {
    let mut node = node.clone();
    for _ in 0..8 {
        let Some(reference) = node.get("$ref").and_then(Value::as_str) else {
            break;
        };
        let mut target = Some(manifest);
        for key in reference.trim_start_matches("#/").split('/') {
            target = target.and_then(|value| value.get(key));
        }
        let mut merged = target.cloned().unwrap_or(Value::Null);
        if let (Some(merged), Some(own)) = (merged.as_object_mut(), node.as_object()) {
            for (key, value) in own.iter().filter(|(key, _)| key.as_str() != "$ref") {
                merged.insert(key.clone(), value.clone());
            }
        }
        node = merged;
    }
    node
}

/// Where the records of a stream sit in a response, and the request path that reaches them: its
/// `DpathExtractor` path (cut at the first `*`, which stands for each item of a list), and the
/// literal text its requester `path` opens with.
struct Route {
    prefix: String,
    /// The path has no template: the prefix is all of it.
    exact: bool,
    /// The literal text after the last template (`/campaigns` of `.../{{ id }}/campaigns`).
    suffix: String,
    records: Vec<String>,
    /// What one record looks like: the stream's schema filled in, its primary key, and the keys a
    /// child stream reads from its parent.
    record: Value,
    /// The stream's schema with every local reference followed, for `SMOKE_VERBOSE`.
    schema: Value,
}

/// A schema with its `#/...` references replaced by what they name (bounded).
fn resolved(manifest: &Value, node: &Value, depth: usize) -> Value {
    if depth > 12 {
        return Value::Null;
    }
    let node = match node {
        Value::String(reference) if reference.starts_with("#/") => {
            follow(manifest, &json!({"$ref": reference}))
        }
        other => follow(manifest, other),
    };
    match node {
        Value::Object(object) => Value::Object(
            object
                .iter()
                .map(|(key, value)| (key.clone(), resolved(manifest, value, depth + 1)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| resolved(manifest, item, depth + 1))
                .collect(),
        ),
        other => other,
    }
}

fn route(manifest: &Value, stream: &Value) -> Route {
    let stream = follow(manifest, stream);
    let step = |node: &Value, key: &str| follow(manifest, node.get(key).unwrap_or(&Value::Null));
    let retriever = step(&stream, "retriever");
    let requester = step(&retriever, "requester");
    let extractor = step(&step(&retriever, "record_selector"), "extractor");
    let records = extractor
        .get("field_path")
        .and_then(Value::as_array)
        .map(|parts| {
            parts
                .iter()
                .map_while(|part| part.as_str().filter(|part| *part != "*").map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    // The names under which each record sits after the `*` of the extractor path
    // (`["*", "customer"]` is a list of `{"customer": {...}}`).
    let wrap: Vec<String> = extractor
        .get("field_path")
        .and_then(Value::as_array)
        .map(|parts| {
            parts
                .iter()
                .filter_map(Value::as_str)
                .skip_while(|part| *part != "*")
                .skip(1)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let mut record = sample_record(manifest, &stream);
    for name in wrap.iter().rev() {
        record = json!({ name.as_str(): record });
    }
    let written = requester.get("path").and_then(Value::as_str).unwrap_or("");
    let prefix = written
        .split("{{")
        .next()
        .unwrap_or("")
        .trim_matches('/')
        .to_owned();
    let suffix = written
        .rsplit_once("}}")
        .map(|(_, tail)| tail.trim_matches('/').to_owned())
        .unwrap_or_default();
    Route {
        prefix,
        exact: !written.contains("{{"),
        suffix,
        records,
        record,
        schema: if std::env::var("SMOKE_VERBOSE").is_ok() {
            let loader = follow(
                manifest,
                stream.get("schema_loader").unwrap_or(&Value::Null),
            );
            resolved(manifest, loader.get("schema").unwrap_or(&Value::Null), 0)
        } else {
            Value::Null
        },
    }
}

/// A value of the shape a JSON Schema describes, honoring what a value must be: a constant, an
/// enumerated value, an example or default, the first branch of a choice, the minimum of a
/// number, one item of an array that wants some, and the usual string formats.
fn sample(manifest: &Value, schema: &Value, depth: usize) -> Value {
    let schema = match schema {
        Value::String(reference) if reference.starts_with("#/") => {
            follow(manifest, &json!({"$ref": reference}))
        }
        other => follow(manifest, other),
    };
    if let Some(constant) = schema.get("const") {
        return constant.clone();
    }
    if let Some(first) = schema.get("enum").and_then(|values| values.get(0)) {
        return first.clone();
    }
    for choice in ["oneOf", "anyOf"] {
        if let Some(first) = schema.get(choice).and_then(|branches| branches.get(0)) {
            // The branch lays over what the schema itself says (its own keys win).
            let mut merged = schema.as_object().cloned().unwrap_or_default();
            merged.remove(choice);
            if let Some(branch) = follow(manifest, first).as_object() {
                for (key, value) in branch {
                    merged.insert(key.clone(), value.clone());
                }
            }
            return sample(manifest, &Value::Object(merged), depth + 1);
        }
    }
    if let Some(all) = schema.get("allOf").and_then(Value::as_array) {
        let mut merged = schema.as_object().cloned().unwrap_or_default();
        merged.remove("allOf");
        for part in all {
            if let Some(part) = follow(manifest, part).as_object() {
                for (key, value) in part {
                    if key == "properties" {
                        let into = merged.entry("properties").or_insert_with(|| json!({}));
                        if let (Some(into), Some(add)) = (into.as_object_mut(), value.as_object()) {
                            into.extend(add.clone());
                        }
                    } else {
                        merged.insert(key.clone(), value.clone());
                    }
                }
            }
        }
        return sample(manifest, &Value::Object(merged), depth + 1);
    }
    if let Some(example) = schema.get("examples").and_then(|values| values.get(0)) {
        return example.clone();
    }
    if let Some(default) = schema.get("default").filter(|value| !value.is_null()) {
        return default.clone();
    }
    let kind = match schema.get("type") {
        Some(Value::String(kind)) => kind.clone(),
        Some(Value::Array(kinds)) => kinds
            .iter()
            .filter_map(Value::as_str)
            .find(|kind| *kind != "null")
            .unwrap_or("string")
            .to_owned(),
        _ if schema.get("properties").is_some() => "object".to_owned(),
        _ if schema.get("items").is_some() => "array".to_owned(),
        _ => "string".to_owned(),
    };
    match kind.as_str() {
        "object" => {
            let mut object = Map::new();
            if depth < 5
                && let Some(properties) = schema.get("properties").and_then(Value::as_object)
            {
                for (name, property) in properties.iter().take(96) {
                    object.insert(name.clone(), sample(manifest, property, depth + 1));
                }
            }
            Value::Object(object)
        }
        "array" => {
            let wanted = schema.get("minItems").and_then(Value::as_u64).unwrap_or(0);
            match schema.get("items") {
                Some(items) if wanted > 0 && depth < 5 => {
                    json!(
                        (0..wanted.min(3))
                            .map(|_| sample(manifest, items, depth + 1))
                            .collect::<Vec<_>>()
                    )
                }
                _ => json!([]),
            }
        }
        "integer" => {
            let floor = schema
                .get("minimum")
                .and_then(Value::as_i64)
                .or_else(|| {
                    schema
                        .get("exclusiveMinimum")
                        .and_then(Value::as_i64)
                        .map(|n| n + 1)
                })
                .unwrap_or(1)
                .max(1);
            json!(floor)
        }
        "number" => {
            let floor = schema
                .get("minimum")
                .and_then(Value::as_f64)
                .or_else(|| {
                    schema
                        .get("exclusiveMinimum")
                        .and_then(Value::as_f64)
                        .map(|n| n + 1.0)
                })
                .unwrap_or(1.5)
                .max(1.5);
            json!(floor)
        }
        "boolean" => json!(true),
        "null" => Value::Null,
        _ => match schema.get("format").and_then(Value::as_str) {
            Some("date-time") => json!("2026-01-01T00:00:00Z"),
            Some("date") => json!("2026-01-01"),
            Some("time") => json!("00:00:00"),
            Some("email") => json!("someone@example.invalid"),
            Some("uri" | "url" | "iri") => json!("https://example.invalid/x"),
            Some("uuid") => json!("123e4567-e89b-12d3-a456-426614174000"),
            Some("ipv4") => json!("192.0.2.1"),
            Some("ipv6") => json!("2001:db8::1"),
            _ => {
                let min = schema.get("minLength").and_then(Value::as_u64).unwrap_or(0) as usize;
                let max = schema
                    .get("maxLength")
                    .and_then(Value::as_u64)
                    .map_or(usize::MAX, |n| n as usize);
                let mut text = "sample".repeat(min.div_ceil(6).max(1));
                // A pattern asks for its own shape: the first of the usual ones it accepts.
                if let Some(pattern) = schema
                    .get("pattern")
                    .and_then(Value::as_str)
                    .and_then(|pattern| regex::Regex::new(pattern).ok())
                {
                    let usual = [
                        "sample",
                        "v1",
                        "1",
                        "a",
                        "abc",
                        "A",
                        "aaaa",
                        "0",
                        "12345",
                        "2026-01-01",
                        "2026-01-01T00:00:00Z",
                        "a@example.invalid",
                        "https://example.invalid/x",
                        "USD",
                        "US",
                        "en",
                        "en-US",
                        "abcd1234",
                        "AB",
                        "ab",
                        "a1",
                        "#ffffff",
                        "0.0.1",
                    ];
                    if let Some(found) = usual.iter().find(|candidate| pattern.is_match(candidate))
                    {
                        text = (*found).to_owned();
                    }
                }
                text.truncate(max.min(text.len()));
                json!(text)
            }
        },
    }
}

/// One record of a stream: its schema filled in, with its primary key and the keys any child
/// stream of the manifest reads from a parent (`parent_key`) set.
fn sample_record(manifest: &Value, stream: &Value) -> Value {
    let loader = follow(
        manifest,
        stream.get("schema_loader").unwrap_or(&Value::Null),
    );
    let mut record = match loader.get("schema") {
        Some(schema) if std::env::var("SMOKE_SCHEMA").as_deref() != Ok("0") => {
            sample(manifest, schema, 0)
        }
        _ => json!({}),
    };
    if !record.is_object() {
        record = json!({});
    }
    let mut keys: Vec<Vec<String>> = Vec::new();
    match stream.get("primary_key") {
        Some(Value::String(name)) => keys.push(vec![name.clone()]),
        Some(Value::Array(items)) => {
            for item in items {
                match item {
                    Value::String(name) => keys.push(vec![name.clone()]),
                    Value::Array(path) => {
                        keys.push(
                            path.iter()
                                .filter_map(Value::as_str)
                                .map(str::to_owned)
                                .collect(),
                        );
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
    let mut parent_keys = Vec::new();
    collect_strings(manifest, "parent_key", &mut parent_keys, 0);
    keys.extend(
        parent_keys
            .into_iter()
            .map(|key| key.split('.').map(str::to_owned).collect()),
    );
    keys.push(vec!["id".to_owned()]);
    for key in keys.into_iter().filter(|key| !key.is_empty()) {
        let mut at = &mut record;
        let (last, parents) = key.split_last().expect("a non-empty key");
        for name in parents {
            at = &mut at[name.as_str()];
            if !at.is_object() {
                *at = json!({});
            }
        }
        if at.get(last.as_str()).is_none_or(Value::is_null) {
            at[last.as_str()] = json!("1");
        }
    }
    // The cursor field of an incremental stream holds a date the cursor can read.
    if let Some(cursor) = stream.get("incremental_sync") {
        let cursor = follow(manifest, cursor);
        if let (Some(field), Some(date)) = (
            cursor.get("cursor_field").and_then(Value::as_str),
            cursor_date(&cursor),
        ) {
            record[field] = date.clone();
            // A transformation may lift the field from a nested object (`attributes.updated_at`):
            // every place the record holds it reads as the date.
            set_everywhere(&mut record, field, &date, 0);
            // JSON:API records keep their fields under `attributes`, where a transformation lifts
            // them from even when the schema lists none.
            if let Some(attributes) = record.get_mut("attributes").and_then(Value::as_object_mut) {
                attributes.entry(field).or_insert_with(|| date.clone());
            }
        }
    }
    record
}

fn set_everywhere(node: &mut Value, field: &str, date: &Value, depth: usize) {
    if depth > 6 {
        return;
    }
    match node {
        Value::Object(fields) => {
            for (key, value) in fields.iter_mut() {
                if key == field && !value.is_object() && !value.is_array() {
                    *value = date.clone();
                } else {
                    set_everywhere(value, field, date, depth + 1);
                }
            }
        }
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| set_everywhere(item, field, date, depth + 1)),
        _ => {}
    }
}

/// A date written as the cursor reads it: its first `cursor_datetime_formats` entry, or its
/// `datetime_format`, in the forms chrono and Python spell alike (`%s` and `%ms` are numbers).
fn cursor_date(cursor: &Value) -> Option<Value> {
    let format = cursor
        .get("cursor_datetime_formats")
        .and_then(|formats| formats.get(0))
        .or_else(|| cursor.get("datetime_format"))
        .and_then(Value::as_str)
        .filter(|format| !format.contains('{'))?;
    let at = chrono::DateTime::from_timestamp(1_767_225_600, 0)?;
    Some(match format {
        "%s" => json!(at.timestamp()),
        "%ms" => json!(at.timestamp_millis()),
        _ => {
            let mut text = String::new();
            use std::fmt::Write as _;
            write!(text, "{}", at.format(&format.replace("%f", "%6f"))).ok()?;
            json!(text)
        }
    })
}

/// Every string a key holds anywhere in the manifest (`parent_key`).
fn collect_strings(node: &Value, key: &str, out: &mut Vec<String>, depth: usize) {
    if depth > 24 {
        return;
    }
    match node {
        Value::Object(object) => {
            if let Some(Value::String(text)) = object.get(key) {
                out.push(text.clone());
            }
            for value in object.values() {
                collect_strings(value, key, out, depth + 1);
            }
        }
        Value::Array(items) => items
            .iter()
            .for_each(|item| collect_strings(item, key, out, depth + 1)),
        _ => {}
    }
}

/// The sign-in answer: the generic token object, and a token at every `session_token_path` and
/// under every `access_token_name` the manifest names.
fn sign_in_answer(manifest: &Value) -> Vec<u8> {
    fn walk(node: &Value, body: &mut Value, depth: usize) {
        if depth > 24 {
            return;
        }
        match node {
            Value::Object(object) => {
                if let Some(Value::String(name)) = object.get("access_token_name") {
                    body[name.as_str()] = json!("t0ken");
                }
                if let Some(Value::Array(path)) = object.get("session_token_path") {
                    let parts: Vec<&str> = path.iter().filter_map(Value::as_str).collect();
                    if let Some((last, parents)) = parts.split_last() {
                        let mut at = &mut *body;
                        for key in parents {
                            at = &mut at[*key];
                            if !at.is_object() {
                                *at = json!({});
                            }
                        }
                        at[*last] = json!("t0ken");
                    }
                }
                for value in object.values() {
                    walk(value, body, depth + 1);
                }
            }
            Value::Array(items) => items.iter().for_each(|item| walk(item, body, depth + 1)),
            _ => {}
        }
    }
    let mut body: Value = serde_json::from_str(ANSWER).expect("a fixed document");
    walk(manifest, &mut body, 0);
    serde_json::to_vec(&body).expect("serializes")
}

/// Every stream the manifest holds anywhere (listed, defined, or written inline as a parent), with
/// its route: any object that has a `retriever`.
fn routes(manifest: &Value) -> Vec<(String, Route)> {
    fn walk(manifest: &Value, node: &Value, found: &mut Vec<(String, Route)>, depth: usize) {
        if depth > 24 {
            return;
        }
        match node {
            Value::Object(object) => {
                if object.contains_key("retriever") {
                    let stream = follow(manifest, node);
                    let name = stream
                        .get("name")
                        .or_else(|| stream.pointer("/$parameters/name"))
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned();
                    found.push((name, route(manifest, node)));
                }
                for value in object.values() {
                    walk(manifest, value, found, depth + 1);
                }
            }
            Value::Array(items) => {
                for item in items {
                    walk(manifest, item, found, depth + 1);
                }
            }
            _ => {}
        }
    }
    let mut found = Vec::new();
    walk(manifest, manifest, &mut found, 0);
    found
}

/// The answer to a request for data: an empty list where the stream the request reaches keeps
/// its records, or the empty list itself when the records are the whole body.
fn answer(
    routes: &[(String, Route)],
    selected: &str,
    request: &HttpRequest,
    xml: bool,
    first: bool,
) -> Vec<u8> {
    let url = url::Url::parse(&request.url).ok();
    let path = url
        .as_ref()
        .map(|url| url.path().trim_matches('/').to_owned())
        .unwrap_or_default();
    // Some APIs keep their route in the query (`index.php?/api/v2/get_projects`).
    let full = url
        .as_ref()
        .map(|url| format!("{}?{}", path, url.query().unwrap_or("")))
        .unwrap_or_default();
    // The stream whose whole requester path ends this request's path (the selected one first when
    // several do); otherwise the selected stream when its path opens the request's; otherwise
    // the stream with the longest such opening; otherwise the selected stream.
    // A route opens the request's path when its literal prefix is in it and, for a templated
    // path, the literal text after its last template ends it.
    let opens = |route: &Route| {
        !route.prefix.is_empty()
            && (path.contains(route.prefix.as_str()) || full.contains(route.prefix.as_str()))
            && (route.exact || route.suffix.is_empty() || path.ends_with(route.suffix.as_str()))
    };
    let whole = |route: &Route| {
        route.exact
            && !route.prefix.is_empty()
            && (path.ends_with(route.prefix.as_str())
                || (route.prefix.contains('?') && full.contains(route.prefix.as_str())))
    };
    let selected_route = routes.iter().find(|(name, _)| name == selected);
    let (reached_path, record) = selected_route
        .filter(|(_, route)| whole(route))
        .or_else(|| {
            routes
                .iter()
                .filter(|(_, route)| whole(route))
                .max_by_key(|(_, route)| route.prefix.len())
        })
        .or_else(|| selected_route.filter(|(_, route)| opens(route)))
        .or_else(|| {
            routes
                .iter()
                .filter(|(_, route)| opens(route))
                .max_by_key(|(_, route)| route.prefix.len())
        })
        .or(selected_route)
        .map(|(_, route)| (route.records.clone(), route.record.clone()))
        .unwrap_or_default();
    // Two records of the stream's own shape, unless the run is asked for none.
    let records = if !first || std::env::var("SMOKE_RECORDS").as_deref() == Ok("0") {
        json!([])
    } else {
        json!([record.clone(), record])
    };
    let reached = reached_path;
    if xml {
        // An XML answer nests its elements along the record path, and holds none.
        let parents = reached
            .split_last()
            .map_or(&reached[..0], |(_, parents)| parents);
        let open: String = parents.iter().map(|name| format!("<{name}>")).collect();
        let close: String = parents
            .iter()
            .rev()
            .map(|name| format!("</{name}>"))
            .collect();
        return format!("<?xml version=\"1.0\"?>{open}{close}").into_bytes();
    }
    if reached.is_empty() {
        return serde_json::to_vec(&records).expect("serializes");
    }
    let mut body: Value = serde_json::from_str(ANSWER).expect("a fixed document");
    if let Some((last, parents)) = reached.split_last() {
        let mut node = &mut body;
        for key in parents {
            node = &mut node[key.as_str()];
            if !node.is_object() {
                *node = json!({});
            }
        }
        node[last.as_str()] = records;
    }
    serde_json::to_vec(&body).expect("serializes")
}

#[derive(Debug, Serialize)]
pub struct SmokeResult {
    pub status: String,
    pub error: Option<String>,
    pub first_read: Option<ReadEvidence>,
    pub second_read: Option<ReadEvidence>,
    pub transport_requests: usize,
    /// Streams run, for a manifest that has streams left out (one run per supported stream).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub streams_run: Option<usize>,
    /// How many of those ended in `ok`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub streams_ok: Option<usize>,
}

/// A supported stream of a partial manifest, run on its own.
pub struct StreamPlan {
    pub name: String,
    /// Whether the stream has a cursor, so that it is read incrementally (twice, the second time
    /// from the state of the first).
    pub incremental: bool,
}

/// Run every stream of `plan`, each as the single selected stream of its own smoke run. The result
/// is `ok` only when every stream is; the evidence is the first stream's, and `error` is the first
/// failure's. The failing streams' names go to the terminal, not into the report.
pub fn smoke_streams(
    source: &Path,
    manifest: &Value,
    connection: &Value,
    plan: &[StreamPlan],
) -> SmokeResult {
    let mut total = SmokeResult {
        status: "ok".into(),
        error: None,
        first_read: None,
        second_read: None,
        transport_requests: 0,
        streams_run: Some(0),
        streams_ok: Some(0),
    };
    for (index, stream) in plan.iter().enumerate() {
        let mut one = connection.clone();
        one["streams"] = json!([{
            "name": stream.name,
            "sync_mode": if stream.incremental { "incremental" } else { "full_refresh" },
        }]);
        let result = smoke(source, manifest, &one);
        total.transport_requests += result.transport_requests;
        *total.streams_run.get_or_insert(0) += 1;
        if result.status == "ok" {
            *total.streams_ok.get_or_insert(0) += 1;
        } else {
            if total.status == "ok" {
                total.status = "error".into();
                total.error = result.error.clone();
            }
            eprintln!(
                "  stream {} failed: {}",
                stream.name,
                result.error.as_deref().unwrap_or("error")
            );
        }
        if index == 0 {
            total.first_read = result.first_read;
            total.second_read = result.second_read;
        }
    }
    if plan.is_empty() {
        total.status = "error".into();
        total.error = Some("no supported stream".into());
    }
    total
}

#[derive(Debug, Serialize)]
pub struct ReadEvidence {
    pub requests: usize,
    pub pages: usize,
    pub records: usize,
    pub source_schema_matches: usize,
    pub emitted_records: usize,
    pub records_sha256: String,
    pub cursor_states: usize,
    pub state_sha256: String,
}

#[derive(Default)]
struct EvidenceSink {
    records: usize,
    digest: Sha256,
}
impl RecordSink for EvidenceSink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<(), ExecutionError> {
        for record in records {
            let bytes = serde_json::to_vec(record).map_err(|_| ExecutionError::Sink)?;
            self.digest.update((bytes.len() as u64).to_be_bytes());
            self.digest.update(bytes);
            self.records += 1;
        }
        Ok(())
    }
}
fn evidence(
    outcome: &runnel_core::execution::ExecutionOutcome,
    sink: &EvidenceSink,
) -> ReadEvidence {
    ReadEvidence {
        requests: outcome.report.requests,
        pages: outcome.report.pages,
        records: outcome.report.records,
        source_schema_matches: outcome.report.schemas_validated,
        emitted_records: sink.records,
        records_sha256: hex::encode(sink.digest.clone().finalize()),
        cursor_states: outcome.next_cursor_states.len(),
        state_sha256: runnel_core::digest::sha256_hex(
            serde_json::to_vec(&outcome.next_cursor_states).expect("serializes"),
        ),
    }
}

/// Bounded execution evidence from manifest-generated responses, not a CDK oracle.
pub fn smoke(source: &Path, manifest: &Value, connection: &Value) -> SmokeResult {
    runnel_secret_manager::register_secret_syntax();
    // One stream, in the sync mode the fixture chose (an incremental one is read from no state,
    // then from the state that read committed).
    let connection = connection.clone();
    let limits = Limits {
        requests: 5_000,
        pages: 5_000,
        partitions: 5_000,
        elapsed: Duration::from_secs(3_600),
        ..Limits::default()
    };
    let mut transport = Transport {
        sent: 0,
        sign_in: sign_in_answer(manifest),
        xml: manifest.to_string().contains("XmlDecoder"),
        served: std::collections::BTreeSet::new(),
        routes: routes(manifest),
        selected: connection
            .pointer("/streams/0/name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        last: String::new(),
    };
    let values = crate::generate::secret_values(manifest, &connection);
    let writer = Writer::new(&values);
    let mut secrets = Secrets(values, writer);
    let mut time = Time(Duration::ZERO);
    // The port-aware loader: a dynamic stream resolves its streams through the same stand-ins.
    let mut observed = SmokeResult {
        status: "error".into(),
        error: None,
        first_read: None,
        second_read: None,
        transport_requests: 0,
        streams_run: None,
        streams_ok: None,
    };
    let configuration = match runnel_core::load_source_execution_with_ports(
        source,
        connection.clone(),
        &mut transport,
        &mut secrets,
        &mut time,
        &limits,
    ) {
        Ok(configuration) => configuration,
        Err(failure) => {
            let code = failure.0.first().map_or("none", |d| d.code);
            observed.error = Some(format!("load {code}"));
            observed.transport_requests = transport.sent;
            return observed;
        }
    };
    let mode = match std::env::var("SMOKE_MODE").as_deref() {
        Ok("check") => Mode::Check,
        Ok("discover") => Mode::Discover,
        Ok("read") => Mode::Read,
        _ => Mode::Extract,
    };
    let limits = configuration.remaining_execution_limits(&limits);
    let mut sink = EvidenceSink::default();
    let result = if matches!(mode, Mode::Extract) {
        // An incremental stream is read as a first sync: from no stored state.
        configuration.plan.execute_from_state(
            &mut transport,
            &mut secrets,
            &mut time,
            &mut sink,
            &limits,
            BTreeMap::new(),
        )
    } else {
        configuration.plan.execute(
            &mut transport,
            &mut secrets,
            &mut time,
            &mut sink,
            &limits,
            mode,
            &BTreeMap::new(),
        )
    };
    // An incremental stream is read a second time from the state the first run committed.
    let result = result.and_then(|first| {
        observed.first_read = Some(evidence(&first, &sink));
        if std::env::var("SMOKE_VERBOSE").is_ok() {
            eprintln!(
                "  first run: {} records, {} cursor state(s)",
                first.report.records,
                first.next_cursor_states.len()
            );
        }
        if first.next_cursor_states.is_empty() {
            return Ok(first);
        }
        FROM_STATE_RUNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut second_sink = EvidenceSink::default();
        configuration
            .plan
            .execute_from_state(
                &mut transport,
                &mut secrets,
                &mut time,
                &mut second_sink,
                &limits,
                first.next_cursor_states,
            )
            .inspect(|second| {
                observed.second_read = Some(evidence(second, &second_sink));
            })
    });
    match result {
        Ok(_) => {
            observed.status = "ok".into();
        }
        Err(error) => {
            if std::env::var("SMOKE_VERBOSE").is_ok() {
                for (name, route) in &transport.routes {
                    if let Ok(validator) = jsonschema::validator_for(&route.schema)
                        && let Some(problem) = validator.iter_errors(&route.record).next()
                    {
                        eprintln!(
                            "  schema: stream {name}: {problem} at {}",
                            problem.instance_path()
                        );
                    }
                }
                eprintln!(
                    "  {error:?} after {} request(s); last: {}",
                    transport.sent, transport.last
                );
            }
            observed.error = Some(format!("{error:?}"));
        }
    }
    observed.transport_requests = transport.sent;
    observed
}

#[cfg(test)]
#[path = "../tests/unit/execute/tests.rs"]
mod tests;
