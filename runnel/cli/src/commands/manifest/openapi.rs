//! Offline OpenAPI 3 manifest bootstrap for `runnel manifest import --from openapi`.
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use runnel_core::{read_document_value, valid_document_id};
use serde_json::{Map, Value, json};

/// The most manifest bytes an import reads.
const MAX_MANIFEST_BYTES: usize = 16 * 1024 * 1024;

const MAX_JSON_DEPTH: usize = 64;
const MAX_REF_DEPTH: usize = 32;

/// A draft manifest from an OpenAPI 3 document, and what the draft could not carry over. `id` names
/// the manifest; without it the id comes from the file name.
pub(super) fn bootstrap_manifest(
    path: &Path,
    id: Option<&str>,
) -> Result<(String, Vec<u8>, Vec<String>), String> {
    let raw = std::fs::read(path).map_err(|_| "openapi document could not be read")?;
    if raw.len() > MAX_MANIFEST_BYTES {
        return Err("openapi document exceeds 16 MiB".into());
    }
    let doc = read_document_value(path, "openapi").map_err(|failure| failure.to_string())?;
    check_depth(&doc, 0)?;

    let version = doc
        .get("openapi")
        .and_then(Value::as_str)
        .ok_or("openapi document must declare an `openapi: \"3.x\"` version")?;
    if !version.starts_with("3.") {
        return Err(format!(
            "unsupported OpenAPI version `{version}`; only OpenAPI 3.x is supported"
        ));
    }
    let paths = doc
        .get("paths")
        .and_then(Value::as_object)
        .ok_or("openapi document must declare a `paths` object")?;

    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .ok_or("openapi path needs a valid file stem")?;
    let source_id = id.map_or_else(|| normalize_id(stem), str::to_owned);
    if !valid_document_id(&source_id) {
        return Err(
            "could not derive a valid source id from the OpenAPI file name; use lowercase letters, digits, '-' or '_'".into(),
        );
    }

    let mut gaps = Vec::new();
    let url_base = derive_url_base(&doc, &mut gaps);
    let (authenticator, spec) = derive_auth(&doc, &mut gaps);

    let mut streams = Vec::new();
    let mut used_names = BTreeSet::new();
    let sorted_paths: BTreeMap<&str, &Value> = paths.iter().map(|(k, v)| (k.as_str(), v)).collect();

    for (raw_path, path_item_raw) in sorted_paths {
        let path_item = resolve_ref(&doc, path_item_raw, &mut Vec::new())?;
        let Some(path_obj) = path_item.as_object() else {
            continue;
        };
        let Some(op_raw) = path_obj.get("get") else {
            continue;
        };
        let op = resolve_ref(&doc, op_raw, &mut Vec::new())?;
        if op.get("deprecated").and_then(Value::as_bool) == Some(true) {
            gaps.push(format!("skipped GET {raw_path}: deprecated"));
            continue;
        }
        if raw_path.contains('{') {
            gaps.push(format!(
                "skipped GET {raw_path}: path parameter requires parent/partition router"
            ));
            continue;
        }
        if let Some(req_param) = required_parameter_name(&doc, path_obj, op)? {
            gaps.push(format!(
                "skipped GET {raw_path}: required parameter '{req_param}'"
            ));
            continue;
        }
        let Some((field_path, schema)) = extract_response_schema(&doc, op)? else {
            gaps.push(format!(
                "skipped GET {raw_path}: response schema has no unambiguous record shape"
            ));
            continue;
        };

        let base_name = derive_stream_name(op, raw_path);
        let name = unique_name(base_name, &mut used_names);
        streams.push(json!({
            "name": name,
            "path": raw_path.trim_start_matches('/'),
            "method": "GET",
            "records_path": field_path,
            "schema": schema,
        }));
    }

    if streams.is_empty() {
        return Err(format!(
            "no GET collection streams could be derived from the OpenAPI document ({})",
            gaps.join("; ")
        ));
    }

    gaps.push(
        "pagination: not derived from OpenAPI; add a paginator if endpoints return multiple pages"
            .into(),
    );
    gaps.push("cursor_sync: not derived from OpenAPI; add a cursor for incremental streams".into());

    let mut manifest = Map::new();
    manifest.insert(
        "api_version".into(),
        json!(runnel_core::product::document::API_VERSION),
    );
    manifest.insert("kind".into(), json!("manifest"));
    manifest.insert("id".into(), json!(source_id));
    manifest.insert("version".into(), json!("0.1.0"));
    manifest.insert("base_url".into(), json!(url_base));
    if let Some(auth) = authenticator {
        manifest.insert("auth".into(), auth);
    }
    if let Some(config_schema) = spec {
        manifest.insert("config_schema".into(), config_schema);
    }
    manifest.insert("streams".into(), Value::Array(streams));

    let body = serde_saphyr::to_string(&Value::Object(manifest))
        .map_err(|_| "could not serialize derived manifest")?;
    let mut out = String::from(
        "# Generated offline by runnel manifest import --from openapi (draft manifest)\n",
    );
    for gap in &gaps {
        out.push_str(&format!("# GAP: {gap}\n"));
    }
    out.push_str(&body);
    if !out.ends_with('\n') {
        out.push('\n');
    }
    Ok((source_id, out.into_bytes(), gaps))
}

fn check_depth(value: &Value, depth: usize) -> Result<(), String> {
    if depth > MAX_JSON_DEPTH {
        return Err("openapi document exceeds maximum nesting depth".into());
    }
    match value {
        Value::Array(items) => {
            for item in items {
                check_depth(item, depth + 1)?;
            }
        }
        Value::Object(map) => {
            for v in map.values() {
                check_depth(v, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn normalize_id(stem: &str) -> String {
    let mut out = String::new();
    for ch in stem.chars() {
        let lower = ch.to_ascii_lowercase();
        if lower.is_ascii_alphanumeric() || lower == '-' || lower == '_' {
            out.push(lower);
        } else if !out.ends_with('-') {
            out.push('-');
        }
    }
    out.trim_matches(['-', '_']).to_owned()
}

fn derive_url_base(doc: &Value, gaps: &mut Vec<String>) -> String {
    if let Some(url) = doc
        .pointer("/servers/0/url")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|url| url.starts_with("https://") && !url.contains('{'))
    {
        if url.ends_with('/') {
            url.to_owned()
        } else {
            format!("{url}/")
        }
    } else {
        gaps.push(
            "url_base: servers[0].url is absent, non-https, or templated; replace placeholder"
                .into(),
        );
        "https://api.example.invalid/".into()
    }
}

fn derive_auth(doc: &Value, gaps: &mut Vec<String>) -> (Option<Value>, Option<Value>) {
    let Some(schemes) = doc
        .pointer("/components/securitySchemes")
        .and_then(Value::as_object)
    else {
        return (None, None);
    };
    if schemes.is_empty() {
        return (None, None);
    }
    let sorted: BTreeMap<&str, &Value> = schemes.iter().map(|(k, v)| (k.as_str(), v)).collect();
    if sorted.len() > 1 {
        let names = sorted.keys().copied().collect::<Vec<_>>().join(", ");
        gaps.push(format!(
            "authenticator: multiple securitySchemes ({names}) found; configure manually"
        ));
        return (None, None);
    }
    let (name, scheme) = sorted.into_iter().next().unwrap();
    let kind = scheme.get("type").and_then(Value::as_str).unwrap_or("");
    let http_scheme = scheme
        .get("scheme")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_ascii_lowercase();
    match (kind, http_scheme.as_str()) {
        ("http", "bearer") => (
            Some(json!({
                "type": "bearer",
                "token": "{{ config['api_token'] }}",
            })),
            Some(spec_with(
                vec![("api_token", json!({"type": "string", "secret": true}))],
                vec!["api_token"],
            )),
        ),
        ("http", "basic") => (
            Some(json!({
                "type": "basic",
                "username": "{{ config['username'] }}",
                "password": "{{ config['password'] }}",
            })),
            Some(spec_with(
                vec![
                    ("password", json!({"type": "string", "secret": true})),
                    ("username", json!({"type": "string"})),
                ],
                vec!["username", "password"],
            )),
        ),
        ("apiKey", _)
            if scheme.get("in").and_then(Value::as_str) == Some("header")
                && scheme
                    .get("name")
                    .and_then(Value::as_str)
                    .is_some_and(|h| !h.is_empty()) =>
        {
            let header = scheme["name"].as_str().unwrap();
            (
                Some(json!({
                    "type": "api_key",
                    "token": "{{ config['api_key'] }}",
                    "header": header,
                })),
                Some(spec_with(
                    vec![("api_key", json!({"type": "string", "secret": true}))],
                    vec!["api_key"],
                )),
            )
        }
        _ => {
            gaps.push(format!(
                "authenticator: unsupported securityScheme '{name}' (type={kind}); configure manually"
            ));
            (None, None)
        }
    }
}

fn spec_with(props: Vec<(&str, Value)>, required: Vec<&str>) -> Value {
    let mut properties = Map::new();
    for (k, v) in props {
        properties.insert(k.to_owned(), v);
    }
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": required,
        "properties": properties,
    })
}

fn required_parameter_name(
    doc: &Value,
    path_obj: &Map<String, Value>,
    op: &Value,
) -> Result<Option<String>, String> {
    let path_params = path_obj
        .get("parameters")
        .and_then(Value::as_array)
        .into_iter()
        .flatten();
    let op_params = op
        .get("parameters")
        .and_then(Value::as_array)
        .into_iter()
        .flatten();
    for param_raw in path_params.chain(op_params) {
        let param = resolve_ref(doc, param_raw, &mut Vec::new())?;
        if param.get("required").and_then(Value::as_bool) == Some(true) {
            let name = param
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("parameter")
                .to_owned();
            return Ok(Some(name));
        }
    }
    Ok(None)
}

fn extract_response_schema(
    doc: &Value,
    op: &Value,
) -> Result<Option<(Vec<String>, Value)>, String> {
    let Some(responses) = op.get("responses").and_then(Value::as_object) else {
        return Ok(None);
    };
    let Some(resp_raw) = responses.get("200").or_else(|| responses.get("201")) else {
        return Ok(None);
    };
    let resp = resolve_ref(doc, resp_raw, &mut Vec::new())?;
    let Some(content) = resp.get("content").and_then(Value::as_object) else {
        return Ok(None);
    };
    let json_media = content.get("application/json").or_else(|| {
        content
            .iter()
            .find(|(k, _)| k.ends_with("+json"))
            .map(|(_, v)| v)
    });
    let Some(schema_raw) = json_media.and_then(|m| m.get("schema")) else {
        return Ok(None);
    };
    let schema = resolve_ref(doc, schema_raw, &mut Vec::new())?;
    let kind = schema.get("type").and_then(Value::as_str);
    if kind == Some("array")
        && let Some(items_raw) = schema.get("items")
    {
        let items = resolve_ref(doc, items_raw, &mut Vec::new())?;
        if let Some(obj) = convert_object_schema(doc, items, 0)? {
            return Ok(Some((Vec::new(), obj)));
        }
    }
    if (kind == Some("object") || schema.get("properties").is_some())
        && let Some(props) = schema.get("properties").and_then(Value::as_object)
    {
        let mut array_props = Vec::new();
        for (prop_name, prop_raw) in props {
            let prop = resolve_ref(doc, prop_raw, &mut Vec::new())?;
            if prop.get("type").and_then(Value::as_str) == Some("array")
                && let Some(items_raw) = prop.get("items")
            {
                let items = resolve_ref(doc, items_raw, &mut Vec::new())?;
                if let Some(obj) = convert_object_schema(doc, items, 0)? {
                    array_props.push((prop_name.clone(), obj));
                }
            }
        }
        if array_props.len() == 1 {
            let (prop_name, obj) = array_props.into_iter().next().unwrap();
            return Ok(Some((vec![prop_name], obj)));
        }
        if array_props.is_empty()
            && !props.is_empty()
            && let Some(obj) = convert_object_schema(doc, schema, 0)?
        {
            return Ok(Some((Vec::new(), obj)));
        }
    }
    Ok(None)
}

fn convert_object_schema(
    doc: &Value,
    schema: &Value,
    depth: usize,
) -> Result<Option<Value>, String> {
    if depth > MAX_REF_DEPTH {
        return Err("openapi schema exceeds maximum nesting depth".into());
    }
    let resolved = resolve_ref(doc, schema, &mut Vec::new())?;
    let Some(props) = resolved.get("properties").and_then(Value::as_object) else {
        return Ok(None);
    };
    let sorted: BTreeMap<&str, &Value> = props.iter().map(|(k, v)| (k.as_str(), v)).collect();
    let mut out_props = Map::new();
    for (name, prop_raw) in sorted {
        out_props.insert(
            name.to_owned(),
            convert_field_schema(doc, prop_raw, depth + 1)?,
        );
    }
    let mut out = Map::new();
    out.insert("type".into(), json!("object"));
    out.insert("properties".into(), Value::Object(out_props));
    if let Some(req) = resolved.get("required").and_then(Value::as_array) {
        let mut req_names: Vec<String> = req
            .iter()
            .filter_map(Value::as_str)
            .filter(|name| props.contains_key(*name))
            .map(str::to_owned)
            .collect();
        req_names.sort();
        if !req_names.is_empty() {
            out.insert("required".into(), json!(req_names));
        }
    }
    Ok(Some(Value::Object(out)))
}

fn convert_field_schema(doc: &Value, raw: &Value, depth: usize) -> Result<Value, String> {
    if depth > MAX_REF_DEPTH {
        return Err("openapi field schema exceeds maximum depth".into());
    }
    let field = resolve_ref(doc, raw, &mut Vec::new())?;
    let nullable = field.get("nullable").and_then(Value::as_bool) == Some(true);
    let mut out = Map::new();
    if let Some(kind) = field.get("type").and_then(Value::as_str) {
        if nullable {
            out.insert("type".into(), json!([kind, "null"]));
        } else {
            out.insert("type".into(), json!(kind));
        }
    } else if let Some(kinds) = field.get("type").and_then(Value::as_array) {
        out.insert("type".into(), Value::Array(kinds.clone()));
    } else {
        out.insert("type".into(), json!("string"));
    }
    if let Some(format) = field.get("format").and_then(Value::as_str)
        && matches!(format, "date" | "date-time")
    {
        out.insert("format".into(), json!(format));
    }
    Ok(Value::Object(out))
}

fn resolve_ref<'a>(
    doc: &'a Value,
    value: &'a Value,
    visited: &mut Vec<String>,
) -> Result<&'a Value, String> {
    let mut current = value;
    while let Some(reference) = current.get("$ref").and_then(Value::as_str) {
        if visited.len() >= MAX_REF_DEPTH {
            return Err("openapi $ref chain exceeds maximum depth".into());
        }
        if visited.iter().any(|seen| seen == reference) {
            return Err(format!("openapi $ref cycle detected at {reference}"));
        }
        let pointer = reference
            .strip_prefix('#')
            .ok_or_else(|| format!("unsupported external $ref `{reference}`"))?;
        visited.push(reference.to_owned());
        current = doc
            .pointer(pointer)
            .ok_or_else(|| format!("unresolved $ref `{reference}`"))?;
    }
    Ok(current)
}

fn derive_stream_name(op: &Value, path: &str) -> String {
    let raw = op
        .get("operationId")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(path);
    let mut out = String::new();
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
        } else if !out.ends_with('_') && !out.is_empty() {
            out.push('_');
        }
    }
    let trimmed = out.trim_matches('_');
    if trimmed.is_empty() {
        "stream".into()
    } else {
        trimmed.to_owned()
    }
}

fn unique_name(base: String, used: &mut BTreeSet<String>) -> String {
    if used.insert(base.clone()) {
        return base;
    }
    let mut n = 2usize;
    loop {
        let candidate = format!("{base}_{n}");
        if used.insert(candidate.clone()) {
            return candidate;
        }
        n += 1;
    }
}
