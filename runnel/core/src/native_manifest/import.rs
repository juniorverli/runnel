//! Airbyte-to-native conversion through the same resolved graph used at runtime.
use std::path::Path;

use serde_json::{Value, json};

mod retry;
mod transformations;

use super::{copy_fields, lower, translate_secret_markers};
use crate::{Diagnostic, ValidationFailure, diagnostic, manifest};
use retry::*;
use transformations::convert_transformations;

/// Read a declarative manifest and convert its supported HTTP components to native fields. The
/// result takes `id` as its manifest `id`.
pub fn import_airbyte_file(path: &Path, id: &str) -> Result<Value, ValidationFailure> {
    let source = crate::read_document_value(path, "source")?;
    import_airbyte(source, id, Some(path))
}

/// Convert a declarative manifest read as a value. `base` is the file it came from, when a bundled
/// schema file is read relative to it.
pub fn import_airbyte(
    mut source: Value,
    id: &str,
    path: Option<&Path>,
) -> Result<Value, ValidationFailure> {
    crate::extensions::forbid_forged(&source).map_err(|error| ValidationFailure(vec![error]))?;
    manifest::infer_root_type(&mut source);
    let mut source = manifest::resolve(&source).map_err(|error| ValidationFailure(vec![error]))?;
    if let Some(path) = path {
        crate::load::hydrate_json_file_schemas(&mut source, path)?;
    }
    convert(&source, id).map_err(|error| ValidationFailure(vec![error]))
}

pub(super) fn unsupported(path: impl Into<String>) -> Diagnostic {
    diagnostic(
        "RNL-IMPORT-UNSUPPORTED",
        "source",
        path,
        "This Airbyte field cannot be preserved in a manifest. Adjust the source before importing.",
    )
}

/// A number the native form takes as an integer of at least 1, which the source wrote as a
/// template or as something else: refused with the path of the value.
pub(super) fn unsupported_integer(path: impl Into<String>) -> Diagnostic {
    diagnostic(
        "RNL-IMPORT-UNSUPPORTED",
        "source",
        path,
        "The native form takes an integer of at least 1 here, not a template. Set the number in the source before importing.",
    )
}

pub(super) fn convert(source: &Value, id: &str) -> Result<Value, Diagnostic> {
    kind(source, "DeclarativeSource", "")?;
    let no_streams = Vec::new();
    let streams = match source.get("streams") {
        None if source.get("dynamic_streams").is_some() => &no_streams,
        streams => streams
            .and_then(Value::as_array)
            .ok_or_else(|| unsupported("/streams"))?,
    };
    let id: String = id
        .chars()
        .map(|c| match c.to_ascii_lowercase() {
            c @ ('a'..='z' | '0'..='9' | '-' | '_') => c,
            _ => '-',
        })
        .collect();
    let id = if id.starts_with(|c: char| c.is_ascii_lowercase()) {
        id
    } else {
        format!("source-{id}")
    };
    let mut native = json!({
        "api_version": "runnel/v1", "kind": "manifest",
        "id": id.chars().take(64).collect::<String>(), "version": source["version"]
    });
    copy_fields(source, &mut native, &[("description", "description")]);
    if let Some(budget) = source.get("api_budget") {
        native["api_budget"] = convert_budget(budget)?;
    }
    if let Some(concurrency) = source.get("concurrency_level") {
        let mut out = json!({});
        copy_fields(
            concurrency,
            &mut out,
            &[
                ("default_concurrency", "default"),
                ("max_concurrency", "max"),
            ],
        );
        native["concurrency"] = out;
    }
    if let Some(spec) = source.get("spec") {
        let mut schema = spec["connection_specification"].clone();
        translate_secret_markers(&mut schema);
        native["config_schema"] = schema;
        if let Some(rules) = spec.get("config_normalization_rules") {
            native["config_normalization"] =
                super::config_rules::convert(rules, "/spec/config_normalization_rules")?;
        }
    }
    if let Some(check) = source.get("check") {
        kind(check, "CheckStream", "/check")?;
        native["check"] = json!({});
        if let Some(names) = check.get("stream_names") {
            native["check"]["stream_names"] = names.clone();
        }
    }
    // A ConditionalStreams entry holds streams that share one condition: each becomes a native
    // stream with `when`.
    let mut flat: Vec<(&Value, Option<&Value>, String)> = Vec::with_capacity(streams.len());
    for (index, entry) in streams.iter().enumerate() {
        if entry["type"] == "ConditionalStreams" {
            let children = entry["streams"]
                .as_array()
                .ok_or_else(|| unsupported(format!("/streams/{index}/streams")))?;
            for (offset, child) in children.iter().enumerate() {
                flat.push((
                    child,
                    Some(&entry["condition"]),
                    format!("/streams/{index}/streams/{offset}"),
                ));
            }
        } else {
            flat.push((entry, None, format!("/streams/{index}")));
        }
    }
    if let Some(base) = flat
        .first()
        .map(|(stream, _, _)| *stream)
        .or_else(|| source.pointer("/dynamic_streams/0/stream_template"))
        .and_then(|stream| stream.pointer("/retriever/requester/url_base"))
    {
        native["base_url"] = base.clone();
    }
    if let Some(groups) = source.get("stream_groups") {
        let groups = groups
            .as_object()
            .ok_or_else(|| unsupported("/stream_groups"))?;
        let mut out = Vec::with_capacity(groups.len());
        for (name, group) in groups {
            let path = child_path("/stream_groups", name);
            if group.pointer("/action/type") != Some(&json!("BlockSimultaneousSyncsAction")) {
                return Err(unsupported(format!("{path}/action")));
            }
            let members = group["streams"]
                .as_array()
                .ok_or_else(|| unsupported(format!("{path}/streams")))?;
            let names: Vec<&Value> = members.iter().map(|member| &member["name"]).collect();
            out.push(json!({"name": name, "streams": names}));
        }
        native["stream_groups"] = Value::Array(out);
    }
    let stream_values: Vec<Value> = flat
        .iter()
        .map(|(stream, _, _)| (*stream).clone())
        .collect();
    let mut converted_streams = Vec::with_capacity(flat.len());
    let mut hidden = Vec::new();
    for (stream, condition, path) in &flat {
        let mut converted = convert_stream(
            stream,
            &stream_values,
            &native["base_url"],
            &mut hidden,
            path,
        )?;
        if let Some(condition) = condition {
            converted["when"] = (*condition).clone();
        }
        converted_streams.push(converted);
    }
    native["streams"] = Value::Array(converted_streams);
    let base = native["base_url"].clone();
    let groups = super::dynamic::convert_source(source, |stream, path| {
        let mut parents = Vec::new();
        let converted = convert_stream(stream, &stream_values, &base, &mut parents, path)?;
        if parents.is_empty() {
            Ok(converted)
        } else {
            Err(unsupported(format!("{path}/retriever/partition_router")))
        }
    })?;
    if !groups.is_empty() {
        native["dynamic_streams"] = Value::Array(groups);
    }
    if !hidden.is_empty() {
        native["parent_streams"] =
            Value::Array(hidden.into_iter().map(|(_, converted)| converted).collect());
    }

    let lowered = lower(&native).map_err(|error| error.0.into_iter().next().unwrap())?;
    let lowered = manifest::resolve(&lowered)?;
    for (key, value) in source.as_object().unwrap() {
        let path = child_path("", key);
        match key.as_str() {
            "definition" | "definitions" | "metadata" | "streams" | "schemas" => {}
            "stream_groups" => require_equal(value, &lowered[key], &path)?,
            "spec" => {
                for (field, value) in value.as_object().ok_or_else(|| unsupported(&path))? {
                    if !manifest::inert_metadata(field) {
                        let path = child_path(&path, field);
                        let other = lowered["spec"]
                            .get(field)
                            .ok_or_else(|| unsupported(&path))?;
                        // The lowered specification carries the native secret keyword; the
                        // original carries Airbyte's.
                        let mut original = value.clone();
                        translate_secret_markers(&mut original);
                        require_equal(&original, other, &path)?;
                    }
                }
            }
            "version" | "description" | "type" | "check" | "api_budget" | "concurrency_level"
            | "dynamic_streams" => require_equal(value, &lowered[key], &path)?,
            key if manifest::inert_metadata(key) => {}
            _ => return Err(unsupported(path)),
        }
    }
    // Checkpoint preflight compares the entire CursorIdentity, including the resolved
    // stream digest. Verify the definition and its remaining local references together.
    for (index, original) in streams.iter().enumerate() {
        require_equal(
            original,
            &lowered["streams"][index],
            &format!("/streams/{index}"),
        )?;
    }
    let lowered_streams = flatten(&lowered["streams"]);
    for ((original, _, path), converted) in flat.iter().zip(lowered_streams) {
        let original_definition =
            crate::source_identity::stream_resolved_definition(source, original);
        let converted_definition =
            crate::source_identity::stream_resolved_definition(&lowered, converted);
        if original_definition != converted_definition {
            return Err(unsupported(path));
        }
    }
    Ok(native)
}

/// The streams of a `streams` list, with the children of ConditionalStreams entries in place.
fn flatten(streams: &Value) -> Vec<&Value> {
    let mut flat = Vec::new();
    for entry in streams.as_array().into_iter().flatten() {
        if entry["type"] == "ConditionalStreams" {
            flat.extend(entry["streams"].as_array().into_iter().flatten());
        } else {
            flat.push(entry);
        }
    }
    flat
}

fn require_equal(original: &Value, converted: &Value, path: &str) -> Result<(), Diagnostic> {
    if original == converted {
        return Ok(());
    }
    match (original, converted) {
        (Value::Object(original), Value::Object(converted)) => {
            for (key, value) in original {
                let path = child_path(path, key);
                let other = converted.get(key).ok_or_else(|| unsupported(&path))?;
                require_equal(value, other, &path)?;
            }
            if let Some(key) = converted.keys().find(|key| !original.contains_key(*key)) {
                return Err(unsupported(child_path(path, key)));
            }
            Ok(())
        }
        (Value::Array(original), Value::Array(converted)) if original.len() == converted.len() => {
            for (index, (value, other)) in original.iter().zip(converted).enumerate() {
                require_equal(value, other, &format!("{path}/{index}"))?;
            }
            Ok(())
        }
        _ => Err(unsupported(path)),
    }
}

fn child_path(path: &str, key: &str) -> String {
    format!("{path}/{}", key.replace('~', "~0").replace('/', "~1"))
}

pub(super) fn kind(value: &Value, expected: &str, path: &str) -> Result<(), Diagnostic> {
    if value["type"] == expected {
        Ok(())
    } else {
        Err(unsupported(format!("{path}/type")))
    }
}

/// Parent streams written inline in a partition router and not declared in `streams`, each as
/// the original definition and its native form.
type HiddenParents = Vec<(Value, Value)>;

/// Refuse the first key of `value` that `allowed` does not name.
pub(super) fn only_keys(value: &Value, path: &str, allowed: &[&str]) -> Result<(), Diagnostic> {
    match value
        .as_object()
        .and_then(|object| object.keys().find(|key| !allowed.contains(&key.as_str())))
    {
        Some(key) => Err(unsupported(child_path(path, key))),
        None => Ok(()),
    }
}

fn convert_stream(
    stream: &Value,
    streams: &[Value],
    base: &Value,
    hidden: &mut HiddenParents,
    path: &str,
) -> Result<Value, Diagnostic> {
    kind(stream, "DeclarativeStream", path)?;
    let retriever = &stream["retriever"];
    let requester = &retriever["requester"];
    let retriever_path = format!("{path}/retriever");
    let requester_path = format!("{retriever_path}/requester");
    let mut native = if retriever["type"] == "AsyncRetriever" {
        json!({"job": super::job::convert_job(retriever, &retriever_path)?})
    } else {
        kind(retriever, "SimpleRetriever", &retriever_path)?;
        let mut native = convert_requester(requester, base, &requester_path)?;
        native["decoder"] = match retriever.get("decoder") {
            None => json!("default"),
            Some(decoder) => convert_decoder(decoder, &format!("{retriever_path}/decoder"))?,
        };
        native
    };
    copy_fields(
        stream,
        &mut native,
        &[
            ("name", "name"),
            ("namespace", "namespace"),
            ("primary_key", "primary_key"),
        ],
    );
    let selector = &retriever["record_selector"];
    copy_fields(
        selector,
        &mut native,
        &[("transform_before_filtering", "transform_before_filtering")],
    );
    if let Some(norm) = selector.get("schema_normalization").and_then(Value::as_str) {
        native["schema_normalization"] = json!(match norm {
            "None" => "none",
            "Default" => "default",
            _ =>
                return Err(unsupported(format!(
                    "{retriever_path}/record_selector/schema_normalization"
                ))),
        });
    }
    // A job's records path is written under `job.download` by `job::convert_job`.
    if retriever["type"] != "AsyncRetriever" {
        if selector["extractor"]["type"] == "CombinedExtractor" {
            return Err(unsupported(format!(
                "{retriever_path}/record_selector/extractor/type"
            )));
        }
        copy_fields(
            &selector["extractor"],
            &mut native,
            &[("field_path", "records_path")],
        );
    }
    if let Some(paginator) = retriever.get("paginator") {
        let mut pag = convert_pagination(paginator, &format!("{retriever_path}/paginator"))?;
        if let Some(reset) = retriever.get("pagination_reset") {
            let mut r = json!({});
            if let Some(limit) = reset.pointer("/limits/number_of_records") {
                r["after_records"] = limit.clone();
            }
            pag["reset"] = r;
        }
        if let Some(reduce) = retriever.get("page_size_reduction") {
            let mut r = json!({});
            copy_fields(
                reduce,
                &mut r,
                &[
                    ("reduction_factor", "divisor"),
                    ("minimum_page_size", "min_page_size"),
                    ("max_attempts", "max_attempts"),
                    ("backoff_seconds", "backoff_seconds"),
                    ("retries_at_minimum_page_size", "retries_at_min_page_size"),
                    ("failure_message", "failure_message"),
                ],
            );
            if let Some(policy) = reduce.get("reset_policy").and_then(Value::as_str) {
                r["reset_policy"] = json!(policy.to_ascii_lowercase());
            }
            pag["reduce_page_size"] = r;
        }
        native["pagination"] = pag;
    }
    if let Some(router) = retriever.get("partition_router") {
        native["partitions"] = convert_partitions(
            router,
            streams,
            base,
            hidden,
            &format!("{retriever_path}/partition_router"),
        )?;
    }
    if let Some(loader) = stream.get("schema_loader") {
        if loader["type"] == "DynamicSchemaLoader" {
            let sti = &loader["schema_type_identifier"];
            let mut ep = json!({
                "key_path": sti["key_pointer"],
                "type_path": sti["type_pointer"],
            });
            if let Some(mappings) = sti.get("types_mapping") {
                ep["types_map"] = convert_types_mapping(
                    mappings,
                    &format!("{path}/schema_loader/schema_type_identifier/types_mapping"),
                )?;
            }
            if let Some(p) = loader.pointer("/retriever/requester/path") {
                ep["path"] = p.clone();
            }
            if let Some(m) = loader.pointer("/retriever/requester/http_method") {
                ep["method"] = m.clone();
            }
            native["schema"] = json!({"from_endpoint": ep});
        } else {
            let field = match loader["type"].as_str() {
                Some("InlineSchemaLoader") => "schema",
                Some("JsonFileSchemaLoader") => "file_path",
                _ => return Err(unsupported(format!("{path}/schema_loader/type"))),
            };
            native["schema"] = loader[field].clone();
        }
    }
    if let Some(cursor) = stream.get("incremental_sync") {
        let mut inc = convert_cursor(cursor, &format!("{path}/incremental_sync"))?;
        if let Some(split) = retriever.get("request_window_splitting") {
            let mut s = json!({});
            copy_fields(
                split,
                &mut s,
                &[
                    ("min_split_window", "min_window"),
                    ("failure_message", "failure_message"),
                ],
            );
            inc["split_window"] = s;
        }
        native["incremental"] = inc;
    }
    if let Some(uploader) = stream.get("file_uploader") {
        native["files"] = super::files::convert_files(
            uploader,
            &format!("{path}/file_uploader"),
            requester.get("authenticator"),
        )?;
    }
    if let Some(transforms) = stream.get("transformations") {
        native["transformations"] =
            convert_transformations(transforms, &format!("{path}/transformations"))?;
    }
    if let Some(filter) = selector.get("record_filter") {
        if native.get("transformations").is_none() {
            native["transformations"] = json!({});
        }
        native["transformations"]["filter"] = filter["condition"].clone();
    }
    if let Some(expander) = selector["extractor"].get("record_expander") {
        if native.get("transformations").is_none() {
            native["transformations"] = json!({});
        }
        native["transformations"]["expand"] = convert_expander(
            expander,
            &format!("{retriever_path}/record_selector/extractor/record_expander"),
        )?;
    }
    Ok(native)
}

pub(super) fn convert_requester(
    requester: &Value,
    base: &Value,
    requester_path: &str,
) -> Result<Value, Diagnostic> {
    kind(requester, "HttpRequester", requester_path)?;
    let mut native = json!({});
    copy_fields(
        requester,
        &mut native,
        &[
            ("url", "url"),
            ("path", "path"),
            ("http_method", "method"),
            ("request_parameters", "params"),
            ("request_headers", "headers"),
            ("request_body_json", "body"),
            ("request_body_data", "body"),
            ("use_cache", "use_cache"),
        ],
    );
    if let Some(qp) = requester
        .pointer("/request_parameters/properties")
        .filter(|v| v.get("type").and_then(Value::as_str) == Some("QueryProperties"))
    {
        if qp.get("property_selector").is_some() {
            return Err(unsupported(format!(
                "{requester_path}/request_parameters/properties/property_selector"
            )));
        }
        let mut out = json!({});
        if let Some(props) = qp.get("property_list").filter(|v| v.is_array()) {
            out["properties"] = props.clone();
        } else if let Some(ep) = qp
            .get("property_list")
            .filter(|v| v.get("type").and_then(Value::as_str) == Some("PropertiesFromEndpoint"))
        {
            let mut ep_out = json!({"property_field_path": ep["property_field_path"]});
            if let Some(p) = ep.pointer("/retriever/requester/path") {
                ep_out["path"] = p.clone();
            }
            if let Some(m) = ep.pointer("/retriever/requester/http_method") {
                ep_out["method"] = m.clone();
            }
            out["from_endpoint"] = ep_out;
        }
        copy_fields(
            qp,
            &mut out,
            &[("always_include_properties", "always_include")],
        );
        if let Some(chunking) = qp.get("property_chunking") {
            let mut c = json!({});
            copy_fields(
                chunking,
                &mut c,
                &[
                    ("property_limit_type", "limit_type"),
                    ("property_limit", "limit"),
                ],
            );
            if let Some(mk) = chunking.pointer("/record_merge_strategy/key") {
                c["merge_key"] = mk.clone();
            }
            out["chunking"] = c;
        }
        native["query_properties"] = out;
        if let Some(params) = native.get_mut("params").and_then(Value::as_object_mut) {
            params.remove("properties");
            if params.is_empty() {
                native.as_object_mut().unwrap().remove("params");
            }
        }
    }
    if let Some(body) = requester.get("request_body") {
        let body_path = format!("{requester_path}/request_body");
        let value = body
            .get("value")
            .ok_or_else(|| unsupported(format!("{body_path}/value")))?;
        native["body"] = match body.get("type").and_then(Value::as_str) {
            Some("RequestBodyJsonObject") | Some("RequestBodyPlainText") => value.clone(),
            Some("RequestBodyUrlEncodedForm") => json!({"form": value}),
            Some("RequestBodyGraphQL") => json!({"graphql": value}),
            _ => return Err(unsupported(format!("{body_path}/type"))),
        };
    }
    if requester.get("url_base").is_some_and(|url| url != base) {
        native["base_url"] = requester["url_base"].clone();
    }
    if let Some(auth) = requester.get("authenticator") {
        native["auth"] = convert_auth(auth, &format!("{requester_path}/authenticator"))?;
        if uses_api_key_header_shorthand(auth) {
            native["auth_header_shorthand"] = json!(true);
        }
    }
    if let Some(handler) = requester.get("error_handler") {
        native["retry"] = convert_retry(handler, &format!("{requester_path}/error_handler"))?;
    }
    Ok(native)
}

fn uses_api_key_header_shorthand(auth: &Value) -> bool {
    auth["type"] == "ApiKeyAuthenticator"
        && auth.get("inject_into").is_none()
        && auth["header"].is_string()
}

pub(super) fn convert_auth(auth: &Value, path: &str) -> Result<Value, Diagnostic> {
    let mut native = match auth["type"].as_str() {
        Some("NoAuth") => json!({"type": "none"}),
        Some("SessionTokenAuthenticator") => return convert_session_token(auth, path),
        Some("CustomAuthenticator") => return Ok(json!({"type": "custom", "raw": auth})),
        Some("BearerAuthenticator") => json!({"type": "bearer", "token": auth["api_token"]}),
        Some("BasicHttpAuthenticator") => {
            let mut basic = json!({"type": "basic", "username": auth["username"]});
            // A null password is kept as written: the resolved stream, and so the checkpoint
            // identity, differs from one without the key.
            if let Some(password) = auth.get("password") {
                basic["password"] = password.clone();
            }
            basic
        }
        Some("ApiKeyAuthenticator") if uses_api_key_header_shorthand(auth) => json!({
            "type": "api_key", "header": auth["header"], "token": auth["api_token"]
        }),
        Some("ApiKeyAuthenticator") => {
            let option = &auth["inject_into"];
            let field = match option["inject_into"].as_str() {
                Some("header") => "header",
                Some("request_parameter") => "param",
                Some("body_json") => "body_json",
                _ => return Err(unsupported(format!("{path}/inject_into"))),
            };
            let mut native = json!({"type": "api_key", "token": auth["api_token"]});
            native[field] = option["field_name"].clone();
            native
        }
        Some("OAuthAuthenticator") => {
            let kind = match auth["grant_type"].as_str() {
                Some("client_credentials") => "oauth2_client_credentials",
                Some("refresh_token") => "oauth2_refresh_token",
                Some("password") => "oauth2_password",
                _ => return Err(unsupported(format!("{path}/grant_type"))),
            };
            json!({"type": kind, "token_url": auth["token_refresh_endpoint"]})
        }
        Some("JwtAuthenticator") => {
            let mut native = json!({
                "type": "jwt",
                "secret_key": auth["secret_key"],
                "algorithm": auth["algorithm"],
            });
            copy_fields(
                auth,
                &mut native,
                &[
                    ("header_prefix", "header_prefix"),
                    ("token_duration", "token_duration"),
                    ("base64_encode_secret_key", "base64_encode_secret_key"),
                    ("jwt_headers", "jwt_headers"),
                    ("jwt_payload", "jwt_payload"),
                ],
            );
            return Ok(native);
        }
        Some("SelectiveAuthenticator") => {
            let mut native_map = serde_json::Map::new();
            let auths = auth["authenticators"]
                .as_object()
                .ok_or_else(|| unsupported(format!("{path}/authenticators")))?;
            for (k, v) in auths {
                native_map.insert(
                    k.clone(),
                    convert_auth(v, &format!("{path}/authenticators/{k}"))?,
                );
            }
            return Ok(json!({
                "type": "selective",
                "selection_path": auth["authenticator_selection_path"],
                "authenticators": Value::Object(native_map),
            }));
        }
        _ => return Err(unsupported(format!("{path}/type"))),
    };
    copy_fields(
        auth,
        &mut native,
        &[
            ("client_id", "client_id"),
            ("client_secret", "client_secret"),
            ("refresh_token", "refresh_token"),
            ("scopes", "scopes"),
            ("refresh_request_body", "refresh_request_body"),
            ("access_token_name", "access_token_name"),
            ("expires_in_name", "expires_in_name"),
            ("token_expiry_date_format", "token_expiry_date_format"),
        ],
    );
    if native["type"] == "oauth2_password" {
        // The graph carries the user's name and password in the token request body.
        let body_path = format!("{path}/refresh_request_body");
        let mut body = native
            .as_object_mut()
            .and_then(|fields| fields.remove("refresh_request_body"))
            .unwrap_or(Value::Null);
        let credentials = body
            .as_object_mut()
            .ok_or_else(|| unsupported(&body_path))?;
        for field in ["username", "password"] {
            native[field] = credentials
                .remove(field)
                .ok_or_else(|| unsupported(format!("{body_path}/{field}")))?;
        }
        if !credentials.is_empty() {
            native["refresh_request_body"] = body;
        }
    }
    Ok(native)
}

fn convert_session_token(auth: &Value, path: &str) -> Result<Value, Diagnostic> {
    let login = &auth["login_requester"];
    let login_path = format!("{path}/login_requester");
    kind(login, "HttpRequester", &login_path)?;
    let mut native_login = json!({});
    copy_fields(
        login,
        &mut native_login,
        &[
            ("url", "url"),
            ("url_base", "base_url"),
            ("path", "path"),
            ("http_method", "method"),
            ("request_parameters", "params"),
            ("request_headers", "headers"),
            ("request_body_json", "body"),
            ("request_body_data", "body"),
        ],
    );
    if let Some(body) = login.get("request_body") {
        native_login["body"] = match body.get("type").and_then(Value::as_str) {
            Some("RequestBodyJsonObject") => body["value"].clone(),
            Some("RequestBodyUrlEncodedForm") => json!({"form": body["value"]}),
            _ => return Err(unsupported(format!("{login_path}/request_body/type"))),
        };
    }
    if let Some(inner) = login.get("authenticator") {
        native_login["auth"] = convert_auth(inner, &format!("{login_path}/authenticator"))?;
    }
    let injection = &auth["request_authentication"];
    let mut inject = match injection["type"].as_str() {
        Some("Bearer") => json!({"bearer": true}),
        Some("ApiKey") => {
            let option = &injection["inject_into"];
            let field = match option["inject_into"].as_str() {
                Some("header") => "header",
                Some("request_parameter") => "param",
                _ => {
                    return Err(unsupported(format!(
                        "{path}/request_authentication/inject_into/inject_into"
                    )));
                }
            };
            let mut inject = json!({});
            inject[field] = option["field_name"].clone();
            inject
        }
        _ => return Err(unsupported(format!("{path}/request_authentication/type"))),
    };
    copy_fields(injection, &mut inject, &[("api_token", "token")]);
    let mut native = json!({
        "type": "session_token",
        "login": native_login,
        "session_token_path": auth["session_token_path"],
        "inject": inject,
    });
    copy_fields(
        auth,
        &mut native,
        &[("expiration_duration", "expiration_duration")],
    );
    Ok(native)
}

fn convert_cursor(cursor: &Value, path: &str) -> Result<Value, Diagnostic> {
    match cursor["type"].as_str() {
        Some("IncrementingCountCursor") => {
            let mut native = json!({"type": "incrementing_count"});
            copy_fields(
                cursor,
                &mut native,
                &[("cursor_field", "cursor_field"), ("start_value", "start")],
            );
            if let Some(option) = cursor.get("start_value_option") {
                native["start_param"] = option["field_name"].clone();
                copy_fields(option, &mut native, &[("inject_into", "inject_into")]);
            }
            return Ok(native);
        }
        Some("SyncTokenCursor") => {
            let mut native = json!({"type": "sync_token"});
            copy_fields(
                cursor,
                &mut native,
                &[
                    ("cursor_field", "cursor_field"),
                    ("token_path", "token_path"),
                    ("completion_condition", "completion_condition"),
                    ("initial_token", "initial_token"),
                ],
            );
            native["token_param"] = cursor["token_option"]["field_name"].clone();
            copy_fields(
                &cursor["token_option"],
                &mut native,
                &[("inject_into", "inject_into")],
            );
            return Ok(native);
        }
        _ => {}
    }
    kind(cursor, "DatetimeBasedCursor", path)?;
    let mut native = json!({});
    copy_fields(
        cursor,
        &mut native,
        &[
            ("cursor_field", "cursor_field"),
            ("datetime_format", "format"),
            ("cursor_datetime_formats", "read_formats"),
            ("step", "step"),
            ("cursor_granularity", "granularity"),
            ("lookback_window", "lookback"),
            ("is_data_feed", "is_data_feed"),
            ("is_client_side_incremental", "is_client_side_incremental"),
        ],
    );
    for (key, target) in [("start_datetime", "start"), ("end_datetime", "end")] {
        if let Some(bound) = cursor.get(key) {
            native[target] = if bound.is_string() {
                json!({"template": bound})
            } else if bound["datetime_format"] == cursor["datetime_format"] {
                bound["datetime"].clone()
            } else {
                let mut native_bound = json!({"datetime": bound["datetime"]});
                copy_fields(bound, &mut native_bound, &[("datetime_format", "format")]);
                native_bound
            };
        }
    }
    for (key, target) in [
        ("start_time_option", "start_param"),
        ("end_time_option", "end_param"),
    ] {
        if let Some(option) = cursor.get(key) {
            let location = &option["inject_into"];
            if native
                .get("inject_into")
                .is_some_and(|current| current != location)
            {
                return Err(unsupported(format!("{path}/{key}/inject_into")));
            }
            native["inject_into"] = location.clone();
            native[target] = option["field_name"].clone();
        }
    }
    Ok(native)
}

/// The native name of a paginator's request option: its field name, or the path of body keys it
/// assigns (`field_path`, which the native form takes only for a JSON body). An option that has
/// neither, both in a JSON body, or a path that is not one to eight names in the body is refused
/// with the path of the offending key.
fn option_name(option: &Value, path: &str) -> Result<Value, Diagnostic> {
    match (option.get("field_name"), option.get("field_path")) {
        // A `field_path` beside a name outside the body is a stream's `$parameters.field_path`
        // copied on; the option is the named parameter.
        (Some(name), path_of_keys)
            if name.as_str().is_some()
                && (path_of_keys.is_none() || option["inject_into"] != "body_json") =>
        {
            Ok(name.clone())
        }
        (Some(_), None) => Err(unsupported(format!("{path}/field_name"))),
        (None, Some(Value::Array(parts)))
            if option["inject_into"] == "body_json"
                && (1..=8).contains(&parts.len())
                && parts
                    .iter()
                    .all(|part| matches!(part.as_str(), Some(part) if !part.is_empty())) =>
        {
            Ok(Value::Array(parts.clone()))
        }
        (None, Some(_)) | (Some(_), Some(_)) => Err(unsupported(format!("{path}/field_path"))),
        (None, None) => Err(unsupported(path)),
    }
}

pub(super) fn convert_pagination(paginator: &Value, path: &str) -> Result<Value, Diagnostic> {
    if paginator["type"] == "NoPagination" {
        return Ok(json!({"type": "none", "explicit": true}));
    }
    kind(paginator, "DefaultPaginator", path)?;
    let strategy = &paginator["pagination_strategy"];
    let token = &paginator["page_token_option"];
    let token_path = format!("{path}/page_token_option");
    let mut native = match strategy["type"].as_str() {
        Some("OffsetIncrement") => {
            json!({"type": "offset", "offset_param": option_name(token, &token_path)?})
        }
        Some("PageIncrement") => {
            json!({"type": "page_number", "page_param": option_name(token, &token_path)?})
        }
        Some("CursorPagination") => {
            let expression = strategy["cursor_value"]
                .as_str()
                .ok_or_else(|| unsupported(format!("{path}/pagination_strategy/cursor_value")))?;
            if expression == "{{ headers.link.next.url }}" && token["type"] == "RequestPath" {
                json!({"type": "link_header"})
            } else {
                let mut native = if token["type"] == "RequestPath" {
                    json!({"type": "next_url"})
                } else {
                    json!({"type": "cursor", "param": option_name(token, &token_path)?})
                };
                native["expression"] = json!(expression);
                copy_fields(
                    strategy,
                    &mut native,
                    &[("stop_condition", "stop_condition")],
                );
                native
            }
        }
        _ => return Err(unsupported(format!("{path}/pagination_strategy/type"))),
    };
    if native["type"] == "link_header" {
        copy_fields(
            strategy,
            &mut native,
            &[("stop_condition", "stop_condition")],
        );
    }
    copy_fields(
        strategy,
        &mut native,
        &[
            ("page_size", "page_size"),
            ("start_from_page", "start_page"),
            ("inject_on_first_request", "inject_on_first_request"),
        ],
    );
    copy_fields(token, &mut native, &[("inject_into", "inject_into")]);
    if let Some(size) = paginator
        .get("page_size_option")
        .filter(|size| !size.is_null())
    {
        let size_path = format!("{path}/page_size_option");
        native["limit_param"] = option_name(size, &size_path)?;
        match size["inject_into"].as_str() {
            None | Some("request_parameter") => {}
            Some(location @ ("header" | "body_json")) => {
                native["limit_inject_into"] = json!(location);
            }
            Some(_) => return Err(unsupported(format!("{size_path}/inject_into"))),
        }
    }
    if matches!(native["type"].as_str(), Some("offset" | "page_number"))
        && strategy.get("inject_on_first_request").is_none()
    {
        native["inject_on_first_request"] = Value::Null;
    }
    Ok(native)
}

fn convert_partitions(
    router: &Value,
    streams: &[Value],
    base: &Value,
    hidden: &mut HiddenParents,
    path: &str,
) -> Result<Value, Diagnostic> {
    match router["type"].as_str() {
        Some("ListPartitionRouter") => {
            let (param, partition_field, location) =
                injection(router.get("request_option"), &router["cursor_field"]);
            let mut out = json!({"values": router["values"], "param": param});
            if let Some(field) = partition_field {
                out["partition_field"] = field;
            }
            if let Some(location) = location {
                out["inject_into"] = json!(location);
            }
            Ok(out)
        }
        Some("SubstreamPartitionRouter") => {
            let configs_path = format!("{path}/parent_stream_configs");
            let configs = router["parent_stream_configs"]
                .as_array()
                .ok_or_else(|| unsupported(&configs_path))?;
            let [config] = configs.as_slice() else {
                return Err(unsupported(configs_path));
            };
            let config_path = format!("{configs_path}/0");
            kind(config, "ParentStreamConfig", &config_path)?;
            let stream_path = format!("{config_path}/stream");
            let parent = config["stream"]["name"]
                .as_str()
                .ok_or_else(|| unsupported(&stream_path))?;
            if !streams.iter().any(|stream| stream["name"] == *parent) {
                // The parent is declared only here. Two routers may name the same parent, and
                // then they must hold the same definition.
                match hidden
                    .iter()
                    .find(|(original, _)| original["name"] == *parent)
                {
                    Some((original, _)) if *original != config["stream"] => {
                        return Err(unsupported(stream_path));
                    }
                    Some(_) => {}
                    None => {
                        let converted =
                            convert_stream(&config["stream"], streams, base, hidden, &stream_path)?;
                        hidden.push((config["stream"].clone(), converted));
                    }
                }
            }
            let (param, partition_field, location) =
                injection(config.get("request_option"), &config["partition_field"]);
            let mut resolve = json!({
                "parent_stream": parent,
                "parent_key": config["parent_key"],
                "param": param,
            });
            if let Some(field) = partition_field {
                resolve["partition_field"] = field;
            }
            if let Some(location) = location {
                resolve["inject_into"] = json!(location);
            }
            copy_fields(
                config,
                &mut resolve,
                &[
                    ("incremental_dependency", "incremental_dependency"),
                    ("extra_fields", "extra_fields"),
                ],
            );
            Ok(json!({"resolve": resolve}))
        }
        Some("GroupingPartitionRouter") => {
            let mut out = convert_partitions(
                &router["underlying_partition_router"],
                streams,
                base,
                hidden,
                &format!("{path}/underlying_partition_router"),
            )?;
            out["group_size"] = router["group_size"].clone();
            copy_fields(router, &mut out, &[("deduplicate", "deduplicate")]);
            Ok(out)
        }
        _ => Err(unsupported(format!("{path}/type"))),
    }
}

/// The native `param`, `partition_field` and `inject_into` of a partition value. `param` is the
/// name of the request option, or the partition field when the value is not sent as one (`path`);
/// `partition_field` is given only where it differs; `inject_into` is left out for the default,
/// a request parameter.
fn injection(option: Option<&Value>, field: &Value) -> (Value, Option<Value>, Option<String>) {
    let Some(option) = option else {
        return (field.clone(), None, Some("path".to_owned()));
    };
    (
        option["field_name"].clone(),
        (option["field_name"] != *field).then(|| field.clone()),
        option["inject_into"]
            .as_str()
            .filter(|location| *location != "request_parameter")
            .map(str::to_owned),
    )
}

fn convert_decoder(decoder: &Value, path: &str) -> Result<Value, Diagnostic> {
    Ok(match decoder["type"].as_str() {
        Some("JsonDecoder") => json!("json"),
        Some("JsonlDecoder") => json!("jsonl"),
        Some("XmlDecoder") => json!("xml"),
        Some("IterableDecoder") => json!("iterable"),
        Some("CsvDecoder") => {
            let mut out = json!({"type": "csv"});
            copy_fields(
                decoder,
                &mut out,
                &[
                    ("delimiter", "delimiter"),
                    ("encoding", "encoding"),
                    ("set_values_to_none", "set_values_to_none"),
                ],
            );
            if out.as_object().is_some_and(|fields| fields.len() == 1) {
                json!("csv")
            } else {
                out
            }
        }
        Some("JsonItemsDecoder") => {
            let items_path = decoder
                .get("items_path")
                .and_then(Value::as_str)
                .ok_or_else(|| unsupported(format!("{path}/items_path")))?;
            json!({"type": "json_items", "items_path": items_path})
        }
        Some(kind @ ("GzipDecoder" | "ZipfileDecoder")) => {
            let inner = decoder
                .get("decoder")
                .ok_or_else(|| unsupported(format!("{path}/decoder")))?;
            json!({
                "type": if kind == "GzipDecoder" { "gzip" } else { "zip" },
                "decoder": convert_decoder(inner, &format!("{path}/decoder"))?,
            })
        }
        _ => return Err(unsupported(format!("{path}/type"))),
    })
}

fn convert_expander(expander: &Value, path: &str) -> Result<Value, Diagnostic> {
    kind(expander, "RecordExpander", path)?;
    let mut native = json!({"field_path": expander["expand_records_from_field"]});
    copy_fields(
        expander,
        &mut native,
        &[
            ("remain_original_record", "keep_original"),
            ("merge_parent", "merge_parent"),
            ("on_no_records", "on_no_records"),
        ],
    );
    if let Some(parents) = expander.get("parent_fields") {
        let parents = parents
            .as_array()
            .ok_or_else(|| unsupported(format!("{path}/parent_fields")))?;
        let mut out = Vec::with_capacity(parents.len());
        for (index, parent) in parents.iter().enumerate() {
            kind(
                parent,
                "ParentFieldPath",
                &format!("{path}/parent_fields/{index}"),
            )?;
            out.push(json!({
                "parent_path": parent["parent_path"], "record_path": parent["record_path"]
            }));
        }
        native["parent_fields"] = Value::Array(out);
    }
    Ok(native)
}

/// The ordered `TypesMap` list as the object of the native manifest: a raw type read as one target
/// type. An entry with a condition, a list of raw types or a raw type named twice has no object form.
fn convert_types_mapping(mappings: &Value, path: &str) -> Result<Value, Diagnostic> {
    let entries = mappings.as_array().ok_or_else(|| unsupported(path))?;
    let mut map = serde_json::Map::new();
    for (index, entry) in entries.iter().enumerate() {
        let entry_path = format!("{path}/{index}");
        let fields = entry.as_object().ok_or_else(|| unsupported(&entry_path))?;
        if fields
            .keys()
            .any(|key| !matches!(key.as_str(), "type" | "current_type" | "target_type"))
        {
            return Err(unsupported(&entry_path));
        }
        let raw = fields
            .get("current_type")
            .and_then(Value::as_str)
            .ok_or_else(|| unsupported(format!("{entry_path}/current_type")))?;
        let target = fields
            .get("target_type")
            .filter(|target| target.is_string())
            .ok_or_else(|| unsupported(format!("{entry_path}/target_type")))?;
        if map.insert(raw.to_owned(), target.clone()).is_some() {
            return Err(unsupported(format!("{entry_path}/current_type")));
        }
    }
    Ok(Value::Object(map))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The conversion the importer runs: local references resolve first, as `import_airbyte` does,
    /// so a source built with `$ref` converts the same here.
    fn convert(source: &Value, id: &str) -> Result<Value, Diagnostic> {
        super::convert(&manifest::resolve(source)?, id)
    }

    #[test]
    fn refuses_components_outside_the_native_contract() {
        let cases = [
            (
                "/check",
                json!({"type": "CheckDynamicStream", "stream_count": 1}),
                "/check/type",
                &["CheckDynamicStream"][..],
            ),
            (
                "/streams/0/retriever/record_selector/extractor",
                json!({
                    "type": "CombinedExtractor", "mode": "first_match", "extractors": [
                        {"type": "DpathExtractor", "field_path": ["items"]},
                        {"type": "DpathExtractor", "field_path": ["data"]}
                    ]
                }),
                "/streams/0/retriever/record_selector/extractor/type",
                &["CombineMode", "CombinedExtractor"],
            ),
            (
                "/streams/0/retriever/requester/request_parameters",
                json!({"properties": {
                    "type": "QueryProperties", "property_list": ["id"],
                    "property_selector": {"type": "JsonSchemaPropertySelector"}
                }}),
                "/streams/0/retriever/requester/request_parameters/properties/property_selector",
                &["JsonSchemaPropertySelector"],
            ),
            (
                "/streams/0/retriever/requester/authenticator",
                json!({
                    "type": "RateLimitedMultipleTokenAuthenticator", "tokens": "{{ config.tokens }}",
                    "quota_status_source": {"type": "QuotaStatusSource", "url": "https://api.example.com/quota"},
                    "quotas": [{"type": "TokenQuota", "name": "reads", "remaining_path": ["remaining"], "reset_path": ["reset"]}]
                }),
                "/streams/0/retriever/requester/authenticator/type",
                &[
                    "RateLimitedMultipleTokenAuthenticator",
                    "QuotaStatusSource",
                    "TokenQuota",
                ],
            ),
            (
                "/streams/0/retriever/partition_router",
                json!({
                    "type": "UnionPartitionRouter", "partition_field": "group",
                    "partition_routers": [{"type": "ListPartitionRouter", "cursor_field": "group", "values": ["a"]}]
                }),
                "/streams/0/retriever/partition_router/type",
                &["UnionPartitionRouter"],
            ),
            (
                "/streams/0",
                json!({
                    "type": "StateDelegatingStream", "name": "items",
                    "full_refresh_stream": users_source()["streams"][0],
                    "incremental_stream": users_source()["streams"][0]
                }),
                "/streams/0/type",
                &["StateDelegatingStream"],
            ),
            (
                "/spec",
                json!({
                    "type": "Spec", "connection_specification": {"type": "object"},
                    "config_normalization_rules": {
                        "type": "ConfigNormalizationRules",
                        "config_migrations": [{"type": "ConfigMigration", "transformations": [
                            {"type": "ConfigRemapField", "field_path": ["mode"], "map": {"old": "new"}}
                        ]}],
                        "validations": [
                            {"type": "DpathValidator", "field_path": ["schema"], "validation_strategy":
                                {"type": "ValidateAdheresToSchema", "base_schema": {"type": "object"}}},
                            {"type": "PredicateValidator", "value": "{{ config.schema }}", "validation_strategy":
                                {"type": "ValidateAdheresToSchema", "base_schema": {"type": "object"}}}
                        ]
                    }
                }),
                "/spec/config_normalization_rules/config_migrations",
                &[
                    "ConfigMigration",
                    "DpathValidator",
                    "PredicateValidator",
                    "ValidateAdheresToSchema",
                ],
            ),
        ];
        for (insertion, value, expected_path, definitions) in cases {
            let mut source = users_source();
            let (parent, key) = insertion.rsplit_once('/').unwrap();
            let target = source.pointer_mut(parent).unwrap();
            if target.is_array() {
                target[key.parse::<usize>().unwrap()] = value;
            } else {
                target[key] = value;
            }
            let error = import_airbyte(source, "example", None).unwrap_err();
            assert_eq!(
                error.0[0].code, "RNL-IMPORT-UNSUPPORTED",
                "{definitions:?}: {error}"
            );
            assert_eq!(error.0[0].path, expected_path, "{definitions:?}: {error}");
        }
    }

    #[test]
    fn imports_config_normalization_and_lowers_it_back() {
        let mut source = users_source();
        source["spec"] = json!({
            "type": "Spec",
            "connection_specification": {"type": "object", "properties": {"mode": {"type": "string"}}},
            "config_normalization_rules": {
                "type": "ConfigNormalizationRules",
                "transformations": [
                    {"type": "ConfigAddFields", "condition": "{{ config.get('mode') is none }}",
                        "fields": [{"type": "AddedFieldDefinition", "path": ["limits", "page"], "value": "{{ 10 }}", "value_type": "integer"}]},
                    {"type": "ConfigRemapField", "field_path": ["mode"], "map": {"old": "new"}},
                    {"type": "ConfigRemoveFields", "field_pointers": [["legacy"]]}
                ]
            }
        });
        let native = import_airbyte(source, "example", None).expect("import should succeed");
        assert_eq!(
            native["config_normalization"],
            json!([
                {"add_fields": {"limits.page": {"value": "{{ 10 }}", "value_type": "integer"}},
                    "when": "{{ config.get('mode') is none }}"},
                {"remap": {"field": "mode", "values": {"old": "new"}}},
                {"remove_fields": ["legacy"]}
            ])
        );
    }

    #[test]
    fn imports_dynamic_streams_and_lowers_them_back() {
        let native = json!({
            "api_version": "runnel/v1", "kind": "manifest", "id": "example", "version": "1.0.0",
            "base_url": "https://api.example.com",
            "config_schema": {"type": "object", "properties": {"groups": {"type": "array"}}},
            "streams": [{"name": "users", "path": "/users", "schema": {"type": "object"}}],
            "dynamic_streams": [
                {"name": "listed", "instances": {"values": [{"id": "a"}, {"id": "b"}]},
                    "template": {"name": "listed_{{ instance.id }}", "path": "/t/{{ instance.id }}",
                        "params": {"kind": "{{ instance.id }}"}, "decoder": "json", "records_path": [], "schema": {"type": "object"}},
                    "check": {"stream_count": 1}},
                {"name": "configured", "instances": {"config_path": ["groups"]},
                    "template": {"name": "c_{{ instance.id }}", "path": "/c/{{ instance.id }}",
                        "decoder": "json", "records_path": [], "schema": {"type": "object"}},
                    "check": {}},
                {"name": "requested", "instances": {"request": {"path": "/groups",
                        "records_path": ["data"], "decoder": "default"}},
                    "template": {"name": "r_{{ instance.id }}", "path": "/r/{{ instance.id }}",
                        "decoder": "json", "records_path": [], "schema": {"type": "object"}}}
            ]
        });
        let airbyte = lower(&native).expect("native lowers");
        let imported = import_airbyte(airbyte, "example", None).expect("import should succeed");
        let mut expected = native["dynamic_streams"].clone();
        for group in expected.as_array_mut().unwrap() {
            group["template"]["decoder"] = json!("json");
            group["template"]["records_path"] = json!([]);
        }
        assert_eq!(imported["dynamic_streams"], expected);
    }

    #[test]
    fn refuses_dynamic_streams_the_native_form_cannot_carry() {
        let template = users_source()["streams"][0].clone();
        let group = |resolver: Value| {
            json!([{"type": "DynamicDeclarativeStream", "name": "g",
                "stream_template": template, "components_resolver": resolver}])
        };
        let cases = [
            // A mapping that is not a string, and one that sets a field the template lacks.
            (
                group(json!({"type": "ParametrizedComponentsResolver",
                    "stream_parameters": {"type": "StreamParametersDefinition", "list_of_parameters_for_stream": [{"n": "a"}]},
                    "components_mapping": [{"type": "ComponentMappingDefinition", "field_path": ["name"], "value": "{{ components_values.n }}", "value_type": "integer"}]})),
                "/dynamic_streams/0/components_resolver/components_mapping/0/value_type",
            ),
            (
                group(json!({"type": "ParametrizedComponentsResolver",
                    "stream_parameters": {"type": "StreamParametersDefinition", "list_of_parameters_for_stream": [{"n": "a"}]},
                    "components_mapping": [{"type": "ComponentMappingDefinition", "field_path": ["retriever", "missing", "x"], "value": "{{ components_values.n }}"}]})),
                "/dynamic_streams/0/components_resolver/components_mapping/0/field_path",
            ),
            (
                group(json!({"type": "Other", "components_mapping": []})),
                "/dynamic_streams/0/components_resolver/type",
            ),
        ];
        for (groups, expected) in cases {
            let mut source = users_source();
            source["dynamic_streams"] = groups;
            let error = import_airbyte(source, "example", None).unwrap_err();
            assert_eq!(error.0[0].code, "RNL-IMPORT-UNSUPPORTED");
            assert_eq!(error.0[0].path, expected);
        }
    }

    #[test]
    fn imports_nested_object_promotion() {
        let mut source = users_source();
        source["streams"][0]["transformations"] = json!([{
            "type": "DpathFlattenFields", "field_path": ["details"], "delete_origin_value": true,
            "key_transformation": {"type": "KeyTransformation", "prefix": "detail_", "suffix": "_value"}
        }]);
        let native = import_airbyte(source, "example", None).unwrap();
        assert_eq!(
            native["streams"][0]["transformations"]["flatten_object"],
            json!({
                "path": ["details"], "remove_original": true, "prefix": "detail_", "suffix": "_value"
            })
        );
    }

    #[test]
    fn airbyte_secret_markers_of_the_specification_import_as_native_secrets() {
        let mut source = users_source();
        source["spec"] = json!({
            "type": "Spec",
            "connection_specification": {
                "type": "object",
                "properties": {"token": {"type": "string", "airbyte_secret": true}}
            }
        });
        let native = import_airbyte(source, "example", None).expect("import should succeed");
        assert_eq!(
            native["config_schema"]["properties"]["token"],
            json!({"type": "string", "secret": true})
        );
    }

    fn users_source() -> Value {
        json!({
            "version": "1.0.0",
            "type": "DeclarativeSource",
            "check": {
                "type": "CheckStream",
                "stream_names": ["users"]
            },
            "schemas": {
                "users": {
                    "type": "object",
                    "properties": {
                        "id": { "type": "string" }
                    }
                }
            },
            "streams": [
                {
                    "type": "DeclarativeStream",
                    "name": "users",
                    "primary_key": "id",
                    "schema_loader": {
                        "type": "InlineSchemaLoader",
                        "schema": {
                            "$ref": "#/schemas/users"
                        }
                    },
                    "retriever": {
                        "type": "SimpleRetriever",
                        "record_selector": {
                            "type": "RecordSelector",
                            "extractor": {
                                "type": "DpathExtractor",
                                "field_path": ["data"]
                            }
                        },
                        "requester": {
                            "type": "HttpRequester",
                            "url_base": "https://api.example.com",
                            "path": "/users",
                            "http_method": "GET"
                        }
                    }
                }
            ]
        })
    }

    #[test]
    fn imports_airbyte_manifest_with_top_level_schemas_ref() {
        let native =
            import_airbyte(users_source(), "example", None).expect("import should succeed");
        assert_eq!(native["api_version"], "runnel/v1");
        assert_eq!(native["kind"], "manifest");
        assert_eq!(
            native["streams"][0]["schema"]["properties"]["id"]["type"],
            "string"
        );
        let lowered = lower(&native).expect("lower should succeed");
        assert_eq!(lowered["type"], "DeclarativeSource");
    }

    #[test]
    fn round_trips_session_token_authenticator() {
        let requester = "/streams/0/retriever/requester";
        for (token_placement, native_inject) in [
            (json!({"type": "Bearer"}), json!({"bearer": true})),
            (
                json!({
                    "type": "ApiKey", "api_token": "Token {{ session_token }}",
                    "inject_into": {"type": "RequestOption", "inject_into": "header", "field_name": "X-Session"}
                }),
                json!({"header": "X-Session", "token": "Token {{ session_token }}"}),
            ),
        ] {
            let authenticator = json!({
                "type": "SessionTokenAuthenticator",
                "login_requester": {
                    "type": "HttpRequester",
                    "url_base": "https://api.example.com",
                    "path": "/login",
                    "http_method": "POST",
                    "request_body_json": {"user": "{{ config.user }}"},
                    "authenticator": {"type": "BasicHttpAuthenticator", "username": "{{ config.user }}", "password": "{{ config.password }}"}
                },
                "session_token_path": ["token"],
                "expiration_duration": "PT1H",
                "request_authentication": token_placement
            });
            let mut source = users_source();
            source.pointer_mut(requester).unwrap()["authenticator"] = authenticator.clone();

            let native = import_airbyte(source, "example", None).expect("import should succeed");
            assert_eq!(
                native["streams"][0]["auth"],
                json!({
                    "type": "session_token",
                    "login": {
                        "base_url": "https://api.example.com", "path": "/login", "method": "POST",
                        "body": {"user": "{{ config.user }}"},
                        "auth": {"type": "basic", "username": "{{ config.user }}", "password": "{{ config.password }}"}
                    },
                    "session_token_path": ["token"],
                    "expiration_duration": "PT1H",
                    "inject": native_inject
                })
            );
            let lowered = lower(&native).expect("lower should succeed");
            assert_eq!(
                lowered.pointer(requester).unwrap()["authenticator"],
                authenticator
            );
        }
    }

    #[test]
    fn round_trips_custom_authenticator_as_raw() {
        let requester = "/streams/0/retriever/requester";
        let authenticator = json!({
            "type": "CustomAuthenticator",
            "class_name": "source_example.auth.ExampleAuthenticator",
            "client_id": "example-client"
        });
        let mut source = users_source();
        source.pointer_mut(requester).unwrap()["authenticator"] = authenticator.clone();
        let native = import_airbyte(source, "example", None).expect("import should succeed");
        assert_eq!(
            native["streams"][0]["auth"],
            json!({"type": "custom", "raw": authenticator})
        );
        let lowered = lower(&native).expect("lower should succeed");
        assert_eq!(
            lowered.pointer(requester).unwrap()["authenticator"],
            authenticator
        );
    }

    #[test]
    fn round_trips_api_key_authenticator_with_top_level_header() {
        let mut source = users_source();
        source["streams"][0]["retriever"]["requester"]["authenticator"] = json!({
            "type": "ApiKeyAuthenticator",
            "header": "X-Api-Key",
            "api_token": "{{ config.api_key }}"
        });
        let original = manifest::resolve(&source).expect("source should resolve");

        let native = import_airbyte(source, "example", None).expect("import should succeed");
        assert_eq!(
            native["streams"][0]["auth"],
            json!({"type": "api_key", "header": "X-Api-Key", "token": "{{ config.api_key }}"})
        );

        let lowered = lower(&native).expect("lower should succeed");
        let resolved = manifest::resolve(&lowered).expect("lowered source should resolve");
        assert_eq!(resolved["streams"], original["streams"]);
    }

    #[test]
    fn round_trips_api_key_authenticator_with_body_injection() {
        let requester = "/streams/0/retriever/requester";
        let destination = "body_json";
        let authenticator = json!({
            "type": "ApiKeyAuthenticator",
            "api_token": "{{ config.api_key }}",
            "inject_into": {
                "type": "RequestOption",
                "inject_into": destination,
                "field_name": "api_key"
            }
        });
        let mut source = users_source();
        let source_requester = source.pointer_mut(requester).unwrap();
        source_requester["http_method"] = json!("POST");
        source_requester["authenticator"] = authenticator.clone();

        let native = import_airbyte(source, "example", None).expect("import should succeed");
        assert_eq!(
            native["streams"][0]["auth"],
            json!({"type": "api_key", "token": "{{ config.api_key }}", (destination): "api_key"})
        );

        let lowered = lower(&native).expect("lower should succeed");
        assert_eq!(
            lowered.pointer(requester).unwrap()["authenticator"],
            authenticator
        );
    }

    /// The resolved definition of every stream of `source`, as the checkpoint identity hashes it.
    fn identities(source: &Value) -> Vec<Value> {
        source["streams"]
            .as_array()
            .unwrap()
            .iter()
            .map(|stream| crate::source_identity::stream_resolved_definition(source, stream))
            .collect()
    }

    /// Import `source`, lower the result, and require every stream to keep the definition its
    /// checkpoints were identified by.
    fn assert_identity_survives(source: Value) {
        let mut original = source.clone();
        manifest::infer_root_type(&mut original);
        let original = manifest::resolve(&original).expect("the original resolves");
        let native = import_airbyte(source, "example", None).expect("import should succeed");
        let lowered = manifest::resolve(&lower(&native).expect("lower should succeed"))
            .expect("the lowered graph resolves");
        assert_eq!(identities(&original), identities(&lowered));
    }

    #[test]
    fn round_trips_basic_auth_without_password() {
        let requester = "/streams/0/retriever/requester";
        let authenticator = json!({
            "type": "BasicHttpAuthenticator",
            "username": "{{ config.username }}"
        });
        let mut null_password_authenticator = authenticator.clone();
        null_password_authenticator["password"] = Value::Null;

        for (input, native_auth) in [
            (
                authenticator.clone(),
                json!({"type": "basic", "username": "{{ config.username }}"}),
            ),
            (
                null_password_authenticator,
                json!({"type": "basic", "username": "{{ config.username }}", "password": null}),
            ),
        ] {
            let mut source = users_source();
            source.pointer_mut(requester).unwrap()["authenticator"] = input.clone();

            let native =
                import_airbyte(source.clone(), "example", None).expect("import should succeed");
            assert_eq!(native["streams"][0]["auth"], native_auth);

            // An explicit null stays: the stream's checkpoints were identified with it.
            let lowered = lower(&native).expect("lower should succeed");
            assert_eq!(lowered.pointer(requester).unwrap()["authenticator"], input);
            assert_identity_survives(source);
        }
    }

    #[test]
    fn an_explicit_get_on_a_url_path_file_keeps_the_stream_identity() {
        for fixture in ["raw-files", "partition-retry"] {
            let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures")
                .join(fixture)
                .join("manifests/memos/manifest.yaml");
            let source = crate::read_document_value(&path, "source").expect("the fixture reads");
            assert!(
                source
                    .pointer("/streams/0/file_uploader/requester/http_method")
                    .is_some_and(|method| method == "GET"),
                "{fixture} names GET"
            );
            let native =
                import_airbyte(source.clone(), "example", None).expect("import should succeed");
            let landed = native["streams"]
                .as_array()
                .unwrap()
                .iter()
                .find(|stream| stream.get("files").is_some())
                .expect("a stream lands files");
            assert_eq!(landed["files"]["method"], "GET");
            assert_identity_survives(source);
        }
    }

    #[test]
    fn round_trips_substream_partition_router() {
        let router_path = "/streams/1/retriever/partition_router";
        for (option, native_resolve) in [
            (
                Some(
                    json!({"type": "RequestOption", "inject_into": "request_parameter", "field_name": "owner"}),
                ),
                json!({"parent_stream": "users", "parent_key": "id", "param": "owner",
                       "partition_field": "user_id", "incremental_dependency": true,
                       "extra_fields": [["name"]]}),
            ),
            (
                Some(
                    json!({"type": "RequestOption", "inject_into": "header", "field_name": "user_id"}),
                ),
                json!({"parent_stream": "users", "parent_key": "id", "param": "user_id",
                       "inject_into": "header", "incremental_dependency": true,
                       "extra_fields": [["name"]]}),
            ),
            (
                None,
                json!({"parent_stream": "users", "parent_key": "id", "param": "user_id",
                       "inject_into": "path", "incremental_dependency": true,
                       "extra_fields": [["name"]]}),
            ),
        ] {
            let mut source = users_source();
            let mut child = source["streams"][0].clone();
            child["name"] = json!("members");
            let mut config = json!({
                "type": "ParentStreamConfig",
                "stream": {"$ref": "#/streams/0"},
                "parent_key": "id",
                "partition_field": "user_id",
                "incremental_dependency": true,
                "extra_fields": [["name"]]
            });
            if let Some(option) = option {
                config["request_option"] = option;
            }
            child["retriever"]["partition_router"] = json!({
                "type": "SubstreamPartitionRouter",
                "parent_stream_configs": [config]
            });
            source["streams"].as_array_mut().unwrap().push(child);
            let resolved = manifest::resolve(&source).expect("source should resolve");
            let router = resolved.pointer(router_path).unwrap();

            let native = import_airbyte(source, "example", None).expect("import should succeed");
            assert_eq!(
                native["streams"][1]["partitions"],
                json!({"resolve": native_resolve})
            );
            let lowered = lower(&native).expect("lower should succeed");
            let lowered = manifest::resolve(&lowered).expect("lowered graph should resolve");
            assert_eq!(lowered.pointer(router_path), Some(router));
        }
    }

    #[test]
    fn refuses_substream_shapes_the_native_form_cannot_hold() {
        let mut source = users_source();
        let mut child = source["streams"][0].clone();
        child["name"] = json!("members");
        child["retriever"]["partition_router"] = json!({
            "type": "SubstreamPartitionRouter",
            "parent_stream_configs": [
                {"type": "ParentStreamConfig", "stream": {"$ref": "#/streams/0"},
                 "parent_key": "id", "partition_field": "a"},
                {"type": "ParentStreamConfig", "stream": {"$ref": "#/streams/0"},
                 "parent_key": "id", "partition_field": "b"}
            ]
        });
        source["streams"].as_array_mut().unwrap().push(child);
        let error = import_airbyte(source, "example", None).unwrap_err();
        assert_eq!(
            error.0[0].path,
            "/streams/1/retriever/partition_router/parent_stream_configs"
        );
    }

    #[test]
    fn round_trips_list_partition_router_with_a_distinct_request_name() {
        let mut source = users_source();
        source["streams"][0]["retriever"]["partition_router"] = json!({
            "type": "ListPartitionRouter",
            "values": ["a", "b"],
            "cursor_field": "kind",
            "request_option": {"type": "RequestOption", "inject_into": "request_parameter", "field_name": "type"}
        });
        let native = import_airbyte(source, "example", None).expect("import should succeed");
        assert_eq!(
            native["streams"][0]["partitions"],
            json!({"values": ["a", "b"], "param": "type", "partition_field": "kind"})
        );
    }

    #[test]
    fn round_trips_api_budget() {
        let mut source = users_source();
        let budget = json!({
            "type": "HTTPAPIBudget",
            "policies": [
                {
                    "type": "FixedWindowCallRatePolicy",
                    "call_limit": 10,
                    "period": "PT1M",
                    "matchers": [{"type": "HttpRequestRegexMatcher", "method": "GET", "url_path_pattern": "/users.*", "weight": 2}]
                },
                {
                    "type": "MovingWindowCallRatePolicy",
                    "rates": [{"limit": 5, "interval": "PT1H"}],
                    "matchers": []
                },
                {"type": "UnlimitedCallRatePolicy", "matchers": []}
            ]
        });
        source["api_budget"] = budget.clone();

        let native = import_airbyte(source, "example", None).expect("import should succeed");
        assert_eq!(
            native["api_budget"],
            json!({"policies": [
                {"type": "fixed_window", "max_requests": 10, "window": "PT1M",
                 "matchers": [{"method": "GET", "path_pattern": "/users.*", "weight": 2}]},
                {"type": "moving_window", "rates": [{"limit": 5, "window": "PT1H"}]},
                {"type": "unlimited"}
            ]})
        );
        let lowered = lower(&native).expect("lower should succeed");
        assert_eq!(lowered["api_budget"], budget);
    }

    #[test]
    fn round_trips_concurrency_level() {
        let mut source = users_source();
        let concurrency = json!({
            "type": "ConcurrencyLevel",
            "default_concurrency": 2,
            "max_concurrency": 4
        });
        source["concurrency_level"] = concurrency.clone();

        let native = import_airbyte(source, "example", None).expect("import should succeed");
        assert_eq!(native["concurrency"], json!({"default": 2, "max": 4}));

        let lowered = lower(&native).expect("lower should succeed");
        assert_eq!(lowered["concurrency_level"], concurrency);
    }

    #[test]
    fn allows_top_level_definition_container() {
        let mut source = users_source();
        source["definition"] = json!({"name": "example"});

        let native = import_airbyte(source, "example", None).expect("import should succeed");
        assert_eq!(
            native["streams"][0]["schema"]["properties"]["id"]["type"],
            "string"
        );
    }

    #[test]
    fn round_trips_composite_error_handler() {
        let mut source = users_source();
        let requester = "/streams/0/retriever/requester";
        let handler = json!({
            "type": "CompositeErrorHandler",
            "error_handlers": [
                {"type": "DefaultErrorHandler", "max_retries": 2},
                {"type": "DefaultErrorHandler", "max_retries": 1, "response_filters": [
                    {"type": "HttpResponseFilter", "action": "IGNORE", "http_codes": [404]}
                ]}
            ]
        });
        source.pointer_mut(requester).unwrap()["error_handler"] = handler.clone();

        let native = import_airbyte(source, "example", None).expect("import should succeed");
        assert_eq!(
            native["streams"][0]["retry"],
            json!({"handlers": [
                {"max_attempts": 3},
                {"max_attempts": 2, "rules": [{"action": "ignore", "http_codes": [404]}]}
            ]})
        );

        let lowered = lower(&native).expect("lower should succeed");
        assert_eq!(
            lowered.pointer(requester).unwrap()["error_handler"],
            handler
        );
    }

    #[test]
    fn round_trips_oauth_authenticator_optional_fields() {
        let requester = "/streams/0/retriever/requester";
        let oauth = json!({
            "type": "OAuthAuthenticator",
            "grant_type": "client_credentials",
            "token_refresh_endpoint": "https://api.example.com/token",
            "client_id": "{{ config.client_id }}",
            "client_secret": "{{ config.client_secret }}",
            "refresh_request_body": {"audience": "https://api.example.com"},
            "access_token_name": "accessToken",
            "expires_in_name": "expiresIn",
            "token_expiry_date_format": "%Y-%m-%dT%H:%M:%SZ"
        });
        for (grant, kind) in [
            ("client_credentials", "oauth2_client_credentials"),
            ("refresh_token", "oauth2_refresh_token"),
        ] {
            let mut source = users_source();
            let mut auth = oauth.clone();
            auth["grant_type"] = json!(grant);
            if grant == "refresh_token" {
                auth["refresh_token"] = json!("{{ config.refresh_token }}");
            }
            source.pointer_mut(requester).unwrap()["authenticator"] = auth.clone();

            let native = import_airbyte(source, "example", None).expect("import should succeed");
            let native_auth = &native["streams"][0]["auth"];
            assert_eq!(native_auth["type"], kind);
            for field in [
                "refresh_request_body",
                "access_token_name",
                "expires_in_name",
                "token_expiry_date_format",
            ] {
                assert_eq!(native_auth[field], auth[field], "{field}");
            }

            let lowered = lower(&native).expect("lower should succeed");
            assert_eq!(lowered.pointer(requester).unwrap()["authenticator"], auth);
        }
    }

    #[test]
    fn round_trips_default_error_handler_with_backoff_and_response_filters() {
        let mut source = users_source();
        let requester = "/streams/0/retriever/requester";
        let handler = json!({
            "type": "DefaultErrorHandler",
            "max_retries": 2,
            "backoff_strategies": [
                {"type": "ConstantBackoffStrategy", "backoff_time_in_seconds": 1, "jitter_range_in_seconds": 0.5},
                {"type": "ExponentialBackoffStrategy", "factor": 2},
                {"type": "WaitTimeFromHeader", "header": "Retry-After", "regex": "(\\d+)", "max_waiting_time_in_seconds": 60},
                {"type": "WaitUntilTimeFromHeader", "header": "X-Reset", "min_wait": 1},
                {"type": "WaitTimeFromResponse", "wait_time_in_seconds": "{{ response.retry_in }}"}
            ],
            "response_filters": [
                {"type": "HttpResponseFilter", "action": "RETRY", "http_codes": [429]},
                {"type": "HttpResponseFilter", "action": "RATE_LIMITED", "error_message_contains": "slow down"},
                {"type": "HttpResponseFilter", "action": "FAIL", "failure_type": "config_error", "predicate": "{{ response.code == 401 }}"}
            ]
        });
        source.pointer_mut(requester).unwrap()["error_handler"] = handler.clone();

        let native = import_airbyte(source, "example", None).expect("import should succeed");
        assert_eq!(
            native["streams"][0]["retry"],
            json!({
                "max_attempts": 3,
                "backoff": [
                    {"constant": {"delay_seconds": 1, "jitter_seconds": 0.5}},
                    {"exponential": {"factor": 2}},
                    {"from_header": {"header": "Retry-After", "regex": "(\\d+)", "max_wait_seconds": 60}},
                    {"until_header": {"header": "X-Reset", "min_wait": 1}},
                    {"from_response": {"wait_seconds": "{{ response.retry_in }}"}}
                ],
                "rules": [
                    {"action": "retry", "http_codes": [429]},
                    {"action": "rate_limited", "error_message_contains": "slow down"},
                    {"action": "fail", "failure_type": "config_error", "predicate": "{{ response.code == 401 }}"}
                ]
            })
        );

        let lowered = lower(&native).expect("lower should succeed");
        assert_eq!(
            lowered.pointer(requester).unwrap()["error_handler"],
            handler
        );
    }

    #[test]
    fn refuses_error_handler_parts_the_native_form_cannot_hold() {
        for (handler, path) in [
            (
                json!({"type": "DefaultErrorHandler", "backoff_strategies": [{"type": "CustomBackoffStrategy", "class_name": "x.Y"}]}),
                "/backoff_strategies/0/type",
            ),
            (
                json!({"type": "DefaultErrorHandler", "response_filters": [{"type": "HttpResponseFilter", "http_codes": [429]}]}),
                "/response_filters/0/action",
            ),
            (
                json!({"type": "DefaultErrorHandler", "max_retries": "{{ config.retries }}"}),
                "/max_retries",
            ),
            (
                json!({"type": "CustomErrorHandler", "class_name": "x.Y"}),
                "/type",
            ),
        ] {
            let mut source = users_source();
            source["streams"][0]["retriever"]["requester"]["error_handler"] = handler;
            let error = import_airbyte(source, "example", None).unwrap_err();
            assert_eq!(
                error.0[0].path,
                format!("/streams/0/retriever/requester/error_handler{path}")
            );
        }
    }

    fn paginated(paginator: Value) -> Value {
        let mut source = users_source();
        source["streams"][0]["retriever"]["paginator"] = paginator;
        source
    }

    fn body_paginator() -> Value {
        json!({
            "type": "DefaultPaginator",
            "page_token_option": {
                "type": "RequestOption", "field_path": ["paging", "pageNumber"],
                "inject_into": "body_json"
            },
            "pagination_strategy": {
                "type": "PageIncrement", "page_size": 100, "start_from_page": 1,
                "inject_on_first_request": true
            },
            "page_size_option": {
                "type": "RequestOption", "field_path": ["paging", "pageSize"],
                "inject_into": "body_json"
            }
        })
    }

    #[test]
    fn converts_a_paginator_that_sets_a_path_of_the_body() {
        let source = paginated(body_paginator());
        let native = convert(&source, "example").expect("a path of body keys converts");
        assert_eq!(
            native["streams"][0]["pagination"],
            json!({
                "type": "page_number", "page_param": ["paging", "pageNumber"],
                "inject_into": "body_json", "page_size": 100, "start_page": 1,
                "inject_on_first_request": true,
                "limit_param": ["paging", "pageSize"], "limit_inject_into": "body_json"
            })
        );
        // The native manifest lowers to the paginator it came from.
        let lowered = lower(&native).expect("the native form is valid");
        assert_eq!(
            lowered["streams"][0]["retriever"]["paginator"],
            source["streams"][0]["retriever"]["paginator"]
        );

        // An offset and a cursor token convert the same way.
        for (strategy, kind, field) in [
            (
                json!({"type": "OffsetIncrement", "page_size": 10, "inject_on_first_request": true}),
                "offset",
                "offset_param",
            ),
            (
                json!({"type": "CursorPagination", "cursor_value": "{{ response.next }}"}),
                "cursor",
                "param",
            ),
        ] {
            let mut paginator = body_paginator();
            paginator["pagination_strategy"] = strategy;
            let native = convert(&paginated(paginator), "example").unwrap();
            let pagination = &native["streams"][0]["pagination"];
            assert_eq!(pagination["type"], kind);
            assert_eq!(pagination[field], json!(["paging", "pageNumber"]));
        }
    }

    #[test]
    fn never_writes_a_null_name_for_a_paginator_option() {
        // A name stays a name, whatever the other key holds beside a parameter.
        let mut paginator = body_paginator();
        paginator["page_token_option"] = json!({
            "type": "RequestOption", "field_name": "page", "field_path": ["records"],
            "inject_into": "request_parameter"
        });
        paginator["page_size_option"] = json!({
            "type": "RequestOption", "field_name": "size", "inject_into": "request_parameter"
        });
        let native = convert(&paginated(paginator), "example").unwrap();
        let pagination = &native["streams"][0]["pagination"];
        assert_eq!(pagination["page_param"], "page");
        assert_eq!(pagination["limit_param"], "size");
        assert!(pagination.get("limit_inject_into").is_none());

        // The page size goes where the option says.
        for place in ["header", "body_json"] {
            let mut paginator = body_paginator();
            paginator["page_token_option"] = json!({
                "type": "RequestOption", "field_name": "page", "inject_into": "request_parameter"
            });
            paginator["page_size_option"] = json!({
                "type": "RequestOption", "field_name": "size", "inject_into": place
            });
            let native = convert(&paginated(paginator), "example").unwrap();
            assert_eq!(native["streams"][0]["pagination"]["limit_param"], "size");
            assert_eq!(
                native["streams"][0]["pagination"]["limit_inject_into"],
                place
            );
        }
    }

    #[test]
    fn refuses_a_paginator_option_the_native_form_cannot_name() {
        let option = |inject_into: Value, extra: Value| {
            let mut option = json!({"type": "RequestOption", "inject_into": inject_into});
            for (key, value) in extra.as_object().unwrap() {
                option[key] = value.clone();
            }
            option
        };
        let token = "/streams/0/retriever/paginator/page_token_option";
        let size = "/streams/0/retriever/paginator/page_size_option";
        let cases = [
            // A path outside the body, a path that is not a list of names, or nothing at all.
            (
                "page_token_option",
                option(
                    json!("request_parameter"),
                    json!({"field_path": ["a", "b"]}),
                ),
                format!("{token}/field_path"),
            ),
            (
                "page_token_option",
                option(json!("header"), json!({"field_path": ["a"]})),
                format!("{token}/field_path"),
            ),
            (
                "page_token_option",
                option(json!("body_json"), json!({"field_path": "a.b"})),
                format!("{token}/field_path"),
            ),
            (
                "page_token_option",
                option(json!("body_json"), json!({"field_path": []})),
                format!("{token}/field_path"),
            ),
            (
                "page_token_option",
                option(json!("body_json"), json!({"field_path": ["a", ""]})),
                format!("{token}/field_path"),
            ),
            (
                "page_token_option",
                option(json!("body_json"), json!({"field_path": ["a", 1]})),
                format!("{token}/field_path"),
            ),
            (
                "page_token_option",
                option(
                    json!("body_json"),
                    json!({"field_path": ["a", "b", "c", "d", "e", "f", "g", "h", "i"]}),
                ),
                format!("{token}/field_path"),
            ),
            // A name and a path in one body field.
            (
                "page_token_option",
                option(
                    json!("body_json"),
                    json!({"field_name": "a", "field_path": ["b"]}),
                ),
                format!("{token}/field_path"),
            ),
            // A name that is not text, or no name.
            (
                "page_token_option",
                option(json!("request_parameter"), json!({"field_name": 7})),
                format!("{token}/field_name"),
            ),
            (
                "page_token_option",
                option(json!("request_parameter"), json!({})),
                token.to_owned(),
            ),
            // The same for the page size.
            (
                "page_size_option",
                option(json!("header"), json!({"field_path": ["a", "b"]})),
                format!("{size}/field_path"),
            ),
            (
                "page_size_option",
                option(json!("request_parameter"), json!({})),
                size.to_owned(),
            ),
            (
                "page_size_option",
                option(json!("body_data"), json!({"field_name": "size"})),
                format!("{size}/inject_into"),
            ),
        ];
        for (key, bad, path) in cases {
            let mut paginator = body_paginator();
            if key == "page_size_option" {
                paginator["page_token_option"] = json!({
                    "type": "RequestOption", "field_name": "page",
                    "inject_into": "request_parameter"
                });
            }
            paginator[key] = bad.clone();
            let error = convert(&paginated(paginator), "example").expect_err(&format!("{bad}"));
            assert_eq!(error.code, "RNL-IMPORT-UNSUPPORTED", "{bad}");
            assert_eq!(error.path, path, "{bad}");
        }

        // Every strategy that reads the token option refuses to leave it out.
        for strategy in [
            json!({"type": "OffsetIncrement", "page_size": 10}),
            json!({"type": "PageIncrement", "page_size": 10}),
            json!({"type": "CursorPagination", "cursor_value": "{{ response.next }}"}),
        ] {
            let mut paginator = body_paginator();
            paginator["pagination_strategy"] = strategy.clone();
            paginator
                .as_object_mut()
                .unwrap()
                .remove("page_token_option");
            let error =
                convert(&paginated(paginator), "example").expect_err(&format!("{strategy}"));
            assert_eq!(error.code, "RNL-IMPORT-UNSUPPORTED");
            assert_eq!(error.path, token);
        }
    }

    #[test]
    fn leaves_out_an_empty_list_of_rate_limit_statuses() {
        let mut source = users_source();
        source["api_budget"] = json!({
            "type": "HTTPAPIBudget",
            "policies": [{"type": "UnlimitedCallRatePolicy", "matchers": []}],
            "status_codes_for_ratelimit_hit": []
        });
        let native = convert(&source, "example").expect("an empty list converts");
        assert!(native["api_budget"].get("rate_limit_statuses").is_none());
        lower(&native).expect("the native form is valid without the list");

        source["api_budget"]["status_codes_for_ratelimit_hit"] = json!([429, 503]);
        let native = convert(&source, "example").unwrap();
        assert_eq!(
            native["api_budget"]["rate_limit_statuses"],
            json!([429, 503])
        );
    }

    /// The native pagination an Airbyte paginator converts to, and the paginator the native form
    /// lowers back to.
    fn round_trip(paginator: &Value, body: Option<Value>) -> (Value, Value, Value) {
        let mut source = paginated(paginator.clone());
        if let Some(body) = body {
            source["streams"][0]["retriever"]["requester"]["request_body_json"] = body;
            source["streams"][0]["retriever"]["requester"]["http_method"] = json!("POST");
        }
        let native = convert(&source, "example").expect("the shape converts");
        let lowered = lower(&native).expect("the native form is valid");
        (
            native["streams"][0]["pagination"].clone(),
            lowered["streams"][0]["retriever"]["paginator"].clone(),
            lowered["streams"][0]["retriever"]["requester"]["request_body_json"].clone(),
        )
    }

    #[test]
    fn shape_page_increment_with_paths_for_the_page_and_the_size_in_a_body_with_other_keys() {
        let body = json!({"filter": {"status": "open"}, "paging": {"sortOrder": "asc"}});
        let paginator = body_paginator();
        let (native, lowered, lowered_body) = round_trip(&paginator, Some(body.clone()));
        assert_eq!(native["page_param"], json!(["paging", "pageNumber"]));
        assert_eq!(native["limit_param"], json!(["paging", "pageSize"]));
        assert_eq!(native["limit_inject_into"], "body_json");
        assert_eq!(lowered, paginator);
        // The body keeps its keys; the engine sets the paths inside it.
        assert_eq!(lowered_body, body);
    }

    #[test]
    fn shape_page_increment_with_a_path_and_the_page_size_only_in_the_strategy() {
        let mut paginator = body_paginator();
        paginator
            .as_object_mut()
            .unwrap()
            .remove("page_size_option");
        let (native, lowered, _) = round_trip(&paginator, Some(json!({"filter": "open"})));
        assert_eq!(native["page_param"], json!(["paging", "pageNumber"]));
        assert_eq!(native["page_size"], 100);
        assert!(native.get("limit_param").is_none());
        assert!(native.get("limit_inject_into").is_none());
        assert_eq!(lowered, paginator);
    }

    #[test]
    fn shape_cursor_with_a_path_for_the_token_and_for_the_page_size_in_the_body() {
        let paginator = json!({
            "type": "DefaultPaginator",
            "page_token_option": {
                "type": "RequestOption", "field_path": ["paging", "after"],
                "inject_into": "body_json"
            },
            "pagination_strategy": {
                "type": "CursorPagination", "cursor_value": "{{ response.cursor }}",
                "page_size": 50
            },
            "page_size_option": {
                "type": "RequestOption", "field_path": ["paging", "pageSize"],
                "inject_into": "body_json"
            }
        });
        let (native, lowered, _) = round_trip(&paginator, Some(json!({"filter": "open"})));
        assert_eq!(
            native,
            json!({
                "type": "cursor", "param": ["paging", "after"], "inject_into": "body_json",
                "expression": "{{ response.cursor }}", "page_size": 50,
                "limit_param": ["paging", "pageSize"], "limit_inject_into": "body_json"
            })
        );
        assert_eq!(lowered, paginator);
    }

    #[test]
    fn shapes_that_use_names_or_the_next_url_still_convert() {
        let next_url = json!({
            "type": "DefaultPaginator",
            "page_token_option": {"type": "RequestPath"},
            "pagination_strategy": {"type": "CursorPagination", "cursor_value": "{{ response.next }}"}
        });
        let mut next_url_sized = next_url.clone();
        next_url_sized["pagination_strategy"]["page_size"] = json!(100);
        next_url_sized["page_size_option"] = json!({
            "type": "RequestOption", "field_name": "limit", "inject_into": "request_parameter"
        });
        let cursor_names = json!({
            "type": "DefaultPaginator",
            "page_token_option": {
                "type": "RequestOption", "field_name": "cursor", "inject_into": "request_parameter"
            },
            "pagination_strategy": {
                "type": "CursorPagination", "cursor_value": "{{ response.next }}", "page_size": 25
            },
            "page_size_option": {
                "type": "RequestOption", "field_name": "limit", "inject_into": "request_parameter"
            }
        });
        let page_names = json!({
            "type": "DefaultPaginator",
            "page_token_option": {
                "type": "RequestOption", "field_name": "page", "inject_into": "request_parameter"
            },
            "pagination_strategy": {"type": "PageIncrement", "page_size": 25, "start_from_page": 1},
            "page_size_option": {
                "type": "RequestOption", "field_name": "per_page", "inject_into": "request_parameter"
            }
        });
        for paginator in [next_url, next_url_sized, cursor_names, page_names] {
            let (native, lowered, _) = round_trip(&paginator, None);
            for key in ["page_param", "offset_param", "param", "limit_param"] {
                assert!(native.get(key).is_none_or(|name| !name.is_null()), "{key}");
            }
            assert_eq!(lowered, paginator, "{paginator}");
        }
        // A stream with no paginator keeps none, and an explicit NoPagination stays explicit.
        let native = convert(&users_source(), "example").unwrap();
        assert!(native["streams"][0].get("pagination").is_none());
        let native = convert(&paginated(json!({"type": "NoPagination"})), "example").unwrap();
        assert_eq!(
            native["streams"][0]["pagination"],
            json!({"type": "none", "explicit": true})
        );
    }

    #[test]
    fn refuses_a_rate_limit_that_is_not_an_integer() {
        let policies = |policy: Value| {
            let mut source = users_source();
            source["api_budget"] = json!({"type": "HTTPAPIBudget", "policies": [policy]});
            source
        };
        let error = convert(
            &policies(json!({
                "type": "MovingWindowCallRatePolicy",
                "rates": [
                    {"limit": 5, "interval": "PT1H"},
                    {"limit": "{{ config.get('requests_per_minute', 300) }}", "interval": "PT1M"}
                ],
                "matchers": []
            })),
            "example",
        )
        .expect_err("a template is not an integer");
        assert_eq!(error.code, "RNL-IMPORT-UNSUPPORTED");
        assert_eq!(error.path, "/api_budget/policies/0/rates/1/limit");
        assert!(error.message.contains("integer"));

        let error = convert(
            &policies(json!({
                "type": "FixedWindowCallRatePolicy", "call_limit": "{{ config.limit }}",
                "period": "PT1M", "matchers": []
            })),
            "example",
        )
        .expect_err("a template is not an integer");
        assert_eq!(error.code, "RNL-IMPORT-UNSUPPORTED");
        assert_eq!(error.path, "/api_budget/policies/0/call_limit");
    }
}
