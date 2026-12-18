//! Compilation of asynchronous retrievers and state-delegating stream branches.
use super::compile::{compile_with_declarations, fields, fields_of};
use super::plan::{AsyncRetrieverPlan, RetentionPeriod};
use super::{DestinationConfig, ExecutionError, Result, Stream};
use crate::digest::{canonical_sha256_hex, sha256_hex};
use crate::mapping::Mapper;
use serde_json::Value;
use std::collections::BTreeSet;

pub(super) fn canonical_config_digest(value: &Value) -> Result<String> {
    canonical_sha256_hex(value).map_err(|_| ExecutionError::Configuration)
}

/// Not [`crate::time::parse_iso_duration`]: this rule takes one designator, with an integer cap.
pub(super) fn retention_period(value: &Value) -> Result<RetentionPeriod> {
    let value = value.as_str().ok_or(ExecutionError::Configuration)?;
    if value.contains(['{', '}']) {
        return Err(ExecutionError::Unsupported);
    }
    let fixed = |digits: &str, unit: &str| -> Result<RetentionPeriod> {
        let amount = digits
            .parse::<u32>()
            .ok()
            .filter(|amount| *amount > 0 && *amount <= 36_500)
            .ok_or(ExecutionError::Configuration)?;
        let duration = match unit {
            "D" => chrono::Duration::days(i64::from(amount)),
            "W" => chrono::Duration::weeks(i64::from(amount)),
            "S" => chrono::Duration::seconds(i64::from(amount)),
            "M" => chrono::Duration::minutes(i64::from(amount)),
            "H" => chrono::Duration::hours(i64::from(amount)),
            _ => return Err(ExecutionError::Unsupported),
        };
        Ok(RetentionPeriod::Fixed(duration))
    };
    if let Some(digits) = value.strip_prefix('P').and_then(|s| s.strip_suffix('D')) {
        return fixed(digits, "D");
    }
    if let Some(digits) = value.strip_prefix('P').and_then(|s| s.strip_suffix('W')) {
        return fixed(digits, "W");
    }
    if let Some(digits) = value.strip_prefix('P').and_then(|s| s.strip_suffix('M')) {
        let months = digits
            .parse::<u32>()
            .ok()
            .filter(|amount| *amount > 0 && *amount <= 1_200)
            .ok_or(ExecutionError::Configuration)?;
        return Ok(RetentionPeriod::Months(months));
    }
    if let Some(digits) = value.strip_prefix('P').and_then(|s| s.strip_suffix('Y')) {
        let years = digits
            .parse::<u32>()
            .ok()
            .filter(|amount| *amount > 0 && *amount <= 100)
            .ok_or(ExecutionError::Configuration)?;
        return Ok(RetentionPeriod::Years(years));
    }
    if let Some(duration) = value.strip_prefix("PT") {
        for unit in ["S", "M", "H"] {
            if let Some(digits) = duration.strip_suffix(unit) {
                return fixed(digits, unit);
            }
        }
    }
    Err(ExecutionError::Unsupported)
}

const ASYNC_JOB_ID_CONFIG: &str = "__runnel_async_job_id";
const ASYNC_DOWNLOAD_TARGET_CONFIG: &str = "__runnel_async_download_target";
const ASYNC_POLLING_RESPONSE_CONFIG_PREFIX: &str = "__runnel_async_polling_response_";

pub(super) fn polling_response_config_key(path: &[String]) -> Result<String> {
    let bytes = serde_json::to_vec(path).map_err(|_| ExecutionError::Configuration)?;
    Ok(format!(
        "{ASYNC_POLLING_RESPONSE_CONFIG_PREFIX}{}",
        sha256_hex(bytes)
    ))
}

fn dpath(value: &Value) -> Result<Vec<String>> {
    if value.get("type").and_then(Value::as_str) != Some("DpathExtractor") {
        return Err(ExecutionError::Unsupported);
    }
    // narrower than the registry list of DpathExtractor: the async dpath helper omits `record_expander`.
    fields(value, &["field_path"])?;
    value["field_path"]
        .as_array()
        .ok_or(ExecutionError::Configuration)?
        .iter()
        .map(|part| {
            part.as_str()
                .filter(|part| !part.is_empty() && !part.contains(['{', '}', '*']))
                .map(str::to_owned)
                .ok_or(ExecutionError::Unsupported)
        })
        .collect()
}

fn async_reference_path(expression: &str, root: &str) -> Option<Vec<String>> {
    let mut rest = expression.trim().strip_prefix(root)?.trim_start();
    let mut path = Vec::new();
    while !rest.is_empty() {
        if let Some(tail) = rest.strip_prefix('.') {
            let end = tail.find(['.', '[']).unwrap_or(tail.len());
            let field = &tail[..end];
            if field.is_empty()
                || !field
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            {
                return None;
            }
            path.push(field.to_owned());
            rest = &tail[end..];
        } else {
            let tail = rest.strip_prefix('[')?;
            let (key, tail) = tail.split_once(']')?;
            let key = key.trim().trim_matches(['"', '\'']);
            if key.is_empty() || key.chars().any(char::is_control) {
                return None;
            }
            path.push(key.to_owned());
            rest = tail;
        }
        if path.len() > 8 {
            return None;
        }
    }
    (!path.is_empty()).then_some(path)
}

/// A template as the source audit reads it: each async reference (`creation_response[...]`,
/// `polling_response[...]`, `download_target`) becomes a harmless literal, so the audit
/// parses the rest of the text. The compiler decides where such a reference may stand; the
/// audit only needs the text to be parseable.
pub(crate) fn async_audit_view(text: &str) -> std::borrow::Cow<'_, str> {
    if !text.contains("creation_response")
        && !text.contains("polling_response")
        && !text.contains("download_target")
    {
        return std::borrow::Cow::Borrowed(text);
    }
    let mut output = String::new();
    let mut rest = text;
    while let Some((prefix, after)) = rest.split_once("{{") {
        output.push_str(prefix);
        let Some((expression, tail)) = after.split_once("}}") else {
            output.push_str("{{");
            output.push_str(after);
            return std::borrow::Cow::Owned(output);
        };
        let trimmed = expression.trim();
        if async_reference_path(trimmed, "creation_response").is_some()
            || async_reference_path(trimmed, "polling_response").is_some()
            || trimmed == "download_target"
        {
            output.push_str("{{ 'async' }}");
        } else {
            output.push_str("{{");
            output.push_str(expression);
            output.push_str("}}");
        }
        rest = tail;
    }
    output.push_str(rest);
    std::borrow::Cow::Owned(output)
}

/// Whether the whole text is the `{{ download_target }}` reference.
pub(crate) fn is_download_target(text: &str) -> bool {
    text.trim()
        .strip_prefix("{{")
        .and_then(|rest| rest.strip_suffix("}}"))
        .is_some_and(|expression| expression.trim() == "download_target")
}

/// Replaces each `{{ creation_response.request.headers['X'] }}` (also spelled through
/// `stream_slice.extra_fields`) in `value` with what the creation requester declares for `X`.
fn inline_creation_request_headers(value: &mut Value, headers: &serde_json::Map<String, Value>) {
    match value {
        Value::Object(fields) => fields
            .values_mut()
            .for_each(|child| inline_creation_request_headers(child, headers)),
        Value::Array(items) => items
            .iter_mut()
            .for_each(|child| inline_creation_request_headers(child, headers)),
        Value::String(text) if text.contains("request.headers") => {
            let mut output = String::new();
            let mut rest = text.as_str();
            while let Some((prefix, after)) = rest.split_once("{{") {
                output.push_str(prefix);
                let Some((expression, tail)) = after.split_once("}}") else {
                    output.push_str("{{");
                    rest = after;
                    break;
                };
                match creation_header_name(expression.trim())
                    .and_then(|name| headers.get(name.as_str()).and_then(Value::as_str))
                {
                    Some(header) => output.push_str(header),
                    None => {
                        output.push_str("{{");
                        output.push_str(expression);
                        output.push_str("}}");
                    }
                }
                rest = tail;
            }
            output.push_str(rest);
            *text = output;
        }
        _ => {}
    }
}

/// `X` of `creation_response.request.headers['X']` (or the `stream_slice.extra_fields` spelling).
fn creation_header_name(expression: &str) -> Option<String> {
    let rest = [
        "stream_slice.extra_fields['creation_response']",
        "stream_slice.extra_fields[\"creation_response\"]",
        "stream_slice.extra_fields.creation_response",
        "creation_response",
    ]
    .into_iter()
    .find_map(|root| expression.strip_prefix(root))?;
    let rest = rest.strip_prefix(".request.headers[")?.strip_suffix(']')?;
    let name = rest.trim().trim_matches(['\'', '"']);
    (!name.is_empty() && !name.contains(['\'', '"', '[', ']'])).then(|| name.to_owned())
}

/// Replace only supported async response references with reserved, in-memory
/// config slots. The job ID itself is the only create response value persisted.
fn rewrite_async_templates(
    value: &mut Value,
    allow_creation: bool,
    allow_download_target: bool,
    allow_polling_response: bool,
    creation_path: &mut Option<Vec<String>>,
    polling_paths: &mut BTreeSet<Vec<String>>,
) -> Result<()> {
    match value {
        Value::String(text) => {
            let mut output = String::new();
            let mut rest = text.as_str();
            while let Some((prefix, after)) = rest.split_once("{{") {
                output.push_str(prefix);
                let (original_expression, tail) =
                    after.split_once("}}").ok_or(ExecutionError::Unsupported)?;
                let expression = original_expression.trim();
                // The slice also carries the responses under `extra_fields`
                // (`stream_slice.extra_fields.polling_response.data.id`, one provider).
                let expression = ["creation_response", "polling_response"]
                    .into_iter()
                    .find_map(|root| {
                        expression
                            .strip_prefix(&format!("stream_slice.extra_fields.{root}"))
                            .map(|rest| format!("{root}{rest}"))
                    })
                    .unwrap_or_else(|| expression.to_owned());
                let expression = expression.as_str();
                if let Some(path) = async_reference_path(expression, "creation_response") {
                    if !allow_creation {
                        return Err(ExecutionError::Unsupported);
                    }
                    if creation_path
                        .as_ref()
                        .is_some_and(|existing| existing != &path)
                    {
                        return Err(ExecutionError::Unsupported);
                    }
                    *creation_path = Some(path);
                    output.push_str("{{ config['__runnel_async_job_id'] }}");
                } else if let Some(path) = async_reference_path(expression, "polling_response") {
                    if !allow_polling_response {
                        return Err(ExecutionError::Unsupported);
                    }
                    let config_key = polling_response_config_key(&path)?;
                    polling_paths.insert(path);
                    output.push_str("{{ config['");
                    output.push_str(&config_key);
                    output.push_str("'] }}");
                } else if expression == "download_target" && allow_download_target {
                    output.push_str("{{ config['__runnel_async_download_target'] }}");
                } else if expression.contains("creation_response")
                    || expression.contains("polling_response")
                    || expression.contains("download_target")
                {
                    return Err(ExecutionError::Unsupported);
                } else {
                    output.push_str("{{");
                    // Keep unaffected declarations identical to their enclosing plan's.
                    // Formatting a config expression here would split its token cache key.
                    output.push_str(original_expression);
                    output.push_str("}}");
                }
                rest = tail;
            }
            output.push_str(rest);
            if output.len() > 16_384 {
                return Err(ExecutionError::Budget);
            }
            *text = output;
        }
        Value::Array(values) => {
            for value in values {
                rewrite_async_templates(
                    value,
                    allow_creation,
                    allow_download_target,
                    allow_polling_response,
                    creation_path,
                    polling_paths,
                )?;
            }
        }
        Value::Object(values) => {
            for value in values.values_mut() {
                rewrite_async_templates(
                    value,
                    allow_creation,
                    allow_download_target,
                    allow_polling_response,
                    creation_path,
                    polling_paths,
                )?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn compile_aux_requester(
    source: &Value,
    pipeline: &Value,
    declaration: &Value,
    requester: &Value,
    polling_paths: &BTreeSet<Vec<String>>,
    retriever_extras: Option<&Value>,
    token_declarations: &mut Vec<Value>,
) -> Result<Stream> {
    // Build a minimal private source holding only the single auxiliary stream so
    // large manifests (definitions, schemas, sibling streams, spec) are never cloned.
    let mut auxiliary_declaration = serde_json::json!({
        "type":"DeclarativeStream",
        "name":declaration["name"],
        "retriever":{
            "requester":requester,
            "record_selector":{"extractor":{"type":"DpathExtractor","field_path":[]}}
        }
    });
    if let Some(namespace) = declaration.get("namespace") {
        auxiliary_declaration["namespace"] = namespace.clone();
    }
    // The download requester's own retriever parts: its paginator, extractor and decoder.
    if let Some(extras) = retriever_extras.and_then(Value::as_object) {
        for (name, part) in extras {
            if name == "extractor" {
                auxiliary_declaration["retriever"]["record_selector"]["extractor"] = part.clone();
            } else {
                auxiliary_declaration["retriever"][name] = part.clone();
            }
        }
    }
    // The job's own partition (`stream_partition['profileId']` in a polling header) is real when
    // the requester runs; here only its field names are needed so the templates can be proved.
    if let Some(router) = placeholder_partition_router(declaration) {
        auxiliary_declaration["retriever"]["partition_router"] = router;
    }
    // And its cursor, whose window (`stream_interval.start_time`) the same templates read.
    if let Some(cursor) = declaration.get("incremental_sync") {
        let mut cursor = cursor.clone();
        // The window options belong to the stream's own requests, not to the job's.
        if let Some(fields) = cursor.as_object_mut() {
            fields.remove("start_time_option");
            fields.remove("end_time_option");
        }
        auxiliary_declaration["incremental_sync"] = cursor;
    }
    let mut source_map = serde_json::Map::new();
    if let Some(kind) = source.get("type") {
        source_map.insert("type".into(), kind.clone());
    }
    if let Some(version) = source.get("version") {
        source_map.insert("version".into(), version.clone());
    }
    source_map.insert(
        "check".into(),
        serde_json::json!({
            "type": "CheckStream",
            "stream_names": [declaration["name"]],
        }),
    );
    source_map.insert("streams".into(), Value::Array(vec![auxiliary_declaration]));
    let auxiliary_source = Value::Object(source_map);

    let mut pipeline_map = serde_json::Map::new();
    if let Some(fields) = pipeline.as_object() {
        for (key, value) in fields {
            if key != "streams" && key != "config" {
                pipeline_map.insert(key.clone(), value.clone());
            }
        }
    }
    let mut config_map = pipeline
        .get("config")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    config_map.insert(
        ASYNC_JOB_ID_CONFIG.into(),
        Value::String("job-placeholder".into()),
    );
    config_map.insert(
        ASYNC_DOWNLOAD_TARGET_CONFIG.into(),
        Value::String("https://example.invalid/".into()),
    );
    for path in polling_paths {
        let key = polling_response_config_key(path)?;
        config_map.insert(key, Value::String("target-placeholder".into()));
    }
    pipeline_map.insert("config".into(), Value::Object(config_map));
    let mut selection = serde_json::json!({
        "name":declaration["name"],
        "sync_mode":"full_refresh"
    });
    if let Some(namespace) = declaration.get("namespace") {
        selection["namespace"] = namespace.clone();
    }
    pipeline_map.insert("streams".into(), Value::Array(vec![selection]));
    let auxiliary_pipeline = Value::Object(pipeline_map);
    let mut plan = compile_with_declarations(
        &auxiliary_source,
        &auxiliary_pipeline,
        None,
        None,
        &mut None,
        token_declarations,
        super::compile::StreamCompilation::default(),
    )?;
    if plan.streams.len() != 1 {
        return Err(ExecutionError::Configuration);
    }
    let stream = plan.streams.take(0).ok_or(ExecutionError::Configuration)?;
    // A job's requests carry the token of their requester, sent without `Runner::authorize`: a
    // request signer has no path there, so it is refused rather than sent unsigned.
    if matches!(
        stream.auth,
        Some(
            super::auth::Authenticator::Sigv4(_)
                | super::auth::Authenticator::Hmac(_)
                | super::auth::Authenticator::TokenPool(_)
        )
    ) {
        return Err(ExecutionError::Unsupported);
    }
    Ok(stream)
}

/// A router with one placeholder value for each field the stream's own routers put in a slice.
fn placeholder_partition_router(declaration: &Value) -> Option<Value> {
    let router = declaration.pointer("/retriever/partition_router")?;
    let routers: Vec<&Value> = match router {
        Value::Array(routers) => routers.iter().collect(),
        other => vec![other],
    };
    let mut fields: Vec<String> = Vec::new();
    for router in routers {
        if let Some(field) = router.get("cursor_field").and_then(Value::as_str) {
            fields.push(field.to_owned());
        }
        for parent in router
            .get("parent_stream_configs")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            if let Some(field) = parent.get("partition_field").and_then(Value::as_str) {
                fields.push(field.to_owned());
            }
        }
    }
    fields.sort();
    fields.dedup();
    let routers: Vec<Value> = fields
        .into_iter()
        .map(|field| {
            serde_json::json!({
                "type":"ListPartitionRouter",
                "values":["placeholder"],
                "cursor_field":field
            })
        })
        .collect();
    match routers.len() {
        0 => None,
        1 => routers.into_iter().next(),
        _ => Some(Value::Array(routers)),
    }
}

/// What a `download_paginator` needs of the download. The first page is read inside the job's
/// download step and the others by the window, each page going to the sink before the next is
/// asked for as the stream's own page (its records under a fixed path), so the download must be
/// one plain JSON document per page whose records sit at that path: the retriever extras for the download
/// requester (its paginator, extractor and decoder) and that path.
#[allow(clippy::type_complexity)]
fn compile_paged_download(definition: &Value) -> Result<(Option<Value>, Option<Vec<String>>)> {
    let Some(paginator) = definition
        .get("download_paginator")
        .filter(|paginator| paginator.get("type").and_then(Value::as_str) != Some("NoPagination"))
    else {
        return Ok((None, None));
    };
    if paginator.get("type").and_then(Value::as_str) != Some("DefaultPaginator") {
        return Err(ExecutionError::Unsupported);
    }
    let decoder_is_json = match definition.get("download_decoder") {
        None => true,
        Some(decoder) => decoder.get("type").and_then(Value::as_str) == Some("JsonDecoder"),
    };
    let extractor = match definition
        .get("download_extractor")
        .filter(|e| !e.is_null())
    {
        None => serde_json::json!({"type":"DpathExtractor","field_path":[]}),
        Some(extractor) => extractor.clone(),
    };
    if !decoder_is_json
        || extractor.get("type").and_then(Value::as_str) != Some("DpathExtractor")
        || extractor
            .get("record_expander")
            .is_some_and(|e| !e.is_null())
    {
        return Err(ExecutionError::Unsupported);
    }
    // Joining the pages writes each record under this path as an object key.
    let path = fields_path(&extractor)?;
    let extras = serde_json::json!({
        "paginator":paginator,
        "extractor":extractor,
        "decoder":{"type":"JsonDecoder"}
    });
    Ok((Some(extras), Some(path)))
}

/// The `field_path` of a plain `DpathExtractor`: object keys only, no wildcard, no template.
fn fields_path(extractor: &Value) -> Result<Vec<String>> {
    let parts = extractor
        .get("field_path")
        .and_then(Value::as_array)
        .ok_or(ExecutionError::Configuration)?;
    parts
        .iter()
        .map(|part| {
            part.as_str()
                .filter(|part| {
                    !part.is_empty()
                        && !part.contains(['{', '}', '*'])
                        && part.parse::<usize>().is_err()
                })
                .map(str::to_owned)
                .ok_or(ExecutionError::Unsupported)
        })
        .collect()
}

/// Whether the download requester builds its own URL from an id, instead of being sent to a URL
/// the provider names. The id is the download target or the `creation_response`'s id: a job's
/// results live at `{url_base}/jobs/{{ download_target }}/results`. A requester with a `url`
/// keeps its older meaning: the target is a whole URL, held to the origin the `url` names. Here
/// the id stands in the `path` only, past the `url_base` that fixes the host, so it can never
/// change where the request goes.
fn composes_download_url(requester: &Value) -> bool {
    let text = |name: &str| requester.get(name).and_then(Value::as_str);
    let names_id =
        |text: &str| text.contains("download_target") || text.contains("creation_response");
    requester.get("url").is_none()
        && text("url_base").is_some_and(|base| !base.is_empty() && !names_id(base))
        && text("path").is_some_and(|path| !is_download_target(path) && names_id(path))
}

pub(super) fn compile_async_retriever(
    definition: &Value,
    source: &Value,
    pipeline: &Value,
    declaration: &Value,
    token_declarations: &mut Vec<Value>,
) -> Result<(AsyncRetrieverPlan, Value)> {
    // narrower than the registry list of AsyncRetriever: the literal differs only by `$parameters`, which the registry omits.
    fields(
        definition,
        &[
            "record_selector",
            "status_mapping",
            "status_extractor",
            "download_target_extractor",
            "download_extractor",
            "creation_requester",
            "polling_requester",
            "polling_job_timeout",
            "failed_retry_wait_time_in_seconds",
            "download_target_requester",
            "download_requester",
            "download_paginator",
            "abort_requester",
            "delete_requester",
            "partition_router",
            "decoder",
            "download_decoder",
            "$parameters",
        ],
    )?;
    if definition.get("$parameters").is_some() {
        return Err(ExecutionError::Unsupported);
    }
    let download_extractor = definition
        .get("download_extractor")
        .filter(|value| !value.is_null());
    if download_extractor.is_some_and(|extractor| {
        !matches!(
            extractor.get("type").and_then(Value::as_str),
            Some("DpathExtractor" | "CombinedExtractor" | "ResponseToFileExtractor")
        )
    }) {
        return Err(ExecutionError::Unsupported);
    }
    if let Some(extractor) = download_extractor
        && extractor.get("type").and_then(Value::as_str) == Some("ResponseToFileExtractor")
    {
        fields_of(extractor, "ResponseToFileExtractor")?;
        if extractor
            .get("preserve_na_values")
            .is_some_and(|value| !value.is_boolean())
        {
            return Err(ExecutionError::Configuration);
        }
    }
    let response_decoder = if let Some(decoder) = definition.get("decoder") {
        let decoder_type = decoder.get("type").and_then(Value::as_str);
        if !matches!(decoder_type, Some("JsonDecoder" | "XmlDecoder"))
            && !(decoder_type == Some("GzipDecoder")
                && decoder
                    .get("decoder")
                    .and_then(|inner| inner.get("type"))
                    .and_then(Value::as_str)
                    == Some("JsonDecoder"))
        {
            return Err(ExecutionError::Unsupported);
        }
        super::decode::json_decoder(&serde_json::json!({"decoder": decoder}))?
    } else {
        super::decode::Decoder::Json
    };
    let (download_extras, paged_download) = compile_paged_download(definition)?;
    let statuses = super::source_job::AsyncJobStatusMap::compile(&definition["status_mapping"])?;
    let status_path = dpath(&definition["status_extractor"])?;
    let target_requester_definition = definition
        .get("download_target_requester")
        .filter(|value| !value.is_null());
    let abort_requester_definition = definition
        .get("abort_requester")
        .filter(|value| !value.is_null());
    let delete_requester_definition = definition
        .get("delete_requester")
        .filter(|value| !value.is_null());
    if target_requester_definition.is_some()
        && definition.get("download_target_extractor").is_none()
    {
        return Err(ExecutionError::Configuration);
    }
    // Without an extractor the finished job's own id is the target, which only a download
    // requester that builds its URL from the id can use (checked below, once it is known).
    let target_path = definition
        .get("download_target_extractor")
        .map(dpath)
        .transpose()?;
    let timeout_minutes = match definition.get("polling_job_timeout") {
        None => 60_u64,
        Some(Value::Number(number)) => number.as_u64().ok_or(ExecutionError::Configuration)?,
        Some(Value::String(value)) => match value.parse() {
            Ok(minutes) => minutes,
            // The schema lets the timeout read the config: it is rendered here, from the
            // pipeline's non-secret values, so a run needs no further lookup.
            Err(_) if value.contains("{{") => {
                let empty = serde_json::Map::new();
                let config = pipeline
                    .get("config")
                    .and_then(Value::as_object)
                    .unwrap_or(&empty);
                let context = crate::expression::Context {
                    config,
                    partition: &empty,
                    interval: &empty,
                    state: &empty,
                    now: chrono::DateTime::UNIX_EPOCH,
                };
                crate::expression::Template::parse(value)
                    .and_then(|template| template.render(&context))
                    .map_err(|_| ExecutionError::Configuration)?
                    .trim()
                    .parse()
                    .map_err(|_| ExecutionError::Configuration)?
            }
            Err(_) => return Err(ExecutionError::Unsupported),
        },
        _ => return Err(ExecutionError::Unsupported),
    };
    if timeout_minutes == 0 || timeout_minutes > 1_440 {
        return Err(ExecutionError::Configuration);
    }
    let mut failed_retry_wait_config_key = None;
    let failed_retry_wait = match definition.get("failed_retry_wait_time_in_seconds") {
        None => std::time::Duration::ZERO,
        Some(Value::Number(number)) => std::time::Duration::from_secs(
            number
                .as_u64()
                .filter(|seconds| (1..=86_400).contains(seconds))
                .ok_or(ExecutionError::Configuration)?,
        ),
        Some(Value::String(value)) => match value.parse::<u64>() {
            Ok(seconds) if (1..=86_400).contains(&seconds) => {
                std::time::Duration::from_secs(seconds)
            }
            _ => {
                let template = crate::expression::Template::parse(value)
                    .map_err(|_| ExecutionError::Unsupported)?;
                failed_retry_wait_config_key = Some(
                    template
                        .sole_config_key()
                        .ok_or(ExecutionError::Unsupported)?
                        .to_owned(),
                );
                std::time::Duration::ZERO
            }
        },
        _ => return Err(ExecutionError::Configuration),
    };
    let mut create_requester = definition["creation_requester"].clone();
    let mut poll_requester = definition["polling_requester"].clone();
    let mut target_requester = target_requester_definition.cloned();
    let mut abort_requester = abort_requester_definition.cloned();
    let mut delete_requester = delete_requester_definition.cloned();
    let mut download_requester = definition["download_requester"].clone();
    // The download target is the whole URL, written either as `url` or as an empty `url_base`
    // with the target as the `path` (amazon-ads).
    if download_requester.get("url_base").and_then(Value::as_str) == Some("")
        && download_requester
            .get("path")
            .and_then(Value::as_str)
            .is_some_and(is_download_target)
        && let Some(object) = download_requester.as_object_mut()
    {
        object.remove("url_base");
        if let Some(path) = object.remove("path") {
            object.insert("url".into(), path);
        }
    }
    let download_by_id = composes_download_url(&download_requester);
    if target_path.is_none() && !download_by_id {
        return Err(ExecutionError::Unsupported);
    }
    if !create_requester.is_object()
        || !poll_requester.is_object()
        || !download_requester.is_object()
    {
        return Err(ExecutionError::Configuration);
    }
    // `creation_response.request.headers[...]` is the header the creation request itself sent
    // (amazon-ads reads its profile scope back that way): the creation requester declares it, so
    // the reference is replaced by that declaration, rendered over the same slice.
    if let Some(headers) = create_requester
        .get("request_headers")
        .and_then(Value::as_object)
        .cloned()
    {
        for requester in [
            Some(&mut poll_requester),
            target_requester.as_mut(),
            abort_requester.as_mut(),
            delete_requester.as_mut(),
            Some(&mut download_requester),
        ]
        .into_iter()
        .flatten()
        {
            inline_creation_request_headers(requester, &headers);
        }
    }
    let mut creation_path = None;
    let mut polling_paths = BTreeSet::new();
    rewrite_async_templates(
        &mut create_requester,
        false,
        false,
        false,
        &mut creation_path,
        &mut polling_paths,
    )?;
    rewrite_async_templates(
        &mut poll_requester,
        true,
        false,
        false,
        &mut creation_path,
        &mut polling_paths,
    )?;
    if let Some(target_requester) = &mut target_requester {
        if !target_requester.is_object() {
            return Err(ExecutionError::Configuration);
        }
        rewrite_async_templates(
            target_requester,
            false,
            false,
            true,
            &mut creation_path,
            &mut polling_paths,
        )?;
    }
    if let Some(abort_requester) = &mut abort_requester {
        if !abort_requester.is_object() {
            return Err(ExecutionError::Configuration);
        }
        rewrite_async_templates(
            abort_requester,
            true,
            false,
            false,
            &mut creation_path,
            &mut polling_paths,
        )?;
    }
    if let Some(delete_requester) = &mut delete_requester {
        if !delete_requester.is_object() {
            return Err(ExecutionError::Configuration);
        }
        rewrite_async_templates(
            delete_requester,
            true,
            false,
            false,
            &mut creation_path,
            &mut polling_paths,
        )?;
    }
    // Only a download built from an id can read the creation response: a URL the provider names
    // replaces the requester's own, so a reference in it would silently read nothing.
    rewrite_async_templates(
        &mut download_requester,
        download_by_id,
        true,
        false,
        &mut creation_path,
        &mut polling_paths,
    )?;
    // No `creation_response` reference means the job has no id of its own to read back: the
    // creation request only starts (or names) it, and the polling templates read the partition
    // (a provider's `analyticsReportSegments/{{ stream_partition.segment_id }}`).
    let creation_id_path = creation_path.unwrap_or_default();
    let secrets = pipeline.get("secrets").and_then(Value::as_object);
    if pipeline
        .get("config")
        .and_then(Value::as_object)
        .is_some_and(|config| {
            config.contains_key(ASYNC_JOB_ID_CONFIG)
                || config.contains_key(ASYNC_DOWNLOAD_TARGET_CONFIG)
                || config
                    .keys()
                    .any(|key| key.starts_with(ASYNC_POLLING_RESPONSE_CONFIG_PREFIX))
        })
        || secrets.is_some_and(|secrets| {
            // Each reference and every object holding one, so `reserved.leaf` counts too.
            let keys = crate::secret_paths::key_set_of(secrets);
            keys.contains(ASYNC_JOB_ID_CONFIG)
                || keys.contains(ASYNC_DOWNLOAD_TARGET_CONFIG)
                || keys
                    .iter()
                    .any(|key| key.starts_with(ASYNC_POLLING_RESPONSE_CONFIG_PREFIX))
        })
    {
        return Err(ExecutionError::Unsupported);
    }
    let create = compile_aux_requester(
        source,
        pipeline,
        declaration,
        &create_requester,
        &BTreeSet::new(),
        None,
        token_declarations,
    )?;
    let polling = compile_aux_requester(
        source,
        pipeline,
        declaration,
        &poll_requester,
        &BTreeSet::new(),
        None,
        token_declarations,
    )?;
    let download_target = target_requester
        .as_ref()
        .map(|requester| {
            compile_aux_requester(
                source,
                pipeline,
                declaration,
                requester,
                &polling_paths,
                None,
                token_declarations,
            )
        })
        .transpose()?;
    let abort = abort_requester
        .as_ref()
        .map(|requester| {
            compile_aux_requester(
                source,
                pipeline,
                declaration,
                requester,
                &BTreeSet::new(),
                None,
                token_declarations,
            )
        })
        .transpose()?;
    let delete = delete_requester
        .as_ref()
        .map(|requester| {
            compile_aux_requester(
                source,
                pipeline,
                declaration,
                requester,
                &BTreeSet::new(),
                None,
                token_declarations,
            )
        })
        .transpose()?;
    // Ensure the download requester can be redirected to one validated HTTPS
    // target without composing a provider URL with a configured path.
    let download = compile_aux_requester(
        source,
        pipeline,
        declaration,
        &download_requester,
        &BTreeSet::new(),
        download_extras.as_ref(),
        token_declarations,
    )?;
    if download_target
        .as_ref()
        .is_some_and(|requester| requester.pagination.is_some())
    {
        return Err(ExecutionError::Unsupported);
    }
    if (!download_by_id && download.path.static_text().as_deref() != Some(""))
        || download.pagination.is_some() != paged_download.is_some()
    {
        return Err(ExecutionError::Unsupported);
    }
    let download_origins = super::download_origin::DownloadOrigins::compile(
        &download,
        download_requester
            .get("url")
            .or_else(|| download_requester.get("url_base"))
            .and_then(Value::as_str)
            .unwrap_or_default(),
        pipeline,
        &secrets.map_or_else(BTreeSet::new, crate::secret_paths::key_set_of),
    )?;
    if download_by_id && let Some(object) = download_requester.as_object_mut() {
        // The outer stream only needs a URL to compile: each download request is built from
        // the aux requester above.
        object.remove("path");
        object.remove("url");
        object.insert(
            "url_base".into(),
            Value::String("https://example.invalid/".into()),
        );
    } else if download_requester.get("url").is_some() {
        download_requester["url"] = Value::String("https://example.invalid/".into());
    } else {
        download_requester["url_base"] = Value::String("https://example.invalid/".into());
    }
    Ok((
        AsyncRetrieverPlan {
            creation: Box::new(create),
            polling: Box::new(polling),
            abort_requester: abort.map(Box::new),
            delete_requester: delete.map(Box::new),
            download_target_requester: download_target.map(Box::new),
            download: Box::new(download),
            download_origins,
            response_decoder,
            statuses,
            creation_id_path,
            status_path,
            target_path,
            target_response_paths: polling_paths.into_iter().collect(),
            paged_download,
            download_by_id,
            poll_interval: std::time::Duration::from_secs(5),
            job_timeout: std::time::Duration::from_secs(timeout_minutes * 60),
            failed_retry_wait,
            failed_retry_wait_config_key,
            request_context_key: ASYNC_JOB_ID_CONFIG.into(),
        },
        download_requester,
    ))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn compile_delegate_branch(
    source: &Value,
    pipeline: &Value,
    branch_index: usize,
    branch: &Value,
    descriptor: &crate::validation::StreamDescriptor,
    mapper: Option<Mapper>,
    destination: Option<DestinationConfig>,
    token_declarations: &mut Vec<Value>,
    selected_only: bool,
) -> Result<Stream> {
    if crate::stream_descriptor(branch).as_ref() != Some(descriptor) {
        return Err(ExecutionError::Configuration);
    }
    let mut branch_source = source.clone();
    let declarations = branch_source["streams"]
        .as_array_mut()
        .ok_or(ExecutionError::Configuration)?;
    for (index, declaration) in declarations.iter_mut().enumerate() {
        if declaration.get("type").and_then(Value::as_str) == Some("StateDelegatingStream") {
            let wrapper = declaration.clone();
            let full = wrapper
                .get("full_refresh_stream")
                .cloned()
                .ok_or(ExecutionError::Configuration)?;
            if crate::stream_descriptor(&full) != crate::stream_descriptor(&wrapper) {
                return Err(ExecutionError::Configuration);
            }
            *declaration = full;
        }
        if index == branch_index {
            *declaration = branch.clone();
        }
    }
    let mut branch_pipeline = pipeline.clone();
    let mut selection = serde_json::Map::new();
    selection.insert("name".into(), Value::String(descriptor.name.clone()));
    if let Some(namespace) = &descriptor.namespace {
        selection.insert("namespace".into(), Value::String(namespace.clone()));
    }
    selection.insert("sync_mode".into(), Value::String("incremental".into()));
    branch_pipeline["streams"] = Value::Array(vec![Value::Object(selection)]);
    let plan = compile_with_declarations(
        &branch_source,
        &branch_pipeline,
        mapper,
        destination,
        &mut None,
        token_declarations,
        super::compile::StreamCompilation {
            audited: None,
            selected_probes: selected_only.then_some(&[]),
            ..Default::default()
        },
    )?;
    plan.streams
        .get(branch_index)
        .cloned()
        .ok_or(ExecutionError::Configuration)
}

#[cfg(test)]
#[path = "../../tests/unit/execution/compile_async/golden.rs"]
mod golden;
