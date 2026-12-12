//! The offline compiler from Airbyte source and connection documents to an
//! execution plan. Component branches dispatch to their concern modules.
use super::auth;
use super::cursor::{CursorKind, Partition};
use super::decode::json_decoder;
use super::extractor::RecordExtractor;
use super::plan::{SchemaNormalization, StreamDelegation};
use super::request::{BodyFormat, BodyValue, PropertyChunking, QueryParameter};
use super::retry::{default_rules, rules};
use super::{
    DestinationConfig, ExecutionError, ExecutionPlan, HttpMethod, Result, Stream, SyncMode,
    pagination, safe_url,
};
use crate::expression::{Context, Template, scalar};
use crate::mapping::Mapper;
use chrono::DateTime;
use serde_json::{Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

pub(super) use super::compile_common::{
    fields, fields_of, literal_origin, option, optional_option, secret_reads,
    source_contains_refresh_token_updater, static_name, string,
};
#[path = "compile/helpers.rs"]
mod helpers;
use super::compile_groups::compile_stream_groups;
use super::compile_router::{MAX_PRODUCT_ROUTERS, compile_router};
use helpers::{client_certificate, synthesize_manifest_inputs};

#[cfg(test)]
pub(crate) fn compile(source: &Value, connection: &Value) -> Result<ExecutionPlan> {
    compile_with_mapper(source, connection, None, None)
}

pub(crate) fn compile_with_mapper(
    source: &Value,
    connection: &Value,
    mapper: Option<Mapper>,
    destination: Option<DestinationConfig>,
) -> Result<ExecutionPlan> {
    compile_locating_stream(source, connection, mapper, destination, &mut None)
}

/// Compile, and when a stream's declaration is what fails, leave that stream's
/// index in `failed_stream` so the caller can point at `/streams/<index>`.
pub(crate) fn compile_locating_stream(
    source: &Value,
    connection: &Value,
    mapper: Option<Mapper>,
    destination: Option<DestinationConfig>,
    failed_stream: &mut Option<usize>,
) -> Result<ExecutionPlan> {
    compile_with_declarations(
        source,
        connection,
        mapper,
        destination,
        failed_stream,
        &mut Vec::new(),
        StreamCompilation::default(),
    )
}

#[derive(Default)]
pub(super) struct StreamCompilation<'a> {
    pub audited: Option<super::compile_selection::CompiledStreams>,
    pub selected_probes: Option<&'a [crate::StreamDescriptor]>,
    pub native: bool,
}

/// Nested requesters and delegation branches share their enclosing plan's declaration
/// registry. Their stream objects are executed by that plan's token cache.
pub(super) fn compile_with_declarations(
    source: &Value,
    connection: &Value,
    mapper: Option<Mapper>,
    destination: Option<DestinationConfig>,
    failed_stream: &mut Option<usize>,
    token_declarations: &mut Vec<Value>,
    StreamCompilation {
        mut audited,
        selected_probes,
        native,
    }: StreamCompilation<'_>,
) -> Result<ExecutionPlan> {
    let normalized = super::hidden_parents::with_hidden_parents(source)?;
    let source = normalized.as_ref();
    fields_of(source, "DeclarativeSource")?;
    let config = connection
        .get("config")
        .map(|c| c.as_object().cloned().ok_or(ExecutionError::Configuration))
        .transpose()?
        .unwrap_or_default();
    let secrets = super::secret_refs::SecretRefs::from_connection(connection, &config)?;
    let client_certificate = client_certificate(connection, &secrets)?;
    let insecure_http_hosts = crate::insecure_http::InsecureHttpHosts::from_connection(connection)
        .map_err(|()| ExecutionError::Configuration)?;
    let is_secret = |key: &str| secrets.contains_key(key);
    let concurrency_level = if let Some(level) = source.get("concurrency_level") {
        super::concurrency::resolve_concurrency_level(
            level,
            &config,
            &crate::secret_paths::key_set(secrets.paths()),
        )?
    } else {
        1
    };
    // A stream runs one asynchronous job at a time, so keeping the streams that
    // run together at or below the declared job count keeps the jobs below it.
    let concurrency_level = match source.get("max_concurrent_async_job_count") {
        Some(cap) => concurrency_level.min(super::concurrency::resolve_async_job_cap(
            cap,
            &config,
            &crate::secret_paths::key_set(secrets.paths()),
        )?),
        None => concurrency_level,
    };
    let budget = source
        .get("api_budget")
        .map(|b| super::budget::api_budget(b, &config, &is_secret))
        .transpose()?;
    let budget_group = super::budget::budget_group(connection, budget.as_ref())?;
    let check = source.get("check").ok_or(ExecutionError::Configuration)?;
    let check_type = check
        .get("type")
        .and_then(Value::as_str)
        .ok_or(ExecutionError::Configuration)?;
    let check_config_overrides = check
        .get("config_overrides")
        .map(|value| {
            value
                .as_object()
                .cloned()
                .ok_or(ExecutionError::Configuration)
        })
        .transpose()?
        .unwrap_or_default();
    if !check_config_overrides.is_empty()
        && (source_contains_refresh_token_updater(source)
            || check_config_overrides
                .keys()
                .any(|key| reserved_override_key(key) || secrets.contains_key(key)))
    {
        return Err(ExecutionError::Configuration);
    }
    let config_validator = if let Some(spec) = source.get("spec") {
        fields(spec, crate::manifest::SPEC_FIELDS)?;
        let mut normalized = spec["connection_specification"].clone();
        super::schema_fixes::dedupe_required(&mut normalized);
        let schema = &normalized;
        if check_config_overrides.keys().any(|key| {
            schema
                .pointer(&format!(
                    "/properties/{}",
                    key.replace('~', "~0").replace('/', "~1")
                ))
                .is_none()
        }) {
            return Err(ExecutionError::Configuration);
        }
        // Compile the original schema while still offline. Keep its constraints
        // for a second validation against actual resolved credentials before HTTP.
        let build = |schema: &Value| {
            if native {
                crate::native_manifest::config_validator(schema)
            } else {
                jsonschema::options()
                    .should_validate_formats(false)
                    .build(schema)
            }
            .map_err(|_| ExecutionError::Configuration)
        };
        let full_validator = build(schema)?;
        let mut supplied = config.clone();
        for k in secrets.paths() {
            crate::secret_paths::insert(&mut supplied, k, Value::String("secret-reference".into()));
        }
        for (key, value) in &check_config_overrides {
            supplied.insert(key.clone(), value.clone());
        }
        // Secret constraints are checked on access; never resolve credentials during preflight.
        let mut public_schema = schema.clone();
        crate::secret_paths::relax_secret_leaves(
            &mut public_schema,
            &secrets.paths().cloned().collect(),
        );
        let validator = build(&public_schema)?;
        if !validator.is_valid(&Value::Object(supplied)) {
            return Err(ExecutionError::Configuration);
        }
        Some(full_validator)
    } else {
        None
    };
    let declarations = source["streams"]
        .as_array()
        .ok_or(ExecutionError::Configuration)?;
    if declarations.len() > 256 {
        return Err(ExecutionError::Budget);
    }
    let descriptors = declarations
        .iter()
        .map(|v| crate::stream_descriptor(v).ok_or(ExecutionError::Configuration))
        .collect::<Result<Vec<_>>>()?;
    if descriptors.iter().collect::<BTreeSet<_>>().len() != descriptors.len() {
        return Err(ExecutionError::Configuration);
    }
    let empty = Map::new();
    let context = Context {
        config: &config,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now: DateTime::from_timestamp(0, 0).unwrap(),
    };
    if let Some(audit) = audited.as_mut() {
        audit.discard_required(declarations, &descriptors, connection)?;
    }
    let required = selected_probes
        .map(|probes| {
            super::compile_selection::required_streams(
                declarations,
                &descriptors,
                connection,
                probes,
            )
        })
        .transpose()?;
    let mut streams = super::plan::StreamSlots::new(declarations.len());
    let mut delegated_incremental = BTreeMap::new();
    for (stream_index, declaration) in declarations.iter().enumerate() {
        if required
            .as_ref()
            .is_some_and(|indices| !indices.contains(&stream_index))
        {
            continue;
        }
        *failed_stream = Some(stream_index);
        if let Some((stream, delegation)) =
            audited.as_mut().and_then(|audit| audit.take(stream_index))
        {
            if let Some(delegation) = delegation {
                delegated_incremental.insert(stream_index, delegation);
            }
            streams.insert(stream_index, stream);
            continue;
        }
        #[cfg(test)]
        super::selection_load_tests::record_compilation(declaration);
        let v = if declaration.get("type").and_then(Value::as_str) == Some("StateDelegatingStream")
        {
            // narrower than the registry list of StateDelegatingStream: the literal differs only by `$parameters`, which the registry omits.
            fields(
                declaration,
                &[
                    "type",
                    "name",
                    "full_refresh_stream",
                    "incremental_stream",
                    "api_retention_period",
                    "$parameters",
                ],
            )?;
            if declaration.get("$parameters").is_some() {
                return Err(ExecutionError::Unsupported);
            }
            let descriptor = &descriptors[stream_index];
            let full = declaration
                .get("full_refresh_stream")
                .ok_or(ExecutionError::Configuration)?;
            let incremental = declaration
                .get("incremental_stream")
                .ok_or(ExecutionError::Configuration)?;
            for branch in [full, incremental] {
                if crate::stream_descriptor(branch) != Some(descriptor.clone())
                    || branch
                        .get("type")
                        .and_then(Value::as_str)
                        .is_some_and(|kind| kind != "DeclarativeStream")
                {
                    return Err(ExecutionError::Configuration);
                }
            }
            let retention_period = declaration
                .get("api_retention_period")
                .map(super::compile_async::retention_period)
                .transpose()?;
            let incremental_stream = super::compile_async::compile_delegate_branch(
                source,
                connection,
                stream_index,
                incremental,
                descriptor,
                mapper.clone(),
                // This nested plan only supplies the branch stream. Its output
                // admission belongs to the enclosing selected stream below.
                None,
                token_declarations,
                selected_probes.is_some(),
            )?;
            delegated_incremental.insert(
                stream_index,
                StreamDelegation {
                    incremental: Box::new(incremental_stream),
                    retention_period,
                },
            );
            full
        } else {
            declaration
        };
        if v.get("type")
            .and_then(Value::as_str)
            .is_some_and(|kind| kind != "DeclarativeStream")
        {
            return Err(ExecutionError::Unsupported);
        }
        fields_of(v, "DeclarativeStream")?;
        let async_definition = v.get("retriever").filter(|retriever| {
            retriever.get("type").and_then(Value::as_str) == Some("AsyncRetriever")
        });
        let (normalized_async_retriever, async_plan) =
            if let Some(async_definition) = async_definition {
                let (plan, download_requester) = super::compile_async::compile_async_retriever(
                    async_definition,
                    source,
                    connection,
                    v,
                    token_declarations,
                )?;
                let download_extractor = async_definition
                    .get("download_extractor")
                    .filter(|extractor| !extractor.is_null());
                let response_to_file = download_extractor.is_some_and(|extractor| {
                    extractor.get("type").and_then(Value::as_str) == Some("ResponseToFileExtractor")
                });
                // AsyncRetriever downloads each response through its own
                // retriever/extractor. Its outer RecordSelector receives the
                // extracted records and applies only filtering/transforms.
                let mut async_record_selector = async_definition["record_selector"].clone();
                async_record_selector["extractor"] = if response_to_file {
                    serde_json::json!({"type":"DpathExtractor","field_path":[]})
                } else {
                    download_extractor.cloned().unwrap_or_else(
                        || serde_json::json!({"type":"DpathExtractor","field_path":[]}),
                    )
                };
                let decoder = if response_to_file {
                    serde_json::json!({
                        "type":"ResponseToFileCsvDecoder",
                        "preserve_na_values":download_extractor
                            .and_then(|extractor| extractor.get("preserve_na_values"))
                            .and_then(Value::as_bool)
                            .unwrap_or(false)
                    })
                } else {
                    async_definition
                        .get("download_decoder")
                        .cloned()
                        .unwrap_or_else(|| serde_json::json!({"type":"JsonDecoder"}))
                };
                let mut normalized = serde_json::json!({
                "requester": download_requester,
                    "record_selector": async_record_selector,
                    "decoder": decoder,
                    "paginator": {"type":"NoPagination"}
                });
                if let Some(partition_router) = async_definition.get("partition_router") {
                    normalized["partition_router"] = partition_router.clone();
                }
                (Some(normalized), Some(Box::new(plan)))
            } else {
                (None, None)
            };
        let r = normalized_async_retriever
            .as_ref()
            .unwrap_or(&v["retriever"]);
        fields_of(r, "SimpleRetriever")?;
        let decoder = json_decoder(r)?;
        let q = &r["requester"];
        super::requester_transport::check_fields(q)?;
        // The CDK caches a parent's responses in a local file; Runnel never caches, so the
        // flag changes nothing but request volume.
        if q.get("use_cache").is_some_and(|flag| !flag.is_boolean()) {
            return Err(ExecutionError::Configuration);
        }
        let endpoint = q
            .get("url")
            .or_else(|| q.get("url_base"))
            .and_then(Value::as_str)
            .ok_or(ExecutionError::Configuration)?;
        let method = match q
            .get("http_method")
            .and_then(Value::as_str)
            .unwrap_or("GET")
        {
            "GET" => HttpMethod::Get,
            "POST" => HttpMethod::Post,
            _ => return Err(ExecutionError::Unsupported),
        };
        let (configured_body, body, mut body_format) = if let Some(wrapper) = q.get("request_body")
        {
            // The four body wrapper types share one registry list. Any other or missing type
            // fails the match below; it takes the same list, so the check is unchanged.
            let wrapper_type = wrapper.get("type").and_then(Value::as_str).filter(|kind| {
                matches!(
                    *kind,
                    "RequestBodyJsonObject"
                        | "RequestBodyPlainText"
                        | "RequestBodyUrlEncodedForm"
                        | "RequestBodyGraphQL"
                )
            });
            fields_of(wrapper, wrapper_type.unwrap_or("RequestBodyJsonObject"))?;
            if q.get("request_body_json").is_some() || q.get("request_body_data").is_some() {
                return Err(ExecutionError::Configuration);
            }
            let value = wrapper.get("value").ok_or(ExecutionError::Configuration)?;
            let format = match wrapper.get("type").and_then(Value::as_str) {
                Some("RequestBodyJsonObject") | Some("RequestBodyGraphQL") => BodyFormat::Json,
                Some("RequestBodyPlainText") => BodyFormat::PlainText,
                Some("RequestBodyUrlEncodedForm") => BodyFormat::UrlEncodedForm,
                _ => return Err(ExecutionError::Unsupported),
            };
            let body = match format {
                // Only a `request_body_data` string reads as raw text; a typed body never does.
                BodyFormat::RawText => return Err(ExecutionError::Unsupported),
                BodyFormat::PlainText => BodyValue::PlainText(Template::parse(
                    value.as_str().ok_or(ExecutionError::Configuration)?,
                )?),
                BodyFormat::UrlEncodedForm => {
                    let object = value.as_object().ok_or(ExecutionError::Configuration)?;
                    if object.values().any(|value| !value.is_string()) {
                        return Err(ExecutionError::Configuration);
                    }
                    BodyValue::compile(value, 0)?
                }
                BodyFormat::Json => {
                    if !value.is_object() {
                        return Err(ExecutionError::Configuration);
                    }
                    if wrapper["type"] == "RequestBodyGraphQL" {
                        if !value.get("query").is_some_and(Value::is_string) {
                            return Err(ExecutionError::Configuration);
                        }
                        BodyValue::compile_graphql(value)?
                    } else {
                        BodyValue::compile(value, 0)?
                    }
                }
            };
            (Some(value), Some(body), format)
        } else if let Some(data) = q.get("request_body_data") {
            // The CDK's older form body: a map of text, numbers and flags, sent form-encoded, or a
            // string sent as written. An empty map sends no body.
            if q.get("request_body_json").is_some() {
                return Err(ExecutionError::Configuration);
            }
            // A string is sent as written, once its templates are rendered (senseforce).
            let map = data.as_object();
            if let Some(text) = data.as_str() {
                (
                    Some(data),
                    Some(BodyValue::PlainText(Template::parse(text)?)),
                    BodyFormat::RawText,
                )
            } else if map.ok_or(ExecutionError::Unsupported)?.is_empty() {
                (None, None, BodyFormat::Json)
            } else if map
                .ok_or(ExecutionError::Unsupported)?
                .values()
                .all(|v| matches!(v, Value::String(_) | Value::Number(_) | Value::Bool(_)))
            {
                (
                    Some(data),
                    Some(BodyValue::compile(data, 0)?),
                    BodyFormat::UrlEncodedForm,
                )
            } else {
                return Err(ExecutionError::Configuration);
            }
        } else {
            // An empty object sends no body (the CDK sends none for a falsy one).
            let value = q
                .get("request_body_json")
                .filter(|value| !value.as_object().is_some_and(Map::is_empty));
            let body = value
                .map(|value| BodyValue::compile(value, 0))
                .transpose()?;
            (value, body, BodyFormat::Json)
        };
        let graphql_query = q.get("request_body").and_then(|body| body.get("type"))
            == Some(&Value::String("RequestBodyGraphQL".into()));
        // A body on a GET is sent as the CDK sends it (`requests` does); several catalog
        // connectors declare one.
        let json_rpc = configured_body
            .and_then(Value::as_object)
            .is_some_and(|body| body.get("jsonrpc") == Some(&Value::String("2.0".into())));
        if json_rpc
            && (body_format != BodyFormat::Json
                || configured_body
                    .and_then(|body| body.get("method"))
                    .and_then(Value::as_str)
                    .is_none()
                || !configured_body
                    .and_then(|body| body.get("id"))
                    .is_some_and(|id| id.is_string() || id.as_number().is_some()))
        {
            return Err(ExecutionError::Configuration);
        }
        if json_rpc && !matches!(&decoder, super::decode::Decoder::Json) {
            return Err(ExecutionError::Unsupported);
        }
        if q.get("url").is_some() && (q.get("url_base").is_some() || q.get("path").is_some()) {
            return Err(ExecutionError::Configuration);
        }
        // A secret may sit in the URL, as the CDK lets it (a key written into a path): only as one
        // plain read each, never through a filter or an alternative, never as the object that
        // holds a secret leaf, and never in the host (the URL must open with a literal
        // `https://host/`). Its value is checked as one URL component when the request is built.
        let url = Template::parse(endpoint)?;
        let in_url = secret_reads(&url, &secrets)?;
        // The origin is fixed before the path begins: a literal `https://host/`, or one plain read
        // of a non-secret config value (for example `{{ config['api_host'] }}/v1/...`).
        let origin_fixed = literal_origin(endpoint)
            || url
                .opening_origin_read()
                .is_some_and(|read| !secrets.contains_key(&read));
        if (!in_url.leaves.is_empty() || in_url.sibling) && !origin_fixed {
            return Err(ExecutionError::UnsafeRequest);
        }
        // Offline, a secret reads as a stand-in value that is one URL component.
        let mut stand_in = config.clone();
        for key in secrets.paths() {
            crate::secret_paths::insert(&mut stand_in, key, "secret-reference".into());
        }
        // A URL that also reads the partition (`.../messages/{{ stream_partition['id'] }}`) cannot
        // render before a slice exists: it must open with a literal `https://host/`, and the
        // offline preflight renders it with placeholder slices.
        if url.config_only() {
            let rendered = safe_url(&url.render(&Context {
                config: &stand_in,
                ..context
            })?)?;
            // Plain HTTP is accepted only for a host the connection lists. The run checks every
            // URL again when it is sent; this refusal comes before any request exists.
            if !insecure_http_hosts.permits(&rendered) {
                return Err(ExecutionError::InsecureHttpRefused);
            }
        } else if !literal_origin(endpoint) {
            return Err(ExecutionError::UnsafeRequest);
        }
        let path = Template::parse(q["path"].as_str().unwrap_or(""))?;
        let mut url_secrets = in_url.leaves;
        url_secrets.extend(secret_reads(&path, &secrets)?.leaves);
        let query_pairs = || -> Result<Vec<(String, QueryParameter)>> {
            q.get("request_parameters")
                .map(|m| {
                    m.as_object()
                        .ok_or(ExecutionError::Configuration)?
                        .iter()
                        .map(|(k, v)| {
                            if k.is_empty() || k.contains(['{', '}', '\r', '\n']) {
                                return Err(ExecutionError::UnsafeRequest);
                            }
                            let value = if v.get("type").and_then(Value::as_str)
                                == Some("QueryProperties")
                            {
                                super::compile_properties::static_query_properties(
                                    v,
                                    &context,
                                    source,
                                    connection,
                                    stream_index,
                                )?
                            } else {
                                QueryParameter::Template(Template::parse(&scalar(v)?)?)
                            };
                            Ok((k.clone(), value))
                        })
                        .collect()
                })
                .unwrap_or(Ok(Vec::new()))
        };
        let query = query_pairs()?;
        let headers = q
            .get("request_headers")
            .map(|m| {
                m.as_object()
                    .ok_or(ExecutionError::Configuration)?
                    .iter()
                    .map(|(k, v)| {
                        if k.is_empty() || k.contains(['{', '}', '\r', '\n']) {
                            return Err(ExecutionError::UnsafeRequest);
                        }
                        Ok((k.clone(), Template::parse(&scalar(v)?)?))
                    })
                    .collect()
            })
            .unwrap_or(Ok(Vec::new()))?;
        if body.is_some() {
            let expected_content_type = match body_format {
                BodyFormat::Json => "application/json",
                BodyFormat::PlainText => "text/plain; charset=utf-8",
                BodyFormat::UrlEncodedForm => "application/x-www-form-urlencoded",
                // No content type of its own: whatever the manifest names stands.
                BodyFormat::RawText => "",
            };
            if !expected_content_type.is_empty()
                && super::compile_common::content_type_conflicts(
                    q,
                    expected_content_type,
                    body_format == BodyFormat::Json,
                )
            {
                return Err(ExecutionError::Configuration);
            }
        }
        let auth = auth::compile(q, &secrets, &context, token_declarations)?;
        body_format = super::compile_common::form_key_format(&auth, body.is_some(), body_format)?;
        let record_selector = &r["record_selector"];
        fields_of(record_selector, "RecordSelector")?;
        // Pinned CDK 7.32.0 defaults to filtering before transforming, and flips that
        // only for a client-side incremental stream (`is_client_side_incremental`); the
        // default is resolved once the stream's cursor is compiled.
        let transform_before_filtering_setting =
            match record_selector.get("transform_before_filtering") {
                None => None,
                Some(Value::Bool(value)) => Some(*value),
                Some(_) => return Err(ExecutionError::Configuration),
            };
        let schema_normalization = match record_selector.get("schema_normalization") {
            None => SchemaNormalization::None,
            Some(Value::String(value)) if value == "None" => SchemaNormalization::None,
            Some(Value::String(value)) if value == "Default" => SchemaNormalization::Default,
            Some(_) => return Err(ExecutionError::Unsupported),
        };
        let extraction = super::compile_properties::compile_extractor(
            &record_selector["extractor"],
            0,
            &config,
            &is_secret,
        )?;
        if extraction.combined() && decoder.streaming() {
            return Err(ExecutionError::Unsupported);
        }
        let record_filter = record_selector
            .get("record_filter")
            .map(|filter| {
                fields_of(filter, "RecordFilter")?;
                let condition = filter
                    .get("condition")
                    .and_then(Value::as_str)
                    .ok_or(ExecutionError::Configuration)?;
                if condition.trim().is_empty() {
                    return Ok(None);
                }
                let template = Template::parse_record_filter(condition)?;
                if !template.record_filter_condition_ok() {
                    return Err(ExecutionError::Unsupported);
                }
                Ok(Some(template))
            })
            .transpose()?
            .flatten();
        let record_filter_parameters = record_selector
            .get("record_filter")
            .and_then(|filter| filter.get("$parameters"))
            .cloned()
            .unwrap_or_else(|| Value::Object(Map::new()));
        let pagination = pagination::compile(r, &context, &secrets)?;
        // The CDK takes a list of routers as their cross product; a list of one is that
        // router, and a longer one becomes a `Product` of up to four routers.
        let partition = match r.get("partition_router") {
            // An empty list is no router, as the CDK's `default: []` is.
            None => None,
            Some(Value::Array(list)) if list.is_empty() => None,
            Some(Value::Array(list)) if list.len() > 1 => {
                if list.len() > MAX_PRODUCT_ROUTERS {
                    return Err(ExecutionError::Unsupported);
                }
                let mut parts = Vec::with_capacity(list.len());
                for router in list {
                    let part = compile_router(router, &context, &descriptors, declarations)?
                        .ok_or(ExecutionError::Unsupported)?;
                    // Only plain routers cross, each on a field of its own.
                    if !matches!(
                        router["type"].as_str(),
                        Some("ListPartitionRouter" | "SubstreamPartitionRouter")
                    ) || !matches!(part, Partition::List { .. } | Partition::Parent { .. })
                        || parts
                            .iter()
                            .any(|seen: &Partition| seen.field() == part.field())
                    {
                        return Err(ExecutionError::Unsupported);
                    }
                    parts.push(part);
                }
                Some(Partition::Product(parts))
            }
            Some(router) => {
                let router = router.as_array().map_or(router, |list| &list[0]);
                compile_router(router, &context, &descriptors, declarations)?
            }
        };
        let cursor = v
            .get("incremental_sync")
            .map(|definition| {
                if let Some(field) = definition.get("incremental_cursor")
                    && field != &definition["cursor_field"]
                {
                    return Err(ExecutionError::Configuration);
                }
                if let Some(name) = definition.get("name")
                    && name != &v["name"]
                {
                    return Err(ExecutionError::Configuration);
                }
                if let Some(path_alias) = definition.get("path")
                    && path_alias.as_str() != v["retriever"]["requester"]["path"].as_str()
                {
                    return Err(ExecutionError::Configuration);
                }
                super::sync_token::compile_cursor(definition, &context, &is_secret)
            })
            .transpose()?;
        let transform_before_filtering = transform_before_filtering_setting
            .unwrap_or_else(|| cursor.as_ref().is_some_and(|cursor| cursor.client_side));
        let mut dynamic_schema = None;
        let schema_document = v
            .get("schema_loader")
            .map(|loader| match loader.get("type").and_then(Value::as_str) {
                Some("InlineSchemaLoader") => {
                    fields_of(loader, "InlineSchemaLoader")?;
                    let mut schema = loader["schema"].clone();
                    super::schema_fixes::dedupe_types(&mut schema);
                    Ok(Some(Arc::new(schema)))
                }
                Some("DynamicSchemaLoader") => {
                    dynamic_schema =
                        Some(Box::new(super::compile_properties::dynamic_schema_loader(
                            loader,
                            source,
                            connection,
                            stream_index,
                        )?));
                    Ok(None)
                }
                _ => Err(ExecutionError::Unsupported),
            })
            .transpose()?
            .flatten();
        // The CDK passes a stream's schema on as written and never validates records against it, so
        // a schema that is not valid JSON Schema (a provider writes `int` and
        // `timestamp_without_timezone` as types) leaves the stream with no record validator.
        let schema = schema_document
            .as_ref()
            .and_then(|schema| jsonschema::validator_for(schema).ok().map(Arc::new));
        let transformations = super::compile_transformations::compile(v.get("transformations"))?;
        let chunked_query_parameters = query
            .iter()
            .filter(|(_, parameter)| {
                matches!(parameter, QueryParameter::PropertyChunks { .. })
                    || matches!(
                        parameter,
                        QueryParameter::DynamicProperties {
                            chunking: Some(PropertyChunking { limit: Some(_), .. }),
                            ..
                        }
                    )
            })
            .count();
        if chunked_query_parameters > 1 {
            return Err(ExecutionError::Unsupported);
        }
        let has_property_chunks = query.iter().any(|(_, parameter)| {
            matches!(parameter, QueryParameter::PropertyChunks { chunks, .. } if chunks.len() > 1)
                || matches!(
                    parameter,
                    QueryParameter::DynamicProperties {
                        chunking: Some(PropertyChunking { limit: Some(_), .. }),
                        ..
                    }
                )
        });
        if has_property_chunks
            && (record_filter.is_some()
                || !transformations.is_empty()
                || extraction.has_expander()
                || json_rpc
                || !matches!(&decoder, super::decode::Decoder::Json)
                || !matches!(&extraction, RecordExtractor::Dpath { .. }))
        {
            return Err(ExecutionError::Unsupported);
        }
        let legacy_partition_state_migration = match v.get("state_migrations") {
            None => false,
            Some(Value::Array(migrations)) if migrations.is_empty() => false,
            Some(Value::Array(migrations)) if migrations.len() == 1 => {
                let migration = &migrations[0];
                fields_of(migration, "LegacyToPerPartitionStateMigration")?;
                if migration.get("type").and_then(Value::as_str)
                    != Some("LegacyToPerPartitionStateMigration")
                {
                    return Err(ExecutionError::Unsupported);
                }
                if !cursor
                    .as_ref()
                    .is_some_and(|cursor| cursor.kind == CursorKind::Datetime)
                {
                    return Err(ExecutionError::Unsupported);
                }
                // The CDK migrates only a substream with exactly one parent.
                if !matches!(
                    &partition,
                    Some(Partition::List { .. }) | Some(Partition::Parent { .. })
                ) || matches!(&partition, Some(Partition::Parent { others, .. }) if !others.is_empty())
                {
                    return Err(ExecutionError::Unsupported);
                }
                true
            }
            Some(Value::Array(_)) => return Err(ExecutionError::Unsupported),
            Some(_) => return Err(ExecutionError::Configuration),
        };
        let pagination_reset = super::compile_recovery::pagination_reset_plan(
            r,
            cursor.as_ref(),
            record_filter.is_some(),
        )?;
        let rules = q
            .get("error_handler")
            .map(|handler| rules(handler, &config, &is_secret))
            .transpose()?
            .unwrap_or_else(default_rules);
        // Only a token that can be refreshed can be refreshed.
        if rules
            .iter()
            .any(|rule| rule.action == "REFRESH_TOKEN_THEN_RETRY")
            && !auth.as_ref().is_some_and(|auth| auth.dynamic())
        {
            return Err(ExecutionError::Unsupported);
        }
        // The CDK's default `PaginationTracker` resets to the first page, with no record limit.
        let pagination_reset = pagination_reset.or_else(|| {
            rules
                .iter()
                .any(|rule| rule.action == "RESET_PAGINATION")
                .then_some(super::plan::PaginationResetPlan {
                    split_using_cursor: false,
                    limit: None,
                })
        });
        // A reduction is declared on the retriever and asked for by a response rule, and each
        // needs the other; both need the paginator whose size it reduces.
        let reduces = pagination
            .as_ref()
            .is_some_and(super::pagination::Pagination::reduces_page_size);
        if (r.get("page_size_reduction").is_some() && !reduces)
            || (rules.iter().any(|rule| rule.action == "REDUCE_PAGE_SIZE") && !reduces)
            || (reduces
                && (async_plan.is_some()
                    || query.iter().any(|(_, parameter)| {
                        matches!(parameter, QueryParameter::PropertyChunks { .. })
                    })))
        {
            return Err(ExecutionError::Unsupported);
        }
        let request_window_splitting =
            super::compile_recovery::request_window_splitting_plan(r, cursor.as_ref())?;
        if rules
            .iter()
            .any(|rule| rule.action == "SPLIT_REQUEST_WINDOW")
            && request_window_splitting.is_none()
        {
            return Err(ExecutionError::Unsupported);
        }
        // An ignored response would drop one chunk's columns from merged records, so `IGNORE`
        // stays unsupported there (an async job's own `IGNORE` ends the job with no data).
        if rules.iter().any(|rule| rule.action == "IGNORE")
            && query.iter().any(|(_, parameter)| {
                matches!(parameter, QueryParameter::PropertyChunks { chunks, .. } if chunks.len() > 1)
            })
        {
            return Err(ExecutionError::Unsupported);
        }
        if pagination_reset.is_some()
            && (async_plan.is_some()
                || pagination.is_none()
                || query.iter().any(|(_, parameter)| {
                    matches!(parameter, QueryParameter::PropertyChunks { chunks, .. } if chunks.len() > 1)
                }))
        {
            return Err(ExecutionError::Unsupported);
        }
        if request_window_splitting.is_some()
            && (async_plan.is_some()
                || query.iter().any(|(_, parameter)| {
                    matches!(parameter, QueryParameter::DynamicProperties { .. })
                        || matches!(parameter, QueryParameter::PropertyChunks { chunks, .. } if chunks.len() > 1)
                }))
        {
            return Err(ExecutionError::Unsupported);
        }
        let stream = Stream {
            metric_stream: descriptors[stream_index].name.clone(),
            transport: super::requester_transport::parse(
                q.as_object().ok_or(ExecutionError::Configuration)?,
            )?,
            url,
            path,
            url_secrets,
            literal_origin: origin_fixed && literal_origin(endpoint),
            method,
            body,
            body_format,
            graphql_query,
            json_rpc,
            decoder,
            query,
            headers,
            auth,
            extraction,
            pagination,
            rules,
            pagination_reset,
            request_window_splitting,
            partition,
            cursor,
            legacy_partition_state_migration,
            // Unused or unsupported key forms compile as "no key". Dedup modes
            // still fail closed: validation rejects keyless selected streams
            // and the deduplicator refuses an empty key.
            primary_key: v
                .get("primary_key")
                .and_then(|key| crate::mapping::parse_primary_key(key).ok())
                .unwrap_or_default(),
            schema,
            schema_document,
            schema_normalization,
            transformations,
            record_filter,
            record_filter_parameters,
            transform_before_filtering,
            async_retriever: async_plan,
            dynamic_schema,
            streaming: v
                .get("streaming")
                .map(|block| {
                    crate::streaming::StreamingSettings::parse(block)
                        .map(|settings| Box::new(super::streaming_read::StreamingPlan { settings }))
                })
                .transpose()?,
        };
        super::streaming_read::validate_stream(
            &stream,
            delegated_incremental.contains_key(&stream_index),
        )?;
        super::sync_token::validate_stream(
            &stream,
            delegated_incremental.contains_key(&stream_index),
        )?;
        stream.collisions()?;
        if let Some(delegation) = delegated_incremental.get(&stream_index) {
            let full_cursor = stream.cursor.as_ref().ok_or(ExecutionError::Unsupported)?;
            let incremental_cursor = delegation
                .incremental
                .cursor
                .as_ref()
                .ok_or(ExecutionError::Unsupported)?;
            if full_cursor.kind != incremental_cursor.kind
                || full_cursor.field != incremental_cursor.field
                || (delegation.retention_period.is_some()
                    && full_cursor.kind != super::cursor::CursorKind::Datetime)
            {
                return Err(ExecutionError::Unsupported);
            }
        }
        streams.insert(stream_index, stream);
    }
    *failed_stream = None;
    let selected_settings: Vec<(usize, SyncMode, String)> = connection["streams"]
        .as_array()
        .ok_or(ExecutionError::Configuration)?
        .iter()
        .map(|s| {
            let d = crate::stream_descriptor(s).ok_or(ExecutionError::Configuration)?;
            let index = descriptors
                .iter()
                .position(|x| x == &d)
                .ok_or(ExecutionError::Configuration)?;
            let mode = match s.get("sync_mode").and_then(Value::as_str) {
                Some("full_refresh") => SyncMode::FullRefresh,
                Some("incremental") => SyncMode::Incremental,
                _ => return Err(ExecutionError::Configuration),
            };
            let stream_key = crate::commit::stream_key(d.namespace.as_deref(), &d.name);
            Ok((index, mode, stream_key))
        })
        .collect::<Result<_>>()?;
    let (selected, selected_modes, selected_stream_keys) = selected_settings.into_iter().fold(
        (Vec::new(), Vec::new(), Vec::new()),
        |mut acc, (index, mode, key)| {
            acc.0.push(index);
            acc.1.push(mode);
            acc.2.push(key);
            acc
        },
    );
    if let Some(config) = destination.as_ref() {
        // Only selected streams contribute output composition. A hidden parent
        // can use partition-dependent transformations to enumerate its children
        // without those transformations affecting another stream's output.
        for &index in &selected {
            if config.date_partitioning_of(index).is_none() {
                continue;
            }
            *failed_stream = Some(index);
            super::compile_transformations::validate_partition_composition(
                &streams[index].transformations,
            )?;
            if let Some(delegation) = delegated_incremental.get(&index) {
                super::compile_transformations::validate_partition_composition(
                    &delegation.incremental.transformations,
                )?;
            }
        }
        *failed_stream = None;
    }
    let available_stream_keys = descriptors
        .iter()
        .map(|descriptor| {
            serde_json::to_string(&(descriptor.namespace.as_deref(), &descriptor.name))
                .map_err(|_| ExecutionError::Configuration)
        })
        .collect::<Result<Vec<_>>>()?;
    let stream_group_indices = compile_stream_groups(source, &descriptors, &streams)?;
    let (checks, check_availability) = match check_type {
        "CheckStream" => {
            // narrower than the registry list of CheckStream: the literal omits `dynamic_streams_check_configs`.
            fields(check, &["type", "stream_names", "config_overrides"])?;
            let names = check
                .get("stream_names")
                .and_then(Value::as_array)
                .ok_or(ExecutionError::Configuration)?;
            let indices = names
                .iter()
                .map(|name| {
                    let matches = descriptors
                        .iter()
                        .enumerate()
                        .filter(|(_, d)| Some(d.name.as_str()) == name.as_str())
                        .map(|(i, _)| i)
                        .collect::<Vec<_>>();
                    if matches.len() != 1 {
                        Err(ExecutionError::Configuration)
                    } else {
                        Ok(matches[0])
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            (indices, true)
        }
        "CheckDynamicStream" => {
            fields_of(check, "CheckDynamicStream")?;
            let count = check
                .get("stream_count")
                .and_then(Value::as_i64)
                .ok_or(ExecutionError::Configuration)?;
            if descriptors.is_empty() {
                return Err(ExecutionError::Configuration);
            }
            let availability = check
                .get("use_check_availability")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let selected_count = if count >= 0 {
                descriptors
                    .len()
                    .min(usize::try_from(count).unwrap_or(usize::MAX))
            } else {
                descriptors
                    .len()
                    .saturating_sub(usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX))
            };
            ((0..selected_count).collect(), availability)
        }
        _ => return Err(ExecutionError::Configuration),
    };
    for (i, _) in streams.indexed() {
        // Walk every parent edge: a cycle, or a chain deeper than 16, is refused. The stream whose
        // router names the parent is the one that fails.
        *failed_stream = Some(i);
        let mut stack = vec![(i, 0usize, vec![i])];
        while let Some((current, depth, path)) = stack.pop() {
            if depth > 16 {
                return Err(ExecutionError::Configuration);
            }
            let Some(partition) = &streams[current].partition else {
                continue;
            };
            for parent in partition.parent_indices() {
                super::sync_token::validate_parent(&streams[parent])?;
                if path.contains(&parent) {
                    return Err(ExecutionError::Configuration);
                }
                let mut next = path.clone();
                next.push(parent);
                stack.push((parent, depth + 1, next));
            }
        }
    }
    *failed_stream = None;
    // The execution loader attaches fingerprints of the original documents after
    // compilation. Only the standalone compiler needs to synthesize them here.
    let manifest_inputs = synthesize_manifest_inputs(
        source,
        connection,
        destination.as_ref(),
        selected_probes,
        &selected_stream_keys,
    )?;
    let destination_identity = mapper.as_ref().map(Mapper::identity);
    let destination_write_modes = destination
        .as_ref()
        .map(|destination| {
            selected
                .iter()
                .map(|index| destination.write_mode_of(*index))
                .collect()
        })
        .unwrap_or_default();
    let rotating_keys = helpers::rotating_keys(token_declarations, &secrets);
    let plan = ExecutionPlan {
        freshness_observer: None,
        request_observer: None,
        repair: None,
        resources: super::ResourceLimits::default(),
        shared_memory: None,
        parent_cache_bytes: super::ResourceLimits::default().parent_cache_bytes,
        body_prefetch_bytes: super::DEFAULT_BODY_PREFETCH_BYTES,
        requires_dynamic_resolution: false,
        streams,
        available_stream_keys,
        delegated_incremental,
        selected,
        selected_modes,
        selected_stream_keys,
        cursor_identity: None,
        stream_cursor_identities: BTreeMap::new(),
        source_identity_bound: false,
        manifest_inputs,
        checks,
        check_availability,
        check_config_overrides,
        config,
        secrets,
        config_validator,
        mapper,
        destination,
        destination_identity,
        scope_tuning_predecessors: BTreeMap::new(),
        schema_drift: crate::schema_drift::DriftPolicies::default(),
        stream_outputs: BTreeMap::new(),
        destination_write_modes,
        concurrency_level,
        rotating_keys,
        stream_group_indices,
        budget,
        budget_group,
        budget_groups: None,
        source_document_plan: None,
        continuation: None,
        client_certificate,
        insecure_http_hosts,
        interval: None,
        run_deadline_seconds: super::Limits::run_default().elapsed.as_secs(),
        maintenance: None,
        file_landing: super::FileLanding::default(),
        partition_retry: Default::default(),
        quality: Default::default(),
        streaming: Default::default(),
    };
    plan.preflight_locating(DateTime::from_timestamp(0, 0).unwrap(), failed_stream)?;
    Ok(plan)
}

/// Whether a check override names a key the Airbyte format reserves; no key in a build without it.
#[cfg(feature = "airbyte-import")]
fn reserved_override_key(key: &str) -> bool {
    key.starts_with("__airbyte")
}
#[cfg(not(feature = "airbyte-import"))]
fn reserved_override_key(_key: &str) -> bool {
    false
}
