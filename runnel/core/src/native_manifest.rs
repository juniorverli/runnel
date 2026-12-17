//! Front end for native HTTP manifests on the declarative execution seam.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

use serde_json::{Value, json};

use crate::{Diagnostic, ValidationFailure, diagnostic};

mod auth;
mod conditional_get;
mod config_rules;
mod dynamic;
mod files;
#[cfg(feature = "airbyte-import")]
mod import;
mod job;
mod records;
mod retry;
mod streaming;

use auth::*;
#[cfg(feature = "airbyte-import")]
pub use import::{import_airbyte, import_airbyte_file};
use records::*;
use retry::*;

static SCHEMA: LazyLock<jsonschema::Validator> = LazyLock::new(|| {
    let schema = serde_json::from_str(include_str!("../../../schemas/runnel-manifest.schema.json"))
        .expect("bundled native manifest schema is JSON");
    jsonschema::validator_for(&schema).expect("bundled native manifest schema is valid")
});

pub(crate) fn is_native(value: &Value) -> bool {
    value["api_version"] == "runnel/v1" && value["kind"] == "manifest"
}

fn invalid(path: impl Into<String>, message: &'static str) -> Diagnostic {
    diagnostic("RNL-MANIFEST-INVALID", "source", path, message)
}

fn unsupported(path: impl Into<String>, message: &'static str) -> Diagnostic {
    diagnostic("RNL-MANIFEST-UNSUPPORTED", "source", path, message)
}

/// Validate the parsed native document and lower it to the compiler's declarative graph.
/// The loader resolves the generated local stream references and hydrates bundled schemas.
pub fn lower(document: &Value) -> Result<Value, ValidationFailure> {
    if let Err(error) = SCHEMA.validate(document) {
        // Schema errors can contain input values. Report only locations and property names.
        let mut path = error.instance_path().to_string();
        use jsonschema::error::ValidationErrorKind;
        let native_block = path.starts_with("/streams/")
            && matches!(path.split('/').nth(3), Some("job" | "files" | "streaming"));
        let message = if native_block {
            let (property, message) = match error.kind() {
                ValidationErrorKind::AdditionalProperties { unexpected } => (
                    unexpected.first().map(String::as_str),
                    "Remove this unknown field from the manifest block.",
                ),
                ValidationErrorKind::Required { property } => (
                    property.as_str(),
                    "Add this required field to the manifest block.",
                ),
                _ => (
                    None,
                    "Use the field type and values defined in the manifest schema.",
                ),
            };
            if let Some(key) = property {
                path.push('/');
                path.push_str(&key.replace('~', "~0").replace('/', "~1"));
            }
            message
        } else {
            "Field does not match the runnel/v1 manifest schema."
        };
        return Err(ValidationFailure(vec![invalid(path, message)]));
    }
    lower_validated(document).map_err(|error| ValidationFailure(vec![error]))
}

/// Compile a native config schema with the supported string formats as assertions.
pub(crate) fn config_validator(
    schema: &Value,
) -> Result<jsonschema::Validator, jsonschema::ValidationError<'static>> {
    jsonschema::options()
        .with_keyword("format", |_, format, _| {
            let validator = match format.as_str() {
                Some("date" | "date-time" | "uri") => Some(
                    jsonschema::options()
                        .should_validate_formats(true)
                        .build(&json!({"format": format}))?,
                ),
                _ => None,
            };
            Ok(Box::new(ConfigFormat(validator)))
        })
        .build(schema)
}

struct ConfigFormat(Option<jsonschema::Validator>);

impl<'i> jsonschema::Keyword<'i> for ConfigFormat {
    fn validate(&self, instance: &'i Value) -> Result<(), jsonschema::ValidationError<'i>> {
        self.0
            .as_ref()
            .map_or(Ok(()), |validator| validator.validate(instance))
    }

    fn is_valid(&self, instance: &'i Value) -> bool {
        self.0
            .as_ref()
            .is_none_or(|validator| validator.is_valid(instance))
    }
}

fn lower_validated(document: &Value) -> Result<Value, Diagnostic> {
    let streams = document["streams"].as_array().unwrap();
    if streams.is_empty() && document.get("dynamic_streams").is_none() {
        return Err(invalid(
            "/streams",
            "A manifest declares at least one stream or one group of dynamic_streams.",
        ));
    }
    let mut descriptors = BTreeSet::new();
    let mut source = json!({
        "type": "DeclarativeSource",
        "version": document["version"],
        "metadata": {"runnel_manifest_id": document["id"]},
        "check": {
            "type": "CheckStream",
            "stream_names": document.pointer("/check/stream_names")
                .cloned().unwrap_or_else(|| {
                    streams.first().map_or_else(|| json!([]), |stream| json!([stream["name"]]))
                })
        }
    });
    copy_fields(
        document,
        &mut source,
        &[("description", "description"), ("schemas", "schemas")],
    );
    if let Some(schema) = document.get("config_schema") {
        source["spec"] = json!({"type": "Spec", "connection_specification": schema});
    }
    if let Some(rules) = document.get("config_normalization") {
        if document.get("config_schema").is_none() {
            return Err(invalid(
                "/config_normalization",
                "config_normalization needs a config_schema to check the normalized config against.",
            ));
        }
        source["spec"]["config_normalization_rules"] =
            config_rules::lower(rules, "/config_normalization")?;
    }
    if let Some(budget) = document.get("api_budget") {
        lower_budget(budget, &mut source)?;
    }
    if let Some(concurrency) = document.get("concurrency") {
        if source.get("concurrency_level").is_some() {
            return Err(invalid(
                "/concurrency",
                "Set concurrency or api_budget.max_concurrency, not both.",
            ));
        }
        let mut level = json!({
            "type": "ConcurrencyLevel", "default_concurrency": concurrency["default"]
        });
        copy_fields(concurrency, &mut level, &[("max", "max_concurrency")]);
        source["concurrency_level"] = level;
    }

    // A small document can otherwise expand to gigabytes by inheriting large headers
    // or auth templates in every stream, before the graph resolver applies its own budget.
    let inherited_bytes: usize = ["base_url", "headers", "auth", "retry"]
        .iter()
        .filter_map(|key| document.get(key))
        .map(|value| value.to_string().len())
        .sum();
    let parents = document
        .get("parent_streams")
        .and_then(Value::as_array)
        .map_or(&[][..], Vec::as_slice);
    let request_count = streams
        .iter()
        .map(|stream| {
            stream.get("job").map_or(1, |job| {
                2 + usize::from(job.get("abort").is_some())
                    + usize::from(job.get("delete").is_some())
            })
        })
        .sum::<usize>()
        + parents.len();
    if inherited_bytes.saturating_mul(request_count) > 16 * 1024 * 1024 {
        return Err(invalid(
            "/streams",
            "Inherited HTTP defaults exceed the manifest size limit.",
        ));
    }

    // A stream with `when` is wrapped in a ConditionalStreams entry, together with the streams
    // that follow it under the same condition. `pointers` names where each stream ends up, for
    // the references of partitions and stream groups.
    let mut entries: Vec<(Option<&Value>, Vec<usize>)> = Vec::new();
    for (index, stream) in streams.iter().enumerate() {
        let when = stream.get("when");
        match entries.last_mut() {
            Some((last, members)) if when.is_some() && *last == when => members.push(index),
            _ => entries.push((when, vec![index])),
        }
    }
    let mut pointers = vec![String::new(); streams.len()];
    for (position, (when, members)) in entries.iter().enumerate() {
        for (offset, &index) in members.iter().enumerate() {
            pointers[index] = if when.is_some() {
                format!("#/streams/{position}/streams/{offset}")
            } else {
                format!("#/streams/{position}")
            };
        }
    }
    // A parent stream that no pipeline selects is written into each child that reads it. A
    // parent that has a parent of its own is lowered after it.
    let mut hidden: BTreeMap<String, Value> = BTreeMap::new();
    let mut pending: Vec<usize> = (0..parents.len()).collect();
    while !pending.is_empty() {
        let before = pending.len();
        let mut waiting = Vec::new();
        for index in pending {
            let parent = &parents[index];
            let path = format!("/parent_streams/{index}");
            let name = parent["name"].as_str().unwrap_or_default();
            let needs = parent
                .pointer("/partitions/resolve/parent_stream")
                .and_then(Value::as_str);
            if needs.is_some_and(|needed| {
                !hidden.contains_key(needed) && parents.iter().any(|other| other["name"] == needed)
            }) {
                waiting.push(index);
                continue;
            }
            if hidden.contains_key(name) || streams.iter().any(|stream| stream["name"] == name) {
                return Err(invalid(
                    format!("{path}/name"),
                    "A parent stream name must differ from every other stream name.",
                ));
            }
            let lowered = lower_stream(document, streams, &pointers, &hidden, parent, &path)?;
            hidden.insert(name.to_owned(), lowered);
        }
        if waiting.len() == before {
            return Err(invalid(
                "/parent_streams",
                "Parent streams must not depend on each other in a cycle.",
            ));
        }
        pending = waiting;
    }
    let mut lowered = Vec::with_capacity(streams.len());
    let mut quality_defaults = Vec::new();
    for (index, stream) in streams.iter().enumerate() {
        let path = format!("/streams/{index}");
        let descriptor = (stream["namespace"].as_str(), stream["name"].as_str());
        if !descriptors.insert(descriptor) {
            return Err(invalid(
                format!("{path}/name"),
                "Stream name and namespace must be unique.",
            ));
        }
        lowered.push(lower_stream(
            document, streams, &pointers, &hidden, stream, &path,
        )?);
        if let Some(quality) = stream.get(crate::quality::QUALITY_FIELD) {
            quality_defaults.push(json!({
                "namespace": stream["namespace"], "name": stream["name"], "quality": quality
            }));
        }
    }
    if !quality_defaults.is_empty() {
        source["metadata"][crate::quality::DEFAULTS_METADATA] = Value::Array(quality_defaults);
    }
    let mut lowered = lowered.into_iter();
    source["streams"] = Value::Array(
        entries
            .iter()
            .map(|(when, members)| {
                let members: Vec<Value> = members.iter().map(|_| lowered.next().unwrap()).collect();
                match when {
                    Some(condition) => json!({
                        "type": "ConditionalStreams", "condition": condition, "streams": members
                    }),
                    None => members.into_iter().next().unwrap(),
                }
            })
            .collect(),
    );
    if let Some(groups) = document.get("dynamic_streams").and_then(Value::as_array) {
        source["dynamic_streams"] = Value::Array(dynamic::lower(groups, |stream, path| {
            lower_stream(document, streams, &pointers, &hidden, stream, path)
        })?);
        let configs = dynamic::check_configs(groups);
        if !configs.is_empty() {
            source["check"]["dynamic_streams_check_configs"] = Value::Array(configs);
        }
    }
    if let Some(groups) = document.get("stream_groups").and_then(Value::as_array) {
        let mut lowered_groups = serde_json::Map::new();
        for (index, group) in groups.iter().enumerate() {
            let path = format!("/stream_groups/{index}");
            let name = group["name"].as_str().unwrap();
            let members = group["streams"]
                .as_array()
                .unwrap()
                .iter()
                .map(|member| {
                    let mut found = streams
                        .iter()
                        .enumerate()
                        .filter(|(_, stream)| stream["name"] == *member);
                    match (found.next(), found.next()) {
                        (Some((position, _)), None) => Ok(json!({"$ref": pointers[position]})),
                        _ => Err(invalid(
                            format!("{path}/streams"),
                            "A stream group names declared streams, each by a unique name.",
                        )),
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            if lowered_groups
                .insert(
                    name.to_owned(),
                    json!({"streams": members, "action": {"type": "BlockSimultaneousSyncsAction"}}),
                )
                .is_some()
            {
                return Err(invalid(
                    format!("{path}/name"),
                    "Stream group names must be unique.",
                ));
            }
        }
        source["stream_groups"] = Value::Object(lowered_groups);
    }
    Ok(source)
}

/// The keyword an Airbyte spec marks a secret leaf with.
#[cfg(feature = "airbyte-import")]
const FOREIGN_SECRET_MARKER: &str = "airbyte_secret";

/// Rewrites every secret marker of an Airbyte connection specification to the `secret` keyword
/// of a `config_schema`, in place. The value is kept, so only a leaf marked `true` is a secret.
#[cfg(feature = "airbyte-import")]
pub fn translate_secret_markers(schema: &mut Value) {
    let mut pending = vec![schema];
    while let Some(node) = pending.pop() {
        match node {
            Value::Object(object) => {
                if let Some(marker) = object.remove(FOREIGN_SECRET_MARKER) {
                    object.insert(crate::secret_paths::SECRET_MARKER.to_owned(), marker);
                }
                pending.extend(object.values_mut());
            }
            Value::Array(items) => pending.extend(items.iter_mut()),
            _ => {}
        }
    }
}

fn copy_fields(from: &Value, to: &mut Value, fields: &[(&str, &str)]) {
    for &(key, target) in fields {
        if let Some(value) = from.get(key) {
            to[target] = value.clone();
        }
    }
}

fn lower_requester(document: &Value, stream: &Value, path: &str) -> Result<Value, Diagnostic> {
    let mut requester = json!({"type": "HttpRequester"});
    if let Some(url) = stream.get("url") {
        if stream.get("base_url").is_some() || stream.get("path").is_some() {
            return Err(invalid(
                format!("{path}/url"),
                "A complete URL replaces the base URL and path.",
            ));
        }
        requester["url"] = url.clone();
    } else {
        let base_url = stream
            .get("base_url")
            .or_else(|| document.get("base_url"))
            .ok_or_else(|| {
                invalid(
                    "/base_url",
                    "HTTP manifests require a base URL or a complete stream URL.",
                )
            })?;
        requester["url_base"] = base_url.clone();
    }
    copy_fields(
        stream,
        &mut requester,
        &[
            ("path", "path"),
            ("method", "http_method"),
            ("params", "request_parameters"),
            ("use_cache", "use_cache"),
        ],
    );
    if let Some(body) = stream.get("body") {
        let (key, value) = lower_body(body, &format!("{path}/body"))?;
        requester[key] = value;
    }
    if let Some(headers) = document["headers"]
        .as_object()
        .or_else(|| stream["headers"].as_object())
    {
        let mut merged = headers.clone();
        if let Some(overrides) = stream["headers"].as_object() {
            for (name, value) in overrides {
                merged.retain(|key, _| !key.eq_ignore_ascii_case(name));
                merged.insert(name.clone(), value.clone());
            }
        }
        requester["request_headers"] = Value::Object(merged);
    }
    let header_shorthand = stream["auth_header_shorthand"] == true;
    if header_shorthand
        && (stream["auth"]["type"] != "api_key"
            || stream["auth"].get("header").is_none()
            || stream["auth"].get("param").is_some())
    {
        return Err(invalid(
            format!("{path}/auth_header_shorthand"),
            "Header shorthand requires a stream API key authenticator with a header.",
        ));
    }
    if let Some(auth) = stream.get("auth").or_else(|| document.get("auth")) {
        requester["authenticator"] = lower_auth(
            auth,
            &field_path(document, stream, path, "auth"),
            header_shorthand,
        )?;
    }
    if let Some(retry) = stream.get("retry").or_else(|| document.get("retry")) {
        requester["error_handler"] =
            lower_retry(retry, &field_path(document, stream, path, "retry"))?;
    }
    if let Some(qp) = stream.get("query_properties") {
        let mut node = json!({"type": "QueryProperties"});
        if let Some(props) = qp.get("properties") {
            node["property_list"] = props.clone();
        } else if let Some(ep) = qp.get("from_endpoint") {
            let ep_req = endpoint_requester(
                &requester,
                ep,
                &format!("{path}/query_properties/from_endpoint"),
            )?;
            node["property_list"] = json!({
                "type": "PropertiesFromEndpoint",
                "property_field_path": ep["property_field_path"],
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": ep_req,
                    "record_selector": {"type": "RecordSelector", "extractor": {"type": "DpathExtractor", "field_path": []}}
                }
            });
        }
        copy_fields(
            qp,
            &mut node,
            &[("always_include", "always_include_properties")],
        );
        if let Some(chunking) = qp.get("chunking") {
            require_fields(
                chunking,
                &format!("{path}/query_properties/chunking"),
                &["limit_type"],
            )?;
            let mut c = json!({"type": "PropertyChunking"});
            copy_fields(
                chunking,
                &mut c,
                &[
                    ("limit_type", "property_limit_type"),
                    ("limit", "property_limit"),
                ],
            );
            if let Some(merge_key) = chunking.get("merge_key") {
                c["record_merge_strategy"] =
                    json!({"type": "GroupByKeyMergeStrategy", "key": merge_key});
            }
            node["property_chunking"] = c;
        }
        requester["request_parameters"]["properties"] = node;
    }

    Ok(requester)
}

/// The decoder of a job's management responses and download: the plain names of the job block,
/// and `gzip_json` for a gzipped JSON answer.
fn lower_job_decoder(decoder: &Value) -> Value {
    let kind = match decoder.as_str() {
        Some("jsonl") => "JsonlDecoder",
        Some("csv") => "CsvDecoder",
        Some("xml") => "XmlDecoder",
        Some("gzip_json") => {
            return json!({"type": "GzipDecoder", "decoder": {"type": "JsonDecoder"}});
        }
        _ => "JsonDecoder",
    };
    json!({"type": kind})
}

fn lower_stream(
    document: &Value,
    streams: &[Value],
    pointers: &[String],
    hidden: &BTreeMap<String, Value>,
    stream: &Value,
    path: &str,
) -> Result<Value, Diagnostic> {
    let streaming = stream.get("streaming");
    if streaming.is_some() {
        streaming::check_stream(stream, path)?;
    }
    // The compiler reads a key it cannot parse as no key at all, so a key that repeats a field or
    // mixes the two forms is refused here, with the path of the key, by the parser it reads with.
    if let Some(key) = stream.get("primary_key")
        && crate::mapping::parse_primary_key(key).is_err()
    {
        return Err(invalid(
            format!("{path}/primary_key"),
            "A primary key names each field once, as a list of top-level fields or a list of nested field paths, not both.",
        ));
    }
    let mut retriever = if let Some(job) = stream.get("job") {
        job::lower_job(document, stream, job, path)?
    } else {
        let mut retriever = json!({
            "type": "SimpleRetriever",
            "requester": lower_requester(document, stream, path)?,
        });
        if let Some(decoder) = lower_decoder(stream.get("decoder"), &format!("{path}/decoder"))? {
            retriever["decoder"] = decoder;
        }
        retriever
    };
    retriever["record_selector"] = json!({
        "type": "RecordSelector",
        "extractor": {
            "type": "DpathExtractor",
            "field_path": if streaming.is_some() {
                json!([streaming::RECORDS_FIELD])
            } else {
                stream.get("records_path").cloned().unwrap_or_else(|| json!([]))
            }
        }
    });
    if let Some(flag) = stream.get("transform_before_filtering") {
        retriever["record_selector"]["transform_before_filtering"] = flag.clone();
    }
    if let Some(norm) = stream.get("schema_normalization").and_then(Value::as_str) {
        retriever["record_selector"]["schema_normalization"] = json!(match norm {
            "none" => "None",
            "default" => "Default",
            _ =>
                return Err(invalid(
                    format!("{path}/schema_normalization"),
                    "schema_normalization must be 'none' or 'default'."
                )),
        });
    }
    if let Some(pagination) = stream.get("pagination")
        && let Some(paginator) = lower_pagination(
            pagination,
            &format!("{path}/pagination"),
            stream.get("body"),
        )?
    {
        if let Some(reduce) = pagination.get("reduce_page_size") {
            for key in ["page_size", "limit_param"] {
                if pagination.get(key).is_none() {
                    return Err(invalid(
                        format!("{path}/pagination/{key}"),
                        "reduce_page_size needs a page size that is sent: set page_size and limit_param.",
                    ));
                }
            }
            if pagination["type"] == "page_number" {
                return Err(unsupported(
                    format!("{path}/pagination/reduce_page_size"),
                    "A smaller page moves every later page boundary, so page-number pagination cannot reduce its page size.",
                ));
            }
            let mut policy = json!({"type": "PageSizeReduction"});
            copy_fields(
                reduce,
                &mut policy,
                &[
                    ("divisor", "reduction_factor"),
                    ("min_page_size", "minimum_page_size"),
                    ("max_attempts", "max_attempts"),
                    ("backoff_seconds", "backoff_seconds"),
                    ("retries_at_min_page_size", "retries_at_minimum_page_size"),
                    ("failure_message", "failure_message"),
                ],
            );
            if let Some(policy_name) = reduce.get("reset_policy").and_then(Value::as_str) {
                policy["reset_policy"] = json!(policy_name.to_ascii_uppercase());
            }
            retriever["page_size_reduction"] = policy;
        }
        retriever["paginator"] = paginator;
        if let Some(reset) = pagination.get("reset") {
            let mut node = json!({"type": "PaginationReset", "action": "RESET"});
            if let Some(limit) = reset.get("after_records") {
                node["limits"] =
                    json!({"type": "PaginationResetLimits", "number_of_records": limit});
            }
            retriever["pagination_reset"] = node;
        }
    }
    if let Some(partitions) = stream.get("partitions") {
        retriever["partition_router"] = lower_partitions(
            partitions,
            streams,
            pointers,
            hidden,
            stream,
            &format!("{path}/partitions"),
        )?;
    }
    let mut lowered = json!({"type": "DeclarativeStream", "retriever": retriever});
    copy_fields(
        stream,
        &mut lowered,
        &[
            ("name", "name"),
            ("namespace", "namespace"),
            ("primary_key", "primary_key"),
        ],
    );
    if let Some(schema) = stream.get("schema") {
        lowered["schema_loader"] = if let Some(ep) = schema.get("from_endpoint") {
            let requester = lower_requester(document, stream, path)?;
            let ep_req =
                endpoint_requester(&requester, ep, &format!("{path}/schema/from_endpoint"))?;
            let mut identifier = json!({
                "type": "SchemaTypeIdentifier",
                "key_pointer": ep["key_path"],
                "type_pointer": ep["type_path"],
            });
            // The compiler reads an ordered list of `TypesMap` entries, not an object.
            if let Some(types_map) = ep.get("types_map").and_then(Value::as_object) {
                identifier["types_mapping"] = Value::Array(
                    types_map
                        .iter()
                        .map(|(raw, target)| {
                            json!({"type": "TypesMap", "current_type": raw, "target_type": target})
                        })
                        .collect(),
                );
            }
            json!({
                "type": "DynamicSchemaLoader",
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": ep_req,
                    "record_selector": {"type": "RecordSelector", "extractor": {"type": "DpathExtractor", "field_path": []}}
                },
                "schema_type_identifier": identifier
            })
        } else if schema.is_object() {
            json!({"type": "InlineSchemaLoader", "schema": schema})
        } else {
            json!({"type": "JsonFileSchemaLoader", "file_path": schema})
        };
    }
    if let Some(streaming) = streaming {
        lowered["incremental_sync"] = streaming::lower_cursor(streaming, path)?;
        lowered["streaming"] = streaming.clone();
    }
    if let Some(incremental) = stream.get("incremental") {
        lowered["incremental_sync"] =
            lower_incremental(incremental, &format!("{path}/incremental"))?;
        if let Some(split) = incremental.get("split_window") {
            for key in ["step", "start_param", "end_param"] {
                if incremental.get(key).is_none() {
                    return Err(invalid(
                        format!("{path}/incremental/{key}"),
                        "split_window needs a stepped window that sends both bounds: set step, start_param and end_param.",
                    ));
                }
            }
            let mut node = json!({"type": "RequestWindowSplitting"});
            copy_fields(
                split,
                &mut node,
                &[
                    ("min_window", "min_split_window"),
                    ("failure_message", "failure_message"),
                ],
            );
            lowered["retriever"]["request_window_splitting"] = node;
        }
    }
    if stream.get("conditional_get").is_some() {
        conditional_get::lower(stream, &mut lowered, path)?;
    }
    if let Some(transforms) = stream.get("transformations") {
        lower_transformations(transforms, &mut lowered, &format!("{path}/transformations"))?;
    }
    if let Some(files) = stream.get("files") {
        // `auth: "inherit"` names the stream's own lowered authenticator, the one its requester sends.
        let inherited = lowered["retriever"]["requester"]
            .get("authenticator")
            .cloned();
        lowered["file_uploader"] =
            files::lower_files(files, &format!("{path}/files"), inherited.as_ref())?;
    }
    // The block is validated here; `lower_validated` keeps it in the source's metadata as the
    // default of every Pipeline that selects the stream.
    if let Some(quality) = stream.get(crate::quality::QUALITY_FIELD) {
        crate::quality::QualityConfig::parse(
            quality,
            &format!("{path}/{}", crate::quality::QUALITY_FIELD),
        )
        .map_err(|errors| {
            let mut first = errors
                .into_iter()
                .next()
                .expect("a failed parse reports a diagnostic");
            first.document = "source";
            first
        })?;
    }
    Ok(lowered)
}

/// The requester of a side request (properties or a schema) that shares the stream's base URL
/// and authentication.
fn endpoint_requester(
    requester: &Value,
    endpoint: &Value,
    path: &str,
) -> Result<Value, Diagnostic> {
    let Some(base) = requester.get("url_base") else {
        return Err(invalid(
            path,
            "A side request needs a base URL; a stream with a complete url cannot have one.",
        ));
    };
    let mut side = json!({
        "type": "HttpRequester",
        "url_base": base,
        "path": endpoint["path"],
        "http_method": endpoint.get("method").and_then(Value::as_str).unwrap_or("GET"),
    });
    if let Some(auth) = requester.get("authenticator") {
        side["authenticator"] = auth.clone();
    }
    Ok(side)
}

fn field_path(document: &Value, stream: &Value, path: &str, key: &str) -> String {
    if stream.get(key).is_some() || document.get(key).is_none() {
        format!("{path}/{key}")
    } else {
        format!("/{key}")
    }
}

fn request_option(name: &Value, location: &str) -> Value {
    json!({"type": "RequestOption", "field_name": name, "inject_into": location})
}

fn require_fields(value: &Value, path: &str, keys: &[&str]) -> Result<(), Diagnostic> {
    for key in keys {
        if value.get(key).is_none() || value[*key].as_str() == Some("") {
            return Err(invalid(
                format!("{path}/{key}"),
                "This strategy requires a value for this field.",
            ));
        }
    }
    Ok(())
}

fn refuse_fields(value: &Value, path: &str, keys: &[&str]) -> Result<(), Diagnostic> {
    for key in keys {
        if value.get(key).is_some() {
            return Err(invalid(
                format!("{path}/{key}"),
                "Field does not apply to a datetime cursor.",
            ));
        }
    }
    Ok(())
}

fn allow_fields(value: &Value, path: &str, keys: &[&str]) -> Result<(), Diagnostic> {
    for key in value.as_object().unwrap().keys() {
        if key != "type" && !keys.contains(&key.as_str()) {
            return Err(invalid(
                format!("{path}/{key}"),
                "Field does not apply to this strategy.",
            ));
        }
    }
    Ok(())
}

/// Whether the request sends no body of its own, or a JSON object, so that a body option can join
/// it: a form, a GraphQL document or a text body has no keys to nest into.
fn json_object_body(body: Option<&Value>) -> bool {
    match body {
        None => true,
        Some(Value::Object(object)) => {
            !(object.len() == 1 && (object.contains_key("form") || object.contains_key("graphql")))
        }
        Some(_) => false,
    }
}

/// The request option a pagination field names: one name, or a path of keys into the JSON body.
/// A path is lowered to `field_path`, which the execution engine merges into the body (an object
/// the body already holds keeps its other keys).
fn pagination_option(
    pagination: &Value,
    key: &str,
    location: &str,
    body: Option<&Value>,
    path: &str,
) -> Result<Value, Diagnostic> {
    let name = &pagination[key];
    let Some(keys) = name.as_array() else {
        return Ok(request_option(name, location));
    };
    let field = format!("{path}/{key}");
    if !(1..=8).contains(&keys.len())
        || keys
            .iter()
            .any(|part| !matches!(part.as_str(), Some(part) if !part.is_empty()))
    {
        return Err(invalid(
            field,
            "A path of body keys holds one to eight non-empty names.",
        ));
    }
    if location != "body_json" {
        return Err(invalid(
            field,
            "A path of body keys needs the option injected into the JSON body: set inject_into (limit_inject_into for limit_param) to body_json.",
        ));
    }
    if !json_object_body(body) {
        return Err(invalid(
            field,
            "A path of body keys needs a request body that is a JSON object, or none; a form, GraphQL or text body has no keys to nest into.",
        ));
    }
    Ok(json!({"type": "RequestOption", "field_path": name, "inject_into": "body_json"}))
}

/// `body` is the request body the stream declares, if any.
fn lower_pagination(
    pagination: &Value,
    path: &str,
    body: Option<&Value>,
) -> Result<Option<Value>, Diagnostic> {
    let kind = pagination["type"].as_str().unwrap();
    let location = pagination["inject_into"]
        .as_str()
        .unwrap_or("request_parameter");
    if pagination.get("limit_inject_into").is_some() && pagination.get("limit_param").is_none() {
        return Err(invalid(
            format!("{path}/limit_inject_into"),
            "limit_inject_into says where the page size goes: set limit_param and page_size.",
        ));
    }
    let mut paginator = json!({"type": "DefaultPaginator"});
    let mut strategy = match kind {
        "none" => {
            allow_fields(pagination, path, &["explicit"])?;
            return Ok((pagination["explicit"] == true).then(|| json!({"type": "NoPagination"})));
        }
        "offset" | "page_number" => {
            let offset = kind == "offset";
            let param = if offset { "offset_param" } else { "page_param" };
            let mut fields = vec![
                "page_size",
                param,
                "limit_param",
                "limit_inject_into",
                "inject_into",
                "stop_on_empty",
                "inject_on_first_request",
            ];
            fields.extend(["reduce_page_size", "reset"]);
            if !offset {
                fields.push("start_page");
            }
            allow_fields(pagination, path, &fields)?;
            require_fields(pagination, path, &[param])?;
            if location == "path" || pagination["stop_on_empty"] == false {
                return Err(unsupported(
                    path,
                    "Count pagination requires a request option and stops on empty pages.",
                ));
            }
            if pagination["stop_on_empty"] == true && pagination.get("page_size").is_some() {
                return Err(unsupported(
                    format!("{path}/stop_on_empty"),
                    "Count pagination with a page size also stops on short pages.",
                ));
            }
            paginator["page_token_option"] =
                pagination_option(pagination, param, location, body, path)?;
            let mut count = json!({
                "type": if offset { "OffsetIncrement" } else { "PageIncrement" }
            });
            match pagination.get("inject_on_first_request") {
                None => count["inject_on_first_request"] = json!(true),
                Some(Value::Null) => {}
                Some(setting) => count["inject_on_first_request"] = setting.clone(),
            }
            copy_fields(pagination, &mut count, &[("start_page", "start_from_page")]);
            count
        }
        "cursor" | "next_url" | "link_header" => {
            let mut fields = vec![
                "page_size",
                "limit_param",
                "limit_inject_into",
                "inject_into",
                "stop_on_empty",
                "stop_condition",
                "reduce_page_size",
                "reset",
            ];
            let expression = match kind {
                "cursor" => {
                    fields.extend(["cursor_path", "param"]);
                    fields.push("expression");
                    pagination_expression(pagination, "cursor_path", path)?
                }
                "next_url" => {
                    fields.push("next_url_path");
                    fields.push("expression");
                    pagination_expression(pagination, "next_url_path", path)?
                }
                _ => "{{ headers.link.next.url }}".to_owned(),
            };
            allow_fields(pagination, path, &fields)?;
            if kind == "cursor" && location != "path" {
                require_fields(pagination, path, &["param"])?;
                paginator["page_token_option"] =
                    pagination_option(pagination, "param", location, body, path)?;
            } else {
                if pagination.get("param").is_some()
                    || (pagination.get("inject_into").is_some() && location != "path")
                {
                    return Err(invalid(path, "Next URLs replace the request path."));
                }
                paginator["page_token_option"] = json!({"type": "RequestPath"});
            }
            let mut cursor = json!({"type": "CursorPagination", "cursor_value": expression});
            if pagination["stop_on_empty"] == true {
                if pagination.get("stop_condition").is_some() {
                    return Err(invalid(
                        path,
                        "Choose a stop condition or stop on empty pages.",
                    ));
                }
                cursor["stop_condition"] = json!("{{ last_page_size == 0 }}");
            }
            copy_fields(
                pagination,
                &mut cursor,
                &[("stop_condition", "stop_condition")],
            );
            cursor
        }
        _ => return Err(invalid(path, "Unknown pagination type.")),
    };
    copy_fields(pagination, &mut strategy, &[("page_size", "page_size")]);
    if pagination.get("limit_param").is_some() {
        require_fields(pagination, path, &["page_size", "limit_param"])?;
        let limit_location = pagination["limit_inject_into"]
            .as_str()
            .unwrap_or("request_parameter");
        paginator["page_size_option"] =
            pagination_option(pagination, "limit_param", limit_location, body, path)?;
    }
    paginator["pagination_strategy"] = strategy;
    Ok(Some(paginator))
}

fn pagination_expression(
    pagination: &Value,
    field: &str,
    path: &str,
) -> Result<String, Diagnostic> {
    match (pagination.get(field), pagination["expression"].as_str()) {
        (Some(segments), None) => Ok(response_expression(segments)),
        (None, Some(expression)) => Ok(expression.to_owned()),
        _ => Err(invalid(
            path,
            "Choose a response path or a cursor expression.",
        )),
    }
}

fn response_expression(path: &Value) -> String {
    let mut expression = String::from("{{ response");
    for segment in path.as_array().unwrap() {
        expression.push('[');
        expression.push_str(&segment.to_string());
        expression.push(']');
    }
    expression.push_str(" }}");
    expression
}

fn lower_incremental(incremental: &Value, path: &str) -> Result<Value, Diagnostic> {
    match incremental.get("type").and_then(Value::as_str) {
        Some("incrementing_count") => {
            allow_fields(
                incremental,
                path,
                &["cursor_field", "start", "start_param", "inject_into"],
            )?;
            require_fields(incremental, path, &["cursor_field"])?;
            if incremental.get("start").is_some_and(Value::is_object) {
                return Err(invalid(
                    format!("{path}/start"),
                    "An incrementing_count cursor starts at a number.",
                ));
            }
            if incremental.get("inject_into").is_some() && incremental.get("start_param").is_none()
            {
                return Err(invalid(
                    format!("{path}/inject_into"),
                    "inject_into applies to start_param; set start_param.",
                ));
            }
            let mut cursor = json!({"type": "IncrementingCountCursor"});
            copy_fields(
                incremental,
                &mut cursor,
                &[("cursor_field", "cursor_field"), ("start", "start_value")],
            );
            if let Some(param) = incremental.get("start_param") {
                let location = incremental["inject_into"]
                    .as_str()
                    .unwrap_or("request_parameter");
                cursor["start_value_option"] = request_option(param, location);
            }
            return Ok(cursor);
        }
        Some("sync_token") => {
            allow_fields(
                incremental,
                path,
                &[
                    "cursor_field",
                    "token_path",
                    "token_param",
                    "completion_condition",
                    "initial_token",
                    "inject_into",
                ],
            )?;
            require_fields(incremental, path, &["token_path", "token_param"])?;
            let location = incremental["inject_into"]
                .as_str()
                .unwrap_or("request_parameter");
            let mut cursor = json!({
                "type": "SyncTokenCursor",
                "token_option": request_option(&incremental["token_param"], location),
            });
            copy_fields(
                incremental,
                &mut cursor,
                &[
                    ("cursor_field", "cursor_field"),
                    ("token_path", "token_path"),
                    ("completion_condition", "completion_condition"),
                    ("initial_token", "initial_token"),
                ],
            );
            return Ok(cursor);
        }
        _ => {}
    }
    require_fields(incremental, path, &["cursor_field", "format", "start"])?;
    refuse_fields(
        incremental,
        path,
        &[
            "token_path",
            "token_param",
            "completion_condition",
            "initial_token",
        ],
    )?;
    let mut cursor = json!({"type": "DatetimeBasedCursor"});
    copy_fields(
        incremental,
        &mut cursor,
        &[
            ("cursor_field", "cursor_field"),
            ("format", "datetime_format"),
            ("read_formats", "cursor_datetime_formats"),
            ("step", "step"),
            ("granularity", "cursor_granularity"),
            ("lookback", "lookback_window"),
            ("is_data_feed", "is_data_feed"),
            ("is_client_side_incremental", "is_client_side_incremental"),
        ],
    );
    for (field, target) in [("start", "start_datetime"), ("end", "end_datetime")] {
        if let Some(bound) = incremental.get(field) {
            if bound.is_number() {
                return Err(invalid(
                    format!("{path}/{field}"),
                    "A datetime cursor takes a date string or template; a number is for an incrementing_count cursor.",
                ));
            }
            cursor[target] = if let Some(template) = bound.get("template") {
                template.clone()
            } else if bound.is_object() {
                let mut definition =
                    json!({"type": "MinMaxDatetime", "datetime": bound["datetime"]});
                copy_fields(bound, &mut definition, &[("format", "datetime_format")]);
                definition
            } else {
                json!({
                    "type": "MinMaxDatetime", "datetime": bound, "datetime_format": incremental["format"]
                })
            };
        }
    }
    let location = incremental["inject_into"]
        .as_str()
        .unwrap_or("request_parameter");
    for (field, target) in [
        ("start_param", "start_time_option"),
        ("end_param", "end_time_option"),
    ] {
        if let Some(param) = incremental.get(field) {
            cursor[target] = request_option(param, location);
        }
    }
    Ok(cursor)
}

fn lower_partitions(
    partitions: &Value,
    streams: &[Value],
    pointers: &[String],
    hidden: &BTreeMap<String, Value>,
    stream: &Value,
    path: &str,
) -> Result<Value, Diagnostic> {
    if let Some(resolve) = partitions.get("resolve") {
        if [
            "values",
            "param",
            "partition_field",
            "inject_into",
            "group_size",
            "deduplicate",
        ]
        .iter()
        .any(|key| partitions.get(key).is_some())
        {
            return Err(invalid(
                path,
                "Choose resolved partitions, or static values with param, inject_into and group_size.",
            ));
        }
        let mut found = streams
            .iter()
            .enumerate()
            .filter(|(_, parent)| parent["name"] == resolve["parent_stream"]);
        let parent = match (found.next(), resolve["parent_stream"].as_str()) {
            (Some((index, parent)), _) => {
                if found.next().is_some() || std::ptr::eq(parent, stream) {
                    return Err(invalid(
                        format!("{path}/resolve/parent_stream"),
                        "Resolve must name a unique, different parent stream.",
                    ));
                }
                json!({"$ref": pointers[index]})
            }
            (None, Some(name)) if hidden.contains_key(name) => hidden[name].clone(),
            _ => {
                return Err(invalid(
                    format!("{path}/resolve/parent_stream"),
                    "Parent stream is not declared in streams or parent_streams.",
                ));
            }
        };
        let mut config = json!({
            "type": "ParentStreamConfig",
            "stream": parent,
            "parent_key": resolve["parent_key"],
            "partition_field": resolve.get("partition_field").unwrap_or(&resolve["param"])
        });
        let location = resolve["inject_into"]
            .as_str()
            .unwrap_or("request_parameter");
        if location != "path" {
            config["request_option"] = request_option(&resolve["param"], location);
        }
        copy_fields(
            resolve,
            &mut config,
            &[
                ("incremental_dependency", "incremental_dependency"),
                ("extra_fields", "extra_fields"),
            ],
        );
        Ok(json!({"type": "SubstreamPartitionRouter", "parent_stream_configs": [config]}))
    } else {
        require_fields(partitions, path, &["values", "param"])?;
        let location = partitions["inject_into"]
            .as_str()
            .unwrap_or("request_parameter");
        if partitions.get("deduplicate").is_some() && partitions.get("group_size").is_none() {
            return Err(invalid(
                format!("{path}/deduplicate"),
                "deduplicate applies to grouped partitions; set group_size.",
            ));
        }
        let mut router = json!({
            "type": "ListPartitionRouter", "values": partitions["values"],
            "cursor_field": partitions.get("partition_field").unwrap_or(&partitions["param"]),
        });
        if location != "path" {
            router["request_option"] = request_option(&partitions["param"], location);
        }
        if let Some(group_size) = partitions.get("group_size") {
            let mut grouped = json!({
                "type": "GroupingPartitionRouter",
                "group_size": group_size,
                "underlying_partition_router": router,
            });
            copy_fields(partitions, &mut grouped, &[("deduplicate", "deduplicate")]);
            return Ok(grouped);
        }
        Ok(router)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::{ExecutionPlan, SyncMode, compile_with_mapper};
    use std::path::Path;

    // Keep the executable fixtures in sync with what users are asked to author.
    fn golden(index: usize) -> Value {
        let reference = include_str!("../../../docs/reference/runnel-manifest.md");
        let yaml = reference.split("```yaml\n").nth(index + 1).unwrap();
        let yaml = yaml.split_once("```").unwrap().0;
        crate::document::parse_document(yaml.as_bytes(), "source", Path::new("manifest.yaml"))
            .unwrap()
    }

    #[test]
    fn every_manifest_of_the_reference_lowers_and_resolves() {
        let reference = include_str!("../../../docs/reference/runnel-manifest.md");
        let mut lowered = 0;
        for block in reference.split("```yaml\n").skip(1) {
            let yaml = block.split_once("```").unwrap().0;
            let document =
                crate::document::parse_document(yaml.as_bytes(), "source", Path::new("m.yaml"))
                    .unwrap();
            if document["kind"] != "manifest" {
                continue;
            }
            let id = document["id"].clone();
            let ir = lower(&document).unwrap_or_else(|error| panic!("{id}: {error}"));
            crate::manifest::resolve(&ir).unwrap_or_else(|error| panic!("{id}: {error:?}"));
            lowered += 1;
        }
        assert!(lowered >= 10, "only {lowered} manifests in the reference");
    }

    fn compile(ir: &Value, pipeline: Value) -> ExecutionPlan {
        let graph = crate::manifest::resolve(ir).unwrap();
        let errors = crate::components::graph_findings(&graph).unwrap();
        assert!(errors.is_empty(), "{errors:?}");
        compile_with_mapper(&graph, &pipeline, None, None).unwrap()
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn import_round_trips_documented_http_components() {
        for index in 0..7 {
            let airbyte = lower(&golden(index)).unwrap();
            let native = import::import_airbyte(airbyte.clone(), "Imported Source", None).unwrap();
            assert_eq!(native["id"], "imported-source");
            assert_eq!(
                crate::manifest::resolve(&airbyte).unwrap()["streams"],
                crate::manifest::resolve(&lower(&native).unwrap()).unwrap()["streams"],
            );
        }
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn imports_native_job_csv_result_without_changing_the_stream() {
        let mut native = golden(3);
        let download = &mut native["streams"][0]["job"]["download"];
        *download = json!({
            "request": download["request"],
            "csv_result": {"preserve_na_values": true}
        });
        let graph = lower(&native).unwrap();
        let imported = import::import_airbyte(graph, "example", None).unwrap();
        assert_eq!(
            imported["streams"][0]["job"]["download"]["csv_result"],
            native["streams"][0]["job"]["download"]["csv_result"]
        );
    }

    #[test]
    fn refuses_wrong_csv_result_and_nested_object_promotion_values() {
        for (fields, field) in [
            (json!({"path": ["*"]}), "path"),
            (json!({"path": ["details"], "prefix": 17}), "prefix"),
            (
                json!({"path": ["details"], "suffix": "{{ config.suffix }}"}),
                "suffix",
            ),
        ] {
            let mut native = golden(0);
            native["streams"][0]["transformations"] = json!({"flatten_object": fields});
            let error = lower(&native).unwrap_err();
            assert_eq!(error.0[0].code, "RNL-MANIFEST-INVALID");
            assert_eq!(
                error.0[0].path,
                format!(
                    "/streams/0/transformations/flatten_object/{field}{}",
                    if field == "path" { "/0" } else { "" }
                )
            );
        }
        let mut native = golden(3);
        native["streams"][0]["job"]["download"]["csv_result"] =
            json!({"preserve_na_values": "yes"});
        let error = lower(&native).unwrap_err();
        assert_eq!(error.0[0].code, "RNL-MANIFEST-INVALID");
        assert_eq!(
            error.0[0].path,
            "/streams/0/job/download/csv_result/preserve_na_values"
        );

        for (field, value) in [
            ("decoder", json!("csv")),
            ("records_path", json!(["rows"])),
            (
                "pagination",
                json!({"type": "cursor", "cursor_path": ["next"], "param": "cursor"}),
            ),
        ] {
            let mut native = golden(3);
            let request = native["streams"][0]["job"]["download"]["request"].clone();
            native["streams"][0]["job"]["download"] = json!({
                "request": request,
                "csv_result": {"preserve_na_values": false},
                field: value,
            });
            let error = lower(&native).unwrap_err();
            assert_eq!(error.0[0].code, "RNL-MANIFEST-INVALID");
            assert_eq!(error.0[0].path, format!("/streams/0/job/download/{field}"));
        }
    }

    #[test]
    fn native_job_refuses_conflicting_and_unknown_fields() {
        let mut native = golden(3);
        native["streams"][0]["job"]["poll"]["statuses"]["failed"] = json!(["ready"]);
        assert_eq!(
            lower(&native).unwrap_err().0[0].path,
            "/streams/0/job/poll/statuses"
        );

        let mut native = golden(3);
        native["streams"][0]["job"]["download"]["decoder"] = json!("csv");
        assert_eq!(
            lower(&native).unwrap_err().0[0].path,
            "/streams/0/job/download/decoder"
        );

        let mut native = golden(3);
        native["streams"][0]["job"]["poll"]["interval_seconds"] = json!(9);
        assert_eq!(
            lower(&native).unwrap_err().0[0].path,
            "/streams/0/job/poll/interval_seconds"
        );
    }

    #[test]
    fn native_files_refuses_unsupported_requests_and_bad_filenames() {
        let mut native = golden(4);
        native["streams"][0]["files"]["request"] = json!({"url": "https://media.example.com/a.opus", "base_url": "https://media.example.com/"});
        assert_eq!(
            lower(&native).unwrap_err().0[0].path,
            "/streams/0/files/request/base_url"
        );

        // A URL with no record in it would fetch one file for every record.
        let mut native = golden(4);
        native["streams"][0]["files"]["request"] =
            json!({"url": "https://media.example.com/a.opus"});
        native["streams"][0]["files"]
            .as_object_mut()
            .unwrap()
            .remove("url_path");
        assert_eq!(
            lower(&native).unwrap_err().0[0].path,
            "/streams/0/files/request/url"
        );

        // `inherit` needs a stream auth to inherit; golden(4) has none.
        let mut native = golden(4);
        native["streams"][0]["files"]["auth"] = json!("inherit");
        assert_eq!(
            lower(&native).unwrap_err().0[0].path,
            "/streams/0/files/auth"
        );

        let mut native = golden(4);
        native["streams"][0]["files"]["filename"] = json!("constant.bin");
        assert_eq!(
            lower(&native).unwrap_err().0[0].path,
            "/streams/0/files/filename"
        );
    }

    #[test]
    fn native_files_lowers_a_templated_request_and_the_inherited_auth() {
        let mut native = golden(4);
        native["streams"][0]["auth"] = json!({"type": "bearer", "token": "{{ config.api_token }}"});
        native["streams"][0]["files"] = json!({
            "filename": "{{ record.id }}.opus",
            "request": {
                "url": "https://media.example.com/files/{{ record.id }}.opus",
                "params": {"fmt": "opus"},
                "headers": {"X-Tenant": "{{ config.tenant }}"}
            },
            "auth": "inherit"
        });
        let lowered = lower(&native).unwrap();
        let uploader = &lowered["streams"][0]["file_uploader"];
        assert_eq!(
            uploader["requester"]["url_base"],
            "https://media.example.com/files/{{ record.id }}.opus"
        );
        assert_eq!(uploader["requester"]["request_parameters"]["fmt"], "opus");
        assert_eq!(
            uploader["requester"]["request_headers"]["X-Tenant"],
            "{{ config.tenant }}"
        );
        // The file names the stream's authenticator by reference, never a copy of its declaration.
        assert_eq!(uploader["inherit_authenticator"], json!(true));
        assert!(uploader["requester"].get("authenticator").is_none());
        assert!(lowered["streams"][0]["retriever"]["requester"]["authenticator"].is_object());
    }

    #[test]
    fn native_files_lowers_an_api_key_in_a_header_and_an_explicit_get() {
        let mut native = golden(4);
        native["streams"][0]["files"] = json!({
            "filename": "{{ record.id }}.opus",
            "request": {"url": "https://media.example.com/files/{{ record.id }}.opus"},
            "auth": {"type": "api_key", "header": "X-Key", "token": "{{ config.api_token }}"}
        });
        let lowered = lower(&native).unwrap();
        let authenticator = &lowered["streams"][0]["file_uploader"]["requester"]["authenticator"];
        assert_eq!(authenticator["inject_into"]["inject_into"], "header");
        assert_eq!(authenticator["inject_into"]["field_name"], "X-Key");

        // `method` keeps an explicit GET of a url_path file; a request names its own method.
        let mut native = golden(4);
        native["streams"][0]["files"]["url_path"] = json!(["file", "url"]);
        native["streams"][0]["files"]
            .as_object_mut()
            .unwrap()
            .remove("request");
        native["streams"][0]["files"]["method"] = json!("GET");
        let lowered = lower(&native).unwrap();
        assert_eq!(
            lowered["streams"][0]["file_uploader"]["requester"]["http_method"],
            "GET"
        );
        native["streams"][0]["files"]["request"] = json!({"url": "https://media.example.com/a"});
        native["streams"][0]["files"]
            .as_object_mut()
            .unwrap()
            .remove("url_path");
        assert_eq!(
            lower(&native).unwrap_err().0[0].path,
            "/streams/0/files/method"
        );
    }

    #[test]
    fn native_files_lowers_a_list_of_files_and_refuses_it_with_a_request() {
        let mut native = golden(4);
        native["streams"][0]["files"] = json!({
            "filename": "{{ record.id }}.opus",
            "list_path": ["attachments"],
            "url_path": ["url"]
        });
        let lowered = lower(&native).unwrap();
        let uploader = &lowered["streams"][0]["file_uploader"];
        assert_eq!(
            uploader["list_extractor"],
            json!({"type": "DpathExtractor", "field_path": ["attachments"]})
        );
        assert_eq!(
            uploader["download_target_extractor"],
            json!({"type": "DpathExtractor", "field_path": ["url"]})
        );

        let mut native = golden(4);
        native["streams"][0]["files"] = json!({
            "filename": "{{ record.id }}.opus",
            "list_path": ["attachments"],
            "request": {"url": "https://media.example.com/{{ record.id }}.opus"}
        });
        assert_eq!(
            lower(&native).unwrap_err().0[0].path,
            "/streams/0/files/list_path"
        );
    }

    #[test]
    fn native_job_refuses_the_recovery_options_it_would_drop() {
        for (key, value) in [
            ("reset", json!({"after_records": 3})),
            ("reduce_page_size", json!({"min_page_size": 1})),
        ] {
            let mut native = golden(3);
            native["streams"][0]["job"]["download"]["pagination"] = json!({
                "type": "offset", "offset_param": "offset", "limit_param": "limit",
                "page_size": 10, key: value
            });
            let refused = lower(&native).unwrap_err();
            assert!(
                refused.0[0]
                    .path
                    .starts_with("/streams/0/job/download/pagination"),
                "{key}: {}",
                refused.0[0].path
            );
        }
    }

    #[test]
    fn native_job_keeps_its_records_and_paths_under_the_job() {
        let mut native = golden(3);
        native["streams"][0]["records_path"] = json!(["items"]);
        assert_eq!(
            lower(&native).unwrap_err().0[0].path,
            "/streams/0/records_path"
        );

        let mut native = golden(3);
        native["streams"][0]["job"]["poll"]["status_path"] = json!([]);
        assert_eq!(
            lower(&native).unwrap_err().0[0].path,
            "/streams/0/job/poll/status_path"
        );

        let mut native = golden(3);
        native["streams"][0]["job"]["target_path"] = json!([]);
        assert_eq!(
            lower(&native).unwrap_err().0[0].path,
            "/streams/0/job/target_path"
        );
    }

    #[test]
    fn native_job_writes_its_status_map_without_a_type() {
        let lowered = lower(&golden(3)).unwrap();
        assert_eq!(
            lowered["streams"][0]["retriever"]["status_mapping"],
            json!({
                "running": ["QUEUED"], "completed": ["READY"],
                "failed": ["ERROR"], "timeout": ["EXPIRED"]
            })
        );
    }

    #[test]
    fn native_files_refuses_an_empty_or_templated_url_path() {
        let mut native = golden(4);
        native["streams"][0]["files"]["url_path"] = json!([]);
        assert_eq!(
            lower(&native).unwrap_err().0[0].path,
            "/streams/0/files/url_path"
        );

        let mut native = golden(4);
        native["streams"][0]["files"]["url_path"] = json!(["{{ config.host }}", "url"]);
        assert!(
            lower(&native).unwrap_err().0[0]
                .path
                .starts_with("/streams/0/files/url_path")
        );
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn import_refuses_what_the_native_job_and_files_blocks_cannot_say() {
        let mut airbyte = lower(&golden(4)).unwrap();
        airbyte["streams"][0]["file_uploader"]["requester"]["request_parameters"] =
            json!({"scope": "all"});
        let failure = import::import_airbyte(airbyte, "Imported Source", None).unwrap_err();
        assert_eq!(failure.0[0].code, "RNL-IMPORT-UNSUPPORTED");
        assert_eq!(
            failure.0[0].path,
            "/streams/0/file_uploader/requester/request_parameters"
        );

        // The engine takes a job's records from its download extractor only.
        let mut airbyte = lower(&golden(3)).unwrap();
        let retriever = &mut airbyte["streams"][0]["retriever"];
        retriever
            .as_object_mut()
            .unwrap()
            .remove("download_extractor");
        retriever["record_selector"]["extractor"]["field_path"] = json!(["items"]);
        let failure = import::import_airbyte(airbyte, "Imported Source", None).unwrap_err();
        assert_eq!(failure.0[0].code, "RNL-IMPORT-UNSUPPORTED");
        assert_eq!(
            failure.0[0].path,
            "/streams/0/retriever/record_selector/extractor"
        );
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn round_trips_incremental_cursor_with_offset_pagination_and_header_auth() {
        let mut manifest = golden(1);
        manifest["config_schema"]["properties"]["api_key"] = json!({"type": "string"});
        manifest["auth"] = json!({
            "type": "api_key", "header": "X-Api-Key", "token": "{{ config.api_key }}"
        });
        manifest["streams"][0]["pagination"] = json!({
            "type": "offset", "offset_param": "offset", "limit_param": "limit", "page_size": 50,
            "inject_on_first_request": true, "inject_into": "request_parameter"
        });
        let airbyte = lower(&manifest).unwrap();
        let native = import::import_airbyte(airbyte.clone(), "combined-source", None).unwrap();
        let stream = &native["streams"][0];
        assert_eq!(stream["incremental"]["cursor_field"], "date");
        assert_eq!(stream["pagination"], manifest["streams"][0]["pagination"]);
        assert_eq!(stream["auth"], manifest["auth"]);

        let lowered = lower(&native).unwrap();
        assert_eq!(
            crate::manifest::resolve(&airbyte).unwrap()["streams"],
            crate::manifest::resolve(&lowered).unwrap()["streams"]
        );
        let plan = compile(
            &lowered,
            json!({
                "config": {"start_date": "2024-02-29", "end_date": "2024-03-01"},
                "secrets": {"api_key": "projects/test/secrets/api-key/versions/1"},
                "streams": [{"name": "nasa_apod", "sync_mode": "incremental"}]
            }),
        );
        let streams = plan.discover_streams();
        assert_eq!(streams[0].cursor_field.as_deref(), Some("date"));
        assert!(
            streams[0]
                .supported_sync_modes
                .contains(&SyncMode::Incremental)
        );
    }

    /// A key the compiler cannot read would compile as a stream without one, so the load refuses
    /// it with the path of the field, in every build.
    #[test]
    fn a_primary_key_the_compiler_cannot_read_is_refused_at_the_field() {
        for key in [
            json!(["id", "id"]),
            json!(["id", ["account", "id"]]),
            json!([["id"], ["id"]]),
            json!(["id", ["id"]]),
            json!([[]]),
            json!([""]),
            json!(7),
        ] {
            let mut document = golden(0);
            document["streams"][0]["primary_key"] = key.clone();
            let failure = lower(&document).expect_err(&format!("{key} is refused"));
            let text = format!("{failure:?}");
            assert!(text.contains("/streams/0"), "{key}: {text}");
            assert!(text.contains("RNL-MANIFEST-INVALID"), "{key}: {text}");
        }
        for key in [
            json!("id"),
            json!(["id"]),
            json!(["id", "account"]),
            json!([["account", "id"]]),
            json!([["account", "id"], ["id"]]),
            json!([]),
        ] {
            let mut document = golden(0);
            document["streams"][0]["primary_key"] = key.clone();
            lower(&document).unwrap_or_else(|error| panic!("{key} is accepted: {error:?}"));
        }
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn import_preserves_per_stream_base_and_complete_urls() {
        let mut airbyte = lower(&golden(0)).unwrap();
        let mut second = airbyte["streams"][0].clone();
        second["name"] = json!("second");
        second["retriever"]["requester"]["url_base"] = json!("https://other.example/");
        let mut third = second.clone();
        third["name"] = json!("third");
        let requester = third["retriever"]["requester"].as_object_mut().unwrap();
        requester.remove("url_base");
        requester.remove("path");
        requester.insert("url".into(), json!("https://third.example/records"));
        airbyte["streams"]
            .as_array_mut()
            .unwrap()
            .extend([second, third]);

        let native = import::import_airbyte(airbyte.clone(), "source", None).unwrap();
        assert_eq!(native["streams"][1]["base_url"], "https://other.example/");
        assert_eq!(native["streams"][2]["url"], "https://third.example/records");
        assert_eq!(
            crate::manifest::resolve(&airbyte).unwrap()["streams"],
            crate::manifest::resolve(&lower(&native).unwrap()).unwrap()["streams"]
        );
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn import_preserves_incremental_bound_formats() {
        let mut airbyte = lower(&golden(1)).unwrap();
        let cursor = &mut airbyte["streams"][0]["incremental_sync"];
        cursor["start_datetime"] = json!({"type": "MinMaxDatetime", "datetime": "2024-01-01"});
        cursor["end_datetime"] = json!({
            "type": "MinMaxDatetime", "datetime": "2024/12/31", "datetime_format": "%Y/%m/%d"
        });
        cursor["cursor_datetime_formats"] = json!(["%Y-%m-%d"]);
        let native = import::import_airbyte(airbyte.clone(), "source", None).unwrap();
        assert_eq!(
            native["streams"][0]["incremental"]["start"]["datetime"],
            "2024-01-01"
        );
        assert_eq!(
            native["streams"][0]["incremental"]["end"]["format"],
            "%Y/%m/%d"
        );
        assert_eq!(
            crate::manifest::resolve(&airbyte).unwrap()["streams"],
            crate::manifest::resolve(&lower(&native).unwrap()).unwrap()["streams"]
        );
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn import_preserves_cursor_definition_sha256_and_checkpoint_identity() {
        let mut airbyte = lower(&golden(1)).unwrap();
        let mut stream = airbyte["streams"][0].take();
        let retriever = stream["retriever"].as_object_mut().unwrap();
        retriever.remove("decoder");
        retriever.insert("paginator".into(), json!({"type": "NoPagination"}));
        stream["primary_key"] = json!("date");
        stream["incremental_sync"]["start_datetime"] = json!("{{ config.start_date }}");
        stream["incremental_sync"]["cursor_datetime_formats"] = json!(["%Y-%m-%d"]);
        airbyte["definitions"] = json!({"apod": stream});
        airbyte["streams"][0] = json!({"$ref": "#/definitions/apod"});

        let native = import::import_airbyte(airbyte.clone(), "apod", None).unwrap();
        let yaml = serde_saphyr::to_string(&native).unwrap();
        let native =
            crate::document::parse_document(yaml.as_bytes(), "source", Path::new("native.yaml"))
                .unwrap();
        let before = crate::manifest::resolve(&airbyte).unwrap();
        let after = crate::manifest::resolve(&lower(&native).unwrap()).unwrap();
        let selection = json!({"name": "nasa_apod", "sync_mode": "incremental"});
        let descriptor = crate::document::stream_descriptor(&selection).unwrap();
        let pipeline = json!({"source_identity": "test/nasa", "streams": [selection.clone()]});
        let original_cursor =
            crate::validation::cursor_identity(&before, std::slice::from_ref(&selection)).unwrap();
        let migrated_cursor = crate::validation::cursor_identity(&after, &[selection]).unwrap();
        assert_eq!(original_cursor, migrated_cursor);
        let original_checkpoint =
            crate::validation::stream_cursor_identity(&before, &descriptor, &pipeline, "0.1.0")
                .unwrap();
        let migrated_checkpoint = crate::validation::stream_cursor_identity(
            &after,
            &descriptor,
            &pipeline,
            native["version"].as_str().unwrap(),
        )
        .unwrap();
        assert_eq!(
            original_checkpoint.cursor_definition_sha256,
            migrated_checkpoint.cursor_definition_sha256
        );
        assert_eq!(original_checkpoint, migrated_checkpoint);

        let mut changed = after;
        changed["streams"][0]["incremental_sync"]["cursor_field"] = json!("updated_at");
        let changed_checkpoint =
            crate::validation::stream_cursor_identity(&changed, &descriptor, &pipeline, "0.1.0")
                .unwrap();
        assert_ne!(
            original_checkpoint.cursor_definition_sha256,
            changed_checkpoint.cursor_definition_sha256
        );
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn import_refuses_cursor_settings_it_cannot_preserve() {
        let mut airbyte = lower(&golden(1)).unwrap();
        airbyte["streams"][0]["incremental_sync"]["is_compare_strictly"] = json!(true);
        let error = import::import_airbyte(airbyte, "apod", None).unwrap_err();
        assert_eq!(error.0[0].code, "RNL-IMPORT-UNSUPPORTED");
        assert_eq!(
            error.0[0].path,
            "/streams/0/incremental_sync/is_compare_strictly"
        );
    }

    #[test]
    fn pokeapi_preserves_offset_pagination_and_schema() {
        let manifest = golden(0);
        let ir = lower(&manifest).unwrap();
        assert_eq!(ir["type"], "DeclarativeSource");
        assert_eq!(ir["version"], manifest["version"]);
        assert_eq!(ir["metadata"]["runnel_manifest_id"], "pokeapi");
        assert_eq!(
            ir["spec"]["connection_specification"],
            manifest["config_schema"]
        );
        let retriever = &ir["streams"][0]["retriever"];
        assert_eq!(
            retriever["requester"]["url_base"],
            "https://pokeapi.co/api/v2/"
        );
        assert_eq!(retriever["requester"]["path"], "pokemon");
        assert_eq!(retriever["requester"]["authenticator"]["type"], "NoAuth");
        assert_eq!(
            retriever["record_selector"]["extractor"]["field_path"],
            json!(["results"])
        );
        assert_eq!(
            retriever["paginator"],
            json!({
                "type": "DefaultPaginator",
                "pagination_strategy": {
                    "type": "OffsetIncrement",
                    "page_size": "{{ config.page_size }}",
                    "inject_on_first_request": true
                },
                "page_token_option": {
                    "type": "RequestOption", "field_name": "offset", "inject_into": "request_parameter"
                },
                "page_size_option": {
                    "type": "RequestOption", "field_name": "limit", "inject_into": "request_parameter"
                }
            })
        );
        let plan = compile(
            &ir,
            json!({
                "config": {"page_size": 200},
                "streams": [{"name": "pokemon", "sync_mode": "full_refresh"}]
            }),
        );
        let streams = plan.discover_streams();
        assert_eq!(streams.len(), 1);
        assert_eq!(streams[0].name, "pokemon");
        assert_eq!(
            streams[0].json_schema.as_ref(),
            manifest["streams"][0].get("schema")
        );
        assert_eq!(streams[0].supported_sync_modes, [SyncMode::FullRefresh]);
    }

    #[test]
    fn nasa_apod_preserves_incremental_window_and_primary_key() {
        let manifest = golden(1);
        let ir = lower(&manifest).unwrap();
        let cursor = &ir["streams"][0]["incremental_sync"];
        assert_eq!(cursor["type"], "DatetimeBasedCursor");
        assert_eq!(cursor["datetime_format"], "%Y-%m-%d");
        assert_eq!(
            cursor["start_datetime"]["datetime"],
            "{{ config.start_date }}"
        );
        assert_eq!(cursor["end_datetime"]["datetime"], "{{ config.end_date }}");
        assert_eq!(cursor["step"], "P10D");
        assert_eq!(cursor["cursor_granularity"], "P1D");
        assert_eq!(
            cursor["start_time_option"],
            request_option(&json!("start_date"), "request_parameter")
        );
        assert_eq!(
            cursor["end_time_option"],
            request_option(&json!("end_date"), "request_parameter")
        );

        let plan = compile(
            &ir,
            json!({
                "config": {"start_date": "2026-01-01", "end_date": "2026-01-21"},
                "streams": [{"name": "nasa_apod", "sync_mode": "incremental"}]
            }),
        );
        let streams = plan.discover_streams();
        assert_eq!(streams.len(), 1);
        assert_eq!(streams[0].cursor_field.as_deref(), Some("date"));
        assert!(
            streams[0]
                .supported_sync_modes
                .contains(&SyncMode::Incremental)
        );
        assert_eq!(streams[0].primary_key, vec![vec!["date".to_owned()]]);
    }

    #[test]
    fn oauth_client_credentials_and_resolved_partitions_compile_together() {
        let ir = lower(&golden(2)).unwrap();
        let auth = &ir["streams"][0]["retriever"]["requester"]["authenticator"];
        assert_eq!(
            *auth,
            json!({
                "type": "OAuthAuthenticator", "grant_type": "client_credentials",
                "token_refresh_endpoint": "https://auth.example.com/oauth/token",
                "client_id": "{{ config.client_id }}", "client_secret": "{{ config.client_secret }}"
            })
        );
        let messages = &ir["streams"][1]["retriever"];
        assert_eq!(messages["requester"]["authenticator"], *auth);
        assert_eq!(
            messages["requester"]["path"],
            "surveys/{{ stream_partition.survey_id }}/messages"
        );
        assert_eq!(
            messages["partition_router"],
            json!({
                "type": "SubstreamPartitionRouter",
                "parent_stream_configs": [{
                    "type": "ParentStreamConfig", "stream": {"$ref": "#/streams/0"},
                    "parent_key": "id", "partition_field": "survey_id"
                }]
            })
        );
        let plan = compile(
            &ir,
            json!({
                "config": {"client_id": "example-client"},
                "secrets": {"client_secret": "projects/test/secrets/client/versions/1"},
                "streams": [{"name": "messages", "sync_mode": "full_refresh"}]
            }),
        );
        assert_eq!(plan.discover_streams().len(), 2);
        let selected = plan.selected_stream_descriptors();
        assert_eq!(selected.len(), 1);
        assert_eq!(
            plan.discover_streams_by_index()[&selected[0].source_index].name,
            "messages"
        );
    }

    #[test]
    fn validates_native_fields_and_preserves_error_locations() {
        let mut manifest = golden(0);
        manifest["streams"][0]["pagination"]["page_size"] = json!({"unexpected": 1});
        let error = lower(&manifest).unwrap_err();
        assert_eq!(error.0[0].code, "RNL-MANIFEST-INVALID");
        assert_eq!(error.0[0].path, "/streams/0/pagination/page_size");

        let mut manifest = golden(2);
        manifest["streams"][1]["partitions"]["resolve"]["parent_stream"] = json!("missing");
        let error = lower(&manifest).unwrap_err();
        assert_eq!(
            error.0[0].path,
            "/streams/1/partitions/resolve/parent_stream"
        );

        let mut manifest = golden(0);
        manifest["streams"][0]["pagination"] = json!({"type": "auto"});
        let error = lower(&manifest).unwrap_err();
        assert_eq!(error.0[0].code, "RNL-MANIFEST-INVALID");
        assert_eq!(error.0[0].path, "/streams/0/pagination/type");

        let mut manifest = golden(0);
        manifest["streams"][0]["pagination"]["stop_on_empty"] = json!(true);
        let error = lower(&manifest).unwrap_err();
        assert_eq!(error.0[0].code, "RNL-MANIFEST-UNSUPPORTED");
        assert_eq!(error.0[0].path, "/streams/0/pagination/stop_on_empty");
    }

    #[test]
    fn headers_are_inherited_and_stream_overrides_take_precedence() {
        let mut manifest = golden(2);
        manifest["headers"] = json!({"X-Shared": "shared", "X-Override": "default"});
        manifest["streams"][1]["headers"] = json!({"x-override": "{{ config.override }}"});
        manifest["streams"][1]["auth"] = json!({"type": "none"});
        let ir = lower(&manifest).unwrap();
        let parent = &ir["streams"][0]["retriever"]["requester"];
        let child = &ir["streams"][1]["retriever"]["requester"];
        assert_eq!(parent["request_headers"], manifest["headers"]);
        assert_eq!(
            child["request_headers"],
            json!({
                "X-Shared": "shared", "x-override": "{{ config.override }}"
            })
        );
        assert_eq!(child["authenticator"]["type"], "NoAuth");
    }

    #[test]
    fn lower_decoders_and_typed_bodies() {
        let mut manifest = golden(5);
        let ir = lower(&manifest).unwrap();
        assert_eq!(
            ir["streams"][0]["retriever"]["decoder"],
            json!({"type": "CsvDecoder", "delimiter": ";", "encoding": "utf-8"})
        );
        assert_eq!(
            ir["streams"][1]["retriever"]["decoder"],
            json!({"type": "JsonItemsDecoder", "items_path": "data.items"})
        );
        assert_eq!(
            ir["streams"][1]["retriever"]["requester"]["request_body"],
            json!({"type": "RequestBodyGraphQL", "value": {"query": "{ items { id name } }"}})
        );
        assert_eq!(
            ir["streams"][2]["retriever"]["decoder"],
            json!({"type": "IterableDecoder"})
        );
        assert_eq!(
            ir["streams"][2]["retriever"]["requester"]["request_body"],
            json!({"type": "RequestBodyUrlEncodedForm", "value": {"format": "json"}})
        );
        manifest["streams"][0]["decoder"] = json!({"type": "json_items"});
        assert!(lower(&manifest).is_err());
    }

    #[test]
    fn lower_requester_and_selector_options() {
        let mut manifest = golden(1);
        manifest["schemas"] = json!({"Item": {"type": "object"}});
        manifest["streams"][0]["use_cache"] = json!(true);
        manifest["streams"][0]["transform_before_filtering"] = json!(true);
        manifest["streams"][0]["schema_normalization"] = json!("default");
        let ir = lower(&manifest).unwrap();
        assert_eq!(ir["schemas"]["Item"], json!({"type": "object"}));
        assert_eq!(
            ir["streams"][0]["retriever"]["requester"]["use_cache"],
            json!(true)
        );
        assert_eq!(
            ir["streams"][0]["retriever"]["record_selector"]["transform_before_filtering"],
            json!(true)
        );
        assert_eq!(
            ir["streams"][0]["retriever"]["record_selector"]["schema_normalization"],
            json!("Default")
        );
    }

    /// A manifest of one stream over an incrementing cursor, `edit` applied to the stream.
    fn conditional_manifest(edit: impl FnOnce(&mut Value)) -> Value {
        let mut manifest = json!({
            "api_version": "runnel/v1", "kind": "manifest", "id": "snapshot", "version": "0.1.0",
            "base_url": "https://feeds.example/",
            "streams": [{
                "name": "snapshot", "path": "snapshot", "records_path": ["entity"],
                "incremental": {"type": "incrementing_count", "cursor_field": "taken_at", "start": 0},
                "conditional_get": true,
                "schema": {"type": "object", "properties": {"id": {"type": "string"}}}
            }]
        });
        edit(&mut manifest["streams"][0]);
        manifest
    }

    #[test]
    fn lower_conditional_get_to_the_retriever_key() {
        let ir = lower(&conditional_manifest(|_| {})).unwrap();
        assert_eq!(
            ir["streams"][0]["retriever"]["conditional_get"],
            json!(true)
        );
        let ir = lower(&conditional_manifest(|stream| {
            stream.as_object_mut().unwrap().remove("conditional_get");
        }))
        .unwrap();
        assert!(
            ir["streams"][0]["retriever"]
                .get("conditional_get")
                .is_none()
        );
    }

    #[test]
    fn conditional_get_is_refused_for_what_is_not_one_request_of_an_incrementing_cursor() {
        let refuses = |edit: &dyn Fn(&mut Value)| {
            let failure = lower(&conditional_manifest(|stream| edit(stream))).unwrap_err();
            assert!(
                failure
                    .0
                    .iter()
                    .all(|diagnostic| diagnostic.path.starts_with("/streams/0")),
                "{failure}"
            );
        };
        refuses(&|stream| {
            stream["pagination"] =
                json!({"type": "offset", "offset_param": "o", "limit_param": "l", "page_size": 10});
        });
        refuses(&|stream| stream["method"] = json!("POST"));
        refuses(&|stream| stream["body"] = json!({"form": {"a": "b"}}));
        refuses(&|stream| {
            stream["incremental"] = json!({
                "cursor_field": "updated_at", "format": "%Y-%m-%d", "start": "2026-01-01"
            });
        });
        refuses(&|stream| {
            stream.as_object_mut().unwrap().remove("incremental");
        });
        // The schema takes `true` and nothing else.
        let mut manifest = conditional_manifest(|stream| stream["conditional_get"] = json!(false));
        assert!(lower(&manifest).is_err());
        manifest["streams"][0]["conditional_get"] = json!("yes");
        assert!(lower(&manifest).is_err());
    }

    #[test]
    fn lower_transforms_partitions_and_cursor_options() {
        let mut manifest = golden(1);
        manifest["streams"][0]["incremental"] = json!({
            "cursor_field": "updated_at",
            "format": "%Y-%m-%dT%H:%M:%SZ",
            "start": "2026-01-01T00:00:00Z",
            "is_data_feed": true,
            "is_client_side_incremental": true
        });
        manifest["streams"][0]["partitions"] = json!({
            "values": ["a", "b"],
            "param": "region",
            "inject_into": "header"
        });
        manifest["streams"][0]["transformations"] = json!({
            "add_fields": {
                "meta.source": {"value": "api", "value_type": "string"},
                "meta.version": {"value": "1", "value_type": "integer"}
            },
            "add_fields_condition": "{{ record.active }}",
            "remove_fields": ["secret.token"]
        });
        let ir = lower(&manifest).unwrap();
        let cursor = &ir["streams"][0]["incremental_sync"];
        assert_eq!(cursor["is_data_feed"], json!(true));
        assert_eq!(cursor["is_client_side_incremental"], json!(true));
        assert_eq!(
            ir["streams"][0]["retriever"]["partition_router"]["request_option"]["inject_into"],
            json!("header")
        );
        let transforms = ir["streams"][0]["transformations"].as_array().unwrap();
        assert_eq!(transforms[0]["type"], "AddFields");
        assert_eq!(transforms[0]["condition"], "{{ record.active }}");
        assert_eq!(
            transforms[0]["fields"][0]["path"],
            json!(["meta", "source"])
        );
        assert_eq!(transforms[0]["fields"][0]["value_type"], json!("string"));
        assert_eq!(transforms[1]["type"], "RemoveFields");
        assert_eq!(
            transforms[1]["field_pointers"],
            json!([["secret", "token"]])
        );
    }

    #[test]
    fn lower_retry_rules_and_backoff_strategies() {
        let mut manifest = golden(1);
        manifest["retry"] = json!({
            "max_attempts": 4,
            "backoff": [
                {"constant": {"delay_seconds": 2, "jitter_seconds": 0.5}},
                {"exponential": {"factor": 5}},
                {"from_header": {"header": "Retry-After", "regex": "(\\d+)", "max_wait_seconds": 60}},
                {"until_header": {"header": "X-RateLimit-Reset", "min_wait": 1}},
                {"from_response": {"wait_seconds": "{{ response.retry_in }}", "max_wait_seconds": 30}}
            ],
            "rules": [
                {"action": "retry", "http_codes": [429, 503]},
                {"action": "ignore", "http_codes": [404], "error_message_contains": "not found"},
                {"action": "reduce_page_size", "http_codes": [413], "failure_type": "transient_error"}
            ]
        });
        manifest["streams"][0]["pagination"] = json!({
            "type": "offset", "offset_param": "offset", "limit_param": "limit",
            "page_size": 10, "reduce_page_size": {"min_page_size": 1}
        });
        let ir = lower(&manifest).unwrap();
        assert_eq!(
            ir["streams"][0]["retriever"]["requester"]["error_handler"],
            json!({
                "type": "DefaultErrorHandler",
                "max_retries": 3,
                "backoff_strategies": [
                    {"type": "ConstantBackoffStrategy", "backoff_time_in_seconds": 2, "jitter_range_in_seconds": 0.5},
                    {"type": "ExponentialBackoffStrategy", "factor": 5},
                    {"type": "WaitTimeFromHeader", "header": "Retry-After", "regex": "(\\d+)", "max_waiting_time_in_seconds": 60},
                    {"type": "WaitUntilTimeFromHeader", "header": "X-RateLimit-Reset", "min_wait": 1},
                    {"type": "WaitTimeFromResponse", "wait_time_in_seconds": "{{ response.retry_in }}", "max_waiting_time_in_seconds": 30}
                ],
                "response_filters": [
                    {"type": "HttpResponseFilter", "action": "RETRY", "http_codes": [429, 503]},
                    {"type": "HttpResponseFilter", "action": "IGNORE", "http_codes": [404], "error_message_contains": "not found"},
                    {"type": "HttpResponseFilter", "action": "REDUCE_PAGE_SIZE", "http_codes": [413], "failure_type": "transient_error"}
                ]
            })
        );
        compile(
            &ir,
            json!({
                "config": {"start_date": "2026-01-01", "end_date": "2026-01-02"},
                "streams": [{"name": "nasa_apod", "sync_mode": "full_refresh"}]
            }),
        );
    }

    #[test]
    fn lower_composite_retry_handlers() {
        let mut manifest = golden(1);
        manifest["retry"] = json!({"handlers": [
            {"max_attempts": 2, "rules": [{"action": "success", "http_codes": [404]}]},
            {"backoff": [{"constant": {"delay_seconds": 1}}]}
        ]});
        let ir = lower(&manifest).unwrap();
        assert_eq!(
            ir["streams"][0]["retriever"]["requester"]["error_handler"],
            json!({"type": "CompositeErrorHandler", "error_handlers": [
                {"type": "DefaultErrorHandler", "max_retries": 1, "response_filters": [
                    {"type": "HttpResponseFilter", "action": "SUCCESS", "http_codes": [404]}
                ]},
                {"type": "DefaultErrorHandler", "backoff_strategies": [
                    {"type": "ConstantBackoffStrategy", "backoff_time_in_seconds": 1}
                ]}
            ]})
        );
        manifest["retry"]["max_attempts"] = json!(3);
        assert!(
            lower(&manifest).is_err(),
            "handlers excludes the other retry keys"
        );
    }

    #[test]
    fn lower_jwt_selective_and_oauth_password_authenticators() {
        let mut manifest = golden(1);
        manifest["auth"] = json!({
            "type": "selective",
            "selection_path": ["auth_mode"],
            "authenticators": {
                "jwt": {
                    "type": "jwt",
                    "secret_key": "{{ config.jwt_secret }}",
                    "algorithm": "HS256"
                },
                "password": {
                    "type": "oauth2_password",
                    "token_url": "https://auth.example.com/token",
                    "username": "user",
                    "password": "{{ config.password }}"
                }
            }
        });
        let ir = lower(&manifest).unwrap();
        let auth = &ir["streams"][0]["retriever"]["requester"]["authenticator"];
        assert_eq!(auth["type"], "SelectiveAuthenticator");
        assert_eq!(auth["authenticators"]["jwt"]["type"], "JwtAuthenticator");
        assert_eq!(
            auth["authenticators"]["password"]["type"],
            "OAuthAuthenticator"
        );
        assert_eq!(auth["authenticators"]["password"]["grant_type"], "password");
        assert_eq!(
            auth["authenticators"]["password"]["refresh_request_body"],
            json!({"username": "user", "password": "{{ config.password }}"})
        );
        assert_eq!(auth["authenticators"]["jwt"]["algorithm"], "HS256");
        assert_eq!(auth["authenticator_selection_path"], json!(["auth_mode"]));
    }

    #[test]
    fn lower_api_budget_rate_policies() {
        let mut manifest = golden(1);
        manifest["api_budget"] = json!({
            "policies": [
                {
                    "type": "moving_window",
                    "rates": [{"limit": 100, "window": "PT60S"}],
                    "matchers": [{"method": "GET", "path_pattern": ".*/items$", "weight": 2}]
                },
                {"type": "fixed_window", "max_requests": 5, "window": "PT1M"},
                {"type": "unlimited"}
            ]
        });
        let ir = lower(&manifest).unwrap();
        assert_eq!(
            ir["api_budget"],
            json!({"type": "HTTPAPIBudget", "policies": [
                {"type": "MovingWindowCallRatePolicy",
                 "rates": [{"limit": 100, "interval": "PT60S"}],
                 "matchers": [{"type": "HttpRequestRegexMatcher", "method": "GET",
                               "url_path_pattern": ".*/items$", "weight": 2}]},
                {"type": "FixedWindowCallRatePolicy", "call_limit": 5, "period": "PT1M", "matchers": []},
                {"type": "UnlimitedCallRatePolicy", "matchers": []}
            ]})
        );
    }

    #[test]
    fn lower_concurrency() {
        let mut manifest = golden(1);
        manifest["concurrency"] = json!({"default": 2, "max": 8});
        let ir = lower(&manifest).unwrap();
        assert_eq!(
            ir["concurrency_level"],
            json!({"type": "ConcurrencyLevel", "default_concurrency": 2, "max_concurrency": 8})
        );
        manifest["api_budget"] = json!({"max_concurrency": 4});
        assert!(
            lower(&manifest).is_err(),
            "two concurrency settings conflict"
        );
    }

    #[test]
    fn lower_session_token_authentication() {
        let mut manifest = golden(1);
        manifest["auth"] = json!({
            "type": "session_token",
            "login": {
                "base_url": "https://api.example.com", "path": "/login", "method": "POST",
                "body": {"user": "{{ config.user }}"}
            },
            "session_token_path": ["token"],
            "expiration_duration": "PT1H",
            "inject": {"header": "X-Session", "token": "{{ session_token }}"}
        });
        let auth =
            lower(&manifest).unwrap()["streams"][0]["retriever"]["requester"]["authenticator"]
                .clone();
        assert_eq!(
            auth,
            json!({
                "type": "SessionTokenAuthenticator",
                "login_requester": {
                    "type": "HttpRequester", "url_base": "https://api.example.com",
                    "path": "/login", "http_method": "POST",
                    "request_body_json": {"user": "{{ config.user }}"}
                },
                "session_token_path": ["token"],
                "expiration_duration": "PT1H",
                "request_authentication": {
                    "type": "ApiKey", "api_token": "{{ session_token }}",
                    "inject_into": {"type": "RequestOption", "field_name": "X-Session", "inject_into": "header"}
                }
            })
        );
        manifest["auth"]["inject"] = json!({"bearer": true, "header": "X-Session"});
        assert!(lower(&manifest).is_err(), "two places for the token");
    }

    #[test]
    fn lower_grouping_partition_router() {
        let mut manifest = golden(1);
        manifest["streams"][0]["partitions"] = json!({
            "values": ["a", "b", "c"],
            "param": "ids",
            "group_size": 2,
            "deduplicate": true
        });
        let ir = lower(&manifest).unwrap();
        let router = &ir["streams"][0]["retriever"]["partition_router"];
        assert_eq!(router["type"], "GroupingPartitionRouter");
        assert_eq!(router["group_size"], json!(2));
        assert_eq!(router["deduplicate"], json!(true));
        assert_eq!(
            router["underlying_partition_router"]["type"],
            "ListPartitionRouter"
        );
    }

    #[test]
    fn lower_gzip_and_zip_decoders() {
        let mut manifest = golden(1);
        manifest["streams"][0]["decoder"] = json!({"type": "gzip", "decoder": "jsonl"});
        assert_eq!(
            lower(&manifest).unwrap()["streams"][0]["retriever"]["decoder"],
            json!({"type": "GzipDecoder", "decoder": {"type": "JsonlDecoder"}})
        );
        manifest["streams"][0]["decoder"] = json!({
            "type": "zip",
            "decoder": {"type": "gzip", "decoder": {"type": "csv", "delimiter": ";"}}
        });
        let lowered = lower(&manifest).unwrap();
        assert_eq!(
            lowered["streams"][0]["retriever"]["decoder"],
            json!({
                "type": "ZipfileDecoder",
                "decoder": {"type": "GzipDecoder",
                            "decoder": {"type": "CsvDecoder", "delimiter": ";"}}
            })
        );
        crate::manifest::resolve(&lowered).unwrap();
        manifest["streams"][0]["decoder"] = json!("gzip");
        assert!(lower(&manifest).is_err());
        manifest["streams"][0]["decoder"] = json!({"type": "gzip", "decoder": "xml"});
        assert!(lower(&manifest).is_err());
    }

    #[test]
    fn lower_flatten_key_transforms_and_expander() {
        let mut manifest = golden(1);
        manifest["streams"][0]["transformations"] = json!({
            "flatten": {"flatten_lists": false},
            "keys": {"to_lower": true, "to_snake_case": true, "replace": {"old": "@", "new": ""}},
            "expand": {
                "field_path": ["items"], "keep_original": true, "merge_parent": true,
                "on_no_records": "emit_parent",
                "parent_fields": [{"parent_path": ["id"], "record_path": ["parent_id"]}]
            }
        });
        let ir = lower(&manifest).unwrap();
        let transforms = ir["streams"][0]["transformations"].as_array().unwrap();
        assert_eq!(
            transforms,
            &vec![
                json!({"type": "FlattenFields", "flatten_lists": false}),
                json!({"type": "KeysToLower"}),
                json!({"type": "KeysToSnakeCase"}),
                json!({"type": "KeysReplace", "old": "@", "new": ""}),
            ]
        );
        assert_eq!(
            ir["streams"][0]["retriever"]["record_selector"]["extractor"]["record_expander"],
            json!({
                "type": "RecordExpander", "expand_records_from_field": ["items"],
                "remain_original_record": true, "merge_parent": true, "on_no_records": "emit_parent",
                "parent_fields": [{
                    "type": "ParentFieldPath", "parent_path": ["id"], "record_path": ["parent_id"]
                }]
            })
        );
    }

    #[test]
    fn lower_incrementing_count_and_sync_token_cursors() {
        let mut manifest = golden(1);
        manifest["streams"][0]["incremental"] = json!({
            "type": "incrementing_count",
            "cursor_field": "seq",
            "start": 100,
            "start_param": "after",
            "inject_into": "header"
        });
        assert_eq!(
            lower(&manifest).unwrap()["streams"][0]["incremental_sync"],
            json!({
                "type": "IncrementingCountCursor", "cursor_field": "seq", "start_value": 100,
                "start_value_option": {
                    "type": "RequestOption", "field_name": "after", "inject_into": "header"
                }
            })
        );
        manifest["streams"][0]["incremental"] = json!({
            "type": "sync_token",
            "cursor_field": "sync_token",
            "token_path": ["meta", "next"],
            "token_param": "token",
            "inject_into": "body_json",
            "completion_condition": "{{ not response.more }}",
            "initial_token": "*"
        });
        assert_eq!(
            lower(&manifest).unwrap()["streams"][0]["incremental_sync"],
            json!({
                "type": "SyncTokenCursor", "cursor_field": "sync_token",
                "token_path": ["meta", "next"],
                "token_option": {
                    "type": "RequestOption", "field_name": "token", "inject_into": "body_json"
                },
                "completion_condition": "{{ not response.more }}", "initial_token": "*"
            })
        );
    }

    #[test]
    fn refuses_cursor_fields_that_do_not_belong_to_the_cursor_kind() {
        let mut manifest = golden(1);
        for (cursor, path) in [
            (
                json!({"type": "sync_token", "token_path": ["next"]}),
                "/streams/0/incremental/token_param",
            ),
            (
                json!({"type": "sync_token", "token_path": ["next"], "token_param": "t",
                       "start": 3}),
                "/streams/0/incremental/start",
            ),
            (
                json!({"type": "incrementing_count", "cursor_field": "seq", "inject_into": "header"}),
                "/streams/0/incremental/inject_into",
            ),
            (
                json!({"type": "incrementing_count", "start": 1}),
                "/streams/0/incremental/cursor_field",
            ),
            (
                json!({"cursor_field": "updated_at", "format": "%Y", "start": "2026",
                       "token_path": ["next"]}),
                "/streams/0/incremental/token_path",
            ),
        ] {
            manifest["streams"][0]["incremental"] = cursor;
            let error = lower(&manifest).unwrap_err();
            assert_eq!(error.0[0].path, path);
        }
    }

    #[test]
    fn hidden_parent_streams_are_written_into_the_children_that_read_them() {
        let mut manifest = golden(1);
        manifest["parent_streams"] = json!([
            {"name": "catalog", "path": "catalog",
             "partitions": {"resolve": {"parent_stream": "regions", "parent_key": "id",
                                        "param": "region_id"}}},
            {"name": "regions", "path": "regions"}
        ]);
        let mut child = manifest["streams"][0].clone();
        child["name"] = json!("details");
        child["partitions"] = json!({"resolve": {
            "parent_stream": "catalog", "parent_key": "id", "param": "catalog_id"
        }});
        manifest["streams"].as_array_mut().unwrap().push(child);
        let lowered = lower(&manifest).unwrap();
        assert_eq!(lowered["streams"].as_array().unwrap().len(), 2);
        let config =
            &lowered["streams"][1]["retriever"]["partition_router"]["parent_stream_configs"][0];
        assert_eq!(config["stream"]["name"], "catalog");
        assert_eq!(
            config["stream"]["retriever"]["partition_router"]["parent_stream_configs"][0]["stream"]
                ["name"],
            "regions"
        );
        crate::manifest::resolve(&lowered).unwrap();

        let resolve = |parent: &str| json!({"resolve": {"parent_stream": parent, "parent_key": "id", "param": "p"}});
        manifest["parent_streams"] = json!([{"name": "details", "path": "x"}]);
        assert_eq!(
            lower(&manifest).unwrap_err().0[0].path,
            "/parent_streams/0/name"
        );
        manifest["parent_streams"] = json!([
            {"name": "catalog", "path": "x", "partitions": resolve("regions")},
            {"name": "regions", "path": "y", "partitions": resolve("catalog")}
        ]);
        assert_eq!(lower(&manifest).unwrap_err().0[0].path, "/parent_streams");
        manifest["parent_streams"] = json!([{"name": "regions", "path": "y"}]);
        assert_eq!(
            lower(&manifest).unwrap_err().0[0].path,
            "/streams/1/partitions/resolve/parent_stream"
        );
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn imports_an_inline_parent_stream_as_a_parent_stream() {
        let parent = json!({
            "type": "DeclarativeStream", "name": "catalog",
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {"type": "HttpRequester", "url_base": "https://api.example.com", "path": "catalog", "http_method": "GET"},
                "record_selector": {"type": "RecordSelector", "extractor": {"type": "DpathExtractor", "field_path": []}}
            }
        });
        let mut child = parent.clone();
        child["name"] = json!("details");
        child["retriever"]["requester"]["path"] = json!("details");
        child["retriever"]["partition_router"] = json!({
            "type": "SubstreamPartitionRouter",
            "parent_stream_configs": [{
                "type": "ParentStreamConfig", "stream": parent, "parent_key": "id",
                "partition_field": "catalog_id",
                "request_option": {"type": "RequestOption", "inject_into": "request_parameter", "field_name": "catalog_id"}
            }]
        });
        let airbyte = json!({
            "type": "DeclarativeSource", "version": "7.45.0", "streams": [child]
        });
        let native = super::import::import_airbyte(airbyte.clone(), "test", None).unwrap();
        assert_eq!(native["parent_streams"][0]["name"], "catalog");
        assert_eq!(native["streams"].as_array().unwrap().len(), 1);
        assert_eq!(
            native["streams"][0]["partitions"]["resolve"]["parent_stream"],
            "catalog"
        );
        let lowered = lower(&native).unwrap();
        assert_eq!(
            crate::manifest::resolve(&lowered).unwrap()["streams"],
            crate::manifest::resolve(&airbyte).unwrap()["streams"]
        );
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn budget_signals_lower_and_import() {
        let mut manifest = golden(1);
        manifest["api_budget"] = json!({
            "max_requests": 10, "window_seconds": 60, "reset_header": "x-reset",
            "remaining_header": "x-left", "rate_limit_statuses": [429, 503]
        });
        let lowered = lower(&manifest).unwrap();
        assert_eq!(lowered["api_budget"]["ratelimit_reset_header"], "x-reset");
        assert_eq!(
            lowered["api_budget"]["ratelimit_remaining_header"],
            "x-left"
        );
        assert_eq!(
            lowered["api_budget"]["status_codes_for_ratelimit_hit"],
            json!([429, 503])
        );
        let native = super::import::convert(&lowered, "test");
        assert_eq!(native.unwrap()["api_budget"]["reset_header"], "x-reset");
        manifest["api_budget"] = json!({"reset_header": "x-reset"});
        assert_eq!(
            lower(&manifest).unwrap_err().0[0].path,
            "/api_budget/reset_header"
        );
    }

    #[test]
    fn lower_pagination_recovery_a11() {
        let mut manifest = golden(1);
        manifest["streams"][0]["pagination"] = json!({
            "type": "offset",
            "offset_param": "offset",
            "page_size": 100,
            "limit_param": "limit",
            "reduce_page_size": {
                "min_page_size": 10, "divisor": 4, "max_attempts": 3, "backoff_seconds": 1.5,
                "retries_at_min_page_size": 2, "failure_message": "Narrow the filter.",
                "reset_policy": "after_successful_page"
            },
            "reset": {"after_records": 3}
        });
        let ir = lower(&manifest).unwrap();
        assert_eq!(
            ir["streams"][0]["retriever"]["page_size_reduction"],
            json!({
                "type": "PageSizeReduction", "minimum_page_size": 10, "reduction_factor": 4,
                "max_attempts": 3, "backoff_seconds": 1.5, "retries_at_minimum_page_size": 2,
                "failure_message": "Narrow the filter.", "reset_policy": "AFTER_SUCCESSFUL_PAGE"
            })
        );
        assert_eq!(
            ir["streams"][0]["retriever"]["pagination_reset"],
            json!({"type": "PaginationReset", "action": "RESET", "limits": {"type": "PaginationResetLimits", "number_of_records": 3}})
        );
        manifest["streams"][0]["pagination"] = json!({
            "type": "page_number", "page_param": "page", "page_size": 5, "limit_param": "limit",
            "reduce_page_size": {}
        });
        assert_eq!(
            lower(&manifest).unwrap_err().0[0].path,
            "/streams/0/pagination/reduce_page_size"
        );
        manifest["streams"][0]["pagination"] = json!({
            "type": "offset", "offset_param": "offset", "reduce_page_size": {}
        });
        assert_eq!(
            lower(&manifest).unwrap_err().0[0].path,
            "/streams/0/pagination/page_size"
        );
    }

    /// A page number and a page size that live in the JSON body, under a nested key.
    fn body_paging() -> Value {
        json!({
            "type": "page_number", "page_param": ["paging", "pageNumber"], "start_page": 1,
            "page_size": 100, "limit_param": ["paging", "pageSize"],
            "inject_into": "body_json", "limit_inject_into": "body_json"
        })
    }

    #[test]
    fn lower_pagination_by_a_path_into_the_json_body() {
        let mut manifest = golden(0);
        manifest["streams"][0]["method"] = json!("POST");
        manifest["streams"][0]["pagination"] = body_paging();
        let ir = lower(&manifest).unwrap();
        let paginator = &ir["streams"][0]["retriever"]["paginator"];
        assert_eq!(
            paginator["page_token_option"],
            json!({
                "type": "RequestOption", "field_path": ["paging", "pageNumber"],
                "inject_into": "body_json"
            })
        );
        assert_eq!(
            paginator["page_size_option"],
            json!({
                "type": "RequestOption", "field_path": ["paging", "pageSize"],
                "inject_into": "body_json"
            })
        );
        assert_eq!(paginator["pagination_strategy"]["start_from_page"], 1);
        assert_eq!(paginator["pagination_strategy"]["page_size"], 100);
        // The engine reads the paths: the plan compiles.
        compile(
            &ir,
            json!({
                "config": {"page_size": 200},
                "streams": [{"name": "pokemon", "sync_mode": "full_refresh"}]
            }),
        );

        // An offset and a cursor take a path the same way.
        manifest["streams"][0]["pagination"] = json!({
            "type": "offset", "offset_param": ["window", "from"], "inject_into": "body_json"
        });
        let ir = lower(&manifest).unwrap();
        assert_eq!(
            ir["streams"][0]["retriever"]["paginator"]["page_token_option"]["field_path"],
            json!(["window", "from"])
        );
        manifest["streams"][0]["pagination"] = json!({
            "type": "cursor", "cursor_path": ["next"], "param": ["window", "after"],
            "inject_into": "body_json"
        });
        let ir = lower(&manifest).unwrap();
        assert_eq!(
            ir["streams"][0]["retriever"]["paginator"]["page_token_option"],
            json!({
                "type": "RequestOption", "field_path": ["window", "after"],
                "inject_into": "body_json"
            })
        );
        // The token is read from the response and written at the path of the next request's body,
        // beside a page size in the body: the plan compiles.
        manifest["streams"][0]["body"] = json!({"filter": {"status": "open"}});
        manifest["streams"][0]["pagination"] = json!({
            "type": "cursor", "cursor_path": ["next"], "param": ["window", "after"],
            "inject_into": "body_json", "page_size": 50,
            "limit_param": ["window", "size"], "limit_inject_into": "body_json"
        });
        let ir = lower(&manifest).unwrap();
        compile(
            &ir,
            json!({
                "config": {"page_size": 200},
                "streams": [{"name": "pokemon", "sync_mode": "full_refresh"}]
            }),
        );
    }

    #[test]
    fn a_body_path_joins_the_object_the_body_already_holds() {
        let mut manifest = golden(0);
        manifest["streams"][0]["method"] = json!("POST");
        manifest["streams"][0]["body"] = json!({
            "paging": {"sortOrder": "asc"}, "filter": {"status": "open"}
        });
        manifest["streams"][0]["pagination"] = body_paging();
        let ir = lower(&manifest).unwrap();
        // The body keeps the object it declares; the options are lowered apart from it, and the
        // engine sets each key inside the object, leaving `sortOrder` where it is.
        assert_eq!(
            ir["streams"][0]["retriever"]["requester"]["request_body_json"],
            json!({"paging": {"sortOrder": "asc"}, "filter": {"status": "open"}})
        );
        assert_eq!(
            ir["streams"][0]["retriever"]["paginator"]["page_token_option"]["field_path"],
            json!(["paging", "pageNumber"])
        );
        compile(
            &ir,
            json!({
                "config": {"page_size": 200},
                "streams": [{"name": "pokemon", "sync_mode": "full_refresh"}]
            }),
        );
    }

    #[test]
    fn a_body_path_is_refused_without_a_json_body() {
        let at = |manifest: &Value| lower(manifest).unwrap_err().0[0].clone();
        // The option is sent as a parameter or a header.
        for location in ["request_parameter", "header"] {
            let mut manifest = golden(0);
            let mut pagination = body_paging();
            pagination["inject_into"] = json!(location);
            manifest["streams"][0]["pagination"] = pagination;
            let error = at(&manifest);
            assert_eq!(error.code, "RNL-MANIFEST-INVALID");
            assert_eq!(error.path, "/streams/0/pagination/page_param");

            let mut manifest = golden(0);
            let mut pagination = body_paging();
            pagination["limit_inject_into"] = json!(location);
            manifest["streams"][0]["pagination"] = pagination;
            let error = at(&manifest);
            assert_eq!(error.code, "RNL-MANIFEST-INVALID");
            assert_eq!(error.path, "/streams/0/pagination/limit_param");
        }
        // The body is a form, a GraphQL document or text.
        for body in [
            json!({"form": {"a": "b"}}),
            json!({"graphql": {"query": "{ items }"}}),
            json!("a=b"),
        ] {
            let mut manifest = golden(0);
            manifest["streams"][0]["body"] = body;
            manifest["streams"][0]["pagination"] = body_paging();
            let error = at(&manifest);
            assert_eq!(error.code, "RNL-MANIFEST-INVALID");
            assert_eq!(error.path, "/streams/0/pagination/page_param");
        }
        // A path of nine keys is more than the engine reads.
        let mut manifest = golden(0);
        let mut pagination = body_paging();
        pagination["page_param"] = json!(["a", "b", "c", "d", "e", "f", "g", "h", "i"]);
        manifest["streams"][0]["pagination"] = pagination;
        assert!(lower(&manifest).is_err());
    }

    #[test]
    fn limit_inject_into_says_where_the_page_size_goes() {
        let mut manifest = golden(0);
        manifest["streams"][0]["pagination"] = json!({
            "type": "offset", "offset_param": "offset", "page_size": 25, "limit_param": "limit"
        });
        let option = |manifest: &Value| {
            lower(manifest).unwrap()["streams"][0]["retriever"]["paginator"]["page_size_option"]
                .clone()
        };
        // The default is a request parameter.
        assert_eq!(
            option(&manifest),
            request_option(&json!("limit"), "request_parameter")
        );
        manifest["streams"][0]["pagination"]["limit_inject_into"] = json!("header");
        assert_eq!(option(&manifest), request_option(&json!("limit"), "header"));
        // The page size in the body while the offset stays a parameter.
        manifest["streams"][0]["method"] = json!("POST");
        manifest["streams"][0]["pagination"]["limit_inject_into"] = json!("body_json");
        assert_eq!(
            option(&manifest),
            request_option(&json!("limit"), "body_json")
        );
        let ir = lower(&manifest).unwrap();
        assert_eq!(
            ir["streams"][0]["retriever"]["paginator"]["page_token_option"],
            request_option(&json!("offset"), "request_parameter")
        );
        // The same field serves a cursor.
        manifest["streams"][0]["pagination"] = json!({
            "type": "cursor", "cursor_path": ["next"], "param": "cursor",
            "page_size": 25, "limit_param": "limit", "limit_inject_into": "header"
        });
        assert_eq!(option(&manifest), request_option(&json!("limit"), "header"));
        // It says nothing without a page size that is sent, and takes no other place.
        manifest["streams"][0]["pagination"] = json!({
            "type": "offset", "offset_param": "offset", "limit_inject_into": "header"
        });
        assert_eq!(
            lower(&manifest).unwrap_err().0[0].path,
            "/streams/0/pagination/limit_inject_into"
        );
        manifest["streams"][0]["pagination"] = json!({
            "type": "offset", "offset_param": "offset", "page_size": 25, "limit_param": "limit",
            "limit_inject_into": "path"
        });
        assert!(lower(&manifest).is_err());
    }

    #[test]
    fn lower_request_window_splitting_a12() {
        let mut manifest = golden(1);
        manifest["streams"][0]["incremental"] = json!({
            "cursor_field": "updated_at",
            "format": "%Y-%m-%d",
            "start": "2026-01-01",
            "step": "P7D",
            "start_param": "from",
            "end_param": "to",
            "split_window": {
                "min_window": "P1D",
                "failure_message": "window too small"
            }
        });
        let ir = lower(&manifest).unwrap();
        assert_eq!(
            ir["streams"][0]["retriever"]["request_window_splitting"],
            json!({"type": "RequestWindowSplitting", "min_split_window": "P1D", "failure_message": "window too small"})
        );
        manifest["streams"][0]["incremental"]
            .as_object_mut()
            .unwrap()
            .remove("end_param");
        assert_eq!(
            lower(&manifest).unwrap_err().0[0].path,
            "/streams/0/incremental/end_param"
        );
    }

    #[test]
    fn lower_query_properties_a13() {
        let mut manifest = golden(1);
        manifest["streams"][0]["query_properties"] = json!({
            "properties": ["id", "name"],
            "always_include": ["id"]
        });
        let ir = lower(&manifest).unwrap();
        assert_eq!(
            ir["streams"][0]["retriever"]["requester"]["request_parameters"]["properties"],
            json!({"type": "QueryProperties", "property_list": ["id", "name"], "always_include_properties": ["id"]})
        );
    }

    #[test]
    fn lower_query_properties_chunked_a13() {
        let mut manifest = golden(1);
        manifest["streams"][0]["query_properties"] = json!({
            "properties": ["id", "name", "email"],
            "chunking": {"limit_type": "property_count", "limit": 2, "merge_key": "id"}
        });
        let ir = lower(&manifest).unwrap();
        assert_eq!(
            ir["streams"][0]["retriever"]["requester"]["request_parameters"]["properties"]["property_chunking"],
            json!({
                "type": "PropertyChunking",
                "property_limit_type": "property_count",
                "property_limit": 2,
                "record_merge_strategy": {"type": "GroupByKeyMergeStrategy", "key": "id"}
            })
        );
    }

    #[test]
    fn lower_query_properties_from_endpoint_a13() {
        let mut manifest = golden(1);
        manifest["streams"][0]["query_properties"] = json!({
            "from_endpoint": {"path": "schema/fields", "method": "GET", "property_field_path": ["fields"]}
        });
        let ir = lower(&manifest).unwrap();
        let prop_list = &ir["streams"][0]["retriever"]["requester"]["request_parameters"]["properties"]
            ["property_list"];
        assert_eq!(prop_list["type"], "PropertiesFromEndpoint");
        assert_eq!(prop_list["property_field_path"], json!(["fields"]));
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn import_query_properties_a13() {
        let airbyte = json!({
            "type": "DeclarativeSource",
            "version": "7.45.0",
            "streams": [{
                "type": "DeclarativeStream",
                "name": "contacts",
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": {
                        "type": "HttpRequester",
                        "url_base": "https://api.example.com",
                        "path": "contacts",
                        "http_method": "GET",
                        "request_parameters": {
                            "properties": {
                                "type": "QueryProperties",
                                "property_list": ["id", "name"],
                                "always_include_properties": ["id"]
                            }
                        }
                    },
                    "record_selector": {"type": "RecordSelector", "extractor": {"type": "DpathExtractor", "field_path": []}}
                }
            }]
        });
        let native = super::import::import_airbyte(airbyte.clone(), "test", None).unwrap();
        let lowered = lower(&native).unwrap();
        assert_eq!(
            lowered["streams"][0]["retriever"]["requester"]["request_parameters"]["properties"],
            airbyte["streams"][0]["retriever"]["requester"]["request_parameters"]["properties"]
        );
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn import_pagination_reset_a11() {
        let airbyte = json!({
            "type": "DeclarativeSource",
            "version": "7.45.0",
            "streams": [{
                "type": "DeclarativeStream",
                "name": "items",
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": {"type": "HttpRequester", "url_base": "https://api.example.com", "path": "items", "http_method": "GET"},
                    "paginator": {"type": "DefaultPaginator", "page_token_option": {"type": "RequestOption", "field_name": "offset", "inject_into": "request_parameter"}, "pagination_strategy": {"type": "OffsetIncrement", "page_size": 50}},
                    "pagination_reset": {"type": "PaginationReset", "action": "RESET", "limits": {"type": "PaginationResetLimits", "number_of_records": 3}},
                    "record_selector": {"type": "RecordSelector", "extractor": {"type": "DpathExtractor", "field_path": []}}
                }
            }]
        });
        let native = super::import::import_airbyte(airbyte.clone(), "test", None).unwrap();
        let lowered = lower(&native).unwrap();
        assert_eq!(
            lowered["streams"][0]["retriever"]["pagination_reset"],
            airbyte["streams"][0]["retriever"]["pagination_reset"]
        );
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn import_split_window_a12() {
        let airbyte = json!({
            "type": "DeclarativeSource",
            "version": "7.45.0",
            "streams": [{
                "type": "DeclarativeStream",
                "name": "events",
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": {"type": "HttpRequester", "url_base": "https://api.example.com", "path": "events", "http_method": "GET"},
                    "request_window_splitting": {"type": "RequestWindowSplitting", "min_split_window": "P1D", "failure_message": "too small"},
                    "record_selector": {"type": "RecordSelector", "extractor": {"type": "DpathExtractor", "field_path": []}}
                },
                "incremental_sync": {
                    "type": "DatetimeBasedCursor",
                    "cursor_field": "updated_at",
                    "datetime_format": "%Y-%m-%d",
                    "start_datetime": {"type": "MinMaxDatetime", "datetime": "2026-01-01"},
                    "step": "P7D",
                    "cursor_granularity": "P1D",
                    "start_time_option": {"type": "RequestOption", "inject_into": "request_parameter", "field_name": "from"},
                    "end_time_option": {"type": "RequestOption", "inject_into": "request_parameter", "field_name": "to"}
                }
            }]
        });
        let native = super::import::import_airbyte(airbyte.clone(), "test", None).unwrap();
        let lowered = lower(&native).unwrap();
        assert_eq!(
            lowered["streams"][0]["retriever"]["request_window_splitting"],
            airbyte["streams"][0]["retriever"]["request_window_splitting"]
        );
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn import_flatten_and_key_transforms_a9() {
        let mut airbyte = json!({
            "type": "DeclarativeSource",
            "version": "7.45.0",
            "streams": [{
                "type": "DeclarativeStream",
                "name": "items",
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": {"type": "HttpRequester", "url_base": "https://api.example.com", "path": "items", "http_method": "GET"},
                    "record_selector": {"type": "RecordSelector", "extractor": {"type": "DpathExtractor", "field_path": []}}
                },
                "transformations": [
                    {"type": "FlattenFields", "flatten_lists": false},
                    {"type": "KeysToLower"},
                    {"type": "KeysToSnakeCase"},
                    {"type": "KeysReplace", "old": "@", "new": ""}
                ]
            }]
        });
        airbyte["streams"][0]["retriever"]["record_selector"]["extractor"]["record_expander"] = json!({
            "type": "RecordExpander", "expand_records_from_field": ["items"],
            "remain_original_record": true, "on_no_records": "emit_parent"
        });
        let native = super::import::import_airbyte(airbyte.clone(), "test", None).unwrap();
        let lowered = lower(&native).unwrap();
        assert_eq!(
            lowered["streams"][0]["transformations"],
            airbyte["streams"][0]["transformations"]
        );
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn import_count_and_sync_token_cursors_a10() {
        let airbyte = json!({
            "type": "DeclarativeSource",
            "version": "7.45.0",
            "streams": [{
                "type": "DeclarativeStream",
                "name": "items",
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": {"type": "HttpRequester", "url_base": "https://api.example.com", "path": "items", "http_method": "GET"},
                    "record_selector": {"type": "RecordSelector", "extractor": {"type": "DpathExtractor", "field_path": []}}
                },
                "incremental_sync": {"type": "IncrementingCountCursor", "cursor_field": "seq", "start_value": 100}
            }]
        });
        let native = super::import::import_airbyte(airbyte.clone(), "test", None).unwrap();
        let lowered = lower(&native).unwrap();
        assert_eq!(
            lowered["streams"][0]["incremental_sync"],
            airbyte["streams"][0]["incremental_sync"]
        );
    }

    #[test]
    fn lower_dynamic_schema_a14() {
        let mut manifest = golden(1);
        manifest["streams"][0]["schema"] = json!({
            "from_endpoint": {
                "path": "schema/users",
                "method": "GET",
                "key_path": ["name"],
                "type_path": ["type"],
                "types_map": {"varchar": "string"}
            }
        });
        let ir = lower(&manifest).unwrap();
        assert_eq!(
            ir["streams"][0]["schema_loader"]["type"],
            "DynamicSchemaLoader"
        );
        assert_eq!(
            ir["streams"][0]["schema_loader"]["schema_type_identifier"]["types_mapping"],
            json!([{"type": "TypesMap", "current_type": "varchar", "target_type": "string"}])
        );
        // The loaded document keeps the mapping where the compiler reads it.
        crate::manifest::resolve(&ir).unwrap();
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn import_dynamic_schema_a14() {
        let airbyte = json!({
            "type": "DeclarativeSource",
            "version": "7.45.0",
            "streams": [{
                "type": "DeclarativeStream",
                "name": "users",
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": {"type": "HttpRequester", "url_base": "https://api.example.com", "path": "users", "http_method": "GET"},
                    "record_selector": {"type": "RecordSelector", "extractor": {"type": "DpathExtractor", "field_path": []}}
                },
                "schema_loader": {
                    "type": "DynamicSchemaLoader",
                    "retriever": {
                        "type": "SimpleRetriever",
                        "requester": {"type": "HttpRequester", "url_base": "https://api.example.com", "path": "schema/users", "http_method": "GET"},
                        "record_selector": {"type": "RecordSelector", "extractor": {"type": "DpathExtractor", "field_path": []}}
                    },
                    "schema_type_identifier": {
                        "type": "SchemaTypeIdentifier",
                        "key_pointer": ["name"],
                        "type_pointer": ["type"],
                        "types_mapping": [{"type": "TypesMap", "current_type": "varchar", "target_type": "string"}]
                    }
                }
            }]
        });
        let native = super::import::import_airbyte(airbyte.clone(), "test", None).unwrap();
        let lowered = lower(&native).unwrap();
        assert_eq!(
            lowered["streams"][0]["schema_loader"]["schema_type_identifier"],
            airbyte["streams"][0]["schema_loader"]["schema_type_identifier"]
        );
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn import_refuses_unknown_component() {
        let airbyte = json!({
            "type": "DeclarativeSource",
            "version": "7.45.0",
            "streams": [{
                "type": "DeclarativeStream",
                "name": "items",
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": {"type": "HttpRequester", "url_base": "https://api.example.com", "path": "items", "http_method": "GET"},
                    "decoder": {"type": "NonExistentDecoder"},
                    "record_selector": {"type": "RecordSelector", "extractor": {"type": "DpathExtractor", "field_path": []}}
                }
            }]
        });
        let err = super::import::import_airbyte(airbyte.clone(), "test", None)
            .unwrap_err()
            .0
            .remove(0);
        assert_eq!(err.code, "RNL-IMPORT-UNSUPPORTED");
        assert_eq!(err.path, "/streams/0/retriever/decoder/type");
    }

    #[test]
    fn a_primary_key_that_repeats_a_field_or_mixes_forms_is_refused_at_its_path() {
        for key in [
            json!(["id", "id"]),
            json!([["a", "b"], ["a", "b"]]),
            json!(["id", ["account", "id"]]),
        ] {
            let mut manifest = golden(1);
            manifest["streams"][0]["primary_key"] = key.clone();
            let failure = lower(&manifest).unwrap_err();
            assert_eq!(failure.0.len(), 1, "{key}");
            assert_eq!(failure.0[0].path, "/streams/0/primary_key", "{key}");
        }
    }

    #[test]
    fn lower_stream_groups_a14() {
        let mut manifest = golden(1);
        manifest["stream_groups"] = json!([{"name": "exclusive", "streams": ["nasa_apod"]}]);
        let ir = lower(&manifest).unwrap();
        assert_eq!(
            ir["stream_groups"],
            json!({"exclusive": {
                "streams": [{"$ref": "#/streams/0"}],
                "action": {"type": "BlockSimultaneousSyncsAction"}
            }})
        );
        crate::manifest::resolve(&ir).unwrap();
        manifest["stream_groups"] = json!([{"name": "exclusive", "streams": ["missing"]}]);
        assert_eq!(
            lower(&manifest).unwrap_err().0[0].path,
            "/stream_groups/0/streams"
        );
    }

    #[cfg(feature = "airbyte-import")]
    fn one_stream_source() -> Value {
        json!({
            "type": "DeclarativeStream",
            "name": "users",
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {"type": "HttpRequester", "url_base": "https://api.example.com", "path": "users", "http_method": "GET"},
                "record_selector": {"type": "RecordSelector", "extractor": {"type": "DpathExtractor", "field_path": []}}
            }
        })
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn import_stream_groups_a14() {
        let airbyte = json!({
            "type": "DeclarativeSource",
            "version": "7.45.0",
            "streams": [one_stream_source()],
            "stream_groups": {"exclusive": {
                "streams": [{"$ref": "#/streams/0"}],
                "action": {"type": "BlockSimultaneousSyncsAction"}
            }}
        });
        let native = super::import::import_airbyte(airbyte.clone(), "test", None).unwrap();
        assert_eq!(
            native["stream_groups"],
            json!([{"name": "exclusive", "streams": ["users"]}])
        );
        let lowered = lower(&native).unwrap();
        assert_eq!(lowered["stream_groups"], airbyte["stream_groups"]);
    }

    #[test]
    fn lower_conditional_streams_a14() {
        let mut manifest = golden(1);
        manifest["streams"][0]["when"] = json!("{{ config.enable_users }}");
        let ir = lower(&manifest).unwrap();
        assert_eq!(ir["streams"][0]["type"], "ConditionalStreams");
        assert_eq!(ir["streams"][0]["condition"], "{{ config.enable_users }}");
        assert_eq!(ir["streams"][0]["streams"][0]["name"], "nasa_apod");
        crate::manifest::resolve(&ir).unwrap();
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn import_conditional_streams_a14() {
        let airbyte = json!({
            "type": "DeclarativeSource",
            "version": "7.45.0",
            "streams": [{
                "type": "ConditionalStreams",
                "condition": "{{ config.enable_users }}",
                "streams": [one_stream_source()]
            }]
        });
        let native = super::import::import_airbyte(airbyte.clone(), "test", None).unwrap();
        assert_eq!(native["streams"][0]["when"], "{{ config.enable_users }}");
        let lowered = lower(&native).unwrap();
        assert_eq!(lowered["streams"], airbyte["streams"]);
    }

    /// A minimal valid manifest with `edit` applied.
    fn edited(edit: impl FnOnce(&mut Value)) -> Value {
        let mut manifest = json!({
            "api_version": "runnel/v1", "kind": "manifest", "id": "refusals", "version": "1.0.0",
            "base_url": "https://api.example.com",
            "streams": [{"name": "users", "path": "users"}]
        });
        edit(&mut manifest);
        manifest
    }

    #[test]
    fn refuses_the_removed_embedded_graph_entry_points() {
        for (name, manifest) in [
            (
                "auth.raw on a session token",
                edited(|m| m["auth"] = json!({"type": "session_token", "raw": {}})),
            ),
            (
                "partitions.type raw",
                edited(|m| m["streams"][0]["partitions"] = json!({"type": "raw", "raw": {}})),
            ),
            (
                "retry.backoff_strategies",
                edited(|m| m["retry"] = json!({"backoff_strategies": []})),
            ),
            (
                "retry.response_filters",
                edited(|m| m["retry"] = json!({"response_filters": []})),
            ),
            (
                "retry.composite_error_handlers",
                edited(|m| m["retry"] = json!({"composite_error_handlers": []})),
            ),
            (
                "api_budget.type",
                edited(|m| m["api_budget"] = json!({"type": "HTTPAPIBudget", "policies": []})),
            ),
            (
                "concurrency_level",
                edited(|m| m["concurrency_level"] = json!({"default_concurrency": 2})),
            ),
        ] {
            assert!(lower(&manifest).is_err(), "{name} must be refused");
        }
    }

    #[test]
    fn custom_auth_without_raw_is_refused_with_a_diagnostic() {
        let top_level = edited(|m| m["auth"] = json!({"type": "custom"}));
        let failure = lower(&top_level).expect_err("custom auth without raw must be refused");
        assert_eq!(failure.0.len(), 1);
        assert_eq!(failure.0[0].code, "RNL-MANIFEST-INVALID");
        assert_eq!(failure.0[0].path, "/auth/raw");

        let stream_level = edited(|m| m["streams"][0]["auth"] = json!({"type": "custom"}));
        let failure =
            lower(&stream_level).expect_err("stream custom auth without raw must be refused");
        assert_eq!(failure.0.len(), 1);
        assert_eq!(failure.0[0].code, "RNL-MANIFEST-INVALID");
        assert_eq!(failure.0[0].path, "/streams/0/auth/raw");

        let extra_field = edited(|m| {
            m["auth"] = json!({"type": "custom", "raw": {"type": "NoAuth"}, "token": "x"});
        });
        let failure = lower(&extra_field).expect_err("stray fields on custom auth must be refused");
        assert_eq!(failure.0[0].code, "RNL-MANIFEST-INVALID");
        assert_eq!(failure.0[0].path, "/auth/token");
    }
}
