//! Compilation helpers for extractors, partition groups, and query-property fields.
use super::compile::{compile_with_mapper, fields, fields_of};
use super::extractor::{RecordExtractor, RecordMap};
use super::plan::{DynamicSchemaPlan, TypeMapping};
use super::request::{PropertyChunking, QueryParameter};
use super::transform::RecordTransform;
use super::{ExecutionError, Result, Stream};
use crate::expression::{Context, Template};
use crate::extensions::Extension;
use serde_json::{Map, Value};
use std::collections::BTreeSet;

pub(super) fn partition_scalar(value: &Value) -> Result<()> {
    if matches!(value, Value::String(_) | Value::Bool(_) | Value::Number(_)) {
        Ok(())
    } else {
        Err(ExecutionError::Configuration)
    }
}

pub(super) fn group_partitions(
    values: Vec<Value>,
    group_size: usize,
    deduplicate: bool,
) -> Result<Vec<Value>> {
    let mut groups = Vec::new();
    for group in values.chunks(group_size) {
        let mut seen = BTreeSet::new();
        let mut grouped = Vec::with_capacity(group.len());
        for value in group {
            let canonical =
                crate::mapping::lossless_json(value).map_err(|_| ExecutionError::Configuration)?;
            if !deduplicate || seen.insert(canonical) {
                grouped.push(value.clone());
            }
        }
        if !grouped.is_empty() {
            groups.push(Value::Array(grouped));
        }
    }
    Ok(groups)
}

/// Compile one record extractor. `config` and `is_secret` decide the templates a `field_path`
/// may hold (see [`config_path_part`]).
pub(super) fn compile_extractor(
    value: &Value,
    depth: usize,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> Result<RecordExtractor> {
    if depth > 8 {
        return Err(ExecutionError::Budget);
    }
    match value.get("type").and_then(Value::as_str) {
        Some("DpathExtractor") => {
            fields_of(value, "DpathExtractor")?;
            // A lone `*` walks every item of an array or value of an object, as dpath does.
            let path = field_path(value, true, config, is_secret)?;
            let expander = value
                .get("record_expander")
                .map(super::extractor::RecordExpander::compile)
                .transpose()?;
            Ok(RecordExtractor::Dpath { path, expander })
        }
        Some("CustomRecordExtractor") => match value.as_object().and_then(Extension::of) {
            Some(Extension::ObjectValues) => {
                extension_fields(value, Extension::ObjectValues)?;
                let path = field_path(value, false, config, is_secret)?;
                let inject_key = match value.get("inject_key_as_field") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(name)) if !name.is_empty() => Some(name.clone()),
                    Some(_) => return Err(ExecutionError::Configuration),
                };
                Ok(RecordExtractor::ObjectValues { path, inject_key })
            }
            Some(Extension::JsonApiFlatten) => {
                extension_fields(value, Extension::JsonApiFlatten)?;
                Ok(RecordExtractor::Mapped {
                    inner: Box::new(RecordExtractor::Dpath {
                        path: vec!["data".to_owned()],
                        expander: None,
                    }),
                    map: RecordMap::JsonApi,
                })
            }
            Some(Extension::DotnetDates) => {
                extension_fields(value, Extension::DotnetDates)?;
                let path = field_path(value, true, config, is_secret)?;
                Ok(RecordExtractor::Mapped {
                    inner: Box::new(RecordExtractor::Dpath {
                        path,
                        expander: None,
                    }),
                    map: RecordMap::DotnetDates,
                })
            }
            Some(Extension::Sigv4 | Extension::TokenPool) | None => {
                Err(ExecutionError::Unsupported)
            }
        },
        Some("CombinedExtractor") => {
            fields_of(value, "CombinedExtractor")?;
            let extractors = value["extractors"]
                .as_array()
                .filter(|extractors| !extractors.is_empty() && extractors.len() <= 32)
                .ok_or(ExecutionError::Configuration)?
                .iter()
                .map(|extractor| compile_extractor(extractor, depth + 1, config, is_secret))
                .collect::<Result<Vec<_>>>()?;
            let first_match = match value.get("mode").and_then(Value::as_str).unwrap_or("union") {
                "union" => false,
                "first_match" => true,
                _ => return Err(ExecutionError::Configuration),
            };
            let skip_empty = match value.get("skip_empty_records") {
                None | Some(Value::Bool(false)) => false,
                Some(Value::Bool(true)) => true,
                Some(_) => return Err(ExecutionError::Configuration),
            };
            Ok(RecordExtractor::Combined {
                extractors,
                first_match,
                skip_empty,
            })
        }
        _ => Err(ExecutionError::Unsupported),
    }
}

/// The parts of a `field_path`: plain names, a lone `*` when `wildcard`, and templates that read
/// the config only. At most 16 parts.
fn field_path(
    value: &Value,
    wildcard: bool,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> Result<Vec<String>> {
    let path = value["field_path"]
        .as_array()
        .ok_or(ExecutionError::Configuration)?
        .iter()
        .map(|part| {
            let text = part.as_str().ok_or(ExecutionError::Unsupported)?;
            if text.contains(['{', '}']) {
                return config_path_part(text, config, is_secret);
            }
            let plain = !text.is_empty() && !text.contains(['*', '?', '[', ']']);
            if plain || (wildcard && text == "*") {
                Ok(text.to_owned())
            } else {
                Err(ExecutionError::Unsupported)
            }
        })
        .collect::<Result<Vec<_>>>()?;
    if path.len() > 16 {
        return Err(ExecutionError::Budget);
    }
    Ok(path)
}

/// The fields an extension node carries besides its `type` and `class_name`.
fn extension_fields(value: &Value, extension: Extension) -> Result<()> {
    let carried: Map<String, Value> = value
        .as_object()
        .ok_or(ExecutionError::Configuration)?
        .iter()
        .filter(|(key, _)| key.as_str() != "class_name")
        .map(|(key, field)| (key.clone(), field.clone()))
        .collect();
    fields(&Value::Object(carried), extension.fields())
}

/// One `field_path` part that reads the pipeline config. It is parsed and checked here, and
/// rendered once: it must read the config only (no clock, partition, slice or state) and no
/// secret, and render to a non-empty text with no brace, glob or bracket character.
pub(crate) fn config_path_part(
    text: &str,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> Result<String> {
    let template = Template::parse(text).map_err(|_| ExecutionError::Unsupported)?;
    if !template.config_only()
        || template.reads_clock()
        || template
            .config_keys()
            .iter()
            .any(|key| is_secret(key.as_str()))
    {
        return Err(ExecutionError::Unsupported);
    }
    // The template reads neither the clock nor a partition, slice or state, so the fixed time
    // and the empty maps below are never read.
    let empty: Map<String, Value> = Map::new();
    let context = Context {
        config,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now: chrono::DateTime::from_timestamp(0, 0).unwrap(),
    };
    let Value::String(rendered) = template
        .value(&context)
        .map_err(|_| ExecutionError::Configuration)?
    else {
        return Err(ExecutionError::Configuration);
    };
    if rendered.is_empty() || rendered.contains(['{', '}', '*', '?', '[', ']']) {
        return Err(ExecutionError::Configuration);
    }
    Ok(rendered)
}

pub(super) fn static_query_properties(
    value: &Value,
    context: &Context<'_>,
    source: &Value,
    pipeline: &Value,
    stream_index: usize,
) -> Result<QueryParameter> {
    fields_of(value, "QueryProperties")?;
    let selected = configured_schema_fields(value, context, source, pipeline, stream_index)?;
    let property_list = value
        .get("property_list")
        .ok_or(ExecutionError::Configuration)?;
    let dynamic = if property_list.is_array() {
        None
    } else {
        let dynamic = property_list;
        fields_of(dynamic, "PropertiesFromEndpoint")?;
        if dynamic.get("type").and_then(Value::as_str) != Some("PropertiesFromEndpoint") {
            return Err(ExecutionError::Unsupported);
        }
        let path = dynamic["property_field_path"]
            .as_array()
            .filter(|path| !path.is_empty() && path.len() <= 32)
            .ok_or(ExecutionError::Configuration)?
            .iter()
            .map(|item| query_property(item, context))
            .collect::<Result<Vec<_>>>()?;
        let retriever = dynamic
            .get("retriever")
            .filter(|retriever| retriever["type"] == "SimpleRetriever")
            .ok_or(ExecutionError::Unsupported)?;
        if contains_dynamic_properties(retriever) {
            return Err(ExecutionError::Unsupported);
        }
        let fetcher = compile_property_fetcher(source, pipeline, stream_index, retriever)?;
        if fetcher.auth.is_some() {
            // The auxiliary reader runs inside the same bounded request budget;
            // token authenticators need a plan-level declaration and are not
            // inferred from a nested property retriever.
            return Err(ExecutionError::Unsupported);
        }
        Some((Box::new(fetcher), path))
    };
    let properties = if dynamic.is_none() {
        property_list
            .as_array()
            .ok_or(ExecutionError::Configuration)?
            .iter()
            .map(|property| query_property(property, context))
            .collect::<Result<Vec<_>>>()?
    } else {
        Vec::new()
    };
    let mut properties = properties;
    if let Some(selected) = &selected {
        properties.retain(|property| selected.contains(property));
    }
    let always_values: &[Value] = match value.get("always_include_properties") {
        Some(values) => values.as_array().ok_or(ExecutionError::Configuration)?,
        None => &[],
    };
    let always = always_values
        .iter()
        .map(|property| query_property(property, context))
        .collect::<Result<Vec<_>>>()?;
    if properties.len().saturating_add(always.len()) > 10_000
        || properties
            .iter()
            .chain(always.iter())
            .map(String::len)
            .sum::<usize>()
            > 65_536
    {
        return Err(ExecutionError::Budget);
    }
    if let Some((fetcher, property_field_path)) = dynamic {
        let chunking = value
            .get("property_chunking")
            .map(|chunking| {
                fields_of(chunking, "PropertyChunking")?;
                if chunking.get("type").and_then(Value::as_str) != Some("PropertyChunking") {
                    return Err(ExecutionError::Configuration);
                }
                let limit = match chunking.get("property_limit") {
                    None | Some(Value::Null) => None,
                    Some(value) => {
                        let limit = value
                            .as_i64()
                            .and_then(|value| usize::try_from(value).ok())
                            .ok_or(ExecutionError::Configuration)?;
                        if limit > 65_536 {
                            return Err(ExecutionError::Budget);
                        }
                        (limit > 0).then_some(limit)
                    }
                };
                let limit_type = chunking
                    .get("property_limit_type")
                    .and_then(Value::as_str)
                    .ok_or(ExecutionError::Configuration)?
                    .to_owned();
                if !matches!(limit_type.as_str(), "characters" | "property_count") {
                    return Err(ExecutionError::Configuration);
                }
                let merge_keys = if limit.is_none() {
                    Vec::new()
                } else {
                    match chunking.get("record_merge_strategy") {
                        None => vec!["id".to_owned()],
                        Some(strategy) => {
                            fields_of(strategy, "GroupByKeyMergeStrategy")?;
                            if strategy.get("type").and_then(Value::as_str)
                                != Some("GroupByKeyMergeStrategy")
                            {
                                return Err(ExecutionError::Unsupported);
                            }
                            match strategy.get("key") {
                                Some(Value::String(key)) => vec![key.clone()],
                                Some(Value::Array(keys)) => keys
                                    .iter()
                                    .map(|key| {
                                        key.as_str()
                                            .filter(|key| {
                                                !key.is_empty()
                                                    && !key.chars().any(char::is_control)
                                            })
                                            .map(str::to_owned)
                                            .ok_or(ExecutionError::Configuration)
                                    })
                                    .collect::<Result<Vec<_>>>()?,
                                _ => return Err(ExecutionError::Configuration),
                            }
                        }
                    }
                };
                if limit.is_some() && (merge_keys.is_empty() || merge_keys.len() > 16) {
                    return Err(ExecutionError::Configuration);
                }
                Ok(PropertyChunking {
                    limit,
                    limit_type,
                    merge_keys,
                })
            })
            .transpose()?;
        return Ok(QueryParameter::DynamicProperties {
            fetcher,
            property_field_path,
            always,
            chunking,
            selected,
        });
    }
    let Some(chunking) = value.get("property_chunking") else {
        let mut values = always;
        values.extend(properties);
        return Ok(QueryParameter::StaticValues(values));
    };
    fields_of(chunking, "PropertyChunking")?;
    if chunking.get("type").and_then(Value::as_str) != Some("PropertyChunking") {
        return Err(ExecutionError::Configuration);
    }
    let limit = match chunking.get("property_limit") {
        None | Some(Value::Null) => None,
        Some(value) => {
            let limit = value
                .as_i64()
                .and_then(|value| usize::try_from(value).ok())
                .ok_or(ExecutionError::Configuration)?;
            if limit > 65_536 {
                return Err(ExecutionError::Budget);
            }
            (limit > 0).then_some(limit)
        }
    };
    let chunks = if let Some(limit) = limit {
        let limit_type = chunking
            .get("property_limit_type")
            .and_then(Value::as_str)
            .ok_or(ExecutionError::Configuration)?;
        split_property_fields(&properties, &always, limit, limit_type)?
    } else {
        let mut values = always.clone();
        values.extend(properties);
        vec![values]
    };
    let merge_keys = if chunks.len() <= 1 {
        Vec::new()
    } else {
        let keys = match chunking.get("record_merge_strategy") {
            None => vec!["id".to_owned()],
            Some(strategy) => {
                fields_of(strategy, "GroupByKeyMergeStrategy")?;
                if strategy.get("type").and_then(Value::as_str) != Some("GroupByKeyMergeStrategy") {
                    return Err(ExecutionError::Unsupported);
                }
                match strategy.get("key") {
                    Some(Value::String(key)) => vec![key.clone()],
                    Some(Value::Array(keys)) => keys
                        .iter()
                        .map(|key| {
                            key.as_str()
                                .filter(|key| !key.is_empty() && !key.chars().any(char::is_control))
                                .map(str::to_owned)
                                .ok_or(ExecutionError::Configuration)
                        })
                        .collect::<Result<Vec<_>>>()?,
                    _ => return Err(ExecutionError::Configuration),
                }
            }
        };
        if keys.is_empty() || keys.len() > 16 {
            return Err(ExecutionError::Configuration);
        }
        keys
    };
    Ok(QueryParameter::PropertyChunks { chunks, merge_keys })
}

fn configured_schema_fields(
    query: &Value,
    context: &Context<'_>,
    source: &Value,
    pipeline: &Value,
    stream_index: usize,
) -> Result<Option<BTreeSet<String>>> {
    let Some(selector) = query.get("property_selector") else {
        return Ok(None);
    };
    fields_of(selector, "JsonSchemaPropertySelector")?;
    if selector.get("type").and_then(Value::as_str) != Some("JsonSchemaPropertySelector") {
        return Err(ExecutionError::Unsupported);
    }
    let transformations = match selector.get("transformations") {
        None => &[][..],
        Some(transformations) => transformations
            .as_array()
            .map(Vec::as_slice)
            .ok_or(ExecutionError::Configuration)?,
    };
    if transformations.len() > 64 {
        return Err(ExecutionError::Budget);
    }
    let transformations = transformations
        .iter()
        .map(RecordTransform::compile)
        .collect::<Result<Vec<_>>>()?;
    let source_stream = source
        .get("streams")
        .and_then(Value::as_array)
        .and_then(|streams| streams.get(stream_index))
        .ok_or(ExecutionError::Configuration)?;
    let name = source_stream
        .get("name")
        .and_then(Value::as_str)
        .ok_or(ExecutionError::Configuration)?;
    let namespace = source_stream.get("namespace").and_then(Value::as_str);
    let Some(selection) =
        pipeline
            .get("streams")
            .and_then(Value::as_array)
            .and_then(|selections| {
                selections.iter().find(|selection| {
                    selection.get("name").and_then(Value::as_str) == Some(name)
                        && selection.get("namespace").and_then(Value::as_str) == namespace
                })
            })
    else {
        return Err(ExecutionError::Configuration);
    };
    let Some(configured_properties) = selection.get("configured_schema_properties") else {
        // CHECK and DISCOVER have no configured catalog; Airbyte's selector
        // deliberately disables filtering for those operations.
        return Ok(None);
    };
    let mut properties = configured_properties
        .as_object()
        .cloned()
        .ok_or(ExecutionError::Configuration)?;
    let mut schema_properties = Value::Object(std::mem::take(&mut properties));
    let empty = Value::Null;
    for transformation in transformations {
        transformation.apply(&mut schema_properties, context, &empty, &empty, &empty, 0)?;
    }
    let properties = schema_properties
        .as_object()
        .ok_or(ExecutionError::Configuration)?;
    if properties.len() > 10_000 || properties.keys().map(String::len).sum::<usize>() > 65_536 {
        return Err(ExecutionError::Budget);
    }
    Ok(Some(properties.keys().cloned().collect()))
}

fn contains_dynamic_properties(value: &Value) -> bool {
    match value {
        Value::Array(values) => values.iter().any(contains_dynamic_properties),
        Value::Object(fields) => {
            fields.get("type").and_then(Value::as_str) == Some("PropertiesFromEndpoint")
                || fields.values().any(contains_dynamic_properties)
        }
        _ => false,
    }
}

fn compile_property_fetcher(
    source: &Value,
    pipeline: &Value,
    stream_index: usize,
    retriever: &Value,
) -> Result<Stream> {
    // Use a normal manifest stream name: compile validates stream identity
    // with the same rules for this auxiliary fetcher as for declared streams.
    let name = format!("runnel_properties_{stream_index}");
    let mut fetch_source = source.clone();
    let source_fields = fetch_source
        .as_object_mut()
        .ok_or(ExecutionError::Configuration)?;
    source_fields.remove("dynamic_streams");
    source_fields.insert(
        "check".into(),
        serde_json::json!({"type":"CheckStream","stream_names":[name]}),
    );
    source_fields.insert(
        "streams".into(),
        serde_json::json!([{"type":"DeclarativeStream","name":name,"retriever":retriever}]),
    );

    let mut fetch_pipeline = pipeline.clone();
    fetch_pipeline["streams"] = serde_json::json!([{
        "name": name,
        "sync_mode": "full_refresh"
    }]);
    let mut fetch_plan = compile_with_mapper(&fetch_source, &fetch_pipeline, None, None)?;
    let fetcher = fetch_plan
        .streams
        .take(0)
        .ok_or(ExecutionError::Configuration)?;
    // PropertiesFromEndpoint is fetched once without a stream slice. The
    // endpoint may paginate, but cannot depend on an outer partition or cursor.
    if fetcher.partition.is_some() || fetcher.cursor.is_some() {
        return Err(ExecutionError::Unsupported);
    }
    Ok(fetcher)
}

pub(super) fn dynamic_schema_loader(
    value: &Value,
    source: &Value,
    pipeline: &Value,
    stream_index: usize,
) -> Result<DynamicSchemaPlan> {
    // narrower than the registry list of DynamicSchemaLoader: the literal differs only by `$parameters`, which the registry omits.
    fields(
        value,
        &[
            "retriever",
            "schema_type_identifier",
            "schema_transformations",
            "schema_filter",
            "$parameters",
        ],
    )?;
    if value
        .get("schema_filter")
        .is_some_and(|filter| !filter.is_null())
        || value.get("$parameters").is_some()
    {
        return Err(ExecutionError::Unsupported);
    }
    // The CDK applies these to the map of generated property schemas, as it applies a
    // stream's transformations to a record.
    let transformations = match value.get("schema_transformations") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(items)) if items.len() <= 16 => items
            .iter()
            .map(RecordTransform::compile)
            .collect::<Result<_>>()?,
        Some(_) => return Err(ExecutionError::Configuration),
    };
    let retriever = value
        .get("retriever")
        .filter(|retriever| {
            retriever.get("type").and_then(Value::as_str) == Some("SimpleRetriever")
        })
        .ok_or(ExecutionError::Unsupported)?;
    let fetcher = compile_property_fetcher(source, pipeline, stream_index, retriever)?;
    if fetcher.async_retriever.is_some() || fetcher.property_chunks().is_some() {
        return Err(ExecutionError::Unsupported);
    }

    let identifier = value
        .get("schema_type_identifier")
        .filter(|identifier| identifier.is_object())
        .ok_or(ExecutionError::Configuration)?;
    if identifier
        .get("type")
        .is_some_and(|kind| kind.as_str() != Some("SchemaTypeIdentifier"))
    {
        return Err(ExecutionError::Configuration);
    }
    // narrower than the registry list of SchemaTypeIdentifier: the literal differs only by `$parameters`, which the registry omits.
    fields(
        identifier,
        &[
            "schema_pointer",
            "key_pointer",
            "type_pointer",
            "types_mapping",
            "$parameters",
        ],
    )?;
    if identifier.get("$parameters").is_some() {
        return Err(ExecutionError::Unsupported);
    }
    let pointer = |key: &str, required: bool| -> Result<Vec<String>> {
        let Some(value) = identifier.get(key) else {
            return if required {
                Err(ExecutionError::Configuration)
            } else {
                Ok(Vec::new())
            };
        };
        let parts = value
            .as_array()
            .filter(|parts| parts.len() <= 32)
            .ok_or(ExecutionError::Configuration)?;
        parts
            .iter()
            .map(|part| {
                part.as_str()
                    .filter(|part| !part.is_empty() && !part.contains(['{', '}', '*']))
                    .map(str::to_owned)
                    .ok_or(ExecutionError::Unsupported)
            })
            .collect()
    };
    let schema_pointer = pointer("schema_pointer", false)?;
    let key_pointer = pointer("key_pointer", true)?;
    let type_pointer = identifier
        .get("type_pointer")
        .filter(|value| !value.is_null())
        .map(|_| pointer("type_pointer", true))
        .transpose()?;
    if key_pointer.is_empty() {
        return Err(ExecutionError::Configuration);
    }
    let mappings = match identifier.get("types_mapping") {
        None | Some(Value::Null) => &[][..],
        Some(Value::Array(mappings)) if mappings.len() <= 64 => mappings,
        Some(_) => return Err(ExecutionError::Configuration),
    };
    // Ordered, as the CDK reads them: the first entry whose `current_type` is the raw type
    // and whose condition holds supplies the target type. Two entries may therefore share a
    // `current_type` when their conditions differ; with no condition the later one is
    // unreachable, so that is a configuration error.
    let mut types_mapping: Vec<TypeMapping> = Vec::new();
    for mapping in mappings {
        fields_of(mapping, "TypesMap")?;
        let condition = match mapping.get("condition") {
            None | Some(Value::Null) => None,
            Some(Value::String(text)) => Some(Template::parse_type_condition(text)?),
            Some(_) => return Err(ExecutionError::Configuration),
        };
        let current: Vec<String> = match mapping.get("current_type") {
            Some(Value::String(value)) if !value.is_empty() => vec![value.clone()],
            Some(Value::Array(values)) if !values.is_empty() && values.len() <= 64 => values
                .iter()
                .map(|value| {
                    value
                        .as_str()
                        .filter(|value| !value.is_empty())
                        .map(str::to_owned)
                        .ok_or(ExecutionError::Configuration)
                })
                .collect::<Result<_>>()?,
            _ => return Err(ExecutionError::Configuration),
        };
        let target = mapping
            .get("target_type")
            .filter(|value| dynamic_schema_type(value))
            .cloned()
            .ok_or(ExecutionError::Configuration)?;
        if types_mapping.iter().any(|earlier| {
            earlier.condition.is_none() && earlier.current.iter().any(|t| current.contains(t))
        }) {
            return Err(ExecutionError::Configuration);
        }
        types_mapping.push(TypeMapping {
            current,
            target,
            condition,
        });
    }
    Ok(DynamicSchemaPlan {
        fetcher: Box::new(fetcher),
        schema_pointer,
        key_pointer,
        type_pointer,
        types_mapping,
        transformations,
    })
}

/// The JSON Schema each type name a `DynamicSchemaLoader` may produce stands for: every one is
/// nullable. A timestamp without a zone, and a time with or without one, carry their name in
/// `runnel_type`.
fn schema_type_fragment(name: &str) -> Option<Value> {
    use serde_json::json;
    Some(match name {
        "string" => json!({"type":["null","string"]}),
        "boolean" => json!({"type":["null","boolean"]}),
        "integer" => json!({"type":["null","integer"]}),
        "number" => json!({"type":["null","number"]}),
        "array" => json!({"type":["null","array"]}),
        "object" => json!({"type":["null","object"]}),
        "date" => json!({"type":["null","string"],"format":"date"}),
        "timestamp_with_timezone" => json!({"type":["null","string"],"format":"date-time"}),
        "timestamp_without_timezone" => json!({
            "type":["null","string"],"format":"date-time","runnel_type":"timestamp_without_timezone"
        }),
        "time_without_timezone" => json!({
            "type":["null","string"],"format":"time","runnel_type":"time_without_timezone"
        }),
        "time_with_timezone" => json!({
            "type":["null","string"],"format":"time","runnel_type":"time_with_timezone"
        }),
        _ => return None,
    })
}

/// A target type as the CDK reads it: a type name, a list of exactly two type names (a
/// `oneOf`), or a `ComplexFieldType` (`field_type` with optional `items`, itself a type name
/// or another such object).
fn dynamic_schema_type(value: &Value) -> bool {
    fn complex(value: &Value, depth: usize) -> bool {
        match value {
            Value::String(name) => schema_type_fragment(name).is_some(),
            Value::Object(object) if depth < 32 => {
                object
                    .keys()
                    .all(|key| matches!(key.as_str(), "field_type" | "items"))
                    && object
                        .get("field_type")
                        .and_then(Value::as_str)
                        .is_some_and(|name| schema_type_fragment(name).is_some())
                    && object
                        .get("items")
                        .is_none_or(|items| complex(items, depth + 1))
            }
            _ => false,
        }
    }
    match value {
        Value::Array(pair) => {
            pair.len() == 2
                && pair.iter().all(|name| {
                    name.as_str()
                        .is_some_and(|name| schema_type_fragment(name).is_some())
                })
        }
        other => complex(other, 0),
    }
}

fn dynamic_schema_type_schema(value: &Value) -> Result<Value> {
    match value {
        Value::String(name) => schema_type_fragment(name).ok_or(ExecutionError::Response),
        Value::Array(pair) => {
            let one_of = pair
                .iter()
                .map(|name| {
                    name.as_str()
                        .and_then(schema_type_fragment)
                        .ok_or(ExecutionError::Response)
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(serde_json::json!({"oneOf":one_of}))
        }
        Value::Object(object) => {
            let mut schema = object
                .get("field_type")
                .and_then(Value::as_str)
                .and_then(schema_type_fragment)
                .ok_or(ExecutionError::Response)?;
            if let Some(items) = object.get("items") {
                schema["items"] = dynamic_schema_type_schema(items)?;
            }
            Ok(schema)
        }
        _ => Err(ExecutionError::Response),
    }
}

pub(super) fn build_dynamic_schema(
    record: Option<&Value>,
    plan: &DynamicSchemaPlan,
    context: &Context<'_>,
) -> Result<Value> {
    const MAX_DYNAMIC_SCHEMA_PROPERTIES: usize = 1024;
    const MAX_DYNAMIC_SCHEMA_BYTES: usize = 1024 * 1024;
    let definitions: &[Value] = match record {
        Some(record) => dynamic_value_at_path(record, &plan.schema_pointer)
            .ok_or(ExecutionError::Response)?
            .as_array()
            .ok_or(ExecutionError::Response)?
            .as_slice(),
        None => &[],
    };
    if definitions.len() > MAX_DYNAMIC_SCHEMA_PROPERTIES {
        return Err(ExecutionError::Budget);
    }
    let mut properties = serde_json::Map::new();
    for definition in definitions {
        let key = dynamic_value_at_path(definition, &plan.key_pointer)
            .and_then(Value::as_str)
            .filter(|key| !key.is_empty() && key.len() <= 256 && !key.chars().any(char::is_control))
            .ok_or(ExecutionError::Response)?;
        let raw_type = match plan
            .type_pointer
            .as_ref()
            .and_then(|path| dynamic_value_at_path(definition, path))
        {
            None => "string",
            Some(Value::String(name)) => name.as_str(),
            Some(_) => return Err(ExecutionError::Response),
        };
        let mut target = None;
        for mapping in &plan.types_mapping {
            if mapping.current.iter().any(|name| name == raw_type)
                && match &mapping.condition {
                    Some(condition) => condition.type_condition_holds(context, definition)?,
                    None => true,
                }
            {
                target = Some(&mapping.target);
                break;
            }
        }
        let field_schema = match target {
            Some(target) => dynamic_schema_type_schema(target)?,
            None => schema_type_fragment(raw_type).ok_or(ExecutionError::Response)?,
        };
        if properties.insert(key.to_owned(), field_schema).is_some() {
            return Err(ExecutionError::Response);
        }
    }
    let mut properties = Value::Object(properties);
    let empty = Value::Null;
    for transformation in &plan.transformations {
        transformation.apply(&mut properties, context, &empty, &empty, &empty, 0)?;
    }
    let schema = serde_json::json!({
        "$schema":"https://json-schema.org/draft-07/schema#",
        "type":"object",
        "properties":properties,
        "additionalProperties":true
    });
    if serde_json::to_vec(&schema)
        .map_err(|_| ExecutionError::Response)?
        .len()
        > MAX_DYNAMIC_SCHEMA_BYTES
    {
        return Err(ExecutionError::Budget);
    }
    jsonschema::validator_for(&schema).map_err(|_| ExecutionError::Response)?;
    Ok(schema)
}

fn dynamic_value_at_path<'a>(value: &'a Value, path: &[String]) -> Option<&'a Value> {
    path.iter().try_fold(value, |value, part| match value {
        Value::Object(object) => object.get(part),
        Value::Array(array) => array.get(part.parse::<usize>().ok()?),
        _ => None,
    })
}

pub(super) fn split_property_fields(
    properties: &[String],
    always: &[String],
    limit: usize,
    limit_type: &str,
) -> Result<Vec<Vec<String>>> {
    if !matches!(limit_type, "characters" | "property_count") {
        return Err(ExecutionError::Configuration);
    }
    let mut chunks = Vec::new();
    let mut current = always.to_vec();
    let mut property_count = 0usize;
    let mut property_size = 0usize;
    for property in properties {
        let field_size = if limit_type == "characters" {
            property.chars().count().saturating_add(3)
        } else {
            1
        };
        if field_size > limit {
            return Err(ExecutionError::Budget);
        }
        let exceeds = if limit_type == "property_count" {
            property_count.saturating_add(1) > limit
        } else {
            property_size.saturating_add(field_size) > limit
        };
        if exceeds && property_count > 0 {
            chunks.push(std::mem::replace(&mut current, always.to_vec()));
            property_count = 0;
            property_size = 0;
        }
        current.push(property.clone());
        property_count += 1;
        property_size += field_size;
    }
    if !current.is_empty() || chunks.is_empty() {
        chunks.push(current);
    }
    Ok(chunks)
}

fn query_property(value: &Value, context: &Context<'_>) -> Result<String> {
    let value = value.as_str().ok_or(ExecutionError::Configuration)?;
    let value = Template::parse(value)?.value(context)?;
    let value = value.as_str().ok_or(ExecutionError::Configuration)?;
    if value.is_empty() || value.chars().any(char::is_control) {
        return Err(ExecutionError::Configuration);
    }
    Ok(value.to_owned())
}
