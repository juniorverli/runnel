use super::*;

/// Expand the bounded config-only form of Airbyte `ConditionalStreams` before
/// the stream list is compiled or used by a dynamic-stream resolver.
/// The key an HTTP component resolver's record carries the slice it was read under: the
/// partition fields and `extra_fields` its router supplied, for `stream_slice` in a mapping.
pub(super) const RESOLVER_SLICE: &str = "__runnel_slice";

pub(super) fn expand_conditional_streams(
    source: &mut Value,
    config: &Map<String, Value>,
    secret_references: &BTreeSet<String>,
) -> Result<(), ValidationFailure> {
    let Some(streams) = source.get("streams").and_then(Value::as_array).cloned() else {
        return Ok(());
    };
    if !streams
        .iter()
        .any(|stream| stream.get("type").and_then(Value::as_str) == Some("ConditionalStreams"))
    {
        return Ok(());
    }

    // Validate every branch before pruning false conditions, so a disabled
    // branch cannot hide unsupported components or executable fields.
    let mut errors = graph_findings(source).map_err(|error| ValidationFailure(vec![error]))?;
    inspect_inline_secrets(source, "source", "", &mut errors);
    validate_component_semantics(source, "", secret_references, config, &mut errors);
    if let Err(error) = manifest::audit(source, "", config, secret_references) {
        errors.push(error);
    }
    if !errors.is_empty() {
        return Err(ValidationFailure(errors));
    }

    const MAX_STREAMS: usize = 256;
    const MAX_RESOLVED_BYTES: usize = 16 * 1024 * 1024;
    let mut expanded = Vec::new();
    let mut resolved_bytes = 0usize;
    for (index, stream) in streams.iter().enumerate() {
        let Some(conditional) = stream.as_object().filter(|object| {
            object.get("type").and_then(Value::as_str) == Some("ConditionalStreams")
        }) else {
            expanded.push(stream.clone());
            continue;
        };
        if conditional
            .keys()
            .any(|key| !["type", "condition", "streams"].contains(&key.as_str()))
        {
            return Err(unsupported_dynamic(&format!("/streams/{index}")));
        }
        let condition_text = conditional
            .get("condition")
            .and_then(Value::as_str)
            .filter(|condition| !condition.trim().is_empty())
            .ok_or_else(|| unsupported_dynamic(&format!("/streams/{index}/condition")))?;
        let condition = crate::expression::Template::parse_page(condition_text)
            .map_err(|_| unsupported_dynamic(&format!("/streams/{index}/condition")))?;
        if !condition.config_template_only()
            || condition
                .config_keys()
                .iter()
                .any(|key| secret_references.contains(key))
        {
            return Err(unsupported_dynamic(&format!("/streams/{index}/condition")));
        }
        let condition_value = {
            let partition = Map::new();
            let interval = Map::new();
            let state = Map::new();
            let config_value = Value::Object(config.clone());
            let response = Value::Null;
            let headers = Value::Null;
            let last_record = Value::Null;
            let parameters = Value::Null;
            let context = crate::expression::Context {
                config,
                partition: &partition,
                interval: &interval,
                state: &state,
                now: chrono::DateTime::<chrono::Utc>::from_timestamp(0, 0)
                    .expect("the Unix epoch is representable"),
            };
            let page = crate::expression::Page {
                response: &response,
                headers: &headers,
                last_record: &last_record,
                record: &config_value,
                last_page_size: 0,
                last_page_token_value: None,
                page_size: None,
                parameters: &parameters,
            };
            condition
                .page_value(&context, &page)
                .map_err(|_| unsupported_dynamic(&format!("/streams/{index}/condition")))?
        };
        let include = condition_value.as_bool().ok_or_else(|| {
            ValidationFailure(vec![diagnostic(
                "RNL-SOURCE-CONFIG-INVALID",
                "connection",
                "/config",
                "A ConditionalStreams condition must evaluate to a boolean.",
            )])
        })?;
        if !include {
            continue;
        }
        let children = conditional
            .get("streams")
            .and_then(Value::as_array)
            .filter(|children| children.len() <= MAX_STREAMS)
            .ok_or_else(|| {
                ValidationFailure(vec![diagnostic(
                    "RNL-MANIFEST-BUDGET-EXCEEDED",
                    "source",
                    format!("/streams/{index}/streams"),
                    "Conditional streams exceed the bounded stream expansion limit.",
                )])
            })?;
        if expanded.len().saturating_add(children.len()) > MAX_STREAMS {
            return Err(ValidationFailure(vec![diagnostic(
                "RNL-MANIFEST-BUDGET-EXCEEDED",
                "source",
                format!("/streams/{index}/streams"),
                "Conditional streams exceed the bounded stream expansion limit.",
            )]));
        }
        for child in children {
            if child.get("type").and_then(Value::as_str) != Some("DeclarativeStream") {
                return Err(unsupported_dynamic(&format!("/streams/{index}/streams")));
            }
            resolved_bytes = resolved_bytes.saturating_add(
                serde_json::to_vec(child)
                    .map_err(|_| unsupported_dynamic(&format!("/streams/{index}/streams")))?
                    .len(),
            );
            if resolved_bytes > MAX_RESOLVED_BYTES {
                return Err(ValidationFailure(vec![diagnostic(
                    "RNL-MANIFEST-BUDGET-EXCEEDED",
                    "source",
                    format!("/streams/{index}/streams"),
                    "Conditional stream definitions exceed the 16 MiB limit.",
                )]));
            }
            expanded.push(child.clone());
        }
    }
    source["streams"] = Value::Array(expanded);
    Ok(())
}

pub(super) fn expand_dynamic_streams(
    source: &mut Value,
    config: &Map<String, Value>,
    secret_references: &BTreeSet<String>,
) -> Result<(), ValidationFailure> {
    expand_conditional_streams(source, config, secret_references)?;
    expand_dynamic_streams_internal(source, config, secret_references, None, true)
}

pub(super) fn expand_dynamic_streams_for_http_preflight(
    source: &mut Value,
    config: &Map<String, Value>,
    secret_references: &BTreeSet<String>,
) -> Result<(), ValidationFailure> {
    expand_conditional_streams(source, config, secret_references)?;
    expand_dynamic_streams_internal(source, config, secret_references, None, false)
}

pub(super) fn expand_dynamic_streams_with_http_results(
    source: &mut Value,
    config: &Map<String, Value>,
    secret_references: &BTreeSet<String>,
    http_results: Option<&std::collections::BTreeMap<usize, Vec<Value>>>,
) -> Result<(), ValidationFailure> {
    expand_conditional_streams(source, config, secret_references)?;
    expand_dynamic_streams_internal(source, config, secret_references, http_results, true)
}

fn expand_dynamic_streams_internal(
    source: &mut Value,
    config: &Map<String, Value>,
    secret_references: &BTreeSet<String>,
    http_results: Option<&std::collections::BTreeMap<usize, Vec<Value>>>,
    strict_check_configs: bool,
) -> Result<(), ValidationFailure> {
    const MAX_DYNAMIC_STREAMS: usize = 256;
    const MAX_PARAMETER_BYTES: usize = 1024 * 1024;
    const MAX_RESOLVED_STREAM_BYTES: usize = 16 * 1024 * 1024;
    let dynamic_streams = source
        .get("dynamic_streams")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if dynamic_streams.is_empty() {
        if strict_check_configs {
            resolve_dynamic_stream_checks(source, &[], &BTreeMap::new(), true)?;
        } else if source
            .pointer("/check/dynamic_streams_check_configs")
            .and_then(Value::as_array)
            .is_some_and(Vec::is_empty)
            && let Some(check) = source.get_mut("check").and_then(Value::as_object_mut)
        {
            check.remove("dynamic_streams_check_configs");
        }
        return Ok(());
    }
    let mut resolved = Vec::new();
    let mut resolved_by_dynamic_name: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut declared_dynamic_names = Vec::with_capacity(dynamic_streams.len());
    let mut parameter_bytes = 0usize;
    let mut resolved_bytes = 0usize;
    for (dynamic_index, declaration) in dynamic_streams.iter().enumerate() {
        let base_path = format!("/dynamic_streams/{dynamic_index}");
        let dynamic_name = declaration
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("dynamic_stream_{dynamic_index}"));
        declared_dynamic_names.push(dynamic_name.clone());
        let template = declaration
            .get("stream_template")
            .filter(|value| value.is_object())
            .ok_or_else(|| unsupported_dynamic(&base_path))?;
        if template.get("type").and_then(Value::as_str) != Some("DeclarativeStream") {
            return Err(unsupported_dynamic(&base_path));
        }
        let resolver = declaration
            .get("components_resolver")
            .ok_or_else(|| unsupported_dynamic(&format!("{base_path}/components_resolver")))?;
        let mappings = resolver
            .get("components_mapping")
            .and_then(Value::as_array)
            .ok_or_else(|| unsupported_dynamic(&format!("{base_path}/components_resolver")))?;
        let allow_conditions =
            resolver.get("type").and_then(Value::as_str) == Some("ConfigComponentsResolver");
        validate_dynamic_mappings(
            template,
            mappings,
            config,
            secret_references,
            allow_conditions,
            &format!("{base_path}/components_resolver/components_mapping"),
        )?;
        let parameter_sets = match resolver.get("type").and_then(Value::as_str) {
            Some("ParametrizedComponentsResolver") => {
                let sets = resolver
                    .pointer("/stream_parameters/list_of_parameters_for_stream")
                    .and_then(Value::as_array)
                    .filter(|sets| !sets.is_empty())
                    .ok_or_else(|| {
                        unsupported_dynamic(&format!("{base_path}/components_resolver"))
                    })?;
                sets.clone()
            }
            Some("ConfigComponentsResolver") => {
                resolve_config_stream_values(resolver, config, secret_references, &base_path)?
            }
            Some("HttpComponentsResolver") => http_results
                .and_then(|results| results.get(&dynamic_index))
                .filter(|records| !records.is_empty())
                .cloned()
                .ok_or_else(|| {
                    unsupported_dynamic(&format!("{base_path}/components_resolver/retriever"))
                })?,
            _ => {
                return Err(unsupported_dynamic(&format!(
                    "{base_path}/components_resolver"
                )));
            }
        };
        if mappings.len() > 256
            || resolved.len().saturating_add(parameter_sets.len()) > MAX_DYNAMIC_STREAMS
        {
            return Err(ValidationFailure(vec![diagnostic(
                "RNL-MANIFEST-BUDGET-EXCEEDED",
                "source",
                format!("{base_path}/components_resolver"),
                "Resolved dynamic streams exceed the bounded expansion limit.",
            )]));
        }
        for (parameter_index, components_values) in parameter_sets.iter().enumerate() {
            let mut values = components_values
                .as_object()
                .ok_or_else(|| unsupported_dynamic(&format!(
                    "{base_path}/components_resolver/stream_parameters/list_of_parameters_for_stream/{parameter_index}"
                )))?
                .clone();
            // An HTTP resolver's record carries the slice its partition router read it under.
            let slice = match values.remove(RESOLVER_SLICE) {
                Some(Value::Object(slice)) => slice,
                _ => Map::new(),
            };
            let values = &values;
            parameter_bytes = parameter_bytes.saturating_add(
                serde_json::to_vec(components_values)
                    .map_err(|_| unsupported_dynamic(&base_path))?
                    .len(),
            );
            if parameter_bytes > MAX_PARAMETER_BYTES {
                return Err(ValidationFailure(vec![diagnostic(
                    "RNL-MANIFEST-BUDGET-EXCEEDED",
                    "source",
                    format!("{base_path}/components_resolver/stream_parameters"),
                    "Dynamic stream parameters exceed the 1 MiB limit.",
                )]));
            }
            let mut stream = template.clone();
            for (mapping_index, mapping) in mappings.iter().enumerate() {
                apply_dynamic_component_mapping(
                    &mut stream,
                    mapping,
                    &ResolverRecord {
                        values,
                        slice: &slice,
                    },
                    config,
                    secret_references,
                    allow_conditions,
                    &format!("{base_path}/components_resolver/components_mapping/{mapping_index}"),
                )?;
            }
            if stream
                .get("name")
                .and_then(Value::as_str)
                .is_none_or(str::is_empty)
            {
                return Err(ValidationFailure(vec![diagnostic(
                    "RNL-MANIFEST-DYNAMIC-STREAM-INVALID",
                    "source",
                    format!("{base_path}/stream_template/name"),
                    "Resolved dynamic streams require a non-empty name.",
                )]));
            }
            let generated_name = stream["name"]
                .as_str()
                .expect("validated stream name")
                .to_owned();
            resolved_by_dynamic_name
                .entry(dynamic_name.clone())
                .or_default()
                .push(generated_name);
            resolved_bytes = resolved_bytes.saturating_add(
                serde_json::to_vec(&stream)
                    .map_err(|_| unsupported_dynamic(&base_path))?
                    .len(),
            );
            if resolved_bytes > MAX_RESOLVED_STREAM_BYTES {
                return Err(ValidationFailure(vec![diagnostic(
                    "RNL-MANIFEST-BUDGET-EXCEEDED",
                    "source",
                    "/dynamic_streams",
                    "Resolved dynamic stream definitions exceed the 16 MiB expansion limit.",
                )]));
            }
            resolved.push(stream);
        }
    }
    let source_object = source
        .as_object_mut()
        .ok_or_else(|| unsupported_dynamic(""))?;
    let streams = source_object
        .entry("streams")
        .or_insert_with(|| Value::Array(Vec::new()))
        .as_array_mut()
        .ok_or_else(|| unsupported_dynamic("/streams"))?;
    if streams.len().saturating_add(resolved.len()) > MAX_DYNAMIC_STREAMS {
        return Err(ValidationFailure(vec![diagnostic(
            "RNL-MANIFEST-BUDGET-EXCEEDED",
            "source",
            "/dynamic_streams",
            "Resolved source exceeds the bounded 256 stream limit.",
        )]));
    }
    streams.extend(resolved);
    source_object.insert("dynamic_streams".into(), Value::Array(Vec::new()));
    resolve_dynamic_stream_checks(
        source,
        &declared_dynamic_names,
        &resolved_by_dynamic_name,
        strict_check_configs,
    )?;
    Ok(())
}

pub(super) fn resolve_dynamic_stream_checks(
    source: &mut Value,
    declared_names: &[String],
    generated_names: &BTreeMap<String, Vec<String>>,
    strict: bool,
) -> Result<(), ValidationFailure> {
    let Some(check) = source.get_mut("check").and_then(Value::as_object_mut) else {
        return Ok(());
    };
    if check.get("type").and_then(Value::as_str) != Some("CheckStream") {
        return Ok(());
    }
    let Some(configs) = check.get("dynamic_streams_check_configs") else {
        return Ok(());
    };
    let configs = configs
        .as_array()
        .ok_or_else(|| unsupported_dynamic("/check/dynamic_streams_check_configs"))?;
    let mut selected = check
        .get("stream_names")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut deferred = Vec::new();
    for (index, config) in configs.iter().enumerate() {
        let path = format!("/check/dynamic_streams_check_configs/{index}");
        let object = config
            .as_object()
            .ok_or_else(|| unsupported_dynamic(&path))?;
        if object
            .keys()
            .any(|key| !["type", "dynamic_stream_name", "stream_count"].contains(&key.as_str()))
            || object.get("type").and_then(Value::as_str) != Some("DynamicStreamCheckConfig")
        {
            return Err(unsupported_dynamic(&path));
        }
        let dynamic_name = object
            .get("dynamic_stream_name")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .ok_or_else(|| unsupported_dynamic(&format!("{path}/dynamic_stream_name")))?;
        let matching = declared_names
            .iter()
            .filter(|name| name.as_str() == dynamic_name)
            .count();
        if matching == 0 {
            if strict {
                return Err(unsupported_dynamic(&format!("{path}/dynamic_stream_name")));
            }
            deferred.push(config.clone());
            continue;
        }
        if matching != 1 {
            return Err(unsupported_dynamic(&format!("{path}/dynamic_stream_name")));
        }
        let names = generated_names
            .get(dynamic_name)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let count = match object.get("stream_count") {
            None => names.len(),
            Some(value) => value
                .as_u64()
                .filter(|count| *count > 0)
                .and_then(|count| usize::try_from(count).ok())
                .ok_or_else(|| unsupported_dynamic(&format!("{path}/stream_count")))?
                .min(names.len()),
        };
        selected.extend(names.iter().take(count).cloned().map(Value::String));
    }
    check.insert("stream_names".into(), Value::Array(selected));
    if deferred.is_empty() {
        check.remove("dynamic_streams_check_configs");
    } else {
        check.insert(
            "dynamic_streams_check_configs".into(),
            Value::Array(deferred),
        );
    }
    Ok(())
}

/// Check mapping structure and target paths without depending on resolver
/// output. This keeps malformed dynamic manifests in the offline preflight
/// phase, before an HTTP resolver can be called.
pub(super) fn validate_dynamic_mappings(
    template: &Value,
    mappings: &[Value],
    config: &Map<String, Value>,
    secret_references: &BTreeSet<String>,
    allow_conditions: bool,
    path: &str,
) -> Result<Value, ValidationFailure> {
    let mut values = Value::Object(Map::new());
    // What an HTTP resolver's partition router would supply to `stream_slice`.
    let mut slice = Map::new();
    for (index, mapping) in mappings.iter().enumerate() {
        let Some(mapping) = mapping.as_object() else {
            return Err(unsupported_dynamic(&format!("{path}/{index}")));
        };
        if mapping
            .get("type")
            .and_then(Value::as_str)
            .is_none_or(|kind| kind != "ComponentMappingDefinition")
        {
            return Err(unsupported_dynamic(&format!("{path}/{index}")));
        }
        if let Some(condition) = mapping.get("condition") {
            if !allow_conditions {
                return Err(unsupported_dynamic(&format!("{path}/{index}/condition")));
            }
            let condition = condition
                .as_str()
                .ok_or_else(|| unsupported_dynamic(&format!("{path}/{index}/condition")))?;
            let parsed = parse_mapping_condition(condition, &format!("{path}/{index}/condition"))?;
            if matches!(parsed.context, MappingConditionContext::Config)
                && parsed
                    .keys
                    .first()
                    .is_some_and(|key| secret_references.contains(key))
            {
                return Err(unsupported_dynamic(&format!("{path}/{index}/condition")));
            }
        }
        let Some(value) = mapping.get("value").and_then(Value::as_str) else {
            return Err(unsupported_dynamic(&format!("{path}/{index}")));
        };
        if let Some(keys) = value
            .strip_prefix("{{")
            .and_then(|value| value.strip_suffix("}}"))
            .map(str::trim)
            .and_then(|value| value.strip_prefix("components_values"))
            .map(str::trim)
            .and_then(parse_mapping_lookup_path)
        {
            set_dynamic_path(
                &mut values,
                &keys,
                Value::String("1".into()),
                true,
                &format!("{path}/{index}"),
            )?;
        } else if value.contains('{')
            && let Ok(parsed) = crate::expression::Template::parse(value)
        {
            // A template value reads its inputs by name: give each a representative value, a text
            // or, when the template adds a list to it, a list.
            let representative = [
                Value::from("preflight"),
                Value::from(vec!["preflight"]),
                Value::from(1),
            ]
            .into_iter()
            .find(|candidate| {
                let mut probe = Map::new();
                for component in parsed.component_paths() {
                    let mut holder = Value::Object(std::mem::take(&mut probe));
                    let _ = set_dynamic_path(&mut holder, &component, candidate.clone(), true, "");
                    probe = holder.as_object().cloned().unwrap_or_default();
                }
                mapping_value::parameter_mapping_value(
                    value,
                    &probe,
                    &Map::new(),
                    config,
                    secret_references,
                )
                .is_some()
            })
            .unwrap_or_else(|| Value::from("preflight"));
            for component in parsed.component_paths() {
                set_dynamic_path(
                    &mut values,
                    &component,
                    representative.clone(),
                    true,
                    &format!("{path}/{index}"),
                )?;
            }
            let (keys, extras) = parsed.slice_reads();
            for key in keys {
                slice.insert(key, Value::String("preflight".into()));
            }
            if !extras.is_empty() {
                let extra = slice
                    .entry(crate::expression::EXTRA_FIELDS)
                    .or_insert_with(|| Value::Object(Map::new()));
                if let Value::Object(extra) = extra {
                    for name in extras {
                        extra.insert(name, Value::String("preflight".into()));
                    }
                }
            }
        }
    }
    let mut candidate = template.clone();
    for (index, mapping) in mappings.iter().enumerate() {
        // Coercions need representative inputs of the declared scalar kind.
        if let Some(keys) = mapping
            .get("value")
            .and_then(Value::as_str)
            .and_then(|value| value.strip_prefix("{{"))
            .and_then(|value| value.strip_suffix("}}"))
            .map(str::trim)
            .and_then(|value| value.strip_prefix("components_values"))
            .map(str::trim)
            .and_then(parse_mapping_lookup_path)
        {
            let value = match mapping.get("value_type").and_then(Value::as_str) {
                Some("integer" | "number") => Value::String("1".into()),
                Some("boolean") => Value::String("true".into()),
                _ => Value::String("preflight".into()),
            };
            set_dynamic_path(&mut values, &keys, value, true, &format!("{path}/{index}"))?;
        }
        let mut mapping_without_condition = mapping.clone();
        if let Some(object) = mapping_without_condition.as_object_mut() {
            object.remove("condition");
        }
        apply_component_mapping(
            &mut candidate,
            &mapping_without_condition,
            values
                .as_object()
                .ok_or_else(|| unsupported_dynamic(path))?,
            &slice,
            config,
            secret_references,
            &format!("{path}/{index}"),
        )?;
    }
    Ok(candidate)
}

#[derive(Clone, Copy)]
enum MappingConditionContext {
    ComponentsValues,
    Config,
}

struct MappingCondition {
    context: MappingConditionContext,
    keys: Vec<String>,
    default: Value,
    contains: Option<String>,
}

fn parse_mapping_condition(
    template: &str,
    path: &str,
) -> Result<MappingCondition, ValidationFailure> {
    let expression = template
        .strip_prefix("{{")
        .and_then(|value| value.strip_suffix("}}"))
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| unsupported_dynamic(path))?;
    let (contains, lookup) = if let Some((needle, lookup)) = expression.split_once(" in ") {
        let needle = condition_string_literal(needle.trim())
            .filter(|value| !value.is_empty() && !value.chars().any(char::is_control))
            .ok_or_else(|| unsupported_dynamic(path))?;
        (Some(needle), lookup.trim())
    } else {
        (None, expression)
    };
    let (context, mut rest) = [
        (
            "components_values.",
            MappingConditionContext::ComponentsValues,
        ),
        ("config.", MappingConditionContext::Config),
    ]
    .into_iter()
    .find_map(|(prefix, context)| lookup.strip_prefix(prefix).map(|rest| (context, rest)))
    .ok_or_else(|| unsupported_dynamic(path))?;
    let mut keys = Vec::new();
    let default = loop {
        let arguments = rest
            .strip_prefix("get(")
            .and_then(take_condition_call)
            .ok_or_else(|| unsupported_dynamic(path))?;
        let mut args = arguments.splitn(2, ',').map(str::trim);
        let key = args
            .next()
            .and_then(condition_string_literal)
            .filter(|key| {
                !key.is_empty()
                    && key.len() <= 256
                    && !key.chars().any(char::is_control)
                    && !key.contains(['{', '}'])
            })
            .ok_or_else(|| unsupported_dynamic(path))?;
        keys.push(key);
        if keys.len() > 16 {
            return Err(unsupported_dynamic(path));
        }
        let default_arg = args.next();
        let current_default = match default_arg {
            None | Some("None") => Value::Null,
            Some(value) => condition_string_literal(value)
                .map(Value::String)
                .ok_or_else(|| unsupported_dynamic(path))?,
        };
        rest = &rest[arguments.len() + "get()".len()..];
        if rest.is_empty() {
            break current_default;
        }
        if default_arg.is_some() || !rest.starts_with(".get(") {
            return Err(unsupported_dynamic(path));
        }
        rest = &rest[1..];
    };
    Ok(MappingCondition {
        context,
        keys,
        default,
        contains,
    })
}

fn take_condition_call(value: &str) -> Option<&str> {
    let bytes = value.as_bytes();
    let mut quote = None;
    for (index, byte) in bytes.iter().copied().enumerate() {
        if let Some(active) = quote {
            if byte == active {
                quote = None;
            } else if byte == b'\\' {
                return None;
            }
        } else if matches!(byte, b'\'' | b'"') {
            quote = Some(byte);
        } else if byte == b')' {
            return Some(&value[..index]);
        }
    }
    None
}

fn condition_string_literal(value: &str) -> Option<String> {
    let quote = value.chars().next()?;
    if !matches!(quote, '\'' | '"') || value.len() < 2 || !value.ends_with(quote) {
        return None;
    }
    let inner = &value[1..value.len() - 1];
    (!inner.contains([quote, '\\'])).then(|| inner.to_owned())
}

fn mapping_condition_matches(
    condition: &MappingCondition,
    components_values: &Map<String, Value>,
    config: &Map<String, Value>,
    secret_references: &BTreeSet<String>,
    path: &str,
) -> Result<bool, ValidationFailure> {
    let root_key = condition
        .keys
        .first()
        .ok_or_else(|| unsupported_dynamic(path))?;
    let mut value = match condition.context {
        MappingConditionContext::ComponentsValues => components_values.get(root_key),
        MappingConditionContext::Config => {
            if secret_references.contains(root_key) {
                return Err(unsupported_dynamic(path));
            }
            config.get(root_key)
        }
    };
    for key in condition.keys.iter().skip(1) {
        value = value
            .and_then(Value::as_object)
            .and_then(|object| object.get(key));
    }
    let value = value.unwrap_or(&condition.default);
    if let Some(needle) = &condition.contains {
        return Ok(match value {
            Value::String(value) => value.contains(needle),
            Value::Array(values) => values.contains(&Value::String(needle.clone())),
            Value::Object(values) => values.contains_key(needle),
            _ => false,
        });
    }
    Ok(match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(value) => value.as_f64().is_some_and(|value| value != 0.0),
        Value::String(value) => !value.is_empty(),
        Value::Array(value) => !value.is_empty(),
        Value::Object(value) => !value.is_empty(),
    })
}

/// What a mapping can read about the record a generated stream comes from.
struct ResolverRecord<'a> {
    /// The record's own fields: `components_values`.
    values: &'a Map<String, Value>,
    /// The slice its partition router read it under: `stream_slice`.
    slice: &'a Map<String, Value>,
}

fn apply_dynamic_component_mapping(
    stream: &mut Value,
    mapping: &Value,
    record: &ResolverRecord<'_>,
    config: &Map<String, Value>,
    secret_references: &BTreeSet<String>,
    allow_conditions: bool,
    path: &str,
) -> Result<(), ValidationFailure> {
    let (components_values, slice) = (record.values, record.slice);
    if let Some(condition) = mapping.get("condition") {
        if !allow_conditions {
            return Err(unsupported_dynamic(&format!("{path}/condition")));
        }
        let condition = condition
            .as_str()
            .ok_or_else(|| unsupported_dynamic(&format!("{path}/condition")))?;
        let condition = parse_mapping_condition(condition, &format!("{path}/condition"))?;
        if !mapping_condition_matches(
            &condition,
            components_values,
            config,
            secret_references,
            &format!("{path}/condition"),
        )? {
            return Ok(());
        }
        let mut mapping_without_condition = mapping.clone();
        mapping_without_condition
            .as_object_mut()
            .ok_or_else(|| unsupported_dynamic(path))?
            .remove("condition");
        return apply_component_mapping(
            stream,
            &mapping_without_condition,
            components_values,
            slice,
            config,
            secret_references,
            path,
        );
    }
    apply_component_mapping(
        stream,
        mapping,
        components_values,
        slice,
        config,
        secret_references,
        path,
    )
}

pub(super) fn resolve_config_stream_values(
    resolver: &Value,
    config: &Map<String, Value>,
    secret_references: &BTreeSet<String>,
    base_path: &str,
) -> Result<Vec<Value>, ValidationFailure> {
    let stream_config = resolver
        .get("stream_config")
        .filter(|value| value.is_object())
        .ok_or_else(|| {
            unsupported_dynamic(&format!("{base_path}/components_resolver/stream_config"))
        })?;
    let path = stream_config
        .get("configs_pointer")
        .and_then(Value::as_array)
        .filter(|parts| !parts.is_empty() && parts.len() <= 16)
        .ok_or_else(|| {
            unsupported_dynamic(&format!(
                "{base_path}/components_resolver/stream_config/configs_pointer"
            ))
        })?;
    let mut selected = Some(Value::Object(config.clone()));
    for (index, segment) in path.iter().enumerate() {
        let segment = segment
            .as_str()
            .filter(|segment| {
                !segment.is_empty()
                    && !segment.contains(['{', '}', '*'])
                    && !segment.chars().any(char::is_control)
            })
            .ok_or_else(|| {
                unsupported_dynamic(&format!(
                    "{base_path}/components_resolver/stream_config/configs_pointer/{index}"
                ))
            })?;
        selected = selected
            .as_ref()
            .and_then(Value::as_object)
            .and_then(|object| object.get(segment))
            .cloned();
        if selected.is_none() {
            break;
        }
    }
    let values = match selected {
        Some(Value::Array(values)) => values,
        Some(_) => {
            return Err(unsupported_dynamic(&format!(
                "{base_path}/components_resolver/stream_config/configs_pointer"
            )));
        }
        None => stream_config
            .get("default_values")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default(),
    };
    // No configured items is no generated stream, as in the CDK.
    if values.len() > 256
        || values
            .iter()
            .any(|value| !value.is_object() || contains_secret_key(value, secret_references))
    {
        return Err(unsupported_dynamic(&format!(
            "{base_path}/components_resolver/stream_config"
        )));
    }
    Ok(values)
}

pub(super) fn contains_secret_key(value: &Value, secret_references: &BTreeSet<String>) -> bool {
    match value {
        Value::Object(object) => object.iter().any(|(key, value)| {
            secret_references.contains(key) || contains_secret_key(value, secret_references)
        }),
        Value::Array(values) => values
            .iter()
            .any(|value| contains_secret_key(value, secret_references)),
        _ => false,
    }
}

pub(super) fn apply_component_mapping(
    stream: &mut Value,
    mapping: &Value,
    components_values: &Map<String, Value>,
    slice: &Map<String, Value>,
    config: &Map<String, Value>,
    secret_references: &BTreeSet<String>,
    path: &str,
) -> Result<(), ValidationFailure> {
    let mapping = mapping
        .as_object()
        .ok_or_else(|| unsupported_dynamic(path))?;
    if mapping.keys().any(|key| {
        ![
            "type",
            "field_path",
            "value",
            "value_type",
            "create_or_update",
        ]
        .contains(&key.as_str())
    }) || mapping.get("type").and_then(Value::as_str) != Some("ComponentMappingDefinition")
    {
        return Err(unsupported_dynamic(path));
    }
    let field_path = mapping
        .get("field_path")
        .and_then(Value::as_array)
        .filter(|parts| !parts.is_empty() && parts.len() <= 16)
        .ok_or_else(|| unsupported_dynamic(path))?
        .iter()
        .map(|part| {
            part.as_str()
                .filter(|part| {
                    !part.is_empty()
                        && !part.contains(['{', '}', '*'])
                        && !part.chars().any(char::is_control)
                })
                .map(str::to_owned)
                .ok_or_else(|| unsupported_dynamic(path))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let raw_value = mapping
        .get("value")
        .and_then(Value::as_str)
        .ok_or_else(|| unsupported_dynamic(path))?;
    let mut value = parameter_mapping_value(
        raw_value,
        components_values,
        slice,
        config,
        secret_references,
    )
    .ok_or_else(|| unsupported_dynamic(path))?;
    // A generated stream's texts are templates when the run reads them. A value that came from
    // a record must stay text: one that carries template syntax would make the stream read the
    // config, so the generated stream is refused. A mapping that says `value_type: string` is
    // such a text (a native manifest's mappings all do); one that carries a whole structure from
    // the list, with its own templates, is the author's own and stays as the CDK reads it.
    if mapping.get("value_type").and_then(Value::as_str) == Some("string")
        && raw_value.contains("components_values")
        && carries_template_syntax(&value)
    {
        return Err(unsupported_dynamic(path));
    }
    if let Some(value_type) = mapping.get("value_type") {
        value = coerce_component_value(
            value,
            value_type
                .as_str()
                .ok_or_else(|| unsupported_dynamic(path))?,
        )
        .ok_or_else(|| unsupported_dynamic(path))?;
    }
    let create = match mapping.get("create_or_update") {
        None => false,
        Some(Value::Bool(value)) => *value,
        Some(_) => return Err(unsupported_dynamic(path)),
    };
    set_dynamic_path(stream, &field_path, value, create, path)
}

fn carries_template_syntax(value: &Value) -> bool {
    match value {
        Value::String(text) => ["{{", "{%", "{#"].iter().any(|open| text.contains(open)),
        Value::Array(items) => items.iter().any(carries_template_syntax),
        Value::Object(fields) => fields.values().any(carries_template_syntax),
        _ => false,
    }
}

pub(super) fn coerce_component_value(value: Value, value_type: &str) -> Option<Value> {
    let string = || {
        value
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| value.to_string())
    };
    match value_type {
        "string" => Some(Value::String(string())),
        "integer" => value
            .as_i64()
            .map(Value::from)
            .or_else(|| value.as_str()?.parse::<i64>().ok().map(Value::from)),
        "number" => value
            .as_f64()
            .and_then(serde_json::Number::from_f64)
            .map(Value::Number)
            .or_else(|| {
                value
                    .as_str()?
                    .parse::<f64>()
                    .ok()
                    .and_then(serde_json::Number::from_f64)
                    .map(Value::Number)
            }),
        "boolean" => value
            .as_bool()
            .map(Value::Bool)
            .or_else(|| value.as_str()?.parse::<bool>().ok().map(Value::Bool)),
        _ => None,
    }
}

pub(super) fn set_dynamic_path(
    root: &mut Value,
    path: &[String],
    value: Value,
    create: bool,
    diagnostic_path: &str,
) -> Result<(), ValidationFailure> {
    let mut current = root;
    for segment in &path[..path.len() - 1] {
        // A numeric segment indexes a list (`transformations`, `0`, `fields`, `0`, ...); a
        // list is never extended, so an index it lacks is a path nothing can fill.
        if let Value::Array(items) = current {
            let index = segment
                .parse::<usize>()
                .map_err(|_| unsupported_dynamic(diagnostic_path))?;
            match items.get_mut(index) {
                Some(item) => {
                    current = item;
                    continue;
                }
                None if create => return Err(unsupported_dynamic(diagnostic_path)),
                None => return Ok(()),
            }
        }
        let object = current
            .as_object_mut()
            .ok_or_else(|| unsupported_dynamic(diagnostic_path))?;
        if !object.contains_key(segment) {
            if !create {
                return Ok(());
            }
            object.insert(segment.clone(), Value::Object(Map::new()));
        }
        current = object
            .get_mut(segment)
            .ok_or_else(|| unsupported_dynamic(diagnostic_path))?;
    }
    let leaf = path.last().expect("non-empty field_path validated");
    if let Value::Array(items) = current {
        let index = leaf
            .parse::<usize>()
            .map_err(|_| unsupported_dynamic(diagnostic_path))?;
        match items.get_mut(index) {
            Some(item) => *item = value,
            None if create => return Err(unsupported_dynamic(diagnostic_path)),
            None => {}
        }
        return Ok(());
    }
    let object = current
        .as_object_mut()
        .ok_or_else(|| unsupported_dynamic(diagnostic_path))?;
    if create || object.contains_key(leaf) {
        object.insert(leaf.clone(), value);
    }
    Ok(())
}

pub(super) fn unsupported_dynamic(path: &str) -> ValidationFailure {
    ValidationFailure(vec![diagnostic(
        "RNL-MANIFEST-COMPONENT-UNSUPPORTED",
        "source",
        path,
        "Dynamic stream resolver uses behavior outside Runnel's bounded subset.",
    )])
}

#[cfg(test)]
#[path = "../../tests/unit/load/dynamic/tests.rs"]
mod tests;
