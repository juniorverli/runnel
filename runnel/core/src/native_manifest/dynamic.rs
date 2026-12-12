//! Dynamic streams: the `dynamic_streams` of a native manifest, lowered to the engine's
//! `DynamicDeclarativeStream` entries and back.
//!
//! A group is a stream template and a list of instances. The list is written in the manifest
//! (`values`), read from the Connection's config (`config_path`) or read from a request
//! (`request`). Each instance becomes one stream: the template with every text that reads
//! `{{ instance.<field> }}` rendered over the instance. The name of the template is such a text,
//! so each instance has a stream of its own. The engine resolves the groups when the Connection
//! loads, before streams are selected, and keeps its own bounds: 256 streams in all, 1 MiB of
//! instances, 16 MiB of generated definitions, 256 mappings for a group.

use super::*;

/// The most groups, and the most texts of one template that read the instance.
const MAX_GROUPS: usize = 16;
const MAX_MAPPINGS: usize = 256;
/// The deepest nesting of a template the walk follows.
const MAX_DEPTH: usize = 32;

/// The names a template reads the instance by; the engine's own name for one record of a list is
/// what the lowered text reads.
const INSTANCE: &str = "instance";
const COMPONENTS_VALUES: &str = "components_values";

/// `text` with every read of `instance` inside a `{{ }}` or `{% %}` block renamed to the engine's
/// `components_values`, and whether it had one. The name is replaced only as a whole word that is
/// not an attribute (`x.instance`) and not inside a quoted string.
pub(super) fn rewrite_reads(text: &str) -> (String, bool) {
    rename_reads(text, INSTANCE, COMPONENTS_VALUES)
}

/// `text` with every read of `from` inside a block renamed to `to`; the inverse of
/// `rewrite_reads` when the names are swapped.
fn rename_reads(text: &str, from: &str, to: &str) -> (String, bool) {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut changed = false;
    let mut at = 0;
    while at < bytes.len() {
        let opened = if text[at..].starts_with("{{") {
            Some("}}")
        } else if text[at..].starts_with("{%") {
            Some("%}")
        } else {
            None
        };
        let Some(close) = opened else {
            let next = text[at..].chars().next().expect("a character at an index");
            out.push(next);
            at += next.len_utf8();
            continue;
        };
        // Copy the opening, then the block up to its closing.
        out.push_str(&text[at..at + 2]);
        at += 2;
        let mut quote: Option<u8> = None;
        let mut previous_significant: Option<u8> = None;
        while at < bytes.len() {
            if quote.is_none() && text[at..].starts_with(close) {
                break;
            }
            let byte = bytes[at];
            if let Some(open) = quote {
                let next = text[at..].chars().next().expect("a character at an index");
                if byte == b'\\' {
                    out.push('\\');
                    at += 1;
                    if let Some(escaped) = text[at..].chars().next() {
                        out.push(escaped);
                        at += escaped.len_utf8();
                    }
                    continue;
                }
                if byte == open {
                    quote = None;
                }
                out.push(next);
                at += next.len_utf8();
                continue;
            }
            if byte == b'\'' || byte == b'"' {
                quote = Some(byte);
                previous_significant = Some(byte);
                out.push(byte as char);
                at += 1;
                continue;
            }
            if byte.is_ascii_alphabetic() || byte == b'_' {
                let end = text[at..]
                    .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                    .map_or(bytes.len(), |offset| at + offset);
                let word = &text[at..end];
                if word == from && previous_significant != Some(b'.') {
                    out.push_str(to);
                    changed = true;
                } else {
                    out.push_str(word);
                }
                previous_significant = Some(b'a');
                at = end;
                continue;
            }
            if !byte.is_ascii_whitespace() {
                previous_significant = Some(byte);
            }
            let next = text[at..].chars().next().expect("a character at an index");
            out.push(next);
            at += next.len_utf8();
        }
        // The closing, when the block has one.
        if at < bytes.len() {
            out.push_str(close);
            at += 2;
        }
    }
    (out, changed)
}

/// The mappings that give a generated stream its texts: one for each text of the lowered template
/// that reads the instance, at the path of that text in the template.
fn mappings(
    node: &Value,
    here: &mut Vec<String>,
    found: &mut Vec<Value>,
    path: &str,
) -> Result<(), Diagnostic> {
    if here.len() > MAX_DEPTH {
        return Err(invalid(path, "The template is nested too deeply."));
    }
    match node {
        Value::String(text) => {
            let (rewritten, changed) = rewrite_reads(text);
            if changed {
                found.push(json!({
                    "type": "ComponentMappingDefinition",
                    "field_path": here,
                    "value": rewritten,
                    "value_type": "string"
                }));
            }
        }
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                here.push(index.to_string());
                mappings(item, here, found, path)?;
                here.pop();
            }
        }
        Value::Object(fields) => {
            for (key, child) in fields {
                // A key that reads the instance cannot be filled in: the engine addresses a
                // generated field by the path of its key.
                if rewrite_reads(key).1 {
                    return Err(invalid(
                        path,
                        "A key of the template cannot read the instance; only the texts under a key can.",
                    ));
                }
                here.push(key.clone());
                mappings(child, here, found, path)?;
                here.pop();
            }
        }
        _ => {}
    }
    Ok(())
}

/// Lower `dynamic_streams`. `lower` lowers one native stream the way `streams` are lowered.
pub(super) fn lower(
    groups: &[Value],
    mut lower_stream: impl FnMut(&Value, &str) -> Result<Value, Diagnostic>,
) -> Result<Vec<Value>, Diagnostic> {
    if groups.len() > MAX_GROUPS {
        return Err(invalid(
            "/dynamic_streams",
            "A manifest declares at most 16 groups of dynamic streams.",
        ));
    }
    let mut names = BTreeSet::new();
    let mut lowered = Vec::with_capacity(groups.len());
    for (index, group) in groups.iter().enumerate() {
        let path = format!("/dynamic_streams/{index}");
        let name = group["name"].as_str().unwrap_or_default();
        if !names.insert(name) {
            return Err(invalid(
                format!("{path}/name"),
                "Dynamic stream group names must be unique.",
            ));
        }
        let template = &group["template"];
        let template_path = format!("{path}/template");
        for key in ["when"] {
            if template.get(key).is_some() {
                return Err(invalid(
                    format!("{template_path}/{key}"),
                    "A template of dynamic streams is a plain stream: it cannot have a condition.",
                ));
            }
        }
        let template_name = template["name"].as_str().unwrap_or_default();
        if !rewrite_reads(template_name).1 {
            return Err(invalid(
                format!("{template_path}/name"),
                "The name of the template must read the instance, for example {{ instance.id }}, so that each instance has its own stream.",
            ));
        }
        let stream = lower_stream(template, &template_path)?;
        let mut mapped = Vec::new();
        mappings(&stream, &mut Vec::new(), &mut mapped, &template_path)?;
        if mapped.len() > MAX_MAPPINGS {
            return Err(invalid(
                template_path,
                "A template reads the instance in at most 256 texts.",
            ));
        }
        let resolver = lower_instances(&group["instances"], &path, mapped, &mut lower_stream)?;
        lowered.push(json!({
            "type": "DynamicDeclarativeStream",
            "name": name,
            "stream_template": stream,
            "components_resolver": resolver
        }));
    }
    Ok(lowered)
}

fn lower_instances(
    instances: &Value,
    path: &str,
    mapping: Vec<Value>,
    lower_stream: &mut impl FnMut(&Value, &str) -> Result<Value, Diagnostic>,
) -> Result<Value, Diagnostic> {
    if let Some(values) = instances.get("values") {
        return Ok(json!({
            "type": "ParametrizedComponentsResolver",
            "stream_parameters": {
                "type": "StreamParametersDefinition",
                "list_of_parameters_for_stream": values
            },
            "components_mapping": mapping
        }));
    }
    if let Some(config_path) = instances.get("config_path") {
        return Ok(json!({
            "type": "ConfigComponentsResolver",
            "stream_config": {"type": "StreamConfig", "configs_pointer": config_path},
            "components_mapping": mapping
        }));
    }
    // The request is lowered as the requests of a stream are, so it has the same keys, retry,
    // pagination and decoder; only its records are read, and none is written.
    let request = &instances["request"];
    let request_path = format!("{path}/instances/request");
    let mut pseudo = request.clone();
    pseudo["name"] = json!("dynamic-stream-instances");
    let lowered = lower_stream(&pseudo, &request_path)?;
    let mut retriever = lowered["retriever"].clone();
    // A request of instances has no partitions of its own.
    retriever
        .as_object_mut()
        .expect("a lowered retriever is an object")
        .remove("partition_router");
    Ok(json!({
        "type": "HttpComponentsResolver",
        "retriever": retriever,
        "components_mapping": mapping
    }))
}

#[cfg(feature = "airbyte-import")]
/// Set the text at `field_path` of `node` to `text`; false when the path does not lead to an
/// object key or an array item of the template.
fn set_text(node: &mut Value, field_path: &[&str], text: String) -> bool {
    let Some((last, parents)) = field_path.split_last() else {
        return false;
    };
    let mut here = node;
    for segment in parents {
        let next = match here {
            Value::Object(fields) => fields.get_mut(*segment),
            Value::Array(items) => segment
                .parse::<usize>()
                .ok()
                .and_then(|index| items.get_mut(index)),
            _ => None,
        };
        match next {
            Some(next) => here = next,
            None => return false,
        }
    }
    match here {
        Value::Object(fields) => {
            fields.insert((*last).to_owned(), Value::String(text));
            true
        }
        Value::Array(items) => match last.parse::<usize>().ok().and_then(|i| items.get_mut(i)) {
            Some(item) => {
                *item = Value::String(text);
                true
            }
            None => false,
        },
        _ => false,
    }
}

#[cfg(feature = "airbyte-import")]
/// Convert the `dynamic_streams` of an Airbyte manifest to native groups; the inverse of `lower`.
/// `convert_stream` converts one Airbyte stream to its native form. A shape the native form does
/// not carry is refused, and the caller checks that the result lowers back to the original.
pub(super) fn convert(
    groups: &Value,
    path: &str,
    mut convert_stream: impl FnMut(&Value, &str) -> Result<Value, Diagnostic>,
) -> Result<Vec<Value>, Diagnostic> {
    let entries = groups.as_array().ok_or_else(|| import::unsupported(path))?;
    let mut converted = Vec::with_capacity(entries.len());
    for (index, group) in entries.iter().enumerate() {
        let path = format!("{path}/{index}");
        import::kind(group, "DynamicDeclarativeStream", &path)?;
        import::only_keys(
            group,
            &path,
            &["type", "name", "stream_template", "components_resolver"],
        )?;
        let name = group["name"]
            .as_str()
            .ok_or_else(|| import::unsupported(format!("{path}/name")))?;
        let resolver = &group["components_resolver"];
        let resolver_path = format!("{path}/components_resolver");
        let mut template = group["stream_template"].clone();
        let mappings = resolver["components_mapping"]
            .as_array()
            .ok_or_else(|| import::unsupported(format!("{resolver_path}/components_mapping")))?;
        for (offset, mapping) in mappings.iter().enumerate() {
            let mapping_path = format!("{resolver_path}/components_mapping/{offset}");
            import::kind(mapping, "ComponentMappingDefinition", &mapping_path)?;
            import::only_keys(
                mapping,
                &mapping_path,
                &["type", "field_path", "value", "value_type"],
            )?;
            if mapping
                .get("value_type")
                .is_some_and(|kind| kind != "string")
            {
                return Err(import::unsupported(format!("{mapping_path}/value_type")));
            }
            let field_path: Option<Vec<&str>> = mapping["field_path"]
                .as_array()
                .and_then(|segments| segments.iter().map(Value::as_str).collect());
            let text = mapping["value"].as_str();
            let (Some(field_path), Some(text)) = (field_path, text) else {
                return Err(import::unsupported(mapping_path));
            };
            let (text, _) = rename_reads(text, COMPONENTS_VALUES, INSTANCE);
            if !set_text(&mut template, &field_path, text) {
                return Err(import::unsupported(format!("{mapping_path}/field_path")));
            }
        }
        let instances = match resolver["type"].as_str() {
            Some("ParametrizedComponentsResolver") => {
                import::only_keys(
                    resolver,
                    &resolver_path,
                    &["type", "stream_parameters", "components_mapping"],
                )?;
                let parameters = &resolver["stream_parameters"];
                let parameters_path = format!("{resolver_path}/stream_parameters");
                import::kind(parameters, "StreamParametersDefinition", &parameters_path)?;
                import::only_keys(
                    parameters,
                    &parameters_path,
                    &["type", "list_of_parameters_for_stream"],
                )?;
                json!({"values": parameters["list_of_parameters_for_stream"]})
            }
            Some("ConfigComponentsResolver") => {
                import::only_keys(
                    resolver,
                    &resolver_path,
                    &["type", "stream_config", "components_mapping"],
                )?;
                let config = &resolver["stream_config"];
                let config_path = format!("{resolver_path}/stream_config");
                import::kind(config, "StreamConfig", &config_path)?;
                import::only_keys(config, &config_path, &["type", "configs_pointer"])?;
                json!({"config_path": config["configs_pointer"]})
            }
            Some("HttpComponentsResolver") => {
                import::only_keys(
                    resolver,
                    &resolver_path,
                    &["type", "retriever", "components_mapping"],
                )?;
                let pseudo = json!({
                    "type": "DeclarativeStream",
                    "name": "dynamic-stream-instances",
                    "retriever": resolver["retriever"]
                });
                let mut request = convert_stream(&pseudo, &format!("{resolver_path}/retriever"))?;
                request
                    .as_object_mut()
                    .expect("a converted stream is an object")
                    .remove("name");
                json!({"request": request})
            }
            _ => return Err(import::unsupported(format!("{resolver_path}/type"))),
        };
        let template = convert_stream(&template, &format!("{path}/stream_template"))?;
        converted.push(json!({"name": name, "instances": instances, "template": template}));
    }
    Ok(converted)
}

#[cfg(feature = "airbyte-import")]
/// The native groups of an Airbyte manifest's `dynamic_streams`, with the `check` entries
/// attached; empty when it has none.
pub(super) fn convert_source(
    source: &Value,
    convert_stream: impl FnMut(&Value, &str) -> Result<Value, Diagnostic>,
) -> Result<Vec<Value>, Diagnostic> {
    let mut groups = match source.get("dynamic_streams") {
        Some(groups) if groups.as_array().is_some_and(|groups| !groups.is_empty()) => {
            convert(groups, "/dynamic_streams", convert_stream)?
        }
        _ => Vec::new(),
    };
    if let Some(configs) = source.pointer("/check/dynamic_streams_check_configs") {
        attach_checks(&mut groups, configs, "/check/dynamic_streams_check_configs")?;
    }
    Ok(groups)
}

#[cfg(feature = "airbyte-import")]
/// Attach the `dynamic_streams_check_configs` of an Airbyte `check` to the native groups.
pub(super) fn attach_checks(
    groups: &mut [Value],
    configs: &Value,
    path: &str,
) -> Result<(), Diagnostic> {
    let entries = configs
        .as_array()
        .ok_or_else(|| import::unsupported(path))?;
    for (index, config) in entries.iter().enumerate() {
        let path = format!("{path}/{index}");
        import::kind(config, "DynamicStreamCheckConfig", &path)?;
        import::only_keys(
            config,
            &path,
            &["type", "dynamic_stream_name", "stream_count"],
        )?;
        let group = groups
            .iter_mut()
            .find(|group| group["name"] == config["dynamic_stream_name"])
            .filter(|group| group.get("check").is_none())
            .ok_or_else(|| import::unsupported(format!("{path}/dynamic_stream_name")))?;
        let mut check = json!({});
        copy_fields(config, &mut check, &[("stream_count", "stream_count")]);
        group["check"] = check;
    }
    Ok(())
}

/// The `check` entries of the groups: `runnel check` reads the first `stream_count` streams of
/// each group that declares one, or all of them.
pub(super) fn check_configs(groups: &[Value]) -> Vec<Value> {
    groups
        .iter()
        .filter_map(|group| {
            let check = group.get("check")?;
            let mut config = json!({
                "type": "DynamicStreamCheckConfig", "dynamic_stream_name": group["name"]
            });
            copy_fields(check, &mut config, &[("stream_count", "stream_count")]);
            Some(config)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn instance_reads_are_renamed_only_inside_blocks_as_whole_words() {
        for (text, expected, changed) in [
            ("{{ instance.id }}", "{{ components_values.id }}", true),
            (
                "tables/{{ instance['id'] }}/rows",
                "tables/{{ components_values['id'] }}/rows",
                true,
            ),
            (
                "{% if instance.x %}a{% endif %}",
                "{% if components_values.x %}a{% endif %}",
                true,
            ),
            // Outside a block, inside a quoted string, as an attribute and as part of a word.
            ("instance", "instance", false),
            ("{{ 'instance' }}", "{{ 'instance' }}", false),
            ("{{ config.instance }}", "{{ config.instance }}", false),
            ("{{ instances.x }}", "{{ instances.x }}", false),
            ("{{ my_instance }}", "{{ my_instance }}", false),
            (
                "{{ \"a\\\"b\" ~ instance.id }}",
                "{{ \"a\\\"b\" ~ components_values.id }}",
                true,
            ),
        ] {
            assert_eq!(
                rewrite_reads(text),
                (expected.to_owned(), changed),
                "{text}"
            );
        }
    }

    #[test]
    fn a_key_that_reads_the_instance_is_refused() {
        let mut found = Vec::new();
        let error = mappings(
            &json!({"params": {"{{ instance.id }}": "x"}}),
            &mut Vec::new(),
            &mut found,
            "/dynamic_streams/0/template",
        )
        .unwrap_err();
        assert_eq!(error.code, "RNL-MANIFEST-INVALID");
    }

    #[test]
    fn each_text_that_reads_the_instance_gets_a_mapping_at_its_path() {
        let mut found = Vec::new();
        mappings(
            &json!({"name": "t_{{ instance.id }}", "list": ["a", "{{ instance.k }}"], "n": 1}),
            &mut Vec::new(),
            &mut found,
            "",
        )
        .unwrap();
        let paths: Vec<&Value> = found.iter().map(|m| &m["field_path"]).collect();
        assert_eq!(paths, [&json!(["list", "1"]), &json!(["name"])]);
        assert_eq!(found[1]["value"], "t_{{ components_values.id }}");
    }
}
