//! Config normalization: the `config_normalization` rules of a native manifest, and their
//! translation to and from the `ConfigNormalizationRules` transformations the engine applies.
//!
//! The rules run once, in order, when a Connection loads, before its config is checked against
//! `config_schema`. A rule is one transformation: `add_fields` (the CDK's `ConfigAddFields`),
//! `remap` (`ConfigRemapField`) or `remove_fields` (`ConfigRemoveFields`). Every rule keeps the
//! engine's bounds: at most 64 rules, 256 fields, 64 path segments of 256 bytes each.

use super::*;

const MAX_RULES: usize = 64;
const MAX_SEGMENTS: usize = 64;
const MAX_SEGMENT_BYTES: usize = 256;

/// The segments of a dot path, or the reason it is refused.
fn segments(path: &str, text: &str, restrict: bool) -> Result<Vec<Value>, Diagnostic> {
    let parts: Vec<&str> = text.split('.').collect();
    let bad = parts.len() > MAX_SEGMENTS
        || parts.iter().any(|part| {
            part.is_empty()
                || part.len() > MAX_SEGMENT_BYTES
                || part.chars().any(char::is_control)
                // The engine matches these names literally only where it adds a field.
                || (restrict && part.contains(['*', '?', '[', ']', '{', '}']))
        });
    if bad {
        return Err(invalid(
            path,
            "A config field path is dot-separated names: non-empty, at most 64 names of at most 256 bytes, without control characters or wildcards.",
        ));
    }
    Ok(parts.into_iter().map(Value::from).collect())
}

/// Lower the `config_normalization` list to the engine's `ConfigNormalizationRules`.
pub(super) fn lower(rules: &Value, path: &str) -> Result<Value, Diagnostic> {
    let rules = rules.as_array().filter(|rules| rules.len() <= MAX_RULES);
    let Some(rules) = rules else {
        return Err(invalid(
            path,
            "config_normalization holds at most 64 rules.",
        ));
    };
    let mut transformations = Vec::with_capacity(rules.len());
    for (index, rule) in rules.iter().enumerate() {
        let path = format!("{path}/{index}");
        transformations.push(lower_rule(rule, &path)?);
    }
    Ok(json!({"type": "ConfigNormalizationRules", "transformations": transformations}))
}

fn lower_rule(rule: &Value, path: &str) -> Result<Value, Diagnostic> {
    if let Some(fields) = rule.get("add_fields").and_then(Value::as_object) {
        let mut added = Vec::with_capacity(fields.len());
        for (name, value) in fields {
            let field_path = format!("{path}/add_fields/{name}");
            let (raw, value_type) = match value {
                Value::Object(object) => (&object["value"], object.get("value_type")),
                value => (value, None),
            };
            let template = match raw {
                Value::String(text) => text.clone(),
                Value::Number(_) | Value::Bool(_) => format!("{{{{ {raw} }}}}"),
                _ => {
                    return Err(invalid(
                        field_path,
                        "An added config field takes a template, a number or a boolean.",
                    ));
                }
            };
            let mut field = json!({
                "type": "AddedFieldDefinition",
                "path": segments(&field_path, name, false)?,
                "value": template
            });
            if let Some(value_type) = value_type {
                field["value_type"] = value_type.clone();
            }
            added.push(field);
        }
        let mut node = json!({"type": "ConfigAddFields", "fields": added});
        copy_fields(rule, &mut node, &[("when", "condition")]);
        return Ok(node);
    }
    if let Some(remap) = rule.get("remap") {
        let field = remap["field"].as_str().unwrap_or_default();
        return Ok(json!({
            "type": "ConfigRemapField",
            "field_path": segments(&format!("{path}/remap/field"), field, true)?,
            "map": remap["values"]
        }));
    }
    let removed = rule["remove_fields"]
        .as_array()
        .map_or(&[][..], Vec::as_slice);
    let pointers = removed
        .iter()
        .enumerate()
        .map(|(index, field)| {
            segments(
                &format!("{path}/remove_fields/{index}"),
                field.as_str().unwrap_or_default(),
                true,
            )
            .map(Value::Array)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut node = json!({"type": "ConfigRemoveFields", "field_pointers": pointers});
    copy_fields(rule, &mut node, &[("when", "condition")]);
    Ok(node)
}

#[cfg(feature = "airbyte-import")]
/// The dot path of a transformation's list of names, when no name holds a dot.
fn dotted(value: &Value, path: &str) -> Result<String, Diagnostic> {
    let names = value
        .as_array()
        .and_then(|names| names.iter().map(Value::as_str).collect::<Option<Vec<_>>>())
        .filter(|names| !names.is_empty() && names.iter().all(|name| !name.contains('.')))
        .ok_or_else(|| import::unsupported(path))?;
    Ok(names.join("."))
}

#[cfg(feature = "airbyte-import")]
/// The native `config_normalization` of an Airbyte `ConfigNormalizationRules`, or the path of the
/// first part a native manifest cannot hold: migrations (stored configuration is not changed),
/// validations, and transformations other than the three above.
pub(super) fn convert(rules: &Value, path: &str) -> Result<Value, Diagnostic> {
    import::kind(rules, "ConfigNormalizationRules", path)?;
    import::only_keys(rules, path, &["type", "transformations"])?;
    let transformations = rules["transformations"]
        .as_array()
        .filter(|list| !list.is_empty() && list.len() <= MAX_RULES)
        .ok_or_else(|| import::unsupported(format!("{path}/transformations")))?;
    let mut native = Vec::with_capacity(transformations.len());
    for (index, transformation) in transformations.iter().enumerate() {
        let path = format!("{path}/transformations/{index}");
        native.push(match transformation["type"].as_str() {
            Some("ConfigAddFields") => {
                let fields = transformation["fields"]
                    .as_array()
                    .filter(|fields| !fields.is_empty())
                    .ok_or_else(|| import::unsupported(format!("{path}/fields")))?;
                let mut added = serde_json::Map::new();
                for (position, field) in fields.iter().enumerate() {
                    let field_path = format!("{path}/fields/{position}");
                    let name = dotted(&field["path"], &format!("{field_path}/path"))?;
                    let entry = match field.get("value_type") {
                        Some(value_type) => {
                            json!({"value": field["value"], "value_type": value_type})
                        }
                        None => field["value"].clone(),
                    };
                    added.insert(name, entry);
                }
                let mut rule = json!({"add_fields": added});
                copy_fields(transformation, &mut rule, &[("condition", "when")]);
                rule
            }
            Some("ConfigRemapField") => json!({"remap": {
                "field": dotted(&transformation["field_path"], &format!("{path}/field_path"))?,
                "values": transformation["map"]
            }}),
            Some("ConfigRemoveFields") => {
                let pointers = transformation["field_pointers"]
                    .as_array()
                    .filter(|pointers| !pointers.is_empty())
                    .ok_or_else(|| import::unsupported(format!("{path}/field_pointers")))?;
                let mut removed = Vec::with_capacity(pointers.len());
                for (position, pointer) in pointers.iter().enumerate() {
                    removed.push(json!(dotted(
                        pointer,
                        &format!("{path}/field_pointers/{position}")
                    )?));
                }
                let mut rule = json!({"remove_fields": removed});
                copy_fields(transformation, &mut rule, &[("condition", "when")]);
                rule
            }
            _ => return Err(import::unsupported(format!("{path}/type"))),
        });
    }
    Ok(Value::Array(native))
}
