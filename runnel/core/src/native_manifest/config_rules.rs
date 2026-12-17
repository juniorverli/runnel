//! Config normalization: the `config_normalization` rules of a native manifest, and their
//! translation to and from the `ConfigNormalizationRules` transformations the engine applies.
//!
//! The rules run once, in order, when a Pipeline loads, before its config is checked against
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
