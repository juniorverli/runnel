//! Repairs for the JSON Schemas of a manifest that the Airbyte CDK accepts and a draft-07
//! validator refuses.
use serde_json::Value;

/// Drop the repeated entries of every `type` list (`["null", "null"]`), which the JSON Schema
/// metaschema refuses and the CDK passes on unchecked.
pub(crate) fn dedupe_types(schema: &mut Value) {
    match schema {
        Value::Object(object) => {
            for (key, value) in object.iter_mut() {
                if key == "type"
                    && let Value::Array(types) = value
                {
                    let mut seen = Vec::new();
                    types.retain(|entry| {
                        let new = !seen.contains(entry);
                        if new {
                            seen.push(entry.clone());
                        }
                        new
                    });
                } else {
                    dedupe_types(value);
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(dedupe_types),
        _ => {}
    }
}

/// Real specs list a required property twice (`required: [api_key, api_key]`); the Airbyte
/// CDK accepts that, a draft-07 validator refuses it. Keep the first of each name.
pub(crate) fn dedupe_required(schema: &mut Value) {
    match schema {
        Value::Object(map) => {
            if let Some(Value::Array(required)) = map.get_mut("required") {
                let mut seen = std::collections::HashSet::new();
                required.retain(|name| seen.insert(name.to_string()));
            }
            map.values_mut().for_each(dedupe_required);
        }
        Value::Array(items) => items.iter_mut().for_each(dedupe_required),
        _ => {}
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/schema_fixes/dedupe_tests.rs"]
mod dedupe_tests;
