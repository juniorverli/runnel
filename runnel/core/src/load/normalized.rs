//! The Connection's config after normalization, as `inspect` shows it.

use serde_json::{Map, Value, json};

use crate::secret_paths::SECRET_MARKER;

/// What replaces a value the config schema marks secret.
pub(super) const REDACTED: &str = "[redacted]";

/// The normalized `config` of `connection`, with every value its source's config schema marks
/// secret replaced by [`REDACTED`]. A config holds no secret value after the load (a secret is a
/// reference in `secrets`, and a literal one is refused), so this is the second guard: the
/// printed form cannot carry one even if a rule copied it.
pub(super) fn redacted_config(source: &Value, connection: &Value) -> Value {
    let Some(config) = connection.get("config").and_then(Value::as_object) else {
        return Value::Null;
    };
    let mut config = config.clone();
    if let Some(schema) = source.pointer("/spec/connection_specification") {
        redact(schema, &mut config, 0);
    }
    Value::Object(config)
}

/// The `config` of a Connection's source block after the native manifest's `config_normalization`
/// ran on it, or `None` when the manifest does not lower or a rule cannot be applied (the load
/// that applies the rules reports that).
pub(super) fn normalize_block(
    manifest: &Value,
    config: &Map<String, Value>,
    secrets: &Map<String, Value>,
) -> Option<Map<String, Value>> {
    let lowered = crate::native_manifest::lower(manifest).ok()?;
    let mut staged = json!({"config": config, "secrets": secrets});
    crate::execution::normalize_source_config(&lowered, &mut staged).ok()?;
    staged.get_mut("config")?.take().as_object().cloned()
}

/// The keywords that mark a leaf of a configuration schema as a secret. A build with
/// `airbyte-import` also honours the marker of an Airbyte connection specification.
#[cfg(feature = "airbyte-import")]
const SECRET_MARKERS: &[&str] = &[SECRET_MARKER, "airbyte_secret"];
#[cfg(not(feature = "airbyte-import"))]
const SECRET_MARKERS: &[&str] = &[SECRET_MARKER];

fn secret(schema: &Value) -> bool {
    SECRET_MARKERS
        .iter()
        .any(|key| schema.get(*key) == Some(&Value::Bool(true)))
}

fn redact(schema: &Value, config: &mut Map<String, Value>, depth: usize) {
    if depth > 32 {
        return;
    }
    let Some(properties) = schema.get("properties").and_then(Value::as_object) else {
        return;
    };
    for (name, property) in properties {
        let Some(value) = config.get_mut(name) else {
            continue;
        };
        if secret(property) {
            *value = Value::String(REDACTED.to_owned());
        } else if let Some(nested) = value.as_object_mut() {
            redact(property, nested, depth + 1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_secret_marked_value_is_replaced_at_any_depth() {
        let source = json!({"spec": {"connection_specification": {"properties": {
            "token": {"type": "string", "secret": true},
            "auth": {"type": "object", "properties": {"key": {"secret": true}}},
            "region": {"type": "string"}
        }}}});
        let connection = json!({"config": {
            "token": "t-1", "auth": {"key": "k-1", "name": "n"}, "region": "eu"
        }});
        assert_eq!(
            redacted_config(&source, &connection),
            json!({"token": "[redacted]", "auth": {"key": "[redacted]", "name": "n"}, "region": "eu"})
        );
    }

    /// A build that reads the Airbyte declarative format also honours the marker of its
    /// connection specification.
    #[cfg(feature = "airbyte-import")]
    #[test]
    fn the_marker_of_an_imported_specification_is_a_secret() {
        let source = json!({"spec": {"connection_specification": {"properties": {
            "key": {"type": "string", "airbyte_secret": true},
            "region": {"type": "string"}
        }}}});
        let connection = json!({"config": {"key": "k-1", "region": "eu"}});
        assert_eq!(
            redacted_config(&source, &connection),
            json!({"key": "[redacted]", "region": "eu"})
        );
    }

    #[test]
    fn a_connection_without_config_has_none() {
        assert_eq!(redacted_config(&json!({}), &json!({})), Value::Null);
    }
}
