//! The value a `ComponentMappingDefinition` gives a generated stream field: a plain value, a
//! `components_values` or config read, or a template over the record, its slice and the config.
use super::*;

pub(super) fn parameter_mapping_value(
    template: &str,
    components_values: &Map<String, Value>,
    slice: &Map<String, Value>,
    config: &Map<String, Value>,
    secret_references: &BTreeSet<String>,
) -> Option<Value> {
    simple_mapping_value(template, components_values, config, secret_references).or_else(|| {
        rendered_mapping_value(
            template,
            components_values,
            slice,
            config,
            secret_references,
        )
    })
}

/// A value written as a template of the request grammar: text, `{{ }}` expressions over
/// `components_values`, `stream_slice` and the config, and `{% if %}` blocks. The slice is
/// what the resolver's partition router carried with the record. A template that reads a
/// secret or the clock is refused, since the generated stream names must not depend on
/// either.
fn rendered_mapping_value(
    template: &str,
    components_values: &Map<String, Value>,
    slice: &Map<String, Value>,
    config: &Map<String, Value>,
    secret_references: &BTreeSet<String>,
) -> Option<Value> {
    if !template.contains(['{']) {
        return None;
    }
    let parsed = crate::expression::Template::parse(template).ok()?;
    if parsed.reads_clock()
        || parsed
            .config_keys()
            .iter()
            .any(|key| secret_references.contains(key))
        // A config key the template cannot do without must be there, as the simple form
        // requires.
        || parsed
            .required_config_keys()
            .iter()
            .any(|key| !config.contains_key(key))
    {
        return None;
    }
    let mut partition = slice.clone();
    partition.insert(
        crate::expression::COMPONENTS_VALUES.to_owned(),
        Value::Object(components_values.clone()),
    );
    let empty = Map::new();
    let context = crate::expression::Context {
        config,
        partition: &partition,
        interval: &empty,
        state: &empty,
        now: crate::expression::parse_datetime("1970-01-01T00:00:00Z").ok()?,
    };
    parsed.value(&context).ok()
}

fn simple_mapping_value(
    template: &str,
    components_values: &Map<String, Value>,
    config: &Map<String, Value>,
    secret_references: &BTreeSet<String>,
) -> Option<Value> {
    if template.starts_with("{{") && template.ends_with("}}") {
        let expression = template[2..template.len() - 2].trim();
        let (root, context, is_config) =
            if let Some(expression) = expression.strip_prefix("components_values") {
                (expression, components_values, false)
            } else {
                let expression = expression.strip_prefix("config")?;
                (expression, config, true)
            };
        let keys = parse_mapping_lookup_path(root)?;
        if is_config && secret_references.contains(&keys[0]) {
            return None;
        }
        let mut value = context.get(&keys[0])?;
        for key in keys.iter().skip(1) {
            value = value.as_object()?.get(key)?;
        }
        return Some(value.clone());
    }
    if template.contains(['{', '}']) {
        return None;
    }
    Some(Value::String(template.to_owned()))
}

pub(super) fn parse_mapping_lookup_path(expression: &str) -> Option<Vec<String>> {
    let mut remaining = expression.trim();
    let mut keys = Vec::new();
    while !remaining.is_empty() {
        let key = if let Some(rest) = remaining.strip_prefix('.') {
            let end = rest.find(['.', '[']).unwrap_or(rest.len());
            let key = &rest[..end];
            if key.is_empty()
                || !key
                    .chars()
                    .all(|character| character.is_ascii_alphanumeric() || character == '_')
            {
                return None;
            }
            remaining = &rest[end..];
            key.to_owned()
        } else if let Some(rest) = remaining.strip_prefix("['") {
            let end = rest.find("']")?;
            let key = &rest[..end];
            if key.is_empty() || key.contains(['\\', '\'', '{', '}']) {
                return None;
            }
            remaining = &rest[end + 2..];
            key.to_owned()
        } else {
            let rest = remaining.strip_prefix("[\"")?;
            let end = rest.find("\"]")?;
            let key = &rest[..end];
            if key.is_empty() || key.contains(['\\', '"', '{', '}']) {
                return None;
            }
            remaining = &rest[end + 2..];
            key.to_owned()
        };
        if key.len() > 256 || key.chars().any(char::is_control) {
            return None;
        }
        keys.push(key);
        if keys.len() > 16 {
            return None;
        }
    }
    (!keys.is_empty()).then_some(keys)
}

#[cfg(test)]
#[path = "../../tests/unit/load/mapping_value/tests.rs"]
mod tests;
