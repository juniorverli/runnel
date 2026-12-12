//! Bounded source connection configuration normalization.
use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
struct ConfigAddFields {
    fields: Vec<AddedField>,
    condition: Option<Template>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ConfigRemoveFields {
    paths: Vec<Vec<String>>,
    condition: Option<Template>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ConfigRemapField {
    path: Vec<String>,
    map: ConfigRemapMap,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ConfigRemapMap {
    Static(Map<String, Value>),
    ConfigTemplate(Template),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ConfigTransformation {
    AddFields(ConfigAddFields),
    RemoveFields(ConfigRemoveFields),
    RemapField(ConfigRemapField),
}

impl ConfigTransformation {
    fn compile(value: &Value) -> Result<Self> {
        match value.get("type").and_then(Value::as_str) {
            Some("ConfigAddFields") => ConfigAddFields::compile(value).map(Self::AddFields),
            Some("ConfigRemoveFields") => {
                ConfigRemoveFields::compile(value).map(Self::RemoveFields)
            }
            Some("ConfigRemapField") => ConfigRemapField::compile(value).map(Self::RemapField),
            _ => Err(ExecutionError::Unsupported),
        }
    }

    fn apply(&self, config: &mut Value) -> Result<()> {
        match self {
            Self::AddFields(transformation) => transformation.apply(config),
            Self::RemoveFields(transformation) => transformation.apply(config),
            Self::RemapField(transformation) => transformation.apply(config),
        }
    }
}

impl ConfigAddFields {
    fn compile(value: &Value) -> Result<Self> {
        let object = value.as_object().ok_or(ExecutionError::Configuration)?;
        if object.get("type").and_then(Value::as_str) != Some("ConfigAddFields")
            || object
                .keys()
                .any(|key| !["type", "fields", "condition"].contains(&key.as_str()))
        {
            return Err(ExecutionError::Unsupported);
        }
        let fields = object
            .get("fields")
            .and_then(Value::as_array)
            .filter(|fields| fields.len() <= 256)
            .ok_or(ExecutionError::Configuration)?
            .iter()
            .map(compile_config_added_field)
            .collect::<Result<Vec<_>>>()?;
        let condition = match object.get("condition") {
            None => None,
            Some(Value::String(condition)) if condition.trim().is_empty() => None,
            Some(Value::String(condition)) => Some(Template::parse_config_condition(condition)?),
            Some(_) => return Err(ExecutionError::Configuration),
        };
        Ok(Self { fields, condition })
    }

    fn apply(&self, config: &mut Value) -> Result<()> {
        for field in &self.fields {
            let (value, include) = {
                let config_map = config.as_object().ok_or(ExecutionError::Configuration)?;
                let partition = Map::new();
                let interval = Map::new();
                let state = Map::new();
                let response = Value::Null;
                let headers = Value::Null;
                let parameters = Value::Null;
                let context = Context {
                    config: config_map,
                    partition: &partition,
                    interval: &interval,
                    state: &state,
                    now: chrono::DateTime::<chrono::Utc>::from_timestamp(0, 0)
                        .ok_or(ExecutionError::Configuration)?,
                };
                let page_with = |last_record| Page {
                    response: &response,
                    headers: &headers,
                    last_record,
                    record: config,
                    last_page_size: 0,
                    last_page_token_value: None,
                    page_size: None,
                    parameters: &parameters,
                };
                // The CDK evaluates the value, then hands it to the condition as `value`. The
                // type check follows the condition: a field it excludes is never coerced, so a
                // null (the config holds none of the keys it reads) cannot fail it.
                let value = field
                    .value
                    .record_value(&context, &page_with(&Value::Null))?;
                let include = match &self.condition {
                    None => true,
                    Some(condition) => config_condition_holds(
                        &condition.page_value(&context, &page_with(&value))?,
                    )?,
                };
                let value = if include {
                    coerce_added_value(value, field.value_type)?
                } else {
                    Value::Null
                };
                (value, include)
            };
            if include {
                set_config_path(config, &field.path, value)?;
            }
        }
        Ok(())
    }
}

impl ConfigRemoveFields {
    fn compile(value: &Value) -> Result<Self> {
        let object = value.as_object().ok_or(ExecutionError::Configuration)?;
        if object
            .keys()
            .any(|key| !["type", "field_pointers", "condition"].contains(&key.as_str()))
        {
            return Err(ExecutionError::Unsupported);
        }
        let pointers = object
            .get("field_pointers")
            .and_then(Value::as_array)
            .ok_or(ExecutionError::Configuration)?;
        if pointers.len() > 256 {
            return Err(ExecutionError::Budget);
        }
        let paths = pointers
            .iter()
            .map(|pointer| {
                let parts = pointer
                    .as_array()
                    .filter(|parts| !parts.is_empty())
                    .ok_or(ExecutionError::Configuration)?;
                if parts.len() > 64 {
                    return Err(ExecutionError::Budget);
                }
                parts
                    .iter()
                    .map(|part| {
                        part.as_str()
                            .filter(|part| {
                                !part.is_empty()
                                    && part.len() <= 256
                                    && !part.contains(['*', '?', '[', ']', '{', '}'])
                            })
                            .map(str::to_owned)
                            .ok_or(ExecutionError::Unsupported)
                    })
                    .collect()
            })
            .collect::<Result<Vec<Vec<String>>>>()?;
        let condition = compile_config_condition(object.get("condition"))?;
        Ok(Self { paths, condition })
    }

    fn apply(&self, config: &mut Value) -> Result<()> {
        if let Some(condition) = &self.condition {
            let include = {
                let config_map = config.as_object().ok_or(ExecutionError::Configuration)?;
                let partition = Map::new();
                let interval = Map::new();
                let state = Map::new();
                let response = Value::Null;
                let headers = Value::Null;
                let last_record = Value::Null;
                let parameters = Value::Null;
                let context = Context {
                    config: config_map,
                    partition: &partition,
                    interval: &interval,
                    state: &state,
                    now: chrono::DateTime::<chrono::Utc>::from_timestamp(0, 0)
                        .ok_or(ExecutionError::Configuration)?,
                };
                let page = Page {
                    response: &response,
                    headers: &headers,
                    last_record: &last_record,
                    record: config,
                    last_page_size: 0,
                    last_page_token_value: None,
                    page_size: None,
                    parameters: &parameters,
                };
                config_condition_holds(&condition.page_value(&context, &page)?)?
            };
            if !include {
                return Ok(());
            }
        }
        for path in &self.paths {
            remove_config_path(config, path)?;
        }
        Ok(())
    }
}

impl ConfigRemapField {
    fn compile(value: &Value) -> Result<Self> {
        let object = value.as_object().ok_or(ExecutionError::Configuration)?;
        if object
            .keys()
            .any(|key| !["type", "map", "field_path"].contains(&key.as_str()))
        {
            return Err(ExecutionError::Unsupported);
        }
        let path = object
            .get("field_path")
            .and_then(Value::as_array)
            .filter(|path| !path.is_empty() && path.len() <= 64)
            .ok_or(ExecutionError::Configuration)?
            .iter()
            .map(|part| {
                part.as_str()
                    .filter(|part| {
                        !part.is_empty()
                            && part.len() <= 256
                            && !part.contains(['*', '?', '[', ']', '{', '}'])
                    })
                    .map(str::to_owned)
                    .ok_or(ExecutionError::Unsupported)
            })
            .collect::<Result<Vec<_>>>()?;
        let map = match object.get("map") {
            Some(Value::Object(mapping)) if mapping.len() <= 256 => {
                ConfigRemapMap::Static(mapping.clone())
            }
            Some(Value::Object(_)) => return Err(ExecutionError::Budget),
            Some(Value::String(template))
                if template.trim().starts_with("{{") && template.trim().ends_with("}}") =>
            {
                let template = Template::parse_page(template)?;
                if !template.config_template_only() {
                    return Err(ExecutionError::Unsupported);
                }
                ConfigRemapMap::ConfigTemplate(template)
            }
            Some(Value::String(_)) => return Err(ExecutionError::Unsupported),
            Some(_) => return Err(ExecutionError::Configuration),
            None => return Err(ExecutionError::Configuration),
        };
        Ok(Self { path, map })
    }

    fn apply(&self, config: &mut Value) -> Result<()> {
        let replacement = {
            let config_map = config.as_object().ok_or(ExecutionError::Configuration)?;
            let Some(Value::String(key)) = get_config_object_path(config, &self.path) else {
                return Ok(());
            };
            let mapping = match &self.map {
                ConfigRemapMap::Static(mapping) => Value::Object(mapping.clone()),
                ConfigRemapMap::ConfigTemplate(template) => {
                    let partition = Map::new();
                    let interval = Map::new();
                    let state = Map::new();
                    let response = Value::Null;
                    let headers = Value::Null;
                    let last_record = Value::Null;
                    let parameters = Value::Null;
                    let context = Context {
                        config: config_map,
                        partition: &partition,
                        interval: &interval,
                        state: &state,
                        now: chrono::DateTime::<chrono::Utc>::from_timestamp(0, 0)
                            .ok_or(ExecutionError::Configuration)?,
                    };
                    let page = Page {
                        response: &response,
                        headers: &headers,
                        last_record: &last_record,
                        record: config,
                        last_page_size: 0,
                        last_page_token_value: None,
                        page_size: None,
                        parameters: &parameters,
                    };
                    template.page_value(&context, &page)?
                }
            };
            let mapping = mapping.as_object().ok_or(ExecutionError::Configuration)?;
            if mapping.len() > 256 {
                return Err(ExecutionError::Budget);
            }
            mapping.get(key).cloned()
        };
        if let Some(replacement) = replacement {
            set_existing_config_object_path(config, &self.path, replacement)?;
        }
        Ok(())
    }
}

fn get_config_object_path<'a>(value: &'a Value, path: &[String]) -> Option<&'a Value> {
    let (last, parents) = path.split_last()?;
    let mut current = value.as_object()?;
    for parent in parents {
        current = current.get(parent)?.as_object()?;
    }
    current.get(last)
}

fn set_existing_config_object_path(
    value: &mut Value,
    path: &[String],
    replacement: Value,
) -> Result<()> {
    let (last, parents) = path.split_last().ok_or(ExecutionError::Configuration)?;
    let mut current = value.as_object_mut().ok_or(ExecutionError::Configuration)?;
    for parent in parents {
        current = current
            .get_mut(parent)
            .and_then(Value::as_object_mut)
            .ok_or(ExecutionError::Configuration)?;
    }
    let field = current.get_mut(last).ok_or(ExecutionError::Configuration)?;
    *field = replacement;
    Ok(())
}

/// The CDK reads a condition through `InterpolatedBoolean`, so any value counts and the
/// strings it spells as false (`"False"`, `"0"`, `"{}"`, ...) are false. A missing value
/// (`null`) is also false.
fn config_condition_holds(value: &Value) -> Result<bool> {
    match value {
        Value::Null => Ok(false),
        Value::String(text) => Ok(!matches!(
            text.as_str(),
            "" | "False" | "false" | "0" | "0.0" | "{}" | "[]" | "()"
        )),
        other => Ok(crate::expression::truthy(other)),
    }
}

fn compile_config_condition(value: Option<&Value>) -> Result<Option<Template>> {
    match value {
        None => Ok(None),
        Some(Value::String(condition)) if condition.trim().is_empty() => Ok(None),
        Some(Value::String(condition)) => {
            let condition = Template::parse_page(condition)?;
            if !condition.config_template_only() {
                return Err(ExecutionError::Unsupported);
            }
            Ok(Some(condition))
        }
        Some(_) => Err(ExecutionError::Configuration),
    }
}

fn remove_config_path(value: &mut Value, path: &[String]) -> Result<()> {
    let Some((segment, rest)) = path.split_first() else {
        return Ok(());
    };
    match value {
        Value::Object(fields) if rest.is_empty() => {
            fields.remove(segment);
        }
        Value::Object(fields) => {
            if let Some(child) = fields.get_mut(segment) {
                remove_config_path(child, rest)?;
            }
        }
        Value::Array(items) => {
            let Ok(index) = segment.parse::<usize>() else {
                return Ok(());
            };
            if index > 10_000 {
                return Err(ExecutionError::Budget);
            }
            let Some(child) = items.get_mut(index) else {
                return Ok(());
            };
            if rest.is_empty() {
                *child = Value::Null;
            } else {
                remove_config_path(child, rest)?;
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
    Ok(())
}

fn compile_config_added_field(value: &Value) -> Result<AddedField> {
    let field = value.as_object().ok_or(ExecutionError::Configuration)?;
    if field.get("type").and_then(Value::as_str) != Some("AddedFieldDefinition")
        || field
            .keys()
            .any(|key| !["type", "path", "value", "value_type"].contains(&key.as_str()))
    {
        return Err(ExecutionError::Unsupported);
    }
    let path = field
        .get("path")
        .and_then(Value::as_array)
        .filter(|path| !path.is_empty() && path.len() <= 64)
        .ok_or(ExecutionError::Configuration)?
        .iter()
        .map(|part| {
            part.as_str()
                .filter(|part| !part.is_empty() && part.len() <= 256)
                .map(str::to_owned)
                .ok_or(ExecutionError::Configuration)
        })
        .collect::<Result<Vec<_>>>()?;
    let template = field
        .get("value")
        .and_then(Value::as_str)
        .ok_or(ExecutionError::Configuration)?;
    let value = Template::parse_record_value(template)?;
    if !value.config_template_only() {
        return Err(ExecutionError::Unsupported);
    }
    let value_type = match field.get("value_type") {
        None => AddedValueType::Infer,
        Some(Value::String(value)) => match value.as_str() {
            "string" => AddedValueType::String,
            "number" => AddedValueType::Number,
            "integer" => AddedValueType::Integer,
            "boolean" => AddedValueType::Boolean,
            _ => return Err(ExecutionError::Unsupported),
        },
        Some(_) => return Err(ExecutionError::Configuration),
    };
    Ok(AddedField {
        path,
        value,
        value_type,
    })
}

fn compile_config_migration(value: &Value) -> Result<Vec<ConfigTransformation>> {
    let migration = value.as_object().ok_or(ExecutionError::Configuration)?;
    if migration.get("type").and_then(Value::as_str) != Some("ConfigMigration")
        || migration
            .keys()
            .any(|key| !["type", "description", "transformations"].contains(&key.as_str()))
    {
        return Err(ExecutionError::Unsupported);
    }
    let transformations = migration
        .get("transformations")
        .and_then(Value::as_array)
        .ok_or(ExecutionError::Configuration)?;
    if transformations.len() > 64 {
        return Err(ExecutionError::Budget);
    }
    transformations
        .iter()
        .map(ConfigTransformation::compile)
        .collect()
}

/// Materialize defaults for absent properties of existing objects. A supplied value
/// (including null), or a credential supplied by reference, takes precedence.
fn apply_property_defaults(
    schema: &Value,
    config: &mut Value,
    parent: &str,
    references: Option<&Map<String, Value>>,
) {
    let (Some(properties), Some(fields)) =
        (schema["properties"].as_object(), config.as_object_mut())
    else {
        return;
    };
    for (key, property) in properties {
        let path = if parent.is_empty() {
            key.clone()
        } else {
            format!("{parent}.{key}")
        };
        if references.is_some_and(|keys| keys.contains_key(&path)) || property["secret"] == true {
            continue;
        }
        if let Some(default) = property.get("default") {
            fields.entry(key).or_insert_with(|| default.clone());
        }
        if let Some(value) = fields.get_mut(key) {
            apply_property_defaults(property, value, &path, references);
        }
    }
}

/// Apply supported `ConfigNormalizationRules` before the offline manifest
/// preflight and before dynamic streams are expanded.
pub(crate) fn normalize_source_config(source: &Value, connection: &mut Value) -> Result<()> {
    if source.pointer("/metadata/runnel_manifest_id").is_some()
        && let Some(schema) = source.pointer("/spec/connection_specification")
    {
        let mut config = connection
            .get_mut("config")
            .map(Value::take)
            .unwrap_or_else(|| Value::Object(Map::new()));
        apply_property_defaults(schema, &mut config, "", connection["secrets"].as_object());
        connection["config"] = config;
    }
    let Some(rules) = source.pointer("/spec/config_normalization_rules") else {
        return Ok(());
    };
    let rules = rules.as_object().ok_or(ExecutionError::Configuration)?;
    if rules.get("type").and_then(Value::as_str) != Some("ConfigNormalizationRules")
        || rules.keys().any(|key| {
            ![
                "type",
                "config_migrations",
                "transformations",
                "validations",
            ]
            .contains(&key.as_str())
        })
    {
        return Err(ExecutionError::Unsupported);
    }
    // The CDK runs migrations first and then the normalization transformations. It also
    // persists the migrated config; Runnel only ever rewrites its in-memory copy.
    let migrations = rules
        .get("config_migrations")
        .map(|value| value.as_array().ok_or(ExecutionError::Configuration))
        .transpose()?
        .map(Vec::as_slice)
        .unwrap_or_default();
    if migrations.len() > 64 {
        return Err(ExecutionError::Budget);
    }
    let migrated = migrations
        .iter()
        .map(compile_config_migration)
        .collect::<Result<Vec<_>>>()?;
    let transformations = rules
        .get("transformations")
        .map(|value| value.as_array().ok_or(ExecutionError::Configuration))
        .transpose()?
        .cloned()
        .unwrap_or_default();
    if transformations.len() > 64 {
        return Err(ExecutionError::Budget);
    }
    let transformations = transformations
        .iter()
        .map(ConfigTransformation::compile)
        .collect::<Result<Vec<_>>>()?;
    let transformations = migrated
        .into_iter()
        .flatten()
        .chain(transformations)
        .collect::<Vec<_>>();
    if transformations.is_empty() {
        return Ok(());
    }
    let mut config = match connection.get("config") {
        None => Value::Object(Map::new()),
        Some(Value::Object(config)) => Value::Object(config.clone()),
        Some(_) => return Err(ExecutionError::Configuration),
    };
    // Checked after every step: a templated value can double the config each time.
    for transformation in transformations {
        transformation.apply(&mut config)?;
        let size = serde_json::to_vec(&config)
            .map_err(|_| ExecutionError::Configuration)?
            .len();
        if size > 16 * 1024 * 1024 {
            return Err(ExecutionError::Budget);
        }
    }
    connection["config"] = config;
    Ok(())
}

fn set_config_path(value: &mut Value, path: &[String], added: Value) -> Result<()> {
    const MAX_ARRAY_INDEX: usize = 10_000;
    let Some((last, parents)) = path.split_last() else {
        return Err(ExecutionError::Configuration);
    };
    let mut current = value;
    for (index, part) in parents.iter().enumerate() {
        let next_part_is_index = parents
            .get(index + 1)
            .or(Some(last))
            .is_some_and(|part| part.parse::<usize>().is_ok());
        match current {
            Value::Object(fields) => {
                let child = fields.entry(part.clone()).or_insert_with(|| {
                    if next_part_is_index {
                        Value::Array(Vec::new())
                    } else {
                        Value::Object(Map::new())
                    }
                });
                current = child;
            }
            Value::Array(items) => {
                let index = part
                    .parse::<usize>()
                    .ok()
                    .filter(|index| *index <= MAX_ARRAY_INDEX)
                    .ok_or(ExecutionError::Configuration)?;
                items.resize_with(index + 1, || Value::Null);
                let child = &mut items[index];
                if child.is_null() {
                    *child = if next_part_is_index {
                        Value::Array(Vec::new())
                    } else {
                        Value::Object(Map::new())
                    };
                }
                current = child;
            }
            _ => return Err(ExecutionError::Configuration),
        }
    }
    match current {
        Value::Object(fields) => {
            fields.insert(last.clone(), added);
        }
        Value::Array(items) => {
            let index = last
                .parse::<usize>()
                .ok()
                .filter(|index| *index <= MAX_ARRAY_INDEX)
                .ok_or(ExecutionError::Configuration)?;
            items.resize_with(index + 1, || Value::Null);
            items[index] = added;
        }
        _ => return Err(ExecutionError::Configuration),
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/transform/config/tests.rs"]
mod tests;
