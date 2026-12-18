//! Deterministic record key transformations supported by the runtime.
use super::{ExecutionError, Result};
use crate::expression::{Context, Page, Template, scalar};
use serde_json::{Map, Value};

/// Convert the values of `record` to the types `schema` declares (`schema_normalization:
/// default`), and return how many values were converted. A value that cannot be converted
/// without loss stays as it is, for the mapper to null or refuse in the open.
pub(super) fn normalize_record(record: &mut Value, schema: &Value) -> usize {
    normalize_value(record, schema, schema, 0)
}

fn normalize_value(value: &mut Value, schema: &Value, root_schema: &Value, depth: usize) -> usize {
    let mut converted = 0;
    // Local references are common in hand-authored schemas. Bound recursion so
    // malformed self-references cannot prevent a record from being processed.
    if depth < 64
        && let Some(reference) = schema.get("$ref").and_then(Value::as_str)
        && let Some(pointer) = reference.strip_prefix("#/")
        && let Some(referenced_schema) = root_schema.pointer(&format!("/{}", pointer))
    {
        converted += normalize_value(value, referenced_schema, root_schema, depth + 1);
    }
    if let Some(properties) = schema.get("properties").and_then(Value::as_object)
        && let Some(object) = value.as_object_mut()
    {
        for (name, child_schema) in properties {
            if let Some(child) = object.get_mut(name) {
                converted += normalize_value(child, child_schema, root_schema, depth + 1);
            }
        }
    }
    if let Some(items) = schema.get("items")
        && let Some(array) = value.as_array_mut()
    {
        for item in array {
            converted += normalize_value(item, items, root_schema, depth + 1);
        }
    }
    let types = schema.get("type").and_then(|ty| match ty {
        Value::String(name) => Some(vec![name.as_str()]),
        Value::Array(names) => Some(names.iter().filter_map(Value::as_str).collect()),
        _ => None,
    });
    let Some(types) = types else {
        return converted;
    };
    let candidates: Vec<_> = types.into_iter().filter(|ty| *ty != "null").collect();
    if candidates.len() != 1 {
        return converted;
    }
    let result = match (candidates[0], &*value) {
        ("string", Value::Number(number)) => Some(Value::String(number.to_string())),
        ("string", Value::Bool(boolean)) => Some(Value::String(boolean.to_string())),
        ("integer", Value::String(text)) => text
            .parse::<i64>()
            .map(Into::into)
            .or_else(|_| text.parse::<u64>().map(Into::into))
            .ok(),
        ("integer", Value::Number(number)) => number.as_i64().map(Into::into),
        ("number", Value::String(text)) => exact_number(text),
        ("boolean", Value::String(text)) => match text.trim().to_ascii_lowercase().as_str() {
            "y" | "yes" | "t" | "true" | "on" | "1" => Some(Value::Bool(true)),
            "n" | "no" | "f" | "false" | "off" | "0" => Some(Value::Bool(false)),
            _ => None,
        },
        _ => None,
    };
    // A value already of the declared type reads back as itself: that is no conversion.
    if let Some(result) = result
        && result != *value
    {
        *value = result;
        converted += 1;
    }
    converted
}

/// The most significant decimal digits a binary64 holds without rounding: a decimal text of this
/// many digits or fewer reads back as itself.
const EXACT_DECIMAL_DIGITS: usize = 15;

/// The number `text` spells, only when a binary64 holds it without rounding. A text that
/// carries more significant digits than that (`0.1234567890123456789`), one that is not finite
/// and one a binary64 reads as zero or subnormal stay text: converting them would write another
/// number than the source sent.
fn exact_number(text: &str) -> Option<Value> {
    let parsed = text.parse::<f64>().ok()?;
    let number = serde_json::Number::from_f64(parsed)?;
    let mantissa = text.split(['e', 'E']).next().unwrap_or_default();
    let digits = mantissa
        .chars()
        .filter(char::is_ascii_digit)
        .collect::<String>();
    let significant = digits.trim_matches('0').len();
    let read_back = if significant == 0 {
        parsed == 0.0
    } else {
        parsed.is_normal()
    };
    (significant <= EXACT_DECIMAL_DIGITS && read_back).then(|| Value::Number(number))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum RecordTransform {
    KeysToLower,
    KeysToSnakeCase,
    KeysReplace {
        old: String,
        new: String,
    },
    RemoveFields {
        paths: Vec<Vec<String>>,
    },
    AddFields {
        fields: Vec<AddedField>,
        condition: Option<Template>,
    },
    FlattenFields {
        flatten_lists: bool,
    },
    DpathFlattenFields {
        path: Vec<String>,
        delete_origin_value: bool,
        replace_record: bool,
        key_prefix: String,
        key_suffix: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct AddedField {
    path: Vec<String>,
    value: Template,
    value_type: AddedValueType,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AddedValueType {
    Infer,
    String,
    Number,
    Integer,
    Boolean,
}

#[path = "transform/config.rs"]
mod config;
pub(crate) use config::normalize_source_config;

impl RecordTransform {
    /// Only transforms whose behavior is independent of mutable run configuration are
    /// eligible for the initial partition-composition identity contract.
    pub(super) fn partition_composition_safe(&self) -> bool {
        match self {
            Self::RemoveFields { .. } => true,
            Self::AddFields { fields, condition } => {
                condition
                    .as_ref()
                    .is_none_or(Template::partition_record_only)
                    && fields
                        .iter()
                        .all(|field| field.value.partition_record_only())
            }
            _ => false,
        }
    }

    /// Scope reads require the separate v2 identity binding in the loader.
    pub(super) fn partition_scope_composition_safe(&self) -> bool {
        self.partition_composition_safe_with(Template::partition_scope_value)
    }

    pub(super) fn partition_parent_composition_safe(&self) -> bool {
        self.partition_composition_safe_with(Template::partition_parent_value)
    }

    fn partition_composition_safe_with(&self, allowed: fn(&Template) -> bool) -> bool {
        match self {
            Self::RemoveFields { .. } => true,
            Self::AddFields { fields, condition } => {
                condition
                    .as_ref()
                    .is_none_or(Template::partition_record_only)
                    && fields
                        .iter()
                        .all(|field| field.value.partition_record_only() || allowed(&field.value))
            }
            _ => false,
        }
    }

    /// Whether the transformation may read what a page held whole (see
    /// [`Template::may_read_whole_page`]).
    pub(super) fn reads_whole_page(&self) -> bool {
        match self {
            Self::AddFields { fields, condition } => {
                condition
                    .as_ref()
                    .is_some_and(Template::may_read_whole_page)
                    || fields.iter().any(|field| field.value.may_read_whole_page())
            }
            _ => false,
        }
    }

    pub(super) fn compile(value: &Value) -> Result<Self> {
        let object = value.as_object().ok_or(ExecutionError::Configuration)?;
        // A stream's `$parameters` (`name`, `primary_key`, `path`) copied onto the transformation
        // are inert: none of them is read there.
        let cleaned: Map<String, Value> = object
            .iter()
            .filter(|(key, value)| {
                // `field_path` is DpathFlattenFields' own field; only a key no transformation
                // declares and a stream's `$parameters` could have put there is dropped.
                [
                    "type",
                    "old",
                    "new",
                    "field_pointers",
                    "fields",
                    "condition",
                    "flatten_lists",
                    "field_path",
                    "delete_origin_value",
                    "replace_record",
                    "key_transformation",
                    "$parameters",
                ]
                .contains(&key.as_str())
                    || !crate::manifest::inert_stray_field(key, value)
            })
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        let object = &cleaned;
        if object.keys().any(|key| {
            ![
                "type",
                "old",
                "new",
                "field_pointers",
                "fields",
                "condition",
                "flatten_lists",
                "field_path",
                "delete_origin_value",
                "replace_record",
                "key_transformation",
                "$parameters",
            ]
            .contains(&key.as_str())
        }) {
            return Err(ExecutionError::Unsupported);
        }
        if object.contains_key("$parameters") {
            return Err(ExecutionError::Unsupported);
        }
        match object.get("type").and_then(Value::as_str) {
            Some("KeysToLower") if object.len() == 1 => Ok(Self::KeysToLower),
            Some("KeysToSnakeCase") if object.len() == 1 => Ok(Self::KeysToSnakeCase),
            Some("KeysReplace")
                if object.len() == 3
                    && ["type", "old", "new"]
                        .iter()
                        .all(|key| object.contains_key(*key)) =>
            {
                let old = object
                    .get("old")
                    .and_then(Value::as_str)
                    .filter(|value| {
                        !value.is_empty() && !value.contains("{{") && !value.contains("}}")
                    })
                    .ok_or(ExecutionError::Unsupported)?;
                let new = object
                    .get("new")
                    .and_then(Value::as_str)
                    .filter(|value| !value.contains("{{") && !value.contains("}}"))
                    .ok_or(ExecutionError::Unsupported)?;
                Ok(Self::KeysReplace {
                    old: old.to_owned(),
                    new: new.to_owned(),
                })
            }
            Some("RemoveFields") if object.len() == 2 => {
                let paths = object
                    .get("field_pointers")
                    .and_then(Value::as_array)
                    .filter(|paths| !paths.is_empty())
                    .ok_or(ExecutionError::Configuration)?
                    .iter()
                    .map(|path| {
                        let path = path.as_array().ok_or(ExecutionError::Configuration)?;
                        if path.is_empty() {
                            return Err(ExecutionError::Configuration);
                        }
                        path.iter()
                            .map(|part| {
                                part.as_str()
                                    .filter(|part| !part.is_empty())
                                    .map(str::to_owned)
                                    .ok_or(ExecutionError::Configuration)
                            })
                            .collect()
                    })
                    .collect::<Result<Vec<Vec<String>>>>()?;
                Ok(Self::RemoveFields { paths })
            }
            Some("AddFields")
                if (2..=3).contains(&object.len())
                    && object
                        .keys()
                        .all(|key| ["type", "fields", "condition"].contains(&key.as_str())) =>
            {
                let fields = object
                    .get("fields")
                    .and_then(Value::as_array)
                    .filter(|fields| !fields.is_empty())
                    .ok_or(ExecutionError::Configuration)?
                    .iter()
                    .map(|field| {
                        let field = field.as_object().ok_or(ExecutionError::Configuration)?;
                        if field.get("type").and_then(Value::as_str) != Some("AddedFieldDefinition")
                        {
                            return Err(ExecutionError::Configuration);
                        }
                        if field.iter().any(|(key, value)| {
                            !["type", "path", "value", "value_type", "$parameters"]
                                .contains(&key.as_str())
                                && !crate::manifest::inert_stray_field(key, value)
                        }) || field.contains_key("$parameters")
                        {
                            return Err(ExecutionError::Unsupported);
                        }
                        let path = field
                            .get("path")
                            .and_then(Value::as_array)
                            .filter(|path| !path.is_empty())
                            .ok_or(ExecutionError::Configuration)?
                            .iter()
                            .map(|part| {
                                part.as_str()
                                    .filter(|part| !part.is_empty())
                                    .map(str::to_owned)
                                    .ok_or(ExecutionError::Configuration)
                            })
                            .collect::<Result<Vec<_>>>()?;
                        let value = field
                            .get("value")
                            .and_then(Value::as_str)
                            .ok_or(ExecutionError::Configuration)?;
                        let value = Template::parse_record_value(value)?;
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
                    })
                    .collect::<Result<Vec<_>>>()?;
                let condition = match object.get("condition") {
                    None => None,
                    Some(Value::String(condition)) if condition.trim().is_empty() => None,
                    Some(Value::String(condition)) => Some(Template::parse_page(condition)?),
                    Some(_) => return Err(ExecutionError::Configuration),
                };
                if condition
                    .as_ref()
                    .is_some_and(|condition| !condition.record_filter_context_ok())
                {
                    return Err(ExecutionError::Unsupported);
                }
                Ok(Self::AddFields { fields, condition })
            }
            Some("FlattenFields")
                if object
                    .keys()
                    .all(|key| ["type", "flatten_lists"].contains(&key.as_str())) =>
            {
                let flatten_lists = object
                    .get("flatten_lists")
                    .and_then(Value::as_bool)
                    .unwrap_or(true);
                if object
                    .get("flatten_lists")
                    .is_some_and(|value| !value.is_boolean())
                {
                    return Err(ExecutionError::Configuration);
                }
                Ok(Self::FlattenFields { flatten_lists })
            }
            Some("DpathFlattenFields") => compile_dpath_flatten(object),
            _ => Err(ExecutionError::Unsupported),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn apply(
        &self,
        record: &mut Value,
        context: &Context<'_>,
        response: &Value,
        headers: &Value,
        last_record: &Value,
        page_record_count: usize,
    ) -> Result<()> {
        if let Self::AddFields { fields, condition } = self {
            if let Some(condition) = condition {
                let page = record_page(record, response, headers, last_record, page_record_count);
                match condition.page_value(context, &page)? {
                    Value::Bool(true) => {}
                    Value::Bool(false) => return Ok(()),
                    _ => return Err(ExecutionError::Response),
                }
            }
            for field in fields {
                let value = {
                    let page =
                        record_page(record, response, headers, last_record, page_record_count);
                    field.value.record_value(context, &page)?
                };
                let value = coerce_added_value(value, field.value_type)?;
                set_path(record, &field.path, value)?;
            }
            return Ok(());
        }
        if let Self::FlattenFields { flatten_lists } = self {
            let original = std::mem::replace(record, Value::Null);
            *record = flatten_record(original, *flatten_lists)?;
            return Ok(());
        }
        if let Self::DpathFlattenFields {
            path,
            delete_origin_value,
            replace_record,
            key_prefix,
            key_suffix,
        } = self
        {
            dpath_flatten(
                record,
                path,
                *delete_origin_value,
                *replace_record,
                key_prefix,
                key_suffix,
            )?;
            return Ok(());
        }
        if let Self::RemoveFields { paths } = self {
            if !record.is_object() {
                return Err(ExecutionError::Response);
            }
            for path in paths {
                remove_pointer(record, path);
            }
            return Ok(());
        }
        let object = record.as_object_mut().ok_or(ExecutionError::Response)?;
        let mut renamed = serde_json::Map::new();
        for (key, mut value) in std::mem::take(object) {
            // `KeysToLower` renames the record's own keys
            // only; `KeysToSnakeCase` and `KeysReplace` also descend into nested
            // objects, never into arrays.
            if !matches!(self, Self::KeysToLower) && value.is_object() {
                self.apply(
                    &mut value,
                    context,
                    response,
                    headers,
                    last_record,
                    page_record_count,
                )?;
            }
            let key = match self {
                Self::KeysToLower => key.to_lowercase(),
                Self::KeysToSnakeCase => snake_case(&key),
                Self::KeysReplace { old, new } => key.replace(old, new),
                Self::RemoveFields { .. } => unreachable!("handled before key transformation"),
                Self::AddFields { .. } => unreachable!("handled before key transformation"),
                Self::FlattenFields { .. } | Self::DpathFlattenFields { .. } => {
                    unreachable!("handled before key transformation")
                }
            };
            if renamed.insert(key, value).is_some() {
                return Err(ExecutionError::Configuration);
            }
        }
        *object = renamed;
        Ok(())
    }
}

fn compile_dpath_flatten(object: &serde_json::Map<String, Value>) -> Result<RecordTransform> {
    if object.keys().any(|key| {
        ![
            "type",
            "field_path",
            "delete_origin_value",
            "replace_record",
            "key_transformation",
        ]
        .contains(&key.as_str())
    }) {
        return Err(ExecutionError::Unsupported);
    }
    let path = object
        .get("field_path")
        .and_then(Value::as_array)
        .filter(|path| !path.is_empty())
        .ok_or(ExecutionError::Configuration)?
        .iter()
        .map(|part| {
            part.as_str()
                .filter(|part| !part.is_empty() && *part != "*" && !part.contains("{{"))
                .map(str::to_owned)
                .ok_or(ExecutionError::Unsupported)
        })
        .collect::<Result<Vec<_>>>()?;
    let boolean = |key: &str| -> Result<bool> {
        match object.get(key) {
            None => Ok(false),
            Some(Value::Bool(value)) => Ok(*value),
            Some(_) => Err(ExecutionError::Configuration),
        }
    };
    let (key_prefix, key_suffix) = match object.get("key_transformation") {
        None => (String::new(), String::new()),
        Some(Value::Object(transformation)) => {
            if transformation
                .keys()
                .any(|key| !["type", "prefix", "suffix"].contains(&key.as_str()))
                || transformation.get("type").and_then(Value::as_str) != Some("KeyTransformation")
            {
                return Err(ExecutionError::Unsupported);
            }
            let static_value = |key: &str| -> Result<String> {
                match transformation.get(key) {
                    None => Ok(String::new()),
                    Some(Value::String(value))
                        if !value.contains("{{") && !value.contains("}}") =>
                    {
                        Ok(value.clone())
                    }
                    Some(_) => Err(ExecutionError::Unsupported),
                }
            };
            (static_value("prefix")?, static_value("suffix")?)
        }
        Some(_) => return Err(ExecutionError::Configuration),
    };
    Ok(RecordTransform::DpathFlattenFields {
        path,
        delete_origin_value: boolean("delete_origin_value")?,
        replace_record: boolean("replace_record")?,
        key_prefix,
        key_suffix,
    })
}

fn flatten_record(record: Value, flatten_lists: bool) -> Result<Value> {
    let Value::Object(root) = record else {
        return Err(ExecutionError::Response);
    };
    let mut stack = vec![(Value::Object(root), None::<String>)];
    let mut flattened = serde_json::Map::new();
    while let Some((value, parent_key)) = stack.pop() {
        match value {
            Value::Object(object) => {
                for (key, value) in object {
                    let next_key = match &parent_key {
                        None => key,
                        Some(parent) => format!("{parent}.{key}"),
                    };
                    stack.push((value, Some(next_key)));
                }
            }
            Value::Array(items) if flatten_lists => {
                for (index, value) in items.into_iter().enumerate() {
                    let next_key = match &parent_key {
                        None => index.to_string(),
                        Some(parent) => format!("{parent}.{index}"),
                    };
                    stack.push((value, Some(next_key)));
                }
            }
            scalar => {
                let key = parent_key.ok_or(ExecutionError::Configuration)?;
                if flattened.insert(key, scalar).is_some() {
                    return Err(ExecutionError::Configuration);
                }
            }
        }
    }
    Ok(Value::Object(flattened))
}

fn dpath_flatten(
    record: &mut Value,
    path: &[String],
    delete_origin_value: bool,
    replace_record: bool,
    key_prefix: &str,
    key_suffix: &str,
) -> Result<()> {
    if !record.is_object() {
        return Err(ExecutionError::Response);
    }
    let mut current = &*record;
    for part in path {
        let Some(next) = current.as_object().and_then(|object| object.get(part)) else {
            return Ok(());
        };
        current = next;
    }
    let Some(extracted) = current.as_object().cloned() else {
        return Ok(());
    };
    if extracted.is_empty() {
        return Ok(());
    }
    let mut moved = serde_json::Map::new();
    for (key, value) in &extracted {
        let key = format!("{key_prefix}{key}{key_suffix}");
        if moved.insert(key, value.clone()).is_some() {
            return Err(ExecutionError::Configuration);
        }
    }
    let Value::Object(root) = record else {
        return Err(ExecutionError::Response);
    };
    if replace_record {
        *root = moved;
        return Ok(());
    }
    if moved.keys().any(|key| root.contains_key(key)) {
        return Ok(());
    }
    if delete_origin_value {
        remove_path(root, path);
    }
    root.extend(moved);
    Ok(())
}

fn record_page<'a>(
    record: &'a Value,
    response: &'a Value,
    headers: &'a Value,
    last_record: &'a Value,
    page_record_count: usize,
) -> Page<'a> {
    Page {
        response,
        headers,
        last_record,
        record,
        last_page_size: page_record_count,
        last_page_token_value: None,
        page_size: None,
        parameters: &Value::Null,
    }
}

fn coerce_added_value(value: Value, value_type: AddedValueType) -> Result<Value> {
    match value_type {
        AddedValueType::Infer => {
            if let Value::String(text) = &value
                && let Ok(parsed) = serde_json::from_str(text)
                && !matches!(parsed, Value::Object(_) | Value::Array(_))
            {
                return Ok(parsed);
            }
            Ok(value)
        }
        AddedValueType::String => scalar(&value)
            .map(Value::String)
            .map_err(|_| ExecutionError::Configuration),
        AddedValueType::Integer => {
            let number = added_number(value)?;
            if crate::expression::decimal_number_is_integer(&number) {
                Ok(Value::Number(number))
            } else {
                Err(ExecutionError::Configuration)
            }
        }
        AddedValueType::Number => {
            let text = scalar(&value).map_err(|_| ExecutionError::Configuration)?;
            Ok(Value::Number(added_number(Value::String(text))?))
        }
        AddedValueType::Boolean => match value {
            Value::Bool(_) => Ok(value),
            Value::String(text) if text == "true" => Ok(Value::Bool(true)),
            Value::String(text) if text == "false" => Ok(Value::Bool(false)),
            _ => Err(ExecutionError::Configuration),
        },
    }
}

fn added_number(value: Value) -> Result<serde_json::Number> {
    let value = match value {
        Value::Number(number) => return Ok(number),
        Value::String(text) => {
            crate::parse_strict_json(text.as_bytes()).map_err(|_| ExecutionError::Configuration)?
        }
        _ => return Err(ExecutionError::Configuration),
    };
    value
        .as_number()
        .cloned()
        .ok_or(ExecutionError::Configuration)
}

fn set_path(record: &mut Value, path: &[String], value: Value) -> Result<()> {
    let Value::Object(root) = record else {
        return Err(ExecutionError::Response);
    };
    let Some((last, parents)) = path.split_last() else {
        return Err(ExecutionError::Configuration);
    };
    let mut current = root;
    for parent in parents {
        let entry = current
            .entry(parent.clone())
            .or_insert_with(|| Value::Object(serde_json::Map::new()));
        let Value::Object(next) = entry else {
            return Err(ExecutionError::Configuration);
        };
        current = next;
    }
    current.insert(last.clone(), value);
    Ok(())
}

fn snake_case(value: &str) -> String {
    let chars: Vec<char> = value.chars().collect();
    let mut result = String::with_capacity(value.len() + 4);
    for (index, ch) in chars.iter().copied().enumerate() {
        if ch.is_ascii_uppercase() {
            let previous_is_word = index > 0
                && (chars[index - 1].is_ascii_lowercase() || chars[index - 1].is_ascii_digit());
            let acronym_ends = index > 0
                && index + 1 < chars.len()
                && chars[index - 1].is_ascii_uppercase()
                && chars[index + 1].is_ascii_lowercase();
            if (previous_is_word || acronym_ends) && !result.ends_with('_') {
                result.push('_');
            }
            result.push(ch.to_ascii_lowercase());
        } else {
            result.push(ch);
        }
    }
    result
}

fn remove_path(object: &mut serde_json::Map<String, Value>, path: &[String]) {
    let Some((last, parents)) = path.split_last() else {
        return;
    };
    let mut current = object;
    for parent in parents {
        let Some(Value::Object(next)) = current.get_mut(parent) else {
            return;
        };
        current = next;
    }
    current.remove(last);
}

fn remove_pointer(value: &mut Value, path: &[String]) {
    let Some((segment, rest)) = path.split_first() else {
        return;
    };
    match value {
        Value::Object(object) if rest.is_empty() => {
            object.remove(segment);
        }
        Value::Object(object) => {
            if let Some(child) = object.get_mut(segment) {
                remove_pointer(child, rest);
            }
        }
        Value::Array(items) => {
            let Ok(index) = segment.parse::<usize>() else {
                return;
            };
            let Some(child) = items.get_mut(index) else {
                return;
            };
            if rest.is_empty() {
                *child = Value::Null;
            } else {
                remove_pointer(child, rest);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}
