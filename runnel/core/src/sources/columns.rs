//! Column selection for sources that read tables: the `columns` list of a pipeline stream entry.
//!
//! A stream entry that lists `columns` reads only those columns. The source builds its read from
//! the list, so a column that is not listed is never selected. A change-capture read decodes whole
//! row images and drops the unlisted columns after they arrive (see [`retain_record`]). Either way
//! the record is what the source sent, less the columns: the output contract does not change, and
//! the record JSON simply lacks them.
//!
//! The list is checked offline against the declaration of the stream: every name must be a
//! property of the declared `json_schema` (when it declares properties), and the primary key and
//! the cursor column must stay. A source applies it with [`apply_column_selections`] at the end of
//! its `compile_source_document`, and reads the result back from its query plan with [`from_plan`].
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;

use super::{SelectedSourceStream, SourceStreamDefinition};
use crate::Diagnostic;
use crate::diagnostic;
use crate::execution::ExecutionError;
use crate::output_contract::COLUMN_PREFIX;

/// The stream field of a pipeline that lists the columns to read.
pub const COLUMNS_FIELD: &str = "columns";
/// The most columns one stream lists.
pub const MAX_COLUMNS: usize = 1_000;
/// The longest column name.
pub const MAX_COLUMN_NAME_BYTES: usize = 128;

const CODE_INVALID: &str = "RNL-COLUMNS-INVALID";
const CODE_UNKNOWN: &str = "RNL-COLUMNS-UNKNOWN";
const CODE_KEY_OMITTED: &str = "RNL-COLUMNS-KEY-OMITTED";

/// The columns a pipeline stream entry lists, or `None` when it has no `columns`.
///
/// `identifier` is the source's own test of a name it can quote into a query.
///
/// # Errors
/// `RNL-COLUMNS-INVALID` when the list is not 1 to [`MAX_COLUMNS`] distinct names, each a string
/// of at most [`MAX_COLUMN_NAME_BYTES`] bytes that `identifier` accepts.
pub fn parse(
    entry: &Value,
    path: &str,
    identifier: &dyn Fn(&str) -> bool,
) -> Result<Option<Vec<String>>, Diagnostic> {
    let Some(value) = entry.get(COLUMNS_FIELD) else {
        return Ok(None);
    };
    let field = format!("{path}/{COLUMNS_FIELD}");
    let Some(items) = value
        .as_array()
        .filter(|items| !items.is_empty() && items.len() <= MAX_COLUMNS)
    else {
        return Err(diagnostic(
            CODE_INVALID,
            "pipeline",
            field,
            "columns must be a list of 1 to 1000 column names.",
        ));
    };
    let mut seen = BTreeSet::new();
    let mut columns = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        let name = item.as_str().filter(|name| {
            !name.is_empty()
                && name.len() <= MAX_COLUMN_NAME_BYTES
                && !name.chars().any(char::is_control)
                && identifier(name)
        });
        let Some(name) = name else {
            return Err(diagnostic(
                CODE_INVALID,
                "pipeline",
                format!("{field}/{index}"),
                "Each column must be a non-empty name of at most 128 bytes that the source can quote.",
            ));
        };
        if !seen.insert(name) {
            return Err(diagnostic(
                CODE_INVALID,
                "pipeline",
                format!("{field}/{index}"),
                "A column is listed once.",
            ));
        }
        columns.push(name.to_owned());
    }
    Ok(Some(columns))
}

/// Check `columns` against the declaration of the stream they select from.
///
/// With `change_capture` the cursor column is not required: a change-capture cursor is a position
/// in the log, not a column.
///
/// # Errors
/// `RNL-COLUMNS-UNKNOWN` for a name the declared schema does not have, and
/// `RNL-COLUMNS-KEY-OMITTED` for a primary key or cursor column the list leaves out.
pub fn check(
    columns: &[String],
    definition: &SourceStreamDefinition,
    change_capture: bool,
    path: &str,
) -> Result<(), Diagnostic> {
    let field = format!("{path}/{COLUMNS_FIELD}");
    let declared = definition
        .json_schema
        .as_ref()
        .and_then(|schema| schema.get("properties"))
        .and_then(Value::as_object)
        .filter(|properties| !properties.is_empty());
    if let Some(declared) = declared {
        for (index, column) in columns.iter().enumerate() {
            if !declared.contains_key(column) {
                return Err(diagnostic(
                    CODE_UNKNOWN,
                    "pipeline",
                    format!("{field}/{index}"),
                    "This column is not a property of the stream's declared schema.",
                ));
            }
        }
    }
    let keys = definition
        .primary_key
        .iter()
        .filter(|key| key.len() == 1)
        .map(|key| key[0].as_str());
    let cursor = definition
        .cursor_field
        .as_deref()
        .filter(|_| !change_capture);
    for required in keys.chain(cursor) {
        if !columns.iter().any(|column| column == required) {
            return Err(diagnostic(
                CODE_KEY_OMITTED,
                "pipeline",
                field,
                "The primary key and the cursor column of the stream must stay in columns.",
            ));
        }
    }
    Ok(())
}

/// Remove from a declared object schema the properties `columns` does not list, and their entries
/// in `required`, so the destination carries no column the source never sends. A schema with no
/// properties is left as it is.
pub fn narrow_schema(schema: &mut Value, columns: &[String]) {
    let Some(object) = schema.as_object_mut() else {
        return;
    };
    if let Some(properties) = object.get_mut("properties").and_then(Value::as_object_mut) {
        properties.retain(|name, _| columns.contains(name));
    }
    if let Some(required) = object.get_mut("required").and_then(Value::as_array_mut) {
        required.retain(|name| {
            name.as_str()
                .is_some_and(|name| columns.contains(&name.to_owned()))
        });
    }
}

/// Apply the `columns` of each stream entry of `pipeline` to the streams a source compiled.
///
/// `selected` is the selection the source parsed, in the order of the entries of
/// `pipeline.streams`; `streams` and `query_plans` are indexed by `source_index`. For each entry
/// with `columns` this validates them ([`parse`], [`check`]), stores them in the stream's query
/// plan under `columns`, and narrows the declared schema of the stream and of its query plan
/// ([`narrow_schema`]). An entry without `columns` changes nothing.
///
/// # Errors
/// The diagnostics of [`parse`] and [`check`].
pub fn apply_column_selections(
    pipeline: &Value,
    selected: &[SelectedSourceStream],
    streams: &mut [SourceStreamDefinition],
    query_plans: &mut [Value],
    identifier: &dyn Fn(&str) -> bool,
    change_capture: bool,
) -> Result<(), Diagnostic> {
    let Some(entries) = pipeline.get("streams").and_then(Value::as_array) else {
        return Ok(());
    };
    for (position, (entry, chosen)) in entries.iter().zip(selected).enumerate() {
        let path = format!("/streams/{position}");
        let Some(columns) = parse(entry, &path, identifier)? else {
            continue;
        };
        let Some(definition) = streams.get_mut(chosen.source_index) else {
            continue;
        };
        check(&columns, definition, change_capture, &path)?;
        if let Some(schema) = definition.json_schema.as_mut() {
            narrow_schema(schema, &columns);
        }
        if let Some(plan) = query_plans
            .get_mut(chosen.source_index)
            .and_then(Value::as_object_mut)
        {
            if let Some(schema) = plan.get_mut("json_schema") {
                narrow_schema(schema, &columns);
            }
            plan.insert(COLUMNS_FIELD.to_owned(), json!(columns));
        }
    }
    Ok(())
}

/// The columns a stream's query plan lists, or `None` for a stream that reads them all.
///
/// # Errors
/// `Configuration` for a `columns` that is not a list of strings: the plan is the source's own
/// output, so this is a defect and not an operator error.
pub fn from_plan(query_plan: &Value) -> Result<Option<Vec<String>>, ExecutionError> {
    match query_plan.get(COLUMNS_FIELD) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| item.as_str().map(str::to_owned))
            .collect::<Option<Vec<_>>>()
            .map(Some)
            .ok_or(ExecutionError::Configuration),
        Some(_) => Err(ExecutionError::Configuration),
    }
}

/// The select list of a read: every column quoted by `quote` and joined, or `*` for a stream that
/// reads them all.
#[must_use]
pub fn select_list(columns: Option<&[String]>, quote: &dyn Fn(&str) -> String) -> String {
    match columns {
        None => "*".to_owned(),
        Some(columns) => columns
            .iter()
            .map(|column| quote(column))
            .collect::<Vec<_>>()
            .join(", "),
    }
}

/// Drop from a decoded record the keys `columns` does not list. For a read that decodes whole row
/// images (change capture): the dropped columns arrive and are discarded, never delivered. A key
/// that starts with `_runnel_` is a control column of the output contract, never a source column,
/// and stays.
pub fn retain_record(record: &mut Map<String, Value>, columns: &[String]) {
    record.retain(|name, _| name.starts_with(COLUMN_PREFIX) || columns.contains(name));
}

#[cfg(test)]
#[path = "../../tests/unit/sources/columns/tests.rs"]
mod tests;
