//! Parses and checks the `transform` block of a Connection document. Every refusal is collected, so
//! one run reports them all, each with its JSON pointer and a registered transform code.

use crate::diagnostics::{Diagnostic, diagnostic};
use crate::documents::pointer_segment;
use serde_json::{Map, Value};
use std::collections::BTreeSet;

/// The most output tables one block may name.
pub const MAX_OUTPUTS: usize = 16;
/// The most columns one primary key may name.
const MAX_KEY_COLUMNS: usize = 16;
/// The longest stream name, output table name or key column name, in bytes.
const MAX_NAME_BYTES: usize = 64;
/// The longest SQL file path, in bytes.
const MAX_SQL_PATH_BYTES: usize = 256;

/// One output table: the SQL file that produces it, relative to the Connection document, and the
/// primary key a replayed output deduplicates on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransformOutput {
    pub table: String,
    pub sql_path: String,
    pub primary_key: Vec<String>,
    /// The column whose greatest value wins a primary key when rows repeat it, in the run and against
    /// the rows already committed. `None`: the row the output gives last wins in the run, and a row of
    /// the run wins over a committed one.
    pub order_by: Option<String>,
}

/// A checked `transform` block. Outputs are sorted by table name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransformBlock {
    pub outputs: Vec<TransformOutput>,
}

/// Parses `block` (the value of `runnel-transform`) against its Connection document. Each stream name
/// becomes the name of the relation its SQL reads, so it must be a relation name too. A primary key
/// column must be a property of the output's destination schema, `output.stream_schemas.<table>`,
/// when that schema declares properties.
pub fn parse(block: &Value, connection: &Value) -> Result<TransformBlock, Vec<Diagnostic>> {
    let mut errors = Vec::new();
    for (index, stream) in connection
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
    {
        if !stream
            .get("name")
            .and_then(Value::as_str)
            .is_some_and(is_identifier)
        {
            errors.push(diagnostic(
                "RNL-TRANSFORM-INPUT-NAME-INVALID",
                "connection",
                format!("/streams/{index}/name"),
                "A transform reads each stream by its name, so the name must be a lower-case identifier of letters, digits and underscores, at most 64 bytes.",
            ));
        }
    }
    let Some(object) = block.as_object() else {
        errors.push(invalid("/transform"));
        return Err(errors);
    };
    for key in object.keys().filter(|key| key.as_str() != "outputs") {
        errors.push(invalid(&format!("/transform/{}", pointer_segment(key))));
    }
    let outputs = match object.get("outputs").and_then(Value::as_object) {
        Some(outputs) if !outputs.is_empty() && outputs.len() <= MAX_OUTPUTS => outputs,
        _ => {
            errors.push(invalid("/transform/outputs"));
            return Err(errors);
        }
    };
    let schemas = connection
        .pointer("/output/stream_schemas")
        .and_then(Value::as_object);
    let mut parsed = Vec::new();
    for (table, output) in outputs {
        let base = format!("/transform/outputs/{}", pointer_segment(table));
        if !is_identifier(table) {
            errors.push(diagnostic(
                "RNL-TRANSFORM-OUTPUT-NAME-INVALID",
                "connection",
                base.clone(),
                "An output table name must be a lower-case identifier of letters, digits and underscores, at most 64 bytes.",
            ));
        }
        let Some(fields) = output.as_object() else {
            errors.push(invalid(&base));
            continue;
        };
        for key in fields
            .keys()
            .filter(|key| !matches!(key.as_str(), "sql" | "primary_key" | "order_by"))
        {
            errors.push(invalid(&format!("{base}/{}", pointer_segment(key))));
        }
        let sql = fields.get("sql").and_then(Value::as_str);
        let sql_ok = matches!(sql, Some(path) if is_sql_path(path));
        if !sql_ok {
            errors.push(diagnostic(
                "RNL-TRANSFORM-SQL-PATH-INVALID",
                "connection",
                format!("{base}/sql"),
                "Each output names one SQL file in sql: a relative path of at most 256 bytes that ends in .sql, with no backslash, no empty segment and no .. segment.",
            ));
        }
        let target = schemas
            .and_then(|schemas| schemas.get(table))
            .and_then(|schema| schema.get("properties"))
            .and_then(Value::as_object);
        let key_errors = errors.len();
        let primary_key = primary_key(&base, fields.get("primary_key"), target, &mut errors);
        let schema = schemas.and_then(|schemas| schemas.get(table));
        let order_by = order_by(&base, fields.get("order_by"), schema, &mut errors);
        if sql_ok && errors.len() == key_errors {
            parsed.push(TransformOutput {
                table: table.clone(),
                sql_path: sql.unwrap_or_default().to_owned(),
                primary_key,
                order_by,
            });
        }
    }
    if !errors.is_empty() {
        return Err(errors);
    }
    Ok(TransformBlock { outputs: parsed })
}

/// Checks one output's `primary_key`: present, a non-empty list of distinct column names, and each
/// column a property of the destination schema when that schema is declared.
fn primary_key(
    base: &str,
    value: Option<&Value>,
    target: Option<&Map<String, Value>>,
    errors: &mut Vec<Diagnostic>,
) -> Vec<String> {
    let path = format!("{base}/primary_key");
    let columns = match value {
        None => {
            errors.push(required(&path));
            return Vec::new();
        }
        Some(Value::Array(columns)) if columns.is_empty() => {
            errors.push(required(&path));
            return Vec::new();
        }
        Some(Value::Array(columns)) if columns.len() <= MAX_KEY_COLUMNS => columns,
        Some(_) => {
            errors.push(key_invalid(&path));
            return Vec::new();
        }
    };
    let mut seen = BTreeSet::new();
    let mut key = Vec::with_capacity(columns.len());
    for (index, column) in columns.iter().enumerate() {
        let at = format!("{path}/{index}");
        let Some(name) = column.as_str().filter(|name| is_column(name)) else {
            errors.push(key_invalid(&at));
            continue;
        };
        if !seen.insert(name) {
            errors.push(key_invalid(&at));
            continue;
        }
        if let Some(properties) = target
            && !properties.contains_key(name)
        {
            errors.push(key_invalid(&at));
            continue;
        }
        key.push(name.to_owned());
    }
    key
}

/// Checks one output's optional `order_by`: one column name, which the output's stream schema, when this
/// document declares it, types as an `integer` or a `date-time` string, the two types a deduplicated write
/// ranks rows by. The composition root checks the type again against the schema it writes the table with.
fn order_by(
    base: &str,
    value: Option<&Value>,
    schema: Option<&Value>,
    errors: &mut Vec<Diagnostic>,
) -> Option<String> {
    let value = value?;
    let typed = |name: &str| schema.is_none_or(|schema| order_column_is_typed(schema, name));
    match value.as_str().filter(|name| is_column(name) && typed(name)) {
        Some(name) => Some(name.to_owned()),
        None => {
            errors.push(diagnostic(
                "RNL-TRANSFORM-ORDER-INVALID",
                "connection",
                format!("{base}/order_by"),
                "order_by names one column that the output's stream schema declares as an integer or a date-time string.",
            ));
            None
        }
    }
}

/// Whether `schema` declares `column` with a type a deduplicated write ranks rows by: `integer`, or a
/// `string` with `format: date-time`.
pub fn order_column_is_typed(schema: &Value, column: &str) -> bool {
    matches!(
        crate::dedup::declared_cursor(schema, column),
        Some(crate::dedup::CursorType::Integer | crate::dedup::CursorType::DateTime)
    )
}

fn required(path: &str) -> Diagnostic {
    diagnostic(
        "RNL-TRANSFORM-PRIMARY-KEY-REQUIRED",
        "connection",
        path.to_owned(),
        "Each output names its primary key in primary_key: a non-empty list of columns that a replayed output deduplicates on.",
    )
}

fn key_invalid(path: &str) -> Diagnostic {
    diagnostic(
        "RNL-TRANSFORM-PRIMARY-KEY-INVALID",
        "connection",
        path.to_owned(),
        "A primary key column is a distinct name of at most 64 bytes, and must be a property of the output's stream schema when that schema declares properties.",
    )
}

fn invalid(path: &str) -> Diagnostic {
    diagnostic(
        "RNL-TRANSFORM-INVALID",
        "connection",
        path.to_owned(),
        "The transform block holds only outputs, a mapping of 1 to 16 output tables, each with a sql, a primary_key and an optional order_by field.",
    )
}

/// A relation or output name: `[a-z_][a-z0-9_]*`, at most 64 bytes.
fn is_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    name.len() <= MAX_NAME_BYTES
        && matches!(chars.next(), Some(c) if c.is_ascii_lowercase() || c == '_')
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// A key column name: non-empty, at most 64 bytes, without a control character.
fn is_column(name: &str) -> bool {
    !name.is_empty() && name.len() <= MAX_NAME_BYTES && name.chars().all(|c| !c.is_control())
}

/// A relative path to one `.sql` file, without a backslash, a control character, an empty segment
/// or a `..` segment.
fn is_sql_path(path: &str) -> bool {
    path.len() <= MAX_SQL_PATH_BYTES
        && path.ends_with(".sql")
        && !path.starts_with('/')
        && !path.contains('\\')
        && path.chars().all(|c| !c.is_control())
        && path
            .split('/')
            .all(|segment| !segment.is_empty() && segment != "..")
}

#[cfg(test)]
#[path = "../../tests/unit/transform/block/tests.rs"]
mod tests;
