//! The record schema a connection declares, projected to PostgreSQL columns, and the `COPY` text
//! encoding of one record.
//!
//! Nothing here touches a database. The projection decides which column type holds which schema
//! type, and the encoder writes exactly the text PostgreSQL's `COPY ... FROM STDIN` parses for that
//! type, so a value that does not fit the type is refused before the server sees it.
use serde_json::{Map, Value};
use std::collections::BTreeSet;

pub(crate) use runnel_core::output_contract::PAYLOAD_COLUMN;
use runnel_core::output_contract::{Cell, ContractColumn, ControlValues, LogicalType};
/// The position of the row in its extraction. It exists in the staging table only, where it breaks
/// ties between rows of one key; a final table never has it.
pub(crate) const STAGE_ORDINAL_COLUMN: &str = "_runnel_stage_ordinal";
/// PostgreSQL silently truncates an identifier at this many bytes, which could merge two names.
pub(crate) const MAX_IDENTIFIER_BYTES: usize = 63;

/// The PostgreSQL type of one column. [`ColumnKind::sql`] spells it as `format_type` reports it,
/// so a table's existing column compares to it as text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnKind {
    Text,
    BigInt,
    /// Unconstrained `numeric`: any decimal text, with no rounding.
    Numeric,
    /// `numeric(precision, scale)` for a `number` declared with `format: decimal`.
    Decimal {
        precision: u8,
        scale: u8,
    },
    Boolean,
    Date,
    /// `timestamp without time zone`, for `format: date-time-local` (or `datetime`).
    Timestamp,
    /// `timestamp with time zone`, for `format: date-time`.
    TimestampTz,
    Time,
    /// Objects, arrays, and anything the schema leaves open or types as more than one kind.
    Jsonb,
}

impl ColumnKind {
    /// The kind that stores a contract column of this logical type.
    pub fn of_contract(column: &ContractColumn) -> Self {
        match column.logical_type {
            LogicalType::Text => Self::Text,
            LogicalType::Timestamp => Self::TimestampTz,
            LogicalType::Integer => Self::BigInt,
            LogicalType::Json => Self::Jsonb,
        }
    }

    pub fn sql(self) -> String {
        match self {
            Self::Text => "text".to_owned(),
            Self::BigInt => "bigint".to_owned(),
            Self::Numeric => "numeric".to_owned(),
            Self::Decimal { precision, scale } => format!("numeric({precision},{scale})"),
            Self::Boolean => "boolean".to_owned(),
            Self::Date => "date".to_owned(),
            Self::Timestamp => "timestamp without time zone".to_owned(),
            Self::TimestampTz => "timestamp with time zone".to_owned(),
            Self::Time => "time without time zone".to_owned(),
            Self::Jsonb => "jsonb".to_owned(),
        }
    }
}

/// One declared column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub kind: ColumnKind,
    /// The schema lists the property as required and does not allow null.
    pub not_null: bool,
}

/// Why a name is refused as a column or table name, or `None` when it can be quoted into SQL.
/// Quoting handles every character except NUL, which PostgreSQL identifiers cannot hold.
pub(crate) fn identifier_error(name: &str) -> Option<&'static str> {
    if name.is_empty() {
        Some("empty")
    } else if name.contains('\0') {
        Some("nul")
    } else if name.len() > MAX_IDENTIFIER_BYTES {
        Some("too_long")
    } else {
        None
    }
}

fn pointer_escape(value: &str) -> String {
    value.replace('~', "~0").replace('/', "~1")
}

/// Project a record schema to columns, in the schema's property order. The error is the JSON
/// pointer of the part that cannot be projected.
pub fn project_columns(schema: &Value) -> Result<Vec<Column>, String> {
    let object = schema.as_object().ok_or_else(|| "/schema".to_owned())?;
    if object.get("type").and_then(Value::as_str) != Some("object") {
        return Err("/schema/type".to_owned());
    }
    let empty = Map::new();
    let properties = match object.get("properties") {
        None => &empty,
        Some(Value::Object(properties)) => properties,
        Some(_) => return Err("/schema/properties".to_owned()),
    };
    let mut required = BTreeSet::new();
    match object.get("required") {
        None => {}
        Some(Value::Array(names)) => {
            for name in names {
                let name = name
                    .as_str()
                    .filter(|name| properties.contains_key(*name))
                    .ok_or_else(|| "/schema/required".to_owned())?;
                required.insert(name);
            }
        }
        Some(_) => return Err("/schema/required".to_owned()),
    }
    let mut columns = Vec::with_capacity(properties.len());
    for (name, property) in properties {
        let pointer = format!("/schema/properties/{}", pointer_escape(name));
        if identifier_error(name).is_some()
            || runnel_core::output_contract::is_reserved_column(name)
        {
            return Err(pointer);
        }
        let (kind, nullable) = resolve_type(schema, property, &mut BTreeSet::new(), 0)
            .ok_or_else(|| pointer.clone())?;
        columns.push(Column {
            name: name.clone(),
            kind,
            not_null: required.contains(name.as_str()) && !nullable,
        });
    }
    Ok(columns)
}

fn is_null_schema(schema: &Value) -> bool {
    schema.get("type").is_some_and(|kind| {
        kind == "null"
            || kind
                .as_array()
                .is_some_and(|types| !types.is_empty() && types.iter().all(|value| value == "null"))
    })
}

/// The column type of a property and whether the property allows null. `None` only for a schema
/// that cannot be read at all: a reference that does not resolve or that loops, or nesting past 64
/// levels. Everything the schema leaves open, or types as several kinds, is `jsonb`.
fn resolve_type(
    root: &Value,
    schema: &Value,
    references: &mut BTreeSet<String>,
    depth: usize,
) -> Option<(ColumnKind, bool)> {
    if depth >= 64 {
        return None;
    }
    if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
        if !reference.starts_with("#/") || !references.insert(reference.to_owned()) {
            return None;
        }
        let target = root.pointer(&reference[1..])?;
        let result = resolve_type(root, target, references, depth + 1);
        references.remove(reference);
        return result;
    }
    for keyword in ["oneOf", "anyOf"] {
        if let Some(branches) = schema.get(keyword).and_then(Value::as_array) {
            let mut kind: Option<ColumnKind> = None;
            let mut nullable = false;
            for branch in branches {
                if is_null_schema(branch) {
                    nullable = true;
                    continue;
                }
                let (candidate, candidate_nullable) =
                    resolve_type(root, branch, references, depth + 1)?;
                nullable |= candidate_nullable;
                kind = match kind {
                    None => Some(candidate),
                    Some(previous) if previous == candidate => Some(previous),
                    Some(_) => Some(ColumnKind::Jsonb),
                };
            }
            return Some((kind.unwrap_or(ColumnKind::Jsonb), nullable));
        }
    }
    let types = schema.get("type");
    let mut nullable = types
        .and_then(Value::as_array)
        .is_some_and(|values| values.iter().any(|value| value == "null"))
        || schema.get("nullable") == Some(&Value::Bool(true));
    let declared: Option<&str> = match types {
        Some(Value::String(kind)) => Some(kind.as_str()),
        Some(Value::Array(values)) => {
            if values.iter().any(|value| !value.is_string()) {
                return None;
            }
            let non_null: Vec<&str> = values
                .iter()
                .filter_map(Value::as_str)
                .filter(|value| *value != "null")
                .collect();
            match non_null.as_slice() {
                [] => {
                    nullable = true;
                    None
                }
                [only] => Some(*only),
                _ => return Some((ColumnKind::Jsonb, nullable)),
            }
        }
        Some(_) => return None,
        None => {
            if schema.get("properties").is_some() {
                Some("object")
            } else if schema.get("items").is_some() {
                Some("array")
            } else {
                None
            }
        }
    };
    let format = schema.get("format").and_then(Value::as_str);
    let own = match declared {
        Some("string") => Some(match format {
            Some("date") => ColumnKind::Date,
            Some("date-time") => ColumnKind::TimestampTz,
            Some("date-time-local" | "datetime") => ColumnKind::Timestamp,
            Some("time") => ColumnKind::Time,
            // `time-with-timezone` and every other format stay text.
            _ => ColumnKind::Text,
        }),
        Some("integer") => Some(ColumnKind::BigInt),
        Some("number") => Some(decimal_shape(schema, format)),
        Some("boolean") => Some(ColumnKind::Boolean),
        Some("object" | "array") => Some(ColumnKind::Jsonb),
        Some(_) => return None,
        None => None,
    };
    if let Some(branches) = schema.get("allOf").and_then(Value::as_array) {
        let mut result = own;
        for branch in branches {
            let Some((candidate, _)) = resolve_type(root, branch, references, depth + 1) else {
                continue;
            };
            result = match result {
                None => Some(candidate),
                Some(previous) if previous == candidate => Some(previous),
                Some(_) => Some(ColumnKind::Jsonb),
            };
        }
        return Some((result.unwrap_or(ColumnKind::Jsonb), nullable));
    }
    Some((own.unwrap_or(ColumnKind::Jsonb), nullable))
}

/// A `number` is unconstrained `numeric`, which holds any decimal text exactly. With
/// `format: decimal` and a precision (1 to 38) and scale (not above it) it is `numeric(p,s)`.
fn decimal_shape(schema: &Value, format: Option<&str>) -> ColumnKind {
    if format != Some("decimal") {
        return ColumnKind::Numeric;
    }
    let precision = schema
        .get("x-runnel-precision")
        .and_then(Value::as_u64)
        .filter(|precision| (1..=38).contains(precision));
    let scale = schema
        .get("x-runnel-scale")
        .and_then(Value::as_u64)
        .filter(|scale| precision.is_some_and(|precision| *scale <= precision));
    match (
        precision.and_then(|value| u8::try_from(value).ok()),
        scale.and_then(|value| u8::try_from(value).ok()),
    ) {
        (Some(precision), Some(scale)) => ColumnKind::Decimal { precision, scale },
        _ => ColumnKind::Numeric,
    }
}

/// A value the declared column cannot hold. It carries no value, only where and why.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodeError {
    pub column: String,
    pub reason: &'static str,
}

/// Writes records as `COPY` text: tab-separated, `\N` for null, backslash escapes. The column
/// order is that of the projection (the schema properties by name), then [`PAYLOAD_COLUMN`], then
/// the control columns in the order of the contract, then the staging ordinal.
pub struct RowEncoder {
    columns: Vec<Column>,
}

impl RowEncoder {
    pub fn new(columns: &[Column]) -> Self {
        Self {
            columns: columns.to_vec(),
        }
    }

    /// Append the row of `record` to `out`, with the contract values `control` derived for it
    /// and its staging position `ordinal`. On an error `out` may hold a partial row, so the
    /// caller discards it with the page.
    pub fn encode(
        &self,
        record: &Value,
        control: &ControlValues,
        ordinal: u64,
        out: &mut Vec<u8>,
    ) -> Result<(), EncodeError> {
        let object = record.as_object().ok_or_else(|| EncodeError {
            column: String::new(),
            reason: "record_not_an_object",
        })?;
        for column in &self.columns {
            let value = object.get(&column.name).filter(|value| !value.is_null());
            match value {
                None => out.extend_from_slice(b"\\N"),
                Some(value) => encode_value(column, value, out)?,
            }
            out.push(b'\t');
        }
        // The payload is the whole record: a value a column cannot hold is refused by its
        // column, so nothing is lost by keeping the record beside the columns.
        refuse_nul(PAYLOAD_COLUMN, record)?;
        push_escaped(PAYLOAD_COLUMN, &control.payload, out)?;
        out.push(b'\t');
        for (_, cell) in control.cells() {
            match cell {
                Cell::Text(text) => push_escaped("control", &text, out)?,
                Cell::Json(text) => push_escaped("control", &text, out)?,
                Cell::Timestamp(at) => out.extend_from_slice(
                    at.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
                        .as_bytes(),
                ),
                Cell::Integer(Some(number)) => out.extend_from_slice(number.to_string().as_bytes()),
                Cell::Integer(None) => out.extend_from_slice(b"\\N"),
            }
            out.push(b'\t');
        }
        out.extend_from_slice(ordinal.to_string().as_bytes());
        out.push(b'\n');
        Ok(())
    }
}

fn error(column: &Column, reason: &'static str) -> EncodeError {
    EncodeError {
        column: column.name.clone(),
        reason,
    }
}

fn encode_value(column: &Column, value: &Value, out: &mut Vec<u8>) -> Result<(), EncodeError> {
    match column.kind {
        ColumnKind::Text => match value {
            Value::String(text) => push_escaped(&column.name, text, out),
            Value::Number(number) => push_escaped(&column.name, &number.to_string(), out),
            Value::Bool(flag) => push_escaped(&column.name, &flag.to_string(), out),
            _ => Err(error(column, "not_text")),
        },
        ColumnKind::BigInt => {
            let text = match value {
                Value::Number(number) => number.to_string(),
                Value::String(text) => text.clone(),
                _ => return Err(error(column, "not_an_integer")),
            };
            if !valid_integer(&text) {
                return Err(error(column, "not_an_integer"));
            }
            out.extend_from_slice(text.as_bytes());
            Ok(())
        }
        ColumnKind::Numeric | ColumnKind::Decimal { .. } => {
            let text = match value {
                Value::Number(number) => number.to_string(),
                Value::String(text) => text.clone(),
                _ => return Err(error(column, "not_a_number")),
            };
            if !valid_decimal(&text) {
                return Err(error(column, "not_a_number"));
            }
            out.extend_from_slice(text.as_bytes());
            Ok(())
        }
        ColumnKind::Boolean => match value {
            Value::Bool(true) => {
                out.push(b't');
                Ok(())
            }
            Value::Bool(false) => {
                out.push(b'f');
                Ok(())
            }
            _ => Err(error(column, "not_a_boolean")),
        },
        ColumnKind::Date => {
            let text = string_of(column, value)?;
            if chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").is_err() {
                return Err(error(column, "not_a_date"));
            }
            push_escaped(&column.name, text, out)
        }
        ColumnKind::TimestampTz => {
            let text = string_of(column, value)?;
            if chrono::DateTime::parse_from_rfc3339(text).is_err() {
                return Err(error(column, "not_a_timestamp"));
            }
            push_escaped(&column.name, text, out)
        }
        ColumnKind::Timestamp => {
            let text = string_of(column, value)?;
            // A value with a zone designator is refused: the column has no zone, and the server
            // would silently drop it.
            let valid = ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"]
                .iter()
                .any(|format| chrono::NaiveDateTime::parse_from_str(text, format).is_ok());
            if !valid {
                return Err(error(column, "not_a_local_timestamp"));
            }
            push_escaped(&column.name, text, out)
        }
        ColumnKind::Time => {
            let text = string_of(column, value)?;
            if chrono::NaiveTime::parse_from_str(text, "%H:%M:%S%.f").is_err() {
                return Err(error(column, "not_a_time"));
            }
            push_escaped(&column.name, text, out)
        }
        ColumnKind::Jsonb => {
            refuse_nul(&column.name, value)?;
            let text = serde_json::to_string(value).map_err(|_| error(column, "json_invalid"))?;
            push_escaped(&column.name, &text, out)
        }
    }
}

/// `jsonb` cannot hold the escape `\u0000`, and the server refuses the whole `COPY` for it. The
/// serialized text carries NUL as that escape, so the value is checked before it is written.
fn refuse_nul(column: &str, value: &Value) -> Result<(), EncodeError> {
    let found = match value {
        Value::String(text) => text.contains('\0'),
        Value::Array(items) => items.iter().any(|item| refuse_nul(column, item).is_err()),
        Value::Object(fields) => fields
            .iter()
            .any(|(key, item)| key.contains('\0') || refuse_nul(column, item).is_err()),
        _ => false,
    };
    if found {
        Err(EncodeError {
            column: column.to_owned(),
            reason: "nul_in_text",
        })
    } else {
        Ok(())
    }
}

fn string_of<'a>(column: &Column, value: &'a Value) -> Result<&'a str, EncodeError> {
    value.as_str().ok_or_else(|| error(column, "not_a_string"))
}

fn valid_integer(text: &str) -> bool {
    let digits = text.strip_prefix('-').unwrap_or(text);
    !digits.is_empty() && digits.len() <= 20 && digits.bytes().all(|byte| byte.is_ascii_digit())
}

/// Digits with an optional sign, one optional point and an optional exponent: what `numeric`
/// reads without the special values (`NaN`, `Infinity`) a JSON number cannot be.
fn valid_decimal(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut at = 0;
    if matches!(bytes.first(), Some(b'-' | b'+')) {
        at += 1;
    }
    let mut digits = 0;
    let mut point = false;
    while at < bytes.len() {
        match bytes[at] {
            b'0'..=b'9' => digits += 1,
            b'.' if !point => point = true,
            _ => break,
        }
        at += 1;
    }
    if digits == 0 {
        return false;
    }
    if at == bytes.len() {
        return true;
    }
    if !matches!(bytes[at], b'e' | b'E') {
        return false;
    }
    at += 1;
    if matches!(bytes.get(at), Some(b'-' | b'+')) {
        at += 1;
    }
    at < bytes.len() && bytes[at..].iter().all(u8::is_ascii_digit)
}

/// Append `text` with the escapes of `COPY` text format. NUL cannot be stored in text or `jsonb`.
fn push_escaped(column: &str, text: &str, out: &mut Vec<u8>) -> Result<(), EncodeError> {
    for byte in text.bytes() {
        match byte {
            0 => {
                return Err(EncodeError {
                    column: column.to_owned(),
                    reason: "nul_in_text",
                });
            }
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            other => out.push(other),
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/unit/destination/types_tests.rs"]
mod tests;
