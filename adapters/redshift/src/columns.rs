//! The record schema a connection declares, projected to Amazon Redshift columns, and the SQL
//! text of one row.
//!
//! Nothing here touches the service. The projection decides which column type holds which schema
//! type, in the order of the output contract: the declared columns, then the payload, then the
//! control columns. The encoder writes one `VALUES` tuple per record and refuses a value its
//! column cannot hold before any statement is sent.

use std::collections::BTreeSet;

use chrono::SecondsFormat;
use runnel_core::output_contract::{
    CONTROL_COLUMNS, Cell, ContractColumn, ControlValues, LogicalType, PAYLOAD, is_reserved_column,
};
use serde_json::{Map, Value};

use crate::planner::{REDSHIFT_MAX_VARCHAR, quote_ident};

/// Amazon Redshift truncates nothing here: a longer identifier is refused by the service, so it
/// is refused before a statement is sent.
pub const MAX_IDENTIFIER_BYTES: usize = 127;

/// The Amazon Redshift type of one column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnKind {
    /// `VARCHAR(65535)`: a string, or a number or boolean a text column was declared for.
    Text,
    BigInt,
    /// `DOUBLE PRECISION`, for a `number` without a declared decimal shape. The exact decimal
    /// text of the value stays in the payload column.
    Double,
    /// `DECIMAL(precision, scale)` for a `number` declared with `format: decimal`.
    Decimal {
        precision: u8,
        scale: u8,
    },
    Boolean,
    Date,
    /// `TIMESTAMP`, for `format: date-time-local` (or `datetime`).
    Timestamp,
    /// `TIMESTAMPTZ`, for `format: date-time`.
    TimestampTz,
    Time,
    /// JSON text in `VARCHAR(65535)`: objects, arrays, and anything the schema leaves open or
    /// types as more than one kind.
    Json,
}

impl ColumnKind {
    /// The kind that stores a contract column of this logical type.
    #[must_use]
    pub fn of_contract(column: &ContractColumn) -> Self {
        match column.logical_type {
            LogicalType::Text => Self::Text,
            LogicalType::Timestamp => Self::TimestampTz,
            LogicalType::Integer => Self::BigInt,
            LogicalType::Json => Self::Json,
        }
    }

    /// The SQL spelling of the type in a `CREATE TABLE`.
    #[must_use]
    pub fn sql(self) -> String {
        match self {
            Self::Text | Self::Json => format!("VARCHAR({REDSHIFT_MAX_VARCHAR})"),
            Self::BigInt => "BIGINT".to_owned(),
            Self::Double => "DOUBLE PRECISION".to_owned(),
            Self::Decimal { precision, scale } => format!("DECIMAL({precision}, {scale})"),
            Self::Boolean => "BOOLEAN".to_owned(),
            Self::Date => "DATE".to_owned(),
            Self::Timestamp => "TIMESTAMP".to_owned(),
            Self::TimestampTz => "TIMESTAMPTZ".to_owned(),
            Self::Time => "TIME".to_owned(),
        }
    }
}

/// What `information_schema.columns` reports for a column of one kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CatalogType {
    pub data_type: &'static str,
    /// The `character_maximum_length` of a `VARCHAR`.
    pub length: Option<u32>,
    /// The `numeric_precision` and `numeric_scale` of a `DECIMAL`.
    pub numeric: Option<(u32, u32)>,
}

impl ColumnKind {
    /// How the catalog spells a column of this kind. The check of an existing table compares it
    /// with what the service reports, so a table that holds a column under another type, length,
    /// precision or scale is not one this destination made.
    #[must_use]
    pub fn catalog(self) -> CatalogType {
        let plain = |data_type| CatalogType {
            data_type,
            length: None,
            numeric: None,
        };
        match self {
            Self::Text | Self::Json => CatalogType {
                data_type: "character varying",
                length: Some(u32::try_from(REDSHIFT_MAX_VARCHAR).unwrap_or(u32::MAX)),
                numeric: None,
            },
            Self::BigInt => plain("bigint"),
            Self::Double => plain("double precision"),
            Self::Decimal { precision, scale } => CatalogType {
                data_type: "numeric",
                length: None,
                numeric: Some((u32::from(precision), u32::from(scale))),
            },
            Self::Boolean => plain("boolean"),
            Self::Date => plain("date"),
            Self::Timestamp => plain("timestamp without time zone"),
            Self::TimestampTz => plain("timestamp with time zone"),
            Self::Time => plain("time without time zone"),
        }
    }
}

/// One column of a stream table. Every column is nullable, as the output contract requires of a
/// database destination.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub kind: ColumnKind,
}

/// A value the declared column cannot hold. It carries no value, only where and why.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodeError {
    pub column: String,
    pub reason: &'static str,
}

/// Why a name is refused as a column or table name, or `None` when it can be quoted into SQL.
#[must_use]
pub fn identifier_error(name: &str) -> Option<&'static str> {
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

/// The payload and the control columns, in the order of the output contract.
#[must_use]
pub fn contract_columns() -> Vec<Column> {
    std::iter::once(&PAYLOAD)
        .chain(CONTROL_COLUMNS.iter())
        .map(|column| Column {
            name: column.name.to_owned(),
            kind: ColumnKind::of_contract(column),
        })
        .collect()
}

/// Project a record schema to the columns of a stream table: the declared properties in the
/// schema's order, then the payload and the control columns. The error is the JSON pointer of the
/// part that cannot be projected.
///
/// # Errors
/// Returns the pointer of a schema that is not an object schema, of a property whose name cannot
/// be a column (empty, over 127 bytes, the reserved prefix, or equal to another name once the
/// service folds case), or of a property whose type cannot be read.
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
    let mut names = BTreeSet::new();
    let mut columns = Vec::with_capacity(properties.len() + 1 + CONTROL_COLUMNS.len());
    for (name, property) in properties {
        let pointer = format!("/schema/properties/{}", pointer_escape(name));
        let folded = name.to_lowercase();
        if identifier_error(name).is_some() || is_reserved_column(&folded) || !names.insert(folded)
        {
            return Err(pointer);
        }
        let kind = resolve_kind(schema, property, &mut BTreeSet::new(), 0).ok_or(pointer)?;
        columns.push(Column {
            name: name.clone(),
            kind,
        });
    }
    columns.extend(contract_columns());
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

fn merge(previous: Option<ColumnKind>, candidate: ColumnKind) -> Option<ColumnKind> {
    match previous {
        None => Some(candidate),
        Some(previous) if previous == candidate => Some(previous),
        Some(_) => Some(ColumnKind::Json),
    }
}

/// The column type of a property. `None` only for a schema that cannot be read at all: a
/// reference that does not resolve or that loops, an unknown type name, or nesting past 64
/// levels. Everything the schema leaves open, or types as several kinds, is JSON text.
fn resolve_kind(
    root: &Value,
    schema: &Value,
    references: &mut BTreeSet<String>,
    depth: usize,
) -> Option<ColumnKind> {
    if depth >= 64 {
        return None;
    }
    if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
        if !reference.starts_with("#/") || !references.insert(reference.to_owned()) {
            return None;
        }
        let target = root.pointer(&reference[1..])?;
        let result = resolve_kind(root, target, references, depth + 1);
        references.remove(reference);
        return result;
    }
    for keyword in ["oneOf", "anyOf"] {
        if let Some(branches) = schema.get(keyword).and_then(Value::as_array) {
            let mut kind = None;
            for branch in branches {
                if is_null_schema(branch) {
                    continue;
                }
                kind = merge(kind, resolve_kind(root, branch, references, depth + 1)?);
            }
            return Some(kind.unwrap_or(ColumnKind::Json));
        }
    }
    let declared: Option<&str> = match schema.get("type") {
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
                [] => None,
                [only] => Some(*only),
                _ => return Some(ColumnKind::Json),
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
            _ => ColumnKind::Text,
        }),
        Some("integer") => Some(ColumnKind::BigInt),
        Some("number") => Some(decimal_shape(schema, format)),
        Some("boolean") => Some(ColumnKind::Boolean),
        Some("object" | "array") => Some(ColumnKind::Json),
        Some(_) => return None,
        None => None,
    };
    if let Some(branches) = schema.get("allOf").and_then(Value::as_array) {
        let mut result = own;
        for branch in branches {
            if let Some(candidate) = resolve_kind(root, branch, references, depth + 1) {
                result = merge(result, candidate);
            }
        }
        return Some(result.unwrap_or(ColumnKind::Json));
    }
    Some(own.unwrap_or(ColumnKind::Json))
}

/// A `number` is `DOUBLE PRECISION`. With `format: decimal`, a precision (1 to 38) and a scale
/// (not above it) it is `DECIMAL(p, s)`.
fn decimal_shape(schema: &Value, format: Option<&str>) -> ColumnKind {
    if format != Some("decimal") {
        return ColumnKind::Double;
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
        _ => ColumnKind::Double,
    }
}

/// The SQL expression of a text value.
///
/// A text with no backslash and no control character is a quoted literal with its apostrophes
/// doubled, which every literal syntax reads the same way. Any other text is written as the
/// hexadecimal digits of its UTF-8 bytes and decoded by the service, so that no escape rule of a
/// string literal can change it.
fn text_sql(column: &str, text: &str) -> Result<String, EncodeError> {
    let refuse = |reason| EncodeError {
        column: column.to_owned(),
        reason,
    };
    if text.contains('\0') {
        return Err(refuse("nul_in_text"));
    }
    if text.len() > REDSHIFT_MAX_VARCHAR {
        return Err(refuse("too_long"));
    }
    if text.chars().any(|c| c == '\\' || c.is_control()) {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut out = String::with_capacity(text.len() * 2 + 32);
        out.push_str("FROM_VARBYTE(FROM_HEX('");
        for byte in text.bytes() {
            out.push(HEX[usize::from(byte >> 4)] as char);
            out.push(HEX[usize::from(byte & 0x0f)] as char);
        }
        out.push_str("'), 'utf8')");
        Ok(out)
    } else {
        Ok(format!("'{}'", text.replace('\'', "''")))
    }
}

/// A validated text of digits, signs and separators, cast to the column's type.
fn cast_sql(text: &str, kind: ColumnKind) -> String {
    format!("CAST('{text}' AS {})", kind.sql())
}

fn valid_integer(text: &str) -> bool {
    let digits = text.strip_prefix('-').unwrap_or(text);
    !digits.is_empty()
        && digits.bytes().all(|byte| byte.is_ascii_digit())
        && text.parse::<i64>().is_ok()
}

/// Digits with an optional sign and one optional point; with `exponent`, an exponent may follow.
fn valid_decimal(text: &str, exponent: bool) -> bool {
    let bytes = text.as_bytes();
    let mut at = usize::from(matches!(bytes.first(), Some(b'-' | b'+')));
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
    if digits == 0 || bytes.len() > 400 {
        return false;
    }
    if at == bytes.len() {
        return true;
    }
    if !exponent || !matches!(bytes[at], b'e' | b'E') {
        return false;
    }
    at += 1;
    if matches!(bytes.get(at), Some(b'-' | b'+')) {
        at += 1;
    }
    at < bytes.len() && bytes[at..].iter().all(u8::is_ascii_digit)
}

fn value_sql(column: &Column, value: &Value) -> Result<String, EncodeError> {
    let refuse = |reason| EncodeError {
        column: column.name.clone(),
        reason,
    };
    let number_text = |reason| match value {
        Value::Number(number) => Ok(number.to_string()),
        Value::String(text) => Ok(text.clone()),
        _ => Err(refuse(reason)),
    };
    let string = || value.as_str().ok_or_else(|| refuse("not_a_string"));
    match column.kind {
        ColumnKind::Text => match value {
            Value::String(text) => text_sql(&column.name, text),
            Value::Number(number) => text_sql(&column.name, &number.to_string()),
            Value::Bool(flag) => text_sql(&column.name, &flag.to_string()),
            _ => Err(refuse("not_text")),
        },
        ColumnKind::BigInt => {
            let text = number_text("not_an_integer")?;
            if !valid_integer(&text) {
                return Err(refuse("not_an_integer"));
            }
            Ok(text)
        }
        ColumnKind::Double => {
            let text = number_text("not_a_number")?;
            if !valid_decimal(&text, true) {
                return Err(refuse("not_a_number"));
            }
            Ok(cast_sql(&text, column.kind))
        }
        ColumnKind::Decimal { .. } => {
            let text = number_text("not_a_number")?;
            if !valid_decimal(&text, false) {
                return Err(refuse("not_a_number"));
            }
            Ok(cast_sql(&text, column.kind))
        }
        ColumnKind::Boolean => match value {
            Value::Bool(true) => Ok("TRUE".to_owned()),
            Value::Bool(false) => Ok("FALSE".to_owned()),
            _ => Err(refuse("not_a_boolean")),
        },
        ColumnKind::Date => {
            let date = chrono::NaiveDate::parse_from_str(string()?, "%Y-%m-%d")
                .map_err(|_| refuse("not_a_date"))?;
            Ok(cast_sql(&date.format("%Y-%m-%d").to_string(), column.kind))
        }
        ColumnKind::TimestampTz => {
            let at = chrono::DateTime::parse_from_rfc3339(string()?)
                .map_err(|_| refuse("not_a_timestamp"))?;
            Ok(cast_sql(
                &at.to_rfc3339_opts(SecondsFormat::Micros, true),
                column.kind,
            ))
        }
        ColumnKind::Timestamp => {
            // A value with a zone designator is refused: the column has no zone, and the service
            // would drop it.
            let text = string()?;
            let at = ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"]
                .iter()
                .find_map(|format| chrono::NaiveDateTime::parse_from_str(text, format).ok())
                .ok_or_else(|| refuse("not_a_local_timestamp"))?;
            Ok(cast_sql(
                &at.format("%Y-%m-%d %H:%M:%S%.6f").to_string(),
                column.kind,
            ))
        }
        ColumnKind::Time => {
            let at = chrono::NaiveTime::parse_from_str(string()?, "%H:%M:%S%.f")
                .map_err(|_| refuse("not_a_time"))?;
            Ok(cast_sql(
                &at.format("%H:%M:%S%.6f").to_string(),
                column.kind,
            ))
        }
        ColumnKind::Json => {
            let text = serde_json::to_string(value).map_err(|_| refuse("json_invalid"))?;
            text_sql(&column.name, &text)
        }
    }
}

/// The `VALUES` tuple of `record`, with the contract values `control` derived for it. `columns`
/// is the projection of the stream's schema, which ends with the payload and the control columns.
///
/// # Errors
/// Returns the column and the reason when the record is not an object or a value does not fit
/// its column: nothing is rounded, cut or converted to fit.
pub fn encode_row(
    columns: &[Column],
    record: &Value,
    control: &ControlValues,
) -> Result<String, EncodeError> {
    let object = record.as_object().ok_or_else(|| EncodeError {
        column: String::new(),
        reason: "record_not_an_object",
    })?;
    let contract = 1 + CONTROL_COLUMNS.len();
    let declared = &columns[..columns.len().saturating_sub(contract)];
    let mut values = Vec::with_capacity(columns.len());
    for column in declared {
        match object.get(&column.name).filter(|value| !value.is_null()) {
            None => values.push("NULL".to_owned()),
            Some(value) => values.push(value_sql(column, value)?),
        }
    }
    // The payload is the whole record: a value a column cannot hold is refused by its column, so
    // nothing is lost by keeping the record beside the columns.
    values.push(text_sql(PAYLOAD.name, &control.payload)?);
    for (column, cell) in control.cells() {
        values.push(match cell {
            Cell::Text(text) | Cell::Json(text) => text_sql(column.name, &text)?,
            Cell::Timestamp(at) => cast_sql(
                &at.to_rfc3339_opts(SecondsFormat::Micros, true),
                ColumnKind::TimestampTz,
            ),
            Cell::Integer(Some(number)) => number.to_string(),
            Cell::Integer(None) => "NULL".to_owned(),
        });
    }
    Ok(format!("({})", values.join(", ")))
}

/// The quoted, comma-separated names of `columns`.
#[must_use]
pub fn column_list(columns: &[Column]) -> String {
    columns
        .iter()
        .map(|column| quote_ident(&column.name))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The column definitions of a `CREATE TABLE`.
#[must_use]
pub fn column_definitions(columns: &[Column]) -> String {
    columns
        .iter()
        .map(|column| format!("{} {}", quote_ident(&column.name), column.kind.sql()))
        .collect::<Vec<_>>()
        .join(", ")
}
