//! The columns of a stream table: the typed columns the record schema declares, then the payload
//! and the control columns of the output contract, with the Snowflake type of each and the
//! conversion of a record value into the text the loading statement casts.

use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, Utc};
use runnel_core::commit::CommitError;
use runnel_core::output_contract::{
    CONTROL_COLUMNS, ContractColumn, LogicalType, PAYLOAD as PAYLOAD_CONTRACT,
};
use serde_json::Value;
use std::collections::BTreeSet;

use crate::planner::quote_ident;

const INVALID: CommitError = CommitError::InvalidPreparedOutput;

/// The longest identifier Snowflake accepts.
const MAX_IDENTIFIER_CHARS: usize = 255;

/// Whether `name` can be a quoted Snowflake identifier.
#[must_use]
pub fn valid_identifier(name: &str) -> bool {
    !name.is_empty()
        && name.chars().count() <= MAX_IDENTIFIER_CHARS
        && !name.chars().any(char::is_control)
}

/// The storage kind of one column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// A semi-structured value: an object, an array, or a field with no single type.
    Json,
    Boolean,
    Integer,
    Decimal {
        precision: u8,
        scale: u8,
    },
    Text,
    Date,
    Timestamp,
    LocalTimestamp,
}

impl Kind {
    /// The type as the table definition spells it.
    #[must_use]
    pub fn sql(self) -> String {
        match self {
            Self::Json => "VARIANT".to_owned(),
            Self::Boolean => "BOOLEAN".to_owned(),
            Self::Integer => "NUMBER(38, 0)".to_owned(),
            Self::Decimal { precision, scale } => format!("NUMBER({precision}, {scale})"),
            Self::Text => "VARCHAR".to_owned(),
            Self::Date => "DATE".to_owned(),
            Self::Timestamp => "TIMESTAMP_TZ".to_owned(),
            Self::LocalTimestamp => "TIMESTAMP_NTZ".to_owned(),
        }
    }

    /// Whether a column the information schema describes holds this kind.
    #[must_use]
    pub fn matches(self, described: &DescribedColumn) -> bool {
        let numeric = |precision: u8, scale: u8| {
            described.data_type == "NUMBER"
                && described.precision == Some(u32::from(precision))
                && described.scale == Some(u32::from(scale))
        };
        match self {
            Self::Json => described.data_type == "VARIANT",
            Self::Boolean => described.data_type == "BOOLEAN",
            Self::Integer => numeric(38, 0),
            Self::Decimal { precision, scale } => numeric(precision, scale),
            Self::Text => described.data_type == "TEXT",
            Self::Date => described.data_type == "DATE",
            Self::Timestamp => described.data_type == "TIMESTAMP_TZ",
            Self::LocalTimestamp => described.data_type == "TIMESTAMP_NTZ",
        }
    }

    /// The kind that stores a contract column. The payload is the record's JSON text, so it is
    /// text: a semi-structured column keeps a number it cannot hold as a fixed-point value as a
    /// double, which would change the record.
    fn of_contract(column: &ContractColumn) -> Self {
        match (column.logical_type, column.name == PAYLOAD_CONTRACT.name) {
            (LogicalType::Json, true) | (LogicalType::Text, _) => Self::Text,
            (LogicalType::Json, false) => Self::Json,
            (LogicalType::Timestamp, _) => Self::Timestamp,
            (LogicalType::Integer, _) => Self::Integer,
        }
    }

    fn from_schema(schema: &Value) -> Result<Self, CommitError> {
        let kind = match schema.get("type") {
            Some(Value::String(kind)) => Some(kind.as_str()),
            Some(Value::Array(kinds)) => {
                let mut nonnull = kinds
                    .iter()
                    .filter_map(Value::as_str)
                    .filter(|kind| *kind != "null");
                let kind = nonnull.next();
                if nonnull.next().is_some() {
                    return Ok(Self::Json);
                }
                kind.or(Some("null"))
            }
            None => None,
            _ => return Err(INVALID),
        };
        Ok(match kind {
            Some("null" | "array" | "object") | None => Self::Json,
            Some("boolean") => Self::Boolean,
            Some("integer") => Self::Integer,
            Some("number") => {
                // Only a number declared with `format: decimal` carries a precision and a scale.
                let declared = schema.get("format").and_then(Value::as_str) == Some("decimal");
                let bound =
                    |key: &str| schema.get(key).and_then(Value::as_u64).filter(|_| declared);
                match (bound("x-runnel-precision"), bound("x-runnel-scale")) {
                    (None, None) => Self::Decimal {
                        precision: 38,
                        scale: 9,
                    },
                    (Some(precision), Some(scale))
                        if (1..=38).contains(&precision) && scale <= precision =>
                    {
                        Self::Decimal {
                            precision: precision as u8,
                            scale: scale as u8,
                        }
                    }
                    _ => return Err(INVALID),
                }
            }
            Some("string") => match schema.get("format").and_then(Value::as_str) {
                Some("date") => Self::Date,
                Some("date-time") => Self::Timestamp,
                Some("date-time-local" | "datetime") => Self::LocalTimestamp,
                _ => Self::Text,
            },
            _ => return Err(INVALID),
        })
    }

    /// The expression that reads this column from one element `v` of the bound batch. Every value
    /// travels as JSON text inside one bound parameter, so no record content is in the statement.
    #[must_use]
    pub fn select_expression(self, key: &str) -> String {
        let text = format!("v.value['{key}']::VARCHAR");
        match self {
            Self::Json => format!("PARSE_JSON({text})"),
            Self::Boolean => format!("v.value['{key}']::BOOLEAN"),
            Self::Integer => format!("{text}::NUMBER(38, 0)"),
            Self::Decimal { precision, scale } => format!("{text}::NUMBER({precision}, {scale})"),
            Self::Text => text,
            Self::Date => format!("TO_DATE({text}, 'YYYY-MM-DD')"),
            Self::Timestamp => {
                format!("TO_TIMESTAMP_TZ({text}, 'YYYY-MM-DD HH24:MI:SS.FF9 TZHTZM')")
            }
            Self::LocalTimestamp => {
                format!("TO_TIMESTAMP_NTZ({text}, 'YYYY-MM-DD HH24:MI:SS.FF9')")
            }
        }
    }

    /// The JSON value that carries `value` in the bound batch, or `None` for a null. A value the
    /// column cannot hold exactly is refused; nothing is rounded or truncated.
    pub fn encode(self, value: &Value) -> Result<Option<Value>, CommitError> {
        if value.is_null() {
            return Ok(None);
        }
        let text = match self {
            Self::Json => {
                exact_json_numbers(value)?;
                value.to_string()
            }
            Self::Boolean => return Ok(Some(Value::Bool(value.as_bool().ok_or(INVALID)?))),
            Self::Integer => fixed_text(value, 38, 0)?,
            Self::Decimal { precision, scale } => fixed_text(value, precision - scale, scale)?,
            Self::Text => value.as_str().ok_or(INVALID)?.to_owned(),
            Self::Date => {
                let date = NaiveDate::parse_from_str(value.as_str().ok_or(INVALID)?, "%Y-%m-%d")
                    .map_err(|_| INVALID)?;
                in_calendar(date.year())?;
                date.format("%Y-%m-%d").to_string()
            }
            Self::Timestamp => {
                let at = DateTime::parse_from_rfc3339(value.as_str().ok_or(INVALID)?)
                    .map_err(|_| INVALID)?
                    .with_timezone(&Utc);
                in_calendar(at.year())?;
                at.format("%Y-%m-%d %H:%M:%S%.9f +0000").to_string()
            }
            Self::LocalTimestamp => {
                let at = NaiveDateTime::parse_from_str(
                    value.as_str().ok_or(INVALID)?,
                    "%Y-%m-%dT%H:%M:%S%.f",
                )
                .map_err(|_| INVALID)?;
                in_calendar(at.year())?;
                at.format("%Y-%m-%d %H:%M:%S%.9f").to_string()
            }
        };
        Ok(Some(Value::String(text)))
    }
}

/// The four-digit years the loading formats can spell.
fn in_calendar(year: i32) -> Result<(), CommitError> {
    if (1..=9999).contains(&year) {
        Ok(())
    } else {
        Err(INVALID)
    }
}

/// Refuse a number a semi-structured column would keep as a rounded double: one that is not an
/// integer of at most 38 digits and has more than 15 significant digits.
fn exact_json_numbers(value: &Value) -> Result<(), CommitError> {
    match value {
        Value::Array(values) => values.iter().try_for_each(exact_json_numbers),
        Value::Object(values) => values.values().try_for_each(exact_json_numbers),
        Value::Number(number) => {
            if fixed_text(value, 38, 0).is_ok() {
                return Ok(());
            }
            let token = number.to_string();
            let mantissa = token.split(['e', 'E']).next().unwrap_or_default();
            let digits = mantissa
                .chars()
                .filter(char::is_ascii_digit)
                .collect::<String>();
            let significant = digits.trim_start_matches('0').trim_end_matches('0').len();
            if significant <= 15 && number.as_f64().is_some_and(f64::is_finite) {
                Ok(())
            } else {
                Err(INVALID)
            }
        }
        _ => Ok(()),
    }
}

/// Write a JSON number as plain decimal text without passing through a float, or refuse it when
/// it needs more than `integer_digits` before the point or more than `scale` after it.
fn fixed_text(value: &Value, integer_digits: u8, scale: u8) -> Result<String, CommitError> {
    let token = value.as_number().ok_or(INVALID)?.to_string();
    let (negative, unsigned) = match token.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, token.as_str()),
    };
    let (mantissa, exponent) = match unsigned.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i64>().map_err(|_| INVALID)?),
        None => (unsigned, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if whole.is_empty()
        || !whole
            .chars()
            .chain(fraction.chars())
            .all(|c| c.is_ascii_digit())
    {
        return Err(INVALID);
    }
    // The digits with the point removed, and the position of the point counted from their start.
    let all = format!("{whole}{fraction}");
    let leading = all.len() - all.trim_start_matches('0').len();
    let digits = all.trim_start_matches('0').trim_end_matches('0');
    if digits.is_empty() {
        return Ok("0".to_owned());
    }
    let point = i64::try_from(whole.len()).map_err(|_| INVALID)? + exponent
        - i64::try_from(leading).map_err(|_| INVALID)?;
    let length = i64::try_from(digits.len()).map_err(|_| INVALID)?;
    if point > i64::from(integer_digits) || length - point > i64::from(scale) {
        return Err(INVALID);
    }
    let sign = if negative { "-" } else { "" };
    Ok(if point <= 0 {
        format!(
            "{sign}0.{}{digits}",
            "0".repeat(point.unsigned_abs() as usize)
        )
    } else if point >= length {
        format!("{sign}{digits}{}", "0".repeat((point - length) as usize))
    } else {
        let (before, after) = digits.split_at(point as usize);
        format!("{sign}{before}.{after}")
    })
}

/// Where the value of a column comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    /// A field of the record, declared by the schema.
    Declared,
    /// The payload or a control column, derived by the output contract.
    Contract,
}

/// One column of a stream table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub kind: Kind,
    pub origin: Origin,
}

impl Column {
    /// `"name" TYPE`, as a table definition lists it. Every column is nullable.
    pub fn definition(&self) -> Result<String, CommitError> {
        Ok(format!(
            "{} {}",
            quote_ident(&self.name).map_err(|_| INVALID)?,
            self.kind.sql()
        ))
    }
}

fn resolve<'a>(root: &'a Value, mut field: &'a Value) -> Result<&'a Value, CommitError> {
    let mut seen = BTreeSet::new();
    while let Some(reference) = field.get("$ref").and_then(Value::as_str) {
        let pointer = reference
            .strip_prefix('#')
            .filter(|path| path.starts_with('/'))
            .ok_or(INVALID)?;
        if !seen.insert(pointer) {
            return Err(INVALID);
        }
        field = root.pointer(pointer).ok_or(INVALID)?;
    }
    Ok(field)
}

/// The columns of a table for `schema`: the declared columns in byte order of their names, then the
/// payload and the control columns in the contract's order.
pub fn columns(schema: &Value) -> Result<Vec<Column>, CommitError> {
    let mut names = BTreeSet::new();
    let mut columns = Vec::new();
    if let Some(properties) = schema.get("properties") {
        for (name, field) in properties.as_object().ok_or(INVALID)? {
            if !valid_identifier(name)
                || runnel_core::output_contract::is_reserved_column(&name.to_ascii_lowercase())
                || !names.insert(name.to_lowercase())
            {
                return Err(INVALID);
            }
            columns.push(Column {
                name: name.clone(),
                kind: Kind::from_schema(resolve(schema, field)?)?,
                origin: Origin::Declared,
            });
        }
    }
    columns.extend(
        std::iter::once(&PAYLOAD_CONTRACT)
            .chain(CONTROL_COLUMNS.iter())
            .map(|column| Column {
                name: column.name.to_owned(),
                kind: Kind::of_contract(column),
                origin: Origin::Contract,
            }),
    );
    Ok(columns)
}

/// A column as the information schema describes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DescribedColumn {
    pub name: String,
    pub data_type: String,
    pub precision: Option<u32>,
    pub scale: Option<u32>,
}

/// Compare a table that exists with the columns this run writes. The answer is the columns the
/// table lacks, which are added before the load. A column the table holds under another type is a
/// mismatch: nothing is converted, and nothing is written to that table.
pub fn missing_columns<'a>(
    existing: &[DescribedColumn],
    expected: &'a [Column],
) -> Result<Vec<&'a Column>, CommitError> {
    let mut missing = Vec::new();
    for column in expected {
        match existing.iter().find(|found| found.name == column.name) {
            None => missing.push(column),
            Some(found) if column.kind.matches(found) => {}
            Some(_) => return Err(CommitError::AppendIdentityMismatch),
        }
    }
    Ok(missing)
}
