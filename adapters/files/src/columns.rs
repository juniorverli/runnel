//! The columns a `files` stream may declare, and what an object's column must be to satisfy one.
//!
//! A stream with a `columns` list reads exactly those columns, as a projection: the relation the SQL
//! reads has the declared columns in the declared order, whatever the objects hold besides them. Each
//! entry has a `name`, a `type` and an optional `nullable` (default `true`):
//!
//! | `type`      | Arrow type                      | An object's column is accepted when it is                          |
//! |-------------|---------------------------------|--------------------------------------------------------------------|
//! | `string`    | `Utf8`                          | a string of any width, or a dictionary of strings                  |
//! | `integer`   | `Int64`                         | `Int32` or `Int64`                                                 |
//! | `number`    | `Float64`                       | `Float32` or `Float64`                                             |
//! | `boolean`   | `Boolean`                       | `Boolean`                                                          |
//! | `timestamp` | `Timestamp(Microsecond, "UTC")` | a timestamp of any unit and any time zone, or none (read as UTC)   |
//! | `date`      | `Date32`                        | `Date32`                                                           |
//! | `binary`    | `Binary`                        | a binary of any width                                              |
//!
//! Anything else is a mismatch: a narrower or unsigned integer (`Int16`, `UInt32`), an integer where a number is declared, a
//! string where a number is declared, a `Date64` or a timestamp where a date is declared.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use runnel_core::Diagnostic;
use serde_json::{Map, Value, json};

/// The most columns one stream declares.
const MAX_COLUMNS: usize = 1_024;
/// The longest column name, in bytes.
const MAX_NAME_BYTES: usize = 256;

/// The type of a declared column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnType {
    String,
    Integer,
    Number,
    Boolean,
    Timestamp,
    Date,
    Binary,
}

impl ColumnType {
    const ALL: [Self; 7] = [
        Self::String,
        Self::Integer,
        Self::Number,
        Self::Boolean,
        Self::Timestamp,
        Self::Date,
        Self::Binary,
    ];

    /// The name the source document spells the type with.
    pub fn name(self) -> &'static str {
        match self {
            Self::String => "string",
            Self::Integer => "integer",
            Self::Number => "number",
            Self::Boolean => "boolean",
            Self::Timestamp => "timestamp",
            Self::Date => "date",
            Self::Binary => "binary",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.name() == text)
    }

    /// The Arrow type the relation has for a column of this type.
    pub fn arrow(self) -> DataType {
        match self {
            Self::String => DataType::Utf8,
            Self::Integer => DataType::Int64,
            Self::Number => DataType::Float64,
            Self::Boolean => DataType::Boolean,
            Self::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Self::Date => DataType::Date32,
            Self::Binary => DataType::Binary,
        }
    }

    /// Whether an object's column of the normalized type `found` (see `decode::normalized`: a
    /// dictionary is its values, any string is `Utf8`, any binary is `Binary`) can be read as this
    /// type without losing a value: the natural Arrow type, or a widening a cast keeps exact. An
    /// integer of any width widens to a `number`; the values beyond the range a binary64 holds
    /// exactly are refused one by one when the object is read (`decode::conform`).
    pub fn accepts(self, found: &DataType) -> bool {
        match self {
            Self::String => matches!(found, DataType::Utf8),
            Self::Integer => matches!(found, DataType::Int32 | DataType::Int64),
            Self::Number => matches!(
                found,
                DataType::Float32
                    | DataType::Float64
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
            ),
            Self::Boolean => matches!(found, DataType::Boolean),
            Self::Timestamp => matches!(found, DataType::Timestamp(_, _)),
            Self::Date => matches!(found, DataType::Date32),
            Self::Binary => matches!(found, DataType::Binary),
        }
    }
}

/// One declared column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub column_type: ColumnType,
    pub nullable: bool,
}

/// The declared columns of one stream and the Arrow schema they give.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Declared {
    pub columns: Vec<Column>,
    pub schema: SchemaRef,
}

impl Declared {
    pub fn new(columns: Vec<Column>) -> Self {
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|column| Field::new(&column.name, column.column_type.arrow(), column.nullable))
                .collect::<Vec<_>>(),
        ));
        Self { columns, schema }
    }

    /// The columns as the adapter plan carries them to the run.
    pub fn plan(&self) -> Value {
        Value::Array(
            self.columns
                .iter()
                .map(|column| {
                    json!({
                        "name": column.name,
                        "type": column.column_type.name(),
                        "nullable": column.nullable,
                    })
                })
                .collect(),
        )
    }

    /// The columns an adapter plan holds. `None` for anything the compiler would not have written.
    pub fn from_plan(plan: &Value) -> Option<Self> {
        let columns = plan
            .as_array()?
            .iter()
            .map(|entry| {
                Some(Column {
                    name: entry.get("name")?.as_str()?.to_owned(),
                    column_type: ColumnType::parse(entry.get("type")?.as_str()?)?,
                    nullable: entry.get("nullable")?.as_bool()?,
                })
            })
            .collect::<Option<Vec<_>>>()?;
        Some(Self::new(columns))
    }
}

/// The declared columns of the stream at `path`, or the refusal of the first entry that is not valid.
pub(crate) fn compile(value: &Value, path: &str) -> Result<Declared, Diagnostic> {
    let at = format!("{path}/columns");
    let entries = value
        .as_array()
        .filter(|entries| (1..=MAX_COLUMNS).contains(&entries.len()))
        .ok_or_else(|| {
            super::diag(
                "RNL-FILES-COLUMNS-INVALID",
                at.clone(),
                "A stream's columns is a list of 1 to 1024 entries, each with a name, a type and an optional nullable.",
            )
        })?;
    let mut seen = BTreeSet::new();
    let mut columns = Vec::with_capacity(entries.len());
    for (index, entry) in entries.iter().enumerate() {
        let at = format!("{at}/{index}");
        let fields = entry.as_object().ok_or_else(|| {
            super::diag(
                "RNL-FILES-COLUMNS-INVALID",
                at.clone(),
                "A column is an object with a name, a type and an optional nullable.",
            )
        })?;
        super::reject_unknown(fields, &["name", "type", "nullable"], &at)?;
        columns.push(column(fields, &at, &mut seen)?);
    }
    Ok(Declared::new(columns))
}

fn column<'a>(
    fields: &'a Map<String, Value>,
    at: &str,
    seen: &mut BTreeSet<&'a str>,
) -> Result<Column, Diagnostic> {
    let name = fields
        .get("name")
        .and_then(Value::as_str)
        .filter(|name| {
            !name.is_empty() && name.len() <= MAX_NAME_BYTES && !name.chars().any(char::is_control)
        })
        .ok_or_else(|| {
            super::diag(
                "RNL-FILES-COLUMN-NAME-INVALID",
                format!("{at}/name"),
                "A column name is 1 to 256 bytes without control characters.",
            )
        })?;
    if !seen.insert(name) {
        return Err(super::diag(
            "RNL-FILES-COLUMN-DUPLICATE",
            format!("{at}/name"),
            "A stream declares the same column name twice.",
        ));
    }
    let column_type = fields
        .get("type")
        .and_then(Value::as_str)
        .and_then(ColumnType::parse)
        .ok_or_else(|| {
            super::diag(
                "RNL-FILES-COLUMN-TYPE-UNKNOWN",
                format!("{at}/type"),
                "A column type is one of string, integer, number, boolean, timestamp, date or binary.",
            )
        })?;
    let nullable = match fields.get("nullable") {
        None => true,
        Some(value) => value.as_bool().ok_or_else(|| {
            super::diag(
                "RNL-FILES-COLUMNS-INVALID",
                format!("{at}/nullable"),
                "A column's nullable is true or false.",
            )
        })?,
    };
    Ok(Column {
        name: name.to_owned(),
        column_type,
        nullable,
    })
}

#[cfg(test)]
#[path = "../tests/unit/columns/tests.rs"]
mod tests;
