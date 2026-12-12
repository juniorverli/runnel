//! The typed columns of a stream's output table: one per declared property, then the payload and
//! the control columns of the output contract, whose names, order and logical types come from
//! `runnel_core::output_contract`.
use runnel_core::output_contract::{
    CONTROL_COLUMNS, ContractColumn, LogicalType, PAYLOAD, PAYLOAD_COLUMN,
};
use serde_json::Value;

use crate::{quote_identifier, sql_literal};

/// What a declared property is stored as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Json,
    Boolean,
    Integer,
    /// A `number` without `format: decimal`: a double. The payload keeps the exact token.
    Double,
    /// `format: decimal` with a precision and scale: rounded to the scale. The payload keeps the
    /// exact token.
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
    pub(crate) fn sql(self) -> String {
        match self {
            Self::Json => "JSON".to_owned(),
            Self::Boolean => "BOOLEAN".to_owned(),
            Self::Integer => "BIGINT".to_owned(),
            Self::Double => "DOUBLE".to_owned(),
            Self::Decimal { precision, scale } => format!("DECIMAL({precision},{scale})"),
            Self::Text => "VARCHAR".to_owned(),
            Self::Date => "DATE".to_owned(),
            Self::Timestamp => "TIMESTAMPTZ".to_owned(),
            Self::LocalTimestamp => "TIMESTAMP".to_owned(),
        }
    }

    fn of_contract(column: &ContractColumn) -> Self {
        match column.logical_type {
            // The payload is the record's JSON text; DuckDB's JSON type keeps the text as it is.
            LogicalType::Json => Self::Json,
            LogicalType::Text => Self::Text,
            LogicalType::Timestamp => Self::Timestamp,
            LogicalType::Integer => Self::Integer,
        }
    }

    fn from_schema(schema: &Value) -> Result<Self, String> {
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
            _ => return Err("schema_invalid".to_owned()),
        };
        Ok(match kind {
            Some("null" | "array" | "object") | None => Self::Json,
            Some("boolean") => Self::Boolean,
            Some("integer") => Self::Integer,
            Some("number") => {
                let declared = schema.get("format").and_then(Value::as_str) == Some("decimal");
                let precision = schema
                    .get("x-runnel-precision")
                    .and_then(Value::as_u64)
                    .filter(|_| declared);
                let scale = schema
                    .get("x-runnel-scale")
                    .and_then(Value::as_u64)
                    .filter(|_| declared);
                match (precision, scale) {
                    (None, None) => Self::Double,
                    (Some(precision), Some(scale))
                        if (1..=38).contains(&precision) && scale <= precision =>
                    {
                        Self::Decimal {
                            precision: precision as u8,
                            scale: scale as u8,
                        }
                    }
                    _ => return Err("schema_invalid".to_owned()),
                }
            }
            Some("string") => match schema.get("format").and_then(Value::as_str) {
                Some("date") => Self::Date,
                Some("date-time") => Self::Timestamp,
                Some("date-time-local" | "datetime") => Self::LocalTimestamp,
                _ => Self::Text,
            },
            Some(_) => return Err("schema_invalid".to_owned()),
        })
    }
}

/// One column of the output table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Column {
    pub(crate) name: String,
    pub(crate) kind: Kind,
}

impl Column {
    pub(crate) fn definition(&self) -> String {
        format!("{} {}", quote_identifier(&self.name), self.kind.sql())
    }

    /// The value of this column in a staged row: a cast of the record's own JSON text.
    pub(crate) fn stage_expression(&self) -> String {
        let path = format!(
            "$.{}",
            serde_json::to_string(&self.name).expect("a string serializes")
        );
        let path = sql_literal(&path);
        match self.kind {
            Kind::Json => format!(
                "CASE WHEN json_type(json_extract(runnel_stage.data, '{path}')) = 'NULL' THEN NULL ELSE json_extract(runnel_stage.data, '{path}') END"
            ),
            kind => format!(
                "CAST(json_extract_string(runnel_stage.data, '{path}') AS {})",
                kind.sql()
            ),
        }
    }
}

/// The declared columns of a schema document, in property order.
pub(crate) fn declared(schema: &Value) -> Result<Vec<Column>, String> {
    // A schema that declares no properties still has the payload: the whole record.
    let empty = serde_json::Map::new();
    let properties = match schema.get("properties") {
        None => &empty,
        Some(Value::Object(properties)) => properties,
        Some(_) => return Err("schema_invalid".to_owned()),
    };
    let mut columns = Vec::with_capacity(properties.len());
    let mut seen = std::collections::BTreeSet::new();
    for (name, property) in properties {
        if name.is_empty()
            || name.len() > 255
            || runnel_core::output_contract::is_reserved_column(&name.to_lowercase())
            || !seen.insert(name.to_lowercase())
        {
            return Err("schema_invalid".to_owned());
        }
        columns.push(Column {
            name: name.clone(),
            kind: Kind::from_schema(property)?,
        });
    }
    Ok(columns)
}

/// The payload column, then the control columns, in the order of the contract.
pub(crate) fn contract() -> Vec<Column> {
    std::iter::once(&PAYLOAD)
        .chain(CONTROL_COLUMNS.iter())
        .map(|column| Column {
            name: column.name.to_owned(),
            kind: Kind::of_contract(column),
        })
        .collect()
}

/// Every column of the table: declared, payload, control.
pub(crate) fn all(schema: &Value) -> Result<Vec<Column>, String> {
    let mut columns = declared(schema)?;
    columns.extend(contract());
    debug_assert!(columns.iter().any(|column| column.name == PAYLOAD_COLUMN));
    Ok(columns)
}
