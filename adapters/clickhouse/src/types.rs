//! ClickHouse type mapping, identifier quoting, and schema evolution.

use serde_json::Value;

/// Quote a ClickHouse identifier with backticks, escaping any embedded backtick.
pub fn quote_identifier(identifier: &str) -> String {
    format!("`{}`", identifier.replace('`', "``"))
}

/// Supported ClickHouse column types for Runnel schemas.
/// `LowCardinality` is never chosen automatically.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClickHouseType {
    String,
    Json,
    Int64,
    Float64,
    Decimal(u8, u8),
    Bool,
    Date32,
    DateTime64Utc,
    Nullable(Box<ClickHouseType>),
}

impl ClickHouseType {
    pub fn to_sql(&self) -> String {
        match self {
            Self::String => "String".to_owned(),
            Self::Json => "JSON".to_owned(),
            Self::Int64 => "Int64".to_owned(),
            Self::Float64 => "Float64".to_owned(),
            Self::Decimal(p, s) => format!("Decimal({p}, {s})"),
            Self::Bool => "Bool".to_owned(),
            Self::Date32 => "Date32".to_owned(),
            Self::DateTime64Utc => "DateTime64(6, 'UTC')".to_owned(),
            Self::Nullable(inner) => format!("Nullable({})", inner.to_sql()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClickHouseColumn {
    pub name: String,
    pub ty: ClickHouseType,
}

/// Map a JSON Schema property to a ClickHouse column type.
/// `use_json_type` selects `JSON` for objects/arrays (ClickHouse >= 24.8); otherwise `String`.
pub fn map_json_schema_type(schema: &Value, use_json_type: bool) -> Result<ClickHouseType, String> {
    let mut nullable = false;
    let primary_type = match schema.get("type") {
        Some(Value::String(t)) => t.as_str(),
        Some(Value::Array(arr)) => {
            let mut non_null = Vec::new();
            for item in arr {
                if let Some(s) = item.as_str() {
                    if s == "null" {
                        nullable = true;
                    } else {
                        non_null.push(s);
                    }
                }
            }
            if non_null.len() != 1 {
                return Err("ambiguous_union_type".to_owned());
            }
            non_null[0]
        }
        _ => return Err("missing_type".to_owned()),
    };

    let base = match primary_type {
        "string" => match schema.get("format").and_then(Value::as_str) {
            Some("date-time") => ClickHouseType::DateTime64Utc,
            Some("date") => ClickHouseType::Date32,
            _ => ClickHouseType::String,
        },
        "integer" => ClickHouseType::Int64,
        "number" => {
            if let (Some(p), Some(s)) = (
                schema.get("precision").and_then(Value::as_u64),
                schema.get("scale").and_then(Value::as_u64),
            ) {
                let p = u8::try_from(p).map_err(|_| "invalid_decimal_precision".to_owned())?;
                let s = u8::try_from(s).map_err(|_| "invalid_decimal_scale".to_owned())?;
                if p == 0 || p > 76 || s > p {
                    return Err("invalid_decimal_bounds".to_owned());
                }
                ClickHouseType::Decimal(p, s)
            } else {
                ClickHouseType::Float64
            }
        }
        "boolean" => ClickHouseType::Bool,
        "object" | "array" => {
            if use_json_type {
                ClickHouseType::Json
            } else {
                ClickHouseType::String
            }
        }
        other => return Err(format!("unsupported_type:{other}")),
    };

    Ok(if nullable {
        ClickHouseType::Nullable(Box::new(base))
    } else {
        base
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EvolutionDiff {
    pub add_columns: Vec<ClickHouseColumn>,
}

/// Plan additive schema evolution (`ALTER TABLE ... ADD COLUMN IF NOT EXISTS`).
/// Refuses incompatible type changes on existing columns.
pub fn plan_schema_evolution(
    existing: &[ClickHouseColumn],
    desired: &[ClickHouseColumn],
) -> Result<EvolutionDiff, String> {
    let mut add_columns = Vec::new();
    for col in desired {
        if let Some(prev) = existing.iter().find(|c| c.name == col.name) {
            if prev.ty != col.ty {
                return Err(format!("incompatible_column_type:{}", col.name));
            }
        } else {
            add_columns.push(col.clone());
        }
    }
    Ok(EvolutionDiff { add_columns })
}

pub fn alter_add_columns_sql(database: &str, table: &str, diff: &EvolutionDiff) -> Vec<String> {
    let qualified = format!("{}.{}", quote_identifier(database), quote_identifier(table));
    diff.add_columns
        .iter()
        .map(|col| {
            format!(
                "ALTER TABLE {qualified} ADD COLUMN IF NOT EXISTS {} {}",
                quote_identifier(&col.name),
                col.ty.to_sql()
            )
        })
        .collect()
}
