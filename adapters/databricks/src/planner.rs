//! The SQL the Databricks destination runs, as text. A value never enters a statement's text: it
//! goes through a named parameter (`:name`). Every identifier is quoted with backticks, and a
//! backtick inside a name is doubled. Every function here is pure, so its output is unit-tested.

use std::collections::{BTreeMap, BTreeSet};

use base64::Engine;
use runnel_core::commit::WriteMode;
use serde_json::{Value, json};

/// The table property that names the connection and stream a target belongs to.
pub(crate) const OWNER_PROPERTY: &str = "runnel.owner";
/// The staged column that orders the rows of one attempt, so that the last row of a key wins.
pub(crate) const ORDINAL: &str = "_runnel_stage_ordinal";
/// The column the common Parquet writer appends to every row. Destination columns never use it.
pub(crate) const PAYLOAD: &str = runnel_core::output_contract::PAYLOAD_COLUMN;
/// The table property that turns on catalog-managed commits, which the atomic publication needs.
const CATALOG_MANAGED: &str = "'delta.feature.catalogManaged' = 'supported'";
/// The longest statement text the destination submits.
pub(crate) const MAX_STATEMENT_BYTES: usize = 900_000;
/// The most staged files one `COPY INTO` names.
pub(crate) const MAX_FILES_PER_COPY: usize = 1000;
/// The most properties a record schema may declare.
const MAX_COLUMNS: usize = 500;

/// The Delta type of one destination column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// Text: a string, or a JSON value when the nested type is `string`.
    String,
    /// A nested value stored as JSON text (`nested_type: string`).
    Json,
    /// A nested value stored as `VARIANT` (`nested_type: variant`).
    Variant,
    Boolean,
    /// A JSON number without a declared scale. It is a binary double, so it can round.
    Double,
    /// An exact decimal with the given scale, in `DECIMAL(38, scale)`. Integers use scale 0.
    Decimal(u8),
    /// A 64-bit integer: the generation of the output contract.
    Bigint,
    Date,
    Timestamp,
    TimestampNtz,
    Binary,
}

impl Kind {
    /// The SQL type name, as `CREATE TABLE` writes it.
    pub(crate) fn sql(&self) -> String {
        match self {
            Self::String | Self::Json => "STRING".into(),
            Self::Variant => "VARIANT".into(),
            Self::Boolean => "BOOLEAN".into(),
            Self::Double => "DOUBLE".into(),
            Self::Decimal(scale) => format!("DECIMAL(38, {scale})"),
            Self::Bigint => "BIGINT".into(),
            Self::Date => "DATE".into(),
            Self::Timestamp => "TIMESTAMP".into(),
            Self::TimestampNtz => "TIMESTAMP_NTZ".into(),
            Self::Binary => "BINARY".into(),
        }
    }

    /// The Delta type of a property of the record schema. A nested value is `Json` or `Variant`
    /// by `variant`. A number with a `decimal` annotation (`{"scale": n}`, 0 to 38) is exact.
    pub(crate) fn from_schema(definition: &Value, variant: bool) -> Result<Self, &'static str> {
        let scalar = match &definition["type"] {
            Value::String(kind) => Some(kind.as_str()),
            Value::Array(kinds) => {
                let mut types = kinds
                    .iter()
                    .filter_map(Value::as_str)
                    .filter(|kind| *kind != "null");
                let first = types.next();
                if types.next().is_none() { first } else { None }
            }
            _ => None,
        };
        Ok(match scalar {
            Some("integer") => Self::Decimal(0),
            Some("number") => match definition.get("decimal") {
                Some(spec) => {
                    let scale = spec["scale"]
                        .as_u64()
                        .filter(|scale| *scale <= 38)
                        .ok_or("RNL-DATABRICKS-DECIMAL")?;
                    Self::Decimal(u8::try_from(scale).map_err(|_| "RNL-DATABRICKS-DECIMAL")?)
                }
                None => Self::Double,
            },
            Some("boolean") => Self::Boolean,
            Some("string") => match definition["format"].as_str() {
                Some("date") => Self::Date,
                Some("date-time") => Self::Timestamp,
                Some("date-time-ntz") => Self::TimestampNtz,
                Some("binary" | "byte") => Self::Binary,
                _ => Self::String,
            },
            Some("object" | "array") => {
                if variant {
                    Self::Variant
                } else {
                    Self::Json
                }
            }
            Some("null") => Self::String,
            _ => return Err("RNL-DATABRICKS-COLUMN-TYPE"),
        })
    }

    /// The text a staged Parquet cell holds for `value`, or `None` when the value cannot be
    /// stored exactly in this type. Staging is text: the warehouse casts it back on publication.
    pub(crate) fn stage(&self, value: &Value) -> Option<String> {
        match (self, value) {
            (Self::Json | Self::Variant, Value::Array(_) | Value::Object(_)) => {
                Some(value.to_string())
            }
            (Self::String, Value::String(text)) => Some(text.clone()),
            (Self::Decimal(scale), Value::Number(number)) => {
                exact_decimal(&number.to_string(), *scale)
            }
            (Self::Double, Value::Number(number)) => number
                .as_f64()
                .filter(|n| n.is_finite())
                .map(|n| n.to_string()),
            (Self::Boolean, Value::Bool(flag)) => Some(flag.to_string()),
            (Self::Binary, Value::String(text)) => base64::engine::general_purpose::STANDARD
                .decode(text)
                .ok()
                .map(|_| text.clone()),
            (Self::Timestamp, Value::String(text)) => chrono::DateTime::parse_from_rfc3339(text)
                .ok()
                .filter(|time| time.timestamp_subsec_nanos() % 1000 == 0)
                .map(|time| time.to_rfc3339()),
            (Self::TimestampNtz, Value::String(text)) => {
                chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f")
                    .ok()
                    .filter(|time| time.and_utc().timestamp_subsec_nanos() % 1000 == 0)
                    .map(|time| time.format("%Y-%m-%d %H:%M:%S%.f").to_string())
            }
            (Self::Date, Value::String(text)) => {
                chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d")
                    .ok()
                    .map(|date| date.to_string())
            }
            _ => None,
        }
    }

    /// The expression that casts a staged text column (already quoted) to this type.
    fn projection(&self, quoted: &str) -> String {
        match self {
            Self::String | Self::Json => quoted.to_owned(),
            Self::Variant => format!("parse_json({quoted})"),
            Self::Binary => format!("unbase64({quoted})"),
            _ => format!("CAST({quoted} AS {})", self.sql()),
        }
    }
}

/// The text of a JSON number as an exact decimal with `scale` digits after the point, or `None`
/// when the value would need rounding or more than 38 digits.
pub(crate) fn exact_decimal(text: &str, scale: u8) -> Option<String> {
    let (sign, text) = match text.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", text),
    };
    let (mantissa, exponent) = text.split_once(['e', 'E']).unwrap_or((text, "0"));
    let (integer, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{integer}{fraction}");
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return Some("0".into());
    }
    let coefficient = digits.trim_end_matches('0');
    let exponent: i64 = exponent.parse().ok()?;
    let trailing = i64::try_from(digits.len() - coefficient.len()).ok()?;
    let shift = exponent
        .checked_add(trailing)?
        .checked_sub(i64::try_from(fraction.len()).ok()?)?
        .checked_add(i64::from(scale))?;
    let shift = usize::try_from(shift).ok()?;
    if coefficient.len().checked_add(shift)? > 38 {
        return None;
    }
    let scale = usize::from(scale);
    let mut unscaled = format!("{coefficient}{}", "0".repeat(shift));
    if scale == 0 {
        return Some(format!("{sign}{unscaled}"));
    }
    if unscaled.len() <= scale {
        unscaled = format!("{}{unscaled}", "0".repeat(scale + 1 - unscaled.len()));
    }
    unscaled.insert(unscaled.len() - scale, '.');
    Some(format!("{sign}{unscaled}"))
}

/// One destination column of the record schema.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Column {
    pub name: String,
    pub kind: Kind,
    /// Required in the record: a missing or null value of it fails the run.
    pub required: bool,
}

impl Column {
    /// Whether a primary key or a cursor may use this column. Floats, JSON and variants may not.
    pub(crate) fn key_compatible(&self) -> bool {
        !matches!(self.kind, Kind::Json | Kind::Variant | Kind::Double)
    }

    fn definition(&self) -> Result<String, &'static str> {
        Ok(format!("{} {}", quote_ident(&self.name)?, self.kind.sql()))
    }
}

/// The destination columns of a record schema, in its property order.
pub(crate) fn columns(schema: &Value, variant: bool) -> Result<Vec<Column>, &'static str> {
    if schema["type"] != "object" {
        return Err("RNL-DATABRICKS-RECORD-SCHEMA");
    }
    let fields = schema["properties"]
        .as_object()
        .filter(|fields| !fields.is_empty() && fields.len() <= MAX_COLUMNS)
        .ok_or("RNL-DATABRICKS-RECORD-SCHEMA")?;
    let required: BTreeSet<&str> = schema["required"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    let mut seen = BTreeSet::new();
    let mut columns = Vec::with_capacity(fields.len());
    for (name, definition) in fields {
        quote_ident(name)?;
        let lower = name.to_ascii_lowercase();
        if runnel_core::output_contract::is_reserved_column(&lower)
            || lower == ORDINAL
            || !seen.insert(lower)
        {
            return Err("RNL-DATABRICKS-COLUMN-NAME");
        }
        let nullable = definition["type"]
            .as_array()
            .is_some_and(|types| types.iter().any(|kind| kind == "null"));
        columns.push(Column {
            name: name.clone(),
            kind: Kind::from_schema(definition, variant)?,
            required: required.contains(name.as_str()) && !nullable,
        });
    }
    Ok(columns)
}

/// The payload column and the control columns of the output contract, in the order of the contract.
/// They are nullable: a row carries each of them, but the table does not demand it.
pub(crate) fn contract_columns() -> Vec<Column> {
    use runnel_core::output_contract::{
        CONTROL_COLUMNS, LogicalType, PAYLOAD as PAYLOAD_DEFINITION,
    };
    std::iter::once(&PAYLOAD_DEFINITION)
        .chain(CONTROL_COLUMNS.iter())
        .map(|column| Column {
            name: column.name.to_owned(),
            kind: match column.logical_type {
                LogicalType::Text | LogicalType::Json => Kind::String,
                LogicalType::Timestamp => Kind::Timestamp,
                LogicalType::Integer => Kind::Bigint,
            },
            required: false,
        })
        .collect()
}

/// Every column of a target table: the declared ones, then the contract's.
pub(crate) fn table_columns(declared: &[Column]) -> Vec<Column> {
    declared.iter().cloned().chain(contract_columns()).collect()
}

/// A name quoted as one identifier. A backtick inside it is doubled, so it cannot end the name.
pub(crate) fn quote_ident(name: &str) -> Result<String, &'static str> {
    if name.is_empty() || name.len() > 255 || name.chars().any(char::is_control) {
        return Err("RNL-DATABRICKS-IDENTIFIER");
    }
    Ok(format!("`{}`", name.replace('`', "``")))
}

/// Dot-separated quoted identifiers: a three-part table name.
pub(crate) fn qualified(parts: &[&str]) -> Result<String, &'static str> {
    Ok(parts
        .iter()
        .map(|part| quote_ident(part))
        .collect::<Result<Vec<_>, _>>()?
        .join("."))
}

/// A path as a single-quoted SQL literal. Only the characters a staging path uses are allowed, so
/// the literal cannot close early. `.` and `..` segments are refused.
pub(crate) fn path_literal(path: &str) -> Result<String, &'static str> {
    if path.is_empty()
        || !path
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b':' | b'_' | b'.' | b'-'))
        || path.split('/').any(|segment| matches!(segment, "." | ".."))
    {
        return Err("RNL-DATABRICKS-STAGING-PATH");
    }
    Ok(format!("'{path}'"))
}

/// `COPY INTO` one staging table from the named files of one folder: an explicit list, never a
/// pattern. Files of another run are never named, because the names come from this run's receipt.
pub(crate) fn copy_into(stage: &str, folder: &str, files: &[&str]) -> Result<String, &'static str> {
    if files.is_empty()
        || files.len() > MAX_FILES_PER_COPY
        || files
            .iter()
            .any(|file| file.contains('/') || !file.ends_with(".parquet"))
    {
        return Err("RNL-DATABRICKS-STAGING-FILES");
    }
    let from = path_literal(folder)?;
    let names = files
        .iter()
        .map(|file| path_literal(file))
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");
    Ok(format!(
        "COPY INTO {stage} FROM {from} FILEFORMAT = PARQUET FILES = ({names}) COPY_OPTIONS ('mergeSchema' = 'false')"
    ))
}

/// The record schema of the staged Parquet files: every column of the table as a string, the
/// ordinal as an integer. The common writer adds `_runnel_data_json` itself, from the record's
/// own value of it, so the schema does not list it.
pub(crate) fn stage_schema(columns: &[Column]) -> Value {
    let mut properties = serde_json::Map::new();
    for column in columns.iter().filter(|column| column.name != PAYLOAD) {
        properties.insert(column.name.clone(), json!({"type": "string"}));
    }
    properties.insert(ORDINAL.into(), json!({"type": "integer"}));
    json!({"type": "object", "properties": properties, "required": [ORDINAL]})
}

/// The staging table of one stream of one attempt: the table's columns, which include the payload
/// and the control columns, as text. It is disposable.
pub(crate) fn stage_ddl(stage: &str, columns: &[Column]) -> Result<String, &'static str> {
    let mut definitions = Vec::with_capacity(columns.len() + 1);
    for column in columns {
        definitions.push(format!("{} STRING", quote_ident(&column.name)?));
    }
    definitions.push(format!("`{ORDINAL}` BIGINT"));
    Ok(format!(
        "CREATE TABLE {stage} ({}) USING DELTA",
        definitions.join(", ")
    ))
}

/// The target table of one stream. It is created once, and it names its owner in a property.
pub(crate) fn target_ddl(
    target: &str,
    columns: &[Column],
    owner: &str,
    atomic: bool,
) -> Result<String, &'static str> {
    let definitions = columns
        .iter()
        .map(Column::definition)
        .collect::<Result<Vec<_>, _>>()?;
    let mut properties = vec![format!("'{OWNER_PROPERTY}' = {}", path_literal(owner)?)];
    if atomic {
        properties.push(CATALOG_MANAGED.into());
    }
    Ok(format!(
        "CREATE TABLE IF NOT EXISTS {target} ({}) USING DELTA TBLPROPERTIES ({})",
        definitions.join(", "),
        properties.join(", ")
    ))
}

/// The control table of one connection: one row, created with the run key empty and `committed`
/// true. Its owner property names the connection.
pub(crate) fn control_ddl(
    control: &str,
    owner: &str,
    atomic: bool,
) -> Result<String, &'static str> {
    let mut properties = vec![format!("'{OWNER_PROPERTY}' = {}", path_literal(owner)?)];
    if atomic {
        properties.push(CATALOG_MANAGED.into());
    }
    Ok(format!(
        "CREATE TABLE IF NOT EXISTS {control} USING DELTA TBLPROPERTIES ({}) AS SELECT '' AS holder, CAST(0 AS BIGINT) AS version, '' AS run_key, true AS committed",
        properties.join(", ")
    ))
}

/// The `ADD COLUMNS` clauses that bring an existing table to the record schema. A column that
/// exists with another type, or under another case, is a mismatch, and nothing is changed.
pub(crate) fn schema_additions(
    columns: &[Column],
    existing: &BTreeMap<String, String>,
) -> Result<Vec<String>, &'static str> {
    let mut additions = Vec::new();
    for column in columns {
        let sql_type = column.kind.sql();
        match existing
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(&column.name))
        {
            Some((name, before))
                if name.as_str() == column.name && normalized(before) == normalized(&sql_type) => {}
            Some(_) => return Err("RNL-DATABRICKS-SCHEMA-MISMATCH"),
            None => additions.push(format!("{} {sql_type}", quote_ident(&column.name)?)),
        }
    }
    Ok(additions)
}

fn normalized(text: &str) -> String {
    text.chars()
        .filter(|c| !c.is_whitespace())
        .collect::<String>()
        .to_ascii_lowercase()
}

/// The statement that moves one stream's staged rows into its target. Append and overwrite use
/// `INSERT`; the deduplicating modes use `MERGE` on the primary key. Only the last row of a key
/// in the staged rows is kept, by cursor and then by ordinal.
pub(crate) fn publish_sql(
    target: &str,
    stage: &str,
    columns: &[Column],
    mode: WriteMode,
    keys: &[String],
    cursor: Option<&str>,
) -> Result<String, &'static str> {
    let names = columns
        .iter()
        .map(|column| quote_ident(&column.name))
        .collect::<Result<Vec<_>, _>>()?;
    let names_csv = names.join(", ");
    let projections = columns
        .iter()
        .zip(&names)
        .map(|(column, name)| format!("{} AS {name}", column.kind.projection(name)))
        .collect::<Vec<_>>()
        .join(", ");
    if !mode.is_deduplicated() {
        let verb = if mode == WriteMode::Overwrite {
            "INSERT OVERWRITE"
        } else {
            "INSERT INTO"
        };
        return Ok(format!(
            "{verb} {target} ({names_csv}) SELECT {projections} FROM {stage}"
        ));
    }
    if keys.is_empty()
        || keys.iter().any(|key| {
            !columns
                .iter()
                .any(|column| column.name == *key && column.key_compatible())
        })
    {
        return Err("RNL-DATABRICKS-PRIMARY-KEY");
    }
    let key_names = keys
        .iter()
        .map(|key| quote_ident(key))
        .collect::<Result<Vec<_>, _>>()?;
    let order = match cursor {
        Some(cursor) => format!("{} DESC NULLS LAST, ", quote_ident(cursor)?),
        None => String::new(),
    };
    let source = format!(
        "SELECT {names_csv} FROM (SELECT {projections}, `{ORDINAL}` FROM {stage}) staged QUALIFY ROW_NUMBER() OVER (PARTITION BY {} ORDER BY {order}`{ORDINAL}` DESC) = 1",
        key_names.join(", ")
    );
    let on = key_names
        .iter()
        .map(|key| format!("t.{key} = s.{key}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let values = names
        .iter()
        .map(|name| format!("s.{name}"))
        .collect::<Vec<_>>()
        .join(", ");
    let assignments = names
        .iter()
        .map(|name| format!("t.{name} = s.{name}"))
        .collect::<Vec<_>>()
        .join(", ");
    let (guard, delete) = if mode == WriteMode::OverwriteDeduped {
        (String::new(), " WHEN NOT MATCHED BY SOURCE THEN DELETE")
    } else {
        let guard = match cursor {
            Some(cursor) => {
                let cursor = quote_ident(cursor)?;
                format!(" AND (t.{cursor} IS NULL OR s.{cursor} >= t.{cursor})")
            }
            None => String::new(),
        };
        (guard, "")
    };
    Ok(format!(
        "MERGE INTO {target} AS t USING ({source}) AS s ON {on} WHEN MATCHED{guard} THEN UPDATE SET {assignments} WHEN NOT MATCHED THEN INSERT ({names_csv}) VALUES ({values}){delete}"
    ))
}

/// The compare-and-set of the control row. It changes the row only when the holder and the version
/// the caller expects are still there, and the version advances by one. Delta's optimistic
/// concurrency refuses a second commit that read the same version.
pub(crate) fn control_cas(table: &str) -> String {
    format!(
        "MERGE INTO {table} AS t USING (SELECT :expected_holder AS expected_holder, :version AS version, :holder AS holder, :run_key AS run_key, CAST(:committed AS BOOLEAN) AS committed) AS s ON t.holder = s.expected_holder AND t.version = s.version WHEN MATCHED THEN UPDATE SET t.holder = s.holder, t.version = s.version + 1, t.run_key = s.run_key, t.committed = s.committed"
    )
}

/// One multi-statement transaction: the control compare-and-set and every stream's DML. The DML
/// runs only inside the guard, so a stale holder or version commits nothing at all.
pub(crate) fn atomic_sql(table: &str, statements: &[String]) -> String {
    format!(
        "BEGIN ATOMIC\nIF EXISTS (SELECT 1 FROM {table} WHERE holder = :expected_holder AND version = :version) THEN\n{};\n{};\nEND IF;\nEND",
        control_cas(table),
        statements.join(";\n")
    )
}
