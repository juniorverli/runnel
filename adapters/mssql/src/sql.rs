//! SQL generation over checked and quoted identifiers. Stage column names are fixed
//! because the driver's bulk protocol renders server-returned column metadata as SQL.
use runnel_core::commit::{CommitError, WriteMode};
use runnel_core::output_contract::{CONTROL_COLUMNS, ContractColumn, LogicalType, PAYLOAD};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub(crate) const ORDINAL: &str = "_runnel_ordinal";

pub(crate) fn quote(name: &str) -> Result<String, CommitError> {
    if name.is_empty() || name.contains('\0') || name.encode_utf16().count() > 128 {
        return Err(CommitError::InvalidPreparedOutput);
    }
    Ok(format!("[{}]", name.replace(']', "]]")))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum SqlType {
    Text,
    Json,
    Integer,
    Decimal { precision: u8, scale: u8 },
    Boolean,
    Date,
    NaiveTime,
    ZonedTime,
    Binary,
}

impl SqlType {
    /// The type that stores a contract column. The payload and the meta are JSON text.
    fn of_contract(column: &ContractColumn) -> Self {
        match column.logical_type {
            LogicalType::Text => Self::Text,
            LogicalType::Timestamp => Self::ZonedTime,
            LogicalType::Integer => Self::Integer,
            LogicalType::Json => Self::Json,
        }
    }

    fn from_schema(schema: &Value) -> Result<Self, CommitError> {
        let kind = schema["type"].as_str().or_else(|| {
            let kinds = schema["type"].as_array()?;
            let mut nonnull = kinds
                .iter()
                .filter_map(Value::as_str)
                .filter(|kind| *kind != "null");
            let kind = nonnull.next()?;
            nonnull.next().is_none().then_some(kind)
        });
        Ok(match (kind, schema["format"].as_str()) {
            (Some("integer"), _) => Self::Integer,
            (Some("number"), _) | (Some("string"), Some("decimal")) => {
                let read = |key: &str, default| match schema.get(key) {
                    None => Ok(default),
                    Some(value) => value
                        .as_u64()
                        .and_then(|n| u8::try_from(n).ok())
                        .ok_or(CommitError::InvalidPreparedOutput),
                };
                let precision = read("x-runnel-precision", 38)?;
                let scale = read("x-runnel-scale", 9)?;
                if precision == 0 || precision > 38 || scale > precision {
                    return Err(CommitError::InvalidPreparedOutput);
                }
                Self::Decimal { precision, scale }
            }
            (Some("boolean"), _) => Self::Boolean,
            (Some("string"), Some("date")) => Self::Date,
            (Some("string"), Some("date-time-local" | "datetime")) => Self::NaiveTime,
            (Some("string"), Some("date-time")) => Self::ZonedTime,
            (Some("string"), Some("byte" | "binary")) => Self::Binary,
            (Some("string"), _) if schema["contentEncoding"] == "base64" => Self::Binary,
            (Some("string"), _) => Self::Text,
            _ => Self::Json,
        })
    }

    fn sql(self) -> String {
        match self {
            Self::Text | Self::Json => "nvarchar(max)".into(),
            Self::Integer => "bigint".into(),
            Self::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
            Self::Boolean => "bit".into(),
            Self::Date => "date".into(),
            Self::NaiveTime => "datetime2(6)".into(),
            Self::ZonedTime => "datetimeoffset(6)".into(),
            Self::Binary => "varbinary(max)".into(),
        }
    }

    /// How a key column of this type is compared for exact equality: text by binary collation, so
    /// that `A` and `a` are two keys, and every variable-length type by its length as well, because
    /// SQL Server ignores trailing spaces (and zero bytes) when it compares.
    fn exact(self, column: &str) -> Vec<String> {
        match self {
            Self::Text | Self::Json => vec![
                format!("{column} COLLATE Latin1_General_100_BIN2"),
                format!("DATALENGTH({column})"),
            ],
            Self::Binary => vec![column.to_owned(), format!("DATALENGTH({column})")],
            _ => vec![column.to_owned()],
        }
    }

    /// Whether a column of this type can be a primary key: a scalar with an exact comparison.
    pub(crate) fn is_key(self) -> bool {
        !matches!(self, Self::Json)
    }

    fn project(self, expression: &str) -> String {
        let style = match self {
            Self::Binary => ", 2",
            Self::Date | Self::NaiveTime => ", 126",
            _ => "",
        };
        format!("CONVERT({}, {expression}{style})", self.sql())
    }

    pub(crate) fn encode(self, value: &Value) -> Option<String> {
        match self {
            Self::Json => serde_json::to_string(value).ok(),
            Self::Boolean => value.as_bool().map(|value| i32::from(value).to_string()),
            Self::Integer => value.as_i64().map(|value| value.to_string()),
            Self::Decimal { precision, scale } => {
                let number = match value {
                    Value::Number(number) => number.to_string(),
                    Value::String(number) => number.clone(),
                    _ => return None,
                };
                exact_decimal(&number, precision, scale)
            }
            Self::Binary => {
                use base64::Engine;
                base64::engine::general_purpose::STANDARD
                    .decode(value.as_str()?)
                    .ok()
                    .map(hex::encode)
            }
            Self::Date => chrono::NaiveDate::parse_from_str(value.as_str()?, "%Y-%m-%d")
                .ok()
                .map(|date| date.format("%Y-%m-%d").to_string()),
            Self::NaiveTime => {
                chrono::NaiveDateTime::parse_from_str(value.as_str()?, "%Y-%m-%dT%H:%M:%S%.f")
                    .ok()
                    .map(|date| date.format("%Y-%m-%dT%H:%M:%S%.6f").to_string())
            }
            Self::ZonedTime => chrono::DateTime::parse_from_rfc3339(value.as_str()?)
                .ok()
                .map(|date| date.to_rfc3339_opts(chrono::SecondsFormat::Micros, false)),
            Self::Text => value.as_str().map(str::to_owned),
        }
    }
}

/// Expand a JSON decimal without using floating point or letting SQL Server round it.
fn exact_decimal(value: &str, precision: u8, scale: u8) -> Option<String> {
    let value = value.strip_prefix('+').unwrap_or(value);
    let negative = value.starts_with('-');
    let value = value.strip_prefix('-').unwrap_or(value);
    let (mantissa, exponent) = match value.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i32>().ok()?),
        None => (value, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let significant = digits.trim_start_matches('0');
    if significant.is_empty() {
        return Some("0".into());
    }
    let removed = i32::try_from(digits.len() - significant.len()).ok()?;
    let point = i32::try_from(whole.len())
        .ok()?
        .checked_add(exponent)?
        .checked_sub(removed)?;
    let significant = significant.trim_end_matches('0');
    let decimals = i32::try_from(significant.len())
        .ok()?
        .checked_sub(point)?
        .max(0);
    if point.max(0) > i32::from(precision - scale) || decimals > i32::from(scale) {
        return None;
    }
    let mut output = if negative {
        "-".to_owned()
    } else {
        String::new()
    };
    if point <= 0 {
        output.push_str("0.");
        output.push_str(&"0".repeat(point.unsigned_abs() as usize));
        output.push_str(significant);
    } else {
        let point = point as usize;
        let split = point.min(significant.len());
        output.push_str(&significant[..split]);
        output.push_str(&"0".repeat(point - split));
        if split < significant.len() {
            output.push('.');
            output.push_str(&significant[split..]);
        }
    }
    Some(output)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Column {
    pub(crate) name: String,
    pub(crate) kind: SqlType,
}

/// The declared columns, then the payload and the control columns of the contract in its order.
pub(crate) fn columns(schema: &Value) -> Result<Vec<Column>, CommitError> {
    let mut columns = schema["properties"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(name, schema)| {
            quote(name)?;
            if runnel_core::output_contract::is_reserved_column(&name.to_ascii_lowercase()) {
                return Err(CommitError::InvalidPreparedOutput);
            }
            Ok(Column {
                name: name.clone(),
                kind: SqlType::from_schema(schema)?,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    columns.extend(
        std::iter::once(&PAYLOAD)
            .chain(CONTROL_COLUMNS.iter())
            .map(|column| Column {
                name: column.name.to_owned(),
                kind: SqlType::of_contract(column),
            }),
    );
    Ok(columns)
}

/// Whether `path` names a declared column that can be a primary key: the match of a deduplicating
/// run is over typed columns, so a key is one top-level scalar field.
pub(crate) fn is_key_path(columns: &[Column], path: &[String]) -> bool {
    let [name] = path else {
        return false;
    };
    columns
        .iter()
        .any(|column| &column.name == name && column.kind.is_key())
}

/// The condition of the check every JSON column carries, over the quoted column name. Wrapped in an
/// array so that a JSON scalar passes as well; the two-argument ISJSON that accepts scalars exists
/// from SQL Server 2022 only.
pub(crate) fn json_check(column: &str) -> String {
    format!("ISJSON(N'[' + {column} + N']') = 1")
}

/// The text of an N'...' literal: the quotes doubled.
pub(crate) fn literal(text: &str) -> String {
    text.replace('\'', "''")
}

/// A check constraint of a table, as `sys.check_constraints` holds it.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub(crate) struct CheckConstraint {
    pub(crate) name: String,
    pub(crate) definition: String,
    /// Declared `NOCHECK CONSTRAINT`: not enforced.
    pub(crate) disabled: bool,
    /// Enforced for new rows but not proven for the rows already there.
    pub(crate) untrusted: bool,
}

/// A definition as comparable text: the catalog stores `(isjson(N'['+[c]+N']')=(1))` for what was
/// written `ISJSON(N'[' + [c] + N']') = 1`, so case, blanks and parentheses are set aside.
fn comparable(text: &str) -> String {
    text.chars()
        .filter(|c| !c.is_whitespace() && *c != '(' && *c != ')')
        .flat_map(char::to_lowercase)
        .collect()
}

/// Whether `definition` is the JSON check of the column `column`, the one [`Column::definition`]
/// writes and nothing else.
pub(crate) fn is_json_check(definition: &str, column: &str) -> Result<bool, CommitError> {
    let expected = json_check(&quote(column)?);
    Ok(comparable(definition) == comparable(&expected))
}

/// The check constraints of the table `@P1` that name the column `@P2`, as one JSON text: the ones
/// whose parent is the column, and any other check of the table whose definition holds the name in
/// brackets, which is how the catalog spells a name (a check added to the table, not to a column,
/// may have no parent column).
pub(crate) const CHECKS_OF_COLUMN: &str = concat!(
    "SELECT (SELECT cc.name AS name, cc.definition AS definition, cc.is_disabled AS disabled, ",
    "cc.is_not_trusted AS untrusted FROM sys.check_constraints AS cc ",
    "WHERE cc.parent_object_id = OBJECT_ID(@P1, 'U') AND (",
    "cc.parent_column_id = (SELECT c.column_id FROM sys.columns AS c ",
    "WHERE c.object_id = OBJECT_ID(@P1, 'U') AND c.name = @P2) ",
    "OR CHARINDEX(",
    "N'[' + REPLACE(@P2, N']', N']]') + N']'",
    ", cc.definition) > 0) ORDER BY cc.name FOR JSON PATH) AS j"
);

/// How many things other than a check constraint of the table depend on the column `@P2` of the
/// table `@P1`: computed columns and filtered indexes of the table that name it, and every other
/// object (a view, function, procedure or trigger) the dependency catalog records as reading it.
/// A check or a default constraint is not counted: the first is what [`rename_column`] makes
/// again, the second is attached to the column by its id and follows the rename.
pub(crate) const OTHER_DEPENDENTS_OF_COLUMN: &str = concat!(
    "SELECT ",
    "(SELECT COUNT(*) FROM sys.computed_columns AS k ",
    "WHERE k.object_id = OBJECT_ID(@P1, 'U') AND CHARINDEX(",
    "N'[' + REPLACE(@P2, N']', N']]') + N']'",
    ", k.definition) > 0) ",
    "+ (SELECT COUNT(*) FROM sys.indexes AS i ",
    "WHERE i.object_id = OBJECT_ID(@P1, 'U') AND i.has_filter = 1 AND CHARINDEX(",
    "N'[' + REPLACE(@P2, N']', N']]') + N']'",
    ", i.filter_definition) > 0) ",
    "+ (SELECT COUNT(*) FROM sys.sql_expression_dependencies AS d ",
    "JOIN sys.objects AS o ON o.object_id = d.referencing_id ",
    "WHERE d.referenced_id = OBJECT_ID(@P1, 'U') AND d.referenced_class = 1 AND d.referencing_class = 1 ",
    "AND d.referenced_minor_id = (SELECT c.column_id FROM sys.columns AS c ",
    "WHERE c.object_id = OBJECT_ID(@P1, 'U') AND c.name = @P2) ",
    "AND d.referencing_id <> OBJECT_ID(@P1, 'U') AND o.type NOT IN ('C', 'D'))"
);

/// The statements, in one transaction of the caller, that rename the column `from` of `table` to
/// `to` while it carries the check constraints `checks`: SQL Server refuses to rename a column
/// that an enforced check names (error 15336), so each check is dropped, the column renamed and
/// each check made again under its own name over the new column, with the state it had (a check
/// that was not disabled or untrusted is validated against the rows, as one made with the table).
/// The checks are added through `EXEC`, which binds the new column name when it runs, not when
/// the batch is compiled.
pub(crate) fn rename_column(
    table: &str,
    from: &str,
    to: &str,
    checks: &[CheckConstraint],
) -> Result<String, CommitError> {
    let new = quote(to)?;
    let mut sql = String::new();
    for check in checks {
        sql.push_str(&format!(
            " ALTER TABLE {table} DROP CONSTRAINT {};",
            quote(&check.name)?
        ));
    }
    let old = format!("{table}.{}", quote(from)?);
    sql.push_str(&format!(
        " EXEC sp_rename N'{}', N'{}', N'COLUMN';",
        literal(&old),
        literal(to)
    ));
    for check in checks {
        let name = quote(&check.name)?;
        let enforcement = if check.disabled || check.untrusted {
            "WITH NOCHECK"
        } else {
            "WITH CHECK"
        };
        let mut ddl = format!(
            "ALTER TABLE {table} {enforcement} ADD CONSTRAINT {name} CHECK ({});",
            json_check(&new)
        );
        if check.disabled {
            ddl.push_str(&format!(" ALTER TABLE {table} NOCHECK CONSTRAINT {name};"));
        }
        sql.push_str(&format!(" EXEC(N'{}');", literal(&ddl)));
    }
    Ok(sql)
}

impl Column {
    pub(crate) fn definition(&self) -> Result<String, CommitError> {
        let name = quote(&self.name)?;
        let check = if self.kind == SqlType::Json {
            format!(" CHECK ({})", json_check(&name))
        } else {
            String::new()
        };
        Ok(format!("{name} {} NULL{check}", self.kind.sql()))
    }
}

/// The quoted column names and the common table expression `staged` that decodes the staged rows of
/// one stream into typed columns, with the position of each row as [`ORDINAL`].
fn staged(stage: &str, columns: &[Column]) -> Result<(Vec<String>, String), CommitError> {
    let quoted = columns
        .iter()
        .map(|column| quote(&column.name))
        .collect::<Result<Vec<_>, _>>()?;
    let mut projection = columns
        .iter()
        .zip(&quoted)
        .enumerate()
        .map(|(i, (column, name))| format!("{} AS {name}", column.kind.project(&format!("j.c{i}"))))
        .collect::<Vec<_>>();
    projection.push(format!("s.ordinal AS {ORDINAL}"));
    let fields = (0..columns.len())
        .map(|i| format!("c{i} nvarchar(max) '$.c{i}'"))
        .collect::<Vec<_>>();
    let decode = if fields.is_empty() {
        String::new()
    } else {
        format!(
            " CROSS APPLY OPENJSON(s.fields) WITH ({}) AS j",
            fields.join(", ")
        )
    };
    let cte = format!(
        "WITH staged AS (SELECT {} FROM {stage} AS s{decode})",
        projection.join(", ")
    );
    Ok((quoted, cte))
}

/// Move the staged rows of one stream into its table. `keys` name the declared columns the
/// deduplicating modes match on; the match is over those typed columns, so the table holds no
/// column of its own for it.
pub(crate) fn move_rows(
    table: &str,
    stage: &str,
    columns: &[Column],
    mode: WriteMode,
    cursor: Option<&str>,
    keys: &[String],
) -> Result<String, CommitError> {
    let (quoted, cte) = staged(stage, columns)?;
    let names = quoted.join(", ");
    let clear = if matches!(mode, WriteMode::Overwrite | WriteMode::OverwriteDeduped) {
        format!("DELETE FROM {table} WITH (TABLOCKX) OPTION (MAXDOP 1); ")
    } else {
        String::new()
    };
    if matches!(mode, WriteMode::Append | WriteMode::Overwrite) {
        return Ok(format!(
            "{clear}{cte} INSERT INTO {table} WITH (TABLOCKX) ({names}) SELECT {names} FROM staged OPTION (MAXDOP 1);"
        ));
    }
    let cursor = cursor.map(quote).transpose()?;
    let order = cursor
        .as_ref()
        .map_or_else(String::new, |column| format!("{column} DESC, "));
    let predicate = cursor.as_ref().map_or_else(String::new, |column| {
        format!(" AND (t.{column} IS NULL OR s.{column} >= t.{column})")
    });
    let assignments = quoted
        .iter()
        .map(|name| format!("t.{name} = s.{name}"))
        .collect::<Vec<_>>()
        .join(", ");
    let values = quoted
        .iter()
        .map(|name| format!("s.{name}"))
        .collect::<Vec<_>>()
        .join(", ");
    if keys.is_empty() {
        return Err(CommitError::InvalidPreparedOutput);
    }
    // A key is a declared column. The rows of one key compete in the stage and the winner meets
    // the table row of that key, both by the exact comparison of the column's type.
    let mut partition = Vec::new();
    let mut matched = Vec::new();
    for key in keys {
        let column = columns
            .iter()
            .find(|column| &column.name == key && column.kind.is_key())
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let name = quote(key)?;
        partition.extend(column.kind.exact(&name));
        for (target, staged) in column
            .kind
            .exact(&format!("t.{name}"))
            .into_iter()
            .zip(column.kind.exact(&format!("s.{name}")))
        {
            matched.push(format!("{target} = {staged}"));
        }
    }
    let (partition, matched) = (partition.join(", "), matched.join(" AND "));
    Ok(format!(
        "{clear}{cte}, ranked AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY {partition} ORDER BY {order}{ORDINAL} DESC) AS _runnel_rank
            FROM staged
        )
        MERGE {table} WITH (HOLDLOCK, TABLOCKX) AS t
        USING (SELECT * FROM ranked WHERE _runnel_rank = 1) AS s
        ON {matched}
        WHEN MATCHED{predicate} THEN UPDATE SET {assignments}
        WHEN NOT MATCHED BY TARGET THEN INSERT ({names}) VALUES ({values}) OPTION (MAXDOP 1);"
    ))
}

/// A window bound as a literal of the cursor column's type. Only a date or a timestamp can hold one;
/// the literal is built from a number of the destination's own, never from a value of a document.
pub(crate) fn window_bound(
    kind: SqlType,
    at: chrono::DateTime<chrono::Utc>,
) -> Result<String, CommitError> {
    match kind {
        SqlType::ZonedTime => Ok(format!(
            "CAST('{}' AS datetimeoffset(6))",
            at.to_rfc3339_opts(chrono::SecondsFormat::Micros, false)
        )),
        SqlType::NaiveTime => Ok(format!(
            "CAST('{}' AS datetime2(6))",
            at.naive_utc().format("%Y-%m-%dT%H:%M:%S%.6f")
        )),
        // A date holds midnights: any other bound would cut at another instant than the window's.
        SqlType::Date if at.time() == chrono::NaiveTime::MIN => Ok(format!(
            "CAST('{}' AS date)",
            at.naive_utc().date().format("%Y-%m-%d")
        )),
        _ => Err(CommitError::InvalidPreparedOutput),
    }
}

/// A bound of the plan's count: a date column counts a bound that is not a midnight by the day it
/// falls in, because a count deletes nothing.
fn count_bound(kind: SqlType, at: chrono::DateTime<chrono::Utc>) -> Result<String, CommitError> {
    match kind {
        SqlType::Date => Ok(format!(
            "CAST('{}' AS date)",
            at.naive_utc().date().format("%Y-%m-%d")
        )),
        _ => window_bound(kind, at),
    }
}

/// A repair of `none`: the rows of the table whose cursor lies in `[begin, end)` go, so the
/// window's staged rows replace them.
pub(crate) fn repair_delete_window(
    table: &str,
    cursor: &str,
    kind: SqlType,
    begin: chrono::DateTime<chrono::Utc>,
    end: chrono::DateTime<chrono::Utc>,
) -> Result<String, CommitError> {
    let cursor = quote(cursor)?;
    Ok(format!(
        "DELETE FROM {table} WHERE {cursor} >= {} AND {cursor} < {};",
        window_bound(kind, begin)?,
        window_bound(kind, end)?
    ))
}

/// Every staged row of the stream into the table, then the number of rows written.
pub(crate) fn repair_insert_all(
    table: &str,
    stage: &str,
    columns: &[Column],
) -> Result<String, CommitError> {
    let mut sql = move_rows(table, stage, columns, WriteMode::Append, None, &[])?;
    sql.push_str(" SELECT @@ROWCOUNT;");
    Ok(sql)
}

/// The staged rows ranked by key, the row extracted last first, and the condition that a staged row
/// and a row of the table `t` share every key by the exact comparison of the column's type.
fn repair_ranked(
    stage: &str,
    columns: &[Column],
    keys: &[String],
) -> Result<(Vec<String>, String, String), CommitError> {
    if keys.is_empty() {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let (quoted, cte) = staged(stage, columns)?;
    let mut partition = Vec::new();
    let mut matched = Vec::new();
    for key in keys {
        let column = columns
            .iter()
            .find(|column| &column.name == key && column.kind.is_key())
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let name = quote(key)?;
        partition.extend(column.kind.exact(&name));
        for (target, staged) in column
            .kind
            .exact(&format!("t.{name}"))
            .into_iter()
            .zip(column.kind.exact(&format!("s.{name}")))
        {
            matched.push(format!("{target} = {staged}"));
        }
    }
    let ranked = format!(
        "{cte}, ranked AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY {} ORDER BY {ORDINAL} DESC) AS _runnel_rank FROM staged)",
        partition.join(", ")
    );
    Ok((quoted, ranked, matched.join(" AND ")))
}

/// A repair of `when_changed`: a row of the table whose key the window repeats with another payload
/// goes, so the staged row takes its place.
pub(crate) fn repair_delete_changed(
    table: &str,
    stage: &str,
    columns: &[Column],
    keys: &[String],
) -> Result<String, CommitError> {
    let (_, ranked, matched) = repair_ranked(stage, columns, keys)?;
    let payload = quote(PAYLOAD.name)?;
    Ok(format!(
        "{ranked} DELETE t FROM {table} AS t JOIN (SELECT * FROM ranked WHERE _runnel_rank = 1) AS s ON {matched} WHERE t.{payload} COLLATE Latin1_General_100_BIN2 <> s.{payload} COLLATE Latin1_General_100_BIN2 OPTION (MAXDOP 1);"
    ))
}

/// A repair of `skip_existing` and, after its delete, of `when_changed`: the window's rows whose
/// key the table does not hold are inserted, then the number of rows written.
pub(crate) fn repair_insert_absent(
    table: &str,
    stage: &str,
    columns: &[Column],
    keys: &[String],
) -> Result<String, CommitError> {
    let (quoted, ranked, matched) = repair_ranked(stage, columns, keys)?;
    let names = quoted.join(", ");
    let values = quoted
        .iter()
        .map(|name| format!("s.{name}"))
        .collect::<Vec<_>>()
        .join(", ");
    Ok(format!(
        "{ranked} INSERT INTO {table} WITH (TABLOCKX) ({names}) SELECT {values} FROM ranked AS s WHERE s._runnel_rank = 1 AND NOT EXISTS (SELECT 1 FROM {table} AS t WHERE {matched}) OPTION (MAXDOP 1); SELECT @@ROWCOUNT;"
    ))
}

/// The rows of a table by the UTC day of their cursor column inside `[begin, end)`.
pub(crate) fn repair_count_by_day(
    table: &str,
    cursor: &str,
    kind: SqlType,
    begin: chrono::DateTime<chrono::Utc>,
    end: chrono::DateTime<chrono::Utc>,
) -> Result<String, CommitError> {
    let cursor = quote(cursor)?;
    let day = match kind {
        SqlType::ZonedTime => format!("CAST(SWITCHOFFSET({cursor}, '+00:00') AS date)"),
        SqlType::NaiveTime | SqlType::Date => format!("CAST({cursor} AS date)"),
        _ => return Err(CommitError::InvalidPreparedOutput),
    };
    Ok(format!(
        "SELECT CONVERT(char(10), {day}, 23) AS d, COUNT_BIG(*) AS n FROM {table} WHERE {cursor} >= {} AND {cursor} < {} GROUP BY {day}",
        count_bound(kind, begin)?,
        count_bound(kind, end)?
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn brackets_and_fixed_stage_aliases() {
        let columns = columns(&json!({"properties":{"q]; --":{"type":"boolean"}}})).unwrap();
        assert_eq!(quote("q]; --"), Ok("[q]]; --]".into()));
        let sql = move_rows(
            "[dbo].[x]",
            "[#stage]",
            &columns,
            WriteMode::OverwriteDeduped,
            None,
            &["q]; --".to_owned()],
        )
        .unwrap();
        assert!(sql.starts_with("DELETE FROM [dbo].[x] WITH (TABLOCKX) OPTION (MAXDOP 1)"));
        // One thread per statement: a parallel plan deadlocked with itself on a larger load.
        assert!(sql.trim_end().ends_with("OPTION (MAXDOP 1);"));
        assert!(sql.contains("MERGE [dbo].[x] WITH (HOLDLOCK, TABLOCKX)"));
        assert!(sql.contains("CONVERT(bit, j.c0) AS [q]]; --]"));
    }

    #[test]
    fn exact_decimal_and_temporal_types() {
        assert_eq!(
            exact_decimal("123456789012345678901.123450", 38, 9).as_deref(),
            Some("123456789012345678901.12345")
        );
        assert_eq!(exact_decimal("1e-10", 38, 9), None);
        assert_eq!(exact_decimal("-12e-3", 4, 3).as_deref(), Some("-0.012"));
        assert_eq!(
            SqlType::from_schema(&json!({"type":"string","format":"date-time"}))
                .unwrap()
                .sql(),
            "datetimeoffset(6)"
        );
        assert_eq!(
            SqlType::from_schema(&json!({"type":"object"}))
                .unwrap()
                .sql(),
            "nvarchar(max)"
        );
    }

    fn instant(text: &str) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339(text)
            .unwrap()
            .with_timezone(&chrono::Utc)
    }

    #[test]
    fn repair_statements_replace_a_window_or_compare_keys() {
        let columns = columns(&json!({"properties":{"id":{"type":"integer"},"day":{"type":"string","format":"date"}}})).unwrap();
        let delete = repair_delete_window(
            "[dbo].[t]",
            "day",
            SqlType::Date,
            instant("2026-02-03T00:00:00Z"),
            instant("2026-02-04T00:00:00Z"),
        )
        .unwrap();
        assert_eq!(
            delete,
            "DELETE FROM [dbo].[t] WHERE [day] >= CAST('2026-02-03' AS date) AND [day] < CAST('2026-02-04' AS date);"
        );
        assert!(
            repair_delete_window(
                "[dbo].[t]",
                "id",
                SqlType::Integer,
                instant("2026-02-03T00:00:00Z"),
                instant("2026-02-04T00:00:00Z")
            )
            .is_err()
        );
        let keys = ["id".to_owned()];
        let insert = repair_insert_absent("[dbo].[t]", "[#stage]", &columns, &keys).unwrap();
        assert!(
            insert.contains("ROW_NUMBER() OVER (PARTITION BY [id] ORDER BY _runnel_ordinal DESC)"),
            "{insert}"
        );
        assert!(
            insert.contains("NOT EXISTS (SELECT 1 FROM [dbo].[t] AS t WHERE t.[id] = s.[id])"),
            "{insert}"
        );
        assert!(insert.ends_with("SELECT @@ROWCOUNT;"), "{insert}");
        let changed = repair_delete_changed("[dbo].[t]", "[#stage]", &columns, &keys).unwrap();
        assert!(
            changed.contains("DELETE t FROM [dbo].[t] AS t JOIN"),
            "{changed}"
        );
        assert!(changed.contains("t.[_runnel_record_json] COLLATE Latin1_General_100_BIN2 <> s.[_runnel_record_json] COLLATE Latin1_General_100_BIN2"), "{changed}");
        assert!(repair_ranked_without_keys(&columns));
        let all = repair_insert_all("[dbo].[t]", "[#stage]", &columns).unwrap();
        assert!(all.ends_with("SELECT @@ROWCOUNT;"), "{all}");
        let count = repair_count_by_day(
            "[dbo].[t]",
            "day",
            SqlType::Date,
            instant("2026-02-01T00:00:00Z"),
            instant("2026-02-07T00:00:00Z"),
        )
        .unwrap();
        assert!(
            count.contains("CONVERT(char(10), CAST([day] AS date), 23)"),
            "{count}"
        );
    }

    fn repair_ranked_without_keys(columns: &[Column]) -> bool {
        repair_insert_absent("[dbo].[t]", "[#stage]", columns, &[]).is_err()
    }

    fn check(name: &str, disabled: bool, untrusted: bool) -> CheckConstraint {
        CheckConstraint {
            name: name.to_owned(),
            definition: String::new(),
            disabled,
            untrusted,
        }
    }

    #[test]
    fn the_payload_check_is_recognized_as_the_catalog_spells_it() {
        // What `sys.check_constraints` holds for the check a column definition writes.
        assert!(
            is_json_check(
                "(isjson(N'['+[_runnel_data_json]+N']')=(1))",
                "_runnel_data_json"
            )
            .unwrap()
        );
        // The text the adapter writes is the same check.
        let written = json_check("[_runnel_data_json]");
        assert!(is_json_check(&written, "_runnel_data_json").unwrap());
        // Another column, another condition and a hostile name are not it.
        assert!(!is_json_check(&written, "_runnel_record_json").unwrap());
        assert!(!is_json_check("(len([_runnel_data_json])>(0))", "_runnel_data_json").unwrap());
        assert!(
            !is_json_check(
                "(isjson(N'['+[_runnel_data_json]+N']')=(1) AND [id]>(0))",
                "_runnel_data_json"
            )
            .unwrap()
        );
    }

    #[test]
    fn a_column_definition_and_a_recreated_check_say_the_same() {
        let column = Column {
            name: "_runnel_record_json".to_owned(),
            kind: SqlType::Json,
        };
        assert_eq!(
            column.definition().unwrap(),
            "[_runnel_record_json] nvarchar(max) NULL CHECK (ISJSON(N'[' + [_runnel_record_json] + N']') = 1)"
        );
    }

    #[test]
    fn the_rename_drops_the_check_renames_and_adds_it_back_enforced() {
        let sql = rename_column(
            "[dbo].[runnel_items]",
            "_runnel_data_json",
            "_runnel_record_json",
            &[check("CK__runnel_it__1A2B", false, false)],
        )
        .unwrap();
        let drop = sql
            .find("ALTER TABLE [dbo].[runnel_items] DROP CONSTRAINT [CK__runnel_it__1A2B];")
            .unwrap();
        let rename = sql
            .find("EXEC sp_rename N'[dbo].[runnel_items].[_runnel_data_json]', N'_runnel_record_json', N'COLUMN';")
            .unwrap();
        let add = sql
            .find("EXEC(N'ALTER TABLE [dbo].[runnel_items] WITH CHECK ADD CONSTRAINT [CK__runnel_it__1A2B] CHECK (ISJSON(N''['' + [_runnel_record_json] + N'']'') = 1);');")
            .unwrap();
        assert!(drop < rename && rename < add, "{sql}");
        assert!(!sql.contains("NOCHECK"), "{sql}");
    }

    #[test]
    fn a_check_keeps_the_state_it_had() {
        let untrusted = rename_column("[t]", "a", "b", &[check("c", false, true)]).unwrap();
        assert!(
            untrusted.contains("WITH NOCHECK ADD CONSTRAINT [c]"),
            "{untrusted}"
        );
        assert!(!untrusted.contains("NOCHECK CONSTRAINT"), "{untrusted}");
        let disabled = rename_column("[t]", "a", "b", &[check("c", true, true)]).unwrap();
        assert!(
            disabled.contains("WITH NOCHECK ADD CONSTRAINT [c]"),
            "{disabled}"
        );
        assert!(
            disabled.contains("ALTER TABLE [t] NOCHECK CONSTRAINT [c];"),
            "{disabled}"
        );
    }

    #[test]
    fn a_column_without_a_check_is_only_renamed() {
        let sql = rename_column("[t]", "a", "b", &[]).unwrap();
        assert_eq!(sql, " EXEC sp_rename N'[t].[a]', N'b', N'COLUMN';");
    }

    #[test]
    fn hostile_names_stay_quoted_and_the_literals_double_their_quotes() {
        let sql = rename_column(
            "[s']]x].[t']]y]",
            "a'b",
            "c",
            &[check("k']]z", false, false)],
        )
        .unwrap();
        assert!(sql.contains("DROP CONSTRAINT [k']]]]z];"), "{sql}");
        assert!(
            sql.contains("EXEC sp_rename N'[s'']]x].[t'']]y].[a''b]', N'c', N'COLUMN';"),
            "{sql}"
        );
        assert!(sql.contains("ADD CONSTRAINT [k'']]]]z] CHECK"), "{sql}");
    }
}
