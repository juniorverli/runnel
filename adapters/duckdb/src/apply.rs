//! Apply the staged rows of one stream to its output table: the typed columns cast from each
//! staged record, then the payload and the control columns of the output contract.
use duckdb::Connection;
use runnel_core::commit::WriteMode;
use runnel_core::mapping::RecordContext;
use runnel_core::output_contract::{Cell, ControlValues, PAYLOAD_COLUMN, RAW_ID_COLUMN, RowInput};
use runnel_core::schema_drift::{Change, DriftClass};
use std::collections::BTreeMap;

use crate::columns::{self, Column};
use crate::{DestinationConfig, duckdb_json_path, quote_identifier, sql_literal};

/// The SQL error code of a failed write: a value a column cannot take is named, nothing else is.
pub(crate) fn write_failure(error: &duckdb::Error) -> String {
    if error.to_string().contains("Conversion Error") {
        "value_invalid".to_owned()
    } else {
        "database_write_failed".to_owned()
    }
}

/// What the control columns hold for every row of a stream's unit but the raw id, which each staged
/// row carries: SQL expressions in the order of the contract.
fn control_expressions(context: &RecordContext) -> Result<Vec<String>, String> {
    let probe = ControlValues::derive(&RowInput {
        context: Some(context),
        stream_index: 0,
        record_index: 0,
        canonical: "{}",
        content_identity: false,
        extracted_at: context.extracted_at,
        changes: &[],
    })
    .map_err(|_| "metadata_invalid".to_owned())?;
    Ok(probe
        .cells()
        .into_iter()
        .map(|(column, cell)| match cell {
            _ if column.name == RAW_ID_COLUMN => "runnel_stage.raw_id".to_owned(),
            Cell::Text(text) => format!("'{}'", sql_literal(&text)),
            Cell::Timestamp(at) => format!(
                "CAST('{}' AS TIMESTAMPTZ)",
                at.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
            ),
            Cell::Integer(Some(number)) => number.to_string(),
            Cell::Integer(None) => "CAST(NULL AS BIGINT)".to_owned(),
            Cell::Json(text) => format!("CAST('{}' AS JSON)", sql_literal(&text)),
        })
        .collect())
}

/// The value of every column of the table, for a staged row, in the order of [`columns::all`].
fn stage_expressions(declared: &[Column], context: &RecordContext) -> Result<Vec<String>, String> {
    let mut expressions: Vec<String> = declared.iter().map(Column::stage_expression).collect();
    expressions.push("CAST(runnel_stage.data AS JSON)".to_owned());
    expressions.extend(control_expressions(context)?);
    Ok(expressions)
}

fn list(columns: &[Column]) -> String {
    columns
        .iter()
        .map(|column| quote_identifier(&column.name))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The name of the unique index that lets a deduplicating run touch only its own keys.
fn key_index_name(config: &DestinationConfig, stream: &str) -> String {
    format!("{}__runnel_key", config.table_name(stream))
}

fn key_index(config: &DestinationConfig, stream: &str) -> String {
    quote_identifier(&key_index_name(config, stream))
}

/// Whether the table of the stream has the unique key index: the plain modes drop it, because
/// they do not keep keys unique.
fn is_key_indexed(
    transaction: &Connection,
    config: &DestinationConfig,
    stream: &str,
) -> Result<bool, String> {
    transaction
        .query_row(
            "SELECT COUNT(*) > 0 FROM duckdb_indexes() WHERE database_name = current_database() AND lower(index_name) = lower(?)",
            duckdb::params![key_index_name(config, stream)],
            |row| row.get(0),
        )
        .map_err(|_| "database_read_failed".to_owned())
}

/// Apply the staged rows of one stream: plain append or overwrite, or the keyed upsert of this
/// run's winners for the deduplicated modes. Shared by the final publication and by checkpoint
/// commits.
#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_stage(
    transaction: &Connection,
    config: &DestinationConfig,
    durable: &str,
    output_table: &str,
    stream: &str,
    index: usize,
    write_mode: WriteMode,
    primary_keys: &BTreeMap<usize, Vec<Vec<String>>>,
    cursor_fields: &BTreeMap<usize, Option<String>>,
    context: &RecordContext,
) -> Result<(), String> {
    let declared = columns::declared(&config.schema)?;
    let all = columns::all(&config.schema)?;
    let names = list(&all);
    let values = stage_expressions(&declared, context)?;
    match write_mode {
        WriteMode::Append | WriteMode::Overwrite => {
            // Rows of the plain modes do not keep keys unique: a deduplicating run's index goes.
            transaction
                .execute_batch(&format!(
                    "DROP INDEX IF EXISTS {durable}.{};",
                    key_index(config, stream)
                ))
                .map_err(|_| "database_write_failed".to_owned())?;
            if write_mode == WriteMode::Overwrite {
                transaction
                    .execute_batch(&format!("DELETE FROM {output_table};"))
                    .map_err(|_| "database_write_failed".to_owned())?;
            }
            transaction
                .execute(
                    &format!(
                        "INSERT INTO {output_table} ({names}) SELECT {} FROM runnel_stage WHERE runnel_stage.stream_index = ?",
                        values.join(", ")
                    ),
                    duckdb::params![index as i64],
                )
                .map_err(|error| write_failure(&error))?;
        }
        WriteMode::AppendDeduped | WriteMode::OverwriteDeduped => {
            let keys = primary_keys
                .get(&index)
                .filter(|keys| !keys.is_empty())
                .ok_or("primary_key_invalid")?;
            // A key is a declared column: the unique index and the conflict target are columns.
            let mut key_columns = Vec::with_capacity(keys.len());
            for key in keys {
                let [name] = key.as_slice() else {
                    return Err("primary_key_schema_mismatch".to_owned());
                };
                let column = declared
                    .iter()
                    .find(|column| &column.name == name)
                    .ok_or("primary_key_schema_mismatch")?;
                key_columns.push(column.clone());
            }
            let cursor = cursor_fields.get(&index).and_then(Option::as_deref);
            let cursor_column = match cursor {
                Some(field) => {
                    runnel_core::dedup::declared_cursor(&config.schema, field)
                        .ok_or("cursor_type_invalid")?;
                    let column = declared
                        .iter()
                        .find(|column| column.name == field)
                        .ok_or("cursor_type_invalid")?;
                    let path = sql_literal(&duckdb_json_path(&[field.to_owned()])?);
                    let invalid: i64 = transaction
                        .query_row(
                            &format!(
                                "SELECT COUNT(*) FROM runnel_stage WHERE stream_index = ? AND json_type(json_extract(data, '{path}')) <> 'NULL' AND TRY_CAST(json_extract_string(data, '{path}') AS {}) IS NULL",
                                column.kind.sql()
                            ),
                            duckdb::params![index as i64],
                            |row| row.get(0),
                        )
                        .map_err(|_| "database_read_failed".to_owned())?;
                    if invalid != 0 {
                        return Err("cursor_value_invalid".to_owned());
                    }
                    Some(column.clone())
                }
                None => None,
            };
            let mut order = runnel_core::dedup::winner_order(cursor_column.is_some(), false)
                .into_iter()
                .map(|criterion| match criterion {
                    runnel_core::dedup::WinnerCriterion::CursorDescendingNullsLast => cursor_column
                        .as_ref()
                        .map(|column| format!("{} DESC NULLS LAST", column.stage_expression()))
                        .ok_or_else(|| "cursor_type_invalid".to_owned()),
                    runnel_core::dedup::WinnerCriterion::CurrentRunFirst => Ok("1 DESC".to_owned()),
                    runnel_core::dedup::WinnerCriterion::ExtractionPositionDescending => {
                        Ok("runnel_stage.row_ordinal DESC".to_owned())
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            order.push("runnel_stage.data DESC".to_owned());
            let partition = key_columns
                .iter()
                .map(Column::stage_expression)
                .collect::<Vec<_>>()
                .join(", ");
            let key_list = list(&key_columns);

            // Rows a plain mode left may repeat a key. A replacing run drops them all, so the
            // index below finds the keys unique; an appending run keeps them and the index
            // refuses them.
            let indexed = is_key_indexed(transaction, config, stream)?;
            if write_mode == WriteMode::OverwriteDeduped && !indexed {
                // The index is built over the rows the transaction can still see, deleted or not,
                // so the table is made again instead of emptied.
                let definitions = all
                    .iter()
                    .map(Column::definition)
                    .collect::<Vec<_>>()
                    .join(", ");
                transaction
                    .execute_batch(&format!(
                        "DROP TABLE {output_table}; CREATE TABLE {output_table} ({definitions});"
                    ))
                    .map_err(|_| "database_write_failed".to_owned())?;
            }
            let selected = all
                .iter()
                .zip(&values)
                .map(|(column, value)| format!("{value} AS {}", quote_identifier(&column.name)))
                .collect::<Vec<_>>()
                .join(", ");
            // The winners of this run alone, one row per key.
            transaction
                .execute_batch("DROP TABLE IF EXISTS temp.main.runnel_dedup_delta;")
                .map_err(|_| "database_write_failed".to_owned())?;
            transaction
                .execute(
                    &format!(
                        "CREATE TEMP TABLE runnel_dedup_delta AS SELECT {names} FROM (SELECT {selected}, ROW_NUMBER() OVER (PARTITION BY {partition} ORDER BY {}) AS winner_rank FROM runnel_stage WHERE runnel_stage.stream_index = ?) WHERE winner_rank = 1",
                        order.join(", ")
                    ),
                    duckdb::params![index as i64],
                )
                .map_err(|error| write_failure(&error))?;
            transaction
                .execute_batch(&format!(
                    "CREATE UNIQUE INDEX IF NOT EXISTS {} ON {output_table} ({key_list});",
                    key_index(config, stream)
                ))
                .map_err(|_| "deduplication_key_conflict".to_owned())?;
            if write_mode == WriteMode::OverwriteDeduped && indexed {
                let same_key = key_columns
                    .iter()
                    .map(|column| {
                        let name = quote_identifier(&column.name);
                        format!("d.{name} IS NOT DISTINCT FROM {output_table}.{name}")
                    })
                    .collect::<Vec<_>>()
                    .join(" AND ");
                transaction
                    .execute_batch(&format!(
                        "DELETE FROM {output_table} WHERE NOT EXISTS (SELECT 1 FROM runnel_dedup_delta d WHERE {same_key});"
                    ))
                    .map_err(|_| "database_write_failed".to_owned())?;
            }
            // A committed row yields only to a delta row whose cursor is not lower: the current
            // run wins ties, and a null cursor loses.
            let takes_over = match (&cursor_column, write_mode) {
                (Some(column), WriteMode::AppendDeduped) => {
                    let name = quote_identifier(&column.name);
                    format!(
                        " WHERE {output_table}.{name} IS NULL OR (excluded.{name} IS NOT NULL AND excluded.{name} >= {output_table}.{name})"
                    )
                }
                _ => String::new(),
            };
            let assignments = all
                .iter()
                .filter(|column| !key_columns.contains(column))
                .map(|column| {
                    let name = quote_identifier(&column.name);
                    format!("{name} = excluded.{name}")
                })
                .collect::<Vec<_>>()
                .join(", ");
            transaction
                .execute_batch(&format!(
                    "INSERT INTO {output_table} ({names}) SELECT {names} FROM runnel_dedup_delta ON CONFLICT ({key_list}) DO UPDATE SET {assignments}{takes_over}; DROP TABLE runnel_dedup_delta;"
                ))
                .map_err(|_| "database_write_failed".to_owned())?;
        }
    }
    Ok(())
}

pub(crate) fn has_column(
    connection: &Connection,
    table: &str,
    column: &str,
) -> Result<bool, String> {
    connection
        .query_row(
            "SELECT COUNT(*) > 0 FROM duckdb_columns() WHERE database_name = current_database() AND schema_name = 'main' AND lower(table_name) = lower(?) AND lower(column_name) = lower(?)",
            duckdb::params![table, column],
            |row| row.get(0),
        )
        .map_err(|_| "database_read_failed".to_owned())
}

/// The columns of the table of a stream, by lower-case name.
pub(crate) fn existing_columns(
    connection: &Connection,
    table: &str,
) -> Result<std::collections::BTreeSet<String>, String> {
    let mut statement = connection
        .prepare("SELECT lower(column_name) FROM duckdb_columns() WHERE database_name = current_database() AND schema_name = 'main' AND lower(table_name) = lower(?)")
        .map_err(|_| "database_read_failed".to_owned())?;
    let names = statement
        .query_map(duckdb::params![table], |row| row.get::<_, String>(0))
        .map_err(|_| "database_read_failed".to_owned())?
        .collect::<Result<_, _>>()
        .map_err(|_| "database_read_failed".to_owned())?;
    Ok(names)
}

/// The column types of the table of a stream, by lower-case column name, as DuckDB spells them.
fn existing_types(
    connection: &Connection,
    table: &str,
) -> Result<std::collections::BTreeMap<String, String>, String> {
    let mut statement = connection
        .prepare("SELECT lower(column_name), data_type FROM duckdb_columns() WHERE database_name = current_database() AND schema_name = 'main' AND lower(table_name) = lower(?)")
        .map_err(|_| "database_read_failed".to_owned())?;
    let types = statement
        .query_map(duckdb::params![table], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(|_| "database_read_failed".to_owned())?
        .collect::<Result<_, _>>()
        .map_err(|_| "database_read_failed".to_owned())?;
    Ok(types)
}

/// The columns a widening the schema drift policy approved (`changes`) must retype: a column
/// the table holds with another type than the schema declares. A pair [`columns::Kind::widens_from`]
/// does not allow is a type conflict, and nothing is changed. A column the table lacks is added
/// with its new type and is not listed.
fn widened_columns<'a>(
    connection: &Connection,
    table: &str,
    all: &'a [Column],
    changes: &[Change],
) -> Result<Vec<&'a Column>, String> {
    let approved: Vec<&Column> = all
        .iter()
        .filter(|column| {
            changes
                .iter()
                .any(|change| change.class == DriftClass::Widening && change.field == column.name)
        })
        .collect();
    if approved.is_empty() {
        return Ok(Vec::new());
    }
    let types = existing_types(connection, table)?;
    let mut retyped = Vec::new();
    for column in approved {
        let Some(found) = types.get(&column.name.to_lowercase()) else {
            continue;
        };
        let found = columns::canonical_type(found);
        if found == columns::canonical_type(&column.kind.sql()) {
            continue;
        }
        if !column.kind.widens_from(&found) {
            return Err("schema_type_conflict".to_owned());
        }
        retyped.push(column);
    }
    Ok(retyped)
}

/// Whether the table holds rows in the layout of an earlier release: one JSON column named `data`
/// and no contract columns. Such a table is refused, never altered.
pub(crate) fn has_legacy_layout(connection: &Connection, table: &str) -> Result<bool, String> {
    Ok(has_column(connection, table, "data")? && !has_column(connection, table, RAW_ID_COLUMN)?)
}

/// Create the output table of a stream, or add the columns it lacks. A column whose type a
/// widening the schema drift policy approved (`changes`) makes wider is changed in place, and
/// DuckDB converts every stored value. No other column is retyped or dropped.
pub(crate) fn ensure_output_table(
    transaction: &Connection,
    durable: &str,
    output_table: &str,
    table: &str,
    config: &DestinationConfig,
    stream: &str,
    changes: &[Change],
) -> Result<(), String> {
    if has_legacy_layout(transaction, table)? {
        return Err("table_layout_outdated".to_owned());
    }
    let all = columns::all(&config.schema)?;
    let definitions = all
        .iter()
        .map(Column::definition)
        .collect::<Vec<_>>()
        .join(", ");
    transaction
        .execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS {output_table} ({definitions});"
        ))
        .map_err(|_| "database_schema_failed".to_owned())?;
    let existing = existing_columns(transaction, table)?;
    let missing: Vec<&Column> = all
        .iter()
        .filter(|column| !existing.contains(&column.name.to_lowercase()))
        .collect();
    let retyped = widened_columns(transaction, table, &all, changes)?;
    if missing.is_empty() && retyped.is_empty() {
        return Ok(());
    }
    // DuckDB refuses any ALTER on a table that has an index. A deduplicating run builds it again.
    transaction
        .execute_batch(&format!(
            "DROP INDEX IF EXISTS {durable}.{};",
            key_index(config, stream)
        ))
        .map_err(|_| "database_schema_failed".to_owned())?;
    for column in retyped {
        let name = quote_identifier(&column.name);
        let kind = column.kind.sql();
        transaction
            .execute_batch(&format!(
                "ALTER TABLE {output_table} ALTER COLUMN {name} SET DATA TYPE {kind} USING CAST({name} AS {kind});"
            ))
            .map_err(|_| "database_schema_failed".to_owned())?;
    }
    for column in missing {
        transaction
            .execute_batch(&format!(
                "ALTER TABLE {output_table} ADD COLUMN {};",
                column.definition()
            ))
            .map_err(|_| "database_schema_failed".to_owned())?;
    }
    Ok(())
}

/// The name of the payload column, for a reader of a table's size.
pub(crate) fn payload_name() -> String {
    quote_identifier(PAYLOAD_COLUMN)
}

/// What one repair window asks of the table.
pub(crate) struct RepairWindowSpec<'a> {
    pub dedup: runnel_core::commit::RepairDedup,
    pub begin: chrono::DateTime<chrono::Utc>,
    pub end: chrono::DateTime<chrono::Utc>,
    pub keys: &'a [Vec<String>],
    pub cursor: Option<&'a str>,
}

/// How many rows the window wrote into the table.
pub(crate) struct RepairApplied {
    pub inserted: u64,
}

/// The bound of a window in the SQL type of the cursor column, as a literal.
fn window_bound(kind: columns::Kind, at: chrono::DateTime<chrono::Utc>) -> Result<String, String> {
    match kind {
        columns::Kind::Timestamp => Ok(format!(
            "CAST('{}' AS TIMESTAMPTZ)",
            at.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
        )),
        columns::Kind::LocalTimestamp => Ok(format!(
            "CAST('{}' AS TIMESTAMP)",
            at.naive_utc().format("%Y-%m-%d %H:%M:%S%.6f")
        )),
        // A date holds midnights: any other bound would cut at another instant than the window's.
        columns::Kind::Date if at.time() == chrono::NaiveTime::MIN => Ok(format!(
            "CAST('{}' AS DATE)",
            at.naive_utc().date().format("%Y-%m-%d")
        )),
        columns::Kind::Date => Err("repair_bound_unrepresentable".to_owned()),
        _ => Err("repair_cursor_column_unsupported".to_owned()),
    }
}

/// A bound of the plan's count: the range's own bound, which a date column counts by its day. A
/// count deletes nothing, so a bound that is not a midnight reads as the day it falls in.
fn count_bound(kind: columns::Kind, at: chrono::DateTime<chrono::Utc>) -> Result<String, String> {
    match kind {
        columns::Kind::Date => Ok(format!(
            "CAST('{}' AS DATE)",
            at.naive_utc().date().format("%Y-%m-%d")
        )),
        _ => window_bound(kind, at),
    }
}

/// The cursor column of `schema` as a repair's window bounds meet it, `None` when it is not a date
/// or a timestamp.
pub(crate) fn repair_cursor_column(
    schema: &serde_json::Value,
    cursor_field: &str,
) -> Option<runnel_core::destinations::RepairCursorColumn> {
    use runnel_core::destinations::RepairCursorColumn;
    let declared = columns::declared(schema).ok()?;
    match declared
        .iter()
        .find(|column| column.name == cursor_field)?
        .kind
    {
        columns::Kind::Date => Some(RepairCursorColumn::new("DATE", 86_400_000_000)),
        columns::Kind::Timestamp => Some(RepairCursorColumn::new("TIMESTAMPTZ", 1)),
        columns::Kind::LocalTimestamp => Some(RepairCursorColumn::new("TIMESTAMP", 1)),
        _ => None,
    }
}

/// The columns of the stream's primary key, which a repair compares by value.
fn repair_key_columns(declared: &[Column], keys: &[Vec<String>]) -> Result<Vec<Column>, String> {
    if keys.is_empty() {
        return Err("primary_key_invalid".to_owned());
    }
    keys.iter()
        .map(|key| {
            let [name] = key.as_slice() else {
                return Err("primary_key_schema_mismatch".to_owned());
            };
            declared
                .iter()
                .find(|column| &column.name == name)
                .cloned()
                .ok_or_else(|| "primary_key_schema_mismatch".to_owned())
        })
        .collect()
}

/// Apply one window's staged rows to the output table inside the transaction that also moves the
/// pointer.
///
/// - `none` replaces the table's rows whose cursor lies in the window with the staged rows.
/// - `skip_existing` adds the staged rows whose key the table does not hold.
/// - `when_changed` replaces the table's rows whose key a staged row repeats with other content,
///   then adds the staged rows whose key the table does not hold.
///
/// A key the window holds twice is written once, from the row read last. The caller has checked
/// that the window staged at least one row.
pub(crate) fn apply_repair_stage(
    transaction: &Connection,
    config: &DestinationConfig,
    output_table: &str,
    index: usize,
    context: &RecordContext,
    spec: &RepairWindowSpec<'_>,
) -> Result<RepairApplied, String> {
    use runnel_core::commit::RepairDedup;
    let declared = columns::declared(&config.schema)?;
    let all = columns::all(&config.schema)?;
    let names = list(&all);
    let values = stage_expressions(&declared, context)?.join(", ");
    let index_param = duckdb::params![index as i64];
    let inserted = match spec.dedup {
        RepairDedup::None => {
            let cursor = spec.cursor.ok_or("repair_cursor_column_unsupported")?;
            let column = declared
                .iter()
                .find(|column| column.name == cursor)
                .ok_or("repair_cursor_column_unsupported")?;
            let name = quote_identifier(&column.name);
            let (begin, end) = (
                window_bound(column.kind, spec.begin)?,
                window_bound(column.kind, spec.end)?,
            );
            transaction
                .execute_batch(&format!(
                    "DELETE FROM {output_table} WHERE {name} >= {begin} AND {name} < {end};"
                ))
                .map_err(|_| "database_write_failed".to_owned())?;
            transaction
                .execute(
                    &format!(
                        "INSERT INTO {output_table} ({names}) SELECT {values} FROM runnel_stage WHERE runnel_stage.stream_index = ?"
                    ),
                    index_param,
                )
                .map_err(|error| write_failure(&error))?
        }
        RepairDedup::SkipExisting | RepairDedup::WhenChanged => {
            let keys = repair_key_columns(&declared, spec.keys)?;
            let partition = keys
                .iter()
                .map(Column::stage_expression)
                .collect::<Vec<_>>()
                .join(", ");
            // The window's rows, one per key, as the table would hold them.
            let winners = format!(
                "(SELECT * FROM (SELECT runnel_stage.*, ROW_NUMBER() OVER (PARTITION BY {partition} ORDER BY runnel_stage.row_ordinal DESC) AS repair_rank FROM runnel_stage WHERE runnel_stage.stream_index = {index}) WHERE repair_rank = 1) AS runnel_stage"
            );
            let same_key = |table: &str| {
                keys.iter()
                    .map(|column| {
                        format!(
                            "{table}.{} IS NOT DISTINCT FROM {}",
                            quote_identifier(&column.name),
                            column.stage_expression()
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(" AND ")
            };
            if spec.dedup == RepairDedup::WhenChanged {
                // Content is the record's payload text, which the staged row and the table keep
                // as the same canonical JSON.
                let payload = quote_identifier(PAYLOAD_COLUMN);
                transaction
                    .execute_batch(&format!(
                        "DELETE FROM {output_table} WHERE EXISTS (SELECT 1 FROM {winners} WHERE {} AND CAST({output_table}.{payload} AS VARCHAR) IS DISTINCT FROM runnel_stage.data);",
                        same_key(output_table)
                    ))
                    .map_err(|_| "database_write_failed".to_owned())?;
            }
            transaction
                .execute(
                    &format!(
                        "INSERT INTO {output_table} ({names}) SELECT {values} FROM {winners} WHERE NOT EXISTS (SELECT 1 FROM {output_table} AS repair_existing WHERE {})",
                        same_key("repair_existing")
                    ),
                    [],
                )
                .map_err(|error| write_failure(&error))?
        }
    };
    Ok(RepairApplied {
        inserted: u64::try_from(inserted).map_err(|_| "database_write_failed".to_owned())?,
    })
}

/// Whether the table's columns can carry a repair of `dedup`: `none` replaces rows by the cursor
/// column, which must hold a date or a timestamp, and the other modes compare the primary key, whose
/// paths must each be a declared column. The refusal is a registered code.
pub(crate) fn repair_columns_supported(
    schema: &serde_json::Value,
    dedup: runnel_core::commit::RepairDedup,
    cursor_field: &str,
    primary_key: &[Vec<String>],
) -> Result<(), &'static str> {
    let declared = columns::declared(schema).map_err(|_| "destination_invalid")?;
    if dedup == runnel_core::commit::RepairDedup::None {
        return match declared.iter().find(|column| column.name == cursor_field) {
            Some(column)
                if matches!(
                    column.kind,
                    columns::Kind::Date | columns::Kind::Timestamp | columns::Kind::LocalTimestamp
                ) =>
            {
                Ok(())
            }
            _ => Err("RNL-REPAIR-CURSOR-COLUMN-TYPE"),
        };
    }
    repair_key_columns(&declared, primary_key)
        .map(|_| ())
        .map_err(|_| "RNL-REPAIR-KEY-COLUMN")
}

/// Rows of the stream's table by the UTC day of its cursor column, for `repair plan`.
pub(crate) fn repair_table_counts(
    connection: &Connection,
    config: &DestinationConfig,
    stream: &str,
    cursor_field: &str,
    from: chrono::DateTime<chrono::Utc>,
    to: chrono::DateTime<chrono::Utc>,
    key_only: bool,
) -> Result<runnel_core::destinations::RepairTableCounts, String> {
    let table = config.table_name(stream);
    let exists: bool = connection
        .query_row(
            "SELECT COUNT(*) > 0 FROM duckdb_tables() WHERE database_name = current_database() AND schema_name = 'main' AND lower(table_name) = lower(?)",
            duckdb::params![table],
            |row| row.get(0),
        )
        .map_err(|_| "database_read_failed".to_owned())?;
    let mut counts = runnel_core::destinations::RepairTableCounts::default();
    if !exists {
        return Ok(counts);
    }
    let declared = columns::declared(&config.schema)?;
    let table = quote_identifier(&table);
    let countable = declared.iter().find(|column| column.name == cursor_field);
    if key_only
        && !countable.is_some_and(|column| {
            matches!(
                column.kind,
                columns::Kind::Timestamp | columns::Kind::LocalTimestamp | columns::Kind::Date
            )
        })
    {
        // A repair that compares keys needs the total only: the cursor column is no way to group by.
        let total: i64 = connection
            .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .map_err(|_| "database_read_failed".to_owned())?;
        counts.total_rows = u64::try_from(total).map_err(|_| "database_read_failed".to_owned())?;
        counts.daily_unavailable = true;
        return Ok(counts);
    }
    let column = countable.ok_or("repair_cursor_column_unsupported")?;
    let name = quote_identifier(&column.name);
    let day = match column.kind {
        columns::Kind::Timestamp => format!("CAST(timezone('UTC', {name}) AS DATE)"),
        columns::Kind::LocalTimestamp | columns::Kind::Date => format!("CAST({name} AS DATE)"),
        _ => return Err("repair_cursor_column_unsupported".to_owned()),
    };
    let (begin, end) = (
        count_bound(column.kind, from)?,
        count_bound(column.kind, to)?,
    );
    let total: i64 = connection
        .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
            row.get(0)
        })
        .map_err(|_| "database_read_failed".to_owned())?;
    counts.total_rows = u64::try_from(total).map_err(|_| "database_read_failed".to_owned())?;
    let mut statement = connection
        .prepare(&format!(
            "SELECT strftime({day}, '%Y-%m-%d'), COUNT(*) FROM {table} WHERE {name} >= {begin} AND {name} < {end} GROUP BY 1"
        ))
        .map_err(|_| "database_read_failed".to_owned())?;
    let rows = statement
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })
        .map_err(|_| "database_read_failed".to_owned())?;
    for row in rows {
        let (day, count) = row.map_err(|_| "database_read_failed".to_owned())?;
        let day = chrono::NaiveDate::parse_from_str(&day, "%Y-%m-%d")
            .map_err(|_| "database_read_failed".to_owned())?;
        counts.days.insert(
            day,
            u64::try_from(count).map_err(|_| "database_read_failed".to_owned())?,
        );
    }
    Ok(counts)
}
