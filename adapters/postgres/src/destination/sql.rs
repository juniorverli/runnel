//! The SQL text of the destination. Every identifier that comes from a document, a schema or a
//! stream name goes through [`quote_ident`]; every value goes in as a bind parameter, except
//! integers the destination computed itself. Nothing here runs a statement.
use super::types::{Column, ColumnKind, PAYLOAD_COLUMN, STAGE_ORDINAL_COLUMN};
use runnel_core::output_contract::CONTROL_COLUMNS;

/// The alias of the ranking column the deduplicating statements add and then drop.
const RANK_COLUMN: &str = "_runnel_rank";

/// A PostgreSQL identifier, quoted so that no character of `name` can end it or start a
/// statement: a double quote is doubled and everything else, a semicolon or a space included, is
/// part of the name. The caller has refused NUL and a name over 63 bytes.
pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// `"schema"."table"`.
pub(crate) fn qualified(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_ident(schema), quote_ident(table))
}

/// The session's temporary table of one stream: `pg_temp."runnel_stage_<index>"`.
pub(crate) fn stage_name(index: usize) -> String {
    format!("runnel_stage_{index}")
}

pub(crate) fn stage_qualified(index: usize) -> String {
    format!("pg_temp.{}", quote_ident(&stage_name(index)))
}

/// The contract columns every row carries after the declared columns: `_runnel_data_json`, then the
/// control columns in the order of the contract, each with its SQL type. All are nullable.
fn contract_definitions() -> Vec<(String, String)> {
    let mut parts = vec![(PAYLOAD_COLUMN.to_owned(), ColumnKind::Jsonb.sql())];
    parts.extend(CONTROL_COLUMNS.iter().map(|column| {
        (
            column.name.to_owned(),
            ColumnKind::of_contract(column).sql(),
        )
    }));
    parts
}

/// The column definitions of a stream table or a staging table: the declared columns, the contract
/// columns, and for staging only the position of the row. The columns named in `required` are
/// `NOT NULL` besides those the schema requires.
fn column_definitions(columns: &[Column], required: &[String], staging: bool) -> String {
    let mut parts: Vec<String> = columns
        .iter()
        .map(|column| {
            let not_null = column.not_null || required.contains(&column.name);
            format!(
                "{} {}{}",
                quote_ident(&column.name),
                column.kind.sql(),
                if not_null { " NOT NULL" } else { "" }
            )
        })
        .collect();
    parts.extend(
        contract_definitions()
            .into_iter()
            .map(|(name, kind)| format!("{} {kind}", quote_ident(&name))),
    );
    if staging {
        parts.push(format!(
            "{} bigint NOT NULL",
            quote_ident(STAGE_ORDINAL_COLUMN)
        ));
    }
    parts.join(", ")
}

/// Every column name of a final row, quoted, in the order of the table.
pub(crate) fn column_names(columns: &[Column]) -> Vec<String> {
    let mut names: Vec<String> = columns
        .iter()
        .map(|column| quote_ident(&column.name))
        .collect();
    names.extend(
        contract_definitions()
            .into_iter()
            .map(|(name, _)| quote_ident(&name)),
    );
    names
}

/// The column names of a staged row, in the order the encoder writes them: the final columns,
/// then the position.
fn staged_names(columns: &[Column]) -> Vec<String> {
    let mut names = column_names(columns);
    names.push(quote_ident(STAGE_ORDINAL_COLUMN));
    names
}

/// The select list that moves a staged row into a final table: every final column as it is.
fn select_list(columns: &[Column]) -> String {
    column_names(columns).join(", ")
}

pub(crate) fn create_stage_sql(index: usize, columns: &[Column]) -> String {
    format!(
        "CREATE TEMPORARY TABLE {} ({})",
        quote_ident(&stage_name(index)),
        column_definitions(columns, &[], true)
    )
}

pub(crate) fn drop_stage_sql(index: usize) -> String {
    format!("DROP TABLE IF EXISTS {}", stage_qualified(index))
}

pub(crate) fn copy_stage_sql(index: usize, columns: &[Column]) -> String {
    format!(
        "COPY {} ({}) FROM STDIN",
        stage_qualified(index),
        staged_names(columns).join(", ")
    )
}

pub(crate) fn create_table_sql(target: &str, columns: &[Column], keys: &[String]) -> String {
    format!(
        "CREATE TABLE {target} ({})",
        column_definitions(columns, keys, false)
    )
}

/// The marker a table carries in its comment when the destination created it for a connection.
pub(crate) fn ownership_marker(connection_id: &str) -> String {
    format!("runnel:v1:{connection_id}")
}

/// `COMMENT ON TABLE` takes a literal, not a bind parameter. The marker is built from a
/// connection id that is a validated path segment, and quotes are doubled regardless.
pub(crate) fn comment_sql(target: &str, marker: &str) -> String {
    format!(
        "COMMENT ON TABLE {target} IS '{}'",
        marker.replace('\'', "''")
    )
}

pub(crate) fn add_column_sql(target: &str, column: &Column) -> String {
    format!(
        "ALTER TABLE {target} ADD COLUMN {} {}",
        quote_ident(&column.name),
        column.kind.sql()
    )
}

/// Widen a column: the type changes and every value is cast to it. Only the schema drift policy
/// asks for this, for a change that loses nothing.
pub(crate) fn alter_type_sql(target: &str, column: &str, kind: ColumnKind) -> String {
    format!(
        "ALTER TABLE {target} ALTER COLUMN {} TYPE {} USING {}::{}",
        quote_ident(column),
        kind.sql(),
        quote_ident(column),
        kind.sql()
    )
}

pub(crate) fn drop_not_null_sql(target: &str, column: &str) -> String {
    format!(
        "ALTER TABLE {target} ALTER COLUMN {} DROP NOT NULL",
        quote_ident(column)
    )
}

/// The name of the unique index on a table's key columns. It is derived from the table and the
/// keys so that it stays under PostgreSQL's identifier limit and a changed key makes a new index.
pub(crate) fn key_index_name(table: &str, keys: &[String]) -> String {
    let mut material = table.as_bytes().to_vec();
    for key in keys {
        material.push(0);
        material.extend_from_slice(key.as_bytes());
    }
    format!(
        "runnel_key_{}",
        &runnel_core::digest::sha256_hex(&material)[..24]
    )
}

pub(crate) fn create_key_index_sql(target: &str, table: &str, keys: &[String]) -> String {
    let columns: Vec<String> = keys.iter().map(|key| quote_ident(key)).collect();
    format!(
        "CREATE UNIQUE INDEX IF NOT EXISTS {} ON {target} ({})",
        quote_ident(&key_index_name(table, keys)),
        columns.join(", ")
    )
}

/// One statement: every staged row of a stream into its table (append and overwrite, after the
/// overwrite's delete).
pub(crate) fn insert_staged_sql(target: &str, index: usize, columns: &[Column]) -> String {
    format!(
        "INSERT INTO {target} ({}) SELECT {} FROM {}",
        column_names(columns).join(", "),
        select_list(columns),
        stage_qualified(index)
    )
}

/// The winning staged row of each key: the latest by cursor (null last), then the latest by
/// position in the extraction. The same order the other deduplicating destinations rank by.
fn winners_sql(index: usize, columns: &[Column], keys: &[String], cursor: Option<&str>) -> String {
    let partition: Vec<String> = keys.iter().map(|key| quote_ident(key)).collect();
    let ordinal = quote_ident(STAGE_ORDINAL_COLUMN);
    let order = match cursor {
        Some(cursor) => format!("{} DESC NULLS LAST, {ordinal} DESC", quote_ident(cursor)),
        None => format!("{ordinal} DESC"),
    };
    format!(
        "SELECT {} FROM (SELECT {}, ROW_NUMBER() OVER (PARTITION BY {} ORDER BY {order}) AS {} FROM {}) AS ranked WHERE {} = 1",
        select_list(columns),
        staged_names(columns).join(", "),
        partition.join(", "),
        quote_ident(RANK_COLUMN),
        stage_qualified(index),
        quote_ident(RANK_COLUMN),
    )
}

/// Overwrite with deduplication: the table is emptied first, so the winners insert plainly.
pub(crate) fn insert_winners_sql(
    target: &str,
    index: usize,
    columns: &[Column],
    keys: &[String],
    cursor: Option<&str>,
) -> String {
    format!(
        "INSERT INTO {target} ({}) {}",
        column_names(columns).join(", "),
        winners_sql(index, columns, keys, cursor)
    )
}

/// Append with deduplication: the winners of this run update the committed row of their key, or
/// insert. With a cursor, a committed row yields only to a row whose cursor is not lower (the
/// current run wins a tie) and a null cursor loses; without one the current run always wins.
pub(crate) fn upsert_winners_sql(
    target: &str,
    index: usize,
    columns: &[Column],
    keys: &[String],
    cursor: Option<&str>,
) -> String {
    let key_list: Vec<String> = keys.iter().map(|key| quote_ident(key)).collect();
    let names = column_names(columns);
    let assignments: Vec<String> = names
        .iter()
        .filter(|name| !key_list.contains(name))
        .map(|name| format!("{name} = EXCLUDED.{name}"))
        .collect();
    let takes_over = match cursor {
        Some(cursor) => {
            let cursor = quote_ident(cursor);
            format!(
                " WHERE runnel_target.{cursor} IS NULL OR (EXCLUDED.{cursor} IS NOT NULL AND EXCLUDED.{cursor} >= runnel_target.{cursor})"
            )
        }
        None => String::new(),
    };
    format!(
        "INSERT INTO {target} AS runnel_target ({}) {} ON CONFLICT ({}) DO UPDATE SET {}{takes_over}",
        names.join(", "),
        winners_sql(index, columns, keys, cursor),
        key_list.join(", "),
        assignments.join(", ")
    )
}

/// A window bound as a literal of the cursor column's type. Only a date or a timestamp can hold
/// one; the literal is built from a number of the destination's own, never from a value of a
/// document.
pub(crate) fn window_bound(
    kind: ColumnKind,
    at: chrono::DateTime<chrono::Utc>,
) -> Result<String, &'static str> {
    match kind {
        ColumnKind::TimestampTz => Ok(format!(
            "CAST('{}' AS timestamp with time zone)",
            at.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
        )),
        ColumnKind::Timestamp => Ok(format!(
            "CAST('{}' AS timestamp without time zone)",
            at.naive_utc().format("%Y-%m-%d %H:%M:%S%.6f")
        )),
        // A date holds midnights: any other bound would cut at another instant than the window's.
        ColumnKind::Date if at.time() == chrono::NaiveTime::MIN => Ok(format!(
            "CAST('{}' AS date)",
            at.naive_utc().date().format("%Y-%m-%d")
        )),
        ColumnKind::Date => Err("repair_bound_unrepresentable"),
        _ => Err("repair_cursor_column_unsupported"),
    }
}

/// A bound of the plan's count: a date column counts a bound that is not a midnight by the day it
/// falls in, because a count deletes nothing.
fn count_bound(
    kind: ColumnKind,
    at: chrono::DateTime<chrono::Utc>,
) -> Result<String, &'static str> {
    match kind {
        ColumnKind::Date => Ok(format!(
            "CAST('{}' AS date)",
            at.naive_utc().date().format("%Y-%m-%d")
        )),
        _ => window_bound(kind, at),
    }
}

/// A repair of `none`: the rows of the table whose cursor lies in `[begin, end)` go, so the
/// window's staged rows replace them.
pub(crate) fn repair_delete_window_sql(
    target: &str,
    cursor: &str,
    kind: ColumnKind,
    begin: chrono::DateTime<chrono::Utc>,
    end: chrono::DateTime<chrono::Utc>,
) -> Result<String, &'static str> {
    let cursor = quote_ident(cursor);
    Ok(format!(
        "DELETE FROM {target} WHERE {cursor} >= {} AND {cursor} < {}",
        window_bound(kind, begin)?,
        window_bound(kind, end)?
    ))
}

/// The window's staged rows, one per key: the one extracted last.
fn repair_winners_sql(index: usize, columns: &[Column], keys: &[String]) -> String {
    winners_sql(index, columns, keys, None)
}

fn same_key(left: &str, right: &str, keys: &[String]) -> String {
    keys.iter()
        .map(|key| {
            let key = quote_ident(key);
            format!("{left}.{key} IS NOT DISTINCT FROM {right}.{key}")
        })
        .collect::<Vec<_>>()
        .join(" AND ")
}

/// A repair of `when_changed`: a row of the table whose key the window repeats with another payload
/// goes, so the staged row takes its place. The payloads compare as `jsonb`, which ignores the
/// order of members and the spacing.
pub(crate) fn repair_delete_changed_sql(
    target: &str,
    index: usize,
    columns: &[Column],
    keys: &[String],
) -> String {
    let payload = quote_ident(PAYLOAD_COLUMN);
    format!(
        "DELETE FROM {target} AS runnel_existing USING ({}) AS runnel_winner WHERE {} AND runnel_existing.{payload} IS DISTINCT FROM runnel_winner.{payload}",
        repair_winners_sql(index, columns, keys),
        same_key("runnel_existing", "runnel_winner", keys)
    )
}

/// A repair of `skip_existing` and, after its delete, of `when_changed`: the window's rows whose
/// key the table does not hold are inserted.
pub(crate) fn repair_insert_absent_sql(
    target: &str,
    index: usize,
    columns: &[Column],
    keys: &[String],
) -> String {
    format!(
        "INSERT INTO {target} ({}) SELECT {} FROM ({}) AS runnel_winner WHERE NOT EXISTS (SELECT 1 FROM {target} AS runnel_existing WHERE {})",
        column_names(columns).join(", "),
        select_list(columns),
        repair_winners_sql(index, columns, keys),
        same_key("runnel_existing", "runnel_winner", keys)
    )
}

/// The rows of a table by the UTC day of their cursor column inside `[begin, end)`.
pub(crate) fn repair_count_by_day_sql(
    target: &str,
    cursor: &str,
    kind: ColumnKind,
    begin: chrono::DateTime<chrono::Utc>,
    end: chrono::DateTime<chrono::Utc>,
) -> Result<String, &'static str> {
    let cursor = quote_ident(cursor);
    let day = match kind {
        ColumnKind::TimestampTz => format!("({cursor} AT TIME ZONE 'UTC')::date"),
        ColumnKind::Timestamp | ColumnKind::Date => format!("{cursor}::date"),
        _ => return Err("repair_cursor_column_unsupported"),
    };
    Ok(format!(
        "SELECT to_char({day}, 'YYYY-MM-DD'), COUNT(*)::bigint FROM {target} WHERE {cursor} >= {} AND {cursor} < {} GROUP BY 1",
        count_bound(kind, begin)?,
        count_bound(kind, end)?
    ))
}

#[cfg(test)]
#[path = "../../tests/unit/destination/sql_tests.rs"]
mod tests;
