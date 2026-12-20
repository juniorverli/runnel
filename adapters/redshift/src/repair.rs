//! Repair on Amazon Redshift: the statements that replace or add the rows of one
//! window of a stream table, and the counts `repair plan` reads from it.
//!
//! Status: experimental. The statements and the way a window is composed are unit-tested in this
//! file, and `tests/runs.rs` drives a repair through the runtime against an in-memory stand-in for the
//! Data API; no repair has run against a Redshift cluster, so no service has checked this SQL. No
//! resume, `abandon` or telemetry test through the binary exists for this destination. `cursor_column` gives the type and unit
//! of the cursor column, so that `replace` refuses a window bound the column cannot hold
//! (`RNL-REPAIR-BOUND-UNREPRESENTABLE`) as the other table destinations do. See
//! `docs/reference/repair.md#support-by-destination-and-operation`.
//!
//! A window is committed by one batch that the Data API runs as one transaction: the control table
//! is locked, the pointer row moves by the window's progress, the rows of the window are replaced
//! or added, and the staging table is emptied. These builders only make the statements; nothing
//! here sends one. Every value that reaches a statement is a name quoted by [`quote_ident`] or a
//! literal built from a number of the destination's own: no text of a record is ever part of a
//! statement except in the staging `INSERT`, which escapes it as every run does.

use chrono::{DateTime, Utc};
use runnel_core::commit::RepairDedup;
use runnel_core::output_contract::{CONTROL_COLUMNS, PAYLOAD_COLUMN};

use crate::columns::{Column, ColumnKind, column_definitions, column_list};
use crate::planner::quote_ident;

/// The column a repair adds to the staging table of a stream: the position of a row in the
/// extraction, so that the row read last wins when a window returns a key twice.
pub(crate) const STAGE_ORDINAL: &str = "runnel_stage_ordinal";
const RANK: &str = "runnel_stage_rank";

/// How many leading columns are the record schema's own: the payload and the control columns of the
/// output contract come last.
fn declared(columns: &[Column]) -> &[Column] {
    &columns[..columns.len().saturating_sub(1 + CONTROL_COLUMNS.len())]
}

/// The declared columns that carry a primary key: each path is one top-level declared column that
/// holds no JSON text, since a JSON text is not a key.
pub(crate) fn key_columns(columns: &[Column], primary_key: &[Vec<String>]) -> Option<Vec<String>> {
    if primary_key.is_empty() {
        return None;
    }
    primary_key
        .iter()
        .map(|path| match path.as_slice() {
            [name] => declared(columns)
                .iter()
                .find(|column| column.name == *name && column.kind != ColumnKind::Json)
                .map(|column| column.name.clone()),
            _ => None,
        })
        .collect()
}

/// The kind of the declared cursor column, when it holds a date or a timestamp.
pub(crate) fn cursor_kind(columns: &[Column], cursor_field: &str) -> Option<ColumnKind> {
    declared(columns)
        .iter()
        .find(|column| column.name == cursor_field)
        .map(|column| column.kind)
        .filter(|kind| {
            matches!(
                kind,
                ColumnKind::Date | ColumnKind::Timestamp | ColumnKind::TimestampTz
            )
        })
}

/// The cursor column as a repair's window bounds meet it: its type, and the smallest step of time it
/// holds. A `DATE` holds whole days; `TIMESTAMP` and `TIMESTAMPTZ` hold microseconds, the precision
/// [`bound`] writes. `None` when the column is not a declared date or timestamp.
pub(crate) fn cursor_column(
    columns: &[Column],
    cursor_field: &str,
) -> Option<runnel_core::destinations::RepairCursorColumn> {
    use runnel_core::destinations::RepairCursorColumn;
    match cursor_kind(columns, cursor_field)? {
        ColumnKind::Date => Some(RepairCursorColumn::new("DATE", 86_400_000_000)),
        ColumnKind::Timestamp => Some(RepairCursorColumn::new("TIMESTAMP", 1)),
        ColumnKind::TimestampTz => Some(RepairCursorColumn::new("TIMESTAMPTZ", 1)),
        _ => None,
    }
}

/// Whether the table's columns can carry a repair of `dedup`; the refusal is a registered code.
pub(crate) fn columns_supported(
    columns: &[Column],
    dedup: RepairDedup,
    cursor_field: &str,
    primary_key: &[Vec<String>],
) -> Result<(), &'static str> {
    if dedup == RepairDedup::Replace {
        return match cursor_kind(columns, cursor_field) {
            Some(_) => Ok(()),
            None => Err("RNL-REPAIR-CURSOR-COLUMN-TYPE"),
        };
    }
    key_columns(columns, primary_key)
        .map(|_| ())
        .ok_or("RNL-REPAIR-KEY-COLUMN")
}

/// A window bound as a literal of the cursor column's type.
pub(crate) fn bound(kind: ColumnKind, at: DateTime<Utc>) -> Result<String, &'static str> {
    match kind {
        ColumnKind::TimestampTz => Ok(format!(
            "CAST('{}+00' AS TIMESTAMPTZ)",
            at.format("%Y-%m-%d %H:%M:%S%.6f")
        )),
        ColumnKind::Timestamp => Ok(format!(
            "CAST('{}' AS TIMESTAMP)",
            at.format("%Y-%m-%d %H:%M:%S%.6f")
        )),
        ColumnKind::Date => Ok(format!("CAST('{}' AS DATE)", at.format("%Y-%m-%d"))),
        _ => Err("repair_cursor_column_unsupported"),
    }
}

/// The definition of a repair's staging table: the columns of the run, then the extraction position.
pub(crate) fn create_stage_sql(stage: &str, columns: &[Column]) -> String {
    format!(
        "CREATE TABLE {stage} ({}, {} BIGINT)",
        column_definitions(columns),
        quote_ident(STAGE_ORDINAL)
    )
}

/// The staging `INSERT` statements of a repair: each row's `VALUES` tuple gets the position of the
/// row in the extraction as its last value. `first` is the position of the first row.
pub(crate) fn staging_inserts(
    stage: &str,
    columns: &[Column],
    rows: &[String],
    first: u64,
) -> Vec<String> {
    let numbered: Vec<String> = rows
        .iter()
        .enumerate()
        .map(|(offset, row)| {
            // A row is `(v1, v2, ...)`: the position joins the tuple before its closing bracket.
            let body = row.strip_suffix(')').unwrap_or(row);
            format!("{body}, {})", first + offset as u64)
        })
        .collect();
    let head = format!(
        "INSERT INTO {stage} ({}, {}) VALUES ",
        column_list(columns),
        quote_ident(STAGE_ORDINAL)
    );
    let mut statements = Vec::new();
    let mut current = String::new();
    for row in &numbered {
        if !current.is_empty() && current.len() + row.len() + 2 > crate::publish::MAX_INSERT_BYTES {
            statements.push(std::mem::take(&mut current));
        }
        if current.is_empty() {
            current.push_str(&head);
        } else {
            current.push_str(", ");
        }
        current.push_str(row);
    }
    if !current.is_empty() {
        statements.push(current);
    }
    statements
}

/// The unqualified, quoted name of a table given its qualified name: the last of its parts.
fn short_name(qualified: &str) -> &str {
    qualified.rsplit('.').next().unwrap_or(qualified)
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

/// The window's staged rows, one per key: the one extracted last.
pub(crate) fn winners_sql(stage: &str, columns: &[Column], keys: &[String]) -> String {
    let list = column_list(columns);
    let partition = keys
        .iter()
        .map(|key| quote_ident(key))
        .collect::<Vec<_>>()
        .join(", ");
    let ordinal = quote_ident(STAGE_ORDINAL);
    let rank = quote_ident(RANK);
    format!(
        "SELECT {list} FROM (SELECT {list}, ROW_NUMBER() OVER (PARTITION BY {partition} ORDER BY {ordinal} DESC) AS {rank} FROM {stage}) AS runnel_ranked WHERE {rank} = 1"
    )
}

/// A repair of `none`: the rows of the table whose cursor lies in `[begin, end)` go, so that the
/// window's staged rows replace them.
pub(crate) fn delete_window_sql(
    target: &str,
    cursor: &str,
    kind: ColumnKind,
    begin: DateTime<Utc>,
    end: DateTime<Utc>,
    fence: &str,
) -> Result<String, &'static str> {
    let cursor = quote_ident(cursor);
    Ok(format!(
        "DELETE FROM {target} WHERE {cursor} >= {} AND {cursor} < {} AND {fence}",
        bound(kind, begin)?,
        bound(kind, end)?
    ))
}

/// A repair of `none`: every staged row of the window is inserted.
pub(crate) fn insert_staged_sql(
    target: &str,
    stage: &str,
    columns: &[Column],
    fence: &str,
) -> String {
    let list = column_list(columns);
    format!("INSERT INTO {target} ({list}) SELECT {list} FROM {stage} WHERE {fence}")
}

/// A repair of `when_changed`: a row of the table whose key the window repeats with another payload
/// goes, so that the staged row takes its place.
pub(crate) fn delete_changed_sql(
    target: &str,
    stage: &str,
    columns: &[Column],
    keys: &[String],
    fence: &str,
) -> String {
    let payload = quote_ident(PAYLOAD_COLUMN);
    let existing = short_name(target);
    format!(
        "DELETE FROM {target} WHERE EXISTS (SELECT 1 FROM ({}) AS runnel_winner WHERE {} AND {existing}.{payload} IS DISTINCT FROM runnel_winner.{payload}) AND {fence}",
        winners_sql(stage, columns, keys),
        same_key(existing, "runnel_winner", keys)
    )
}

/// A repair of `skip_existing` and, after its delete, of `when_changed`: the window's rows whose
/// key the table does not hold are inserted.
pub(crate) fn insert_absent_sql(
    target: &str,
    stage: &str,
    columns: &[Column],
    keys: &[String],
    fence: &str,
) -> String {
    let list = column_list(columns);
    format!(
        "INSERT INTO {target} ({list}) SELECT {list} FROM ({}) AS runnel_winner WHERE NOT EXISTS (SELECT 1 FROM {target} AS runnel_existing WHERE {}) AND {fence}",
        winners_sql(stage, columns, keys),
        same_key("runnel_existing", "runnel_winner", keys)
    )
}

/// The number of rows a window of `dedup` inserts, as the table holds it before the window: the
/// winners whose key the table lacks, and for `when_changed` also those whose row has another
/// payload (the delete removes that row first).
pub(crate) fn count_inserted_sql(
    target: &str,
    stage: &str,
    columns: &[Column],
    keys: &[String],
    dedup: RepairDedup,
) -> String {
    let payload = quote_ident(PAYLOAD_COLUMN);
    let mut same = same_key("runnel_existing", "runnel_winner", keys);
    if dedup == RepairDedup::WhenChanged {
        same.push_str(&format!(
            " AND runnel_existing.{payload} IS NOT DISTINCT FROM runnel_winner.{payload}"
        ));
    }
    format!(
        "SELECT COUNT(*) FROM ({}) AS runnel_winner WHERE NOT EXISTS (SELECT 1 FROM {target} AS runnel_existing WHERE {same})",
        winners_sql(stage, columns, keys)
    )
}

/// The rows of a table by the UTC day of their cursor column inside `[begin, end)`.
pub(crate) fn count_by_day_sql(
    target: &str,
    cursor: &str,
    kind: ColumnKind,
    begin: DateTime<Utc>,
    end: DateTime<Utc>,
) -> Result<String, &'static str> {
    let cursor = quote_ident(cursor);
    let day = match kind {
        ColumnKind::TimestampTz => format!("TO_CHAR({cursor} AT TIME ZONE 'UTC', 'YYYY-MM-DD')"),
        ColumnKind::Timestamp | ColumnKind::Date => format!("TO_CHAR({cursor}, 'YYYY-MM-DD')"),
        _ => return Err("repair_cursor_column_unsupported"),
    };
    Ok(format!(
        "SELECT {day}, COUNT(*) FROM {target} WHERE {cursor} >= {} AND {cursor} < {} GROUP BY 1",
        bound(kind, begin)?,
        bound(kind, end)?
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn columns() -> Vec<Column> {
        crate::columns::project_columns(&serde_json::json!({
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "updated_at": {"type": "string", "format": "date-time"},
                "day": {"type": "string", "format": "date"},
                "note": {"type": "string"},
                "tags": {"type": "array"}
            }
        }))
        .expect("columns")
    }

    fn at(day: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 2, day, 0, 0, 0).unwrap()
    }

    const FENCE: &str = "FENCE";
    const TARGET: &str = "\"s\".\"orders\"";
    const STAGE: &str = "\"s\".\"runnel_stage_x\"";

    fn path(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    }

    #[test]
    fn a_cursor_column_must_be_a_declared_date_or_timestamp() {
        let columns = columns();
        for ok in ["updated_at", "day"] {
            assert_eq!(
                columns_supported(&columns, RepairDedup::Replace, ok, &[]),
                Ok(())
            );
        }
        for refused in ["id", "note", "tags", "_runnel_loaded_at", "missing"] {
            assert_eq!(
                columns_supported(&columns, RepairDedup::Replace, refused, &[]),
                Err("RNL-REPAIR-CURSOR-COLUMN-TYPE"),
                "{refused}"
            );
        }
    }

    #[test]
    fn the_cursor_column_reports_the_unit_its_type_holds() {
        use runnel_core::destinations::RepairCursorColumn;
        let columns = columns();
        assert_eq!(
            cursor_column(&columns, "day"),
            Some(RepairCursorColumn::new("DATE", 86_400_000_000))
        );
        assert_eq!(
            cursor_column(&columns, "updated_at"),
            Some(RepairCursorColumn::new("TIMESTAMPTZ", 1))
        );
        for other in ["id", "note", "tags", "_runnel_loaded_at", "missing"] {
            assert_eq!(cursor_column(&columns, other), None, "{other}");
        }
    }

    #[test]
    fn a_key_is_one_or_more_declared_columns_that_are_not_json_text() {
        let columns = columns();
        for dedup in [RepairDedup::SkipExisting, RepairDedup::WhenChanged] {
            assert_eq!(
                columns_supported(&columns, dedup, "updated_at", &[path(&["id"])]),
                Ok(())
            );
            assert_eq!(
                columns_supported(
                    &columns,
                    dedup,
                    "updated_at",
                    &[path(&["id"]), path(&["day"])]
                ),
                Ok(())
            );
            for refused in [
                vec![],
                vec![path(&["tags"])],
                vec![path(&["a", "b"])],
                vec![path(&["missing"])],
                vec![path(&["_runnel_raw_id"])],
            ] {
                assert_eq!(
                    columns_supported(&columns, dedup, "updated_at", &refused),
                    Err("RNL-REPAIR-KEY-COLUMN"),
                    "{refused:?}"
                );
            }
        }
    }

    #[test]
    fn bounds_are_typed_literals() {
        assert_eq!(
            bound(ColumnKind::TimestampTz, at(3)).unwrap(),
            "CAST('2026-02-03 00:00:00.000000+00' AS TIMESTAMPTZ)"
        );
        assert_eq!(
            bound(ColumnKind::Timestamp, at(3)).unwrap(),
            "CAST('2026-02-03 00:00:00.000000' AS TIMESTAMP)"
        );
        assert_eq!(
            bound(ColumnKind::Date, at(3)).unwrap(),
            "CAST('2026-02-03' AS DATE)"
        );
        assert!(bound(ColumnKind::Text, at(3)).is_err());
    }

    #[test]
    fn the_staging_table_and_its_rows_carry_the_extraction_position() {
        let columns = columns();
        let create = create_stage_sql(STAGE, &columns);
        assert!(
            create.ends_with(", \"runnel_stage_ordinal\" BIGINT)"),
            "{create}"
        );
        let rows = vec!["(1, 'a')".to_owned(), "(2, 'b')".to_owned()];
        let inserts = staging_inserts(STAGE, &columns, &rows, 40);
        assert_eq!(inserts.len(), 1);
        assert!(inserts[0].contains("\"runnel_stage_ordinal\") VALUES (1, 'a', 40), (2, 'b', 41)"));
    }

    #[test]
    fn a_repair_of_replace_deletes_the_window_and_inserts_the_staged_rows() {
        let delete = delete_window_sql(
            TARGET,
            "updated_at",
            ColumnKind::TimestampTz,
            at(3),
            at(4),
            FENCE,
        )
        .unwrap();
        assert_eq!(
            delete,
            format!(
                "DELETE FROM {TARGET} WHERE \"updated_at\" >= {} AND \"updated_at\" < {} AND FENCE",
                bound(ColumnKind::TimestampTz, at(3)).unwrap(),
                bound(ColumnKind::TimestampTz, at(4)).unwrap()
            )
        );
        let insert = insert_staged_sql(TARGET, STAGE, &columns(), FENCE);
        assert!(insert.contains(&format!(" FROM {STAGE} WHERE FENCE")));
        // The staging table's own position column never reaches the target.
        assert!(!insert.contains(STAGE_ORDINAL));
    }

    #[test]
    fn the_winner_of_a_key_is_the_row_extracted_last() {
        let winners = winners_sql(STAGE, &columns(), &["id".to_owned()]);
        assert!(winners.contains("PARTITION BY \"id\" ORDER BY \"runnel_stage_ordinal\" DESC"));
        assert!(winners.ends_with("WHERE \"runnel_stage_rank\" = 1"));
    }

    #[test]
    fn skip_existing_inserts_the_keys_the_table_lacks_and_deletes_nothing() {
        let insert = insert_absent_sql(
            TARGET,
            STAGE,
            &columns(),
            &["id".to_owned(), "day".to_owned()],
            FENCE,
        );
        assert!(insert.contains("WHERE NOT EXISTS (SELECT 1 FROM "));
        assert!(insert.contains(
            "runnel_existing.\"id\" IS NOT DISTINCT FROM runnel_winner.\"id\" AND runnel_existing.\"day\" IS NOT DISTINCT FROM runnel_winner.\"day\""
        ));
        assert!(insert.ends_with("AND FENCE"));
        assert!(!insert.contains("DELETE"));
    }

    #[test]
    fn when_changed_deletes_the_rows_whose_payload_changed_before_the_insert() {
        let delete = delete_changed_sql(TARGET, STAGE, &columns(), &["id".to_owned()], FENCE);
        assert!(delete.starts_with(&format!("DELETE FROM {TARGET} WHERE EXISTS (")));
        assert!(delete.contains("\"orders\".\"id\" IS NOT DISTINCT FROM runnel_winner.\"id\""));
        assert!(delete.contains(
            "\"orders\".\"_runnel_record_json\" IS DISTINCT FROM runnel_winner.\"_runnel_record_json\""
        ));
        assert!(delete.ends_with("AND FENCE"));
    }

    #[test]
    fn the_count_of_inserted_rows_matches_what_each_mode_inserts() {
        let keys = ["id".to_owned()];
        let skip = count_inserted_sql(TARGET, STAGE, &columns(), &keys, RepairDedup::SkipExisting);
        let changed =
            count_inserted_sql(TARGET, STAGE, &columns(), &keys, RepairDedup::WhenChanged);
        assert!(!skip.contains("runnel_existing.\"_runnel_record_json\""));
        assert!(changed.contains(
            "runnel_existing.\"_runnel_record_json\" IS NOT DISTINCT FROM runnel_winner.\"_runnel_record_json\""
        ));
    }

    #[test]
    fn counts_group_by_the_utc_day_of_the_cursor_column() {
        let tz =
            count_by_day_sql(TARGET, "updated_at", ColumnKind::TimestampTz, at(1), at(7)).unwrap();
        assert!(tz.starts_with(
            "SELECT TO_CHAR(\"updated_at\" AT TIME ZONE 'UTC', 'YYYY-MM-DD'), COUNT(*)"
        ));
        let date = count_by_day_sql(TARGET, "day", ColumnKind::Date, at(1), at(7)).unwrap();
        assert!(date.starts_with("SELECT TO_CHAR(\"day\", 'YYYY-MM-DD')"));
        assert!(count_by_day_sql(TARGET, "note", ColumnKind::Text, at(1), at(7)).is_err());
    }

    #[test]
    fn a_window_batch_is_locked_and_fenced_by_the_pointer_row() {
        let swap = ("path/pointer".to_owned(), 7u64, b"next".to_vec());
        let statements = crate::store::publication_with("\"c\"", &swap, &[], |fence| {
            Ok(vec![
                delete_window_sql(
                    TARGET,
                    "updated_at",
                    ColumnKind::TimestampTz,
                    at(3),
                    at(4),
                    fence,
                )
                .unwrap(),
            ])
        })
        .unwrap();
        assert_eq!(statements[0], "LOCK TABLE \"c\"");
        assert!(statements[1].starts_with("UPDATE \"c\" SET"));
        assert!(statements[1].contains("\"generation\" = 7"));
        assert!(statements[2].starts_with("SELECT 1 / COUNT(*)"));
        let delete = statements.last().expect("statements");
        assert!(delete.starts_with("DELETE FROM"));
        assert!(delete.contains("\"generation\" = 8"));
    }
}
