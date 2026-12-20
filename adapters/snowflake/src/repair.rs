//! Repair on Snowflake: the statements that replace or add the rows of one window of
//! a stream table, and the counts `repair plan` reads from it.
//!
//! Status: experimental. The statements and the way a window is composed are unit-tested in this
//! file, and `tests/integration.rs` drives a repair through the runtime against an in-memory stand-in
//! for the SQL API; no repair has run against a Snowflake account, so no service has checked this SQL.
//! No resume, `abandon` or telemetry test through the binary exists for this destination. `cursor_column` gives the type and unit
//! of the cursor column, so that `replace` refuses a window bound the column cannot hold
//! (`RNL-REPAIR-BOUND-UNREPRESENTABLE`) as the other table destinations do. See
//! `docs/reference/repair.md#support-by-destination-and-operation`.
//!
//! A window is committed by one multi-statement transaction: the pointer row moves by the window's
//! progress, the rows of the window are replaced or added, and the staging table is emptied. These
//! builders only make the statements; nothing here sends one. Every value that reaches a statement
//! is a name checked by [`quote_ident`] or a literal built from a number of the destination's own:
//! no text of a record is ever part of a statement.

use chrono::{DateTime, Utc};
use runnel_core::commit::RepairDedup;
use runnel_core::output_contract::PAYLOAD_COLUMN;

use crate::columns::{Column, Kind, Origin};
use crate::planner::quote_ident;

/// The column a repair adds to the staging table of a stream: the position of a row in the
/// extraction, so that the row read last wins when a window returns a key twice.
pub(crate) const STAGE_ORDINAL: &str = "runnel_stage_ordinal";
const RANK: &str = "runnel_stage_rank";

/// The declared columns that carry a primary key: each path is one top-level declared column that
/// is not semi-structured, since a semi-structured value is not a key.
pub(crate) fn key_columns(columns: &[Column], primary_key: &[Vec<String>]) -> Option<Vec<String>> {
    if primary_key.is_empty() {
        return None;
    }
    primary_key
        .iter()
        .map(|path| match path.as_slice() {
            [name] => columns
                .iter()
                .find(|column| {
                    column.origin == Origin::Declared
                        && column.name == *name
                        && column.kind != Kind::Json
                })
                .map(|column| column.name.clone()),
            _ => None,
        })
        .collect()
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

/// The kind of the declared cursor column, when it holds a date or a timestamp.
pub(crate) fn cursor_kind(columns: &[Column], cursor_field: &str) -> Option<Kind> {
    columns
        .iter()
        .find(|column| column.origin == Origin::Declared && column.name == cursor_field)
        .map(|column| column.kind)
        .filter(|kind| matches!(kind, Kind::Date | Kind::Timestamp | Kind::LocalTimestamp))
}

/// The cursor column as a repair's window bounds meet it: its type, and the smallest step of time it
/// holds. A `DATE` holds whole days; `TIMESTAMP_TZ` and `TIMESTAMP_NTZ` hold the microseconds that
/// [`bound`] writes. `None` when the column is not a declared date or timestamp.
pub(crate) fn cursor_column(
    columns: &[Column],
    cursor_field: &str,
) -> Option<runnel_core::destinations::RepairCursorColumn> {
    use runnel_core::destinations::RepairCursorColumn;
    match cursor_kind(columns, cursor_field)? {
        Kind::Date => Some(RepairCursorColumn::new("DATE", 86_400_000_000)),
        Kind::Timestamp => Some(RepairCursorColumn::new("TIMESTAMP_TZ", 1)),
        Kind::LocalTimestamp => Some(RepairCursorColumn::new("TIMESTAMP_NTZ", 1)),
        _ => None,
    }
}

/// A window bound as a literal of the cursor column's type, built with an explicit format so that
/// no session setting decides how it is read.
pub(crate) fn bound(kind: Kind, at: DateTime<Utc>) -> Result<String, &'static str> {
    match kind {
        Kind::Timestamp => Ok(format!(
            "TO_TIMESTAMP_TZ('{} +00:00', 'YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM')",
            at.format("%Y-%m-%d %H:%M:%S%.6f")
        )),
        Kind::LocalTimestamp => Ok(format!(
            "TO_TIMESTAMP_NTZ('{}', 'YYYY-MM-DD HH24:MI:SS.FF6')",
            at.format("%Y-%m-%d %H:%M:%S%.6f")
        )),
        Kind::Date => Ok(format!(
            "TO_DATE('{}', 'YYYY-MM-DD')",
            at.format("%Y-%m-%d")
        )),
        _ => Err("repair_cursor_column_unsupported"),
    }
}

fn names(columns: &[Column]) -> Result<Vec<String>, &'static str> {
    columns
        .iter()
        .map(|column| quote_ident(&column.name).map_err(|_| "destination_invalid"))
        .collect()
}

/// The unqualified, quoted name of a table given its qualified name: the last of its parts.
fn short_name(qualified: &str) -> &str {
    qualified.rsplit('.').next().unwrap_or(qualified)
}

fn same_key(left: &str, right: &str, keys: &[String]) -> Result<String, &'static str> {
    keys.iter()
        .map(|key| {
            let key = quote_ident(key).map_err(|_| "destination_invalid")?;
            Ok(format!("{left}.{key} IS NOT DISTINCT FROM {right}.{key}"))
        })
        .collect::<Result<Vec<_>, &'static str>>()
        .map(|parts| parts.join(" AND "))
}

/// The window's staged rows, one per key: the one extracted last.
pub(crate) fn winners_sql(
    stage: &str,
    columns: &[Column],
    keys: &[String],
) -> Result<String, &'static str> {
    let list = names(columns)?.join(", ");
    let partition = keys
        .iter()
        .map(|key| quote_ident(key).map_err(|_| "destination_invalid"))
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");
    let ordinal = quote_ident(STAGE_ORDINAL).map_err(|_| "destination_invalid")?;
    let rank = quote_ident(RANK).map_err(|_| "destination_invalid")?;
    Ok(format!(
        "SELECT {list} FROM (SELECT {list}, ROW_NUMBER() OVER (PARTITION BY {partition} ORDER BY {ordinal} DESC) AS {rank} FROM {stage}) WHERE {rank} = 1"
    ))
}

/// A repair of `none`: the rows of the table whose cursor lies in `[begin, end)` go, so that the
/// window's staged rows replace them.
pub(crate) fn delete_window_sql(
    target: &str,
    cursor: &str,
    kind: Kind,
    begin: DateTime<Utc>,
    end: DateTime<Utc>,
    fence: &str,
) -> Result<String, &'static str> {
    let cursor = quote_ident(cursor).map_err(|_| "destination_invalid")?;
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
) -> Result<String, &'static str> {
    let list = names(columns)?.join(", ");
    Ok(format!(
        "INSERT INTO {target} ({list}) SELECT {list} FROM {stage} WHERE {fence}"
    ))
}

/// A repair of `when_changed`: a row of the table whose key the window repeats with another payload
/// goes, so that the staged row takes its place.
pub(crate) fn delete_changed_sql(
    target: &str,
    stage: &str,
    columns: &[Column],
    keys: &[String],
    fence: &str,
) -> Result<String, &'static str> {
    let payload = quote_ident(PAYLOAD_COLUMN).map_err(|_| "destination_invalid")?;
    let existing = short_name(target);
    Ok(format!(
        "DELETE FROM {target} USING ({}) AS runnel_winner WHERE {} AND {existing}.{payload} IS DISTINCT FROM runnel_winner.{payload} AND {fence}",
        winners_sql(stage, columns, keys)?,
        same_key(existing, "runnel_winner", keys)?
    ))
}

/// A repair of `skip_existing` and, after its delete, of `when_changed`: the window's rows whose
/// key the table does not hold are inserted.
pub(crate) fn insert_absent_sql(
    target: &str,
    stage: &str,
    columns: &[Column],
    keys: &[String],
    fence: &str,
) -> Result<String, &'static str> {
    let list = names(columns)?.join(", ");
    Ok(format!(
        "INSERT INTO {target} ({list}) SELECT {list} FROM ({}) AS runnel_winner WHERE NOT EXISTS (SELECT 1 FROM {target} AS runnel_existing WHERE {}) AND {fence}",
        winners_sql(stage, columns, keys)?,
        same_key("runnel_existing", "runnel_winner", keys)?
    ))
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
) -> Result<String, &'static str> {
    let payload = quote_ident(PAYLOAD_COLUMN).map_err(|_| "destination_invalid")?;
    let mut same = same_key("runnel_existing", "runnel_winner", keys)?;
    if dedup == RepairDedup::WhenChanged {
        same.push_str(&format!(
            " AND runnel_existing.{payload} IS NOT DISTINCT FROM runnel_winner.{payload}"
        ));
    }
    Ok(format!(
        "SELECT COUNT(*) FROM ({}) AS runnel_winner WHERE NOT EXISTS (SELECT 1 FROM {target} AS runnel_existing WHERE {same})",
        winners_sql(stage, columns, keys)?
    ))
}

/// The rows of a table by the UTC day of their cursor column inside `[begin, end)`.
pub(crate) fn count_by_day_sql(
    target: &str,
    cursor: &str,
    kind: Kind,
    begin: DateTime<Utc>,
    end: DateTime<Utc>,
) -> Result<String, &'static str> {
    let cursor = quote_ident(cursor).map_err(|_| "destination_invalid")?;
    let day = match kind {
        Kind::Timestamp => format!("TO_DATE(CONVERT_TIMEZONE('UTC', {cursor}))"),
        Kind::LocalTimestamp | Kind::Date => format!("TO_DATE({cursor})"),
        _ => return Err("repair_cursor_column_unsupported"),
    };
    Ok(format!(
        "SELECT TO_VARCHAR({day}, 'YYYY-MM-DD'), COUNT(*) FROM {target} WHERE {cursor} >= {} AND {cursor} < {} GROUP BY 1",
        bound(kind, begin)?,
        bound(kind, end)?
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn columns() -> Vec<Column> {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "updated_at": {"type": "string", "format": "date-time"},
                "day": {"type": "string", "format": "date"},
                "note": {"type": "string"},
                "tags": {"type": "array"}
            }
        });
        crate::columns::columns(&schema).expect("columns")
    }

    fn at(day: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 2, day, 0, 0, 0).unwrap()
    }

    const FENCE: &str = "FENCE";
    const TARGET: &str = "\"DB\".\"S\".\"orders\"";
    const STAGE: &str = "\"DB\".\"S\".\"runnel_stage_x\"";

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
            Some(RepairCursorColumn::new("TIMESTAMP_TZ", 1))
        );
        for other in ["id", "note", "tags", "_runnel_loaded_at", "missing"] {
            assert_eq!(cursor_column(&columns, other), None, "{other}");
        }
    }

    #[test]
    fn a_key_is_one_or_more_declared_columns_that_are_not_semi_structured() {
        let columns = columns();
        let path = |names: &[&str]| names.iter().map(|n| (*n).to_owned()).collect::<Vec<_>>();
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
    fn bounds_are_literals_with_an_explicit_format() {
        assert_eq!(
            bound(Kind::Timestamp, at(3)).unwrap(),
            "TO_TIMESTAMP_TZ('2026-02-03 00:00:00.000000 +00:00', 'YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM')"
        );
        assert_eq!(
            bound(Kind::LocalTimestamp, at(3)).unwrap(),
            "TO_TIMESTAMP_NTZ('2026-02-03 00:00:00.000000', 'YYYY-MM-DD HH24:MI:SS.FF6')"
        );
        assert_eq!(
            bound(Kind::Date, at(3)).unwrap(),
            "TO_DATE('2026-02-03', 'YYYY-MM-DD')"
        );
        assert!(bound(Kind::Text, at(3)).is_err());
    }

    #[test]
    fn a_repair_of_replace_deletes_the_window_and_inserts_the_staged_rows() {
        let delete =
            delete_window_sql(TARGET, "updated_at", Kind::Timestamp, at(3), at(4), FENCE).unwrap();
        assert_eq!(
            delete,
            format!(
                "DELETE FROM {TARGET} WHERE \"updated_at\" >= {} AND \"updated_at\" < {} AND FENCE",
                bound(Kind::Timestamp, at(3)).unwrap(),
                bound(Kind::Timestamp, at(4)).unwrap()
            )
        );
        let insert = insert_staged_sql(TARGET, STAGE, &columns(), FENCE).unwrap();
        assert!(insert.starts_with(&format!("INSERT INTO {TARGET} (\"day\", ")));
        assert!(insert.contains(&format!(" FROM {STAGE} WHERE FENCE")));
        // The staging table's own ordinal column never reaches the target.
        assert!(!insert.contains(STAGE_ORDINAL));
    }

    #[test]
    fn the_winner_of_a_key_is_the_row_extracted_last() {
        let winners = winners_sql(STAGE, &columns(), &["id".to_owned()]).unwrap();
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
        )
        .unwrap();
        assert!(insert.contains("WHERE NOT EXISTS (SELECT 1 FROM "));
        assert!(insert.contains(
            "runnel_existing.\"id\" IS NOT DISTINCT FROM runnel_winner.\"id\" AND runnel_existing.\"day\" IS NOT DISTINCT FROM runnel_winner.\"day\""
        ));
        assert!(insert.ends_with("AND FENCE"));
        assert!(!insert.contains("DELETE"));
    }

    #[test]
    fn when_changed_deletes_the_rows_whose_payload_changed_before_the_insert() {
        let delete =
            delete_changed_sql(TARGET, STAGE, &columns(), &["id".to_owned()], FENCE).unwrap();
        assert!(delete.starts_with(&format!("DELETE FROM {TARGET} USING (")));
        assert!(delete.contains("\"orders\".\"id\" IS NOT DISTINCT FROM runnel_winner.\"id\""));
        assert!(delete.contains(
            "\"orders\".\"_runnel_record_json\" IS DISTINCT FROM runnel_winner.\"_runnel_record_json\""
        ));
        assert!(delete.ends_with("AND FENCE"));
    }

    #[test]
    fn the_count_of_inserted_rows_matches_what_each_mode_inserts() {
        let keys = ["id".to_owned()];
        let skip = count_inserted_sql(TARGET, STAGE, &columns(), &keys, RepairDedup::SkipExisting)
            .unwrap();
        let changed =
            count_inserted_sql(TARGET, STAGE, &columns(), &keys, RepairDedup::WhenChanged).unwrap();
        // A row that is present counts as inserted for `when_changed` only when its payload differs.
        assert!(!skip.contains("runnel_existing.\"_runnel_record_json\""));
        assert!(changed.contains(
            "runnel_existing.\"_runnel_record_json\" IS NOT DISTINCT FROM runnel_winner.\"_runnel_record_json\""
        ));
    }

    #[test]
    fn counts_group_by_the_utc_day_of_the_cursor_column() {
        let tz = count_by_day_sql(TARGET, "updated_at", Kind::Timestamp, at(1), at(7)).unwrap();
        assert!(tz.starts_with(
            "SELECT TO_VARCHAR(TO_DATE(CONVERT_TIMEZONE('UTC', \"updated_at\")), 'YYYY-MM-DD'), COUNT(*)"
        ));
        let date = count_by_day_sql(TARGET, "day", Kind::Date, at(1), at(7)).unwrap();
        assert!(date.contains("TO_DATE(\"day\")"));
        assert!(count_by_day_sql(TARGET, "note", Kind::Text, at(1), at(7)).is_err());
    }

    #[test]
    fn a_window_transaction_is_fenced_by_the_pointer_row() {
        let swap = ("path/pointer".to_owned(), 7u64, b"next".to_vec());
        let statements = crate::store::publication_with("\"C\"", &swap, &[], |fence| {
            Ok(vec![
                delete_window_sql(TARGET, "updated_at", Kind::Timestamp, at(3), at(4), fence)
                    .unwrap(),
            ])
        })
        .unwrap();
        assert_eq!(statements.first().map(String::as_str), Some("BEGIN"));
        assert_eq!(statements.last().map(String::as_str), Some("COMMIT"));
        assert!(statements[1].starts_with("UPDATE \"C\" SET"));
        assert!(statements[1].contains("\"generation\" = 7"));
        let delete = statements
            .iter()
            .position(|statement| statement.starts_with("DELETE FROM"))
            .expect("the delete is part of the transaction");
        // The data statement carries the guard condition, and a guard follows it before COMMIT.
        assert!(statements[delete].contains("\"generation\" = 8"));
        assert!(statements[delete + 1].starts_with("SELECT 1 / IFF("));
    }
}
