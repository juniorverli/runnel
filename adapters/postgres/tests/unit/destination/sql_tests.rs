use super::*;
use crate::destination::types::{ColumnKind, project_columns};
use serde_json::json;

fn columns() -> Vec<Column> {
    project_columns(&json!({
        "type": "object",
        "required": ["id"],
        "properties": {
            "id": {"type": "integer"},
            "updated": {"type": "string", "format": "date-time"},
            "note": {"type": "string"}
        }
    }))
    .unwrap()
}

#[test]
fn quoting_doubles_quotes_and_keeps_everything_else_inside() {
    assert_eq!(quote_ident("plain"), "\"plain\"");
    assert_eq!(quote_ident("a\"b"), "\"a\"\"b\"");
    assert_eq!(
        quote_ident("x\"; DROP TABLE y; --"),
        "\"x\"\"; DROP TABLE y; --\""
    );
    assert_eq!(qualified("s", "t"), "\"s\".\"t\"");
}

#[test]
fn a_hostile_name_never_closes_its_quotes() {
    for name in ["a\"b", "\"", "\"\"", "a\\\"", "x\" OR \"1\"=\"1"] {
        let quoted = quote_ident(name);
        let inner = &quoted[1..quoted.len() - 1];
        // Inside the outer quotes every quote is half of a doubled pair.
        assert_eq!(inner.matches('"').count() % 2, 0, "{name}");
        assert!(!inner.replace("\"\"", "").contains('"'), "{name}");
    }
}

#[test]
fn the_stage_table_is_session_local_and_named_by_index() {
    assert_eq!(stage_qualified(3), "pg_temp.\"runnel_stage_3\"");
    let create = create_stage_sql(3, &columns());
    assert!(create.starts_with("CREATE TEMPORARY TABLE"), "{create}");
    assert!(copy_stage_sql(3, &columns()).contains("COPY"));
    assert!(copy_stage_sql(3, &columns()).contains("FROM STDIN"));
}

#[test]
fn the_table_has_declared_columns_payload_and_the_control_columns_and_no_ordinal() {
    let sql = create_table_sql("\"s\".\"t\"", &columns(), &[]);
    assert!(sql.starts_with("CREATE TABLE \"s\".\"t\" ("), "{sql}");
    assert!(sql.contains("\"id\" bigint NOT NULL"), "{sql}");
    assert!(
        sql.contains("\"updated\" timestamp with time zone"),
        "{sql}"
    );
    assert!(sql.contains("\"_runnel_record_json\" jsonb"), "{sql}");
    for (name, kind) in [
        ("_runnel_raw_id", "text"),
        ("_runnel_extracted_at", "timestamp with time zone"),
        ("_runnel_generation_id", "bigint"),
        ("_runnel_metadata_json", "jsonb"),
    ] {
        assert!(sql.contains(&format!("\"{name}\" {kind}")), "{sql}");
        assert!(
            !sql.contains(&format!("\"{name}\" {kind} NOT NULL")),
            "{sql}"
        );
    }
    assert!(!sql.contains("_ordinal"), "{sql}");
    let stage = create_stage_sql(0, &columns());
    assert!(
        stage.contains("\"_runnel_stage_ordinal\" bigint NOT NULL"),
        "{stage}"
    );
}

#[test]
fn key_columns_are_not_null_in_a_new_table() {
    let sql = create_table_sql("\"s\".\"t\"", &columns(), &["note".to_owned()]);
    assert!(sql.contains("\"note\" text NOT NULL"), "{sql}");
}

#[test]
fn the_key_index_name_is_short_and_depends_on_table_and_keys() {
    let one = key_index_name("t", &["a".to_owned()]);
    assert!(one.len() <= 63);
    assert_ne!(one, key_index_name("t", &["b".to_owned()]));
    assert_ne!(one, key_index_name("u", &["a".to_owned()]));
    assert_ne!(
        key_index_name("t", &["ab".to_owned()]),
        key_index_name("t", &["a".to_owned(), "b".to_owned()])
    );
    let long = "k".repeat(63);
    assert!(key_index_name(&"t".repeat(63), &[long]).len() <= 63);
}

#[test]
fn append_inserts_every_staged_row_without_the_staging_position() {
    let sql = insert_staged_sql("\"s\".\"t\"", 0, &columns());
    assert!(sql.starts_with("INSERT INTO \"s\".\"t\""), "{sql}");
    assert!(!sql.contains("_ordinal"), "{sql}");
    assert!(sql.contains("pg_temp.\"runnel_stage_0\""), "{sql}");
}

#[test]
fn deduplication_ranks_by_cursor_then_position() {
    let keys = ["id".to_owned()];
    let with_cursor = insert_winners_sql("\"s\".\"t\"", 0, &columns(), &keys, Some("updated"));
    assert!(
        with_cursor
            .contains("ORDER BY \"updated\" DESC NULLS LAST, \"_runnel_stage_ordinal\" DESC"),
        "{with_cursor}"
    );
    assert!(with_cursor.contains("PARTITION BY \"id\""), "{with_cursor}");
    let without = insert_winners_sql("\"s\".\"t\"", 0, &columns(), &keys, None);
    assert!(
        without.contains("ORDER BY \"_runnel_stage_ordinal\" DESC"),
        "{without}"
    );
}

#[test]
fn the_upsert_replaces_by_key_and_guards_with_the_cursor() {
    let keys = ["id".to_owned()];
    let sql = upsert_winners_sql("\"s\".\"t\"", 0, &columns(), &keys, Some("updated"));
    assert!(sql.contains("ON CONFLICT (\"id\") DO UPDATE SET"), "{sql}");
    assert!(
        sql.contains("EXCLUDED.\"updated\" >= runnel_target.\"updated\""),
        "{sql}"
    );
    assert!(!sql.contains("\"id\" = EXCLUDED.\"id\""), "{sql}");
    let plain = upsert_winners_sql("\"s\".\"t\"", 0, &columns(), &keys, None);
    assert!(!plain.contains("WHERE runnel_target"), "{plain}");
}

#[test]
fn the_ownership_marker_is_a_literal_with_doubled_quotes() {
    let sql = comment_sql("\"s\".\"t\"", &ownership_marker("c'1"));
    assert_eq!(sql, "COMMENT ON TABLE \"s\".\"t\" IS 'runnel:v1:c''1'");
}

#[test]
fn evolution_statements_quote_the_column() {
    let column = Column {
        name: "we\"ird".to_owned(),
        kind: ColumnKind::Text,
        not_null: false,
    };
    assert_eq!(
        add_column_sql("\"s\".\"t\"", &column),
        "ALTER TABLE \"s\".\"t\" ADD COLUMN \"we\"\"ird\" text"
    );
    assert_eq!(
        drop_not_null_sql("\"s\".\"t\"", "we\"ird"),
        "ALTER TABLE \"s\".\"t\" ALTER COLUMN \"we\"\"ird\" DROP NOT NULL"
    );
}

#[test]
fn a_widening_alters_the_type_and_casts_every_value() {
    assert_eq!(
        alter_type_sql("\"public\".\"t\"", "amount", ColumnKind::Numeric),
        "ALTER TABLE \"public\".\"t\" ALTER COLUMN \"amount\" TYPE numeric USING \"amount\"::numeric"
    );
    assert_eq!(
        alter_type_sql("\"public\".\"t\"", "a\"b", ColumnKind::Text),
        "ALTER TABLE \"public\".\"t\" ALTER COLUMN \"a\"\"b\" TYPE text USING \"a\"\"b\"::text"
    );
}

fn at(text: &str) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::parse_from_rfc3339(text)
        .unwrap()
        .with_timezone(&chrono::Utc)
}

#[test]
fn a_window_bound_is_a_literal_of_the_cursor_type() {
    let instant = at("2026-02-03T00:00:00Z");
    assert_eq!(
        window_bound(ColumnKind::Date, instant).unwrap(),
        "CAST('2026-02-03' AS date)"
    );
    assert_eq!(
        window_bound(ColumnKind::TimestampTz, instant).unwrap(),
        "CAST('2026-02-03T00:00:00.000000Z' AS timestamp with time zone)"
    );
    assert_eq!(
        window_bound(ColumnKind::Timestamp, instant).unwrap(),
        "CAST('2026-02-03 00:00:00.000000' AS timestamp without time zone)"
    );
    assert!(window_bound(ColumnKind::Text, instant).is_err());
}

#[test]
fn a_repair_without_deduplication_deletes_the_window_then_the_staged_rows_replace_it() {
    let sql = repair_delete_window_sql(
        "\"s\".\"t\"",
        "day",
        ColumnKind::Date,
        at("2026-02-03T00:00:00Z"),
        at("2026-02-04T00:00:00Z"),
    )
    .unwrap();
    assert_eq!(
        sql,
        "DELETE FROM \"s\".\"t\" WHERE \"day\" >= CAST('2026-02-03' AS date) AND \"day\" < CAST('2026-02-04' AS date)"
    );
}

#[test]
fn a_repair_that_compares_keys_ranks_the_window_by_position_and_compares_with_null_safe_equality() {
    let keys = ["id".to_owned()];
    let insert = repair_insert_absent_sql("\"s\".\"t\"", 0, &columns(), &keys);
    assert!(insert.starts_with("INSERT INTO \"s\".\"t\""), "{insert}");
    assert!(insert.contains("PARTITION BY \"id\""), "{insert}");
    assert!(
        insert.contains("ORDER BY \"_runnel_stage_ordinal\" DESC"),
        "{insert}"
    );
    assert!(
        insert.contains("NOT EXISTS (SELECT 1 FROM \"s\".\"t\" AS runnel_existing"),
        "{insert}"
    );
    assert!(
        insert.contains("runnel_existing.\"id\" IS NOT DISTINCT FROM runnel_winner.\"id\""),
        "{insert}"
    );
    let delete = repair_delete_changed_sql("\"s\".\"t\"", 0, &columns(), &keys);
    assert!(
        delete.starts_with("DELETE FROM \"s\".\"t\" AS runnel_existing USING ("),
        "{delete}"
    );
    assert!(
        delete.contains("runnel_existing.\"_runnel_record_json\" IS DISTINCT FROM runnel_winner.\"_runnel_record_json\""),
        "{delete}"
    );
}

#[test]
fn the_plan_counts_rows_by_the_utc_day_of_the_cursor() {
    let (begin, end) = (at("2026-02-01T00:00:00Z"), at("2026-02-07T00:00:00Z"));
    let zoned = repair_count_by_day_sql("\"s\".\"t\"", "seen", ColumnKind::TimestampTz, begin, end)
        .unwrap();
    assert!(
        zoned.contains("(\"seen\" AT TIME ZONE 'UTC')::date"),
        "{zoned}"
    );
    assert!(zoned.ends_with("GROUP BY 1"), "{zoned}");
    let date = repair_count_by_day_sql("\"s\".\"t\"", "day", ColumnKind::Date, begin, end).unwrap();
    assert!(date.contains("\"day\"::date"), "{date}");
    assert!(repair_count_by_day_sql("\"s\".\"t\"", "n", ColumnKind::BigInt, begin, end).is_err());
}
