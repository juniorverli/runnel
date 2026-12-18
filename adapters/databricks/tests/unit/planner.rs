//! Statement text, quoting, type mapping, and the planner's refusals.

use runnel_core::commit::WriteMode;
use serde_json::{Value, json};

use crate::planner::{
    Kind, atomic_sql, columns, control_cas, copy_into, exact_decimal, path_literal, publish_sql,
    qualified, quote_ident, schema_additions, table_columns, target_ddl,
};

fn schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
            "name": {"type": ["string", "null"]}
        },
        "required": ["id"]
    })
}

#[test]
fn identifiers_are_quoted_and_backticks_doubled() {
    assert_eq!(quote_ident("a`b").as_deref(), Ok("`a``b`"));
    assert_eq!(qualified(&["c", "s", "t"]).as_deref(), Ok("`c`.`s`.`t`"));
    assert!(quote_ident("").is_err());
    assert!(quote_ident("line\nbreak").is_err());
    assert!(quote_ident(&"x".repeat(256)).is_err());
}

#[test]
fn staging_paths_cannot_close_their_literal() {
    assert_eq!(
        path_literal("gs://bucket/a/b").as_deref(),
        Ok("'gs://bucket/a/b'")
    );
    assert!(path_literal("a'b").is_err());
    assert!(path_literal("a/../b").is_err());
    assert!(path_literal("").is_err());
}

#[test]
fn copy_names_explicit_parquet_files_only() {
    let sql = copy_into("`c`.`s`.`st`", "gs://bucket/a/b", &["part-00001.parquet"]).expect("copy");
    assert_eq!(
        sql,
        "COPY INTO `c`.`s`.`st` FROM 'gs://bucket/a/b' FILEFORMAT = PARQUET FILES = ('part-00001.parquet') COPY_OPTIONS ('mergeSchema' = 'false')"
    );
    assert!(copy_into("`c`.`s`.`st`", "gs://bucket/a", &["other.csv"]).is_err());
    assert!(copy_into("`c`.`s`.`st`", "gs://bucket/a", &["x/part.parquet"]).is_err());
    assert!(copy_into("`c`.`s`.`st`", "gs://bucket/a", &[]).is_err());
}

#[test]
fn schema_types_map_to_delta_types() {
    let kind = |definition: Value, variant: bool| {
        Kind::from_schema(&definition, variant).expect("kind").sql()
    };
    assert_eq!(kind(json!({"type": "integer"}), false), "DECIMAL(38, 0)");
    assert_eq!(kind(json!({"type": "number"}), false), "DOUBLE");
    assert_eq!(
        kind(json!({"type": "number", "decimal": {"scale": 3}}), false),
        "DECIMAL(38, 3)"
    );
    assert_eq!(kind(json!({"type": "boolean"}), false), "BOOLEAN");
    assert_eq!(
        kind(json!({"type": "string", "format": "date"}), false),
        "DATE"
    );
    assert_eq!(
        kind(json!({"type": "string", "format": "date-time"}), false),
        "TIMESTAMP"
    );
    assert_eq!(
        kind(json!({"type": "string", "format": "date-time-ntz"}), false),
        "TIMESTAMP_NTZ"
    );
    assert_eq!(
        kind(json!({"type": "string", "format": "binary"}), false),
        "BINARY"
    );
    assert_eq!(kind(json!({"type": ["string", "null"]}), false), "STRING");
    assert_eq!(kind(json!({"type": "object"}), false), "STRING");
    assert_eq!(kind(json!({"type": "object"}), true), "VARIANT");
    assert!(
        Kind::from_schema(&json!({"type": "number", "decimal": {"scale": 39}}), false).is_err()
    );
}

#[test]
fn exact_decimals_round_only_when_exact() {
    assert_eq!(exact_decimal("12.5", 2).as_deref(), Some("12.50"));
    assert_eq!(exact_decimal("-0.5", 1).as_deref(), Some("-0.5"));
    assert_eq!(exact_decimal("0.5", 1).as_deref(), Some("0.5"));
    assert_eq!(exact_decimal("100", 0).as_deref(), Some("100"));
    assert_eq!(exact_decimal("1e3", 0).as_deref(), Some("1000"));
    assert_eq!(exact_decimal("1.5e2", 0).as_deref(), Some("150"));
    assert_eq!(exact_decimal("0", 2).as_deref(), Some("0"));
    assert_eq!(exact_decimal("0.001", 2), None);
    assert_eq!(exact_decimal(&"9".repeat(39), 0), None);
}

#[test]
fn staged_values_are_exact_text_or_refused() {
    let timestamp = Kind::Timestamp;
    assert!(
        timestamp
            .stage(&json!("2024-01-02T03:04:05.123456+00:00"))
            .is_some()
    );
    assert_eq!(
        timestamp.stage(&json!("2024-01-02T03:04:05.123456789+00:00")),
        None
    );
    let binary = Kind::Binary;
    assert_eq!(binary.stage(&json!("aGk=")).as_deref(), Some("aGk="));
    assert_eq!(binary.stage(&json!("not base64!")), None);
    assert_eq!(Kind::Decimal(2).stage(&json!(1.005)), None);
    assert_eq!(Kind::Boolean.stage(&json!(true)).as_deref(), Some("true"));
    assert_eq!(
        Kind::Json.stage(&json!({"a": 1})).as_deref(),
        Some("{\"a\":1}")
    );
    assert_eq!(Kind::Json.stage(&json!("plain")), None);
}

#[test]
fn columns_follow_the_schema_and_refuse_clashes() {
    let parsed = columns(&schema(), false).expect("columns");
    assert_eq!(parsed.len(), 2);
    let id = parsed
        .iter()
        .find(|column| column.name == "id")
        .expect("id");
    let name = parsed
        .iter()
        .find(|column| column.name == "name")
        .expect("name");
    assert!(id.required);
    assert!(!name.required);
    let clash = json!({"type": "object", "properties": {"a": {"type": "integer"}, "A": {"type": "string"}}});
    assert!(columns(&clash, false).is_err());
    let reserved =
        json!({"type": "object", "properties": {"_runnel_record_json": {"type": "string"}}});
    assert!(columns(&reserved, false).is_err());
    assert!(columns(&json!({"type": "array"}), false).is_err());
}

#[test]
fn append_and_overwrite_are_plain_inserts() {
    let parsed = columns(&schema(), false).expect("columns");
    let target = "`c`.`s`.`t`";
    let stage = "`c`.`s`.`st`";
    let append = publish_sql(target, stage, &parsed, WriteMode::Append, &[], None).expect("append");
    assert_eq!(
        append,
        "INSERT INTO `c`.`s`.`t` (`id`, `name`) SELECT CAST(`id` AS DECIMAL(38, 0)) AS `id`, `name` AS `name` FROM `c`.`s`.`st`"
    );
    let overwrite =
        publish_sql(target, stage, &parsed, WriteMode::Overwrite, &[], None).expect("overwrite");
    assert!(overwrite.starts_with("INSERT OVERWRITE `c`.`s`.`t`"));
}

#[test]
fn deduplicating_modes_merge_on_a_key() {
    let parsed = columns(&schema(), false).expect("columns");
    let target = "`c`.`s`.`t`";
    let stage = "`c`.`s`.`st`";
    let keys = vec!["id".to_owned()];
    let upsert = publish_sql(
        target,
        stage,
        &parsed,
        WriteMode::AppendDeduped,
        &keys,
        None,
    )
    .expect("merge");
    assert!(upsert.starts_with("MERGE INTO `c`.`s`.`t` AS t USING ("));
    assert!(upsert.contains("ON t.`id` = s.`id`"));
    assert!(upsert.contains(
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY `id` ORDER BY `_runnel_stage_ordinal` DESC) = 1"
    ));
    assert!(!upsert.contains("NOT MATCHED BY SOURCE"));
    let replace = publish_sql(
        target,
        stage,
        &parsed,
        WriteMode::OverwriteDeduped,
        &keys,
        None,
    )
    .expect("merge");
    assert!(replace.ends_with("WHEN NOT MATCHED BY SOURCE THEN DELETE"));
    let guarded = publish_sql(
        target,
        stage,
        &parsed,
        WriteMode::AppendDeduped,
        &keys,
        Some("name"),
    )
    .expect("merge");
    assert!(guarded.contains("AND (t.`name` IS NULL OR s.`name` >= t.`name`)"));
    assert!(publish_sql(target, stage, &parsed, WriteMode::AppendDeduped, &[], None).is_err());
    assert!(
        publish_sql(
            target,
            stage,
            &parsed,
            WriteMode::AppendDeduped,
            &["missing".to_owned()],
            None
        )
        .is_err()
    );
}

#[test]
fn table_and_control_statements_name_their_owner() {
    let parsed = columns(&schema(), false).expect("columns");
    let ddl = target_ddl("`c`.`s`.`t`", &parsed, "abc123", true).expect("ddl");
    assert!(ddl.starts_with(
        "CREATE TABLE IF NOT EXISTS `c`.`s`.`t` (`id` DECIMAL(38, 0), `name` STRING) USING DELTA"
    ));
    assert!(ddl.contains("'runnel.owner' = 'abc123'"));
    assert!(ddl.contains("'delta.feature.catalogManaged' = 'supported'"));
    let plain = target_ddl("`c`.`s`.`t`", &parsed, "abc123", false).expect("ddl");
    assert!(!plain.contains("catalogManaged"));
    let cas = control_cas("`c`.`s`.`ctl`");
    assert!(cas.contains(":expected_holder"));
    assert!(cas.contains(":version"));
    assert!(cas.contains("t.version = s.version + 1"));
    let atomic = atomic_sql("`c`.`s`.`ctl`", &["INSERT INTO x SELECT 1".to_owned()]);
    assert!(atomic.starts_with("BEGIN ATOMIC"));
    assert!(atomic.contains("IF EXISTS (SELECT 1 FROM `c`.`s`.`ctl` WHERE holder = :expected_holder AND version = :version) THEN"));
    assert!(atomic.ends_with("END IF;\nEND"));
}

#[test]
fn additions_refuse_a_changed_type_or_case() {
    let parsed = columns(&schema(), false).expect("columns");
    let mut existing = std::collections::BTreeMap::new();
    existing.insert("id".to_owned(), "decimal(38,0)".to_owned());
    assert_eq!(
        schema_additions(&parsed, &existing).expect("additions"),
        vec!["`name` STRING".to_owned()]
    );
    existing.insert("id".to_owned(), "string".to_owned());
    assert!(schema_additions(&parsed, &existing).is_err());
    let mut renamed = std::collections::BTreeMap::new();
    renamed.insert("ID".to_owned(), "decimal(38,0)".to_owned());
    assert!(schema_additions(&parsed, &renamed).is_err());
}

// ---- schema drift: what the planner does with each class ---------------------------------------
//
// These tests call the planner's pure functions. They show which `ADD COLUMNS` clauses and which
// column list the planner produces for a table that already exists. They do not run a run: no
// fake workspace exists for this crate, so the drift policy's refusal and the statements a run
// really sends are not proven here.

fn scored_schema(score: Value) -> Value {
    json!({
        "type": "object",
        "properties": {"id": {"type": "integer"}, "name": {"type": ["string", "null"]}, "score": score}
    })
}

/// The columns a table made from `declared` reports, as `DESCRIBE TABLE` spells them.
fn described(declared: &Value) -> std::collections::BTreeMap<String, String> {
    table_columns(&columns(declared, false).expect("columns"))
        .iter()
        .map(|column| (column.name.clone(), column.kind.sql().to_ascii_lowercase()))
        .collect()
}

#[test]
fn an_additive_change_plans_one_add_columns_clause_per_new_column() {
    let before = scored_schema(json!({"type": "integer"}));
    let existing = described(&before);
    let mut after = before.clone();
    after["properties"]["region"] = json!({"type": ["string", "null"]});
    after["properties"]["seen"] = json!({"type": "boolean"});
    let run = table_columns(&columns(&after, false).expect("columns"));
    assert_eq!(
        schema_additions(&run, &existing).expect("additions"),
        vec!["`region` STRING".to_owned(), "`seen` BOOLEAN".to_owned()]
    );
    // A table that already has the columns needs nothing.
    assert!(
        schema_additions(&run, &described(&after))
            .expect("additions")
            .is_empty()
    );
}

#[test]
fn a_removed_field_plans_no_change_and_leaves_the_column_out_of_the_insert() {
    let before = scored_schema(json!({"type": "integer"}));
    let existing = described(&before);
    assert!(existing.contains_key("score"));
    let mut after = before.clone();
    after["properties"].as_object_mut().unwrap().remove("score");
    let declared = columns(&after, false).expect("columns");
    let run = table_columns(&declared);
    // The table keeps `score`: no addition, and nothing in the planner drops a column.
    assert!(
        schema_additions(&run, &existing)
            .expect("additions")
            .is_empty()
    );
    // The insert names the run's columns only, so the kept column reads null for the new rows. A
    // table column carries no `NOT NULL`, so the omission is allowed.
    let insert = publish_sql(
        "`c`.`s`.`t`",
        "`c`.`s`.`st`",
        &run,
        WriteMode::Append,
        &[],
        None,
    )
    .expect("append");
    assert!(
        insert.starts_with("INSERT INTO `c`.`s`.`t` (`id`, `name`, "),
        "{insert}"
    );
    assert!(!insert.contains("`score`"), "{insert}");
    let ddl = target_ddl(
        "`c`.`s`.`t`",
        &table_columns(&columns(&before, false).unwrap()),
        "o",
        false,
    )
    .expect("ddl");
    assert!(ddl.contains("`score` DECIMAL(38, 0)"), "{ddl}");
    assert!(!ddl.contains("NOT NULL"), "{ddl}");
}

#[test]
fn a_widening_and_a_breaking_change_are_a_mismatch_and_change_nothing() {
    let existing = described(&scored_schema(json!({"type": "integer"})));
    for (label, score) in [
        ("widening", json!({"type": "number"})),
        ("breaking", json!({"type": "boolean"})),
        ("integer to string", json!({"type": "string"})),
    ] {
        let run = table_columns(&columns(&scored_schema(score), false).expect("columns"));
        assert_eq!(
            schema_additions(&run, &existing).unwrap_err(),
            "RNL-DATABRICKS-SCHEMA-MISMATCH",
            "{label}"
        );
    }
}
