//! Statement text, quoting, type mapping, and the planner's refusals.

use runnel_core::commit::WriteMode;
use serde_json::{Value, json};

use crate::planner::{
    Kind, ORDINAL, atomic_sql, columns, control_cas, copy_into, exact_decimal, path_literal,
    publish_sql, qualified, quote_ident, schema_additions, table_columns, target_ddl,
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

// ---- the winner of each key, read from the emitted MERGE ---------------------------------------
//
// No warehouse and no run-level fake exist for this crate. The evaluator below reads the statement
// the planner emits (the ranking terms of its `ORDER BY`, the guard of `WHEN MATCHED`, the
// `NOT MATCHED BY SOURCE` clause and the cast of the cursor column) and applies it to the rows of
// the shared winner fixture with the warehouse's semantics: a null sorts by the stated placement
// (the engine's default when none is stated), a comparison with a null is unknown and never
// updates, and instants, integers and days compare as their typed values.

const WINNER_PARITY_FIXTURE: &str =
    include_str!("../../../../runnel/core/tests/fixtures/dedup/winner-parity.json");

/// One term of the emitted `ORDER BY`.
struct RankTerm {
    column: String,
    descending: bool,
    nulls_first: bool,
}

/// The name inside one backtick-quoted identifier.
fn unquoted(identifier: &str) -> String {
    identifier
        .strip_prefix('`')
        .and_then(|rest| rest.strip_suffix('`'))
        .unwrap_or_else(|| panic!("{identifier:?} is not a quoted identifier"))
        .replace("``", "`")
}

/// The columns of the emitted `PARTITION BY`: the key.
fn partition_columns(sql: &str) -> Vec<String> {
    let (_, after) = sql
        .split_once("PARTITION BY ")
        .expect("the statement partitions the staged rows by key");
    let (columns, _) = after
        .split_once(" ORDER BY ")
        .expect("the partition has an ordering");
    columns.split(", ").map(unquoted).collect()
}

/// The terms of the emitted `ORDER BY`, first term first. A term without `NULLS` takes the
/// engine's default: nulls first when ascending, last when descending.
fn ranking_terms(sql: &str) -> Vec<RankTerm> {
    let (_, after) = sql
        .split_once(" ORDER BY ")
        .expect("the statement ranks the staged rows");
    let (order, _) = after
        .split_once(") = 1")
        .expect("the ranking keeps the first row of each key");
    order
        .split(", ")
        .map(|term| {
            let words: Vec<&str> = term.split_whitespace().collect();
            let tail = words[1..].join(" ");
            let (direction, nulls) = match tail.split_once("NULLS ") {
                Some((direction, nulls)) => (direction.trim(), Some(nulls.trim())),
                None => (tail.trim(), None),
            };
            let descending = match direction {
                "" | "ASC" => false,
                "DESC" => true,
                other => panic!("the ranking term {term:?} has the unknown direction {other:?}"),
            };
            let nulls_first = match nulls {
                None => !descending,
                Some("FIRST") => true,
                Some("LAST") => false,
                Some(other) => panic!("NULLS must say FIRST or LAST, not {other:?}: {term}"),
            };
            RankTerm {
                column: unquoted(words[0]),
                descending,
                nulls_first,
            }
        })
        .collect()
}

/// The SQL type the statement casts a staged column to.
fn cast_type(sql: &str, column: &str) -> String {
    let start = format!("CAST(`{column}` AS ");
    let end = format!(") AS `{column}`");
    let (_, tail) = sql
        .split_once(start.as_str())
        .unwrap_or_else(|| panic!("the statement does not cast {column}: {sql}"));
    let (kind, _) = tail
        .split_once(end.as_str())
        .unwrap_or_else(|| panic!("the cast of {column} does not end: {sql}"));
    kind.to_owned()
}

/// The value of a column of a row as one comparable number, or `None` for null and missing. The
/// ordinal column is the position of the row in the run.
fn ranked_value(sql: &str, row: &Value, position: usize, column: &str) -> Option<i128> {
    if column == ORDINAL {
        return Some(i128::try_from(position).expect("a position fits"));
    }
    let value = row.get(column).filter(|value| !value.is_null())?;
    let kind = cast_type(sql, column);
    Some(match kind.as_str() {
        "TIMESTAMP" => i128::from(
            chrono::DateTime::parse_from_rfc3339(value.as_str().expect("an instant is text"))
                .unwrap_or_else(|error| panic!("{value}: {error}"))
                .timestamp_micros(),
        ),
        "DATE" => i128::from(
            chrono::NaiveDate::parse_from_str(value.as_str().expect("a day is text"), "%Y-%m-%d")
                .unwrap_or_else(|error| panic!("{value}: {error}"))
                .signed_duration_since(
                    chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("the epoch"),
                )
                .num_days(),
        ),
        kind if kind.starts_with("DECIMAL(") => value
            .to_string()
            .parse::<i128>()
            .unwrap_or_else(|error| panic!("{value}: {error}")),
        other => panic!("the evaluator does not compare {other} values"),
    })
}

/// How two ranked values order under one term; `Less` means the first row ranks first.
fn compare_ranked(term: &RankTerm, a: Option<i128>, b: Option<i128>) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) if term.nulls_first => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (Some(_), None) if term.nulls_first => Ordering::Greater,
        (Some(_), None) => Ordering::Less,
        (Some(a), Some(b)) if term.descending => b.cmp(&a),
        (Some(a), Some(b)) => a.cmp(&b),
    }
}

/// Whether the emitted `WHEN MATCHED` condition lets the staged row replace the committed one.
/// An absent condition always does. A comparison with a null is unknown, so it does not.
fn merge_guard_allows(sql: &str, committed: &Value, staged: &Value) -> bool {
    let (_, after) = sql
        .split_once(" WHEN MATCHED")
        .expect("the statement updates matched rows");
    let (guard, _) = after
        .split_once(" THEN UPDATE SET ")
        .expect("the update follows the condition");
    if guard.is_empty() {
        return true;
    }
    let inner = guard
        .strip_prefix(" AND (")
        .and_then(|rest| rest.strip_suffix(')'))
        .unwrap_or_else(|| panic!("the evaluator does not read the condition {guard:?}"));
    let (null_test, comparison) = inner
        .split_once(" OR ")
        .unwrap_or_else(|| panic!("the evaluator does not read the condition {guard:?}"));
    let committed_column = null_test
        .strip_prefix("t.")
        .and_then(|rest| rest.strip_suffix(" IS NULL"))
        .map(unquoted)
        .unwrap_or_else(|| panic!("the evaluator does not read {null_test:?}"));
    let (operator, strict) = if comparison.contains(" >= ") {
        (" >= ", false)
    } else if comparison.contains(" > ") {
        (" > ", true)
    } else {
        panic!("the evaluator does not read the comparison {comparison:?}");
    };
    let (left, right) = comparison.split_once(operator).expect("an operator");
    let staged_column = left
        .strip_prefix("s.")
        .map(unquoted)
        .expect("the staged side");
    let right_column = right
        .strip_prefix("t.")
        .map(unquoted)
        .expect("the committed side");
    assert_eq!(staged_column, committed_column, "{guard}");
    assert_eq!(right_column, committed_column, "{guard}");
    let Some(held) = ranked_value(sql, committed, 0, &committed_column) else {
        return true;
    };
    match ranked_value(sql, staged, 0, &committed_column) {
        None => false,
        Some(incoming) if strict => incoming > held,
        Some(incoming) => incoming >= held,
    }
}

/// The names of the rows the target holds after the emitted `MERGE` ran over `committed` (the rows
/// already in the target) and `current` (the staged rows of the run, in extraction order).
fn merge_winners(sql: &str, committed: &[Value], current: &[Value]) -> Vec<String> {
    assert!(sql.starts_with("MERGE INTO "), "{sql}");
    assert!(sql.contains(" WHEN NOT MATCHED THEN INSERT "), "{sql}");
    let keys = partition_columns(sql);
    let terms = ranking_terms(sql);
    let key_of = |row: &Value| {
        keys.iter()
            .map(|key| {
                row.get(key)
                    .map_or_else(|| "null".to_owned(), Value::to_string)
            })
            .collect::<Vec<_>>()
            .join("|")
    };
    // The source: the first row of each key under the ranking.
    let mut groups: std::collections::BTreeMap<String, Vec<(usize, &Value)>> =
        std::collections::BTreeMap::new();
    for (position, row) in current.iter().enumerate() {
        groups.entry(key_of(row)).or_default().push((position, row));
    }
    let source: Vec<(String, &Value)> = groups
        .into_iter()
        .map(|(key, rows)| {
            let (_, first) = rows
                .into_iter()
                .min_by(|(left_at, left), (right_at, right)| {
                    terms
                        .iter()
                        .map(|term| {
                            compare_ranked(
                                term,
                                ranked_value(sql, left, *left_at, &term.column),
                                ranked_value(sql, right, *right_at, &term.column),
                            )
                        })
                        .find(|order| order.is_ne())
                        .unwrap_or(std::cmp::Ordering::Equal)
                })
                .expect("a group has a row");
            (key, first)
        })
        .collect();
    // The merge: matched rows update when the condition allows, the rest insert, and an
    // overwrite deletes the target rows that no staged row matched.
    let deletes = sql.ends_with(" WHEN NOT MATCHED BY SOURCE THEN DELETE");
    let mut target: Vec<(String, Value)> = committed
        .iter()
        .map(|row| (key_of(row), row.clone()))
        .collect();
    for (key, staged) in &source {
        let slot = target.iter().position(|(held, _)| held == key);
        match slot {
            Some(at) => {
                if merge_guard_allows(sql, &target[at].1, staged) {
                    target[at].1 = (*staged).clone();
                }
            }
            None => target.push((key.clone(), (*staged).clone())),
        }
    }
    if deletes {
        target.retain(|(key, _)| source.iter().any(|(staged, _)| staged == key));
    }
    let mut names: Vec<String> = target
        .iter()
        .map(|(_, row)| row["name"].as_str().expect("a name").to_owned())
        .collect();
    names.sort();
    names
}

fn names_of(rows: &Value) -> Vec<String> {
    let mut names: Vec<String> = rows
        .as_array()
        .expect("a list of names")
        .iter()
        .map(|name| name.as_str().expect("a name").to_owned())
        .collect();
    names.sort();
    names
}

#[test]
fn the_winner_of_each_key_follows_the_shared_parity_fixture() {
    let fixture: Value = serde_json::from_str(WINNER_PARITY_FIXTURE).expect("the fixture parses");
    let key = fixture["primary_key"].as_str().expect("a primary key");
    let mut checked = 0;
    for case in fixture["cases"].as_array().expect("cases") {
        let cursor = case["cursor"]["field"].as_str().expect("a cursor field");
        let mut properties = serde_json::Map::new();
        properties.insert(key.to_owned(), json!({"type": "integer"}));
        properties.insert(cursor.to_owned(), case["cursor"]["gcs_schema"].clone());
        properties.insert("name".to_owned(), json!({"type": "string"}));
        let declared = columns(&json!({"type": "object", "properties": properties}), false)
            .expect("the fixture's columns");
        let table = table_columns(&declared);
        let committed = case["committed"].as_array().expect("committed rows");
        let current = case["current_run"].as_array().expect("current rows");
        for (mode, mode_name) in [
            (WriteMode::AppendDeduped, "append_deduped"),
            (WriteMode::OverwriteDeduped, "overwrite_deduped"),
        ] {
            for (variant, cursor_column) in
                [("with_cursor", Some(cursor)), ("without_cursor", None)]
            {
                let sql = publish_sql(
                    "`c`.`s`.`t`",
                    "`c`.`s`.`st`",
                    &table,
                    mode,
                    &[key.to_owned()],
                    cursor_column,
                )
                .expect("the merge plans");
                assert_eq!(
                    merge_winners(&sql, committed, current),
                    names_of(&case["winners"][mode_name][variant]),
                    "{} {mode_name} {variant}: {sql}",
                    case["name"]
                );
                checked += 1;
            }
        }
    }
    assert_eq!(
        checked, 12,
        "three cases, two modes, with and without a cursor"
    );
}
