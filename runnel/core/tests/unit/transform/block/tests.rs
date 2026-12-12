use super::{MAX_OUTPUTS, parse};
use serde_json::{Value, json};

/// A Connection document with one stream and, when given, the destination schemas per stream.
fn connection(stream_schemas: Option<Value>) -> Value {
    let mut connection = json!({"streams": [{"name": "pokemon", "sync_mode": "full_refresh"}]});
    if let Some(schemas) = stream_schemas {
        connection["output"] = json!({"stream_schemas": schemas});
    }
    connection
}

fn codes(block: &Value, connection: &Value) -> Vec<&'static str> {
    match parse(block, connection) {
        Ok(_) => Vec::new(),
        Err(found) => found.iter().map(|d| d.code).collect(),
    }
}

fn output(sql: &str, key: &[&str]) -> Value {
    json!({"sql": sql, "primary_key": key})
}

#[test]
fn a_block_with_one_output_and_its_key_parses() {
    let block = json!({"outputs": {
        "pokemon_abilities": output("transform/pokemon_abilities.sql", &["pokemon_id", "ability_name"]),
    }});
    let parsed = parse(&block, &connection(None)).expect("valid block");
    assert_eq!(parsed.outputs.len(), 1);
    assert_eq!(parsed.outputs[0].table, "pokemon_abilities");
    assert_eq!(
        parsed.outputs[0].sql_path,
        "transform/pokemon_abilities.sql"
    );
    assert_eq!(
        parsed.outputs[0].primary_key,
        ["pokemon_id", "ability_name"]
    );
}

#[test]
fn several_outputs_each_with_a_key_parse_in_table_order() {
    let block = json!({"outputs": {
        "pokemon_types": output("transform/pokemon_types.sql", &["pokemon_id"]),
        "pokemon_abilities": output("transform/pokemon_abilities.sql", &["pokemon_id"]),
    }});
    let parsed = parse(&block, &connection(None)).expect("valid block");
    let tables: Vec<_> = parsed.outputs.iter().map(|o| o.table.as_str()).collect();
    assert_eq!(tables, ["pokemon_abilities", "pokemon_types"]);
}

#[test]
fn a_missing_or_empty_primary_key_is_refused_with_its_pointer() {
    let no_key = json!({"outputs": {"calls": {"sql": "a.sql"}}});
    let errors = parse(&no_key, &connection(None)).expect_err("no key");
    assert_eq!(errors[0].code, "RNL-TRANSFORM-PRIMARY-KEY-REQUIRED");
    assert_eq!(errors[0].path, "/transform/outputs/calls/primary_key");
    let empty = json!({"outputs": {"calls": output("a.sql", &[])}});
    assert_eq!(
        codes(&empty, &connection(None)),
        ["RNL-TRANSFORM-PRIMARY-KEY-REQUIRED"]
    );
}

#[test]
fn a_key_that_is_not_a_list_of_distinct_column_names_is_refused() {
    let cases = [
        json!("id"),
        json!([1]),
        json!([""]),
        json!(["a", "a"]),
        json!(["a\u{7}"]),
    ];
    for key in cases {
        let block = json!({"outputs": {"calls": {"sql": "a.sql", "primary_key": key}}});
        assert_eq!(
            codes(&block, &connection(None)),
            ["RNL-TRANSFORM-PRIMARY-KEY-INVALID"],
            "key {key}"
        );
    }
}

#[test]
fn a_key_column_missing_from_the_declared_stream_schema_is_refused() {
    let schemas =
        json!({"calls": {"type": "object", "properties": {"pokemon_id": {"type": "integer"}}}});
    let unknown = json!({"outputs": {"calls": output("a.sql", &["ability_name"])}});
    let errors = parse(&unknown, &connection(Some(schemas.clone()))).expect_err("unknown column");
    assert_eq!(errors[0].code, "RNL-TRANSFORM-PRIMARY-KEY-INVALID");
    assert_eq!(errors[0].path, "/transform/outputs/calls/primary_key/0");
    let known = json!({"outputs": {"calls": output("a.sql", &["pokemon_id"])}});
    assert!(parse(&known, &connection(Some(schemas))).is_ok());
}

#[test]
fn a_stream_schema_without_properties_leaves_the_key_unchecked() {
    let block = json!({"outputs": {"calls": output("a.sql", &["anything"])}});
    let schemas = json!({"calls": {"type": "object"}});
    assert!(parse(&block, &connection(Some(schemas))).is_ok());
}

#[test]
fn an_order_column_is_kept_and_checked_against_a_declared_schema() {
    let block = json!({"outputs": {"calls": {"sql": "a.sql", "primary_key": ["id"], "order_by": "updated_at"}}});
    let parsed = parse(&block, &connection(None)).expect("no schema to check against");
    assert_eq!(parsed.outputs[0].order_by.as_deref(), Some("updated_at"));
    let typed = json!({"calls": {"type": "object", "properties": {
        "id": {"type": "integer"},
        "updated_at": {"type": "string", "format": "date-time"},
        "version": {"type": "integer"},
        "day": {"type": "string", "format": "date"},
    }}});
    assert!(parse(&block, &connection(Some(typed.clone()))).is_ok());
    let version = json!({"outputs": {"calls": {"sql": "a.sql", "primary_key": ["id"], "order_by": "version"}}});
    assert!(parse(&version, &connection(Some(typed.clone()))).is_ok());
    for column in [json!("day"), json!("missing"), json!(1), json!("")] {
        let block = json!({"outputs": {"calls": {"sql": "a.sql", "primary_key": ["id"], "order_by": column}}});
        let errors = parse(&block, &connection(Some(typed.clone()))).expect_err("refused");
        assert_eq!(errors[0].code, "RNL-TRANSFORM-ORDER-INVALID", "{column}");
        assert_eq!(errors[0].path, "/transform/outputs/calls/order_by");
    }
}

#[test]
fn a_block_that_is_not_a_mapping_or_names_no_output_is_refused() {
    let good = connection(None);
    assert_eq!(codes(&json!("sql"), &good), ["RNL-TRANSFORM-INVALID"]);
    assert_eq!(codes(&json!({}), &good), ["RNL-TRANSFORM-INVALID"]);
    assert_eq!(
        codes(&json!({"outputs": {}}), &good),
        ["RNL-TRANSFORM-INVALID"]
    );
    let extra = json!({"outputs": {"a": output("a.sql", &["id"])}, "extra": 1});
    assert_eq!(codes(&extra, &good), ["RNL-TRANSFORM-INVALID"]);
}

#[test]
fn more_than_the_output_limit_is_refused() {
    let outputs: serde_json::Map<String, Value> = (0..=MAX_OUTPUTS)
        .map(|i| (format!("table_{i}"), output("a.sql", &["id"])))
        .collect();
    assert_eq!(
        codes(&json!({"outputs": outputs}), &connection(None)),
        ["RNL-TRANSFORM-INVALID"]
    );
}

#[test]
fn a_bad_output_name_is_refused_with_its_pointer() {
    let block = json!({"outputs": {"Call-Legs": output("a.sql", &["id"])}});
    let errors = parse(&block, &connection(None)).expect_err("bad name");
    assert_eq!(errors[0].code, "RNL-TRANSFORM-OUTPUT-NAME-INVALID");
    assert_eq!(errors[0].path, "/transform/outputs/Call-Legs");
}

#[test]
fn a_sql_path_that_escapes_or_is_not_sql_is_refused() {
    for path in [
        "/etc/x.sql",
        "../x.sql",
        "a/../x.sql",
        "a\\x.sql",
        "x.txt",
        "",
        "a//x.sql",
        "a\u{7}.sql",
    ] {
        let block = json!({"outputs": {"calls": output(path, &["id"])}});
        assert_eq!(
            codes(&block, &connection(None)),
            ["RNL-TRANSFORM-SQL-PATH-INVALID"],
            "path {path:?}"
        );
    }
}

#[test]
fn an_output_with_another_field_or_a_stream_name_that_is_no_identifier_is_refused() {
    let block =
        json!({"outputs": {"calls": {"sql": "a.sql", "primary_key": ["id"], "schema": {}}}});
    assert_eq!(codes(&block, &connection(None)), ["RNL-TRANSFORM-INVALID"]);
    let bad_stream = json!({"streams": [{"name": "Pokemon-Stream", "sync_mode": "full_refresh"}]});
    let block = json!({"outputs": {"calls": output("a.sql", &["id"])}});
    let errors = parse(&block, &bad_stream).expect_err("bad stream name");
    assert_eq!(errors[0].code, "RNL-TRANSFORM-INPUT-NAME-INVALID");
    assert_eq!(errors[0].path, "/streams/0/name");
}
