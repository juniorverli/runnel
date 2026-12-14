use super::*;
use crate::execution::SyncMode;
use serde_json::json;

fn any_identifier(name: &str) -> bool {
    !name.contains('`')
}

fn orders() -> SourceStreamDefinition {
    SourceStreamDefinition {
        name: "orders".into(),
        namespace: Some("public".into()),
        json_schema: Some(json!({
            "type": "object",
            "required": ["id", "total"],
            "properties": {
                "id": {"type": "integer"},
                "updated_at": {"type": "string"},
                "email": {"type": "string"},
                "total": {"type": "number"}
            }
        })),
        supported_sync_modes: vec![SyncMode::FullRefresh, SyncMode::Incremental],
        primary_key: vec![vec!["id".into()]],
        cursor_field: Some("updated_at".into()),
        cursor_kind: None,
        partitioned_cursor_state: false,
    }
}

fn names(items: &[&str]) -> Vec<String> {
    items.iter().map(|item| (*item).to_owned()).collect()
}

#[test]
fn an_entry_without_columns_reads_every_column() {
    let entry = json!({"name": "orders", "sync_mode": "full_refresh"});
    assert_eq!(parse(&entry, "/streams/0", &any_identifier).unwrap(), None);
}

#[test]
fn columns_are_a_non_empty_list_of_distinct_names_the_source_can_quote() {
    let ok = json!({"columns": ["id", "total"]});
    assert_eq!(
        parse(&ok, "/streams/0", &any_identifier).unwrap(),
        Some(names(&["id", "total"]))
    );
    for bad in [
        json!({"columns": []}),
        json!({"columns": "id"}),
        json!({"columns": [1]}),
        json!({"columns": [""]}),
        json!({"columns": ["id", "id"]}),
        json!({"columns": ["a`b"]}),
        json!({"columns": ["a\u{0}b"]}),
        json!({"columns": ["x".repeat(129)]}),
    ] {
        let error = parse(&bad, "/streams/0", &any_identifier).unwrap_err();
        assert_eq!(error.code, "RNL-COLUMNS-INVALID", "{bad}");
        assert!(error.path.starts_with("/streams/0/columns"), "{bad}");
    }
    let too_many =
        json!({"columns": (0..=MAX_COLUMNS).map(|n| format!("c{n}")).collect::<Vec<_>>()});
    assert_eq!(
        parse(&too_many, "/streams/0", &any_identifier)
            .unwrap_err()
            .code,
        "RNL-COLUMNS-INVALID"
    );
}

#[test]
fn an_unknown_column_is_refused_and_a_dropped_key_or_cursor_is_refused() {
    let definition = orders();
    check(
        &names(&["id", "updated_at", "total"]),
        &definition,
        false,
        "/streams/0",
    )
    .unwrap();
    let unknown = check(
        &names(&["id", "updated_at", "nope"]),
        &definition,
        false,
        "/streams/0",
    )
    .unwrap_err();
    assert_eq!(unknown.code, "RNL-COLUMNS-UNKNOWN");
    assert_eq!(unknown.path, "/streams/0/columns/2");
    let no_key = check(
        &names(&["updated_at", "total"]),
        &definition,
        false,
        "/streams/0",
    )
    .unwrap_err();
    assert_eq!(no_key.code, "RNL-COLUMNS-KEY-OMITTED");
    let no_cursor = check(&names(&["id", "total"]), &definition, false, "/streams/0").unwrap_err();
    assert_eq!(no_cursor.code, "RNL-COLUMNS-KEY-OMITTED");
}

#[test]
fn change_capture_does_not_need_the_cursor_column_but_still_needs_the_key() {
    let definition = orders();
    check(&names(&["id", "total"]), &definition, true, "/streams/0").unwrap();
    let no_key = check(&names(&["total"]), &definition, true, "/streams/0").unwrap_err();
    assert_eq!(no_key.code, "RNL-COLUMNS-KEY-OMITTED");
}

#[test]
fn a_stream_that_declares_no_properties_is_checked_for_its_key_only() {
    let mut definition = orders();
    definition.json_schema = Some(json!({"type": "object"}));
    check(
        &names(&["id", "updated_at", "anything"]),
        &definition,
        false,
        "/streams/0",
    )
    .unwrap();
    let no_key = check(&names(&["updated_at"]), &definition, false, "/streams/0").unwrap_err();
    assert_eq!(no_key.code, "RNL-COLUMNS-KEY-OMITTED");
}

#[test]
fn applying_columns_narrows_the_declared_schema_and_records_them_in_the_plan() {
    let pipeline = json!({"streams": [
        {"name": "orders", "sync_mode": "incremental", "columns": ["id", "updated_at", "total"]}
    ]});
    let selected = vec![SelectedSourceStream {
        source_index: 0,
        sync_mode: SyncMode::Incremental,
    }];
    let mut streams = vec![orders()];
    let mut plans = vec![json!({"table": "orders", "json_schema": streams[0].json_schema})];
    apply_column_selections(
        &pipeline,
        &selected,
        &mut streams,
        &mut plans,
        &any_identifier,
        false,
    )
    .unwrap();
    let schema = streams[0].json_schema.as_ref().unwrap();
    let mut properties: Vec<&String> = schema["properties"].as_object().unwrap().keys().collect();
    properties.sort();
    assert_eq!(properties, ["id", "total", "updated_at"]);
    assert_eq!(schema["required"], json!(["id", "total"]));
    assert_eq!(plans[0]["columns"], json!(["id", "updated_at", "total"]));
    assert!(plans[0]["json_schema"]["properties"].get("email").is_none());
    assert_eq!(
        from_plan(&plans[0]).unwrap(),
        Some(names(&["id", "updated_at", "total"]))
    );
}

#[test]
fn a_stream_without_columns_is_untouched() {
    let pipeline = json!({"streams": [{"name": "orders", "sync_mode": "full_refresh"}]});
    let selected = vec![SelectedSourceStream {
        source_index: 0,
        sync_mode: SyncMode::FullRefresh,
    }];
    let mut streams = vec![orders()];
    let before = streams[0].clone();
    let mut plans = vec![json!({"table": "orders"})];
    apply_column_selections(
        &pipeline,
        &selected,
        &mut streams,
        &mut plans,
        &any_identifier,
        false,
    )
    .unwrap();
    assert_eq!(streams[0], before);
    assert!(plans[0].get("columns").is_none());
    assert_eq!(from_plan(&plans[0]).unwrap(), None);
}

#[test]
fn a_plan_with_malformed_columns_is_a_defect() {
    assert!(from_plan(&json!({"columns": "id"})).is_err());
    assert!(from_plan(&json!({"columns": [1]})).is_err());
    assert_eq!(from_plan(&json!({"columns": null})).unwrap(), None);
}

#[test]
fn the_select_list_quotes_each_column_or_is_a_star() {
    let quote = |name: &str| format!("\"{name}\"");
    assert_eq!(select_list(None, &quote), "*");
    assert_eq!(
        select_list(Some(&names(&["id", "total"])), &quote),
        "\"id\", \"total\""
    );
}

#[test]
fn a_decoded_record_keeps_only_the_listed_keys() {
    let mut record =
        json!({"id": 1, "email": "a@example.test", "total": 2.5, "_runnel_cdc_op": "c"})
            .as_object()
            .unwrap()
            .clone();
    retain_record(&mut record, &names(&["id", "total"]));
    assert_eq!(
        Value::Object(record),
        json!({"id": 1, "total": 2.5, "_runnel_cdc_op": "c"})
    );
}
