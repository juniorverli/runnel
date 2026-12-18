use super::*;
use serde_json::json;

fn document() -> Value {
    json!({
        "type": "postgres",
        "host": "db.example.test",
        "database": "warehouse",
        "username": "loader",
        "password_secret": "projects/p/secrets/db-password",
        "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
    })
}

fn with(field: &str, value: Value) -> Value {
    let mut document = document();
    document[field] = value;
    document
}

fn without(field: &str) -> Value {
    let mut document = document();
    document.as_object_mut().unwrap().remove(field);
    document
}

#[test]
fn defaults_are_the_safe_ones() {
    let config = DestinationConfig::parse(&document()).unwrap();
    assert_eq!(config.port, 5432);
    assert!(config.reject_empty_overwrite);
    let opted_out =
        DestinationConfig::parse(&with("reject_empty_overwrite", json!(false))).unwrap();
    assert!(!opted_out.reject_empty_overwrite);
    assert_eq!(config.target_schema, "public");
    assert_eq!(config.table_prefix, "runnel");
    assert_eq!(config.write_mode, "overwrite");
    assert_eq!(config.ssl_mode, PostgresSslMode::VerifyFull);
}

#[test]
fn tls_may_be_turned_off_only_for_this_machine() {
    for host in ["localhost", "127.0.0.1", "::1"] {
        let mut document = with("ssl_mode", json!("disable"));
        document["host"] = json!(host);
        assert!(DestinationConfig::parse(&document).is_ok(), "{host}");
    }
    for host in ["db.example.test", "10.0.0.5", "localhost.example.test"] {
        let mut document = with("ssl_mode", json!("disable"));
        document["host"] = json!(host);
        assert_eq!(
            DestinationConfig::parse(&document).unwrap_err(),
            "/ssl_mode",
            "{host}"
        );
    }
}

#[test]
fn a_password_is_never_a_field_of_the_document() {
    assert_eq!(
        DestinationConfig::parse(&with("password", json!("hunter2"))).unwrap_err(),
        "/type"
    );
    assert_eq!(
        DestinationConfig::parse(&without("password_secret")).unwrap_err(),
        "/password_secret"
    );
}

#[test]
fn every_required_field_is_reported_by_its_pointer() {
    for field in ["host", "database", "username", "password_secret", "schema"] {
        assert_eq!(
            DestinationConfig::parse(&without(field)).unwrap_err(),
            format!("/{field}")
        );
    }
}

#[test]
fn ranges_and_shapes_are_checked() {
    for (field, value) in [
        ("port", json!(0)),
        ("port", json!(70000)),
        ("connect_timeout_seconds", json!(0)),
        ("statement_timeout_seconds", json!(100_000)),
        ("target_schema", json!("has space")),
        ("target_schema", json!("1starts_with_digit")),
        ("table_prefix", json!("bad-prefix")),
        ("table_prefix", json!("")),
        ("write_mode", json!("merge")),
        ("host", json!("bad host")),
    ] {
        let error = DestinationConfig::parse(&with(field, value.clone())).unwrap_err();
        assert_eq!(error, format!("/{field}"), "{field}={value}");
    }
}

#[test]
fn a_schema_that_cannot_become_columns_is_refused() {
    let schema =
        json!({"type": "object", "properties": {"_runnel_row_ordinal": {"type": "integer"}}});
    assert_eq!(
        DestinationConfig::parse(&with("schema", schema)).unwrap_err(),
        "/schema/properties/_runnel_row_ordinal"
    );
}

#[test]
fn table_names_flatten_namespace_and_stream_and_stay_in_bounds() {
    let config = DestinationConfig::parse(&document()).unwrap();
    assert_eq!(
        config.table_name("[null,\"orders\"]").unwrap(),
        "runnel_orders"
    );
    assert_eq!(
        config.table_name("[\"sales\",\"orders\"]").unwrap(),
        "runnel_sales_orders"
    );
    let long = format!("[null,\"{}\"]", "n".repeat(60));
    assert!(config.table_name(&long).is_err());
}

#[test]
fn a_stream_cannot_take_the_control_table_name() {
    let mut document = document();
    document["table_prefix"] = json!("runnel");
    let config = DestinationConfig::parse(&document).unwrap();
    // The prefix and an underscore always precede the stream, so the control table's own name is
    // reachable only by a prefix and stream that join to it exactly.
    let reached = config.table_name("[null,\"control_objects\"]");
    assert_eq!(reached, Err("table_name_conflict".to_owned()));
}

#[test]
fn the_commit_identity_ignores_how_to_reach_the_server() {
    let one = DestinationConfig::parse(&document()).unwrap();
    let mut other = document();
    other["host"] = json!("another.example.test");
    other["username"] = json!("someone_else");
    other["port"] = json!(6543);
    let other = DestinationConfig::parse(&other).unwrap();
    assert_eq!(
        one.commit_identity().unwrap(),
        other.commit_identity().unwrap()
    );
    let changed = DestinationConfig::parse(&with("table_prefix", json!("other"))).unwrap();
    assert_ne!(
        one.commit_identity().unwrap(),
        changed.commit_identity().unwrap()
    );
}

#[test]
fn the_modes_each_source_mode_may_use() {
    let mut document = document();
    let allowed = [
        ("append", SourceSyncMode::Incremental, true),
        ("append_deduped", SourceSyncMode::Incremental, true),
        ("overwrite", SourceSyncMode::FullRefresh, true),
        ("overwrite_deduped", SourceSyncMode::FullRefresh, true),
        ("append", SourceSyncMode::FullRefresh, true),
        ("overwrite", SourceSyncMode::Incremental, false),
        ("overwrite_deduped", SourceSyncMode::Incremental, false),
        ("append_deduped", SourceSyncMode::FullRefresh, false),
    ];
    for (mode, source, ok) in allowed {
        document["write_mode"] = json!(mode);
        let config = DestinationConfig::parse(&document).unwrap();
        assert_eq!(
            config.mode_for_source(source).is_ok(),
            ok,
            "{mode} {source:?}"
        );
    }
}

#[test]
fn only_one_top_level_segment_that_is_not_json_can_be_a_key() {
    let mut doc = document();
    doc["schema"] = json!({"type": "object", "properties": {
        "id": {"type": "integer"}, "body": {"type": "object"}
    }});
    let config = DestinationConfig::parse(&doc).unwrap();
    assert_eq!(config.key_column(&["id".to_owned()]), Some("id".to_owned()));
    assert_eq!(config.key_column(&["body".to_owned()]), None);
    assert_eq!(config.key_column(&["a".to_owned(), "b".to_owned()]), None);
    assert_eq!(config.key_column(&["missing".to_owned()]), None);
}

#[test]
fn an_earlier_contract_layout_has_another_format_identity() {
    let config = DestinationConfig::parse(&document()).unwrap();
    assert_ne!(
        config.output_identity().unwrap().format,
        runnel_core::digest::sha256_hex("postgres-typed-row-v1")
    );
}

fn repair_document(write_mode: &str) -> Value {
    json!({
        "type": "postgres",
        "host": "db.example.test",
        "database": "warehouse",
        "username": "loader",
        "password_secret": "projects/p/secrets/db-password",
        "write_mode": write_mode,
        "schema": {"type": "object", "properties": {
            "id": {"type": "integer"},
            "day": {"type": "string", "format": "date"},
            "seen_at": {"type": "string", "format": "date-time"},
            "note": {"type": "string"},
            "detail": {"type": "object"}
        }}
    })
}

#[test]
fn a_repair_needs_an_append_write_mode() {
    for mode in ["overwrite", "overwrite_deduped"] {
        let config = DestinationConfig::parse(&repair_document(mode)).unwrap();
        assert_eq!(
            config.repair_write_mode_supported(),
            Err("RNL-REPAIR-WRITE-MODE-UNSUPPORTED"),
            "{mode}"
        );
    }
    for mode in ["append", "append_deduped"] {
        let config = DestinationConfig::parse(&repair_document(mode)).unwrap();
        assert_eq!(config.repair_write_mode_supported(), Ok(()), "{mode}");
    }
}

#[test]
fn a_repair_without_deduplication_replaces_rows_by_a_date_or_timestamp_cursor() {
    use runnel_core::commit::RepairDedup;
    let config = DestinationConfig::parse(&repair_document("append")).unwrap();
    for cursor in ["day", "seen_at"] {
        assert_eq!(
            config.repair_columns_supported(RepairDedup::Replace, cursor, &[]),
            Ok(()),
            "{cursor}"
        );
    }
    for cursor in ["id", "note", "detail", "absent"] {
        assert_eq!(
            config.repair_columns_supported(RepairDedup::Replace, cursor, &[]),
            Err("RNL-REPAIR-CURSOR-COLUMN-TYPE"),
            "{cursor}"
        );
    }
}

#[test]
fn a_repair_that_compares_keys_needs_top_level_scalar_key_columns() {
    use runnel_core::commit::RepairDedup;
    let config = DestinationConfig::parse(&repair_document("append")).unwrap();
    let key = |path: &[&str]| {
        vec![
            path.iter()
                .map(|part| (*part).to_owned())
                .collect::<Vec<_>>(),
        ]
    };
    for dedup in [RepairDedup::SkipExisting, RepairDedup::WhenChanged] {
        assert_eq!(
            config.repair_columns_supported(dedup, "day", &key(&["id"])),
            Ok(())
        );
        for refused in [
            key(&["detail"]),
            key(&["id", "inner"]),
            key(&["absent"]),
            Vec::new(),
        ] {
            assert_eq!(
                config.repair_columns_supported(dedup, "day", &refused),
                Err("RNL-REPAIR-KEY-COLUMN"),
                "{refused:?}"
            );
        }
    }
}
