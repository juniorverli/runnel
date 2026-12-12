use super::*;
use serde_json::json;

fn schema() -> Value {
    json!({
        "type": "object",
        "required": ["id", "name"],
        "properties": {
            "id": {"type": "integer"},
            "name": {"type": "string"},
            "note": {"type": ["string", "null"]},
            "price": {"type": "number"},
            "exact": {"type": "number", "format": "decimal", "x-runnel-precision": 20, "x-runnel-scale": 4},
            "active": {"type": "boolean"},
            "born": {"type": "string", "format": "date"},
            "seen_at": {"type": "string", "format": "date-time"},
            "local_at": {"type": "string", "format": "date-time-local"},
            "at_time": {"type": "string", "format": "time"},
            "tags": {"type": "array", "items": {"type": "string"}},
            "extra": {"type": "object"},
            "either": {"type": ["string", "integer"]},
            "open": {}
        }
    })
}

fn kinds() -> Vec<(String, ColumnKind, bool)> {
    project_columns(&schema())
        .expect("projects")
        .into_iter()
        .map(|column| (column.name, column.kind, column.not_null))
        .collect()
}

fn kind_of(name: &str) -> ColumnKind {
    kinds()
        .into_iter()
        .find(|(column, _, _)| column == name)
        .expect("column present")
        .1
}

#[test]
fn every_declared_type_maps_to_its_postgres_type() {
    assert_eq!(kind_of("id"), ColumnKind::BigInt);
    assert_eq!(kind_of("name"), ColumnKind::Text);
    assert_eq!(kind_of("note"), ColumnKind::Text);
    assert_eq!(kind_of("price"), ColumnKind::Numeric);
    assert_eq!(
        kind_of("exact"),
        ColumnKind::Decimal {
            precision: 20,
            scale: 4
        }
    );
    assert_eq!(kind_of("active"), ColumnKind::Boolean);
    assert_eq!(kind_of("born"), ColumnKind::Date);
    assert_eq!(kind_of("seen_at"), ColumnKind::TimestampTz);
    assert_eq!(kind_of("local_at"), ColumnKind::Timestamp);
    assert_eq!(kind_of("at_time"), ColumnKind::Time);
    assert_eq!(kind_of("tags"), ColumnKind::Jsonb);
    assert_eq!(kind_of("extra"), ColumnKind::Jsonb);
    assert_eq!(kind_of("either"), ColumnKind::Jsonb);
    assert_eq!(kind_of("open"), ColumnKind::Jsonb);
}

#[test]
fn required_and_nullable_decide_not_null() {
    let columns = kinds();
    let not_null = |name: &str| columns.iter().find(|(n, _, _)| n == name).unwrap().2;
    assert!(not_null("id"));
    assert!(not_null("name"));
    assert!(!not_null("note"));
    assert!(!not_null("price"));
}

#[test]
fn a_required_nullable_property_stays_nullable() {
    let schema = json!({
        "type": "object",
        "required": ["a"],
        "properties": {"a": {"type": ["integer", "null"]}}
    });
    let columns = project_columns(&schema).unwrap();
    assert!(!columns[0].not_null);
}

#[test]
fn type_spellings_match_what_the_catalog_reports() {
    assert_eq!(ColumnKind::Timestamp.sql(), "timestamp without time zone");
    assert_eq!(ColumnKind::TimestampTz.sql(), "timestamp with time zone");
    assert_eq!(ColumnKind::Time.sql(), "time without time zone");
    assert_eq!(
        ColumnKind::Decimal {
            precision: 20,
            scale: 4
        }
        .sql(),
        "numeric(20,4)"
    );
}

#[test]
fn references_resolve_and_loops_are_refused() {
    let resolved = json!({
        "type": "object",
        "definitions": {"id": {"type": "integer"}},
        "properties": {"a": {"$ref": "#/definitions/id"}}
    });
    assert_eq!(
        project_columns(&resolved).unwrap()[0].kind,
        ColumnKind::BigInt
    );
    let looping = json!({
        "type": "object",
        "definitions": {"a": {"$ref": "#/definitions/a"}},
        "properties": {"a": {"$ref": "#/definitions/a"}}
    });
    assert_eq!(
        project_columns(&looping).unwrap_err(),
        "/schema/properties/a"
    );
}

#[test]
fn hostile_and_reserved_names_are_refused_with_their_pointer() {
    for name in [
        "",
        "a\0b",
        PAYLOAD_COLUMN,
        runnel_core::output_contract::RETIRED_ORDINAL_COLUMN,
        runnel_core::output_contract::RAW_ID_COLUMN,
        runnel_core::output_contract::RESERVED_CDC_PREFIX,
        "_runnel_anything",
    ] {
        let schema = json!({"type": "object", "properties": {name: {"type": "string"}}});
        assert!(project_columns(&schema).is_err(), "name {name:?}");
    }
    let long = "x".repeat(64);
    let schema = json!({"type": "object", "properties": {long: {"type": "string"}}});
    assert!(project_columns(&schema).is_err());
    // Quotes, semicolons, spaces and keywords are fine: they are quoted, never spliced.
    let odd = [
        "select",
        "a\"b",
        "x; DROP TABLE y",
        "with space",
        "Ünï",
        "a/b",
    ];
    for name in odd {
        let schema = json!({"type": "object", "properties": {name: {"type": "string"}}});
        assert!(project_columns(&schema).is_ok(), "name {name:?}");
    }
}

#[test]
fn a_schema_that_is_not_an_object_schema_is_refused() {
    assert_eq!(
        project_columns(&json!({"type": "array"})).unwrap_err(),
        "/schema/type"
    );
    assert_eq!(project_columns(&json!(3)).unwrap_err(), "/schema");
}

fn encode(record: &Value, ordinal: u64) -> Result<String, EncodeError> {
    let columns = project_columns(&schema()).unwrap();
    let encoder = RowEncoder::new(&columns);
    let mut out = Vec::new();
    let context = runnel_core::output_contract::conformance::context();
    let canonical = runnel_core::output_contract::canonical_json(record).unwrap();
    let control = runnel_core::output_contract::ControlValues::derive(
        &runnel_core::output_contract::RowInput {
            context: Some(&context),
            stream_index: 0,
            record_index: usize::try_from(ordinal).unwrap(),
            canonical: &canonical,
            content_identity: false,
            extracted_at: context.extracted_at,
            changes: &[],
        },
    )
    .unwrap();
    encoder.encode(record, &control, ordinal, &mut out)?;
    Ok(String::from_utf8(out).unwrap())
}

/// The text of the cell of `name` in a row: the columns are in the order the projection returns.
fn cell(row: &str, name: &str) -> String {
    let columns = project_columns(&schema()).unwrap();
    let at = columns
        .iter()
        .position(|column| column.name == name)
        .expect("column present");
    row.trim_end_matches('\n')
        .split('\t')
        .nth(at)
        .expect("cell present")
        .to_owned()
}

#[test]
fn a_row_has_every_column_the_payload_the_control_columns_and_the_ordinal() {
    let row = encode(&json!({"id": 7, "name": "a"}), 3).unwrap();
    // 14 declared columns, payload, five control columns and the ordinal: 20 tabs.
    assert_eq!(row.matches('\t').count(), 20);
    assert_eq!(cell(&row, "id"), "7");
    assert_eq!(cell(&row, "name"), "a");
    assert_eq!(cell(&row, "note"), "\\N");
    assert!(row.ends_with("\t3\n"), "{row}");
    let raw_id =
        runnel_core::output_contract::conformance::expected(3, "{\"id\":7,\"name\":\"a\"}")
            .raw_id
            .to_string();
    assert!(row.contains(&raw_id), "{row}");
    assert!(row.contains("2026-11-18T10:30:00.000000Z"), "{row}");
}

#[test]
fn the_payload_holds_the_whole_record_and_nothing_is_lost() {
    let row = encode(
        &json!({"id": 1, "name": "a", "zeta": [1, 2], "alpha": null}),
        0,
    )
    .unwrap();
    assert!(
        row.contains("{\"alpha\":null,\"id\":1,\"name\":\"a\",\"zeta\":[1,2]}"),
        "{row}"
    );
}

#[test]
fn text_is_escaped_for_copy() {
    let row = encode(&json!({"id": 1, "name": "a\tb\nc\\d\re"}), 0).unwrap();
    assert_eq!(cell(&row, "name"), "a\\tb\\nc\\\\d\\re", "{row}");
}

#[test]
fn nul_is_refused_in_text_and_inside_json() {
    let error = encode(&json!({"id": 1, "name": "a\u{0}b"}), 0).unwrap_err();
    assert_eq!(error.column, "name");
    assert_eq!(error.reason, "nul_in_text");
    let error = encode(&json!({"id": 1, "name": "a", "extra": {"k": "a\u{0}"}}), 0).unwrap_err();
    assert_eq!(error.column, "extra");
}

#[test]
fn decimals_pass_as_exact_text() {
    let row = encode(
        &json!({"id": 1, "name": "a", "price": "123456789012345678901234567890.123456789", "exact": "-0.0001"}),
        0,
    )
    .unwrap();
    assert!(row.contains("123456789012345678901234567890.123456789"));
    assert!(row.contains("-0.0001"));
}

#[test]
fn values_the_column_cannot_hold_are_refused_without_the_value() {
    for (field, value, reason) in [
        ("id", json!("12x"), "not_an_integer"),
        ("id", json!(true), "not_an_integer"),
        ("price", json!("NaN"), "not_a_number"),
        ("price", json!("1e"), "not_a_number"),
        ("active", json!("yes"), "not_a_boolean"),
        ("born", json!("2024-13-01"), "not_a_date"),
        ("seen_at", json!("2024-01-01T00:00:00"), "not_a_timestamp"),
        (
            "local_at",
            json!("2024-01-01T00:00:00Z"),
            "not_a_local_timestamp",
        ),
        ("at_time", json!("25:00:00"), "not_a_time"),
    ] {
        let mut record = json!({"id": 1, "name": "a"});
        record[field] = value;
        let error = encode(&record, 0).unwrap_err();
        assert_eq!(error.column, field);
        assert_eq!(error.reason, reason, "{field}");
    }
}

#[test]
fn timestamps_with_and_without_zone_keep_their_text() {
    let row = encode(
        &json!({"id": 1, "name": "a", "seen_at": "2024-05-06T07:08:09.123456+02:00", "local_at": "2024-05-06T07:08:09.5"}),
        0,
    )
    .unwrap();
    assert!(row.contains("2024-05-06T07:08:09.123456+02:00"));
    assert!(row.contains("2024-05-06T07:08:09.5"));
}

#[test]
fn a_record_that_is_not_an_object_is_refused() {
    let error = encode(&json!([1]), 0).unwrap_err();
    assert_eq!(error.reason, "record_not_an_object");
}

#[test]
fn identifier_limits_are_in_bytes() {
    assert_eq!(identifier_error(""), Some("empty"));
    assert_eq!(identifier_error("a\0"), Some("nul"));
    assert_eq!(identifier_error(&"x".repeat(63)), None);
    assert_eq!(identifier_error(&"x".repeat(64)), Some("too_long"));
    // 32 two-byte characters are 64 bytes.
    assert_eq!(identifier_error(&"é".repeat(32)), Some("too_long"));
}

#[test]
fn a_retried_attempt_encodes_the_same_bytes() {
    // The attempt differs; the run, the stream, the ordinal and the durable instants do not.
    let columns = project_columns(&schema()).unwrap();
    let encoder = RowEncoder::new(&columns);
    let record = json!({"id": 1, "name": "a"});
    let canonical = runnel_core::output_contract::canonical_json(&record).unwrap();
    let encode_under = |attempt: &str| {
        let mut context = runnel_core::output_contract::conformance::context();
        context.attempt_id = attempt.to_owned();
        let control = runnel_core::output_contract::ControlValues::derive(
            &runnel_core::output_contract::RowInput {
                context: Some(&context),
                stream_index: 0,
                record_index: 4,
                canonical: &canonical,
                content_identity: false,
                extracted_at: context.extracted_at,
                changes: &[],
            },
        )
        .unwrap();
        let mut out = Vec::new();
        encoder.encode(&record, &control, 4, &mut out).unwrap();
        out
    };
    assert_eq!(encode_under("attempt-1"), encode_under("attempt-2"));
}
