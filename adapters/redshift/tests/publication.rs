//! The pure parts of the Redshift destination: table names, the typed columns, the encoding of a
//! row, the staging statements and the destination document. The statements a run sends are
//! asserted in `runs.rs`. No test here needs the service.

use chrono::{DateTime, Utc};
use runnel_core::destinations::{StreamSelection, registered};
use runnel_core::mapping::RecordContext;
use runnel_core::output_contract::{CONTRACT_VERSION, CONTROL_COLUMNS, PAYLOAD_COLUMN};
use runnel_redshift::{
    Column, ColumnKind, MAX_BATCH_STATEMENTS, MAX_INSERT_BYTES, PublishError,
    check_destination_document, encode_redshift_row, format_identity, plan_tables, project_columns,
    staging_inserts, target_table,
};
use serde_json::{Value, json};

fn columns() -> Vec<Column> {
    project_columns(&json!({
        "type": "object",
        "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}
    }))
    .unwrap()
}

/// Finding 18: the format identity names the layout and the contract version, not a file format,
/// and the schema identity is the record schema, not the name of a database schema.
#[test]
fn the_output_identity_is_versioned() {
    assert_eq!(
        format_identity(),
        runnel_core::digest::sha256_hex(format!(
            "redshift-columns-v1:output-contract-v{CONTRACT_VERSION}"
        ))
    );
    runnel_redshift::register().unwrap();
    let contract = &registered("redshift").unwrap().contract;
    let identity = |schema: Value| {
        let mut document = destination();
        document["schema"] = schema;
        contract.load(&document).unwrap().output_identity()
    };
    let one = identity(json!({"type": "object", "properties": {"id": {"type": "integer"}}}));
    let other = identity(json!({"type": "object", "properties": {"id": {"type": "string"}}}));
    assert_eq!(one.format, format_identity());
    assert_ne!(one.schema, other.schema);
    assert_ne!(one.schema, "analytics");
}

/// Finding 11: the namespace is part of the table name, and two streams that would still share a
/// table are refused before anything is read or written.
#[test]
fn the_namespace_is_part_of_the_table_name() {
    assert_eq!(target_table("[null,\"orders\"]"), "orders");
    assert_eq!(target_table("[\"sales\",\"orders\"]"), "sales_orders");
    let keys = vec![
        "[\"sales\",\"orders\"]".to_owned(),
        "[\"billing\",\"orders\"]".to_owned(),
    ];
    let tables = plan_tables(&keys, "nonce").unwrap();
    assert_eq!(tables[0].0, "sales_orders");
    assert_eq!(tables[1].0, "billing_orders");
    assert_ne!(tables[0].1, tables[1].1);

    // The service folds identifiers to lower case, and a namespace can make two names meet.
    for colliding in [
        ["[null,\"Orders\"]", "[null,\"orders\"]"],
        ["[\"a\",\"b_c\"]", "[\"a_b\",\"c\"]"],
    ] {
        let keys: Vec<String> = colliding.iter().map(|key| (*key).to_owned()).collect();
        assert_eq!(
            plan_tables(&keys, "nonce"),
            Err(PublishError::TableNameConflict)
        );
    }
    for invalid in ["[null,\"_runnel_stage_x\"]", "[null,\"\"]"] {
        assert_eq!(
            plan_tables(&[invalid.to_owned()], "nonce"),
            Err(PublishError::TableNameInvalid)
        );
    }
    let long = format!("[null,\"{}\"]", "t".repeat(128));
    assert_eq!(
        plan_tables(&[long], "nonce"),
        Err(PublishError::TableNameInvalid)
    );
}

/// Finding 22: the declared fields are typed columns, in front of the payload and the control
/// columns in the order of the contract.
#[test]
fn the_declared_fields_are_typed_columns() {
    let columns = project_columns(&json!({
        "type": "object",
        "properties": {
            "active": {"type": ["boolean", "null"]},
            "amount": {"type": "number", "format": "decimal", "x-runnel-precision": 12, "x-runnel-scale": 2},
            "born": {"type": "string", "format": "date"},
            "id": {"type": "integer"},
            "ratio": {"type": "number"},
            "seen": {"type": "string", "format": "date-time"},
            "tags": {"type": "array"},
            "title": {"type": "string"}
        }
    }))
    .unwrap();
    let kind = |name: &str| columns.iter().find(|c| c.name == name).unwrap().kind;
    assert_eq!(kind("active"), ColumnKind::Boolean);
    assert_eq!(
        kind("amount"),
        ColumnKind::Decimal {
            precision: 12,
            scale: 2
        }
    );
    assert_eq!(kind("born"), ColumnKind::Date);
    assert_eq!(kind("id"), ColumnKind::BigInt);
    assert_eq!(kind("ratio"), ColumnKind::Double);
    assert_eq!(kind("seen"), ColumnKind::TimestampTz);
    assert_eq!(kind("tags"), ColumnKind::Json);
    assert_eq!(kind("title"), ColumnKind::Text);
    let contract: Vec<&str> = columns[8..].iter().map(|c| c.name.as_str()).collect();
    let mut expected = vec![PAYLOAD_COLUMN];
    expected.extend(CONTROL_COLUMNS.iter().map(|column| column.name));
    assert_eq!(contract, expected);

    // A name the contract reserves, and two names the service folds into one, are refused.
    for properties in [
        json!({"_runnel_raw_id": {"type": "string"}}),
        json!({"Id": {"type": "integer"}, "id": {"type": "integer"}}),
    ] {
        assert!(project_columns(&json!({"type": "object", "properties": properties})).is_err());
    }
}

fn encode(columns: &[Column], record: &Value) -> Result<String, ()> {
    let at: DateTime<Utc> = DateTime::parse_from_rfc3339("2026-06-01T00:00:00Z")
        .unwrap()
        .into();
    let context = RecordContext {
        connection_id: "connection".to_owned(),
        stream_key: "[null,\"events\"]".to_owned(),
        record_offset: 0,
        generation_id: 3,
        extracted_at: at,
        loaded_at: at + chrono::Duration::seconds(2),
        run_id: "run-1".to_owned(),
        attempt_id: "attempt-2".to_owned(),
    };
    encode_redshift_row(columns, record, &context, 0, 0)
        .map(|(row, _)| row)
        .map_err(|_| ())
}

/// Finding 22: a row carries its typed values, and a value its column cannot hold is refused.
#[test]
fn a_row_holds_typed_values_and_refuses_what_does_not_fit() {
    let columns = project_columns(&json!({
        "type": "object",
        "properties": {
            "active": {"type": "boolean"},
            "born": {"type": "string", "format": "date"},
            "id": {"type": "integer"},
            "note": {"type": "string"},
            "seen": {"type": "string", "format": "date-time"}
        }
    }))
    .unwrap();
    let row = encode(
        &columns,
        &json!({
            "active": true,
            "born": "2024-02-29",
            "id": 7,
            "note": "it's",
            "seen": "2024-02-29T10:00:00+02:00",
            "undeclared": 1
        }),
    )
    .unwrap();
    assert!(
        row.starts_with(
            "(TRUE, CAST('2024-02-29' AS DATE), 7, 'it''s', \
             CAST('2024-02-29T10:00:00.000000+02:00' AS TIMESTAMPTZ), "
        ),
        "{row}"
    );
    // An absent field is null, and the payload still holds the whole record.
    let row = encode(&columns, &json!({"id": 7})).unwrap();
    assert!(
        row.starts_with("(NULL, NULL, 7, NULL, NULL, '{\"id\":7}', "),
        "{row}"
    );

    // No escape rule of a string literal can change a text: one with a backslash or a control
    // character travels as the hexadecimal digits of its bytes.
    let row = encode(&columns, &json!({"note": "a\\b"})).unwrap();
    assert!(
        row.contains("FROM_VARBYTE(FROM_HEX('615c62'), 'utf8')"),
        "{row}"
    );
    assert!(!row.contains('\\'), "{row}");

    for refused in [
        json!({"id": "seven"}),
        json!({"id": 1.5}),
        json!({"id": 9_223_372_036_854_775_808_u64}),
        json!({"active": "yes"}),
        json!({"born": "2024-02-30"}),
        json!({"seen": "2024-02-29 10:00:00"}),
        json!({"note": "x".repeat(65_536)}),
        json!({"note": "nul\u{0}"}),
    ] {
        assert!(encode(&columns, &refused).is_err(), "{refused}");
    }
}

/// The staging statements stay under the size bound and no row is dropped or repeated.
#[test]
fn staging_statements_are_bounded_and_complete() {
    let row = format!("('{}')", "x".repeat(1000));
    let rows = vec![row.clone(); 200];
    let statements = staging_inserts("\"s\".\"stage\"", &columns(), &rows);
    assert!(statements.len() > 1);
    assert!(statements.iter().all(|sql| sql.len() <= MAX_INSERT_BYTES));
    let total: usize = statements.iter().map(|sql| sql.matches(&row).count()).sum();
    assert_eq!(total, rows.len());
    const { assert!(MAX_BATCH_STATEMENTS <= 40) };
}

fn destination() -> Value {
    json!({
        "type": "redshift",
        "region": "us-east-1",
        "database": "dev",
        "target_schema": "analytics",
        "workgroup_name": "workgroup",
        "s3_bucket": "bucket",
        "iam_role_arn": "arn:aws:iam::123456789012:role/RedshiftRead",
        "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
    })
}

fn selection(index: usize, sync_mode: &str) -> StreamSelection {
    StreamSelection {
        index,
        name: Some(format!("stream_{index}")),
        sync_mode: Some(sync_mode.to_owned()),
        primary_key: Ok(None),
        cursor: None,
    }
}

/// Finding 7: an incremental stream appends and its cursor is stored by the publication. An
/// incremental selection needs `write_mode: append`; a full refresh takes either mode.
#[test]
fn an_incremental_stream_appends_and_a_full_refresh_overwrites_or_appends() {
    use runnel_core::commit::{SourceSyncMode, WriteMode};
    runnel_redshift::register().unwrap();
    let registration = registered("redshift").unwrap();
    let contract = &registration.contract;
    assert!(contract.supports_control_store());
    let both = [selection(0, "full_refresh"), selection(1, "incremental")];

    // The default mode is overwrite: it serves a full refresh and refuses an incremental stream.
    assert!(contract.validate(&destination(), &both[..1]).is_empty());
    let errors = contract.validate(&destination(), &both);
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].code, "RNL-SYNC-DESTINATION-INCOMPATIBLE");
    let loaded = contract.load(&destination()).unwrap();
    assert_eq!(
        loaded.write_mode(SourceSyncMode::FullRefresh).unwrap(),
        WriteMode::Overwrite
    );
    assert!(loaded.write_mode(SourceSyncMode::Incremental).is_err());

    let mut append = destination();
    append["write_mode"] = json!("append");
    assert!(contract.validate(&append, &both).is_empty());
    let loaded = contract.load(&append).unwrap();
    for source in [SourceSyncMode::FullRefresh, SourceSyncMode::Incremental] {
        assert_eq!(loaded.write_mode(source).unwrap(), WriteMode::Append);
    }

    let mut other = destination();
    other["write_mode"] = json!("merge");
    assert_eq!(
        check_destination_document(&other),
        Err("/write_mode".to_owned())
    );
}

/// Finding 22: `schema` is the record schema of the connection, as for every table destination,
/// and the database schema has a field of its own.
#[test]
fn the_document_takes_a_record_schema_and_a_target_schema() {
    assert_eq!(check_destination_document(&destination()), Ok(()));
    let mut document = destination();
    document.as_object_mut().unwrap().remove("schema");
    document.as_object_mut().unwrap().remove("target_schema");
    assert_eq!(check_destination_document(&document), Ok(()));

    let mut document = destination();
    document["target_schema"] = json!("not a schema");
    assert_eq!(
        check_destination_document(&document),
        Err("/target_schema".to_owned())
    );
    let mut document = destination();
    document["schema"] = json!("public");
    assert_eq!(
        check_destination_document(&document),
        Err("/schema".to_owned())
    );
    let mut document = destination();
    document["schema"] = json!({"type": "object", "properties": {"_runnel_x": {"type": "string"}}});
    assert_eq!(
        check_destination_document(&document),
        Err("/schema/properties/_runnel_x".to_owned())
    );
}
