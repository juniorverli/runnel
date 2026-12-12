use super::*;

#[test]
fn an_output_run_key_follows_the_window_the_table_and_the_failed_count() {
    let key = |connection: &str, window: &str, n| output_run_id(connection, window, "d1", n);
    assert_eq!(key("c--a", "w1", 0), key("c--a", "w1", 0));
    assert_ne!(key("c--a", "w1", 0), key("c--a", "w1", 1));
    assert_ne!(key("c--a", "w1", 0), key("c--a", "w2", 0));
    assert_ne!(key("c--a", "w1", 0), key("c--b", "w1", 0));
    assert_ne!(
        output_run_id("c--a", "w1", "d1", 0),
        output_run_id("c--a", "w1", "d2", 0)
    );
}

#[test]
fn an_output_run_gets_a_stream_of_its_table_written_append_deduped_on_the_block_key() {
    let output = OutputSpec {
        table: "surveys".to_owned(),
        sql: String::new(),
        primary_key: vec!["id".to_owned()],
        order_by: None,
        schema: json!({"type": "object", "properties": {"id": {"type": "integer"}}}),
    };
    let destination = json!({
        "type": "gcs", "bucket": "b", "prefix": "p", "format": "parquet",
        "write_mode": "overwrite", "schema": {"type": "object"},
        "stream_schemas": {"surveys": output.schema, "other": {"type": "object"}},
        "stream_overrides": {"other": {"write_mode": "append"}},
    });
    let documents = output_documents("conn--surveys", &destination, &output);
    let connection: Value = serde_json::from_slice(&documents.connection).expect("json");
    assert_eq!(connection["id"], "conn--surveys");
    assert_eq!(
        connection["streams"],
        json!([{"name": "surveys", "sync_mode": "incremental"}])
    );
    assert_eq!(connection["output"]["write_mode"], "append_deduped");
    assert_eq!(connection["output"]["schema"], output.schema);
    assert!(connection["output"].get("stream_schemas").is_none());
    assert!(connection["output"].get("stream_overrides").is_none());
    assert_eq!(connection["destination"]["manifest"], "gcs");
    assert_eq!(connection["destination"]["config"]["bucket"], "b");
    assert!(
        connection["destination"]["config"]
            .get("write_mode")
            .is_none()
    );
    assert_eq!(connection["source"]["config"]["primary_key"], json!(["id"]));
    let family: Value = serde_json::from_slice(&documents.family).expect("json");
    assert_eq!(family["config"]["primary_key"], json!(["id"]));
}

#[test]
fn an_order_column_changes_the_definition_and_reaches_the_output_source() {
    let mut output = OutputSpec {
        table: "surveys".to_owned(),
        sql: "SELECT 1".to_owned(),
        primary_key: vec!["id".to_owned()],
        order_by: None,
        schema: json!({"type": "object", "properties": {
            "id": {"type": "integer"},
            "updated_at": {"type": "string", "format": "date-time"},
        }}),
    };
    let plain = output.definition_digest();
    output.order_by = Some("updated_at".to_owned());
    assert_ne!(output.definition_digest(), plain);
    let documents = output_documents("conn--surveys", &json!({"type": "gcs"}), &output);
    let connection: Value = serde_json::from_slice(&documents.connection).expect("json");
    assert_eq!(connection["source"]["config"]["order_by"], "updated_at");
    assert_eq!(connection["source"]["config"]["order_kind"], "date-time");
}

#[test]
fn several_iceberg_outputs_get_their_own_table() {
    let destination = json!({
        "type": "gcs", "bucket": "b", "prefix": "p", "format": "parquet",
        "table": "iceberg",
        "iceberg": {
            "catalog": {"type": "rest", "uri": "https://catalog.example.com/api"},
            "namespace": "derived", "table": "configured"
        }
    });
    let output = |table: &str| OutputSpec {
        table: table.to_owned(),
        sql: String::new(),
        primary_key: vec!["id".to_owned()],
        order_by: None,
        schema: json!({"type": "object", "properties": {"id": {"type": "integer"}}}),
    };
    let one = output_documents_for("conn--a", &destination, &output("a"), false);
    let one: Value = serde_json::from_slice(&one.connection).unwrap();
    assert_eq!(
        one["destination"]["config"]["iceberg"]["table"],
        "configured"
    );

    let several = output_documents_for("conn--b", &destination, &output("b"), true);
    let several: Value = serde_json::from_slice(&several.connection).unwrap();
    assert_eq!(several["destination"]["config"]["iceberg"]["table"], "b");
    assert_eq!(
        several["destination"]["config"]["iceberg"]["namespace"],
        "derived"
    );
}
