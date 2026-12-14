use super::*;
use serde_json::json;

fn codes(destination: &Value) -> Vec<&'static str> {
    let mut errors = Vec::new();
    validate_iceberg(destination, 1, &mut errors);
    errors.iter().map(|error| error.code).collect()
}

fn iceberg_destination() -> Value {
    json!({
        "type": "gcs",
        "bucket": "warehouse-bucket",
        "format": "parquet",
        "write_mode": "append",
        "table": "iceberg",
        "iceberg": {
            "catalog": {
                "type": "biglake",
                "uri": "https://biglake.googleapis.com/iceberg/v1/restcatalog",
                "warehouse": "gs://warehouse-bucket/warehouse"
            },
            "namespace": "raw",
            "table": "example_records"
        }
    })
}

#[test]
fn files_table_needs_no_iceberg_settings() {
    assert!(codes(&json!({"format": "avro", "write_mode": "append"})).is_empty());
    assert!(codes(&json!({"table": "files", "format": "avro"})).is_empty());
}

#[test]
fn a_complete_biglake_iceberg_destination_is_accepted() {
    assert!(codes(&iceberg_destination()).is_empty());
    let mut overwrite = iceberg_destination();
    overwrite["write_mode"] = json!("overwrite_deduped");
    assert!(codes(&overwrite).is_empty());
}

#[test]
fn iceberg_refuses_avro_append_deduped_and_stream_partitioning() {
    let mut avro = iceberg_destination();
    avro["format"] = json!("avro");
    assert_eq!(codes(&avro), ["RNL-DESTINATION-ICEBERG-FORMAT-INVALID"]);
    let mut csv = iceberg_destination();
    csv["format"] = json!("csv");
    assert_eq!(codes(&csv), ["RNL-DESTINATION-ICEBERG-FORMAT-INVALID"]);
    let mut orc = iceberg_destination();
    orc["format"] = json!("orc");
    assert_eq!(codes(&orc), ["RNL-DESTINATION-ICEBERG-FORMAT-INVALID"]);
    let mut deferred = iceberg_destination();
    deferred["write_mode"] = json!("append_deduped");
    deferred["compact_every_runs"] = json!(2);
    assert_eq!(
        codes(&deferred),
        ["RNL-DESTINATION-ICEBERG-COMPACTION-INVALID"]
    );
    let mut deduped = iceberg_destination();
    deduped["write_mode"] = json!("append_deduped");
    assert!(codes(&deduped).is_empty());
    let mut unknown_mode = iceberg_destination();
    unknown_mode["write_mode"] = json!("merge");
    assert_eq!(
        codes(&unknown_mode),
        ["RNL-DESTINATION-ICEBERG-WRITE-MODE-INVALID"]
    );
    let mut partitioned = iceberg_destination();
    partitioned["date_partitioning"] = json!({"source_path": ["x"], "source_type": "date"});
    assert!(
        codes(&partitioned).is_empty(),
        "a top-level date partition is accepted"
    );
    partitioned["stream_overrides"] =
        json!({"stream_0": {"date_partitioning": {"source_path": ["x"], "source_type": "date"}}});
    assert_eq!(
        codes(&partitioned),
        ["RNL-DESTINATION-ICEBERG-PARTITIONING-INVALID"]
    );
    partitioned["stream_overrides"] = json!({"stream_0": {"date_partitioning": null}});
    assert_eq!(
        codes(&partitioned),
        ["RNL-DESTINATION-ICEBERG-PARTITIONING-INVALID"],
        "a null override still names the partitioning"
    );
}

#[test]
fn iceberg_requires_a_biglake_catalog_with_https_and_gs_warehouse() {
    let mut polaris = iceberg_destination();
    polaris["iceberg"]["catalog"]["type"] = json!("polaris");
    assert_eq!(codes(&polaris), ["RNL-DESTINATION-ICEBERG-CATALOG-INVALID"]);
    let mut plain_http = iceberg_destination();
    plain_http["iceberg"]["catalog"]["uri"] = json!("http://catalog.example");
    assert_eq!(
        codes(&plain_http),
        ["RNL-DESTINATION-ICEBERG-CATALOG-INVALID"]
    );
    let mut empty = iceberg_destination();
    empty["iceberg"]["catalog"]["warehouse"] = json!("  ");
    assert_eq!(codes(&empty), ["RNL-DESTINATION-ICEBERG-CATALOG-INVALID"]);
}

#[cfg(feature = "publish")]
#[test]
fn every_control_column_has_a_reserved_field_id() {
    use runnel_formats::iceberg::{RUNNEL_FIELD_ID_BASE, reserved_field_id};
    assert_eq!(
        reserved_field_id("_runnel_raw_id"),
        Some(RUNNEL_FIELD_ID_BASE)
    );
    assert_eq!(
        reserved_field_id("_runnel_extracted_at"),
        Some(RUNNEL_FIELD_ID_BASE + 2)
    );
    for name in MetadataNames::new().all() {
        assert!(
            reserved_field_id(name).is_some(),
            "{name} has a reserved ID"
        );
    }
}

#[test]
fn control_columns_are_added_to_the_table_schema() {
    let base =
        json!({"type": "object", "properties": {"id": {"type": "integer"}}, "required": ["id"]});
    let profiled = with_control_columns(&base);
    let properties = profiled["properties"].as_object().unwrap();
    for name in [
        "_runnel_raw_id",
        "_runnel_generation_id",
        "_runnel_extracted_at",
        "_runnel_loaded_at",
        "_runnel_metadata_json",
    ] {
        assert!(properties.contains_key(name), "{name}");
    }
    assert_eq!(
        profiled["required"],
        json!([
            "id",
            "_runnel_raw_id",
            "_runnel_extracted_at",
            "_runnel_loaded_at",
            "_runnel_metadata_json"
        ])
    );
    // Applying the control columns twice adds nothing.
    assert_eq!(with_control_columns(&profiled), profiled);
}

#[test]
fn iceberg_publishes_exactly_one_selected_stream() {
    let mut errors = Vec::new();
    validate_iceberg(&iceberg_destination(), 2, &mut errors);
    let codes: Vec<&str> = errors.iter().map(|error| error.code).collect();
    assert_eq!(codes, ["RNL-DESTINATION-ICEBERG-STREAM-COUNT"]);
}

#[test]
fn iceberg_stream_count_validation_with_template() {
    let count_codes = |destination: &Value, selected: usize| {
        let mut errors = Vec::new();
        validate_iceberg(destination, selected, &mut errors);
        errors.iter().map(|error| error.code).collect::<Vec<_>>()
    };
    let mut templated = iceberg_destination();
    templated["iceberg"]["table"] = json!("ice_{stream}");
    assert!(count_codes(&templated, 1).is_empty());
    assert!(count_codes(&templated, 2).is_empty());
    assert_eq!(
        count_codes(&templated, 0),
        ["RNL-DESTINATION-ICEBERG-STREAM-COUNT"]
    );
    // A plain table still takes exactly one stream.
    assert_eq!(
        count_codes(&iceberg_destination(), 2),
        ["RNL-DESTINATION-ICEBERG-STREAM-COUNT"]
    );
    // A template with no or two placeholders, or text around it that is not an identifier, is refused.
    for table in [
        "ice_{streams}",
        "ice_{stream}_{stream}",
        "ice_{stream",
        "ice_}{",
        "ice.{stream}",
        "ice {stream}",
    ] {
        let mut bad = iceberg_destination();
        bad["iceberg"]["table"] = json!(table);
        assert_eq!(
            count_codes(&bad, 2),
            [
                "RNL-DESTINATION-ICEBERG-STREAM-COUNT",
                "RNL-DESTINATION-ICEBERG-IDENTIFIER-INVALID"
            ],
            "{table}"
        );
    }
    let mut long = iceberg_destination();
    long["iceberg"]["table"] = json!(format!("{}{{stream}}", "p".repeat(128)));
    assert_eq!(
        count_codes(&long, 1),
        ["RNL-DESTINATION-ICEBERG-IDENTIFIER-INVALID"]
    );
}

#[test]
fn a_namespace_has_up_to_eight_levels_and_a_table_has_one() {
    assert!(is_namespace("raw"));
    assert!(is_namespace("area.sales.eu"));
    assert!(is_namespace("l.l.l.l.l.l.l.l"));
    for refused in ["", ".", "a.", ".a", "a..b", "a b", "l.l.l.l.l.l.l.l.l"] {
        assert!(!is_namespace(refused), "{refused:?}");
    }
    let mut nested = iceberg_destination();
    nested["iceberg"]["catalog"] = json!({
        "type": "rest",
        "uri": "https://catalog.example.com/api/catalog"
    });
    nested["iceberg"]["namespace"] = json!("area.sales");
    assert!(codes(&nested).is_empty());
    // The table name stays one identifier: a dot is refused there.
    nested["iceberg"]["table"] = json!("sales.orders");
    assert_eq!(
        codes(&nested),
        ["RNL-DESTINATION-ICEBERG-IDENTIFIER-INVALID"]
    );
}

#[test]
fn iceberg_names_are_identifiers_and_the_block_is_required() {
    let mut dotted = iceberg_destination();
    dotted["iceberg"]["table"] = json!("example.records");
    assert_eq!(
        codes(&dotted),
        ["RNL-DESTINATION-ICEBERG-IDENTIFIER-INVALID"]
    );
    let mut missing = iceberg_destination();
    missing.as_object_mut().unwrap().remove("iceberg");
    assert_eq!(codes(&missing), ["RNL-DESTINATION-ICEBERG-INVALID"]);
    let mut unknown = iceberg_destination();
    unknown["table"] = json!("hive");
    assert_eq!(codes(&unknown), ["RNL-DESTINATION-TABLE-INVALID"]);
}
