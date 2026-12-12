use super::*;
use crate::bigquery_planner::tests::*;
use crate::bigquery_planner::*;
use serde_json::json;

#[test]
fn a_nullable_flag_and_a_null_union_project_to_the_same_field() {
    // A required column written `{"type":"integer","nullable":true}` is as nullable as
    // `{"type":["integer","null"]}`: BigQuery's mode is NULLABLE for both.
    let project = |property: Value| {
        project_schema(&json!({
            "type":"object","required":["count"],"properties":{"count":property}
        }))
        .unwrap()
    };
    let union_form = project(json!({"type":["integer","null"]}));
    let flag_form = project(json!({"type":"integer","nullable":true}));
    assert_eq!(flag_form, union_form);
    assert_eq!(flag_form[0].field_type, "INT64");
    assert_eq!(flag_form[0].mode, "NULLABLE");
}

#[test]
fn rejects_incompatible_projected_types_and_uses_property_format_only() {
    for property in [
        json!({"type":["string","integer"]}),
        json!({"type":"string","allOf":[{"type":"integer"}]}),
    ] {
        let schema = json!({"type":"object","properties":{"value":property}});
        assert_eq!(
            project_schema(&schema).unwrap_err().path,
            "/properties/value"
        );
    }
    let schema = json!({
        "type":"object","format":"date",
        "properties":{"plain":{"type":"string"},"date":{"type":"string","format":"date"}}
    });
    let fields = project_schema(&schema).unwrap();
    assert_eq!(
        fields
            .iter()
            .find(|field| field.name == "plain")
            .unwrap()
            .field_type,
        "STRING"
    );
    assert_eq!(
        fields
            .iter()
            .find(|field| field.name == "date")
            .unwrap()
            .field_type,
        "DATE"
    );
}

#[test]
fn dedup_requires_nonnullable_required_keys_and_at_most_three_keys() {
    let mut nullable = destination_config("append_deduped");
    nullable["schema"]["properties"]["id"]["type"] = json!(["integer", "null"]);
    assert!(
        DestinationConfig::parse(&nullable)
            .unwrap()
            .plan_stream(
                "conn",
                "incremental",
                "items",
                "stage",
                &["id".into()],
                None
            )
            .is_err()
    );

    let mut optional = destination_config("append_deduped");
    optional["schema"]["required"] = json!([]);
    assert!(
        DestinationConfig::parse(&optional)
            .unwrap()
            .plan_stream(
                "conn",
                "incremental",
                "items",
                "stage",
                &["id".into()],
                None
            )
            .is_err()
    );

    let mut many_keys = destination_config("append");
    many_keys["schema"]["properties"] = json!({
        "id":{"type":"integer"},"k2":{"type":"string"},"k3":{"type":"string"},"k4":{"type":"string"},"payload":{"type":"object"}
    });
    many_keys["schema"]["required"] = json!(["id", "k2", "k3", "k4"]);
    let config = DestinationConfig::parse(&many_keys).unwrap();
    assert_eq!(
        config
            .table_definition(&["id".into(), "k2".into(), "k3".into(), "k4".into()])
            .unwrap_err()
            .path,
        "/primary_key"
    );
}

#[test]
fn configured_bigquery_destination_builds_native_ddl_staging_and_write_plan() {
    let mut config_value = destination_config("append_deduped");
    config_value["schema"]["properties"]["created_at"] =
        json!({"type":"string","format":"date-time"});
    config_value["schema"]["required"]
        .as_array_mut()
        .unwrap()
        .push(json!("created_at"));
    let config = DestinationConfig::parse(&config_value).unwrap();
    let key = vec!["id".to_owned()];
    let definition = config.table_definition(&key).unwrap();
    assert_eq!(
        definition["timePartitioning"],
        json!({"type":"DAY","field":"_runnel_extracted_at"})
    );
    assert_eq!(
        definition["clustering"]["fields"],
        json!(["_runnel_extracted_at", "id"])
    );
    let staging = config.staging_definition(&key).unwrap();
    assert_eq!(
        staging["schema"]["fields"]
            .as_array()
            .unwrap()
            .last()
            .unwrap(),
        &json!({"name":"_runnel_stage_ordinal","type":"INT64","mode":"REQUIRED"})
    );
    let plan = config
        .plan_stream(
            "conn",
            "incremental",
            "[null,\"items\"]",
            "stage_run_1",
            &key,
            None,
        )
        .unwrap();
    assert!(plan.sql.contains("BEGIN TRANSACTION"));
    assert!(plan.sql.contains("MERGE") || plan.sql.contains("DELETE FROM"));
    assert_eq!(
        plan.target.table,
        config
            .table_for_stream("conn", "[null,\"items\"]")
            .unwrap()
            .table
    );
}

#[test]
fn projects_airbyte_bigquery_native_types_and_nullability() {
    let schema = json!({
        "type":"object",
        "required":["id","created_at"],
        "properties": {
            "id":{"type":"integer"},
            "amount":{"type":"number"},
            "active":{"type":"boolean"},
            "created_at":{"type":"string","format":"date-time"},
            "birth_date":{"type":"string","format":"date"},
            "payload":{"type":"object"},
            "items":{"type":"array","items":{"type":"string"}},
            "nullable":{"type":["string","null"]}
            ,"nullable_reversed":{"type":["null","integer"]}
        }
    });
    let fields = project_schema(&schema).unwrap();
    let field = |name: &str| fields.iter().find(|item| item.name == name).unwrap();
    assert_eq!(
        (field("id").field_type, field("id").mode),
        ("INT64", "REQUIRED")
    );
    assert_eq!(field("amount").field_type, "NUMERIC");
    assert_eq!(field("active").field_type, "BOOL");
    assert_eq!(
        (field("created_at").field_type, field("created_at").mode),
        ("TIMESTAMP", "REQUIRED")
    );
    assert_eq!(field("birth_date").field_type, "DATE");
    assert_eq!(field("payload").field_type, "JSON");
    assert_eq!(field("items").field_type, "JSON");
    assert_eq!(field("nullable").mode, "NULLABLE");
    assert_eq!(field("nullable_reversed").field_type, "INT64");
}

#[test]
fn staging_schema_adds_required_ordinal_and_rejects_reserved_collisions() {
    let fields = project_schema(&json!({
        "type":"object",
        "required":["id"],
        "properties":{"id":{"type":"integer"},"payload":{"type":"object"}}
    }))
    .unwrap();
    let definition = staging_table_definition(&fields).unwrap();
    let schema_fields = definition["schema"]["fields"].as_array().unwrap();
    assert_eq!(schema_fields.len(), 3);
    assert_eq!(schema_fields[0]["name"], "id");
    assert_eq!(schema_fields[2]["name"], "_runnel_stage_ordinal");
    assert_eq!(schema_fields[2]["type"], "INT64");
    assert_eq!(schema_fields[2]["mode"], "REQUIRED");
    assert!(
        staging_table_definition(&[FieldSchema {
            name: "_runnel_stage_ordinal".into(),
            field_type: "INT64",
            mode: "REQUIRED"
        }])
        .is_err()
    );
}

#[test]
fn generates_runnel_metadata_schema_and_rejects_collisions() {
    let source = json!({"type":"object","properties":{"id":{"type":"integer"}}});
    let output = output_schema(&source).unwrap();
    assert!(output["properties"].get("_runnel_raw_id").is_some());
    assert!(output["properties"].get("_runnel_extracted_at").is_some());
    assert!(output["properties"].get("_runnel_generation_id").is_some());
    assert!(output["properties"].get("_runnel_metadata_json").is_some());
    assert!(output["properties"].get("_runnel_data_json").is_some());
    assert!(output["properties"].get("_runnel_loaded_at").is_some());
    // Every contract column is nullable: a reader finds a null in rows written before it existed.
    assert!(output.get("required").is_none());
    let collision = json!({"type":"object","properties":{"_runnel_raw_id":{"type":"string"}}});
    assert!(output_schema(&collision).is_err());
}

#[test]
fn projects_nullable_unions_and_local_references_but_rejects_external_cycles() {
    let schema = json!({
        "type":"object",
        "required":["identifier","maybe"],
        "properties": {
            "identifier":{"$ref":"#/definitions/id"},
            "maybe":{"anyOf":[{"type":"null"},{"type":"string"}]},
            "cycle":{"$ref":"#/definitions/cycle"},
            "external":{"$ref":"https://example.test/schema.json#/$defs/name"}
        },
        "definitions": {
            "id":{"type":"integer"},
            "cycle":{"$ref":"#/definitions/cycle"}
        }
    });
    assert_eq!(
        project_schema(&schema).unwrap_err().path,
        "/properties/cycle"
    );
    let valid = json!({
        "type":"object",
        "required":["identifier","maybe"],
        "properties": {
            "identifier":{"$ref":"#/definitions/id"},
            "maybe":{"anyOf":[{"type":"null"},{"type":"string"}]}
        },
        "definitions":{"id":{"type":"integer"}}
    });
    let fields = project_schema(&valid).unwrap();
    let identifier = fields
        .iter()
        .find(|field| field.name == "identifier")
        .unwrap();
    let maybe = fields.iter().find(|field| field.name == "maybe").unwrap();
    assert_eq!(
        (identifier.field_type, identifier.mode),
        ("INT64", "REQUIRED")
    );
    assert_eq!((maybe.field_type, maybe.mode), ("STRING", "NULLABLE"));
}

#[test]
fn complete_payload_is_reflected_in_physical_schema() {
    let source = json!({"type":"object","properties":{"id":{"type":"integer"}}});
    let direct = output_schema(&source).unwrap();
    let direct_fields = project_schema(&direct).unwrap();
    let payload = direct_fields
        .iter()
        .find(|field| field.name == "_runnel_data_json")
        .unwrap();
    assert_eq!((payload.field_type, payload.mode), ("STRING", "NULLABLE"));
    let collision = json!({"type":"object","properties":{"_runnel_data_json":{"type":"object"}}});
    assert!(output_schema(&collision).is_err());
}
