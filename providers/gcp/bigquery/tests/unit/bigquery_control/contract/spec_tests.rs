use super::*;

#[test]
fn bigquery_spec_accepts_its_required_configuration_and_declared_defaults() {
    let spec = BigQueryDestinationContract
        .specification()
        .expect("BigQuery exposes a destination specification");
    let schema = &spec["connection_specification"];
    let validator = jsonschema::validator_for(schema).unwrap();
    let valid = serde_json::json!({
        "type":"bigquery","project_id":"runnel-project1","dataset_id":"analytics_1",
        "location":"US","table_prefix":"runnel","write_mode":"append",
        "schema":{"type":"object"}
    });
    assert!(validator.is_valid(&valid));
    assert!(schema["properties"].get("column_profile").is_none());
    assert!(schema["properties"].get("record_layout").is_none());

    let mut invalid = valid;
    invalid["project_id"] = serde_json::json!("Runnel-Project");
    assert!(!validator.is_valid(&invalid));
}
#[test]
fn generated_spec_and_registered_operations_accept_dedup_and_reject_removed_fields() {
    use runnel_core::destinations::{DestinationOperation, preflight_operation};
    register().unwrap();
    let spec = runnel_core::destinations::specification("bigquery").unwrap();
    let validator = jsonschema::validator_for(&spec["connection_specification"]).unwrap();
    let mut config = serde_json::json!({
        "type":"bigquery", "project_id":"runnel-project1", "dataset_id":"analytics_1",
        "location":"US", "table_prefix":"runnel", "write_mode":"overwrite_deduped",
        "schema":{"type":"object"}
    });
    assert!(validator.is_valid(&config));
    assert!(preflight_operation("bigquery", DestinationOperation::NativeRun, &config, &[]).is_ok());
    config["record_layout"] = serde_json::json!("direct");
    assert!(!validator.is_valid(&config));
    assert_eq!(
        spec["operation_capabilities"]["native_run"]["checkpoint"],
        "with_run"
    );
    assert!(spec["operation_capabilities"]["protocol_write"].is_null());
}
