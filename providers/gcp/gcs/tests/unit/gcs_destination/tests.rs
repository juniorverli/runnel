use super::*;
use runnel_core::destinations::{ControlStorage, DataStorage};
use runnel_core::mapping::Mapper;
use serde_json::json;

fn configuration() -> Value {
    json!({"type":"gcs","bucket":"fixture-bucket","prefix":"configured-base",
        "format":"avro","write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"}},"required":["id"]}})
}

#[test]
fn gcs_explicitly_declares_bounded_repartition_capability() {
    register_gcs().unwrap();
    let capability = runnel_core::destinations::repartition_capabilities("gcs").unwrap();
    assert_eq!(capability.formats, &["avro", "parquet"]);
    assert_eq!(capability.max_selected_streams, 1);
    assert!(capability.preserves_source_state && capability.same_namespace_only);
    assert_eq!(
        runnel_core::destinations::support_matrix()["gcs"]["repartition"],
        serde_json::to_value(capability).unwrap()
    );
}

#[test]
fn registered_gcs_preserves_object_mapping_identity_and_provider_uri() {
    register_gcs().unwrap();
    register_gcs().unwrap();
    let configuration = configuration();
    let loaded = GcsDestinationContract.load(&configuration).unwrap();
    let mapper = Mapper::compile_with_metadata(&configuration["schema"], "avro").unwrap();
    assert_eq!(loaded.output_identity(), mapper.identity());
    let plan = loaded.object_configuration().unwrap();
    assert_eq!(plan.config.schema, mapper.format_schema().clone());
    assert_eq!(plan.config.bucket, "fixture-bucket");
    assert_eq!(plan.config.prefix, "configured-base");
    assert_eq!(
        GcsDestinationContract.storage_requirements().data,
        DataStorage::Objects
    );
    assert_eq!(
        GcsDestinationContract.storage_requirements().control,
        ControlStorage::ObjectStore
    );
    assert_eq!(
        runnel_core::destinations::object_uri(
            "gcs",
            "fixture-bucket",
            "configured-base/staging/part.avro"
        ),
        Some("gs://fixture-bucket/configured-base/staging/part.avro".into())
    );
    assert_eq!(
        gcs_run_manifest_uri("fixture-bucket", "", "conn", "run"),
        "gs://fixture-bucket/_runnel/control/runs/conn/run.json"
    );
    assert_eq!(
        gcs_run_manifest_uri("fixture-bucket", "pre/", "conn", "run"),
        "gs://fixture-bucket/pre/_runnel/control/runs/conn/run.json"
    );
}

#[test]
fn bucket_spelling_is_owned_by_adapter_validation_and_persisted_storage_contract() {
    for (bucket, code) in [
        (
            "gs://private-secret-canary",
            "RNL-DESTINATION-BUCKET-INVALID",
        ),
        ("192.168.5.4", "RNL-DESTINATION-BUCKET-INVALID"),
        ("my_google_bucket", "RNL-DESTINATION-BUCKET-INVALID"),
        ("", "RNL-DESTINATION-BUCKET-REQUIRED"),
    ] {
        let mut configuration = configuration();
        configuration["bucket"] = json!(bucket);
        let errors = GcsDestinationContract.validate(&configuration, &[]);
        assert_eq!(errors.len(), 1, "{bucket}: {errors:?}");
        assert_eq!(errors[0].code, code);
        assert!(!GcsDestinationContract.valid_data_storage(bucket));
    }
    assert!(
        GcsDestinationContract
            .validate(&configuration(), &[])
            .is_empty()
    );
}

#[test]
fn gcs_spec_preserves_configuration_contract_and_declared_metadata_defaults() {
    let spec = GcsDestinationContract.specification().unwrap();
    let schema = &spec["connection_specification"];
    let validator = jsonschema::validator_for(schema).unwrap();
    assert!(validator.is_valid(&configuration()));
    let mut missing = configuration();
    missing.as_object_mut().unwrap().remove("schema");
    assert!(!validator.is_valid(&missing));
    assert_eq!(schema["properties"]["bucket"]["minLength"], 3);
    assert_eq!(schema["properties"]["bucket"]["maxLength"], 222);
    assert!(
        schema["properties"]["column_profile"]
            .get("default")
            .is_none()
    );
}
