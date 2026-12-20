use super::*;
use crate::destinations::{
    DestinationContract, DestinationFlags, DestinationRegistration, LoadedDestination,
    StreamSelection, register,
};
use serde_json::json;
use std::sync::Arc;

fn object_config(mode: &str) -> Value {
    json!({"type":"gcs", "write_mode":mode, "schema":{"type":"object"}})
}

#[test]
fn native_object_runs_declare_dedup_modes_and_independent_checkpoints() {
    let native = capabilities("gcs", DestinationOperation::NativeRun).unwrap();
    assert_eq!(native.mode_pairs.len(), 5);
    for mode in [WriteMode::AppendDeduped, WriteMode::OverwriteDeduped] {
        assert!(native.supports_write_mode(mode));
    }
    for (mode, source) in [
        ("append_deduped", SourceSyncMode::Incremental),
        ("overwrite_deduped", SourceSyncMode::FullRefresh),
    ] {
        assert!(
            preflight_operation(
                "gcs",
                DestinationOperation::NativeRun,
                &object_config(mode),
                &[source]
            )
            .is_ok()
        );
    }
    assert_eq!(native.checkpoint, CheckpointBehavior::Independent);
    assert_eq!(native.checkpoint_write_modes, &[WriteMode::Append]);
}

#[test]
fn incompatible_source_pairs_fail_offline() {
    for (source, mode) in [
        (SourceSyncMode::FullRefresh, "append_deduped"),
        (SourceSyncMode::Incremental, "overwrite"),
        (SourceSyncMode::Incremental, "overwrite_deduped"),
    ] {
        assert_eq!(
            preflight_operation(
                "gcs",
                DestinationOperation::NativeRun,
                &object_config(mode),
                &[source]
            )
            .unwrap_err()
            .code,
            "RNL-SYNC-DESTINATION-INCOMPATIBLE"
        );
    }
    // Every write mode has one output form, so a compatible pair has nothing else to refuse.
    for mode in ["append", "overwrite", "append_deduped", "overwrite_deduped"] {
        assert!(
            preflight_operation(
                "gcs",
                DestinationOperation::NativeRun,
                &object_config(mode),
                &[]
            )
            .is_ok(),
            "{mode}"
        );
    }
}

/// The standard pairs without the deduplicated modes.
const NON_DEDUP_MODE_PAIRS: &[ModePair] = &[
    STANDARD_MODE_PAIRS[0],
    STANDARD_MODE_PAIRS[1],
    STANDARD_MODE_PAIRS[3],
];

/// A destination that declares fewer modes than the object contract and refuses two options.
struct Restricted;
impl DestinationContract for Restricted {
    fn capabilities(&self, operation: DestinationOperation) -> Option<OperationCapabilities> {
        match operation {
            DestinationOperation::NativeRun => Some(OperationCapabilities {
                mode_pairs: NON_DEDUP_MODE_PAIRS,
                default_write_mode: Some(WriteMode::Overwrite),
                control_columns: false,
                checkpoint: CheckpointBehavior::Unsupported,
                checkpoint_write_modes: &[],
                unsupported_config_fields: &["compact_every_runs", "incremental_merge"],
            }),
        }
    }
    fn allowed_fields(&self) -> &'static [&'static str] {
        &["type", "write_mode"]
    }
    fn validate(&self, _: &Value, _: &[StreamSelection]) -> Vec<Diagnostic> {
        panic!("preflight must not load an adapter")
    }
    fn load(&self, _: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        panic!("preflight must not load an adapter")
    }
}

fn register_restricted() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        register(DestinationRegistration {
            destination_type: "capability-restricted",
            contract: Arc::new(Restricted),
            flags: DestinationFlags::default(),
            terminal_records: None,
        })
        .unwrap();
    });
}

#[test]
fn options_an_operation_declares_unsupported_fail_preflight() {
    register_restricted();
    for field in ["compact_every_runs", "incremental_merge"] {
        let mut document = json!({"type":"capability-restricted"});
        document[field] = json!(true);
        let error = preflight_operation(
            "capability-restricted",
            DestinationOperation::NativeRun,
            &document,
            &[],
        )
        .unwrap_err();
        assert_eq!(error.code, "RNL-DESTINATION-OPTION-UNSUPPORTED");
        assert_eq!(error.path, format!("/{field}"));
    }
}

#[test]
fn preflight_and_matrix_use_the_registration_without_loading_an_adapter() {
    register_restricted();
    let document = json!({"type":"capability-restricted"});
    assert!(
        preflight_operation(
            "capability-restricted",
            DestinationOperation::NativeRun,
            &document,
            &[]
        )
        .is_ok()
    );
    let error = preflight_operation(
        "capability-unregistered",
        DestinationOperation::NativeRun,
        &json!({"type":"capability-unregistered"}),
        &[],
    )
    .unwrap_err();
    assert_eq!(error.code, "RNL-DESTINATION-OPERATION-UNSUPPORTED");
    let matrix = support_matrix();
    assert_eq!(
        matrix["capability-restricted"]["native_run"]["mode_pairs"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert!(repartition_capabilities("capability-restricted").is_none());
    assert!(matrix["capability-restricted"]["repartition"].is_null());
    assert!(repartition_capabilities("capability-unregistered").is_none());
    assert!(capabilities("capability-unregistered", DestinationOperation::NativeRun).is_none());
}

#[test]
fn generic_object_contract_does_not_implicitly_admit_maintenance() {
    use crate::destinations::ObjectDestinationContract;
    let contract = ObjectDestinationContract::new("plain-objects");
    assert!(
        contract
            .capabilities(DestinationOperation::NativeRun)
            .is_some()
    );
    assert!(contract.repartition_capabilities().is_none());
}

#[test]
fn object_repartition_admits_avro_and_parquet_and_refuses_csv_orc_and_jsonl() {
    let formats = crate::destinations::OBJECT_REPARTITION_CAPABILITIES.formats;
    assert_eq!(formats, &["avro", "parquet"][..]);
    assert!(!formats.contains(&"csv"));
    assert!(!formats.contains(&"orc"));
    assert!(!formats.contains(&"jsonl"));
}

#[test]
fn specs_publish_the_operation_capabilities_with_control_columns() {
    let spec = crate::destinations::specification("gcs").unwrap();
    assert_eq!(
        spec["operation_capabilities"]["native_run"]["control_columns"],
        Value::Bool(true)
    );
    assert!(spec["operation_capabilities"]["protocol_write"].is_null());
    assert_eq!(spec["operation_capabilities"], support_matrix()["gcs"]);
}

#[test]
fn generated_native_spec_accepts_every_write_mode_and_refuses_the_removed_output_options() {
    let spec = crate::destinations::specification("gcs").unwrap();
    let validator = jsonschema::validator_for(&spec["connection_specification"]).unwrap();
    let mut document = serde_json::json!({"type":"gcs", "bucket":"example-bucket", "format":"avro", "write_mode":"overwrite", "schema":{"type":"object"}});
    for mode in ["overwrite", "append", "overwrite_deduped", "append_deduped"] {
        document["write_mode"] = serde_json::json!(mode);
        assert!(validator.is_valid(&document), "{mode}");
    }
    for (option, value) in [("column_profile", "runnel"), ("record_layout", "direct")] {
        let mut removed = document.clone();
        removed[option] = serde_json::json!(value);
        assert!(!validator.is_valid(&removed), "{option}");
    }
}

#[test]
fn the_specification_is_the_native_run_specification() {
    use crate::destinations::{
        ObjectDestinationContract, specification, specification_for_operation,
    };
    let kind = "operation-spec-object";
    register(DestinationRegistration {
        destination_type: kind,
        contract: Arc::new(ObjectDestinationContract::new(kind)),
        flags: DestinationFlags::default(),
        terminal_records: None,
    })
    .unwrap();
    let native = specification(kind).unwrap();
    let schema = &native["connection_specification"];
    let validator = jsonschema::validator_for(schema).unwrap();
    let mut config = json!({"type":kind,"bucket":"test-objects","format":"avro","write_mode":"append","schema":{"type":"object"}});
    for mode in ["append", "overwrite", "append_deduped", "overwrite_deduped"] {
        config["write_mode"] = json!(mode);
        assert!(validator.is_valid(&config), "{mode}");
    }
    for field in [
        "stream_schemas",
        "compact_every_runs",
        "incremental_merge",
        "resume_full_refresh",
        "resume_max_age_seconds",
    ] {
        assert!(schema["properties"].get(field).is_some());
    }
    assert!(
        schema["properties"]["column_profile"]
            .get("default")
            .is_none()
    );
    assert_eq!(
        specification_for_operation(kind, DestinationOperation::NativeRun).unwrap(),
        native
    );
}

#[test]
fn a_type_that_declares_no_operation_has_no_spec_even_when_a_schema_exists() {
    struct SchemaOnly;
    impl DestinationContract for SchemaOnly {
        fn specification(&self) -> Option<Value> {
            Some(
                json!({"connection_specification":{"type":"object", "properties":{"write_mode":{"type":"string"}}}}),
            )
        }
        fn allowed_fields(&self) -> &'static [&'static str] {
            &["write_mode"]
        }
        fn validate(&self, _: &Value, _: &[StreamSelection]) -> Vec<Diagnostic> {
            unreachable!()
        }
        fn load(&self, _: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
            unreachable!()
        }
    }
    register(DestinationRegistration {
        destination_type: "operation-schema-only",
        contract: Arc::new(SchemaOnly),
        flags: DestinationFlags::default(),
        terminal_records: None,
    })
    .unwrap();
    assert!(crate::destinations::specification("operation-schema-only").is_none());
    assert!(
        crate::destinations::specification_for_operation(
            "operation-spec-unknown",
            DestinationOperation::NativeRun
        )
        .is_none()
    );
    crate::destinations::register_not_compiled("operation-spec-uncompiled", "absent-feature", None)
        .unwrap();
    assert!(
        crate::destinations::specification_for_operation(
            "operation-spec-uncompiled",
            DestinationOperation::NativeRun
        )
        .is_none()
    );
}

#[test]
fn operation_constraints_replace_generated_rules_and_preserve_adapter_rules() {
    let raw = json!({"connection_specification":{
        "type":"object", "additionalProperties":true, "patternProperties":{".*":true},
        "required":["write_mode","provider_guard","stream_schemas"],
        "properties":{
            "write_mode":{"type":"string", "default":"overwrite"},
            "column_profile":{"type":"string"}, "record_layout":{"type":"string"},
            "stream_schemas":{"type":"object"}
        },
        "allOf":[{"properties":{"provider_guard":{"const":"kept"}}}]
    }});
    let native = object_capabilities(DestinationOperation::NativeRun).constrain_specification(raw);
    // A narrower declaration applied over the first: fewer modes and one refused option.
    let narrower = OperationCapabilities {
        mode_pairs: NON_DEDUP_MODE_PAIRS,
        unsupported_config_fields: &["stream_schemas"],
        ..object_capabilities(DestinationOperation::NativeRun)
    };
    let narrowed = narrower.constrain_specification(native);
    assert_eq!(
        narrower.constrain_specification(narrowed.clone()),
        narrowed,
        "schema constraints must be idempotent"
    );
    let schema = &narrowed["connection_specification"];
    assert!(schema["properties"]["write_mode"].get("default").is_none());
    let validator = jsonschema::validator_for(schema).unwrap();
    let mut config = json!({"write_mode":"append", "provider_guard":"kept"});
    assert!(validator.is_valid(&config));
    config["stream_schemas"] = json!({});
    assert!(
        !validator.is_valid(&config),
        "open schemas cannot bypass a forbidden option"
    );
    config.as_object_mut().unwrap().remove("stream_schemas");
    config["provider_guard"] = json!("changed");
    assert!(
        !validator.is_valid(&config),
        "adapter-owned conditions must survive"
    );
}
