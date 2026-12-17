//! The real object planner/coordinator with a destination name and namespace
//! that no cloud provider owns; all execution effects use the existing ports.
use super::*;
use crate::destinations::ObjectDestinationContract;

#[test]
fn low_level_object_compiler_retains_the_historical_serialized_destination_default() {
    use crate::destinations::DestinationContract;
    let (source, pipeline) = documents();
    let configuration = json!({"type":"fixture", "bucket":"test-bucket", "format":"avro", "write_mode":"overwrite",
        "schema":{"type":"object","properties":{"id":{"type":"integer"}}}});
    let object = ObjectDestinationContract::new("fixture")
        .load(&configuration)
        .unwrap()
        .object_configuration()
        .unwrap();
    let plan = crate::execution::compile::compile_with_mapper(
        &source,
        &pipeline,
        Some(object.mapper),
        Some(object.config),
    )
    .unwrap();
    let mut legacy = serde_json::to_value(&plan.manifest_inputs).unwrap();
    legacy.as_object_mut().unwrap().remove("destination_type");
    let legacy: crate::commit::ManifestInputs = serde_json::from_value(legacy).unwrap();
    assert_eq!(legacy.destination_type, "gcs");
    assert_eq!(
        plan.manifest_inputs.destination_type,
        legacy.destination_type
    );
}
