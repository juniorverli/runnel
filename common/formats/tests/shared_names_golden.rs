//! Golden guards for the shared metadata names and write modes.
//! Each assertion pins behaviour that the shared parsers must keep unchanged.
use runnel_core::{
    commit::WriteMode,
    date_partitioning::{DateFieldKind, DatePartitionPolicy},
    execution::{DestinationFormat, ExecutionError},
    mapping::{Mapper, OutputIdentity, schema_document_identity},
};
use runnel_formats::{RepartitionMapping, deduplicate_records};
use serde_json::{Value, json};

const FORMATS: [(DestinationFormat, &str); 2] = [
    (DestinationFormat::Avro, "avro"),
    (DestinationFormat::Parquet, "parquet"),
];

fn primary_key() -> Vec<Vec<String>> {
    vec![vec!["id".to_owned()]]
}

fn dedupe(records: Vec<Value>) -> Vec<Value> {
    deduplicate_records(records, &primary_key(), 100, 1_000_000)
        .expect("every record carries a key")
}

#[test]
fn envelope_data_json_only_supplies_the_key() {
    let later = json!({"_runnel_record_json": "{\"id\":1,\"v\":\"b\"}"});
    let earlier = json!({"_runnel_record_json": "{\"id\":1,\"v\":\"a\"}"});
    assert_eq!(dedupe(vec![earlier, later.clone()]), vec![later]);
}

#[test]
fn record_without_any_envelope_key_fails_with_response_error() {
    let result = deduplicate_records(
        vec![json!({"_runnel_record_json": "{\"other\":1}"})],
        &primary_key(),
        100,
        1_000_000,
    );
    assert!(matches!(result, Err(ExecutionError::Response)));
}

#[test]
fn serde_names_equal_as_str_and_parse_back() {
    for mode in WriteMode::ALL {
        assert_eq!(serde_json::to_value(mode).unwrap(), json!(mode.as_str()));
        assert_eq!(WriteMode::parse(mode.as_str()), Some(mode));
    }
}

fn schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
            "modified": {"type": ["string", "null"], "format": "date-time"}
        },
        "required": ["id"]
    })
}

fn policy() -> DatePartitionPolicy {
    DatePartitionPolicy::new(vec!["modified".into()], DateFieldKind::DateTime).unwrap()
}

/// Source and partitioned target, with `edit` applied to the target's base output.
/// The target identity is recomputed from the edited document, so only the edited rule can
/// make the check reject it.
fn repartition_accepts(
    format: DestinationFormat,
    name: &str,
    edit: impl FnOnce(&mut Value),
) -> bool {
    let source =
        Mapper::compile_with_metadata(&schema(), name).expect("the source schema compiles");
    let target = Mapper::compile_with_metadata(&policy().output_schema(&schema()).unwrap(), name)
        .expect("the target schema compiles");
    let mut document = policy().identity_document(&target);
    edit(&mut document["base_output"]);
    let identity = OutputIdentity {
        schema: schema_document_identity(&document).expect("the edited document is canonical"),
        format: target.identity().format,
    };
    RepartitionMapping::new(
        source.identity_document(),
        &source.identity(),
        &document,
        &identity,
        format,
        policy(),
    )
    .is_ok()
}

#[test]
fn repartition_target_accepts_valid_identity() {
    for (format, name) in FORMATS {
        assert!(repartition_accepts(format, name, |_| {}), "{name} direct");
    }
}

#[test]
fn repartition_target_rejects_tampered_base_output() {
    for (format, name) in FORMATS {
        assert!(
            !repartition_accepts(format, name, |base| {
                base["record_layout"] = json!("direct");
            }),
            "{name} extra record_layout"
        );
        assert!(
            !repartition_accepts(format, name, |base| {
                base["column_profile"] = json!("runnel");
            }),
            "{name} extra column_profile"
        );
        assert!(
            !repartition_accepts(format, name, |base| {
                base["mapping_policy"] = json!("unknown");
            }),
            "{name} tampered mapping_policy"
        );
    }
}
