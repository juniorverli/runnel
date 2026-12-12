use super::*;
use serde_json::json;

#[test]
fn meta_has_exactly_the_contract_fields() {
    let at = chrono::DateTime::parse_from_rfc3339("2026-10-01T10:00:00Z")
        .unwrap()
        .to_utc();
    let context = RecordContext {
        connection_id: "connection".into(),
        stream_key: "items".into(),
        record_offset: 0,
        generation_id: 1,
        extracted_at: at,
        loaded_at: at,
        run_id: "native-uuid-string".into(),
        attempt_id: "attempt".into(),
    };
    let mapper = Mapper::compile_with_metadata(
        &json!({"type":"object","properties":{"amount":{"type":"number"}}}),
        "avro",
    )
    .unwrap();
    let row = mapper
        .map_record_with_context(0, 0, &json!({"amount":"bad"}), &context, &[])
        .unwrap();
    let meta: Value = serde_json::from_str(row["_runnel_metadata_json"].as_str().unwrap()).unwrap();
    crate::output_contract::conformance::check_meta_shape(&meta).unwrap();
    assert_eq!(meta["run_id"], "native-uuid-string");
    assert_eq!(meta["origin_type"], "run");
    assert_eq!(
        meta["field_changes"],
        json!([{"change_type": "nulled", "field_name": "amount", "reason_type": "type_mismatch"}])
    );
}

#[test]
fn metadata_names_literals() {
    let names = MetadataNames::new();
    assert_eq!(names.raw_id, "_runnel_raw_id");
    assert_eq!(names.generation_id, "_runnel_generation_id");
    assert_eq!(names.extracted_at, "_runnel_extracted_at");
    assert_eq!(names.meta, "_runnel_metadata_json");
}
