//! Fixed baseline identities: changing shared helpers must not migrate stored rows.
use runnel_core::mapping::{Mapper, RecordContext};
use serde_json::{Value, json};

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/record-metadata-v1.json")).unwrap()
}

#[test]
fn metadata_policies_preserve_fixed_core_uuids_and_output_identities() {
    let fixture = fixture();
    let context: RecordContext = serde_json::from_value(fixture["context"].clone()).unwrap();
    for case in fixture["core_output_identities"].as_array().unwrap() {
        let mapper =
            Mapper::compile_with_metadata(&fixture["schema"], case["format"].as_str().unwrap())
                .unwrap();
        assert_eq!(
            serde_json::to_value(mapper.identity()).unwrap(),
            case["identity"]
        );
        let raw = "_runnel_raw_id";
        let map = |context: &RecordContext, ordinal| {
            mapper
                .map_record_with_context(3, ordinal, &fixture["record"], context, &[])
                .unwrap()
        };
        let row = map(&context, 9);
        assert_eq!(row[raw], fixture["core_id"]);
        let retry = RecordContext {
            attempt_id: "attempt-2".into(),
            extracted_at: context.extracted_at + chrono::Duration::hours(1),
            loaded_at: context.extracted_at + chrono::Duration::hours(1),
            ..context.clone()
        };
        assert_eq!(map(&retry, 9)[raw], row[raw]);
        // Core callers pass absolute ordinals. Applying context.record_offset again
        // would break checkpoint replay and is caught by the fixed UUID above.
        let unsliced = RecordContext {
            record_offset: 0,
            ..context.clone()
        };
        assert_eq!(map(&unsliced, 9)[raw], row[raw]);
        assert_ne!(map(&context, 10)[raw], row[raw]);
        assert_eq!(
            mapper
                .map_record_with_metadata(3, 9, &fixture["record"], context.extracted_at, &[])
                .unwrap()[raw],
            fixture["core_fallback_id"]
        );
    }
}

#[test]
fn metadata_shared_fixtures_reject_invalid_contexts() {
    let fixture = fixture();
    let context: RecordContext = serde_json::from_value(fixture["context"].clone()).unwrap();
    let mapper = Mapper::compile_with_metadata(&fixture["schema"], "avro").unwrap();
    let row = mapper
        .map_record_with_context(3, 9, &fixture["record"], &context, &[])
        .unwrap();
    assert_eq!(row["_runnel_extracted_at"], "2026-10-01T10:00:00+00:00");
    assert_eq!(row["_runnel_loaded_at"], "2026-10-01T10:00:07+00:00");
    for field in [
        "connection_id",
        "stream_key",
        "run_id",
        "attempt_id",
        "generation_id",
    ] {
        let mut invalid = fixture["context"].clone();
        invalid[field] = if field == "generation_id" {
            json!(0)
        } else {
            json!("")
        };
        let invalid = serde_json::from_value(invalid).unwrap();
        assert_eq!(
            mapper
                .map_record_with_context(3, 9, &fixture["record"], &invalid, &[])
                .unwrap_err()
                .code(),
            "RNL-MAPPING-METADATA-INVALID"
        );
    }
}

#[test]
fn a_unit_that_began_before_extraction_is_refused() {
    let fixture = fixture();
    let mut context: RecordContext = serde_json::from_value(fixture["context"].clone()).unwrap();
    context.loaded_at = context.extracted_at - chrono::Duration::microseconds(1);
    let mapper = Mapper::compile_with_metadata(&fixture["schema"], "avro").unwrap();
    assert_eq!(
        mapper
            .map_record_with_context(3, 9, &fixture["record"], &context, &[])
            .unwrap_err()
            .code(),
        "RNL-MAPPING-METADATA-INVALID"
    );
}

#[test]
fn meta_holds_exactly_the_documented_fields() {
    let fixture = fixture();
    let context: RecordContext = serde_json::from_value(fixture["context"].clone()).unwrap();
    let mapper = Mapper::compile_with_metadata(&fixture["schema"], "parquet").unwrap();
    let meta_of = |context: &RecordContext| -> Value {
        let row = mapper
            .map_record_with_context(3, 9, &fixture["record"], context, &[])
            .unwrap();
        serde_json::from_str(row["_runnel_metadata_json"].as_str().unwrap()).unwrap()
    };
    // The row's meta has `field_changes`, `origin_type` and `run_id`, and nothing else: no
    // attempt, no source field.
    let bare = meta_of(&context);
    assert_eq!(
        bare,
        json!({"field_changes": [], "origin_type": "run", "run_id": "invocation"})
    );
    // A new attempt of the same run writes the same meta; another run writes another `run_id`.
    let retry = RecordContext {
        attempt_id: "attempt-2".into(),
        ..context.clone()
    };
    assert_eq!(meta_of(&retry), bare);
    let other = RecordContext {
        run_id: "other-invocation".into(),
        ..context.clone()
    };
    assert_eq!(meta_of(&other)["run_id"], "other-invocation");
}
