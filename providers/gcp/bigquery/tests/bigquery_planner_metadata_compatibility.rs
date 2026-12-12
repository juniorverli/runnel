//! Both consumers use the same semantic fixtures; UUID policies remain distinct.
use runnel_bigquery::bigquery_planner::{DestinationConfig, OutputMetadata, map_output_record};
use runnel_core::mapping::{Mapper, RecordContext};
use serde_json::{Value, json};

const V3_FORMAT_IDENTITY: &str = "0a4b359eb81861b2335b997db6b6df6555c8289ff49de7245c5c7449dd07585e";

fn fixture() -> Value {
    serde_json::from_str(&runnel_test_fixtures::read_to_string(
        "runnel/core/tests/fixtures/record-metadata-v1.json",
    ))
    .unwrap()
}

#[test]
fn metadata_policies_preserve_fixed_bigquery_uuids_and_output_identities() {
    let fixture = fixture();
    let context: RecordContext = serde_json::from_value(fixture["context"].clone()).unwrap();
    let config = DestinationConfig::parse(&json!({
        "type":"bigquery",
        "project_id":"runnel-test-1",
        "dataset_id":"analytics",
        "location":"US",
        "table_prefix":"api",
        "write_mode":"append",
        "schema":fixture["schema"]
    }))
    .unwrap();
    let (schema_identity, format_identity) = config.output_identity().unwrap();
    assert_eq!(
        schema_identity,
        fixture["bigquery_output_identities"][0]["identity"][0]
    );
    assert_eq!(format_identity, V3_FORMAT_IDENTITY);
    // BigQuery takes the shared derivation: its row has the id the core derives.
    let raw_id = |context: &RecordContext, ordinal: usize| {
        let metadata = OutputMetadata::from_context(context, "items", ordinal).unwrap();
        map_output_record(&fixture["schema"], &fixture["record"], &metadata, &[]).unwrap()
            ["_runnel_raw_id"]
            .clone()
    };
    let first = raw_id(&context, 2);
    assert_eq!(first, fixture["core_id"]);
    let retry = RecordContext {
        attempt_id: "attempt-2".into(),
        extracted_at: context.extracted_at + chrono::Duration::hours(1),
        loaded_at: context.extracted_at + chrono::Duration::hours(1),
        ..context.clone()
    };
    assert_eq!(raw_id(&retry, 2), first);
    let unsliced = RecordContext {
        record_offset: 0,
        ..context.clone()
    };
    assert_eq!(raw_id(&unsliced, 9), first);
    assert_ne!(raw_id(&context, 3), first);
    let overflow = RecordContext {
        record_offset: u64::MAX,
        ..context.clone()
    };
    assert_eq!(
        OutputMetadata::from_context(&overflow, "items", 2)
            .unwrap_err()
            .path,
        "/metadata/identity"
    );
}

#[test]
fn metadata_shared_fixtures_match_both_consumers_without_inventing_clocks() {
    let fixture = fixture();
    let context: RecordContext = serde_json::from_value(fixture["context"].clone()).unwrap();
    let metadata = OutputMetadata::from_context(&context, "items", 2).unwrap();
    let mapper = Mapper::compile_with_metadata(&fixture["schema"], "avro").unwrap();
    let core = mapper
        .map_record_with_context(3, 9, &fixture["record"], &context, &[])
        .unwrap();
    let row = map_output_record(&fixture["schema"], &fixture["record"], &metadata, &[]).unwrap();
    let core_meta: Value =
        serde_json::from_str(core["_runnel_metadata_json"].as_str().unwrap()).unwrap();
    assert_eq!(
        core_meta,
        json!({"field_changes": [], "origin_type": "run", "run_id": "invocation"})
    );
    // The same object, native JSON in BigQuery and text in a file.
    assert_eq!(row["_runnel_metadata_json"], core_meta);
    assert_eq!(row["_runnel_raw_id"], core["_runnel_raw_id"]);
    assert_eq!(row["_runnel_extracted_at"], "2026-10-01 10:00:00");
    assert_eq!(row["_runnel_loaded_at"], "2026-10-01 10:00:07");
    assert_eq!(row["_runnel_generation_id"], "3");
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
        assert!(OutputMetadata::from_context(&invalid, "items", 2).is_err());
    }
    // A unit that began before its rows were extracted is refused.
    let mut early = context.clone();
    early.loaded_at = early.extracted_at - chrono::Duration::seconds(1);
    assert!(OutputMetadata::from_context(&early, "items", 2).is_err());
}
