//! Golden values of the BigQuery metadata contract. Each literal pins one observable output:
//! the partition column, both output identities, the schema digest, one mapped row, and the
//! columns the schema adds.
use runnel_bigquery::bigquery_planner::{
    DestinationConfig, OutputMetadata, ROW_ORDINAL_COLUMN, output_schema,
};
use serde_json::json;
use sha2::{Digest, Sha256};

const GOLDEN_PARTITION: &str = "_runnel_extracted_at";
const GOLDEN_SCHEMA_IDENTITY: &str =
    "f6744e391dcb67a65dd4922d694f518ec72615ab97ea3fd839f5f1c044d8f7d0";
const GOLDEN_FORMAT_IDENTITY: &str =
    "0a4b359eb81861b2335b997db6b6df6555c8289ff49de7245c5c7449dd07585e";
const GOLDEN_ROW: &str = r#"{"_runnel_extracted_at":"2026-11-12 00:00:00","_runnel_generation_id":"3","_runnel_loaded_at":"2026-11-12 00:00:00","_runnel_metadata_json":{"field_changes":[],"origin_type":"run","run_id":"run"},"_runnel_raw_id":"18859122-fb8f-5450-b3a2-6569347e4b8a","_runnel_record_json":"{\"id\":1,\"name\":\"a\"}","id":"1"}"#;
// Sorted by name, as `added_columns` returns them; the row above is in the canonical key order.
const GOLDEN_ADDED: &[&str] = &[
    "_runnel_extracted_at",
    "_runnel_generation_id",
    "_runnel_loaded_at",
    "_runnel_metadata_json",
    "_runnel_raw_id",
    "_runnel_record_json",
];

fn destination(write_mode: &str) -> DestinationConfig {
    DestinationConfig::parse(&json!({
        "type":"bigquery",
        "project_id":"runnel-test-1",
        "dataset_id":"analytics",
        "location":"US",
        "table_prefix":"api",
        "write_mode":write_mode,
        "schema":{"type":"object","required":["id"],"properties":{
            "id":{"type":"integer"},"payload":{"type":"object"}
        }}
    }))
    .unwrap()
}

fn metadata() -> OutputMetadata {
    let at = chrono::DateTime::parse_from_rfc3339("2026-11-12T00:00:00Z")
        .unwrap()
        .to_utc();
    let context = runnel_core::mapping::RecordContext {
        pipeline_id: "connection".into(),
        stream_key: "items".into(),
        record_offset: 0,
        generation_id: 3,
        extracted_at: at,
        loaded_at: at,
        run_id: "run".into(),
        attempt_id: "attempt".into(),
    };
    OutputMetadata::from_context(&context, "items", 0).unwrap()
}

fn added_columns() -> Vec<String> {
    let source = json!({"type":"object","properties":{"id":{"type":"integer"}}});
    let output = output_schema(&source).unwrap();
    let mut names = output["properties"]
        .as_object()
        .unwrap()
        .keys()
        .filter(|name| name.as_str() != "id")
        .cloned()
        .collect::<Vec<_>>();
    names.sort();
    names
}

#[test]
fn metadata_names_match_the_golden_contract() {
    let config = destination("append");
    assert_eq!(config.partition_column(), GOLDEN_PARTITION);
    let (schema_identity, format_identity) = config.output_identity().unwrap();
    assert_eq!(schema_identity, GOLDEN_SCHEMA_IDENTITY);
    assert_eq!(format_identity, GOLDEN_FORMAT_IDENTITY);
    let schema_bytes = serde_json_canonicalizer::to_vec(&config.output_schema().unwrap()).unwrap();
    assert_eq!(
        hex::encode(Sha256::digest(schema_bytes)),
        GOLDEN_SCHEMA_IDENTITY
    );
    let row = config
        .map_configured_record(&json!({"id":1,"name":"a"}), &metadata(), &["id"])
        .unwrap();
    assert_eq!(
        serde_json_canonicalizer::to_string(&row).unwrap(),
        GOLDEN_ROW
    );
    assert_eq!(added_columns(), GOLDEN_ADDED);
}

#[test]
fn row_ordinal_column_is_used_by_every_dedup_plan() {
    assert_eq!(ROW_ORDINAL_COLUMN, "_runnel_stage_ordinal");
    let primary_key = ["id".to_owned()];
    for write_mode in ["append", "overwrite", "append_deduped", "overwrite_deduped"] {
        let config = destination(write_mode);
        let staged = config.staging_definition(&primary_key).unwrap();
        assert!(
            staged["schema"]["fields"]
                .as_array()
                .unwrap()
                .iter()
                .any(|field| field["name"] == ROW_ORDINAL_COLUMN),
            "{write_mode} staging schema lacks {ROW_ORDINAL_COLUMN}"
        );
        let mut planned = 0;
        for source_mode in ["full_refresh", "incremental"] {
            if let Ok(plan) =
                config.plan_stream("conn", source_mode, "items", "stage", &primary_key, None)
            {
                assert!(
                    plan.sql.contains(ROW_ORDINAL_COLUMN),
                    "{write_mode} {source_mode} plan lacks {ROW_ORDINAL_COLUMN}"
                );
                planned += 1;
            }
        }
        assert!(planned > 0, "{write_mode} plans no source mode");
    }
}
