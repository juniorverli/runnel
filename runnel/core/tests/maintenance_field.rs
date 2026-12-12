//! Tests for the Connection `maintenance` block: document field, schema, offline validation and the
//! settings the loaded plan carries.
#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

mod common;

use std::path::PathBuf;
use std::time::Duration;

use runnel_core::documents::CONNECTION_DOCUMENT_FIELDS;
use runnel_core::{ValidatedConfiguration, ValidationFailure};
use serde_json::{Value, json};

fn fixture_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "runnel-maintenance-field-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn minimal_source() -> Value {
    json!({
        "type": "DeclarativeSource",
        "version": "7.28.0",
        "check": {
            "type": "CheckStream",
            "stream_names": ["items"]
        },
        "streams": [{
            "type": "DeclarativeStream",
            "name": "items",
            "primary_key": "id",
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {
                    "type": "HttpRequester",
                    "url": "https://api.example.com/items"
                },
                "record_selector": {
                    "type": "RecordSelector",
                    "extractor": {
                        "type": "DpathExtractor",
                        "field_path": ["items"]
                    }
                }
            },
            "schema_loader": {
                "type": "InlineSchemaLoader",
                "schema": {
                    "type": "object",
                    "properties": {
                        "id": { "type": "integer" }
                    }
                }
            }
        }]
    })
}

fn minimal_destination() -> Value {
    json!({
        "type": "gcs",
        "bucket": "gs://example-bucket",
        "format": "parquet",
        "write_mode": "append",
        "schema": {
            "type": "object",
            "properties": {
                "id": { "type": "integer" }
            }
        }
    })
}

fn legacy_connection(maintenance: Option<Value>) -> Value {
    let mut conn = json!({
        "id": "maintenance-test",
        "streams": [{
            "name": "items",
            "sync_mode": "full_refresh"
        }]
    });
    if let Some(block) = maintenance {
        conn["maintenance"] = block;
    }
    conn
}

fn try_load_legacy(
    name: &str,
    connection: Value,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    common::register_objects();
    let dir = fixture_dir(name);
    let source_path = dir.join("source.json");
    let connection_path = dir.join("connection.json");
    let destination_path = dir.join("destination.json");
    std::fs::write(&source_path, serde_json::to_vec(&minimal_source()).unwrap()).unwrap();
    std::fs::write(&connection_path, serde_json::to_vec(&connection).unwrap()).unwrap();
    std::fs::write(
        &destination_path,
        serde_json::to_vec(&minimal_destination()).unwrap(),
    )
    .unwrap();
    let result = fixture_connection::load(&source_path, &connection_path, &destination_path);
    let _ = std::fs::remove_dir_all(&dir);
    result
}

#[test]
fn the_document_field_and_the_schema_accept_a_maintenance_block() {
    assert!(CONNECTION_DOCUMENT_FIELDS.contains(&"maintenance"));
    let schema_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../schemas/runnel-connection.schema.json");
    let schema: Value =
        serde_json::from_str(&std::fs::read_to_string(schema_path).unwrap()).unwrap();
    let validator = common::compile_schema(&schema);
    let mut base = json!({
        "api_version": "runnel/v1",
        "kind": "connection",
        "source": {"manifest": "items"},
        "destination": {"manifest": "gcs"},
        "id": "maintenance-test",
        "streams": [{"name": "items", "sync_mode": "full_refresh"}]
    });
    for valid in [
        json!({}),
        json!({"enabled": false}),
        json!({"interval_seconds": 300, "min_age_seconds": 1800, "time_budget_seconds": 60}),
        json!({"interval_seconds": 86400, "time_budget_seconds": 3600}),
    ] {
        base["maintenance"] = valid.clone();
        assert!(validator.is_valid(&base), "schema should accept {valid}");
    }
    for invalid in [
        json!(true),
        json!({"interval_seconds": 299}),
        json!({"interval_seconds": "3600"}),
        json!({"min_age_seconds": 1799}),
        json!({"time_budget_seconds": 9}),
        json!({"time_budget_seconds": 3601}),
        json!({"enabled": "yes"}),
        json!({"extra": 1}),
    ] {
        base["maintenance"] = invalid.clone();
        assert!(!validator.is_valid(&base), "schema must reject {invalid}");
    }
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_connection_without_the_block_has_no_maintenance() {
    let loaded = try_load_legacy("absent", legacy_connection(None)).unwrap();
    assert_eq!(loaded.plan.maintenance_config(), None);
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_loaded_plan_carries_the_validated_settings() {
    let loaded = try_load_legacy(
        "present",
        legacy_connection(Some(
            json!({"interval_seconds": 600, "time_budget_seconds": 120}),
        )),
    )
    .unwrap();
    let config = loaded.plan.maintenance_config().expect("maintenance is on");
    assert_eq!(config.interval, Duration::from_secs(600));
    assert_eq!(config.time_budget, Duration::from_secs(120));
    assert_eq!(config.min_age, Duration::from_secs(1800));
    let off = try_load_legacy("off", legacy_connection(Some(json!({"enabled": false})))).unwrap();
    assert_eq!(off.plan.maintenance_config(), None);
}

#[cfg(feature = "airbyte-import")]
#[test]
fn refused_blocks_report_the_registered_diagnostic_offline() {
    for (index, block) in [
        json!({"interval_seconds": 100}),
        json!({"interval_seconds": 300, "time_budget_seconds": 300}),
        json!({"min_age_seconds": 60}),
        json!({"unknown": true}),
        json!([]),
    ]
    .into_iter()
    .enumerate()
    {
        let error = try_load_legacy(
            &format!("refused-{index}"),
            legacy_connection(Some(block.clone())),
        )
        .err()
        .unwrap_or_else(|| panic!("expected refusal for {block}"));
        assert!(
            error
                .0
                .iter()
                .any(|d| d.code == "RNL-MAINTENANCE-INVALID" && d.path == "/maintenance"),
            "{block}: {error:?}"
        );
    }
}
