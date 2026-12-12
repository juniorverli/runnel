use super::*;
use crate::bigquery_planner::tests::*;
use crate::bigquery_planner::*;
use serde_json::json;

#[test]
fn empty_overwrite_policy_is_boolean_opt_out_and_does_not_change_output_identity() {
    let mut document = destination_config("overwrite");
    let original = DestinationConfig::parse(&document).unwrap();
    assert!(original.reject_empty_overwrite);
    for value in [false, true] {
        document["reject_empty_overwrite"] = json!(value);
        let config = DestinationConfig::parse(&document).unwrap();
        assert_eq!(config.reject_empty_overwrite, value);
        assert_eq!(
            config.output_identity().unwrap(),
            original.output_identity().unwrap()
        );
    }
    for invalid in [json!("true"), json!(1), json!(null)] {
        document["reject_empty_overwrite"] = invalid;
        assert_eq!(
            DestinationConfig::parse(&document).unwrap_err().path,
            "/reject_empty_overwrite"
        );
    }
}

#[test]
fn an_absent_table_prefix_is_runnel_and_an_empty_one_is_refused() {
    let mut document = destination_config("append");
    document["table_prefix"] = json!("runnel");
    let written = DestinationConfig::parse(&document).unwrap();
    document.as_object_mut().unwrap().remove("table_prefix");
    let absent = DestinationConfig::parse(&document).unwrap();
    assert_eq!(absent.table_prefix, "runnel");
    assert_eq!(
        absent.output_identity().unwrap(),
        written.output_identity().unwrap()
    );
    for invalid in [json!(""), json!(" "), json!(null), json!(1)] {
        document["table_prefix"] = invalid;
        assert_eq!(
            DestinationConfig::parse(&document).unwrap_err().path,
            "/table_prefix"
        );
    }
}

#[test]
fn validates_runnel_owned_bigquery_destination_config_offline() {
    let config = DestinationConfig::parse(&destination_config("append")).unwrap();
    assert_eq!(config.project_id, "runnel-test-1");
    assert_eq!(config.dataset_id, "analytics");
    assert_eq!(
        config.mode_for_source("full_refresh").unwrap(),
        WriteMode::FullRefreshAppend
    );
    assert_eq!(
        config.mode_for_source("incremental").unwrap(),
        WriteMode::IncrementalAppend
    );
    let output = config.output_schema().unwrap();
    assert!(output["properties"].get("_runnel_raw_id").is_some());
    assert_eq!(
        project_schema(&output)
            .unwrap()
            .iter()
            .find(|field| field.name == "payload")
            .unwrap()
            .field_type,
        "JSON"
    );
}

#[test]
fn output_identity_is_canonical() {
    let config = DestinationConfig::parse(&destination_config("append")).unwrap();
    let identity = config.output_identity().unwrap();
    assert_eq!(identity.0.len(), 64);
    assert_eq!(identity.1.len(), 64);

    let mut reordered = destination_config("append");
    reordered["schema"] = json!({
        "properties":{"payload":{"type":"object"},"id":{"type":"integer"}},
        "required":["id"],
        "type":"object"
    });
    let reordered = DestinationConfig::parse(&reordered).unwrap();
    assert_eq!(identity, reordered.output_identity().unwrap());
}

#[test]
fn bigquery_destination_config_resolves_exactly_the_five_supported_mode_pairs() {
    let cases = [
        ("full_refresh", "overwrite", WriteMode::FullRefreshOverwrite),
        ("full_refresh", "append", WriteMode::FullRefreshAppend),
        (
            "full_refresh",
            "overwrite_deduped",
            WriteMode::FullRefreshOverwriteDeduped,
        ),
        ("incremental", "append", WriteMode::IncrementalAppend),
        (
            "incremental",
            "append_deduped",
            WriteMode::IncrementalAppendDeduped,
        ),
    ];
    for (source_mode, destination_mode, expected) in cases {
        assert_eq!(
            DestinationConfig::parse(&destination_config(destination_mode))
                .unwrap()
                .mode_for_source(source_mode)
                .unwrap(),
            expected
        );
    }
    assert!(
        DestinationConfig::parse(&destination_config("overwrite"))
            .unwrap()
            .mode_for_source("incremental")
            .is_err()
    );
}

#[test]
fn bigquery_destination_rejects_unsafe_config_and_removed_fields() {
    let mut config = destination_config("append");
    config["table_prefix"] = json!("x` FROM dataset.table --");
    assert_eq!(
        DestinationConfig::parse(&config).unwrap_err().path,
        "/table_prefix"
    );
    for removed in ["column_profile", "record_layout"] {
        let mut config = destination_config("append");
        config[removed] = json!("legacy");
        assert!(DestinationConfig::parse(&config).is_err(), "{removed}");
    }
    let mut config = destination_config("append");
    config["unknown"] = json!(true);
    assert!(DestinationConfig::parse(&config).is_err());
}

#[test]
fn validates_google_cloud_project_id_grammar_offline() {
    for project in [
        "short",
        "Uppercase",
        "1starts",
        "ends-",
        "has_under",
        "has.dot",
        "abcdefghijklmnopqrstuvwxyz12345",
    ] {
        let mut config = destination_config("append");
        config["project_id"] = json!(project);
        assert_eq!(
            DestinationConfig::parse(&config).unwrap_err().path,
            "/project_id",
            "{project}"
        );
    }
    for project in ["abc123", "a2345678901234567890123456789", "a-b-c-123"] {
        let mut config = destination_config("append");
        config["project_id"] = json!(project);
        assert!(DestinationConfig::parse(&config).is_ok(), "{project}");
    }
}

#[test]
fn control_metadata_contract_has_a_new_identity_for_explicit_migration() {
    let config = DestinationConfig::parse(&destination_config("append")).unwrap();
    let (_, identity) = config.output_identity().unwrap();
    let old_v1 = hex::encode(Sha256::digest(b"runnel-bigquery-v1:airbyte:direct"));
    let old_v2 = hex::encode(Sha256::digest(
        b"runnel-bigquery-v2:durable-record-context;nullable-observed-loaded-at;lossless-payload:runnel:direct",
    ));
    assert_ne!(identity, old_v1);
    assert_ne!(identity, old_v2);
    assert_eq!(
        identity,
        hex::encode(Sha256::digest(
            b"runnel-bigquery-v3:durable-record-context;lossless-payload"
        ))
    );
}

#[test]
fn operation_declarations_match_runtime_modes_and_checkpoint_behavior() {
    use runnel_core::commit::{SourceSyncMode, WriteMode as CoreMode};
    use runnel_core::destinations::{CheckpointBehavior, DestinationOperation};
    {
        let declared = DestinationConfig::operation_capabilities(DestinationOperation::NativeRun);
        for (mode_text, core_mode) in [
            ("append", CoreMode::Append),
            ("overwrite", CoreMode::Overwrite),
            ("append_deduped", CoreMode::AppendDeduped),
            ("overwrite_deduped", CoreMode::OverwriteDeduped),
        ] {
            let config = DestinationConfig::parse(&destination_config(mode_text)).unwrap();
            for (source_text, source) in [
                ("full_refresh", SourceSyncMode::FullRefresh),
                ("incremental", SourceSyncMode::Incremental),
            ] {
                assert_eq!(
                    config.mode_for_source(source_text).is_ok(),
                    declared.supports_pair(source, core_mode)
                );
            }
        }
        assert!(declared.control_columns);
        assert_eq!(declared.checkpoint, CheckpointBehavior::WithRun);
    }
}
