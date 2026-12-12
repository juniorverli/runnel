use super::check_connection;
use serde_json::{Value, json};

fn codes(source: &Value) -> Vec<&'static str> {
    let connection = json!({
        "streams": [{"name": "surveys", "sync_mode": "incremental"}],
        "sluice": {"outputs": {"survey_readings": {"sql": "transform/survey_readings.sql", "primary_key": ["source_raw_id"]}}},
    });
    let mut errors = Vec::new();
    check_connection(source, &connection, &mut errors);
    errors.iter().map(|d| d.code).collect()
}

#[test]
fn only_a_runnel_view_or_files_source_may_carry_a_valid_block() {
    assert!(codes(&json!({"type": "view"})).is_empty());
    assert!(codes(&json!({"type": "files"})).is_empty());
    assert_eq!(
        codes(&json!({"type": "api"})),
        ["RNL-SLUICE-SOURCE-UNSUPPORTED"]
    );
    assert_eq!(codes(&json!({})), ["RNL-SLUICE-SOURCE-UNSUPPORTED"]);
}

fn enrich_codes(source: &Value, connection: &Value) -> Vec<&'static str> {
    let mut errors = Vec::new();
    check_connection(source, connection, &mut errors);
    errors.iter().map(|d| d.code).collect()
}

#[test]
fn an_enrich_block_is_kept_opaque_and_gated_by_source() {
    let connection = json!({
        "streams": [{"name": "surveys", "sync_mode": "incremental"}],
        "ouzel": {"stream": "surveys", "anything": ["at", "all"]},
    });
    assert!(enrich_codes(&json!({"type": "view"}), &connection).is_empty());
    assert!(enrich_codes(&json!({"type": "files"}), &connection).is_empty());
    assert_eq!(
        enrich_codes(&json!({"type": "api"}), &connection),
        ["RNL-OUZEL-SOURCE-UNSUPPORTED"]
    );
}

#[test]
fn transform_and_enrich_are_refused_together() {
    let connection = json!({
        "streams": [{"name": "surveys", "sync_mode": "incremental"}],
        "sluice": {"outputs": {"survey_readings": {"sql": "transform/survey_readings.sql", "primary_key": ["source_raw_id"]}}},
        "ouzel": {},
    });
    assert_eq!(
        enrich_codes(&json!({"type": "view"}), &connection),
        ["RNL-OUZEL-WITH-SLUICE"]
    );
}

#[test]
fn a_map_of_stages_is_not_gated_by_source() {
    let connection = json!({
        "streams": [{"name": "surveys", "sync_mode": "incremental"}],
        "ouzel": {"surveys-ouzel": {"input": {"stream": "surveys"}}},
        "sluice": {"surveys-sluice": {"inputs": [{"stream": "surveys"}]}},
    });
    assert!(enrich_codes(&json!({"type": "api"}), &connection).is_empty());
}
