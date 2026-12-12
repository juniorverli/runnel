use super::check_connection;
use serde_json::{Value, json};

fn codes(source: &Value) -> Vec<&'static str> {
    let connection = json!({
        "streams": [{"name": "surveys", "sync_mode": "incremental"}],
        "transform": {"outputs": {"survey_readings": {"sql": "transform/survey_readings.sql", "primary_key": ["source_raw_id"]}}},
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
        ["RNL-TRANSFORM-SOURCE-UNSUPPORTED"]
    );
    assert_eq!(codes(&json!({})), ["RNL-TRANSFORM-SOURCE-UNSUPPORTED"]);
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
        "enrich": {"stream": "surveys", "anything": ["at", "all"]},
    });
    assert!(enrich_codes(&json!({"type": "view"}), &connection).is_empty());
    assert!(enrich_codes(&json!({"type": "files"}), &connection).is_empty());
    assert_eq!(
        enrich_codes(&json!({"type": "api"}), &connection),
        ["RNL-ENRICH-SOURCE-UNSUPPORTED"]
    );
}

#[test]
fn transform_and_enrich_are_refused_together() {
    let connection = json!({
        "streams": [{"name": "surveys", "sync_mode": "incremental"}],
        "transform": {"outputs": {"survey_readings": {"sql": "transform/survey_readings.sql", "primary_key": ["source_raw_id"]}}},
        "enrich": {},
    });
    assert_eq!(
        enrich_codes(&json!({"type": "view"}), &connection),
        ["RNL-ENRICH-WITH-TRANSFORM"]
    );
}

#[test]
fn a_map_of_stages_is_not_gated_by_source() {
    let connection = json!({
        "streams": [{"name": "surveys", "sync_mode": "incremental"}],
        "enrich": {"surveys-enrich": {"input": {"stream": "surveys"}}},
        "transform": {"surveys-transform": {"inputs": [{"stream": "surveys"}]}},
    });
    assert!(enrich_codes(&json!({"type": "api"}), &connection).is_empty());
}
