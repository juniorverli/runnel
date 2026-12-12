//! Column naming and the schema `runnel-enrich describe` prints.

mod common;

use std::collections::BTreeSet;

use common::{connection, edited, enrich_of};
use runnel_enrich::{
    check_stream_schemas, operation_columns, output_schema, parse_enrich, row_columns,
};
use serde_json::{Value, json};

fn block_of(connection: &Value) -> runnel_enrich::EnrichBlock {
    parse_enrich(enrich_of(connection), connection, None).expect("valid")
}

fn names(columns: Vec<runnel_enrich::Column>) -> Vec<String> {
    columns.into_iter().map(|c| c.name).collect()
}

#[test]
fn each_kind_names_its_columns() {
    let block = block_of(&connection());
    let ops = &block.outputs[0].operations;
    let op = |name: &str| ops.iter().find(|o| o.name == name).unwrap();
    assert_eq!(
        names(operation_columns(op("transcript"))),
        [
            "transcript",
            "transcript_language",
            "transcript_duration_seconds",
            "transcript_segments_json"
        ]
    );
    assert_eq!(names(operation_columns(op("summary"))), ["summary"]);
    assert_eq!(
        names(operation_columns(op("sentiment"))),
        ["sentiment", "sentiment_score"]
    );
    assert_eq!(
        names(operation_columns(op("visit_reason"))),
        [
            "visit_reason",
            "visit_reason_confidence",
            "visit_reason_rationale",
            "visit_reason_other_suggestion",
            "visit_reason_taxonomy_version"
        ]
    );
}

#[test]
fn a_multi_label_classification_adds_the_labels_column() {
    let connection = edited(|c| {
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["visit_reason"]["multi_label"] =
            json!(true);
    });
    let block = block_of(&connection);
    let op = block.outputs[0]
        .operations
        .iter()
        .find(|o| o.name == "visit_reason")
        .unwrap();
    assert!(names(operation_columns(op)).contains(&"visit_reason_labels_json".to_owned()));
}

#[test]
fn the_row_columns_are_fixed() {
    assert_eq!(
        row_columns(),
        [
            "_runnel_enrich_status",
            "_runnel_enrich_errors_json",
            "_runnel_enrich_model",
            "_runnel_enrich_model_version",
            "_runnel_enrich_digest",
            "_runnel_enrich_mode",
            "_runnel_enrich_input_tokens",
            "_runnel_enrich_output_tokens",
            "_runnel_enrich_cost_usd",
            "_runnel_enrich_enriched_at"
        ]
    );
}

#[test]
fn the_printed_schema_is_a_complete_declaration_that_the_check_accepts() {
    let connection = connection();
    let block = block_of(&connection);
    let schema = output_schema(&block, "memo_enrichment").expect("the table exists");
    assert_eq!(schema["type"], "object");
    assert_eq!(schema["additionalProperties"], false);
    let required: BTreeSet<&str> = schema["required"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    for column in [
        "survey_id",
        "memo_id",
        "_runnel_enrich_status",
        "visit_reason_taxonomy_version",
        "growth_topic_taxonomy_version",
    ] {
        assert!(required.contains(column), "{column} is required");
    }
    assert_eq!(required.len(), 5);
    let properties = schema["properties"].as_object().unwrap();
    assert_eq!(properties["sentiment_score"]["minimum"], json!(-1));
    assert_eq!(
        properties["visit_reason_taxonomy_version"]["type"],
        json!(["string", "null"])
    );
    assert_eq!(
        properties["_runnel_enrich_enriched_at"]["format"],
        "date-time"
    );
    let statuses: Vec<&str> = properties["_runnel_enrich_status"]["enum"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(
        statuses,
        [
            "succeeded",
            "partial",
            "failed",
            "skipped_too_large",
            "waiting_for_batch"
        ]
    );
    assert_eq!(
        properties["_runnel_enrich_mode"]["enum"],
        json!(["online", "batch", null])
    );
    for column in [
        "_runnel_enrich_input_tokens",
        "_runnel_enrich_output_tokens",
        "_runnel_enrich_cost_usd",
        "_runnel_enrich_model_version",
    ] {
        assert!(properties.contains_key(column), "{column}");
    }

    let edited = edited(|c| c["output"]["stream_schemas"]["memo_enrichment"] = schema.clone());
    let diagnostics = check_stream_schemas(&block, &edited, None);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
}

#[test]
fn an_unknown_table_has_no_schema() {
    let block = block_of(&connection());
    assert!(output_schema(&block, "missing").is_none());
}
