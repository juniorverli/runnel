//! Fixtures shared by the BigQuery planner's unit tests.
use serde_json::{Value, json};

pub(crate) fn destination_config(write_mode: &str) -> Value {
    json!({
        "type":"bigquery",
        "project_id":"runnel-test-1",
        "dataset_id":"analytics",
        "location":"US",
        "table_prefix":"api",
        "write_mode":write_mode,
        "schema":{"type":"object","required":["id"],"properties":{
            "id":{"type":"integer"},"payload":{"type":"object"}
        }}
    })
}

#[test]
fn bigquery_merge_lists_added_columns() {
    use super::*;
    // The legacy raw layout sorts `note` after every column the table has, as BigQuery appends it.
    let config = DestinationConfig::parse(&serde_json::json!({
        "type":"bigquery",
        "project_id":"runnel-test-1",
        "dataset_id":"analytics",
        "location":"US",
        "table_prefix":"api",
        "write_mode":"append",
        "schema":{"type":"object","required":["id"],"properties":{
            "id":{"type":"integer"},"note":{"type":"string"}
        }}
    }))
    .unwrap();
    let plan = config
        .plan_stream(
            "conn",
            "incremental",
            "[null,\"items\"]",
            "stage_items",
            &["id".into()],
            None,
        )
        .unwrap();
    assert!(plan.sql.contains("`note`"), "{}", plan.sql);
}
