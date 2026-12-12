use super::*;
use crate::bigquery_planner::tests::*;
use crate::bigquery_planner::*;
use serde_json::json;

#[test]
fn bigquery_stream_table_ids_are_stable_and_do_not_expose_stream_names() {
    let config = DestinationConfig::parse(&destination_config("append")).unwrap();
    let first = config
        .table_for_stream("conn", "[null,\"private stream name\"]")
        .unwrap();
    let same = config
        .table_for_stream("conn", "[null,\"private stream name\"]")
        .unwrap();
    let other = config.table_for_stream("conn", "[null,\"other\"]").unwrap();
    assert_eq!(first, same);
    assert_ne!(first, other);
    assert!(first.table.starts_with("api_"));
    assert_eq!(first.table.strip_prefix("api_").unwrap().len(), 32);
    assert!(!first.table.contains("private"));
}

#[test]
fn stream_tables_are_scoped_by_connection_within_a_shared_dataset_and_prefix() {
    let config = DestinationConfig::parse(&destination_config("overwrite")).unwrap();
    let first = config.table_for_stream("a", "[null,\"items\"]").unwrap();
    let second = config.table_for_stream("b", "[null,\"items\"]").unwrap();
    assert_eq!(first.project, second.project);
    assert_eq!(first.dataset, second.dataset);
    assert_ne!(first.table, second.table);
    let mut digest = Sha256::new();
    digest.update(b"runnel-bigquery-table-v2\na\n[null,\"items\"]");
    assert_eq!(
        first.table,
        format!("api_{}", &hex::encode(digest.finalize())[..32])
    );
    assert!(config.table_for_stream("", "items").is_err());
    assert!(config.table_for_stream("a\nb", "items").is_err());
    let first_plan = config
        .plan_stream(
            "a",
            "full_refresh",
            "[null,\"items\"]",
            "stage_a",
            &[],
            None,
        )
        .unwrap();
    let second_plan = config
        .plan_stream(
            "b",
            "full_refresh",
            "[null,\"items\"]",
            "stage_b",
            &[],
            None,
        )
        .unwrap();
    assert_ne!(first_plan.target, second_plan.target);
    assert!(combine_transaction_plans(&[first_plan, second_plan]).is_ok());
}

#[test]
fn stream_tables_and_owner_labels_are_scoped_by_control_store_deployment() {
    let config = DestinationConfig::parse(&destination_config("overwrite")).unwrap();
    let stream = "[null,\"items\"]";
    let first = config
        .table_for_scoped_stream("control-bucket-one", "shared", stream)
        .unwrap();
    let second = config
        .table_for_scoped_stream("control-bucket-two", "shared", stream)
        .unwrap();
    assert_ne!(first.table, second.table);
    assert_ne!(
        scoped_connection_label_value("control-bucket-one", "shared").unwrap(),
        scoped_connection_label_value("control-bucket-two", "shared").unwrap()
    );
    assert!(
        config
            .table_for_scoped_stream("", "shared", stream)
            .is_err()
    );
}

#[test]
fn connection_label_values_are_bounded_lowercase_hex_digests() {
    let label = connection_label_value("bq-cli-test").unwrap();
    assert_eq!(label, connection_label_value("bq-cli-test").unwrap());
    assert_ne!(label, connection_label_value("other").unwrap());
    assert_eq!(label.len(), 32);
    assert!(label.len() <= 63);
    assert!(
        label
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    );
    assert!(!label.contains("bq-cli-test"));
    assert!(connection_label_value("").is_err());
    assert!(connection_label_value("a\nb").is_err());
}

#[test]
fn table_prefix_reserves_room_for_the_128_bit_stream_suffix() {
    let mut config = destination_config("append");
    config["table_prefix"] = json!("x".repeat(992));
    assert_eq!(
        DestinationConfig::parse(&config).unwrap_err().path,
        "/table_prefix"
    );
    config["table_prefix"] = json!("x".repeat(991));
    let parsed = DestinationConfig::parse(&config).unwrap();
    assert!(parsed.table_for_stream("conn", "items").is_ok());
}

#[test]
fn identifier_components_are_quoted_without_accepting_sql_fragments() {
    assert_eq!(quote_identifier("dataset_1").unwrap(), "`dataset_1`");
    assert_eq!(quote_identifier("my-project").unwrap(), "`my-project`");
    assert!(quote_identifier("dataset.table").is_err());
    assert!(quote_identifier("x` UNION SELECT 1").is_err());
}

#[test]
fn ownership_label_rows_are_pinned_for_the_smoke_script_rule() {
    // dev/tools/runnel-ci/tests/ownership_label.rs pins the same rows: a change on either side fails.
    for (bucket, connection, label) in [
        (
            "control-bucket-one",
            "shared",
            "015b4325083d2385d1dd1ecb49e2c086",
        ),
        (
            "control-bucket-two",
            "shared",
            "074b84b59c5dd042254b32ad0fd7c48a",
        ),
        (
            "control-bucket-one",
            "conn",
            "59434b3ab36522c4a9220e3c3456d88e",
        ),
    ] {
        assert_eq!(
            scoped_connection_label_value(bucket, connection).unwrap(),
            label
        );
    }
}
