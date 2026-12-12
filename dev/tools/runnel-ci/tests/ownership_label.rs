//! The smoke script's BigQuery ownership label must equal the planner's
//! `scoped_connection_label_value`. The same rows are pinned as literals in
//! `destinations/bigquery/tests/unit/bigquery_planner/table/tests.rs`; a change on either side fails.
use runnel_ci::smoke::ownership_label;

#[test]
fn ownership_label_matches_the_gcp_planner() {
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
        assert_eq!(ownership_label(bucket, connection), label);
    }
}
