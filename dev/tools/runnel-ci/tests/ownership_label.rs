//! The smoke script's BigQuery ownership label must equal the planner's
//! `scoped_pipeline_label_value`. The same rows are pinned as literals in
//! `destinations/bigquery/tests/unit/bigquery_planner/table/tests.rs`; a change on either side fails.
use runnel_ci::smoke::ownership_label;

#[test]
fn ownership_label_matches_the_gcp_planner() {
    for (bucket, pipeline, label) in [
        (
            "control-bucket-one",
            "shared",
            "3094d9a113f04884c108274cc3937c8b",
        ),
        (
            "control-bucket-two",
            "shared",
            "d55a8124dd043f7a692eef2e138be3a8",
        ),
        (
            "control-bucket-one",
            "conn",
            "6810d56cfab87656af0319b1a8655da2",
        ),
    ] {
        assert_eq!(ownership_label(bucket, pipeline), label);
    }
}
