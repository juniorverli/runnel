//! `surveys` (a plain typed projection) on the synthetic fixture, and the empty-result schema rule.

mod common;

use std::collections::BTreeMap;

use arrow::array::RecordBatch;
use common::*;

#[test]
fn surveys_projects_every_raw_row_including_a_null_payload() {
    let out = run_one("surveys", SURVEYS_SQL, &inputs_of(fixture_batch())).expect("surveys runs");

    assert_eq!(rows(&out), fixture_surveys_rows());
}

#[test]
fn surveys_output_schema_is_declared() {
    let out = run_one("surveys", SURVEYS_SQL, &inputs_of(fixture_batch())).expect("surveys runs");

    assert_eq!(
        schema_of(&out),
        vec![
            "survey_uid:Utf8",
            "survey_start_at:Timestamp(Microsecond, Some(\"UTC\"))",
            "survey_end_at:Timestamp(Microsecond, Some(\"UTC\"))",
            "origin_direction:Utf8",
            "extracted_at:Timestamp(Microsecond, Some(\"UTC\"))",
            "source_raw_id:Utf8",
        ]
    );
}

#[test]
fn an_empty_result_still_carries_the_declared_schema() {
    let sql = "SELECT \"surveyId\" AS survey_uid FROM raw WHERE 1 = 0";

    let out = run_one("empty", sql, &inputs_of(fixture_batch())).expect("empty result runs");

    let total: usize = out.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total, 0);
    assert_eq!(schema_of(&out), vec!["survey_uid:Utf8"]);
}

#[test]
fn several_outputs_run_over_the_same_inputs() {
    let inputs: BTreeMap<_, _> = inputs_of(fixture_batch());

    let out = runnel_transform::run(
        &inputs,
        &[
            ("survey_readings", SURVEY_READINGS_SQL),
            ("surveys", SURVEYS_SQL),
        ],
        &default_limits(),
    )
    .expect("both outputs run");

    assert_eq!(
        out.keys().map(String::as_str).collect::<Vec<_>>(),
        vec!["survey_readings", "surveys"]
    );
    assert_eq!(
        rows(&out["survey_readings"]),
        fixture_survey_readings_rows()
    );
    assert_eq!(rows(&out["surveys"]), fixture_surveys_rows());
}
