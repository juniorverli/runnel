//! `survey_readings` on the synthetic fixture: the two-level explode, the declared output schema and
//! the row order when the input arrives in several batches.

mod common;

use common::*;

#[test]
fn survey_readings_keeps_one_row_per_camera_reading() {
    let out = run_one(
        "survey_readings",
        SURVEY_READINGS_SQL,
        &inputs_of(fixture_batch()),
    )
    .expect("survey_readings runs");

    assert_eq!(rows(&out), fixture_survey_readings_rows());
}

#[test]
fn survey_readings_output_schema_is_declared() {
    let out = run_one(
        "survey_readings",
        SURVEY_READINGS_SQL,
        &inputs_of(fixture_batch()),
    )
    .expect("survey_readings runs");

    assert_eq!(
        schema_of(&out),
        vec![
            "survey_uid:Utf8",
            "survey_end_at:Timestamp(Microsecond, Some(\"UTC\"))",
            "observer_role:Utf8",
            "reading_uid:Utf8",
            "has_memo:Boolean",
            "extracted_at:Timestamp(Microsecond, Some(\"UTC\"))",
            "source_raw_id:Utf8",
        ]
    );
}

#[test]
fn survey_readings_is_the_same_when_the_input_is_split_into_batches() {
    let whole = fixture_batch();
    let first = whole.slice(0, 4);
    let second = whole.slice(4, whole.num_rows() - 4);
    let inputs = std::collections::BTreeMap::from([("raw".to_string(), vec![first, second])]);

    let out =
        run_one("survey_readings", SURVEY_READINGS_SQL, &inputs).expect("survey_readings runs");

    assert_eq!(rows(&out), fixture_survey_readings_rows());
}
