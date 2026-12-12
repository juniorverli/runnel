//! NULL and missing-key behaviour of `survey_readings`. Each case is one payload, so a failure names
//! the exact JSON shape that changed.

mod common;

use std::collections::BTreeMap;

use arrow::array::RecordBatch;
use common::*;

/// One raw row per payload, all with the same non-payload fields.
fn payloads(values: &[Option<&str>]) -> BTreeMap<String, Vec<RecordBatch>> {
    let rows: Vec<RawRow> = values
        .iter()
        .enumerate()
        .map(|(i, payload)| RawRow {
            payload: payload.map(str::to_string),
            extracted_at: Some(at(i as i64)),
            raw_id: format!("raw-{i}"),
            survey_id: Some(format!("c{i}")),
            start: Some(at(10)),
            end: Some(at(20)),
            direction: None,
        })
        .collect();
    inputs_of(batch_of(&rows))
}

fn readings_of(values: &[Option<&str>]) -> Vec<Vec<String>> {
    rows(
        &run_one("survey_readings", SURVEY_READINGS_SQL, &payloads(values))
            .expect("survey_readings runs"),
    )
}

#[test]
fn a_null_payload_an_empty_object_and_a_missing_observers_key_give_no_rows() {
    let out = readings_of(&[
        None,
        Some("{}"),
        Some(r#"{"surveyId":"x"}"#),
        Some(r#"{"observers":null}"#),
    ]);

    assert!(out.is_empty(), "got rows: {out:?}");
}

#[test]
fn a_camera_reading_without_reading_id_or_role_keeps_the_row_with_nulls() {
    let out = readings_of(&[Some(
        r#"{"observers":[{"readings":[{"instrument":"camera","memo":true}]}]}"#,
    )]);

    assert_eq!(
        out,
        vec![row(&[
            "c0",
            "1800000020000000",
            "NULL",
            "NULL",
            "true",
            "1800000000000000",
            "raw-0"
        ])]
    );
}

#[test]
fn memo_is_true_or_false_only_when_it_is_a_json_boolean() {
    let reading = |memo: &str| {
        format!(r#"{{"observers":[{{"readings":[{{"instrument":"camera",{memo}}}]}}]}}"#)
    };
    let cases = [
        (r#""memo":true"#, "true"),
        (r#""memo":false"#, "false"),
        (r#""memo":"true""#, "NULL"),
        (r#""memo":"false""#, "NULL"),
        (r#""memo":1"#, "NULL"),
        (r#""memo":null"#, "NULL"),
        (r#""readingId":"s""#, "NULL"),
    ];
    for (memo, expected) in cases {
        let payload = reading(memo);
        let out = readings_of(&[Some(payload.as_str())]);
        assert_eq!(out.len(), 1, "one row for {memo}");
        assert_eq!(out[0][4], expected, "has_memo for {memo}");
    }
}

#[test]
fn only_the_exact_instrument_camera_is_kept() {
    let reading = |instrument: &str| {
        format!(
            r#"{{"observers":[{{"readings":[{{"readingId":"s","instrument":{instrument}}}]}}]}}"#
        )
    };
    let instruments = [
        r#""camera""#,
        r#""probe""#,
        r#""spectrometer""#,
        r#""Camera""#,
        "null",
    ];
    for instrument in instruments {
        let payload = reading(instrument);
        let out = readings_of(&[Some(payload.as_str())]);
        let expected = if instrument == r#""camera""# { 1 } else { 0 };
        assert_eq!(out.len(), expected, "rows for instrument {instrument}");
    }
}

#[test]
fn a_null_role_is_a_null_column_and_the_reading_is_still_kept() {
    let out = readings_of(&[Some(
        r#"{"observers":[{"role":null,"readings":[{"readingId":"s1","instrument":"camera"}]}]}"#,
    )]);

    assert_eq!(
        out,
        vec![row(&[
            "c0",
            "1800000020000000",
            "NULL",
            "s1",
            "NULL",
            "1800000000000000",
            "raw-0"
        ])]
    );
}

#[test]
fn an_observer_with_several_camera_readings_gives_one_row_per_reading() {
    let out = readings_of(&[Some(
        r#"{"observers":[{"role":"curator","readings":[{"readingId":"a","instrument":"camera"},{"readingId":"b","instrument":"camera"},{"readingId":"c","instrument":"probe"}]}]}"#,
    )]);

    assert_eq!(out.len(), 2);
    assert_eq!(out[0][3], "a");
    assert_eq!(out[1][3], "b");
}
