//! Shared fixtures for the Runnel Transform tests. All data is synthetic.

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::util::display::array_value_to_string;

use runnel_transform::{Limits, TransformError};

pub const SURVEY_READINGS_SQL: &str = include_str!("../../sql/survey_readings.sql");
pub const SURVEYS_SQL: &str = include_str!("../../sql/surveys.sql");

/// Base instant of the fixture, in microseconds since the Unix epoch.
pub const BASE_MICROS: i64 = 1_800_000_000_000_000;

/// The instant `seconds` after the base, in microseconds.
pub fn at(seconds: i64) -> i64 {
    BASE_MICROS + seconds * 1_000_000
}

pub fn raw_schema() -> SchemaRef {
    let ts = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    Arc::new(Schema::new(vec![
        Field::new("_runnel_record_json", DataType::Utf8, true),
        Field::new("_runnel_extracted_at", ts.clone(), true),
        Field::new("_runnel_raw_id", DataType::Utf8, false),
        Field::new("_runnel_generation_id", DataType::Utf8, false),
        Field::new("_runnel_metadata_json", DataType::Utf8, true),
        Field::new("surveyId", DataType::Utf8, true),
        Field::new("surveyStart", ts.clone(), true),
        Field::new("surveyEnd", ts, true),
        Field::new("originDirection", DataType::Utf8, true),
    ]))
}

/// One raw row. A field that a test does not need stays `None`.
#[derive(Default, Clone)]
pub struct RawRow {
    pub payload: Option<String>,
    pub extracted_at: Option<i64>,
    pub raw_id: String,
    pub survey_id: Option<String>,
    pub start: Option<i64>,
    pub end: Option<i64>,
    pub direction: Option<String>,
}

pub fn batch_of(rows: &[RawRow]) -> RecordBatch {
    let utc = Some("UTC".to_string());
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter(
            rows.iter().map(|r| r.payload.as_deref()),
        )),
        Arc::new(
            TimestampMicrosecondArray::from_iter(rows.iter().map(|r| r.extracted_at))
                .with_timezone_opt(utc.clone()),
        ),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.raw_id.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|_| "gen-1"))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|_| "{}"))),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|r| r.survey_id.as_deref()),
        )),
        Arc::new(
            TimestampMicrosecondArray::from_iter(rows.iter().map(|r| r.start))
                .with_timezone_opt(utc.clone()),
        ),
        Arc::new(
            TimestampMicrosecondArray::from_iter(rows.iter().map(|r| r.end)).with_timezone_opt(utc),
        ),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|r| r.direction.as_deref()),
        )),
    ];
    RecordBatch::try_new(raw_schema(), columns).expect("fixture matches the raw schema")
}

/// Nine edge-case rows with the same shapes as the engine spike fixture. The expected
/// rows of the tests are derived from the SQL stage by stage.
pub fn fixture_batch() -> RecordBatch {
    let rows = vec![
        // 1. two observers; camera and probe readings; memo true and false
        RawRow {
            payload: Some(r#"{"surveyId":"c1","observers":[{"role":"visitor","readings":[{"readingId":"s1","instrument":"camera","memo":true},{"readingId":"s2","instrument":"probe","memo":false}]},{"role":"curator","readings":[{"readingId":"s3","instrument":"camera","memo":false}]}]}"#.into()),
            extracted_at: Some(at(1)),
            raw_id: "raw-1".into(),
            survey_id: Some("c1".into()),
            start: Some(at(10)),
            end: Some(at(20)),
            direction: Some("inbound".into()),
        },
        // 2. no observers key; no end
        RawRow {
            payload: Some(r#"{"surveyId":"c2"}"#.into()),
            extracted_at: Some(at(2)),
            raw_id: "raw-2".into(),
            survey_id: Some("c2".into()),
            start: Some(at(10)),
            end: None,
            direction: None,
        },
        // 3. empty observers array
        RawRow {
            payload: Some(r#"{"surveyId":"c3","observers":[]}"#.into()),
            extracted_at: Some(at(3)),
            raw_id: "raw-3".into(),
            survey_id: Some("c3".into()),
            start: Some(at(10)),
            end: Some(at(30)),
            direction: Some("outbound".into()),
        },
        // 4. observer without readings; observer with readings null
        RawRow {
            payload: Some(r#"{"surveyId":"c4","observers":[{"role":"kiosk"},{"role":"sorter","readings":null}]}"#.into()),
            extracted_at: Some(at(4)),
            raw_id: "raw-4".into(),
            survey_id: Some("c4".into()),
            start: Some(at(10)),
            end: Some(at(40)),
            direction: None,
        },
        // 5. reading without instrument; reading with instrument null
        RawRow {
            payload: Some(r#"{"surveyId":"c5","observers":[{"role":"visitor","readings":[{"readingId":"s9"},{"readingId":"s10","instrument":null,"memo":null}]}]}"#.into()),
            extracted_at: Some(at(5)),
            raw_id: "raw-5".into(),
            survey_id: Some("c5".into()),
            start: Some(at(10)),
            end: Some(at(50)),
            direction: None,
        },
        // 6. camera reading without readingId and without role
        RawRow {
            payload: Some(r#"{"surveyId":"c6","observers":[{"readings":[{"instrument":"camera","memo":true}]}]}"#.into()),
            extracted_at: Some(at(6)),
            raw_id: "raw-6".into(),
            survey_id: Some("c6".into()),
            start: Some(at(10)),
            end: Some(at(60)),
            direction: Some("inbound".into()),
        },
        // 7. NULL payload
        RawRow {
            payload: None,
            extracted_at: Some(at(7)),
            raw_id: "raw-7".into(),
            survey_id: Some("c7".into()),
            start: Some(at(10)),
            end: Some(at(70)),
            direction: None,
        },
        // 8. empty readings; role JSON null
        RawRow {
            payload: Some(r#"{"surveyId":"c8","observers":[{"role":null,"readings":[]}]}"#.into()),
            extracted_at: Some(at(8)),
            raw_id: "raw-8".into(),
            survey_id: Some("c8".into()),
            start: Some(at(10)),
            end: Some(at(80)),
            direction: None,
        },
        // 9. camera reading with memo given as the string "true"; no survey id column
        RawRow {
            payload: Some(r#"{"surveyId":"c9","observers":[{"role":"curator","readings":[{"readingId":"s20","instrument":"camera","memo":"true"}]}]}"#.into()),
            extracted_at: None,
            raw_id: "raw-9".into(),
            survey_id: None,
            start: None,
            end: None,
            direction: None,
        },
    ];
    batch_of(&rows)
}

/// Expected `survey_readings` rows of [`fixture_batch`], sorted as [`rows`] sorts them.
pub fn fixture_survey_readings_rows() -> Vec<Vec<String>> {
    vec![
        row(&["NULL", "NULL", "curator", "s20", "NULL", "NULL", "raw-9"]),
        row(&[
            "c1",
            "1800000020000000",
            "curator",
            "s3",
            "false",
            "1800000001000000",
            "raw-1",
        ]),
        row(&[
            "c1",
            "1800000020000000",
            "visitor",
            "s1",
            "true",
            "1800000001000000",
            "raw-1",
        ]),
        row(&[
            "c6",
            "1800000060000000",
            "NULL",
            "NULL",
            "true",
            "1800000006000000",
            "raw-6",
        ]),
    ]
}

/// Expected `surveys` rows of [`fixture_batch`], sorted as [`rows`] sorts them.
pub fn fixture_surveys_rows() -> Vec<Vec<String>> {
    vec![
        row(&["NULL", "NULL", "NULL", "NULL", "NULL", "raw-9"]),
        row(&[
            "c1",
            "1800000010000000",
            "1800000020000000",
            "inbound",
            "1800000001000000",
            "raw-1",
        ]),
        row(&[
            "c2",
            "1800000010000000",
            "NULL",
            "NULL",
            "1800000002000000",
            "raw-2",
        ]),
        row(&[
            "c3",
            "1800000010000000",
            "1800000030000000",
            "outbound",
            "1800000003000000",
            "raw-3",
        ]),
        row(&[
            "c4",
            "1800000010000000",
            "1800000040000000",
            "NULL",
            "1800000004000000",
            "raw-4",
        ]),
        row(&[
            "c5",
            "1800000010000000",
            "1800000050000000",
            "NULL",
            "1800000005000000",
            "raw-5",
        ]),
        row(&[
            "c6",
            "1800000010000000",
            "1800000060000000",
            "inbound",
            "1800000006000000",
            "raw-6",
        ]),
        row(&[
            "c7",
            "1800000010000000",
            "1800000070000000",
            "NULL",
            "1800000007000000",
            "raw-7",
        ]),
        row(&[
            "c8",
            "1800000010000000",
            "1800000080000000",
            "NULL",
            "1800000008000000",
            "raw-8",
        ]),
    ]
}

pub fn inputs_of(batch: RecordBatch) -> BTreeMap<String, Vec<RecordBatch>> {
    BTreeMap::from([("raw".to_string(), vec![batch])])
}

pub fn default_limits() -> Limits {
    Limits {
        max_memory_bytes: 256 << 20,
        max_input_rows: 1_000_000,
        max_input_bytes: 1 << 30,
    }
}

/// Runs one query as output `name` over `inputs` with the default limits.
pub fn run_one(
    name: &str,
    sql: &str,
    inputs: &BTreeMap<String, Vec<RecordBatch>>,
) -> Result<Vec<RecordBatch>, TransformError> {
    let mut out = runnel_transform::run(inputs, &[(name, sql)], &default_limits())?;
    Ok(out.remove(name).expect("the requested output is returned"))
}

/// Canonical rows: each value as text, NULL as `NULL`, timestamps as epoch microseconds, rows
/// sorted. The sort makes the comparison independent of the engine's row order.
pub fn rows(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    for batch in batches {
        let columns: Vec<ArrayRef> = batch
            .columns()
            .iter()
            .map(|c| match c.data_type() {
                DataType::Timestamp(_, _) => {
                    cast(c, &DataType::Timestamp(TimeUnit::Microsecond, None))
                        .and_then(|t| cast(&t, &DataType::Int64))
                        .expect("timestamp casts to epoch micros")
                }
                _ => c.clone(),
            })
            .collect();
        for index in 0..batch.num_rows() {
            out.push(
                columns
                    .iter()
                    .map(|c| {
                        if c.is_null(index) {
                            "NULL".to_string()
                        } else {
                            array_value_to_string(c, index).expect("displayable value")
                        }
                    })
                    .collect(),
            );
        }
    }
    out.sort();
    out
}

/// `name:type` of every column, in order.
pub fn schema_of(batches: &[RecordBatch]) -> Vec<String> {
    let schema = batches.first().expect("at least one batch").schema();
    schema
        .fields()
        .iter()
        .map(|f| format!("{}:{:?}", f.name(), f.data_type()))
        .collect()
}

pub fn row(values: &[&str]) -> Vec<String> {
    values.iter().map(|v| v.to_string()).collect()
}
