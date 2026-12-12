//! What the text of a SQL error may hold. A planning error names columns, functions and fragments of
//! the SQL, so its message is kept (printable, at most 512 bytes). An error raised while the query runs
//! over the input can quote a cell, so only its class leaves Runnel Transform. Synthetic data only.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use runnel_transform::{Limits, TransformError};

/// A secret-looking string and a number that no message may repeat.
const SECRET: &str = "sk_live_9f3a1c77e0b24d58";
const BIG: i64 = i64::MAX;

fn limits() -> Limits {
    Limits {
        max_memory_bytes: 64 << 20,
        max_input_rows: 1_000,
        max_input_bytes: 1 << 30,
    }
}

fn secrets() -> BTreeMap<String, Vec<RecordBatch>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![BIG])),
            Arc::new(StringArray::from(vec![Some(SECRET)])),
        ],
    )
    .expect("batch");
    BTreeMap::from([("secrets".to_owned(), vec![batch])])
}

fn failure_of(sql: &str) -> TransformError {
    runnel_transform::run(&secrets(), &[("out", sql)], &limits()).expect_err("the query must fail")
}

fn message_of(error: &TransformError) -> String {
    match error {
        TransformError::Sql { message, .. } => message.clone(),
        other => panic!("expected a SQL error, got {other:?}"),
    }
}

#[test]
fn a_planning_error_keeps_the_engine_message_with_the_column_name() {
    let message = message_of(&failure_of("SELECT no_such_column FROM secrets"));
    assert!(message.contains("no_such_column"), "{message}");
    assert!(message.len() <= 512, "{} bytes", message.len());
}

#[test]
fn a_planning_message_is_cut_to_512_bytes_and_has_no_control_character() {
    let long = "x".repeat(2_000);
    let sql = format!("SELECT {long}\n\t, é FROM secrets");
    let message = message_of(&failure_of(&sql));
    assert!(message.len() <= 512, "{} bytes", message.len());
    assert!(!message.chars().any(char::is_control), "{message:?}");
}

#[test]
fn a_cast_failure_names_its_class_and_never_the_value() {
    for sql in [
        "SELECT CAST(label AS BIGINT) AS x FROM secrets",
        "SELECT arrow_cast(label, 'Int32') AS x FROM secrets",
        "SELECT to_timestamp(label) AS x FROM secrets",
        "SELECT CAST(id AS INT) AS x FROM secrets",
    ] {
        let error = failure_of(sql);
        let message = message_of(&error);
        let shown = format!("{error} {error:?} {message}");
        assert!(!shown.contains(SECRET), "{sql}: {shown}");
        assert!(!shown.contains(&BIG.to_string()), "{sql}: {shown}");
        assert!(
            message.contains("while it ran over the input"),
            "{sql}: {message}"
        );
        assert!(message.len() <= 512, "{sql}");
    }
}

#[test]
fn the_class_of_a_cast_failure_is_named() {
    let message = message_of(&failure_of(
        "SELECT CAST(label AS BIGINT) AS x FROM secrets",
    ));
    assert!(message.contains("cast error"), "{message}");
    let message = message_of(&failure_of("SELECT CAST(id AS INT) AS x FROM secrets"));
    assert!(message.contains("cast error"), "{message}");
}
