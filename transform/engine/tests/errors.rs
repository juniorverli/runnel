//! Typed errors: SQL, missing relation, schema problems, invalid requests and limits.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use common::*;
use runnel_transform::{LimitKind, Limits, TransformError};

fn sql_error_of(sql: &str) -> TransformError {
    run_one("out", sql, &inputs_of(fixture_batch())).expect_err("the query must fail")
}

#[test]
fn a_syntax_error_is_a_sql_error_naming_the_output() {
    match sql_error_of("SELECT * FROM raw WHERE") {
        TransformError::Sql { output, .. } => assert_eq!(output, "out"),
        other => panic!("expected Sql, got {other:?}"),
    }
}

#[test]
fn an_unknown_column_is_a_sql_error() {
    match sql_error_of("SELECT no_such_column FROM raw") {
        TransformError::Sql { output, message } => {
            assert_eq!(output, "out");
            assert!(
                message.to_lowercase().contains("no_such_column"),
                "message: {message}"
            );
        }
        other => panic!("expected Sql, got {other:?}"),
    }
}

#[test]
fn a_relation_that_was_not_supplied_is_a_missing_relation_error() {
    match sql_error_of("SELECT * FROM other_table") {
        TransformError::MissingRelation { output, relation } => {
            assert_eq!(output, "out");
            assert_eq!(relation, "other_table");
        }
        other => panic!("expected MissingRelation, got {other:?}"),
    }
}

#[test]
fn a_relation_with_no_batches_is_a_schema_error() {
    let inputs = BTreeMap::from([("raw".to_string(), Vec::<RecordBatch>::new())]);

    match run_one("out", SURVEYS_SQL, &inputs) {
        Err(TransformError::Schema { relation, .. }) => assert_eq!(relation, "raw"),
        other => panic!("expected Schema, got {other:?}"),
    }
}

#[test]
fn batches_of_one_relation_with_different_schemas_are_a_schema_error() {
    let other_schema = Arc::new(Schema::new(vec![Field::new(
        "_runnel_record_json",
        DataType::Utf8,
        true,
    )]));
    let other = RecordBatch::try_new(
        other_schema,
        vec![Arc::new(StringArray::from(vec![Some("{}")]))],
    )
    .expect("batch");
    let inputs = BTreeMap::from([("raw".to_string(), vec![fixture_batch(), other])]);

    match run_one("out", SURVEYS_SQL, &inputs) {
        Err(TransformError::Schema { relation, message }) => {
            assert_eq!(relation, "raw");
            assert!(!message.is_empty());
        }
        other => panic!("expected Schema, got {other:?}"),
    }
}

#[test]
fn an_empty_output_list_is_an_invalid_request() {
    let result = runnel_transform::run(&inputs_of(fixture_batch()), &[], &default_limits());

    assert!(
        matches!(result, Err(TransformError::InvalidRequest { .. })),
        "got {result:?}"
    );
}

#[test]
fn duplicate_output_names_are_an_invalid_request() {
    let result = runnel_transform::run(
        &inputs_of(fixture_batch()),
        &[("surveys", SURVEYS_SQL), ("surveys", SURVEYS_SQL)],
        &default_limits(),
    );

    assert!(
        matches!(result, Err(TransformError::InvalidRequest { .. })),
        "got {result:?}"
    );
}

#[test]
fn a_relation_name_that_is_not_lowercase_is_an_invalid_request() {
    let inputs = BTreeMap::from([("Raw".to_string(), vec![fixture_batch()])]);

    let result = run_one("out", SURVEYS_SQL, &inputs);

    assert!(
        matches!(result, Err(TransformError::InvalidRequest { .. })),
        "got {result:?}"
    );
}

#[test]
fn the_input_row_limit_is_enforced_before_any_query_runs() {
    let limits = Limits {
        max_memory_bytes: 256 << 20,
        max_input_rows: 8,
        max_input_bytes: 1 << 30,
    };

    match runnel_transform::run(
        &inputs_of(fixture_batch()),
        &[("surveys", SURVEYS_SQL)],
        &limits,
    ) {
        Err(TransformError::LimitExceeded {
            kind,
            max,
            actual,
            output,
        }) => {
            assert_eq!(kind, LimitKind::InputRows);
            assert_eq!(max, 8);
            assert_eq!(actual, Some(9));
            assert_eq!(output, None);
        }
        other => panic!("expected LimitExceeded, got {other:?}"),
    }
}

#[test]
fn the_input_bytes_limit_is_enforced_before_any_query_runs() {
    let limits = Limits {
        max_memory_bytes: 256 << 20,
        max_input_rows: 1_000_000,
        max_input_bytes: 1024,
    };

    match runnel_transform::run(
        &inputs_of(fixture_batch()),
        &[("surveys", SURVEYS_SQL)],
        &limits,
    ) {
        Err(TransformError::LimitExceeded {
            kind, max, actual, ..
        }) => {
            assert_eq!(kind, LimitKind::InputBytes);
            assert_eq!(max, 1024);
            assert!(actual.is_some_and(|bytes| bytes > 1024));
        }
        other => panic!("expected LimitExceeded, got {other:?}"),
    }
}

#[test]
fn the_memory_limit_stops_an_operator_that_needs_more_memory_than_allowed() {
    // Build a sort that needs far more working memory than the input itself. The limit is the
    // input size, so the input check passes and the sort operator hits the memory pool.
    let rows: Vec<RawRow> = (0..4_000)
        .map(|i| RawRow {
            payload: Some(format!(
                r#"{{"surveyId":"c{i}","padding":"{}"}}"#,
                "p".repeat(800)
            )),
            extracted_at: Some(at(i)),
            raw_id: format!("raw-{i}"),
            survey_id: Some(format!("c{i}")),
            start: Some(at(0)),
            end: Some(at(1)),
            direction: None,
        })
        .collect();
    let batch = batch_of(&rows);
    let input_bytes = batch.get_array_memory_size() as u64;
    let limits = Limits {
        max_memory_bytes: input_bytes,
        max_input_rows: 1_000_000,
        max_input_bytes: 1 << 30,
    };
    let sql = "SELECT \"surveyId\" FROM raw ORDER BY _runnel_record_json";

    match runnel_transform::run(&inputs_of(batch), &[("sorted", sql)], &limits) {
        Err(TransformError::LimitExceeded {
            kind, max, output, ..
        }) => {
            assert_eq!(kind, LimitKind::MemoryBytes);
            assert_eq!(max, input_bytes);
            assert_eq!(output.as_deref(), Some("sorted"));
        }
        other => panic!("expected LimitExceeded from the memory pool, got {other:?}"),
    }
}

#[test]
fn every_error_has_a_readable_message() {
    let errors = [
        sql_error_of("SELECT * FROM raw WHERE"),
        sql_error_of("SELECT * FROM other_table"),
        TransformError::InvalidRequest {
            message: "no outputs".into(),
        },
        TransformError::Cancelled {
            output: "out".into(),
        },
    ];
    for error in errors {
        assert!(!error.to_string().is_empty(), "empty message for {error:?}");
    }
}

#[test]
fn run_cancellable_stops_when_cancel_flag_is_set() {
    use std::sync::atomic::AtomicBool;

    let cancel = Arc::new(AtomicBool::new(true));
    let limits = Limits {
        max_input_rows: 1_000,
        max_input_bytes: 1 << 30,
        max_memory_bytes: 64 << 20,
    };
    let result = runnel_transform::run_cancellable(
        &inputs_of(fixture_batch()),
        &[("out", "SELECT _runnel_raw_id FROM raw")],
        &limits,
        None,
        cancel,
    );
    assert_eq!(
        result,
        Err(TransformError::Cancelled {
            output: "out".to_owned(),
        })
    );
}
