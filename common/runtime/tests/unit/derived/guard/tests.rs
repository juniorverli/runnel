use std::sync::Arc;

use arrow::array::{Float64Array, Int64Array, StringArray};
use arrow::datatypes::{Field, Schema};

use super::*;

fn batch(ids: Vec<Option<i64>>, names: Vec<Option<&str>>, ratios: Vec<Option<f64>>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("ratio", DataType::Float64, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(names)),
            Arc::new(Float64Array::from(ratios)),
        ],
    )
    .expect("batch")
}

fn key(columns: &[&str]) -> Vec<String> {
    columns.iter().map(|column| (*column).to_owned()).collect()
}

#[test]
fn a_null_in_a_key_column_names_the_output_and_the_column() {
    let batches = [batch(
        vec![Some(1), Some(2)],
        vec![Some("a"), None],
        vec![None, None],
    )];
    let found = check_output(
        Block::TRANSFORM,
        "surveys",
        &key(&["id", "name"]),
        &batches,
        10,
    )
    .expect_err("null key");
    assert_eq!(found.code, "RNL-TRANSFORM-PRIMARY-KEY-NULL");
    assert_eq!(found.path, "/transform/outputs/surveys/columns/name");
    assert!(check_output(Block::TRANSFORM, "surveys", &key(&["id"]), &batches, 10).is_ok());
}

#[test]
fn a_key_column_the_output_lacks_is_refused_like_a_null() {
    let batches = [batch(vec![Some(1)], vec![Some("a")], vec![None])];
    let found = check_output(
        Block::TRANSFORM,
        "surveys",
        &key(&["missing"]),
        &batches,
        10,
    )
    .expect_err("no column");
    assert_eq!(found.code, "RNL-TRANSFORM-PRIMARY-KEY-NULL");
}

#[test]
fn nan_and_infinity_are_refused_and_null_floats_pass() {
    for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let batches = [batch(vec![Some(1)], vec![Some("a")], vec![Some(bad)])];
        let found = check_output(Block::TRANSFORM, "surveys", &key(&["id"]), &batches, 10)
            .expect_err("non-finite");
        assert_eq!(found.code, "RNL-TRANSFORM-NON-FINITE-NUMBER");
        assert_eq!(found.path, "/transform/outputs/surveys/columns/ratio");
    }
    let batches = [batch(vec![Some(1)], vec![Some("a")], vec![None])];
    assert!(check_output(Block::TRANSFORM, "surveys", &key(&["id"]), &batches, 10).is_ok());
}

#[test]
fn more_rows_than_the_record_limit_is_refused() {
    let batches = [batch(
        vec![Some(1), Some(2), Some(3)],
        vec![Some("a"); 3],
        vec![None; 3],
    )];
    let found = check_output(Block::TRANSFORM, "surveys", &key(&["id"]), &batches, 2)
        .expect_err("too many rows");
    assert_eq!(found.code, "RNL-TRANSFORM-LIMIT-EXCEEDED");
    assert!(check_output(Block::TRANSFORM, "surveys", &key(&["id"]), &batches, 3).is_ok());
}

#[test]
fn the_merge_budget_counts_the_committed_view_with_the_new_rows() {
    assert!(check_merge_budget(Block::TRANSFORM, "surveys", 5, 5, 100, 10, 100).is_ok());
    let over_rows =
        check_merge_budget(Block::TRANSFORM, "surveys", 6, 5, 100, 10, 100).expect_err("rows");
    assert_eq!(over_rows.code, "RNL-TRANSFORM-LIMIT-EXCEEDED");
    assert!(check_merge_budget(Block::TRANSFORM, "surveys", 1, 1, 101, 10, 100).is_err());
}

#[test]
fn held_memory_over_the_budget_is_refused_with_a_registered_code() {
    assert!(check_memory("/transform/outputs", 100, 100).is_ok());
    let found = check_memory("/transform/outputs", 101, 100).expect_err("over");
    assert_eq!(found.code, "RNL-TRANSFORM-LIMIT-EXCEEDED");
    assert_eq!(found.path, "/transform/outputs");
}
