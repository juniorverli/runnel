use std::sync::Arc;

use arrow::array::{
    BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array, StringArray,
    TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use serde_json::json;

use super::*;

#[test]
fn every_scalar_column_the_writer_takes_becomes_a_json_cell() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("flag", DataType::Boolean, true),
        Field::new("ratio", DataType::Float64, true),
        Field::new("day", DataType::Date32, true),
        Field::new(
            "at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("price", DataType::Decimal128(10, 2), true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![9_007_199_254_740_993, 2])),
            Arc::new(StringArray::from(vec![Some("a"), None])),
            Arc::new(BooleanArray::from(vec![Some(true), None])),
            Arc::new(Float64Array::from(vec![Some(1.5), None])),
            Arc::new(Date32Array::from(vec![Some(19_000), None])),
            Arc::new(
                TimestampMicrosecondArray::from(vec![Some(1_700_000_000_000_000), None])
                    .with_timezone("UTC"),
            ),
            Arc::new(
                Decimal128Array::from(vec![Some(12_345), None])
                    .with_precision_and_scale(10, 2)
                    .expect("decimal"),
            ),
        ],
    )
    .expect("batch");
    let rows = batches_to_rows(&[batch]).expect("rows");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["id"], json!(9_007_199_254_740_993_i64));
    assert_eq!(rows[0]["name"], json!("a"));
    assert_eq!(rows[0]["flag"], json!(true));
    assert_eq!(rows[0]["ratio"], json!(1.5));
    assert_eq!(rows[0]["day"], json!("2022-01-08"));
    assert!(
        rows[0]["at"]
            .as_str()
            .is_some_and(|at| at.starts_with("2023-11-14T22:13:20"))
    );
    assert!(rows[0]["price"].is_number(), "{}", rows[0]["price"]);
    // A null cell has no key; the required column keeps its value.
    assert_eq!(rows[1], json!({"id": 2}));
}

#[test]
fn no_batch_gives_no_rows() {
    assert!(batches_to_rows(&[]).expect("rows").is_empty());
}
