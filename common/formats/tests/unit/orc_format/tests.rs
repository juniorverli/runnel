use super::*;
use crate::{
    BatchLimits, OrcRecordSink, ParquetRecordSink, decode_orc_records, decode_parquet_records,
};
use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use runnel_core::execution::{Compression, ObjectPort, RecordSink};
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Objects written to an in-memory store, in the order they were put.
#[derive(Clone, Default)]
struct Objects(Arc<Mutex<Vec<Vec<u8>>>>);

impl ObjectPort for Objects {
    fn put(&mut self, _path: &str, data: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        let mut objects = self.0.lock().unwrap();
        objects.push(data);
        Ok(objects.len() as u64)
    }
}

fn limits(records: usize) -> BatchLimits {
    BatchLimits {
        records,
        bytes: 1 << 30,
        upload_timeout: Duration::from_secs(5),
    }
}

/// The objects an ORC sink writes for `pages`, cut into parts of at most `records_per_part` records.
fn orc_objects(schema: &Value, pages: &[Vec<Value>], records_per_part: usize) -> Vec<Vec<u8>> {
    let store = Objects::default();
    let mut sink = OrcRecordSink::new(
        store.clone(),
        "base".into(),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        schema,
        limits(records_per_part),
    )
    .unwrap();
    for page in pages {
        sink.page(0, page).unwrap();
    }
    sink.finish().unwrap();
    store.0.lock().unwrap().clone()
}

fn orc_round_trip(schema: &Value, rows: &[Value]) -> Vec<Value> {
    orc_objects(schema, &[rows.to_vec()], 10_000)
        .iter()
        .flat_map(|bytes| decode_orc_records(bytes, schema, 1 << 30, 100_000).unwrap())
        .collect()
}

fn parquet_round_trip(schema: &Value, rows: &[Value]) -> Vec<Value> {
    let store = Objects::default();
    let mut sink = ParquetRecordSink::new(
        store.clone(),
        "base".into(),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        schema,
        limits(10_000),
    )
    .unwrap();
    sink.page(0, rows).unwrap();
    sink.finish().unwrap();
    let objects = store.0.lock().unwrap().clone();
    objects
        .iter()
        .flat_map(|bytes| decode_parquet_records(bytes, 1 << 30, 100_000).unwrap())
        .collect()
}

/// A JSON number that keeps its text, so `12.30` stays `12.30` for a decimal column.
fn number(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

fn every_type_schema() -> Value {
    json!({
        "type": "object",
        "required": ["id"],
        "properties": {
            "id": {"type": "integer"},
            "flag": {"type": "boolean"},
            "ratio": {"type": "number"},
            "amount": {
                "type": "number",
                "format": "decimal",
                "x-runnel-precision": 10,
                "x-runnel-scale": 2
            },
            "name": {"type": "string"},
            "day": {"type": "string", "format": "date"},
            "clock": {"type": "string", "format": "time"},
            "created": {"type": "string", "format": "date-time"}
        }
    })
}

/// The stored object read by the ORC library itself, not by this crate's decoder.
fn library_batches(bytes: &[u8]) -> Vec<RecordBatch> {
    let reader =
        orc_rust::arrow_reader::ArrowReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
            .unwrap()
            .build();
    reader.collect::<Result<Vec<_>, _>>().unwrap()
}

#[test]
fn every_type_with_nulls_reads_back_as_the_parquet_decode_gives_it() {
    let schema = every_type_schema();
    let rows = vec![
        json!({
            "id": 1, "flag": true, "ratio": 0.30000000000000004, "amount": number("12.30"),
            "name": "", "day": "2026-09-29", "clock": "12:30:00.5",
            "created": "2026-09-29T10:00:00.123456789+02:00", "_runnel_record_json": "{}"
        }),
        json!({
            "id": 2, "flag": false, "ratio": 1e21, "amount": number("-0.01"),
            "name": "quote \" comma , newline \n cr \r nul \u{0} ü",
            "day": "1970-01-01", "clock": "00:00:00", "created": "1969-12-31T23:59:58.500000Z",
            "_runnel_record_json": "{\"a\":[1,2]}"
        }),
        json!({
            "id": 3, "flag": null, "ratio": null, "amount": null, "name": null,
            "day": null, "clock": null, "created": null, "_runnel_record_json": "{}"
        }),
    ];
    let orc = orc_round_trip(&schema, &rows);
    assert_eq!(orc, parquet_round_trip(&schema, &rows));
    assert_eq!(orc.len(), 3);
    assert_eq!(orc[0]["day"], "2026-09-29");
    assert_eq!(orc[0]["amount"], number("12.30"));
    assert_eq!(orc[0]["created"], "2026-09-29T08:00:00.123456Z");
    assert_eq!(orc[2]["amount"], Value::Null);
    assert_eq!(orc[2]["_runnel_record_json"], "{}");
}

#[test]
fn the_library_reads_the_object_with_the_types_the_mapping_names() {
    let rows = vec![json!({
        "id": 7, "flag": true, "ratio": 2.5, "amount": number("3.14"), "name": null,
        "day": "2026-09-29", "clock": "12:30:00", "created": "2026-09-29T10:00:00Z",
        "_runnel_record_json": "{\"k\":true}"
    })];
    let objects = orc_objects(&every_type_schema(), &[rows], 10);
    let object = &objects[0];
    assert_eq!(
        &object[..3],
        b"ORC",
        "an ORC file starts with its magic bytes"
    );
    let batches = library_batches(object);
    let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total, 1);
    // The library writes the columns in the order of their names, as the Parquet writer does.
    let schema = batches[0].schema();
    let types: Vec<(&str, DataType)> = schema
        .fields()
        .iter()
        .map(|field| (field.name().as_str(), field.data_type().clone()))
        .collect();
    assert_eq!(
        types,
        vec![
            ("amount", DataType::Utf8),
            ("clock", DataType::Utf8),
            (
                "created",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
            ),
            ("day", DataType::Date32),
            ("flag", DataType::Boolean),
            ("id", DataType::Int64),
            ("name", DataType::Utf8),
            ("ratio", DataType::Float64),
            ("_runnel_record_json", DataType::Utf8),
        ]
    );
    let batch = &batches[0];
    let id = batch
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(id.value(0), 7);
    assert_eq!(
        batch.column_by_name("name").unwrap().null_count(),
        1,
        "the null name is a null"
    );
    let amount = batch
        .column_by_name("amount")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    assert_eq!(
        amount.value(0),
        "3.14",
        "a decimal is stored as its exact text"
    );
}

#[test]
fn an_instant_the_library_cannot_encode_fails_the_part_and_is_never_altered() {
    // ORC-763: the library refuses an instant from 1969-12-31T23:59:59.001000Z up to the epoch, so
    // the part fails rather than store another instant. The instant before that window reads back.
    let schema = every_type_schema();
    let row = |created: &str| json!({"id": 1, "created": created, "_runnel_record_json": "{}"});
    let accepted = vec![row("1969-12-31T23:59:59.000999Z")];
    assert_eq!(
        orc_round_trip(&schema, &accepted),
        parquet_round_trip(&schema, &accepted)
    );
    let refused = vec![row("1969-12-31T23:59:59.001000Z")];
    let mut sink = OrcRecordSink::new(
        Objects::default(),
        "base".into(),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        &schema,
        limits(10),
    )
    .unwrap();
    assert!(matches!(sink.page(0, &refused), Err(ExecutionError::Sink)));
    assert_eq!(
        parquet_round_trip(&schema, &refused).len(),
        1,
        "Parquet stores the same instant"
    );
}

#[test]
fn hostile_strings_and_json_text_read_back_unchanged() {
    let long = format!("{},\"{}\"\r\n", "x".repeat(40_000), "y".repeat(20_000));
    let names = [
        "",
        " ",
        "NULL",
        "\\N",
        "a,b",
        "q\"q",
        "\"",
        "line\nfeed",
        "cr\rlf",
        "crlf\r\nend",
        "nul\0byte",
        "é🚀 ünïcode",
        "trailing\"",
        "\"leading",
        long.as_str(),
    ];
    let rows: Vec<Value> = names
        .iter()
        .enumerate()
        .map(|(id, name)| {
            json!({
                "id": id,
                "name": name,
                "_runnel_record_json": format!("{{\"text\":{}}}", serde_json::to_string(name).unwrap())
            })
        })
        .collect();
    let schema = json!({"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}});
    let orc = orc_round_trip(&schema, &rows);
    assert_eq!(orc.len(), names.len());
    for (read, expected) in orc.iter().zip(&rows) {
        assert_eq!(read["name"], expected["name"]);
        assert_eq!(read["_runnel_record_json"], expected["_runnel_record_json"]);
    }
}

#[test]
fn a_file_of_several_stripes_reads_back_every_row_in_order() {
    // About 6 MiB of text: more than one stripe of 4 MiB of Arrow input.
    let text = "v".repeat(1_000);
    let rows: Vec<Value> = (0..6_000)
        .map(|id| json!({"id": id, "name": text, "_runnel_record_json": "{}"}))
        .collect();
    let schema = json!({"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}});
    let objects = orc_objects(
        &schema,
        &[rows[..4_000].to_vec(), rows[4_000..].to_vec()],
        100_000,
    );
    assert_eq!(objects.len(), 1);
    let stripes = orc_rust::arrow_reader::ArrowReaderBuilder::try_new(
        bytes::Bytes::copy_from_slice(&objects[0]),
    )
    .unwrap()
    .file_metadata()
    .stripe_metadatas()
    .len();
    assert!(stripes > 1, "the object holds {stripes} stripe");
    let decoded: Vec<Value> = objects
        .iter()
        .flat_map(|bytes| decode_orc_records(bytes, &schema, 1 << 30, 100_000).unwrap())
        .collect();
    assert_eq!(decoded.len(), 6_000);
    assert_eq!(decoded[0]["id"], 0);
    assert_eq!(decoded[5_999]["id"], 5_999);
    assert_eq!(decoded, rows);
}

#[test]
fn a_file_with_other_columns_is_refused_not_misread() {
    let rows = vec![json!({"id": 1, "name": "a", "_runnel_record_json": "{}"})];
    let schema = json!({"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}});
    let objects = orc_objects(&schema, &[rows], 10);
    let other = json!({"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}, "label": {"type": "string"}}});
    assert_eq!(
        decode_orc_records(&objects[0], &other, 1 << 30, 100).unwrap_err(),
        ExecutionError::Unsupported
    );
}

#[test]
fn a_damaged_object_fails_closed() {
    let rows = vec![json!({"id": 1, "_runnel_record_json": "{}"})];
    let schema =
        json!({"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}}});
    let objects = orc_objects(&schema, &[rows], 10);
    let mut truncated = objects[0].clone();
    truncated.truncate(truncated.len() / 2);
    assert!(decode_orc_records(&truncated, &schema, 1 << 30, 100).is_err());
    assert!(decode_orc_records(b"not an orc file", &schema, 1 << 30, 100).is_err());
}

#[test]
fn the_row_budget_fails_closed_before_more_rows_are_decoded() {
    let rows: Vec<Value> = (0..5)
        .map(|id| json!({"id": id, "_runnel_record_json": "{}"}))
        .collect();
    let schema =
        json!({"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}}});
    let objects = orc_objects(&schema, &[rows], 10);
    assert_eq!(
        decode_orc_records(&objects[0], &schema, 1 << 30, 4).unwrap_err(),
        ExecutionError::Budget
    );
    assert_eq!(
        decode_orc_records(&objects[0], &schema, 1 << 30, 5)
            .unwrap()
            .len(),
        5
    );
}

#[test]
fn each_codec_the_format_names_maps_to_the_library_codec_and_the_others_are_refused() {
    assert!(matches!(orc_codec(Compression::Default), Ok(Some(_))));
    assert!(matches!(orc_codec(Compression::Snappy), Ok(Some(_))));
    assert!(matches!(orc_codec(Compression::Zstd(3)), Ok(Some(_))));
    assert!(matches!(orc_codec(Compression::Lz4), Ok(Some(_))));
    assert!(matches!(orc_codec(Compression::None), Ok(None)));
    assert_eq!(
        orc_codec(Compression::Gzip(6)).unwrap_err(),
        ExecutionError::Configuration
    );
    assert_eq!(
        orc_codec(Compression::Deflate(6)).unwrap_err(),
        ExecutionError::Configuration
    );
}

#[test]
fn a_column_of_a_type_the_library_cannot_write_is_refused() {
    assert!(orc_data_type(&DataType::Boolean).is_ok());
    assert_eq!(
        orc_data_type(&DataType::Decimal128(10, 2)).unwrap(),
        DataType::Utf8
    );
    assert_eq!(
        orc_data_type(&DataType::Time64(TimeUnit::Microsecond)).unwrap(),
        DataType::Utf8
    );
    assert_eq!(
        orc_data_type(&DataType::Timestamp(
            TimeUnit::Microsecond,
            Some("UTC".into())
        ))
        .unwrap(),
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    );
    assert_eq!(
        orc_data_type(&DataType::Timestamp(TimeUnit::Microsecond, None)).unwrap_err(),
        ExecutionError::Configuration
    );
    assert_eq!(
        orc_data_type(&DataType::Int32).unwrap_err(),
        ExecutionError::Configuration
    );
}

#[test]
fn a_file_written_before_an_optional_column_was_added_reads_with_null_there() {
    let old = json!({"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}});
    let grown = json!({"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}, "name": {"type": "string"}, "region": {"type": "string"}}});
    let rows = vec![
        json!({"id": 1, "name": "a", "_runnel_record_json": "{}"}),
        json!({"id": 2, "name": null, "_runnel_record_json": "{}"}),
    ];
    let objects = orc_objects(&old, std::slice::from_ref(&rows), 10);
    assert_eq!(objects.len(), 1);
    assert_eq!(
        decode_orc_records(&objects[0], &grown, 1 << 30, 100).unwrap(),
        vec![
            json!({"id": 1, "name": "a", "region": null, "_runnel_record_json": "{}"}),
            json!({"id": 2, "name": null, "region": null, "_runnel_record_json": "{}"}),
        ]
    );
    // The file under the schema it was written with reads as it did.
    assert_eq!(
        decode_orc_records(&objects[0], &old, 1 << 30, 100).unwrap(),
        rows
    );
    // A file written after the column was added holds it and reads as before.
    let wide = vec![json!({"id": 3, "name": "c", "region": "north", "_runnel_record_json": "{}"})];
    assert_eq!(orc_round_trip(&grown, &wide), wide);
}

#[test]
fn a_difference_other_than_an_added_optional_column_is_still_refused_by_the_orc_reader() {
    let plain = json!({"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}});
    let wide = json!({"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}, "name": {"type": "string"}, "region": {"type": "string"}}});
    let required_name = json!({"type": "object", "required": ["id", "name"], "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}});
    let retyped = json!({"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}, "name": {"type": "integer"}}});
    let renamed = json!({"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}, "label": {"type": "string"}}});
    let written = |schema: &Value, row: Value| orc_objects(schema, &[vec![row]], 10).remove(0);
    let old = written(
        &plain,
        json!({"id": 1, "name": "a", "_runnel_record_json": "{}"}),
    );
    let with_region = written(
        &wide,
        json!({"id": 1, "name": "a", "region": "x", "_runnel_record_json": "{}"}),
    );
    let without_name = written(
        &json!({"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}}}),
        json!({"id": 1, "_runnel_record_json": "{}"}),
    );
    let cases = [
        // A column the view no longer has.
        (&with_region, &plain),
        // A column the view requires, and the file does not hold.
        (&without_name, &required_name),
        // A column whose type changed.
        (&old, &retyped),
        // A column under another name.
        (&old, &renamed),
    ];
    for (bytes, schema) in cases {
        assert_eq!(
            decode_orc_records(bytes, schema, 1 << 30, 100).unwrap_err(),
            ExecutionError::Unsupported,
            "{schema}"
        );
    }
}
