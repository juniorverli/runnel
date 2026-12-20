//! The Parquet, Avro, CSV, ORC and JSON Lines writers every object destination uses (GCS, S3, Azure Blob Storage,
//! the local directory and the Iceberg data files) conform to the output contract: the rows they
//! write, read back by name, pass `runnel_core::output_contract::conformance::verify`, and a retried
//! attempt of a run writes the raw ids of one that was not retried. Parquet and Avro files carry the
//! contract version in their metadata. CSV, ORC and JSON Lines files carry none: CSV and JSON Lines have
//! no metadata, and the ORC library writes none. The version is asserted absent for all three, so a
//! change to that is noticed.
use apache_avro::{Reader, Schema, types::Value as AvroValue};
use arrow_array::{Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow_schema::{DataType, TimeUnit};
use orc_rust::{arrow_reader::ArrowReaderBuilder, schema::TimestampPrecision};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use runnel_core::{
    execution::{ExecutionError, ObjectPort, RecordSink},
    mapping::{Mapper, RecordContext},
    output_contract::{
        CONTRACT_VERSION, PAYLOAD_COLUMN, VERSION_METADATA_KEY, conformance,
        conformance::{NormalizedRow, RunFacts},
    },
};
use runnel_formats::{
    AvroRecordSink, BatchLimits, CsvRecordSink, JsonlRecordSink, OrcRecordSink, ParquetRecordSink,
};
use serde_json::{Value, json};
use std::{
    iter::Peekable,
    str::Chars,
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Clone, Default)]
struct MemoryStore(Arc<Mutex<Vec<Vec<u8>>>>);

impl ObjectPort for MemoryStore {
    fn put(&mut self, _: &str, data: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        let mut objects = self.0.lock().unwrap();
        objects.push(data);
        Ok(objects.len() as u64)
    }
}

fn limits() -> BatchLimits {
    BatchLimits {
        records: 100,
        bytes: 1024 * 1024,
        upload_timeout: Duration::from_secs(5),
    }
}

/// The conformance records, mapped under `context`, written as one file of `format`.
fn written(format: &str, context: &RecordContext) -> Vec<u8> {
    let mapper = Mapper::compile_with_metadata(&conformance::schema(), format).unwrap();
    let rows: Vec<Value> = conformance::records()
        .iter()
        .enumerate()
        .map(|(index, record)| {
            mapper
                .map_record_with_context(0, index, record, context, &[])
                .unwrap()
        })
        .collect();
    let store = MemoryStore::default();
    let inspect = store.clone();
    let (base, pipeline, run, attempt) = (
        "base".to_owned(),
        context.pipeline_id.clone(),
        context.run_id.clone(),
        context.attempt_id.clone(),
    );
    match format {
        "parquet" => {
            let mut sink = ParquetRecordSink::new(
                store,
                base,
                pipeline,
                run,
                attempt,
                mapper.format_schema(),
                limits(),
            )
            .unwrap();
            sink.page(0, &rows).unwrap();
            sink.finish().unwrap();
        }
        "avro" => {
            let mut sink = AvroRecordSink::new(
                store,
                base,
                pipeline,
                run,
                attempt,
                mapper.format_schema(),
                limits(),
            )
            .unwrap();
            sink.page(0, &rows).unwrap();
            sink.finish().unwrap();
        }
        "csv" => {
            let mut sink = CsvRecordSink::new(
                store,
                base,
                pipeline,
                run,
                attempt,
                mapper.format_schema(),
                limits(),
            )
            .unwrap();
            sink.page(0, &rows).unwrap();
            sink.finish().unwrap();
        }
        "orc" => {
            let mut sink = OrcRecordSink::new(
                store,
                base,
                pipeline,
                run,
                attempt,
                mapper.format_schema(),
                limits(),
            )
            .unwrap();
            sink.page(0, &rows).unwrap();
            sink.finish().unwrap();
        }
        "jsonl" => {
            let mut sink = JsonlRecordSink::new(
                store,
                base,
                pipeline,
                run,
                attempt,
                mapper.format_schema(),
                limits(),
            )
            .unwrap();
            sink.page(0, &rows).unwrap();
            sink.finish().unwrap();
        }
        other => panic!("{other} has no conformance writer"),
    }
    let objects = inspect.0.lock().unwrap();
    assert_eq!(objects.len(), 1);
    objects[0].clone()
}

/// A cell as a JSON value: text and numbers as themselves, a timestamp as microseconds, and the
/// two JSON columns parsed.
fn row(columns: Vec<(String, Value)>) -> NormalizedRow {
    let columns = columns.into_iter().map(|(name, value)| {
        let value = match (name.as_str(), &value) {
            (PAYLOAD_COLUMN | "_runnel_metadata_json", Value::String(text)) => {
                serde_json::from_str(text).unwrap()
            }
            _ => value,
        };
        (name, value)
    });
    conformance::normalized(columns)
}

/// The rows of the Arrow batches a Parquet or an ORC reader returned, one cell per column by name.
fn arrow_rows(batches: Vec<RecordBatch>) -> Vec<NormalizedRow> {
    let mut rows = Vec::new();
    for batch in batches {
        for index in 0..batch.num_rows() {
            let columns = batch
                .schema()
                .fields()
                .iter()
                .enumerate()
                .map(|(position, field)| {
                    let array = batch.column(position);
                    let value = if array.is_null(index) {
                        Value::Null
                    } else {
                        match field.data_type() {
                            DataType::Utf8 => json!(
                                array
                                    .as_any()
                                    .downcast_ref::<StringArray>()
                                    .unwrap()
                                    .value(index)
                            ),
                            DataType::Int64 => json!(
                                array
                                    .as_any()
                                    .downcast_ref::<Int64Array>()
                                    .unwrap()
                                    .value(index)
                            ),
                            DataType::Timestamp(TimeUnit::Microsecond, _) => json!(
                                array
                                    .as_any()
                                    .downcast_ref::<TimestampMicrosecondArray>()
                                    .unwrap()
                                    .value(index)
                            ),
                            other => panic!("unexpected column type {other:?}"),
                        }
                    };
                    (field.name().clone(), value)
                })
                .collect();
            rows.push(row(columns));
        }
    }
    rows
}

fn parquet_rows(bytes: Vec<u8>) -> (Vec<NormalizedRow>, Option<String>) {
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
    let version = builder
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .and_then(|values| {
            values
                .iter()
                .find(|value| value.key == VERSION_METADATA_KEY)
        })
        .and_then(|value| value.value.clone());
    let batches = builder
        .build()
        .unwrap()
        .map(|batch| batch.unwrap())
        .collect();
    (arrow_rows(batches), version)
}

fn orc_rows(bytes: Vec<u8>) -> (Vec<NormalizedRow>, Option<String>) {
    let builder = ArrowReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .unwrap()
        .with_timestamp_precision(TimestampPrecision::Microsecond);
    let batches = builder.build().map(|batch| batch.unwrap()).collect();
    (arrow_rows(batches), None)
}

/// One CSV field. A quoted field is text, even when empty. An unquoted empty field is `None`, the
/// null of the dialect. A doubled quote inside a quoted field is one quote.
fn csv_field(chars: &mut Peekable<Chars<'_>>) -> Option<String> {
    let mut value = String::new();
    let quoted = chars.peek() == Some(&'"');
    if quoted {
        chars.next();
        loop {
            match chars.next() {
                Some('"') if chars.peek() == Some(&'"') => {
                    chars.next();
                    value.push('"');
                }
                Some('"') => break,
                Some(character) => value.push(character),
                None => panic!("a quoted field is never closed"),
            }
        }
    } else {
        while let Some(&character) = chars.peek() {
            if matches!(character, ',' | '\r' | '\n') {
                break;
            }
            value.push(character);
            chars.next();
        }
    }
    (quoted || !value.is_empty()).then_some(value)
}

/// Every record of a CSV object, each field as `csv_field` reads it. The object must start without a
/// byte-order mark and end each record with CRLF.
fn csv_cells(bytes: &[u8]) -> Vec<Vec<Option<String>>> {
    assert!(!bytes.starts_with(b"\xEF\xBB\xBF"), "a byte-order mark");
    let text = std::str::from_utf8(bytes).unwrap();
    let mut chars = text.chars().peekable();
    let mut rows = Vec::new();
    while chars.peek().is_some() {
        let mut row = Vec::new();
        loop {
            row.push(csv_field(&mut chars));
            match chars.next() {
                Some(',') => {}
                Some('\r') => {
                    assert_eq!(
                        chars.next(),
                        Some('\n'),
                        "a carriage return without a line feed"
                    );
                    break;
                }
                Some('\n') | None => break,
                Some(other) => panic!("{other:?} after a field"),
            }
        }
        rows.push(row);
    }
    rows
}

/// The JSON value of one non-null CSV cell: integers and timestamps as numbers, and every other
/// cell as text. `row` parses the two JSON columns from that text.
fn csv_cell(name: &str, text: &str) -> Value {
    match name {
        "id" | "_runnel_generation_id" => json!(text.parse::<i64>().unwrap()),
        "_runnel_extracted_at" | "_runnel_loaded_at" => json!(
            chrono::DateTime::parse_from_rfc3339(text)
                .unwrap()
                .timestamp_micros()
        ),
        _ => json!(text),
    }
}

fn csv_rows(bytes: Vec<u8>) -> (Vec<NormalizedRow>, Option<String>) {
    let cells = csv_cells(&bytes);
    // A standard RFC 4180 reader takes the same text for every field, so the two readers agree.
    let standard: Vec<Vec<String>> = csv::ReaderBuilder::new()
        .has_headers(false)
        .from_reader(&bytes[..])
        .records()
        .map(|record| record.unwrap().iter().map(str::to_owned).collect())
        .collect();
    let text: Vec<Vec<String>> = cells
        .iter()
        .map(|record| {
            record
                .iter()
                .map(|cell| cell.clone().unwrap_or_default())
                .collect()
        })
        .collect();
    assert_eq!(standard, text);
    let (header, body) = cells.split_first().expect("a header row");
    let names: Vec<String> = header
        .iter()
        .map(|name| name.clone().expect("a column name"))
        .collect();
    let rows = body
        .iter()
        .map(|record| {
            row(names
                .iter()
                .zip(record)
                .map(|(name, cell)| {
                    let value = match cell {
                        None => Value::Null,
                        Some(text) => csv_cell(name, text),
                    };
                    (name.clone(), value)
                })
                .collect())
        })
        .collect();
    (rows, None)
}

/// Every record of a JSON Lines object, read with the standard JSON reader. The object must start
/// without a byte-order mark and end each record with a line feed alone. A number is an integer, and
/// a timestamp is text that this reads as microseconds, as the other readers return it.
fn jsonl_rows(bytes: Vec<u8>) -> (Vec<NormalizedRow>, Option<String>) {
    assert!(!bytes.starts_with(b"\xEF\xBB\xBF"), "a byte-order mark");
    assert!(bytes.ends_with(b"\n"), "a record without its line feed");
    assert!(!bytes.contains(&b'\r'), "a carriage return");
    let text = std::str::from_utf8(&bytes).unwrap();
    let rows = text
        .split_terminator('\n')
        .map(|line| {
            let Value::Object(members) = serde_json::from_str::<Value>(line).unwrap() else {
                panic!("a line that is not an object: {line}");
            };
            row(members
                .into_iter()
                .map(|(name, value)| {
                    let value = match value {
                        Value::Null => Value::Null,
                        Value::Number(number) => json!(number.as_i64().expect("an integer")),
                        Value::String(text)
                            if matches!(
                                name.as_str(),
                                "_runnel_extracted_at" | "_runnel_loaded_at"
                            ) =>
                        {
                            json!(
                                chrono::DateTime::parse_from_rfc3339(&text)
                                    .unwrap()
                                    .timestamp_micros()
                            )
                        }
                        Value::String(text) => json!(text),
                        other => panic!("unexpected value {other:?}"),
                    };
                    (name, value)
                })
                .collect())
        })
        .collect();
    (rows, None)
}

fn avro_value(value: AvroValue) -> Value {
    match value {
        AvroValue::Null => Value::Null,
        AvroValue::String(text) => json!(text),
        AvroValue::Long(number) | AvroValue::TimestampMicros(number) => json!(number),
        AvroValue::Int(number) => json!(number),
        AvroValue::Union(_, inner) => avro_value(*inner),
        other => panic!("unexpected value {other:?}"),
    }
}

fn avro_rows(bytes: Vec<u8>) -> (Vec<NormalizedRow>, Option<String>) {
    let reader = Reader::new(&bytes[..]).unwrap();
    assert!(matches!(reader.writer_schema(), Schema::Record(_)));
    let version = reader
        .user_metadata()
        .get(VERSION_METADATA_KEY)
        .map(|value| String::from_utf8(value.clone()).unwrap());
    let rows = reader
        .map(|record| match record.unwrap() {
            AvroValue::Record(fields) => row(fields
                .into_iter()
                .map(|(name, value)| (name, avro_value(value)))
                .collect()),
            other => panic!("a record, not {other:?}"),
        })
        .collect();
    (rows, version)
}

fn facts(context: &RecordContext) -> RunFacts {
    let micros = context.extracted_at.timestamp_micros();
    RunFacts {
        pipeline_id: context.pipeline_id.clone(),
        run_id: context.run_id.clone(),
        stream_key: context.stream_key.clone(),
        records: conformance::records(),
        record_offset: 0,
        not_before_micros: micros,
        not_after_micros: micros,
    }
}

fn raw_ids(rows: &[NormalizedRow]) -> Vec<Value> {
    let mut ids: Vec<Value> = rows
        .iter()
        .map(|row| row.columns["_runnel_raw_id"].clone())
        .collect();
    ids.sort_by_key(Value::to_string);
    ids
}

#[test]
fn parquet_conforms_to_output_contract() {
    let context = conformance::context();
    let (rows, version) = parquet_rows(written("parquet", &context));
    conformance::verify(&facts(&context), &rows).unwrap_or_else(|violation| panic!("{violation}"));
    assert_eq!(version, Some(CONTRACT_VERSION.to_string()));
}

#[test]
fn avro_conforms_to_output_contract() {
    let context = conformance::context();
    let (rows, version) = avro_rows(written("avro", &context));
    conformance::verify(&facts(&context), &rows).unwrap_or_else(|violation| panic!("{violation}"));
    assert_eq!(version, Some(CONTRACT_VERSION.to_string()));
}

#[test]
fn csv_conforms_to_output_contract() {
    let context = conformance::context();
    let (rows, version) = csv_rows(written("csv", &context));
    conformance::verify(&facts(&context), &rows).unwrap_or_else(|violation| panic!("{violation}"));
    assert_eq!(version, None, "a CSV file carries no contract version");
}

#[test]
fn orc_conforms_to_output_contract() {
    let context = conformance::context();
    let (rows, version) = orc_rows(written("orc", &context));
    conformance::verify(&facts(&context), &rows).unwrap_or_else(|violation| panic!("{violation}"));
    assert_eq!(version, None, "an ORC file carries no contract version");
}

#[test]
fn jsonl_conforms_to_output_contract() {
    let context = conformance::context();
    let (rows, version) = jsonl_rows(written("jsonl", &context));
    conformance::verify(&facts(&context), &rows).unwrap_or_else(|violation| panic!("{violation}"));
    assert_eq!(
        version, None,
        "a JSON Lines file carries no contract version"
    );
}

#[test]
fn a_retried_attempt_writes_the_raw_ids_of_a_run_that_was_not_retried() {
    type ReadRows = fn(Vec<u8>) -> (Vec<NormalizedRow>, Option<String>);
    let first = conformance::context();
    let retry = RecordContext {
        attempt_id: "conformance-attempt-2".to_owned(),
        ..first.clone()
    };
    for (format, read) in [
        ("parquet", parquet_rows as ReadRows),
        ("avro", avro_rows as ReadRows),
        ("csv", csv_rows as ReadRows),
        ("orc", orc_rows as ReadRows),
        ("jsonl", jsonl_rows as ReadRows),
    ] {
        let (clean, _) = read(written(format, &first));
        let (retried, _) = read(written(format, &retry));
        assert_eq!(raw_ids(&clean), raw_ids(&retried), "{format}");
        conformance::verify(&facts(&retry), &retried)
            .unwrap_or_else(|violation| panic!("{format}: {violation}"));
    }
}
