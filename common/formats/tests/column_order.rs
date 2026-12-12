//! The column order of Avro and Parquet output for every column profile and record layout.
//!
//! Neither contract document states an order (`docs/compatibility/destination-output-contract.md`
//! says readers match columns by name). A reader that matches by position would break between profiles,
//! because the leading `_` sorts before `a`. This test pins the order each combination writes today, so a
//! change of order is a decision and not an accident. It changes nothing.
use apache_avro::{Reader, Schema};
use parquet::file::reader::{FileReader, SerializedFileReader};
use runnel_core::{
    execution::{ExecutionError, ObjectPort, RecordSink},
    mapping::Mapper,
};
use runnel_formats::{AvroRecordSink, BatchLimits, ParquetRecordSink};
use serde_json::{Value, json};
use std::{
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

/// Declared properties listed out of alphabetical order, to show that the written order is not the
/// declaration order.
fn schema() -> Value {
    json!({
        "type": "object",
        "required": ["name", "id"],
        "properties": {
            "url": {"type": "string"},
            "name": {"type": "string"},
            "id": {"type": "integer"}
        }
    })
}

fn limits() -> BatchLimits {
    BatchLimits {
        records: 10,
        bytes: 1024 * 1024,
        upload_timeout: Duration::from_secs(5),
    }
}

fn written(mapper: &Mapper, parquet: bool) -> Vec<u8> {
    let record = mapper
        .map_record_with_metadata(
            0,
            0,
            &json!({"id": 1, "name": "a", "url": "u"}),
            chrono::DateTime::parse_from_rfc3339("2026-11-18T00:00:00Z")
                .unwrap()
                .with_timezone(&chrono::Utc),
            &[],
        )
        .unwrap();
    let store = MemoryStore::default();
    let inspect = store.clone();
    let names = || {
        (
            "base".to_owned(),
            "connection".to_owned(),
            "run".to_owned(),
            "attempt".to_owned(),
        )
    };
    let (base, connection, run, attempt) = names();
    if parquet {
        let mut sink = ParquetRecordSink::new(
            store,
            base,
            connection,
            run,
            attempt,
            mapper.format_schema(),
            limits(),
        )
        .unwrap();
        sink.page(0, std::slice::from_ref(&record)).unwrap();
        sink.finish().unwrap();
    } else {
        let mut sink = AvroRecordSink::new(
            store,
            base,
            connection,
            run,
            attempt,
            mapper.format_schema(),
            limits(),
        )
        .unwrap();
        sink.page(0, std::slice::from_ref(&record)).unwrap();
        sink.finish().unwrap();
    }
    let objects = inspect.0.lock().unwrap();
    assert_eq!(objects.len(), 1);
    objects[0].clone()
}

fn parquet_columns(bytes: Vec<u8>) -> Vec<String> {
    let reader = SerializedFileReader::new(bytes::Bytes::from(bytes)).unwrap();
    reader
        .metadata()
        .file_metadata()
        .schema_descr()
        .root_schema()
        .get_fields()
        .iter()
        .map(|field| field.name().to_owned())
        .collect()
}

fn avro_columns(bytes: Vec<u8>) -> Vec<String> {
    let reader = Reader::new(&bytes[..]).unwrap();
    match reader.writer_schema() {
        Schema::Record(record) => record
            .fields
            .iter()
            .map(|field| field.name.clone())
            .collect(),
        other => panic!("the writer schema is a record, not {other:?}"),
    }
}

/// The rule every row below follows: the control columns in byte order of their names, then the
/// declared properties in byte order, then `_runnel_data_json`. It holds for Avro and Parquet alike.
const PLAIN_ORDER: &[&str] = &["id", "name", "url", "_runnel_data_json"];
const METADATA_ORDER: &[&str] = &[
    "_runnel_extracted_at",
    "_runnel_generation_id",
    "_runnel_loaded_at",
    "_runnel_metadata_json",
    "_runnel_raw_id",
    "id",
    "name",
    "url",
    "_runnel_data_json",
];

#[test]
fn plain_and_metadata_mappers_write_their_documented_column_order() {
    let plain_parquet = Mapper::compile(&schema(), "parquet").unwrap();
    assert_eq!(parquet_columns(written(&plain_parquet, true)), PLAIN_ORDER);
    let plain_avro = Mapper::compile(&schema(), "avro").unwrap();
    assert_eq!(avro_columns(written(&plain_avro, false)), PLAIN_ORDER);

    let meta_parquet = Mapper::compile_with_metadata(&schema(), "parquet").unwrap();
    assert_eq!(
        parquet_columns(written(&meta_parquet, true)),
        METADATA_ORDER
    );
    let meta_avro = Mapper::compile_with_metadata(&schema(), "avro").unwrap();
    assert_eq!(avro_columns(written(&meta_avro, false)), METADATA_ORDER);
}
