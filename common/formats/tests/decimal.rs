//! Exact decimal columns for JSON Schema `number` properties, through the public API. Without the
//! `decimal` setting every number column stays a 64-bit float: those bytes are pinned below.
use runnel_core::{
    destinations::{DestinationContract, LoadedDestination, ObjectDestinationContract},
    execution::{
        CompletingRecordSink, DeduplicationInput, DestinationConfig, ExecutionError, ObjectPort,
        RecordSink, WriteMode,
    },
};
use runnel_formats::{
    BatchLimits, ConfiguredRecordSink, decode_avro_records, decode_parquet_records,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

/// Each stored object's path and bytes, in the order the sink stored them.
type StoredObjects = Vec<(String, Vec<u8>)>;

/// Records every object the sink stores, in the order it stores them.
#[derive(Clone, Default)]
struct MemoryStore(Arc<Mutex<StoredObjects>>);

impl ObjectPort for MemoryStore {
    fn put(
        &mut self,
        path: &str,
        data: Vec<u8>,
        _timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        let mut objects = self.0.lock().unwrap();
        objects.push((path.to_owned(), data));
        Ok(objects.len() as u64)
    }
}

fn limits() -> BatchLimits {
    BatchLimits {
        records: 250,
        bytes: 16 * 1024 * 1024,
        upload_timeout: Duration::from_secs(5),
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn read_long(bytes: &[u8], at: &mut usize) -> i64 {
    let mut value = 0u64;
    let mut shift = 0;
    loop {
        let byte = bytes[*at];
        *at += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            break;
        }
        shift += 7;
    }
    ((value >> 1) as i64) ^ -((value & 1) as i64)
}

fn read_bytes<'a>(bytes: &'a [u8], at: &mut usize) -> &'a [u8] {
    let length = usize::try_from(read_long(bytes, at)).unwrap();
    let text = &bytes[*at..*at + length];
    *at += length;
    text
}

/// The header metadata map of an Avro container, sorted by key.
fn avro_header(bytes: &[u8]) -> BTreeMap<Vec<u8>, Vec<u8>> {
    assert_eq!(&bytes[..4], b"Obj\x01");
    let mut at = 4;
    let mut map = BTreeMap::new();
    loop {
        let mut count = read_long(bytes, &mut at);
        if count == 0 {
            break;
        }
        if count < 0 {
            count = -count;
            read_long(bytes, &mut at);
        }
        for _ in 0..count {
            let key = read_bytes(bytes, &mut at).to_vec();
            let value = read_bytes(bytes, &mut at).to_vec();
            map.insert(key, value);
        }
    }
    map
}

/// The bytes a schema decides, without the random sync marker: the header map in key order,
/// then each block's record count and stored payload.
fn avro_canonical(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    for (key, value) in &avro_header(bytes) {
        put(&mut out, key);
        put(&mut out, value);
    }
    // Skip the header map, then the 16-byte sync marker that follows it.
    let mut at = 4;
    loop {
        let mut count = read_long(bytes, &mut at);
        if count == 0 {
            break;
        }
        if count < 0 {
            count = -count;
            read_long(bytes, &mut at);
        }
        for _ in 0..count {
            read_bytes(bytes, &mut at);
            read_bytes(bytes, &mut at);
        }
    }
    at += 16;
    // Each block: its record count, its payload, then the sync marker that ends it.
    while at < bytes.len() {
        let records = read_long(bytes, &mut at);
        let payload = read_bytes(bytes, &mut at);
        at += 16;
        out.extend_from_slice(&records.to_le_bytes());
        put(&mut out, payload);
    }
    out
}

fn put(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    out.extend_from_slice(bytes);
}

/// A destination loaded through the object contract, with `options` added to the document.
fn loaded(format: &str, schema: &Value, options: Value) -> Arc<dyn LoadedDestination> {
    let mut document = json!({
        "type": "gcs",
        "bucket": "example",
        "prefix": "base",
        "format": format,
        "write_mode": "append",
        "schema": schema
    });
    if let Value::Object(entries) = options {
        document.as_object_mut().unwrap().extend(entries);
    }
    ObjectDestinationContract::new("gcs")
        .load(&document)
        .unwrap()
}

fn config(format: &str, schema: &Value, options: Value) -> DestinationConfig {
    loaded(format, schema, options)
        .object_configuration()
        .unwrap()
        .config
}

/// A schema with money columns: a required number, a nullable number, an integer and a string.
fn money_schema() -> Value {
    json!({
        "type": "object",
        "required": ["id", "price"],
        "properties": {
            "id": {"type": "integer"},
            "price": {"type": "number"},
            "discount": {"type": "number", "nullable": true},
            "name": {"type": "string"}
        }
    })
}

/// Rows whose numbers have exact decimal text and a float spelling.
fn money_rows() -> Vec<Value> {
    vec![
        json!({"id": 1, "price": 12.5, "discount": null, "name": "a", "_runnel_record_json": "{}"}),
        json!({"id": 2, "price": 0.000000001, "discount": 0.25, "name": "b", "_runnel_record_json": "{}"}),
        json!({"id": 3, "price": 1000, "discount": null, "name": "c", "_runnel_record_json": "{}"}),
    ]
}

/// Fills the metadata columns of the derived schema, as the mapper's output carries them.
fn fill(config: &DestinationConfig, mut record: Value) -> Value {
    let properties = config.schema["properties"].as_object().unwrap();
    for (name, property) in properties {
        if record.get(name).is_none() {
            record[name] = if property["nullable"] == json!(true) {
                Value::Null
            } else {
                match (property["type"].as_str(), property["format"].as_str()) {
                    (Some("integer"), _) => json!(1),
                    (Some("number"), _) => json!(0),
                    (Some("boolean"), _) => json!(false),
                    (_, Some("date-time")) => json!("2026-11-02T00:00:00Z"),
                    _ => json!("x"),
                }
            };
        }
    }
    record
}

/// Writes `records` as one append run, with the derived configuration, and returns the objects.
fn write(config: &DestinationConfig, records: &[Value]) -> StoredObjects {
    let store = MemoryStore::default();
    let inspect = store.clone();
    let mut sink = ConfiguredRecordSink::new(
        store,
        config,
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        limits(),
    )
    .unwrap();
    let records: Vec<Value> = records
        .iter()
        .cloned()
        .map(|record| fill(config, record))
        .collect();
    sink.page(0, &records).unwrap();
    sink.finish().unwrap();
    inspect.0.lock().unwrap().clone()
}

#[test]
fn default_number_columns_are_unchanged() {
    // The Parquet hash reflects the 59 writer; the default number type remains a float.
    let schema = money_schema();
    let avro = write(&config("avro", &schema, json!({})), &money_rows());
    let parquet = write(&config("parquet", &schema, json!({})), &money_rows());
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        bytes::Bytes::copy_from_slice(&parquet[0].1),
    )
    .unwrap();
    for name in ["price", "discount"] {
        assert_eq!(
            reader.schema().field_with_name(name).unwrap().data_type(),
            &arrow_schema::DataType::Float64
        );
    }
    for column in reader.metadata().row_group(0).columns() {
        assert!(matches!(
            column.compression(),
            parquet::basic::Compression::ZSTD(_)
        ));
        if ["_runnel_raw_id", "_runnel_record_json"].contains(&column.column_descr().name()) {
            assert!(column.dictionary_page_offset().is_none());
        }
    }
    assert_eq!(
        decode_parquet_records(&parquet[0].1, parquet[0].1.len(), 10).unwrap(),
        decode_avro_records(&avro[0].1, avro[0].1.len(), 10).unwrap()
    );
    let digests: Vec<String> = avro
        .iter()
        .map(|(_, bytes)| sha256_hex(&avro_canonical(bytes)))
        .chain(parquet.iter().map(|(_, bytes)| sha256_hex(bytes)))
        .collect();
    assert_eq!(
        digests,
        [
            "d734bc05c9747daf3cb4cd820dd814b8101ab0d3da30aefcf7cdc3a53770f034",
            "eb4cb7a5d56dbbc482eb44dcb1f480ef1750fbb52d6f4b725ad6f44973d24bb4",
        ]
    );
    // The float reader is the default: no exact text is promised for these columns.
    let decoded = decode_avro_records(&avro[0].1, avro[0].1.len(), 10).unwrap();
    assert_eq!(decoded.len(), 3);
}

fn num(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

fn decimal_options(precision: u64, scale: u64) -> Value {
    json!({"decimal": {"precision": precision, "scale": scale}})
}

/// Every row of the stored objects, decoded by the library reader of `format`.
fn decode_all(format: &str, stored: &StoredObjects) -> Vec<Value> {
    stored
        .iter()
        .flat_map(|(_, bytes)| match format {
            "avro" => decode_avro_records(bytes, bytes.len(), 1000).unwrap(),
            _ => decode_parquet_records(bytes, bytes.len(), 1000).unwrap(),
        })
        .collect()
}

/// The price and discount texts of decoded rows, by id.
fn money_texts(rows: &[Value]) -> Vec<(i64, String, String)> {
    let mut texts: Vec<(i64, String, String)> = rows
        .iter()
        .map(|row| {
            (
                row["id"].as_i64().unwrap(),
                row["price"].to_string(),
                row["discount"].to_string(),
            )
        })
        .collect();
    texts.sort();
    texts
}

fn decimal_rows() -> Vec<Value> {
    vec![
        json!({"id": 1, "price": num("12.5"), "discount": null, "name": "a", "_runnel_record_json": "{}"}),
        json!({"id": 2, "price": num("-0.000000001"), "discount": num("0.25"), "name": "b", "_runnel_record_json": "{}"}),
        json!({"id": 3, "price": num("1000"), "discount": null, "name": "c", "_runnel_record_json": "{}"}),
        json!({"id": 4, "price": num("12345678901234567890.123456789"), "discount": num("-0.5"), "name": "d", "_runnel_record_json": "{}"}),
    ]
}

#[test]
fn avro_decimal_round_trip() {
    let schema = money_schema();
    let config = config("avro", &schema, decimal_options(38, 9));
    let stored = write(&config, &decimal_rows());
    assert_eq!(stored.len(), 1);
    let header = avro_header(&stored[0].1);
    let avro_schema = String::from_utf8(header[b"avro.schema".as_slice()].clone()).unwrap();
    assert!(
        avro_schema.contains(r#""logicalType":"decimal""#) && avro_schema.contains(r#""scale":9"#),
        "{avro_schema}"
    );
    assert_eq!(
        money_texts(&decode_all("avro", &stored)),
        [
            (1, "12.500000000".into(), "null".into()),
            (2, "-0.000000001".into(), "0.250000000".into()),
            (3, "1000.000000000".into(), "null".into()),
            (
                4,
                "12345678901234567890.123456789".into(),
                "-0.500000000".into()
            ),
        ]
    );
}

#[test]
fn avro_decimal_refuses_a_value_that_needs_rounding() {
    let schema = money_schema();
    let config = config("avro", &schema, decimal_options(38, 9));
    let store = MemoryStore::default();
    let inspect = store.clone();
    let mut sink = ConfiguredRecordSink::new(
        store,
        &config,
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        limits(),
    )
    .unwrap();
    let mut rows = decimal_rows();
    rows[3]["price"] = num("0.0000000001");
    let rows: Vec<Value> = rows.into_iter().map(|row| fill(&config, row)).collect();
    assert!(matches!(sink.page(0, &rows), Err(ExecutionError::Sink)));
    sink.finish().unwrap();
    assert!(inspect.0.lock().unwrap().is_empty(), "no part is written");
}

#[test]
fn parquet_decimal_round_trip_all_precisions() {
    // Precision 9, 18 and 38 use three physical types: INT32, INT64 and fixed-length bytes.
    let cases = [
        (9_u64, 2_u64, "1234567.89", "-9999999.99"),
        (18, 4, "99999999999999.9999", "-0.0001"),
        (38, 9, "12345678901234567890.123456789", "-1.000000001"),
    ];
    for (precision, scale, high, low) in cases {
        let schema = money_schema();
        let config = config("parquet", &schema, decimal_options(precision, scale));
        let rows = vec![
            json!({"id": 1, "price": num(high), "discount": null, "name": "a", "_runnel_record_json": "{}"}),
            json!({"id": 2, "price": num(low), "discount": num(low), "name": "b", "_runnel_record_json": "{}"}),
        ];
        let stored = write(&config, &rows);
        let bytes = bytes::Bytes::copy_from_slice(&stored[0].1);
        let builder =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        let price = builder.schema().field_with_name("price").unwrap().clone();
        assert_eq!(
            price.data_type(),
            &arrow_schema::DataType::Decimal128(precision as u8, scale as i8),
            "precision {precision}"
        );
        assert_eq!(
            money_texts(&decode_all("parquet", &stored)),
            [(1, high.into(), "null".into()), (2, low.into(), low.into()),],
            "precision {precision}"
        );
    }
}

fn money(id: i64, price: &str) -> Value {
    json!({"id": id, "price": num(price), "discount": null, "name": "x", "_runnel_record_json": "{}"})
}

#[test]
fn deduplicated_decimal_column_survives_compaction() {
    for format in ["avro", "parquet"] {
        let schema = money_schema();
        let append = config(format, &schema, decimal_options(38, 9));
        let view: Vec<Vec<u8>> = write(&append, &[money(1, "12.5"), money(2, "7.25")])
            .into_iter()
            .map(|(_, bytes)| bytes)
            .collect();
        let mut dedup = append.clone();
        dedup.write_mode = WriteMode::AppendDeduped;
        let store = MemoryStore::default();
        let inspect = store.clone();
        let mut sink = ConfiguredRecordSink::new(
            store,
            &dedup,
            "pipeline".into(),
            "run".into(),
            "attempt".into(),
            limits(),
        )
        .unwrap();
        let page = [money(2, "8"), money(3, "-0.5")].map(|record| fill(&dedup, record));
        sink.page(0, &page).unwrap();
        let outputs = sink
            .finish_deduplicated(DeduplicationInput {
                committed_objects: BTreeMap::from([(0, view)]),
                primary_keys: BTreeMap::from([(0, vec![vec!["id".to_owned()]])]),
                cursors: BTreeMap::new(),
                max_records: 100,
                max_bytes: 1024 * 1024,
            })
            .unwrap();
        assert_eq!(outputs.len(), 1);
        let stored = inspect.0.lock().unwrap().clone();
        assert_eq!(
            money_texts(&decode_all(format, &stored)),
            [
                (1, "12.500000000".into(), "null".into()),
                (2, "8.000000000".into(), "null".into()),
                (3, "-0.500000000".into(), "null".into()),
            ],
            "{format}"
        );
    }
}
