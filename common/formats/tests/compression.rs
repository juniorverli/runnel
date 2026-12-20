//! Destination compression codecs, through the public API. The default output (no `compression`)
//! is pinned byte for byte; every other codec must round-trip, be named in its file's metadata,
//! and be accepted by the readers that preflight committed objects.
use parquet::file::reader::{FileReader, SerializedFileReader};
use runnel_core::{
    destinations::{DestinationContract, LoadedDestination, ObjectDestinationContract},
    execution::{
        CompletingRecordSink, Compression, DeduplicationInput, DestinationConfig,
        DestinationFormat, ExecutionError, ObjectPort, RecordSink, WriteMode,
    },
    output_contract::{CONTRACT_VERSION, PAYLOAD_COLUMN, RETIRED_PAYLOAD_COLUMN},
};
use runnel_formats::{
    AvroRecordSink, BatchLimits, ConfiguredRecordSink, ParquetRecordSink, decode_avro_records,
    decode_committed_records, decode_parquet_records, rename_columns,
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

fn schema() -> Value {
    json!({
        "type": "object",
        "required": ["id", "name", "active"],
        "properties": {
            "id": {"type": "integer"},
            "name": {"type": "string"},
            "active": {"type": "boolean"},
            "stamp": {"type": "string", "format": "date-time", "nullable": true}
        }
    })
}

fn limits() -> BatchLimits {
    BatchLimits {
        records: 2,
        bytes: 1024 * 1024,
        upload_timeout: Duration::from_secs(5),
    }
}

/// Stream 0 with 3 records, stream 2 with 1 record, stream 0 again with 1 record.
fn write_pages(sink: &mut impl RecordSink) {
    sink.page(
        0,
        &[
            json!({"id": 1, "name": "Ada", "active": true, "stamp": "2024-01-02T03:04:05Z", "_runnel_record_json": "{\"extra\":1}"}),
            json!({"id": 2, "name": "Grace", "active": false, "stamp": null, "_runnel_record_json": "{}"}),
            json!({"id": 3, "name": "Linus", "active": true, "stamp": "2024-02-03T04:05:06Z", "_runnel_record_json": "{\"n\":3}"}),
        ],
    )
    .unwrap();
    sink.page(
        2,
        &[
            json!({"id": 10, "name": "Edsger", "active": false, "stamp": "2024-03-04T05:06:07Z", "_runnel_record_json": "{\"x\":true}"}),
        ],
    )
    .unwrap();
    sink.page(
        0,
        &[json!({"id": 4, "name": "Ken", "active": true, "stamp": null, "_runnel_record_json": "{}"})],
    )
    .unwrap();
}

/// The stored objects of the fixed scenario, written by the default sink configuration.
fn avro_default_objects() -> StoredObjects {
    let store = MemoryStore::default();
    let inspect = store.clone();
    let mut sink = AvroRecordSink::new(
        store,
        "base".into(),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        &schema(),
        limits(),
    )
    .unwrap();
    write_pages(&mut sink);
    sink.finish().unwrap();
    inspect.0.lock().unwrap().clone()
}

fn parquet_default_objects() -> StoredObjects {
    let store = MemoryStore::default();
    let inspect = store.clone();
    let mut sink = ParquetRecordSink::new(
        store,
        "base".into(),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        &schema(),
        limits(),
    )
    .unwrap();
    write_pages(&mut sink);
    sink.finish().unwrap();
    inspect.0.lock().unwrap().clone()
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

fn put(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    out.extend_from_slice(bytes);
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

/// The bytes a codec choice decides, without the random sync marker: the header map in key
/// order, then each block's record count and stored payload. Equal for equal input and codec.
fn avro_canonical(bytes: &[u8]) -> Vec<u8> {
    let header = avro_header(bytes);
    // The map ends at the first zero count; the sync marker follows it.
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
    let marker = &bytes[at..at + 16];
    at += 16;
    let mut out = Vec::new();
    for (key, value) in &header {
        put(&mut out, key);
        put(&mut out, value);
    }
    while at < bytes.len() {
        let rows = read_long(bytes, &mut at);
        let payload = read_bytes(bytes, &mut at);
        assert_eq!(
            &bytes[at..at + 16],
            marker,
            "every block repeats the marker"
        );
        at += 16;
        out.extend_from_slice(&rows.to_le_bytes());
        put(&mut out, payload);
    }
    out
}

#[test]
fn default_compression_bytes_are_unchanged() {
    let avro = avro_default_objects();
    let canonical = avro
        .iter()
        .map(|(_, bytes)| sha256_hex(&avro_canonical(bytes)))
        .collect::<Vec<_>>();
    for (_, bytes) in &avro {
        let header = avro_header(bytes);
        assert_eq!(header[b"avro.codec".as_slice()], b"snappy");
    }
    println!("AVRO_CANONICAL {canonical:?}");
    assert_eq!(canonical, AVRO_DEFAULT_CANONICAL_SHA256);

    let parquet = parquet_default_objects();
    let hashes = parquet
        .iter()
        .map(|(_, bytes)| sha256_hex(bytes))
        .collect::<Vec<_>>();
    println!("PARQUET_SHA256 {hashes:?}");
    assert_eq!(hashes, PARQUET_DEFAULT_SHA256);

    // The configured path with the default codec (what a destination writes) is the same bytes.
    let configured_avro = configured_default_objects(DestinationFormat::Avro);
    let configured_canonical = configured_avro
        .iter()
        .map(|(_, bytes)| sha256_hex(&avro_canonical(bytes)))
        .collect::<Vec<_>>();
    assert_eq!(configured_canonical, AVRO_DEFAULT_CANONICAL_SHA256);
    assert_eq!(
        configured_default_objects(DestinationFormat::Parquet),
        parquet
    );
}

/// The fixed scenario written through a destination whose codec is the default.
fn configured_default_objects(format: DestinationFormat) -> StoredObjects {
    let config = DestinationConfig {
        date_partitioning: None,
        bucket: "example".into(),
        prefix: "base".into(),
        format,
        write_mode: WriteMode::Append,
        schema: schema(),
        stream_schemas: Default::default(),
        stream_overrides: Default::default(),
        stream_dirs: Default::default(),
        compact_every_runs: 1,
        incremental_merge: false,
        reject_empty_overwrite: false,
        compression: Compression::Default,
    };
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
    write_pages(&mut sink);
    sink.finish().unwrap();
    inspect.0.lock().unwrap().clone()
}

const AVRO_DEFAULT_CANONICAL_SHA256: [&str; 3] = [
    "61f0ab01709b5c140745556f12c181e58ad13aabd4aa77322e2f5873cf95502c",
    "0b72783042a7279de63bf9e1c739e1954d40b5ac121b3b40a158c93c546ec8da",
    "91b3a9cdbf30eb8720199888eb9fe086cbf78204507453cb8b7b11de96b0889b",
];
// Parquet 59 writer output, verified against the decoded rows and writer properties.
const PARQUET_DEFAULT_SHA256: [&str; 3] = [
    "f1aae1af2340e29529935bb0b84fabc5418191dd085fe8779c53ff3dc5f76f85",
    "36e0d613b024927161d7fcf1d5f1c64827137a06d1a5dc0ca09ac631e3990896",
    "d2d4df46ccf1f6ab723727300f21c2cc8703477aec39b04fdef71a5024490b5f",
];

fn format_name(format: DestinationFormat) -> &'static str {
    match format {
        DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
        DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
        DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
        DestinationFormat::Avro => "avro",
        DestinationFormat::Parquet => "parquet",
    }
}

/// The destination the object contract derives for `format`, with a write mode and codec. Runs
/// write with the derived schema, as production does, because the committed reader checks
/// objects against it.
fn derived(
    format: DestinationFormat,
    write_mode: WriteMode,
    compression: Compression,
) -> DestinationConfig {
    let mut config = loaded(format_name(format), json!({}))
        .object_configuration()
        .unwrap()
        .config;
    config.write_mode = write_mode;
    config.compression = compression;
    config
}

fn batch_limits(records: usize) -> BatchLimits {
    BatchLimits {
        records,
        bytes: 16 * 1024 * 1024,
        upload_timeout: Duration::from_secs(5),
    }
}

/// One row of the test schema: a nullable timestamp, and an id-derived name, flag and stamp.
fn row(id: i64, name: &str) -> Value {
    json!({
        "id": id,
        "name": name,
        "active": id % 2 == 0,
        "stamp": if id % 3 == 0 {
            Value::Null
        } else {
            json!(format!("2024-01-02T03:04:{:02}Z", id % 60))
        },
        "_runnel_record_json": "{}"
    })
}

fn rows(ids: std::ops::Range<i64>, tag: &str) -> Vec<Value> {
    ids.map(|id| row(id, &format!("{tag}{id}"))).collect()
}

/// Adds the metadata columns the derived schema declares, as the mapper's output carries them,
/// so a record has every column of its object.
fn fill(config: &DestinationConfig, mut record: Value) -> Value {
    let properties = config.schema["properties"].as_object().unwrap();
    for (name, property) in properties {
        if record.get(name).is_none() {
            record[name] = if property["nullable"] == json!(true) {
                Value::Null
            } else {
                match (property["type"].as_str(), property["format"].as_str()) {
                    (Some("integer"), _) => json!(1),
                    (Some("boolean"), _) => json!(false),
                    (_, Some("date-time")) => json!("2026-11-02T00:00:00Z"),
                    _ => json!("x"),
                }
            };
        }
    }
    record
}

/// The row's own columns: the metadata columns of the profile are not part of the test rows.
fn own_columns(mut record: Value) -> Value {
    let own = ["id", "name", "active", "stamp", "_runnel_record_json"];
    record
        .as_object_mut()
        .unwrap()
        .retain(|name, _| own.contains(&name.as_str()));
    record
}

/// Writes `records` as one append run and returns the stored objects in order.
fn write(format: DestinationFormat, compression: Compression, records: &[Value]) -> StoredObjects {
    let config = derived(format, WriteMode::Append, compression);
    let store = MemoryStore::default();
    let inspect = store.clone();
    let mut sink = ConfiguredRecordSink::new(
        store,
        &config,
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        batch_limits(250),
    )
    .unwrap();
    let records: Vec<Value> = records
        .iter()
        .cloned()
        .map(|record| fill(&config, record))
        .collect();
    sink.page(0, &records).unwrap();
    sink.finish().unwrap();
    inspect.0.lock().unwrap().clone()
}

/// Every row of the stored objects, decoded by the library reader of `format`.
fn decode_all(format: DestinationFormat, stored: &StoredObjects) -> Vec<Value> {
    stored
        .iter()
        .flat_map(|(_, bytes)| match format {
            DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Avro => decode_avro_records(bytes, bytes.len(), 1000).unwrap(),
            DestinationFormat::Parquet => decode_parquet_records(bytes, bytes.len(), 1000).unwrap(),
        })
        .map(own_columns)
        .collect()
}

/// The column codecs of a stored Parquet object, one per column chunk.
fn parquet_codecs(bytes: &[u8]) -> Vec<parquet::basic::Compression> {
    let reader = SerializedFileReader::new(bytes::Bytes::copy_from_slice(bytes)).unwrap();
    let metadata = reader.metadata();
    metadata
        .row_groups()
        .iter()
        .flat_map(|group| group.columns().iter().map(|column| column.compression()))
        .collect()
}

/// A destination loaded through the object contract, with the codec given in `options`.
fn loaded(format: &str, options: Value) -> Arc<dyn LoadedDestination> {
    // The runnel profile gives the identity document a column profile, which the committed
    // reader requires; its metadata columns are filled by `fill`.
    let mut document = json!({
        "type": "gcs",
        "bucket": "example",
        "prefix": "base",
        "format": format,
        "write_mode": "append",
        "schema": schema()
    });
    if let Value::Object(entries) = options {
        document.as_object_mut().unwrap().extend(entries);
    }
    ObjectDestinationContract::new("gcs")
        .load(&document)
        .unwrap()
}

/// The rows of one committed object, through the verified committed reader (the repartition
/// preflight runs inside it). The reader verifies the mapper's identity document, not the bare
/// schema, so the document and identity come from the loaded destination.
fn committed_rows(format: DestinationFormat, bytes: &[u8]) -> Vec<Value> {
    let loaded = loaded(format_name(format), json!({}));
    let document = loaded
        .object_configuration()
        .unwrap()
        .mapper
        .identity_document()
        .clone();
    decode_committed_records(
        format,
        bytes,
        &document,
        &loaded.output_identity(),
        bytes.len(),
        1000,
        64 * 1024 * 1024,
    )
    .unwrap()
    .into_iter()
    .map(own_columns)
    .collect()
}

#[test]
fn every_codec_round_trips() {
    let input = rows(0..1000, "r");
    let avro = [
        (Compression::Snappy, "snappy"),
        (Compression::Deflate(0), "deflate"),
        (Compression::Deflate(9), "deflate"),
        (Compression::Zstd(1), "zstandard"),
        (Compression::Zstd(22), "zstandard"),
        (Compression::None, "null"),
    ];
    for (compression, codec) in avro {
        let stored = write(DestinationFormat::Avro, compression, &input);
        assert_eq!(
            decode_all(DestinationFormat::Avro, &stored),
            input,
            "avro {compression:?}"
        );
        for (_, bytes) in &stored {
            match avro_header(bytes).get(b"avro.codec".as_slice()) {
                Some(value) => assert_eq!(value, codec.as_bytes()),
                // Avro 0.23 omits the header entry for the null codec, which is its default.
                None => assert_eq!(codec, "null", "only the null codec omits avro.codec"),
            }
        }
        // The committed reader, whose preflight parses every block, accepts the same rows.
        let committed: Vec<Value> = stored
            .iter()
            .flat_map(|(_, bytes)| committed_rows(DestinationFormat::Avro, bytes))
            .collect();
        assert_eq!(committed, input, "avro committed {compression:?}");
        let size: usize = stored.iter().map(|(_, bytes)| bytes.len()).sum();
        println!("SIZE avro {compression:?} {size}");
    }
    let parquet = [
        (Compression::Snappy, parquet::basic::Compression::SNAPPY),
        (
            Compression::Zstd(3),
            parquet::basic::Compression::ZSTD(Default::default()),
        ),
        (
            Compression::Gzip(1),
            parquet::basic::Compression::GZIP(Default::default()),
        ),
        (
            Compression::Gzip(9),
            parquet::basic::Compression::GZIP(Default::default()),
        ),
        (Compression::Lz4, parquet::basic::Compression::LZ4_RAW),
        (Compression::None, parquet::basic::Compression::UNCOMPRESSED),
    ];
    for (compression, codec) in parquet {
        let stored = write(DestinationFormat::Parquet, compression, &input);
        assert_eq!(
            decode_all(DestinationFormat::Parquet, &stored),
            input,
            "parquet {compression:?}"
        );
        for (_, bytes) in &stored {
            for found in parquet_codecs(bytes) {
                assert_eq!(
                    std::mem::discriminant(&found),
                    std::mem::discriminant(&codec),
                    "parquet {compression:?}"
                );
            }
        }
        let committed: Vec<Value> = stored
            .iter()
            .flat_map(|(_, bytes)| committed_rows(DestinationFormat::Parquet, bytes))
            .collect();
        assert_eq!(committed, input, "parquet committed {compression:?}");
        let size: usize = stored.iter().map(|(_, bytes)| bytes.len()).sum();
        println!("SIZE parquet {compression:?} {size}");
    }
}

#[test]
fn mixed_codec_views_repartition_and_compact() {
    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        // Run 1 writes Snappy and run 2 writes Zstandard: the committed view holds both codecs.
        let run_1 = write(format, Compression::Snappy, &rows(1..3, "a"));
        let run_2 = write(format, Compression::Zstd(3), &rows(3..5, "b"));
        let view = vec![run_1[0].1.clone(), run_2[0].1.clone()];
        assert_eq!(committed_rows(format, &view[0]), rows(1..3, "a"));
        assert_eq!(committed_rows(format, &view[1]), rows(3..5, "b"));

        // Run 3 compacts the view: its rows replace id 2 and add id 5.
        let config = derived(format, WriteMode::AppendDeduped, Compression::Zstd(22));
        let store = MemoryStore::default();
        let inspect = store.clone();
        let mut sink = ConfiguredRecordSink::new(
            store,
            &config,
            "pipeline".into(),
            "run".into(),
            "attempt".into(),
            batch_limits(100),
        )
        .unwrap();
        let page = [row(2, "new2"), row(5, "new5")].map(|record| fill(&config, record));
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
        let mut merged = decode_all(format, &stored);
        merged.sort_by_key(|row| row["id"].as_i64());
        let expected = vec![
            row(1, "a1"),
            row(2, "new2"),
            row(3, "b3"),
            row(4, "b4"),
            row(5, "new5"),
        ];
        assert_eq!(merged, expected, "{format:?}");
        for (_, bytes) in &stored {
            match format {
                DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Avro => {
                    assert_eq!(
                        avro_header(bytes)[b"avro.codec".as_slice()],
                        b"zstandard".as_slice()
                    );
                }
                DestinationFormat::Parquet => {
                    assert!(
                        parquet_codecs(bytes)
                            .iter()
                            .all(|codec| matches!(codec, parquet::basic::Compression::ZSTD(_)))
                    );
                }
            }
        }
    }
}

#[test]
fn codec_is_not_part_of_the_identity() {
    for (name, codecs) in [
        (
            "avro",
            vec![
                json!({"compression": "snappy"}),
                json!({"compression": "deflate", "compression_level": 9}),
                json!({"compression": "zstd", "compression_level": 22}),
                json!({"compression": "none"}),
            ],
        ),
        (
            "parquet",
            vec![
                json!({"compression": "snappy"}),
                json!({"compression": "gzip", "compression_level": 9}),
                json!({"compression": "zstd"}),
                json!({"compression": "lz4"}),
            ],
        ),
    ] {
        let plain = loaded(name, json!({}));
        let plain_identity = plain.output_identity();
        let plain_schema = plain.object_configuration().unwrap().config.schema;
        for options in codecs {
            let destination = loaded(name, options.clone());
            assert_eq!(destination.output_identity(), plain_identity, "{options}");
            assert_eq!(
                destination.object_configuration().unwrap().config.schema,
                plain_schema,
                "{options}"
            );
        }
    }
}

#[test]
fn parquet_writer_properties_are_pinned() {
    use parquet::basic::{Compression as ParquetCodec, Encoding, Type as PhysicalType};

    // The columns that take no dictionary, and the ones that must.
    let raw_columns = ["_runnel_raw_id", "_runnel_record_json"];
    let dict_columns = [
        "_runnel_extracted_at",
        "_runnel_generation_id",
        "_runnel_metadata_json",
        "id",
        "name",
        "stamp",
    ];
    {
        let config = loaded("parquet", json!({}))
            .object_configuration()
            .unwrap()
            .config;
        let store = MemoryStore::default();
        let inspect = store.clone();
        let mut sink = ConfiguredRecordSink::new(
            store,
            &config,
            "pipeline".into(),
            "run".into(),
            "attempt".into(),
            batch_limits(100),
        )
        .unwrap();
        let batch: Vec<Value> = rows(1..10, "r")
            .into_iter()
            .map(|record| fill(&config, record))
            .collect();
        sink.page(0, &batch).unwrap();
        sink.finish().unwrap();
        let stored = inspect.0.lock().unwrap().clone();
        assert_eq!(stored.len(), 1);
        let reader = SerializedFileReader::new(bytes::Bytes::from(stored[0].1.clone())).unwrap();
        let metadata = reader.metadata();
        assert_eq!(metadata.file_metadata().version(), 1);
        assert_eq!(metadata.num_row_groups(), 1);
        let group = metadata.row_group(0);
        assert_eq!(group.num_rows(), 9);

        for column in group.columns() {
            let name = column.column_descr().name();
            assert!(
                matches!(column.compression(), ParquetCodec::ZSTD(_)),
                "column {name} expected ZSTD, got {:?}",
                column.compression()
            );
            let encodings: Vec<Encoding> = column.encodings().collect();
            if raw_columns.contains(&name) {
                assert_eq!(
                    column.dictionary_page_offset(),
                    None,
                    "raw column {name} must not write a dictionary page"
                );
                assert!(
                    !encodings.contains(&Encoding::RLE_DICTIONARY)
                        && !encodings.contains(&Encoding::PLAIN_DICTIONARY),
                    "raw column {name} encodings: {encodings:?}"
                );
            } else if dict_columns.contains(&name) {
                assert!(
                    column.dictionary_page_offset().is_some(),
                    "column {name} must use dictionary encoding"
                );
                assert!(
                    encodings.contains(&Encoding::RLE_DICTIONARY),
                    "column {name} encodings: {encodings:?}"
                );
            } else if column.column_type() == PhysicalType::BOOLEAN {
                assert_eq!(column.dictionary_page_offset(), None);
            }
        }
    }
}

#[test]
fn previous_snappy_default_parquet_files_still_decode() {
    use arrow_array::{
        ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
    };
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use parquet::{
        arrow::ArrowWriter,
        basic::Compression as ParquetCodec,
        file::{metadata::KeyValue, properties::WriterProperties},
    };

    // Build the exact file that the previous default (SNAPPY, dictionary enabled on all columns)
    // produced for the first part of `parquet_default_objects()`, verify its pinned SHA-256 from
    // before the default change, and decode it through the reader.
    let arrow_schema = Arc::new(Schema::new(vec![
        Field::new("active", DataType::Boolean, false),
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
        Field::new(
            "stamp",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new(RETIRED_PAYLOAD_COLUMN, DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&arrow_schema),
        vec![
            Arc::new(BooleanArray::from(vec![true, false])) as ArrayRef,
            Arc::new(Int64Array::from(vec![1_i64, 2])) as ArrayRef,
            Arc::new(StringArray::from(vec!["Ada", "Grace"])) as ArrayRef,
            Arc::new(
                TimestampMicrosecondArray::from(vec![Some(1_704_164_645_000_000_i64), None])
                    .with_timezone("UTC"),
            ) as ArrayRef,
            Arc::new(StringArray::from(vec![r#"{"extra":1}"#, "{}"])) as ArrayRef,
        ],
    )
    .unwrap();
    // Preserve the exact 57.3.1 fixture, including its writer version metadata.
    let snappy_default_props = WriterProperties::builder()
        .set_created_by("parquet-rs version 57.3.1".to_owned())
        .set_max_row_group_row_count(Some(64 * 1024))
        .set_compression(ParquetCodec::SNAPPY)
        .set_key_value_metadata(Some(vec![
            KeyValue::new("runnel.pipeline_id".into(), "pipeline".to_owned()),
            KeyValue::new("runnel.run_id".into(), "run".to_owned()),
            KeyValue::new("runnel.attempt_id".into(), "attempt".to_owned()),
            KeyValue::new("runnel.stream_index".into(), "0".to_owned()),
        ]))
        .build();
    let mut snappy_bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(
        &mut snappy_bytes,
        Arc::clone(&arrow_schema),
        Some(snappy_default_props),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    assert_eq!(
        sha256_hex(&snappy_bytes),
        "dcbfff5e43500988ea811b33b989cf0e62a5c427011bc732ae8f298576afbbac",
        "matches the exact bytes written by the previous Snappy default"
    );
    // The file is a contract version 2 file: it names the payload column `_runnel_data_json`, and
    // that is how the library decoder returns it, since the decoder names columns as the file does.
    // Runnel never continues a destination that holds such files (RNL-CONTRACT-MIGRATION-REQUIRED);
    // `runnel-ops migrate` renames the column, and nothing else, with this same rewrite.
    assert_eq!(
        decode_parquet_records(&snappy_bytes, snappy_bytes.len(), 10).unwrap(),
        vec![
            json!({"id": 1, "name": "Ada", "active": true, "stamp": "2024-01-02T03:04:05Z", (RETIRED_PAYLOAD_COLUMN): "{\"extra\":1}"}),
            json!({"id": 2, "name": "Grace", "active": false, "stamp": null, (RETIRED_PAYLOAD_COLUMN): "{}"}),
        ]
    );
    let (migrated, migrated_rows) = rename_columns(
        "part-00000.parquet",
        &snappy_bytes,
        &[(RETIRED_PAYLOAD_COLUMN, PAYLOAD_COLUMN)],
        CONTRACT_VERSION,
        Compression::Default,
    )
    .unwrap();
    assert_eq!(migrated_rows, 2);
    assert_eq!(
        decode_parquet_records(&migrated, migrated.len(), 10).unwrap(),
        vec![
            json!({"id": 1, "name": "Ada", "active": true, "stamp": "2024-01-02T03:04:05Z", (PAYLOAD_COLUMN): "{\"extra\":1}"}),
            json!({"id": 2, "name": "Grace", "active": false, "stamp": null, (PAYLOAD_COLUMN): "{}"}),
        ]
    );
    let migrated_codec = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        bytes::Bytes::copy_from_slice(&migrated),
    )
    .unwrap();
    assert!(matches!(
        migrated_codec
            .metadata()
            .row_group(0)
            .column(0)
            .compression(),
        ParquetCodec::SNAPPY
    ));

    // Also verify committed-object decoding and deduplication with a Snappy object alongside a new
    // default object.
    let expected = rows(1..5, "p");
    let snappy_objects = write(
        DestinationFormat::Parquet,
        Compression::Snappy,
        &expected[..2],
    );
    let default_objects = write(
        DestinationFormat::Parquet,
        Compression::Default,
        &expected[2..],
    );
    assert_eq!(
        committed_rows(DestinationFormat::Parquet, &snappy_objects[0].1),
        expected[..2]
    );
    assert_eq!(
        committed_rows(DestinationFormat::Parquet, &default_objects[0].1),
        expected[2..]
    );
}
