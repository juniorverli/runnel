use super::*;
use arrow_array::{Array, Int64Array, StringArray};
use arrow_schema::DataType;
use runnel_core::output_contract::{CONTRACT_VERSION, PAYLOAD_COLUMN, RETIRED_PAYLOAD_COLUMN};

const RENAMES: &[(&str, &str)] = &[(RETIRED_PAYLOAD_COLUMN, PAYLOAD_COLUMN)];

fn arrow_schema_of(payload: &str) -> SchemaRef {
    Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(payload, DataType::Utf8, true),
    ]))
}

fn batch(payload: &str) -> RecordBatch {
    RecordBatch::try_new(
        arrow_schema_of(payload),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec![
                Some("{\"a\":1}"),
                None,
                Some("line\nbreak, \"quoted\""),
            ])),
        ],
    )
    .unwrap()
}

fn assert_batch(batch: &RecordBatch) {
    let names = batch
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    assert_eq!(names, ["id", PAYLOAD_COLUMN]);
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(ids.values().to_vec(), [1, 2, 3]);
    let payload = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(payload.value(0), "{\"a\":1}");
    assert!(payload.is_null(1));
    assert_eq!(payload.value(2), "line\nbreak, \"quoted\"");
}

fn parquet_file(payload: &str, version: Option<&str>) -> Vec<u8> {
    let mut metadata = vec![KeyValue::new("runnel.run_id".into(), "run-1".to_owned())];
    if let Some(version) = version {
        metadata.push(KeyValue::new(
            VERSION_METADATA_KEY.into(),
            version.to_owned(),
        ));
    }
    let properties = WriterProperties::builder()
        .set_compression(parquet::basic::Compression::SNAPPY)
        .set_key_value_metadata(Some(metadata))
        .build();
    let mut writer =
        ArrowWriter::try_new(Vec::new(), arrow_schema_of(payload), Some(properties)).unwrap();
    writer.write(&batch(payload)).unwrap();
    writer.into_inner().unwrap()
}

#[test]
fn parquet_renames_the_column_and_keeps_rows_codec_and_metadata() {
    let source = parquet_file(RETIRED_PAYLOAD_COLUMN, Some("2"));
    let (file, rows) = rename_columns(
        "a/part-1.parquet",
        &source,
        RENAMES,
        CONTRACT_VERSION,
        Compression::Default,
    )
    .unwrap();
    assert_eq!(rows, 3);
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(file)).unwrap();
    // The embedded Arrow schema is the renamed one, not the old one carried over.
    assert_eq!(builder.schema().field(1).name(), PAYLOAD_COLUMN);
    let values = builder
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .unwrap()
        .clone();
    let find = |key: &str| {
        values
            .iter()
            .find(|value| value.key == key)
            .and_then(|value| value.value.clone())
    };
    assert_eq!(find("runnel.run_id").as_deref(), Some("run-1"));
    assert_eq!(
        find(VERSION_METADATA_KEY).as_deref(),
        Some(CONTRACT_VERSION.to_string().as_str())
    );
    assert_eq!(
        builder.metadata().row_group(0).column(0).compression(),
        parquet::basic::Compression::SNAPPY
    );
    let batches = builder
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(batches.len(), 1);
    assert_batch(&batches[0]);
}

#[test]
fn parquet_without_a_recorded_version_gets_the_new_one() {
    let source = parquet_file(RETIRED_PAYLOAD_COLUMN, None);
    let (file, _) = rename_columns(
        "p.parquet",
        &source,
        RENAMES,
        CONTRACT_VERSION,
        Compression::Default,
    )
    .unwrap();
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(file)).unwrap();
    let recorded = builder
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .unwrap()
        .iter()
        .find(|value| value.key == VERSION_METADATA_KEY)
        .and_then(|value| value.value.clone());
    assert_eq!(recorded, Some(CONTRACT_VERSION.to_string()));
}

#[test]
fn parquet_that_is_already_renamed_passes_through_unchanged_in_content() {
    let source = parquet_file(PAYLOAD_COLUMN, Some("3"));
    let (file, rows) = rename_columns(
        "p.parquet",
        &source,
        RENAMES,
        CONTRACT_VERSION,
        Compression::Default,
    )
    .unwrap();
    assert_eq!(rows, 3);
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(file))
        .unwrap()
        .build()
        .unwrap();
    for batch in reader {
        assert_batch(&batch.unwrap());
    }
}

fn avro_file(payload: &str) -> Vec<u8> {
    let schema = Schema::parse_str(&format!(
        r#"{{"type":"record","name":"row","fields":[
            {{"name":"id","type":"long"}},
            {{"name":"{payload}","type":["null","string"],"default":null}}]}}"#
    ))
    .unwrap();
    let mut writer = Writer::with_codec(&schema, Vec::new(), apache_avro::Codec::Snappy).unwrap();
    writer
        .add_user_metadata("runnel.run_id".into(), "run-1")
        .unwrap();
    writer
        .add_user_metadata(VERSION_METADATA_KEY.into(), "2")
        .unwrap();
    for (id, text) in [(1_i64, Some("{\"a\":1}")), (2, None)] {
        writer
            .append_value(AvroValue::Record(vec![
                ("id".into(), AvroValue::Long(id)),
                (
                    payload.into(),
                    match text {
                        Some(text) => AvroValue::Union(1, Box::new(AvroValue::String(text.into()))),
                        None => AvroValue::Union(0, Box::new(AvroValue::Null)),
                    },
                ),
            ]))
            .unwrap();
    }
    writer.flush().unwrap();
    writer.into_inner().unwrap()
}

#[test]
fn avro_renames_the_field_and_keeps_rows_and_metadata() {
    let source = avro_file(RETIRED_PAYLOAD_COLUMN);
    let (file, rows) = rename_columns(
        "a/part-1.avro",
        &source,
        RENAMES,
        CONTRACT_VERSION,
        Compression::Default,
    )
    .unwrap();
    assert_eq!(rows, 2);
    let reader = apache_avro::Reader::new(file.as_slice()).unwrap();
    let Schema::Record(record) = reader.writer_schema() else {
        panic!("the schema is a record");
    };
    let names = record
        .fields
        .iter()
        .map(|field| field.name.clone())
        .collect::<Vec<_>>();
    assert_eq!(names, ["id", PAYLOAD_COLUMN]);
    assert_eq!(reader.user_metadata()["runnel.run_id"], b"run-1");
    assert_eq!(
        reader.user_metadata()[VERSION_METADATA_KEY],
        CONTRACT_VERSION.to_string().into_bytes()
    );
    let values = reader.map(Result::unwrap).collect::<Vec<_>>();
    assert_eq!(
        values[0],
        AvroValue::Record(vec![
            ("id".into(), AvroValue::Long(1)),
            (
                PAYLOAD_COLUMN.into(),
                AvroValue::Union(1, Box::new(AvroValue::String("{\"a\":1}".into())))
            ),
        ])
    );
    assert_eq!(values.len(), 2);
}

fn csv_file(payload: &str) -> Vec<u8> {
    format!("id,{payload}\r\n1,\"a,b\"\r\n2,\"line\nbreak\"\r\n3,\r\n").into_bytes()
}

#[test]
fn csv_renames_the_header_only_and_counts_rows() {
    let source = csv_file(RETIRED_PAYLOAD_COLUMN);
    let (file, rows) = rename_columns(
        "c/part-1.csv",
        &source,
        RENAMES,
        CONTRACT_VERSION,
        Compression::None,
    )
    .unwrap();
    assert_eq!(rows, 3);
    assert_eq!(file, csv_file(PAYLOAD_COLUMN));
}

#[test]
fn csv_with_a_quoted_header_name_is_renamed() {
    let source = format!("\"id\",\"{RETIRED_PAYLOAD_COLUMN}\"\r\n1,x\r\n").into_bytes();
    let (file, rows) = rename_columns(
        "c.csv",
        &source,
        RENAMES,
        CONTRACT_VERSION,
        Compression::None,
    )
    .unwrap();
    assert_eq!(rows, 1);
    assert_eq!(file, format!("id,{PAYLOAD_COLUMN}\r\n1,x\r\n").into_bytes());
}

/// Four lines in the writer's dialect. The third value names the retired column as text, which a
/// rename must leave alone: it renames keys, never values.
fn jsonl_file(payload: &str) -> Vec<u8> {
    format!(
        "{{\"id\":1,\"{payload}\":\"a,b\"}}\n{{\"id\":2,\"{payload}\":\"line\\nbreak \\\"q\\\" \\u0001\"}}\n{{\"id\":3,\"{payload}\":\"{RETIRED_PAYLOAD_COLUMN}\"}}\n{{\"id\":4,\"{payload}\":null}}\n"
    )
    .into_bytes()
}

#[test]
fn jsonl_renames_the_keys_only_and_counts_rows() {
    let source = jsonl_file(RETIRED_PAYLOAD_COLUMN);
    let (file, rows) = rename_columns(
        "j/part-1.jsonl",
        &source,
        RENAMES,
        CONTRACT_VERSION,
        Compression::None,
    )
    .unwrap();
    assert_eq!(rows, 4);
    assert_eq!(file, jsonl_file(PAYLOAD_COLUMN));
}

fn orc_file(payload: &str) -> Vec<u8> {
    let buffer = OrcBuffer::default();
    let mut writer = ArrowWriterBuilder::new(buffer.clone(), arrow_schema_of(payload))
        .try_build()
        .unwrap();
    writer.write(&batch(payload)).unwrap();
    writer.close().unwrap();
    buffer.take().unwrap()
}

#[test]
fn orc_renames_the_column_and_keeps_rows() {
    let source = orc_file(RETIRED_PAYLOAD_COLUMN);
    let (file, rows) = rename_columns(
        "o/part-1.orc",
        &source,
        RENAMES,
        CONTRACT_VERSION,
        Compression::Default,
    )
    .unwrap();
    assert_eq!(rows, 3);
    let reader = ArrowReaderBuilder::try_new(Bytes::from(file))
        .unwrap()
        .build();
    let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(batches.len(), 1);
    assert_batch(&batches[0]);
}

/// A part rewritten twice is the same bytes: a migration that stopped after it stored the part
/// writes it again, and the store accepts a part that holds exactly those bytes.
#[test]
fn a_part_rewritten_twice_is_the_same_bytes_in_every_format() {
    let sources = [
        (
            "p/part-1.parquet",
            parquet_file(RETIRED_PAYLOAD_COLUMN, None),
        ),
        ("a/part-1.avro", avro_file(RETIRED_PAYLOAD_COLUMN)),
        ("c/part-1.csv", csv_file(RETIRED_PAYLOAD_COLUMN)),
        ("j/part-1.jsonl", jsonl_file(RETIRED_PAYLOAD_COLUMN)),
        ("o/part-1.orc", orc_file(RETIRED_PAYLOAD_COLUMN)),
    ];
    for (path, source) in &sources {
        let first = rename_columns(
            path,
            source,
            RENAMES,
            CONTRACT_VERSION,
            Compression::Default,
        )
        .unwrap();
        // The header of an Avro file has several entries, and the library orders them by a hash map
        // seeded at random for each map: repeat, so one lucky order cannot pass.
        for _ in 0..8 {
            let again = rename_columns(
                path,
                source,
                RENAMES,
                CONTRACT_VERSION,
                Compression::Default,
            )
            .unwrap();
            assert_eq!(first, again, "{path} rewritten twice differs");
        }
    }
}

#[test]
fn avro_of_every_codec_is_rewritten_to_the_same_bytes_and_reads_back() {
    let source = avro_file(RETIRED_PAYLOAD_COLUMN);
    for compression in [
        Compression::Default,
        Compression::None,
        Compression::Deflate(6),
        Compression::Zstd(3),
    ] {
        let rewrite = || {
            rename_columns(
                "a/part-1.avro",
                &source,
                RENAMES,
                CONTRACT_VERSION,
                compression,
            )
            .unwrap()
        };
        let (file, rows) = rewrite();
        assert_eq!(rewrite().0, file, "{compression:?}");
        assert_eq!(rows, 2);
        let reader = apache_avro::Reader::new(file.as_slice()).unwrap();
        assert_eq!(reader.user_metadata()["runnel.run_id"], b"run-1");
        assert_eq!(reader.map(Result::unwrap).count(), 2);
    }
}

#[test]
fn an_avro_part_with_no_rows_is_rewritten_to_a_readable_file() {
    let schema = Schema::parse_str(&format!(
        r#"{{"type":"record","name":"row","fields":[
            {{"name":"id","type":"long"}},
            {{"name":"{RETIRED_PAYLOAD_COLUMN}","type":["null","string"],"default":null}}]}}"#
    ))
    .unwrap();
    let source = Writer::with_codec(&schema, Vec::new(), apache_avro::Codec::Snappy)
        .unwrap()
        .into_inner()
        .unwrap();
    let (file, rows) = rename_columns(
        "a/part-1.avro",
        &source,
        RENAMES,
        CONTRACT_VERSION,
        Compression::Default,
    )
    .unwrap();
    assert_eq!(rows, 0);
    assert_eq!(
        apache_avro::Reader::new(file.as_slice()).unwrap().count(),
        0
    );
}

#[test]
fn a_file_without_the_contract_column_is_refused() {
    let unrelated = csv_file("other");
    assert!(matches!(
        rename_columns(
            "c.csv",
            &unrelated,
            RENAMES,
            CONTRACT_VERSION,
            Compression::None
        ),
        Err(ExecutionError::Unsupported)
    ));
    let other = parquet_file("other", Some("2"));
    assert!(matches!(
        rename_columns(
            "j.jsonl",
            &jsonl_file("other"),
            RENAMES,
            CONTRACT_VERSION,
            Compression::None
        ),
        Err(ExecutionError::Unsupported)
    ));
    assert!(matches!(
        rename_columns(
            "p.parquet",
            &other,
            RENAMES,
            CONTRACT_VERSION,
            Compression::Default
        ),
        Err(ExecutionError::Unsupported)
    ));
}

#[test]
fn a_jsonl_part_that_is_already_renamed_passes_through_unchanged() {
    let source = jsonl_file(PAYLOAD_COLUMN);
    let (file, rows) = rename_columns(
        "j.jsonl",
        &source,
        RENAMES,
        CONTRACT_VERSION,
        Compression::None,
    )
    .unwrap();
    assert_eq!(rows, 4);
    assert_eq!(file, source);
}

#[test]
fn a_jsonl_part_keeps_the_order_of_its_keys_and_every_other_byte() {
    let source = format!(
        "{{\"b\":1.50,\"{RETIRED_PAYLOAD_COLUMN}\":\"{{\\\"k\\\":1}}\",\"a\":12345678901234567890}}\n"
    )
    .into_bytes();
    let (file, rows) = rename_columns(
        "j.jsonl",
        &source,
        RENAMES,
        CONTRACT_VERSION,
        Compression::None,
    )
    .unwrap();
    assert_eq!(rows, 1);
    assert_eq!(
        file,
        format!(
            "{{\"b\":1.50,\"{PAYLOAD_COLUMN}\":\"{{\\\"k\\\":1}}\",\"a\":12345678901234567890}}\n"
        )
        .into_bytes()
    );
}

#[test]
fn a_jsonl_part_without_rows_or_without_a_line_feed_is_an_error() {
    for source in [
        b"".to_vec(),
        format!("{{\"{RETIRED_PAYLOAD_COLUMN}\":null}}").into_bytes(),
    ] {
        assert!(
            rename_columns(
                "j.jsonl",
                &source,
                RENAMES,
                CONTRACT_VERSION,
                Compression::None
            )
            .is_err()
        );
    }
}

#[test]
fn a_file_of_another_format_is_refused() {
    assert!(matches!(
        rename_columns(
            "part.json",
            b"{}",
            RENAMES,
            CONTRACT_VERSION,
            Compression::None
        ),
        Err(ExecutionError::Unsupported)
    ));
}

#[test]
fn a_damaged_file_is_an_error_not_a_panic() {
    for path in ["p.parquet", "a.avro", "c.csv", "o.orc", "j.jsonl"] {
        assert!(
            rename_columns(
                path,
                b"not a file",
                RENAMES,
                CONTRACT_VERSION,
                Compression::None
            )
            .is_err()
        );
    }
}
