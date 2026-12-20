use super::*;
use arrow_array::{
    Array, BooleanArray, Date32Array, Int64Array, StringArray, Time64MicrosecondArray,
    TimestampMicrosecondArray,
};
use arrow_schema::DataType;
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use runnel_core::mapping::Mapper;
use std::sync::{Arc, Mutex};

#[test]
fn integer_null_union_and_nullable_flag_produce_identical_avro_schema_and_round_trip() {
    let union_schema = json!({
        "type": "object",
        "required": ["id", "count"],
        "properties": {
            "id": {"type": ["integer", "null"]},
            "count": {"type": ["null", "integer"]},
            "tags": {"type": "array", "items": {"type": ["integer", "null"]}}
        }
    });
    let flag_schema = json!({
        "type": "object",
        "required": ["id", "count"],
        "properties": {
            "id": {"type": "integer", "nullable": true},
            "count": {"type": "integer", "nullable": true},
            "tags": {"type": "array", "items": {"type": "integer", "nullable": true}}
        }
    });

    let avro_union = avro_schema::avro_schema(&union_schema).unwrap();
    let avro_flag = avro_schema::avro_schema(&flag_schema).unwrap();
    assert_eq!(avro_union, avro_flag);

    let parsed = avro_writer_schema(&union_schema).unwrap();
    let null_rec = json_to_avro(
        &json!({"id": null, "count": 42, "tags": [1, null], "_runnel_record_json": "{}"}),
        &parsed,
    );
    assert!(
        null_rec.is_ok(),
        "nullable union must encode nulls: {null_rec:?}"
    );

    for bad in [
        json!({"type": ["integer", "string"]}),
        json!({"type": ["null"]}),
        json!({"type": []}),
    ] {
        assert!(
            avro_schema::unwrap_type_and_nullable(&bad).is_err(),
            "{bad} must be rejected"
        );
    }
}

#[test]
fn date_time_values_are_typed_and_timezone_values_normalize_to_utc() {
    assert_eq!(parse_date("1970-01-01"), Some(0));
    assert_eq!(parse_time("12:30:00+02:00"), Some(37_800_000_000));
    assert_eq!(
        parse_timestamp("2026-09-29T10:00:00+02:00"),
        parse_timestamp("2026-09-29T08:00:00Z")
    );
    // Without an offset (`timestamp_without_timezone`) a timestamp is UTC.
    for naive in [
        "2026-09-29T08:00:00",
        "2026-09-29 08:00:00",
        "2026-09-29T08:00:00.000",
    ] {
        assert_eq!(
            parse_timestamp(naive),
            parse_timestamp("2026-09-29T08:00:00Z"),
            "{naive}"
        );
    }
    assert_eq!(parse_timestamp("not a time"), None);
    // Python's `str(datetime)`, as a template writes `now_utc()` into a record.
    assert_eq!(
        parse_timestamp("2026-09-29 08:00:00.250000+00:00"),
        parse_timestamp("2026-09-29T08:00:00.25Z")
    );
    let date = avro_type(&json!({"type":"string","format":"date"})).unwrap();
    let time = avro_type(&json!({"type":"string","format":"time"})).unwrap();
    let timestamp = avro_type(&json!({"type":"string","format":"date-time"})).unwrap();
    assert_eq!(date, json!({"type":"int","logicalType":"date"}));
    assert_eq!(time, json!({"type":"long","logicalType":"time-micros"}));
    assert_eq!(
        timestamp,
        json!({"type":"long","logicalType":"timestamp-micros"})
    );

    let date_schema = Schema::parse_str(&date.to_string()).unwrap();
    let time_schema = Schema::parse_str(&time.to_string()).unwrap();
    let timestamp_schema = Schema::parse_str(&timestamp.to_string()).unwrap();
    assert!(matches!(
        json_to_avro(&json!("1970-01-01"), &date_schema).unwrap(),
        AvroValue::Date(0)
    ));
    assert!(matches!(
        json_to_avro(&json!("12:30:00+02:00"), &time_schema).unwrap(),
        AvroValue::TimeMicros(37_800_000_000)
    ));
    assert!(matches!(
        json_to_avro(&json!("2026-09-29T10:00:00+02:00"), &timestamp_schema).unwrap(),
        AvroValue::TimestampMicros(value)
            if value == parse_timestamp("2026-09-29T08:00:00Z").unwrap()
    ));

    let schema = json!({
        "type":"object",
        "required":["day","clock","created_at"],
        "properties":{
            "day":{"type":"string","format":"date"},
            "clock":{"type":"string","format":"time"},
            "created_at":{"type":"string","format":"date-time"}
        }
    });
    let mapper = Mapper::compile_with_metadata(&schema, "parquet").unwrap();
    let record = mapper
        .map_record_with_metadata(
            0,
            0,
            &json!({
                "day":"1970-01-01",
                "clock":"12:30:00+02:00",
                "created_at":"2026-09-29T10:00:00+02:00"
            }),
            chrono::DateTime::parse_from_rfc3339("2026-09-29T10:00:00Z")
                .unwrap()
                .with_timezone(&chrono::Utc),
            &[],
        )
        .unwrap();
    let store = Store::default();
    let inspect = store.clone();
    let mut writer = ParquetRecordSink::new(
        store,
        "base".into(),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        mapper.format_schema(),
        BatchLimits {
            records: 10,
            bytes: 2048,
            upload_timeout: Duration::from_secs(1),
        },
    )
    .unwrap();
    writer.page(0, std::slice::from_ref(&record)).unwrap();
    writer.finish().unwrap();
    let stored = inspect.0.lock().unwrap();
    let decoded =
        decode_parquet_records(&stored.objects[0].1, stored.objects[0].1.len(), 1).unwrap();
    assert_eq!(decoded[0]["day"], "1970-01-01");
    assert_eq!(decoded[0]["clock"], "10:30:00");
    assert_eq!(decoded[0]["created_at"], "2026-09-29T08:00:00Z");
    assert_eq!(decoded[0]["_runnel_extracted_at"], "2026-09-29T10:00:00Z");
    let batch = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(stored.objects[0].1.clone()))
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let day = batch.schema().index_of("day").unwrap();
    let clock = batch.schema().index_of("clock").unwrap();
    let created_at = batch.schema().index_of("created_at").unwrap();
    let extracted_at = batch.schema().index_of("_runnel_extracted_at").unwrap();
    let generation_id = batch.schema().index_of("_runnel_generation_id").unwrap();
    assert_eq!(batch.schema().field(day).data_type(), &DataType::Date32);
    assert_eq!(
        batch.schema().field(clock).data_type(),
        &DataType::Time64(arrow_schema::TimeUnit::Microsecond)
    );
    assert_eq!(
        batch.schema().field(created_at).data_type(),
        &DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into()))
    );
    assert_eq!(
        batch.schema().field(extracted_at).data_type(),
        &DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into()))
    );
    assert_eq!(
        batch.schema().field(generation_id).data_type(),
        &DataType::Int64
    );
    assert!(batch.column(generation_id).is_null(0));
    assert_eq!(
        batch
            .column(day)
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap()
            .value(0),
        0
    );
    assert_eq!(
        batch
            .column(clock)
            .as_any()
            .downcast_ref::<Time64MicrosecondArray>()
            .unwrap()
            .value(0),
        37_800_000_000
    );
    assert_eq!(
        batch
            .column(created_at)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .value(0),
        parse_timestamp("2026-09-29T08:00:00Z").unwrap()
    );
    assert_eq!(
        batch
            .column(extracted_at)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .value(0),
        parse_timestamp("2026-09-29T10:00:00Z").unwrap()
    );

    let store = Store::default();
    let inspect = store.clone();
    let mut writer = AvroRecordSink::new(
        store,
        "base".into(),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        mapper.format_schema(),
        BatchLimits {
            records: 10,
            bytes: 2048,
            upload_timeout: Duration::from_secs(1),
        },
    )
    .unwrap();
    writer.page(0, &[record]).unwrap();
    writer.finish().unwrap();
    let stored = inspect.0.lock().unwrap();
    let decoded = decode_avro_records(&stored.objects[0].1, stored.objects[0].1.len(), 1).unwrap();
    assert_eq!(decoded[0]["day"], "1970-01-01");
    assert_eq!(decoded[0]["clock"], "10:30:00");
    assert_eq!(decoded[0]["created_at"], "2026-09-29T08:00:00Z");
    assert_eq!(decoded[0]["_runnel_extracted_at"], "2026-09-29T10:00:00Z");
    let values = apache_avro::Reader::new(stored.objects[0].1.as_slice())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let AvroValue::Record(fields) = &values[0] else {
        panic!("expected an Avro record")
    };
    let field = |name: &str| {
        fields
            .iter()
            .find(|(field, _)| field == name)
            .map(|(_, value)| value)
            .unwrap()
    };
    assert!(matches!(field("day"), AvroValue::Date(0)));
    assert!(matches!(
        field("clock"),
        AvroValue::TimeMicros(37_800_000_000)
    ));
    assert!(matches!(field("created_at"), AvroValue::TimestampMicros(_)));
    assert!(matches!(
        field("_runnel_generation_id"),
        AvroValue::Union(0, value) if **value == AvroValue::Null
    ));
    assert!(matches!(
        field("_runnel_extracted_at"),
        AvroValue::TimestampMicros(_)
    ));
}

#[test]
fn durable_control_columns_round_trip_actual_avro_and_parquet() {
    use runnel_core::mapping::RecordContext;
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../runnel/core/tests/fixtures/record-metadata-v1.json"
    ))
    .unwrap();
    let source =
        json!({"type":"object","properties":{"id":{"type":"integer"},"amount":{"type":"number"}}});
    for format in ["avro", "parquet"] {
        let mapper = Mapper::compile_with_metadata(&source, format).unwrap();
        let context: RecordContext = serde_json::from_value(fixture["context"].clone()).unwrap();
        let record = json!({"id":1,"amount":"bad","unselected":{"all":"preserved"}});
        let mapped = mapper
            .map_record_with_context(0, 9, &record, &context, &[])
            .unwrap();
        let mut retry = context.clone();
        retry.attempt_id = "attempt-2".into();
        let replay = mapper
            .map_record_with_context(0, 9, &record, &retry, &[])
            .unwrap();
        let (raw, generation, extraction, meta) = (
            "_runnel_raw_id",
            "_runnel_generation_id",
            "_runnel_extracted_at",
            "_runnel_metadata_json",
        );
        assert_eq!(mapped[raw], replay[raw]);
        assert_eq!(mapped[extraction], replay[extraction]);
        assert_eq!(mapped[generation], 3);
        assert_eq!(mapped[raw], fixture["core_id"]);
        let store = Store::default();
        let inspect = store.clone();
        let limits = BatchLimits {
            records: 10,
            bytes: 16384,
            upload_timeout: Duration::from_secs(1),
        };
        if format == "avro" {
            let mut writer = AvroRecordSink::new(
                store,
                "base".into(),
                "pipeline".into(),
                "run".into(),
                "attempt".into(),
                mapper.format_schema(),
                limits,
            )
            .unwrap();
            writer.page(0, &[mapped, replay]).unwrap();
            writer.finish().unwrap();
        } else {
            let mut writer = ParquetRecordSink::new(
                store,
                "base".into(),
                "pipeline".into(),
                "run".into(),
                "attempt".into(),
                mapper.format_schema(),
                limits,
            )
            .unwrap();
            writer.page(0, &[mapped, replay]).unwrap();
            writer.finish().unwrap();
        }
        let stored = inspect.0.lock().unwrap();
        let bytes = &stored.objects[0].1;
        let decoded = if format == "avro" {
            decode_avro_records(bytes, bytes.len(), 2)
        } else {
            decode_parquet_records(bytes, bytes.len(), 2)
        }
        .unwrap();
        assert_eq!(decoded[0][generation], 3);
        assert_eq!(decoded[0][raw], fixture["core_id"]);
        assert_eq!(decoded[0][raw], decoded[1][raw]);
        assert_eq!(decoded[0][extraction], "2026-10-01T10:00:00Z");
        assert_eq!(decoded[0][extraction], decoded[1][extraction]);
        let metadata: Value = serde_json::from_str(decoded[0][meta].as_str().unwrap()).unwrap();
        // The meta is the closed object of the contract; the bad `amount` is recorded as a change.
        runnel_core::output_contract::conformance::check_meta_shape(&metadata).unwrap();
        assert_eq!(metadata["run_id"], "invocation");
        assert_eq!(metadata["origin_type"], "run");
        assert_eq!(
            metadata["field_changes"],
            json!([{"change_type":"nulled","field_name":"amount","reason_type":"type_mismatch"}])
        );
        // A retry is another attempt of the same run: its rows carry the same meta.
        let replay_meta: Value = serde_json::from_str(decoded[1][meta].as_str().unwrap()).unwrap();
        assert_eq!(replay_meta, metadata);
        assert_eq!(decoded[0]["_runnel_loaded_at"], "2026-10-01T10:00:07Z");
        assert_eq!(
            decoded[0]["_runnel_loaded_at"],
            decoded[1]["_runnel_loaded_at"]
        );
        let payload: Value =
            serde_json::from_str(decoded[0]["_runnel_record_json"].as_str().unwrap()).unwrap();
        assert_eq!(payload, record);
        if format == "parquet" {
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes.clone())).unwrap();
            let schema = reader.schema();
            assert_eq!(
                schema
                    .field(schema.index_of(generation).unwrap())
                    .data_type(),
                &DataType::Int64
            );
            assert_eq!(
                schema
                    .field(schema.index_of(extraction).unwrap())
                    .data_type(),
                &DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into()))
            );
        } else {
            let reader = apache_avro::Reader::new(bytes.as_slice()).unwrap();
            let Schema::Record(record_schema) = reader.writer_schema() else {
                panic!("record schema");
            };
            assert!(matches!(
                record_schema
                    .fields
                    .iter()
                    .find(|field| field.name == extraction)
                    .unwrap()
                    .schema,
                Schema::TimestampMicros
            ));
            let schema = reader.writer_schema().canonical_form();
            assert!(schema.contains(generation));
        }
    }
}

#[derive(Clone, Default)]
struct Store(Arc<Mutex<StoreState>>);

#[derive(Default)]
struct StoreState {
    objects: Vec<(String, Vec<u8>)>,
    fail_at: Option<usize>,
}

impl ObjectPort for Store {
    fn put(&mut self, path: &str, data: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        let mut state = self.0.lock().unwrap();
        if state.fail_at == Some(state.objects.len()) {
            return Err(ExecutionError::Sink);
        }
        state.objects.push((path.into(), data));
        Ok(state.objects.len() as u64)
    }
}

#[test]
fn a_declared_table_schema_reads_null_by_the_mappers_rule_in_every_spelling() {
    // `{type: T}` is required and not null; a union with null and the `nullable` flag are the
    // same nullable column, in a required column too.
    let schema = |version: Value| {
        json!({
            "type":"object",
            "required":["id","version"],
            "properties":{"id":{"type":"string"},"version":version}
        })
    };
    let nullable_of = |version: Value| {
        let table = declared_table_schema(&schema(version), false).unwrap();
        table
            .fields()
            .iter()
            .map(|field| (field.name().clone(), field.is_nullable()))
            .collect::<Vec<_>>()
    };
    let plain = nullable_of(json!({"type":"string"}));
    let flag = nullable_of(json!({"type":"string","nullable":true}));
    let union = nullable_of(json!({"type":["string","null"]}));
    assert_eq!(
        plain,
        [("id".to_owned(), false), ("version".to_owned(), false)]
    );
    assert_eq!(
        flag,
        [("id".to_owned(), false), ("version".to_owned(), true)]
    );
    assert_eq!(flag, union);
}

#[test]
fn optional_columns_written_as_null_unions_round_trip_typed_in_avro_and_parquet() {
    // A catalog may write every optional column as `[null, T]`.
    // `name` is required and still nullable; `stamp` is a `$ref` to a nullable definition.
    let schema = json!({
        "type":"object",
        "required":["id","name"],
        "definitions":{"stamp":{"type":["null","string"],"format":"date-time"}},
        "properties":{
            "id":{"type":"integer"},
            "name":{"type":["null","string"]},
            "count":{"type":["null","integer"]},
            "ratio":{"type":["number","null"]},
            "active":{"type":["null","boolean"]},
            "day":{"type":["null","string"],"format":"date"},
            "created_at":{"type":["null","string"],"format":"date-time"},
            "stamp":{"$ref":"#/definitions/stamp"},
            "extra":{"type":["null","object"]}
        }
    });
    let records = [
        json!({"id":1,"name":"abc","count":42,"ratio":0.5,"active":true,"day":"2026-09-29",
            "created_at":"2026-09-29T10:00:00+02:00","stamp":"2026-09-29T08:00:00",
            "extra":{"a":1}}),
        json!({"id":2,"name":null,"count":null,"ratio":null,"active":null,"day":null,
            "created_at":null,"stamp":null,"extra":null}),
    ];
    let limits = BatchLimits {
        records: 10,
        bytes: 1 << 20,
        upload_timeout: Duration::from_secs(1),
    };
    for format in ["avro", "parquet"] {
        let mapper = Mapper::compile(&schema, format).unwrap();
        let mapped: Vec<Value> = records
            .iter()
            .enumerate()
            .map(|(index, record)| mapper.map_record(0, index, record).unwrap())
            .collect();
        let store = Store::default();
        let inspect = store.clone();
        let (path, pipeline, run, attempt) = (
            "base".to_owned(),
            "pipeline".to_owned(),
            "run".to_owned(),
            "attempt".to_owned(),
        );
        let decoded = if format == "avro" {
            let mut writer = AvroRecordSink::new(
                store,
                path,
                pipeline,
                run,
                attempt,
                mapper.format_schema(),
                limits,
            )
            .unwrap();
            writer.page(0, &mapped).unwrap();
            writer.finish().unwrap();
            let stored = inspect.0.lock().unwrap();
            decode_avro_records(&stored.objects[0].1, stored.objects[0].1.len(), 2).unwrap()
        } else {
            let mut writer = ParquetRecordSink::new(
                store,
                path,
                pipeline,
                run,
                attempt,
                mapper.format_schema(),
                limits,
            )
            .unwrap();
            writer.page(0, &mapped).unwrap();
            writer.finish().unwrap();
            let stored = inspect.0.lock().unwrap();
            decode_parquet_records(&stored.objects[0].1, stored.objects[0].1.len(), 2).unwrap()
        };
        assert_eq!(decoded[0]["name"], "abc", "{format}");
        assert_eq!(decoded[0]["count"], 42, "{format}");
        assert_eq!(decoded[0]["ratio"], 0.5, "{format}");
        assert_eq!(decoded[0]["active"], true, "{format}");
        assert_eq!(decoded[0]["day"], "2026-09-29", "{format}");
        assert_eq!(decoded[0]["created_at"], "2026-09-29T08:00:00Z", "{format}");
        assert_eq!(decoded[0]["stamp"], "2026-09-29T08:00:00Z", "{format}");
        // A nullable object is still JSON text.
        assert_eq!(decoded[0]["extra"], r#"{"a":1}"#, "{format}");
        for column in [
            "name",
            "count",
            "ratio",
            "active",
            "day",
            "created_at",
            "stamp",
            "extra",
        ] {
            assert_eq!(decoded[1][column], Value::Null, "{format} {column}");
        }
    }
}

fn schema() -> Value {
    json!({
        "type": "object",
        "required": ["id", "active"],
        "properties": {
            "id": {"type": "integer"},
            "active": {"type": "boolean"},
            "name": {"type": "string"}
        }
    })
}

fn sink(store: Store, max_records: usize, max_bytes: usize) -> AvroRecordSink<Store> {
    AvroRecordSink::new(
        store,
        "base".into(),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        &schema(),
        BatchLimits {
            records: max_records,
            bytes: max_bytes,
            upload_timeout: Duration::from_secs(1),
        },
    )
    .unwrap()
}

fn orc_sink(store: Store, max_records: usize, max_bytes: usize) -> OrcRecordSink<Store> {
    OrcRecordSink::new(
        store,
        "base".into(),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        &schema(),
        BatchLimits {
            records: max_records,
            bytes: max_bytes,
            upload_timeout: Duration::from_secs(1),
        },
    )
    .unwrap()
}

fn csv_sink(store: Store, max_records: usize, max_bytes: usize) -> CsvRecordSink<Store> {
    CsvRecordSink::new(
        store,
        "base".into(),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        &schema(),
        BatchLimits {
            records: max_records,
            bytes: max_bytes,
            upload_timeout: Duration::from_secs(1),
        },
    )
    .unwrap()
}

fn jsonl_sink(store: Store, max_records: usize, max_bytes: usize) -> JsonlRecordSink<Store> {
    JsonlRecordSink::new(
        store,
        "base".into(),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        &schema(),
        BatchLimits {
            records: max_records,
            bytes: max_bytes,
            upload_timeout: Duration::from_secs(1),
        },
    )
    .unwrap()
}

fn parquet_sink(store: Store, max_records: usize, max_bytes: usize) -> ParquetRecordSink<Store> {
    ParquetRecordSink::new(
        store,
        "base".into(),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        &schema(),
        BatchLimits {
            records: max_records,
            bytes: max_bytes,
            upload_timeout: Duration::from_secs(1),
        },
    )
    .unwrap()
}

#[test]
fn encoded_output_merge_deduplicates_committed_and_new_rows_for_every_format() {
    let key = vec![vec!["id".to_owned()]];
    for format in [
        DestinationFormat::Avro,
        DestinationFormat::Parquet,
        DestinationFormat::Csv,
        DestinationFormat::Orc,
        DestinationFormat::Jsonl,
    ] {
        let store = Store::default();
        let inspect = store.clone();
        let old = json!({"id":1,"active":true,"name":"old","_runnel_record_json":"{}"});
        match format {
            DestinationFormat::Avro => {
                let mut writer = sink(store, 10, 4096);
                writer.page(0, std::slice::from_ref(&old)).unwrap();
                writer.finish().unwrap_or_else(|error| {
                    panic!("{format:?} committed fixture finish: {error:?}")
                });
            }
            DestinationFormat::Parquet => {
                let mut writer = parquet_sink(store, 10, 4096);
                writer.page(0, std::slice::from_ref(&old)).unwrap();
                writer.finish().unwrap();
            }
            DestinationFormat::Csv => {
                let mut writer = csv_sink(store, 10, 4096);
                writer.page(0, std::slice::from_ref(&old)).unwrap();
                writer.finish().unwrap();
            }
            DestinationFormat::Orc => {
                let mut writer = orc_sink(store, 10, 4096);
                writer.page(0, std::slice::from_ref(&old)).unwrap();
                writer.finish().unwrap();
            }
            DestinationFormat::Jsonl => {
                let mut writer = jsonl_sink(store, 10, 4096);
                writer.page(0, std::slice::from_ref(&old)).unwrap();
                writer.finish().unwrap();
            }
        }
        let committed = inspect.0.lock().unwrap().objects[0].1.clone();
        let merged = merge_output_records(
            format,
            &schema(),
            &[committed],
            vec![
                json!({"id":1,"active":true,"name":"new","_runnel_record_json":"{}"}),
                json!({"id":2,"active":false,"name":"other","_runnel_record_json":"{}"}),
            ],
            &key,
            None,
            10,
            4096,
        )
        .unwrap();
        assert_eq!(merged.len(), 2);
        assert!(
            merged
                .iter()
                .any(|row| row["id"] == 1 && row["name"] == "new")
        );
        assert!(merged.iter().any(|row| row["id"] == 2));
        assert!(!merged.iter().any(|row| row["name"] == "old"));
        assert_eq!(
            merge_output_records(
                format,
                &schema(),
                &[inspect.0.lock().unwrap().objects[0].1.clone()],
                vec![],
                &key,
                None,
                10,
                1,
            ),
            Err(ExecutionError::Budget)
        );
        assert_eq!(
            merge_output_records(
                format,
                &schema(),
                &[inspect.0.lock().unwrap().objects[0].1.clone()],
                vec![
                    json!({"id":1,"active":true,"name":"new","_runnel_record_json":"{}"}),
                    json!({"id":2,"active":false,"name":"other","_runnel_record_json":"{}"}),
                ],
                &key,
                None,
                2,
                4096,
            ),
            Err(ExecutionError::Budget)
        );
    }
}

#[test]
fn encoded_output_merge_rejects_corrupt_committed_objects_for_every_format() {
    for format in [
        DestinationFormat::Avro,
        DestinationFormat::Parquet,
        DestinationFormat::Csv,
        DestinationFormat::Orc,
        DestinationFormat::Jsonl,
    ] {
        assert_eq!(
            merge_output_records(
                format,
                &schema(),
                &[b"corrupt committed object".to_vec()],
                vec![json!({"id": 1, "_runnel_record_json": "{}"})],
                &[vec!["id".into()]],
                None,
                10,
                1024,
            ),
            Err(ExecutionError::Sink),
            "{format:?} must fail closed before staging a replacement"
        );
    }
}

#[test]
fn configured_dedup_sink_buffers_then_stages_only_compacted_rows() {
    use runnel_core::execution::{CompletingRecordSink, DeduplicationInput, WriteMode};

    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        let store = Store::default();
        let inspect = store.clone();
        let destination = DestinationConfig {
            date_partitioning: None,
            compression: runnel_core::execution::Compression::Default,
            reject_empty_overwrite: false,
            bucket: "example".into(),
            prefix: "base".into(),
            format,
            write_mode: WriteMode::OverwriteDeduped,
            schema: schema(),
            stream_schemas: Default::default(),
            stream_overrides: Default::default(),
            stream_dirs: Default::default(),
            compact_every_runs: 1,
            incremental_merge: false,
        };
        let mut sink = ConfiguredRecordSink::new(
            store,
            &destination,
            "pipeline".into(),
            "run".into(),
            "attempt".into(),
            BatchLimits {
                records: 10,
                bytes: 4096,
                upload_timeout: Duration::from_secs(1),
            },
        )
        .unwrap();
        let rows = [
            json!({"id":1,"active":true,"name":"old","_runnel_record_json":"{}"}),
            json!({"id":1,"active":true,"name":"new","_runnel_record_json":"{}"}),
        ];
        sink.page(0, &rows).unwrap();
        assert!(inspect.0.lock().unwrap().objects.is_empty());
        let outputs = sink
            .finish_deduplicated(DeduplicationInput {
                committed_objects: BTreeMap::new(),
                primary_keys: BTreeMap::from([(0, vec![vec!["id".into()]])]),
                cursors: BTreeMap::new(),
                max_records: 10,
                max_bytes: 4096,
            })
            .unwrap();
        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].records, 1);
        let stored = inspect.0.lock().unwrap();
        let bytes = &stored.objects[0].1;
        let decoded = match format {
            DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Avro => decode_avro_records(bytes, bytes.len(), 2).unwrap(),
            DestinationFormat::Parquet => decode_parquet_records(bytes, bytes.len(), 2).unwrap(),
        };
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0]["name"], "new");
    }
}

#[test]
fn configured_dedup_sink_shares_one_record_budget_across_streams() {
    use runnel_core::execution::{CompletingRecordSink, DeduplicationInput, WriteMode};

    // (stream 0 ids, stream 1 ids, max_records, expected merged total or Budget)
    type BudgetCase = (&'static [i64], &'static [i64], usize, Option<u64>);
    let cases: [BudgetCase; 5] = [
        // Merged rows of both streams together exceed the run budget.
        (&[1, 2], &[1, 2], 3, None),
        (&[1, 2], &[1, 2], 4, Some(4)),
        // Later stream's raw rows exceed the remainder but its deduped rows fit.
        (&[1], &[1, 1, 2], 3, Some(3)),
        // Stream 0 fills the budget exactly; a keyed but empty stream still fits.
        (&[1, 2], &[], 2, Some(2)),
        // Stream 0 fills the budget exactly; any trailing row overruns it.
        (&[1, 2], &[3], 2, None),
    ];
    for (stream_0, stream_1, max_records, expected) in cases {
        let store = Store::default();
        let inspect = store.clone();
        let destination = DestinationConfig {
            date_partitioning: None,
            compression: runnel_core::execution::Compression::Default,
            reject_empty_overwrite: false,
            bucket: "example".into(),
            prefix: "base".into(),
            format: DestinationFormat::Avro,
            write_mode: WriteMode::OverwriteDeduped,
            schema: schema(),
            stream_schemas: Default::default(),
            stream_overrides: Default::default(),
            stream_dirs: Default::default(),
            compact_every_runs: 1,
            incremental_merge: false,
        };
        let mut sink = ConfiguredRecordSink::new(
            store,
            &destination,
            "pipeline".into(),
            "run".into(),
            "attempt".into(),
            BatchLimits {
                records: 10,
                bytes: 4096,
                upload_timeout: Duration::from_secs(1),
            },
        )
        .unwrap();
        for (stream_index, ids) in [(0, stream_0), (1, stream_1)] {
            let rows = ids
                .iter()
                .map(|id| json!({"id":id,"active":true,"name":"row","_runnel_record_json":"{}"}))
                .collect::<Vec<_>>();
            if !rows.is_empty() {
                sink.page(stream_index, &rows).unwrap();
            }
        }
        let result = sink.finish_deduplicated(DeduplicationInput {
            committed_objects: BTreeMap::new(),
            primary_keys: BTreeMap::from([
                (0, vec![vec!["id".into()]]),
                (1, vec![vec!["id".into()]]),
            ]),
            cursors: BTreeMap::new(),
            max_records,
            max_bytes: 4096,
        });
        let case = format!("{stream_0:?} + {stream_1:?} within {max_records}");
        if let Some(total) = expected {
            let outputs = result.unwrap_or_else(|error| panic!("{case}: {error:?}"));
            assert_eq!(
                outputs.iter().map(|o| o.records).sum::<u64>(),
                total,
                "{case}"
            );
        } else {
            assert!(matches!(result, Err(ExecutionError::Budget)), "{case}");
            assert!(
                inspect.0.lock().unwrap().objects.is_empty(),
                "{case}: budget failure must happen before staging"
            );
        }
    }
}

#[test]
fn deduplicator_keys_treat_integral_floats_as_integers_without_precision_loss() {
    let key = vec![vec!["id".into()]];
    let drift = vec![
        json!({"id":1,"value":"old"}),
        json!({"id":1.0,"value":"middle"}),
        json!({"id":-2,"value":"negative-old"}),
        json!({"id":-2.0,"value":"negative-new"}),
        json!({"id":1.5,"value":"fraction"}),
    ];
    let compacted = deduplicate_records(drift, &key, 10, 4096).unwrap();
    assert_eq!(compacted.len(), 3);
    assert!(compacted.iter().any(|row| row["value"] == "middle"));
    assert!(compacted.iter().any(|row| row["value"] == "negative-new"));
    assert!(compacted.iter().any(|row| row["value"] == "fraction"));

    let large = vec![
        json!({"id":9_007_199_254_740_993_u64,"value":"odd"}),
        json!({"id":9_007_199_254_740_992_u64,"value":"even"}),
    ];
    let compacted = deduplicate_records(large, &key, 10, 4096).unwrap();
    assert_eq!(compacted.len(), 2);

    for (text, expected) in [
        ("1.0", Some(json!(1))),
        ("1e0", Some(json!(1))),
        ("10.0e-1", Some(json!(1))),
        ("-0.0", Some(json!(0))),
        ("-0", Some(json!(0))),
        ("1.25e2", Some(json!(125))),
        ("9007199254740992.0", Some(json!(9_007_199_254_740_992_u64))),
        ("1.5", None),
        ("1e-5", None),
        ("1e300", None),
    ] {
        let number: serde_json::Number = serde_json::from_str(text).unwrap();
        assert_eq!(dedup::integral_key_number(&number), expected, "{text}");
    }
}

#[test]
fn deduplicator_normalizes_integral_floats_recursively_in_structured_keys() {
    let key = vec![vec!["payload".into()]];
    let rows = vec![
        json!({"payload":{"ids":[1.0, -2.0],"meta":{"attempt":3.0}},"value":"older"}),
        json!({"payload":{"ids":[1, -2],"meta":{"attempt":3}},"value":"winner"}),
        json!({"payload":{"ids":[9_007_199_254_740_993_u64],"meta":{"attempt":3}},"value":"large-odd"}),
        json!({"payload":{"ids":[9_007_199_254_740_992_u64],"meta":{"attempt":3}},"value":"large-even"}),
    ];

    let compacted = deduplicate_records(rows, &key, 10, 4096).unwrap();
    assert_eq!(compacted.len(), 3);
    assert!(compacted.iter().any(|row| row["value"] == "winner"));
    assert!(compacted.iter().any(|row| row["value"] == "large-odd"));
    assert!(compacted.iter().any(|row| row["value"] == "large-even"));
}

#[test]
fn avro_output_reader_round_trips_mapped_records_and_enforces_limits() {
    let store = Store::default();
    let inspect = store.clone();
    let mut writer = sink(store, 10, 1024);
    let rows = [
        json!({"id": 7, "active": true, "name": "Ada", "_runnel_record_json": "{\"extra\":1}"}),
        json!({"id": 8, "active": false, "name": null, "_runnel_record_json": "{}"}),
    ];
    writer.page(0, &rows).unwrap();
    writer.finish().unwrap();
    let stored = inspect.0.lock().unwrap();
    let bytes = &stored.objects[0].1;

    assert_eq!(decode_avro_records(bytes, bytes.len(), 2).unwrap(), rows);
    assert_eq!(
        decode_avro_records(bytes, bytes.len(), 1),
        Err(ExecutionError::Budget)
    );
    assert_eq!(
        decode_avro_records(bytes, bytes.len() - 1, 2),
        Err(ExecutionError::Budget)
    );
}

#[test]
fn parquet_output_reader_round_trips_mapped_records_and_enforces_limits() {
    let store = Store::default();
    let inspect = store.clone();
    let mut writer = parquet_sink(store, 10, 1024);
    let rows = [
        json!({"id": 7, "active": true, "name": "Ada", "_runnel_record_json": "{\"extra\":1}"}),
        json!({"id": 8, "active": false, "name": null, "_runnel_record_json": "{}"}),
    ];
    writer.page(0, &rows).unwrap();
    writer.finish().unwrap();
    let stored = inspect.0.lock().unwrap();
    let bytes = &stored.objects[0].1;

    assert_eq!(decode_parquet_records(bytes, bytes.len(), 2).unwrap(), rows);
    assert_eq!(
        decode_parquet_records(bytes, bytes.len(), 1),
        Err(ExecutionError::Budget)
    );
    assert_eq!(
        decode_parquet_records(bytes, bytes.len() - 1, 2),
        Err(ExecutionError::Budget)
    );
}

#[test]
fn primary_key_forms_are_normalized_without_losing_path_order() {
    assert_eq!(parse_primary_key(&json!("id")).unwrap(), vec![vec!["id"]]);
    assert_eq!(
        parse_primary_key(&json!(["tenant_id", "record_id"])).unwrap(),
        vec![vec!["tenant_id"], vec!["record_id"]]
    );
    assert_eq!(
        parse_primary_key(&json!([["tenant", "id"], ["record", "id"]])).unwrap(),
        vec![vec!["tenant", "id"], vec!["record", "id"]]
    );
    for empty in [json!(""), json!([])] {
        assert_eq!(
            parse_primary_key(&empty).unwrap(),
            Vec::<Vec<String>>::new()
        );
    }
    for invalid in [json!(["id", ["tenant"]]), json!([[""]]), json!(42)] {
        assert_eq!(
            parse_primary_key(&invalid),
            Err(ExecutionError::Configuration)
        );
    }
}

#[test]
fn deduplicator_merges_old_and_new_rows_by_composite_nested_key() {
    let key = vec![vec!["id".into()], vec!["tenant".into(), "id".into()]];
    let rows = vec![
        json!({"id":1,"tenant":"{\"id\":\"north\"}","value":"old","_runnel_record_json":"{}"}),
        json!({"id":2,"value":"other","_runnel_record_json":"{\"tenant\":{\"id\":\"south\"}}"}),
        json!({"id":1,"tenant":"{\"id\":\"north\"}","value":"new","_runnel_record_json":"{}"}),
    ];

    let compacted = deduplicate_records(rows, &key, 3, 4096).unwrap();
    assert_eq!(compacted.len(), 2);
    assert!(compacted.iter().any(|row| row["value"] == "new"));
    assert!(compacted.iter().any(|row| row["value"] == "other"));
    assert!(!compacted.iter().any(|row| row["value"] == "old"));
}

const WINNER_PARITY_FIXTURE: &str =
    include_str!("../../../../runnel/core/tests/fixtures/dedup/winner-parity.json");

fn cursor_schema(field: &str, column: &Value) -> Value {
    let mut schema = json!({
        "type": "object",
        "required": ["id"],
        "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}
    });
    schema["properties"][field] = column.clone();
    schema
}

fn fixture_rows(case: &Value, key: &str) -> Vec<Value> {
    case[key]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            let mut row = row.clone();
            row["_runnel_record_json"] = json!("{}");
            row
        })
        .collect()
}

#[test]
fn compaction_preserves_each_winners_original_control_columns() {
    use runnel_core::mapping::RecordContext;
    let source_schema =
        json!({"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}});
    let old_at = chrono::DateTime::parse_from_rfc3339("2026-10-01T10:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    for (format, name) in [
        (DestinationFormat::Avro, "avro"),
        (DestinationFormat::Parquet, "parquet"),
    ] {
        let mapper = Mapper::compile_with_metadata(&source_schema, name).unwrap();
        let old_context = RecordContext {
            pipeline_id: "pipeline".into(),
            stream_key: "items".into(),
            record_offset: 0,
            generation_id: 1,
            extracted_at: old_at,
            loaded_at: old_at,
            run_id: "old".into(),
            attempt_id: "a".into(),
        };
        let new_context = RecordContext {
            generation_id: 2,
            extracted_at: old_at + chrono::Duration::days(1),
            loaded_at: old_at + chrono::Duration::days(1),
            run_id: "new".into(),
            ..old_context.clone()
        };
        let map = |id, context: &RecordContext| {
            mapper
                .map_record_with_context(0, id, &json!({"id":id}), context, &["id"])
                .unwrap()
        };
        let old_winner = map(1, &old_context);
        let old_loser = map(2, &old_context);
        let new_winner = map(2, &new_context);
        let rows = compact_through_sink(
            format,
            mapper.format_schema(),
            &[old_winner.clone(), old_loser],
            std::slice::from_ref(&new_winner),
            None,
        )
        .unwrap();
        assert_eq!(rows.len(), 2);
        let (raw, generation, extracted, meta) = (
            "_runnel_raw_id",
            "_runnel_generation_id",
            "_runnel_extracted_at",
            "_runnel_metadata_json",
        );
        for (row, expected) in rows.iter().zip([old_winner, new_winner]) {
            for field in [raw, generation, meta, "_runnel_record_json"] {
                assert_eq!(row[field], expected[field]);
            }
            assert_eq!(
                chrono::DateTime::parse_from_rfc3339(row[extracted].as_str().unwrap()).unwrap(),
                chrono::DateTime::parse_from_rfc3339(expected[extracted].as_str().unwrap())
                    .unwrap()
            );
        }
    }
}

/// Run the GCS dedup sink end to end: encode the committed view, buffer the
/// current run, compact through `finish_deduplicated`, and decode the staged
/// replacement.
fn compact_through_sink(
    format: DestinationFormat,
    schema: &Value,
    committed: &[Value],
    current: &[Value],
    cursor: Option<runnel_core::dedup::CursorColumn>,
) -> Result<Vec<Value>, ExecutionError> {
    use runnel_core::execution::{CompletingRecordSink, DeduplicationInput, WriteMode};
    let limits = BatchLimits {
        records: 64,
        bytes: 1 << 20,
        upload_timeout: Duration::from_secs(1),
    };
    let mut committed_objects = BTreeMap::new();
    if !committed.is_empty() {
        let store = Store::default();
        let inspect = store.clone();
        let ids = ("pipeline".to_owned(), "prior".to_owned(), "a".to_owned());
        match format {
            DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Avro => {
                let mut writer =
                    AvroRecordSink::new(store, "base".into(), ids.0, ids.1, ids.2, schema, limits)
                        .unwrap();
                writer.page(0, committed).unwrap();
                writer.finish().unwrap_or_else(|error| {
                    panic!("{format:?} committed fixture finish: {error:?}")
                });
            }
            DestinationFormat::Parquet => {
                let mut writer = ParquetRecordSink::new(
                    store,
                    "base".into(),
                    ids.0,
                    ids.1,
                    ids.2,
                    schema,
                    limits,
                )
                .unwrap();
                writer.page(0, committed).unwrap();
                writer.finish().unwrap_or_else(|error| {
                    panic!("{format:?} committed fixture finish: {error:?}")
                });
            }
        }
        let objects = inspect.0.lock().unwrap().objects.clone();
        committed_objects.insert(0, objects.into_iter().map(|(_, bytes)| bytes).collect());
    }
    let store = Store::default();
    let inspect = store.clone();
    let destination = DestinationConfig {
        date_partitioning: None,
        compression: runnel_core::execution::Compression::Default,
        reject_empty_overwrite: false,
        bucket: "example".into(),
        prefix: "base".into(),
        format,
        write_mode: if committed.is_empty() {
            WriteMode::OverwriteDeduped
        } else {
            WriteMode::AppendDeduped
        },
        schema: schema.clone(),
        stream_schemas: Default::default(),
        stream_overrides: Default::default(),
        stream_dirs: Default::default(),
        compact_every_runs: 1,
        incremental_merge: false,
    };
    let mut sink = ConfiguredRecordSink::new(
        store,
        &destination,
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        limits,
    )?;
    sink.page(0, current)?;
    let result = sink.finish_deduplicated(DeduplicationInput {
        committed_objects,
        primary_keys: BTreeMap::from([(0, vec![vec!["id".into()]])]),
        cursors: cursor.into_iter().map(|cursor| (0, cursor)).collect(),
        max_records: 64,
        max_bytes: 1 << 20,
    });
    if result.is_err() {
        assert!(
            inspect.0.lock().unwrap().objects.is_empty(),
            "a failed compaction must not stage a replacement"
        );
    }
    result?;
    let stored = inspect.0.lock().unwrap();
    let mut rows = stored
        .objects
        .iter()
        .flat_map(|(_, bytes)| match format {
            DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Avro => decode_avro_records(bytes, bytes.len(), 64).unwrap(),
            DestinationFormat::Parquet => decode_parquet_records(bytes, bytes.len(), 64).unwrap(),
        })
        .collect::<Vec<_>>();
    // Compacted files sort by canonical key bytes; test output comparisons
    // normalize direct and payload-carried primary keys to id order.
    rows.sort_by_key(|row| {
        row.get("id")
            .and_then(Value::as_i64)
            .or_else(|| {
                row.get("_runnel_record_json")
                    .and_then(Value::as_str)
                    .and_then(|json| serde_json::from_str::<Value>(json).ok())
                    .and_then(|payload| payload.get("id").and_then(Value::as_i64))
            })
            .unwrap_or_default()
    });
    Ok(rows)
}

/// Every fixture case (date-time, integer, and date cursors) round-trips
/// its committed view through real Avro and Parquet objects.
#[test]
fn gcs_compaction_keeps_the_shared_parity_fixture_winners() {
    use runnel_core::dedup::{CursorColumn, CursorType};
    let fixture: Value = serde_json::from_str(WINNER_PARITY_FIXTURE).unwrap();
    for case in fixture["cases"].as_array().unwrap() {
        let field = case["cursor"]["field"].as_str().unwrap();
        let schema = cursor_schema(field, &case["cursor"]["gcs_schema"]);
        let committed = fixture_rows(case, "committed");
        let current = fixture_rows(case, "current_run");
        let cursor = CursorColumn {
            field: field.into(),
            kind: match case["cursor"]["kind"].as_str().unwrap() {
                "integer" => CursorType::Integer,
                "date" => CursorType::Date,
                _ => CursorType::DateTime,
            },
        };
        for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
            // The writer's schema is what the mapper compiles from the destination's.
            let name = if format == DestinationFormat::Avro {
                "avro"
            } else {
                "parquet"
            };
            let format_schema = Mapper::compile(&schema, name)
                .unwrap()
                .format_schema()
                .clone();
            for (mode, committed) in [
                ("append_deduped", &committed[..]),
                ("overwrite_deduped", &[][..]),
            ] {
                for (variant, cursor) in [
                    ("with_cursor", Some(cursor.clone())),
                    ("without_cursor", None),
                ] {
                    let winners =
                        compact_through_sink(format, &format_schema, committed, &current, cursor)
                            .unwrap()
                            .iter()
                            .map(|row| row["name"].clone())
                            .collect::<Vec<_>>();
                    assert_eq!(
                        Value::Array(winners),
                        case["winners"][mode][variant],
                        "{} {format:?} {mode} {variant}",
                        case["name"]
                    );
                }
            }
        }
    }
}

#[test]
fn gcs_compaction_fails_before_staging_on_an_unparseable_cursor() {
    let cursor = runnel_core::dedup::CursorColumn {
        field: "updated_at".into(),
        kind: runnel_core::dedup::CursorType::DateTime,
    };
    let schema = cursor_schema(
        "updated_at",
        &json!({"type": "string", "format": "date-time"}),
    );
    let current = [
        json!({"id":1,"updated_at":"2024-01-01T00:00:00Z","name":"ok","_runnel_record_json":"{}"}),
        json!({"id":2,"updated_at":"yesterday","name":"bad","_runnel_record_json":"{}"}),
    ];
    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        assert_eq!(
            compact_through_sink(format, &schema, &[], &current, Some(cursor.clone())),
            Err(ExecutionError::Response),
            "{format:?}"
        );
    }
}

#[test]
fn deduplicator_rejects_missing_null_keys_and_budget_overruns() {
    let key = vec![vec!["id".into()]];
    for row in [json!({"_runnel_record_json":"{}"}), json!({"id":null})] {
        assert_eq!(
            deduplicate_records(vec![row], &key, 1, 100),
            Err(ExecutionError::Response)
        );
    }
    let rows = vec![json!({"id":1}), json!({"id":2})];
    assert_eq!(
        deduplicate_records(rows.clone(), &key, 1, 100),
        Err(ExecutionError::Budget)
    );
    assert_eq!(
        deduplicate_records(rows, &key, 2, 1),
        Err(ExecutionError::Budget)
    );
}

#[test]
fn writes_decodable_typed_parquet_with_payload_and_deterministic_path() {
    let store = Store::default();
    let inspect = store.clone();
    let mut writer = parquet_sink(store, 10, 1024);
    writer
        .page(
            2,
            &[json!({"id": 7, "active": true, "name": "Ada", "_runnel_record_json": "{\"extra\":1}"})],
        )
        .unwrap();
    let output = writer.finish().unwrap();
    assert_eq!(
        output.objects[0].path,
        "base/_runnel/staging/pipeline/run/attempt/stream-00002/part-00000.parquet"
    );
    let state = inspect.0.lock().unwrap();
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(Bytes::from(state.objects[0].1.clone())).unwrap();
    assert_eq!(
        builder
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .unwrap()[1]
            .value
            .as_deref(),
        Some("run")
    );
    let batch = builder.build().unwrap().next().unwrap().unwrap();
    assert!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap()
            .value(0)
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        7
    );
    assert_eq!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "Ada"
    );
    assert_eq!(
        batch
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "{\"extra\":1}"
    );
}

#[test]
fn parquet_splits_by_record_and_byte_bounds_and_leaves_partial_staging_on_failure() {
    let store = Store::default();
    let inspect = store.clone();
    let mut writer = parquet_sink(store, 2, 1024);
    writer
        .page(
            0,
            &[
                json!({"id": 1, "active": true, "_runnel_record_json": "{}"}),
                json!({"id": 2, "active": true, "_runnel_record_json": "{}"}),
                json!({"id": 3, "active": true, "_runnel_record_json": "{}"}),
            ],
        )
        .unwrap();
    assert_eq!(
        writer
            .finish()
            .unwrap()
            .objects
            .iter()
            .map(|part| part.records)
            .collect::<Vec<_>>(),
        [2, 1]
    );
    assert_eq!(inspect.0.lock().unwrap().objects.len(), 2);
    let store = Store::default();
    store.0.lock().unwrap().fail_at = Some(1);
    let inspect = store.clone();
    let mut writer = parquet_sink(store, 1, 1024);
    assert_eq!(
        writer.page(
            0,
            &[
                json!({"id": 1, "active": true, "_runnel_record_json": "{}"}),
                json!({"id": 2, "active": true, "_runnel_record_json": "{}"})
            ]
        ),
        Err(ExecutionError::Sink)
    );
    assert_eq!(inspect.0.lock().unwrap().objects.len(), 1);
}

#[test]
fn parquet_rejects_unsupported_configuration_and_values_before_writing() {
    let store = Store::default();
    assert!(
        ParquetRecordSink::new(
            store.clone(),
            "base".into(),
            "pipeline".into(),
            "run".into(),
            "attempt".into(),
            &json!({"type":"object","properties":{"nested":{"type":"object"}}}),
            BatchLimits {
                records: 1,
                bytes: 1024,
                upload_timeout: Duration::from_secs(1)
            }
        )
        .is_err()
    );
    let mut writer = parquet_sink(store.clone(), 1, 1024);
    assert_eq!(
        writer.page(
            0,
            &[json!({"id": "not-an-integer", "active": true, "_runnel_record_json": "{}"})]
        ),
        Err(ExecutionError::Sink)
    );
    assert!(store.0.lock().unwrap().objects.is_empty());
}

#[test]
fn writers_accept_omitted_properties_and_reject_nested_projection() {
    let empty_schema = json!({"type":"object"});
    let limits = BatchLimits {
        records: 1,
        bytes: 1024,
        upload_timeout: Duration::from_secs(1),
    };
    let avro_store = Store::default();
    let mut avro = AvroRecordSink::new(
        avro_store.clone(),
        "base".into(),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        &empty_schema,
        limits,
    )
    .unwrap();
    avro.page(0, &[json!({"_runnel_record_json":"{\"id\":1}"})])
        .unwrap();
    assert_eq!(avro.finish().unwrap().objects.len(), 1);
    assert_eq!(avro_store.0.lock().unwrap().objects.len(), 1);

    let parquet_store = Store::default();
    let mut parquet = ParquetRecordSink::new(
        parquet_store.clone(),
        "base".into(),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        &empty_schema,
        limits,
    )
    .unwrap();
    parquet
        .page(0, &[json!({"_runnel_record_json":"{\"id\":1}"})])
        .unwrap();
    assert_eq!(parquet.finish().unwrap().objects.len(), 1);
    assert_eq!(parquet_store.0.lock().unwrap().objects.len(), 1);

    let nested = json!({
        "type":"object",
        "properties":{"nested":{"type":"object"}}
    });
    assert!(
        AvroRecordSink::new(
            Store::default(),
            "base".into(),
            "pipeline".into(),
            "run".into(),
            "attempt".into(),
            &nested,
            limits,
        )
        .is_err()
    );
    assert!(
        ParquetRecordSink::new(
            Store::default(),
            "base".into(),
            "pipeline".into(),
            "run".into(),
            "attempt".into(),
            &nested,
            limits,
        )
        .is_err()
    );
}

#[test]
fn writers_reject_malformed_required_properties() {
    for required in [
        json!("id"),
        json!(["unknown"]),
        json!([1]),
        json!(["id", "id"]),
    ] {
        let schema = json!({
            "type":"object",
            "required":required,
            "properties":{"id":{"type":"integer"}}
        });
        let limits = BatchLimits {
            records: 1,
            bytes: 1024,
            upload_timeout: Duration::from_secs(1),
        };
        assert!(
            AvroRecordSink::new(
                Store::default(),
                "base".into(),
                "pipeline".into(),
                "run".into(),
                "attempt".into(),
                &schema,
                limits,
            )
            .is_err()
        );
        assert!(
            ParquetRecordSink::new(
                Store::default(),
                "base".into(),
                "pipeline".into(),
                "run".into(),
                "attempt".into(),
                &schema,
                limits,
            )
            .is_err()
        );
    }
}

#[test]
fn number_encoding_rejects_integers_that_lose_precision() {
    let schema = json!({
        "type":"object",
        "properties":{"value":{"type":"number"}}
    });
    let limits = BatchLimits {
        records: 1,
        bytes: 1024,
        upload_timeout: Duration::from_secs(1),
    };
    for token in [
        "9007199254740993",
        "9007199254740993.0",
        "9.007199254740993e15",
        "18446744073709551617",
        "18446744073709551617.0",
        "-9223372036854775809",
        "-9.007199254740993e15",
    ] {
        let value: Value = serde_json::from_str(&format!(
            r#"{{"value":{token},"_runnel_record_json":"{{}}"}}"#
        ))
        .unwrap();
        let avro_store = Store::default();
        let mut avro = AvroRecordSink::new(
            avro_store.clone(),
            "base".into(),
            "pipeline".into(),
            "run".into(),
            "attempt".into(),
            &schema,
            limits,
        )
        .unwrap();
        assert_eq!(
            avro.page(0, std::slice::from_ref(&value)),
            Err(ExecutionError::Sink),
            "{token}"
        );
        assert!(avro_store.0.lock().unwrap().objects.is_empty(), "{token}");
        let parquet_store = Store::default();
        let mut parquet = ParquetRecordSink::new(
            parquet_store.clone(),
            "base".into(),
            "pipeline".into(),
            "run".into(),
            "attempt".into(),
            &schema,
            limits,
        )
        .unwrap();
        assert_eq!(
            parquet.page(0, &[value]),
            Err(ExecutionError::Sink),
            "{token}"
        );
        assert!(
            parquet_store.0.lock().unwrap().objects.is_empty(),
            "{token}"
        );
    }
}

#[test]
fn typed_number_round_trips_exact_large_integers_and_preserves_fractional_binary64() {
    let schema = json!({"type":"object","properties":{"value":{"type":"number"}}});
    let limits = BatchLimits {
        records: 1,
        bytes: 4096,
        upload_timeout: Duration::from_secs(1),
    };
    for (token, expected) in [
        ("9007199254740996.0", "9007199254740996"),
        ("9.007199254740996e15", "9007199254740996"),
        ("18446744073709551616", "18446744073709551616"),
        ("-18446744073709551616.0", "-18446744073709551616"),
        ("1e20", "100000000000000000000"),
        ("0.1", "fractional"),
        ("1.25", "fractional"),
        ("5e-324", "fractional"),
        ("1.1e-9223372036854775808", "fractional"),
    ] {
        let value: Value = serde_json::from_str(&format!(
            r#"{{"value":{token},"_runnel_record_json":"{{}}"}}"#
        ))
        .unwrap();
        for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
            let store = Store::default();
            match format {
                DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Avro => {
                    let mut sink = AvroRecordSink::new(
                        store.clone(),
                        "base".into(),
                        "pipeline".into(),
                        "run".into(),
                        "attempt".into(),
                        &schema,
                        limits,
                    )
                    .unwrap();
                    sink.page(0, std::slice::from_ref(&value)).unwrap();
                    sink.finish().unwrap();
                }
                DestinationFormat::Parquet => {
                    let mut sink = ParquetRecordSink::new(
                        store.clone(),
                        "base".into(),
                        "pipeline".into(),
                        "run".into(),
                        "attempt".into(),
                        &schema,
                        limits,
                    )
                    .unwrap();
                    sink.page(0, std::slice::from_ref(&value)).unwrap();
                    sink.finish().unwrap();
                }
            }
            let stored = store.0.lock().unwrap();
            assert_eq!(stored.objects.len(), 1);
            let bytes = &stored.objects[0].1;
            let rows = match format {
                DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Avro => decode_avro_records(bytes, bytes.len(), 1),
                DestinationFormat::Parquet => decode_parquet_records(bytes, bytes.len(), 1),
            }
            .unwrap();
            let actual = rows[0]["value"].as_f64().unwrap();
            if expected == "fractional" {
                assert_eq!(actual, value["value"].as_f64().unwrap());
            } else {
                assert_eq!(format!("{actual:.0}"), expected, "{token}");
            }
        }
    }
}

#[test]
fn number_integrality_checks_bound_extreme_exponents_without_changing_fractional_conversion() {
    for token in [
        "0e999999999999999999999999",
        "1e-999999999999999999999999",
        "1.1e-9223372036854775808",
        "5e-324",
    ] {
        let value: serde_json::Number = serde_json::from_str(token).unwrap();
        assert_eq!(exact_number_as_f64(&value), value.as_f64(), "{token}");
    }
    let largest_exact_integer = format!("{:.0}", f64::MAX);
    let value: serde_json::Number = serde_json::from_str(&largest_exact_integer).unwrap();
    assert_eq!(exact_number_as_f64(&value), Some(f64::MAX));
    let rounded: serde_json::Number = serde_json::from_str("1.7976931348623157e308").unwrap();
    assert_eq!(exact_number_as_f64(&rounded), None);
}

#[test]
fn integral_spellings_match_an_independent_binary64_boundary_matrix() {
    // Integer arithmetic supplies the oracle: binary64 has 53 significant
    // bits, so any discarded low bits must be zero. No decimal parsing or
    // float formatting from the implementation participates in this check.
    for power in [0, 1, 51, 52, 53, 54, 63, 64, 65, 100, 126] {
        for offset in -3..=3 {
            let Some(integer) = (1_u128 << power).checked_add_signed(offset) else {
                continue;
            };
            let discarded_bits = (128 - integer.leading_zeros()).saturating_sub(53);
            let representable = integer.trailing_zeros() >= discarded_bits;
            let digits = integer.to_string();
            let scientific = if digits.len() == 1 {
                format!("{digits}.000e0")
            } else {
                format!("{}.{}e{}", &digits[..1], &digits[1..], digits.len() - 1)
            };
            let spellings = [
                digits.clone(),
                format!("{digits}.000"),
                format!("{digits}e0"),
                if integer == 0 {
                    "0e-3".into()
                } else {
                    format!("{digits}000e-3")
                },
                if integer == 0 {
                    "0.000e-5".into()
                } else {
                    format!("{digits}00000.000e-5")
                },
                scientific,
            ];
            for sign in ["", "-"] {
                for spelling in &spellings {
                    let token = format!("{sign}{spelling}");
                    let number: serde_json::Number = serde_json::from_str(&token).unwrap();
                    let actual = exact_number_as_f64(&number);
                    assert_eq!(actual.is_some(), representable, "{token}");
                    if let Some(actual) = actual {
                        assert_eq!(actual.abs() as u128, integer, "{token}");
                        if integer != 0 {
                            assert_eq!(actual.is_sign_negative(), sign == "-", "{token}");
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn writes_decodable_typed_avro_with_metadata_and_deterministic_path() {
    let store = Store::default();
    let inspect = store.clone();
    let mut writer = sink(store, 10, 1024);
    writer
        .page(
            2,
            &[json!({"id": 7, "active": true, "_runnel_record_json": "{}"})],
        )
        .unwrap();
    let output = writer.finish().unwrap();
    assert_eq!(
        output.objects[0].path,
        "base/_runnel/staging/pipeline/run/attempt/stream-00002/part-00000.avro"
    );
    let state = inspect.0.lock().unwrap();
    let reader = apache_avro::Reader::new(state.objects[0].1.as_slice()).unwrap();
    assert_eq!(reader.user_metadata().get("runnel.run_id").unwrap(), b"run");
    let values = reader.collect::<Result<Vec<_>, _>>().unwrap();
    assert!(
        matches!(&values[0], AvroValue::Record(fields) if fields.contains(&("id".into(), AvroValue::Long(7))) && fields.contains(&("active".into(), AvroValue::Boolean(true))))
    );
}

#[test]
fn splits_by_record_and_byte_bounds() {
    let store = Store::default();
    let inspect = store.clone();
    let mut writer = sink(store, 2, 1024);
    writer
        .page(
            0,
            &[
                json!({"id": 1, "active": true, "_runnel_record_json": "{}"}),
                json!({"id": 2, "active": true, "_runnel_record_json": "{}"}),
                json!({"id": 3, "active": true, "_runnel_record_json": "{}"}),
            ],
        )
        .unwrap();
    let output = writer.finish().unwrap();
    assert_eq!(
        output
            .objects
            .iter()
            .map(|part| part.records)
            .collect::<Vec<_>>(),
        [2, 1]
    );
    assert_eq!(inspect.0.lock().unwrap().objects.len(), 2);
}

#[test]
fn splits_by_byte_bound() {
    let store = Store::default();
    let inspect = store.clone();
    let mut writer = sink(store, 100, 55);
    writer
        .page(
            0,
            &[
                json!({"id": 1, "active": true, "_runnel_record_json": "{}"}),
                json!({"id": 2, "active": true, "_runnel_record_json": "{}"}),
            ],
        )
        .unwrap();
    let output = writer.finish().unwrap();
    assert_eq!(
        output
            .objects
            .iter()
            .map(|part| part.records)
            .collect::<Vec<_>>(),
        [1, 1]
    );
    assert_eq!(inspect.0.lock().unwrap().objects.len(), 2);
}

#[test]
fn unsupported_configuration_rejects_before_any_object_write() {
    let store = Store::default();
    let inspect = store.clone();
    let limits = BatchLimits {
        records: 1,
        bytes: 1024,
        upload_timeout: Duration::from_secs(1),
    };
    for schema in [
        json!({"type": "string"}),
        json!({"type": "object", "properties": {"id": {"type": "object"}}}),
        json!({"type": "object", "properties": {"not an avro name": {"type": "string"}}}),
    ] {
        assert!(
            AvroRecordSink::new(
                store.clone(),
                "base".into(),
                "pipeline".into(),
                "run".into(),
                "attempt".into(),
                &schema,
                limits,
            )
            .is_err()
        );
    }
    for limits in [
        BatchLimits {
            records: 0,
            bytes: 1024,
            upload_timeout: Duration::from_secs(1),
        },
        BatchLimits {
            records: 1,
            bytes: 0,
            upload_timeout: Duration::from_secs(1),
        },
        BatchLimits {
            records: 1,
            bytes: 1024,
            upload_timeout: Duration::ZERO,
        },
    ] {
        assert!(
            AvroRecordSink::new(
                store.clone(),
                "base".into(),
                "pipeline".into(),
                "run".into(),
                "attempt".into(),
                &schema(),
                limits,
            )
            .is_err()
        );
    }
    assert!(inspect.0.lock().unwrap().objects.is_empty());
}

#[test]
fn failed_finish_leaves_staged_parts_without_complete_output() {
    let store = Store::default();
    store.0.lock().unwrap().fail_at = Some(1);
    let inspect = store.clone();
    let mut writer = sink(store, 1, 1024);
    let error = writer
        .page(
            0,
            &[
                json!({"id": 1, "active": true, "_runnel_record_json": "{}"}),
                json!({"id": 2, "active": true, "_runnel_record_json": "{}"}),
            ],
        )
        .unwrap_err();
    assert_eq!(error, ExecutionError::Sink);
    assert_eq!(inspect.0.lock().unwrap().objects.len(), 1);
}

#[test]
fn a_checkpointing_sink_hands_over_each_streams_objects_once_and_finishes_with_the_rest() {
    use runnel_core::execution::WriteMode;

    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        let destination = DestinationConfig {
            date_partitioning: None,
            compression: runnel_core::execution::Compression::Default,
            reject_empty_overwrite: false,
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
        };
        let limits = BatchLimits {
            records: 2,
            bytes: 4096,
            upload_timeout: Duration::from_secs(1),
        };
        let new = |checkpoints| {
            ConfiguredRecordSink::new(
                Store::default(),
                &destination,
                "pipeline".into(),
                "run".into(),
                "attempt".into(),
                limits,
            )
            .unwrap()
            .with_checkpoints(checkpoints)
            .unwrap()
        };
        let rows = |ids: std::ops::Range<i64>| {
            ids.map(
                |id| json!({"id": id, "active": true, "name": "n", "_runnel_record_json": "{}"}),
            )
            .collect::<Vec<_>>()
        };
        // The default sink keeps its output for the final commit.
        let mut plain = new(false);
        plain.page(0, &rows(0..3)).unwrap();
        assert!(!plain.wants_checkpoints());
        assert_eq!(plain.take_checkpoint_objects(0).unwrap(), None);
        assert_eq!(plain.finish().unwrap().objects.len(), 2);

        let mut sink = new(true);
        assert!(sink.wants_checkpoints());
        sink.page(0, &rows(0..3)).unwrap();
        sink.page(1, &rows(10..11)).unwrap();
        // Stream 0's full part and its buffered record, staged now; stream 1 untouched.
        let taken = sink.take_checkpoint_objects(0).unwrap().unwrap();
        assert_eq!(
            taken
                .iter()
                .map(|object| object.records)
                .collect::<Vec<_>>(),
            [2, 1]
        );
        assert_eq!(sink.take_checkpoint_objects(0).unwrap(), Some(Vec::new()));
        sink.page(0, &rows(3..4)).unwrap();
        let rest = sink.finish().unwrap().objects;
        assert_eq!(
            rest.iter()
                .map(|object| (object.stream_index, object.part, object.records))
                .collect::<Vec<_>>(),
            [(0, 2, 1), (1, 0, 1)]
        );
    }
    // A deduplicated view is merged once per run, so it cannot checkpoint.
    let deduped = DestinationConfig {
        date_partitioning: None,
        compression: runnel_core::execution::Compression::Default,
        reject_empty_overwrite: false,
        bucket: "example".into(),
        prefix: "base".into(),
        format: DestinationFormat::Avro,
        write_mode: runnel_core::execution::WriteMode::AppendDeduped,
        schema: schema(),
        stream_schemas: Default::default(),
        stream_overrides: Default::default(),
        stream_dirs: Default::default(),
        compact_every_runs: 1,
        incremental_merge: false,
    };
    let sink = ConfiguredRecordSink::new(
        Store::default(),
        &deduped,
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        BatchLimits::run_default(),
    )
    .unwrap();
    assert!(sink.with_checkpoints(true).is_err());
}

#[test]
fn pages_accumulate_into_one_part_written_as_they_arrive() {
    use runnel_core::execution::WriteMode;

    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        let store = Store::default();
        let inspect = store.clone();
        let destination = DestinationConfig {
            date_partitioning: None,
            compression: runnel_core::execution::Compression::Default,
            reject_empty_overwrite: false,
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
        };
        let mut sink = ConfiguredRecordSink::new(
            store,
            &destination,
            "pipeline".into(),
            "run".into(),
            "attempt".into(),
            BatchLimits {
                records: 1000,
                bytes: 1024 * 1024,
                upload_timeout: Duration::from_secs(1),
            },
        )
        .unwrap();
        let rows = (0..900)
            .map(|id| json!({"id": id, "active": id % 2 == 0, "name": format!("n{id}"), "_runnel_record_json": "{}"}))
            .collect::<Vec<_>>();
        for page in rows.chunks(300) {
            sink.page(0, page).unwrap();
        }
        // Nothing is uploaded until the part is full or the run finishes.
        assert!(inspect.0.lock().unwrap().objects.is_empty());
        let objects = sink.finish().unwrap().objects;
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].records, 900);
        let stored = inspect.0.lock().unwrap();
        let bytes = &stored.objects[0].1;
        let decoded = match format {
            DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Avro => decode_avro_records(bytes, bytes.len(), 900).unwrap(),
            DestinationFormat::Parquet => decode_parquet_records(bytes, bytes.len(), 900).unwrap(),
        };
        assert_eq!(
            decoded
                .iter()
                .map(|record| record["id"].as_i64().unwrap())
                .collect::<Vec<_>>(),
            (0..900).collect::<Vec<_>>()
        );
    }
}

#[test]
fn every_part_is_a_whole_file_with_its_own_header_and_metadata() {
    use runnel_core::execution::WriteMode;

    // Avro parts cut mid-page, and a Parquet part of several row groups.
    for (format, records, rows) in [
        (DestinationFormat::Avro, 250, 1000),
        (DestinationFormat::Parquet, 70_000, 70_000),
    ] {
        let store = Store::default();
        let inspect = store.clone();
        let destination = DestinationConfig {
            date_partitioning: None,
            compression: runnel_core::execution::Compression::Default,
            reject_empty_overwrite: false,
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
        };
        let mut sink = ConfiguredRecordSink::new(
            store,
            &destination,
            "pipeline".into(),
            "run".into(),
            "attempt".into(),
            BatchLimits {
                records,
                bytes: 64 * 1024 * 1024,
                upload_timeout: Duration::from_secs(1),
            },
        )
        .unwrap();
        let all = (0..rows)
            .map(|id| json!({"id": id, "active": true, "name": "n", "_runnel_record_json": "{}"}))
            .collect::<Vec<_>>();
        for page in all.chunks(300) {
            sink.page(0, page).unwrap();
        }
        let objects = sink.finish().unwrap().objects;
        assert_eq!(objects.len(), rows / records);
        let stored = inspect.0.lock().unwrap();
        let mut ids = Vec::new();
        for (_, bytes) in &stored.objects {
            match format {
                DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Avro => {
                    let reader = apache_avro::Reader::new(bytes.as_slice()).unwrap();
                    assert_eq!(
                        reader
                            .user_metadata()
                            .get("runnel.run_id")
                            .map(Vec::as_slice),
                        Some(b"run".as_slice())
                    );
                }
                DestinationFormat::Parquet => {
                    let reader =
                        ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes.clone()))
                            .unwrap();
                    assert!(reader.metadata().num_row_groups() > 1);
                    assert!(
                        reader
                            .metadata()
                            .file_metadata()
                            .key_value_metadata()
                            .unwrap()
                            .iter()
                            .any(|entry| entry.key == "runnel.run_id")
                    );
                }
            }
            let decoded = match format {
                DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Avro => decode_avro_records(bytes, bytes.len(), rows).unwrap(),
                DestinationFormat::Parquet => {
                    decode_parquet_records(bytes, bytes.len(), rows).unwrap()
                }
            };
            ids.extend(decoded.iter().map(|record| record["id"].as_i64().unwrap()));
        }
        assert_eq!(ids, (0..rows as i64).collect::<Vec<_>>());
    }
}

fn iceberg_test_destination(
    stream_schemas: &[(usize, Value)],
    write_mode: runnel_core::execution::WriteMode,
) -> DestinationConfig {
    DestinationConfig {
        date_partitioning: None,
        compression: runnel_core::execution::Compression::Default,
        reject_empty_overwrite: false,
        bucket: "example-bucket".into(),
        prefix: "base".into(),
        format: DestinationFormat::Parquet,
        write_mode,
        schema: json!({
            "type":"object",
            "required":["id"],
            "properties":{"id":{"type":"integer"},"name":{"type":"string"}}
        }),
        stream_schemas: stream_schemas.iter().cloned().collect(),
        stream_overrides: Default::default(),
        stream_dirs: Default::default(),
        compact_every_runs: 1,
        incremental_merge: false,
    }
}

fn iceberg_test_limits() -> BatchLimits {
    BatchLimits {
        records: 1000,
        bytes: 64 * 1024 * 1024,
        upload_timeout: Duration::from_secs(1),
    }
}

/// The `(name, field ID)` pairs of a stored Parquet object's schema, in column order.
fn parquet_field_ids(bytes: &[u8]) -> Vec<(String, i64)> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(bytes)).unwrap();
    reader
        .schema()
        .fields()
        .iter()
        .map(|field| {
            (
                field.name().clone(),
                field.metadata()["PARQUET:field_id"].parse().unwrap(),
            )
        })
        .collect()
}

/// The stored objects of a stream directory, as `(path, bytes)`.
fn stored_under(store: &Store, directory: &str) -> Vec<(String, Vec<u8>)> {
    store
        .0
        .lock()
        .unwrap()
        .objects
        .iter()
        .filter(|(path, _)| path.contains(directory) && path.ends_with(".parquet"))
        .cloned()
        .collect()
}

/// Pin the one-stream Iceberg output after the Parquet 59 writer upgrade.
#[test]
fn iceberg_single_stream_parquet_output_is_byte_identical() {
    use sha2::{Digest, Sha256};
    let store = Store::default();
    let mut table = IcebergFieldIds::from_metadata(&json!({
        "current-schema-id": 0,
        "last-column-id": 9,
        "schemas": [{"schema-id": 0, "fields": [
            {"id": 4, "name": "name"}, {"id": 9, "name": "id"}
        ]}]
    }));
    table.assign("_runnel_record_json");
    let mut sink = ConfiguredRecordSink::new(
        store.clone(),
        &iceberg_test_destination(
            &[(
                0,
                json!({"type":"object","properties":{"id":{"type":"integer"},"extra":{"type":"string"}}}),
            )],
            runnel_core::execution::WriteMode::Overwrite,
        ),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        iceberg_test_limits(),
    )
    .unwrap()
    .with_iceberg_field_ids(Some(table))
    .unwrap();
    sink.page(
        0,
        &[
            json!({"id": 1, "extra": "a", "_runnel_record_json": "{}"}),
            json!({"id": 2, "extra": "b", "_runnel_record_json": "{}"}),
        ],
    )
    .unwrap();
    sink.finish().unwrap();
    let objects = stored_under(&store, "stream-00000");
    assert_eq!(objects.len(), 1);
    let bytes = &objects[0].1;
    assert_eq!(
        parquet_field_ids(bytes),
        vec![
            ("extra".into(), 10),
            ("id".into(), 9),
            ("_runnel_record_json".into(), 1_000_000_005)
        ]
    );
    assert_eq!(
        decode_parquet_records(bytes, bytes.len(), 10).unwrap(),
        vec![
            json!({"id": 1, "extra": "a", "_runnel_record_json": "{}"}),
            json!({"id": 2, "extra": "b", "_runnel_record_json": "{}"}),
        ]
    );
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(bytes)).unwrap();
    for column in reader.metadata().row_group(0).columns() {
        assert!(matches!(
            column.compression(),
            parquet::basic::Compression::ZSTD(_)
        ));
        if column.column_descr().name() == "_runnel_record_json" {
            assert!(column.dictionary_page_offset().is_none());
        }
    }
    let digest = Sha256::digest(&objects[0].1);
    assert_eq!(
        hex::encode(digest),
        "c170333951a5354df6b004a7be42e4887e1b2b1b5c267f72c079036195365689",
        "the one-stream Iceberg Parquet bytes moved"
    );
}

/// A runnel-view row keeps the origin's columns, `_runnel_record_json` included. The data file the sink writes
/// for it must hold exactly the columns the table declares, under the same field IDs: the table is
/// created from `iceberg_schema_with_ids` over the same destination schema the sink writes.
#[test]
fn a_view_row_with_runnel_record_json_writes_exactly_the_declared_table_columns() {
    let store = Store::default();
    let stream = json!({
        "type": "object",
        "required": ["name", "url", "_runnel_raw_id", "_runnel_extracted_at", "_runnel_metadata_json"],
        "properties": {
            "name": {"type": "string"},
            "url": {"type": "string", "format": "uri"},
            "_runnel_raw_id": {"type": "string"},
            "_runnel_generation_id": {"type": "integer"},
            "_runnel_extracted_at": {"type": "string", "format": "date-time"},
            "_runnel_metadata_json": {"type": "string"}
        }
    });
    let declared =
        crate::iceberg::iceberg_schema_with_ids(&stream, &mut IcebergFieldIds::default()).unwrap();
    let declared: Vec<(String, i64)> = declared["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|field| {
            (
                field["name"].as_str().unwrap().to_owned(),
                field["id"].as_i64().unwrap(),
            )
        })
        .collect();
    let mut sink = ConfiguredRecordSink::new(
        store.clone(),
        &iceberg_test_destination(&[(0, stream)], runnel_core::execution::WriteMode::Append),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        iceberg_test_limits(),
    )
    .unwrap()
    .with_iceberg_field_ids(Some(IcebergFieldIds::default()))
    .unwrap();
    sink.page(
        0,
        &[json!({
            "name": "bulbasaur",
            "url": "https://pokeapi.co/api/v2/pokemon/1/",
            "_runnel_raw_id": "origin-raw-1",
            "_runnel_generation_id": 7,
            "_runnel_extracted_at": "2026-11-17T00:00:00Z",
            "_runnel_metadata_json": "{}",
            "_runnel_record_json": "{\"id\":1,\"weight\":69}"
        })],
    )
    .unwrap();
    sink.finish().unwrap();
    let objects = stored_under(&store, "stream-00000");
    assert_eq!(objects.len(), 1);
    assert_eq!(parquet_field_ids(&objects[0].1), declared);
}

/// `runnel-view` end to end inside the formats crate. An origin with the runnel profile writes its committed
/// Parquet, carrying `_runnel_record_json`. The view decodes that object with the origin's identity, as runnel-view
/// does, and the rows go through an Iceberg sink whose table declares the view's schema. The data file must hold
/// exactly the declared columns, under the declared IDs, and the origin's `_runnel_record_json` text must arrive unchanged.
#[test]
fn a_runnel_view_of_a_runnel_origin_keeps_runnel_record_json_in_the_declared_column() {
    use runnel_core::mapping::Mapper;
    let base = json!({
        "type": "object",
        "required": ["name", "url"],
        "properties": {"name": {"type": "string"}, "url": {"type": "string"}}
    });
    let origin = Mapper::compile_with_metadata(&base, "parquet").unwrap();
    let mut profiled = base.clone();
    for (name, property) in [
        ("_runnel_raw_id", json!({"type": "string"})),
        ("_runnel_generation_id", json!({"type": "integer"})),
        (
            "_runnel_extracted_at",
            json!({"type": "string", "format": "date-time"}),
        ),
        (
            "_runnel_loaded_at",
            json!({"type": "string", "format": "date-time"}),
        ),
        ("_runnel_metadata_json", json!({"type": "string"})),
    ] {
        profiled["properties"][name] = property;
    }
    profiled["required"] = json!([
        "name",
        "url",
        "_runnel_raw_id",
        "_runnel_extracted_at",
        "_runnel_loaded_at",
        "_runnel_metadata_json"
    ]);
    // The origin's committed object: the rows its mapper produced, one of them with an unmapped field.
    let origin_bytes = crate::iceberg::encode_iceberg_parquet(
        &profiled,
        &[json!({
            "name": "bulbasaur",
            "url": "https://pokeapi.co/api/v2/pokemon/1/",
            "_runnel_raw_id": "origin-1",
            "_runnel_generation_id": 3,
            "_runnel_extracted_at": "2026-11-17T00:00:00Z",
            "_runnel_loaded_at": "2026-11-17T00:00:00Z",
            "_runnel_metadata_json": "{}",
            "_runnel_record_json": "{\"weight\":69}"
        })],
    )
    .unwrap();
    let decoded = crate::decode_committed_records(
        DestinationFormat::Parquet,
        &origin_bytes,
        origin.identity_document(),
        &origin.identity(),
        1 << 20,
        1000,
        1 << 30,
    )
    .unwrap();
    assert_eq!(decoded[0]["_runnel_record_json"], "{\"weight\":69}");
    // The view's Iceberg sink writes the decoded rows; the table declares the same schema under the same IDs.
    let declared: Vec<(String, i64)> =
        crate::iceberg::iceberg_schema_with_ids(&profiled, &mut IcebergFieldIds::default())
            .unwrap()["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|field| {
                (
                    field["name"].as_str().unwrap().to_owned(),
                    field["id"].as_i64().unwrap(),
                )
            })
            .collect();
    let store = Store::default();
    let mut sink = ConfiguredRecordSink::new(
        store.clone(),
        &iceberg_test_destination(&[(0, profiled)], runnel_core::execution::WriteMode::Append),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        iceberg_test_limits(),
    )
    .unwrap()
    .with_iceberg_field_ids(Some(IcebergFieldIds::default()))
    .unwrap();
    sink.page(0, &decoded).unwrap();
    sink.finish().unwrap();
    let objects = stored_under(&store, "stream-00000");
    assert_eq!(objects.len(), 1);
    assert_eq!(parquet_field_ids(&objects[0].1), declared);
    use arrow_array::Array;
    let batch = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(&objects[0].1))
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let payload = batch
        .column_by_name("_runnel_record_json")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    assert_eq!(payload.value(0), "{\"weight\":69}");
}

mod iceberg_per_stream {
    use super::*;

    fn table(fields: &[(&str, i64)], last: i64) -> IcebergFieldIds {
        let fields: Vec<Value> = fields
            .iter()
            .map(|(name, id)| json!({"id": id, "name": name}))
            .collect();
        IcebergFieldIds::from_metadata(&json!({
            "current-schema-id": 0,
            "last-column-id": last,
            "schemas": [{"schema-id": 0, "fields": fields}]
        }))
    }

    fn two_streams(store: &Store) -> ConfiguredRecordSink<Store> {
        ConfiguredRecordSink::new_for_selection(
            store.clone(),
            &iceberg_test_destination(
                &[
                    (
                        0,
                        json!({"type":"object","properties":{"id":{"type":"integer"},"name":{"type":"string"}}}),
                    ),
                    (
                        1,
                        json!({"type":"object","properties":{"code":{"type":"string"},"id":{"type":"integer"},"label":{"type":"string"}}}),
                    ),
                ],
                runnel_core::execution::WriteMode::Overwrite,
            ),
            "pipeline".into(),
            "run".into(),
            "attempt".into(),
            iceberg_test_limits(),
            &[0, 1],
        )
        .unwrap()
    }

    #[test]
    fn parquet_sink_applies_field_ids_per_stream() {
        let store = Store::default();
        let mut sink = two_streams(&store)
            .with_iceberg_field_ids_by_stream(BTreeMap::from([
                (0, table(&[("id", 5), ("name", 6)], 6)),
                (1, table(&[("id", 2), ("label", 8)], 8)),
            ]))
            .unwrap();
        sink.page(
            0,
            &[json!({"id": 1, "name": "a", "_runnel_record_json": "{}"})],
        )
        .unwrap();
        sink.page(
            1,
            &[json!({"id": 2, "code": "c", "label": "l", "_runnel_record_json": "{}"})],
        )
        .unwrap();
        sink.finish().unwrap();

        let first = stored_under(&store, "stream-00000");
        let second = stored_under(&store, "stream-00001");
        assert_eq!((first.len(), second.len()), (1, 1));
        let named = |ids: &[(&str, i64)]| {
            ids.iter()
                .map(|(column, id)| ((*column).to_owned(), *id))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            parquet_field_ids(&first[0].1),
            named(&[
                ("id", 5),
                ("name", 6),
                ("_runnel_record_json", 1_000_000_005)
            ])
        );
        assert_eq!(
            parquet_field_ids(&second[0].1),
            named(&[
                ("code", 9),
                ("id", 2),
                ("label", 8),
                ("_runnel_record_json", 1_000_000_005)
            ])
        );
    }

    #[test]
    fn a_stream_the_run_does_not_select_cannot_take_field_ids() {
        let store = Store::default();
        assert!(
            two_streams(&store)
                .with_iceberg_field_ids_by_stream(BTreeMap::from([(7, IcebergFieldIds::default())]))
                .is_err()
        );
    }

    #[test]
    fn a_stream_without_a_schema_of_its_own_keeps_the_default_columns_of_the_others() {
        // Stream 1 has no schema of its own: it takes its own copy of the default columns, so
        // stream 0's IDs do not reach it, and the default stays without IDs for a stream left out.
        let store = Store::default();
        let mut sink = ConfiguredRecordSink::new_for_selection(
            store.clone(),
            &iceberg_test_destination(&[], runnel_core::execution::WriteMode::Overwrite),
            "pipeline".into(),
            "run".into(),
            "attempt".into(),
            iceberg_test_limits(),
            &[0, 1],
        )
        .unwrap()
        .with_iceberg_field_ids_by_stream(BTreeMap::from([
            (0, table(&[("name", 3)], 3)),
            (1, table(&[("id", 3)], 3)),
        ]))
        .unwrap();
        sink.page(
            0,
            &[json!({"id": 1, "name": "a", "_runnel_record_json": "{}"})],
        )
        .unwrap();
        sink.page(
            1,
            &[json!({"id": 2, "name": "b", "_runnel_record_json": "{}"})],
        )
        .unwrap();
        sink.finish().unwrap();
        let first = stored_under(&store, "stream-00000");
        let second = stored_under(&store, "stream-00001");
        assert_eq!(
            parquet_field_ids(&first[0].1),
            [
                ("id".to_owned(), 4),
                ("name".to_owned(), 3),
                ("_runnel_record_json".to_owned(), 1_000_000_005)
            ]
        );
        assert_eq!(
            parquet_field_ids(&second[0].1),
            [
                ("id".to_owned(), 3),
                ("name".to_owned(), 4),
                ("_runnel_record_json".to_owned(), 1_000_000_005)
            ]
        );
    }
}

#[test]
fn empty_parquet_has_exact_output_schema_zero_rows_and_is_readable() {
    use runnel_core::mapping::Mapper;
    let declared = json!({
        "type": "object",
        "required": ["id"],
        "properties": {
            "id": {"type": "integer"},
            "name": {"type": "string"}
        }
    });
    let mapper = Mapper::compile_with_metadata(&declared, "parquet").unwrap();
    let bytes = crate::encode_empty_parquet(
        mapper.format_schema(),
        runnel_core::execution::Compression::Default,
        "empty-conn",
        0,
    )
    .unwrap();
    let again = crate::encode_empty_parquet(
        mapper.format_schema(),
        runnel_core::execution::Compression::Default,
        "empty-conn",
        0,
    )
    .unwrap();
    assert_eq!(bytes, again, "zero-row Parquet encoding is deterministic");
    assert_eq!(crate::parquet_rows(&bytes).unwrap(), 0);
    assert!(
        crate::decode_parquet_records(&bytes, 1 << 20, 1000)
            .unwrap()
            .is_empty()
    );
    assert!(
        crate::decode_committed_records(
            DestinationFormat::Parquet,
            &bytes,
            mapper.identity_document(),
            &mapper.identity(),
            1 << 20,
            1000,
            1 << 30,
        )
        .unwrap()
        .is_empty()
    );
    assert!(
        crate::string_column_values("part-00000000.parquet", &bytes, "_runnel_file_path")
            .unwrap()
            .is_empty()
    );
    let (merged, merged_rows) =
        crate::concatenate_parquet(&[bytes.clone(), bytes.clone()]).unwrap();
    assert_eq!(merged_rows, 0);
    assert_eq!(crate::parquet_rows(&merged).unwrap(), 0);
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(&bytes)).unwrap();
    let names: Vec<&str> = builder
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    assert_eq!(
        names,
        [
            "_runnel_extracted_at",
            "_runnel_generation_id",
            "_runnel_loaded_at",
            "_runnel_metadata_json",
            "_runnel_raw_id",
            "id",
            "name",
            "_runnel_record_json"
        ]
    );
}

#[test]
fn dedup_modes_reject_records_without_a_primary_key_before_buffering_them() {
    for write_mode in [
        runnel_core::execution::WriteMode::AppendDeduped,
        runnel_core::execution::WriteMode::OverwriteDeduped,
    ] {
        let mut destination = DestinationConfig {
            date_partitioning: None,
            compression: runnel_core::execution::Compression::Default,
            reject_empty_overwrite: false,
            bucket: "bucket".into(),
            prefix: "prefix/".into(),
            format: DestinationFormat::Parquet,
            write_mode,
            schema: json!({"type": "object", "properties": {"id": {"type": "integer"}}}),
            stream_schemas: BTreeMap::new(),
            stream_overrides: BTreeMap::new(),
            stream_dirs: BTreeMap::new(),
            compact_every_runs: 1,
            incremental_merge: false,
        };
        destination.stream_schemas.insert(
            0,
            json!({"type": "object", "properties": {"id": {"type": "integer"}}}),
        );
        for bad in [
            json!({"name": "missing"}),
            json!({"id": null, "name": "null"}),
        ] {
            let store = Store::default();
            let mut primary_keys = BTreeMap::new();
            primary_keys.insert(0usize, vec![vec!["id".to_owned()]]);
            let mut sink = ConfiguredRecordSink::new_for_selection(
                store.clone(),
                &destination,
                "conn".into(),
                "run".into(),
                "attempt".into(),
                BatchLimits {
                    records: 100,
                    bytes: 1024 * 1024,
                    upload_timeout: Duration::from_secs(1),
                },
                &[0],
            )
            .unwrap()
            .with_primary_keys(primary_keys);
            let err = sink
                .page(0, &[json!({"id": 1, "name": "ok"}), bad])
                .unwrap_err();
            match err {
                ExecutionError::Mapping(mapping) => {
                    assert_eq!(mapping.code(), runnel_core::dedup::PRIMARY_KEY_MISSING_CODE);
                    assert_eq!(mapping.stream_index(), 0);
                    assert_eq!(mapping.record_index(), 1);
                    assert_eq!(mapping.path(), "/id");
                }
                other => panic!("expected Mapping error, got {other:?}"),
            }
            assert!(store.0.lock().unwrap().objects.is_empty());
            assert_eq!(sink.destination_buffer_metrics().buffered_bytes, 0);
        }
    }
}

#[test]
fn a_present_cursor_that_does_not_parse_fails_the_ranking() {
    use runnel_core::dedup::{CursorColumn, CursorType, WinnerRank};
    use runnel_core::execution::ExecutionError;
    let cursor = CursorColumn {
        field: "date".to_owned(),
        kind: CursorType::Date,
    };
    // A present value that does not parse fails the ranking, so a deduplicating run fails closed
    // before it publishes anything.
    assert_eq!(
        WinnerRank::of(
            &json!({"id": 1, "date": "not-a-date"}),
            Some(&cursor),
            true,
            0
        )
        .err(),
        Some(ExecutionError::Response)
    );
    assert!(
        WinnerRank::of(
            &json!({"id": 1, "date": "2026-01-03"}),
            Some(&cursor),
            true,
            0
        )
        .is_ok()
    );
    // A null or missing cursor ranks below every present value; it is not a parse failure.
    assert!(WinnerRank::of(&json!({"id": 1}), Some(&cursor), true, 0).is_ok());
}
