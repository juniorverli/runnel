//! Golden pins for the Avro, Parquet, CSV, ORC and JSON Lines part sinks, through the public API only: the staged
//! objects of one fixed scenario, their stored bytes, their decoded records, the Avro header and
//! the buffer metrics. The literals were recorded before the sinks shared one generic core.
use runnel_core::execution::{ExecutionError, ObjectPort, RecordSink};
use runnel_formats::{
    AvroRecordSink, BatchLimits, CompleteOutput, CsvRecordSink, JsonlRecordSink, OrcRecordSink,
    ParquetRecordSink, decode_avro_records, decode_csv_records, decode_jsonl_records,
    decode_orc_records, decode_parquet_records,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

/// The writer schema an Avro part's header carries, as the file stores it.
const AVRO_WRITER_SCHEMA: &str = r#"{"type":"record","name":"runnel_record","fields":[{"name":"active","type":"boolean"},{"name":"id","type":"long"},{"name":"name","type":"string"},{"name":"stamp","type":["null",{"type":"long","logicalType":"timestamp-micros"}],"default":null},{"name":"_runnel_record_json","type":"string"}]}"#;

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

struct Run {
    output: CompleteOutput,
    stored: Vec<(String, Vec<u8>)>,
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

fn avro_run() -> Run {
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
    let output = sink.finish().unwrap();
    let stored = inspect.0.lock().unwrap().clone();
    Run { output, stored }
}

fn parquet_run() -> Run {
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
    let output = sink.finish().unwrap();
    let stored = inspect.0.lock().unwrap().clone();
    Run { output, stored }
}

/// The container header's metadata map as the file stores it (all values here are UTF-8).
fn avro_header(bytes: &[u8]) -> BTreeMap<String, String> {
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
    fn read_string(bytes: &[u8], at: &mut usize) -> String {
        let length = usize::try_from(read_long(bytes, at)).unwrap();
        let text = String::from_utf8(bytes[*at..*at + length].to_vec()).unwrap();
        *at += length;
        text
    }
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
            let key = read_string(bytes, &mut at);
            let value = read_string(bytes, &mut at);
            map.insert(key, value);
        }
    }
    map
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Path, stream index, part, records and generation of each staged object, in staging order.
fn layout(output: &CompleteOutput) -> Vec<(String, usize, usize, usize, u64)> {
    output
        .objects
        .iter()
        .map(|object| {
            (
                object.path.clone(),
                object.stream_index,
                object.part,
                object.records,
                object.generation,
            )
        })
        .collect()
}

fn expected_layout(extension: &str) -> Vec<(String, usize, usize, usize, u64)> {
    vec![
        (
            format!(
                "base/_runnel/staging/pipeline/run/attempt/stream-00000/part-00000.{extension}"
            ),
            0,
            0,
            2,
            1,
        ),
        (
            format!(
                "base/_runnel/staging/pipeline/run/attempt/stream-00000/part-00001.{extension}"
            ),
            0,
            1,
            2,
            2,
        ),
        (
            format!(
                "base/_runnel/staging/pipeline/run/attempt/stream-00002/part-00000.{extension}"
            ),
            2,
            0,
            1,
            3,
        ),
    ]
}

/// The records each staged object decodes to, in staging order; both formats decode to these.
fn expected_records() -> Vec<Vec<Value>> {
    vec![
        vec![
            json!({"active": true, "id": 1, "name": "Ada", "_runnel_record_json": "{\"extra\":1}", "stamp": "2024-01-02T03:04:05Z"}),
            json!({"active": false, "id": 2, "name": "Grace", "_runnel_record_json": "{}", "stamp": null}),
        ],
        vec![
            json!({"active": true, "id": 3, "name": "Linus", "_runnel_record_json": "{\"n\":3}", "stamp": "2024-02-03T04:05:06Z"}),
            json!({"active": true, "id": 4, "name": "Ken", "_runnel_record_json": "{}", "stamp": null}),
        ],
        vec![
            json!({"active": false, "id": 10, "name": "Edsger", "_runnel_record_json": "{\"x\":true}", "stamp": "2024-03-04T05:06:07Z"}),
        ],
    ]
}

#[test]
fn avro_sink_output_is_pinned() {
    let run = avro_run();
    assert_eq!(layout(&run.output), expected_layout("avro"));
    assert_eq!(
        run.output
            .objects
            .iter()
            .map(|object| object.bytes)
            .collect::<Vec<_>>(),
        [534, 554, 524]
    );
    // The peak estimate moved from 1876 to 1884 with the parts, which are 2 bytes longer each in
    // contract version 3 (the longer payload column name); the three values are compared together.
    assert_eq!(
        (
            run.output.buffer_metrics.peak_buffered_bytes,
            run.output.buffer_metrics.buffered_bytes,
            run.output.buffer_metrics.limit_bytes,
        ),
        (1884, 0, 64 * 1024 * 1024)
    );
    let expected = expected_records();
    assert_eq!(run.stored.len(), expected.len());
    for ((object, (path, stored)), records) in
        run.output.objects.iter().zip(&run.stored).zip(expected)
    {
        assert_eq!(&object.path, path);
        assert_eq!(object.bytes, stored.len());
        assert_eq!(
            decode_avro_records(stored, stored.len(), 10).unwrap(),
            records
        );
        let header = avro_header(stored);
        assert_eq!(header["avro.codec"], "snappy");
        assert_eq!(header["avro.schema"], AVRO_WRITER_SCHEMA);
        assert_eq!(header["runnel.pipeline_id"], "pipeline");
        assert_eq!(header["runnel.run_id"], "run");
        assert_eq!(header["runnel.attempt_id"], "attempt");
        assert_eq!(
            header["runnel.stream_index"],
            object.stream_index.to_string()
        );
    }
    // The header's metadata map is in hash order and its sync marker is random, so the
    // whole-file hash is not stable. The length is: five runs give the same lengths.
    for _ in 0..5 {
        let lengths = avro_run()
            .stored
            .iter()
            .map(|(_, bytes)| bytes.len())
            .collect::<Vec<_>>();
        assert_eq!(lengths, [534, 554, 524]);
    }
}

#[test]
fn parquet_sink_output_is_pinned_and_deterministic() {
    let run = parquet_run();
    assert_eq!(layout(&run.output), expected_layout("parquet"));
    assert_eq!(
        run.output
            .objects
            .iter()
            .map(|object| object.bytes)
            .collect::<Vec<_>>(),
        [1751, 1739, 1746]
    );
    assert_eq!(run.output.buffer_metrics.buffered_bytes, 0);
    assert_eq!(run.output.buffer_metrics.limit_bytes, 64 * 1024 * 1024);
    let expected = expected_records();
    assert_eq!(run.stored.len(), expected.len());
    for ((object, (path, stored)), records) in
        run.output.objects.iter().zip(&run.stored).zip(expected)
    {
        assert_eq!(&object.path, path);
        assert_eq!(sha256_hex(stored), object.sha256);
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            bytes::Bytes::copy_from_slice(stored),
        )
        .unwrap();
        use arrow_schema::{DataType, Field, Schema, TimeUnit};
        let expected_schema = Schema::new(vec![
            Field::new("active", DataType::Boolean, false),
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new(
                "stamp",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            Field::new("_runnel_record_json", DataType::Utf8, false),
        ]);
        assert_eq!(reader.schema().fields(), expected_schema.fields());
        let group = reader.metadata().row_group(0);
        for column in group.columns() {
            assert!(matches!(
                column.compression(),
                parquet::basic::Compression::ZSTD(_)
            ));
            if column.column_descr().name() == "_runnel_record_json" {
                assert!(column.dictionary_page_offset().is_none());
            }
        }
        assert_eq!(
            decode_parquet_records(stored, stored.len(), 10).unwrap(),
            records
        );
    }
    assert_eq!(
        run.output
            .objects
            .iter()
            .map(|object| object.sha256.as_str())
            .collect::<Vec<_>>(),
        [
            "f1aae1af2340e29529935bb0b84fabc5418191dd085fe8779c53ff3dc5f76f85",
            "36e0d613b024927161d7fcf1d5f1c64827137a06d1a5dc0ca09ac631e3990896",
            "d2d4df46ccf1f6ab723727300f21c2cc8703477aec39b04fdef71a5024490b5f",
        ]
    );
    // The peak is an estimate of the memory the writers retain: the output buffers and the
    // writers' own allocations. Those include the hash tables of the dictionary encoders, whose
    // control bytes are sized by the CPU's SIMD group width (16 on x86_64 with SSE2, 8 on aarch64),
    // so the value differs by a few bytes per table between platforms and is not pinned. What holds
    // everywhere is that the estimate covers at least the largest object the writers produced, stays
    // under the buffer limit, and is the same for the same input on the same platform.
    let peak = run.output.buffer_metrics.peak_buffered_bytes;
    let largest = run
        .output
        .objects
        .iter()
        .map(|object| object.bytes)
        .max()
        .unwrap();
    assert!(
        peak >= largest,
        "the estimate {peak} is below the largest object {largest}"
    );
    assert!(peak < run.output.buffer_metrics.limit_bytes);
    let again = parquet_run();
    assert_eq!(again.output.buffer_metrics.peak_buffered_bytes, peak);
    assert_eq!(again.stored, run.stored);
}

fn csv_run() -> Run {
    let store = MemoryStore::default();
    let inspect = store.clone();
    let mut sink = CsvRecordSink::new(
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
    let output = sink.finish().unwrap();
    let stored = inspect.0.lock().unwrap().clone();
    Run { output, stored }
}

fn orc_run() -> Run {
    let store = MemoryStore::default();
    let inspect = store.clone();
    let mut sink = OrcRecordSink::new(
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
    let output = sink.finish().unwrap();
    let stored = inspect.0.lock().unwrap().clone();
    Run { output, stored }
}

fn jsonl_run() -> Run {
    let store = MemoryStore::default();
    let inspect = store.clone();
    let mut sink = JsonlRecordSink::new(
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
    let output = sink.finish().unwrap();
    let stored = inspect.0.lock().unwrap().clone();
    Run { output, stored }
}

/// The stored size and SHA-256 of each CSV object of the scenario, in staging order.
const CSV_BYTES: [usize; 3] = [110, 105, 95];
const CSV_SHA256: [&str; 3] = [
    "e28b072db496014628544e56dc37fd2c439722d06405257ad26d492cdf264489",
    "c96e49a0e64e656585e03a7f98546e6e80710146730f4c3ed02166f89c93e84a",
    "0b0948ba1d01bdead193e00ae05d35a104ee57dcf1b7914010722af02edf78f5",
];

/// The stored size and SHA-256 of each ORC object of the scenario, in staging order.
const ORC_BYTES: [usize; 3] = [287, 283, 269];
const ORC_SHA256: [&str; 3] = [
    "94c883e27f3747d14334bd3d1d0cfcddbda3ae5c4a3193c1cf52a6a750f2af5c",
    "df5c0d704891d83f66a14a76af7d29142f8bcd59ff521211f63947289d9f35a8",
    "86bcd174fec9987b49c1f74c875c67c86aa131c21cc4f86df16244ba7ccea794",
];

#[test]
fn csv_sink_output_is_pinned_and_reads_back_as_the_parquet_decode_gives_it() {
    let run = csv_run();
    assert_eq!(layout(&run.output), expected_layout("csv"));
    let expected = expected_records();
    assert_eq!(run.stored.len(), expected.len());
    let bytes: Vec<usize> = run
        .output
        .objects
        .iter()
        .map(|object| object.bytes)
        .collect();
    assert_eq!(bytes, CSV_BYTES, "the CSV object lengths");
    let digests: Vec<String> = run
        .stored
        .iter()
        .map(|(_, stored)| sha256_hex(stored))
        .collect();
    assert_eq!(digests, CSV_SHA256, "the CSV object digests");
    for (index, ((object, (path, stored)), records)) in run
        .output
        .objects
        .iter()
        .zip(&run.stored)
        .zip(expected)
        .enumerate()
    {
        assert_eq!(&object.path, path);
        assert_eq!(object.bytes, CSV_BYTES[index], "{path}");
        assert_eq!(sha256_hex(stored), CSV_SHA256[index], "{path}");
        assert_eq!(object.sha256, CSV_SHA256[index], "{path}");
        // The header names the declared columns in byte order, then the payload column.
        let text = std::str::from_utf8(stored).unwrap();
        assert!(
            text.starts_with("active,id,name,stamp,_runnel_record_json\r\n"),
            "{text:?}"
        );
        assert_eq!(
            decode_csv_records(stored, &schema(), stored.len(), 10).unwrap(),
            records
        );
    }
    assert_eq!(
        csv_run().stored,
        run.stored,
        "the same input gives the same bytes"
    );
}

#[test]
fn orc_sink_output_is_pinned_and_reads_back_as_the_parquet_decode_gives_it() {
    let run = orc_run();
    assert_eq!(layout(&run.output), expected_layout("orc"));
    let expected = expected_records();
    assert_eq!(run.stored.len(), expected.len());
    let bytes: Vec<usize> = run
        .output
        .objects
        .iter()
        .map(|object| object.bytes)
        .collect();
    assert_eq!(bytes, ORC_BYTES, "the ORC object lengths");
    let digests: Vec<String> = run
        .stored
        .iter()
        .map(|(_, stored)| sha256_hex(stored))
        .collect();
    assert_eq!(digests, ORC_SHA256, "the ORC object digests");
    for (index, ((object, (path, stored)), records)) in run
        .output
        .objects
        .iter()
        .zip(&run.stored)
        .zip(expected)
        .enumerate()
    {
        assert_eq!(&object.path, path);
        assert_eq!(object.bytes, ORC_BYTES[index], "{path}");
        assert_eq!(sha256_hex(stored), ORC_SHA256[index], "{path}");
        assert_eq!(object.sha256, ORC_SHA256[index], "{path}");
        assert_eq!(
            decode_orc_records(stored, &schema(), stored.len(), 10).unwrap(),
            records
        );
    }
    assert_eq!(
        orc_run().stored,
        run.stored,
        "the same input gives the same bytes"
    );
}

/// The stored size and SHA-256 of each JSON Lines object of the scenario, in staging order.
const JSONL_BYTES: [usize; 3] = [184, 179, 109];
const JSONL_SHA256: [&str; 3] = [
    "2fd04a776afd4c92683fa53cf0373df54ecad464a04c6ae9d6e21573d7ef7e3a",
    "656187de30a3f73f10c81e959c1be25ba23f461c90605e5608f948087641c06e",
    "e1cb620013cbb39017bbc00ec6cabd16506c99fe0d1f47bb998c25e3789d71d5",
];

/// The text of each JSON Lines object: one object per line, the declared columns in byte order, then
/// the payload column as a string, every line ended by a line feed alone.
const JSONL_TEXT: [&str; 3] = [
    "{\"active\":true,\"id\":1,\"name\":\"Ada\",\"stamp\":\"2024-01-02T03:04:05Z\",\"_runnel_record_json\":\"{\\\"extra\\\":1}\"}\n{\"active\":false,\"id\":2,\"name\":\"Grace\",\"stamp\":null,\"_runnel_record_json\":\"{}\"}\n",
    "{\"active\":true,\"id\":3,\"name\":\"Linus\",\"stamp\":\"2024-02-03T04:05:06Z\",\"_runnel_record_json\":\"{\\\"n\\\":3}\"}\n{\"active\":true,\"id\":4,\"name\":\"Ken\",\"stamp\":null,\"_runnel_record_json\":\"{}\"}\n",
    "{\"active\":false,\"id\":10,\"name\":\"Edsger\",\"stamp\":\"2024-03-04T05:06:07Z\",\"_runnel_record_json\":\"{\\\"x\\\":true}\"}\n",
];

#[test]
fn jsonl_sink_output_is_pinned_and_reads_back_as_the_parquet_decode_gives_it() {
    let run = jsonl_run();
    assert_eq!(layout(&run.output), expected_layout("jsonl"));
    let expected = expected_records();
    assert_eq!(run.stored.len(), expected.len());
    let bytes: Vec<usize> = run
        .output
        .objects
        .iter()
        .map(|object| object.bytes)
        .collect();
    assert_eq!(bytes, JSONL_BYTES, "the JSON Lines object lengths");
    let digests: Vec<String> = run
        .stored
        .iter()
        .map(|(_, stored)| sha256_hex(stored))
        .collect();
    assert_eq!(digests, JSONL_SHA256, "the JSON Lines object digests");
    for (index, ((object, (path, stored)), records)) in run
        .output
        .objects
        .iter()
        .zip(&run.stored)
        .zip(expected)
        .enumerate()
    {
        assert_eq!(&object.path, path);
        assert_eq!(object.bytes, JSONL_BYTES[index], "{path}");
        assert_eq!(sha256_hex(stored), JSONL_SHA256[index], "{path}");
        assert_eq!(object.sha256, JSONL_SHA256[index], "{path}");
        assert_eq!(
            std::str::from_utf8(stored).unwrap(),
            JSONL_TEXT[index],
            "{path}"
        );
        assert_eq!(
            decode_jsonl_records(stored, &schema(), stored.len(), 10).unwrap(),
            records
        );
    }
    assert_eq!(
        jsonl_run().stored,
        run.stored,
        "the same input gives the same bytes"
    );
}
