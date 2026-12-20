use super::*;
use crate::{
    BatchLimits, JsonlRecordSink, ParquetRecordSink, decode_jsonl_records, decode_parquet_records,
};
use runnel_core::execution::{ObjectPort, RecordSink};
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
        bytes: 1 << 20,
        upload_timeout: Duration::from_secs(1),
    }
}

/// The objects a JSON Lines sink writes for `pages`, cut into parts of at most `records_per_part`
/// records.
fn jsonl_objects(schema: &Value, pages: &[Vec<Value>], records_per_part: usize) -> Vec<Vec<u8>> {
    let store = Objects::default();
    let mut sink = JsonlRecordSink::new(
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

fn jsonl_round_trip(schema: &Value, rows: &[Value]) -> Vec<Value> {
    jsonl_objects(schema, &[rows.to_vec()], 10_000)
        .iter()
        .flat_map(|bytes| decode_jsonl_records(bytes, schema, 1 << 20, 10_000).unwrap())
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
        .flat_map(|bytes| decode_parquet_records(bytes, 1 << 20, 10_000).unwrap())
        .collect()
}

/// A JSON number that keeps its text, so `12.30` stays `12.30` for a decimal column.
fn number(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

fn name_schema() -> Value {
    json!({
        "type": "object",
        "required": ["id"],
        "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}
    })
}

fn all_types_schema() -> Value {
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

fn all_types_rows() -> Vec<Value> {
    vec![
        json!({
            "id": 1, "flag": true, "ratio": 0.30000000000000004, "amount": number("12.30"),
            "name": "", "day": "2026-09-29", "clock": "12:30:00.5",
            "created": "2026-09-29T10:00:00.123456789+02:00", "_runnel_record_json": "{}"
        }),
        json!({
            "id": 2, "flag": false, "ratio": 1e21, "amount": number("-0.01"),
            "name": "quote \" comma , newline \n cr \r nul \u{0} ü",
            "day": "1970-01-01", "clock": "00:00:00", "created": "1969-12-31T23:59:59.999999Z",
            "_runnel_record_json": "{\"a\":[1,2]}"
        }),
        json!({
            "id": 3, "flag": null, "ratio": null, "amount": null, "name": null,
            "day": null, "clock": null, "created": null, "_runnel_record_json": "{}"
        }),
    ]
}

#[test]
fn the_dialect_is_exact_for_a_small_object() {
    let rows = vec![
        json!({"id": 1, "name": "plain", "_runnel_record_json": "{}"}),
        json!({"id": 2, "name": null, "_runnel_record_json": "{\"x\":1}"}),
        json!({"id": 3, "name": "", "_runnel_record_json": "{}"}),
        json!({"id": 4, "name": "a,\"b\"", "_runnel_record_json": "{}"}),
    ];
    let objects = jsonl_objects(&name_schema(), &[rows], 10_000);
    assert_eq!(objects.len(), 1);
    assert_eq!(
        objects[0],
        b"{\"id\":1,\"name\":\"plain\",\"_runnel_record_json\":\"{}\"}\n\
          {\"id\":2,\"name\":null,\"_runnel_record_json\":\"{\\\"x\\\":1}\"}\n\
          {\"id\":3,\"name\":\"\",\"_runnel_record_json\":\"{}\"}\n\
          {\"id\":4,\"name\":\"a,\\\"b\\\"\",\"_runnel_record_json\":\"{}\"}\n"
            .to_vec()
    );
}

/// Every logical type has one spelling. The expected text is written out, so a change of the
/// encoding of any type is a visible change of this test.
#[test]
fn each_logical_type_is_written_as_the_table_of_the_module_says() {
    let objects = jsonl_objects(&all_types_schema(), &[all_types_rows()], 10_000);
    assert_eq!(objects.len(), 1);
    let expected = [
        r#"{"amount":12.30,"clock":"12:30:00.500","created":"2026-09-29T08:00:00.123456Z","day":"2026-09-29","flag":true,"id":1,"name":"","ratio":0.30000000000000004,"_runnel_record_json":"{}"}"#,
        r#"{"amount":-0.01,"clock":"00:00:00","created":"1969-12-31T23:59:59.999999Z","day":"1970-01-01","flag":false,"id":2,"name":"quote \" comma , newline \n cr \r nul \u0000 ü","ratio":1000000000000000000000,"_runnel_record_json":"{\"a\":[1,2]}"}"#,
        r#"{"amount":null,"clock":null,"created":null,"day":null,"flag":null,"id":3,"name":null,"ratio":null,"_runnel_record_json":"{}"}"#,
    ];
    let text = std::str::from_utf8(&objects[0]).unwrap();
    assert_eq!(text, format!("{}\n", expected.join("\n")));
}

#[test]
fn every_type_with_nulls_reads_back_as_the_parquet_decode_gives_it() {
    let schema = all_types_schema();
    let rows = all_types_rows();
    let jsonl = jsonl_round_trip(&schema, &rows);
    assert_eq!(jsonl, parquet_round_trip(&schema, &rows));
    assert_eq!(jsonl.len(), 3);
    assert_eq!(jsonl[0]["day"], "2026-09-29");
    assert_eq!(jsonl[0]["amount"], number("12.30"));
    assert_eq!(jsonl[0]["created"], "2026-09-29T08:00:00.123456Z");
    assert_eq!(jsonl[2]["amount"], Value::Null);
}

/// A reader that is not this crate's, `serde_json`, reads every line as one JSON object and finds
/// each value of the table: numbers as numbers, text as strings, `null` as null.
#[test]
fn every_line_is_one_json_object_a_standard_reader_reads() {
    let objects = jsonl_objects(&all_types_schema(), &[all_types_rows()], 10_000);
    let text = std::str::from_utf8(&objects[0]).unwrap();
    assert!(!text.starts_with('\u{feff}'), "no byte-order mark");
    assert!(text.ends_with('\n'));
    assert!(
        !text.contains('\r'),
        "an embedded CR is escaped, and no line ends in CRLF"
    );
    let lines: Vec<&str> = text.split_terminator('\n').collect();
    assert_eq!(lines.len(), 3, "an embedded line feed is escaped");
    let first: Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(first["id"], json!(1));
    assert_eq!(first["flag"], json!(true));
    assert_eq!(first["amount"], number("12.30"));
    assert_eq!(first["day"], json!("2026-09-29"));
    assert_eq!(first["_runnel_record_json"], json!("{}"));
    let second: Value = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(
        second["name"],
        json!("quote \" comma , newline \n cr \r nul \u{0} ü")
    );
    assert_eq!(second["_runnel_record_json"], json!("{\"a\":[1,2]}"));
    let third: Value = serde_json::from_str(lines[2]).unwrap();
    for column in ["amount", "clock", "created", "day", "flag", "name", "ratio"] {
        assert_eq!(third[column], Value::Null, "{column}");
    }
}

/// A 64-bit integer keeps every digit, so a value past 2^53 is not rounded to a double.
#[test]
fn integers_past_two_to_the_53rd_keep_every_digit_and_read_back_exactly() {
    let values = [
        9_007_199_254_740_993_i64,
        -9_007_199_254_740_993,
        i64::MAX,
        i64::MIN,
        0,
    ];
    let rows: Vec<Value> = values
        .iter()
        .map(|id| json!({"id": id, "_runnel_record_json": "{}"}))
        .collect();
    let schema =
        json!({"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}}});
    let objects = jsonl_objects(&schema, std::slice::from_ref(&rows), 10_000);
    let text = std::str::from_utf8(&objects[0]).unwrap();
    assert!(text.contains("{\"id\":9007199254740993,"), "{text}");
    assert!(text.contains("{\"id\":-9223372036854775808,"), "{text}");
    let decoded = decode_jsonl_records(&objects[0], &schema, 1 << 20, 10).unwrap();
    assert_eq!(
        decoded
            .iter()
            .map(|row| row["id"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        values
    );
}

/// The payload and the metadata columns hold JSON text: a string, never an embedded value, so the
/// text comes back byte for byte, whitespace, key order and number spelling included.
#[test]
fn the_payload_is_a_string_and_comes_back_byte_for_byte() {
    let payload = "{ \"b\" : 1.50 ,\"a\":[1e3, 12345678901234567890123] }";
    let rows = vec![json!({"id": 1, "name": "x", "_runnel_record_json": payload})];
    let objects = jsonl_objects(&name_schema(), std::slice::from_ref(&rows), 10);
    let line: Value = serde_json::from_slice(&objects[0][..objects[0].len() - 1]).unwrap();
    assert_eq!(line["_runnel_record_json"], json!(payload));
    let decoded = decode_jsonl_records(&objects[0], &name_schema(), 1 << 20, 10).unwrap();
    assert_eq!(decoded, rows);
}

#[test]
fn hostile_strings_are_escaped_and_read_back_unchanged() {
    let long = format!("{},\"{}\"\r\n", "x".repeat(40_000), "y".repeat(20_000));
    let names = [
        "",
        " ",
        "NULL",
        "null",
        "\\N",
        "a,b",
        "q\"q",
        "\"",
        "\\",
        "{\"id\":1}",
        "line\nfeed",
        "cr\rlf",
        "crlf\r\nend",
        "tab\there",
        "nul\0byte",
        "\u{1f}\u{7f}",
        "é🚀 ünïcode",
        "separators \u{2028} \u{2029}",
        "trailing\"",
        "\"leading",
        long.as_str(),
    ];
    let rows: Vec<Value> = names
        .iter()
        .enumerate()
        .map(|(index, name)| json!({"id": index, "name": name, "_runnel_record_json": "{}"}))
        .collect();
    let objects = jsonl_objects(&name_schema(), std::slice::from_ref(&rows), 10_000);
    let text = std::str::from_utf8(&objects[0]).unwrap();
    assert_eq!(
        text.matches('\n').count(),
        rows.len(),
        "one line feed for each record and none inside a value"
    );
    let decoded = jsonl_round_trip(&name_schema(), &rows);
    assert_eq!(decoded.len(), rows.len());
    for (row, decoded) in rows.iter().zip(&decoded) {
        assert_eq!(decoded["id"], row["id"]);
        assert_eq!(decoded["name"], row["name"]);
    }
}

#[test]
fn a_part_is_its_own_lines_and_a_part_without_records_is_not_written() {
    let rows: Vec<Value> = (0..5)
        .map(|id| json!({"id": id, "name": format!("row {id}"), "_runnel_record_json": "{}"}))
        .collect();
    let objects = jsonl_objects(&name_schema(), &[rows[..3].to_vec(), rows[3..].to_vec()], 2);
    assert_eq!(objects.len(), 3, "five records in parts of two");
    let mut decoded = Vec::new();
    for bytes in &objects {
        assert!(bytes.starts_with(b"{\"id\":"), "a line, not a header");
        decoded.extend(decode_jsonl_records(bytes, &name_schema(), 1 << 20, 10).unwrap());
    }
    assert_eq!(decoded.len(), 5);
    assert!(jsonl_objects(&name_schema(), &[], 2).is_empty());
}

#[test]
fn the_same_records_give_the_same_bytes() {
    let first = jsonl_objects(&all_types_schema(), &[all_types_rows()], 2);
    for _ in 0..5 {
        assert_eq!(
            jsonl_objects(&all_types_schema(), &[all_types_rows()], 2),
            first
        );
    }
    // Page boundaries are not part of the bytes: the same records in one page or in three.
    let rows = all_types_rows();
    let split = jsonl_objects(
        &all_types_schema(),
        &[rows[..1].to_vec(), rows[1..2].to_vec(), rows[2..].to_vec()],
        2,
    );
    assert_eq!(split, first);
}

#[test]
fn keys_and_json_strings_are_written_by_one_rule() {
    let mut text = Vec::new();
    push_json_string(&mut text, "a\"b\\c\nd\te\u{1}é").unwrap();
    assert_eq!(text, b"\"a\\\"b\\\\c\\nd\\te\\u0001\xc3\xa9\"");
    let keys = key_prefixes(&parquet_columns(&name_schema()).unwrap()).unwrap();
    assert_eq!(
        keys,
        [
            b"\"id\":".to_vec(),
            b"\"name\":".to_vec(),
            b"\"_runnel_record_json\":".to_vec()
        ]
    );
}

#[test]
fn the_dialect_has_no_compression_and_refuses_another_codec() {
    use runnel_core::execution::{Compression, DestinationFormat, WriteMode};
    let destination = |compression| DestinationConfig {
        date_partitioning: None,
        compression,
        reject_empty_overwrite: false,
        bucket: "example".into(),
        prefix: "base".into(),
        format: DestinationFormat::Jsonl,
        write_mode: WriteMode::Append,
        schema: name_schema(),
        stream_schemas: Default::default(),
        stream_overrides: Default::default(),
        stream_dirs: Default::default(),
        compact_every_runs: 1,
        incremental_merge: false,
    };
    for compression in [Compression::Default, Compression::None] {
        assert!(
            JsonlFormat::new(&name_schema())
                .unwrap()
                .with_destination_streams(&destination(compression))
                .is_ok()
        );
    }
    for compression in [
        Compression::Snappy,
        Compression::Zstd(3),
        Compression::Gzip(6),
        Compression::Lz4,
        Compression::Deflate(6),
    ] {
        assert!(matches!(
            JsonlFormat::new(&name_schema())
                .unwrap()
                .with_destination_streams(&destination(compression)),
            Err(ExecutionError::Configuration)
        ));
    }
}
