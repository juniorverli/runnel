use super::*;
use crate::{
    BatchLimits, CsvRecordSink, ParquetRecordSink, decode_csv_records, decode_parquet_records,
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

/// The objects a CSV sink writes for `pages`, cut into parts of at most `records_per_part` records.
fn csv_objects(schema: &Value, pages: &[Vec<Value>], records_per_part: usize) -> Vec<Vec<u8>> {
    let store = Objects::default();
    let mut sink = CsvRecordSink::new(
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

fn csv_round_trip(schema: &Value, rows: &[Value]) -> Vec<Value> {
    csv_objects(schema, &[rows.to_vec()], 10_000)
        .iter()
        .flat_map(|bytes| decode_csv_records(bytes, schema, 1 << 20, 10_000).unwrap())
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

#[test]
fn the_dialect_is_exact_for_a_small_object() {
    let rows = vec![
        json!({"id": 1, "name": "plain", "_runnel_record_json": "{}"}),
        json!({"id": 2, "name": null, "_runnel_record_json": "{\"x\":1}"}),
        json!({"id": 3, "name": "", "_runnel_record_json": "{}"}),
        json!({"id": 4, "name": "a,\"b\"", "_runnel_record_json": "{}"}),
    ];
    let objects = csv_objects(&name_schema(), &[rows], 10_000);
    assert_eq!(objects.len(), 1);
    assert_eq!(
        objects[0],
        b"id,name,_runnel_record_json\r\n\
          1,plain,{}\r\n\
          2,,\"{\"\"x\"\":1}\"\r\n\
          3,\"\",{}\r\n\
          4,\"a,\"\"b\"\"\",{}\r\n"
            .to_vec()
    );
}

#[test]
fn hostile_strings_are_quoted_and_read_back_unchanged() {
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
        .map(|(index, name)| json!({"id": index, "name": name, "_runnel_record_json": "{}"}))
        .collect();
    let decoded = csv_round_trip(&name_schema(), &rows);
    assert_eq!(decoded.len(), rows.len());
    for (row, decoded) in rows.iter().zip(&decoded) {
        assert_eq!(decoded["id"], row["id"]);
        assert_eq!(decoded["name"], row["name"]);
    }
}

#[test]
fn every_type_with_nulls_reads_back_as_the_parquet_decode_gives_it() {
    let schema = json!({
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
    });
    let rows = vec![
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
    ];
    let csv = csv_round_trip(&schema, &rows);
    assert_eq!(csv, parquet_round_trip(&schema, &rows));
    assert_eq!(csv.len(), 3);
    assert_eq!(csv[0]["day"], "2026-09-29");
    assert_eq!(csv[0]["amount"], number("12.30"));
    assert_eq!(csv[0]["created"], "2026-09-29T08:00:00.123456Z");
    assert_eq!(csv[2]["amount"], Value::Null);
}

#[test]
fn a_part_holds_its_own_header_and_a_part_without_records_is_not_written() {
    let rows: Vec<Value> = (0..5)
        .map(|id| json!({"id": id, "name": format!("row {id}"), "_runnel_record_json": "{}"}))
        .collect();
    let objects = csv_objects(&name_schema(), &[rows[..3].to_vec(), rows[3..].to_vec()], 2);
    assert_eq!(objects.len(), 3, "five records in parts of two");
    let mut decoded = Vec::new();
    for bytes in &objects {
        assert!(bytes.starts_with(b"id,name,_runnel_record_json\r\n"));
        decoded.extend(decode_csv_records(bytes, &name_schema(), 1 << 20, 10).unwrap());
    }
    assert_eq!(decoded.len(), 5);
    assert!(csv_objects(&name_schema(), &[], 2).is_empty());
}

#[test]
fn the_header_and_field_quoting_are_exact() {
    let mut header = Vec::new();
    push_header(&mut header, &parquet_columns(&name_schema()).unwrap());
    assert_eq!(header, b"id,name,_runnel_record_json\r\n");
    let mut text = Vec::new();
    push_text_field(&mut text, "a,b\"c\r\nd\0e");
    assert_eq!(text, b"\"a,b\"\"c\r\nd\0e\"");
    let mut plain = Vec::new();
    push_text_field(&mut plain, "plain text");
    assert_eq!(plain, b"plain text");
    let mut empty = Vec::new();
    push_text_field(&mut empty, "");
    assert_eq!(empty, b"\"\"");
}

/// The reference page's examples for JSON text, timestamps and embedded line breaks, read back by a
/// standard RFC 4180 reader (the `csv` crate). That reader takes no quoting from this crate.
#[test]
fn json_text_timestamps_and_embedded_line_breaks_read_back_with_a_standard_reader() {
    let schema = json!({
        "type": "object",
        "required": ["id"],
        "properties": {
            "id": {"type": "integer"},
            "text": {"type": "string"},
            "seen": {"type": ["string", "null"], "format": "date-time"}
        }
    });
    let payload = r#"{"note":"a, \"quoted\" word","tags":["x","y"]}"#;
    let rows = vec![
        json!({"id": 1, "text": "one\ntwo", "seen": "2026-01-02T03:04:05Z", "_runnel_record_json": payload}),
        json!({"id": 2, "text": "cr\rlf\r\nend", "seen": "2026-01-02T03:04:05.123Z", "_runnel_record_json": "{}"}),
        json!({"id": 3, "text": "", "seen": "2026-01-02T03:04:05.123456Z", "_runnel_record_json": "{}"}),
        json!({"id": 4, "text": "plain", "seen": null, "_runnel_record_json": "{}"}),
    ];
    let objects = csv_objects(&schema, &[rows], 10_000);
    assert_eq!(objects.len(), 1);
    let bytes = &objects[0];
    assert!(!bytes.starts_with(b"\xEF\xBB\xBF"), "no byte-order mark");

    // A null is an unquoted empty field and an empty string is a quoted one. A standard reader gives
    // both as "", so the bytes show which of the two a row holds.
    let text = std::str::from_utf8(bytes).unwrap();
    assert!(text.contains("\r\n4,,plain,{}\r\n"), "{text:?}");
    assert!(
        text.contains("\r\n3,2026-01-02T03:04:05.123456Z,\"\",{}\r\n"),
        "{text:?}"
    );

    let mut reader = csv::ReaderBuilder::new().from_reader(&bytes[..]);
    let header: Vec<String> = reader
        .headers()
        .unwrap()
        .iter()
        .map(str::to_owned)
        .collect();
    // The declared columns come in byte order of their names, then the payload column.
    assert_eq!(header, ["id", "seen", "text", "_runnel_record_json"]);
    let records: Vec<Vec<String>> = reader
        .records()
        .map(|record| record.unwrap().iter().map(str::to_owned).collect())
        .collect();
    assert_eq!(records.len(), 4);
    assert_eq!(
        records[0],
        ["1", "2026-01-02T03:04:05Z", "one\ntwo", payload]
    );
    assert_eq!(
        records[1],
        ["2", "2026-01-02T03:04:05.123Z", "cr\rlf\r\nend", "{}"]
    );
    assert_eq!(records[2], ["3", "2026-01-02T03:04:05.123456Z", "", "{}"]);
    assert_eq!(records[3], ["4", "", "plain", "{}"]);
}
