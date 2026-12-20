use super::*;
use crate::decode_jsonl_records;
use crate::parquet_encoding::parquet_columns;
use arrow_schema::TimeUnit;
use serde_json::json;

fn id_and_payload() -> Value {
    json!({
        "type": "object",
        "required": ["id"],
        "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}
    })
}

fn entries_of(line: &[u8]) -> Result<Vec<(String, Vec<u8>)>, ExecutionError> {
    let mut entries = Vec::new();
    parse_line(line, &mut entries)?;
    Ok(entries
        .into_iter()
        .map(|entry| (entry.key, entry.value.to_vec()))
        .collect())
}

fn member(key: &str, value: &str) -> (String, Vec<u8>) {
    (key.to_owned(), value.as_bytes().to_vec())
}

#[test]
fn the_line_reader_accepts_the_dialect_and_nothing_else() {
    let mut lines = Lines::new(b"{\"a\":1}\n{\"b\":2}\n");
    assert_eq!(lines.next_line().unwrap(), Some(&b"{\"a\":1}"[..]));
    assert_eq!(lines.next_line().unwrap(), Some(&b"{\"b\":2}"[..]));
    assert_eq!(lines.next_line().unwrap(), None);
    assert_eq!(Lines::new(b"").next_line().unwrap(), None);
    for bytes in [
        &b"{\"a\":1}"[..],
        b"{\"a\":1}\n\n",
        b"\n",
        b"{\"a\":1}\n{\"b\":2}",
        b"\xEF\xBB\xBF{\"a\":1}\n",
    ] {
        let mut lines = Lines::new(bytes);
        let mut result = Ok(Some(&b""[..]));
        while let Ok(Some(_)) = result {
            result = lines.next_line();
        }
        assert_eq!(result.unwrap_err(), ExecutionError::Sink, "{bytes:?}");
    }
}

#[test]
fn a_line_is_split_into_its_members_and_nothing_else_is_a_line() {
    assert_eq!(entries_of(b"{}").unwrap(), vec![]);
    assert_eq!(
        entries_of(br#"{"a":1,"b":"x, }\"y","c":null,"d":true,"e":-1.50}"#).unwrap(),
        vec![
            member("a", "1"),
            member("b", r#""x, }\"y""#),
            member("c", "null"),
            member("d", "true"),
            member("e", "-1.50"),
        ]
    );
    // A key is decoded: its escapes are resolved.
    assert_eq!(
        entries_of(br#"{"\u0061\n":1}"#).unwrap(),
        vec![member("a\n", "1")]
    );
    // A bare value is delimited, not read: `1 ` or `[1]` is a member here and a refusal at the
    // typing of the value (see `a_typed_value_is_the_canonical_text_of_its_type`).
    assert_eq!(
        entries_of(b"{\"a\":[1]}").unwrap(),
        vec![member("a", "[1]")]
    );
    for line in [
        &b""[..],
        b"[]",
        b" {}",
        b"{} ",
        b"{ }",
        b"{\"a\":1} ",
        b"{\"a\" :1}",
        b"{\"a\":1,}",
        b"{,}",
        b"{\"a\"}",
        b"{\"a\":}",
        b"{\"a\":,\"b\":1}",
        b"{a:1}",
        b"{\"a\":1}x",
        b"{\"a\":1}}",
        b"{\"a\":{\"b\":1}}",
        b"{\"a\":\"open}",
        b"{\"a\":\"\x01\"}",
        b"{\"\x01\":1}",
        b"{\"a\":\"x\\\"}",
    ] {
        assert_eq!(
            entries_of(line).unwrap_err(),
            ExecutionError::Sink,
            "{:?}",
            String::from_utf8_lossy(line)
        );
    }
}

#[test]
fn a_typed_value_is_the_canonical_text_of_its_type() {
    let value = |raw: &str, data_type: DataType, nullable: bool| {
        typed_value(raw.as_bytes(), &data_type, nullable)
    };
    assert_eq!(value("42", DataType::Int64, false), Ok(json!(42)));
    assert_eq!(
        value("-9223372036854775808", DataType::Int64, false),
        Ok(json!(i64::MIN))
    );
    for raw in [
        "+1",
        "01",
        "-0",
        "1.0",
        " 1",
        "1e3",
        "\"1\"",
        "true",
        "9223372036854775808",
    ] {
        assert!(value(raw, DataType::Int64, false).is_err(), "{raw}");
    }
    assert_eq!(value("1", DataType::Float64, false), Ok(json!(1.0)));
    for raw in ["1.0", "1e3", "+1", "NaN", "inf", "\"1\"", "1e999"] {
        assert!(value(raw, DataType::Float64, false).is_err(), "{raw}");
    }
    assert_eq!(value("true", DataType::Boolean, false), Ok(json!(true)));
    for raw in ["True", "1", "\"true\""] {
        assert!(value(raw, DataType::Boolean, false).is_err(), "{raw}");
    }
    let decimal = DataType::Decimal128(10, 2);
    assert_eq!(
        value("12.30", decimal.clone(), false),
        Ok(serde_json::from_str::<Value>("12.30").unwrap())
    );
    for raw in ["12.3", "+12.30", "12.300", "\"12.30\""] {
        assert!(value(raw, decimal.clone(), false).is_err(), "{raw}");
    }
    for (raw, expected) in [
        (r#""é\n""#, json!("é\n")),
        (r#""\u00e9""#, json!("é")),
        (r#""""#, json!("")),
        (r#""null""#, json!("null")),
    ] {
        assert_eq!(value(raw, DataType::Utf8, false), Ok(expected), "{raw}");
    }
    for raw in ["5", "true", "\"unterminated", "\"a\"b\""] {
        assert!(value(raw, DataType::Utf8, false).is_err(), "{raw}");
    }
    assert_eq!(
        value("\"2026-09-29\"", DataType::Date32, false),
        Ok(json!("2026-09-29"))
    );
    for raw in [
        "\"2026-9-29\"",
        "\"2026-02-30\"",
        "\"\"",
        "2026",
        "20260929",
    ] {
        assert!(value(raw, DataType::Date32, false).is_err(), "{raw}");
    }
    let time = DataType::Time64(TimeUnit::Microsecond);
    assert_eq!(
        value("\"12:30:00.500\"", time.clone(), false),
        Ok(json!("12:30:00.500"))
    );
    assert!(value("\"12:30\"", time.clone(), false).is_err());
    let timestamp = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    assert_eq!(
        value("\"2026-09-29T10:00:00Z\"", timestamp.clone(), false),
        Ok(json!("2026-09-29T10:00:00Z"))
    );
    for raw in [
        "\"2026-09-29T10:00:00+00:00\"",
        "\"2026-09-29T10:00:00.000000001Z\"",
        "\"\"",
    ] {
        assert!(value(raw, timestamp.clone(), false).is_err(), "{raw}");
    }
    // null is null only in a nullable column, and `""` is never a null.
    assert_eq!(value("null", DataType::Utf8, true), Ok(Value::Null));
    assert_eq!(value("null", DataType::Int64, true), Ok(Value::Null));
    assert!(value("null", DataType::Utf8, false).is_err());
    assert!(value("null", DataType::Int64, false).is_err());
    assert_eq!(value("\"\"", DataType::Utf8, true), Ok(json!("")));
}

#[test]
fn the_keys_must_name_the_schema_columns_in_order() {
    let columns = parquet_columns(&id_and_payload()).unwrap();
    let check = |line: &[u8]| {
        let mut entries = Vec::new();
        parse_line(line, &mut entries).unwrap();
        check_keys(&entries, &columns)
    };
    assert!(check(br#"{"id":1,"name":null,"_runnel_record_json":"{}"}"#).is_ok());
    for line in [
        &br#"{"name":null,"id":1,"_runnel_record_json":"{}"}"#[..],
        br#"{"id":1,"name":null}"#,
        br#"{"id":1,"name":null,"_runnel_record_json":"{}","extra":1}"#,
        br#"{"id":1,"id":1,"_runnel_record_json":"{}"}"#,
    ] {
        assert_eq!(
            check(line),
            Err(ExecutionError::Unsupported),
            "{:?}",
            String::from_utf8_lossy(line)
        );
    }
}

#[test]
fn a_damaged_or_foreign_object_fails_closed() {
    let schema = id_and_payload();
    let good = b"{\"id\":1,\"name\":\"a\",\"_runnel_record_json\":\"{}\"}\n";
    assert!(decode_jsonl_records(good, &schema, 1 << 20, 10).is_ok());
    let cases: [(&[u8], ExecutionError); 10] = [
        // A missing member, a bad value, a null in a required column, an unterminated last line.
        (b"{\"id\":1,\"name\":\"a\"}\n", ExecutionError::Unsupported),
        (
            b"{\"id\":\"1\",\"name\":\"a\",\"_runnel_record_json\":\"{}\"}\n",
            ExecutionError::Sink,
        ),
        (
            b"{\"id\":null,\"name\":\"a\",\"_runnel_record_json\":\"{}\"}\n",
            ExecutionError::Sink,
        ),
        (
            b"{\"id\":1,\"name\":\"a\",\"_runnel_record_json\":\"{}\"}",
            ExecutionError::Sink,
        ),
        // Another schema's keys on the first line, and a later line that is not the first's shape.
        (
            b"{\"_runnel_record_json\":\"{}\",\"id\":1,\"name\":\"a\"}\n",
            ExecutionError::Unsupported,
        ),
        (
            b"{\"id\":1,\"name\":\"a\",\"_runnel_record_json\":\"{}\"}\n\
              {\"name\":\"a\",\"id\":2,\"_runnel_record_json\":\"{}\"}\n",
            ExecutionError::Sink,
        ),
        (
            b"{\"id\":1,\"name\":\"a\",\"_runnel_record_json\":\"{}\"}\n\
              {\"id\":2,\"name\":\"a\"}\n",
            ExecutionError::Sink,
        ),
        // No whitespace after a colon, no CRLF, and no object without lines.
        (
            b"{\"id\": 1,\"name\":\"a\",\"_runnel_record_json\":\"{}\"}\n",
            ExecutionError::Sink,
        ),
        (
            b"{\"id\":1,\"name\":\"a\",\"_runnel_record_json\":\"{}\"}\r\n",
            ExecutionError::Sink,
        ),
        (b"", ExecutionError::Sink),
    ];
    for (bytes, expected) in cases {
        assert_eq!(
            decode_jsonl_records(bytes, &schema, 1 << 20, 10).unwrap_err(),
            expected,
            "{:?}",
            String::from_utf8_lossy(bytes)
        );
    }
}

#[test]
fn the_decode_is_bounded_by_the_object_size_and_the_record_count() {
    let schema = id_and_payload();
    let two = b"{\"id\":1,\"name\":null,\"_runnel_record_json\":\"{}\"}\n\
                {\"id\":2,\"name\":null,\"_runnel_record_json\":\"{}\"}\n";
    assert_eq!(
        decode_jsonl_records(two, &schema, 1 << 20, 2)
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        decode_jsonl_records(two, &schema, 1 << 20, 1),
        Err(ExecutionError::Budget)
    );
    assert_eq!(
        decode_jsonl_records(two, &schema, 1 << 20, 0),
        Err(ExecutionError::Budget)
    );
    assert_eq!(
        decode_jsonl_records(two, &schema, two.len() - 1, 10),
        Err(ExecutionError::Budget)
    );
    assert_eq!(
        decode_jsonl_records(two, &schema, two.len(), 10)
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn a_decoded_record_is_an_object_keyed_by_column_name() {
    let schema = id_and_payload();
    let bytes = "{\"id\":7,\"name\":\"é\",\"_runnel_record_json\":\"{\\\"k\\\":1}\"}\n".as_bytes();
    assert_eq!(
        decode_jsonl_records(bytes, &schema, 1 << 20, 10).unwrap(),
        vec![json!({"id": 7, "name": "é", "_runnel_record_json": "{\"k\":1}"})]
    );
}

/// The schema of `id_and_payload` after an optional column was added to the view.
fn grown() -> Value {
    json!({
        "type": "object",
        "required": ["id"],
        "properties": {
            "id": {"type": "integer"},
            "name": {"type": "string"},
            "region": {"type": "string"}
        }
    })
}

#[test]
fn an_object_written_before_an_optional_column_was_added_reads_with_null_there() {
    let old = b"{\"id\":1,\"name\":\"a\",\"_runnel_record_json\":\"{}\"}\n\
                {\"id\":2,\"name\":null,\"_runnel_record_json\":\"{}\"}\n";
    assert_eq!(
        decode_jsonl_records(old, &grown(), 1 << 20, 10).unwrap(),
        vec![
            json!({"id": 1, "name": "a", "region": null, "_runnel_record_json": "{}"}),
            json!({"id": 2, "name": null, "region": null, "_runnel_record_json": "{}"}),
        ]
    );
    // The object under the schema it was written with reads as it did.
    assert_eq!(
        decode_jsonl_records(old, &id_and_payload(), 1 << 20, 10).unwrap(),
        vec![
            json!({"id": 1, "name": "a", "_runnel_record_json": "{}"}),
            json!({"id": 2, "name": null, "_runnel_record_json": "{}"}),
        ]
    );
    // An object written after the column was added holds it and reads as before.
    let new = b"{\"id\":3,\"name\":\"c\",\"region\":\"north\",\"_runnel_record_json\":\"{}\"}\n";
    assert_eq!(
        decode_jsonl_records(new, &grown(), 1 << 20, 10).unwrap(),
        vec![json!({"id": 3, "name": "c", "region": "north", "_runnel_record_json": "{}"})]
    );
}

#[test]
fn a_difference_other_than_an_added_optional_column_is_still_refused() {
    let required_name = json!({
        "type": "object",
        "required": ["id", "name"],
        "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}
    });
    let narrow = id_and_payload();
    let widened = grown();
    let retyped = json!({
        "type": "object",
        "required": ["id"],
        "properties": {"id": {"type": "integer"}, "name": {"type": "integer"}}
    });
    let cases: [(&[u8], &Value, ExecutionError); 6] = [
        // A column the view no longer has.
        (
            b"{\"id\":1,\"name\":\"a\",\"region\":\"x\",\"_runnel_record_json\":\"{}\"}\n",
            &narrow,
            ExecutionError::Unsupported,
        ),
        // A column the view requires, and the object does not hold.
        (
            b"{\"id\":1,\"_runnel_record_json\":\"{}\"}\n",
            &required_name,
            ExecutionError::Unsupported,
        ),
        // The same columns in another order, and a column under another name.
        (
            b"{\"id\":1,\"region\":\"x\",\"name\":\"a\",\"_runnel_record_json\":\"{}\"}\n",
            &widened,
            ExecutionError::Unsupported,
        ),
        (
            b"{\"id\":1,\"label\":\"a\",\"_runnel_record_json\":\"{}\"}\n",
            &widened,
            ExecutionError::Unsupported,
        ),
        // A later line of another shape than the first's.
        (
            b"{\"id\":1,\"name\":\"a\",\"_runnel_record_json\":\"{}\"}\n\
              {\"id\":2,\"name\":\"a\",\"region\":\"x\",\"_runnel_record_json\":\"{}\"}\n",
            &widened,
            ExecutionError::Sink,
        ),
        // A column whose type changed: its values are not the new type.
        (
            b"{\"id\":1,\"name\":\"a\",\"_runnel_record_json\":\"{}\"}\n",
            &retyped,
            ExecutionError::Sink,
        ),
    ];
    for (bytes, schema, expected) in cases {
        assert_eq!(
            decode_jsonl_records(bytes, schema, 1 << 20, 10).unwrap_err(),
            expected,
            "{:?}",
            String::from_utf8_lossy(bytes)
        );
    }
}
