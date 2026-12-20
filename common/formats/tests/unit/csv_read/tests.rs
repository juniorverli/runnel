use super::*;
use crate::decode_csv_records;
use crate::parquet_encoding::parquet_columns;
use arrow_schema::DataType;
use serde_json::json;

fn field(text: &str, quoted: bool) -> Field {
    Field {
        text: text.to_owned(),
        quoted,
    }
}

/// Every record of `bytes`, or the first error the reader gives.
fn read_all(bytes: &[u8]) -> Result<Vec<Vec<Field>>, ExecutionError> {
    let mut reader = Reader::new(bytes);
    let mut records = Vec::new();
    let mut fields = Vec::new();
    while reader.next_record(&mut fields)? {
        records.push(std::mem::take(&mut fields));
    }
    Ok(records)
}

fn id_and_payload() -> Value {
    json!({
        "type": "object",
        "required": ["id"],
        "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}
    })
}

#[test]
fn the_reader_accepts_the_dialect_and_nothing_else() {
    assert_eq!(
        read_all(b"a,\"b\"\"c\",\"\"\r\n").unwrap(),
        vec![vec![
            field("a", false),
            field("b\"c", true),
            field("", true)
        ]]
    );
    assert_eq!(
        read_all(b"\"line\r\nbreak\"\r\n").unwrap(),
        vec![vec![field("line\r\nbreak", true)]]
    );
    assert!(read_all(b"").unwrap().is_empty());
    for bytes in [
        &b"a\n"[..],
        b"a\rb\r\n",
        b"a\"b\r\n",
        b"\"open\r\n",
        b"\"a\"b\r\n",
        b"a\0\r\n",
        b"a,b",
        b"\xEF\xBB\xBFa\r\n",
    ] {
        assert_eq!(
            read_all(bytes).unwrap_err(),
            ExecutionError::Sink,
            "{bytes:?}"
        );
    }
}

#[test]
fn a_typed_value_is_the_canonical_text_of_its_type() {
    let value = |text: &str, data_type: DataType, quoted: bool, nullable: bool| {
        typed_value(&field(text, quoted), &data_type, nullable)
    };
    assert_eq!(value("42", DataType::Int64, false, false), Ok(json!(42)));
    for text in ["+1", "01", "-0", "1.0", " 1"] {
        assert!(
            value(text, DataType::Int64, false, false).is_err(),
            "{text}"
        );
    }
    assert_eq!(value("1", DataType::Float64, false, false), Ok(json!(1.0)));
    for text in ["1.0", "1e3", "+1", "NaN", "inf"] {
        assert!(
            value(text, DataType::Float64, false, false).is_err(),
            "{text}"
        );
    }
    assert_eq!(
        value("true", DataType::Boolean, false, false),
        Ok(json!(true))
    );
    for text in ["True", "1"] {
        assert!(
            value(text, DataType::Boolean, false, false).is_err(),
            "{text}"
        );
    }
    let decimal = DataType::Decimal128(10, 2);
    assert_eq!(
        value("12.30", decimal.clone(), false, false),
        Ok(serde_json::from_str::<Value>("12.30").unwrap())
    );
    for text in ["12.3", "+12.30", "12.300"] {
        assert!(
            value(text, decimal.clone(), false, false).is_err(),
            "{text}"
        );
    }
    assert!(value("2026-9-29", DataType::Date32, false, false).is_err());
    assert!(value("2026-02-30", DataType::Date32, false, false).is_err());
    assert!(
        value(
            "12:30",
            DataType::Time64(TimeUnit::Microsecond),
            false,
            false
        )
        .is_err()
    );
    let timestamp = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    assert_eq!(
        value("2026-09-29T10:00:00Z", timestamp.clone(), false, false),
        Ok(json!("2026-09-29T10:00:00Z"))
    );
    for text in [
        "2026-09-29T10:00:00+00:00",
        "2026-09-29T10:00:00.000000001Z",
    ] {
        assert!(
            value(text, timestamp.clone(), false, false).is_err(),
            "{text}"
        );
    }
    assert_eq!(
        value("", DataType::Utf8, true, false),
        Ok(json!("")),
        "a quoted empty string is a value"
    );
    assert_eq!(value("", DataType::Utf8, false, true), Ok(Value::Null));
    assert!(value("", DataType::Utf8, false, false).is_err());
    assert!(
        value("5", DataType::Int64, true, true).is_err(),
        "quoted non-string"
    );
}

#[test]
fn the_header_must_name_the_schema_columns_in_order() {
    let columns = parquet_columns(&id_and_payload()).unwrap();
    let header = |names: &[&str]| {
        names
            .iter()
            .map(|name| field(name, false))
            .collect::<Vec<_>>()
    };
    assert!(check_header(&header(&["id", "name", "_runnel_record_json"]), &columns).is_ok());
    for names in [
        &["name", "id", "_runnel_record_json"][..],
        &["id", "name"][..],
        &["id", "name", "_runnel_record_json", "extra"][..],
    ] {
        assert_eq!(
            check_header(&header(names), &columns),
            Err(ExecutionError::Unsupported),
            "{names:?}"
        );
    }
}

#[test]
fn a_damaged_or_foreign_object_fails_closed() {
    let schema = id_and_payload();
    let good = b"id,name,_runnel_record_json\r\n1,a,{}\r\n";
    assert!(decode_csv_records(good, &schema, 1 << 20, 10).is_ok());
    let cases: [(&[u8], ExecutionError); 6] = [
        (
            b"id,name,_runnel_record_json\r\n1,a\r\n",
            ExecutionError::Sink,
        ),
        (
            b"id,name,_runnel_record_json\r\n\"1\",a,{}\r\n",
            ExecutionError::Sink,
        ),
        (
            b"id,name,_runnel_record_json\r\n,a,{}\r\n",
            ExecutionError::Sink,
        ),
        (
            b"id,name,_runnel_record_json\r\n1,a,{}\r\n2,b,{}",
            ExecutionError::Sink,
        ),
        (
            b"_runnel_record_json,id,name\r\n{},1,a\r\n",
            ExecutionError::Unsupported,
        ),
        (b"", ExecutionError::Sink),
    ];
    for (bytes, expected) in cases {
        assert_eq!(
            decode_csv_records(bytes, &schema, 1 << 20, 10).unwrap_err(),
            expected,
            "{bytes:?}"
        );
    }
}

#[test]
fn the_record_and_byte_budgets_fail_closed() {
    let schema = id_and_payload();
    let bytes = b"id,name,_runnel_record_json\r\n1,a,{}\r\n2,b,{}\r\n";
    assert_eq!(
        decode_csv_records(bytes, &schema, 1 << 20, 1).unwrap_err(),
        ExecutionError::Budget
    );
    assert_eq!(
        decode_csv_records(bytes, &schema, 1 << 20, 0).unwrap_err(),
        ExecutionError::Budget
    );
    assert_eq!(
        decode_csv_records(bytes, &schema, bytes.len() - 1, 10).unwrap_err(),
        ExecutionError::Budget
    );
    assert_eq!(
        decode_csv_records(bytes, &schema, 1 << 20, 2)
            .unwrap()
            .len(),
        2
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
    let old = b"id,name,_runnel_record_json\r\n1,a,{}\r\n2,,{}\r\n";
    assert_eq!(
        decode_csv_records(old, &grown(), 1 << 20, 10).unwrap(),
        vec![
            json!({"id": 1, "name": "a", "region": null, "_runnel_record_json": "{}"}),
            json!({"id": 2, "name": null, "region": null, "_runnel_record_json": "{}"}),
        ]
    );
    // The object under the schema it was written with reads as it did.
    assert_eq!(
        decode_csv_records(old, &id_and_payload(), 1 << 20, 10).unwrap(),
        vec![
            json!({"id": 1, "name": "a", "_runnel_record_json": "{}"}),
            json!({"id": 2, "name": null, "_runnel_record_json": "{}"}),
        ]
    );
    // An object written after the column was added holds it and reads as before.
    let new = b"id,name,region,_runnel_record_json\r\n3,c,north,{}\r\n";
    assert_eq!(
        decode_csv_records(new, &grown(), 1 << 20, 10).unwrap(),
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
            b"id,name,region,_runnel_record_json\r\n1,a,x,{}\r\n",
            &narrow,
            ExecutionError::Unsupported,
        ),
        // A column the view requires, and the object does not hold.
        (
            b"id,_runnel_record_json\r\n1,{}\r\n",
            &required_name,
            ExecutionError::Unsupported,
        ),
        // The same columns in another order, and a column under another name.
        (
            b"id,region,name,_runnel_record_json\r\n1,x,a,{}\r\n",
            &widened,
            ExecutionError::Unsupported,
        ),
        (
            b"id,label,_runnel_record_json\r\n1,a,{}\r\n",
            &widened,
            ExecutionError::Unsupported,
        ),
        // A row of another width than the header's.
        (
            b"id,name,_runnel_record_json\r\n1,a,x,{}\r\n",
            &widened,
            ExecutionError::Sink,
        ),
        // A column whose type changed: its cells are not the new type.
        (
            b"id,name,_runnel_record_json\r\n1,a,{}\r\n",
            &retyped,
            ExecutionError::Sink,
        ),
    ];
    for (bytes, schema, expected) in cases {
        assert_eq!(
            decode_csv_records(bytes, schema, 1 << 20, 10).unwrap_err(),
            expected,
            "{bytes:?}"
        );
    }
}
