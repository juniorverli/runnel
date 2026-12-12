//! Apache Avro Object Container File (OCF) decoder for the `files` source family.

use std::collections::BTreeSet;
use std::io::Cursor;

use apache_avro::Reader;
use apache_avro::types::Value as AvroValue;
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use base64::Engine as _;
use serde_json::{Map, Value};

use crate::columns::Declared;
use crate::decode::{DecodeBudget, DecodeError};
use crate::decode_tabular::{TableData, table_to_batches, table_to_declared_batches};

pub(crate) fn decode_avro(
    bytes: Vec<u8>,
    stream: Option<&SchemaRef>,
    budget: DecodeBudget,
) -> Result<(SchemaRef, Vec<RecordBatch>), DecodeError> {
    let held = bytes.len();
    let table = parse_avro(&bytes, budget)?;
    table_to_batches(table, stream, held, budget)
}

pub(crate) fn decode_avro_declared(
    bytes: Vec<u8>,
    declared: &Declared,
    budget: DecodeBudget,
) -> Result<Vec<RecordBatch>, DecodeError> {
    let held = bytes.len();
    let table = parse_avro(&bytes, budget)?;
    table_to_declared_batches(table, declared, held, budget)
}

fn parse_avro(bytes: &[u8], budget: DecodeBudget) -> Result<TableData, DecodeError> {
    if bytes.len() > budget.max_bytes {
        return Err(DecodeError::Budget);
    }
    let reader = Reader::new(Cursor::new(bytes)).map_err(|_| DecodeError::Unreadable)?;
    let mut header_set = BTreeSet::new();
    if let apache_avro::Schema::Record(record_schema) = reader.writer_schema() {
        for field in &record_schema.fields {
            header_set.insert(field.name.clone());
        }
    }
    let mut objects: Vec<Map<String, Value>> = Vec::new();
    for item in reader {
        let value = item.map_err(|_| DecodeError::Unreadable)?;
        if objects.len() >= budget.max_records {
            return Err(DecodeError::Budget);
        }
        let json = avro_to_json(value);
        let obj = json.as_object().ok_or(DecodeError::Unreadable)?.clone();
        for k in obj.keys() {
            header_set.insert(k.clone());
        }
        objects.push(obj);
    }
    let headers: Vec<String> = header_set.into_iter().collect();
    if headers.is_empty() {
        return Err(DecodeError::Unreadable);
    }
    let rows: Vec<Vec<Value>> = objects
        .into_iter()
        .map(|mut obj| {
            headers
                .iter()
                .map(|h| obj.remove(h).unwrap_or(Value::Null))
                .collect()
        })
        .collect();
    Ok(TableData { headers, rows })
}

fn avro_to_json(value: AvroValue) -> Value {
    match value {
        AvroValue::Null => Value::Null,
        AvroValue::Boolean(b) => Value::Bool(b),
        AvroValue::Int(i) => Value::Number(i64::from(i).into()),
        AvroValue::Long(l) => Value::Number(l.into()),
        AvroValue::Float(f) => {
            serde_json::Number::from_f64(f64::from(f)).map_or(Value::Null, Value::Number)
        }
        AvroValue::Double(d) => serde_json::Number::from_f64(d).map_or(Value::Null, Value::Number),
        AvroValue::Bytes(b) | AvroValue::Fixed(_, b) => {
            Value::String(base64::engine::general_purpose::STANDARD.encode(b))
        }
        AvroValue::String(s) | AvroValue::Enum(_, s) => Value::String(s),
        AvroValue::Uuid(u) => Value::String(u.to_string()),
        AvroValue::Date(days) => {
            let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1);
            epoch
                .and_then(|e| e.checked_add_signed(chrono::Duration::days(i64::from(days))))
                .map_or(Value::Number(i64::from(days).into()), |d| {
                    Value::String(d.format("%Y-%m-%d").to_string())
                })
        }
        AvroValue::TimestampMillis(ms) | AvroValue::LocalTimestampMillis(ms) => {
            chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ms)
                .map_or(Value::Number(ms.into()), |dt| {
                    Value::String(dt.to_rfc3339())
                })
        }
        AvroValue::TimestampMicros(us) | AvroValue::LocalTimestampMicros(us) => {
            chrono::DateTime::<chrono::Utc>::from_timestamp_micros(us)
                .map_or(Value::Number(us.into()), |dt| {
                    Value::String(dt.to_rfc3339())
                })
        }
        AvroValue::TimestampNanos(ns) | AvroValue::LocalTimestampNanos(ns) => {
            Value::String(chrono::DateTime::<chrono::Utc>::from_timestamp_nanos(ns).to_rfc3339())
        }
        AvroValue::Union(_, inner) => avro_to_json(*inner),
        AvroValue::Array(items) => Value::Array(items.into_iter().map(avro_to_json).collect()),
        AvroValue::Map(entries) => Value::Object(
            entries
                .into_iter()
                .map(|(k, v)| (k, avro_to_json(v)))
                .collect(),
        ),
        AvroValue::Record(fields) => Value::Object(
            fields
                .into_iter()
                .map(|(k, v)| (k, avro_to_json(v)))
                .collect(),
        ),
        other => Value::String(format!("{other:?}")),
    }
}
