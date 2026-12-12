//! Shared tabular-row to Arrow [`RecordBatch`] builder and Arrow-to-JSON conversion.
//!
//! CSV, JSON/JSONL, Avro and Excel `.xlsx` decoders parse their source bytes into [`TableData`]
//! (headers + typed JSON cell values) and hand it here, so schema inference, declared-column
//! projection, nullability enforcement and budget checks behave identically across every format.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BinaryBuilder, BooleanArray, BooleanBuilder, Date32Array, Date32Builder,
    Float64Array, Float64Builder, Int64Array, Int64Builder, RecordBatch, StringArray,
    StringBuilder, TimestampMicrosecondArray, TimestampMicrosecondBuilder,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use serde_json::{Map, Value};

use crate::columns::{ColumnType, Declared};
use crate::decode::{DecodeBudget, DecodeError};

/// Parsed row-oriented table produced by a format decoder.
#[derive(Debug, Default)]
pub(crate) struct TableData {
    pub headers: Vec<String>,
    pub rows: Vec<Vec<Value>>,
}

/// Converts [`TableData`] into Arrow [`RecordBatch`]es, conforming to `stream` when an earlier
/// object already established the stream schema, or inferring a normalized schema otherwise.
pub(crate) fn table_to_batches(
    table: TableData,
    stream: Option<&SchemaRef>,
    held_bytes: usize,
    budget: DecodeBudget,
) -> Result<(SchemaRef, Vec<RecordBatch>), DecodeError> {
    if table.rows.len() > budget.max_records {
        return Err(DecodeError::Budget);
    }
    if table.headers.is_empty() {
        return Err(DecodeError::Unreadable);
    }
    let inferred = infer_schema(&table.headers, &table.rows);
    let schema = match stream {
        Some(existing) => {
            check_schema_match(&inferred, existing)?;
            existing.clone()
        }
        None => inferred,
    };
    let batch = build_batch(&schema, &table.headers, &table.rows, false)?;
    let mem = held_bytes.saturating_add(batch.get_array_memory_size());
    if mem > budget.memory_bytes {
        return Err(DecodeError::Budget);
    }
    let batches = if batch.num_rows() == 0 {
        Vec::new()
    } else {
        vec![batch]
    };
    Ok((schema, batches))
}

/// Projects [`TableData`] onto `declared` columns, casting and checking nullability strictly.
pub(crate) fn table_to_declared_batches(
    table: TableData,
    declared: &Declared,
    held_bytes: usize,
    budget: DecodeBudget,
) -> Result<Vec<RecordBatch>, DecodeError> {
    if table.rows.len() > budget.max_records {
        return Err(DecodeError::Budget);
    }
    if table.headers.is_empty() {
        return Err(DecodeError::Unreadable);
    }
    for col in &declared.columns {
        if !table.headers.iter().any(|h| h == &col.name) {
            return Err(DecodeError::Mismatch(format!(
                "column {} is missing where the declared type is {}",
                col.name,
                col.column_type.name()
            )));
        }
    }
    let batch = build_batch(&declared.schema, &table.headers, &table.rows, true)?;
    let mem = held_bytes.saturating_add(batch.get_array_memory_size());
    if mem > budget.memory_bytes {
        return Err(DecodeError::Budget);
    }
    if batch.num_rows() == 0 {
        Ok(Vec::new())
    } else {
        Ok(vec![batch])
    }
}

fn check_schema_match(object: &Schema, stream: &Schema) -> Result<(), DecodeError> {
    for field in stream.fields() {
        match object.field_with_name(field.name()) {
            Err(_) => {
                return Err(DecodeError::Mismatch(format!(
                    "column {} is missing",
                    field.name()
                )));
            }
            Ok(found) if !compatible_inferred(found.data_type(), field.data_type()) => {
                return Err(DecodeError::Mismatch(format!(
                    "column {} is {} where the stream has {}",
                    field.name(),
                    found.data_type(),
                    field.data_type()
                )));
            }
            Ok(_) => {}
        }
    }
    if let Some(extra) = object
        .fields()
        .iter()
        .find(|f| stream.field_with_name(f.name()).is_err())
    {
        return Err(DecodeError::Mismatch(format!(
            "column {} is not in the stream",
            extra.name()
        )));
    }
    Ok(())
}

fn compatible_inferred(found: &DataType, expected: &DataType) -> bool {
    found == expected
        || matches!(
            (found, expected),
            (DataType::Int64, DataType::Float64) | (_, DataType::Utf8)
        )
}

fn infer_schema(headers: &[String], rows: &[Vec<Value>]) -> SchemaRef {
    let fields: Vec<Field> = headers
        .iter()
        .enumerate()
        .map(|(col_idx, name)| {
            let mut has_int = false;
            let mut has_float = false;
            let mut has_bool = false;
            let mut has_other = false;
            for row in rows {
                let value = row.get(col_idx).unwrap_or(&Value::Null);
                match value {
                    Value::Null => {}
                    Value::Bool(_) => has_bool = true,
                    Value::Number(n) => {
                        if n.is_i64() {
                            has_int = true;
                        } else {
                            has_float = true;
                        }
                    }
                    Value::String(_) | Value::Array(_) | Value::Object(_) => has_other = true,
                }
            }
            let data_type = if has_other {
                DataType::Utf8
            } else if has_bool && !has_int && !has_float {
                DataType::Boolean
            } else if has_float && !has_bool {
                DataType::Float64
            } else if has_int && !has_bool {
                DataType::Int64
            } else {
                DataType::Utf8
            };
            Field::new(name, data_type, true)
        })
        .collect();
    Arc::new(Schema::new(fields))
}

fn build_batch(
    schema: &SchemaRef,
    headers: &[String],
    rows: &[Vec<Value>],
    strict_declared: bool,
) -> Result<RecordBatch, DecodeError> {
    let header_index: BTreeMap<&str, usize> = headers
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.as_str(), idx))
        .collect();
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let Some(&col_idx) = header_index.get(field.name().as_str()) else {
            return Err(DecodeError::Mismatch(format!(
                "column {} is missing",
                field.name()
            )));
        };
        let array = build_column(field, rows, col_idx, strict_declared)?;
        columns.push(array);
    }
    RecordBatch::try_new_with_options(
        schema.clone(),
        columns,
        &arrow::array::RecordBatchOptions::new().with_row_count(Some(rows.len())),
    )
    .map_err(|_| DecodeError::Unreadable)
}

fn build_column(
    field: &Field,
    rows: &[Vec<Value>],
    col_idx: usize,
    strict_declared: bool,
) -> Result<ArrayRef, DecodeError> {
    let check_null = |is_null: bool| -> Result<(), DecodeError> {
        if is_null && !field.is_nullable() {
            let reason = if strict_declared {
                "the document declares it nullable: false"
            } else {
                "the stream's first object declares it required"
            };
            return Err(DecodeError::Mismatch(format!(
                "column {} holds a null where {reason}",
                field.name()
            )));
        }
        Ok(())
    };
    let mismatch = || {
        DecodeError::Mismatch(format!(
            "column {} has a value that does not convert to {}",
            field.name(),
            field.data_type()
        ))
    };

    match field.data_type() {
        DataType::Utf8 => {
            let mut builder = StringBuilder::with_capacity(rows.len(), rows.len() * 16);
            for row in rows {
                let value = row.get(col_idx).unwrap_or(&Value::Null);
                if value.is_null() {
                    check_null(true)?;
                    builder.append_null();
                } else {
                    match value {
                        Value::String(s) => builder.append_value(s),
                        Value::Bool(b) => builder.append_value(if *b { "true" } else { "false" }),
                        Value::Number(n) => builder.append_value(n.to_string()),
                        other => builder.append_value(other.to_string()),
                    }
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Int64 => {
            let mut builder = Int64Builder::with_capacity(rows.len());
            for row in rows {
                let value = row.get(col_idx).unwrap_or(&Value::Null);
                if value.is_null() {
                    check_null(true)?;
                    builder.append_null();
                } else {
                    let parsed = value_as_i64(value).ok_or_else(mismatch)?;
                    builder.append_value(parsed);
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Float64 => {
            let mut builder = Float64Builder::with_capacity(rows.len());
            for row in rows {
                let value = row.get(col_idx).unwrap_or(&Value::Null);
                if value.is_null() {
                    check_null(true)?;
                    builder.append_null();
                } else {
                    let parsed = value_as_f64(value).ok_or_else(mismatch)?;
                    builder.append_value(parsed);
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Boolean => {
            let mut builder = BooleanBuilder::with_capacity(rows.len());
            for row in rows {
                let value = row.get(col_idx).unwrap_or(&Value::Null);
                if value.is_null() {
                    check_null(true)?;
                    builder.append_null();
                } else {
                    let parsed = value_as_bool(value).ok_or_else(mismatch)?;
                    builder.append_value(parsed);
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Date32 => {
            let mut builder = Date32Builder::with_capacity(rows.len());
            for row in rows {
                let value = row.get(col_idx).unwrap_or(&Value::Null);
                if value.is_null() {
                    check_null(true)?;
                    builder.append_null();
                } else {
                    let days = value_as_date32(value).ok_or_else(mismatch)?;
                    builder.append_value(days);
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            let mut builder = TimestampMicrosecondBuilder::with_capacity(rows.len());
            for row in rows {
                let value = row.get(col_idx).unwrap_or(&Value::Null);
                if value.is_null() {
                    check_null(true)?;
                    builder.append_null();
                } else {
                    let micros = value_as_timestamp_micros(value).ok_or_else(mismatch)?;
                    builder.append_value(micros);
                }
            }
            let array = builder.finish();
            let array = match tz {
                Some(zone) => array.with_timezone(zone.clone()),
                None => array,
            };
            Ok(Arc::new(array))
        }
        DataType::Binary => {
            let mut builder = BinaryBuilder::with_capacity(rows.len(), rows.len() * 16);
            for row in rows {
                let value = row.get(col_idx).unwrap_or(&Value::Null);
                if value.is_null() {
                    check_null(true)?;
                    builder.append_null();
                } else if let Some(text) = value.as_str() {
                    builder.append_value(text.as_bytes());
                } else {
                    return Err(mismatch());
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        _ => Err(DecodeError::Unreadable),
    }
}

fn value_as_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Number(n) => n.as_i64().or_else(|| {
            let f = n.as_f64()?;
            (f.is_finite() && f.fract() == 0.0 && f >= i64::MIN as f64 && f <= i64::MAX as f64)
                .then_some(f as i64)
        }),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn value_as_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Number(n) => n.as_f64().filter(|f| f.is_finite()),
        Value::String(s) => s.trim().parse::<f64>().ok().filter(|f| f.is_finite()),
        _ => None,
    }
}

fn value_as_bool(value: &Value) -> Option<bool> {
    match value {
        Value::Bool(b) => Some(*b),
        Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Some(true),
            "false" | "0" | "no" => Some(false),
            _ => None,
        },
        Value::Number(n) => match n.as_i64() {
            Some(1) => Some(true),
            Some(0) => Some(false),
            _ => None,
        },
        _ => None,
    }
}

fn value_as_date32(value: &Value) -> Option<i32> {
    let text = value.as_str()?.trim();
    let date = NaiveDate::parse_from_str(text, "%Y-%m-%d").ok()?;
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1)?;
    i32::try_from(date.signed_duration_since(epoch).num_days()).ok()
}

fn value_as_timestamp_micros(value: &Value) -> Option<i64> {
    if let Some(n) = value.as_i64() {
        return Some(n);
    }
    let text = value.as_str()?.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(text) {
        return Some(dt.with_timezone(&Utc).timestamp_micros());
    }
    if let Ok(naive) = NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S")
        .or_else(|_| NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S"))
        .or_else(|_| NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f"))
        .or_else(|_| NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f"))
    {
        return Some(naive.and_utc().timestamp_micros());
    }
    if let Ok(date) = NaiveDate::parse_from_str(text, "%Y-%m-%d") {
        return Some(date.and_hms_opt(0, 0, 0)?.and_utc().timestamp_micros());
    }
    None
}

/// Converts a CSV/text scalar string into a typed JSON [`Value`] for schema inference.
pub(crate) fn parse_scalar_cell(raw: &str) -> Value {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Value::Null;
    }
    if trimmed.eq_ignore_ascii_case("true") {
        return Value::Bool(true);
    }
    if trimmed.eq_ignore_ascii_case("false") {
        return Value::Bool(false);
    }
    if let Ok(i) = trimmed.parse::<i64>() {
        // Keep leading-zero strings like "00123" as strings so codes/ZIPs are not mangled.
        if !(trimmed.len() > 1 && (trimmed.starts_with('0') || trimmed.starts_with("-0"))) {
            return Value::Number(i.into());
        }
    }
    if let Ok(f) = trimmed.parse::<f64>()
        && f.is_finite()
        && let Some(num) = serde_json::Number::from_f64(f)
    {
        return Value::Number(num);
    }
    Value::String(raw.to_owned())
}

/// Converts an Arrow [`RecordBatch`] into JSON object rows for standard Runnel sinks that do not
/// consume Arrow batches directly via `typed_page`.
pub fn batch_to_json_records(batch: &RecordBatch) -> Result<Vec<Value>, DecodeError> {
    let schema = batch.schema();
    let num_rows = batch.num_rows();
    let mut rows = Vec::with_capacity(num_rows);
    for row_idx in 0..num_rows {
        let mut obj = Map::with_capacity(schema.fields().len());
        for (col_idx, field) in schema.fields().iter().enumerate() {
            let col = batch.column(col_idx);
            let value = array_cell_to_json(col.as_ref(), row_idx);
            obj.insert(field.name().clone(), value);
        }
        rows.push(Value::Object(obj));
    }
    Ok(rows)
}

fn array_cell_to_json(array: &dyn Array, row: usize) -> Value {
    if array.is_null(row) {
        return Value::Null;
    }
    match array.data_type() {
        DataType::Boolean => array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .map_or(Value::Null, |a| Value::Bool(a.value(row))),
        DataType::Int64 => array
            .as_any()
            .downcast_ref::<Int64Array>()
            .map_or(Value::Null, |a| Value::Number(a.value(row).into())),
        DataType::Float64 => array
            .as_any()
            .downcast_ref::<Float64Array>()
            .and_then(|a| serde_json::Number::from_f64(a.value(row)))
            .map_or(Value::Null, Value::Number),
        DataType::Utf8 => array
            .as_any()
            .downcast_ref::<StringArray>()
            .map_or(Value::Null, |a| Value::String(a.value(row).to_owned())),
        DataType::Date32 => array
            .as_any()
            .downcast_ref::<Date32Array>()
            .and_then(|a| {
                let epoch = NaiveDate::from_ymd_opt(1970, 1, 1)?;
                let date =
                    epoch.checked_add_signed(chrono::Duration::days(i64::from(a.value(row))))?;
                Some(Value::String(date.format("%Y-%m-%d").to_string()))
            })
            .unwrap_or(Value::Null),
        DataType::Timestamp(TimeUnit::Microsecond, _) => array
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .and_then(|a| {
                let dt = DateTime::<Utc>::from_timestamp_micros(a.value(row))?;
                Some(Value::String(dt.to_rfc3339()))
            })
            .unwrap_or(Value::Null),
        DataType::Binary => array
            .as_any()
            .downcast_ref::<arrow::array::BinaryArray>()
            .map_or(Value::Null, |a| {
                use base64::Engine as _;
                Value::String(base64::engine::general_purpose::STANDARD.encode(a.value(row)))
            }),
        _ => arrow::util::display::array_value_to_string(array, row)
            .map(Value::String)
            .unwrap_or(Value::Null),
    }
}

/// Converts a declared [`ColumnType`] into its JSON Schema property representation for discovery.
pub(crate) fn column_type_json_schema(column_type: ColumnType, nullable: bool) -> Value {
    let base = match column_type {
        ColumnType::String | ColumnType::Binary => "string",
        ColumnType::Integer => "integer",
        ColumnType::Number => "number",
        ColumnType::Boolean => "boolean",
        ColumnType::Timestamp => "string",
        ColumnType::Date => "string",
    };
    let mut map = Map::new();
    if nullable {
        map.insert("type".to_owned(), serde_json::json!([base, "null"]));
    } else {
        map.insert("type".to_owned(), serde_json::json!(base));
    }
    match column_type {
        ColumnType::Timestamp => {
            map.insert("format".to_owned(), serde_json::json!("date-time"));
        }
        ColumnType::Date => {
            map.insert("format".to_owned(), serde_json::json!("date"));
        }
        _ => {}
    }
    Value::Object(map)
}
