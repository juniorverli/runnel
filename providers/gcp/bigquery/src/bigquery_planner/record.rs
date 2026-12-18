//! Mapping source records and their metadata to BigQuery REST row values.
use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use runnel_core::mapping::RecordContext;
use runnel_core::output_contract::{
    CONTROL_COLUMNS, Cell, ChangeType, ControlValues, FieldChange, PAYLOAD_COLUMN, ReasonType,
    RowInput, canonical_json,
};
use serde_json::{Map, Value};

use crate::bigquery_planner::schema::bigquery_type;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordError {
    pub path: String,
}

impl std::fmt::Display for RecordError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "record cannot be represented in BigQuery at {}",
            self.path
        )
    }
}

impl std::error::Error for RecordError {}

/// What the control columns of one row derive from: the stream's durable context and the row's
/// absolute position in the run. The values come from `runnel_core::output_contract`, the one
/// derivation every destination uses, so a row has the raw id, generation and extraction instant
/// any other destination writes for it, and a retried attempt of the run writes the same ones.
#[derive(Clone, Debug, PartialEq)]
pub struct OutputMetadata {
    context: RecordContext,
    record_index: usize,
}

impl OutputMetadata {
    /// Use the fenced durable context of the stream. `ordinal` counts the rows this invocation
    /// stages; the rows an earlier attempt already published (`record_offset`) come before it.
    pub fn from_context(
        context: &RecordContext,
        stream_key: &str,
        ordinal: usize,
    ) -> Result<Self, RecordError> {
        let invalid = || RecordError {
            path: "/metadata/identity".into(),
        };
        if context.pipeline_id.len() > 128 || context.stream_key != stream_key {
            return Err(invalid());
        }
        let record_index = usize::try_from(context.record_offset)
            .ok()
            .and_then(|offset| offset.checked_add(ordinal))
            .ok_or_else(invalid)?;
        let metadata = Self {
            context: context.clone(),
            record_index,
        };
        // The context is judged where the values are derived; refuse an invalid one here so the
        // sink fails before any row is staged.
        metadata.derive("{}", &[])?;
        Ok(metadata)
    }

    fn derive(
        &self,
        canonical: &str,
        changes: &[FieldChange],
    ) -> Result<ControlValues, RecordError> {
        ControlValues::derive(&RowInput {
            context: Some(&self.context),
            stream_index: 0,
            record_index: self.record_index,
            canonical,
            content_identity: false,
            extracted_at: self.context.extracted_at,
            changes,
        })
        .map_err(|error| RecordError {
            path: error.path().to_owned(),
        })
    }
}

/// Convert one source record to the values expected by the BigQuery REST row
/// representation. INT64/NUMERIC values use decimal strings; JSON values stay
/// native JSON objects/arrays; timestamp values normalize to UTC.
pub fn map_record(schema: &Value, record: &Value) -> Result<Value, RecordError> {
    map_record_with(schema, record, None).map(|(mapped, _)| mapped)
}

/// [`map_record`], or (`lenient`, with the stream's key fields) as many warehouse loaders write
/// a record: fields the schema does not declare are left out, and a value an optional column
/// cannot hold is written as null and reported as a field change (`nulled`, `type_mismatch`). A key field (a primary key or the cursor, which rank
/// deduplicated rows) is never nulled: its value fails the record as before.
fn map_record_with(
    schema: &Value,
    record: &Value,
    lenient: Option<&[&str]>,
) -> Result<(Value, Vec<FieldChange>), RecordError> {
    let object = schema
        .as_object()
        .ok_or_else(|| RecordError { path: "/".into() })?;
    let properties = object
        .get("properties")
        .and_then(Value::as_object)
        .ok_or_else(|| RecordError {
            path: "/properties".into(),
        })?;
    let source = record
        .as_object()
        .ok_or_else(|| RecordError { path: "/".into() })?;
    let required = object
        .get("required")
        .and_then(Value::as_array)
        .map(|fields| fields.iter().filter_map(Value::as_str).collect::<Vec<_>>())
        .unwrap_or_default();
    for name in source.keys() {
        if lenient.is_none() && !properties.contains_key(name) {
            return Err(RecordError {
                path: format!("/{}", escape_pointer(name)),
            });
        }
    }
    let mut mapped = Map::new();
    let mut changes = Vec::new();
    for (name, property) in properties {
        let Some(value) = source.get(name) else {
            if required.contains(&name.as_str()) {
                return Err(RecordError {
                    path: format!("/{}", escape_pointer(name)),
                });
            }
            continue;
        };
        let (kind, nullable) = bigquery_type(schema, property).ok_or_else(|| RecordError {
            path: format!("/properties/{}", escape_pointer(name)),
        })?;
        match map_value(kind, nullable, value) {
            Ok(value) => {
                mapped.insert(name.clone(), value);
            }
            Err(())
                if lenient.is_some_and(|keys| !keys.contains(&name.as_str()))
                    && !required.contains(&name.as_str()) =>
            {
                changes.push(FieldChange {
                    field_name: name.clone(),
                    change_type: ChangeType::Nulled,
                    reason_type: ReasonType::TypeMismatch,
                });
            }
            Err(()) => {
                return Err(RecordError {
                    path: format!("/{}", escape_pointer(name)),
                });
            }
        }
    }
    Ok((Value::Object(mapped), changes))
}

/// Add the columns of the output contract to a natively mapped record: an optional value its
/// column cannot hold is nulled and recorded in the metadata, except for `key_fields`. Rows
/// preserve the complete original source record in `_runnel_record_json` as its lossless JSON text,
/// including undeclared and nulled values and the exact number tokens that BigQuery's native JSON
/// cannot always represent.
pub fn map_output_record(
    source_schema: &Value,
    record: &Value,
    metadata: &OutputMetadata,
    key_fields: &[&str],
) -> Result<Value, RecordError> {
    let (mut mapped, changes) = map_record_with(source_schema, record, Some(key_fields))?;
    let row = mapped
        .as_object_mut()
        .expect("record mapper returns object");
    // Source names reserved by generated columns are refused, including when undeclared:
    // otherwise a reader could mistake source data for destination metadata.
    if let Some(name) = record.as_object().and_then(|source| {
        CONTROL_COLUMNS
            .iter()
            .map(|column| column.name)
            .chain(Some(PAYLOAD_COLUMN))
            .find(|name| source.contains_key(*name))
    }) {
        return Err(RecordError {
            path: format!("/{}", escape_pointer(name)),
        });
    }
    let canonical = canonical_json(record).map_err(|_| RecordError {
        path: format!("/{PAYLOAD_COLUMN}"),
    })?;
    let control = metadata.derive(&canonical, &changes)?;
    // The payload is text in BigQuery: its JSON type would round a number past a double.
    row.insert(
        PAYLOAD_COLUMN.into(),
        Value::String(control.payload.clone()),
    );
    for (column, cell) in control.cells() {
        let value = match cell {
            Cell::Text(text) => Value::String(text),
            Cell::Timestamp(at) => {
                normalize_timestamp(&at.to_rfc3339()).ok_or_else(|| RecordError {
                    path: format!("/{}", column.name),
                })?
            }
            Cell::Integer(number) => number
                .map(|number| Value::String(number.to_string()))
                .unwrap_or(Value::Null),
            Cell::Json(text) => serde_json::from_str(&text).map_err(|_| RecordError {
                path: format!("/{}", column.name),
            })?,
        };
        row.insert(column.name.to_owned(), value);
    }
    Ok(mapped)
}

fn map_value(kind: &str, nullable: bool, value: &Value) -> Result<Value, ()> {
    if value.is_null() {
        return if nullable { Ok(Value::Null) } else { Err(()) };
    }
    match kind {
        "STRING" => value
            .as_str()
            .map(|value| Value::String(value.to_owned()))
            .ok_or(()),
        "INT64" => value
            .as_i64()
            .map(|value| Value::String(value.to_string()))
            .or_else(|| {
                value
                    .as_u64()
                    .filter(|value| *value <= i64::MAX as u64)
                    .map(|value| Value::String(value.to_string()))
            })
            .ok_or(()),
        "NUMERIC" => value
            .as_number()
            .and_then(|number| bigquery_numeric(&number.to_string()))
            .map(Value::String)
            .ok_or(()),
        "BOOL" => value.as_bool().map(Value::Bool).ok_or(()),
        "DATE" => value
            .as_str()
            .and_then(|value| NaiveDate::parse_from_str(value, "%Y-%m-%d").ok())
            .map(|value| Value::String(value.format("%Y-%m-%d").to_string()))
            .ok_or(()),
        "TIME" => value
            .as_str()
            .and_then(parse_time)
            .map(|value| Value::String(value.format("%H:%M:%S%.f").to_string()))
            .ok_or(()),
        "DATETIME" => value
            .as_str()
            .and_then(parse_datetime)
            .map(|value| Value::String(value.format("%Y-%m-%d %H:%M:%S%.f").to_string()))
            .ok_or(()),
        "TIMESTAMP" => value.as_str().and_then(normalize_timestamp).ok_or(()),
        "JSON" => Ok(value.clone()),
        _ => Err(()),
    }
}

/// A JSON number as BigQuery `NUMERIC` text, as `CAST(.. AS NUMERIC)` makes it: the fraction
/// rounded half away from zero to 9 digits; `None` past 29 integer digits (or for text that is
/// not a decimal number).
fn bigquery_numeric(value: &str) -> Option<String> {
    let (negative, unsigned) = match value.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, value.strip_prefix('+').unwrap_or(value)),
    };
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(index) => (
            &unsigned[..index],
            unsigned[index + 1..].parse::<i64>().ok()?,
        ),
        None => (unsigned, 0),
    };
    let mut pieces = mantissa.split('.');
    let whole = pieces.next().unwrap_or_default();
    let fraction = pieces.next().unwrap_or_default();
    if pieces.next().is_some()
        || (whole.is_empty() && fraction.is_empty())
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    let mut digits = format!("{whole}{fraction}").into_bytes();
    // The decimal point's position in `digits`, moved by the exponent (bounded: beyond 29
    // integer digits the value does not fit, and far below 1e-9 it rounds to zero).
    let point = i64::try_from(whole.len()).ok()?.checked_add(exponent)?;
    let length = i64::try_from(digits.len()).ok()?;
    if point > 64 + length {
        return None;
    }
    if point < -64 {
        return Some("0".to_owned());
    }
    if point < 0 {
        let mut padded = vec![b'0'; usize::try_from(-point).ok()?];
        padded.extend(digits);
        digits = padded;
    }
    let point = usize::try_from(point.max(0)).ok()?;
    if point > digits.len() {
        digits.resize(point, b'0');
    }
    let (integer, fraction) = digits.split_at(point);
    let mut kept = integer.to_vec();
    kept.extend(fraction.iter().take(9));
    let scale = fraction.len().min(9);
    if fraction.get(9).is_some_and(|digit| *digit >= b'5') {
        // Add one unit in the last kept place, carrying.
        let mut position = kept.len();
        loop {
            if position == 0 {
                kept.insert(0, b'1');
                break;
            }
            position -= 1;
            if kept[position] == b'9' {
                kept[position] = b'0';
            } else {
                kept[position] += 1;
                break;
            }
        }
    }
    let (integer, fraction) = kept.split_at(kept.len() - scale);
    let integer = std::str::from_utf8(integer).ok()?.trim_start_matches('0');
    let fraction = std::str::from_utf8(fraction).ok()?.trim_end_matches('0');
    if integer.len() > 29 {
        return None;
    }
    let integer = if integer.is_empty() { "0" } else { integer };
    let zero = integer == "0" && fraction.is_empty();
    let mut text = String::new();
    if negative && !zero {
        text.push('-');
    }
    text.push_str(integer);
    if !fraction.is_empty() {
        text.push('.');
        text.push_str(fraction);
    }
    Some(text)
}

fn parse_time(value: &str) -> Option<NaiveTime> {
    NaiveTime::parse_from_str(value, "%H:%M:%S%.f")
        .or_else(|_| NaiveTime::parse_from_str(value, "%H:%M:%S"))
        .ok()
}

fn parse_datetime(value: &str) -> Option<NaiveDateTime> {
    NaiveDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M:%S%.f")
        .or_else(|_| NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f"))
        .or_else(|_| NaiveDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M:%S"))
        .or_else(|_| NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S"))
        .ok()
}

fn normalize_timestamp(value: &str) -> Option<Value> {
    let timestamp = DateTime::parse_from_rfc3339(value)
        .ok()?
        .with_timezone(&Utc);
    if !(1..=9999).contains(&timestamp.year()) {
        return None;
    }
    Some(Value::String(
        timestamp.format("%Y-%m-%d %H:%M:%S%.f").to_string(),
    ))
}

fn escape_pointer(value: &str) -> String {
    value.replace('~', "~0").replace('/', "~1")
}

#[cfg(test)]
#[path = "../../tests/unit/bigquery_planner/record/tests.rs"]
mod tests;
