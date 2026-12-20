//! Reads CSV objects back: the RFC 4180 reader of the CSV dialect and the typed records it gives.
//!
//! The reader is strict, because it reads only objects this crate wrote: records end with CRLF, a
//! quote may appear only as the first byte of a quoted field, an unquoted field may not hold a
//! quote, and a value must be the canonical text of its type, which the writer produced. An empty
//! unquoted field is null where the column is nullable. A quoted field is a string; a quoted field
//! of any other type is an error. The header row must name the columns of the stream's schema, in
//! order.
use super::decimal;
use super::parquet_encoding::ParquetColumns;
use arrow_schema::{DataType, TimeUnit};
use runnel_core::execution::ExecutionError;
use serde_json::Value;

const UTF8_BOM: &[u8] = b"\xEF\xBB\xBF";

/// One parsed field: its text with the quotes removed and doubled quotes folded, and whether it
/// was quoted.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Field {
    pub(crate) text: String,
    pub(crate) quoted: bool,
}

/// The records of one CSV object, read in order from its bytes.
pub(crate) struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, at: 0 }
    }

    /// Parses the next record into `fields`, which is cleared first. Returns `false` at the end of
    /// the object, which is the end of a record, not inside one.
    pub(crate) fn next_record(&mut self, fields: &mut Vec<Field>) -> Result<bool, ExecutionError> {
        fields.clear();
        // The dialect has no byte-order mark, so an object that starts with one is not a CSV object
        // this crate wrote.
        if self.at == 0 && self.bytes.starts_with(UTF8_BOM) {
            return Err(ExecutionError::Sink);
        }
        if self.at >= self.bytes.len() {
            return Ok(false);
        }
        loop {
            fields.push(self.next_field()?);
            match self.bytes.get(self.at) {
                Some(b',') => self.at += 1,
                Some(b'\r') if self.bytes.get(self.at + 1) == Some(&b'\n') => {
                    self.at += 2;
                    return Ok(true);
                }
                _ => return Err(ExecutionError::Sink),
            }
        }
    }

    fn next_field(&mut self) -> Result<Field, ExecutionError> {
        let bytes = self.bytes;
        if bytes.get(self.at) == Some(&b'"') {
            self.at += 1;
            let mut text = Vec::new();
            loop {
                let rest = &bytes[self.at..];
                let quote = rest
                    .iter()
                    .position(|&byte| byte == b'"')
                    .ok_or(ExecutionError::Sink)?;
                text.extend_from_slice(&rest[..quote]);
                self.at += quote + 1;
                if bytes.get(self.at) == Some(&b'"') {
                    text.push(b'"');
                    self.at += 1;
                } else {
                    break;
                }
            }
            return Ok(Field {
                text: utf8(text)?,
                quoted: true,
            });
        }
        let start = self.at;
        while let Some(&byte) = bytes.get(self.at) {
            match byte {
                b',' | b'\r' => break,
                // A writer quotes a field that holds a quote, a line feed or a NUL, so an
                // unquoted one is not canonical.
                b'"' | b'\n' | 0 => return Err(ExecutionError::Sink),
                _ => self.at += 1,
            }
        }
        Ok(Field {
            text: utf8(bytes[start..self.at].to_vec())?,
            quoted: false,
        })
    }
}

fn utf8(bytes: Vec<u8>) -> Result<String, ExecutionError> {
    String::from_utf8(bytes).map_err(|_| ExecutionError::Sink)
}

/// Which columns of the stream's schema an object holds, when it holds them in the schema's order
/// and misses only columns the schema declares nullable: `held` yields what the object names (a
/// header field, a key, a file column), and `is_column(named, index)` says whether it names column
/// `index` of the schema. The columns it misses are the optional columns added to the view after
/// the object was written, and read as null; the same rule the Parquet reader applies. Any other
/// difference (a column removed, renamed, reordered, or a required one missing) is unsupported,
/// not corrupt.
pub(crate) fn held_columns<H>(
    held: impl IntoIterator<Item = H>,
    columns: &ParquetColumns,
    is_column: impl Fn(&H, usize) -> bool,
) -> Result<Vec<bool>, ExecutionError> {
    let mut held = held.into_iter().peekable();
    let mut present = Vec::with_capacity(columns.schema.fields().len());
    for (index, column) in columns.schema.fields().iter().enumerate() {
        if held.peek().is_some_and(|named| is_column(named, index)) {
            held.next();
            present.push(true);
        } else if column.is_nullable() {
            present.push(false);
        } else {
            return Err(ExecutionError::Unsupported);
        }
    }
    if held.next().is_none() {
        Ok(present)
    } else {
        Err(ExecutionError::Unsupported)
    }
}

/// Checks the header row of an object against the columns of the stream's schema: the same names,
/// in the same order, except that the optional columns added after the object was written are
/// absent. Returns which columns of the schema the header holds. A file written under another
/// schema is unsupported, not corrupt.
pub(crate) fn check_header(
    fields: &[Field],
    columns: &ParquetColumns,
) -> Result<Vec<bool>, ExecutionError> {
    held_columns(fields, columns, |field, index| {
        field.text == *columns.schema.field(index).name()
    })
}

/// The JSON value of one field in a column of `data_type`. An empty unquoted field is null in a
/// nullable column; every other value must be the canonical text of its type.
pub(crate) fn typed_value(
    field: &Field,
    data_type: &DataType,
    nullable: bool,
) -> Result<Value, ExecutionError> {
    if !field.quoted && field.text.is_empty() {
        return if nullable {
            Ok(Value::Null)
        } else {
            Err(ExecutionError::Sink)
        };
    }
    if matches!(data_type, DataType::Utf8) {
        return Ok(Value::String(field.text.clone()));
    }
    if field.quoted {
        return Err(ExecutionError::Sink);
    }
    let text = field.text.as_str();
    let canonical = |value: String| {
        if value == text {
            Ok(Value::String(value))
        } else {
            Err(ExecutionError::Sink)
        }
    };
    match data_type {
        DataType::Boolean => match text {
            "true" => Ok(Value::Bool(true)),
            "false" => Ok(Value::Bool(false)),
            _ => Err(ExecutionError::Sink),
        },
        DataType::Int64 => {
            let value: i64 = text.parse().map_err(|_| ExecutionError::Sink)?;
            if value.to_string() == text {
                Ok(Value::from(value))
            } else {
                Err(ExecutionError::Sink)
            }
        }
        DataType::Float64 => {
            let value: f64 = text.parse().map_err(|_| ExecutionError::Sink)?;
            if value.to_string() != text {
                return Err(ExecutionError::Sink);
            }
            serde_json::Number::from_f64(value)
                .map(Value::Number)
                .ok_or(ExecutionError::Sink)
        }
        DataType::Decimal128(precision, scale) => {
            let scale = u8::try_from(*scale).map_err(|_| ExecutionError::Sink)?;
            let unscaled =
                decimal::to_unscaled(text, *precision, scale).map_err(|_| ExecutionError::Sink)?;
            if decimal::to_text(unscaled, scale) != text {
                return Err(ExecutionError::Sink);
            }
            serde_json::from_str::<Value>(text).map_err(|_| ExecutionError::Sink)
        }
        DataType::Date32 => {
            let date = chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d")
                .map_err(|_| ExecutionError::Sink)?;
            canonical(date.format("%Y-%m-%d").to_string())
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let time = chrono::NaiveTime::parse_from_str(text, "%H:%M:%S%.f")
                .map_err(|_| ExecutionError::Sink)?;
            canonical(time.to_string())
        }
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
            let parsed =
                chrono::DateTime::parse_from_rfc3339(text).map_err(|_| ExecutionError::Sink)?;
            let micros = parsed.with_timezone(&chrono::Utc).timestamp_micros();
            let instant =
                chrono::DateTime::from_timestamp_micros(micros).ok_or(ExecutionError::Sink)?;
            canonical(instant.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
        }
        _ => Err(ExecutionError::Sink),
    }
}

/// Visits the records of one CSV object in order, each as a JSON object keyed by column name, with
/// the values the Parquet decode of the same rows gives. At most `max_records` are visited; the
/// next record is a budget error. `progress` is checked every 256 records.
pub(crate) fn visit_csv_records(
    bytes: &[u8],
    columns: &ParquetColumns,
    max_bytes: usize,
    max_records: usize,
    progress: &mut dyn runnel_core::execution::DeduplicationProgress,
    visit: &mut dyn FnMut(Value) -> Result<(), ExecutionError>,
) -> Result<(), ExecutionError> {
    if bytes.len() > max_bytes || max_records == 0 {
        return Err(ExecutionError::Budget);
    }
    let mut reader = Reader::new(bytes);
    let mut fields = Vec::new();
    if !reader.next_record(&mut fields)? {
        return Err(ExecutionError::Sink);
    }
    let present = check_header(&fields, columns)?;
    let held = present.iter().filter(|is_held| **is_held).count();
    let mut count = 0_usize;
    while reader.next_record(&mut fields)? {
        if count.is_multiple_of(256) {
            progress.checkpoint()?;
        }
        if count == max_records {
            return Err(ExecutionError::Budget);
        }
        if fields.len() != held {
            return Err(ExecutionError::Sink);
        }
        let mut cells = fields.iter();
        let mut record = serde_json::Map::new();
        for (column, is_held) in columns.schema.fields().iter().zip(&present) {
            let value = if *is_held {
                let field = cells.next().ok_or(ExecutionError::Sink)?;
                typed_value(field, column.data_type(), column.is_nullable())?
            } else {
                Value::Null
            };
            record.insert(column.name().clone(), value);
        }
        visit(Value::Object(record))?;
        count += 1;
    }
    Ok(())
}

/// Decodes one CSV object into records, each charged to `meter` before it is kept, so a view too
/// large for the meter fails at the record that crosses its limit.
pub(crate) fn decode_csv_records_with_progress(
    bytes: &[u8],
    schema: &Value,
    max_bytes: usize,
    max_records: usize,
    progress: &mut dyn runnel_core::execution::DeduplicationProgress,
    meter: &mut crate::retained::RetainedMeter,
) -> Result<Vec<Value>, ExecutionError> {
    let columns = crate::parquet_encoding::parquet_columns(schema)?;
    let mut records = Vec::new();
    visit_csv_records(
        bytes,
        &columns,
        max_bytes,
        max_records,
        progress,
        &mut |record| {
            meter.charge(runnel_core::execution::retained_value_bytes(&record))?;
            records.push(record);
            Ok(())
        },
    )?;
    Ok(records)
}

#[cfg(test)]
#[path = "../tests/unit/csv_read/tests.rs"]
mod tests;
