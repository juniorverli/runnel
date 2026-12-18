//! The CSV part format: RFC 4180 text with one header row, then one row per record.
//!
//! The dialect is fixed and not configurable: comma separator, double-quote quoting with doubled
//! quotes, CRLF after every row, UTF-8 without a byte-order mark. A null is an empty field with no
//! quotes; an empty string is a quoted empty field (`""`). Every typed value is written as the
//! canonical text its Parquet column decodes to, so the rows read back to the records Parquet
//! gives. The columns come from the same list as Parquet's: the schema's scalar columns in order,
//! then `_runnel_record_json`. A CSV file has no schema of its own, so its reader takes the names and
//! types from the stream's schema and checks the header row against them.
use super::decimal;
use super::decode::{date_from_days, time_from_micros};
use super::format_sink::{PartCountersMut, PartFormat, PartIdentity, sealed};
use super::parquet_encoding::{ParquetColumns, parquet_batch, parquet_columns};
use super::parts::{ByStream, PartCounters};
use arrow_array::{
    Array, BooleanArray, Decimal128Array, Float64Array, Int64Array, RecordBatch, StringArray,
    Time64MicrosecondArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, TimeUnit};
use runnel_core::execution::{Compression, DestinationConfig, ExecutionError};
use serde_json::Value;
use std::io::Write as _;

/// The row terminator: CRLF, the line break RFC 4180 defines.
pub(crate) const RECORD_END: &[u8] = b"\r\n";

/// Appends `text` as one field. The field is quoted only when it must be: when it is empty, which
/// would otherwise read as a null, or when it holds a comma, a double quote, a CR, an LF or a NUL.
/// Each double quote inside is doubled. Every other byte is written as it is.
pub(crate) fn push_text_field(out: &mut Vec<u8>, text: &str) {
    let quoted = text.is_empty()
        || text
            .bytes()
            .any(|byte| matches!(byte, b',' | b'"' | b'\r' | b'\n' | 0));
    if !quoted {
        out.extend_from_slice(text.as_bytes());
        return;
    }
    out.push(b'"');
    for byte in text.bytes() {
        if byte == b'"' {
            out.push(b'"');
        }
        out.push(byte);
    }
    out.push(b'"');
}

/// The header row: the column names, in column order.
pub(crate) fn push_header(out: &mut Vec<u8>, columns: &ParquetColumns) {
    for (index, field) in columns.schema.fields().iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        push_text_field(out, field.name());
    }
    out.extend_from_slice(RECORD_END);
}

/// Appends the cell of `row` in `array`. A null appends nothing, so the field is empty and
/// unquoted. Each other value is the canonical text of its Arrow type, the text the Parquet decode
/// produces.
fn push_cell(
    out: &mut Vec<u8>,
    array: &dyn Array,
    data_type: &DataType,
    row: usize,
) -> Result<(), ExecutionError> {
    if array.is_null(row) {
        return Ok(());
    }
    match data_type {
        DataType::Boolean => {
            let value = downcast::<BooleanArray>(array)?.value(row);
            out.extend_from_slice(if value { b"true" } else { b"false" });
        }
        DataType::Int64 => {
            let value = downcast::<Int64Array>(array)?.value(row);
            write!(out, "{value}").map_err(|_| ExecutionError::Sink)?;
        }
        DataType::Float64 => {
            // Rust prints the shortest text that reads back to the same binary64 value.
            let value = downcast::<Float64Array>(array)?.value(row);
            if !value.is_finite() {
                return Err(ExecutionError::Sink);
            }
            write!(out, "{value}").map_err(|_| ExecutionError::Sink)?;
        }
        DataType::Decimal128(_, scale) => {
            let unscaled = downcast::<Decimal128Array>(array)?.value(row);
            let scale = u8::try_from(*scale).map_err(|_| ExecutionError::Sink)?;
            out.extend_from_slice(decimal::to_text(unscaled, scale).as_bytes());
        }
        DataType::Utf8 => push_text_field(out, downcast::<StringArray>(array)?.value(row)),
        DataType::Date32 => {
            let days = downcast::<arrow_array::Date32Array>(array)?.value(row);
            let date = date_from_days(days).ok_or(ExecutionError::Sink)?;
            write!(out, "{}", date.format("%Y-%m-%d")).map_err(|_| ExecutionError::Sink)?;
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let micros = downcast::<Time64MicrosecondArray>(array)?.value(row);
            let time = time_from_micros(micros).ok_or(ExecutionError::Sink)?;
            write!(out, "{time}").map_err(|_| ExecutionError::Sink)?;
        }
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
            let micros = downcast::<TimestampMicrosecondArray>(array)?.value(row);
            let timestamp =
                chrono::DateTime::from_timestamp_micros(micros).ok_or(ExecutionError::Sink)?;
            out.extend_from_slice(
                timestamp
                    .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
                    .as_bytes(),
            );
        }
        _ => return Err(ExecutionError::Sink),
    }
    Ok(())
}

fn downcast<T: 'static>(array: &dyn Array) -> Result<&T, ExecutionError> {
    array
        .as_any()
        .downcast_ref::<T>()
        .ok_or(ExecutionError::Sink)
}

/// Appends one row per record of `batch`, each field after a comma and each row ended by CRLF.
pub(crate) fn push_rows(out: &mut Vec<u8>, batch: &RecordBatch) -> Result<(), ExecutionError> {
    let schema = batch.schema();
    for row in 0..batch.num_rows() {
        for (index, (array, field)) in batch.columns().iter().zip(schema.fields()).enumerate() {
            if index > 0 {
                out.push(b',');
            }
            push_cell(out, array.as_ref(), field.data_type(), row)?;
        }
        out.extend_from_slice(RECORD_END);
    }
    Ok(())
}

/// The CSV part format: the column list of each stream, and each part written as its records
/// arrive.
pub struct CsvFormat {
    columns: ByStream<ParquetColumns>,
}

/// A stream's CSV part: the bytes of the header and of every row written so far.
#[derive(Default)]
pub struct CsvPart {
    part: usize,
    pub(crate) counters: PartCounters,
    encoded: Vec<u8>,
}

impl sealed::Sealed for CsvFormat {}

impl PartFormat for CsvFormat {
    type Part = CsvPart;
    type Prepared = RecordBatch;
    const EXTENSION: &'static str = "csv";

    fn new(json_schema: &Value) -> Result<Self, ExecutionError> {
        Ok(Self {
            columns: ByStream::new(parquet_columns(json_schema)?),
        })
    }

    fn with_destination_streams(
        mut self,
        destination: &DestinationConfig,
    ) -> Result<Self, ExecutionError> {
        // The dialect has no compression of its own; the destination contract refuses other codecs
        // before this point, and a direct caller gets the same refusal here.
        if !matches!(
            destination.compression,
            Compression::Default | Compression::None
        ) {
            return Err(ExecutionError::Configuration);
        }
        self.columns = self.columns.with_streams(destination, parquet_columns)?;
        Ok(self)
    }

    fn part_number(part: &CsvPart) -> usize {
        part.part
    }

    fn counts(part: &CsvPart) -> (usize, usize) {
        (part.counters.records, part.counters.bytes)
    }

    fn counters(part: &mut CsvPart) -> PartCountersMut<'_> {
        PartCountersMut(&mut part.counters)
    }

    fn retained_bytes(part: &CsvPart) -> usize {
        part.encoded.capacity()
    }

    fn prepare(
        &self,
        stream_index: usize,
        records: &[Value],
    ) -> Result<RecordBatch, ExecutionError> {
        let columns = self.columns.of(stream_index);
        parquet_batch(&columns.schema, &columns.fields, records)
    }

    fn append(
        &self,
        _identity: &PartIdentity<'_>,
        stream_index: usize,
        state: &mut CsvPart,
        batch: RecordBatch,
    ) -> Result<(), ExecutionError> {
        // The header is the first thing a part holds, so an empty buffer takes it.
        if state.encoded.is_empty() {
            push_header(&mut state.encoded, self.columns.of(stream_index));
        }
        push_rows(&mut state.encoded, &batch)
    }

    fn finish_part(
        part: &mut CsvPart,
        other_retained: usize,
        peak: &mut usize,
    ) -> Result<Option<Vec<u8>>, ExecutionError> {
        if part.counters.records == 0 {
            return Ok(None);
        }
        let data = std::mem::take(&mut part.encoded);
        *peak = (*peak).max(other_retained.saturating_add(data.capacity()));
        Ok(Some(data))
    }

    fn next_part(part: CsvPart) -> CsvPart {
        CsvPart {
            part: part.part + 1,
            ..CsvPart::default()
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/csv_format/tests.rs"]
mod tests;
