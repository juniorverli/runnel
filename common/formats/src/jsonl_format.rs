//! The JSON Lines part format: one JSON object per record, one record per line.
//!
//! The dialect is fixed and not configurable: UTF-8 without a byte-order mark, one object per line
//! with no whitespace between tokens, each line ended by a line feed (`\n`, never CRLF), and no
//! header. The keys of every object are the columns of the same list as Parquet's and CSV's, in
//! that order: the schema's scalar columns, which include the control columns of the output
//! contract, then `_runnel_record_json`. Every column is a key on every line, a null included, so a
//! line never leaves a column out.
//!
//! How each logical type is encoded (the reader reverses each row of this table, and the same row
//! holds for CSV where it says "canonical text"):
//!
//! | Column type | Encoding |
//! | --- | --- |
//! | boolean | `true` or `false` |
//! | integer (64-bit) | a JSON number of its decimal digits, whatever its size: a value past 2^53 keeps every digit, so a reader must parse integers exactly (the payload's numbers need the same care) |
//! | number (binary64) | a JSON number: the shortest text that reads back to the same binary64 value, never an exponent; NaN and infinity are refused |
//! | exact decimal | a JSON number with exactly `scale` fraction digits (`12.50`): the unscaled integer, so no digit is lost |
//! | string | a JSON string (RFC 8259 escapes: `"`, `\`, the control characters below U+0020, and nothing else; non-ASCII characters are written as UTF-8) |
//! | date | a JSON string, `YYYY-MM-DD` |
//! | time | a JSON string, `HH:MM:SS` with a fraction of 3 or 6 digits only when it is not zero |
//! | timestamp | a JSON string, RFC 3339 in UTC with a `Z` suffix and 0, 3 or 6 fraction digits |
//! | object or array value | a JSON string of its JSON text (the column is a string column, as it is in every format) |
//! | `_runnel_record_json`, `_runnel_metadata_json` | a JSON string of the JSON text, not an embedded value (see below) |
//! | null | `null` (an empty string is `""`, so the two stay apart) |
//!
//! The payload and the metadata are strings, not embedded objects. The payload is the record exactly
//! as the source sent it, with its key order and the spelling of its number tokens: an embedded
//! object would be read and written again by every JSON tool, and that can change the text (a number
//! past a double, an exponent, the key order), so the column would no longer be the record. As a
//! string it is byte-exact, it has the type the column has in Parquet, Avro, CSV and ORC, a loader
//! sees one type for the column on every line, and a reader reverses it by parsing the string. The
//! cost is a second parse for a reader that wants the fields.
//!
//! The bytes are a function of the records alone: the writer holds no map, no clock and no random
//! value, the keys come from the column list, and each value is formatted by one rule above. A
//! retry, or a migration that rewrites a part, writes the same bytes. A JSON Lines file has no
//! schema of its own, so its reader takes the names and types from the stream's schema and checks
//! the keys of every line against them.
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

/// The line terminator: a line feed.
pub(crate) const RECORD_END: u8 = b'\n';

/// Appends `text` as one JSON string: in double quotes, with `"`, `\` and the control characters
/// below U+0020 escaped and every other character written as UTF-8. The escapes are the shortest
/// the RFC gives (`\n`, `\t`, `\r`, `\b`, `\f`) or `\u00xx` in lower case, so one text has one
/// spelling.
pub(crate) fn push_json_string(out: &mut Vec<u8>, text: &str) -> Result<(), ExecutionError> {
    serde_json::to_writer(&mut *out, text).map_err(|_| ExecutionError::Sink)
}

/// The text of each column name followed by a colon, as a key is written: `"name":`.
pub(crate) fn key_prefixes(columns: &ParquetColumns) -> Result<Vec<Vec<u8>>, ExecutionError> {
    columns
        .schema
        .fields()
        .iter()
        .map(|field| {
            let mut key = Vec::with_capacity(field.name().len() + 3);
            push_json_string(&mut key, field.name())?;
            key.push(b':');
            Ok(key)
        })
        .collect()
}

/// Appends the value of `row` in `array`. A null is `null`. Each other value is written as the
/// table of the module says, from the canonical text of its Arrow type, which the Parquet decode
/// of the same row gives.
fn push_value(
    out: &mut Vec<u8>,
    array: &dyn Array,
    data_type: &DataType,
    row: usize,
) -> Result<(), ExecutionError> {
    if array.is_null(row) {
        out.extend_from_slice(b"null");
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
        DataType::Utf8 => push_json_string(out, downcast::<StringArray>(array)?.value(row))?,
        DataType::Date32 => {
            let days = downcast::<arrow_array::Date32Array>(array)?.value(row);
            let date = date_from_days(days).ok_or(ExecutionError::Sink)?;
            write!(out, "\"{}\"", date.format("%Y-%m-%d")).map_err(|_| ExecutionError::Sink)?;
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let micros = downcast::<Time64MicrosecondArray>(array)?.value(row);
            let time = time_from_micros(micros).ok_or(ExecutionError::Sink)?;
            write!(out, "\"{time}\"").map_err(|_| ExecutionError::Sink)?;
        }
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
            let micros = downcast::<TimestampMicrosecondArray>(array)?.value(row);
            let timestamp =
                chrono::DateTime::from_timestamp_micros(micros).ok_or(ExecutionError::Sink)?;
            out.push(b'"');
            out.extend_from_slice(
                timestamp
                    .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
                    .as_bytes(),
            );
            out.push(b'"');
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

/// Appends one line per record of `batch`: `{`, each column as its key and its value in column
/// order, separated by commas, `}` and a line feed. `keys` is [`key_prefixes`] of the batch's columns.
pub(crate) fn push_rows(
    out: &mut Vec<u8>,
    keys: &[Vec<u8>],
    batch: &RecordBatch,
) -> Result<(), ExecutionError> {
    let schema = batch.schema();
    if keys.len() != schema.fields().len() {
        return Err(ExecutionError::Sink);
    }
    for row in 0..batch.num_rows() {
        out.push(b'{');
        for (index, ((array, field), key)) in batch
            .columns()
            .iter()
            .zip(schema.fields())
            .zip(keys)
            .enumerate()
        {
            if index > 0 {
                out.push(b',');
            }
            out.extend_from_slice(key);
            push_value(out, array.as_ref(), field.data_type(), row)?;
        }
        out.push(b'}');
        out.push(RECORD_END);
    }
    Ok(())
}

/// The JSON Lines part format: the column list of each stream, and each part written as its
/// records arrive.
pub struct JsonlFormat {
    columns: ByStream<ParquetColumns>,
}

/// A stream's JSON Lines part: the bytes of every line written so far.
///
/// Its memory is the CSV part's: the encoded lines of the open part, which the sink flushes at the
/// record and size limits of a part and counts against the aggregate buffer limit through
/// [`PartFormat::retained_bytes`]. A page reaches the part in slices of at most 256 KiB of record
/// JSON, each converted to one Arrow batch whose lines are appended before the batch is dropped, so
/// nothing else grows with the run.
#[derive(Default)]
pub struct JsonlPart {
    part: usize,
    pub(crate) counters: PartCounters,
    encoded: Vec<u8>,
}

impl sealed::Sealed for JsonlFormat {}

impl PartFormat for JsonlFormat {
    type Part = JsonlPart;
    type Prepared = RecordBatch;
    const EXTENSION: &'static str = "jsonl";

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

    fn part_number(part: &JsonlPart) -> usize {
        part.part
    }

    fn counts(part: &JsonlPart) -> (usize, usize) {
        (part.counters.records, part.counters.bytes)
    }

    fn counters(part: &mut JsonlPart) -> PartCountersMut<'_> {
        PartCountersMut(&mut part.counters)
    }

    fn retained_bytes(part: &JsonlPart) -> usize {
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
        state: &mut JsonlPart,
        batch: RecordBatch,
    ) -> Result<(), ExecutionError> {
        let keys = key_prefixes(self.columns.of(stream_index))?;
        // Lines are appended to the part as they are made. A line that fails leaves the part
        // with the lines before it; the failed page fails the run, so the part is never staged.
        push_rows(&mut state.encoded, &keys, &batch)
    }

    fn finish_part(
        part: &mut JsonlPart,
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

    fn next_part(part: JsonlPart) -> JsonlPart {
        JsonlPart {
            part: part.part + 1,
            ..JsonlPart::default()
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/jsonl_format/tests.rs"]
mod tests;
