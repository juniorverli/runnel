//! Reads JSON Lines objects back: the line reader of the JSON Lines dialect and the typed records
//! it gives.
//!
//! The reader is strict, because it reads only objects this crate wrote: every line is one object
//! with no whitespace between tokens and ends with a line feed (the last one too), a key is a JSON
//! string, a value is a JSON string, `null`, `true`, `false` or a number token and never an object
//! or an array, and the keys of every line are the columns of the stream's schema, in order. A
//! value must be the canonical text of its type, which the writer produced: a string where a column
//! is textual, a date, a time or a timestamp, and a bare token where it is a boolean, an integer, a
//! number or a decimal. `null` is null where the column is nullable.
use super::csv_read::{Field, held_columns, typed_value as typed_text};
use super::parquet_encoding::ParquetColumns;
use arrow_schema::DataType;
use runnel_core::execution::ExecutionError;
use serde_json::Value;

const UTF8_BOM: &[u8] = b"\xEF\xBB\xBF";

/// The lines of one JSON Lines object, read in order from its bytes.
pub(crate) struct Lines<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Lines<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, at: 0 }
    }

    /// The next line without its line feed, or `None` at the end of the object, which is the end
    /// of a line, not inside one. A blank line, a line with no line feed after it and an object
    /// that starts with a byte-order mark are errors: the dialect has none of them.
    pub(crate) fn next_line(&mut self) -> Result<Option<&'a [u8]>, ExecutionError> {
        if self.at == 0 && self.bytes.starts_with(UTF8_BOM) {
            return Err(ExecutionError::Sink);
        }
        if self.at >= self.bytes.len() {
            return Ok(None);
        }
        let rest = &self.bytes[self.at..];
        let end = rest
            .iter()
            .position(|&byte| byte == b'\n')
            .ok_or(ExecutionError::Sink)?;
        if end == 0 {
            return Err(ExecutionError::Sink);
        }
        self.at += end + 1;
        Ok(Some(&rest[..end]))
    }
}

/// One member of a line: the key with its escapes resolved, and the bytes of its value as they
/// stand in the line (a quoted string with its quotes, or a bare token).
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Entry<'a> {
    pub(crate) key: String,
    pub(crate) value: &'a [u8],
}

/// The index just after the closing quote of the string that starts at `start`. A raw control
/// character inside the string is an error, as JSON has it.
fn string_end(line: &[u8], start: usize) -> Result<usize, ExecutionError> {
    let mut at = start + 1;
    while let Some(&byte) = line.get(at) {
        match byte {
            b'"' => return Ok(at + 1),
            b'\\' => at += 2,
            0..=0x1f => return Err(ExecutionError::Sink),
            _ => at += 1,
        }
    }
    Err(ExecutionError::Sink)
}

fn json_string(raw: &[u8]) -> Result<String, ExecutionError> {
    serde_json::from_slice(raw).map_err(|_| ExecutionError::Sink)
}

/// Splits one line into its members, which are appended to `entries`. The line must be exactly
/// `{`, members separated by commas, and `}`, with no whitespace between tokens. A value is not
/// parsed here, only delimited: a quoted string up to its closing quote, or the bytes up to the
/// next comma or closing brace. A value that holds a brace or a bracket is therefore not delimited
/// as a value, and the line is refused.
pub(crate) fn parse_line<'a>(
    line: &'a [u8],
    entries: &mut Vec<Entry<'a>>,
) -> Result<(), ExecutionError> {
    if line.first() != Some(&b'{') {
        return Err(ExecutionError::Sink);
    }
    if line == b"{}" {
        return Ok(());
    }
    let mut at = 1;
    loop {
        if line.get(at) != Some(&b'"') {
            return Err(ExecutionError::Sink);
        }
        let end = string_end(line, at)?;
        let key = json_string(&line[at..end])?;
        at = end;
        if line.get(at) != Some(&b':') {
            return Err(ExecutionError::Sink);
        }
        at += 1;
        let start = at;
        if line.get(at) == Some(&b'"') {
            at = string_end(line, at)?;
        } else {
            while let Some(&byte) = line.get(at) {
                if matches!(byte, b',' | b'}') {
                    break;
                }
                at += 1;
            }
        }
        if at == start {
            return Err(ExecutionError::Sink);
        }
        entries.push(Entry {
            key,
            value: &line[start..at],
        });
        match line.get(at) {
            Some(b',') => at += 1,
            Some(b'}') => {
                at += 1;
                break;
            }
            _ => return Err(ExecutionError::Sink),
        }
    }
    if at == line.len() {
        Ok(())
    } else {
        Err(ExecutionError::Sink)
    }
}

/// Checks the keys of the first line of an object against the columns of the stream's schema: the
/// same names, in the same order, except that the optional columns added after the object was
/// written are absent. Returns which columns of the schema the line holds. A file written under
/// another schema is unsupported, not corrupt.
pub(crate) fn check_keys(
    entries: &[Entry<'_>],
    columns: &ParquetColumns,
) -> Result<Vec<bool>, ExecutionError> {
    held_columns(entries, columns, |entry, index| {
        entry.key == *columns.schema.field(index).name()
    })
}

/// The JSON value of one member in a column of `data_type`. `null` is null in a nullable column;
/// every other value must be the canonical text of its type, in the form the writer gave it.
pub(crate) fn typed_value(
    raw: &[u8],
    data_type: &DataType,
    nullable: bool,
) -> Result<Value, ExecutionError> {
    if raw == b"null" {
        return if nullable {
            Ok(Value::Null)
        } else {
            Err(ExecutionError::Sink)
        };
    }
    let textual = matches!(
        data_type,
        DataType::Utf8 | DataType::Date32 | DataType::Time64(_) | DataType::Timestamp(_, _)
    );
    if raw.first() == Some(&b'"') {
        let text = json_string(raw)?;
        return match data_type {
            DataType::Utf8 => Ok(Value::String(text)),
            // A date, a time or a timestamp is checked against its canonical text; an empty one
            // is not a date, and must not read as the null of the CSV field it is checked as.
            _ if textual && !text.is_empty() => typed_text(
                &Field {
                    text,
                    quoted: false,
                },
                data_type,
                nullable,
            ),
            _ => Err(ExecutionError::Sink),
        };
    }
    if textual {
        return Err(ExecutionError::Sink);
    }
    let text = std::str::from_utf8(raw).map_err(|_| ExecutionError::Sink)?;
    typed_text(
        &Field {
            text: text.to_owned(),
            quoted: false,
        },
        data_type,
        nullable,
    )
}

/// Visits the records of one JSON Lines object in order, each as a JSON object keyed by column
/// name, with the values the Parquet decode of the same rows gives. At most `max_records` are
/// visited; the next record is a budget error. `progress` is checked every 256 records.
pub(crate) fn visit_jsonl_records(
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
    let mut lines = Lines::new(bytes);
    let mut entries = Vec::new();
    let mut present = Vec::new();
    let mut held = 0_usize;
    let mut count = 0_usize;
    while let Some(line) = lines.next_line()? {
        if count.is_multiple_of(256) {
            progress.checkpoint()?;
        }
        if count == max_records {
            return Err(ExecutionError::Budget);
        }
        entries.clear();
        parse_line(line, &mut entries)?;
        if count == 0 {
            present = check_keys(&entries, columns)?;
            held = present.iter().filter(|is_held| **is_held).count();
        } else if entries.len() != held {
            return Err(ExecutionError::Sink);
        }
        let mut members = entries.iter();
        let mut record = serde_json::Map::new();
        for (column, is_held) in columns.schema.fields().iter().zip(&present) {
            let value = if *is_held {
                let entry = members.next().ok_or(ExecutionError::Sink)?;
                if entry.key != *column.name() {
                    return Err(ExecutionError::Sink);
                }
                typed_value(entry.value, column.data_type(), column.is_nullable())?
            } else {
                Value::Null
            };
            record.insert(column.name().clone(), value);
        }
        visit(Value::Object(record))?;
        count += 1;
    }
    // An object this crate wrote holds at least one line; an empty one is not such an object.
    if count == 0 {
        return Err(ExecutionError::Sink);
    }
    Ok(())
}

/// Decodes one JSON Lines object into records, each charged to `meter` before it is kept, so a
/// view too large for the meter fails at the record that crosses its limit.
pub(crate) fn decode_jsonl_records_with_progress(
    bytes: &[u8],
    schema: &Value,
    max_bytes: usize,
    max_records: usize,
    progress: &mut dyn runnel_core::execution::DeduplicationProgress,
    meter: &mut crate::retained::RetainedMeter,
) -> Result<Vec<Value>, ExecutionError> {
    let columns = crate::parquet_encoding::parquet_columns(schema)?;
    let mut records = Vec::new();
    visit_jsonl_records(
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
#[path = "../tests/unit/jsonl_read/tests.rs"]
mod tests;
