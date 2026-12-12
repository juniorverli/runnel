//! CSV response decoding: header validation, bounded rows and null handling.
use super::*;

pub(super) fn validate_csv_headers(headers: &[String]) -> Result<()> {
    if headers.is_empty() || headers.iter().any(String::is_empty) {
        return Err(ExecutionError::Response);
    }
    let mut unique_headers = std::collections::BTreeSet::new();
    if headers.iter().any(|header| !unique_headers.insert(header)) {
        return Err(ExecutionError::Response);
    }
    Ok(())
}

pub(super) fn csv_record(
    headers: &[String],
    row: Vec<String>,
    null_columns: &std::collections::BTreeSet<&str>,
    null_empty_cells: bool,
    default_na_tokens: bool,
) -> Value {
    Value::Object(
        headers
            .iter()
            .zip(row)
            .map(|(header, value)| {
                let value = if (value.is_empty()
                    && (null_empty_cells || null_columns.contains(header.as_str())))
                    || (default_na_tokens && is_default_na_token(&value))
                {
                    Value::Null
                } else {
                    Value::String(value)
                };
                (header.clone(), value)
            })
            .collect(),
    )
}

/// CSV rows read one at a time, with the grammar of [`parse_csv`].
pub(super) struct CsvRows<'a> {
    pub(super) reader: &'a mut dyn PeekRead,
    pub(super) delimiter: u8,
    /// The most raw bytes one row may take.
    pub(super) row_cap: usize,
}

impl CsvRows<'_> {
    fn peek(&mut self) -> Result<Option<u8>> {
        let chunk = self
            .reader
            .fill_buf()
            .map_err(|_| ExecutionError::Response)?;
        Ok(chunk.first().copied())
    }

    pub(super) fn next_row(&mut self) -> Result<Option<Vec<String>>> {
        let mut row: Vec<Vec<u8>> = Vec::new();
        let mut field: Vec<u8> = Vec::new();
        let mut quoted = false;
        let mut closed_quote = false;
        let mut bytes = 0usize;
        loop {
            let Some(byte) = self.peek()? else {
                if quoted {
                    return Err(ExecutionError::Response);
                }
                if !field.is_empty() || !row.is_empty() || closed_quote {
                    row.push(field);
                    return csv_strings(row).map(Some);
                }
                return Ok(None);
            };
            self.reader.consume(1);
            bytes += 1;
            if bytes > self.row_cap {
                return Err(ExecutionError::Budget);
            }
            if quoted {
                if byte == b'"' {
                    if self.peek()? == Some(b'"') {
                        self.reader.consume(1);
                        bytes += 1;
                        field.push(b'"');
                        continue;
                    }
                    quoted = false;
                    closed_quote = true;
                } else {
                    field.push(byte);
                }
                continue;
            }
            let ends_row = |rows: &mut Self| -> Result<bool> {
                Ok(match byte {
                    b'\n' => true,
                    b'\r' if rows.peek()? == Some(b'\n') => {
                        rows.reader.consume(1);
                        true
                    }
                    _ => false,
                })
            };
            if closed_quote {
                if byte == self.delimiter {
                    row.push(std::mem::take(&mut field));
                    closed_quote = false;
                } else if ends_row(self)? {
                    row.push(field);
                    return csv_strings(row).map(Some);
                } else {
                    return Err(ExecutionError::Response);
                }
                continue;
            }
            if byte == b'"' {
                if field.is_empty() {
                    quoted = true;
                    continue;
                }
                return Err(ExecutionError::Response);
            }
            if byte == self.delimiter {
                row.push(std::mem::take(&mut field));
            } else if ends_row(self)? {
                row.push(field);
                return csv_strings(row).map(Some);
            } else {
                field.push(byte);
            }
        }
    }
}

pub(super) fn csv_strings(row: Vec<Vec<u8>>) -> Result<Vec<String>> {
    row.into_iter()
        .map(|field| String::from_utf8(field).map_err(|_| ExecutionError::Response))
        .collect()
}

pub(super) fn decode_csv(
    body: &[u8],
    delimiter: u8,
    null_columns: &[String],
    null_empty_cells: bool,
    default_na_tokens: bool,
    max_records: usize,
    guard: &RetainedGuard,
) -> Result<Value> {
    std::str::from_utf8(body).map_err(|_| ExecutionError::Response)?;
    // Keep the header plus at most the remaining record budget in memory.
    let rows = parse_csv(body, delimiter, max_records.saturating_add(1))?;
    let Some(headers) = rows.first().cloned() else {
        return Ok(Value::Array(Vec::new()));
    };
    validate_csv_headers(&headers)?;
    let null_columns: std::collections::BTreeSet<&str> =
        null_columns.iter().map(String::as_str).collect();
    let mut records = Vec::with_capacity(rows.len().saturating_sub(1).min(max_records));
    for row in rows.into_iter().skip(1) {
        if row.len() != headers.len() {
            return Err(ExecutionError::Response);
        }
        if records.len() >= max_records {
            return Err(ExecutionError::Budget);
        }
        let record = csv_record(
            &headers,
            row,
            &null_columns,
            null_empty_cells,
            default_na_tokens,
        );
        guard.charge_value(&record)?;
        records.push(record);
    }
    Ok(Value::Array(records))
}

pub(super) fn is_default_na_token(value: &str) -> bool {
    matches!(
        value,
        "" | "#N/A"
            | "#N/A N/A"
            | "#NA"
            | "-1.#IND"
            | "-1.#QNAN"
            | "-NaN"
            | "-nan"
            | "1.#IND"
            | "1.#QNAN"
            | "<NA>"
            | "N/A"
            | "NA"
            | "NULL"
            | "NaN"
            | "None"
            | "n/a"
            | "nan"
            | "null"
    )
}

pub(super) fn parse_csv(body: &[u8], delimiter: u8, max_rows: usize) -> Result<Vec<Vec<String>>> {
    let mut rows = Vec::new();
    let mut row = Vec::new();
    let mut field = Vec::new();
    let mut quoted = false;
    let mut closed_quote = false;
    let mut index = 0;
    while index < body.len() {
        let byte = body[index];
        if quoted {
            if byte == b'"' {
                if body.get(index + 1) == Some(&b'"') {
                    field.push(b'"');
                    index += 2;
                    continue;
                }
                quoted = false;
                closed_quote = true;
            } else {
                field.push(byte);
            }
            index += 1;
            continue;
        }
        if closed_quote {
            if byte == delimiter {
                finish_csv_field(&mut field, &mut row)?;
                closed_quote = false;
            } else if byte == b'\n' {
                finish_csv_row(&mut field, &mut row, &mut rows, max_rows)?;
                closed_quote = false;
            } else if byte == b'\r' && body.get(index + 1) == Some(&b'\n') {
                finish_csv_row(&mut field, &mut row, &mut rows, max_rows)?;
                closed_quote = false;
                index += 1;
            } else {
                return Err(ExecutionError::Response);
            }
            index += 1;
            continue;
        }
        match byte {
            b'"' if field.is_empty() => quoted = true,
            b'"' => return Err(ExecutionError::Response),
            byte if byte == delimiter => finish_csv_field(&mut field, &mut row)?,
            b'\n' => finish_csv_row(&mut field, &mut row, &mut rows, max_rows)?,
            b'\r' if body.get(index + 1) == Some(&b'\n') => {
                finish_csv_row(&mut field, &mut row, &mut rows, max_rows)?;
                index += 1;
            }
            byte => field.push(byte),
        }
        index += 1;
    }
    if quoted {
        return Err(ExecutionError::Response);
    }
    if !field.is_empty() || !row.is_empty() || closed_quote {
        finish_csv_row(&mut field, &mut row, &mut rows, max_rows)?;
    }
    rows.into_iter()
        .map(|row| {
            row.into_iter()
                .map(|field| String::from_utf8(field).map_err(|_| ExecutionError::Response))
                .collect()
        })
        .collect()
}

pub(super) fn finish_csv_field(field: &mut Vec<u8>, row: &mut Vec<Vec<u8>>) -> Result<()> {
    row.push(std::mem::take(field));
    Ok(())
}

pub(super) fn finish_csv_row(
    field: &mut Vec<u8>,
    row: &mut Vec<Vec<u8>>,
    rows: &mut Vec<Vec<Vec<u8>>>,
    max_rows: usize,
) -> Result<()> {
    if rows.len() >= max_rows {
        return Err(ExecutionError::Budget);
    }
    finish_csv_field(field, row)?;
    rows.push(std::mem::take(row));
    Ok(())
}
