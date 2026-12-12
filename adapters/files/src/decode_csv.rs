//! CSV object decoder for the `files` source family.

use std::io::Cursor;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use serde_json::Value;

use crate::columns::Declared;
use crate::decode::{DecodeBudget, DecodeError};
use crate::decode_tabular::{
    TableData, parse_scalar_cell, table_to_batches, table_to_declared_batches,
};
use crate::format::FormatOptions;

pub(crate) fn decode_csv(
    bytes: Vec<u8>,
    stream: Option<&SchemaRef>,
    options: &FormatOptions,
    budget: DecodeBudget,
) -> Result<(SchemaRef, Vec<RecordBatch>), DecodeError> {
    let held = bytes.len();
    let table = parse_csv(&bytes, options.delimiter, budget)?;
    table_to_batches(table, stream, held, budget)
}

pub(crate) fn decode_csv_declared(
    bytes: Vec<u8>,
    declared: &Declared,
    options: &FormatOptions,
    budget: DecodeBudget,
) -> Result<Vec<RecordBatch>, DecodeError> {
    let held = bytes.len();
    let table = parse_csv(&bytes, options.delimiter, budget)?;
    table_to_declared_batches(table, declared, held, budget)
}

fn parse_csv(bytes: &[u8], delimiter: u8, budget: DecodeBudget) -> Result<TableData, DecodeError> {
    if bytes.len() > budget.max_bytes {
        return Err(DecodeError::Budget);
    }
    // Strip optional UTF-8 BOM so spreadsheets exported from Excel/Office parse cleanly.
    let slice = bytes.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(bytes);
    let mut reader = csv::ReaderBuilder::new()
        .delimiter(delimiter)
        .has_headers(true)
        .flexible(true)
        .from_reader(Cursor::new(slice));
    let headers: Vec<String> = reader
        .headers()
        .map_err(|_| DecodeError::Unreadable)?
        .iter()
        .map(|h| h.trim().to_owned())
        .collect();
    if headers.is_empty() || headers.iter().any(String::is_empty) {
        return Err(DecodeError::Unreadable);
    }
    let mut rows = Vec::new();
    for record in reader.records() {
        let record = record.map_err(|_| DecodeError::Unreadable)?;
        if rows.len() >= budget.max_records {
            return Err(DecodeError::Budget);
        }
        let row: Vec<Value> = (0..headers.len())
            .map(|idx| match record.get(idx) {
                Some(cell) => parse_scalar_cell(cell),
                None => Value::Null,
            })
            .collect();
        rows.push(row);
    }
    Ok(TableData { headers, rows })
}
