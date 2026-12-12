//! JSON and JSON Lines (JSONL/NDJSON) object decoder for the `files` source family.

use std::collections::BTreeSet;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use serde_json::{Map, Value};

use crate::columns::Declared;
use crate::decode::{DecodeBudget, DecodeError};
use crate::decode_tabular::{TableData, table_to_batches, table_to_declared_batches};

pub(crate) fn decode_json(
    bytes: Vec<u8>,
    stream: Option<&SchemaRef>,
    budget: DecodeBudget,
) -> Result<(SchemaRef, Vec<RecordBatch>), DecodeError> {
    let held = bytes.len();
    let table = parse_json_objects(&bytes, budget)?;
    table_to_batches(table, stream, held, budget)
}

pub(crate) fn decode_json_declared(
    bytes: Vec<u8>,
    declared: &Declared,
    budget: DecodeBudget,
) -> Result<Vec<RecordBatch>, DecodeError> {
    let held = bytes.len();
    let table = parse_json_objects(&bytes, budget)?;
    table_to_declared_batches(table, declared, held, budget)
}

fn parse_json_objects(bytes: &[u8], budget: DecodeBudget) -> Result<TableData, DecodeError> {
    if bytes.len() > budget.max_bytes {
        return Err(DecodeError::Budget);
    }
    let slice = bytes.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(bytes);
    let text = std::str::from_utf8(slice).map_err(|_| DecodeError::Unreadable)?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(DecodeError::Unreadable);
    }
    let objects: Vec<Map<String, Value>> = if trimmed.starts_with('[') {
        let value: Value = serde_json::from_str(trimmed).map_err(|_| DecodeError::Unreadable)?;
        let items = value.as_array().ok_or(DecodeError::Unreadable)?;
        if items.len() > budget.max_records {
            return Err(DecodeError::Budget);
        }
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            let obj = item.as_object().ok_or(DecodeError::Unreadable)?;
            out.push(obj.clone());
        }
        out
    } else {
        // Parse newline-delimited JSON objects (JSONL / NDJSON) or a single JSON object.
        let mut out = Vec::new();
        for line in trimmed.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            if out.len() >= budget.max_records {
                return Err(DecodeError::Budget);
            }
            let value: Value = serde_json::from_str(line).map_err(|_| DecodeError::Unreadable)?;
            let obj = value.as_object().ok_or(DecodeError::Unreadable)?;
            out.push(obj.clone());
        }
        out
    };
    if objects.is_empty() {
        return Err(DecodeError::Unreadable);
    }
    let mut header_set = BTreeSet::new();
    for obj in &objects {
        for key in obj.keys() {
            header_set.insert(key.clone());
        }
    }
    let headers: Vec<String> = header_set.into_iter().collect();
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
