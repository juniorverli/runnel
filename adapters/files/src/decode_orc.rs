//! Apache ORC object decoder for the `files` source family.

use arrow::array::RecordBatch;
use arrow::compute::CastOptions;
use arrow::datatypes::SchemaRef;
use orc_rust::ArrowReaderBuilder;

use crate::columns::Declared;
use crate::decode::{
    DecodeBudget, DecodeError, conform_batch, declared_difference, difference, normalized,
};

const BATCH_ROWS: usize = 8_192;

pub(crate) fn decode_orc(
    bytes: Vec<u8>,
    stream: Option<&SchemaRef>,
    budget: DecodeBudget,
) -> Result<(SchemaRef, Vec<RecordBatch>), DecodeError> {
    if bytes.len() > budget.max_bytes {
        return Err(DecodeError::Budget);
    }
    let held = bytes.len();
    let builder = ArrowReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .map_err(|_| DecodeError::Unreadable)?;
    let object = normalized(&builder.schema());
    let schema = match stream {
        Some(existing) => {
            if let Some(diff) = difference(&object, existing) {
                return Err(DecodeError::Mismatch(diff));
            }
            existing.clone()
        }
        None => object,
    };
    let reader = builder.with_batch_size(BATCH_ROWS).build();
    let mut batches = Vec::new();
    let mut memory = held;
    let mut decoded = 0_usize;
    let required = "the stream's first object declares it required";
    for batch in reader {
        let batch = conform_batch(
            &batch.map_err(|_| DecodeError::Unreadable)?,
            &schema,
            &CastOptions::default(),
            required,
        )?;
        decoded = decoded.saturating_add(batch.num_rows());
        memory = memory.saturating_add(batch.get_array_memory_size());
        if decoded > budget.max_records || memory > budget.memory_bytes {
            return Err(DecodeError::Budget);
        }
        batches.push(batch);
    }
    Ok((schema, batches))
}

pub(crate) fn decode_orc_declared(
    bytes: Vec<u8>,
    declared: &Declared,
    budget: DecodeBudget,
) -> Result<Vec<RecordBatch>, DecodeError> {
    if bytes.len() > budget.max_bytes {
        return Err(DecodeError::Budget);
    }
    let held = bytes.len();
    let builder = ArrowReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .map_err(|_| DecodeError::Unreadable)?;
    let object = normalized(&builder.schema());
    if let Some(diff) = declared_difference(&object, declared) {
        return Err(DecodeError::Mismatch(diff));
    }
    let reader = builder.with_batch_size(BATCH_ROWS).build();
    let exact = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    let required = "the document declares it nullable: false";
    let mut batches = Vec::new();
    let mut memory = held;
    let mut decoded = 0_usize;
    for batch in reader {
        let batch = conform_batch(
            &batch.map_err(|_| DecodeError::Unreadable)?,
            &declared.schema,
            &exact,
            required,
        )?;
        decoded = decoded.saturating_add(batch.num_rows());
        memory = memory.saturating_add(batch.get_array_memory_size());
        if decoded > budget.max_records || memory > budget.memory_bytes {
            return Err(DecodeError::Budget);
        }
        batches.push(batch);
    }
    Ok(batches)
}
