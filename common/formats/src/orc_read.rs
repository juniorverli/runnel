//! Reads ORC objects back as the records the Parquet reader gives for the same rows.
//!
//! The reader takes the Arrow columns the ORC library gives and converts each to the type the
//! Parquet writer stores: a decimal or time column is parsed from the text the ORC writer wrote,
//! and every other column is taken as it is. The rows then go through the same cell decoder as
//! Parquet, so a value reads back the same in both formats. A file whose columns differ from the
//! stream's schema is refused, as a Parquet file with other columns is.
use super::csv_read::held_columns;
use super::decimal;
use super::decode::parquet_cell;
use super::orc_format::orc_schema;
use super::parquet_encoding::{ParquetColumns, parquet_columns};
use super::scalar_encoding::parse_time;
use crate::retained::RetainedMeter;
use arrow_array::{
    Array, ArrayRef, Decimal128Array, RecordBatch, StringArray, Time64MicrosecondArray,
    new_null_array,
};
use arrow_schema::{DataType, Schema, SchemaRef, TimeUnit};
use orc_rust::arrow_reader::ArrowReaderBuilder;
use orc_rust::schema::TimestampPrecision;
use runnel_core::execution::{DeduplicationProgress, ExecutionError, retained_value_bytes};
use serde_json::Value;
use std::sync::Arc;

/// Decode one Runnel ORC output object into mapped output records of the stream's `schema`.
pub fn decode_orc_records(
    bytes: &[u8],
    schema: &Value,
    max_bytes: usize,
    max_records: usize,
) -> Result<Vec<Value>, ExecutionError> {
    decode_orc_records_with_progress(
        bytes,
        schema,
        max_bytes,
        max_records,
        &mut super::NoopDeduplicationProgress,
        &mut RetainedMeter::unbounded(),
    )
}

pub(crate) fn decode_orc_records_with_progress(
    bytes: &[u8],
    schema: &Value,
    max_bytes: usize,
    max_records: usize,
    progress: &mut dyn DeduplicationProgress,
    meter: &mut RetainedMeter,
) -> Result<Vec<Value>, ExecutionError> {
    let mut records = Vec::new();
    visit_orc_records(
        bytes,
        schema,
        max_bytes,
        max_records,
        progress,
        meter,
        &mut |meter, record| {
            meter.charge(retained_value_bytes(&record))?;
            records.push(record);
            Ok(())
        },
    )?;
    Ok(records)
}

/// Decode one ORC object, handing each record to `visit` in object order instead of keeping it.
/// Each decoded Arrow batch is charged to `meter` while its rows are visited.
pub(crate) fn visit_orc_records(
    bytes: &[u8],
    schema: &Value,
    max_bytes: usize,
    max_records: usize,
    progress: &mut dyn DeduplicationProgress,
    meter: &mut RetainedMeter,
    visit: &mut dyn FnMut(&mut RetainedMeter, Value) -> Result<(), ExecutionError>,
) -> Result<(), ExecutionError> {
    if bytes.len() > max_bytes || max_records == 0 {
        return Err(ExecutionError::Budget);
    }
    let columns = parquet_columns(schema)?;
    let builder = ArrowReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
        .map_err(|_| ExecutionError::Sink)?
        .with_timestamp_precision(TimestampPrecision::Microsecond);
    if builder.file_metadata().number_of_rows() > max_records as u64 {
        return Err(ExecutionError::Budget);
    }
    let present = held_orc_columns(&builder.schema(), &columns)?;
    // The columns the file holds, as the Parquet types the cell decoder reads.
    let held = Arc::new(Schema::new(
        columns
            .schema
            .fields()
            .iter()
            .zip(&present)
            .filter(|(_, is_held)| **is_held)
            .map(|(field, _)| Arc::clone(field))
            .collect::<Vec<_>>(),
    ));
    let reader = builder.with_batch_size(max_records.min(1_024)).build();
    let mut count = 0_usize;
    for batch in reader {
        let batch = batch.map_err(|_| ExecutionError::Sink)?;
        let batch = view_columns(parquet_typed(&batch, &held)?, &columns.schema, &present)?;
        let batch_bytes = batch.get_array_memory_size();
        meter.charge(batch_bytes)?;
        let fields = batch.schema();
        for row in 0..batch.num_rows() {
            if count.is_multiple_of(256) {
                progress.checkpoint()?;
            }
            if count == max_records {
                return Err(ExecutionError::Budget);
            }
            let mut record = serde_json::Map::new();
            for (column, field) in batch.columns().iter().zip(fields.fields()) {
                record.insert(
                    field.name().clone(),
                    parquet_cell(column.as_ref(), field.data_type(), row)?,
                );
            }
            visit(meter, Value::Object(record))?;
            count += 1;
        }
        meter.release(batch_bytes);
    }
    Ok(())
}

/// Which columns of the stream's schema the file holds: the same names, in the same order, with
/// the types the ORC writer gives them, except that the optional columns added after the file was
/// written are absent. Any other difference is unsupported.
fn held_orc_columns(
    actual: &SchemaRef,
    columns: &ParquetColumns,
) -> Result<Vec<bool>, ExecutionError> {
    let expected = orc_schema(&columns.schema)?;
    held_columns(actual.fields().iter(), columns, |found, index| {
        let wanted = expected.field(index);
        found.name() == wanted.name() && same_orc_type(found.data_type(), wanted.data_type())
    })
}

/// The batch widened to every column of `target`: a column the file did not hold is null in every
/// row.
fn view_columns(
    batch: RecordBatch,
    target: &SchemaRef,
    present: &[bool],
) -> Result<RecordBatch, ExecutionError> {
    if present.iter().all(|is_held| *is_held) {
        return Ok(batch);
    }
    let mut held = batch.columns().iter();
    let columns = target
        .fields()
        .iter()
        .zip(present)
        .map(|(field, is_held)| {
            if *is_held {
                held.next().cloned().ok_or(ExecutionError::Sink)
            } else {
                Ok(new_null_array(field.data_type(), batch.num_rows()))
            }
        })
        .collect::<Result<Vec<ArrayRef>, ExecutionError>>()?;
    RecordBatch::try_new(Arc::clone(target), columns).map_err(|_| ExecutionError::Sink)
}

/// The ORC reader gives instants in UTC at microsecond precision, the type the Parquet columns use.
fn same_orc_type(found: &DataType, wanted: &DataType) -> bool {
    match (found, wanted) {
        (
            DataType::Timestamp(TimeUnit::Microsecond, Some(found)),
            DataType::Timestamp(TimeUnit::Microsecond, Some(wanted)),
        ) => found.as_ref() == "UTC" && wanted.as_ref() == "UTC",
        _ => found == wanted,
    }
}

/// The batch with each column of the Parquet type of `target`: decimal and time text is parsed.
fn parquet_typed(batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch, ExecutionError> {
    let columns = batch
        .columns()
        .iter()
        .zip(target.fields())
        .map(|(array, field)| parquet_column(array, field.data_type()))
        .collect::<Result<Vec<ArrayRef>, ExecutionError>>()?;
    RecordBatch::try_new(Arc::clone(target), columns).map_err(|_| ExecutionError::Sink)
}

fn parquet_column(array: &ArrayRef, data_type: &DataType) -> Result<ArrayRef, ExecutionError> {
    match data_type {
        DataType::Decimal128(precision, scale) => {
            let scale_digits = u8::try_from(*scale).map_err(|_| ExecutionError::Sink)?;
            let text = downcast::<StringArray>(array.as_ref())?;
            let mut values = Vec::with_capacity(text.len());
            for row in 0..text.len() {
                values.push(if text.is_null(row) {
                    None
                } else {
                    Some(
                        decimal::to_unscaled(text.value(row), *precision, scale_digits)
                            .map_err(|_| ExecutionError::Sink)?,
                    )
                });
            }
            let array = Decimal128Array::from(values)
                .with_precision_and_scale(*precision, *scale)
                .map_err(|_| ExecutionError::Sink)?;
            Ok(Arc::new(array))
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let text = downcast::<StringArray>(array.as_ref())?;
            let mut values = Vec::with_capacity(text.len());
            for row in 0..text.len() {
                values.push(if text.is_null(row) {
                    None
                } else {
                    Some(parse_time(text.value(row)).ok_or(ExecutionError::Sink)?)
                });
            }
            Ok(Arc::new(Time64MicrosecondArray::from(values)))
        }
        _ => Ok(array.clone()),
    }
}

fn downcast<T: 'static>(array: &dyn Array) -> Result<&T, ExecutionError> {
    array
        .as_any()
        .downcast_ref::<T>()
        .ok_or(ExecutionError::Sink)
}
