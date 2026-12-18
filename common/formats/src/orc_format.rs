//! The ORC part format: one Apache ORC file per part, written by the `orc-rust` library.
//!
//! The columns are the Parquet columns of the stream's schema, in the same order: the declared
//! properties and the control columns of the target schema, then `_runnel_record_json`. Every value is
//! the value the Parquet writer stores, with two exceptions the writer library cannot store. A
//! decimal is written as its decimal text and a time of day as its `HH:MM:SS` text, both in an ORC
//! `string` column, so neither loses a digit. The mapping is listed in the destination reference.
//!
//! The library writes ORC's Boolean, Long, Double, String, Date and Timestamp with instant semantics
//! (`timestamp with local time zone`, always UTC here). It writes no user metadata, so an ORC file
//! carries no output contract version: the version is recorded by the Parquet and Avro files only.
use super::decimal;
use super::decode::time_from_micros;
use super::format_sink::{PartCountersMut, PartFormat, PartIdentity, sealed};
use super::parquet_encoding::{ParquetColumns, parquet_batch, parquet_columns};
use super::parts::{ByStream, PartCounters};
use arrow_array::{
    Array, ArrayRef, Decimal128Array, RecordBatch, StringArray, Time64MicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use orc_rust::arrow_writer::{ArrowWriter, ArrowWriterBuilder};
use orc_rust::compression::CompressionType;
use runnel_core::execution::{Compression, DestinationConfig, ExecutionError};
use serde_json::Value;
use std::io::{self, Write};
use std::sync::{Arc, Mutex};

/// The Arrow bytes a part writes before its stripe is flushed. A stripe holds the encoded form of
/// its rows, so this bounds the writer's memory beside the part's output.
pub(crate) const STRIPE_BYTES: usize = 4 * 1024 * 1024;

/// The ORC type of a column of the Parquet schema. Decimals and times are text in ORC, because the
/// writer library has no decimal or time-of-day type. Every other type keeps its own type.
pub(crate) fn orc_data_type(data_type: &DataType) -> Result<DataType, ExecutionError> {
    match data_type {
        DataType::Boolean
        | DataType::Int64
        | DataType::Float64
        | DataType::Date32
        | DataType::Utf8 => Ok(data_type.clone()),
        DataType::Timestamp(TimeUnit::Microsecond, Some(zone)) if zone.as_ref() == "UTC" => {
            Ok(data_type.clone())
        }
        DataType::Decimal128(_, _) | DataType::Time64(TimeUnit::Microsecond) => Ok(DataType::Utf8),
        _ => Err(ExecutionError::Configuration),
    }
}

/// The ORC schema of a Parquet column set: the same names, order and nullability, with the ORC types.
pub(crate) fn orc_schema(columns: &SchemaRef) -> Result<SchemaRef, ExecutionError> {
    let fields = columns
        .fields()
        .iter()
        .map(|field| {
            Ok(Field::new(
                field.name(),
                orc_data_type(field.data_type())?,
                field.is_nullable(),
            ))
        })
        .collect::<Result<Vec<_>, ExecutionError>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

/// The batch as the ORC writer takes it: the same rows, with decimals and times written as text.
pub(crate) fn orc_batch(batch: &RecordBatch) -> Result<RecordBatch, ExecutionError> {
    let schema = orc_schema(&batch.schema())?;
    let columns = batch
        .columns()
        .iter()
        .zip(batch.schema().fields())
        .map(|(array, field)| text_column(array, field.data_type()))
        .collect::<Result<Vec<ArrayRef>, ExecutionError>>()?;
    RecordBatch::try_new(schema, columns).map_err(|_| ExecutionError::Sink)
}

/// The column as ORC stores it: decimal and time columns become their text, the rest is shared.
fn text_column(array: &ArrayRef, data_type: &DataType) -> Result<ArrayRef, ExecutionError> {
    match data_type {
        DataType::Decimal128(_, scale) => {
            let scale = u8::try_from(*scale).map_err(|_| ExecutionError::Sink)?;
            let values = downcast::<Decimal128Array>(array.as_ref())?;
            let mut text = Vec::with_capacity(values.len());
            for row in 0..values.len() {
                text.push(
                    (!values.is_null(row)).then(|| decimal::to_text(values.value(row), scale)),
                );
            }
            Ok(Arc::new(StringArray::from(text)))
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let values = downcast::<Time64MicrosecondArray>(array.as_ref())?;
            let mut text = Vec::with_capacity(values.len());
            for row in 0..values.len() {
                text.push(if values.is_null(row) {
                    None
                } else {
                    let time = time_from_micros(values.value(row)).ok_or(ExecutionError::Sink)?;
                    Some(time.to_string())
                });
            }
            Ok(Arc::new(StringArray::from(text)))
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

/// The compression the library writes for a destination codec. `None` stores the stripes uncompressed.
pub(crate) fn orc_codec(
    compression: Compression,
) -> Result<Option<CompressionType>, ExecutionError> {
    match compression {
        Compression::Default | Compression::Snappy => Ok(Some(CompressionType::Snappy)),
        Compression::Zstd(_) => Ok(Some(CompressionType::Zstd)),
        Compression::Lz4 => Ok(Some(CompressionType::Lz4)),
        Compression::None => Ok(None),
        Compression::Deflate(_) | Compression::Gzip(_) => Err(ExecutionError::Configuration),
    }
}

/// The bytes of one part. The writer keeps its own handle, so the bytes are read after it closes.
#[derive(Clone, Default)]
pub(crate) struct OrcBuffer(Arc<Mutex<Vec<u8>>>);

impl Write for OrcBuffer {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let mut bytes = self
            .0
            .lock()
            .map_err(|_| io::Error::other("the ORC part buffer is poisoned"))?;
        bytes.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl OrcBuffer {
    fn capacity(&self) -> usize {
        self.0.lock().map_or(0, |bytes| bytes.capacity())
    }

    pub(crate) fn take(&self) -> Result<Vec<u8>, ExecutionError> {
        let mut bytes = self.0.lock().map_err(|_| ExecutionError::Sink)?;
        Ok(std::mem::take(&mut *bytes))
    }
}

/// The ORC part format: the column list of each stream, and each part written as its records arrive.
pub struct OrcFormat {
    columns: ByStream<ParquetColumns>,
    compression: Compression,
}

/// A stream's ORC part: the open writer, its output, and the Arrow bytes not yet flushed to a stripe.
#[derive(Default)]
pub struct OrcPart {
    part: usize,
    pub(crate) counters: PartCounters,
    buffer: OrcBuffer,
    writer: Option<ArrowWriter<OrcBuffer>>,
    pending: usize,
}

impl sealed::Sealed for OrcFormat {}

impl PartFormat for OrcFormat {
    type Part = OrcPart;
    type Prepared = RecordBatch;
    const EXTENSION: &'static str = "orc";

    fn new(json_schema: &Value) -> Result<Self, ExecutionError> {
        Ok(Self {
            columns: ByStream::new(parquet_columns(json_schema)?),
            compression: Compression::Default,
        })
    }

    fn with_destination_streams(
        mut self,
        destination: &DestinationConfig,
    ) -> Result<Self, ExecutionError> {
        // The destination contract refuses the codecs ORC does not write before this point; a
        // direct caller gets the same refusal here.
        orc_codec(destination.compression)?;
        self.compression = destination.compression;
        self.columns = self.columns.with_streams(destination, parquet_columns)?;
        Ok(self)
    }

    fn part_number(part: &OrcPart) -> usize {
        part.part
    }

    fn counts(part: &OrcPart) -> (usize, usize) {
        (part.counters.records, part.counters.bytes)
    }

    fn counters(part: &mut OrcPart) -> PartCountersMut<'_> {
        PartCountersMut(&mut part.counters)
    }

    fn retained_bytes(part: &OrcPart) -> usize {
        part.buffer.capacity().saturating_add(part.pending)
    }

    fn prepare(
        &self,
        stream_index: usize,
        records: &[Value],
    ) -> Result<RecordBatch, ExecutionError> {
        let columns = self.columns.of(stream_index);
        orc_batch(&parquet_batch(&columns.schema, &columns.fields, records)?)
    }

    fn append(
        &self,
        _identity: &PartIdentity<'_>,
        _stream_index: usize,
        part: &mut OrcPart,
        batch: RecordBatch,
    ) -> Result<(), ExecutionError> {
        if part.writer.is_none() {
            part.writer = Some(self.open(batch.schema(), &part.buffer)?);
        }
        let batch_bytes = batch.get_array_memory_size();
        let writer = part.writer.as_mut().ok_or(ExecutionError::Sink)?;
        writer.write(&batch).map_err(|_| ExecutionError::Sink)?;
        part.pending = part.pending.saturating_add(batch_bytes);
        if part.pending >= STRIPE_BYTES {
            writer.flush_stripe().map_err(|_| ExecutionError::Sink)?;
            part.pending = 0;
        }
        Ok(())
    }

    fn finish_part(
        part: &mut OrcPart,
        other_retained: usize,
        peak: &mut usize,
    ) -> Result<Option<Vec<u8>>, ExecutionError> {
        let writer = part.writer.take();
        if part.counters.records == 0 {
            return Ok(None);
        }
        let writer = writer.ok_or(ExecutionError::Sink)?;
        writer.close().map_err(|_| ExecutionError::Sink)?;
        part.pending = 0;
        let data = part.buffer.take()?;
        *peak = (*peak).max(other_retained.saturating_add(data.capacity()));
        Ok(Some(data))
    }

    fn next_part(part: OrcPart) -> OrcPart {
        OrcPart {
            part: part.part + 1,
            ..OrcPart::default()
        }
    }
}

impl OrcFormat {
    fn open(
        &self,
        schema: SchemaRef,
        buffer: &OrcBuffer,
    ) -> Result<ArrowWriter<OrcBuffer>, ExecutionError> {
        let mut builder =
            ArrowWriterBuilder::new(buffer.clone(), schema).with_stripe_byte_size(STRIPE_BYTES);
        if let Some(codec) = orc_codec(self.compression)? {
            builder = builder.with_compression(codec);
        }
        builder.try_build().map_err(|_| ExecutionError::Sink)
    }
}

#[cfg(test)]
#[path = "../tests/unit/orc_format/tests.rs"]
mod tests;
