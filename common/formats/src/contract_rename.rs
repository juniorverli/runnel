//! Renames columns of a committed part, for a step of the output contract migration.
//!
//! A part keeps its rows, their order, its column types, its field metadata and its compression;
//! only the names of the columns the step renames change, and the output contract version a Parquet
//! or Avro file records becomes the version the step ends at. An ORC file records no version, and a
//! CSV file has only its header row to change. The result is a new file: the caller publishes it
//! under a new path and never edits the old object.
use super::csv_format::{RECORD_END, push_text_field};
use super::csv_read::{Field as CsvField, Reader as CsvReader};
use super::format_sink::{PARQUET_NO_DICTIONARY_COLUMNS, avro_codec};
use super::orc_format::{OrcBuffer, STRIPE_BYTES, orc_codec};
use apache_avro::{Schema, Writer, types::Value as AvroValue};
use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema as ArrowSchema, SchemaRef};
use bytes::Bytes;
use orc_rust::arrow_reader::ArrowReaderBuilder;
use orc_rust::arrow_writer::ArrowWriterBuilder;
use orc_rust::schema::TimestampPrecision;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;
use runnel_core::execution::{Compression, ExecutionError};
use runnel_core::output_contract::VERSION_METADATA_KEY;
use serde_json::Value;
use std::sync::Arc;

/// Rows per row group of a rewritten Parquet file, as the run's writer uses.
const ROW_GROUP_ROWS: usize = 64 * 1024;

/// The key Arrow stores the schema under in a Parquet footer. The writer derives it again from the
/// renamed schema, so the old one must not be carried over.
const ARROW_SCHEMA_KEY: &str = "ARROW:schema";

/// The file of `bytes` with each column named `from` of `renames` named `to`, and the rows it holds.
/// The format is the one `path` ends with: `.parquet`, `.avro`, `.csv` or `.orc`. `compression` is
/// the destination's codec, which the Avro and ORC files are written with; a Parquet file keeps its
/// own. A file that has none of the columns to rename and none of their new names is refused, since
/// it is not a part of the contract the step starts from. `to_version` is the contract version the
/// Parquet or Avro file records afterwards.
pub fn rename_columns(
    path: &str,
    bytes: &[u8],
    renames: &[(&str, &str)],
    to_version: u32,
    compression: Compression,
) -> Result<(Vec<u8>, u64), ExecutionError> {
    match path.rsplit('.').next() {
        Some("parquet") => rename_parquet(bytes, renames, to_version),
        Some("avro") => rename_avro(bytes, renames, to_version, compression),
        Some("csv") => rename_csv(bytes, renames),
        Some("orc") => rename_orc(bytes, renames, compression),
        _ => Err(ExecutionError::Unsupported),
    }
}

/// The name a column has after the renames.
fn renamed<'a>(name: &'a str, renames: &[(&str, &'a str)]) -> &'a str {
    renames
        .iter()
        .find(|(from, _)| *from == name)
        .map_or(name, |(_, to)| *to)
}

/// Whether the columns hold a column to rename or the name it is renamed to.
fn is_contract_part<'a>(
    mut names: impl Iterator<Item = &'a str>,
    renames: &[(&str, &str)],
) -> bool {
    names.any(|name| {
        renames
            .iter()
            .any(|(from, to)| name == *from || name == *to)
    })
}

/// The schema with its columns renamed. Types, nullability and field metadata are kept.
fn renamed_schema(
    schema: &SchemaRef,
    renames: &[(&str, &str)],
) -> Result<SchemaRef, ExecutionError> {
    if !is_contract_part(
        schema.fields().iter().map(|field| field.name().as_str()),
        renames,
    ) {
        return Err(ExecutionError::Unsupported);
    }
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            let name = renamed(field.name(), renames);
            if name == field.name() {
                Arc::clone(field)
            } else {
                Arc::new(Field::clone(field).with_name(name))
            }
        })
        .collect::<Vec<_>>();
    Ok(Arc::new(ArrowSchema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )))
}

fn rename_parquet(
    bytes: &[u8],
    renames: &[(&str, &str)],
    to_version: u32,
) -> Result<(Vec<u8>, u64), ExecutionError> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(bytes))
        .map_err(|_| ExecutionError::Sink)?;
    let footer_rows = u64::try_from(builder.metadata().file_metadata().num_rows())
        .map_err(|_| ExecutionError::Sink)?;
    let target = renamed_schema(builder.schema(), renames)?;
    let codec = builder
        .metadata()
        .row_groups()
        .first()
        .and_then(|group| group.columns().first())
        .map(|column| column.compression())
        .unwrap_or(parquet::basic::Compression::UNCOMPRESSED);
    let mut metadata = builder
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .map(|values| {
            values
                .iter()
                .filter(|value| value.key != ARROW_SCHEMA_KEY && value.key != VERSION_METADATA_KEY)
                .cloned()
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    metadata.push(KeyValue::new(
        VERSION_METADATA_KEY.into(),
        to_version.to_string(),
    ));
    let mut properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROW_GROUP_ROWS))
        .set_compression(codec)
        .set_key_value_metadata(Some(metadata));
    for column in PARQUET_NO_DICTIONARY_COLUMNS {
        properties = properties.set_column_dictionary_enabled(ColumnPath::from(column), false);
    }
    let reader = builder
        .with_batch_size(ROW_GROUP_ROWS)
        .build()
        .map_err(|_| ExecutionError::Sink)?;
    let mut writer =
        ArrowWriter::try_new(Vec::new(), Arc::clone(&target), Some(properties.build()))
            .map_err(|_| ExecutionError::Sink)?;
    let mut rows = 0_u64;
    for batch in reader {
        let batch = batch.map_err(|_| ExecutionError::Sink)?;
        rows = rows.saturating_add(batch.num_rows() as u64);
        let batch = RecordBatch::try_new(Arc::clone(&target), batch.columns().to_vec())
            .map_err(|_| ExecutionError::Sink)?;
        writer.write(&batch).map_err(|_| ExecutionError::Sink)?;
    }
    if rows != footer_rows {
        return Err(ExecutionError::Sink);
    }
    let file = writer.into_inner().map_err(|_| ExecutionError::Sink)?;
    Ok((file, rows))
}

fn rename_orc(
    bytes: &[u8],
    renames: &[(&str, &str)],
    compression: Compression,
) -> Result<(Vec<u8>, u64), ExecutionError> {
    let builder = ArrowReaderBuilder::try_new(Bytes::copy_from_slice(bytes))
        .map_err(|_| ExecutionError::Sink)?
        .with_timestamp_precision(TimestampPrecision::Microsecond);
    let footer_rows = builder.file_metadata().number_of_rows();
    let target = renamed_schema(&builder.schema(), renames)?;
    let buffer = OrcBuffer::default();
    let mut writer_builder = ArrowWriterBuilder::new(buffer.clone(), Arc::clone(&target))
        .with_stripe_byte_size(STRIPE_BYTES);
    if let Some(codec) = orc_codec(compression)? {
        writer_builder = writer_builder.with_compression(codec);
    }
    let mut writer = writer_builder
        .try_build()
        .map_err(|_| ExecutionError::Sink)?;
    let mut rows = 0_u64;
    for batch in builder.with_batch_size(1_024).build() {
        let batch = batch.map_err(|_| ExecutionError::Sink)?;
        rows = rows.saturating_add(batch.num_rows() as u64);
        let batch = RecordBatch::try_new(Arc::clone(&target), batch.columns().to_vec())
            .map_err(|_| ExecutionError::Sink)?;
        writer.write(&batch).map_err(|_| ExecutionError::Sink)?;
    }
    if rows != footer_rows {
        return Err(ExecutionError::Sink);
    }
    writer.close().map_err(|_| ExecutionError::Sink)?;
    Ok((buffer.take()?, rows))
}

fn rename_avro(
    bytes: &[u8],
    renames: &[(&str, &str)],
    to_version: u32,
    compression: Compression,
) -> Result<(Vec<u8>, u64), ExecutionError> {
    let reader = apache_avro::Reader::new(bytes).map_err(|_| ExecutionError::Sink)?;
    let mut document =
        serde_json::to_value(reader.writer_schema()).map_err(|_| ExecutionError::Sink)?;
    let fields = document
        .get_mut("fields")
        .and_then(Value::as_array_mut)
        .ok_or(ExecutionError::Sink)?;
    let names = fields
        .iter()
        .filter_map(|field| field.get("name").and_then(Value::as_str))
        .collect::<Vec<_>>();
    if !is_contract_part(names.into_iter(), renames) {
        return Err(ExecutionError::Unsupported);
    }
    for field in fields.iter_mut() {
        let Some(name) = field.get("name").and_then(Value::as_str) else {
            continue;
        };
        let name = renamed(name, renames).to_owned();
        field["name"] = Value::String(name);
    }
    let schema = Schema::parse(document).map_err(|_| ExecutionError::Sink)?;
    let mut writer = Writer::with_codec(&schema, Vec::new(), avro_codec(compression)?)
        .map_err(|_| ExecutionError::Sink)?;
    let mut metadata = reader
        .user_metadata()
        .iter()
        .filter(|(key, _)| key.as_str() != VERSION_METADATA_KEY)
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<Vec<_>>();
    metadata.sort();
    metadata.push((
        VERSION_METADATA_KEY.to_owned(),
        to_version.to_string().into_bytes(),
    ));
    for (key, value) in metadata {
        writer
            .add_user_metadata(key, value)
            .map_err(|_| ExecutionError::Sink)?;
    }
    let mut rows = 0_u64;
    for value in reader {
        let value = value.map_err(|_| ExecutionError::Sink)?;
        writer
            .append_value(rename_avro_value(value, renames)?)
            .map_err(|_| ExecutionError::Sink)?;
        rows += 1;
    }
    writer.flush().map_err(|_| ExecutionError::Sink)?;
    Ok((writer.into_inner().map_err(|_| ExecutionError::Sink)?, rows))
}

fn rename_avro_value(
    value: AvroValue,
    renames: &[(&str, &str)],
) -> Result<AvroValue, ExecutionError> {
    match value {
        AvroValue::Record(fields) => Ok(AvroValue::Record(
            fields
                .into_iter()
                .map(|(name, value)| (renamed(&name, renames).to_owned(), value))
                .collect(),
        )),
        _ => Err(ExecutionError::Sink),
    }
}

/// The end of the header record: the first line break that is not inside a quoted name.
fn header_end(bytes: &[u8]) -> Option<usize> {
    let mut quoted = false;
    let mut at = 0;
    while at < bytes.len() {
        match bytes[at] {
            b'"' => quoted = !quoted,
            b'\r' if !quoted && bytes.get(at + 1) == Some(&b'\n') => return Some(at + 2),
            _ => {}
        }
        at += 1;
    }
    None
}

fn rename_csv(bytes: &[u8], renames: &[(&str, &str)]) -> Result<(Vec<u8>, u64), ExecutionError> {
    let end = header_end(bytes).ok_or(ExecutionError::Sink)?;
    let (header, body) = bytes.split_at(end);
    let mut names: Vec<CsvField> = Vec::new();
    if !CsvReader::new(header).next_record(&mut names)? {
        return Err(ExecutionError::Sink);
    }
    if !is_contract_part(names.iter().map(|name| name.text.as_str()), renames) {
        return Err(ExecutionError::Unsupported);
    }
    let mut out = Vec::with_capacity(bytes.len() + 16);
    for (index, name) in names.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        push_text_field(&mut out, renamed(&name.text, renames));
    }
    out.extend_from_slice(RECORD_END);
    out.extend_from_slice(body);
    let mut rows = 0_u64;
    let mut reader = CsvReader::new(body);
    while reader.next_record(&mut names)? {
        rows += 1;
    }
    Ok((out, rows))
}

#[cfg(test)]
#[path = "../tests/unit/contract_rename/tests.rs"]
mod tests;
