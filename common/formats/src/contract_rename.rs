//! Renames columns of a committed part, for a step of the output contract migration.
//!
//! A part keeps its rows, their order, its column types, its field metadata and its compression;
//! only the names of the columns the step renames change, and the output contract version a Parquet
//! or Avro file records becomes the version the step ends at. An ORC file records no version, a
//! CSV file has only its header row to change, and a JSON Lines file has the key of each line, which
//! is written again by the rule of the writer while every value stays as it is. The result is a new
//! file: the caller publishes it
//! under a new path and never edits the old object.
//!
//! The result is a function of the part and the arguments alone: the same part rewritten twice is
//! the same bytes, in every format. A migration that stops after it stored a rewritten part and is
//! run again writes the part a second time, and the store accepts it because it holds exactly those
//! bytes (`commit::migrate_object_streams` verifies a part that exists by its digest). The Avro file
//! takes its sync marker from the digest of the source part and has its header written here, since
//! the library draws a marker at random and writes its header's entries in hash map order.
use super::csv_format::{RECORD_END, push_text_field};
use super::csv_read::{Field as CsvField, Reader as CsvReader};
use super::format_sink::{PARQUET_NO_DICTIONARY_COLUMNS, avro_codec};
use super::jsonl_format::{RECORD_END as JSONL_RECORD_END, push_json_string};
use super::jsonl_read::{Entry as JsonlEntry, Lines as JsonlLines, parse_line as parse_jsonl_line};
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
use std::collections::BTreeMap;
use std::sync::Arc;

/// Rows per row group of a rewritten Parquet file, as the run's writer uses.
const ROW_GROUP_ROWS: usize = 64 * 1024;

/// The key Arrow stores the schema under in a Parquet footer. The writer derives it again from the
/// renamed schema, so the old one must not be carried over.
const ARROW_SCHEMA_KEY: &str = "ARROW:schema";

/// The file of `bytes` with each column named `from` of `renames` named `to`, and the rows it holds.
/// The format is the one `path` ends with: `.parquet`, `.avro`, `.csv`, `.orc` or `.jsonl`. `compression` is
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
        Some("jsonl") => rename_jsonl(bytes, renames),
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
    let mut metadata = reader
        .user_metadata()
        .iter()
        .filter(|(key, _)| key.as_str() != VERSION_METADATA_KEY)
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<BTreeMap<_, _>>();
    metadata.insert(
        VERSION_METADATA_KEY.to_owned(),
        to_version.to_string().into_bytes(),
    );
    let codec = avro_codec(compression)?;
    // The header and the sync marker are written here and not by the library, which writes its
    // header's entries in the order of a hash map and draws its marker at random: a rewrite of the
    // same part would then differ from byte to byte, and a migration resumed after a stop could
    // not tell the part it wrote before from a part of someone else.
    let marker = sync_marker(bytes);
    let header = avro_header(&schema, codec, metadata, marker)?;
    let mut writer = Writer::append_to_with_codec(&schema, header, codec, marker)
        .map_err(|_| ExecutionError::Sink)?;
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

/// The sync marker of the part rewritten from `source`: the first 16 bytes of the digest of the
/// source part, so the same part always gets the same marker.
fn sync_marker(source: &[u8]) -> [u8; 16] {
    let digest = runnel_core::digest::sha256_hex(source);
    let mut marker = [0_u8; 16];
    for (at, byte) in marker.iter_mut().enumerate() {
        *byte = digest
            .get(at * 2..at * 2 + 2)
            .and_then(|pair| u8::from_str_radix(pair, 16).ok())
            .unwrap_or_default();
    }
    marker
}

/// The container header of an Avro file: the magic bytes, the metadata map with its entries in
/// the order of their keys, and the sync marker. The entries are what the library writes for the
/// schema and the codec, and the file's own metadata.
fn avro_header(
    schema: &Schema,
    codec: apache_avro::Codec,
    mut metadata: BTreeMap<String, Vec<u8>>,
    marker: [u8; 16],
) -> Result<Vec<u8>, ExecutionError> {
    metadata.insert(
        "avro.schema".to_owned(),
        serde_json::to_string(schema)
            .map_err(|_| ExecutionError::Sink)?
            .into_bytes(),
    );
    if codec != apache_avro::Codec::Null {
        metadata.insert(
            "avro.codec".to_owned(),
            <&str>::from(codec).as_bytes().to_vec(),
        );
    }
    let mut header = b"Obj\x01".to_vec();
    // One block of the map, then the zero that ends the map.
    avro_long(&mut header, metadata.len() as i64);
    for (key, value) in &metadata {
        avro_long(&mut header, key.len() as i64);
        header.extend_from_slice(key.as_bytes());
        avro_long(&mut header, value.len() as i64);
        header.extend_from_slice(value);
    }
    avro_long(&mut header, 0);
    header.extend_from_slice(&marker);
    Ok(header)
}

/// An Avro `long`: zig-zag, then seven bits at a time, low bits first.
fn avro_long(out: &mut Vec<u8>, value: i64) {
    let mut bits = u64::from_ne_bytes(((value << 1) ^ (value >> 63)).to_ne_bytes());
    while bits >= 0x80 {
        out.push((bits & 0x7f) as u8 | 0x80);
        bits >>= 7;
    }
    out.push(bits as u8);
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

/// A JSON Lines part with the key of each member renamed: every line is written again as `{`, the
/// members in their order with the renamed key written by the rule of the writer and the value
/// bytes as they stand, and `}` and a line feed. A part that is the writer's own output gives back
/// the bytes the writer gives for the renamed columns.
fn rename_jsonl(bytes: &[u8], renames: &[(&str, &str)]) -> Result<(Vec<u8>, u64), ExecutionError> {
    let mut out = Vec::with_capacity(bytes.len() + 16);
    let mut lines = JsonlLines::new(bytes);
    let mut entries: Vec<JsonlEntry<'_>> = Vec::new();
    let mut rows = 0_u64;
    while let Some(line) = lines.next_line()? {
        entries.clear();
        parse_jsonl_line(line, &mut entries)?;
        if !is_contract_part(entries.iter().map(|entry| entry.key.as_str()), renames) {
            return Err(ExecutionError::Unsupported);
        }
        out.push(b'{');
        for (index, entry) in entries.iter().enumerate() {
            if index > 0 {
                out.push(b',');
            }
            push_json_string(&mut out, renamed(&entry.key, renames))?;
            out.push(b':');
            out.extend_from_slice(entry.value);
        }
        out.push(b'}');
        out.push(JSONL_RECORD_END);
        rows += 1;
    }
    if rows == 0 {
        return Err(ExecutionError::Sink);
    }
    Ok((out, rows))
}

#[cfg(test)]
#[path = "../tests/unit/contract_rename/tests.rs"]
mod tests;
