//! One Parquet file from several of one schema: their rows, in order, unchanged. The compaction of
//! a closed day of published raw parts uses it.
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use std::sync::Arc;

/// Rows per row group of a concatenated file, as the run's writer uses.
const ROW_GROUP_ROWS: usize = 64 * 1024;

/// Why files could not be concatenated. No variant carries a value of the data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConcatError {
    /// Fewer than one input.
    Empty,
    /// An input is not a readable Parquet file.
    Unreadable,
    /// The inputs do not share one schema.
    SchemaMismatch,
    /// The output could not be written, or does not hold every input row.
    Write,
}

/// The rows a Parquet file declares in its footer.
pub fn parquet_rows(file: &[u8]) -> Result<u64, ConcatError> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(file))
        .map_err(|_| ConcatError::Unreadable)?;
    u64::try_from(builder.metadata().file_metadata().num_rows())
        .map_err(|_| ConcatError::Unreadable)
}

/// Concatenate `inputs`, in order, into one Parquet file with the first input's columns and
/// compression. Inputs must have the same columns (names, types, nullability and field metadata);
/// file-level metadata such as the producing run is not compared. Returns the file and its rows,
/// checked against the inputs' footers. One input is read at a time.
pub fn concatenate_parquet(inputs: &[Vec<u8>]) -> Result<(Vec<u8>, u64), ConcatError> {
    let first = inputs.first().ok_or(ConcatError::Empty)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(first))
        .map_err(|_| ConcatError::Unreadable)?;
    let fields = builder.schema().fields().clone();
    let compression = builder
        .metadata()
        .row_groups()
        .first()
        .and_then(|group| group.columns().first())
        .map(|column| column.compression())
        .unwrap_or(parquet::basic::Compression::UNCOMPRESSED);
    let connection = builder
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .and_then(|values| {
            values
                .iter()
                .find(|value| value.key == "runnel.connection_id")
                .and_then(|value| value.value.clone())
        });
    // The merged file keeps the contract version of its inputs, which have one schema; an input
    // written before the version was recorded has none, and the merged file has none.
    let version = builder
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .and_then(|values| {
            values
                .iter()
                .find(|value| value.key == runnel_core::output_contract::VERSION_METADATA_KEY)
                .and_then(|value| value.value.clone())
        });
    let schema = Arc::new(arrow_schema::Schema::new(fields.clone()));
    let mut metadata = vec![KeyValue::new(
        "runnel.compacted_files".into(),
        inputs.len().to_string(),
    )];
    if let Some(connection) = connection {
        metadata.push(KeyValue::new("runnel.connection_id".into(), connection));
    }
    if let Some(version) = version {
        metadata.push(KeyValue::new(
            runnel_core::output_contract::VERSION_METADATA_KEY.into(),
            version,
        ));
    }
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROW_GROUP_ROWS))
        .set_compression(compression)
        .set_key_value_metadata(Some(metadata))
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), Some(properties))
        .map_err(|_| ConcatError::Write)?;
    let mut expected = 0_u64;
    for input in inputs {
        let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(input))
            .map_err(|_| ConcatError::Unreadable)?;
        if builder.schema().fields() != &fields {
            return Err(ConcatError::SchemaMismatch);
        }
        expected = expected
            .checked_add(
                u64::try_from(builder.metadata().file_metadata().num_rows())
                    .map_err(|_| ConcatError::Unreadable)?,
            )
            .ok_or(ConcatError::Unreadable)?;
        for batch in builder.build().map_err(|_| ConcatError::Unreadable)? {
            let batch = batch.map_err(|_| ConcatError::Unreadable)?;
            let batch =
                arrow_array::RecordBatch::try_new(Arc::clone(&schema), batch.columns().to_vec())
                    .map_err(|_| ConcatError::SchemaMismatch)?;
            writer.write(&batch).map_err(|_| ConcatError::Write)?;
        }
    }
    let file = writer.into_inner().map_err(|_| ConcatError::Write)?;
    if parquet_rows(&file)? != expected {
        return Err(ConcatError::Write);
    }
    Ok((file, expected))
}

#[cfg(test)]
#[path = "../tests/unit/parquet_concat/tests.rs"]
mod tests;
