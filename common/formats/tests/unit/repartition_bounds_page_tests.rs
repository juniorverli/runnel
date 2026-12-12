use super::*;

fn parse(bytes: &[u8]) -> Result<(PageHeader, usize, usize), ExecutionError> {
    parquet_page_header(
        bytes,
        1 << 20,
        &mut ScanProgress::new(&mut crate::NoopDeduplicationProgress),
    )
}

#[test]
fn page_header_rejects_malformed_fields_and_skips_unknown_fields() {
    // Type, uncompressed and compressed sizes, followed by STOP.
    let valid = [0x15, 0, 0x15, 2, 0x15, 2, 0];
    assert!(parse(&valid[..valid.len() - 1]).is_err());
    assert!(parse(&[0x15, 0x80, 0, 0x15, 2, 0x15, 2, 0]).is_err());
    assert!(parse(&[0x15, 0, 0x15, 2, 0x15, 0x80, 0x80, 0x80, 0x80, 0x10, 0]).is_err());
    assert!(parse(&[0x15, 0, 0x15, 2, 0x15, 0x80, 0x80, 0x80, 0x80, 0x80, 0, 0]).is_err());
    let mut nested = vec![0x15, 0, 0x15, 2, 0x15, 2];
    nested.extend(std::iter::repeat_n(0x1c, 70));
    nested.extend(std::iter::repeat_n(0, 71));
    assert!(parse(&nested).is_err());
    // Data page's statistics struct contains a binary value longer than the input.
    assert!(
        parse(&[
            0x15, 0, 0x15, 2, 0x15, 2, 0x2c, 0x15, 2, 0x4c, 0x18, 0x7f, 0, 0, 0
        ])
        .is_err()
    );
    let extra = [0x15, 0, 0x15, 2, 0x15, 2, 0x68, 3, b'a', b'b', b'c', 0];
    let (header, len, _) = parse(&extra).unwrap();
    assert_eq!(len, extra.len());
    assert_eq!(header.compressed_page_size, 1);
}

#[test]
fn reads_writer_page_headers_from_column_offsets() {
    use arrow_array::{RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
    use parquet::file::properties::{WriterProperties, WriterVersion};
    use std::sync::Arc;

    for (version, dictionary) in [
        (WriterVersion::PARQUET_1_0, false),
        (WriterVersion::PARQUET_2_0, false),
        (WriterVersion::PARQUET_1_0, true),
    ] {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Utf8,
            false,
        )]));
        let values = Arc::new(StringArray::from(vec!["a", "b", "a", "c", "b"]));
        let batch = RecordBatch::try_new(schema.clone(), vec![values]).unwrap();
        let properties = WriterProperties::builder()
            .set_writer_version(version)
            .set_dictionary_enabled(dictionary)
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        let bytes = writer.into_inner().unwrap();
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(&bytes))
                .unwrap();
        let column = reader.metadata().row_group(0).column(0);
        let (start, length) = column.byte_range();
        let mut at = start as usize;
        let end = at + length as usize;
        let mut raw_total = 0;
        let mut seen_dictionary = false;
        let mut seen_data = false;
        while at < end {
            let (header, header_len, _) = parse(&bytes[at..end]).unwrap();
            let is_dictionary = column.dictionary_page_offset() == Some(at as i64);
            if is_dictionary {
                assert_eq!(header.value_counts[1], Some(3));
                seen_dictionary = true;
            } else {
                assert_eq!(at as i64, column.data_page_offset());
                let index = if version == WriterVersion::PARQUET_1_0 {
                    0
                } else {
                    2
                };
                assert_eq!(header.value_counts[index], Some(column.num_values() as i32));
                seen_data = true;
            }
            raw_total += header_len + header.uncompressed_page_size as usize;
            at += header_len + header.compressed_page_size as usize;
        }
        assert_eq!(at, end);
        assert_eq!(end - start as usize, column.compressed_size() as usize);
        assert_eq!(raw_total, column.uncompressed_size() as usize);
        assert!(seen_data);
        assert_eq!(seen_dictionary, dictionary);
        if !dictionary {
            let mut corrupted = bytes.clone();
            // A valid i32 compressed size extending well past the column chunk.
            let oversized = [0x15, 0, 0x15, 2, 0x15, 0x80, 0x80, 1, 0];
            corrupted[start as usize..start as usize + oversized.len()].copy_from_slice(&oversized);
            assert!(matches!(
                parquet(
                    &corrupted,
                    reader.metadata(),
                    5,
                    1 << 20,
                    &mut crate::NoopDeduplicationProgress
                ),
                Err(ExecutionError::Sink)
            ));
        }
    }
}
