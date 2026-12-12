use super::*;

struct CancelOnCheckpoint {
    calls: usize,
    stop_at: usize,
}

impl DeduplicationProgress for CancelOnCheckpoint {
    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        self.calls += 1;
        if self.calls == self.stop_at {
            Err(ExecutionError::Cancelled)
        } else {
            Ok(())
        }
    }

    fn bound_write_timeout(
        &mut self,
        timeout: std::time::Duration,
    ) -> Result<std::time::Duration, ExecutionError> {
        Ok(timeout)
    }
}

#[test]
fn tiny_footer_cannot_reserve_an_enormous_compact_thrift_list_or_map() {
    for footer in [
        vec![0x19, 0xfc, 0xff, 0xff, 0xff, 0xff, 0x07, 0],
        vec![0x1b, 0xff, 0xff, 0xff, 0xff, 0x07, 0x88, 0],
    ] {
        let mut object = b"PAR1".to_vec();
        object.extend_from_slice(&footer);
        object.extend_from_slice(&(footer.len() as u32).to_le_bytes());
        object.extend_from_slice(b"PAR1");
        assert!(parquet_footer(&object, 1 << 20, &mut crate::NoopDeduplicationProgress).is_err());
    }
}

#[test]
fn deflate_and_zstandard_blocks_stop_at_the_budget_while_decoding() {
    let raw = vec![7u8; 100_000];
    let deflated = miniz_oxide::deflate::compress_to_vec(&raw, 9);
    assert_eq!(deflate_block(&deflated, 100_000).unwrap(), raw);
    assert!(matches!(
        deflate_block(&deflated, 99_999),
        Err(ExecutionError::Budget)
    ));
    let zstandard = zstd::bulk::compress(&raw, 3).unwrap();
    assert_eq!(zstandard_block(&zstandard, 100_000).unwrap(), raw);
    assert!(matches!(
        zstandard_block(&zstandard, 99_999),
        Err(ExecutionError::Budget)
    ));
}

#[test]
fn avro_string_length_must_fit_the_decompressed_block() {
    let schema = apache_avro::Schema::parse_str(
        r#"{"type":"record","name":"r","fields":[{"name":"s","type":"string"}]}"#,
    )
    .unwrap();
    // A declared length of 1,000,000 bytes with no following string data.
    assert!(
        avro_rows(
            &[0x80, 0x89, 0x7a],
            1,
            &schema,
            &mut ScanProgress::new(&mut crate::NoopDeduplicationProgress)
        )
        .is_err()
    );
}

#[test]
fn page_header_preflight_rejects_enormous_nested_binary_and_list_lengths() {
    for header in [
        vec![0x1c, 0x18, 0xff, 0xff, 0xff, 0xff, 0x07, 0, 0],
        vec![0x1c, 0x19, 0xfc, 0xff, 0xff, 0xff, 0xff, 0x07, 0, 0],
    ] {
        assert!(
            parquet_page_header(
                &header,
                1 << 20,
                &mut ScanProgress::new(&mut crate::NoopDeduplicationProgress)
            )
            .is_err()
        );
    }
}

#[test]
fn avro_header_requires_exact_native_schema_before_reader_parsing() {
    let schema = apache_avro::Schema::parse_str(
        r#"{"type":"record","name":"r","fields":[{"name":"s","type":"string"}]}"#,
    )
    .unwrap();
    let mut writer = apache_avro::Writer::new(&schema, Vec::new()).unwrap();
    writer.flush().unwrap();
    let mut bytes = writer.into_inner().unwrap();
    assert!(
        avro(
            &bytes,
            &schema,
            1,
            1 << 20,
            &mut crate::NoopDeduplicationProgress
        )
        .is_ok()
    );
    let expected = serde_json::to_vec(&schema).unwrap();
    let start = bytes
        .windows(expected.len())
        .position(|window| window == expected)
        .unwrap();
    bytes[start] = b'[';
    assert!(matches!(
        avro(
            &bytes,
            &schema,
            1,
            1 << 20,
            &mut crate::NoopDeduplicationProgress
        ),
        Err(ExecutionError::Unsupported)
    ));
}

#[test]
fn avro_preflight_checks_cancellation_around_decompression_and_during_rows() {
    let schema = apache_avro::Schema::parse_str(
        r#"{"type":"record","name":"r","fields":[{"name":"s","type":"string"}]}"#,
    )
    .unwrap();
    let mut writer =
        apache_avro::Writer::with_codec(&schema, Vec::new(), apache_avro::Codec::Snappy).unwrap();
    for _ in 0..512 {
        writer
            .append_value(apache_avro::types::Value::Record(vec![(
                "s".into(),
                apache_avro::types::Value::String("x".into()),
            )]))
            .unwrap();
    }
    let bytes = writer.into_inner().unwrap();
    for stop_at in [3, 4, 5] {
        let mut progress = CancelOnCheckpoint { calls: 0, stop_at };
        assert!(matches!(
            avro(&bytes, &schema, 512, 1 << 20, &mut progress),
            Err(ExecutionError::Cancelled)
        ));
        assert_eq!(progress.calls, stop_at);
    }
}

#[test]
fn parquet_preflight_checks_cancellation_inside_nested_structures() {
    // One compact-Thrift list with 300 inline booleans, followed by STOP.
    let mut structure = vec![0x19, 0xf1, 0xac, 0x02];
    structure.extend(std::iter::repeat_n(1, 300));
    structure.push(0);
    let mut object = b"PAR1".to_vec();
    object.extend_from_slice(&structure);
    object.extend_from_slice(&(structure.len() as u32).to_le_bytes());
    object.extend_from_slice(b"PAR1");
    let mut footer_progress = CancelOnCheckpoint {
        calls: 0,
        stop_at: 2,
    };
    assert!(matches!(
        parquet_footer(&object, 1 << 20, &mut footer_progress),
        Err(ExecutionError::Cancelled)
    ));
    let mut header_progress = CancelOnCheckpoint {
        calls: 0,
        stop_at: 2,
    };
    assert!(matches!(
        parquet_page_header(
            &structure,
            1 << 20,
            &mut ScanProgress::new(&mut header_progress)
        ),
        Err(ExecutionError::Cancelled)
    ));
}
