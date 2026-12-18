use super::*;
use parquet::file::properties::{DEFAULT_PAGE_SIZE, EnabledStatistics, WriterVersion};

#[test]
fn parquet_writer_properties_pin_default_codec_and_column_dictionaries() {
    let default_codec = parquet_codec(Compression::Default).unwrap();
    assert_eq!(
        default_codec,
        ParquetCodec::ZSTD(ZstdLevel::try_new(1).unwrap())
    );
    assert_eq!(
        parquet_codec(Compression::Snappy).unwrap(),
        ParquetCodec::SNAPPY
    );
    let identity = PartIdentity {
        pipeline_id: "conn",
        run_id: "run",
        attempt_id: "attempt",
    };
    let props = parquet_writer_properties(default_codec, &identity, 0);
    assert_eq!(props.max_row_group_row_count(), Some(64 * 1024));
    assert_eq!(props.data_page_size_limit(), DEFAULT_PAGE_SIZE);
    assert_eq!(props.writer_version(), WriterVersion::PARQUET_1_0);

    for raw_col in ["_runnel_raw_id", "_runnel_record_json"] {
        let path = ColumnPath::from(raw_col);
        assert!(!props.dictionary_enabled(&path), "{raw_col}");
        assert_eq!(props.compression(&path), default_codec, "{raw_col}");
        assert_eq!(
            props.statistics_enabled(&path),
            EnabledStatistics::Page,
            "{raw_col}"
        );
    }

    for dict_col in [
        "_runnel_extracted_at",
        "_runnel_generation_id",
        "_runnel_metadata_json",
        "id",
        "name",
        "status",
    ] {
        let path = ColumnPath::from(dict_col);
        assert!(props.dictionary_enabled(&path), "{dict_col}");
        assert_eq!(props.compression(&path), default_codec, "{dict_col}");
        assert_eq!(
            props.statistics_enabled(&path),
            EnabledStatistics::Page,
            "{dict_col}"
        );
    }
}
