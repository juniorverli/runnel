use super::*;
use apache_avro::{Schema, Writer};
use std::io::Cursor;

fn avro(records: &[i64]) -> Vec<u8> {
    let schema = Schema::parse_str(
        r#"{"type":"record","name":"ExchangeRate","fields":[{"name":"timestamp","type":"long"}]}"#,
    )
    .unwrap();
    let mut writer = Writer::new(&schema, Vec::new()).unwrap();
    for timestamp in records {
        writer
            .append_value(Value::Record(vec![(
                "timestamp".into(),
                Value::Long(*timestamp),
            )]))
            .unwrap();
    }
    writer.into_inner().unwrap()
}

#[test]
fn matches_the_exact_single_timestamp_record() {
    let report = reconcile(
        Cursor::new(avro(&[1_788_210_000])),
        Cursor::new(avro(&[1_788_210_000])),
    )
    .unwrap();
    assert_eq!(report.full_refresh_ids, vec![1_788_210_000]);
    assert_eq!(report.incremental_ids, vec![1_788_210_000]);
    assert_eq!(report.full_refresh_count, 1);
    assert!(report.exact_match);
}

#[test]
fn rejects_different_ids_even_when_record_counts_match() {
    let report = reconcile(Cursor::new(avro(&[1])), Cursor::new(avro(&[2]))).unwrap();
    assert!(!report.exact_match);
}

#[test]
fn rejects_multiple_records_for_the_one_day_reference_window() {
    assert_eq!(
        read_timestamps(Cursor::new(avro(&[1, 2]))),
        Err("unexpected_record_count")
    );
}

#[test]
fn rejects_invalid_avro() {
    assert_eq!(
        read_timestamps(Cursor::new(b"not avro")),
        Err("avro_invalid")
    );
}
