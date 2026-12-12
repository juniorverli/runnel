use super::*;

#[test]
fn opt_in_uses_durable_extraction_date_for_null_and_invalid_values() {
    let policy = DatePartitionPolicy::from_configuration(
        &json!({"source_path":["updated_at"],"source_type":"date-time","fallback_invalid":true}),
    )
    .unwrap();
    let strict =
        DatePartitionPolicy::new(vec!["updated_at".into()], DateFieldKind::DateTime).unwrap();
    let at = DateTime::parse_from_rfc3339("2026-11-05T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    for row in [
        json!({}),
        json!({"updated_at":null}),
        json!({"updated_at":"bad"}),
        json!({"updated_at":123}),
        json!({"updated_at":"0000-01-01T00:00:00Z"}),
    ] {
        assert_eq!(
            policy
                .partition_with_extracted_at(&row, at)
                .unwrap()
                .column_value(),
            "2026-11-05"
        );
    }
    assert!(
        strict
            .partition_with_extracted_at(&json!({"updated_at":null}), at)
            .is_err()
    );
    assert!(DatePartitionPolicy::from_configuration(&json!({"source_path":["updated_at"],"source_type":"date-time","fallback_invalid":"true"})).is_err());
    assert_eq!(
        policy
            .partition_with_extracted_at(&json!({"updated_at":"2024-01-02T23:00:00-03:00"}), at)
            .unwrap()
            .column_value(),
        "2024-01-03"
    );
    let date = DatePartitionPolicy::from_configuration(
        &json!({"source_path":["updated_at"],"source_type":"date","fallback_invalid":true}),
    )
    .unwrap();
    assert_eq!(
        date.partition_with_extracted_at(&json!({"updated_at":"2024-02-30"}), at)
            .unwrap()
            .column_value(),
        "2026-11-05"
    );
    assert_eq!(
        date.partition_with_extracted_at(&json!({"updated_at":"2024-02-29"}), at)
            .unwrap()
            .column_value(),
        "2024-02-29"
    );
}

#[test]
fn transformed_window_label_supplies_an_absent_partition_field() {
    let context = mapping::RecordContext {
        connection_id: "connection".into(),
        stream_key: "stream".into(),
        record_offset: 0,
        generation_id: 1,
        extracted_at: DateTime::parse_from_rfc3339("2026-11-05T12:00:00Z")
            .unwrap()
            .to_utc(),
        loaded_at: DateTime::parse_from_rfc3339("2026-11-05T12:00:00Z")
            .unwrap()
            .to_utc(),
        run_id: "run".into(),
        attempt_id: "attempt".into(),
    };
    let policy = DatePartitionPolicy::new(
        vec!["_runnel_scope_interval_start".into()],
        DateFieldKind::DateTime,
    )
    .unwrap();
    let mut row = json!({"_runnel_scope_interval_start":"2026-07-08T00:00:00.000Z"});
    policy
        .prepare_mapped_record_in_place(&json!({}), &mut row, &context, 0, 0)
        .unwrap();
    assert_eq!(row[PARTITION_COLUMN], "2026-07-08");

    // The window end is a label the transformation adds too: the day is the window's last day,
    // not the extraction day (2026-11-05).
    let policy = DatePartitionPolicy::new(
        vec!["_runnel_scope_interval_end".into()],
        DateFieldKind::DateTime,
    )
    .unwrap();
    let mut row = json!({"_runnel_scope_interval_end":"2026-07-08T23:59:59.999Z"});
    policy
        .prepare_mapped_record_in_place(&json!({}), &mut row, &context, 0, 0)
        .unwrap();
    assert_eq!(row[PARTITION_COLUMN], "2026-07-08");

    let policy =
        DatePartitionPolicy::new(vec!["surveyStart".into()], DateFieldKind::DateTime).unwrap();
    let original = json!({"surveyStart":"2026-07-09T00:00:00Z"});
    let mut transformed = json!({"surveyStart":"2026-11-05T00:00:00Z"});
    policy
        .prepare_mapped_record_in_place(&original, &mut transformed, &context, 0, 0)
        .unwrap();
    assert_eq!(transformed[PARTITION_COLUMN], "2026-07-09");
}
