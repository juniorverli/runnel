use super::*;

#[test]
fn partition_path_segment_round_trips() {
    for day in [
        NaiveDate::from_ymd_opt(2026, 11, 11).unwrap(),
        NaiveDate::from_ymd_opt(2026, 2, 28).unwrap(),
        NaiveDate::from_ymd_opt(2028, 2, 29).unwrap(),
        NaiveDate::from_ymd_opt(1970, 1, 1).unwrap(),
        NaiveDate::from_ymd_opt(9999, 12, 31).unwrap(),
    ] {
        let date = PartitionDate::checked(day).unwrap();
        let segment = date.path_segment();
        assert_eq!(PartitionDate::parse_path_segment(&segment), Some(date));
        assert_eq!(
            segment,
            format!("partition_date={}", day.format("%Y-%m-%d"))
        );
    }
    assert_eq!(
        PartitionDate::parse_path_segment("partition_date=2026-02-29"),
        None,
        "2026 is not a leap year"
    );
}

#[test]
fn a_segment_refuses_an_invalid_date_a_missing_prefix_and_trailing_text() {
    assert_eq!(
        PartitionDate::parse_path_segment("partition_date=2026-13-01"),
        None
    );
    assert_eq!(
        PartitionDate::parse_path_segment("2026-11-11"),
        None,
        "the prefix is missing"
    );
    assert_eq!(
        PartitionDate::parse_path_segment("partition_date=2026-11-11x"),
        None
    );
    assert_eq!(
        PartitionDate::parse_path_segment("partition_date=2026-11-11/part"),
        None
    );
    assert_eq!(
        PartitionDate::parse_path_segment("partition_date=2026-11-1"),
        None,
        "the date is not canonical"
    );
    assert_eq!(
        PartitionDate::parse_path_segment("partition_date=0000-01-01"),
        None
    );
}

#[test]
fn timestamp_partitions_follow_utc_calendar_boundaries() {
    let policy =
        DatePartitionPolicy::new(vec!["updated_at".into()], DateFieldKind::DateTime).unwrap();
    let extracted_at = DateTime::parse_from_rfc3339("2026-11-05T12:00:00Z")
        .unwrap()
        .to_utc();

    for (timestamp, expected_segment) in [
        ("2024-02-29T12:59:59.999999Z", "partition_date=2024-02-29"),
        ("2024-02-29T13:00:00Z", "partition_date=2024-02-29"),
        ("2024-02-28T23:59:59.999999Z", "partition_date=2024-02-28"),
        ("2024-02-28T19:00:00-05:00", "partition_date=2024-02-29"),
        ("2024-02-29T23:59:59.999999Z", "partition_date=2024-02-29"),
        ("2024-02-29T19:00:00-05:00", "partition_date=2024-03-01"),
        ("2025-02-28T23:59:59.999999Z", "partition_date=2025-02-28"),
        ("2025-03-01T00:00:00Z", "partition_date=2025-03-01"),
        ("2024-12-31T23:59:59.999999Z", "partition_date=2024-12-31"),
        ("2024-12-31T19:00:00-05:00", "partition_date=2025-01-01"),
    ] {
        let partition = policy
            .partition_with_extracted_at(&json!({"updated_at": timestamp}), extracted_at)
            .unwrap();
        assert_eq!(partition.path_segment(), expected_segment, "{timestamp}");
    }
}
