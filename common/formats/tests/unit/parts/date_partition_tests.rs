use super::*;

#[test]
fn bounded_json_count_matches_serialization_and_rejects_before_encoding() {
    let record = serde_json::json!({"text": "é\n\"\\", "values": [true, null, 123]});
    let size = serde_json::to_vec(&record).unwrap().len();
    assert_eq!(bounded_json_size(&record, size), Ok(size));
    assert_eq!(
        bounded_json_size(&record, size - 1),
        Err(ExecutionError::Budget)
    );
    assert_eq!(
        bounded_json_size(&serde_json::json!("x".repeat(1_000_000)), 64),
        Err(ExecutionError::Budget)
    );
}

#[test]
fn new_day_admission_stops_at_4096_but_existing_day_can_reappear() {
    let mut parts = BTreeMap::<PartKey, ()>::new();
    let first = chrono::NaiveDate::from_ymd_opt(2000, 1, 1).unwrap();
    for offset in 0..4096 {
        let date = first + chrono::Duration::days(offset);
        let key = PartKey {
            stream: 0,
            day: Some(
                PartitionDate::from_column(Some(&serde_json::json!(
                    date.format("%Y-%m-%d").to_string()
                )))
                .unwrap(),
            ),
        };
        admit_partition(&parts, key, 1 << 20).unwrap();
        parts.insert(key, ());
    }
    let key = PartKey {
        stream: 0,
        day: Some(PartitionDate::from_column(Some(&serde_json::json!("2020-01-01"))).unwrap()),
    };
    assert_eq!(
        admit_partition(&parts, key, 1 << 20),
        Err(ExecutionError::Budget)
    );
    admit_partition(&parts, *parts.keys().next().unwrap(), 1 << 20).unwrap();
    admit_partition(&parts, PartKey { stream: 1, ..key }, 1 << 20).unwrap();
}
