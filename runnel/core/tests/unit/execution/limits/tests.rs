use super::*;
use serde_json::json;

#[test]
fn every_connection_limit_bound_is_one_a_run_accepts() {
    let set = |field: &str, value: u64| {
        let connection = ConnectionLimits::from_connection(&json!({"limits": {field: value}}));
        let mut limits = Limits::run_default();
        let size = |v: Option<usize>| v.unwrap_or(usize::MAX);
        match field {
            "max_requests" => limits.requests = size(connection.requests),
            "max_pages" => limits.pages = size(connection.pages),
            "max_records" => limits.records = size(connection.records),
            "max_response_bytes" => limits.response_bytes = size(connection.response_bytes),
            "max_total_bytes" => limits.total_bytes = size(connection.total_bytes),
            "max_partitions" => limits.partitions = size(connection.partitions),
            "max_retries" => limits.retries = size(connection.retries),
            "max_retry_delay_seconds" => {
                limits.retry_delay = Duration::from_secs(connection.retry_delay_seconds.unwrap())
            }
            "deadline_seconds" => {
                limits.elapsed = Duration::from_secs(connection.deadline_seconds.unwrap())
            }
            other => panic!("{other} has no mapping"),
        }
        limits
    };
    assert!(Limits::run_default().validate(Mode::Extract).is_ok());
    for (field, low, high) in CONNECTION_LIMIT_FIELDS {
        for value in [*low, *high] {
            assert!(
                set(field, value).validate(Mode::Extract).is_ok(),
                "{field} = {value}"
            );
        }
        // One past the top is refused by the connection, and would be by the run.
        assert_eq!(
            ConnectionLimits::from_connection(&json!({"limits": {*field: high + 1}})),
            ConnectionLimits::default(),
            "{field}"
        );
    }
}

#[test]
fn each_connection_limit_lands_in_its_own_field() {
    let connection = ConnectionLimits::from_connection(&json!({"limits": {
        "max_requests": 11, "max_pages": 12, "max_records": 13, "max_response_bytes": 14,
        "max_total_bytes": 15, "max_partitions": 16, "max_retries": 7,
        "max_retry_delay_seconds": 18, "deadline_seconds": 1900
    }}));
    assert_eq!(
        connection,
        ConnectionLimits {
            requests: Some(11),
            pages: Some(12),
            records: Some(13),
            response_bytes: Some(14),
            total_bytes: Some(15),
            partitions: Some(16),
            retries: Some(7),
            retry_delay_seconds: Some(18),
            deadline_seconds: Some(1900),
        }
    );
}
