use super::*;
use runnel_core::commit::HistoryReadFailure;
use serde_json::json;

#[test]
fn invalid_native_dates_are_refused_even_when_outside_query() {
    for value in [
        json!(null),
        json!("2026-02-29"),
        json!("2026-1-01"),
        json!(42),
    ] {
        assert_eq!(
            row_date(&json!({"_runnel_partition_date": value})),
            Err(CommitError::InvalidPreparedOutput)
        );
    }
    assert_eq!(
        row_date(&json!({})),
        Err(CommitError::InvalidPreparedOutput)
    );
}

#[test]
fn decoder_deadline_retains_history_read_diagnostic() {
    let history = HistoryReadContext::new(Duration::ZERO, None);
    let mut progress = ScanProgress::new(&history);
    let error = progress
        .decode(&[], &json!({}), DestinationFormat::Avro, 1, 1, 1)
        .unwrap_err();
    assert!(matches!(error, CommitError::HistoryRead(diagnostic)
        if diagnostic.failure == HistoryReadFailure::DeadlineExceeded));
}
