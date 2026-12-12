use super::*;

#[test]
fn columns_are_the_eight_runnel_names_under_the_prefix() {
    assert_eq!(FILE_COLUMNS.len(), 8);
    for column in FILE_COLUMNS {
        assert!(column.starts_with(super::super::RUNNEL_COLUMN_PREFIX));
        assert!(column.starts_with("_runnel_file_"));
    }
    let mut sorted = FILE_COLUMNS.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), 8, "no column repeats");
}

#[test]
fn statuses_round_trip_and_only_stored_and_reused_hold_an_object() {
    let texts: Vec<_> = FileStatus::ALL
        .iter()
        .map(|status| status.as_str())
        .collect();
    assert_eq!(
        texts,
        [
            "stored",
            "reused",
            "skipped",
            "missing",
            "expired",
            "auth_failed",
            "failed",
            "deferred"
        ]
    );
    for status in FileStatus::ALL {
        assert_eq!(FileStatus::parse(status.as_str()), Some(status));
    }
    assert_eq!(FileStatus::parse("Stored"), None);
    let with_object: Vec<_> = FileStatus::ALL
        .into_iter()
        .filter(|status| status.has_object())
        .collect();
    assert_eq!(with_object, [FileStatus::Stored, FileStatus::Reused]);
}
