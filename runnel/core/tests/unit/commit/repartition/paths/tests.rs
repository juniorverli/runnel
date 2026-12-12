use super::*;

#[test]
fn maintenance_record_path_is_pinned() {
    assert_eq!(
        maintenance_record_path("c", "r", "a"),
        "maintenance/c/r/a.json"
    );
}

#[test]
fn is_maintenance_path_matches_only_maintenance_records() {
    assert!(is_maintenance_path("maintenance/c/r/a.json"));
    assert!(!is_maintenance_path("commits/c/r/a.json"));
    assert!(!is_maintenance_path("outcomes/c/r/a.json"));
}

#[test]
fn staging_prefix_is_pinned_with_and_without_target_prefix() {
    assert_eq!(staging_prefix("", "c"), "_runnel/staging/c/");
    assert_eq!(
        staging_prefix("archive/x", "c"),
        "archive/x/_runnel/staging/c/"
    );
}

#[test]
fn attempt_staging_prefix_is_pinned_with_and_without_target_prefix() {
    assert_eq!(
        attempt_staging_prefix("archive/x", "c", "r", "a"),
        "archive/x/_runnel/staging/c/r/a/"
    );
    assert_eq!(
        attempt_staging_prefix("", "c", "r", "a"),
        "_runnel/staging/c/r/a/"
    );
}
