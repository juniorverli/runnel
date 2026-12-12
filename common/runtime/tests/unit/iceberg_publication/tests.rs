use super::*;
use runnel_core::commit::CommitPointer;
use serde_json::json;

#[test]
fn partition_day_reads_the_one_partition_segment() {
    assert_eq!(
        partition_day("stream/partition_date=2026-11-11/part-0.parquet"),
        Ok(20768)
    );
    assert_eq!(
        partition_day("stream/partition_date=1970-01-01/part"),
        Ok(0)
    );
    assert!(
        partition_day("stream/part-0.parquet").is_err(),
        "no segment"
    );
    assert!(
        partition_day("stream/partition_date=2026-11-11/partition_date=2026-11-12/p").is_err(),
        "two segments"
    );
    assert!(partition_day("stream/partition_date=2026-13-01/part").is_err());
}

#[test]
fn a_publication_records_the_run_that_committed_the_generation() {
    // Every commit appends one history entry, so the newest names the run that committed the
    // generation. The publishing run can be another run when it publishes after a later commit.
    let pointer: CommitPointer = serde_json::from_value(json!({
        "schema_version": 1,
        "history": [
            {"run_id": "run-1", "attempt_id": "a1", "stream": "items", "mode": "append",
             "source_mode": "full_refresh", "objects": []},
            {"run_id": "run-2", "attempt_id": "a2", "stream": "users", "mode": "append",
             "source_mode": "full_refresh", "objects": []}
        ]
    }))
    .unwrap();
    assert_eq!(committing_run_id(&pointer), Some("run-2"));
    let empty: CommitPointer = serde_json::from_value(json!({"schema_version": 1})).unwrap();
    assert_eq!(committing_run_id(&empty), None);
}

#[test]
fn a_maintenance_line_names_the_table_and_the_count_removed() {
    assert_eq!(
        maintenance_line("ice_users", &MaintenanceOutcome::Unchanged),
        "iceberg table ice_users: no snapshot to expire"
    );
    assert_eq!(
        maintenance_line(
            "ice_users",
            &MaintenanceOutcome::Expired {
                removed: 3,
                metadata_location: "gs://warehouse-bucket/t/metadata/m.json".to_owned(),
            }
        ),
        "iceberg table ice_users: expired 3 snapshot references"
    );
}

#[test]
fn a_full_listing_is_logged_with_its_run_table_and_reason() {
    let event = listing_event("run-7", "ice_users", RelistReason::ViewRewritten);
    assert_eq!(event["message"], "runnel_iceberg_full_listing");
    assert_eq!(event["run_id"], "run-7");
    assert_eq!(event["table"], "ice_users");
    assert_eq!(event["reason"], "view_rewritten");
    assert_eq!(event["severity"], "WARNING");
    // A planned regroup is information, not an alert.
    let regroup = listing_event("run-7", "ice_users", RelistReason::CarryLimit);
    assert_eq!(regroup["reason"], "carry_limit");
    assert_eq!(regroup["severity"], "INFO");
}
