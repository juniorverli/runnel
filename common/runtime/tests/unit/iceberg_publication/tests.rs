use super::credential::{CREDENTIAL_INVALID, sigv4_credentials};
use super::maintain::maintenance_line;
use super::outcome::{committing_run_id, listing_event};
use super::table::partition_day;
use runnel_core::commit::CommitPointer;
use runnel_core::execution::SecretPort;
use runnel_iceberg::publish::{MaintenanceOutcome, RelistReason};
use serde_json::json;
use std::time::Duration;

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

/// A secret port that answers every reference with one text.
struct OneSecret(&'static str);

impl SecretPort for OneSecret {
    fn access(
        &mut self,
        _reference: &str,
        _timeout: Duration,
    ) -> Result<runnel_core::execution::SecretValue, runnel_core::execution::ExecutionError> {
        Ok(runnel_core::execution::SecretValue {
            version: "1".to_owned(),
            value: self.0.to_owned(),
        })
    }
}

#[test]
fn a_sigv4_credential_secret_is_strict() {
    let read = |text: &'static str| sigv4_credentials(&mut OneSecret(text), "env:CATALOG_KEY");
    assert_eq!(
        read(r#"{"access_key_id":"id","secret_access_key":"secret"}"#),
        Ok(("id".to_owned(), "secret".to_owned(), None))
    );
    assert_eq!(
        read(r#"{"access_key_id":"id","secret_access_key":"secret","session_token":"tok"}"#),
        Ok(("id".to_owned(), "secret".to_owned(), Some("tok".to_owned())))
    );
    for refused in [
        // missing, empty, unknown, wrong type, duplicate and not an object
        r#"{"access_key_id":"id"}"#,
        r#"{"access_key_id":"","secret_access_key":"secret"}"#,
        r#"{"access_key_id":"id","secret_access_key":"secret","extra":"x"}"#,
        r#"{"access_key_id":"id","secret_access_key":1}"#,
        r#"{"access_key_id":"id","secret_access_key":"secret","session_token":""}"#,
        r#"{"access_key_id":"id","access_key_id":"id2","secret_access_key":"secret"}"#,
        r#"["id","secret"]"#,
        "not json",
    ] {
        assert_eq!(
            read(refused),
            Err(CREDENTIAL_INVALID.to_owned()),
            "{refused}"
        );
    }
}

#[test]
fn a_sigv4_credential_failure_names_no_value() {
    let failure = sigv4_credentials(
        &mut OneSecret(r#"{"access_key_id":"key-canary","oops":"secret-canary"}"#),
        "env:CATALOG_KEY",
    )
    .unwrap_err();
    assert_eq!(failure, CREDENTIAL_INVALID);
    assert!(!failure.contains("canary"));
}
