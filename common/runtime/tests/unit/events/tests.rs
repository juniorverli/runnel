use super::*;
use runnel_core::commit::{CasResult, CommitError, VersionedObject};
use runnel_core::events::PublishFailure;

#[cfg(feature = "iceberg")]
#[test]
fn a_run_whose_snapshot_is_pending_logs_its_events_as_pending() {
    let event = pending_event("run-3", "catalog_unavailable");
    assert_eq!(event["message"], "runnel_events_publication");
    assert_eq!(event["severity"], "WARNING");
    assert_eq!(event["run_id"], "run-3");
    assert_eq!(event["pending"], true);
    assert_eq!(event["reason"], "catalog_unavailable");
}

#[test]
fn a_decode_over_the_memory_budget_is_too_large_and_other_decode_failures_are_not() {
    assert_eq!(
        decode_error(ExecutionError::Budget),
        EventError::ObjectTooLarge
    );
    assert_eq!(decode_error(ExecutionError::Sink), EventError::DecodeFailed);
}

#[test]
fn an_object_whose_columns_differ_from_the_current_schema_is_a_schema_mismatch() {
    assert_eq!(
        decode_error(ExecutionError::Unsupported),
        EventError::SchemaMismatch
    );
}

/// A control store that counts every call, so a test can show the store was not touched.
#[derive(Default)]
struct CountingStore {
    calls: usize,
}

impl CommitControlPort for CountingStore {
    fn read(
        &mut self,
        _path: &str,
        _timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.calls += 1;
        Ok(None)
    }

    fn create_immutable(
        &mut self,
        _path: &str,
        _bytes: Vec<u8>,
        _timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.calls += 1;
        Err(CommitError::StoreFailure)
    }

    fn compare_and_swap(
        &mut self,
        _path: &str,
        _expected: Option<u64>,
        _bytes: Vec<u8>,
        _timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.calls += 1;
        Ok(CasResult::Written { generation: 1 })
    }
}

fn destination_bytes(events: Value) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "type": "gcs",
        "bucket": "example-bucket",
        "format": "parquet",
        "write_mode": "append",
        "schema": {"type": "object"},
        "events": events
    }))
    .expect("json")
}

#[test]
fn an_invalid_events_block_is_refused_before_the_store_is_touched() {
    let mut store = CountingStore::default();
    let bytes = destination_bytes(serde_json::json!({
        "topic": "projects/example-project/topics/call-events",
        "source": "urn:runnel:example-org:connections:example-connection",
        "key": "{{ record['id'] }}",
        "ordering": "yes"
    }));

    let refused = prepare_run(&mut store, "herbarium-memos", &bytes);

    assert_eq!(refused, Err("RNL-DESTINATION-EVENTS-ORDERING-INVALID"));
    assert_eq!(store.calls, 0, "no effect for a refused block");
}

#[test]
fn a_valid_events_block_records_the_baseline_before_the_run() {
    let mut store = CountingStore::default();
    let bytes = destination_bytes(serde_json::json!({
        "topic": "projects/example-project/topics/call-events",
        "source": "urn:runnel:example-org:connections:example-connection",
        "key": "{{ record['id'] }}"
    }));

    assert_eq!(
        prepare_run(&mut store, "herbarium-memos", &bytes),
        Ok(Some(runnel_core::events::CursorBefore::At(None))),
        "a connection with no history starts at its beginning"
    );
    assert!(store.calls > 0, "the baseline is written");
}

#[test]
fn a_destination_without_the_block_touches_nothing() {
    let mut store = CountingStore::default();
    let bytes = serde_json::to_vec(&serde_json::json!({
        "type": "gcs",
        "bucket": "example-bucket",
        "format": "parquet",
        "write_mode": "append",
        "schema": {"type": "object"}
    }))
    .expect("json");

    assert_eq!(prepare_run(&mut store, "herbarium-memos", &bytes), Ok(None));
    assert_eq!(store.calls, 0);
}

fn report(error: Option<EventError>) -> EventReport {
    EventReport {
        published: 3,
        skipped: 0,
        skip_reason: None,
        pending_runs: 0,
        pending_rows: 0,
        error,
        cursor_advanced: error.is_none(),
        cursor_run_id: Some("run-2".to_owned()),
        error_object: None,
        error_run: None,
        resumed_from: None,
    }
}

#[test]
fn a_complete_publication_logs_its_count_and_the_cursor_position_at_info() {
    assert_eq!(
        publication_event("run-3", &report(None)),
        serde_json::json!({
            "severity": "INFO",
            "message": "runnel_events_publication",
            "run_id": "run-3",
            "published": 3,
            "skipped": 0,
            "skip_reason": null,
            "pending": false,
            "pending_runs": 0,
            "pending_rows": 0,
            "cursor_run_id": "run-2",
            "error_code": null,
            "error_object": null,
            "error_run_id": null,
            "resumed_from": null,
        })
    );
}

#[test]
fn a_resumed_publication_logs_where_it_resumed_from() {
    let mut resumed = report(None);
    resumed.resumed_from = Some(runnel_core::events::ResumePosition {
        run_id: "run-3".to_owned(),
        object: 2,
        object_sha256: "digest".to_owned(),
        records: 500,
        row: 120,
    });
    let event = publication_event("run-3", &resumed);
    assert_eq!(
        event["resumed_from"],
        serde_json::json!({"run_id": "run-3", "object": 2, "row": 120})
    );
}

#[test]
fn a_stale_position_names_its_run_and_the_two_repairs() {
    let mut stale = report(Some(EventError::CursorPositionStale));
    stale.error_run = Some("run-3".to_owned());
    let event = publication_event("run-3", &stale);
    assert_eq!(event["error_code"], "RNL-EVENTS-CURSOR-POSITION-STALE");
    assert_eq!(event["error_run_id"], "run-3");
    let action = event["operator_action"].as_str().unwrap_or_default();
    assert!(
        action.contains("position") && action.contains("run_id"),
        "the remedy names both repairs: {action}"
    );
}

#[test]
fn skipped_rows_are_counted_with_the_first_reason_at_warning() {
    let mut skipped = report(None);
    skipped.skipped = 2;
    skipped.skip_reason = Some(EventError::KeyInvalid);
    let event = publication_event("run-3", &skipped);
    assert_eq!(event["severity"], "WARNING");
    assert_eq!(event["skipped"], 2);
    assert_eq!(event["skip_reason"], "RNL-EVENTS-KEY-INVALID");
}

#[test]
fn pending_work_is_reported_as_an_upper_bound_in_rows_and_runs() {
    let mut pending = report(None);
    pending.pending_runs = 2;
    pending.pending_rows = 40;
    let event = publication_event("run-3", &pending);
    assert_eq!(event["pending_runs"], 2);
    assert_eq!(event["pending_rows"], 40);
}

#[test]
fn a_failure_logs_its_code_at_warning_and_keeps_the_cursor_position() {
    let event = publication_event(
        "run-3",
        &report(Some(EventError::Publish(PublishFailure::Unavailable))),
    );
    assert_eq!(event["severity"], "WARNING");
    assert_eq!(event["error_code"], "RNL-EVENTS-PUBLISH-UNAVAILABLE");
    assert_eq!(event["cursor_run_id"], "run-2");
}

#[test]
fn a_failure_reports_its_code_and_that_the_next_run_repeats_it() {
    let event = publication_event(
        "run-3",
        &report(Some(EventError::Publish(PublishFailure::Unavailable))),
    );
    assert_eq!(event["error_code"], "RNL-EVENTS-PUBLISH-UNAVAILABLE");
    assert_eq!(
        event["operator_action"],
        "The next successful run publishes the pending events."
    );
}

#[test]
fn an_invalid_cursor_tells_the_operator_to_repair_it_not_to_wait_for_a_run() {
    let event = publication_event("run-3", &report(Some(EventError::CursorInvalid)));
    assert_eq!(event["error_code"], "RNL-EVENTS-CURSOR-INVALID");
    assert_eq!(
        event["operator_action"],
        "An operator must repair the event cursor, and nothing is published until then."
    );
}

#[test]
fn a_schema_mismatch_or_a_removed_stream_names_its_run_and_the_remedy() {
    for error in [EventError::SchemaMismatch, EventError::StreamRemoved] {
        let mut stopped = report(Some(error));
        stopped.error_run = Some("run-1".to_owned());
        let event = publication_event("run-3", &stopped);
        assert_eq!(event["severity"], "WARNING");
        assert_eq!(event["error_code"], error.code());
        assert_eq!(event["error_run_id"], "run-1");
        let action = event["operator_action"].as_str().unwrap_or_default();
        assert!(
            action.contains("the named run") && action.contains("event cursor"),
            "the remedy names the run and the cursor: {action}"
        );
    }
}
