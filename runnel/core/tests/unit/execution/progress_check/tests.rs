use super::*;
use crate::commit::{CursorIdentity, CursorStateKind};
use crate::execution::compile::compile;
use crate::execution::tests::documents;
use crate::expression::parse_datetime;
use serde_json::json;

/// A plan of one stream, read as `incremental` with a datetime cursor stepped by `step` when given.
fn plan(step: Option<&str>, incremental: bool) -> ExecutionPlan {
    let (mut source, mut pipeline) = documents();
    let mut cursor = json!({
        "type":"DatetimeCursor",
        "cursor_field":"date",
        "datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-01"
    });
    if let Some(step) = step {
        cursor["step"] = json!(step);
        cursor["cursor_granularity"] = json!("P1D");
    }
    source["streams"][0]["cursor_sync"] = cursor;
    if incremental {
        pipeline["streams"][0]["sync_mode"] = json!("incremental");
    }
    compile(&source, &pipeline).unwrap()
}

fn checkpoint(date: &str) -> CursorCheckpoint {
    CursorCheckpoint {
        schema_version: crate::commit::CURSOR_STATE_SCHEMA_VERSION,
        kind: CursorStateKind::Datetime,
        identity: CursorIdentity {
            manifest_version: "0.1.0".into(),
            manifest_sha256: "a".repeat(64),
            cursor_definition_sha256: "b".repeat(64),
            cursor_meaning: None,
        },
        sync_mode: SyncMode::Incremental,
        value: json!({"date": date}),
        boundary_records: BTreeMap::new(),
        http_validators: None,
        previous: None,
    }
}

fn now() -> DateTime<Utc> {
    parse_datetime("2026-09-27T00:00:00Z").unwrap()
}

fn assess_with(
    plan: &ExecutionPlan,
    records: u64,
    prior: Option<&CursorCheckpoint>,
    observed: Option<CursorCheckpoint>,
) -> RunProgress {
    let prior: BTreeMap<usize, &CursorCheckpoint> = prior
        .into_iter()
        .map(|checkpoint| (0, checkpoint))
        .collect();
    let observed: BTreeMap<usize, CursorCheckpoint> = observed
        .into_iter()
        .map(|checkpoint| (0, checkpoint))
        .collect();
    plan.assess_progress(records, &prior, &observed, now())
}

#[test]
fn a_stepped_stream_that_lags_the_clock_and_moved_nothing_is_a_stalled_window() {
    let plan = plan(Some("P1D"), true);
    let before = checkpoint("2026-09-01");
    let progress = assess_with(&plan, 0, Some(&before), None);
    assert!(!progress.progress);
    assert_eq!(progress.streams.len(), 1);
    assert_eq!(progress.streams[0].stream, "items");
    assert_eq!(progress.streams[0].reason, Reason::SteppedWindow);
    assert!(progress.warns());
}

#[test]
fn a_cursor_the_run_observed_unchanged_is_no_move() {
    let plan = plan(Some("P1D"), true);
    let before = checkpoint("2026-09-01");
    let progress = assess_with(&plan, 0, Some(&before), Some(checkpoint("2026-09-01")));
    assert!(!progress.progress);
    assert!(progress.warns());
}

#[test]
fn a_stepped_stream_whose_cursor_moved_made_progress_without_a_record() {
    let plan = plan(Some("P1D"), true);
    let before = checkpoint("2026-09-01");
    let progress = assess_with(&plan, 0, Some(&before), Some(checkpoint("2026-09-10")));
    assert!(progress.progress);
    assert!(progress.streams.is_empty());
}

#[test]
fn a_stepped_stream_within_one_step_of_the_clock_is_caught_up_and_does_not_warn() {
    let plan = plan(Some("P1D"), true);
    let before = checkpoint("2026-09-26");
    let progress = assess_with(&plan, 0, Some(&before), None);
    assert!(!progress.progress);
    assert_eq!(progress.streams[0].reason, Reason::CaughtUp);
    assert!(!progress.warns());
}

#[test]
fn a_stepped_stream_with_no_committed_cursor_is_not_caught_up() {
    let plan = plan(Some("P1D"), true);
    let progress = assess_with(&plan, 0, None, None);
    assert_eq!(progress.streams[0].reason, Reason::SteppedWindow);
    assert!(progress.warns());
}

#[test]
fn a_stream_without_a_step_that_found_nothing_new_is_caught_up() {
    let plan = plan(None, true);
    let before = checkpoint("2026-09-01");
    let progress = assess_with(&plan, 0, Some(&before), None);
    assert!(!progress.progress);
    assert_eq!(progress.streams[0].reason, Reason::CaughtUp);
    assert!(!progress.warns());
}

#[test]
fn a_record_written_is_progress_whatever_the_cursor_did() {
    let plan = plan(Some("P1D"), true);
    let before = checkpoint("2026-09-01");
    let progress = assess_with(&plan, 4, Some(&before), None);
    assert!(progress.progress);
    assert!(progress.streams.is_empty());
}

#[test]
fn a_full_refresh_stream_that_read_no_row_is_empty_and_not_without_progress() {
    let plan = plan(None, false);
    let progress = assess_with(&plan, 0, None, None);
    assert!(progress.progress);
    assert_eq!(progress.empty, ["items"]);
    assert!(!progress.warns());
}

#[test]
fn a_partitioned_state_is_read_through_its_newest_partition() {
    let plan = plan(Some("P1D"), true);
    let mut before = checkpoint("2026-09-01");
    before.value = json!({
        "partition-a": {"date": "2026-09-01"},
        "partition-b": {"date": "2026-09-26"}
    });
    let progress = assess_with(&plan, 0, Some(&before), None);
    assert_eq!(progress.streams[0].reason, Reason::CaughtUp);
}
