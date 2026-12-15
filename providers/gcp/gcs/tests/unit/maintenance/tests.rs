//! A maintenance pass over the in-memory Cloud Storage fake: what it removes, what it never may,
//! and how the budget and the cancellation signal end it.
use super::*;
use crate::flat_parts::tests::{
    BUCKET, CONN, KEY, PREFIX, Store, T, commit, names, publish, raw, stage, store, streams, target,
};
use runnel_core::commit::{CommitControlPort, pointer_path};
use runnel_core::execution::ObjectPort;
use std::sync::atomic::{AtomicBool, Ordering};

const MIN_AGE: Duration = Duration::from_secs(1800);
const BUDGET: Duration = Duration::from_secs(30);

fn control() -> Store {
    store().in_prefix(PREFIX)
}

fn data_of(control: &Store) -> Store {
    GcsObjectStore::new(BUCKET.to_owned(), control.client().clone())
}

fn staging_path(run: &str, part: usize) -> String {
    format!("{PREFIX}/_runnel/staging/{CONN}/{run}/a/stream=items/part-{part:05}.parquet")
}

fn exists(control: &Store, path: &str) -> bool {
    control
        .client()
        .fake()
        .output
        .contains_key(&format!("{BUCKET}/{path}"))
}

fn written_at(control: &Store, path: &str, at: DateTime<Utc>) {
    control
        .client()
        .fake()
        .updated_at
        .insert(path.to_owned(), at);
}

/// Mark `run` as the pipeline's active run, its lease running until tomorrow.
fn hold_lease(control: &mut Store, run: &str) {
    let path = pointer_path(CONN);
    let stored = CommitControlPort::read(control, &path, T).unwrap().unwrap();
    let mut pointer: serde_json::Value = serde_json::from_slice(&stored.bytes).unwrap();
    pointer["active_run"] = serde_json::json!({
        "run_id": run, "attempt_id": "a", "owner": "o", "fence": 1,
        "lease_deadline": (Utc::now() + chrono::Duration::days(1)).to_rfc3339(),
    });
    CommitControlPort::compare_and_swap(
        control,
        &path,
        Some(stored.generation),
        serde_json::to_vec(&pointer).unwrap(),
        T,
    )
    .unwrap();
}

fn options(budget: Duration) -> MaintenanceOptions<'static> {
    MaintenanceOptions {
        min_age: MIN_AGE,
        budget,
        max_listed_objects: 10_000,
        cancellation: None,
    }
}

fn pass(
    control: &mut Store,
    flat: bool,
    options: &MaintenanceOptions<'_>,
    now: DateTime<Utc>,
) -> MaintenanceReport {
    let mut data = data_of(control);
    let streams = streams();
    let target = MaintenanceTarget {
        pipeline_id: CONN,
        prefix: PREFIX,
        flat_parts: flat.then(|| target(&streams)),
        files: None,
    };
    run_maintenance(control, &mut data, target, options, now)
}

/// A store with run `r1` committed and `abandoned` staged parts of a run that never committed.
fn committed_store(abandoned: usize) -> (Store, Vec<String>) {
    let mut control = control();
    let objects = vec![
        stage(&mut control, "r1", 0, None),
        stage(&mut control, "r1", 1, None),
    ];
    let committed = objects.iter().map(|object| object.path.clone()).collect();
    commit(&mut control, "r1", objects, false);
    for part in 0..abandoned {
        stage(&mut control, "r9", part, None);
    }
    (control, committed)
}

#[test]
fn a_live_run_never_loses_its_staged_files() {
    let (mut control, committed) = committed_store(0);
    let live = (0..3)
        .map(|part| {
            stage(&mut control, "r2", part, None);
            staging_path("r2", part)
        })
        .collect::<Vec<_>>();
    // The run is mid-way and holds its lease; even an object the store dates far back stays,
    // because it lies under the active attempt.
    hold_lease(&mut control, "r2");
    written_at(&control, &live[0], Utc::now() - chrono::Duration::days(30));
    written_at(
        &control,
        &live[1],
        Utc::now() - chrono::Duration::minutes(2),
    );
    let report = pass(&mut control, false, &options(BUDGET), Utc::now());
    assert_eq!(report.staging.deleted, 0, "{report:?}");
    assert_eq!(report.errors(), 0, "{report:?}");
    for path in live.iter().chain(&committed) {
        assert!(exists(&control, path), "{path}");
    }
}

#[test]
fn an_abandoned_runs_files_go_after_min_age_and_younger_ones_stay() {
    let (mut control, committed) = committed_store(2);
    let now = Utc::now();
    // r9 part 0 is long abandoned (the fake dates it far back); part 1 is ten minutes old, which
    // could still be a run that has not taken its lease yet.
    written_at(
        &control,
        &staging_path("r9", 1),
        now - chrono::Duration::minutes(10),
    );
    let report = pass(&mut control, false, &options(BUDGET), now);
    assert_eq!(report.staging.listed, 4);
    assert_eq!(report.staging.deleted, 1);
    assert!(report.staging.deleted_bytes > 0);
    assert_eq!(report.errors(), 0, "{report:?}");
    assert!(!report.stopped, "{report:?}");
    assert!(!exists(&control, &staging_path("r9", 0)));
    assert!(exists(&control, &staging_path("r9", 1)));
    for path in &committed {
        assert!(exists(&control, path), "{path}");
    }
    // Once min_age has passed, the second one goes too.
    let later = now + chrono::Duration::minutes(30);
    let report = pass(&mut control, false, &options(BUDGET), later);
    assert_eq!(report.staging.deleted, 1);
    assert!(!exists(&control, &staging_path("r9", 1)));
}

#[test]
fn raw_files_a_committed_view_references_are_never_removed() {
    let (mut control, committed) = committed_store(0);
    publish(&mut control).unwrap();
    for name in ["part-00000007.parquet", "notes.txt"] {
        ObjectPort::put(
            &mut control,
            &format!("{PREFIX}/raw/{CONN}/items/{name}"),
            b"stray".to_vec(),
            T,
        )
        .unwrap();
    }
    let report = pass(&mut control, true, &options(BUDGET), Utc::now());
    assert_eq!(report.flat_parts.deleted, 1, "{report:?}");
    assert_eq!(report.flat_parts.deleted_bytes, 5);
    assert_eq!(report.errors(), 0, "{report:?}");
    // The two published copies of the view stay, and so do the staged parts they came from and a
    // file this layout never wrote.
    assert_eq!(
        names(&control),
        [
            "conn/items/notes.txt",
            "conn/items/part-00000000.parquet",
            "conn/items/part-00000001.parquet"
        ]
    );
    for path in &committed {
        assert!(exists(&control, path), "{path}");
    }
    // A second pass finds nothing left to do.
    let again = pass(&mut control, true, &options(BUDGET), Utc::now());
    assert_eq!(again.deleted(), 0, "{again:?}");
    assert_eq!(raw(&control).len(), 3);
}

#[test]
fn unreachable_run_index_objects_go_and_a_pointer_without_an_index_is_no_error() {
    let (mut control, _) = committed_store(0);
    let stray = format!(
        "{PREFIX}/_runnel/control/pipelines/{CONN}/run-index/root-{}.json",
        "a".repeat(64)
    );
    ObjectPort::put(&mut control, &stray, b"{}".to_vec(), T).unwrap();
    // Pointer at a version that predates the index: nothing to collect, nothing wrong.
    let report = pass(&mut control, false, &options(BUDGET), Utc::now());
    assert_eq!(report.errors(), 0, "{report:?}");
    assert!(exists(&control, &stray));
    // Pointer at the index version, with no index reference: the stray object is unreachable.
    let path = pointer_path(CONN);
    let stored = CommitControlPort::read(&mut control, &path, T)
        .unwrap()
        .unwrap();
    let mut pointer: serde_json::Value = serde_json::from_slice(&stored.bytes).unwrap();
    pointer["schema_version"] = runnel_core::commit::POINTER_SCHEMA_VERSION_RUN_INDEX.into();
    CommitControlPort::compare_and_swap(
        &mut control,
        &path,
        Some(stored.generation),
        serde_json::to_vec(&pointer).unwrap(),
        T,
    )
    .unwrap();
    let report = pass(&mut control, false, &options(BUDGET), Utc::now());
    assert_eq!(report.errors(), 0, "{report:?}");
    assert_eq!(report.run_index.deleted, 1, "{report:?}");
    assert!(report.run_index.deleted_bytes > 0);
    assert!(!exists(&control, &stray));
}

#[test]
fn a_pass_before_any_commit_does_nothing_and_fails_nothing() {
    let mut control = control();
    stage(&mut control, "r1", 0, None);
    let report = pass(&mut control, false, &options(BUDGET), Utc::now());
    assert_eq!(report.deleted(), 0);
    assert_eq!(report.errors(), 0, "{report:?}");
    assert!(report.staging.ran && report.run_index.ran);
    assert!(exists(&control, &staging_path("r1", 0)));
}

#[test]
fn without_budget_no_collector_starts_and_nothing_is_deleted() {
    let (mut control, _) = committed_store(3);
    let before = control.client().fake().output.len();
    let report = pass(&mut control, false, &options(Duration::ZERO), Utc::now());
    assert!(report.stopped);
    assert!(!report.staging.ran && !report.run_index.ran);
    assert_eq!(report.deleted(), 0);
    assert_eq!(control.client().fake().output.len(), before);
}

#[test]
fn a_cancelled_pass_deletes_nothing() {
    let (mut control, _) = committed_store(3);
    let before = control.client().fake().output.len();
    let signal = Signal(AtomicBool::new(true));
    let options = MaintenanceOptions {
        cancellation: Some(&signal),
        ..options(BUDGET)
    };
    let report = pass(&mut control, false, &options, Utc::now());
    assert!(report.stopped);
    assert_eq!(report.deleted(), 0);
    assert_eq!(control.client().fake().output.len(), before);
}

struct Signal(AtomicBool);

impl CancellationPort for Signal {
    fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

#[test]
fn a_budget_that_runs_out_mid_deletion_leaves_the_rest_whole_and_skips_later_collectors() {
    const ABANDONED: usize = 6;
    let (mut control, committed) = committed_store(ABANDONED);
    control.client().fake().delete_delay = Duration::from_millis(80);
    let report = pass(
        &mut control,
        false,
        &options(Duration::from_millis(200)),
        Utc::now(),
    );
    let staging = &report.staging;
    assert!(staging.deleted < ABANDONED as u64, "{report:?}");
    assert_eq!(
        staging.deleted + staging.not_attempted,
        ABANDONED as u64,
        "{report:?}"
    );
    assert!(report.stopped);
    assert!(!report.run_index.ran, "a later collector must not start");
    // Each object is either wholly deleted or wholly there: nothing else changed.
    let left = (0..ABANDONED)
        .filter(|part| exists(&control, &staging_path("r9", *part)))
        .count() as u64;
    assert_eq!(left, staging.not_attempted);
    for path in &committed {
        assert!(exists(&control, path), "{path}");
    }
}

#[test]
fn a_failed_reference_check_deletes_nothing() {
    let (mut control, committed) = committed_store(2);
    // A pointer that cannot be decoded leaves what is referenced unknown.
    let path = pointer_path(CONN);
    let stored = CommitControlPort::read(&mut control, &path, T)
        .unwrap()
        .unwrap();
    CommitControlPort::compare_and_swap(
        &mut control,
        &path,
        Some(stored.generation),
        b"{".to_vec(),
        T,
    )
    .unwrap();
    let report = pass(&mut control, false, &options(BUDGET), Utc::now());
    assert_eq!(report.deleted(), 0, "{report:?}");
    assert!(report.staging.error.is_some() && report.errors() >= 1);
    assert!(exists(&control, &staging_path("r9", 0)));
    for path in &committed {
        assert!(exists(&control, path), "{path}");
    }
}

#[test]
fn the_report_adds_its_collectors() {
    let report = MaintenanceReport {
        staging: CollectorReport {
            listed: 4,
            deleted: 1,
            deleted_bytes: 10,
            failed: 1,
            ..CollectorReport::default()
        },
        run_index: CollectorReport {
            listed: 2,
            deleted: 2,
            deleted_bytes: 5,
            error: Some("store_failure"),
            ..CollectorReport::default()
        },
        ..MaintenanceReport::default()
    };
    assert_eq!(
        (
            report.listed(),
            report.deleted(),
            report.deleted_bytes(),
            report.errors()
        ),
        (6, 3, 15, 2)
    );
    assert_eq!(KEY, "[null,\"items\"]");
}

fn lines(_: &str, bytes: &[u8]) -> Result<Vec<String>, ()> {
    Ok(String::from_utf8_lossy(bytes)
        .lines()
        .map(str::to_owned)
        .collect())
}

#[test]
fn a_pass_collects_orphan_files_only_for_a_pipeline_that_lands_files() {
    let (mut control, _) = committed_store(0);
    let orphan = format!("{PREFIX}/raw/{CONN}/_files/items/orphan.opus");
    ObjectPort::put(&mut control, &orphan, b"x".to_vec(), T).unwrap();
    let file_streams = vec![crate::flat_parts::FlatStream {
        key: KEY.to_owned(),
        dir: "items".to_owned(),
        empty_part: None,
    }];
    let selected = vec![KEY.to_owned()];
    let files = MaintenanceFiles {
        target: FilesTarget {
            pipeline_id: CONN,
            prefix: PREFIX,
            raw_path: CONN,
            file_streams: &file_streams,
            selected_keys: &selected,
        },
        read_paths: &lines,
    };
    let mut data = data_of(&control);
    let mut target = MaintenanceTarget {
        pipeline_id: CONN,
        prefix: PREFIX,
        flat_parts: None,
        files: None,
    };
    // No files block: the files folder is never listed, so the object stays.
    let report = run_maintenance(
        &mut control,
        &mut data,
        target,
        &options(BUDGET),
        Utc::now(),
    );
    assert!(!report.files.ran, "{report:?}");
    assert!(exists(&control, &orphan));
    // The object is old to the fake, but the committed parts of the helper hold no file column
    // entries (their bytes are not paths), and no reference names it.
    target.files = Some(files);
    let report = run_maintenance(
        &mut control,
        &mut data,
        target,
        &options(BUDGET),
        Utc::now(),
    );
    assert!(report.files.ran, "{report:?}");
    assert_eq!(
        (report.files.listed, report.files.deleted),
        (1, 1),
        "{report:?}"
    );
    assert_eq!(report.errors(), 0, "{report:?}");
    assert!(!exists(&control, &orphan));
}

fn result_of(report: &MaintenanceReport, collector: Collector) -> &CollectorResult {
    report
        .results
        .iter()
        .find(|result| result.collector == collector)
        .unwrap_or_else(|| panic!("no result for {collector:?}: {report:?}"))
}

#[test]
fn every_failure_class_has_a_closed_reason_and_a_failed_collector_keeps_its_listed_count() {
    let diagnostic = |failure| {
        CommitError::HistoryRead(HistoryReadDiagnostic {
            failure,
            segment_sequence: None,
            segments_verified: 0,
            elapsed_ms: 0,
        })
    };
    for (error, reason, class) in [
        (
            diagnostic(HistoryReadFailure::DeadlineExceeded),
            CollectorReason::HistoryDeadlineExceeded,
            "history_deadline_exceeded",
        ),
        (
            diagnostic(HistoryReadFailure::StorageFailed),
            CollectorReason::StorageFailed,
            "storage_failed",
        ),
        (
            CommitError::StoreFailure,
            CollectorReason::StorageFailed,
            "storage_failed",
        ),
        (
            CommitError::StagingLimitExceeded,
            CollectorReason::GcObjectLimitExceeded,
            "gc_object_limit_exceeded",
        ),
        (
            diagnostic(HistoryReadFailure::Cancelled),
            CollectorReason::Cancelled,
            "cancelled",
        ),
        (
            CommitError::InvalidPointer,
            CollectorReason::Other,
            "control_state_invalid",
        ),
    ] {
        let report = CollectorReport::failed_with(&error, 7);
        assert_eq!(report.reason, Some(reason), "{class}");
        assert_eq!(report.error, Some(class));
        assert_eq!(report.listed, 7, "a failed collector keeps what it listed");
        assert_eq!(report.outcome(), CollectorOutcome::Failed);
        assert_eq!(report.deleted, 0);
    }
    let labels: Vec<&str> = CollectorReason::ALL
        .iter()
        .map(|reason| reason.as_str())
        .collect();
    assert_eq!(
        labels,
        [
            "history_deadline_exceeded",
            "storage_failed",
            "gc_object_limit_exceeded",
            "budget_exhausted",
            "cancelled",
            "other",
        ]
    );
}

#[test]
fn a_collector_that_stopped_early_reports_why_instead_of_ignoring_it() {
    let stopped = |failure| HistoryReadDiagnostic {
        failure,
        segment_sequence: None,
        segments_verified: 0,
        elapsed_ms: 0,
    };
    for (failure, reason) in [
        (
            HistoryReadFailure::DeadlineExceeded,
            CollectorReason::BudgetExhausted,
        ),
        (HistoryReadFailure::Cancelled, CollectorReason::Cancelled),
        (
            HistoryReadFailure::StorageFailed,
            CollectorReason::StorageFailed,
        ),
        (HistoryReadFailure::InvalidSegment, CollectorReason::Other),
    ] {
        let report = CollectorReport {
            ran: true,
            not_attempted: 3,
            ..CollectorReport::default()
        }
        .with_reason(Some(&stopped(failure)), CollectorReason::BudgetExhausted);
        assert_eq!(report.reason, Some(reason), "{failure:?}");
        assert_eq!(report.outcome(), CollectorOutcome::Completed);
    }
    // Without a stop, objects left over carry the reason the caller names, and objects whose
    // deletion failed are a storage failure.
    let left = CollectorReport {
        ran: true,
        not_attempted: 1,
        ..CollectorReport::default()
    }
    .with_reason(None, CollectorReason::GcObjectLimitExceeded);
    assert_eq!(left.reason, Some(CollectorReason::GcObjectLimitExceeded));
    let failed = CollectorReport {
        ran: true,
        failed: 2,
        ..CollectorReport::default()
    }
    .with_reason(None, CollectorReason::BudgetExhausted);
    assert_eq!(failed.reason, Some(CollectorReason::StorageFailed));
    assert_eq!(failed.outcome(), CollectorOutcome::Failed);
    assert_eq!(
        CollectorReport {
            ran: true,
            ..CollectorReport::default()
        }
        .with_reason(None, CollectorReason::BudgetExhausted)
        .reason,
        None
    );
}

#[test]
fn a_listing_over_the_cap_fails_the_staging_collector_with_the_limit_reason() {
    let (mut control, _) = committed_store(3);
    let options = MaintenanceOptions {
        max_listed_objects: 1,
        ..options(BUDGET)
    };
    let report = pass(&mut control, false, &options, Utc::now());
    let staging = result_of(&report, Collector::Staging);
    assert_eq!(staging.outcome, CollectorOutcome::Failed, "{report:?}");
    assert_eq!(
        staging.reason,
        Some(CollectorReason::GcObjectLimitExceeded),
        "{report:?}"
    );
    assert_eq!(report.staging.error, Some("gc_object_limit_exceeded"));
    assert_eq!(report.deleted(), 0, "{report:?}");
}

#[test]
fn a_failed_reference_check_reports_the_failed_collector_and_its_reason() {
    let (mut control, _) = committed_store(2);
    let path = pointer_path(CONN);
    let stored = CommitControlPort::read(&mut control, &path, T)
        .unwrap()
        .unwrap();
    CommitControlPort::compare_and_swap(
        &mut control,
        &path,
        Some(stored.generation),
        b"{".to_vec(),
        T,
    )
    .unwrap();
    let report = pass(&mut control, false, &options(BUDGET), Utc::now());
    let staging = result_of(&report, Collector::Staging);
    assert_eq!(staging.outcome, CollectorOutcome::Failed, "{report:?}");
    assert_eq!(staging.reason, Some(CollectorReason::Other), "{report:?}");
}

#[test]
fn a_pass_with_no_budget_reports_every_collector_that_applies_as_not_attempted() {
    let (mut control, _) = committed_store(1);
    let report = pass(&mut control, false, &options(Duration::ZERO), Utc::now());
    let collectors: Vec<Collector> = report
        .results
        .iter()
        .map(|result| result.collector)
        .collect();
    assert_eq!(collectors, [Collector::Staging, Collector::RunIndex]);
    for result in &report.results {
        assert_eq!(result.outcome, CollectorOutcome::NotAttempted);
        assert_eq!(result.reason, Some(CollectorReason::BudgetExhausted));
        assert_eq!((result.listed, result.deleted), (0, 0));
    }
    let report = pass(&mut control, true, &options(Duration::ZERO), Utc::now());
    let collectors: Vec<&str> = report
        .results
        .iter()
        .map(|result| result.collector.as_str())
        .collect();
    assert_eq!(collectors, ["staging", "run_index", "flat_parts"]);
}

#[test]
fn a_cancelled_pass_reports_the_signal_not_the_budget() {
    let (mut control, _) = committed_store(1);
    let signal = Signal(AtomicBool::new(true));
    let options = MaintenanceOptions {
        cancellation: Some(&signal),
        ..options(BUDGET)
    };
    let report = pass(&mut control, false, &options, Utc::now());
    for result in &report.results {
        assert_eq!(result.outcome, CollectorOutcome::NotAttempted);
        assert_eq!(result.reason, Some(CollectorReason::Cancelled));
    }
}

#[test]
fn a_budget_that_runs_out_after_the_first_collector_leaves_the_second_not_attempted() {
    let (mut control, _) = committed_store(6);
    control.client().fake().delete_delay = Duration::from_millis(80);
    let report = pass(
        &mut control,
        false,
        &options(Duration::from_millis(200)),
        Utc::now(),
    );
    let staging = result_of(&report, Collector::Staging);
    assert_eq!(
        staging.reason,
        Some(CollectorReason::BudgetExhausted),
        "{report:?}"
    );
    assert!(staging.listed > 0, "{report:?}");
    let index = result_of(&report, Collector::RunIndex);
    assert_eq!(index.outcome, CollectorOutcome::NotAttempted, "{report:?}");
    assert_eq!(index.reason, Some(CollectorReason::BudgetExhausted));
}

#[test]
fn each_collector_reports_when_it_began_and_a_collector_that_never_ran_took_no_time() {
    let (mut control, _) = committed_store(6);
    control.client().fake().delete_delay = Duration::from_millis(80);
    let report = pass(
        &mut control,
        false,
        &options(Duration::from_millis(200)),
        Utc::now(),
    );
    let staging = result_of(&report, Collector::Staging);
    let index = result_of(&report, Collector::RunIndex);
    assert_eq!(index.outcome, CollectorOutcome::NotAttempted, "{report:?}");
    assert!(staging.timing.elapsed > Duration::ZERO, "{report:?}");
    // The second collector would have begun when the first ended, and never ran.
    assert!(
        index.timing.started >= staging.timing.started + staging.timing.elapsed,
        "{report:?}"
    );
    assert_eq!(index.timing.elapsed, Duration::ZERO, "{report:?}");
    assert!(
        index.timing.started <= report.duration,
        "no collector begins after the pass ended: {report:?}"
    );
}

#[test]
fn a_clean_pass_has_no_reason_on_any_collector() {
    let (mut control, _) = committed_store(0);
    let report = pass(&mut control, false, &options(BUDGET), Utc::now());
    assert_eq!(report.errors(), 0, "{report:?}");
    for result in &report.results {
        assert_eq!(result.outcome, CollectorOutcome::Completed, "{report:?}");
        assert_eq!(result.reason, None, "{report:?}");
    }
}

fn fail_listing_after(control: &Store, objects: usize) {
    control.client().fake().fail_listing_after = Some(objects);
}

#[test]
fn a_staging_listing_that_fails_after_some_objects_reports_how_many() {
    let (mut control, _) = committed_store(3);
    fail_listing_after(&control, 4);
    let report = pass(&mut control, false, &options(BUDGET), Utc::now());
    let staging = result_of(&report, Collector::Staging);
    assert_eq!(staging.outcome, CollectorOutcome::Failed, "{report:?}");
    assert_eq!(staging.reason, Some(CollectorReason::StorageFailed));
    assert_eq!(report.staging.error, Some("storage_failed"));
    assert_eq!(staging.listed, 4, "{report:?}");
    assert_eq!(report.staging.listed, 4);
    assert_eq!(report.listed(), 4, "{report:?}");
    assert_eq!(report.deleted(), 0, "{report:?}");
    assert_eq!(report.errors(), 1, "{report:?}");
}

#[test]
fn a_staging_listing_that_fails_at_once_reports_zero() {
    let (mut control, _) = committed_store(3);
    fail_listing_after(&control, 0);
    let report = pass(&mut control, false, &options(BUDGET), Utc::now());
    let staging = result_of(&report, Collector::Staging);
    assert_eq!(staging.outcome, CollectorOutcome::Failed, "{report:?}");
    assert_eq!(staging.reason, Some(CollectorReason::StorageFailed));
    assert_eq!(staging.listed, 0, "{report:?}");
    assert_eq!(report.listed(), 0, "{report:?}");
}

#[test]
fn a_failure_after_the_listing_reports_the_whole_listing() {
    // Two committed and two abandoned staged objects; the pointer cannot be decoded, so the
    // reference check fails once the listing is complete.
    let (mut control, _) = committed_store(2);
    let path = pointer_path(CONN);
    let stored = CommitControlPort::read(&mut control, &path, T)
        .unwrap()
        .unwrap();
    CommitControlPort::compare_and_swap(
        &mut control,
        &path,
        Some(stored.generation),
        b"{".to_vec(),
        T,
    )
    .unwrap();
    let report = pass(&mut control, false, &options(BUDGET), Utc::now());
    let staging = result_of(&report, Collector::Staging);
    assert_eq!(staging.outcome, CollectorOutcome::Failed, "{report:?}");
    assert_eq!(staging.listed, 4, "{report:?}");
    assert_eq!(report.deleted(), 0, "{report:?}");
}

fn staging_options() -> crate::StagingGcOptions<'static> {
    crate::StagingGcOptions {
        min_age: MIN_AGE,
        delete: true,
        timeout: BUDGET,
        max_listed_objects: 10_000,
        cancellation: None,
    }
}

#[test]
fn the_staging_collection_keeps_its_old_error_and_adds_a_counted_one() {
    let (mut control, _) = committed_store(3);
    fail_listing_after(&control, 2);
    let counted = control
        .collect_staging_garbage_counted(CONN, PREFIX, Utc::now(), &staging_options())
        .unwrap_err();
    assert!(
        matches!(counted.error, CommitError::HistoryRead(_)),
        "{:?}",
        counted.error
    );
    assert_eq!(counted.listed_so_far, 2);
    // The method every other caller uses answers with the error alone, as before.
    let plain = control
        .collect_staging_garbage(CONN, PREFIX, Utc::now(), &staging_options())
        .unwrap_err();
    assert!(matches!(plain, CommitError::HistoryRead(_)), "{plain:?}");
    // Without a failure both succeed with the same listing.
    control.client().fake().fail_listing_after = None;
    let garbage = control
        .collect_staging_garbage_counted(CONN, PREFIX, Utc::now(), &staging_options())
        .unwrap();
    assert_eq!(garbage.listed, 5);
}

#[test]
fn an_invalid_pipeline_is_refused_with_no_count() {
    let (mut control, _) = committed_store(1);
    let failure = control
        .collect_staging_garbage_counted("a/b", PREFIX, Utc::now(), &staging_options())
        .unwrap_err();
    assert_eq!(failure.error, CommitError::InvalidPipelineId);
    assert_eq!(failure.listed_so_far, 0);
}

#[test]
fn a_files_listing_that_fails_after_some_objects_reports_how_many() {
    let (mut control, _) = committed_store(0);
    for file in ["a.opus", "b.opus", "c.opus"] {
        let orphan = format!("{PREFIX}/raw/{CONN}/_files/items/{file}");
        ObjectPort::put(&mut control, &orphan, b"x".to_vec(), T).unwrap();
    }
    let file_streams = vec![crate::flat_parts::FlatStream {
        key: KEY.to_owned(),
        dir: "items".to_owned(),
        empty_part: None,
    }];
    let selected = vec![KEY.to_owned()];
    let target = FilesTarget {
        pipeline_id: CONN,
        prefix: PREFIX,
        raw_path: CONN,
        file_streams: &file_streams,
        selected_keys: &selected,
    };
    let collect = FilesGcOptions {
        min_age: MIN_AGE,
        delete: true,
        timeout: BUDGET,
        max_listed_objects: 10_000,
        cancellation: None,
        read_paths: &lines,
    };
    fail_listing_after(&control, 2);
    let counted = control
        .collect_file_garbage_counted(target, Utc::now(), &collect)
        .unwrap_err();
    assert!(
        matches!(counted.error, CommitError::HistoryRead(_)),
        "{:?}",
        counted.error
    );
    assert_eq!(counted.listed_so_far, 2);
    let plain = control
        .collect_file_garbage(target, Utc::now(), &collect)
        .unwrap_err();
    assert!(matches!(plain, CommitError::HistoryRead(_)), "{plain:?}");
    fail_listing_after(&control, 0);
    let at_once = control
        .collect_file_garbage_counted(target, Utc::now(), &collect)
        .unwrap_err();
    assert_eq!(at_once.listed_so_far, 0);
}

#[test]
fn a_failure_with_no_count_reports_zero() {
    let failure = runnel_gcs_client::ListingFailure::from(CommitError::StoreFailure);
    assert_eq!(failure.error, CommitError::StoreFailure);
    assert_eq!(failure.listed_so_far, 0);
}
