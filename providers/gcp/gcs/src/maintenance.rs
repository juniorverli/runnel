//! One maintenance pass over a pipeline's storage in a GCS destination, as `runnel serve` runs it
//! on its tick (the `maintenance` block of the Pipeline document).
//!
//! A pass runs up to four collectors in turn under one time budget and one cancellation signal:
//!
//! 1. the staging collector ([`GcsObjectStore::collect_staging_garbage`]): staged objects that no
//!    committed view or history references and that were last written before `now - min_age`;
//! 2. the run index collector ([`runnel_core::commit::collect_run_index`]): index objects no
//!    pointer reaches, older than the same age;
//! 3. for `layout: flat_parts`, the publication of what a crashed run left pending, then
//!    [`prune_flat_parts`]: published names outside each stream's current list;
//! 4. when the pipeline lands raw files, the files collector
//!    ([`files_gc::FileGarbageCollection::collect_file_garbage`]): landed files no committed row references, with
//!    a floor of seven days since their last update whatever `min_age` is.
//!
//! Safety comes from the collectors, not from this module. A staged object of a run in progress is
//! younger than `min_age` (the caller never passes less than twice the lease TTL plus the run
//! deadline) and lies under the pointer's active attempt, which the staging collector never
//! touches. Nothing is deleted unless every reference check completed. A deletion names the exact
//! generation listed. When the budget or the signal ends the pass, no further call starts: the
//! collector in progress reports what it left untouched and the later ones do not run.
use crate::GcsObjectStore;
use crate::files_gc::FileGarbageCollection;
use crate::files_gc::{FilesGcOptions, FilesTarget, PathColumnReader};
use crate::flat_parts::{FlatPartsTarget, prune_flat_parts_counted, publish_flat_parts};
use chrono::{DateTime, Utc};
use runnel_core::commit::{
    CollectOptions, CommitError, HistoryReadContext, HistoryReadDiagnostic, HistoryReadFailure,
    ListingFailure, collect_run_index_counted, safe_commit_error,
};
use runnel_core::execution::CancellationPort;
use runnel_gcs_client::StorageClient;
use std::time::{Duration, Instant};

/// The lease TTL a run holds; the run index collector never deletes younger than this plus its
/// claim deadlines.
const LEASE_TTL: Duration = Duration::from_secs(runnel_core::maintenance::RUN_LEASE_TTL_SECONDS);
/// The longest one storage call of the flat parts collectors may take.
const FLAT_PARTS_CALL: Duration = Duration::from_secs(60);
/// The longest one control read of the run index collector may take.
const INDEX_CALL: Duration = Duration::from_secs(10);
/// The most run index objects one pass deletes; the next pass continues.
const INDEX_MAX_DELETES: usize = 10_000;

/// The files a pipeline lands, and how to read the file column of its committed parts.
#[derive(Clone, Copy)]
pub struct MaintenanceFiles<'a> {
    pub target: FilesTarget<'a>,
    /// The `_runnel_file_path` values of one part, from its object name and bytes.
    pub read_paths: &'a PathColumnReader<'a>,
}

/// What a pass works on.
#[derive(Clone, Copy)]
pub struct MaintenanceTarget<'a> {
    pub pipeline_id: &'a str,
    /// The destination prefix; the control store's hidden root lies under it.
    pub prefix: &'a str,
    /// The published layout, when the destination declares `flat_parts`.
    pub flat_parts: Option<FlatPartsTarget<'a>>,
    /// The landed files, when a selected stream declares a `files` block. Without it the files
    /// collector does not run.
    pub files: Option<MaintenanceFiles<'a>>,
}

/// What a pass may do.
pub struct MaintenanceOptions<'a> {
    /// Only objects last written at least this long ago are deleted.
    pub min_age: Duration,
    /// The longest the whole pass may take, every collector together.
    pub budget: Duration,
    /// The most objects one listing may hold; more fails that collector before any deletion.
    pub max_listed_objects: usize,
    pub cancellation: Option<&'a dyn CancellationPort>,
}

/// The collectors a pass runs, as the events and the instruments name them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Collector {
    Staging,
    RunIndex,
    FlatParts,
    Files,
}

impl Collector {
    /// The closed label value.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Staging => "staging",
            Self::RunIndex => "run_index",
            Self::FlatParts => "flat_parts",
            Self::Files => "files",
        }
    }
}

/// What became of one collector in a pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CollectorOutcome {
    /// It ran to its end. A `reason` may still say it stopped early and left objects for the next pass.
    Completed,
    /// It ran and failed as a whole or failed to delete an object.
    Failed,
    /// It never started: the budget or the signal ended the pass first.
    NotAttempted,
}

impl CollectorOutcome {
    /// The closed label value.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::NotAttempted => "not_attempted",
        }
    }
}

/// Why a collector failed, stopped early or did not start. A closed set: never an error text, a
/// path or an object name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CollectorReason {
    /// A reference check or listing outlasted the pass budget.
    HistoryDeadlineExceeded,
    /// A storage call failed.
    StorageFailed,
    /// A listing held more objects than the pass allows, or the deletion cap was reached.
    GcObjectLimitExceeded,
    /// The pass budget ran out before the collector started or finished.
    BudgetExhausted,
    /// The service was told to stop.
    Cancelled,
    /// Any other class (control state invalid, publication pending, and so on).
    Other,
}

impl CollectorReason {
    /// Every value, for tests and documentation.
    pub const ALL: [Self; 6] = [
        Self::HistoryDeadlineExceeded,
        Self::StorageFailed,
        Self::GcObjectLimitExceeded,
        Self::BudgetExhausted,
        Self::Cancelled,
        Self::Other,
    ];

    /// The closed label value.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::HistoryDeadlineExceeded => "history_deadline_exceeded",
            Self::StorageFailed => "storage_failed",
            Self::GcObjectLimitExceeded => "gc_object_limit_exceeded",
            Self::BudgetExhausted => "budget_exhausted",
            Self::Cancelled => "cancelled",
            Self::Other => "other",
        }
    }

    /// The reason of a failure class `safe_commit_error` returned.
    fn from_error_class(class: &str) -> Self {
        match class {
            "history_deadline_exceeded" => Self::HistoryDeadlineExceeded,
            "storage_failed" => Self::StorageFailed,
            "gc_object_limit_exceeded" => Self::GcObjectLimitExceeded,
            "cancelled" => Self::Cancelled,
            _ => Self::Other,
        }
    }

    /// The reason a collector's deletion stopped early. The history context carries the pass
    /// budget, so its deadline is the budget running out.
    fn from_stop(stopped: &HistoryReadDiagnostic) -> Self {
        match stopped.failure {
            HistoryReadFailure::DeadlineExceeded => Self::BudgetExhausted,
            HistoryReadFailure::Cancelled => Self::Cancelled,
            HistoryReadFailure::StorageFailed => Self::StorageFailed,
            HistoryReadFailure::InvalidSegment | HistoryReadFailure::UnregisteredDestination => {
                Self::Other
            }
        }
    }
}

/// When a collector ran inside its pass, for the span that shows it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CollectorTiming {
    /// How long after the pass started the collector began, or would have begun.
    pub started: Duration,
    /// How long it ran; zero for a collector that never started.
    pub elapsed: Duration,
}

/// What one collector did in a pass, in names a log line and a label may carry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CollectorResult {
    pub collector: Collector,
    pub outcome: CollectorOutcome,
    pub reason: Option<CollectorReason>,
    pub listed: u64,
    pub deleted: u64,
    pub timing: CollectorTiming,
}

impl CollectorResult {
    fn of(collector: Collector, report: &CollectorReport, timing: CollectorTiming) -> Self {
        Self {
            collector,
            outcome: report.outcome(),
            reason: report.reason,
            listed: report.listed,
            deleted: report.deleted,
            timing,
        }
    }
}

/// What one collector did. Counts are objects; bytes are stored sizes. Holds no name or URL.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CollectorReport {
    /// The collector started. `false` when the budget or the signal ended the pass first.
    pub ran: bool,
    /// Objects its listings held.
    pub listed: u64,
    pub deleted: u64,
    pub deleted_bytes: u64,
    /// Already gone, or rewritten since listed.
    pub skipped: u64,
    pub failed: u64,
    /// Found unreferenced and old enough, left for the next pass because the budget or the
    /// signal ended this one.
    pub not_attempted: u64,
    /// The reason class when the collector failed as a whole.
    pub error: Option<&'static str>,
    /// Why the collector failed, stopped early or did not start. `None` when it finished cleanly.
    pub reason: Option<CollectorReason>,
}

impl CollectorReport {
    /// A collector that failed as a whole. `listed` is what its listings held before the failure,
    /// when the caller knows it.
    fn failed_with(error: &CommitError, listed: u64) -> Self {
        let class = safe_commit_error(error);
        Self {
            ran: true,
            listed,
            error: Some(class),
            reason: Some(CollectorReason::from_error_class(class)),
            ..Self::default()
        }
    }

    /// A collector the pass never started.
    fn unstarted(reason: CollectorReason) -> Self {
        Self {
            reason: Some(reason),
            ..Self::default()
        }
    }

    /// Fill the reason of a collector that stopped or failed to delete without naming one:
    /// objects it could not delete are a storage failure, objects it left for the next pass are
    /// the `left` reason.
    fn with_reason(
        mut self,
        stopped: Option<&HistoryReadDiagnostic>,
        left: CollectorReason,
    ) -> Self {
        if self.reason.is_none() {
            self.reason = stopped.map(CollectorReason::from_stop);
        }
        if self.reason.is_none() && self.not_attempted > 0 {
            self.reason = Some(left);
        }
        if self.reason.is_none() && self.failed > 0 {
            self.reason = Some(CollectorReason::StorageFailed);
        }
        self
    }

    pub fn outcome(&self) -> CollectorOutcome {
        if !self.ran {
            CollectorOutcome::NotAttempted
        } else if self.error.is_some() || self.failed > 0 {
            CollectorOutcome::Failed
        } else {
            CollectorOutcome::Completed
        }
    }
}

/// What one pass did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MaintenanceReport {
    pub staging: CollectorReport,
    pub run_index: CollectorReport,
    pub flat_parts: CollectorReport,
    pub files: CollectorReport,
    pub duration: Duration,
    /// The budget ran out or the signal fired before every collector finished.
    pub stopped: bool,
    /// One entry per collector that applies to the pipeline, in the order they run.
    pub results: Vec<CollectorResult>,
}

impl MaintenanceReport {
    fn collectors(&self) -> [&CollectorReport; 4] {
        [
            &self.staging,
            &self.run_index,
            &self.flat_parts,
            &self.files,
        ]
    }

    pub fn listed(&self) -> u64 {
        self.collectors().iter().map(|report| report.listed).sum()
    }

    pub fn deleted(&self) -> u64 {
        self.collectors().iter().map(|report| report.deleted).sum()
    }

    pub fn deleted_bytes(&self) -> u64 {
        self.collectors()
            .iter()
            .map(|report| report.deleted_bytes)
            .sum()
    }

    /// Objects whose deletion failed, plus collectors that failed as a whole.
    pub fn errors(&self) -> u64 {
        self.collectors()
            .iter()
            .map(|report| report.failed + u64::from(report.error.is_some()))
            .sum()
    }
}

/// The time left of a pass and the signal that can end it early.
struct Budget<'a> {
    started: Instant,
    total: Duration,
    cancellation: Option<&'a dyn CancellationPort>,
}

impl Budget<'_> {
    fn remaining(&self) -> Duration {
        self.total.saturating_sub(self.started.elapsed())
    }

    fn cancelled(&self) -> bool {
        self.cancellation
            .is_some_and(CancellationPort::is_cancelled)
    }

    /// The remaining time, or `None` when none is left or the signal fired.
    fn available(&self) -> Option<Duration> {
        let remaining = self.remaining();
        (!remaining.is_zero() && !self.cancelled()).then_some(remaining)
    }

    /// Why no time is left: the signal, otherwise the budget.
    fn exhausted_reason(&self) -> CollectorReason {
        if self.cancelled() {
            CollectorReason::Cancelled
        } else {
            CollectorReason::BudgetExhausted
        }
    }
}

/// Run every collector once for `target`. `control` is the destination's control store, opened
/// with [`GcsObjectStore::in_prefix`]; `data` is the same bucket without a prefix, where the
/// published files lie. Never panics and never returns an error: each collector reports its own.
pub fn run_maintenance<C: StorageClient>(
    control: &mut GcsObjectStore<C>,
    data: &mut GcsObjectStore<C>,
    target: MaintenanceTarget<'_>,
    options: &MaintenanceOptions<'_>,
    now: DateTime<Utc>,
) -> MaintenanceReport {
    let budget = Budget {
        started: Instant::now(),
        total: options.budget,
        cancellation: options.cancellation,
    };
    let mut report = MaintenanceReport::default();
    let mut timings = [CollectorTiming::default(); 4];
    (report.staging, timings[0]) = timed(&budget, |remaining| {
        collect_staging(control, target, options, remaining, now)
    });
    (report.run_index, timings[1]) = timed(&budget, |remaining| {
        collect_index(control, target, options, remaining, now)
    });
    if let Some(flat) = target.flat_parts {
        (report.flat_parts, timings[2]) = timed(&budget, |remaining| {
            collect_flat_parts(control, data, flat, &budget, remaining)
        });
    }
    if let Some(files) = target.files {
        (report.files, timings[3]) = timed(&budget, |remaining| {
            collect_files(control, files, options, remaining, now)
        });
    }
    report.stopped = !report.staging.ran
        || !report.run_index.ran
        || (target.flat_parts.is_some() && !report.flat_parts.ran)
        || (target.files.is_some() && !report.files.ran)
        || report
            .collectors()
            .iter()
            .any(|part| part.not_attempted > 0);
    report.results = [
        Some((Collector::Staging, &report.staging, timings[0])),
        Some((Collector::RunIndex, &report.run_index, timings[1])),
        target
            .flat_parts
            .map(|_| (Collector::FlatParts, &report.flat_parts, timings[2])),
        target
            .files
            .map(|_| (Collector::Files, &report.files, timings[3])),
    ]
    .into_iter()
    .flatten()
    .map(|(collector, part, timing)| CollectorResult::of(collector, part, timing))
    .collect();
    report.duration = budget.started.elapsed();
    report
}

/// Run one collector when the pass has time left, and note when it began and how long it took. A
/// collector the pass cannot start is reported as unstarted with the reason the budget gives.
fn timed(
    budget: &Budget<'_>,
    run: impl FnOnce(Duration) -> CollectorReport,
) -> (CollectorReport, CollectorTiming) {
    let began = budget.started.elapsed();
    let Some(remaining) = budget.available() else {
        let timing = CollectorTiming {
            started: began,
            elapsed: Duration::ZERO,
        };
        return (
            CollectorReport::unstarted(budget.exhausted_reason()),
            timing,
        );
    };
    let report = run(remaining);
    let timing = CollectorTiming {
        started: began,
        elapsed: budget.started.elapsed().saturating_sub(began),
    };
    (report, timing)
}

fn collect_staging<C: StorageClient>(
    control: &mut GcsObjectStore<C>,
    target: MaintenanceTarget<'_>,
    options: &MaintenanceOptions<'_>,
    remaining: Duration,
    now: DateTime<Utc>,
) -> CollectorReport {
    let staging = crate::StagingGcOptions {
        min_age: options.min_age,
        delete: true,
        timeout: remaining,
        max_listed_objects: options.max_listed_objects,
        cancellation: options.cancellation,
    };
    match control.collect_staging_garbage_counted(target.pipeline_id, target.prefix, now, &staging)
    {
        Ok(garbage) => CollectorReport {
            ran: true,
            listed: garbage.listed,
            deleted: garbage.deleted.len() as u64,
            deleted_bytes: garbage.deleted.iter().map(|object| object.bytes).sum(),
            skipped: garbage.skipped.len() as u64,
            failed: garbage.failed.len() as u64,
            not_attempted: garbage.not_attempted.len() as u64,
            error: None,
            reason: None,
        }
        .with_reason(garbage.stopped.as_ref(), CollectorReason::BudgetExhausted),
        // A failed collection keeps what its listing held before it failed.
        Err(failure) => CollectorReport::failed_with(&failure.error, failure.listed_so_far),
    }
}

fn collect_index<C: StorageClient>(
    control: &mut GcsObjectStore<C>,
    target: MaintenanceTarget<'_>,
    options: &MaintenanceOptions<'_>,
    remaining: Duration,
    now: DateTime<Utc>,
) -> CollectorReport {
    let collect = CollectOptions {
        min_age: options.min_age,
        lease_ttl: LEASE_TTL,
        apply: true,
        max_deletes: INDEX_MAX_DELETES,
        max_listed: options.max_listed_objects,
    };
    let mut history = HistoryReadContext::new(remaining, options.cancellation);
    match collect_run_index_counted(
        control,
        target.pipeline_id,
        &collect,
        now,
        remaining.min(INDEX_CALL),
        &mut history,
    ) {
        // No pointer: nothing was ever committed, so nothing is collectable.
        Ok(None) => CollectorReport {
            ran: true,
            ..CollectorReport::default()
        },
        Ok(Some(report)) => CollectorReport {
            ran: true,
            listed: report.listed_objects,
            deleted: report.deleted_objects,
            deleted_bytes: report.deleted_bytes,
            skipped: report.skipped_objects,
            failed: report.failed_objects,
            not_attempted: report.remaining_objects,
            error: None,
            reason: None,
        }
        // Without a stop, what remains is what the deletion cap left.
        .with_reason(
            report.stopped.as_ref(),
            CollectorReason::GcObjectLimitExceeded,
        ),
        // A pointer written before the run index existed has no index to collect.
        Err(ListingFailure {
            error: CommitError::RunIndexUnavailable,
            ..
        }) => CollectorReport {
            ran: true,
            ..CollectorReport::default()
        },
        // A failed collection keeps what its listing held before it failed.
        Err(failure) => CollectorReport::failed_with(&failure.error, failure.listed_so_far),
    }
}

fn collect_files<C: StorageClient>(
    control: &mut GcsObjectStore<C>,
    files: MaintenanceFiles<'_>,
    options: &MaintenanceOptions<'_>,
    remaining: Duration,
    now: DateTime<Utc>,
) -> CollectorReport {
    let collect = FilesGcOptions {
        min_age: options.min_age,
        delete: true,
        timeout: remaining,
        max_listed_objects: options.max_listed_objects,
        cancellation: options.cancellation,
        read_paths: files.read_paths,
    };
    match control.collect_file_garbage_counted(files.target, now, &collect) {
        Ok(garbage) => CollectorReport {
            ran: true,
            listed: garbage.listed,
            deleted: garbage.deleted.len() as u64,
            deleted_bytes: garbage.deleted.iter().map(|object| object.bytes).sum(),
            skipped: garbage.skipped.len() as u64,
            failed: garbage.failed.len() as u64,
            not_attempted: garbage.not_attempted.len() as u64,
            error: None,
            reason: None,
        }
        .with_reason(garbage.stopped.as_ref(), CollectorReason::BudgetExhausted),
        // A failed collection keeps what its listing held before it failed.
        Err(failure) => CollectorReport::failed_with(&failure.error, failure.listed_so_far),
    }
}

fn collect_flat_parts<C: StorageClient>(
    control: &mut GcsObjectStore<C>,
    data: &mut GcsObjectStore<C>,
    flat: FlatPartsTarget<'_>,
    budget: &Budget<'_>,
    remaining: Duration,
) -> CollectorReport {
    let mut report = CollectorReport {
        ran: true,
        ..CollectorReport::default()
    };
    // What a crashed run left pending is finished first, as the next run would, so the current
    // list the prune keeps is the one the pointer names.
    let publications = match publish_flat_parts(control, data, flat, remaining.min(FLAT_PARTS_CALL))
    {
        Ok(publications) => publications,
        Err(error) => return CollectorReport::failed_with(&error, 0),
    };
    for (publication, stream) in publications.iter().zip(flat.streams) {
        if publication.outcome.is_err() {
            report.failed += 1;
            report.reason.get_or_insert(CollectorReason::Other);
            continue;
        }
        let Some(remaining) = budget.available() else {
            report.not_attempted += 1;
            report.reason.get_or_insert(budget.exhausted_reason());
            continue;
        };
        match prune_flat_parts_counted(control, data, flat, stream, remaining.min(FLAT_PARTS_CALL))
        {
            Ok(pruned) if pruned.publication_pending => {
                // Nothing was deleted: the stream's publication is not complete.
                report.listed += pruned.listed;
                report.failed += 1;
                report.error.get_or_insert("publication_pending");
                report.reason.get_or_insert(CollectorReason::Other);
            }
            Ok(pruned) => {
                report.listed += pruned.listed;
                report.deleted += pruned.deleted;
                report.deleted_bytes += pruned.deleted_bytes;
            }
            Err(failure) => {
                // The listing the failed prune held still counts.
                report.listed += failure.listed_so_far;
                report.failed += 1;
                let class = safe_commit_error(&failure.error);
                report.error.get_or_insert(class);
                report
                    .reason
                    .get_or_insert(CollectorReason::from_error_class(class));
            }
        }
    }
    report
}

#[cfg(test)]
#[path = "../tests/unit/maintenance/tests.rs"]
mod tests;
