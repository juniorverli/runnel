//! Publication following a checkpoint or final commit of a GCS destination with `layout: flat_parts`: the committed objects
//! of each selected stream are copied inside the bucket to `<prefix>/raw/<pipeline>/<stream>/`,
//! where a plain external table reads them (see `runnel_gcs::flat_parts`).
//!
//! The publication follows the commit and never changes the run's outcome. A publication that
//! fails, or a process that dies between the commit and the publication, leaves the stream pending;
//! the next run of the pipeline, idle or not, finishes it under the same names, and so does
//! `runnel-ops flat-parts`.
use runnel_core::ValidatedConfiguration;
use runnel_core::commit::{CommitControlPort, RunManifest, TerminalStatus};
use runnel_gcs::GcsObjectStore;
use runnel_gcs::flat_parts::{
    EmptyPart, FlatPartsOutcome, FlatPartsTarget, FlatStream, PublishedObjectPort,
    StreamPublication, declares_empty_part, declares_flat_parts, flat_parts_pending,
    publish_flat_parts,
};
use std::time::{Duration, Instant};

use crate::budget::AfterRunBudget;

/// The longest one storage call of the publication may take. The publication's own budget (the
/// time its run leaves, or the checkpoint's) shortens it further.
const TIMEOUT: Duration = Duration::from_secs(120);
/// The reason a publication names when its budget ran out before it started.
pub use crate::budget::BUDGET_EXHAUSTED;
/// The test-only variable that makes a run stop dead at a named point, as a crash does.
pub const ABORT_ENV: &str = runnel_core::product::env::TEST_ABORT_AT;
/// The point after a run's first staged upload, before its commit.
pub const ABORT_AFTER_UPLOAD: &str = "after_upload";
/// The point after a run's commit, before its flat parts publication.
pub const ABORT_BEFORE_PUBLICATION: &str = "before_flat_parts";
/// The test-only variable that makes a run wait for good at a named point, so a test can kill it
/// there with a signal. `after_upload:N` waits after the Nth staged part of the process.
pub const HOLD_ENV: &str = runnel_core::product::env::TEST_HOLD_AT;
const HOLD_AFTER_UPLOAD_PREFIX: &str = "after_upload:";
/// The WARNING line a held process prints once, so a test knows the point was reached.
pub const HOLD_MESSAGE: &str = "runnel_test_hold";

/// Stop the process at `point` when [`ABORT_ENV`] names it. Test only: a crash that no handler
/// sees, so what the run left behind is what a killed instance leaves.
pub fn abort_at(point: &str) {
    if std::env::var(ABORT_ENV).is_ok_and(|value| value == point) {
        eprintln!(
            "{}",
            serde_json::json!({"severity":"WARNING","message":"runnel_test_abort","point":point})
        );
        std::process::abort();
    }
}

/// Wait for good at `point`, after one WARNING line on stderr. Test only: the process neither
/// commits nor exits, so a test can kill it with a signal at exactly this point.
fn hold_at(point: &str) -> ! {
    eprintln!(
        "{}",
        serde_json::json!({"severity":"WARNING","message":HOLD_MESSAGE,"point":point})
    );
    loop {
        std::thread::park();
    }
}

/// The staged part after which [`HOLD_ENV`] makes the process wait: the `N` of `after_upload:N`.
fn hold_after_upload() -> Option<u64> {
    let value = std::env::var(HOLD_ENV).ok()?;
    let count = value
        .strip_prefix(HOLD_AFTER_UPLOAD_PREFIX)?
        .parse::<u64>()
        .ok()?;
    (count > 0).then_some(count)
}

/// The run's object port, which stops the process after the first upload when the test variable
/// names [`ABORT_AFTER_UPLOAD`], and holds it after the Nth staged part when [`HOLD_ENV`] names
/// `after_upload:N`. The variables are read once, when the port is made.
pub struct AbortAfterUpload<O> {
    inner: O,
    armed: bool,
    hold_after: Option<u64>,
}

/// The staged parts of this process so far. A streaming `runnel run` makes one port for each
/// micro-batch it commits, so the count belongs to the process and not to the port.
static STAGED_PARTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl<O> AbortAfterUpload<O> {
    pub fn new(inner: O) -> Self {
        Self {
            inner,
            armed: std::env::var(ABORT_ENV).is_ok_and(|value| value == ABORT_AFTER_UPLOAD),
            hold_after: hold_after_upload(),
        }
    }
}

impl<O: runnel_core::execution::ObjectPort> runnel_core::execution::ObjectPort
    for AbortAfterUpload<O>
{
    fn put(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, runnel_core::execution::ExecutionError> {
        let generation = self.inner.put(path, bytes, timeout)?;
        if self.armed {
            abort_at(ABORT_AFTER_UPLOAD);
        }
        if let Some(hold_after) = self.hold_after
            && path.contains("staging/")
        {
            let staged = STAGED_PARTS.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            if staged == hold_after {
                hold_at(&format!("{HOLD_AFTER_UPLOAD_PREFIX}{hold_after}"));
            }
        }
        Ok(generation)
    }

    /// The wrapped store's raw-file sinks: the wrapper changes nothing but the crash point.
    fn file_sinks(&self) -> Option<std::sync::Arc<dyn runnel_core::execution::FileSinkProvider>> {
        self.inner.file_sinks()
    }
}

/// Whether the run's destination asks for flat parts.
pub fn declares(loaded: &ValidatedConfiguration) -> bool {
    runnel_core::destinations::destination_document(&loaded.destination_bytes)
        .is_some_and(|destination| declares_flat_parts(&destination))
}

/// The selected streams of the run, each with its key, raw name and optional zero-row Parquet part.
pub fn selected_streams(
    loaded: &ValidatedConfiguration,
) -> Result<Vec<FlatStream>, runnel_core::execution::ExecutionError> {
    let empty_part_enabled =
        runnel_core::destinations::destination_document(&loaded.destination_bytes)
            .is_some_and(|destination| declares_empty_part(&destination));
    let destination = loaded.plan.destination();
    loaded
        .selected_raw_streams()
        .into_iter()
        .map(|(source_index, key, dir)| {
            let empty_part = if empty_part_enabled {
                let destination =
                    destination.ok_or(runnel_core::execution::ExecutionError::Configuration)?;
                let bytes = runnel_formats::encode_empty_parquet(
                    destination.schema_of(source_index),
                    destination.compression,
                    &loaded.pipeline_id,
                    source_index,
                )?;
                Some(EmptyPart {
                    partitioned: destination.date_partitioning_of(source_index).is_some(),
                    bytes,
                })
            } else {
                None
            };
            Ok(FlatStream {
                key,
                dir,
                empty_part,
            })
        })
        .collect()
}

/// What the publication after a run did.
#[derive(Debug, Default)]
pub struct AfterCommit {
    /// Streams whose published prefix changed.
    pub published: usize,
    /// One event per stream left pending, for the caller to log.
    pub pending_events: Vec<serde_json::Value>,
}

impl AfterCommit {
    fn pending(run_id: &str, reason: &str) -> Self {
        Self {
            published: 0,
            pending_events: vec![pending_event(run_id, None, reason)],
        }
    }

    pub(crate) fn emit_pending_events(self) {
        for event in self.pending_events {
            crate::log::emit(&event);
        }
    }
}

/// The event a stream left pending logs. It names the reason class, no value.
pub fn pending_event(run_id: &str, stream: Option<&str>, reason: &str) -> serde_json::Value {
    serde_json::json!({
        "severity": "WARNING",
        "message": "runnel_flat_parts_publication_pending",
        "run_id": run_id,
        "stream": stream,
        "reason": reason,
    })
}

/// The line a stream's outcome prints.
pub fn outcome_line(publication: &StreamPublication) -> String {
    let stream = &publication.stream;
    match &publication.outcome {
        Ok(FlatPartsOutcome::Published {
            copied,
            reused,
            retired,
        }) => format!(
            "flat parts {stream}: published ({copied} copied, {reused} already there, {retired} retired)"
        ),
        Ok(FlatPartsOutcome::AlreadyPublished) => format!("flat parts {stream}: already published"),
        Ok(FlatPartsOutcome::Stale) => {
            format!("flat parts {stream}: a newer publication owns the raw view")
        }
        Err(reason) => format!(
            "flat parts {stream}: publication pending ({reason}); the next run of the pipeline finishes it"
        ),
    }
}

/// Opens a flat-parts publisher for a checkpointed object run. Reuse the data client across
/// checkpoints, and use the run's control store so split control/data buckets keep their scope.
pub fn checkpoint_publication<D: PublishedObjectPort + 'static>(
    loaded: &ValidatedConfiguration,
    run_id: &str,
    mut open_data: impl FnMut() -> Result<D, &'static str> + 'static,
) -> Option<crate::progress::CheckpointPublication> {
    if loaded.commit_granularity != runnel_core::CommitGranularity::Window || !declares(loaded) {
        return None;
    }
    let destination = loaded.plan.destination()?;
    let prefix = destination.prefix.clone();
    let raw_path = loaded.raw_path();
    let pipeline_id = loaded.pipeline_id.clone();
    let run_id = run_id.to_owned();
    let streams = selected_streams(loaded);
    let mut data = None;
    Some(Box::new(move |control, budget| {
        let deadline = Instant::now() + budget.min(TIMEOUT);
        let Ok(streams) = &streams else {
            AfterCommit::pending(&run_id, "configuration_invalid").emit_pending_events();
            return;
        };
        if data.is_none() {
            match open_data() {
                Ok(opened) => data = Some(opened),
                Err(reason) => {
                    AfterCommit::pending(&run_id, reason).emit_pending_events();
                    return;
                }
            }
        }
        let Some(data) = &mut data else { return };
        let target = FlatPartsTarget {
            pipeline_id: &pipeline_id,
            prefix: &prefix,
            raw_path: &raw_path,
            streams,
        };
        let budget = AfterRunBudget::until(deadline);
        publish_view(
            &mut budget.bound(control),
            &mut budget.bound(data),
            target,
            &run_id,
        )
        .emit_pending_events();
    }))
}

pub(crate) fn gcs_checkpoint_publication(
    loaded: &ValidatedConfiguration,
    run_id: &str,
) -> Option<crate::progress::CheckpointPublication> {
    let bucket = loaded.plan.destination()?.bucket.clone();
    checkpoint_publication(loaded, run_id, move || {
        crate::composition::gcs_client().map(|client| GcsObjectStore::new(bucket.clone(), client))
    })
}

/// Publish after a GCS run. An idle run with run-level commits first checks the publication
/// record for every stream. Checkpointed runs check the view because a single run may commit
/// several times. Opens the destination's bucket for the copies.
pub fn publish_after_run<C: CommitControlPort>(
    control: &mut C,
    loaded: &ValidatedConfiguration,
    manifest: &RunManifest,
    run_id: &str,
) -> AfterCommit {
    publish_after_run_within(
        control,
        loaded,
        manifest,
        run_id,
        AfterRunBudget::unbounded(),
    )
}

/// [`publish_after_run`] that ends by `budget`: every storage call is clamped to what is left,
/// and a publication that gets no budget makes no storage call and is pending.
pub fn publish_after_run_within<C: CommitControlPort>(
    control: &mut C,
    loaded: &ValidatedConfiguration,
    manifest: &RunManifest,
    run_id: &str,
    budget: AfterRunBudget,
) -> AfterCommit {
    if manifest.status != TerminalStatus::Succeeded || !declares(loaded) {
        return AfterCommit::default();
    }
    let Some(destination) = loaded.plan.destination() else {
        return AfterCommit::default();
    };
    if budget.is_exhausted() {
        return AfterCommit::pending(run_id, BUDGET_EXHAUSTED);
    }
    match crate::composition::gcs_client() {
        Ok(client) => {
            let mut data = GcsObjectStore::new(destination.bucket.clone(), client);
            publish_after_run_with_budget(control, &mut data, loaded, manifest, run_id, budget)
        }
        Err(reason) => AfterCommit::pending(run_id, reason),
    }
}

/// [`publish_after_run`] over the given data store (tests pass an in-memory one).
pub fn publish_after_run_with<C: CommitControlPort, D: PublishedObjectPort>(
    control: &mut C,
    data: &mut D,
    loaded: &ValidatedConfiguration,
    manifest: &RunManifest,
    run_id: &str,
) -> AfterCommit {
    publish_after_run_with_budget(
        control,
        data,
        loaded,
        manifest,
        run_id,
        AfterRunBudget::unbounded(),
    )
}

/// [`publish_after_run_with`] that ends by `budget`.
pub fn publish_after_run_with_budget<C: CommitControlPort, D: PublishedObjectPort>(
    control: &mut C,
    data: &mut D,
    loaded: &ValidatedConfiguration,
    manifest: &RunManifest,
    run_id: &str,
    budget: AfterRunBudget,
) -> AfterCommit {
    if manifest.status != TerminalStatus::Succeeded || !declares(loaded) {
        return AfterCommit::default();
    }
    let Some(destination) = loaded.plan.destination() else {
        return AfterCommit::default();
    };
    if budget.is_exhausted() {
        return AfterCommit::pending(run_id, BUDGET_EXHAUSTED);
    }
    let streams = match selected_streams(loaded) {
        Ok(streams) => streams,
        Err(_) => return AfterCommit::pending(run_id, "configuration_invalid"),
    };
    let raw_path = loaded.raw_path();
    let target = FlatPartsTarget {
        pipeline_id: &loaded.pipeline_id,
        prefix: &destination.prefix,
        raw_path: &raw_path,
        streams: &streams,
    };
    let mut control = budget.bound(control);
    let mut data = budget.bound(data);
    // A completed publication record can name this run even if a later checkpoint copy failed.
    if loaded.commit_granularity != runnel_core::CommitGranularity::Window
        && let Some(idle) = &manifest.idle
        && !flat_parts_pending(
            &mut control,
            target,
            idle.newest_committed_run.as_deref(),
            TIMEOUT,
        )
    {
        return AfterCommit::default();
    }
    abort_at(ABORT_BEFORE_PUBLICATION);
    publish_view(&mut control, &mut data, target, run_id)
}

fn publish_view(
    control: &mut impl CommitControlPort,
    data: &mut impl PublishedObjectPort,
    target: FlatPartsTarget<'_>,
    run_id: &str,
) -> AfterCommit {
    match publish_flat_parts(control, data, target, TIMEOUT) {
        Ok(publications) => {
            for publication in &publications {
                eprintln!("{}", outcome_line(publication));
            }
            AfterCommit {
                published: publications
                    .iter()
                    .filter(|publication| {
                        matches!(publication.outcome, Ok(FlatPartsOutcome::Published { .. }))
                    })
                    .count(),
                pending_events: publications
                    .iter()
                    .filter_map(|publication| {
                        let reason = match &publication.outcome {
                            Err(reason) => *reason,
                            // A newer publisher may have reserved the names but still be copying.
                            Ok(FlatPartsOutcome::Stale) => "superseded_publication",
                            _ => return None,
                        };
                        Some(pending_event(run_id, Some(&publication.stream), reason))
                    })
                    .collect(),
            }
        }
        Err(error) => AfterCommit {
            published: 0,
            pending_events: vec![pending_event(
                run_id,
                None,
                runnel_core::commit::safe_commit_error(&error),
            )],
        },
    }
}
