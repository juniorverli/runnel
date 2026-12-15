//! Orphan raw files: objects a run landed under `[<prefix>/]raw/<raw_path>/_files/<raw_name>/`
//! before its commit and that no committed row references.
//!
//! A run that dies after uploading a file and before the pointer commit leaves an object that
//! nothing names. A file is deleted only when all of these hold:
//!
//! * no row of a committed part carries its `gs://` path in `_runnel_file_path`. Every part of the
//!   pointer's stream views that can hold the column is read by projection, and the references are
//!   struck from the candidates; a failure, the deadline or the cancellation anywhere in that
//!   traversal ends the collection with nothing deleted;
//! * it was last updated before `now - max(min_age, 7 days)`. A reuse patches `runnel-last-run`
//!   onto the object, which refreshes its update time and makes it young again; the floor is far
//!   above the longest run, so a file of a run in progress is never old enough;
//! * it is deleted at the generation that was listed, so an object rewritten since stays.
//!
//! Without a commit pointer nothing is known, so nothing is deleted.
use crate::flat_parts::FlatStream;
#[cfg(all(test, feature = "airbyte-import"))]
use crate::storage::GcsObjectStore;
use runnel_core::commit::{
    CommitError, HistoryReadContext, HistoryReadDiagnostic, StagedListing, strike_file_references,
};
use runnel_core::execution::CancellationPort;
use runnel_gcs_client::StorageClient;
use runnel_object_store::{ListingFailure, ObjectStore};
use std::collections::HashSet;
use std::time::Duration;

/// The youngest a landed file may be to be collected, whatever `min_age` says.
pub const FILES_MIN_AGE_FLOOR: Duration =
    Duration::from_secs(runnel_core::maintenance::FILES_MIN_AGE_FLOOR_SECONDS);
/// The directory below `raw/<raw_path>/` that holds landed files.
const FILES_DIRECTORY: &str = "_files";
const RAW_DIRECTORY: &str = "raw";
/// The largest committed part the traversal reads, as the other readers of committed parts do.
const MAX_PART_BYTES: usize = runnel_core::commit::MAX_OBJECT_BYTES;

/// Where a pipeline lands files.
#[derive(Clone, Copy, Debug)]
pub struct FilesTarget<'a> {
    pub pipeline_id: &'a str,
    pub prefix: &'a str,
    /// The folder below `raw/` the pipeline lands under.
    pub raw_path: &'a str,
    /// The selected streams that land files: the pointer key and the raw name of each.
    pub file_streams: &'a [FlatStream],
    /// Every selected stream key of the pipeline. A stream of the pointer that is in neither
    /// list is unknown, may hold references from an older configuration, and is read too.
    pub selected_keys: &'a [String],
}

/// Reads the `_runnel_file_path` values of one committed part (its object name and bytes). An
/// `Err` means the part could not be read.
pub type PathColumnReader<'a> = dyn Fn(&str, &[u8]) -> Result<Vec<String>, ()> + 'a;

/// Bounds of one files collection. `timeout` is the budget of the whole operation (listing,
/// reference traversal and every deletion share it) and also caps each single storage call.
pub struct FilesGcOptions<'a> {
    pub min_age: Duration,
    pub delete: bool,
    pub timeout: Duration,
    /// The most objects the listings may hold together; more fails the collection before any
    /// read of history or any deletion.
    pub max_listed_objects: usize,
    pub cancellation: Option<&'a dyn CancellationPort>,
    pub read_paths: &'a PathColumnReader<'a>,
}

/// What a files collection found and, when it deleted, what became of each object.
#[derive(Debug, Default)]
pub struct FilesGarbage {
    /// Objects the listings of the files folders held.
    pub listed: u64,
    /// Unreferenced old objects, when nothing was deleted.
    pub found: Vec<StagedListing>,
    pub deleted: Vec<StagedListing>,
    /// Already gone, or rewritten since it was listed.
    pub skipped: Vec<StagedListing>,
    pub failed: Vec<StagedListing>,
    /// Unreferenced old objects whose deletion never began because the deadline passed or the
    /// operation was cancelled; they are untouched.
    pub not_attempted: Vec<StagedListing>,
    pub stopped: Option<HistoryReadDiagnostic>,
}

/// The least age a landed file needs: `min_age`, and never less than [`FILES_MIN_AGE_FLOOR`].
pub fn files_min_age(min_age: Duration) -> Duration {
    min_age.max(FILES_MIN_AGE_FLOOR)
}

fn files_prefix(target: FilesTarget<'_>, dir: &str) -> String {
    let prefix = target.prefix.trim_matches('/');
    let folder = format!(
        "{RAW_DIRECTORY}/{}/{FILES_DIRECTORY}/{dir}/",
        target.raw_path
    );
    if prefix.is_empty() {
        folder
    } else {
        format!("{prefix}/{folder}")
    }
}

/// The landed-file collection of an object store: the files a pipeline landed that no committed
/// row references. A provider's store implements it through the shared [`ObjectStore`].
pub trait FileGarbageCollection {
    /// The pipeline's landed files that no committed row references and that were last updated
    /// before `now - max(min_age, 7 days)`; with `delete`, each is deleted at the generation
    /// listed. See the module documentation for what is never deleted.
    fn collect_file_garbage(
        &mut self,
        target: FilesTarget<'_>,
        now: chrono::DateTime<chrono::Utc>,
        options: &FilesGcOptions<'_>,
    ) -> Result<FilesGarbage, CommitError> {
        self.collect_file_garbage_counted(target, now, options)
            .map_err(|failure| failure.error)
    }

    /// As [`Self::collect_file_garbage`]; a failure also carries how many objects the listings
    /// held before it. A failure before the first object, and one the client cannot count, report
    /// `0`.
    fn collect_file_garbage_counted(
        &mut self,
        target: FilesTarget<'_>,
        now: chrono::DateTime<chrono::Utc>,
        options: &FilesGcOptions<'_>,
    ) -> Result<FilesGarbage, ListingFailure>;
}

impl<C: StorageClient> FileGarbageCollection for ObjectStore<C> {
    fn collect_file_garbage_counted(
        &mut self,
        target: FilesTarget<'_>,
        now: chrono::DateTime<chrono::Utc>,
        options: &FilesGcOptions<'_>,
    ) -> Result<FilesGarbage, ListingFailure> {
        if !runnel_core::commit::valid_segment(target.pipeline_id) {
            return Err(CommitError::InvalidPipelineId.into());
        }
        // The pointer lies under the same prefix as the files.
        self.set_control_prefix(target.prefix);
        let cutoff = chrono::Duration::from_std(files_min_age(options.min_age))
            .ok()
            .and_then(|age| now.checked_sub_signed(age))
            .ok_or(CommitError::InvalidLeasePolicy)?;
        let mut history = HistoryReadContext::new(options.timeout, options.cancellation);
        history.check()?;
        let mut listed = Vec::new();
        for stream in target.file_streams {
            let room = options.max_listed_objects.saturating_sub(listed.len());
            let call_timeout = history
                .timeout(options.timeout)
                .map_err(|error| ListingFailure::new(error, listed.len() as u64))?;
            let found = self.client.list_objects_limited_counted(
                &self.bucket,
                &files_prefix(target, &stream.dir),
                room,
                call_timeout,
            );
            // What earlier streams held, and what this listing held when it ended.
            let held = listed.len() as u64
                + match &found {
                    Ok(objects) => objects.len() as u64,
                    Err(failure) => failure.listed_so_far,
                };
            let found = history
                .complete(found.map_err(|failure| failure.error))
                .map_err(|error| ListingFailure::new(error, held))?;
            listed.extend(found);
        }
        let mut report = FilesGarbage {
            listed: listed.len() as u64,
            ..FilesGarbage::default()
        };
        let candidates = listed
            .iter()
            .filter(|object| object.updated_at < cutoff && !object.path.ends_with('/'))
            .map(|object| object.path.clone())
            .collect::<HashSet<_>>();
        let count = report.listed;
        let after_listing = |error: CommitError| ListingFailure::new(error, count);
        let garbage = unreferenced_files(self, target, candidates, options, &mut history)
            .map_err(after_listing)?;
        let mut pending = listed
            .into_iter()
            .filter(|object| garbage.contains(&object.path))
            .collect::<Vec<_>>()
            .into_iter();
        while let Some(object) = pending.next() {
            if !options.delete {
                report.found.push(object);
                continue;
            }
            let per_delete = match history.timeout(options.timeout) {
                Ok(timeout) => timeout,
                Err(CommitError::HistoryRead(diagnostic)) => {
                    report.stopped = Some(diagnostic);
                    report.not_attempted.push(object);
                    report.not_attempted.extend(pending);
                    break;
                }
                Err(error) => return Err(after_listing(error)),
            };
            match self.client.delete_generation(
                &self.bucket,
                &object.path,
                object.generation,
                per_delete,
            ) {
                Ok(true) => report.deleted.push(object),
                Ok(false) => report.skipped.push(object),
                Err(_) => report.failed.push(object),
            }
        }
        Ok(report)
    }
}

/// The candidates left after every reference of every readable view was struck. Empty when
/// the pipeline has no pointer: nothing is known unused.
fn unreferenced_files<C: StorageClient>(
    store: &mut ObjectStore<C>,
    target: FilesTarget<'_>,
    mut candidates: HashSet<String>,
    options: &FilesGcOptions<'_>,
    history: &mut HistoryReadContext<'_>,
) -> Result<HashSet<String>, CommitError> {
    let scheme = format!("gs://{}/", store.bucket);
    let read_paths = options.read_paths;
    let references = move |name: &str, bytes: &[u8]| -> Result<Vec<String>, ()> {
        Ok(read_paths(name, bytes)?
            .into_iter()
            .filter_map(|path| path.strip_prefix(&scheme).map(str::to_owned))
            .collect())
    };
    let selected = |key: &str| {
        target.file_streams.iter().any(|stream| stream.key == key)
            || !target.selected_keys.iter().any(|selected| selected == key)
    };
    let known = strike_file_references(
        store,
        target.pipeline_id,
        &selected,
        &mut candidates,
        &references,
        MAX_PART_BYTES,
        options.timeout,
        history,
    )?;
    Ok(if known { candidates } else { HashSet::new() })
}

#[cfg(test)]
#[path = "../tests/unit/files_gc/tests.rs"]
mod tests;
