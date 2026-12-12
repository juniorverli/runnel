//! Orphan raw files of a local destination: files landed under
//! `<root>/raw/<raw_path>/_files/<raw_name>/` that no committed row references, by the same rule
//! as the Cloud Storage collector (`runnel_gcs::files_gc`), with the modification time as the age.
//!
//! A file is deleted only when no row of a committed part carries its `file://` path in
//! `_runnel_file_path`, every reference check completed (a failure, the deadline or the
//! cancellation anywhere in the traversal ends the collection with nothing deleted), and its
//! modification time is before `now - max(min_age, 7 days)`. The sink sets the modification time
//! when it adopts a reused file, so a reuse makes the file young again. A temporary file a crash
//! left behind (`.runnel-file-*`) is never referenced and goes by the same age rule.
//!
//! A local file has no generation. Before it deletes a file the collector reads its size and
//! modification time again and keeps the file when either differs from the listing; a rewrite
//! between that check and the removal is the one race a file system leaves open, which the age
//! floor makes remote: a run in progress holds files far younger than the floor.
use crate::LocalObjectStore;
use chrono::{DateTime, Utc};
use runnel_core::commit::{
    CommitError, HistoryReadContext, HistoryReadDiagnostic, strike_file_references,
};
use runnel_core::execution::CancellationPort;
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// The youngest a landed file may be to be collected, whatever `min_age` says.
pub const FILES_MIN_AGE_FLOOR: Duration =
    Duration::from_secs(runnel_core::maintenance::FILES_MIN_AGE_FLOOR_SECONDS);
const FILES_DIRECTORY: &str = "_files";
const RAW_DIRECTORY: &str = "raw";
const FILE_URI_PREFIX: &str = "file://";
/// The largest committed part the traversal reads.
const MAX_PART_BYTES: usize = runnel_core::commit::MAX_OBJECT_BYTES;

/// One stream that lands files: its key in the commit pointer and its raw name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalFileStream {
    pub key: String,
    pub dir: String,
}

/// Where a connection lands files.
#[derive(Clone, Copy, Debug)]
pub struct LocalFilesTarget<'a> {
    pub connection_id: &'a str,
    pub raw_path: &'a str,
    pub file_streams: &'a [LocalFileStream],
    /// Every selected stream key of the connection; a pointer stream in neither list is unknown
    /// and read too.
    pub selected_keys: &'a [String],
}

/// Reads the `_runnel_file_path` values of one committed part (its object name and bytes).
pub type PathColumnReader<'a> = dyn Fn(&str, &[u8]) -> Result<Vec<String>, ()> + 'a;

/// Bounds of one collection. `timeout` is the budget of the whole operation.
pub struct LocalFilesGcOptions<'a> {
    pub min_age: Duration,
    pub delete: bool,
    pub timeout: Duration,
    /// The most files the walk may list; more fails the collection before any deletion.
    pub max_listed_files: usize,
    pub cancellation: Option<&'a dyn CancellationPort>,
    pub read_paths: &'a PathColumnReader<'a>,
}

/// One file the walk found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalFile {
    pub path: PathBuf,
    pub modified: DateTime<Utc>,
    pub bytes: u64,
}

/// What a collection found and, when it deleted, what became of each file.
#[derive(Debug, Default)]
pub struct LocalFilesGarbage {
    pub listed: u64,
    /// Unreferenced old files, when nothing was deleted.
    pub found: Vec<LocalFile>,
    pub deleted: Vec<LocalFile>,
    /// Already gone, or changed since it was listed.
    pub skipped: Vec<LocalFile>,
    pub failed: Vec<LocalFile>,
    /// Unreferenced old files left because the deadline passed or the operation was cancelled.
    pub not_attempted: Vec<LocalFile>,
    pub stopped: Option<HistoryReadDiagnostic>,
}

/// The least age a landed file needs: `min_age`, and never less than [`FILES_MIN_AGE_FLOOR`].
pub fn files_min_age(min_age: Duration) -> Duration {
    min_age.max(FILES_MIN_AGE_FLOOR)
}

fn failure(_: std::io::Error) -> CommitError {
    CommitError::StoreFailure
}

/// Every regular file below `directory`, without following links.
fn walk(
    directory: &Path,
    history: &HistoryReadContext<'_>,
    limit: usize,
    found: &mut Vec<LocalFile>,
) -> Result<(), CommitError> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(failure(error)),
    };
    for entry in entries {
        history.check()?;
        let entry = entry.map_err(failure)?;
        let kind = entry.file_type().map_err(failure)?;
        if kind.is_dir() {
            walk(&entry.path(), history, limit, found)?;
        } else if kind.is_file() {
            if found.len() >= limit {
                return Err(CommitError::StagingLimitExceeded);
            }
            let metadata = entry.metadata().map_err(failure)?;
            found.push(LocalFile {
                path: entry.path(),
                modified: DateTime::<Utc>::from(metadata.modified().map_err(failure)?),
                bytes: metadata.len(),
            });
        }
    }
    Ok(())
}

fn unchanged(file: &LocalFile) -> bool {
    fs::symlink_metadata(&file.path)
        .and_then(|metadata| Ok((metadata.len(), metadata.modified()?)))
        .is_ok_and(|(bytes, modified)| {
            bytes == file.bytes && DateTime::<Utc>::from(modified) == file.modified
        })
}

impl LocalObjectStore {
    /// The connection's landed files that no committed row references and that were last modified
    /// before `now - max(min_age, 7 days)`; with `delete`, each is removed. See the module
    /// documentation for what is never deleted.
    pub fn collect_file_garbage(
        &mut self,
        target: LocalFilesTarget<'_>,
        now: DateTime<Utc>,
        options: &LocalFilesGcOptions<'_>,
    ) -> Result<LocalFilesGarbage, CommitError> {
        if !runnel_core::commit::valid_segment(target.connection_id) {
            return Err(CommitError::InvalidConnectionId);
        }
        let cutoff = chrono::Duration::from_std(files_min_age(options.min_age))
            .ok()
            .and_then(|age| now.checked_sub_signed(age))
            .ok_or(CommitError::InvalidLeasePolicy)?;
        let root = std::path::absolute(self.root()).map_err(failure)?;
        let mut history = HistoryReadContext::new(options.timeout, options.cancellation);
        history.check()?;
        let mut listed = Vec::new();
        for stream in target.file_streams {
            let folder = root
                .join(RAW_DIRECTORY)
                .join(target.raw_path)
                .join(FILES_DIRECTORY)
                .join(&stream.dir);
            walk(&folder, &history, options.max_listed_files, &mut listed)?;
        }
        let mut report = LocalFilesGarbage {
            listed: listed.len() as u64,
            ..LocalFilesGarbage::default()
        };
        let key = |file: &LocalFile| file.path.display().to_string();
        let mut candidates = listed
            .iter()
            .filter(|file| file.modified < cutoff)
            .map(key)
            .collect::<HashSet<_>>();
        let read_paths = options.read_paths;
        let references = move |name: &str, bytes: &[u8]| -> Result<Vec<String>, ()> {
            Ok(read_paths(name, bytes)?
                .into_iter()
                .filter_map(|path| path.strip_prefix(FILE_URI_PREFIX).map(str::to_owned))
                .collect())
        };
        let selected = |stream: &str| {
            target.file_streams.iter().any(|file| file.key == stream)
                || !target.selected_keys.iter().any(|key| key == stream)
        };
        let known = strike_file_references(
            self,
            target.connection_id,
            &selected,
            &mut candidates,
            &references,
            MAX_PART_BYTES,
            options.timeout,
            &mut history,
        )?;
        if !known {
            candidates.clear();
        }
        let mut pending = listed
            .into_iter()
            .filter(|file| candidates.contains(&key(file)))
            .collect::<Vec<_>>()
            .into_iter();
        while let Some(file) = pending.next() {
            if !options.delete {
                report.found.push(file);
                continue;
            }
            if let Err(CommitError::HistoryRead(diagnostic)) = history.timeout(options.timeout) {
                report.stopped = Some(diagnostic);
                report.not_attempted.push(file);
                report.not_attempted.extend(pending);
                break;
            }
            if !unchanged(&file) {
                report.skipped.push(file);
                continue;
            }
            match fs::remove_file(&file.path) {
                Ok(()) => report.deleted.push(file),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    report.skipped.push(file);
                }
                Err(_) => report.failed.push(file),
            }
        }
        Ok(report)
    }
}

#[cfg(test)]
#[path = "../tests/unit/files_gc/tests.rs"]
mod tests;
