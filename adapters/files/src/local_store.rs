//! Local filesystem [`SourceObjectStore`] for `file:///` stream prefixes.
//!
//! Walks regular files under the stream's directory prefix and refuses symbolic links that leave
//! the root directory. Every directory and every file is visited once by its resolved path, so a
//! symbolic link to a directory or file inside the root adds no second listing and a link to a
//! parent directory cannot make the walk loop.
//!
//! A file's generation is derived from its byte length, its modification time and, where the
//! platform reports them, its status-change time and file identity. A writer can restore a
//! modification time but not a status-change time, and replacing a file by rename gives it another
//! identity, so a rewrite that keeps length and modification time still has a new generation. A read
//! takes the generation from the opened file before and after reading its bytes, and reports the
//! object as gone when either differs from the listed one.

use std::collections::HashSet;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{Duration, UNIX_EPOCH};

use chrono::{DateTime, Utc};
use runnel_core::commit::{CommitError, StagedListing};
use runnel_core::sources::SourceObjectStore;

/// Reads regular files directly from a local filesystem directory.
#[derive(Debug, Default)]
pub struct LocalDirectorySourceStore;

impl LocalDirectorySourceStore {
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

impl SourceObjectStore for LocalDirectorySourceStore {
    fn list(
        &mut self,
        prefix: &str,
        limit: usize,
        _timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        let root = Path::new(prefix);
        let canonical_root = match root.canonicalize() {
            Ok(path) if path.is_dir() => path,
            Ok(_) => return Err(CommitError::StoreFailure),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(_) => return Err(CommitError::StoreFailure),
        };
        let mut results = Vec::new();
        let mut visited = Visited::default();
        visited.directories.insert(canonical_root.clone());
        walk_dir(
            &canonical_root,
            &canonical_root,
            prefix,
            limit,
            &mut visited,
            &mut results,
        )?;
        Ok(results)
    }

    fn read_generation(
        &mut self,
        path: &str,
        generation: u64,
        max_bytes: usize,
        _timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        // The handle is opened first and every check is made on it, so the bytes read and the
        // generation compared belong to the same file even when the name is replaced meanwhile.
        let mut file = match fs::File::open(Path::new(path)) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(CommitError::StoreFailure),
        };
        let before = file.metadata().map_err(|_| CommitError::StoreFailure)?;
        if !before.is_file() || file_generation(&before) != generation {
            return Ok(None);
        }
        let len = usize::try_from(before.len()).unwrap_or(usize::MAX);
        if len > max_bytes {
            return Err(CommitError::ViewMaterializationLimitExceeded);
        }
        let cap = max_bytes.saturating_add(1);
        let mut bytes = Vec::with_capacity(len);
        file.by_ref()
            .take(cap as u64)
            .read_to_end(&mut bytes)
            .map_err(|_| CommitError::StoreFailure)?;
        if bytes.len() > max_bytes {
            return Err(CommitError::ViewMaterializationLimitExceeded);
        }
        // Changed while it was read: the bytes may mix two versions, so they are not returned.
        // The next listing reports the file under its new generation.
        let after = file.metadata().map_err(|_| CommitError::StoreFailure)?;
        if file_generation(&after) != generation || bytes.len() != len {
            return Ok(None);
        }
        Ok(Some(bytes))
    }
}

/// Resolved paths already walked or listed in one listing.
#[derive(Default)]
struct Visited {
    directories: HashSet<PathBuf>,
    files: HashSet<PathBuf>,
}

fn walk_dir(
    canonical_root: &Path,
    dir: &Path,
    prefix: &str,
    limit: usize,
    visited: &mut Visited,
    out: &mut Vec<StagedListing>,
) -> Result<(), CommitError> {
    let entries = fs::read_dir(dir).map_err(|_| CommitError::StoreFailure)?;
    let mut paths: Vec<PathBuf> = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|_| CommitError::StoreFailure)?;
        paths.push(entry.path());
    }
    paths.sort();
    for entry_path in paths {
        let sym_meta = fs::symlink_metadata(&entry_path).map_err(|_| CommitError::StoreFailure)?;
        let resolved = entry_path
            .canonicalize()
            .map_err(|_| CommitError::StoreFailure)?;
        if !resolved.starts_with(canonical_root) {
            continue;
        }
        if sym_meta.file_type().is_dir() || (sym_meta.file_type().is_symlink() && resolved.is_dir())
        {
            // A directory reached a second time is an alias or a cycle.
            if visited.directories.insert(resolved.clone()) {
                walk_dir(canonical_root, &resolved, prefix, limit, visited, out)?;
            }
        } else if resolved.is_file() {
            if !visited.files.insert(resolved.clone()) {
                continue;
            }
            if out.len() >= limit {
                return Err(CommitError::StagingLimitExceeded);
            }
            let meta = fs::metadata(&resolved).map_err(|_| CommitError::StoreFailure)?;
            let rel = resolved
                .strip_prefix(canonical_root)
                .map_err(|_| CommitError::StoreFailure)?;
            let normalized_prefix = prefix.trim_end_matches('/');
            let logical_path = format!("{normalized_prefix}/{}", rel.to_string_lossy());
            let updated_at = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .and_then(|d| DateTime::<Utc>::from_timestamp(d.as_secs() as i64, d.subsec_nanos()))
                .unwrap_or(DateTime::<Utc>::UNIX_EPOCH);
            out.push(StagedListing {
                path: logical_path,
                generation: file_generation(&meta),
                updated_at,
                bytes: meta.len(),
            });
        }
    }
    Ok(())
}

/// Stable 64-bit generation of one file state. See the module documentation for what it covers.
fn file_generation(meta: &fs::Metadata) -> u64 {
    let len = meta.len();
    let (secs, nanos) = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| (d.as_secs(), u64::from(d.subsec_nanos())))
        .unwrap_or((0, 0));
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for word in [len, secs, nanos].into_iter().chain(change_identity(meta)) {
        for byte in word.to_le_bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
    }
    hash.max(1)
}

/// What the platform reports beyond length and modification time: the status-change time, which
/// a writer cannot set, and the device and file numbers, which a replacement by rename changes.
#[cfg(unix)]
fn change_identity(meta: &fs::Metadata) -> [u64; 4] {
    use std::os::unix::fs::MetadataExt;
    [
        meta.ctime() as u64,
        meta.ctime_nsec() as u64,
        meta.dev(),
        meta.ino(),
    ]
}

#[cfg(not(unix))]
fn change_identity(meta: &fs::Metadata) -> [u64; 4] {
    let created = meta
        .created()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| (d.as_secs(), u64::from(d.subsec_nanos())))
        .unwrap_or((0, 0));
    [created.0, created.1, 0, 0]
}
