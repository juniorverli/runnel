//! The local-directory [`FileSink`]: raw files as plain, browsable files at
//! `<root>/raw/<pipeline>/_files/<stream>/<name>`.
//!
//! A file is written to an fsynced temporary file in its own directory and hard-linked into place.
//! The link is create-only, so a name that exists is never replaced (`Exists`), and a reader or a
//! crash sees the whole file or none of it. The directory is synced after the link. The generation
//! is `None`: a local file has no incarnations. An existing file has no recorded digest, so a rerun
//! hashes it by a bounded read ([`FileSink::adopt`]) and reports it reused, without a source call.
//! Adopting and touching set the file's modification time to now, which is the age the collector of
//! orphan files reads ([`crate::files_gc`]): a reused file is young again until its row commits.
//! A temporary file a crash left behind (`.runnel-file-*`) is removed by that collector.
use crate::durable::{create_dir_all_durable, remove_quietly, step, sync_dir};
use runnel_core::execution::FileSinkProvider;
use runnel_core::file_download::{
    CreatedFile, ExistingFile, FileCreate, FileObject, FileSink, FileSinkError, StorageClass,
};
use runnel_core::object_failure::class_of_io;
use std::cell::Cell;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

const READ_BLOCK_BYTES: usize = 64 * 1024;
/// The name every temporary file starts with; the files collector removes old leftovers.
pub(crate) const TEMPORARY_PREFIX: &str = ".runnel-file-";
/// How many temporary names one `create` tries before it gives up. A name is taken only by a
/// leftover of a crashed process that had the same process ID.
const TEMPORARY_ATTEMPTS: usize = 64;
/// The scheme of the path a local file reports.
const FILE_URI_PREFIX: &str = "file://";

static TEMPORARY_COUNTER: AtomicU64 = AtomicU64::new(0);

thread_local! {
    /// The class of the last file-system error a call of this thread's sink met. The stage asks for
    /// it right after a failed call, on the thread that made the call, so it is kept per thread; a
    /// call clears it first, so a failure that has no file-system error (`Exists`, `Integrity`)
    /// reports none.
    static LAST_CLASS: Cell<Option<StorageClass>> = const { Cell::new(None) };
}

fn forget_class() {
    LAST_CLASS.with(|class| class.set(None));
}

/// Opens one [`LocalFileSink`] per worker over the same directory.
pub struct LocalFileSinks {
    root: PathBuf,
}

impl LocalFileSinks {
    /// Sinks that land below `root`, the destination directory.
    #[must_use]
    pub fn new(root: PathBuf) -> Self {
        Self { root }
    }
}

impl FileSinkProvider for LocalFileSinks {
    fn open(&self, _upload_chunk_bytes: usize) -> Result<Box<dyn FileSink + Send>, FileSinkError> {
        Ok(Box::new(LocalFileSink::new(&self.root)))
    }
}

/// A sink over one directory.
pub struct LocalFileSink {
    root: PathBuf,
}

/// Whether `name` is `/`-separated, each segment non-empty and neither `.` nor `..`.
fn safe_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .split('/')
            .all(|segment| !segment.is_empty() && segment != "." && segment != "..")
}

/// What an I/O error says to the stage: a missing file or directory is `NotFound`, a timeout is
/// `Deadline`, and every other error of the file system is `Storage`.
fn io_error(error: std::io::Error) -> FileSinkError {
    LAST_CLASS.with(|class| class.set(Some(class_of_io(error.kind()))));
    match error.kind() {
        ErrorKind::NotFound => FileSinkError::NotFound,
        ErrorKind::TimedOut => FileSinkError::Deadline,
        _ => FileSinkError::Storage,
    }
}

impl LocalFileSink {
    /// A sink below `root`. A relative root is read against the working directory now, so every
    /// reported path is absolute.
    #[must_use]
    pub fn new(root: &Path) -> Self {
        Self {
            root: std::path::absolute(root).unwrap_or_else(|_| root.to_path_buf()),
        }
    }

    fn target(&self, name: &str) -> Result<PathBuf, FileSinkError> {
        if safe_name(name) {
            Ok(self.root.join(name))
        } else {
            Err(FileSinkError::InvalidInput)
        }
    }

    fn uri(path: &Path) -> String {
        format!("{FILE_URI_PREFIX}{}", path.display())
    }

    fn path_of(&self, uri: &str) -> Result<PathBuf, FileSinkError> {
        let path = PathBuf::from(
            uri.strip_prefix(FILE_URI_PREFIX)
                .ok_or(FileSinkError::InvalidInput)?,
        );
        if path.starts_with(&self.root) {
            Ok(path)
        } else {
            Err(FileSinkError::InvalidInput)
        }
    }
}

impl FileSink for LocalFileSink {
    fn existing(&mut self, name: &str) -> Result<Option<ExistingFile>, FileSinkError> {
        forget_class();
        let path = self.target(name)?;
        match fs::metadata(&path) {
            Ok(metadata) if metadata.is_file() => Ok(Some(ExistingFile {
                path: Self::uri(&path),
                generation: None,
                bytes: metadata.len(),
                sha256: None,
                content_type: None,
            })),
            // Something other than a file holds the name.
            Ok(_) => Err(FileSinkError::InvalidInput),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(io_error(error)),
        }
    }

    fn touch(&mut self, file: &ExistingFile) -> Result<(), FileSinkError> {
        forget_class();
        refresh_age(&self.path_of(&file.path)?)
    }

    fn adopt(&mut self, file: &ExistingFile, max_bytes: u64) -> Result<FileObject, FileSinkError> {
        forget_class();
        let path = self.path_of(&file.path)?;
        let mut reader = File::open(&path).map_err(io_error)?;
        let mut digest = runnel_core::digest::BodyDigest::new();
        let mut block = vec![0_u8; READ_BLOCK_BYTES];
        let mut bytes = 0_u64;
        loop {
            let read = reader.read(&mut block).map_err(io_error)?;
            if read == 0 {
                break;
            }
            bytes += read as u64;
            if bytes > max_bytes {
                return Err(FileSinkError::InvalidInput);
            }
            digest.update(&block[..read]);
        }
        refresh_age(&path)?;
        Ok(FileObject {
            path: file.path.clone(),
            generation: None,
            bytes,
            sha256: digest.finalize_hex(),
            content_type: file.content_type.clone(),
        })
    }

    fn create(
        &mut self,
        request: &FileCreate<'_>,
        source: &mut (dyn Read + Send),
    ) -> Result<CreatedFile, FileSinkError> {
        forget_class();
        let target = self.target(request.name)?;
        let directory = target.parent().ok_or(FileSinkError::InvalidInput)?;
        create_dir_all_durable(directory).map_err(io_error)?;
        let (temporary, file) = open_temporary(directory)?;
        let result = stage(file, source).and_then(|()| link(&temporary, &target, directory));
        // The temporary name is never left behind, whatever happened. One that cannot be removed
        // does not change the result: it is said, and the files collector removes it when it is old.
        remove_quietly(&temporary, step::FILE_TEMP_REMOVE);
        result.map(|()| CreatedFile {
            path: Self::uri(&target),
            generation: None,
        })
    }

    fn seal(
        &mut self,
        created: &CreatedFile,
        sha256: &str,
        bytes: u64,
        content_type: &str,
    ) -> Result<FileObject, FileSinkError> {
        forget_class();
        let path = self.path_of(&created.path)?;
        if fs::metadata(&path).map_err(io_error)?.len() != bytes {
            return Err(FileSinkError::Integrity);
        }
        Ok(FileObject {
            path: created.path.clone(),
            generation: None,
            bytes,
            sha256: sha256.to_owned(),
            content_type: Some(content_type.to_owned()),
        })
    }

    fn storage_class(&self) -> Option<StorageClass> {
        LAST_CLASS.with(Cell::get)
    }
}

/// Set a file's modification time to now: the age the orphan collector reads.
fn refresh_age(path: &Path) -> Result<(), FileSinkError> {
    OpenOptions::new()
        .write(true)
        .open(path)
        .and_then(|file| file.set_modified(std::time::SystemTime::now()))
        .map_err(io_error)
}

/// Create a new temporary file in `directory`. A name that exists is a leftover of a crashed
/// process with the same process ID, so the next name is tried; no leftover is ever reused.
fn open_temporary(directory: &Path) -> Result<(PathBuf, File), FileSinkError> {
    for _ in 0..TEMPORARY_ATTEMPTS {
        let temporary = directory.join(format!(
            "{TEMPORARY_PREFIX}{}-{}",
            std::process::id(),
            TEMPORARY_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
        {
            Ok(file) => return Ok((temporary, file)),
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            Err(error) => return Err(io_error(error)),
        }
    }
    Err(FileSinkError::Storage)
}

/// Write `source` into the new fsynced temporary `file`. A source error stores nothing.
fn stage(mut file: File, source: &mut (dyn Read + Send)) -> Result<(), FileSinkError> {
    let mut block = vec![0_u8; READ_BLOCK_BYTES];
    loop {
        let read = source.read(&mut block).map_err(|_| FileSinkError::Source)?;
        if read == 0 {
            break;
        }
        file.write_all(&block[..read]).map_err(io_error)?;
    }
    file.flush().map_err(io_error)?;
    file.sync_all().map_err(io_error)
}

/// Make `temporary` visible at `target` without replacing anything, then sync the directory.
fn link(temporary: &Path, target: &Path, directory: &Path) -> Result<(), FileSinkError> {
    match fs::hard_link(temporary, target) {
        Ok(()) => sync_dir(directory).map_err(io_error),
        Err(error) if error.kind() == ErrorKind::AlreadyExists => Err(FileSinkError::Exists),
        Err(error) => Err(io_error(error)),
    }
}

#[cfg(test)]
#[path = "../tests/unit/file_sink/tests.rs"]
mod tests;
