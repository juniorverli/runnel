//! A local directory as Runnel's object store: the control store and the output object store of
//! the `local` destination, with the guarantees the commit protocol needs from Cloud Storage.
//!
//! # Layout
//!
//! ```text
//! <root>/lock          advisory lock file; never replaced or removed, so its inode is stable
//! <root>/generation    the last generation handed out, 8 bytes big endian
//! <root>/.runnel-unsynced  present while a rename may not have reached stable storage
//! <root>/objects/<h>   one file per object; <h> is the hex SHA-256 of the object name
//! ```
//!
//! An object file is a header (generation, name length, body length, name) followed by the body,
//! and a file whose size disagrees with its header is corrupt, not short.
//! The previous sentence's header is followed by the object bytes. The
//! name is hashed so that any object name is a safe file name on every file system, including the
//! case-insensitive ones, and is stored in the header so listing can recover it. The directory is a
//! store, not a tree to browse: read it with `runnel-view`, not with file tools.
//!
//! # Why no update is lost
//!
//! A *generation* is a number that names one incarnation of one object. The store hands out each
//! number once: the counter file only grows, and it is made durable before the number is used.
//!
//! 1. Every write (create-only, compare-and-swap, delete) runs under an exclusive `flock` on the
//!    lock file. The lock belongs to the open file description, so it excludes other threads with
//!    their own handle and other processes alike. The kernel drops it when its holder exits or
//!    crashes, so a crash never leaves a stale lock; the lock file itself is never deleted.
//! 2. A writer reads the object's current generation after it holds the lock and compares it with
//!    the expectation. Nobody else can change the object between that read and the rename that
//!    installs the new incarnation, because both happen inside the one critical section. Of any
//!    number of writers that expect the same generation, the first through the lock replaces the
//!    object and every later one reads a different generation and reports a conflict. That is the
//!    exactly-one-winner rule of a generation-match precondition.
//! 3. The new incarnation carries a number no earlier incarnation of any object ever had, so a
//!    stale generation can never match a later incarnation, not even one with identical bytes, and
//!    not after a delete and a re-create.
//! 4. A reader takes no lock. An object is installed by renaming a fully written, synced temporary
//!    file over the old one, and a reader holds one open file, so it sees the whole old incarnation
//!    or the whole new one, never a prefix. A reader that races a delete sees the object absent.
//!
//! # Crashes
//!
//! The order is: counter durable, temporary file synced, rename, directory synced, and only then
//! success is returned. A crash before the rename leaves the old object and, at worst, a skipped
//! generation number (a gap is harmless; a reused number would not be). A crash after the rename
//! but before the directory sync can lose the rename on power failure, which is the old object
//! again; nobody saw the new one acknowledged. A leftover temporary file is never read (listing
//! skips names that start with a dot) and is removed by the next write or by the next opening.
//! Directories this store creates are synced with their parents.
//!
//! # The marker
//!
//! A rename that is not synced can be undone by a power loss after a reader saw it. So a writer
//! makes `.runnel-unsynced` durable (file and directory entry) under the lock before it renames,
//! and removes it only after the directory sync of the rename succeeded. Each state a crash can
//! leave, and what comes next:
//!
//! - Before the marker is durable: the old object. A reader and a writer see no marker.
//! - Marker durable, rename not done: the old object and a marker. The next handle that reads
//!   syncs the directory and, when it is writable, removes the marker; the next writer does the
//!   same before it reads the object it builds on.
//! - Rename done, directory not synced: the marker, and the new object or the old one after a
//!   power loss; the write was not acknowledged. Every handle syncs before it returns an object;
//!   a failed sync fails the read or the write, and a read-only handle fails with
//!   `DurabilityUnconfirmed`, which says a writable run is needed.
//! - Directory synced, marker not yet removed: a marker and a durable object; the next writable
//!   handle removes it.
//!
//! A marker that cannot be created, looked up or removed fails the write or the read; none of
//! them reads an error as "no marker".
//!
//! # Limits
//!
//! One machine and a local file system. `flock` does not give mutual exclusion on every network
//! file system, so the directory must not be a network mount or a synced folder. Unix only.
mod durable;
mod file_sink;
pub mod files_gc;

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, ListedObject, MAX_POINTER_BYTES, ObjectRef,
    StagedListing, VersionedObject,
};
use runnel_core::execution::{ExecutionError, ObjectPort};
use sha2::{Digest, Sha256};

pub use file_sink::{LocalFileSink, LocalFileSinks};
mod local_destination;
pub use local_destination::{
    LOCAL_DESTINATION_TYPE, LocalDestinationContract, local_run_manifest_uri, register_local,
    valid_local_path,
};

/// The longest object name the store accepts, as Cloud Storage's limit is.
pub const MAX_OBJECT_NAME_BYTES: usize = 1024;

const LOCK_FILE: &str = "lock";
const COUNTER_FILE: &str = "generation";
const OBJECTS_DIR: &str = "objects";
/// Present while a replacement may have been renamed into place without its directory entry
/// reaching stable storage. Every handle on the directory, in any process, reads it, so none
/// confirms an object from a rename that a power loss could still undo.
const UNSYNCED_MARKER: &str = ".runnel-unsynced";
/// The one temporary name of each directory; the lock makes it single-writer.
const TEMPORARY: &str = ".runnel-tmp";
const HEADER_BYTES: usize = 20;
const LOCK_POLL: Duration = Duration::from_millis(2);

fn failure(_: io::Error) -> CommitError {
    CommitError::StoreFailure
}

/// A directory shared by every local store handle, in this process or another, on one machine.
#[derive(Clone, Debug)]
pub struct LocalObjectStore {
    root: PathBuf,
    /// Whether a write may create the lock file. A store opened for reading creates nothing.
    writable: bool,
    objects_need_sync: Arc<AtomicBool>,
}

/// An object file opened for reading: the file positioned at the first body byte.
struct Stored {
    file: File,
    generation: u64,
    body_bytes: u64,
    modified: DateTime<Utc>,
}

/// The exclusive lock; released when it drops, or when the process ends.
struct Guard {
    _lock: File,
}

impl LocalObjectStore {
    /// Open the store at `root`, creating the directory (durably) when it does not exist.
    ///
    /// # Errors
    /// `StoreFailure` for a relative path, a platform without directory syncing, or an I/O error.
    pub fn new(root: PathBuf) -> Result<Self, CommitError> {
        if !cfg!(unix) || !root.is_absolute() {
            return Err(CommitError::StoreFailure);
        }
        durable::create_dir_all_durable(&root.join(OBJECTS_DIR)).map_err(failure)?;
        let store = Self {
            root,
            writable: true,
            objects_need_sync: Arc::default(),
        };
        store.remove_leftovers();
        Ok(store)
    }

    /// Open a store that already exists and only read from it: nothing is created, and a write
    /// fails. A path that is not a directory fails here, so a mistyped origin is not an empty one.
    ///
    /// # Errors
    /// `StoreFailure` for a relative path or a path that is not an existing directory.
    pub fn open_existing(root: PathBuf) -> Result<Self, CommitError> {
        if !cfg!(unix) || !root.is_absolute() || !root.is_dir() {
            return Err(CommitError::StoreFailure);
        }
        Ok(Self {
            root,
            writable: false,
            objects_need_sync: Arc::default(),
        })
    }

    /// Open an initialized store for mutation without creating its directory: `None` when the
    /// directory holds no store yet. Meant for maintenance that deletes objects.
    ///
    /// # Errors
    /// `StoreFailure` for a relative path or a path that is not an existing directory.
    pub fn open_existing_writable(root: PathBuf) -> Result<Option<Self>, CommitError> {
        Self::open_existing_for_write(root)
    }

    /// Open an initialized store for mutation without creating its files or taking a lock.
    pub(crate) fn open_existing_for_write(root: PathBuf) -> Result<Option<Self>, CommitError> {
        let mut store = Self::open_existing(root)?;
        match std::fs::metadata(store.objects_dir()) {
            Ok(metadata) if metadata.is_dir() => {
                store.writable = true;
                Ok(Some(store))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            _ => Err(CommitError::StoreFailure),
        }
    }

    /// Check that this process can write to the store: take and release the write lock, which
    /// creates the lock file. Nothing else is written, so no probe object is left behind.
    ///
    /// # Errors
    /// `StoreFailure` when the directory is read-only or another writer holds the lock past
    /// `timeout`.
    pub fn check_writable(&self, timeout: Duration) -> Result<(), CommitError> {
        self.lock(timeout).map(|_| ())
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn objects_dir(&self) -> PathBuf {
        self.root.join(OBJECTS_DIR)
    }

    fn object_file_name(path: &str) -> String {
        runnel_core::digest::sha256_hex(path)
    }

    fn object_path(&self, path: &str) -> PathBuf {
        self.objects_dir().join(Self::object_file_name(path))
    }

    fn valid_name(path: &str) -> bool {
        !path.is_empty() && path.len() <= MAX_OBJECT_NAME_BYTES
    }

    /// Remove temporary files a crash left behind, when no writer holds the lock at this moment.
    /// A busy lock means a live writer owns the temporary file, so nothing is touched; the writer
    /// that holds it removes its own leftovers first.
    fn remove_leftovers(&self) {
        if let Ok(Some(_guard)) = self.try_lock() {
            durable::remove_quietly(&self.root.join(TEMPORARY), durable::step::LEFTOVER_REMOVE);
            durable::remove_quietly(
                &self.objects_dir().join(TEMPORARY),
                durable::step::LEFTOVER_REMOVE,
            );
        }
    }

    fn try_lock(&self) -> Result<Option<Guard>, CommitError> {
        if !self.writable {
            return Err(CommitError::StoreFailure);
        }
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.root.join(LOCK_FILE))
            .map_err(failure)?;
        match lock.try_lock() {
            Ok(()) => Ok(Some(Guard { _lock: lock })),
            Err(fs::TryLockError::WouldBlock) => Ok(None),
            Err(fs::TryLockError::Error(_)) => Err(CommitError::StoreFailure),
        }
    }

    /// Take the exclusive lock, waiting up to `timeout`.
    fn lock(&self, timeout: Duration) -> Result<Guard, CommitError> {
        if timeout.is_zero() {
            return Err(CommitError::StoreFailure);
        }
        let started = Instant::now();
        loop {
            if let Some(guard) = self.try_lock()? {
                return Ok(guard);
            }
            if started.elapsed() >= timeout {
                return Err(CommitError::StoreFailure);
            }
            std::thread::sleep(LOCK_POLL);
        }
    }

    /// Open the object `path` and read its header. `None` when it is absent.
    fn open_object(&self, path: &str) -> Result<Option<Stored>, CommitError> {
        // The store writes only regular files; a link in its directory is never followed.
        match fs::symlink_metadata(self.object_path(path)) {
            Ok(metadata) if !metadata.is_file() => return Err(CommitError::StoreFailure),
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(CommitError::StoreFailure),
        }
        let file = match File::open(self.object_path(path)) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(CommitError::StoreFailure),
        };
        let stored = Self::read_header(file)?;
        if stored.1 != path {
            return Err(CommitError::StoreFailure);
        }
        Ok(Some(stored.0))
    }

    /// The header of an object file: the opened object and the name it was stored under.
    fn read_header(mut file: File) -> Result<(Stored, String), CommitError> {
        let mut header = [0u8; HEADER_BYTES];
        file.read_exact(&mut header).map_err(failure)?;
        let generation = u64::from_be_bytes(header[..8].try_into().expect("eight bytes"));
        let name_bytes = u32::from_be_bytes(header[8..12].try_into().expect("four bytes")) as usize;
        let declared_body = u64::from_be_bytes(header[12..].try_into().expect("eight bytes"));
        if generation == 0 || name_bytes == 0 || name_bytes > MAX_OBJECT_NAME_BYTES {
            return Err(CommitError::StoreFailure);
        }
        let mut name = vec![0; name_bytes];
        file.read_exact(&mut name).map_err(failure)?;
        let name = String::from_utf8(name).map_err(|_| CommitError::StoreFailure)?;
        // One snapshot: the open file is the incarnation whose header was read, even when a
        // writer renames a newer one over its name afterwards.
        let metadata = file.metadata().map_err(failure)?;
        // The size the header declares is the size on disk: a truncated or extended file is
        // damage, and is refused instead of read as a shorter or longer object.
        let body_bytes = declared_body;
        if metadata.len() != (HEADER_BYTES + name_bytes) as u64 + declared_body {
            return Err(CommitError::StoreFailure);
        }
        let modified = metadata.modified().map_err(failure)?.into();
        Ok((
            Stored {
                file,
                generation,
                body_bytes,
                modified,
            },
            name,
        ))
    }

    /// The next unused generation, durable before it is returned. Called under the lock.
    fn allocate_generation(&self, current: Option<u64>) -> Result<u64, CommitError> {
        let last = match fs::read(self.root.join(COUNTER_FILE)) {
            Ok(bytes) => {
                u64::from_be_bytes(bytes.try_into().map_err(|_| CommitError::StoreFailure)?)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                // A store with objects and no counter lost it: restarting from 1 could reuse a
                // generation a caller still holds. Refuse instead of guessing.
                let objects = fs::read_dir(self.objects_dir()).map_err(failure)?;
                for entry in objects {
                    if !entry
                        .map_err(failure)?
                        .file_name()
                        .to_string_lossy()
                        .starts_with('.')
                    {
                        return Err(CommitError::StoreFailure);
                    }
                }
                0
            }
            Err(_) => return Err(CommitError::StoreFailure),
        };
        // A counter behind the object it is about to replace was restored or edited.
        if current.is_some_and(|current| current > last) {
            return Err(CommitError::StoreFailure);
        }
        let next = last.checked_add(1).ok_or(CommitError::StoreFailure)?;
        durable::replace_file(&self.root, COUNTER_FILE, TEMPORARY, |file| {
            file.write_all(&next.to_be_bytes())
        })
        .map_err(failure)?;
        Ok(next)
    }

    /// Install `bytes` as the next incarnation of `path`. Called under the lock, after the
    /// precondition was checked against `current`.
    fn install(&self, path: &str, current: Option<u64>, bytes: &[u8]) -> Result<u64, CommitError> {
        let generation = self.allocate_generation(current)?;
        // The marker is durable, file and directory entry, before the rename can happen: a handle
        // that sees the new object also sees the marker. A marker that cannot be made durable
        // stops the write before it changes anything.
        durable::replace_file(&self.root, UNSYNCED_MARKER, TEMPORARY, |_| Ok(()))
            .map_err(failure)?;
        let name_bytes = u32::try_from(path.len()).map_err(|_| CommitError::StoreFailure)?;
        let replacement = durable::replace_file(
            &self.objects_dir(),
            &Self::object_file_name(path),
            TEMPORARY,
            |file| {
                file.write_all(&generation.to_be_bytes())?;
                file.write_all(&name_bytes.to_be_bytes())?;
                file.write_all(&(bytes.len() as u64).to_be_bytes())?;
                file.write_all(path.as_bytes())?;
                file.write_all(bytes)
            },
        );
        // A failed post-rename sync can leave the new bytes readable. Every handle must sync the
        // directory before it trusts those bytes: this handle knows from its flag, and every other
        // from the marker, which is already durable. The marker is cleared only after the sync of
        // the rename succeeded, which also made every earlier rename in the directory durable. A
        // marker that cannot be removed stays, which only makes later handles sync first.
        self.objects_need_sync
            .store(replacement.is_err(), Ordering::Release);
        if replacement.is_ok() {
            durable::remove_quietly(
                &self.root.join(UNSYNCED_MARKER),
                durable::step::MARKER_REMOVE,
            );
        }
        replacement.map_err(failure)?;
        Ok(generation)
    }

    /// Write `bytes` when the object's generation is `expected` (`None`: absent), under the lock.
    /// On a mismatch, returns the existing object so that the caller can inspect it.
    fn write_if(
        &self,
        path: &str,
        expected: Option<u64>,
        bytes: &[u8],
        timeout: Duration,
    ) -> Result<Result<u64, Option<Stored>>, CommitError> {
        if !Self::valid_name(path) {
            return Err(CommitError::StoreFailure);
        }
        let _guard = self.lock(timeout)?;
        // A rename an earlier writer left unsynced is made durable before this write reads the
        // object it is about to build on; a failed sync fails the write.
        self.recover_unsynced()?;
        let current = self.open_object(path)?;
        if current.as_ref().map(|object| object.generation) != expected {
            return Ok(Err(current));
        }
        self.install(path, expected, bytes).map(Ok)
    }

    fn read_whole(&self, path: &str, limit: usize) -> Result<Option<VersionedObject>, CommitError> {
        let Some(mut stored) = self.open_object(path)? else {
            return Ok(None);
        };
        if stored.body_bytes > limit as u64 {
            return Err(CommitError::PointerTooLarge);
        }
        let mut bytes = Vec::with_capacity(stored.body_bytes as usize);
        (&mut stored.file)
            .take(stored.body_bytes)
            .read_to_end(&mut bytes)
            .map_err(failure)?;
        if bytes.len() as u64 != stored.body_bytes {
            return Err(CommitError::StoreFailure);
        }
        self.confirm_durable()?;
        Ok(Some(VersionedObject {
            bytes,
            generation: stored.generation,
        }))
    }

    /// Make the directory's entries durable when a replacement may have been renamed without it,
    /// under the lock the caller holds: sync, then remove the marker. A failed sync, or a marker
    /// that cannot be looked up or removed, fails closed.
    fn recover_unsynced(&self) -> Result<(), CommitError> {
        let marker = self.root.join(UNSYNCED_MARKER);
        let flagged = self.objects_need_sync.load(Ordering::Acquire);
        if !flagged && !durable::present(&marker).map_err(failure)? {
            return Ok(());
        }
        durable::sync_dir(&self.objects_dir()).map_err(failure)?;
        durable::remove_if_present(&marker).map_err(failure)?;
        self.objects_need_sync.store(false, Ordering::Release);
        Ok(())
    }

    /// Make the directory's entries durable before an object is confirmed to a caller, when a
    /// replacement may have been renamed without it. The marker is what another handle, or another
    /// process, left; the flag is this handle's own. A failed sync fails the read and leaves both
    /// in place; a read-only handle fails it with `DurabilityUnconfirmed`, because only a writable
    /// run can recover the store. A successful sync clears the flag, and a writable handle also
    /// clears the marker, under the lock, so a replacement that fails right after cannot lose its
    /// marker. A read-only handle leaves the marker for a writer.
    fn confirm_durable(&self) -> Result<(), CommitError> {
        let marker = self.root.join(UNSYNCED_MARKER);
        let flagged = self.objects_need_sync.swap(false, Ordering::AcqRel);
        let marked = match durable::present(&marker) {
            Ok(marked) => marked,
            Err(_) => {
                self.objects_need_sync.store(flagged, Ordering::Release);
                return Err(self.unconfirmed());
            }
        };
        if !flagged && !marked {
            return Ok(());
        }
        if durable::sync_dir(&self.objects_dir()).is_err() {
            self.objects_need_sync.store(true, Ordering::Release);
            return Err(self.unconfirmed());
        }
        if self.writable
            && let Ok(Some(_guard)) = self.try_lock()
        {
            // Under the lock no replacement is between its rename and its sync.
            if durable::sync_dir(&self.objects_dir()).is_err() {
                return Err(CommitError::StoreFailure);
            }
            durable::remove_quietly(&marker, durable::step::MARKER_REMOVE);
        }
        Ok(())
    }

    /// The failure of a read that could not make the directory durable.
    fn unconfirmed(&self) -> CommitError {
        if self.writable {
            CommitError::StoreFailure
        } else {
            CommitError::DurabilityUnconfirmed
        }
    }

    /// The exact incarnation `object` names, checked against its size and digest while streaming.
    /// Absence, another generation and mismatched content are `InvalidPreparedOutput`; an I/O
    /// error leaves the integrity unknown and is `StoreFailure`. `keep` collects the bytes.
    fn read_exact_output(
        &self,
        object: &ObjectRef,
        max_bytes: usize,
        keep: bool,
    ) -> Result<Vec<u8>, CommitError> {
        if max_bytes == 0 || object.bytes > max_bytes as u64 {
            return Err(CommitError::InvalidPreparedOutput);
        }
        if !Self::valid_name(&object.path) {
            return Err(CommitError::InvalidPreparedOutput);
        }
        let Some(mut stored) = self.open_object(&object.path)? else {
            return Err(CommitError::InvalidPreparedOutput);
        };
        if stored.generation != object.generation || stored.body_bytes != object.bytes {
            return Err(CommitError::InvalidPreparedOutput);
        }
        self.confirm_durable()?;
        let mut digest = Sha256::new();
        let mut kept = Vec::new();
        if keep {
            kept.reserve(stored.body_bytes as usize);
        }
        let mut buffer = vec![0u8; 64 * 1024];
        let mut remaining = stored.body_bytes;
        while remaining > 0 {
            let want = buffer.len().min(remaining as usize);
            let read = stored.file.read(&mut buffer[..want]).map_err(failure)?;
            if read == 0 {
                return Err(CommitError::InvalidPreparedOutput);
            }
            digest.update(&buffer[..read]);
            if keep {
                kept.extend_from_slice(&buffer[..read]);
            }
            remaining -= read as u64;
        }
        if hex::encode(digest.finalize()) != object.sha256 {
            return Err(CommitError::InvalidPreparedOutput);
        }
        Ok(kept)
    }

    /// Whether the object holds exactly `bytes`.
    fn holds(stored: &mut Stored, bytes: &[u8]) -> Result<bool, CommitError> {
        if stored.body_bytes != bytes.len() as u64 {
            return Ok(false);
        }
        let mut buffer = vec![0u8; 64 * 1024];
        let mut offset = 0;
        while offset < bytes.len() {
            let want = buffer.len().min(bytes.len() - offset);
            stored
                .file
                .read_exact(&mut buffer[..want])
                .map_err(failure)?;
            if buffer[..want] != bytes[offset..offset + want] {
                return Ok(false);
            }
            offset += want;
        }
        Ok(true)
    }

    /// Every object whose name starts with `prefix`, with its generation and last write time,
    /// ordered by name. Takes no lock: like a bucket listing it is not one snapshot, but each
    /// entry is one whole incarnation. Fails with `StagingLimitExceeded` rather than hold more
    /// than `max_objects` entries.
    ///
    /// # Errors
    /// `StoreFailure` for an I/O error or an object file the store did not write.
    pub fn list_limited(
        &self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        Ok(self
            .list_sized(prefix, max_objects, timeout)?
            .into_iter()
            .map(|object| StagedListing {
                path: object.path,
                generation: object.generation,
                updated_at: object.updated_at,
                bytes: object.bytes,
            })
            .collect())
    }

    /// As [`Self::list_limited`], with each object's size.
    fn list_sized(
        &self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        if timeout.is_zero() {
            return Err(CommitError::StoreFailure);
        }
        let mut listed = Vec::new();
        let entries = match fs::read_dir(self.objects_dir()) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(listed),
            Err(_) => return Err(CommitError::StoreFailure),
        };
        for entry in entries {
            let entry = entry.map_err(failure)?;
            let file_name = entry.file_name();
            let file_name = file_name.to_string_lossy();
            // Temporary files, and whatever an editor or the system drops in the directory.
            if file_name.starts_with('.') {
                continue;
            }
            // The store writes only regular files. A link, or anything else, is not an object
            // of it: listing skips it and never reads what it points to.
            match entry.file_type() {
                Ok(kind) if kind.is_file() => {}
                Ok(_) => continue,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(_) => return Err(CommitError::StoreFailure),
            }
            let file = match File::open(entry.path()) {
                Ok(file) => file,
                // Deleted since the directory was read.
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(_) => return Err(CommitError::StoreFailure),
            };
            let (stored, name) = Self::read_header(file)?;
            if Self::object_file_name(&name) != file_name {
                return Err(CommitError::StoreFailure);
            }
            if !name.starts_with(prefix) {
                continue;
            }
            if listed.len() >= max_objects {
                return Err(CommitError::StagingLimitExceeded);
            }
            listed.push(ListedObject {
                path: name,
                generation: stored.generation,
                updated_at: stored.modified,
                bytes: stored.body_bytes,
            });
        }
        listed.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(listed)
    }

    /// [`Self::list_limited`] without a bound.
    ///
    /// # Errors
    /// As [`Self::list_limited`].
    pub fn list(&self, prefix: &str, timeout: Duration) -> Result<Vec<StagedListing>, CommitError> {
        self.list_limited(prefix, usize::MAX, timeout)
    }

    /// Delete exactly this generation of `path`; a newer incarnation stays. `false` when that
    /// generation is no longer the object (already deleted, or rewritten since).
    ///
    /// # Errors
    /// `StoreFailure` for an I/O error or when the lock is not free within `timeout`.
    pub fn delete_generation(
        &self,
        path: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        if !Self::valid_name(path) || generation == 0 {
            return Err(CommitError::StoreFailure);
        }
        let _guard = self.lock(timeout)?;
        match self.open_object(path)? {
            Some(stored) if stored.generation == generation => {
                drop(stored);
                durable::remove_if_present(&self.object_path(path)).map_err(failure)?;
                durable::sync_dir(&self.objects_dir()).map_err(failure)?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Collect the staged objects of `pipeline_id` under `_runnel/staging/<pipeline>/` that
    /// nothing references: parts of runs that died or were superseded before publishing them.
    /// An object is a candidate only when it was last written before `now - options.min_age`
    /// and does not belong to the attempt the commit pointer names as active; one that a
    /// committed view or history entry names is kept. Nothing outside that folder is listed.
    /// With `options.delete` each candidate is removed only at the generation listed, so one
    /// rewritten since is reported as skipped.
    ///
    /// # Errors
    /// `InvalidPipelineId`, `StagingLimitExceeded`, `HistoryRead` for a deadline or an
    /// interruption before every reference was checked, or `StoreFailure`.
    pub fn collect_staging_garbage(
        &mut self,
        pipeline_id: &str,
        now: DateTime<Utc>,
        options: &LocalStagingGcOptions<'_>,
    ) -> Result<LocalStagingGarbage, CommitError> {
        if !runnel_core::commit::valid_segment(pipeline_id) {
            return Err(CommitError::InvalidPipelineId);
        }
        let prefix = format!(
            "{}/{pipeline_id}/",
            runnel_core::commit::hidden_area::staging_root("")
        );
        let mut history =
            runnel_core::commit::HistoryReadContext::new(options.timeout, options.cancellation);
        history.check()?;
        let listing = self.list_limited(
            &prefix,
            options.max_listed_objects,
            history.timeout(options.timeout)?,
        );
        let listed = history.complete(listing)?;
        let mut report = LocalStagingGarbage {
            listed: listed.len() as u64,
            ..LocalStagingGarbage::default()
        };
        let garbage = runnel_core::commit::unreferenced_staging_with_history(
            self,
            pipeline_id,
            &listed,
            now,
            options.min_age,
            options.timeout,
            &mut history,
        )?;
        let mut pending = garbage.into_iter();
        while let Some(object) = pending.next() {
            if !options.delete {
                report.found.push(object);
                continue;
            }
            let budget = match history.timeout(options.timeout) {
                Ok(budget) => budget,
                Err(CommitError::HistoryRead(diagnostic)) => {
                    report.stopped = Some(diagnostic);
                    report.not_attempted.push(object);
                    report.not_attempted.extend(pending);
                    break;
                }
                Err(error) => return Err(error),
            };
            match self.delete_generation(&object.path, object.generation, budget) {
                Ok(true) => report.deleted.push(object),
                Ok(false) => report.skipped.push(object),
                Err(_) => report.failed.push(object),
            }
        }
        Ok(report)
    }
}

/// Bounds of [`LocalObjectStore::collect_staging_garbage`]. `timeout` is the budget of the whole
/// collection: the listing, every reference read and every deletion share it.
pub struct LocalStagingGcOptions<'a> {
    pub min_age: Duration,
    pub delete: bool,
    pub timeout: Duration,
    /// The most staged objects one run may list; more fails before any deletion.
    pub max_listed_objects: usize,
    pub cancellation: Option<&'a dyn runnel_core::execution::CancellationPort>,
}

/// What [`LocalObjectStore::collect_staging_garbage`] found and, when it deleted, what became of
/// each object.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LocalStagingGarbage {
    pub listed: u64,
    /// Unreferenced old objects, when nothing was deleted.
    pub found: Vec<StagedListing>,
    pub deleted: Vec<StagedListing>,
    /// Already gone, or rewritten since they were listed.
    pub skipped: Vec<StagedListing>,
    pub failed: Vec<StagedListing>,
    /// Left because the deadline passed or the operation was cancelled.
    pub not_attempted: Vec<StagedListing>,
    pub stopped: Option<runnel_core::commit::HistoryReadDiagnostic>,
}

impl CommitControlPort for LocalObjectStore {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        if timeout.is_zero() || !Self::valid_name(path) {
            return Err(CommitError::StoreFailure);
        }
        self.read_whole(path, MAX_POINTER_BYTES)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        match self.write_if(path, None, &bytes, timeout)? {
            Ok(generation) => Ok(generation),
            Err(_) => Err(CommitError::StoreFailure),
        }
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        if bytes.len() > MAX_POINTER_BYTES {
            return Err(CommitError::StoreFailure);
        }
        Ok(
            match self.write_if(path, expected_generation, &bytes, timeout)? {
                Ok(generation) => CasResult::Written { generation },
                Err(_) => CasResult::Conflict,
            },
        )
    }

    fn collects_objects(&self) -> bool {
        true
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        self.list_sized(prefix, max_objects, timeout)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.delete_generation(path, generation, timeout)
    }

    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        if timeout.is_zero() {
            return Err(CommitError::StoreFailure);
        }
        let limit =
            usize::try_from(object.bytes).map_err(|_| CommitError::InvalidPreparedOutput)?;
        self.read_exact_output(object, limit.max(1), false)
            .map(|_| ())
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        if timeout.is_zero() {
            return Err(CommitError::StoreFailure);
        }
        self.read_exact_output(object, max_bytes, true)
    }
}

impl ObjectPort for LocalObjectStore {
    /// Raw files land as plain files below `<root>/raw/`.
    fn file_sinks(&self) -> Option<std::sync::Arc<dyn runnel_core::execution::FileSinkProvider>> {
        Some(std::sync::Arc::new(LocalFileSinks::new(
            self.root().to_path_buf(),
        )))
    }

    /// Create the object. A retry of a write whose acknowledgement was lost, or of a run that
    /// crashed after staging, finds the object holding exactly these bytes and takes its
    /// generation as the result, as the Cloud Storage adapter does.
    fn put(&mut self, path: &str, data: Vec<u8>, timeout: Duration) -> Result<u64, ExecutionError> {
        match self
            .write_if(path, None, &data, timeout)
            .map_err(|_| ExecutionError::Sink)?
        {
            Ok(generation) => Ok(generation),
            Err(Some(mut existing)) => {
                if Self::holds(&mut existing, &data).map_err(|_| ExecutionError::Sink)? {
                    Ok(existing.generation)
                } else {
                    Err(ExecutionError::Sink)
                }
            }
            Err(None) => Err(ExecutionError::Sink),
        }
    }
}

impl runnel_core::commit::store_contract::ContractStore for LocalObjectStore {
    fn list(&mut self, prefix: &str) -> Result<Vec<StagedListing>, CommitError> {
        LocalObjectStore::list(self, prefix, Duration::from_secs(10))
    }

    fn delete_generation(&mut self, path: &str, generation: u64) -> Result<bool, CommitError> {
        LocalObjectStore::delete_generation(self, path, generation, Duration::from_secs(10))
    }

    fn second_handle(&self) -> Self {
        self.clone()
    }
}
