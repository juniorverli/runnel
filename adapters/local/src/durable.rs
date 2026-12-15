//! Durable file-system steps: a directory entry survives a crash only after the directory itself
//! has been synced, so every step that creates, renames or removes an entry syncs its directory.
use runnel_core::object_failure::{class_of_io, cleanup_failed};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;

/// The component the local store names in the events it says.
pub(crate) const COMPONENT: &str = "local";

/// The clean-ups of the store and of its file sink that go on after they fail, as the steps of the
/// event that says so (`runnel_destination_cleanup_failed`).
pub(crate) mod step {
    /// The temporary file of a raw file that the link or the sink's own failure left behind.
    pub const FILE_TEMP_REMOVE: &str = "file_temp_remove";
    /// The temporary file of a replacement that did not complete.
    pub const REPLACE_TEMP_REMOVE: &str = "replace_temp_remove";
    /// A temporary file a crash left behind, removed when the store opens.
    pub const LEFTOVER_REMOVE: &str = "leftover_remove";
    /// The marker of an unsynced rename, once the directory is synced.
    pub const MARKER_REMOVE: &str = "marker_remove";
    /// Every step above, for the test that checks each is a closed label.
    #[cfg(test)]
    pub const ALL: [&str; 4] = [
        FILE_TEMP_REMOVE,
        REPLACE_TEMP_REMOVE,
        LEFTOVER_REMOVE,
        MARKER_REMOVE,
    ];
}

/// Flush a directory's entries to stable storage. On macOS `File::sync_all` asks the drive to
/// flush its own cache too (`F_FULLFSYNC`), which a plain `fsync` does not.
pub(crate) fn sync_dir(path: &Path) -> io::Result<()> {
    #[cfg(test)]
    if path.file_name().is_some_and(|name| name == "objects")
        && let Some(hook) = ON_OBJECT_DIRECTORY_SYNC.with(|hook| hook.borrow_mut().take())
    {
        hook();
    }
    #[cfg(test)]
    if path.file_name().is_some_and(|name| name == "objects")
        && FAIL_OBJECT_DIRECTORY_SYNCS.with(|remaining| {
            let count = remaining.get();
            remaining.set(count.saturating_sub(1));
            count != 0
        })
    {
        return Err(io::Error::other("injected object directory sync failure"));
    }
    File::open(path)?.sync_all()
}

/// Create `path` and every missing ancestor. Each directory this call creates is synced, and so is
/// its parent, which holds the new entry; a directory that already existed is left alone.
pub(crate) fn create_dir_all_durable(path: &Path) -> io::Result<()> {
    let mut missing = Vec::new();
    let mut cursor = Some(path);
    while let Some(candidate) = cursor {
        if candidate.as_os_str().is_empty() || candidate.is_dir() {
            break;
        }
        missing.push(candidate);
        cursor = candidate.parent();
    }
    for directory in missing.into_iter().rev() {
        match fs::create_dir(directory) {
            Ok(()) => {}
            // Another process created it first: its own call syncs it, and ours does too below.
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists && directory.is_dir() => {}
            Err(error) => return Err(error),
        }
        sync_dir(directory)?;
        if let Some(parent) = directory.parent().filter(|p| !p.as_os_str().is_empty()) {
            sync_dir(parent)?;
        }
    }
    Ok(())
}

/// Replace `dir/name` with the bytes `write` produces, so that a reader sees the old file or the
/// whole new one and never a prefix of it: write a temporary file in the same directory, sync it,
/// rename it over the target, sync the directory. The caller holds the store lock, so the one
/// temporary name never has two writers; a leftover from a crash is removed first.
pub(crate) fn replace_file(
    dir: &Path,
    name: &str,
    temporary: &str,
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> io::Result<()> {
    let temporary = dir.join(temporary);
    remove_if_present(&temporary)?;
    let staged = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        write(&mut file)?;
        file.flush()?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temporary, dir.join(name))
    })();
    if staged.is_err() {
        remove_quietly(&temporary, step::REPLACE_TEMP_REMOVE);
    }
    staged?;
    sync_dir(dir).or_else(|_| sync_dir(dir))
}

/// Whether `path` names anything, a symbolic link included. An error other than absence is an
/// error: a lookup that fails is not the answer "no".
pub(crate) fn present(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

/// Removes a file whose removal the caller goes on without. A failure is said once, with the step
/// and the class of the error, never its text or the path.
pub(crate) fn remove_quietly(path: &Path, step: &'static str) {
    if let Err(error) = remove_if_present(path) {
        cleanup_failed(COMPONENT, step, class_of_io(error.kind()));
    }
}

pub(crate) fn remove_if_present(path: &Path) -> io::Result<bool> {
    match fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
thread_local! {
    static FAIL_OBJECT_DIRECTORY_SYNCS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Runs once, at the next sync of the objects directory, before the sync: at that moment the
    /// rename of the replacement being synced has already happened.
    static ON_OBJECT_DIRECTORY_SYNC: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
mod tests {
    use crate::{CommitControlPort, LocalObjectStore};
    use std::time::Duration;

    #[test]
    fn data_integrity_local_readback_requires_a_successful_directory_sync() {
        let path =
            std::env::temp_dir().join(format!("runnel-local-dir-sync-{}", std::process::id()));
        let mut store = LocalObjectStore::new(path.clone()).unwrap();
        let timeout = Duration::from_secs(2);
        super::FAIL_OBJECT_DIRECTORY_SYNCS.with(|remaining| remaining.set(10));
        let write = store.compare_and_swap("pointer", None, b"visible".to_vec(), timeout);
        let read = store.read("pointer", timeout);
        super::FAIL_OBJECT_DIRECTORY_SYNCS.with(|remaining| remaining.set(0));
        let recovered = store.read("pointer", timeout).unwrap().unwrap();
        super::FAIL_OBJECT_DIRECTORY_SYNCS.with(|remaining| remaining.set(1));
        let retry = store.compare_and_swap(
            "pointer",
            Some(recovered.generation),
            b"durable".to_vec(),
            timeout,
        );
        std::fs::remove_dir_all(path).unwrap();
        assert!(
            retry.is_ok(),
            "the second sync makes the replacement durable: {retry:?}"
        );
        assert!(write.is_err());
        assert!(
            read.is_err(),
            "unsynced rename was accepted by readback: {read:?}"
        );
        assert_eq!(recovered.bytes, b"visible");
    }

    /// The store a second process, or the CLI, opens on the same directory: it shares nothing with
    /// the writer's handle.
    fn independent_reader(path: &std::path::Path) -> LocalObjectStore {
        LocalObjectStore::open_existing(path.to_path_buf()).unwrap()
    }

    #[test]
    fn an_independently_opened_reader_does_not_confirm_a_rename_no_sync_made_durable() {
        let path = std::env::temp_dir().join(format!("runnel-local-reader-{}", std::process::id()));
        let mut writer = LocalObjectStore::new(path.clone()).unwrap();
        let mut reader = independent_reader(&path);
        let timeout = Duration::from_secs(2);
        // The rename lands and both directory syncs fail, so the write is reported as failed.
        super::FAIL_OBJECT_DIRECTORY_SYNCS.with(|remaining| remaining.set(2));
        let write = writer.compare_and_swap("pointer", None, b"visible".to_vec(), timeout);
        // The disk still refuses to sync when the reader looks: it cannot make the entry durable.
        super::FAIL_OBJECT_DIRECTORY_SYNCS.with(|remaining| remaining.set(10));
        let read = reader.read("pointer", timeout);
        super::FAIL_OBJECT_DIRECTORY_SYNCS.with(|remaining| remaining.set(0));
        let settled = reader.read("pointer", timeout);
        std::fs::remove_dir_all(path).unwrap();
        assert!(write.is_err());
        assert!(
            read.is_err(),
            "a separately opened reader confirmed an entry a power loss could undo: {read:?}"
        );
        assert_eq!(settled.unwrap().unwrap().bytes, b"visible");
    }

    /// Finding 1 of the corrections review. A reader that is already open reads while the writer
    /// is between its rename and its directory sync. The disk cannot sync for the reader either.
    #[test]
    fn a_reader_that_reads_between_the_rename_and_its_sync_does_not_confirm_the_rename() {
        let path = std::env::temp_dir().join(format!("runnel-local-pause-{}", std::process::id()));
        let mut writer = LocalObjectStore::new(path.clone()).unwrap();
        let reader = std::rc::Rc::new(std::cell::RefCell::new(independent_reader(&path)));
        let seen = std::rc::Rc::new(std::cell::RefCell::new(None));
        let timeout = Duration::from_secs(2);
        let (hook_reader, hook_seen) = (reader.clone(), seen.clone());
        super::ON_OBJECT_DIRECTORY_SYNC.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                super::FAIL_OBJECT_DIRECTORY_SYNCS.with(|remaining| remaining.set(10));
                *hook_seen.borrow_mut() = Some(hook_reader.borrow_mut().read("pointer", timeout));
                super::FAIL_OBJECT_DIRECTORY_SYNCS.with(|remaining| remaining.set(0));
            }));
        });
        let write = writer.compare_and_swap("pointer", None, b"visible".to_vec(), timeout);
        let seen = seen.borrow_mut().take().expect("the hook ran at the sync");
        std::fs::remove_dir_all(path).unwrap();
        assert!(write.is_ok(), "the writer's own sync succeeded: {write:?}");
        assert!(
            seen.is_err(),
            "a reader confirmed a rename that was not yet synced: {seen:?}"
        );
    }

    /// Finding 1 and its `exists()` claim. The marker path is a symbolic link to itself, which
    /// `Path::exists` reports as absent. A marker that cannot be looked up as absent is a marker:
    /// the writer syncs first, and the failing sync stops the write before it renames anything.
    #[test]
    fn a_marker_that_cannot_be_created_or_looked_up_fails_closed() {
        let path = std::env::temp_dir().join(format!("runnel-local-loop-{}", std::process::id()));
        let mut writer = LocalObjectStore::new(path.clone()).unwrap();
        let mut reader = independent_reader(&path);
        let timeout = Duration::from_secs(2);
        let marker = path.join(".runnel-unsynced");
        std::os::unix::fs::symlink(&marker, &marker).unwrap();
        super::FAIL_OBJECT_DIRECTORY_SYNCS.with(|remaining| remaining.set(2));
        let write = writer.compare_and_swap("pointer", None, b"visible".to_vec(), timeout);
        super::FAIL_OBJECT_DIRECTORY_SYNCS.with(|remaining| remaining.set(10));
        let read = reader.read("pointer", timeout);
        super::FAIL_OBJECT_DIRECTORY_SYNCS.with(|remaining| remaining.set(0));
        let _ = std::fs::remove_file(&marker);
        std::fs::remove_dir_all(path).unwrap();
        assert!(write.is_err());
        assert!(
            !matches!(read, Ok(Some(_))),
            "a marker that could not be recorded let a reader confirm an unsynced rename: {read:?}"
        );
    }

    fn marker_path(path: &std::path::Path) -> std::path::PathBuf {
        path.join(".runnel-unsynced")
    }

    fn fail_syncs(count: usize) {
        super::FAIL_OBJECT_DIRECTORY_SYNCS.with(|remaining| remaining.set(count));
    }

    /// A store whose last write renamed its object and could not sync: the marker is on disk.
    fn store_after_a_failed_sync(path: &std::path::Path) -> LocalObjectStore {
        let mut writer = LocalObjectStore::new(path.to_path_buf()).unwrap();
        fail_syncs(2);
        let write =
            writer.compare_and_swap("pointer", None, b"visible".to_vec(), Duration::from_secs(2));
        fail_syncs(0);
        assert!(write.is_err());
        assert!(marker_path(path).exists());
        writer
    }

    #[test]
    fn the_marker_is_there_while_the_rename_syncs_and_gone_after_it_succeeded() {
        let path = std::env::temp_dir().join(format!("runnel-local-order-{}", std::process::id()));
        let mut writer = LocalObjectStore::new(path.clone()).unwrap();
        let during = std::rc::Rc::new(std::cell::Cell::new(false));
        let hook_during = during.clone();
        let hook_marker = marker_path(&path);
        super::ON_OBJECT_DIRECTORY_SYNC.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || hook_during.set(hook_marker.exists())));
        });
        writer
            .compare_and_swap("pointer", None, b"x".to_vec(), Duration::from_secs(2))
            .unwrap();
        let after = marker_path(&path).exists();
        std::fs::remove_dir_all(path).unwrap();
        assert!(during.get(), "the marker precedes the sync of the rename");
        assert!(!after, "a successful sync clears the marker");
    }

    /// A marker that cannot be removed or looked up fails the write before it renames anything.
    #[test]
    fn a_marker_the_writer_cannot_clear_stops_the_write_before_the_rename() {
        let path = std::env::temp_dir().join(format!("runnel-local-stuck-{}", std::process::id()));
        let mut writer = LocalObjectStore::new(path.clone()).unwrap();
        let mut reader = independent_reader(&path);
        // A directory with an entry cannot be removed as a file: the marker is stuck.
        let marker = marker_path(&path);
        std::fs::create_dir(&marker).unwrap();
        std::fs::write(marker.join("stuck"), b"").unwrap();
        let write = writer.compare_and_swap("pointer", None, b"x".to_vec(), Duration::from_secs(2));
        let read = reader.read("pointer", Duration::from_secs(2));
        let objects = std::fs::read_dir(path.join("objects"))
            .unwrap()
            .filter(|entry| {
                !entry
                    .as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with('.')
            })
            .count();
        std::fs::remove_dir_all(path).unwrap();
        assert_eq!(write, Err(runnel_core::commit::CommitError::StoreFailure));
        assert_eq!(read, Ok(None));
        assert_eq!(objects, 0, "nothing was installed");
    }

    /// What a crash after the rename and before the sync leaves, and what each handle then does.
    #[test]
    fn after_a_failed_sync_each_handle_recovers_or_refuses_without_returning_an_unsynced_object() {
        let timeout = Duration::from_secs(2);
        let base = std::env::temp_dir().join(format!("runnel-local-crash-{}", std::process::id()));
        // A read-only handle with a disk that cannot sync: no object, and a message that says a
        // writable run is needed. The marker stays.
        let path = base.join("a");
        let _writer = store_after_a_failed_sync(&path);
        let mut read_only = independent_reader(&path);
        fail_syncs(10);
        let refused = read_only.read("pointer", timeout);
        fail_syncs(0);
        assert_eq!(
            refused,
            Err(runnel_core::commit::CommitError::DurabilityUnconfirmed)
        );
        assert!(marker_path(&path).exists());
        // The same handle once the disk syncs: the entry is durable, the object is returned, and
        // the marker stays for a writer because a read-only handle cannot clear it.
        assert_eq!(
            read_only.read("pointer", timeout).unwrap().unwrap().bytes,
            b"visible"
        );
        assert!(marker_path(&path).exists());
        // A writable handle that opened separately syncs, returns the object and clears the marker.
        let mut writable = LocalObjectStore::new(path.clone()).unwrap();
        fail_syncs(10);
        assert!(
            writable.read("pointer", timeout).is_err(),
            "a failed sync fails the read"
        );
        fail_syncs(0);
        assert_eq!(
            writable.read("pointer", timeout).unwrap().unwrap().bytes,
            b"visible"
        );
        assert!(!marker_path(&path).exists());
        // The next writer syncs before it reads the object it builds on: a failed sync fails the
        // write and changes nothing.
        let path = base.join("b");
        let mut writer = store_after_a_failed_sync(&path);
        fail_syncs(10);
        let blocked = writer.create_immutable("other", b"y".to_vec(), timeout);
        fail_syncs(0);
        assert_eq!(blocked, Err(runnel_core::commit::CommitError::StoreFailure));
        assert!(writer.read("other", timeout).unwrap().is_none());
        writer
            .create_immutable("other", b"y".to_vec(), timeout)
            .unwrap();
        assert!(!marker_path(&path).exists());
        // A crash between the marker and the rename leaves a marker and the old object: a reader
        // syncs, finds the old object and a writer clears the marker.
        let path = base.join("c");
        let mut writer = LocalObjectStore::new(path.clone()).unwrap();
        writer
            .create_immutable("pointer", b"old".to_vec(), timeout)
            .unwrap();
        std::fs::write(marker_path(&path), b"").unwrap();
        assert_eq!(
            writer.read("pointer", timeout).unwrap().unwrap().bytes,
            b"old"
        );
        assert!(!marker_path(&path).exists());
        std::fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn a_read_that_made_the_directory_durable_does_not_leave_later_reads_exposed_to_sync_failures()
    {
        let path = std::env::temp_dir().join(format!("runnel-local-clear-{}", std::process::id()));
        let mut store = LocalObjectStore::new(path.clone()).unwrap();
        let timeout = Duration::from_secs(2);
        super::FAIL_OBJECT_DIRECTORY_SYNCS.with(|remaining| remaining.set(2));
        assert!(
            store
                .compare_and_swap("pointer", None, b"visible".to_vec(), timeout)
                .is_err()
        );
        // This read syncs the directory and succeeds: the entry is durable now.
        super::FAIL_OBJECT_DIRECTORY_SYNCS.with(|remaining| remaining.set(0));
        store.read("pointer", timeout).unwrap().unwrap();
        // A later sync failure has nothing to do with the entry already made durable.
        super::FAIL_OBJECT_DIRECTORY_SYNCS.with(|remaining| remaining.set(10));
        let later = store.read("pointer", timeout);
        super::FAIL_OBJECT_DIRECTORY_SYNCS.with(|remaining| remaining.set(0));
        std::fs::remove_dir_all(path).unwrap();
        assert!(
            later.is_ok(),
            "a later read failed on a sync it did not need: {later:?}"
        );
    }
}
