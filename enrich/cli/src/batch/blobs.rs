//! The large objects of batch mode: a job's input and its keys, and the output files the provider
//! writes. They lie beside the small control records under
//! `[<prefix>/]_runnel/control/enrich/<connection>/batch/`, but not in the control port, whose records are
//! bounded and whose reads cannot take the provider's files.
//!
//! A GCS destination holds them as objects of its bucket, which the provider reads and writes by
//! `gs://` URI. A local destination holds them as plain files under its directory, which only the
//! loopback fake server of the offline tests reads (`file://`).

use std::path::{Component, Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use runnel_gcs_client::{GoogleStorageClient, StorageClient};

/// How long one object call may take.
const TIMEOUT: Duration = Duration::from_secs(120);
/// The most objects one listing returns: a job's output is a handful of files.
const MAX_LISTED: usize = 10_000;

/// The large objects of one destination.
pub trait Blobs: Send + Sync {
    /// The URI under which the provider reads or writes the object `name`.
    fn uri(&self, name: &str) -> String;
    /// Writes the object. The same name holds the same content, so a second write is not an error.
    fn put(&self, name: &str, bytes: &[u8]) -> Result<(), String>;
    /// The object, or `None` when there is none. An object over `max_bytes` is an error.
    fn read(&self, name: &str, max_bytes: usize) -> Result<Option<Vec<u8>>, String>;
    /// The names of the objects below the folder `prefix` (which ends in `/`), in name order.
    fn list(&self, prefix: &str) -> Result<Vec<String>, String>;
    /// The object name a URI of this store names, or `None` for any other URI.
    fn name_of(&self, uri: &str) -> Option<String>;
}

/// A name taken from a URI: relative, with no `.` or `..` component.
fn safe_relative(rest: &str) -> Option<String> {
    let path = Path::new(rest);
    let plain = !rest.is_empty()
        && path
            .components()
            .all(|component| matches!(component, Component::Normal(_)));
    plain.then(|| rest.to_owned())
}

/// Plain files under a directory.
pub struct LocalBlobs {
    root: PathBuf,
}

impl LocalBlobs {
    /// The files of the local destination at `root`.
    pub fn new(root: &Path) -> Self {
        Self {
            root: std::path::absolute(root).unwrap_or_else(|_| root.to_path_buf()),
        }
    }

    fn path(&self, name: &str) -> Result<PathBuf, String> {
        safe_relative(name)
            .map(|relative| self.root.join(relative))
            .ok_or_else(|| "the object name is not a plain relative path".to_owned())
    }
}

impl Blobs for LocalBlobs {
    fn uri(&self, name: &str) -> String {
        format!("file://{}/{name}", self.root.display())
    }

    fn put(&self, name: &str, bytes: &[u8]) -> Result<(), String> {
        let path = self.path(name)?;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|error| format!("create failed: {error}"))?;
        }
        let temporary = path.with_extension("part");
        std::fs::write(&temporary, bytes).map_err(|error| format!("write failed: {error}"))?;
        std::fs::rename(&temporary, &path).map_err(|error| format!("write failed: {error}"))
    }

    fn read(&self, name: &str, max_bytes: usize) -> Result<Option<Vec<u8>>, String> {
        let path = self.path(name)?;
        let metadata = match std::fs::metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(format!("read failed: {error}")),
        };
        if !metadata.is_file() || metadata.len() > max_bytes as u64 {
            return Err("the object is not a file or is over the size limit".to_owned());
        }
        std::fs::read(&path)
            .map(Some)
            .map_err(|error| format!("read failed: {error}"))
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, String> {
        let base = self.path(prefix.trim_end_matches('/'))?;
        let mut found = Vec::new();
        let mut folders = vec![base];
        while let Some(folder) = folders.pop() {
            let entries = match std::fs::read_dir(&folder) {
                Ok(entries) => entries,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(format!("list failed: {error}")),
            };
            for entry in entries {
                let path = entry
                    .map_err(|error| format!("list failed: {error}"))?
                    .path();
                if path.is_dir() {
                    folders.push(path);
                } else if let Ok(relative) = path.strip_prefix(&self.root) {
                    found.push(relative.to_string_lossy().replace('\\', "/"));
                }
            }
        }
        found.sort();
        Ok(found)
    }

    fn name_of(&self, uri: &str) -> Option<String> {
        let rest = uri.strip_prefix(&format!("file://{}/", self.root.display()))?;
        safe_relative(rest)
    }
}

/// Objects of a bucket.
pub struct GcsBlobs {
    bucket: String,
    client: Mutex<GoogleStorageClient>,
}

impl GcsBlobs {
    pub fn new(bucket: &str, client: GoogleStorageClient) -> Self {
        Self {
            bucket: bucket.to_owned(),
            client: Mutex::new(client),
        }
    }

    fn client(&self) -> MutexGuard<'_, GoogleStorageClient> {
        self.client.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Blobs for GcsBlobs {
    fn uri(&self, name: &str) -> String {
        format!("gs://{}/{name}", self.bucket)
    }

    fn put(&self, name: &str, bytes: &[u8]) -> Result<(), String> {
        let written = self
            .client()
            .put(&self.bucket, name, bytes.to_vec(), TIMEOUT);
        if written.is_ok() {
            return Ok(());
        }
        // A create-only write that finds the object there is a retry of an earlier write of the same
        // content: the name is derived from it.
        let listed = self
            .client()
            .list_sized_objects(&self.bucket, name, MAX_LISTED, TIMEOUT)
            .map_err(|error| format!("write failed: {error:?}"))?;
        listed
            .iter()
            .any(|object| object.path == name && object.bytes == bytes.len() as u64)
            .then_some(())
            .ok_or_else(|| "write failed".to_owned())
    }

    fn read(&self, name: &str, max_bytes: usize) -> Result<Option<Vec<u8>>, String> {
        let listed = self
            .client()
            .list_sized_objects(&self.bucket, name, MAX_LISTED, TIMEOUT)
            .map_err(|error| format!("list failed: {error:?}"))?;
        let Some(object) = listed.iter().find(|object| object.path == name) else {
            return Ok(None);
        };
        self.client()
            .read_generation(&self.bucket, name, object.generation, max_bytes, TIMEOUT)
            .map_err(|error| format!("read failed: {error:?}"))
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, String> {
        let mut names: Vec<String> = self
            .client()
            .list_sized_objects(&self.bucket, prefix, MAX_LISTED, TIMEOUT)
            .map_err(|error| format!("list failed: {error:?}"))?
            .into_iter()
            .map(|object| object.path)
            .collect();
        names.sort();
        Ok(names)
    }

    fn name_of(&self, uri: &str) -> Option<String> {
        let rest = uri.strip_prefix(&format!("gs://{}/", self.bucket))?;
        safe_relative(rest)
    }
}
