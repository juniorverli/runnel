//! Local group commit for paid answers and their billed usage.
//!
//! Workers wait for a durable checkpoint before releasing an answer to the executor. Each
//! checkpoint is one file. Its directory entries, one hard link per logical record, serve as
//! a disk-backed index. A durable pending link allows a retry to find or finish indexing a
//! checkpoint interrupted during publication.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::{Condvar, Mutex, PoisonError, mpsc};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::spend::Spend;

const PENDING: &str = ".pending";
const STAGED: &str = ".staged";
const INDEX: &str = "index";
const LOCK: &str = ".lock";
const GROUP_DELAY: Duration = Duration::from_millis(1);
const MAX_INDEX_BYTES: usize = 16 * 1024 * 1024;

type Records = Vec<(String, Vec<u8>)>;
type WriteResult = Result<(), String>;

struct Payment {
    results: Records,
    spend: Option<(String, Spend)>,
}

struct Request {
    payment: Payment,
    done: mpsc::Sender<WriteResult>,
}

#[derive(Default)]
struct Queue {
    requests: Vec<Request>,
    writing: bool,
}

pub(crate) struct LocalPaid {
    root: PathBuf,
    queue: Mutex<Queue>,
    ready: Condvar,
}

impl LocalPaid {
    pub(crate) fn new(root: PathBuf) -> Self {
        Self {
            root,
            queue: Mutex::default(),
            ready: Condvar::new(),
        }
    }

    pub(crate) fn put(
        &self,
        results: Records,
        spend: Option<(String, Spend)>,
        concurrent: bool,
    ) -> WriteResult {
        let (done, outcome) = mpsc::channel();
        let mut queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
        queue.requests.push(Request {
            payment: Payment { results, spend },
            done,
        });
        loop {
            if let Ok(result) = outcome.try_recv() {
                return result;
            }
            if queue.writing {
                queue = self
                    .ready
                    .wait(queue)
                    .unwrap_or_else(PoisonError::into_inner);
                continue;
            }
            queue.writing = true;
            drop(queue);
            if concurrent {
                std::thread::sleep(GROUP_DELAY);
            }
            let group = {
                let mut queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
                std::mem::take(&mut queue.requests)
            };
            let (requests, replies): (Vec<_>, Vec<_>) = group
                .into_iter()
                .map(|request| (request.payment, request.done))
                .unzip();
            let written = self.checkpoint(requests).map_err(|error| error.to_string());
            queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
            for reply in replies {
                let _ = reply.send(written.clone());
            }
            queue.writing = false;
            self.ready.notify_all();
        }
    }

    fn checkpoint(&self, requests: Vec<Payment>) -> io::Result<()> {
        if !self.root.is_dir() {
            create_dir(&self.root)?;
        }
        // The lock is shared with other processes using this cache namespace.
        let _lock = self.write_lock()?;
        self.recover()?;
        let mut records = BTreeMap::new();
        let mut spending = BTreeMap::<String, Spend>::new();
        for Payment { results, spend } in requests {
            for (path, bytes) in results {
                records.entry(path).or_insert(bytes);
            }
            if let Some((path, spend)) = spend {
                spending.entry(path).or_default().add(spend);
            }
        }
        let id = Uuid::new_v4();
        for (path, spend) in spending {
            records.insert(format!("{path}-{id}.json"), serde_json::to_vec(&spend)?);
        }
        // Retain the first durable answer for each result key.
        let mut fresh = Vec::with_capacity(records.len());
        for (path, bytes) in records {
            if !self.index_path(&path)?.try_exists()? {
                fresh.push((path, bytes));
            }
        }
        if fresh.is_empty() {
            return Ok(());
        }
        for (path, _) in &fresh {
            let index = self.index_path(path)?;
            create_parents(index.parent().expect("an index entry has a parent"))?;
        }
        let staged = self.root.join(STAGED);
        remove(&staged)?;
        write_pack(&staged, &fresh)?;
        fs::rename(&staged, self.root.join(PENDING))?;
        sync_dir(&self.root)?;
        self.publish(fresh.iter().map(|(path, _)| path.as_str()))
    }

    fn recover(&self) -> io::Result<()> {
        if let Some(pack) = Pack::open(&self.root.join(PENDING))? {
            // The previous process may have stopped immediately after renaming the file.
            sync_dir(&self.root)?;
            self.publish(pack.entries.iter().map(|entry| entry.path.as_str()))?;
        }
        Ok(())
    }

    fn publish<'a>(&self, paths: impl Iterator<Item = &'a str>) -> io::Result<()> {
        let pending = self.root.join(PENDING);
        let mut dirs = BTreeSet::new();
        for path in paths {
            let index = self.index_path(path)?;
            match fs::hard_link(&pending, &index) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
            dirs.insert(
                index
                    .parent()
                    .expect("an index entry has a parent")
                    .to_owned(),
            );
        }
        for dir in dirs {
            sync_dir(&dir)?;
        }
        // The index is now durable. An unlink lost in a crash will replay the same links.
        remove(&pending)?;
        Ok(())
    }

    pub(crate) fn read(&self, path: &str) -> io::Result<Option<Vec<u8>>> {
        let index = self.index_path(path)?;
        if let Some(pack) = Pack::open(&index)? {
            return pack.read_indexed(path).map(Some);
        }
        if let Some(pack) = Pack::open(&self.root.join(PENDING))?
            && let Some(bytes) = pack.read(path)?
        {
            return Ok(Some(bytes));
        }
        // The writer could have installed the index and removed the pending link between opens.
        Pack::open(&index)?
            .map(|pack| pack.read_indexed(path))
            .transpose()
    }

    pub(crate) fn visit(
        &self,
        prefix: &str,
        mut visit: impl FnMut(String) -> io::Result<()>,
    ) -> io::Result<()> {
        let Some(_lock) = self.read_lock()? else {
            return Ok(());
        };
        let index = self.index_path(prefix)?;
        let dir = if prefix.ends_with('/') {
            &index
        } else {
            index.parent().expect("an index entry has a parent")
        };
        self.visit_dir(dir, &mut |path| {
            if path.starts_with(prefix) {
                visit(path)?;
            }
            Ok(())
        })?;
        if let Some(pack) = Pack::open(&self.root.join(PENDING))? {
            for entry in pack.entries {
                if entry.path.starts_with(prefix) && !self.index_path(&entry.path)?.try_exists()? {
                    visit(entry.path)?;
                }
            }
        }
        Ok(())
    }

    fn visit_dir(
        &self,
        dir: &Path,
        visit: &mut impl FnMut(String) -> io::Result<()>,
    ) -> io::Result<()> {
        let entries = match fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        for entry in entries {
            let entry = entry?;
            let path = entry.path();
            if entry.file_type()?.is_dir() {
                self.visit_dir(&path, visit)?;
            } else {
                let name = path
                    .strip_prefix(self.root.join(INDEX))
                    .map_err(io::Error::other)?;
                visit(
                    name.to_str()
                        .ok_or_else(|| invalid("invalid record path"))?
                        .to_owned(),
                )?;
            }
        }
        Ok(())
    }

    pub(crate) fn list(&self, prefix: &str, limit: usize) -> io::Result<Vec<String>> {
        let mut found = Vec::new();
        self.visit(prefix, |path| {
            if found.len() == limit {
                return Err(io::Error::other("too many paid records to list"));
            }
            found.push(path);
            Ok(())
        })?;
        found.sort();
        Ok(found)
    }

    pub(crate) fn delete(&self, path: &str) -> io::Result<bool> {
        if !self.root.is_dir() {
            return Ok(false);
        }
        let _lock = self.write_lock()?;
        self.recover()?;
        // Persist removal of the pending link before deleting an index entry, so a crash cannot
        // restore a pending checkpoint that would resurrect a pruned result.
        sync_dir(&self.root)?;
        let index = self.index_path(path)?;
        let removed = remove(&index)?;
        if removed {
            sync_dir(index.parent().expect("an index entry has a parent"))?;
        }
        Ok(removed)
    }

    fn index_path(&self, logical: &str) -> io::Result<PathBuf> {
        let path = Path::new(logical);
        if logical.is_empty() || !path.components().all(|c| matches!(c, Component::Normal(_))) {
            return Err(invalid("invalid paid record path"));
        }
        Ok(self.root.join(INDEX).join(path))
    }

    fn read_lock(&self) -> io::Result<Option<File>> {
        let Some(file) = open(&self.root.join(LOCK))? else {
            return Ok(None);
        };
        file.lock_shared()?;
        Ok(Some(file))
    }

    fn write_lock(&self) -> io::Result<File> {
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.root.join(LOCK))?;
        file.lock()?;
        Ok(file)
    }
}

#[derive(Deserialize, Serialize)]
struct Entry {
    path: String,
    offset: u64,
    len: usize,
}

struct Pack {
    file: File,
    data_offset: u64,
    entries: Vec<Entry>,
}

impl Pack {
    fn open(path: &Path) -> io::Result<Option<Self>> {
        let Some(mut file) = open(path)? else {
            return Ok(None);
        };
        let mut len = [0; 4];
        file.read_exact(&mut len)?;
        let len = u32::from_le_bytes(len) as usize;
        if len > MAX_INDEX_BYTES {
            return Err(invalid("paid checkpoint index is too large"));
        }
        let mut header = vec![0; len];
        file.read_exact(&mut header)?;
        Ok(Some(Self {
            file,
            data_offset: 4 + len as u64,
            entries: serde_json::from_slice(&header)?,
        }))
    }

    fn read(mut self, path: &str) -> io::Result<Option<Vec<u8>>> {
        let Some(entry) = self.entries.iter().find(|entry| entry.path == path) else {
            return Ok(None);
        };
        let offset = self
            .data_offset
            .checked_add(entry.offset)
            .ok_or_else(|| invalid("invalid paid record offset"))?;
        if entry.len > runnel_enrich::MAX_CACHED_RESULT_BYTES {
            return Err(invalid("paid record is too large"));
        }
        self.file.seek(SeekFrom::Start(offset))?;
        let mut bytes = vec![0; entry.len];
        self.file.read_exact(&mut bytes)?;
        Ok(Some(bytes))
    }

    fn read_indexed(self, path: &str) -> io::Result<Vec<u8>> {
        self.read(path)?
            .ok_or_else(|| invalid("paid record missing from checkpoint index"))
    }
}

fn write_pack(path: &Path, records: &Records) -> io::Result<()> {
    let mut offset = 0;
    let entries: Vec<_> = records
        .iter()
        .map(|(path, bytes)| {
            let len = bytes.len();
            let entry = Entry {
                path: path.clone(),
                offset,
                len,
            };
            offset += len as u64;
            entry
        })
        .collect();
    let header = serde_json::to_vec(&entries)?;
    if header.len() > MAX_INDEX_BYTES {
        return Err(invalid("paid checkpoint index is too large"));
    }
    let mut file = BufWriter::new(OpenOptions::new().create_new(true).write(true).open(path)?);
    file.write_all(&(header.len() as u32).to_le_bytes())?;
    file.write_all(&header)?;
    for (_, bytes) in records {
        file.write_all(bytes)?;
    }
    file.flush()?;
    file.get_ref().sync_all()
}

fn create_parents(dir: &Path) -> io::Result<()> {
    if !dir.is_dir() {
        if let Some(parent) = dir.parent() {
            create_parents(parent)?;
        }
        create_dir(dir)?;
    }
    Ok(())
}

fn create_dir(path: &Path) -> io::Result<()> {
    match fs::create_dir(path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists && path.is_dir() => {}
        Err(error) => return Err(error),
    }
    sync_dir(
        path.parent()
            .expect("the paid store sits inside the local destination"),
    )
}

fn sync_dir(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}

fn open(path: &Path) -> io::Result<Option<File>> {
    match File::open(path) {
        Ok(file) => Ok(Some(file)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn remove(path: &Path) -> io::Result<bool> {
    match fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
#[path = "../tests/unit/local_paid/tests.rs"]
mod tests;
