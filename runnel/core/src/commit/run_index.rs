//! The run index: an exact map from a run ID to the archive segments that hold its terminal
//! outcomes, so a claim proves a fresh run ID with the pointer, the index root and one page instead
//! of walking the whole archive chain (`docs/architecture/run-index-note.md`).
//!
//! Every index object is immutable and content-addressed under `connections/<id>/run-index/`:
//!
//! - the root, `root-<covers>-<sha256>.json`, which the pointer's `run_index` references by path,
//!   generation, size, SHA-256 and `covers_through_sequence` (the newest archive segment covered).
//!   It names that newest segment exactly, lists the `P` pages (a power of two, from
//!   [`RUN_INDEX_MIN_PAGES`]) and the segment directory;
//! - page `k`, `page-<P>-<k>-<sha256>.json`, holding, sorted by digest, every run ID whose
//!   [`run_index_digest`] starts with the `log2(P)` bits `k`, each with the ascending sequences of
//!   every segment that holds an outcome of that ID;
//! - the segment directory, `segments-<chunk>-<sha256>.json`, the exact reference of every covered
//!   segment, [`RUN_INDEX_DIRECTORY_SEGMENTS`] per chunk, so a listed segment is read without
//!   walking the chain to it.
//!
//! The pointer stays the only authority. The index only says which segments can hold an outcome of
//! an ID: a present ID is still proved by its exact terminal reference inside a listed segment, so
//! a truncated-digest collision costs reads, never a wrong answer. An index that is missing,
//! corrupt, inconsistent, or stale (`covers_through_sequence` short of the pointer's head) is not
//! used: the reader falls back to the full walk, never to "absent".
use super::{
    ArchiveRef, CommitControlPort, CommitError, CommitPointer, MAX_ARCHIVE_SEGMENT_BYTES,
    MAX_POINTER_BYTES, ObjectRef, archive_segment_path, read_verified_record, valid_digest,
    valid_segment,
};
use serde::{Deserialize, Serialize};

mod auto;
mod collect;
mod encode;
mod repair;
mod writer;
pub(super) use auto::observe_lease_ttl;
pub use auto::set_run_index_warning_sink;
#[cfg(test)]
pub(crate) use auto::{WARNINGS, longest_lease_ttl, with_clock};
pub use collect::{
    CollectOptions, CollectReport, RUN_INDEX_CLAIM_DEADLINE, RUN_INDEX_DEFAULT_COLLECT_AGE,
    collect_run_index, run_index_min_collect_age,
};
pub(super) use encode::{IndexAdditions, encode_run_index};
pub use repair::{RunIndexReport, RunIndexStatus, index_run_history, remove_run_index};
pub(super) use writer::{extend_for_archive, placeholder_index};

/// Pointer schema version once `run_index` may be set. Binaries that predate the index accept only
/// versions up to [`POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE`](super::POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE),
/// so they refuse an indexed pointer instead of dropping its index on their next write.
pub const POINTER_SCHEMA_VERSION_RUN_INDEX: u32 = 9;
pub const RUN_INDEX_SCHEMA_VERSION: u32 = 1;
/// Bytes of the run-ID SHA-256 an index keeps.
pub const RUN_INDEX_DIGEST_BYTES: usize = 16;
pub const RUN_INDEX_MIN_PAGES: usize = 16;
pub const RUN_INDEX_MAX_PAGES: usize = 1024;
/// The writer picks the fewest pages (a power of two, at least [`RUN_INDEX_MIN_PAGES`]) that
/// keep the average page at or under this many run IDs.
pub const RUN_INDEX_PAGE_ENTRIES_TARGET: usize = 4096;
/// Segment references per directory chunk.
pub const RUN_INDEX_DIRECTORY_SEGMENTS: u64 = 256;
/// Every index object is read through the same capped control read as the pointer.
pub const MAX_RUN_INDEX_OBJECT_BYTES: usize = MAX_POINTER_BYTES;

/// The pointer's exact reference to the index root.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunIndexRef {
    pub path: String,
    pub generation: u64,
    pub sha256: String,
    pub bytes: u64,
    /// The newest archive segment the index covers; current when it equals the head's sequence.
    pub covers_through_sequence: u64,
}

/// Exact reference to one page.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunIndexPageRef {
    pub path: String,
    pub generation: u64,
    pub sha256: String,
    pub bytes: u64,
    /// Run IDs the page holds.
    pub entries: u64,
}

/// Exact reference to one segment directory chunk.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunIndexDirectoryRef {
    pub path: String,
    pub generation: u64,
    pub sha256: String,
    pub bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunIndexRoot {
    pub schema_version: u32,
    pub connection_id: String,
    pub covers_through_sequence: u64,
    /// The newest covered segment: the pointer's `archive_head` while the index is current.
    pub head: ArchiveRef,
    /// Page `k` at position `k`.
    pub pages: Vec<RunIndexPageRef>,
    /// Chunk `c` at position `c`, covering sequences `c * 256 + 1` onward.
    pub segment_directory: Vec<RunIndexDirectoryRef>,
    /// The root this one extended, when the writer extended one. Readers never follow it: it only
    /// lets the writer find the generation two back, whose objects it collects
    /// (`run_index/auto.rs`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous: Option<RunIndexRef>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunIndexPage {
    pub schema_version: u32,
    pub connection_id: String,
    pub page_count: u64,
    pub page: u64,
    /// Strictly ascending by digest.
    pub entries: Vec<RunIndexEntry>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunIndexEntry {
    /// Lowercase hex of the truncated run-ID digest.
    pub digest: String,
    /// Strictly ascending sequences of the segments holding an outcome of a run ID with this digest.
    pub sequences: Vec<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunIndexDirectory {
    pub schema_version: u32,
    pub connection_id: String,
    pub chunk: u64,
    /// The exact references of consecutive segments, oldest first.
    pub segments: Vec<ArchiveRef>,
}

/// The prefix every index object of a connection has.
pub(crate) fn run_index_prefix(connection_id: &str) -> String {
    format!("connections/{connection_id}/run-index/")
}

pub fn run_index_root_path(connection_id: &str, covers_through: u64, sha256: &str) -> String {
    format!(
        "{}root-{covers_through}-{sha256}.json",
        run_index_prefix(connection_id)
    )
}

pub fn run_index_page_path(
    connection_id: &str,
    page_count: u64,
    page: u64,
    sha256: &str,
) -> String {
    format!(
        "{}page-{page_count}-{page}-{sha256}.json",
        run_index_prefix(connection_id)
    )
}

pub fn run_index_directory_path(connection_id: &str, chunk: u64, sha256: &str) -> String {
    format!(
        "{}segments-{chunk}-{sha256}.json",
        run_index_prefix(connection_id)
    )
}

#[cfg(test)]
thread_local! {
    static DIGEST_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(RUN_INDEX_DIGEST_BYTES) };
}

/// Run `body` with the index digest truncated to `bytes` on this thread, so a test can force
/// collisions. Writer and reader both use the narrower digest inside `body`.
#[cfg(test)]
pub(crate) fn with_digest_bytes<T>(bytes: usize, body: impl FnOnce() -> T) -> T {
    assert!((1..=RUN_INDEX_DIGEST_BYTES).contains(&bytes));
    let before = DIGEST_BYTES.with(|cell| cell.replace(bytes));
    let result = body();
    DIGEST_BYTES.with(|cell| cell.set(before));
    result
}

fn digest_bytes() -> usize {
    #[cfg(test)]
    {
        DIGEST_BYTES.with(std::cell::Cell::get)
    }
    #[cfg(not(test))]
    {
        RUN_INDEX_DIGEST_BYTES
    }
}

/// Lowercase hex of the first [`RUN_INDEX_DIGEST_BYTES`] of the SHA-256 of `<connection>/<run>`.
/// Neither ID may contain `/`, so the input names one pair only.
pub fn run_index_digest(connection_id: &str, run_id: &str) -> String {
    let mut digest = crate::digest::sha256_hex(format!("{connection_id}/{run_id}"));
    digest.truncate(2 * digest_bytes());
    digest
}

fn valid_index_digest(digest: &str) -> bool {
    digest.len() == 2 * digest_bytes()
        && digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// The page of `digest` among `page_count` pages: its first `log2(page_count)` bits.
pub(super) fn page_of(digest: &str, page_count: usize) -> usize {
    let bits = page_count.trailing_zeros();
    let mut head = [b'0'; 8];
    for (slot, byte) in head.iter_mut().zip(digest.bytes()) {
        *slot = byte;
    }
    let value = std::str::from_utf8(&head)
        .ok()
        .and_then(|text| u32::from_str_radix(text, 16).ok())
        .unwrap_or(0);
    if bits == 0 {
        0
    } else {
        (value >> (32 - bits)) as usize
    }
}

/// The run ID a terminal reference of this connection names, when it has the shape of one
/// (`<prefix>/<connection>/<run>/<attempt>.json`). An index lists every such reference, whatever
/// its prefix, so it is a superset of what any run lookup can match.
pub(super) fn indexed_run_id<'a>(reference: &'a ObjectRef, connection_id: &str) -> Option<&'a str> {
    let parts: Vec<_> = reference.path.split('/').collect();
    (parts.len() == 4 && parts[1] == connection_id).then_some(parts[2])
}

fn valid_page_count(count: usize) -> bool {
    count.is_power_of_two() && (RUN_INDEX_MIN_PAGES..=RUN_INDEX_MAX_PAGES).contains(&count)
}

pub(super) fn directory_chunks(covers_through: u64) -> u64 {
    covers_through.div_ceil(RUN_INDEX_DIRECTORY_SEGMENTS)
}

fn valid_archive_ref(connection_id: &str, reference: &ArchiveRef) -> bool {
    reference.sequence > 0
        && reference.generation > 0
        && valid_digest(&reference.sha256)
        && reference.bytes <= MAX_ARCHIVE_SEGMENT_BYTES as u64
        && reference.path
            == archive_segment_path(connection_id, reference.sequence, &reference.sha256)
}

fn object_ref(path: &str, generation: u64, sha256: &str, bytes: u64) -> Option<ObjectRef> {
    (generation > 0 && valid_digest(sha256) && bytes <= MAX_RUN_INDEX_OBJECT_BYTES as u64).then(
        || ObjectRef {
            path: path.to_owned(),
            generation,
            sha256: sha256.to_owned(),
            bytes,
            records: 0,
        },
    )
}

fn read_object<S: CommitControlPort + ?Sized, T: serde::de::DeserializeOwned>(
    store: &mut S,
    reference: Option<ObjectRef>,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<T, CommitError> {
    let reference = reference.ok_or(CommitError::InvalidPointer)?;
    let bytes = history.complete(read_verified_record(
        store,
        &reference,
        history.timeout(timeout)?,
    ))?;
    serde_json::from_slice(&bytes).map_err(|_| CommitError::InvalidPointer)
}

/// Read the root the pointer references and check it against that reference and itself.
pub(super) fn read_root<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    reference: &RunIndexRef,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<RunIndexRoot, CommitError> {
    let covers = reference.covers_through_sequence;
    if !valid_segment(connection_id)
        || covers == 0
        || reference.path != run_index_root_path(connection_id, covers, &reference.sha256)
    {
        return Err(CommitError::InvalidPointer);
    }
    let root: RunIndexRoot = read_object(
        store,
        object_ref(
            &reference.path,
            reference.generation,
            &reference.sha256,
            reference.bytes,
        ),
        timeout,
        history,
    )?;
    let page_count = root.pages.len() as u64;
    let consistent = root.schema_version == RUN_INDEX_SCHEMA_VERSION
        && root.connection_id == connection_id
        && root.covers_through_sequence == covers
        && root.head.sequence == covers
        && valid_archive_ref(connection_id, &root.head)
        && valid_page_count(root.pages.len())
        && root.previous.as_ref().is_none_or(|previous| {
            previous.covers_through_sequence > 0
                && previous.generation > 0
                && valid_digest(&previous.sha256)
                && previous.covers_through_sequence < covers
                && previous.path
                    == run_index_root_path(
                        connection_id,
                        previous.covers_through_sequence,
                        &previous.sha256,
                    )
        })
        && root.pages.iter().enumerate().all(|(page, item)| {
            item.path == run_index_page_path(connection_id, page_count, page as u64, &item.sha256)
        })
        && root.segment_directory.len() as u64 == directory_chunks(covers)
        && root
            .segment_directory
            .iter()
            .enumerate()
            .all(|(chunk, item)| {
                item.path == run_index_directory_path(connection_id, chunk as u64, &item.sha256)
            });
    if !consistent {
        return Err(CommitError::InvalidPointer);
    }
    Ok(root)
}

/// Read page `page` of `root` and check every entry: sorted, on this page, sequences covered.
pub(super) fn read_page<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    root: &RunIndexRoot,
    page: usize,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<RunIndexPage, CommitError> {
    let item = root.pages.get(page).ok_or(CommitError::InvalidPointer)?;
    let content: RunIndexPage = read_object(
        store,
        object_ref(&item.path, item.generation, &item.sha256, item.bytes),
        timeout,
        history,
    )?;
    let page_count = root.pages.len();
    let consistent = content.schema_version == RUN_INDEX_SCHEMA_VERSION
        && content.connection_id == connection_id
        && content.page_count == page_count as u64
        && content.page == page as u64
        && content.entries.len() as u64 == item.entries
        && content
            .entries
            .windows(2)
            .all(|pair| pair[0].digest < pair[1].digest)
        && content.entries.iter().all(|entry| {
            valid_index_digest(&entry.digest)
                && page_of(&entry.digest, page_count) == page
                && !entry.sequences.is_empty()
                && entry.sequences.windows(2).all(|pair| pair[0] < pair[1])
                && entry.sequences[0] > 0
                && entry.sequences[entry.sequences.len() - 1] <= root.covers_through_sequence
        });
    if !consistent {
        return Err(CommitError::InvalidPointer);
    }
    Ok(content)
}

/// Read directory chunk `chunk` of `root`: consecutive exact segment references, the last chunk
/// ending at the root's head.
pub(super) fn read_directory<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    root: &RunIndexRoot,
    chunk: u64,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<RunIndexDirectory, CommitError> {
    let item = usize::try_from(chunk)
        .ok()
        .and_then(|chunk| root.segment_directory.get(chunk))
        .ok_or(CommitError::InvalidPointer)?;
    let content: RunIndexDirectory = read_object(
        store,
        object_ref(&item.path, item.generation, &item.sha256, item.bytes),
        timeout,
        history,
    )?;
    let first = chunk * RUN_INDEX_DIRECTORY_SEGMENTS + 1;
    let expected = (root.covers_through_sequence + 1 - first).min(RUN_INDEX_DIRECTORY_SEGMENTS);
    let last_chunk = chunk + 1 == directory_chunks(root.covers_through_sequence);
    let consistent = content.schema_version == RUN_INDEX_SCHEMA_VERSION
        && content.connection_id == connection_id
        && content.chunk == chunk
        && content.segments.len() as u64 == expected
        && content
            .segments
            .iter()
            .enumerate()
            .all(|(offset, segment)| {
                segment.sequence == first + offset as u64
                    && valid_archive_ref(connection_id, segment)
            })
        && (!last_chunk || content.segments.last() == Some(&root.head));
    if !consistent {
        return Err(CommitError::InvalidPointer);
    }
    Ok(content)
}

/// What a current index says about one run ID.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Listed {
    /// No archived outcome of the ID exists: the index covers the whole chain and lists no segment.
    Absent,
    /// The only segments that can hold an outcome of the ID, newest first. Their exact terminal
    /// references still decide.
    Segments(Vec<ArchiveRef>),
}

/// Whether a history read must stop rather than fall back: its deadline passed or it was cancelled.
pub(super) fn stops(error: &CommitError) -> bool {
    matches!(
        error,
        CommitError::HistoryRead(super::HistoryReadDiagnostic {
            failure: super::HistoryReadFailure::DeadlineExceeded
                | super::HistoryReadFailure::Cancelled,
            ..
        })
    )
}

/// The archive segments that can hold an outcome of `run_id`, from the pointer's run index.
/// `None` sends the caller to the full walk: no index, a stale one, or any read or check of it
/// that failed. Only a passed deadline or a cancellation is an error.
pub(super) fn listed_segments<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    run_id: &str,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<Option<Listed>, CommitError> {
    let (Some(index), Some(head)) = (&pointer.run_index, &pointer.archive_head) else {
        return Ok(None);
    };
    if index.covers_through_sequence != head.sequence {
        return Ok(None);
    }
    let listed = lookup(store, connection_id, index, head, run_id, timeout, history);
    history.check()?;
    match listed {
        Ok(listed) => Ok(Some(listed)),
        Err(error) if stops(&error) => Err(error),
        Err(_) => Ok(None),
    }
}

#[allow(clippy::too_many_arguments)]
fn lookup<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    index: &RunIndexRef,
    head: &ArchiveRef,
    run_id: &str,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<Listed, CommitError> {
    let root = read_root(store, connection_id, index, timeout, history)?;
    if root.head != *head {
        return Err(CommitError::InvalidPointer);
    }
    let digest = run_index_digest(connection_id, run_id);
    let page = read_page(
        store,
        connection_id,
        &root,
        page_of(&digest, root.pages.len()),
        timeout,
        history,
    )?;
    let Ok(position) = page
        .entries
        .binary_search_by(|entry| entry.digest.as_str().cmp(&digest))
    else {
        return Ok(Listed::Absent);
    };
    let mut segments = Vec::new();
    let mut directory: Option<RunIndexDirectory> = None;
    for &sequence in page.entries[position].sequences.iter().rev() {
        if sequence == head.sequence {
            segments.push(head.clone());
            continue;
        }
        let chunk = (sequence - 1) / RUN_INDEX_DIRECTORY_SEGMENTS;
        if directory.as_ref().is_none_or(|read| read.chunk != chunk) {
            directory = Some(read_directory(
                store,
                connection_id,
                &root,
                chunk,
                timeout,
                history,
            )?);
        }
        let read = directory.as_ref().ok_or(CommitError::InvalidPointer)?;
        let offset = (sequence - 1 - chunk * RUN_INDEX_DIRECTORY_SEGMENTS) as usize;
        segments.push(
            read.segments
                .get(offset)
                .cloned()
                .ok_or(CommitError::InvalidPointer)?,
        );
    }
    Ok(Listed::Segments(segments))
}

#[cfg(test)]
#[path = "../../tests/unit/commit/run_index/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "../../tests/unit/commit/run_index/writer_tests.rs"]
mod writer_tests;

#[cfg(test)]
#[path = "../../tests/unit/commit/run_index/auto_tests.rs"]
mod auto_tests;

#[cfg(test)]
#[path = "../../tests/unit/commit/run_index/collect_tests.rs"]
mod collect_tests;
