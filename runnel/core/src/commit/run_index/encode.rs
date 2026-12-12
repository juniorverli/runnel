//! Writing a run index: the pages, directory chunks and root covering an earlier index plus the
//! segments added since, or covering a whole chain from nothing. Every object is created
//! create-if-absent at its content-addressed path; an identical object left by a crashed or
//! ambiguous earlier attempt is adopted. Nothing written here is reachable until the caller's
//! pointer CAS stores the returned reference.
use super::{
    ArchiveRef, CommitControlPort, CommitError, MAX_RUN_INDEX_OBJECT_BYTES, ObjectRef,
    RUN_INDEX_DIRECTORY_SEGMENTS, RUN_INDEX_MAX_PAGES, RUN_INDEX_MIN_PAGES,
    RUN_INDEX_PAGE_ENTRIES_TARGET, RUN_INDEX_SCHEMA_VERSION, RunIndexDirectory,
    RunIndexDirectoryRef, RunIndexEntry, RunIndexPage, RunIndexPageRef, RunIndexRef, RunIndexRoot,
    directory_chunks, indexed_run_id, page_of, read_directory, read_page, run_index_digest,
    run_index_directory_path, run_index_page_path, run_index_root_path,
};
use serde::Serialize;
use std::collections::BTreeMap;

/// What a batch adds to an index: the new segments, and per run-ID digest the sequences of the new
/// segments that hold an outcome of a run with that digest.
#[derive(Default)]
pub(in crate::commit) struct IndexAdditions {
    segments: Vec<ArchiveRef>,
    entries: BTreeMap<String, Vec<u64>>,
}

impl IndexAdditions {
    /// Index one new segment: its exact reference and the run IDs of its terminal outcomes.
    pub(in crate::commit) fn add_segment(
        &mut self,
        connection_id: &str,
        reference: ArchiveRef,
        outcomes: &[ObjectRef],
    ) {
        for outcome in outcomes {
            if let Some(run_id) = indexed_run_id(outcome, connection_id) {
                self.entries
                    .entry(run_index_digest(connection_id, run_id))
                    .or_default()
                    .push(reference.sequence);
            }
        }
        self.segments.push(reference);
    }
}

/// The fewest pages, a power of two within the limits, keeping the average page at the target.
fn page_count_for(entries: usize) -> usize {
    entries
        .div_ceil(RUN_INDEX_PAGE_ENTRIES_TARGET)
        .next_power_of_two()
        .clamp(RUN_INDEX_MIN_PAGES, RUN_INDEX_MAX_PAGES)
}

/// Merge `sequences` into a sorted, duplicate-free list.
fn merge(into: &mut Vec<u64>, sequences: &[u64]) {
    into.extend_from_slice(sequences);
    into.sort_unstable();
    into.dedup();
}

/// A stored object: its path, generation, digest and size.
struct Written {
    path: String,
    generation: u64,
    sha256: String,
    bytes: u64,
}

fn write_object<S: CommitControlPort + ?Sized, T: Serialize>(
    store: &mut S,
    value: &T,
    path_of: impl FnOnce(&str) -> String,
    timeout: std::time::Duration,
    history: &mut crate::commit::HistoryReadContext<'_>,
) -> Result<Written, CommitError> {
    let bytes = serde_json::to_vec(value).map_err(|_| CommitError::InvalidPointer)?;
    if bytes.len() > MAX_RUN_INDEX_OBJECT_BYTES {
        return Err(CommitError::ArchiveEntryTooLarge);
    }
    let sha256 = crate::digest::sha256_hex(&bytes);
    let path = path_of(&sha256);
    let generation = match history.complete(store.create_immutable(
        &path,
        bytes.clone(),
        history.timeout(timeout)?,
    )) {
        Ok(generation) => generation,
        Err(_) => match history.complete(store.read(&path, history.timeout(timeout)?))? {
            Some(existing) if existing.generation > 0 && existing.bytes == bytes => {
                existing.generation
            }
            _ => return history.complete(Err(CommitError::StoreFailure)),
        },
    };
    Ok(Written {
        path,
        generation,
        sha256,
        bytes: bytes.len() as u64,
    })
}

fn write_page<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    page_count: usize,
    page: usize,
    entries: BTreeMap<String, Vec<u64>>,
    timeout: std::time::Duration,
    history: &mut crate::commit::HistoryReadContext<'_>,
) -> Result<RunIndexPageRef, CommitError> {
    let content = RunIndexPage {
        schema_version: RUN_INDEX_SCHEMA_VERSION,
        connection_id: connection_id.to_owned(),
        page_count: page_count as u64,
        page: page as u64,
        entries: entries
            .into_iter()
            .map(|(digest, sequences)| RunIndexEntry { digest, sequences })
            .collect(),
    };
    let count = content.entries.len() as u64;
    let written = write_object(
        store,
        &content,
        |sha256| run_index_page_path(connection_id, page_count as u64, page as u64, sha256),
        timeout,
        history,
    )?;
    Ok(RunIndexPageRef {
        path: written.path,
        generation: written.generation,
        sha256: written.sha256,
        bytes: written.bytes,
        entries: count,
    })
}

/// Write the pages of the new index: the base's untouched pages are kept, touched ones are merged
/// and rewritten, and every page is rewritten when the run-ID count calls for more pages.
fn write_pages<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    base: Option<&RunIndexRoot>,
    additions: BTreeMap<String, Vec<u64>>,
    timeout: std::time::Duration,
    history: &mut crate::commit::HistoryReadContext<'_>,
) -> Result<Vec<RunIndexPageRef>, CommitError> {
    let old_count = base.map_or(RUN_INDEX_MIN_PAGES, |root| root.pages.len());
    let mut touched: BTreeMap<usize, BTreeMap<String, Vec<u64>>> = BTreeMap::new();
    for (digest, sequences) in additions {
        touched
            .entry(page_of(&digest, old_count))
            .or_default()
            .insert(digest, sequences);
    }
    let mut merged: BTreeMap<usize, BTreeMap<String, Vec<u64>>> = BTreeMap::new();
    for (page, added) in touched {
        let mut entries = read_entries(store, connection_id, base, page, timeout, history)?;
        for (digest, sequences) in added {
            merge(entries.entry(digest).or_default(), &sequences);
        }
        merged.insert(page, entries);
    }
    let total: usize = (0..old_count)
        .map(|page| match merged.get(&page) {
            Some(entries) => entries.len(),
            None => base.map_or(0, |root| root.pages[page].entries as usize),
        })
        .sum();
    let new_count = page_count_for(total).max(old_count);
    if new_count == old_count {
        let mut pages = Vec::with_capacity(new_count);
        for page in 0..new_count {
            pages.push(match merged.remove(&page) {
                Some(entries) => write_page(
                    store,
                    connection_id,
                    new_count,
                    page,
                    entries,
                    timeout,
                    history,
                )?,
                None => match base {
                    Some(root) => root.pages[page].clone(),
                    None => write_page(
                        store,
                        connection_id,
                        new_count,
                        page,
                        BTreeMap::new(),
                        timeout,
                        history,
                    )?,
                },
            });
        }
        return Ok(pages);
    }
    // More pages: every entry moves to the page its longer prefix names.
    let mut all = BTreeMap::new();
    for page in 0..old_count {
        let entries = match merged.remove(&page) {
            Some(entries) => entries,
            None => read_entries(store, connection_id, base, page, timeout, history)?,
        };
        all.extend(entries);
    }
    let mut split: Vec<BTreeMap<String, Vec<u64>>> = vec![BTreeMap::new(); new_count];
    for (digest, sequences) in all {
        split[page_of(&digest, new_count)].insert(digest, sequences);
    }
    split
        .into_iter()
        .enumerate()
        .map(|(page, entries)| {
            write_page(
                store,
                connection_id,
                new_count,
                page,
                entries,
                timeout,
                history,
            )
        })
        .collect()
}

/// The entries of the base's page `page`, or none without a base.
fn read_entries<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    base: Option<&RunIndexRoot>,
    page: usize,
    timeout: std::time::Duration,
    history: &mut crate::commit::HistoryReadContext<'_>,
) -> Result<BTreeMap<String, Vec<u64>>, CommitError> {
    let Some(root) = base else {
        return Ok(BTreeMap::new());
    };
    Ok(
        read_page(store, connection_id, root, page, timeout, history)?
            .entries
            .into_iter()
            .map(|entry| (entry.digest, entry.sequences))
            .collect(),
    )
}

/// Write the directory: the base's full chunks are kept, its partial last chunk is extended.
fn write_directory<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    base: Option<&RunIndexRoot>,
    segments: Vec<ArchiveRef>,
    timeout: std::time::Duration,
    history: &mut crate::commit::HistoryReadContext<'_>,
) -> Result<Vec<RunIndexDirectoryRef>, CommitError> {
    let covered = base.map_or(0, |root| root.covers_through_sequence);
    let full = covered / RUN_INDEX_DIRECTORY_SEGMENTS;
    let mut chunks: Vec<_> = base.map_or_else(Vec::new, |root| {
        root.segment_directory[..full as usize].to_vec()
    });
    let mut pending = match base {
        Some(root) if directory_chunks(covered) > full => {
            read_directory(store, connection_id, root, full, timeout, history)?.segments
        }
        _ => Vec::new(),
    };
    pending.extend(segments);
    for (offset, segments) in pending
        .chunks(RUN_INDEX_DIRECTORY_SEGMENTS as usize)
        .enumerate()
    {
        let chunk = full + offset as u64;
        let content = RunIndexDirectory {
            schema_version: RUN_INDEX_SCHEMA_VERSION,
            connection_id: connection_id.to_owned(),
            chunk,
            segments: segments.to_vec(),
        };
        let written = write_object(
            store,
            &content,
            |sha256| run_index_directory_path(connection_id, chunk, sha256),
            timeout,
            history,
        )?;
        chunks.push(RunIndexDirectoryRef {
            path: written.path,
            generation: written.generation,
            sha256: written.sha256,
            bytes: written.bytes,
        });
    }
    Ok(chunks)
}

/// Write an index covering `base` (an earlier root, already verified) and `additions`, whose
/// segments must continue the base's chain without a gap. `previous` is the reference to `base`
/// that the new root records. Returns the reference the pointer stores and the root it names.
///
/// # Errors
/// `InvalidPointer` for additions that do not continue the base or for a base object that fails
/// its checks, `ArchiveEntryTooLarge` for an object over the size cap, and store and history errors.
pub(in crate::commit) fn encode_run_index<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    base: Option<&RunIndexRoot>,
    previous: Option<RunIndexRef>,
    additions: IndexAdditions,
    timeout: std::time::Duration,
    history: &mut crate::commit::HistoryReadContext<'_>,
) -> Result<(RunIndexRef, RunIndexRoot), CommitError> {
    let IndexAdditions {
        mut segments,
        mut entries,
    } = additions;
    segments.sort_by_key(|segment| segment.sequence);
    let first = base.map_or(0, |root| root.covers_through_sequence) + 1;
    let continues = segments
        .iter()
        .enumerate()
        .all(|(offset, segment)| segment.sequence == first + offset as u64);
    let Some(head) = segments.last().cloned().filter(|_| continues) else {
        return Err(CommitError::InvalidPointer);
    };
    for sequences in entries.values_mut() {
        sequences.sort_unstable();
        sequences.dedup();
    }
    let pages = write_pages(store, connection_id, base, entries, timeout, history)?;
    let segment_directory =
        write_directory(store, connection_id, base, segments, timeout, history)?;
    let covers = head.sequence;
    let root = RunIndexRoot {
        schema_version: RUN_INDEX_SCHEMA_VERSION,
        connection_id: connection_id.to_owned(),
        covers_through_sequence: covers,
        head,
        pages,
        segment_directory,
        previous,
    };
    let written = write_object(
        store,
        &root,
        |sha256| run_index_root_path(connection_id, covers, sha256),
        timeout,
        history,
    )?;
    let reference = RunIndexRef {
        path: written.path,
        generation: written.generation,
        sha256: written.sha256,
        bytes: written.bytes,
        covers_through_sequence: covers,
    };
    Ok((reference, root))
}
