//! Compaction of closed days in the published raw area. Every Parquet file directly under a closed
//! `dt=` folder of a stream is merged, in name order, into one file
//! `dt=D/compacted-<sha256 prefix>.parquet`. Names are not parsed beyond the `.parquet` suffix: a
//! file named by another writer, or by a discriminator a future writer adds, is merged the same way.
//! A file of another extension, and a file of an open day, is left alone.
//!
//! Only the raw area changes. The commit pointer, the views, the staged objects and the publication
//! record stay as they are, so a reader through the pointer (`runnel-view`, Runnel Transform) sees the same
//! rows before and after, and the staging collector has nothing new to consider.
//!
//! Safety. The merged file is written create-only and read back: its bytes must hash as the merge
//! produced them, and its rows must be the sum of the sources' rows, or the sources are kept and
//! the output is removed. Only then are the sources deleted, each at the generation that was listed.
//! A control record per stream (`connections/<connection>/flat-parts-compaction/<stream>.json`) names
//! the compaction before its output is written, and each output after it is verified. A crash in
//! between leaves that record, and the next run finishes or undoes the compaction: a source the
//! record names is never merged a second time, because its rows are already in the output. A
//! compaction runs only while the view's list is unchanged; a replaced list retires every compacted
//! file the record names (see [`retire_outputs`]), so no old row survives a replacement.
use super::{
    DAY_KEY, FlatPartsState, FlatPartsTarget, FlatStream, MAX_LISTED_OBJECTS, PublishedObjectPort,
    raw_stream_prefix, read_state, valid_day,
};
use runnel_core::commit::{CasResult, CommitControlPort, CommitError, StagedListing};
use runnel_core::digest::sha256_hex;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Duration;

/// The schema version of a stream's compaction record.
const RECORD_SCHEMA_VERSION: u32 = 1;
/// Hex digits of the merged file's SHA-256 that name it.
const NAME_DIGITS: usize = 32;
/// The file-name prefix of a compacted file.
const OUTPUT_PREFIX: &str = "compacted-";
/// Attempts at one record update when another writer moves the record first.
const RECORD_ATTEMPTS: usize = 5;

/// Merges one day's Parquet files. The operator command implements it over `runnel-formats`; the
/// tests implement it over a stand-in.
pub trait DayMerge {
    /// One file holding the rows of `inputs`, in the order given, and the rows it holds.
    fn merge(&mut self, inputs: &[Vec<u8>]) -> Result<(Vec<u8>, u64), &'static str>;
    /// The rows a file declares.
    fn rows(&mut self, file: &[u8]) -> Result<u64, &'static str>;
}

/// A file this compaction wrote or merged, by its exact object.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stored {
    pub name: String,
    pub generation: u64,
    pub bytes: u64,
    pub sha256: String,
    pub rows: u64,
}

/// A compaction under way: its output is named before it is written, and its sources are deleted
/// only after the output is verified.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pending {
    /// The view's base when the compaction began. A replaced list moves the base.
    pub base: u64,
    /// The merged file. Its generation is zero until the write is recorded.
    pub output: Stored,
    pub sources: Vec<Stored>,
}

/// What a stream's compactions have made, in the control store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactionRecord {
    pub schema_version: u32,
    pub connection_id: String,
    pub stream: String,
    /// Compacted files holding rows of the stream's current list. A replaced list retires them.
    #[serde(default)]
    pub outputs: Vec<Stored>,
    /// The compaction in progress, if any.
    #[serde(default)]
    pub pending: Option<Pending>,
}

impl CompactionRecord {
    fn empty(connection_id: &str, stream: &str) -> Self {
        Self {
            schema_version: RECORD_SCHEMA_VERSION,
            connection_id: connection_id.to_owned(),
            stream: stream.to_owned(),
            outputs: Vec::new(),
            pending: None,
        }
    }
}

/// The control path of a stream's compaction record. Its own folder, so it never meets the
/// publication record of another stream.
pub fn record_path(connection_id: &str, dir: &str) -> String {
    format!("connections/{connection_id}/flat-parts-compaction/{dir}.json")
}

/// The name of a compacted file holding the rows of one closed day.
pub fn compacted_name(stream_prefix: &str, day: &str, sha256: &str) -> String {
    format!(
        "{stream_prefix}{DAY_KEY}={day}/{OUTPUT_PREFIX}{}.parquet",
        &sha256[..NAME_DIGITS]
    )
}

/// What one day's compaction did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DayCompaction {
    pub day: String,
    /// The compacted file's name.
    pub name: String,
    /// Files merged into it.
    pub merged: usize,
    pub rows: u64,
    /// Files deleted: the merged ones, or leftovers a crash had not yet deleted.
    pub deleted: usize,
}

/// Why a stream was not compacted (or not completely). The reason names a class, no value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompactionError {
    /// The stream's publication is not complete; publish first.
    PublicationPending,
    /// A day's files exceed the input budget.
    TooLarge,
    /// Another compaction of the stream holds the record.
    Busy,
    /// The merge refused the files.
    Merge(&'static str),
    /// The merged file did not verify. Nothing was deleted: the sources are kept.
    Verification(&'static str),
    /// The view's list was replaced while the day was compacted. Nothing was deleted: the sources
    /// are kept, and the next run compacts the new list.
    PublicationChanged,
    Store(CommitError),
}

impl From<CommitError> for CompactionError {
    fn from(error: CommitError) -> Self {
        Self::Store(error)
    }
}

/// Bounds of one compaction.
#[derive(Clone, Copy, Debug)]
pub struct CompactionLimits<'a> {
    /// Days strictly before this one (`YYYY-MM-DD`) are closed and may be compacted.
    pub closed_before: &'a str,
    /// The most bytes one day's files may hold together; a larger day is refused.
    pub max_day_bytes: u64,
    pub timeout: Duration,
}

/// Compact every closed day of one stream. A day with one Parquet file is already compact and is
/// skipped, so a re-run finds nothing to do. Days run in order; the first failure stops the stream
/// with what earlier days did already done.
pub fn compact_closed_days<C, D>(
    control: &mut C,
    data: &mut D,
    target: FlatPartsTarget<'_>,
    stream: &FlatStream,
    limits: CompactionLimits<'_>,
    merge: &mut dyn DayMerge,
) -> Result<Vec<DayCompaction>, CompactionError>
where
    C: CommitControlPort + ?Sized,
    D: PublishedObjectPort + ?Sized,
{
    let (state, _) = read_state(control, target.connection_id, stream, limits.timeout)?;
    if !state.complete() {
        return Err(CompactionError::PublicationPending);
    }
    finish_pending(control, data, target, stream, &state, limits.timeout)?;
    let stream_prefix = raw_stream_prefix(target.prefix, target.raw_path, &stream.dir);
    let listed = data.list_published(&stream_prefix, MAX_LISTED_OBJECTS, limits.timeout)?;
    let mut done = Vec::new();
    for (day, files) in closed_days(&stream_prefix, listed, limits.closed_before) {
        if files.len() < 2 {
            continue;
        }
        done.push(compact_day(
            control,
            data,
            target,
            stream,
            Day {
                stream_prefix: &stream_prefix,
                day: &day,
                files,
                base: state.base,
            },
            limits,
            merge,
        )?);
    }
    Ok(done)
}

/// The Parquet files of each closed day under `stream_prefix`, by day. The folder names the day;
/// the file name is checked for its `.parquet` suffix and nothing else.
fn closed_days(
    stream_prefix: &str,
    listed: Vec<StagedListing>,
    closed_before: &str,
) -> BTreeMap<String, Vec<StagedListing>> {
    let mut days: BTreeMap<String, Vec<StagedListing>> = BTreeMap::new();
    for object in listed {
        let Some(rest) = object.path.strip_prefix(stream_prefix) else {
            continue;
        };
        let Some((dir, file)) = rest.split_once('/') else {
            continue;
        };
        let Some(day) = dir
            .strip_prefix(DAY_KEY)
            .and_then(|day| day.strip_prefix('='))
            .filter(|day| valid_day(day) && *day < closed_before)
        else {
            continue;
        };
        if file.contains('/') || !file.ends_with(".parquet") || file == ".parquet" {
            continue;
        }
        days.entry(day.to_owned()).or_default().push(object);
    }
    days
}

/// One closed day's files, with the view base the compaction began at.
struct Day<'a> {
    stream_prefix: &'a str,
    day: &'a str,
    files: Vec<StagedListing>,
    base: u64,
}

fn compact_day<C, D>(
    control: &mut C,
    data: &mut D,
    target: FlatPartsTarget<'_>,
    stream: &FlatStream,
    day: Day<'_>,
    limits: CompactionLimits<'_>,
    merge: &mut dyn DayMerge,
) -> Result<DayCompaction, CompactionError>
where
    C: CommitControlPort + ?Sized,
    D: PublishedObjectPort + ?Sized,
{
    let Day {
        stream_prefix,
        day: day_key,
        mut files,
        base,
    } = day;
    // Name order: the merge is deterministic, so a re-run of the same files writes the same bytes.
    files.sort_by(|a, b| a.path.cmp(&b.path));
    let budget = usize::try_from(limits.max_day_bytes).unwrap_or(usize::MAX);
    let mut inputs = Vec::with_capacity(files.len());
    let mut total = 0_u64;
    for listed in &files {
        let bytes = data
            .read_published(&listed.path, listed.generation, budget, limits.timeout)?
            // Gone since the listing: nothing was written and nothing is deleted.
            .ok_or(CommitError::ConcurrentModification)?;
        total = total.saturating_add(bytes.len() as u64);
        if total > limits.max_day_bytes {
            return Err(CompactionError::TooLarge);
        }
        inputs.push(bytes);
    }
    let mut sources = Vec::with_capacity(files.len());
    let mut expected = 0_u64;
    for (listed, bytes) in files.iter().zip(&inputs) {
        let rows = merge.rows(bytes).map_err(CompactionError::Merge)?;
        expected = expected
            .checked_add(rows)
            .ok_or(CompactionError::Merge("merge_failed"))?;
        sources.push(Stored {
            name: listed.path.clone(),
            generation: listed.generation,
            bytes: bytes.len() as u64,
            sha256: sha256_hex(bytes),
            rows,
        });
    }
    let (merged, claimed) = merge.merge(&inputs).map_err(CompactionError::Merge)?;
    if claimed != expected {
        return Err(CompactionError::Verification("rows_mismatch"));
    }
    let sha256 = sha256_hex(&merged);
    let name = compacted_name(stream_prefix, day_key, &sha256);
    if files.iter().any(|listed| listed.path == name) {
        return Err(CompactionError::Verification("name_taken"));
    }
    let output = Stored {
        name: name.clone(),
        generation: 0,
        bytes: merged.len() as u64,
        sha256: sha256.clone(),
        rows: expected,
    };
    // The compaction is named before its output exists, so a crash leaves a record to finish or undo.
    let pending = Pending {
        base,
        output: output.clone(),
        sources: sources.clone(),
    };
    update_record(
        control,
        target.connection_id,
        stream,
        limits.timeout,
        |record| {
            if record.pending.is_some() {
                return Err(CompactionError::Busy);
            }
            record.pending = Some(pending.clone());
            Ok(())
        },
    )?;
    let generation = data.put_create_only(&name, merged.clone(), limits.timeout)?;
    let mut owned = false;
    update_record(
        control,
        target.connection_id,
        stream,
        limits.timeout,
        |record| {
            owned = record
                .pending
                .as_ref()
                .is_some_and(|current| current.output.name == name);
            if let Some(current) = record.pending.as_mut().filter(|_| owned) {
                current.output.generation = generation;
            }
            Ok::<(), CommitError>(())
        },
    )?;
    if !owned {
        // A replacement retired the pending compaction before its output was recorded.
        data.delete_published(&name, generation, limits.timeout)?;
        return Err(CompactionError::PublicationChanged);
    }
    let verdict = if !data.holds_exactly(&name, output.bytes, &sha256, limits.timeout)? {
        Err("output_not_stored")
    } else {
        match merge.rows(&merged) {
            Ok(rows) if rows == expected => Ok(()),
            Ok(_) => Err("rows_mismatch"),
            Err(code) => Err(code),
        }
    };
    if let Err(code) = verdict {
        abandon(
            control,
            data,
            target.connection_id,
            stream,
            &pending,
            limits.timeout,
        )?;
        return Err(CompactionError::Verification(code));
    }
    // The view must still be the list this compaction began on; a replacement retires the output.
    let (state, _) = read_state(control, target.connection_id, stream, limits.timeout)?;
    if state.base != base {
        abandon(
            control,
            data,
            target.connection_id,
            stream,
            &pending,
            limits.timeout,
        )?;
        return Err(CompactionError::PublicationChanged);
    }
    let mut deleted = 0;
    for source in &sources {
        if data.delete_published(&source.name, source.generation, limits.timeout)? {
            deleted += 1;
        }
    }
    settle(
        control,
        target.connection_id,
        stream,
        &pending,
        limits.timeout,
    )?;
    Ok(DayCompaction {
        day: day_key.to_owned(),
        name,
        merged: sources.len(),
        rows: expected,
        deleted,
    })
}

/// Finish or undo the compaction a crash left in the record. A compaction whose output holds its
/// sources and whose list is still the current one has its remaining sources deleted; any other is
/// undone, its output removed and its sources kept.
fn finish_pending<C, D>(
    control: &mut C,
    data: &mut D,
    target: FlatPartsTarget<'_>,
    stream: &FlatStream,
    state: &FlatPartsState,
    timeout: Duration,
) -> Result<(), CompactionError>
where
    C: CommitControlPort + ?Sized,
    D: PublishedObjectPort + ?Sized,
{
    let (record, _) = read_record(control, target.connection_id, stream, timeout)?;
    let Some(pending) = record.pending else {
        return Ok(());
    };
    let output = &pending.output;
    if state.base == pending.base
        && data.holds_exactly(&output.name, output.bytes, &output.sha256, timeout)?
    {
        for source in &pending.sources {
            data.delete_published(&source.name, source.generation, timeout)?;
        }
        return settle(control, target.connection_id, stream, &pending, timeout);
    }
    abandon(
        control,
        data,
        target.connection_id,
        stream,
        &pending,
        timeout,
    )
}

/// Undo a compaction: its output is removed (its sources are untouched) and the record forgets it.
fn abandon<C, D>(
    control: &mut C,
    data: &mut D,
    connection_id: &str,
    stream: &FlatStream,
    pending: &Pending,
    timeout: Duration,
) -> Result<(), CompactionError>
where
    C: CommitControlPort + ?Sized,
    D: PublishedObjectPort + ?Sized,
{
    if let Some(generation) = output_generation(data, &pending.output, timeout)? {
        data.delete_published(&pending.output.name, generation, timeout)?;
    }
    update_record(control, connection_id, stream, timeout, |record| {
        if record
            .pending
            .as_ref()
            .is_some_and(|current| current.output.name == pending.output.name)
        {
            record.pending = None;
        }
        Ok::<(), CommitError>(())
    })?;
    Ok(())
}

/// Record a finished compaction: its output is a compacted file of the list, and its sources are
/// no longer named by any file. A record the replacement already cleared stays cleared.
fn settle<C>(
    control: &mut C,
    connection_id: &str,
    stream: &FlatStream,
    pending: &Pending,
    timeout: Duration,
) -> Result<(), CompactionError>
where
    C: CommitControlPort + ?Sized,
{
    update_record(control, connection_id, stream, timeout, |record| {
        record.outputs.retain(|output| {
            !pending
                .sources
                .iter()
                .any(|source| source.name == output.name)
        });
        if record
            .pending
            .as_ref()
            .is_some_and(|current| current.output.name == pending.output.name)
        {
            record.pending = None;
            record.outputs.push(pending.output.clone());
        }
        Ok::<(), CommitError>(())
    })?;
    Ok(())
}

/// Delete what a replaced list leaves behind: every compacted file the record names, and the output
/// of a compaction still in progress. The replacement retires the sources of those files by their
/// own names, so this removes only compacted rows. Returns how many files were deleted.
pub(crate) fn retire_outputs<C, D>(
    control: &mut C,
    data: &mut D,
    connection_id: &str,
    stream: &FlatStream,
    timeout: Duration,
) -> Result<u64, CommitError>
where
    C: CommitControlPort + ?Sized,
    D: PublishedObjectPort + ?Sized,
{
    let (record, _) = read_record(control, connection_id, stream, timeout)?;
    let mut doomed = record.outputs.clone();
    doomed.extend(
        record
            .pending
            .as_ref()
            .map(|pending| pending.output.clone()),
    );
    if doomed.is_empty() {
        return Ok(0);
    }
    let mut deleted = 0;
    for output in &doomed {
        if let Some(generation) = output_generation(data, output, timeout)?
            && data.delete_published(&output.name, generation, timeout)?
        {
            deleted += 1;
        }
    }
    update_record(control, connection_id, stream, timeout, |record| {
        record
            .outputs
            .retain(|output| !doomed.iter().any(|gone| gone.name == output.name));
        if record
            .pending
            .as_ref()
            .is_some_and(|pending| doomed.iter().any(|gone| gone.name == pending.output.name))
        {
            record.pending = None;
        }
        Ok::<(), CommitError>(())
    })?;
    Ok(deleted)
}

/// The generation of a compacted file. A record written before the file's write was recorded names
/// generation zero; the file is then found by its name, or is absent.
fn output_generation<D: PublishedObjectPort + ?Sized>(
    data: &mut D,
    stored: &Stored,
    timeout: Duration,
) -> Result<Option<u64>, CommitError> {
    if stored.generation != 0 {
        return Ok(Some(stored.generation));
    }
    Ok(data
        .list_published(&stored.name, MAX_LISTED_OBJECTS, timeout)?
        .into_iter()
        .find(|listed| listed.path == stored.name)
        .map(|listed| listed.generation))
}

fn read_record<C: CommitControlPort + ?Sized>(
    control: &mut C,
    connection_id: &str,
    stream: &FlatStream,
    timeout: Duration,
) -> Result<(CompactionRecord, Option<u64>), CommitError> {
    let Some(stored) = control.read(&record_path(connection_id, &stream.dir), timeout)? else {
        return Ok((CompactionRecord::empty(connection_id, &stream.key), None));
    };
    let record: CompactionRecord =
        serde_json::from_slice(&stored.bytes).map_err(|_| CommitError::InvalidManifest)?;
    if record.schema_version != RECORD_SCHEMA_VERSION
        || record.connection_id != connection_id
        || record.stream != stream.key
    {
        return Err(CommitError::InvalidManifest);
    }
    Ok((record, Some(stored.generation)))
}

/// Apply `change` to the record and write it, reading it again when another writer moved it first.
/// A `change` that leaves the record as it was writes nothing.
fn update_record<C, E>(
    control: &mut C,
    connection_id: &str,
    stream: &FlatStream,
    timeout: Duration,
    mut change: impl FnMut(&mut CompactionRecord) -> Result<(), E>,
) -> Result<(), E>
where
    C: CommitControlPort + ?Sized,
    E: From<CommitError>,
{
    for _ in 0..RECORD_ATTEMPTS {
        let (mut record, expected) = read_record(control, connection_id, stream, timeout)?;
        let before = record.clone();
        change(&mut record)?;
        if record == before {
            return Ok(());
        }
        let bytes = serde_json::to_vec(&record).map_err(|_| CommitError::InvalidManifest)?;
        match control.compare_and_swap(
            &record_path(connection_id, &stream.dir),
            expected,
            bytes,
            timeout,
        )? {
            CasResult::Written { .. } => return Ok(()),
            CasResult::Conflict => {}
        }
    }
    Err(CommitError::ConcurrentModification.into())
}
