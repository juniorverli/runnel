//! The opt-in external-memory merge of the deduplicating modes.
//!
//! The in-memory merge holds every candidate row and every winner of a stream at once, so a run
//! whose buffered rows plus committed view pass the destination buffer is refused. With a spill
//! directory configured (a runtime setting, never part of a document or of an output's identity)
//! the merge is an external sort instead:
//!
//! 1. The run's rows are kept as serialized JSON and written to a per-stream file whenever they
//!    pass a quarter of the buffer; each committed object is decoded straight to a second
//!    per-stream file, one object at a time.
//! 2. At finish each stream's candidates are read back in extraction order (committed rows
//!    oldest to newest, then the run's rows in response order), so every row gets the position,
//!    and the checks, the in-memory merge gives it. Each row's canonical key and core
//!    [`WinnerRank`] are taken there. Rows fill a buffer of a quarter of the limit, which is
//!    sorted by key, cut to each key's best rank, and written as a sorted run.
//! 3. The runs are merged by key, a bounded number at a time (a fan-in of reader blocks that fit a
//!    quarter of the limit). For each key the greatest rank wins, so the winners are those of the
//!    in-memory merge, and they come out in canonical key order, the order of its `BTreeMap`. The
//!    winners go to the output writer in chunks of a quarter of the limit.
//!
//! Sorted runs and a k-way merge are chosen over hash partitions because the output must come out
//! in global key order to stay identical to the in-memory merge; hash partitions would need a
//! second sort. Memory is the sort buffer, one block and one row per merged run, and one output
//! chunk, all charged to the sink's meter, whatever the size of the committed view.
//!
//! The spill files hold row data, and only row data: they live in a subdirectory created `0700`
//! with files `0600`, named from a digest of the run and attempt ids, the process id and a
//! number of the session in the process, and the
//! subdirectory is removed when the sink is dropped: after success, failure or cancellation.
use super::dedup::primary_key_bytes;
use super::retained::RetainedMeter;
use runnel_core::dedup::{CursorColumn, WinnerRank};
use runnel_core::execution::{DeduplicationProgress, DestinationFormat, ExecutionError};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::PathBuf;

/// Where a deduplicating sink may spill its merge, and the most bytes its files may hold at once.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DedupSpill {
    /// An existing absolute directory on local storage. Each run spills to its own subdirectory.
    pub dir: PathBuf,
    /// The most bytes the run's spill files may hold at once.
    pub max_bytes: u64,
}

impl DedupSpill {
    /// The spill byte cap when none is configured: 1 GiB.
    pub const DEFAULT_MAX_BYTES: u64 = 1024 * 1024 * 1024;
}

/// The read and write buffer of one spill file.
const IO_BLOCK_BYTES: usize = 16 * 1024;
/// The most sorted runs merged at once.
const MAX_FAN_IN: usize = 64;
/// The largest frame a spill file may name; a larger one means the file is not ours.
const MAX_FRAME_BYTES: u64 = runnel_core::dedup::MAX_DEDUP_BYTES as u64;
/// What a held run row costs beyond its JSON bytes.
pub(crate) const PENDING_ROW_OVERHEAD: usize = std::mem::size_of::<Vec<u8>>();
/// What a sorted entry costs beyond its key and JSON bytes.
const ENTRY_OVERHEAD: usize = std::mem::size_of::<Entry>();

fn unusable<E>(_: E) -> ExecutionError {
    ExecutionError::DedupSpillUnusable
}

/// The memory split of the merge: a sort buffer, a fan-in of reader blocks, and an output chunk,
/// each at most a quarter of the sink's limit.
#[derive(Clone, Copy, Debug)]
pub(crate) struct MergeBudget {
    pub(crate) run_bytes: usize,
    pub(crate) fan_in: usize,
}

impl MergeBudget {
    pub(crate) fn for_limit(limit: usize) -> Self {
        let quarter = (limit / 4).max(1);
        Self {
            run_bytes: quarter,
            fan_in: (quarter / IO_BLOCK_BYTES).clamp(2, MAX_FAN_IN),
        }
    }
}

/// One run's spill subdirectory and the bytes its files hold.
pub(crate) struct SpillSession {
    dir: PathBuf,
    max_bytes: u64,
    used_bytes: u64,
    next_file: u64,
}

impl SpillSession {
    /// Create the run's subdirectory (`0700`) under `config.dir`. `identity` names the run and
    /// attempt; its digest, the process id and the session's number in the process name the
    /// subdirectory, which must not exist yet.
    pub(crate) fn create(config: &DedupSpill, identity: &str) -> Result<Self, ExecutionError> {
        if config.max_bytes == 0 || !config.dir.is_absolute() {
            return Err(ExecutionError::DedupSpillUnusable);
        }
        if !fs::metadata(&config.dir).map_err(unusable)?.is_dir() {
            return Err(ExecutionError::DedupSpillUnusable);
        }
        // The sessions of one process are numbered: two runs of one identity in one process
        // (an output run and its retry, or two tests) each take their own subdirectory.
        static SESSIONS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let digest = runnel_core::digest::sha256_hex(identity.as_bytes());
        let dir = config.dir.join(format!(
            "runnel-dedup-{}-{}-{}",
            &digest[..24],
            std::process::id(),
            SESSIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder.create(&dir).map_err(unusable)?;
        Ok(Self {
            dir,
            max_bytes: config.max_bytes,
            used_bytes: 0,
            next_file: 0,
        })
    }

    #[cfg(test)]
    pub(crate) fn dir(&self) -> &std::path::Path {
        &self.dir
    }

    fn create_file(&mut self) -> Result<SpillFile, ExecutionError> {
        let path = self.dir.join(format!("{:06}.spill", self.next_file));
        self.next_file += 1;
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        options.open(&path).map_err(unusable)?;
        Ok(SpillFile { path, bytes: 0 })
    }

    fn remove(&mut self, file: SpillFile) {
        let _ = fs::remove_file(&file.path);
        self.used_bytes = self.used_bytes.saturating_sub(file.bytes);
    }

    fn reserve(&mut self, bytes: u64) -> Result<(), ExecutionError> {
        self.used_bytes = self
            .used_bytes
            .checked_add(bytes)
            .filter(|used| *used <= self.max_bytes)
            .ok_or(ExecutionError::DedupSpillCapExceeded)?;
        Ok(())
    }
}

impl Drop for SpillSession {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// A spill file and the bytes written to it.
pub(crate) struct SpillFile {
    path: PathBuf,
    bytes: u64,
}

/// Appends length-prefixed frames to a spill file, reserving each write against the cap.
struct FrameWriter<'f> {
    file: &'f mut SpillFile,
    out: BufWriter<File>,
}

impl<'f> FrameWriter<'f> {
    fn open(file: &'f mut SpillFile) -> Result<Self, ExecutionError> {
        let handle = OpenOptions::new()
            .append(true)
            .open(&file.path)
            .map_err(unusable)?;
        Ok(Self {
            file,
            out: BufWriter::with_capacity(IO_BLOCK_BYTES, handle),
        })
    }

    fn write(&mut self, session: &mut SpillSession, parts: &[&[u8]]) -> Result<(), ExecutionError> {
        let bytes = parts.iter().map(|part| part.len() as u64).sum();
        session.reserve(bytes)?;
        self.file.bytes += bytes;
        for part in parts {
            self.out.write_all(part).map_err(unusable)?;
        }
        Ok(())
    }

    fn write_row(&mut self, session: &mut SpillSession, json: &[u8]) -> Result<(), ExecutionError> {
        self.write(session, &[&(json.len() as u64).to_le_bytes(), json])
    }

    fn write_entry(
        &mut self,
        session: &mut SpillSession,
        entry: &Entry,
    ) -> Result<(), ExecutionError> {
        let (cursor, current_run, position) = entry.rank.parts();
        let flags = u8::from(cursor.is_some()) | (u8::from(current_run) << 1);
        self.write(
            session,
            &[
                &(entry.key.len() as u64).to_le_bytes(),
                &entry.key,
                &[flags],
                &cursor.unwrap_or(0).to_le_bytes(),
                &(position as u64).to_le_bytes(),
                &(entry.json.len() as u64).to_le_bytes(),
                &entry.json,
            ],
        )
    }

    fn finish(self) -> Result<(), ExecutionError> {
        self.out.into_inner().map_err(unusable)?;
        Ok(())
    }
}

/// Reads back the frames a [`FrameWriter`] wrote.
struct FrameReader {
    input: BufReader<File>,
}

impl FrameReader {
    fn open(file: &SpillFile) -> Result<Self, ExecutionError> {
        let handle = File::open(&file.path).map_err(unusable)?;
        Ok(Self {
            input: BufReader::with_capacity(IO_BLOCK_BYTES, handle),
        })
    }

    /// The next frame, or `None` at the end of the file.
    fn frame(&mut self) -> Result<Option<Vec<u8>>, ExecutionError> {
        let mut length = [0_u8; 8];
        let mut filled = 0;
        while filled < length.len() {
            match self.input.read(&mut length[filled..]).map_err(unusable)? {
                0 if filled == 0 => return Ok(None),
                0 => return Err(ExecutionError::DedupSpillUnusable),
                read => filled += read,
            }
        }
        let length = u64::from_le_bytes(length);
        if length > MAX_FRAME_BYTES {
            return Err(ExecutionError::DedupSpillUnusable);
        }
        let mut bytes = vec![0_u8; usize::try_from(length).map_err(unusable)?];
        self.input.read_exact(&mut bytes).map_err(unusable)?;
        Ok(Some(bytes))
    }

    fn entry(&mut self) -> Result<Option<Entry>, ExecutionError> {
        let Some(key) = self.frame()? else {
            return Ok(None);
        };
        let mut fixed = [0_u8; 17];
        self.input.read_exact(&mut fixed).map_err(unusable)?;
        let mut cursor = [0_u8; 8];
        cursor.copy_from_slice(&fixed[1..9]);
        let mut position = [0_u8; 8];
        position.copy_from_slice(&fixed[9..17]);
        let json = self.frame()?.ok_or(ExecutionError::DedupSpillUnusable)?;
        let rank = WinnerRank::from_parts(
            (fixed[0] & 1 != 0).then_some(i64::from_le_bytes(cursor)),
            fixed[0] & 2 != 0,
            usize::try_from(u64::from_le_bytes(position)).map_err(unusable)?,
        );
        Ok(Some(Entry { key, rank, json }))
    }
}

/// One candidate row in a sorted run: its canonical key, its rank and its JSON.
pub(crate) struct Entry {
    key: Vec<u8>,
    rank: WinnerRank,
    json: Vec<u8>,
}

impl Entry {
    fn retained(&self) -> usize {
        self.key.len() + self.json.len() + ENTRY_OVERHEAD
    }
}

/// Sort entries by key and keep each key's greatest rank.
fn collapse(entries: &mut Vec<Entry>) {
    entries.sort_unstable_by(|a, b| a.key.cmp(&b.key).then_with(|| b.rank.cmp(&a.rank)));
    entries.dedup_by(|later, earlier| later.key == earlier.key);
}

fn write_run(session: &mut SpillSession, entries: &[Entry]) -> Result<SpillFile, ExecutionError> {
    let mut file = session.create_file()?;
    let mut writer = FrameWriter::open(&mut file)?;
    for entry in entries {
        writer.write_entry(session, entry)?;
    }
    writer.finish()?;
    Ok(file)
}

enum Source {
    File(FrameReader),
    Memory(std::vec::IntoIter<Entry>),
}

impl Source {
    /// The next entry, charged to `meter` (a memory entry already is).
    fn next(&mut self, meter: &mut RetainedMeter) -> Result<Option<Entry>, ExecutionError> {
        match self {
            Self::File(reader) => {
                let entry = reader.entry()?;
                if let Some(entry) = &entry {
                    meter.charge(entry.retained())?;
                }
                Ok(entry)
            }
            Self::Memory(entries) => Ok(entries.next()),
        }
    }
}

/// Merge sorted sources by key and hand each key's winner to `out`, which releases its charge.
fn merge_sources(
    mut sources: Vec<Source>,
    meter: &mut RetainedMeter,
    progress: &mut dyn DeduplicationProgress,
    out: &mut dyn FnMut(&mut RetainedMeter, Entry) -> Result<(), ExecutionError>,
) -> Result<(), ExecutionError> {
    let blocks = sources
        .iter()
        .filter(|source| matches!(source, Source::File(_)))
        .count()
        * IO_BLOCK_BYTES;
    meter.charge(blocks)?;
    let mut heads = Vec::with_capacity(sources.len());
    for source in &mut sources {
        heads.push(source.next(meter)?);
    }
    let mut merged = 0_usize;
    loop {
        if merged.is_multiple_of(256) {
            progress.checkpoint()?;
        }
        merged += 1;
        let Some(key) = heads
            .iter()
            .flatten()
            .map(|entry| &entry.key)
            .min()
            .cloned()
        else {
            break;
        };
        let mut winner: Option<Entry> = None;
        for (head, source) in heads.iter_mut().zip(&mut sources) {
            if head.as_ref().is_none_or(|entry| entry.key != key) {
                continue;
            }
            let entry = head.take().ok_or(ExecutionError::Sink)?;
            *head = source.next(meter)?;
            match &winner {
                Some(best) if best.rank >= entry.rank => meter.release(entry.retained()),
                _ => {
                    if let Some(lost) = winner.replace(entry) {
                        meter.release(lost.retained());
                    }
                }
            }
        }
        out(meter, winner.ok_or(ExecutionError::Sink)?)?;
    }
    meter.release(blocks);
    Ok(())
}

/// Yields a stream's next candidate: its JSON, and whether it is a current-run row.
pub(crate) type NextCandidate<'a> =
    dyn FnMut(&mut RetainedMeter) -> Result<Option<(Vec<u8>, bool)>, ExecutionError> + 'a;

/// Deduplicate one stream's candidates through sorted spill runs. `next` yields each candidate's
/// JSON and whether it is a current-run row, in extraction order. The checks and the rank are
/// those of the in-memory merge, so the winners and their key order are the same; each winner
/// goes to `emit` in key order. Returns the number of winners.
#[allow(clippy::too_many_arguments)]
pub(crate) fn deduplicate_spilled(
    next: &mut NextCandidate<'_>,
    primary_key: &[Vec<String>],
    cursor: Option<&CursorColumn>,
    max_records: usize,
    max_bytes: usize,
    session: &mut SpillSession,
    meter: &mut RetainedMeter,
    progress: &mut dyn DeduplicationProgress,
    budget: MergeBudget,
    emit: &mut dyn FnMut(&mut RetainedMeter, Value) -> Result<(), ExecutionError>,
) -> Result<usize, ExecutionError> {
    if primary_key.is_empty() || max_records == 0 || max_bytes == 0 {
        return Err(ExecutionError::Configuration);
    }
    if primary_key.iter().any(Vec::is_empty) {
        return Err(ExecutionError::Configuration);
    }
    let mut runs = Vec::new();
    let mut buffer = Vec::new();
    let mut buffered = 0_usize;
    let mut encoded_bytes = 0_usize;
    let mut position = 0_usize;
    while let Some((json, current_run)) = next(meter)? {
        if position.is_multiple_of(256) {
            progress.checkpoint()?;
        }
        if position >= max_records {
            return Err(ExecutionError::Budget);
        }
        encoded_bytes = encoded_bytes.saturating_add(json.len());
        if encoded_bytes > max_bytes {
            return Err(ExecutionError::Budget);
        }
        let record: Value = serde_json::from_slice(&json).map_err(|_| ExecutionError::Sink)?;
        let key = primary_key_bytes(&record, primary_key)?;
        // Every row is ranked, so an unparseable cursor fails the run even when its key never
        // competes, as in the in-memory merge.
        let rank = WinnerRank::of(&record, cursor, current_run, position)?;
        drop(record);
        let entry = Entry { key, rank, json };
        let cost = entry.retained();
        if !buffer.is_empty() && buffered.saturating_add(cost) > budget.run_bytes {
            collapse(&mut buffer);
            runs.push(write_run(session, &buffer)?);
            buffer.clear();
            meter.release(buffered);
            buffered = 0;
        }
        meter.charge(cost)?;
        buffered += cost;
        buffer.push(entry);
        position += 1;
    }
    collapse(&mut buffer);
    let kept = buffer.iter().map(Entry::retained).sum::<usize>();
    meter.release(buffered.saturating_sub(kept));
    // Merge files a fan-in at a time until they and the buffer fit one final merge.
    while runs.len() + usize::from(!buffer.is_empty()) > budget.fan_in {
        let group = runs
            .drain(..budget.fan_in.min(runs.len()))
            .collect::<Vec<_>>();
        let mut merged = session.create_file()?;
        {
            let sources = group
                .iter()
                .map(|file| FrameReader::open(file).map(Source::File))
                .collect::<Result<Vec<_>, _>>()?;
            let mut writer = FrameWriter::open(&mut merged)?;
            merge_sources(sources, meter, progress, &mut |meter, entry| {
                writer.write_entry(session, &entry)?;
                meter.release(entry.retained());
                Ok(())
            })?;
            writer.finish()?;
        }
        for file in group {
            session.remove(file);
        }
        runs.push(merged);
    }
    let mut sources = runs
        .iter()
        .map(|file| FrameReader::open(file).map(Source::File))
        .collect::<Result<Vec<_>, _>>()?;
    sources.push(Source::Memory(buffer.into_iter()));
    let mut winners = 0_usize;
    merge_sources(sources, meter, progress, &mut |meter, entry| {
        let record = serde_json::from_slice(&entry.json).map_err(|_| ExecutionError::Sink)?;
        meter.release(entry.retained());
        winners += 1;
        emit(meter, record)
    })?;
    for file in runs {
        session.remove(file);
    }
    Ok(winners)
}

/// A stream's spill files: its committed rows and its current-run rows, in extraction order.
#[derive(Default)]
struct StreamFiles {
    committed: Option<SpillFile>,
    current: Option<SpillFile>,
    committed_rows: usize,
    committed_object_bytes: usize,
}

/// The spill state of a deduplicating sink: its session, the run rows it still holds, and each
/// stream's files.
pub(crate) struct SpillState {
    session: SpillSession,
    pending: BTreeMap<usize, Vec<Vec<u8>>>,
    pending_bytes: usize,
    streams: BTreeMap<usize, StreamFiles>,
}

impl SpillState {
    pub(crate) fn new(session: SpillSession) -> Self {
        Self {
            session,
            pending: BTreeMap::new(),
            pending_bytes: 0,
            streams: BTreeMap::new(),
        }
    }

    /// The bytes held run rows are charged at.
    pub(crate) fn pending_bytes(&self) -> usize {
        self.pending_bytes
    }

    /// Hold one run row of `stream`, which the caller charged at `charged` bytes.
    pub(crate) fn hold(&mut self, stream: usize, json: Vec<u8>, charged: usize) {
        self.pending.entry(stream).or_default().push(json);
        self.pending_bytes += charged;
    }

    /// Append every held run row to its stream's file and release their charge.
    pub(crate) fn flush_pending(
        &mut self,
        meter: &mut RetainedMeter,
    ) -> Result<(), ExecutionError> {
        for (stream, rows) in std::mem::take(&mut self.pending) {
            let files = self.streams.entry(stream).or_default();
            if files.current.is_none() {
                files.current = Some(self.session.create_file()?);
            }
            let file = files.current.as_mut().ok_or(ExecutionError::Sink)?;
            let mut writer = FrameWriter::open(file)?;
            for row in &rows {
                writer.write_row(&mut self.session, row)?;
            }
            writer.finish()?;
        }
        meter.release(self.pending_bytes);
        self.pending_bytes = 0;
        Ok(())
    }

    /// Decode one committed object of `stream` to its committed file and drop it. The stream's
    /// object bytes may not pass `max_bytes`, nor its rows `max_records`. The decoded rows go to
    /// the file, so their bytes are bounded by the session's cap, not by what memory could hold.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spill_committed(
        &mut self,
        format: DestinationFormat,
        schema: &Value,
        stream: usize,
        object: Vec<u8>,
        max_records: usize,
        max_bytes: usize,
        progress: &mut dyn DeduplicationProgress,
        meter: &mut RetainedMeter,
    ) -> Result<(), ExecutionError> {
        if max_records == 0 || max_bytes == 0 {
            return Err(ExecutionError::Configuration);
        }
        // The held run rows go to disk first, so the object has the whole buffer.
        self.flush_pending(meter)?;
        progress.checkpoint()?;
        let files = self.streams.entry(stream).or_default();
        files.committed_object_bytes = files.committed_object_bytes.saturating_add(object.len());
        if files.committed_object_bytes > max_bytes || files.committed_rows >= max_records {
            return Err(ExecutionError::Budget);
        }
        meter.charge(object.len())?;
        if files.committed.is_none() {
            files.committed = Some(self.session.create_file()?);
        }
        let remaining_rows = max_records - files.committed_rows;
        let rows = &mut files.committed_rows;
        let file = files.committed.as_mut().ok_or(ExecutionError::Sink)?;
        let mut writer = FrameWriter::open(file)?;
        let session = &mut self.session;
        let mut visit = |record: Value| -> Result<(), ExecutionError> {
            let json = serde_json::to_vec(&record).map_err(|_| ExecutionError::Sink)?;
            writer.write_row(session, &json)?;
            *rows += 1;
            Ok(())
        };
        match format {
            DestinationFormat::Avro => super::decode::visit_avro_records(
                &object,
                max_bytes,
                remaining_rows,
                progress,
                &mut visit,
            )?,
            DestinationFormat::Parquet => super::decode::visit_parquet_records(
                &object,
                max_bytes,
                remaining_rows,
                progress,
                meter,
                &mut |_, record| visit(record),
            )?,
            DestinationFormat::Orc => super::orc_read::visit_orc_records(
                &object,
                schema,
                max_bytes,
                remaining_rows,
                progress,
                meter,
                &mut |_, record| visit(record),
            )?,
            DestinationFormat::Csv => super::csv_read::visit_csv_records(
                &object,
                &super::parquet_columns(schema)?,
                max_bytes,
                remaining_rows,
                progress,
                &mut visit,
            )?,
            DestinationFormat::Jsonl => super::jsonl_read::visit_jsonl_records(
                &object,
                &super::parquet_columns(schema)?,
                max_bytes,
                remaining_rows,
                progress,
                &mut visit,
            )?,
        }
        writer.finish()?;
        meter.release(object.len());
        Ok(())
    }

    /// The streams with spilled or held rows.
    pub(crate) fn stream_indexes(&self) -> BTreeSet<usize> {
        self.pending
            .keys()
            .chain(self.streams.keys())
            .copied()
            .collect()
    }

    /// Deduplicate `stream` through spill runs and hand its winners, in key order, to `emit`. At
    /// most `max_records` candidate rows are read. Their bytes have no quota here: a row is in a
    /// spill file, under the session's cap, or among the held rows the sink's buffer bounds.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn deduplicate_stream(
        &mut self,
        stream: usize,
        primary_key: &[Vec<String>],
        cursor: Option<&CursorColumn>,
        max_records: usize,
        meter: &mut RetainedMeter,
        progress: &mut dyn DeduplicationProgress,
        emit: &mut dyn FnMut(&mut RetainedMeter, Value) -> Result<(), ExecutionError>,
    ) -> Result<usize, ExecutionError> {
        let files = self.streams.remove(&stream).unwrap_or_default();
        let pending = self.pending.remove(&stream).unwrap_or_default();
        let budget = MergeBudget::for_limit(meter.metrics().limit_bytes);
        let mut committed = files
            .committed
            .as_ref()
            .map(FrameReader::open)
            .transpose()?;
        let mut current = files.current.as_ref().map(FrameReader::open).transpose()?;
        let mut pending = pending.into_iter();
        let pending_bytes = &mut self.pending_bytes;
        let mut next =
            |meter: &mut RetainedMeter| -> Result<Option<(Vec<u8>, bool)>, ExecutionError> {
                if let Some(reader) = &mut committed {
                    if let Some(row) = reader.frame()? {
                        return Ok(Some((row, false)));
                    }
                    committed = None;
                }
                if let Some(reader) = &mut current {
                    if let Some(row) = reader.frame()? {
                        return Ok(Some((row, true)));
                    }
                    current = None;
                }
                Ok(pending.next().map(|row| {
                    let charged = row.len() + PENDING_ROW_OVERHEAD;
                    meter.release(charged);
                    *pending_bytes = pending_bytes.saturating_sub(charged);
                    (row, true)
                }))
            };
        let winners = deduplicate_spilled(
            &mut next,
            primary_key,
            cursor,
            max_records,
            usize::MAX,
            &mut self.session,
            meter,
            progress,
            budget,
            emit,
        )?;
        for file in [files.committed, files.current].into_iter().flatten() {
            self.session.remove(file);
        }
        Ok(winners)
    }
}

#[cfg(test)]
#[path = "../tests/unit/dedup_spill/tests.rs"]
mod tests;
