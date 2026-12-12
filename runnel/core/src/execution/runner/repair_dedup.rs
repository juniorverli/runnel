//! A repair's deduplication read: `--dedup skip_existing` and `--dedup when_changed`.
//!
//! The rows a repair writes go into the folder of the day they belong to (the `partition_date=`
//! folder of a date-partitioned stream, or the one folder of any other). Before the first row of a
//! folder is handed to the sink, the committed objects of that folder are read from the commit
//! pointer's view, decoded, and kept as 16-byte digests: the key of each row, and with
//! `when_changed` also a digest of its content. A row of the window is then written only when its
//! key (and content) is not in the folder, and each row that is written joins the folder's set, so a
//! key the source returns twice is written once.
//!
//! The read happens under the repair's lease: every writer of the view holds the lease to commit,
//! so no key can be committed between the read and the window's commit. The digests are charged
//! against the run's memory budget, 48 bytes for each key and 64 for each key with its content, and
//! a folder that does not fit fails the window with `RNL-REPAIR-DEDUP-MEMORY`.
use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::Value;

use super::Runner;
use crate::commit::{RepairCounts, RepairDedup};
use crate::date_partitioning::PARTITION_COLUMN;
use crate::execution::{
    Clock, CommittedObject, ExecutionError, HttpPort, MemoryPermit, RecordSink, Result,
};
use crate::output_contract::{
    PAYLOAD_COLUMN, RETIRED_META_COLUMN, RETIRED_PAYLOAD_COLUMN, canonical_json, is_reserved_column,
};

/// A key or a content digest: the first 16 bytes of a SHA-256. A collision of two different keys
/// would skip one row; the length is the price of the memory bound.
type Digest = [u8; 16];

/// What a key costs in memory: its digest and the set's own overhead.
const KEY_BYTES: usize = 48;
/// What a key costs with the digest of its content.
const KEY_CONTENT_BYTES: usize = 64;
/// The largest committed object the read takes whole.
pub(in crate::execution) const MAX_DEDUP_OBJECT_BYTES: usize = 256 * 1024 * 1024;

/// Where a row is written: the day of a date-partitioned stream (the value of the partition
/// column), or the whole stream.
type Folder = Option<String>;

/// Human-readable label of a folder for memory refusal messages (`dt=YYYY-MM-DD`, or the stream).
fn folder_label(folder: &Folder, stream_key: &str) -> String {
    match folder {
        Some(day) => format!("dt={day}"),
        None => crate::commit::stream_label(stream_key),
    }
}

/// The digests of one folder, with the memory charged for them.
struct FolderKeys {
    /// Keys, for `skip_existing`.
    keys: HashSet<Digest>,
    /// Keys with the digests of the contents that came with them, for `when_changed`.
    contents: HashMap<Digest, Vec<Digest>>,
    /// The memory held for the entries above.
    permit: Option<MemoryPermit>,
}

impl FolderKeys {
    fn new() -> Self {
        Self {
            keys: HashSet::new(),
            contents: HashMap::new(),
            permit: None,
        }
    }

    /// Charge `bytes` more against the run's budget, or fail the window naming `label`.
    fn charge(
        &mut self,
        memory: &std::sync::Arc<crate::execution::MemoryBudget>,
        bytes: usize,
        label: &str,
    ) -> Result<()> {
        match &mut self.permit {
            Some(permit) => permit
                .try_grow(bytes)
                .map_err(|_| ExecutionError::RepairDedupMemory(label.to_owned())),
            None => {
                self.permit = Some(
                    memory
                        .reserve_or_fail(bytes)
                        .map_err(|_| ExecutionError::RepairDedupMemory(label.to_owned()))?,
                );
                Ok(())
            }
        }
    }
}

/// State kept while running `repair plan --count source`: read-only access to the commit
/// pointer for deduplication reads, plus per-day counts accumulated as windows are read.
pub(in crate::execution) struct RepairSourceCountState<'store> {
    pub(in crate::execution) connection_id: String,
    pub(in crate::execution) store: Option<&'store mut dyn crate::commit::CommitControlPort>,
    pub(in crate::execution) days:
        BTreeMap<chrono::NaiveDate, crate::execution::RepairSourceDayCount>,
    pub(in crate::execution) partial: bool,
    pub(in crate::execution) counted_through: Option<chrono::DateTime<chrono::Utc>>,
}

/// How storage returns a column the stream declares.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stored {
    /// A `date-time`: an instant at microsecond precision, read back in UTC.
    Instant,
    /// A `time`: a time of day at microsecond precision.
    Time,
    /// Anything else: read back as it was written.
    Plain,
}

/// The columns a stream declares and how storage returns each, so that an incoming row and a
/// committed one are compared as storage holds them: the same instant written with another
/// offset is one key, and a column the source left out is the null that storage keeps for it.
#[derive(Clone, Default)]
pub(in crate::execution) struct StoredShape {
    columns: Vec<(String, Stored)>,
}

impl StoredShape {
    /// The shape of the output schema a mapper writes (its `format_schema`).
    pub(in crate::execution) fn of(format_schema: &Value) -> Self {
        let columns = format_schema
            .get("properties")
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
            .filter(|(name, _)| !is_reserved_column(name))
            .map(|(name, property)| {
                let stored = match property.get("format").and_then(Value::as_str) {
                    Some("date-time") => Stored::Instant,
                    Some("time") => Stored::Time,
                    _ => Stored::Plain,
                };
                (name.clone(), stored)
            })
            .collect();
        Self { columns }
    }

    /// `row` as storage returns it: every declared column present (a missing one is null), instants
    /// in UTC and times at microsecond precision.
    fn normalized(&self, row: &Value) -> Value {
        let Some(object) = row.as_object() else {
            return row.clone();
        };
        let mut object = object.clone();
        for (name, stored) in &self.columns {
            let value = object.entry(name.clone()).or_insert(Value::Null);
            let Some(text) = value.as_str() else {
                continue;
            };
            let replacement = match stored {
                Stored::Instant => stored_instant(text),
                Stored::Time => stored_time(text),
                Stored::Plain => None,
            };
            if let Some(replacement) = replacement {
                *value = Value::String(replacement);
            }
        }
        Value::Object(object)
    }
}

/// An instant as the Parquet reader returns it: UTC, microseconds, `Z`. An instant without an
/// offset is read as UTC, as storage keeps it.
fn stored_instant(text: &str) -> Option<String> {
    let at = chrono::DateTime::parse_from_rfc3339(text)
        .map(|at| at.with_timezone(&chrono::Utc))
        .ok()
        .or_else(|| crate::time::parse_naive_timestamp(text).map(|naive| naive.and_utc()))?;
    chrono::DateTime::from_timestamp_micros(at.timestamp_micros())
        .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
}

/// A time of day as the Parquet reader returns it: microseconds.
fn stored_time(text: &str) -> Option<String> {
    use chrono::Timelike;
    let time = crate::time::parse_naive_time(text)?;
    time.with_nanosecond(time.nanosecond() / 1_000 * 1_000)
        .map(|time| time.to_string())
}

/// The deduplication state of the repair this run performs.
pub(in crate::execution) struct RepairDedupState {
    mode: RepairDedup,
    key_paths: Vec<Vec<String>>,
    shape: StoredShape,
    folders: BTreeMap<Folder, FolderKeys>,
    /// What the filter counted since the window began.
    counts: RepairCounts,
}

impl RepairDedupState {
    pub(in crate::execution) fn new(
        mode: RepairDedup,
        key_paths: Vec<Vec<String>>,
        shape: StoredShape,
    ) -> Option<Self> {
        (mode != RepairDedup::None).then(|| Self {
            mode,
            key_paths,
            shape,
            folders: BTreeMap::new(),
            counts: RepairCounts::default(),
        })
    }

    /// Drop what a window left once it is committed: the folders of a date-partitioned stream (the
    /// next window reads them again, with what this one committed). The folder of an unpartitioned
    /// stream stays for the run.
    pub(in crate::execution) fn window_committed(&mut self) {
        self.folders.retain(|folder, _| folder.is_none());
    }

    /// What the filter skipped and found without a key since the last call.
    pub(in crate::execution) fn take_counts(&mut self) -> RepairCounts {
        std::mem::take(&mut self.counts)
    }
}

/// The value of `path` in an output row: a column, or, for a path that is not one, a field of the
/// payload the row carries. A text value is read as JSON when a path goes through it.
pub(in crate::execution) fn value_at_output_path(row: &Value, path: &[String]) -> Option<Value> {
    let first = path.first()?;
    let mut value = match row.get(first) {
        Some(value) => value.clone(),
        None => row
            .get(PAYLOAD_COLUMN)
            .or_else(|| row.get(RETIRED_PAYLOAD_COLUMN))
            .and_then(Value::as_str)
            .and_then(|envelope| serde_json::from_str::<Value>(envelope).ok())
            .and_then(|parsed| parsed.get(first).cloned())?,
    };
    for field in &path[1..] {
        if let Some(json) = value.as_str() {
            value = serde_json::from_str(json).ok()?;
        }
        value = value.get(field)?.clone();
    }
    Some(value)
}

fn digest_of(text: &str) -> Digest {
    let full = crate::digest::sha256_hex(text.as_bytes());
    let mut digest = [0u8; 16];
    for (index, byte) in digest.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&full[index * 2..index * 2 + 2], 16).unwrap_or(0);
    }
    digest
}

/// The digest of a row's key, or the first key path the row has no value for.
fn key_digest<'a>(
    row: &Value,
    paths: &'a [Vec<String>],
) -> std::result::Result<Digest, &'a [String]> {
    let mut parts = Vec::with_capacity(paths.len());
    for path in paths {
        match value_at_output_path(row, path) {
            Some(value) if !value.is_null() => parts.push(value),
            _ => return Err(path),
        }
    }
    let text = canonical_json(&Value::Array(parts)).map_err(|_| paths[0].as_slice())?;
    Ok(digest_of(&text))
}

/// The digest of a row's own columns: every column that is not one Runnel adds. Two extractions of
/// the same record differ in the columns Runnel adds, and in no other.
fn content_digest(row: &Value) -> Option<Digest> {
    let object = row.as_object()?;
    let own = object
        .iter()
        .filter(|(name, _)| {
            !is_reserved_column(name)
                && name.as_str() != RETIRED_PAYLOAD_COLUMN
                && name.as_str() != RETIRED_META_COLUMN
        })
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect::<serde_json::Map<_, _>>();
    canonical_json(&Value::Object(own))
        .ok()
        .map(|text| digest_of(&text))
}

fn folder_of(row: &Value) -> Folder {
    row.get(PARTITION_COLUMN)
        .and_then(Value::as_str)
        .map(str::to_owned)
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Keep the rows of one mapped page that the repair writes: those whose key (and content, for
    /// `when_changed`) their folder does not hold. Every folder the page touches is read first.
    ///
    /// Also returns per-input-record booleans (`true` = kept, `false` = skipped) when a caller
    /// needs to attribute skips by cursor day (used by `repair plan --count source`).
    pub(super) fn repair_dedup_filter(
        &mut self,
        index: usize,
        records: Vec<Value>,
    ) -> Result<(Vec<Value>, Vec<bool>)> {
        if self.repair_dedup.is_none() {
            let verdicts = vec![true; records.len()];
            return Ok((records, verdicts));
        }
        crate::sources::failure::set_step("repair_dedup");
        let mut wanted = Vec::new();
        for record in &records {
            let folder = folder_of(record);
            let loaded = self
                .repair_dedup
                .as_ref()
                .is_some_and(|state| state.folders.contains_key(&folder));
            if !loaded && !wanted.contains(&folder) {
                wanted.push(folder);
            }
        }
        for folder in wanted {
            self.load_repair_folder(index, folder)?;
        }
        let position = self.plan.selected.iter().position(|item| *item == index);
        let stream_key = position
            .and_then(|pos| self.plan.selected_stream_keys.get(pos))
            .map(String::as_str)
            .unwrap_or_default();
        let memory = self.usage.memory().clone();
        let Some(state) = self.repair_dedup.as_mut() else {
            let verdicts = vec![true; records.len()];
            return Ok((records, verdicts));
        };
        let mut kept = Vec::with_capacity(records.len());
        let mut verdicts = Vec::with_capacity(records.len());
        for (row_index, record) in records.into_iter().enumerate() {
            // Compared as storage holds the row, written as the source gave it.
            let stored = state.shape.normalized(&record);
            let key = match key_digest(&stored, &state.key_paths) {
                Ok(key) => key,
                Err(path) => {
                    return Err(ExecutionError::Mapping(
                        crate::dedup::primary_key_missing_error(index, row_index, path),
                    ));
                }
            };
            let folder_key = folder_of(&record);
            let label = folder_label(&folder_key, stream_key);
            let folder = state
                .folders
                .get_mut(&folder_key)
                .ok_or(ExecutionError::Configuration)?;
            match state.mode {
                RepairDedup::None => {
                    kept.push(record);
                    verdicts.push(true);
                }
                RepairDedup::SkipExisting => {
                    if folder.keys.contains(&key) {
                        state.counts.rows_skipped_existing += 1;
                        verdicts.push(false);
                    } else {
                        folder.charge(&memory, KEY_BYTES, &label)?;
                        folder.keys.insert(key);
                        kept.push(record);
                        verdicts.push(true);
                    }
                }
                RepairDedup::WhenChanged => {
                    let content = content_digest(&stored).ok_or(ExecutionError::Configuration)?;
                    let seen = folder
                        .contents
                        .get(&key)
                        .is_some_and(|c| c.contains(&content));
                    if seen {
                        state.counts.rows_skipped_unchanged += 1;
                        verdicts.push(false);
                    } else {
                        folder.charge(&memory, KEY_CONTENT_BYTES, &label)?;
                        folder.contents.entry(key).or_default().push(content);
                        kept.push(record);
                        verdicts.push(true);
                    }
                }
            }
        }
        Ok((kept, verdicts))
    }

    /// Read the committed rows of `folder` of stream `index` into digests.
    fn load_repair_folder(&mut self, index: usize, folder: Folder) -> Result<()> {
        self.before_effect()?;
        self.work_remaining()?;
        let position = self.plan.selected.iter().position(|item| *item == index);
        let (Some(key), Some(format)) = (
            position.and_then(|position| self.plan.selected_stream_keys.get(position)),
            self.plan
                .destination()
                .map(|destination| destination.format),
        ) else {
            return Err(ExecutionError::Configuration);
        };
        let label = folder_label(&folder, key);
        let day = match &folder {
            Some(day) => Some(
                chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d")
                    .map_err(|_| ExecutionError::Configuration)?,
            ),
            None => None,
        };
        let memory = self.usage.memory().clone();
        let mut keys = FolderKeys::new();
        let mut without_key = 0u64;
        let (budget, start) = (self.limits.elapsed, self.start);
        let left = budget.saturating_sub(self.clock.elapsed().saturating_sub(start));
        let now = self.clock.now();
        let Some(state) = self.repair_dedup.as_ref() else {
            return Ok(());
        };
        let (mode, key_paths, shape) = (state.mode, state.key_paths.clone(), state.shape.clone());
        let sink = &mut *self.sink;
        if let Some(count) = self.repair_source_count.as_mut() {
            if let Some(store) = count.store.as_deref_mut() {
                let timeout = left.min(std::time::Duration::from_secs(30));
                read_folder(
                    store,
                    timeout,
                    &count.connection_id,
                    key,
                    &label,
                    format,
                    day,
                    sink,
                    mode,
                    &key_paths,
                    &shape,
                    &memory,
                    &mut keys,
                    &mut without_key,
                )?;
            }
        } else {
            let supervisor = self
                .lease_supervisor
                .as_deref_mut()
                .ok_or(ExecutionError::Configuration)?;
            let connection_id = supervisor
                .connection_id()
                .ok_or(ExecutionError::Configuration)?
                .to_owned();
            let mut outcome: Option<Result<()>> = None;
            supervisor.with_checkpoint_control(now, left, &mut |store, timeout| {
                outcome = Some(read_folder(
                    store,
                    timeout,
                    &connection_id,
                    key,
                    &label,
                    format,
                    day,
                    &mut *sink,
                    mode,
                    &key_paths,
                    &shape,
                    &memory,
                    &mut keys,
                    &mut without_key,
                ));
            });
            // A budget that left no time to read is the lease's end, not a read that found nothing.
            outcome.ok_or(ExecutionError::Lease)??;
        }
        if let Some(state) = self.repair_dedup.as_mut() {
            state.counts.existing_rows_without_key += without_key;
            state.folders.insert(folder, keys);
        }
        Ok(())
    }

    /// What the deduplication filter counted for the window just read, added to the run's totals.
    pub(super) fn repair_dedup_window_counts(&mut self) -> RepairCounts {
        let delta = self
            .repair_dedup
            .as_mut()
            .map(RepairDedupState::take_counts)
            .unwrap_or_default();
        if let Some(report) = self.report.repair.as_mut() {
            report.counts.rows_skipped_existing += delta.rows_skipped_existing;
            report.counts.rows_skipped_unchanged += delta.rows_skipped_unchanged;
            report.counts.existing_rows_without_key += delta.existing_rows_without_key;
        }
        delta
    }
}

/// The body of [`Runner::load_repair_folder`], with the control store the lease supervisor
/// or read-only source-count plan lends.
#[allow(clippy::too_many_arguments)]
fn read_folder<S: RecordSink + ?Sized>(
    store: &mut dyn crate::commit::CommitControlPort,
    timeout: std::time::Duration,
    connection_id: &str,
    stream: &str,
    label: &str,
    format: crate::execution::DestinationFormat,
    day: Option<chrono::NaiveDate>,
    sink: &mut S,
    mode: RepairDedup,
    key_paths: &[Vec<String>],
    shape: &StoredShape,
    memory: &std::sync::Arc<crate::execution::MemoryBudget>,
    keys: &mut FolderKeys,
    without_key: &mut u64,
) -> Result<()> {
    let pointer = crate::commit::read_pointer_snapshot(store, connection_id, timeout)
        .map_err(|_| ExecutionError::RepairDedupRead)?;
    let Some(view) = pointer
        .as_ref()
        .and_then(|pointer| pointer.streams.get(stream))
    else {
        return Ok(());
    };
    let objects = crate::commit::view_objects(store, connection_id, stream, view, timeout)
        .map_err(|_| ExecutionError::RepairDedupRead)?;
    let in_folder = objects
        .into_iter()
        .filter(|object| match day {
            Some(day) => crate::commit::object_day(&object.path) == Some(day),
            None => true,
        })
        .collect::<Vec<_>>();
    if in_folder.is_empty() {
        return Ok(());
    }
    let document =
        crate::commit::read_schema_document(store, connection_id, &view.identity.schema, timeout)
            .map_err(|_| ExecutionError::RepairDedupRead)?
            .ok_or(ExecutionError::RepairDedupRead)?;
    for object in &in_folder {
        let bytes = store
            .read_output(object, MAX_DEDUP_OBJECT_BYTES, timeout)
            .map_err(|_| ExecutionError::RepairDedupRead)?;
        let committed = CommittedObject {
            format,
            bytes: &bytes,
            records: object.records,
            schema_document: &document,
            identity: &view.identity,
        };
        sink.visit_committed_rows(&committed, &mut |rows: &[Value]| {
            let per_row = if mode == RepairDedup::WhenChanged {
                KEY_CONTENT_BYTES
            } else {
                KEY_BYTES
            };
            keys.charge(memory, per_row.saturating_mul(rows.len()), label)?;
            for row in rows {
                let row = &shape.normalized(row);
                let Ok(key) = key_digest(row, key_paths) else {
                    *without_key += 1;
                    continue;
                };
                if mode == RepairDedup::WhenChanged {
                    let content = content_digest(row).ok_or(ExecutionError::RepairDedupRead)?;
                    keys.contents.entry(key).or_default().push(content);
                } else {
                    keys.keys.insert(key);
                }
            }
            Ok(())
        })?;
    }
    Ok(())
}
