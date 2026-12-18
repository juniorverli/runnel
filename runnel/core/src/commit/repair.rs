//! The state of a repair: a named range of one stream, behind the live cursor, that the commit
//! pointer keeps in its `repairs` field. The contract is `docs/reference/repair-state.md`.
//!
//! A repair entry holds the range, the identity it was made under and its progress. It lives in
//! the pointer, not in a record of its own, so that a window's rows and the repair's progress
//! become visible in one compare-and-swap. The live cursor (`cursor_states`) is never part of it.
//!
//! The field, `active_run.repair_id` and the `repair_id` of a history entry exist only at pointer
//! version [`POINTER_SCHEMA_VERSION_REPAIRS`]: a binary that predates the version refuses the
//! pointer instead of dropping them on its next write.
use super::{CommitError, CommitPointer, CursorIdentity, valid_stream_key};
use crate::digest::{canonical_sha256_hex, is_lowercase_sha256_hex};
use crate::mapping::OutputIdentity;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The pointer version that introduced `repairs`. The first repair claim of a pipeline raises
/// the pointer to it, and it is never lowered.
pub const POINTER_SCHEMA_VERSION_REPAIRS: u32 = 11;
/// The `schema_version` of a [`RepairEntry`].
pub const REPAIR_ENTRY_SCHEMA_VERSION: u32 = 1;
/// The most entries `repairs.entries` holds, open and complete together.
pub const MAX_REPAIR_ENTRIES: usize = 64;
/// The most serialized bytes one entry may take.
pub const MAX_REPAIR_ENTRY_BYTES: usize = 2304;
/// The longest `live_cursor_at_creation` an entry keeps.
pub const MAX_REPAIR_LIVE_CURSOR_BYTES: usize = 256;
/// The most windows a range may have at the step of any run.
pub const MAX_REPAIR_WINDOWS: u64 = 100_000;

/// How a repair treats rows that the folder already holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RepairDedup {
    /// Write every row the source returns for the range.
    None,
    /// Skip a row whose key the folder already holds.
    SkipExisting,
    /// Skip a row whose key and content digest the folder already holds.
    WhenChanged,
}

impl RepairDedup {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::SkipExisting => "skip_existing",
            Self::WhenChanged => "when_changed",
        }
    }
}

/// `open` while windows remain, `complete` once every window of the range is committed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RepairStatus {
    Open,
    Complete,
}

/// Totals over all runs of a repair, or what one window adds to them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepairCounts {
    pub rows_written: u64,
    pub rows_skipped_existing: u64,
    pub rows_skipped_unchanged: u64,
    pub rows_outside_range: u64,
    pub existing_rows_without_key: u64,
}

impl RepairCounts {
    /// The sum, or `None` when a total would overflow.
    pub fn checked_add(self, other: Self) -> Option<Self> {
        Some(Self {
            rows_written: self.rows_written.checked_add(other.rows_written)?,
            rows_skipped_existing: self
                .rows_skipped_existing
                .checked_add(other.rows_skipped_existing)?,
            rows_skipped_unchanged: self
                .rows_skipped_unchanged
                .checked_add(other.rows_skipped_unchanged)?,
            rows_outside_range: self
                .rows_outside_range
                .checked_add(other.rows_outside_range)?,
            existing_rows_without_key: self
                .existing_rows_without_key
                .checked_add(other.existing_rows_without_key)?,
        })
    }
}

/// Where a repair of a stream with partitions stands: the partition it is reading and how far that
/// partition is done.
///
/// A repair reads the partitions of a stream in the order of their keys, one after another, each
/// through the whole range. Every partition whose key sorts before `partition` is done, `partition`
/// is done through `done_through`, and every partition after it has not begun. The key is the
/// digest the stream's per-partition cursor state uses (`partition_state_key`), so the entry holds
/// no value of a source record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepairPartitionProgress {
    /// The partition's key: 64 lowercase hex digits.
    pub partition: String,
    /// Every window of this partition that ends at or before this instant is committed.
    pub done_through: DateTime<Utc>,
}

/// One repair of the pipeline: its range, its identity and its progress.
///
/// No field holds a value of a source record. `from`, `to` and `done_through` are instants the
/// operator named or window boundaries; `live_cursor_at_creation` is a cursor value the pointer
/// already holds in `cursor_states`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepairEntry {
    pub schema_version: u32,
    /// `r<sequence>`, the handle the commands print and take.
    pub id: String,
    /// The SHA-256 of the canonical JSON of the [`RepairKey`]; two invocations with the same key
    /// mean the same repair.
    pub key: String,
    /// The stream key as the pointer stores it (`cursor_states` and `streams` use the same key): the
    /// JSON tuple of namespace and name, `[null,"items"]`. Commands print its label (`items`).
    pub stream: String,
    /// The first instant of the range. Included.
    pub from: DateTime<Utc>,
    /// The instant the range ends before. Excluded.
    pub to: DateTime<Utc>,
    pub dedup: RepairDedup,
    /// The stream's cursor identity when the repair was created.
    pub cursor_identity: CursorIdentity,
    /// The output identity the repair appends under.
    pub output_identity: OutputIdentity,
    /// The value of `cursor_states[<stream>].value` that the first claim read, as stored.
    pub live_cursor_at_creation: String,
    pub status: RepairStatus,
    /// Every window that ends at or before this instant is committed. It equals `from` before the
    /// first window commits and `to` once the repair is complete.
    pub done_through: DateTime<Utc>,
    /// For a stream with partitions: the partition the repair has reached, and how far it is done.
    /// `done_through` then stays at `from` until the last partition is done, and equals `to` once
    /// the repair is complete. Absent for a stream without partitions and once the repair is complete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_progress: Option<RepairPartitionProgress>,
    pub windows_committed: u64,
    /// The `--step` of the latest run, an ISO 8601 duration. Informational: not part of the key.
    pub last_step: String,
    pub counts: RepairCounts,
    /// The runs this repair has claimed. The next run is `repair-<id>-<runs + 1>`.
    pub runs: u64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
}

/// The `repairs` field of the pointer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Repairs {
    /// The number the next new repair takes. It only grows, so a repair ID and the run IDs made
    /// from it are never reused, even after an entry leaves the pointer.
    pub next_sequence: u64,
    /// The open and complete repairs of the pipeline, by ID. An abandoned repair leaves the map.
    pub entries: BTreeMap<String, RepairEntry>,
}

impl Default for Repairs {
    fn default() -> Self {
        Self::new()
    }
}

impl Repairs {
    /// The field of a pipeline that has never had a repair.
    pub fn new() -> Self {
        Self {
            next_sequence: 1,
            entries: BTreeMap::new(),
        }
    }

    /// Whether the field and every entry keep the rules of the state contract: what the entry
    /// schema says, and what a schema cannot say.
    pub fn is_valid(&self) -> bool {
        if self.next_sequence == 0 || self.entries.len() > MAX_REPAIR_ENTRIES {
            return false;
        }
        let mut keys = std::collections::BTreeSet::new();
        for (id, entry) in &self.entries {
            if id != &entry.id
                || !entry.is_valid()
                || repair_sequence(id).is_none_or(|sequence| sequence >= self.next_sequence)
                || !keys.insert(entry.key.as_str())
            {
                return false;
            }
        }
        let open = self
            .entries
            .values()
            .filter(|entry| entry.status == RepairStatus::Open)
            .collect::<Vec<_>>();
        open.iter().enumerate().all(|(index, left)| {
            open[index + 1..]
                .iter()
                .all(|right| left.stream != right.stream || !left.overlaps(right.from, right.to))
        })
    }

    /// The entry with this key, if any.
    pub fn entry_by_key(&self, key: &str) -> Option<&RepairEntry> {
        self.entries.values().find(|entry| entry.key == key)
    }

    /// The entry with this key, or else the entry a repair written by 0.1.5 holds under the key
    /// `replaces` (see `state_identity_legacy`).
    pub fn entry_by_key_or(&self, key: &str, replaces: Option<&str>) -> Option<&RepairEntry> {
        self.entry_by_key(key)
            .or_else(|| replaces.and_then(|old| self.entry_by_key(old)))
    }
}

impl RepairEntry {
    /// Whether the entry keeps its schema and the rules a schema cannot say.
    pub fn is_valid(&self) -> bool {
        self.schema_version == REPAIR_ENTRY_SCHEMA_VERSION
            && repair_sequence(&self.id).is_some()
            && is_lowercase_sha256_hex(&self.key)
            && valid_stream_key(&self.stream)
            && self.from < self.to
            && self.from <= self.done_through
            && self.done_through <= self.to
            && is_lowercase_sha256_hex(&self.cursor_identity.manifest_sha256)
            && is_lowercase_sha256_hex(&self.cursor_identity.cursor_definition_sha256)
            && self.live_cursor_at_creation.len() <= MAX_REPAIR_LIVE_CURSOR_BYTES
            && self.last_step.starts_with('P')
            && self.runs >= 1
            && self.partition_progress.as_ref().is_none_or(|progress| {
                self.status == RepairStatus::Open
                    && is_lowercase_sha256_hex(&progress.partition)
                    && self.from <= progress.done_through
                    && progress.done_through <= self.to
            })
            && (self.status == RepairStatus::Complete) == (self.done_through == self.to)
            && (self.status == RepairStatus::Complete) == self.completed_at.is_some()
            && serde_json::to_vec(self).is_ok_and(|bytes| bytes.len() <= MAX_REPAIR_ENTRY_BYTES)
    }

    /// Whether `[from, to)` shares an instant with this entry's range.
    pub fn overlaps(&self, from: DateTime<Utc>, to: DateTime<Utc>) -> bool {
        self.from < to && from < self.to
    }
}

impl CommitPointer {
    /// Whether the run that holds the lease is a repair run.
    pub(super) fn repair_run_active(&self) -> bool {
        self.active_run
            .as_ref()
            .is_some_and(|run| run.repair_id.is_some())
    }

    /// Whether the repair state this pointer holds keeps the rules of the state contract: the
    /// field and its entries, a repair run's `active_run` naming an entry and carrying its next
    /// run ID, and every `repair_id` of an inline history entry spelled as an ID.
    pub(super) fn repair_state_is_valid(&self) -> bool {
        if self
            .repairs
            .as_ref()
            .is_some_and(|repairs| !repairs.is_valid())
        {
            return false;
        }
        if self.history.iter().any(|entry| {
            entry
                .repair_id
                .as_deref()
                .is_some_and(|id| repair_sequence(id).is_none())
        }) {
            return false;
        }
        let Some(id) = self
            .active_run
            .as_ref()
            .and_then(|active| active.repair_id.as_deref())
        else {
            return true;
        };
        let Some(active) = &self.active_run else {
            return true;
        };
        self.repairs
            .as_ref()
            .and_then(|repairs| repairs.entries.get(id))
            .is_some_and(|entry| active.run_id == repair_run_id(id, entry.runs))
    }

    /// The entry a repair run holds the lease for, when the active run is a repair run.
    pub fn active_repair(&self) -> Option<&RepairEntry> {
        let id = self.active_run.as_ref()?.repair_id.as_deref()?;
        self.repairs.as_ref()?.entries.get(id)
    }
}

/// The sequence of a repair ID: `r` and a decimal number from 1, without a leading zero, of at
/// most 20 digits.
pub fn repair_sequence(id: &str) -> Option<u64> {
    let digits = id.strip_prefix('r')?;
    if digits.is_empty()
        || digits.len() > 20
        || digits.starts_with('0')
        || !digits.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    digits.parse().ok()
}

/// The ID of the repair that takes `sequence`.
pub fn repair_id(sequence: u64) -> String {
    format!("r{sequence}")
}

/// The ID of the nth run of a repair: `repair-<id>-<n>`.
pub fn repair_run_id(id: &str, run: u64) -> String {
    format!("repair-{id}-{run}")
}

/// The repair a run ID names, when it has the form of [`repair_run_id`].
pub fn repair_of_run_id(run_id: &str) -> Option<&str> {
    let rest = run_id.strip_prefix("repair-")?;
    let (id, run) = rest.rsplit_once('-')?;
    (repair_sequence(id).is_some() && run.parse::<u64>().is_ok_and(|run| run >= 1)).then_some(id)
}

/// What makes two invocations one repair: the explicit range, the deduplication, the stream's
/// cursor identity and its output identity. `--step`, limits and resources are not part of it.
///
/// Of the cursor identity only the digest of the cursor meaning is in the key: an edit of the
/// manifest that leaves what the stored cursor means alone (authentication, requests, pagination,
/// the manifest version) gives the same key, so an open repair goes on after it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RepairKey<'a> {
    pub pipeline_id: &'a str,
    pub stream: &'a str,
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    pub dedup: RepairDedup,
    #[serde(serialize_with = "cursor_meaning_only")]
    pub cursor_identity: &'a CursorIdentity,
    pub output_identity: &'a OutputIdentity,
}

fn cursor_meaning_only<S: serde::Serializer>(
    identity: &&CursorIdentity,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    use serde::ser::SerializeStruct;
    let mut state = serializer.serialize_struct("CursorIdentity", 1)?;
    state.serialize_field(
        "cursor_definition_sha256",
        &identity.cursor_definition_sha256,
    )?;
    state.end()
}

impl RepairKey<'_> {
    /// The SHA-256 of the canonical JSON (RFC 8785) of the key, as 64 lowercase hex digits.
    ///
    /// # Errors
    /// `InvalidPreparedOutput` when the key cannot be written as canonical JSON.
    pub fn digest(&self) -> Result<String, CommitError> {
        canonical_sha256_hex(self).map_err(|_| CommitError::InvalidPreparedOutput)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commit/repair/tests.rs"]
mod tests;
