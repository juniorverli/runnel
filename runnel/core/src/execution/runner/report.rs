//! Run observations and bounded partition-state eviction reporting.
use crate::execution::{NulledValues, SchemaValidation, SourceSchemaObservation};
use std::collections::{BTreeMap, BTreeSet};

pub const PARTITION_STATE_EVICTION_WARNING: &str = "Partition cursor states exceeded the size bound and were evicted. These partitions may be read again from the start; append can contain duplicates. Use append_deduped with stable primary keys when repeated records must be collapsed.";

/// Records of one stream whose cursor value was dated after the cursor's ceiling (the earlier of
/// the window end and the run's clock): what `incremental.beyond` did with them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CursorBeyondCeiling {
    /// The closed name of what the stream does with such a record: `clamp`, `drop` or `fail`.
    pub action: &'static str,
    /// How many records were dated after the ceiling.
    pub records: usize,
    /// The ceiling.
    pub ceiling: chrono::DateTime<chrono::Utc>,
    /// The latest date any of those records carried.
    pub observed_max: chrono::DateTime<chrono::Utc>,
}

impl CursorBeyondCeiling {
    /// Add what another call saw for the same stream: the counts add, the ceiling is the latest
    /// one and the observed date the furthest.
    pub fn merge(&mut self, other: Self) {
        self.records = self.records.saturating_add(other.records);
        self.ceiling = self.ceiling.max(other.ceiling);
        self.observed_max = self.observed_max.max(other.observed_max);
    }
}

/// Per-partition cursor entries one run evicted to keep the state within
/// [`crate::commit::MAX_CURSOR_STATE_BYTES`], by why each went.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct PartitionEvictions {
    /// Entries of partitions this run did not resolve (gone from the parent). Dropping one
    /// loses a cursor the stream may still need: the partition is read again from the start date.
    pub unresolved: usize,
    /// Entries of resolved partitions with the oldest cursor, dropped after the unresolved ones
    /// were not enough.
    pub oldest: usize,
    /// The size in bytes of the state that was kept, when anything was evicted; 0 otherwise.
    pub state_bytes: usize,
}

impl PartitionEvictions {
    /// Every entry evicted, whatever the reason.
    pub fn total(&self) -> usize {
        self.unresolved.saturating_add(self.oldest)
    }

    /// Add what another call evicted for the same stream. The size kept is the latest non-zero one.
    pub fn merge(&mut self, other: Self) {
        self.unresolved = self.unresolved.saturating_add(other.unresolved);
        self.oldest = self.oldest.saturating_add(other.oldest);
        if other.total() > 0 {
            self.state_bytes = other.state_bytes;
        }
    }
}

/// What one run of a repair did: the windows it committed and the rows it counted, which are the
/// run's own share of the entry's totals.
#[derive(Clone, Default, Debug, PartialEq, Eq, serde::Serialize)]
pub struct RepairRunReport {
    /// The repair's ID in the commit pointer.
    pub repair_id: String,
    /// The run's ID.
    pub run_id: String,
    /// Windows this run read to their end, committed or carried to the run's last commit.
    pub windows: u64,
    pub counts: crate::commit::RepairCounts,
    /// Every window that ends at or before this instant is committed. `None` until the first
    /// window is.
    pub done_through: Option<chrono::DateTime<chrono::Utc>>,
    /// Why the run ended before the end of the range, when it did and did not fail.
    pub stopped: Option<RepairStop>,
}

/// Why a repair run ended without reading every window of its range and without failing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RepairStop {
    /// The run's window limit (`--max-partitions`) was reached.
    WindowLimit,
    /// The run's deadline (`--deadline-seconds`) was reached between two windows.
    Deadline,
    /// A live run asked for the pipeline.
    Yield,
}

#[derive(Clone, Default, Debug, serde::Serialize)]
pub struct ExecutionReport {
    pub requests: usize,
    pub pages: usize,
    pub records: usize,
    pub response_bytes: usize,
    /// Peak retained Avro/Parquet buffer estimate, including consuming completion.
    pub destination_buffer_peak_bytes: usize,
    pub partitions: usize,
    pub retries: usize,
    /// Times a credential of a token pool was rate limited and rested until its reset.
    #[serde(skip_serializing_if = "is_zero")]
    pub credentials_rested: usize,
    /// The config keys of the token pool credentials an authentication failure took out of the
    /// run. A key, never a value.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub credentials_removed: Vec<String>,
    /// Number of per-partition cursor entries evicted to respect the state bound.
    pub partition_states_evicted: usize,
    /// Safe source indexes only; raw partition identifiers are never reported.
    pub partition_states_evicted_by_stream: BTreeMap<usize, usize>,
    /// The same evictions by reason, for the event and the counter; not part of the report's
    /// serialized form.
    #[serde(skip)]
    pub partition_evictions_by_stream: BTreeMap<usize, PartitionEvictions>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition_state_warning: Option<&'static str>,
    /// What each stream's records dated after the cursor's ceiling met, by source index; for the
    /// event and the counter, not part of the report's serialized form.
    #[serde(skip)]
    pub cursor_beyond_by_stream: BTreeMap<usize, CursorBeyondCeiling>,
    /// Responses a `response_filter` of `IGNORE` dropped at the first page of a read (a partition
    /// or a window skipped with no record), all streams together. A response ignored after
    /// pagination started fails the read and is not counted here (see
    /// [`crate::execution::RecordSink::response_ignored`]).
    #[serde(skip_serializing_if = "is_zero")]
    pub ignored_responses: usize,
    /// The same responses by source index, then by the class of their status (`4xx`), for the
    /// event and the counter. Safe source indexes only; no partition key or value is kept.
    #[serde(skip)]
    pub ignored_responses_by_stream: BTreeMap<usize, BTreeMap<&'static str, usize>>,
    /// The status of the response the last `IGNORE` rule dropped, until the read takes it. `None`
    /// when that response is one the run counts elsewhere (a `304` to a conditional request).
    #[serde(skip)]
    pub(crate) last_ignored_status: Option<u16>,
    pub incomplete_sampling: bool,
    /// A checkpointed stream read the windows its run could hold and left the rest for the
    /// next run, which continues from this run's cursor.
    pub windows_remaining: bool,
    /// The streams that stopped opening request windows at the run's soft stop
    /// (`limits.soft_stop`), by source index, with the windows each left for the next run. Not
    /// part of the report's serialized form: `windows_remaining` says the same to a reader.
    #[serde(skip)]
    pub(crate) soft_stops: BTreeMap<usize, usize>,
    /// What a repair run did. Absent for every other run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repair: Option<RepairRunReport>,
    /// The object sink still holds part of a window that stopped at a run limit.
    #[serde(skip)]
    pub(crate) discard_checkpoint_tail: bool,
    pub checked_streams: usize,
    pub schemas_validated: usize,
    /// Safe source indexes; source values are never included.
    pub source_schema_observations: BTreeMap<usize, SourceSchemaObservation>,
    /// The values the mapper wrote as null, by source index: counters and declared field names
    /// only. Not persisted; see [`Self::schema_validations`].
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub nulled_values: BTreeMap<usize, NulledValues>,
    /// How many values the stream's normalization (`schema_normalization: default`) converted to
    /// the declared type, by source index. A count, never a value.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub coerced_values: BTreeMap<usize, usize>,
    /// The fields the records of the commit unit each stream is reading carried that its schema
    /// does not declare, by source index. Names only; taken when the unit ends. Never serialized.
    #[serde(skip)]
    pub(crate) undeclared_fields: BTreeMap<usize, crate::schema_drift::UndeclaredFields>,
    /// Async provider jobs deleted after successful read extraction or
    /// destination publication.
    pub async_jobs_deleted: usize,
    /// Best-effort async provider cleanup failures after the owning operation.
    pub async_job_delete_failures: usize,
    /// Runtime branch chosen for each selected StateDelegatingStream.
    pub state_delegations: BTreeMap<usize, String>,
    /// What each stream's files did, by source index: files by status and the bytes stored.
    /// Absent unless a stream landed files.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub files: BTreeMap<usize, crate::execution::FileStreamReport>,
    /// What each stream's `partition_retry` did, by source index. Counts only.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub partition_retries: BTreeMap<usize, crate::partition_retry::PartitionRetryReport>,
    /// What the partition being read gave so far, for `partition_retry`. Never serialized.
    #[serde(skip)]
    pub(crate) partition_watch: Option<crate::partition_retry::PartitionWatch>,
    /// The streams whose read ended on a `304 Not Modified`, by name: the source had nothing new
    /// since the last commit, and the run read no record of them.
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub not_modified: BTreeSet<String>,
    /// The validators of the `200` response each conditional stream read, by source index. The
    /// commit stores them with the stream's cursor. Never serialized.
    #[serde(skip)]
    pub(crate) http_validators: BTreeMap<usize, crate::commit::HttpValidators>,
    /// What the run's shared memory budget saw: estimated retained bytes, never RSS. Serialized
    /// as `memory_estimate` so a reader cannot take it for the process or cgroup figure, which
    /// have their own names (`process_peak_rss_kib`, the cgroup's `memory.peak`).
    #[serde(rename = "memory_estimate")]
    pub memory: crate::execution::MemoryMetrics,
}

fn is_zero(count: &usize) -> bool {
    *count == 0
}

/// The class of an HTTP status as a closed label: `1xx` to `5xx`, or `other` for a code outside
/// that range. The label of the event and the counter of an ignored response.
pub(in crate::execution) fn status_class(status: u16) -> &'static str {
    match status {
        100..=199 => "1xx",
        200..=299 => "2xx",
        300..=399 => "3xx",
        400..=499 => "4xx",
        500..=599 => "5xx",
        _ => "other",
    }
}

impl ExecutionReport {
    /// Add what a worker's token pools saw to the run's report.
    pub(in crate::execution) fn merge_credentials(&mut self, other: &Self) {
        self.credentials_rested += other.credentials_rested;
        for label in &other.credentials_removed {
            if !self.credentials_removed.contains(label) {
                self.credentials_removed.push(label.clone());
            }
        }
    }

    /// Add what a worker's conditional streams saw: the streams that answered `304` and the
    /// validators of the ones that answered `200`.
    pub(in crate::execution) fn merge_conditional(&mut self, other: &Self) {
        self.not_modified.extend(other.not_modified.iter().cloned());
        self.http_validators.extend(
            other
                .http_validators
                .iter()
                .map(|(index, validators)| (*index, validators.clone())),
        );
    }

    /// Add what a worker's reads saw of ignored responses.
    pub(in crate::execution) fn merge_ignored(&mut self, other: &Self) {
        self.ignored_responses = self
            .ignored_responses
            .saturating_add(other.ignored_responses);
        for (stream, classes) in &other.ignored_responses_by_stream {
            let mine = self.ignored_responses_by_stream.entry(*stream).or_default();
            for (class, count) in classes {
                let total = mine.entry(*class).or_default();
                *total = total.saturating_add(*count);
            }
        }
    }

    /// Count one response an `IGNORE` rule dropped at the first page of a read of `stream`. The
    /// class is that of [`status_class`].
    pub(in crate::execution) fn record_ignored_response(
        &mut self,
        stream: usize,
        class: &'static str,
    ) {
        self.ignored_responses = self.ignored_responses.saturating_add(1);
        let total = self
            .ignored_responses_by_stream
            .entry(stream)
            .or_default()
            .entry(class)
            .or_default();
        *total = total.saturating_add(1);
    }

    /// Add what a worker observed of the records' schema: the counts of the source schema
    /// observation and the values its normalization converted.
    pub(in crate::execution) fn merge_schema_observations(&mut self, other: &Self) {
        for (&stream, &observation) in &other.source_schema_observations {
            self.source_schema_observations
                .entry(stream)
                .or_default()
                .merge(observation);
        }
        for (&stream, &count) in &other.coerced_values {
            let total = self.coerced_values.entry(stream).or_default();
            *total = total.saturating_add(count);
        }
    }

    pub(in crate::execution) fn record_cursor_beyond(
        &mut self,
        stream: usize,
        beyond: CursorBeyondCeiling,
    ) {
        if beyond.records == 0 {
            return;
        }
        match self.cursor_beyond_by_stream.entry(stream) {
            std::collections::btree_map::Entry::Occupied(mut seen) => seen.get_mut().merge(beyond),
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert(beyond);
            }
        }
    }

    pub(in crate::execution) fn merge_nulled_values(
        &mut self,
        nulled: &BTreeMap<usize, NulledValues>,
    ) {
        for (stream, values) in nulled {
            self.nulled_values.entry(*stream).or_default().merge(values);
        }
    }

    /// What the run validated of each stream so far: its source observation and the values the
    /// mapper wrote as null.
    #[must_use]
    pub fn schema_validations(&self) -> BTreeMap<usize, SchemaValidation> {
        self.source_schema_observations
            .keys()
            .chain(self.nulled_values.keys())
            .map(|stream| {
                (
                    *stream,
                    SchemaValidation::of(
                        self.source_schema_observations.get(stream).copied(),
                        self.nulled_values.get(stream),
                    ),
                )
            })
            .collect()
    }

    pub(in crate::execution) fn record_partition_evictions(
        &mut self,
        stream: usize,
        evictions: PartitionEvictions,
    ) {
        let count = evictions.total();
        if count == 0 {
            return;
        }
        self.partition_states_evicted = self.partition_states_evicted.saturating_add(count);
        self.partition_state_warning = Some(PARTITION_STATE_EVICTION_WARNING);
        let total = self
            .partition_states_evicted_by_stream
            .entry(stream)
            .or_default();
        *total = total.saturating_add(count);
        self.partition_evictions_by_stream
            .entry(stream)
            .or_default()
            .merge(evictions);
    }
}
