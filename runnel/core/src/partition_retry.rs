//! Retry of the child partitions that were not ready (see
//! `docs/architecture/survey-memos-retry-2026-11-21.md`).
//!
//! A child stream read once per parent record (`incremental_dependency`) moves its parent floor past
//! a partition that gave no row, so a memo that answered 202 is never asked for again. A
//! connection stream entry that declares `partition_retry` keeps such partitions in an owed set, and
//! later runs read them again until they land or their `retention` ends.
//!
//! The owed set lives in the child's committed per-partition cursor state, under the reserved key
//! [`owed_state_key`]. It is published by the same pointer CAS as the rows, so a run that fails
//! publishes neither. This module holds the configuration, the stored form and the bookkeeping of
//! one run ([`OwedLedger`]); the runner decides what a partition's read gave.
use crate::diagnostics::{Diagnostic, diagnostic};
use crate::execution::ExecutionError;
use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

/// The stream field of a connection that turns the retry on.
pub const PARTITION_RETRY_FIELD: &str = "partition_retry";
/// The fields of a `partition_retry` block, in the order the schema lists them.
pub const PARTITION_RETRY_FIELDS: &[&str] = &[
    "retention",
    "max_retries_per_run",
    "max_entries",
    "initial_backoff",
    "max_backoff",
    "accepted_reprobe",
    "max_attempts",
    "fast_attempts",
];

pub const DEFAULT_RETENTION: TimeDelta = TimeDelta::hours(24);
pub const DEFAULT_MAX_RETRIES_PER_RUN: u32 = 50;
pub const DEFAULT_MAX_ENTRIES: usize = 200;
pub const DEFAULT_INITIAL_BACKOFF: TimeDelta = TimeDelta::minutes(1);
pub const DEFAULT_MAX_BACKOFF: TimeDelta = TimeDelta::hours(1);
/// Bounds of the settings, as the schema states them.
pub const MIN_RETENTION: TimeDelta = TimeDelta::minutes(1);
pub const MAX_RETENTION: TimeDelta = TimeDelta::days(7);
pub const MAX_RETRIES_PER_RUN_LIMIT: u64 = 10_000;
pub const MAX_ENTRIES_LIMIT: u64 = 1_000;
/// Bounds of `max_attempts`: the first read counts, so the least that retries at all is two.
pub const MIN_MAX_ATTEMPTS: u64 = 2;
pub const MAX_ATTEMPTS_LIMIT: u64 = 1_000;
/// Bounds of `fast_attempts`.
pub const FAST_ATTEMPTS_LIMIT: u64 = 100;
pub const MIN_BACKOFF: TimeDelta = TimeDelta::seconds(1);
pub const MAX_BACKOFF_LIMIT: TimeDelta = TimeDelta::days(1);
/// The owed set's share of the 64 KiB per-stream cursor state.
pub const MAX_OWED_BYTES: usize = 32_768;
/// The largest partition, as JSON, the set stores.
pub const MAX_OWED_PARTITION_BYTES: usize = 512;
/// The version of the stored owed set.
pub const OWED_STATE_VERSION: u64 = 1;
/// Doublings of the backoff past which it is `max_backoff` whatever the attempt.
const MAX_BACKOFF_DOUBLINGS: u32 = 30;

const CODE_CONFIG: &str = "RNL-PARTITION-RETRY-CONFIG-INVALID";
/// The code of a stream whose shape the retry does not cover.
pub const CODE_UNSUPPORTED: &str = "RNL-PARTITION-RETRY-UNSUPPORTED";

/// A stream's `partition_retry` block, validated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PartitionRetryConfig {
    /// How long after its first sighting a partition is still asked for.
    pub retention: TimeDelta,
    /// Owed partitions one run reads again, at most.
    pub max_retries_per_run: u32,
    /// Owed partitions the set holds, at most.
    pub max_entries: usize,
    pub initial_backoff: TimeDelta,
    pub max_backoff: TimeDelta,
    /// Minimum wait before one in-run re-probe of an HTTP 202 response.
    pub accepted_reprobe: Option<TimeDelta>,
    /// Reads of one partition after which it leaves the set unsettled (`attempts`), the first
    /// read included. `None` keeps it until `retention`.
    pub max_attempts: Option<u32>,
    /// The first this many waits are `initial_backoff` each; the wait doubles only after them.
    /// `None` is one, the plain doubling from the first wait.
    pub fast_attempts: Option<u32>,
}

impl Default for PartitionRetryConfig {
    fn default() -> Self {
        Self {
            retention: DEFAULT_RETENTION,
            max_retries_per_run: DEFAULT_MAX_RETRIES_PER_RUN,
            max_entries: DEFAULT_MAX_ENTRIES,
            initial_backoff: DEFAULT_INITIAL_BACKOFF,
            max_backoff: DEFAULT_MAX_BACKOFF,
            accepted_reprobe: None,
            max_attempts: None,
            fast_attempts: None,
        }
    }
}

fn config_error(path: &str, message: &'static str) -> Diagnostic {
    diagnostic(CODE_CONFIG, "connection", path, message)
}

/// An ISO 8601 span in `low..=high`, or `default` when the field is absent.
fn span(
    object: &Map<String, Value>,
    key: &str,
    (low, high): (TimeDelta, TimeDelta),
    default: TimeDelta,
    path: &str,
    errors: &mut Vec<Diagnostic>,
) -> Option<TimeDelta> {
    let Some(value) = object.get(key) else {
        return Some(default);
    };
    let read = value
        .as_str()
        .and_then(|text| crate::time::fixed_span(text, false).ok())
        .filter(|span| (low..=high).contains(span));
    if read.is_none() {
        errors.push(config_error(
            &format!("{path}/{key}"),
            "This partition_retry value must be an ISO 8601 duration such as PT1M, inside the range the schema gives.",
        ));
    }
    read
}

/// A whole number in `1..=high`, or `default` when the field is absent.
fn count(
    object: &Map<String, Value>,
    key: &str,
    high: u64,
    default: u64,
    path: &str,
    errors: &mut Vec<Diagnostic>,
) -> Option<u64> {
    let Some(value) = object.get(key) else {
        return Some(default);
    };
    let read = value.as_u64().filter(|number| (1..=high).contains(number));
    if read.is_none() {
        errors.push(config_error(
            &format!("{path}/{key}"),
            "This partition_retry value must be a whole number inside the range the schema gives.",
        ));
    }
    read
}

impl PartitionRetryConfig {
    /// Read the `partition_retry` block found at `path` (for example `/streams/0/partition_retry`).
    ///
    /// # Errors
    /// Every violation, each at the path of the offending field.
    pub fn parse(value: &Value, path: &str) -> Result<Self, Vec<Diagnostic>> {
        let Some(object) = value.as_object() else {
            return Err(vec![config_error(
                path,
                "partition_retry must be an object.",
            )]);
        };
        let mut errors = Vec::new();
        for key in object
            .keys()
            .filter(|key| !PARTITION_RETRY_FIELDS.contains(&key.as_str()))
        {
            errors.push(config_error(
                &format!("{path}/{}", key.replace('~', "~0").replace('/', "~1")),
                "partition_retry does not take this field.",
            ));
        }
        let retention = span(
            object,
            "retention",
            (MIN_RETENTION, MAX_RETENTION),
            DEFAULT_RETENTION,
            path,
            &mut errors,
        );
        let retries = count(
            object,
            "max_retries_per_run",
            MAX_RETRIES_PER_RUN_LIMIT,
            u64::from(DEFAULT_MAX_RETRIES_PER_RUN),
            path,
            &mut errors,
        );
        let entries = count(
            object,
            "max_entries",
            MAX_ENTRIES_LIMIT,
            DEFAULT_MAX_ENTRIES as u64,
            path,
            &mut errors,
        );
        let bounds = (MIN_BACKOFF, MAX_BACKOFF_LIMIT);
        let initial = span(
            object,
            "initial_backoff",
            bounds,
            DEFAULT_INITIAL_BACKOFF,
            path,
            &mut errors,
        );
        let max = span(
            object,
            "max_backoff",
            bounds,
            DEFAULT_MAX_BACKOFF,
            path,
            &mut errors,
        );
        if let (Some(initial), Some(max)) = (initial, max)
            && initial > max
        {
            errors.push(config_error(
                &format!("{path}/initial_backoff"),
                "initial_backoff must not exceed max_backoff.",
            ));
        }
        let accepted_reprobe = object
            .contains_key("accepted_reprobe")
            .then(|| {
                span(
                    object,
                    "accepted_reprobe",
                    (MIN_BACKOFF, TimeDelta::minutes(1)),
                    TimeDelta::seconds(10),
                    path,
                    &mut errors,
                )
            })
            .flatten();
        let max_attempts = match object.get("max_attempts") {
            None => None,
            Some(value) => {
                let read = value
                    .as_u64()
                    .filter(|number| (MIN_MAX_ATTEMPTS..=MAX_ATTEMPTS_LIMIT).contains(number));
                if read.is_none() {
                    errors.push(config_error(
                        &format!("{path}/max_attempts"),
                        "This partition_retry value must be a whole number inside the range the schema gives.",
                    ));
                }
                read
            }
        };
        let fast_attempts = object
            .contains_key("fast_attempts")
            .then(|| {
                count(
                    object,
                    "fast_attempts",
                    FAST_ATTEMPTS_LIMIT,
                    1,
                    path,
                    &mut errors,
                )
            })
            .flatten();
        match (retention, retries, entries, initial, max) {
            (Some(retention), Some(retries), Some(entries), Some(initial), Some(max))
                if errors.is_empty() =>
            {
                Ok(Self {
                    retention,
                    max_retries_per_run: u32::try_from(retries).unwrap_or(u32::MAX),
                    max_entries: usize::try_from(entries).unwrap_or(usize::MAX),
                    initial_backoff: initial,
                    max_backoff: max,
                    accepted_reprobe,
                    max_attempts: max_attempts.and_then(|number| u32::try_from(number).ok()),
                    fast_attempts: fast_attempts.and_then(|number| u32::try_from(number).ok()),
                })
            }
            _ => Err(errors),
        }
    }

    /// The wait before the next attempt of a partition tried `attempts` times: `initial_backoff`
    /// for the first `fast_attempts` waits (one by default), then doubled for each attempt after
    /// them, at most `max_backoff`.
    #[must_use]
    pub fn backoff(&self, attempts: u32) -> TimeDelta {
        let doublings = attempts
            .saturating_sub(self.fast_attempts.unwrap_or(1))
            .min(MAX_BACKOFF_DOUBLINGS);
        self.initial_backoff
            .checked_mul(1 << doublings)
            .map_or(self.max_backoff, |wait| wait.min(self.max_backoff))
    }
}

/// Validate the `partition_retry` block of one connection stream selection, appending diagnostics.
pub(crate) fn check_selection(selection: &Value, path: &str, errors: &mut Vec<Diagnostic>) {
    if let Some(block) = selection.get(PARTITION_RETRY_FIELD)
        && let Err(found) =
            PartitionRetryConfig::parse(block, &format!("{path}/{PARTITION_RETRY_FIELD}"))
    {
        errors.extend(found);
    }
}

/// The key, in a child's per-partition cursor state, of its owed set: a digest like a partition
/// key, never one (a partition key digests a partition object).
#[must_use]
pub fn owed_state_key(stream_key: &str) -> String {
    hex::encode(<sha2::Sha256 as sha2::Digest>::digest(
        format!("runnel-partition-retry:{stream_key}").as_bytes(),
    ))
}

/// Why a partition is owed, as the stored set and the reports spell it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum OwedReason {
    /// The read gave no row: a 202 (still preparing), an empty list, or only records the stream's
    /// filter dropped.
    NotReady,
    /// A row's file was `deferred` (a run cap, the deadline or an open circuit).
    Deferred,
    /// A row's file was `failed` (rate limited, 5xx, timeout, truncated).
    Failed,
    /// A row's presigned link had expired.
    Expired,
    /// A row had no download link yet.
    NoUrl,
}

impl OwedReason {
    const ALL: [Self; 5] = [
        Self::NotReady,
        Self::Deferred,
        Self::Failed,
        Self::Expired,
        Self::NoUrl,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotReady => "not_ready",
            Self::Deferred => "deferred",
            Self::Failed => "failed",
            Self::Expired => "expired",
            Self::NoUrl => "no_url",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|reason| reason.as_str() == text)
    }

    /// The reason a row's file outcome (`_runnel_file_status`, `_runnel_file_reason`) makes its
    /// partition owed; `None` when the file is settled (landed, gone or refused for good).
    #[must_use]
    pub fn of_file(status: &str, reason: Option<&str>) -> Option<Self> {
        match (status, reason) {
            ("deferred", _) => Some(Self::Deferred),
            ("failed", _) => Some(Self::Failed),
            ("expired", _) => Some(Self::Expired),
            ("skipped", Some("no_url")) => Some(Self::NoUrl),
            _ => None,
        }
    }
}

/// Why an owed partition left the set without landing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DropReason {
    /// Its first sighting is older than `retention`.
    Retention,
    /// The set was over `max_entries` or its byte share, or the partition is too large to store.
    Overflow,
    /// It was read `max_attempts` times and is still owed.
    Attempts,
    /// The source no longer holds it (an ignored response, such as a 404).
    Gone,
    /// The stream no longer declares `partition_retry`.
    Disabled,
}

impl DropReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Retention => "retention",
            Self::Overflow => "overflow",
            Self::Attempts => "attempts",
            Self::Gone => "gone",
            Self::Disabled => "disabled",
        }
    }
}

/// What reading one partition gave.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionOutcome {
    /// Rows, every file settled.
    Settled,
    /// The source ignored the request (a 404): the partition is gone.
    Gone,
    Owed(OwedReason),
}

/// What the partition a run is reading gave so far: its rows, a file that leaves it owed, and
/// whether the source ignored a request of it.
#[derive(Clone, Debug, Default)]
pub(crate) struct PartitionWatch {
    /// The stream being read, by source index.
    pub(crate) index: usize,
    pub(crate) retrying: bool,
    pub(crate) rows: usize,
    pub(crate) owed: Option<OwedReason>,
    pub(crate) ignored: bool,
    pub(crate) accepted: bool,
}

impl PartitionWatch {
    /// What the partition gave: owed when a file is, or when no row came and the source did not
    /// ignore it; gone when no row came and it did; settled otherwise.
    pub(crate) fn outcome(&self) -> PartitionOutcome {
        match (self.owed, self.rows, self.ignored) {
            (Some(reason), _, _) => PartitionOutcome::Owed(reason),
            (None, 0, true) => PartitionOutcome::Gone,
            (None, 0, false) => PartitionOutcome::Owed(OwedReason::NotReady),
            (None, _, _) => PartitionOutcome::Settled,
        }
    }
}

/// One owed partition, as stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwedEntry {
    /// The partition the run reads again: the router's field and the parent key.
    pub partition: Map<String, Value>,
    pub first_seen: DateTime<Utc>,
    /// Reads so far, the first included.
    pub attempts: u32,
    pub next_attempt: DateTime<Utc>,
    pub reason: OwedReason,
}

const ENTRY_FIELDS: [&str; 5] = [
    "partition",
    "first_seen",
    "attempts",
    "next_attempt",
    "reason",
];

fn utc(value: &Value) -> Option<DateTime<Utc>> {
    let text = value.as_str().filter(|text| text.len() <= 40)?;
    let at = DateTime::parse_from_rfc3339(text).ok()?;
    (at.offset().local_minus_utc() == 0).then(|| at.with_timezone(&Utc))
}

fn json_len(value: &impl serde::Serialize) -> usize {
    serde_json::to_vec(value).map_or(usize::MAX, |bytes| bytes.len())
}

impl OwedEntry {
    fn decode(value: &Value) -> Option<Self> {
        let object = value.as_object()?;
        if object.len() != ENTRY_FIELDS.len()
            || !object
                .keys()
                .all(|key| ENTRY_FIELDS.contains(&key.as_str()))
        {
            return None;
        }
        let partition = object["partition"]
            .as_object()
            .filter(|partition| {
                !partition.is_empty() && json_len(partition) <= MAX_OWED_PARTITION_BYTES
            })?
            .clone();
        Some(Self {
            partition,
            first_seen: utc(&object["first_seen"])?,
            attempts: object["attempts"]
                .as_u64()
                .and_then(|attempts| u32::try_from(attempts).ok())
                .filter(|attempts| *attempts > 0)?,
            next_attempt: utc(&object["next_attempt"])?,
            reason: object["reason"].as_str().and_then(OwedReason::parse)?,
        })
    }

    fn encode(&self) -> Value {
        let at =
            |at: DateTime<Utc>| Value::from(at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
        serde_json::json!({
            "partition": self.partition,
            "first_seen": at(self.first_seen),
            "attempts": self.attempts,
            "next_attempt": at(self.next_attempt),
            "reason": self.reason.as_str(),
        })
    }
}

/// The owed set stored under [`owed_state_key`]; `None` when it is not one this version wrote.
#[must_use]
pub fn decode_owed(value: &Value) -> Option<Vec<OwedEntry>> {
    let object = value.as_object()?;
    if object.len() != 2
        || object.get("version").and_then(Value::as_u64) != Some(OWED_STATE_VERSION)
        || json_len(value) > MAX_OWED_BYTES
    {
        return None;
    }
    let owed = object.get("owed")?.as_array()?;
    if owed.len() as u64 > MAX_ENTRIES_LIMIT {
        return None;
    }
    owed.iter().map(OwedEntry::decode).collect()
}

/// The stored form of `entries`.
#[must_use]
pub fn encode_owed(entries: &[OwedEntry]) -> Value {
    serde_json::json!({
        "version": OWED_STATE_VERSION,
        "owed": entries.iter().map(OwedEntry::encode).collect::<Vec<_>>(),
    })
}

/// What a stream's retry did in a run. Counts only: no partition value.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PartitionRetryReport {
    /// Owed partitions read again (by the retry pass, or because the parent listed them again).
    pub retried: u64,
    /// Owed partitions that gave rows with settled files.
    pub landed_late: u64,
    /// Partitions that became owed in this run.
    pub owed: u64,
    /// Owed partitions due but left for a later run: past `max_retries_per_run`, or the run's
    /// request or time budget ran low.
    pub postponed: u64,
    /// The set's size after the run.
    pub pending: u64,
    /// Owed partitions that left the set without landing, by [`DropReason::as_str`].
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub dropped: BTreeMap<String, u64>,
}

impl PartitionRetryReport {
    fn drop_one(&mut self, reason: DropReason) {
        *self.dropped.entry(reason.as_str().to_owned()).or_default() += 1;
    }

    /// Whether the run had anything to report.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// Every count as `(outcome, count)`, the drops as `dropped_<reason>`, skipping zeros: the
    /// closed names the metrics counter takes.
    #[must_use]
    pub fn outcomes(&self) -> Vec<(&'static str, u64)> {
        let mut outcomes = vec![
            ("retried", self.retried),
            ("landed_late", self.landed_late),
            ("owed", self.owed),
            ("postponed", self.postponed),
        ];
        for reason in [
            DropReason::Retention,
            DropReason::Overflow,
            DropReason::Attempts,
            DropReason::Gone,
            DropReason::Disabled,
        ] {
            let name = match reason {
                DropReason::Retention => "dropped_retention",
                DropReason::Overflow => "dropped_overflow",
                DropReason::Attempts => "dropped_attempts",
                DropReason::Gone => "dropped_gone",
                DropReason::Disabled => "dropped_disabled",
            };
            outcomes.push((
                name,
                self.dropped.get(reason.as_str()).copied().unwrap_or(0),
            ));
        }
        outcomes.retain(|(_, count)| *count > 0);
        outcomes
    }

    /// The report of a stream whose committed set is dropped because the stream no longer retries.
    #[must_use]
    pub fn disabled(entries: usize) -> Self {
        let mut report = Self::default();
        if entries > 0 {
            report
                .dropped
                .insert(DropReason::Disabled.as_str().to_owned(), entries as u64);
        }
        report
    }
}

/// The owed set of one stream during one run, keyed by partition state key.
#[derive(Debug)]
pub struct OwedLedger {
    config: PartitionRetryConfig,
    entries: BTreeMap<String, OwedEntry>,
    /// Partitions read in this run: the retry pass does not read them again.
    read: BTreeSet<String>,
    report: PartitionRetryReport,
}

impl OwedLedger {
    /// The committed set, each entry with its partition state key. An entry whose first sighting is
    /// older than `retention` at `now` is dropped here, before any request.
    #[must_use]
    pub fn new(
        config: PartitionRetryConfig,
        committed: impl IntoIterator<Item = (String, OwedEntry)>,
        now: DateTime<Utc>,
    ) -> Self {
        let mut ledger = Self {
            config,
            entries: BTreeMap::new(),
            read: BTreeSet::new(),
            report: PartitionRetryReport::default(),
        };
        for (key, entry) in committed {
            if now.signed_duration_since(entry.first_seen) >= config.retention {
                ledger.report.drop_one(DropReason::Retention);
            } else {
                ledger.entries.insert(key, entry);
            }
        }
        ledger
    }

    /// The owed partitions the retry pass reads now: due, not read in this run, the earliest due
    /// first (then the oldest), at most `max_retries_per_run`. The due entries past that cap are
    /// counted `postponed`.
    pub fn due(&mut self, now: DateTime<Utc>) -> Vec<(String, Map<String, Value>)> {
        let mut due = self
            .entries
            .iter()
            .filter(|(key, entry)| entry.next_attempt <= now && !self.read.contains(*key))
            .map(|(key, entry)| (entry.next_attempt, entry.first_seen, key.clone()))
            .collect::<Vec<_>>();
        due.sort();
        let cap = usize::try_from(self.config.max_retries_per_run).unwrap_or(usize::MAX);
        self.report.postponed += due.len().saturating_sub(cap) as u64;
        due.into_iter()
            .take(cap)
            .map(|(_, _, key)| {
                let partition = self.entries[&key].partition.clone();
                (key, partition)
            })
            .collect()
    }

    pub(crate) fn was_read(&self, key: &str) -> bool {
        self.read.contains(key)
    }

    pub(crate) fn report(&self) -> &PartitionRetryReport {
        &self.report
    }

    /// Count `count` due partitions the run left for later (its budget ran low).
    pub fn postpone(&mut self, count: usize) {
        self.report.postponed += count as u64;
    }

    /// Record what reading the partition `key` gave at `now`.
    pub fn observe(
        &mut self,
        key: String,
        partition: &Map<String, Value>,
        outcome: PartitionOutcome,
        now: DateTime<Utc>,
    ) -> Result<(), ExecutionError> {
        self.read.insert(key.clone());
        let config = self.config;
        if let Some(entry) = self.entries.get_mut(&key) {
            self.report.retried += 1;
            match outcome {
                PartitionOutcome::Settled => {
                    self.entries.remove(&key);
                    self.report.landed_late += 1;
                }
                PartitionOutcome::Gone => {
                    self.entries.remove(&key);
                    self.report.drop_one(DropReason::Gone);
                }
                PartitionOutcome::Owed(_)
                    if config
                        .max_attempts
                        .is_some_and(|limit| entry.attempts.saturating_add(1) >= limit) =>
                {
                    self.entries.remove(&key);
                    self.report.drop_one(DropReason::Attempts);
                }
                PartitionOutcome::Owed(reason) => {
                    entry.attempts = entry.attempts.saturating_add(1);
                    entry.next_attempt = now + config.backoff(entry.attempts);
                    entry.reason = reason;
                }
            }
            return Ok(());
        }
        let PartitionOutcome::Owed(reason) = outcome else {
            return Ok(());
        };
        self.report.owed += 1;
        if json_len(partition) > MAX_OWED_PARTITION_BYTES {
            return Err(ExecutionError::Budget);
        }
        self.entries.insert(
            key,
            OwedEntry {
                partition: partition.clone(),
                first_seen: now,
                attempts: 1,
                next_attempt: now + config.backoff(1),
                reason,
            },
        );
        Ok(())
    }

    /// The set to store and what the run did. Refuse a set that cannot be published whole.
    pub fn finish(mut self) -> Result<(Option<Value>, PartitionRetryReport), ExecutionError> {
        let stored = self.snapshot()?;
        Ok((stored, self.report))
    }

    /// Encode the complete ledger before publishing an intermediate checkpoint.
    pub(crate) fn snapshot(&mut self) -> Result<Option<Value>, ExecutionError> {
        if self.entries.len() > self.config.max_entries {
            return Err(ExecutionError::Budget);
        }
        self.report.pending = self.entries.len() as u64;
        if self.entries.is_empty() {
            return Ok(None);
        }
        let mut ordered = self.entries.values().collect::<Vec<_>>();
        ordered.sort_by_cached_key(|entry| (entry.first_seen, json_len(&entry.partition)));
        let stored = serde_json::json!({
            "version": OWED_STATE_VERSION,
            "owed": ordered.into_iter().map(OwedEntry::encode).collect::<Vec<_>>(),
        });
        if json_len(&stored) > MAX_OWED_BYTES {
            return Err(ExecutionError::Budget);
        }
        Ok(Some(stored))
    }
}

#[cfg(test)]
#[path = "../tests/unit/partition_retry/tests.rs"]
mod tests;
