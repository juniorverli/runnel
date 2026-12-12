//! Durable full-refresh continuation: a stream that opted in keeps each complete page it staged,
//! with the paginator position after it, so a later attempt (the same run after a lease expiry,
//! or a later run after a transient source failure) asks for the next page instead of the first
//! and publishes the pages of every attempt in one commit.
//!
//! Three durable pieces, all bounded:
//!
//! - the **registry entry** in the commit pointer (`CommitPointer::continuations`): written when a
//!   generation starts, removed by the commit that publishes the stream. It is the authority on
//!   whether a generation is live and on which attempts' staged objects a publication may carry.
//! - the **record** (`connections/<c>/continuations/<key>.json`, at most [`MAX_RECORD_BYTES`]):
//!   identity, the paginator position, counters, the newest confirmed objects and the head of a
//!   chain of older ones. Changed only by compare-and-swap, which fences a stale holder: starting
//!   an attempt adopts the record, so a writer that read an older generation loses its next write.
//! - immutable **segments** (`connections/<c>/continuation-segments/<sha256>.json`): the older
//!   confirmed objects, each linked to the one before it.
//!
//! Anything the protocol cannot trust (expired, closed, another identity, too many attempts, a
//! missing or corrupt piece) starts a fresh generation: the carried objects are never combined
//! with new data and are left for garbage collection once they expire.
use super::object_revision::decode_pointer_for_write;
use super::{
    CasResult, CommitControlPort, CommitError, CommitPointer, MAX_POINTER_BYTES, ObjectRef,
    ViewSegmentRef, WriteMode, check_pointer_object, pointer_path, read_verified_record,
    valid_digest, valid_segment,
};
use crate::digest::canonical_sha256_hex;
use crate::execution::{PageSnapshot, SourceSchemaObservation};
use crate::mapping::OutputIdentity;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::Digest;
use std::time::Duration;

/// Pointer schema version once an entry may be present. Older binaries refuse it instead of
/// dropping the entry on their next write.
pub const POINTER_SCHEMA_VERSION_CONTINUATIONS: u32 = 4;
pub const CONTINUATION_SCHEMA_VERSION: u32 = 1;
/// Attempts one generation may span before it starts over.
pub const MAX_CONTINUATION_ATTEMPTS: usize = 8;
/// Confirmed objects one generation keeps; past it pages are no longer confirmed.
pub const MAX_CONTINUATION_OBJECTS: u64 = 20_000;
/// The largest record, below the 64 KiB bound of every other bounded control record.
pub(crate) const MAX_RECORD_BYTES: usize = 65_536;
/// Confirmed objects a record lists itself; more move into a segment.
const INLINE_OBJECTS: usize = 32;
/// The most objects one page may add and one segment may list.
const MAX_SEGMENT_OBJECTS: usize = 128;
/// The most objects one page may add to a generation.
pub const MAX_CONTINUATION_PAGE_OBJECTS: usize = MAX_SEGMENT_OBJECTS;
const MAX_SEGMENT_BYTES: u64 = 262_144;

/// One attempt of one run: the unit of staged-object provenance.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct AttemptScope {
    pub run_id: String,
    pub attempt_id: String,
}

/// The pointer's entry for a stream with a live generation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContinuationRef {
    /// Hex SHA-256 of the identity; names the record.
    pub key: String,
    pub generation_id: String,
    /// The attempts whose staged objects the generation holds, the current one last.
    pub attempts: Vec<AttemptScope>,
}

impl ContinuationRef {
    /// Whether the entry could have been written by [`begin`].
    pub(super) fn is_valid(&self) -> bool {
        valid_digest(&self.key)
            && !self.generation_id.is_empty()
            && self.generation_id.len() <= 2 * super::MAX_CONTROL_SEGMENT_BYTES + 1
            && (1..=MAX_CONTINUATION_ATTEMPTS).contains(&self.attempts.len())
            && self
                .attempts
                .iter()
                .all(|scope| valid_segment(&scope.run_id) && valid_segment(&scope.attempt_id))
    }
}

/// What makes two extractions the same generation: the configuration that decides the data, the
/// stream, and how it is written. Never a run, an attempt or a time.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContinuationIdentity {
    pub connection_id: String,
    pub stream: String,
    pub source_semantic_sha256: String,
    pub connection_semantic_sha256: String,
    pub destination_semantic_sha256: String,
    pub write_mode: WriteMode,
    pub output: OutputIdentity,
    /// Maintenance's saved plan and limits digest; absent for legacy extraction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maintenance_sha256: Option<String>,
}

impl ContinuationIdentity {
    /// The hex SHA-256 that names this identity's record.
    pub fn key(&self) -> Result<String, CommitError> {
        let value = serde_json::to_value(self).map_err(|_| CommitError::InvalidPreparedOutput)?;
        canonical_sha256_hex(&value).map_err(|_| CommitError::InvalidPreparedOutput)
    }

    fn is_valid(&self) -> bool {
        valid_segment(&self.connection_id)
            && super::valid_stream_key(&self.stream)
            && [
                &self.source_semantic_sha256,
                &self.connection_semantic_sha256,
                &self.destination_semantic_sha256,
            ]
            .into_iter()
            .all(|digest| valid_digest(digest))
            && super::valid_identity(&self.output)
            && self
                .maintenance_sha256
                .as_ref()
                .is_none_or(|digest| valid_digest(digest))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContinuationStatus {
    Active,
    /// An attempt ended in a way that must not continue (see `close`).
    Closed,
}

/// Where the stream stood after its last confirmed page.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContinuationPosition {
    pub page: PageSnapshot,
    /// Records mapped so far: the next record's position number.
    pub mapped_ordinal: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation: Option<SourceSchemaObservation>,
}

/// Next complete input object, and cumulative resource accounting for the saved plan.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintenancePosition {
    pub next_input: u64,
    pub input_bytes: u64,
    pub input_records: u64,
    pub output_objects: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContinuationRecord {
    pub version: u32,
    pub identity: ContinuationIdentity,
    pub generation_id: String,
    pub status: ContinuationStatus,
    pub attempts: Vec<AttemptScope>,
    /// When the position was last confirmed (or the generation started): a token's age.
    pub saved_at: DateTime<Utc>,
    /// How long garbage collection keeps the objects after `saved_at`.
    pub max_age_seconds: u64,
    pub pages: u64,
    pub records: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<ContinuationPosition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maintenance_position: Option<MaintenancePosition>,
    /// The newest confirmed objects, oldest first.
    pub inline: Vec<ObjectRef>,
    /// Head of the chain holding the older ones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spilled: Option<ViewSegmentRef>,
    pub spilled_objects: u64,
}

/// Confirmed objects older than a record's inline list, each linking to the segment before it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContinuationSegment {
    pub version: u32,
    pub connection_id: String,
    pub key: String,
    pub objects: Vec<ObjectRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous: Option<ViewSegmentRef>,
}

impl ContinuationRecord {
    fn expired(&self, now: DateTime<Utc>, max_age: Duration) -> bool {
        chrono::Duration::from_std(max_age)
            .ok()
            .and_then(|age| self.saved_at.checked_add_signed(age))
            .is_none_or(|limit| now > limit)
    }

    fn object_count(&self) -> u64 {
        self.spilled_objects
            .saturating_add(self.inline.len() as u64)
    }

    fn is_sound(&self, key: &str) -> bool {
        self.version == CONTINUATION_SCHEMA_VERSION
            && self.identity.is_valid()
            && self.identity.key().is_ok_and(|expected| expected == key)
            && !self.generation_id.is_empty()
            && (1..=MAX_CONTINUATION_ATTEMPTS).contains(&self.attempts.len())
            && self
                .attempts
                .iter()
                .all(|scope| valid_segment(&scope.run_id) && valid_segment(&scope.attempt_id))
            && self.inline.len() <= INLINE_OBJECTS + MAX_SEGMENT_OBJECTS
            && self
                .spilled_objects
                .checked_add(self.inline.len() as u64)
                .is_some()
            && (self.identity.maintenance_sha256.is_some()
                || self.object_count() <= MAX_CONTINUATION_OBJECTS + MAX_SEGMENT_OBJECTS as u64)
            && self.spilled.is_some() == (self.spilled_objects > 0)
            && self.position.as_ref().is_none_or(|position| {
                position.page.is_valid()
                    && position
                        .observation
                        .is_none_or(|observation| observation.is_valid())
            })
            && if self.identity.maintenance_sha256.is_some() {
                self.position.is_none()
                    && self.maintenance_position.as_ref().is_none_or(|p| {
                        p.output_objects == self.object_count()
                            && p.input_records == self.records
                            && p.next_input == self.pages
                    })
                    && (self.maintenance_position.is_some()
                        || (self.pages == 0 && self.records == 0 && self.object_count() == 0))
                    && self
                        .attempts
                        .iter()
                        .collect::<std::collections::BTreeSet<_>>()
                        .len()
                        == self.attempts.len()
            } else {
                self.maintenance_position.is_none() && (self.position.is_some() || self.pages == 0)
            }
    }
}

/// The record's path.
pub fn record_path(connection_id: &str, key: &str) -> String {
    format!("connections/{connection_id}/continuations/{key}.json")
}

/// A segment's content-addressed path.
pub fn segment_path(connection_id: &str, sha256: &str) -> String {
    format!("connections/{connection_id}/continuation-segments/{sha256}.json")
}

/// The attempt a protocol call acts for: its lease and fence are checked on the pointer.
#[derive(Clone, Copy, Debug)]
pub struct Holder<'a> {
    pub connection_id: &'a str,
    pub run_id: &'a str,
    pub attempt_id: &'a str,
    pub owner: &'a str,
    pub fence: u64,
}

impl Holder<'_> {
    fn scope(&self) -> AttemptScope {
        AttemptScope {
            run_id: self.run_id.to_owned(),
            attempt_id: self.attempt_id.to_owned(),
        }
    }
}

/// Why a stream starts over instead of continuing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestartReason {
    /// The saved position is older than the policy allows.
    Expired,
    /// An earlier attempt ended in a way that must not continue.
    Closed,
    /// The pointer lists the stream under another identity (its configuration changed).
    Mismatch,
    /// The record, a segment or an object is missing, corrupt or not this identity's.
    Invalid,
    /// The generation has used all its attempts.
    Exhausted,
}

impl RestartReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Expired => "expired",
            Self::Closed => "closed",
            Self::Mismatch => "mismatch",
            Self::Invalid => "invalid",
            Self::Exhausted => "exhausted",
        }
    }
}

/// What one stream's continuation did in a run, as the run's manifest records it. Counters and a
/// fixed reason only: never a token, a URL, a cursor value, an object path or a secret.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ContinuationSummary {
    /// The stream continued a saved generation instead of starting at its first page.
    pub resumed: bool,
    /// Why a saved generation was not continued; absent for a first run and for a generation
    /// that was already published.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restart_reason: Option<RestartReason>,
    /// Pages and records of earlier attempts this run carried.
    pub carried_pages: u64,
    pub carried_records: u64,
    /// Pages this attempt confirmed.
    pub confirmed_pages: u64,
    /// Attempts the generation has spanned, this one included.
    pub attempts: u32,
}

impl ContinuationSummary {
    /// Whether the summary could have been recorded by a run.
    pub(super) fn is_valid(&self) -> bool {
        (1..=MAX_CONTINUATION_ATTEMPTS as u32).contains(&self.attempts)
            && (self.resumed || (self.carried_pages == 0 && self.carried_records == 0))
            && !(self.resumed && self.restart_reason.is_some())
    }
}

/// What a resumed generation hands the run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Resumed {
    pub position: ContinuationPosition,
    pub pages: u64,
    pub records: u64,
    /// Attempts the generation has now spanned, this one included.
    pub attempts: usize,
    /// Every confirmed object, in page order.
    pub objects: Vec<ObjectRef>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Start {
    /// Read from the first page. `restart` says why a saved generation was not continued.
    Fresh {
        restart: Option<RestartReason>,
    },
    Resume(Box<Resumed>),
}

/// A generation this attempt holds: the record as last written and its generation.
#[derive(Clone, Debug)]
pub struct ContinuationHandle {
    key: String,
    record: ContinuationRecord,
    record_generation: u64,
    max_age_seconds: u64,
    maintenance_parts: std::collections::BTreeMap<String, u64>,
    maintenance_plan: Option<std::sync::Arc<super::RepartitionPlan>>,
    maintenance_input_ends: Vec<u64>,
    maintenance_output_capacity: u64,
    maintenance_input_batch: Option<(u64, Vec<ObjectRef>)>,
}

impl ContinuationHandle {
    pub fn pages(&self) -> u64 {
        self.record.pages
    }

    pub fn objects(&self) -> u64 {
        self.record.object_count()
    }

    /// Whether `extra` more objects still fit the generation's bound.
    pub fn has_room(&self, extra: usize) -> bool {
        self.record.object_count() + extra as u64 <= MAX_CONTINUATION_OBJECTS
    }
}

impl ContinuationHandle {
    pub fn records(&self) -> u64 {
        self.record.records
    }

    pub fn identity(&self) -> &ContinuationIdentity {
        &self.record.identity
    }

    pub fn maintenance_position(&self) -> Option<&MaintenancePosition> {
        self.record.maintenance_position.as_ref()
    }

    pub(super) fn bind_maintenance_plan(
        &mut self,
        plan: std::sync::Arc<super::RepartitionPlan>,
    ) -> Result<(), CommitError> {
        self.maintenance_input_ends = super::repartition::source_segment_ends(&plan)?;
        self.maintenance_output_capacity =
            maintenance::maintenance_output_capacity(&plan.connection_id)?;
        self.maintenance_plan = Some(plan);
        Ok(())
    }
}

/// Every object this generation confirmed so far, in page order, read back from the store.
pub fn carried<S: CommitControlPort + ?Sized>(
    store: &mut S,
    handle: &ContinuationHandle,
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: Duration,
) -> Result<Vec<ObjectRef>, CommitError> {
    read_chain(store, &handle.key, &handle.record, clock, timeout)
}

/// The outcome of [`begin`].
#[derive(Debug)]
pub struct Begun {
    pub start: Start,
    pub handle: ContinuationHandle,
    /// The pointer generation after the registry write: the lease holder adopts it.
    pub pointer_generation: u64,
}

mod maintenance;
pub use maintenance::confirm_repartition_input;
pub(super) use maintenance::{
    begin_maintenance, drop_closed_maintenance, maintenance_abandonable, maintenance_for_run,
    maintenance_output_capacity, maintenance_segments,
};

/// Read the pointer under the holder's own lease: this run, attempt, owner and fence, unexpired.
fn read_active_pointer<S: CommitControlPort + ?Sized>(
    store: &mut S,
    holder: &Holder<'_>,
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: Duration,
) -> Result<(CommitPointer, u64), CommitError> {
    let bounded = store.supervise_lease(clock(), timeout)?;
    let observed = store
        .read(&pointer_path(holder.connection_id), bounded)?
        .ok_or(CommitError::FencedOwner)?;
    check_pointer_object(&observed)?;
    let pointer = decode_pointer_for_write(&observed.bytes, store)?;
    let active = pointer
        .active_run
        .as_ref()
        .ok_or(CommitError::FencedOwner)?;
    if active.run_id != holder.run_id
        || active.attempt_id != holder.attempt_id
        || active.owner != holder.owner
        || active.fence != holder.fence
    {
        return Err(CommitError::FencedOwner);
    }
    if active.lease_expired(clock()) {
        return Err(CommitError::LeaseExpired);
    }
    Ok((pointer, observed.generation))
}

/// A compare-and-swap whose lost response is recognized by the bytes now stored.
fn swap<S: CommitControlPort + ?Sized>(
    store: &mut S,
    path: &str,
    expected: Option<u64>,
    bytes: Vec<u8>,
    timeout: Duration,
) -> Result<u64, CommitError> {
    match store.compare_and_swap(path, expected, bytes.clone(), timeout) {
        Ok(CasResult::Written { generation }) => Ok(generation),
        Ok(CasResult::Conflict) => Err(CommitError::ConcurrentModification),
        Err(_) => match store.read(path, timeout)? {
            Some(current) if current.generation > 0 && current.bytes == bytes => {
                Ok(current.generation)
            }
            _ => Err(CommitError::ConcurrentModification),
        },
    }
}

fn encode_record(record: &ContinuationRecord) -> Result<Vec<u8>, CommitError> {
    let bytes = serde_json::to_vec(record).map_err(|_| CommitError::InvalidPreparedOutput)?;
    if bytes.len() > MAX_RECORD_BYTES {
        return Err(CommitError::ArchiveEntryTooLarge);
    }
    Ok(bytes)
}

/// The record at `key`, when it parses and is this identity's.
fn decode_record(bytes: &[u8], key: &str) -> Option<ContinuationRecord> {
    if bytes.len() > MAX_RECORD_BYTES {
        return None;
    }
    let record: ContinuationRecord = serde_json::from_slice(bytes).ok()?;
    record.is_sound(key).then_some(record)
}

/// Walk a record's objects newest first: the inline ones, then each segment back to the first.
/// `visit` returns `true` to stop. Every segment is verified against its exact reference.
fn walk<S: CommitControlPort + ?Sized>(
    store: &mut S,
    key: &str,
    record: &ContinuationRecord,
    fetch: impl FnMut(&mut S, &ObjectRef) -> Result<Vec<u8>, CommitError>,
    mut visit: impl FnMut(&[ObjectRef]) -> bool,
) -> Result<(), CommitError> {
    walk_with_store(store, key, record, fetch, |_, objects| Ok(visit(objects)))
}

fn walk_with_store<S: CommitControlPort + ?Sized>(
    store: &mut S,
    key: &str,
    record: &ContinuationRecord,
    mut fetch: impl FnMut(&mut S, &ObjectRef) -> Result<Vec<u8>, CommitError>,
    mut visit: impl FnMut(&mut S, &[ObjectRef]) -> Result<bool, CommitError>,
) -> Result<(), CommitError> {
    if visit(store, &record.inline)? {
        return Ok(());
    }
    let connection_id = &record.identity.connection_id;
    let mut counted = record.inline.len() as u64;
    let mut next = record.spilled.clone();
    while let Some(reference) = next {
        if reference.generation == 0
            || !valid_digest(&reference.sha256)
            || reference.bytes == 0
            || reference.bytes > MAX_SEGMENT_BYTES
            || reference.objects == 0
            || reference.objects > MAX_SEGMENT_OBJECTS as u64
            || reference.path != segment_path(connection_id, &reference.sha256)
            || counted
                .checked_add(reference.objects)
                .is_none_or(|n| n > record.object_count())
        {
            return Err(CommitError::InvalidPointer);
        }
        let bytes = fetch(
            store,
            &ObjectRef {
                path: reference.path.clone(),
                generation: reference.generation,
                sha256: reference.sha256.clone(),
                bytes: reference.bytes,
                records: 0,
            },
        )?;
        let segment: ContinuationSegment =
            serde_json::from_slice(&bytes).map_err(|_| CommitError::InvalidPointer)?;
        if segment.version != CONTINUATION_SCHEMA_VERSION
            || segment.connection_id != *connection_id
            || segment.key != key
            || segment.objects.len() as u64 != reference.objects
        {
            return Err(CommitError::InvalidPointer);
        }
        counted = counted
            .checked_add(reference.objects)
            .ok_or(CommitError::InvalidPointer)?;
        if visit(store, &segment.objects)? {
            return Ok(());
        }
        next = segment.previous;
    }
    if counted != record.object_count() {
        return Err(CommitError::InvalidPointer);
    }
    Ok(())
}

/// Every confirmed object, in page order, with the total of their records checked.
fn read_chain<S: CommitControlPort + ?Sized>(
    store: &mut S,
    key: &str,
    record: &ContinuationRecord,
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: Duration,
) -> Result<Vec<ObjectRef>, CommitError> {
    let mut chunks: Vec<Vec<ObjectRef>> = Vec::new();
    walk(
        store,
        key,
        record,
        |store, reference| {
            let bounded = store.supervise_lease(clock(), timeout)?;
            read_verified_record(store, reference, bounded)
        },
        |objects| {
            chunks.push(objects.to_vec());
            false
        },
    )?;
    let objects: Vec<ObjectRef> = chunks.into_iter().rev().flatten().collect();
    let records = objects
        .iter()
        .try_fold(0_u64, |sum, object| sum.checked_add(object.records))
        .ok_or(CommitError::InvalidPointer)?;
    if records != record.records {
        return Err(CommitError::InvalidPointer);
    }
    Ok(objects)
}

/// What starting an attempt does with what is stored.
enum Decision {
    Resume(Box<ContinuationRecord>, Vec<ObjectRef>),
    Fresh(Option<RestartReason>),
}

/// Whether the stored generation can be continued. The pointer's entry decides whether one is
/// live at all: no entry means it was published (or never registered), an ordinary fresh start.
#[allow(clippy::too_many_arguments)]
fn decide<S: CommitControlPort + ?Sized>(
    store: &mut S,
    key: &str,
    stored: Option<&super::VersionedObject>,
    entry: Option<&ContinuationRef>,
    max_age: Duration,
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: Duration,
) -> Result<Decision, CommitError> {
    use Decision::Fresh;
    let Some(entry) = entry else {
        return Ok(Fresh(None));
    };
    if entry.key != key {
        return Ok(Fresh(Some(RestartReason::Mismatch)));
    }
    let Some(record) = stored.and_then(|object| decode_record(&object.bytes, key)) else {
        return Ok(Fresh(Some(RestartReason::Invalid)));
    };
    if record.generation_id != entry.generation_id || record.attempts != entry.attempts {
        return Ok(Fresh(Some(RestartReason::Invalid)));
    }
    if record.status == ContinuationStatus::Closed {
        return Ok(Fresh(Some(RestartReason::Closed)));
    }
    if record.attempts.len() >= MAX_CONTINUATION_ATTEMPTS {
        return Ok(Fresh(Some(RestartReason::Exhausted)));
    }
    let limit = max_age.min(Duration::from_secs(record.max_age_seconds));
    if record.expired(clock(), limit) {
        return Ok(Fresh(Some(RestartReason::Expired)));
    }
    // Nothing confirmed yet: there is nothing to resume, and nothing was lost.
    if record.position.is_none() {
        return Ok(Fresh(None));
    }
    // Control-store failures are the caller's to retry; a piece that is simply wrong is a restart.
    let objects = match read_chain(store, key, &record, clock, timeout) {
        Ok(objects) => objects,
        Err(CommitError::InvalidPointer) => return Ok(Fresh(Some(RestartReason::Invalid))),
        Err(error) => return Err(error),
    };
    // The newest object is checked now (a deleted staging prefix shows there); the final commit
    // verifies every object before anything is published.
    if let Some(newest) = objects.last() {
        let bounded = store.supervise_lease(clock(), timeout)?;
        match store.verify_output(newest, bounded) {
            Ok(()) => {}
            Err(CommitError::InvalidPreparedOutput) => {
                return Ok(Fresh(Some(RestartReason::Invalid)));
            }
            // An unavailable object store does not prove the confirmed page is gone.
            // Keep the record and pointer intact so a later attempt can still resume.
            Err(error) => return Err(error),
        }
    }
    Ok(Decision::Resume(Box::new(record), objects))
}

/// Start, or continue, the generation `identity` names. Reads the record and the pointer entry,
/// decides, adopts or creates the record (a generation-guarded write that fences any earlier
/// holder), and registers the entry on the pointer under the holder's lease.
///
/// `max_age` bounds a saved position's age. `clock` must be live: every effect first asks the
/// store to supervise the lease, bounded by `timeout`.
///
/// # Errors
/// `FencedOwner` / `LeaseExpired` when the holder no longer holds the lease; `ConcurrentModification`
/// when a write lost; `PointerTooLarge` when the entry does not fit; store failures as they are.
pub fn begin<S: CommitControlPort + ?Sized>(
    store: &mut S,
    holder: &Holder<'_>,
    identity: &ContinuationIdentity,
    max_age: Duration,
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: Duration,
) -> Result<Begun, CommitError> {
    if !identity.is_valid()
        || identity.connection_id != holder.connection_id
        || identity.maintenance_sha256.is_some()
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let key = identity.key()?;
    let (pointer, _) = read_active_pointer(store, holder, clock, timeout)?;
    let bounded = store.supervise_lease(clock(), timeout)?;
    let path = record_path(holder.connection_id, &key);
    let stored = store.read(&path, bounded)?;
    let entry = pointer.continuations.get(&identity.stream);
    let max_age_seconds = max_age.as_secs().max(1);
    let expected = stored.as_ref().map(|object| object.generation);
    let (record, start) =
        match decide(store, &key, stored.as_ref(), entry, max_age, clock, timeout)? {
            Decision::Resume(mut record, objects) => {
                let position = record.position.clone().ok_or(CommitError::InvalidPointer)?;
                record.attempts.push(holder.scope());
                record.max_age_seconds = max_age_seconds;
                let resumed = Resumed {
                    position,
                    pages: record.pages,
                    records: record.records,
                    attempts: record.attempts.len(),
                    objects,
                };
                (*record, Start::Resume(Box::new(resumed)))
            }
            Decision::Fresh(restart) => {
                let record = ContinuationRecord {
                    version: CONTINUATION_SCHEMA_VERSION,
                    identity: identity.clone(),
                    generation_id: format!("{}.{}", holder.run_id, holder.attempt_id),
                    status: ContinuationStatus::Active,
                    attempts: vec![holder.scope()],
                    saved_at: clock(),
                    max_age_seconds,
                    pages: 0,
                    records: 0,
                    position: None,
                    maintenance_position: None,
                    inline: Vec::new(),
                    spilled: None,
                    spilled_objects: 0,
                };
                (record, Start::Fresh { restart })
            }
        };
    let bounded = store.supervise_lease(clock(), timeout)?;
    let record_generation = swap(store, &path, expected, encode_record(&record)?, bounded)?;
    let pointer_generation = register(
        store,
        holder,
        &identity.stream,
        ContinuationRef {
            key: key.clone(),
            generation_id: record.generation_id.clone(),
            attempts: record.attempts.clone(),
        },
        POINTER_SCHEMA_VERSION_CONTINUATIONS,
        clock,
        timeout,
    )?;
    Ok(Begun {
        start,
        handle: ContinuationHandle {
            key,
            record,
            record_generation,
            max_age_seconds,
            maintenance_parts: std::collections::BTreeMap::new(),
            maintenance_plan: None,
            maintenance_input_ends: Vec::new(),
            maintenance_output_capacity: 0,
            maintenance_input_batch: None,
        },
        pointer_generation,
    })
}

/// Set the stream's registry entry on the pointer, under the holder's lease and fence.
fn register<S: CommitControlPort + ?Sized>(
    store: &mut S,
    holder: &Holder<'_>,
    stream: &str,
    entry: ContinuationRef,
    schema_version: u32,
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: Duration,
) -> Result<u64, CommitError> {
    if !entry.is_valid() {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let (mut pointer, generation) = read_active_pointer(store, holder, clock, timeout)?;
    if pointer.continuations.get(stream) == Some(&entry) {
        return Ok(generation);
    }
    pointer.continuations.insert(stream.to_owned(), entry);
    pointer.schema_version = pointer.schema_version.max(schema_version);
    let bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
    if bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::PointerTooLarge);
    }
    let bounded = store.supervise_lease(clock(), timeout)?;
    swap(
        store,
        &pointer_path(holder.connection_id),
        Some(generation),
        bytes,
        bounded,
    )
}

/// Save a complete page: `objects` joins the confirmed ones and `position` says where the next
/// page starts. Writes a segment first when the record's inline list is full, then the record
/// under the generation this attempt adopted. A failure leaves the previous page authoritative.
///
/// # Errors
/// `ConcurrentModification` when another attempt adopted the record (this holder is stale);
/// `ArchiveEntryTooLarge` when a page adds more objects than a segment holds.
pub fn confirm<S: CommitControlPort + ?Sized>(
    store: &mut S,
    handle: &mut ContinuationHandle,
    objects: Vec<ObjectRef>,
    position: ContinuationPosition,
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: Duration,
) -> Result<(), CommitError> {
    if handle.record.identity.maintenance_sha256.is_some()
        || objects.len() > MAX_SEGMENT_OBJECTS
        || !handle.has_room(objects.len())
    {
        return Err(CommitError::ArchiveEntryTooLarge);
    }
    let mut record = handle.record.clone();
    record.pages += 1;
    record.records = objects
        .iter()
        .try_fold(record.records, |sum, object| {
            sum.checked_add(object.records)
        })
        .ok_or(CommitError::InvalidPreparedOutput)?;
    record.saved_at = clock();
    record.max_age_seconds = handle.max_age_seconds;
    record.position = Some(position);
    record.inline.extend(objects);
    if record.inline.len() > INLINE_OBJECTS {
        let moved = std::mem::take(&mut record.inline);
        let segment = ContinuationSegment {
            version: CONTINUATION_SCHEMA_VERSION,
            connection_id: record.identity.connection_id.clone(),
            key: handle.key.clone(),
            objects: moved,
            previous: record.spilled.take(),
        };
        let bytes = serde_json::to_vec(&segment).map_err(|_| CommitError::InvalidPreparedOutput)?;
        let sha256 = hex::encode(sha2::Sha256::digest(&bytes));
        let path = segment_path(&record.identity.connection_id, &sha256);
        let bounded = store.supervise_lease(clock(), timeout)?;
        let generation = match store.create_immutable(&path, bytes.clone(), bounded) {
            Ok(generation) => generation,
            Err(_) => match store.read(&path, bounded)? {
                Some(existing) if existing.generation > 0 && existing.bytes == bytes => {
                    existing.generation
                }
                _ => return Err(CommitError::StoreFailure),
            },
        };
        record.spilled_objects += segment.objects.len() as u64;
        record.spilled = Some(ViewSegmentRef {
            path,
            generation,
            sha256,
            bytes: bytes.len() as u64,
            objects: segment.objects.len() as u64,
        });
    }
    let bounded = store.supervise_lease(clock(), timeout)?;
    let generation = swap(
        store,
        &record_path(&record.identity.connection_id, &handle.key),
        Some(handle.record_generation),
        encode_record(&record)?,
        bounded,
    )?;
    handle.record = record;
    handle.record_generation = generation;
    Ok(())
}

/// End a generation that must not continue (the attempt failed in a way a retry would repeat):
/// the next attempt starts from the first page. Only the attempt that holds the record closes
/// it; a record already closed, missing or someone else's is left alone.
pub fn close<S: CommitControlPort + ?Sized>(
    store: &mut S,
    holder: &Holder<'_>,
    identity: &ContinuationIdentity,
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: Duration,
) -> Result<(), CommitError> {
    let key = identity.key()?;
    let path = record_path(holder.connection_id, &key);
    let bounded = store.supervise_lease(clock(), timeout)?;
    let Some(stored) = store.read(&path, bounded)? else {
        return Ok(());
    };
    let Some(mut record) = decode_record(&stored.bytes, &key) else {
        return Ok(());
    };
    if record.status == ContinuationStatus::Closed
        || record.attempts.last() != Some(&holder.scope())
    {
        return Ok(());
    }
    record.status = ContinuationStatus::Closed;
    let bounded = store.supervise_lease(clock(), timeout)?;
    match swap(
        store,
        &path,
        Some(stored.generation),
        encode_record(&record)?,
        bounded,
    ) {
        // Someone advanced the record meanwhile: it is no longer this attempt's to close.
        Ok(_) | Err(CommitError::ConcurrentModification) => Ok(()),
        Err(error) => Err(error),
    }
}

/// The staged-object scope `path` lies in: `.../staging/<connection>/<run>/<attempt>/<more>`.
pub(super) fn path_scope(path: &str, connection_id: &str) -> Option<AttemptScope> {
    let parts: Vec<_> = path.split('/').collect();
    if parts
        .iter()
        .any(|part| part.is_empty() || *part == "." || *part == "..")
    {
        return None;
    }
    parts.windows(5).find_map(|window| {
        (window[0] == "staging"
            && window[1] == connection_id
            && valid_segment(window[2])
            && valid_segment(window[3]))
        .then(|| AttemptScope {
            run_id: window[2].to_owned(),
            attempt_id: window[3].to_owned(),
        })
    })
}

/// Check, before a publication, that every object of `prepared` is this attempt's own or one the
/// registered generation confirmed, and that a continuing attempt publishes **all** of them:
/// the objects the record lists, in order, then the attempt's own. Returns the earlier attempts'
/// scopes the publication carries (empty for an ordinary one).
///
/// # Errors
/// `InvalidPreparedOutput` for a path outside the attempt that no registered generation lists,
/// an object the record does not list, a missing or reordered confirmed object, or a record that
/// is not this stream's; store failures as they are.
pub(super) fn verify_publication<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pointer: &CommitPointer,
    prepared: &super::PreparedStream,
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: Duration,
) -> Result<Vec<AttemptScope>, CommitError> {
    let current = AttemptScope {
        run_id: prepared.run_id.clone(),
        attempt_id: prepared.attempt_id.clone(),
    };
    let own = |object: &ObjectRef| {
        super::validation::output_is_attempt_scoped(
            &object.path,
            &prepared.connection_id,
            &prepared.run_id,
            &prepared.attempt_id,
        )
    };
    let entry = pointer.continuations.get(&prepared.stream);
    let continuing = entry.is_some_and(|entry| entry.attempts.last() == Some(&current));
    if !continuing {
        // An entry some other attempt registered authorizes nothing for this one.
        return if prepared.objects.iter().all(own) {
            Ok(Vec::new())
        } else {
            Err(CommitError::InvalidPreparedOutput)
        };
    }
    let entry = entry
        .filter(|entry| entry.is_valid())
        .ok_or(CommitError::InvalidPreparedOutput)?;
    let bounded = store.supervise_lease(clock(), timeout)?;
    let stored = store
        .read(&record_path(&prepared.connection_id, &entry.key), bounded)?
        .ok_or(CommitError::InvalidPreparedOutput)?;
    let record =
        decode_record(&stored.bytes, &entry.key).ok_or(CommitError::InvalidPreparedOutput)?;
    if record.generation_id != entry.generation_id
        || record.attempts != entry.attempts
        || record.status != ContinuationStatus::Active
        || record.identity.connection_id != prepared.connection_id
        || record.identity.stream != prepared.stream
        || record.identity.write_mode != prepared.mode
        || record.identity.output != prepared.identity
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let chain = read_chain(store, &entry.key, &record, clock, timeout).map_err(|error| {
        if error == CommitError::InvalidPointer {
            CommitError::InvalidPreparedOutput
        } else {
            error
        }
    })?;
    if prepared.objects.len() < chain.len()
        || prepared.objects[..chain.len()] != chain[..]
        || !prepared.objects[chain.len()..].iter().all(own)
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let mut scopes = std::collections::BTreeSet::new();
    for object in chain.iter().filter(|object| !own(object)) {
        match path_scope(&object.path, &prepared.connection_id) {
            Some(scope) if entry.attempts.contains(&scope) => {
                scopes.insert(scope);
            }
            _ => return Err(CommitError::InvalidPreparedOutput),
        }
    }
    Ok(scopes.into_iter().collect())
}

impl CommitPointer {
    /// Remove a stream's registry entry (its publication supersedes the generation) and let the
    /// pointer fall back to the version its content needs.
    pub(super) fn drop_continuation(&mut self, stream: &str) {
        if self.continuations.remove(stream).is_some() && self.continuations.is_empty() {
            if self.schema_version >= super::POINTER_SCHEMA_VERSION_MAINTENANCE {
                return;
            }
            let segments = self.streams.values().any(|view| !view.segments.is_empty());
            self.schema_version = match (&self.archive_head, segments) {
                _ if self.object_namespace.is_some() => {
                    super::POINTER_SCHEMA_VERSION_OBJECT_NAMESPACE
                }
                _ if !self.metadata_generations.is_empty() => {
                    super::POINTER_SCHEMA_VERSION_RECORD_METADATA
                }
                (_, true) => super::POINTER_SCHEMA_VERSION_VIEW_SEGMENTS,
                (Some(_), false) => super::POINTER_SCHEMA_VERSION_ARCHIVED,
                (None, false) => super::POINTER_SCHEMA_VERSION,
            };
        }
    }
}

/// Stream the objects garbage collection must keep for the pointer's live generations: each
/// registered record that parses, is this identity's and is still `Active`, however old it is.
/// `strike` returns `true` when nothing is left to protect.
///
/// A record or segment that is missing or wrong is not live (a resume would start over), so it
/// protects nothing; a control-store failure fails the traversal, because then nothing is known.
pub(super) fn live_objects<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    timeout: Duration,
    history: &mut super::HistoryReadContext<'_>,
    mut strike: impl FnMut(&[ObjectRef]) -> bool,
) -> Result<(), CommitError> {
    for (stream, entry) in &pointer.continuations {
        if !entry.is_valid() {
            if pointer.schema_version >= super::POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE {
                return Err(CommitError::InvalidPointer);
            }
            continue;
        }
        let Some(stored) = history.complete(store.read(
            &record_path(connection_id, &entry.key),
            history.timeout(timeout)?,
        ))?
        else {
            if pointer.schema_version >= super::POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE {
                return Err(CommitError::InvalidPointer);
            }
            continue;
        };
        let Some(record) = decode_record(&stored.bytes, &entry.key) else {
            if pointer.schema_version >= super::POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE {
                return Err(CommitError::InvalidPointer);
            }
            continue;
        };
        if pointer.schema_version >= super::POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE
            && (record.generation_id != entry.generation_id
                || record.identity.connection_id != connection_id
                || record.identity.stream != *stream
                || record.attempts != entry.attempts)
        {
            return Err(CommitError::InvalidPointer);
        }
        // The registry entry is what authorizes a resume, so the chain of an entry that names an
        // active, matching record is kept for as long as the entry exists. Expiry does not release
        // it: a collection and a resumer judge age by their own clocks, and a resumer whose clock
        // is behind can still resume, claim and publish the chain after collection read the
        // pointer, at object generations that publication does not change. An entry leaves the
        // registry when its stream publishes, when a fresh generation replaces it, or when the
        // record is closed, and each of those makes the old chain unresumable.
        if record.generation_id != entry.generation_id
            || record.identity.stream != *stream
            || record.status != ContinuationStatus::Active
        {
            continue;
        }
        let mut finished = false;
        let walked = walk(
            store,
            &entry.key,
            &record,
            |store, reference| {
                history.complete(read_verified_record(
                    store,
                    reference,
                    history.timeout(timeout)?,
                ))
            },
            |objects| {
                finished = strike(objects);
                finished
            },
        );
        match walked {
            Ok(()) => {}
            // A segment that is wrong protects nothing more; a store failure is unknown.
            Err(CommitError::InvalidPointer) if record.identity.maintenance_sha256.is_none() => {}
            Err(error) => return Err(error),
        }
        if finished {
            return Ok(());
        }
    }
    history.check()
}

#[cfg(test)]
#[path = "../../tests/unit/commit/continuation/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "../../tests/unit/commit/continuation/golden_digests.rs"]
mod golden_digests;
