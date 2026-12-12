//! Immutable, bounded inventories of one run's output references.
//!
//! This module only creates and reads inventory segments. It does not verify the
//! output data, publish a pointer, or establish that carried attempts were
//! authorized. Its caller must do those things before making an inventory
//! reachable, and must authenticate the complete descriptor in the enclosing
//! pointer or terminal record. In particular, the checksum here detects
//! accidental descriptor changes; it is not a substitute for that authority.

use super::{
    AttemptScope, CommitControlPort, CommitError, HistoryReadContext, MAX_POINTER_BYTES, ObjectRef,
    ViewSegment, ViewSegmentRef, valid_digest, valid_segment, valid_stream_key, view_segment_path,
};
use crate::digest::sha256_hex;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, time::Duration};

pub(super) const RUN_INVENTORY_SCHEMA_VERSION: u32 = 1;
/// Limits apply to the complete inventory, including carried objects.
pub(super) const MAX_RUN_INVENTORY_SEGMENTS: usize = 1024;
pub(super) const MAX_RUN_INVENTORY_SEGMENT_OBJECTS: usize = 128;
pub(super) const MAX_RUN_INVENTORY_OBJECTS: usize =
    MAX_RUN_INVENTORY_SEGMENTS * MAX_RUN_INVENTORY_SEGMENT_OBJECTS;
pub(super) const MAX_RUN_INVENTORY_SEGMENT_BYTES: usize = 262_144;
const MAX_OBJECT_PATH_BYTES: usize = 16_384;
// Covers the serialized segment header, including escaped stream names.
const SEGMENT_HEADER_BUDGET: usize = 4096;

/// The expected identity comes from the authenticated enclosing history entry
/// or terminal record, never from an untrusted inventory alone. The enclosing
/// protocol must also establish that each carried attempt was authorized.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RunInventoryIdentity {
    pub connection_id: String,
    pub run_id: String,
    pub attempt_id: String,
    pub stream: String,
    pub carried: Vec<AttemptScope>,
}

/// A position in the ordered inventory. Its previous digest and explicit
/// index make omissions, additions, and reorderings detectable when checked
/// against the authenticated descriptor.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct InventorySegmentRef {
    pub index: u32,
    pub previous_sha256: Option<String>,
    /// Binds this leaf to the complete run identity, including carried scopes.
    pub identity_sha256: String,
    pub data: ViewSegmentRef,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RunInventory {
    pub schema_version: u32,
    pub identity: RunInventoryIdentity,
    pub segments: Vec<InventorySegmentRef>,
    pub objects: u64,
    pub bytes: u64,
    pub records: u64,
    /// SHA-256 of the ordered descriptor fields, excluding this checksum.
    pub sha256: String,
}

fn inventory_digest(inventory: &RunInventory) -> Result<String, CommitError> {
    let bytes = serde_json::to_vec(&(
        inventory.schema_version,
        &inventory.identity,
        &inventory.segments,
        inventory.objects,
        inventory.bytes,
        inventory.records,
    ))
    .map_err(|_| CommitError::InvalidManifest)?;
    Ok(sha256_hex(bytes))
}

fn identity_digest(identity: &RunInventoryIdentity) -> Result<String, CommitError> {
    let bytes = serde_json::to_vec(identity).map_err(|_| CommitError::InvalidManifest)?;
    Ok(sha256_hex(bytes))
}

fn valid_inventory_identity(identity: &RunInventoryIdentity) -> bool {
    if !valid_segment(&identity.connection_id)
        || !valid_segment(&identity.run_id)
        || !valid_segment(&identity.attempt_id)
        || !valid_stream_key(&identity.stream)
        || identity.carried.len() >= super::MAX_CONTINUATION_ATTEMPTS
    {
        return false;
    }
    let mut seen = HashSet::new();
    identity.carried.iter().all(|scope| {
        valid_segment(&scope.run_id)
            && valid_segment(&scope.attempt_id)
            && (scope.run_id != identity.run_id || scope.attempt_id != identity.attempt_id)
            && seen.insert((&scope.run_id, &scope.attempt_id))
    })
}

/// A physical stream directory can differ from the logical stream key (for
/// example, `stream-00002`), so the segment binds the logical stream and the
/// output path is checked against the exact allowed attempt scopes separately.
fn scoped_output(path: &str, identity: &RunInventoryIdentity) -> bool {
    if path.len() > MAX_OBJECT_PATH_BYTES
        || !super::validation::output_is_scoped_to(
            path,
            &identity.connection_id,
            &identity.run_id,
            &identity.attempt_id,
            &identity.carried,
        )
    {
        return false;
    }
    let parts: Vec<_> = path.split('/').collect();
    parts.windows(4).enumerate().any(|(position, window)| {
        let allowed_attempt = (window[2] == identity.run_id && window[3] == identity.attempt_id)
            || identity
                .carried
                .iter()
                .any(|scope| window[2] == scope.run_id && window[3] == scope.attempt_id);
        window[0] == "staging"
            && window[1] == identity.connection_id
            && allowed_attempt
            // At least a physical stream directory and an output filename follow.
            && position + 6 <= parts.len()
    })
}

fn validate_object(
    object: &ObjectRef,
    identity: &RunInventoryIdentity,
    seen: &mut HashSet<[u8; 32]>,
) -> Result<(), CommitError> {
    if object.generation == 0
        || !valid_digest(&object.sha256)
        || !scoped_output(&object.path, identity)
        // The same path cannot occur twice, even with different generations.
        || !seen.insert(Sha256::digest(object.path.as_bytes()).into())
    {
        return Err(CommitError::InvalidManifest);
    }
    Ok(())
}

fn validate_descriptor(
    expected: &RunInventoryIdentity,
    inventory: &RunInventory,
) -> Result<(), CommitError> {
    if !valid_inventory_identity(expected)
        || &inventory.identity != expected
        || inventory.schema_version != RUN_INVENTORY_SCHEMA_VERSION
        || inventory.segments.len() > MAX_RUN_INVENTORY_SEGMENTS
        || inventory.objects > MAX_RUN_INVENTORY_OBJECTS as u64
        || !valid_digest(&inventory.sha256)
        || (inventory.segments.is_empty()
            && (inventory.objects != 0 || inventory.bytes != 0 || inventory.records != 0))
        || (!inventory.segments.is_empty() && inventory.objects == 0)
    {
        return Err(CommitError::InvalidManifest);
    }
    let identity_sha256 = identity_digest(expected)?;
    let mut previous: Option<&str> = None;
    let mut objects = 0_u64;
    for (index, reference) in inventory.segments.iter().enumerate() {
        if reference.index as usize != index
            || reference.previous_sha256.as_deref() != previous
            || reference.identity_sha256 != identity_sha256
            || reference.data.objects == 0
            || reference.data.objects > MAX_RUN_INVENTORY_SEGMENT_OBJECTS as u64
            || reference.data.bytes == 0
            || reference.data.bytes > MAX_RUN_INVENTORY_SEGMENT_BYTES as u64
            || reference.data.generation == 0
            || !valid_digest(&reference.data.sha256)
            || reference.data.path
                != view_segment_path(&expected.connection_id, &reference.data.sha256)
        {
            return Err(CommitError::InvalidManifest);
        }
        objects = objects
            .checked_add(reference.data.objects)
            .ok_or(CommitError::InvalidManifest)?;
        previous = Some(&reference.data.sha256);
    }
    if objects != inventory.objects
        || inventory.sha256 != inventory_digest(inventory)?
        || serde_json::to_vec(inventory)
            .map_err(|_| CommitError::InvalidManifest)?
            .len()
            > MAX_POINTER_BYTES
    {
        return Err(CommitError::InvalidManifest);
    }
    Ok(())
}

/// Write immutable segments using the existing view-segment format and verify
/// each exact generation after creation. This function validates reference
/// structure, not the staged output's bytes or the authority of carried scopes.
/// The caller must verify output data and fence the eventual publication.
///
/// The shared history context bounds the complete write, including retries;
/// lease supervision is called before every storage effect. Any renewal can
/// change the pointer generation, which the publishing caller must rebase.
#[allow(clippy::too_many_arguments)]
pub(super) fn write_inventory<S: CommitControlPort + ?Sized>(
    store: &mut S,
    identity: &RunInventoryIdentity,
    objects: &[ObjectRef],
    timeout: Duration,
    history: &mut HistoryReadContext<'_>,
    clock: &dyn Fn() -> DateTime<Utc>,
) -> Result<RunInventory, CommitError> {
    history.check()?;
    if !valid_inventory_identity(identity) || objects.len() > MAX_RUN_INVENTORY_OBJECTS {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let mut chunks = Vec::new();
    let mut start = 0;
    let mut used = 0usize;
    let mut seen = HashSet::new();
    let mut bytes_total = 0u64;
    let mut records_total = 0u64;
    for (index, object) in objects.iter().enumerate() {
        history.check()?;
        validate_object(object, identity, &mut seen)
            .map_err(|_| CommitError::InvalidPreparedOutput)?;
        bytes_total = bytes_total
            .checked_add(object.bytes)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        records_total = records_total
            .checked_add(object.records)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let encoded = serde_json::to_vec(object).map_err(|_| CommitError::InvalidPreparedOutput)?;
        let size = encoded
            .len()
            .checked_add(1)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        if size > MAX_RUN_INVENTORY_SEGMENT_BYTES - SEGMENT_HEADER_BUDGET {
            return Err(CommitError::ArchiveEntryTooLarge);
        }
        if index > start
            && (index - start == MAX_RUN_INVENTORY_SEGMENT_OBJECTS
                || used + size > MAX_RUN_INVENTORY_SEGMENT_BYTES - SEGMENT_HEADER_BUDGET)
        {
            chunks.push((start, index));
            start = index;
            used = 0;
        }
        used += size;
    }
    if start < objects.len() {
        chunks.push((start, objects.len()));
    }
    if chunks.len() > MAX_RUN_INVENTORY_SEGMENTS {
        return Err(CommitError::ArchiveEntryTooLarge);
    }

    let mut segments: Vec<InventorySegmentRef> = Vec::with_capacity(chunks.len());
    for (start, end) in chunks {
        history.check()?;
        let segment = ViewSegment {
            schema_version: super::VIEW_SEGMENT_SCHEMA_VERSION,
            connection_id: identity.connection_id.clone(),
            stream: identity.stream.clone(),
            objects: objects[start..end].to_vec(),
        };
        let encoded =
            serde_json::to_vec(&segment).map_err(|_| CommitError::InvalidPreparedOutput)?;
        if encoded.len() > MAX_RUN_INVENTORY_SEGMENT_BYTES {
            return Err(CommitError::ArchiveEntryTooLarge);
        }
        let sha256 = sha256_hex(&encoded);
        let path = view_segment_path(&identity.connection_id, &sha256);
        let bounded = store.supervise_lease(clock(), history.timeout(timeout)?)?;
        history.check()?;
        let written = store.create_immutable(&path, encoded.clone(), bounded);
        history.check()?;
        let generation = match written {
            Ok(generation) if generation > 0 => generation,
            Ok(_) => return Err(CommitError::StoreFailure),
            Err(CommitError::StoreFailure) => {
                let bounded = store.supervise_lease(clock(), history.timeout(timeout)?)?;
                match history.complete(store.read(&path, bounded))? {
                    Some(existing) if existing.generation > 0 && existing.bytes == encoded => {
                        existing.generation
                    }
                    _ => return Err(CommitError::StoreFailure),
                }
            }
            Err(error) => return Err(error),
        };
        let data = ViewSegmentRef {
            path,
            generation,
            sha256,
            bytes: encoded.len() as u64,
            objects: (end - start) as u64,
        };
        let bounded = store.supervise_lease(clock(), history.timeout(timeout)?)?;
        history.complete(super::view_segments::read_segment(
            store,
            &identity.connection_id,
            &identity.stream,
            &data,
            bounded,
        ))?;
        segments.push(InventorySegmentRef {
            index: segments.len() as u32,
            previous_sha256: segments.last().map(|previous| previous.data.sha256.clone()),
            identity_sha256: identity_digest(identity)?,
            data,
        });
    }
    let mut inventory = RunInventory {
        schema_version: RUN_INVENTORY_SCHEMA_VERSION,
        identity: identity.clone(),
        segments,
        objects: objects.len() as u64,
        bytes: bytes_total,
        records: records_total,
        sha256: String::new(),
    };
    inventory.sha256 = inventory_digest(&inventory)?;
    validate_descriptor(identity, &inventory)?;
    history.check()?;
    Ok(inventory)
}

/// Visit segments in publication order under one deadline and cancellation
/// context. A `true` callback result stops further callbacks, but *not* the
/// remaining integrity checks. Callers must defer externally visible effects
/// until the entire visit succeeds, since an error can follow a callback.
#[allow(clippy::too_many_arguments)]
pub(super) fn visit_inventory<S: CommitControlPort + ?Sized>(
    store: &mut S,
    expected: &RunInventoryIdentity,
    inventory: &RunInventory,
    timeout: Duration,
    history: &mut HistoryReadContext<'_>,
    mut visit: impl FnMut(&mut S, &[ObjectRef], &HistoryReadContext<'_>) -> Result<bool, CommitError>,
) -> Result<bool, CommitError> {
    history.check()?;
    validate_descriptor(expected, inventory)?;
    let mut seen = HashSet::new();
    let mut count = 0u64;
    let mut bytes = 0u64;
    let mut records = 0u64;
    let mut stopped = false;
    for reference in &inventory.segments {
        let objects = history.complete(super::view_segments::read_segment(
            store,
            &expected.connection_id,
            &expected.stream,
            &reference.data,
            history.timeout(timeout)?,
        ))?;
        for object in &objects {
            history.check()?;
            validate_object(object, expected, &mut seen)?;
            count = count.checked_add(1).ok_or(CommitError::InvalidManifest)?;
            bytes = bytes
                .checked_add(object.bytes)
                .ok_or(CommitError::InvalidManifest)?;
            records = records
                .checked_add(object.records)
                .ok_or(CommitError::InvalidManifest)?;
        }
        if !stopped {
            stopped = visit(store, &objects, history)?;
        }
        history.check()?;
    }
    if (count, bytes, records) != (inventory.objects, inventory.bytes, inventory.records) {
        return Err(CommitError::InvalidManifest);
    }
    history.check()?;
    Ok(stopped)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commit::{CasResult, VersionedObject};
    use crate::execution::CancellationPort;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, Ordering};

    const TIMEOUT: Duration = Duration::from_secs(30);

    #[derive(Default)]
    struct Store {
        objects: BTreeMap<String, VersionedObject>,
        generation: u64,
        lose_next_create: bool,
        lease_checks: usize,
    }

    impl CommitControlPort for Store {
        fn read(
            &mut self,
            path: &str,
            _: Duration,
        ) -> Result<Option<VersionedObject>, CommitError> {
            Ok(self.objects.get(path).cloned())
        }

        fn create_immutable(
            &mut self,
            path: &str,
            bytes: Vec<u8>,
            _: Duration,
        ) -> Result<u64, CommitError> {
            if self.objects.contains_key(path) {
                return Err(CommitError::StoreFailure);
            }
            self.generation += 1;
            self.objects.insert(
                path.to_owned(),
                VersionedObject {
                    bytes,
                    generation: self.generation,
                },
            );
            if std::mem::take(&mut self.lose_next_create) {
                Err(CommitError::StoreFailure)
            } else {
                Ok(self.generation)
            }
        }

        fn compare_and_swap(
            &mut self,
            _: &str,
            _: Option<u64>,
            _: Vec<u8>,
            _: Duration,
        ) -> Result<CasResult, CommitError> {
            panic!("inventory does not publish pointers")
        }

        fn supervise_lease(
            &mut self,
            _: DateTime<Utc>,
            timeout: Duration,
        ) -> Result<Duration, CommitError> {
            self.lease_checks += 1;
            Ok(timeout)
        }
    }

    fn identity() -> RunInventoryIdentity {
        RunInventoryIdentity {
            connection_id: "connection".into(),
            run_id: "run".into(),
            attempt_id: "attempt".into(),
            stream: "logical-stream".into(),
            carried: vec![AttemptScope {
                run_id: "previous-run".into(),
                attempt_id: "previous-attempt".into(),
            }],
        }
    }

    fn refs(count: usize) -> Vec<ObjectRef> {
        (0..count)
            .map(|index| {
                let scope = if index == 0 {
                    "previous-run/previous-attempt"
                } else {
                    "run/attempt"
                };
                ObjectRef {
                    path: format!(
                        "prefix/staging/connection/{scope}/stream-00002/part-{index:05}.parquet"
                    ),
                    generation: 10_000 + index as u64,
                    sha256: sha256_hex(index.to_be_bytes()),
                    bytes: 10_000 + index as u64,
                    records: 1 + index as u64 % 3,
                }
            })
            .collect()
    }

    fn write(store: &mut Store, refs: &[ObjectRef]) -> Result<RunInventory, CommitError> {
        write_inventory(
            store,
            &identity(),
            refs,
            TIMEOUT,
            &mut HistoryReadContext::new(TIMEOUT, None),
            &Utc::now,
        )
    }

    fn visit(
        store: &mut Store,
        descriptor: &RunInventory,
        mut callback: impl FnMut(&[ObjectRef]) -> bool,
    ) -> Result<bool, CommitError> {
        visit_inventory(
            store,
            &identity(),
            descriptor,
            TIMEOUT,
            &mut HistoryReadContext::new(TIMEOUT, None),
            |_, objects, _| Ok(callback(objects)),
        )
    }

    #[test]
    fn realistic_inventory_round_trips_in_order_and_reuses_immutable_segments() {
        let mut store = Store {
            lose_next_create: true,
            ..Store::default()
        };
        let expected = refs(5_460);
        let descriptor = write(&mut store, &expected).unwrap();
        assert_eq!(descriptor.objects, expected.len() as u64);
        assert_eq!(
            descriptor.bytes,
            expected.iter().map(|object| object.bytes).sum::<u64>()
        );
        assert_eq!(
            descriptor.records,
            expected.iter().map(|object| object.records).sum::<u64>()
        );
        assert!(descriptor.segments.len() > 1);
        assert!(serde_json::to_vec(&descriptor).unwrap().len() < MAX_POINTER_BYTES);
        assert!(store.lease_checks >= descriptor.segments.len() * 2);
        let mut actual = Vec::new();
        assert!(
            !visit(&mut store, &descriptor, |batch| {
                actual.extend_from_slice(batch);
                false
            })
            .unwrap()
        );
        assert_eq!(actual, expected);
        let generation = store.generation;
        assert_eq!(write(&mut store, &expected).unwrap(), descriptor);
        assert_eq!(store.generation, generation);
    }

    #[test]
    fn rejects_changed_identity_scopes_totals_and_segment_order() {
        let mut store = Store::default();
        let descriptor = write(&mut store, &refs(300)).unwrap();
        let mut changed = descriptor.clone();
        changed.identity.run_id = "other".into();
        changed.sha256 = inventory_digest(&changed).unwrap();
        assert!(visit(&mut store, &changed, |_| false).is_err());
        let mut changed = descriptor.clone();
        changed.bytes += 1;
        changed.sha256 = inventory_digest(&changed).unwrap();
        assert!(visit(&mut store, &changed, |_| false).is_err());
        let mut changed = descriptor.clone();
        changed.segments.swap(0, 1);
        changed.sha256 = inventory_digest(&changed).unwrap();
        assert!(visit(&mut store, &changed, |_| false).is_err());
        let mut changed = descriptor.clone();
        changed.segments[0].identity_sha256 = "0".repeat(64);
        changed.sha256 = inventory_digest(&changed).unwrap();
        assert!(visit(&mut store, &changed, |_| false).is_err());
    }

    #[test]
    fn missing_or_corrupt_later_segment_fails_even_after_callback_stops() {
        let mut store = Store::default();
        let descriptor = write(&mut store, &refs(300)).unwrap();
        let last = descriptor.segments.last().unwrap().data.path.clone();
        let original = store.objects.remove(&last).unwrap();
        let mut calls = 0;
        assert!(
            visit(&mut store, &descriptor, |_| {
                calls += 1;
                true
            })
            .is_err()
        );
        assert_eq!(calls, 1);
        store.objects.insert(last.clone(), original);
        store.objects.get_mut(&last).unwrap().bytes.push(b'!');
        assert!(visit(&mut store, &descriptor, |_| true).is_err());
    }

    #[test]
    fn rejects_invalid_scope_duplicates_and_overflow_before_writing() {
        let mut store = Store::default();
        let mut objects = refs(2);
        objects[1] = objects[0].clone();
        assert_eq!(
            write(&mut store, &objects),
            Err(CommitError::InvalidPreparedOutput)
        );
        let mut objects = refs(1);
        objects[0].path = "staging/connection/other/attempt/stream/part.parquet".into();
        assert_eq!(
            write(&mut store, &objects),
            Err(CommitError::InvalidPreparedOutput)
        );
        objects[0].path = "prefix/staging/connection/run/attempt".into();
        assert_eq!(
            write(&mut store, &objects),
            Err(CommitError::InvalidPreparedOutput)
        );
        let mut objects = refs(2);
        objects[0].records = u64::MAX;
        assert_eq!(
            write(&mut store, &objects),
            Err(CommitError::InvalidPreparedOutput)
        );
        assert!(store.objects.is_empty());
    }

    struct Cancel(AtomicBool);
    impl CancellationPort for Cancel {
        fn is_cancelled(&self) -> bool {
            self.0.load(Ordering::Relaxed)
        }
    }

    #[test]
    fn cancellation_and_deadline_are_shared_across_the_visit() {
        let mut store = Store::default();
        let descriptor = write(&mut store, &refs(300)).unwrap();
        let cancelled = Cancel(AtomicBool::new(false));
        let mut history = HistoryReadContext::new(TIMEOUT, Some(&cancelled));
        assert!(
            visit_inventory(
                &mut store,
                &identity(),
                &descriptor,
                TIMEOUT,
                &mut history,
                |_, _, _| {
                    cancelled.0.store(true, Ordering::Relaxed);
                    Ok(false)
                },
            )
            .is_err()
        );
        let mut expired = HistoryReadContext::new(Duration::ZERO, None);
        assert!(
            visit_inventory(
                &mut store,
                &identity(),
                &descriptor,
                TIMEOUT,
                &mut expired,
                |_, _, _| Ok(false),
            )
            .is_err()
        );
    }

    #[test]
    fn empty_inventory_is_explicit_and_valid() {
        let mut store = Store::default();
        let descriptor = write(&mut store, &[]).unwrap();
        assert!(descriptor.segments.is_empty());
        assert_eq!(descriptor.objects, 0);
        assert!(!visit(&mut store, &descriptor, |_| panic!("no segments")).unwrap());
    }
}

#[cfg(test)]
mod golden_digests {
    use super::*;

    fn golden_identity() -> RunInventoryIdentity {
        RunInventoryIdentity {
            connection_id: "connection".into(),
            run_id: "run".into(),
            attempt_id: "attempt".into(),
            stream: "logical-stream".into(),
            carried: vec![AttemptScope {
                run_id: "previous-run".into(),
                attempt_id: "previous-attempt".into(),
            }],
        }
    }

    fn golden_inventory(segments: Vec<InventorySegmentRef>) -> RunInventory {
        RunInventory {
            schema_version: RUN_INVENTORY_SCHEMA_VERSION,
            identity: golden_identity(),
            segments,
            objects: 3,
            bytes: 300,
            records: 7,
            sha256: String::new(),
        }
    }

    #[test]
    fn identity_digest_matches_the_recorded_literal() {
        assert_eq!(
            identity_digest(&golden_identity()).unwrap(),
            "fe699051d270e2e33680d968ea94b0d05f415257a45e1d07a812ac64b5462449"
        );
    }

    #[test]
    fn inventory_digest_without_segments_matches_the_recorded_literal() {
        assert_eq!(
            inventory_digest(&golden_inventory(Vec::new())).unwrap(),
            "896c91eb16be1ea050ef59deb757270fbb77e32f92a01506cf1032f1870df5c7"
        );
    }

    #[test]
    fn inventory_digest_with_a_segment_matches_the_recorded_literal() {
        let segment = InventorySegmentRef {
            index: 0,
            previous_sha256: None,
            identity_sha256: "c".repeat(64),
            data: ViewSegmentRef {
                path: "connections/connection/run-inventory/segments/0.json".into(),
                generation: 4,
                sha256: "e".repeat(64),
                bytes: 128,
                objects: 3,
            },
        };
        assert_eq!(
            inventory_digest(&golden_inventory(vec![segment])).unwrap(),
            "dbe739f9ad8ead1e3b130f4d4790d59de9ac6311fb95e1685608d4178fb99a8e"
        );
    }
}
