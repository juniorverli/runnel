//! Maintenance-specific operations on the shared continuation protocol.
use super::*;
use crate::commit::repartition::paths;
use std::time::Instant;

pub(super) fn maintenance_remaining(
    started: Instant,
    timeout: Duration,
) -> Result<Duration, CommitError> {
    timeout
        .checked_sub(started.elapsed())
        .filter(|left| !left.is_zero())
        .ok_or(CommitError::Cancelled)
}

/// The held maintenance generation and the next input boundary to process.
pub(in crate::commit) struct MaintenanceBegun {
    pub handle: ContinuationHandle,
    pub position: MaintenancePosition,
    pub pointer_generation: u64,
}

/// An abandoned generation may be replaced only when its durable record proves it cannot resume.
pub(in crate::commit) fn maintenance_abandonable<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    stream: &str,
    entry: &ContinuationRef,
    now: DateTime<Utc>,
    timeout: Duration,
) -> Result<bool, CommitError> {
    if !entry.is_valid() {
        return Err(CommitError::InvalidPointer);
    }
    let stored = store
        .read(&record_path(connection_id, &entry.key), timeout)?
        .ok_or(CommitError::InvalidPointer)?;
    let record = decode_record(&stored.bytes, &entry.key).ok_or(CommitError::InvalidPointer)?;
    if record.generation_id != entry.generation_id
        || !record.attempts.starts_with(&entry.attempts)
        || record.identity.connection_id != connection_id
        || record.identity.stream != stream
    {
        return Err(CommitError::InvalidPointer);
    }
    Ok(record.identity.maintenance_sha256.is_some()
        && (record.status == ContinuationStatus::Closed
            || record.attempts.len() >= MAX_CONTINUATION_ATTEMPTS
            || record.expired(now, Duration::from_secs(record.max_age_seconds))))
}

pub(in crate::commit) fn maintenance_for_run<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    run_id: &str,
    timeout: Duration,
    history: &mut crate::commit::HistoryReadContext<'_>,
) -> Result<bool, CommitError> {
    for (stream, entry) in &pointer.continuations {
        if !entry.attempts.iter().any(|scope| scope.run_id == run_id) {
            continue;
        }
        let stored = history
            .complete(store.read(
                &record_path(connection_id, &entry.key),
                history.timeout(timeout)?,
            ))?
            .ok_or(CommitError::InvalidPointer)?;
        let record = decode_record(&stored.bytes, &entry.key).ok_or(CommitError::InvalidPointer)?;
        if record.generation_id != entry.generation_id
            || !record.attempts.starts_with(&entry.attempts)
            || record.identity.connection_id != connection_id
            || record.identity.stream != *stream
        {
            return Err(CommitError::InvalidPointer);
        }
        if record.identity.maintenance_sha256.is_some()
            && record.status == ContinuationStatus::Active
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Adopt a maintenance generation using the existing continuation record and registry.
pub(in crate::commit) fn begin_maintenance<S: CommitControlPort + ?Sized>(
    store: &mut S,
    holder: &Holder<'_>,
    identity: &ContinuationIdentity,
    max_age: Duration,
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: Duration,
) -> Result<MaintenanceBegun, CommitError> {
    let started = Instant::now();
    if !identity.is_valid()
        || identity.connection_id != holder.connection_id
        || identity.maintenance_sha256.is_none()
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let key = identity.key()?;
    let (pointer, _) = read_active_pointer(
        store,
        holder,
        clock,
        maintenance_remaining(started, timeout)?,
    )?;
    let path = record_path(holder.connection_id, &key);
    let bounded = store.supervise_lease(clock(), maintenance_remaining(started, timeout)?)?;
    let stored = store.read(&path, bounded)?;
    let expected = stored.as_ref().map(|object| object.generation);
    let max_age_seconds = max_age.as_secs().max(1);
    let entry = pointer.continuations.get(&identity.stream);
    let abandon = if let Some(entry) = entry {
        let bounded = store.supervise_lease(clock(), maintenance_remaining(started, timeout)?)?;
        maintenance_abandonable(
            store,
            holder.connection_id,
            &identity.stream,
            entry,
            clock(),
            bounded,
        )?
    } else {
        false
    };
    if abandon && entry.is_some_and(|entry| entry.key == key) {
        return Err(CommitError::InvalidPointer);
    }
    let mut record = if let Some(entry) = entry.filter(|_| !abandon) {
        if entry.key != key {
            return Err(CommitError::ConcurrentModification);
        }
        let record = stored
            .as_ref()
            .and_then(|s| decode_record(&s.bytes, &key))
            .ok_or(CommitError::InvalidPointer)?;
        if record.generation_id != entry.generation_id
            || !record.attempts.starts_with(&entry.attempts)
            || record.status != ContinuationStatus::Active
            || record.identity != *identity
            || record.attempts.len() >= MAX_CONTINUATION_ATTEMPTS
            || record.expired(
                clock(),
                max_age.min(Duration::from_secs(record.max_age_seconds)),
            )
        {
            return Err(CommitError::InvalidPointer);
        }
        let mut count = 0u64;
        let mut records = 0u64;
        walk_with_store(
            store,
            &key,
            &record,
            |store, reference| {
                let bounded =
                    store.supervise_lease(clock(), maintenance_remaining(started, timeout)?)?;
                read_verified_record(store, reference, bounded)
            },
            |store, objects| {
                for object in objects {
                    let scope = path_scope(&object.path, holder.connection_id)
                        .ok_or(CommitError::InvalidPointer)?;
                    if !record.attempts.contains(&scope)
                        || object.generation == 0
                        || !valid_digest(&object.sha256)
                    {
                        return Err(CommitError::InvalidPointer);
                    }
                    count = count.checked_add(1).ok_or(CommitError::InvalidPointer)?;
                    records = records
                        .checked_add(object.records)
                        .ok_or(CommitError::InvalidPointer)?;
                    let bounded =
                        store.supervise_lease(clock(), maintenance_remaining(started, timeout)?)?;
                    store.verify_output(object, bounded)?;
                }
                Ok(false)
            },
        )?;
        if count != record.object_count() || records != record.records {
            return Err(CommitError::InvalidPointer);
        }
        if record.attempts.contains(&holder.scope()) {
            return Err(CommitError::InvalidPreparedOutput);
        }
        record
    } else {
        ContinuationRecord {
            version: CONTINUATION_SCHEMA_VERSION,
            identity: identity.clone(),
            generation_id: format!("{}.{}", holder.run_id, holder.attempt_id),
            status: ContinuationStatus::Active,
            attempts: Vec::new(),
            saved_at: clock(),
            max_age_seconds,
            pages: 0,
            records: 0,
            position: None,
            maintenance_position: None,
            inline: Vec::new(),
            spilled: None,
            spilled_objects: 0,
        }
    };
    let position = record.maintenance_position.clone().unwrap_or_default();
    record.attempts.push(holder.scope());
    record.max_age_seconds = max_age_seconds;
    let bounded = store.supervise_lease(clock(), maintenance_remaining(started, timeout)?)?;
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
        crate::commit::POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE,
        clock,
        maintenance_remaining(started, timeout)?,
    )?;
    Ok(MaintenanceBegun {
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
        position,
        pointer_generation,
    })
}

const OUTPUT_SEGMENT_BUDGET: usize = MAX_POINTER_BYTES - 4096;

/// Reject inventories which cannot fit even under the smallest possible encoding.
pub(in crate::commit) fn maintenance_output_capacity(
    connection_id: &str,
) -> Result<u64, CommitError> {
    let minimum_object = ObjectRef {
        path: String::new(),
        generation: 1,
        sha256: "0".repeat(64),
        bytes: 0,
        records: 0,
    };
    let minimum_segment = ViewSegmentRef {
        path: crate::commit::view_segment_path(connection_id, &"0".repeat(64)),
        generation: 1,
        sha256: "0".repeat(64),
        bytes: 1,
        objects: 1,
    };
    let object_bytes = serde_json::to_vec(&minimum_object)
        .map_err(|_| CommitError::InvalidPointer)?
        .len()
        .max(1);
    let reference_bytes = serde_json::to_vec(&minimum_segment)
        .map_err(|_| CommitError::InvalidPointer)?
        .len()
        .max(1);
    let max_segments = (MAX_POINTER_BYTES / 2) / reference_bytes;
    let max_objects = max_segments.saturating_mul(MAX_POINTER_BYTES / object_bytes);
    Ok(max_objects as u64)
}

#[allow(clippy::too_many_arguments)]
fn write_packed_segment<S: CommitControlPort + ?Sized>(
    store: &mut S,
    holder: &Holder<'_>,
    stream: &str,
    objects: &mut Vec<ObjectRef>,
    references: &mut Vec<ViewSegmentRef>,
    ref_bytes: &mut usize,
    clock: &dyn Fn() -> DateTime<Utc>,
    started: Instant,
    timeout: Duration,
) -> Result<(), CommitError> {
    if objects.is_empty() {
        return Ok(());
    }
    objects.reverse();
    let count = objects.len() as u64;
    let segment = crate::commit::ViewSegment {
        schema_version: crate::commit::VIEW_SEGMENT_SCHEMA_VERSION,
        connection_id: holder.connection_id.to_owned(),
        stream: stream.to_owned(),
        objects: std::mem::take(objects),
    };
    let bytes = serde_json::to_vec(&segment).map_err(|_| CommitError::InvalidPointer)?;
    if bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::ArchiveEntryTooLarge);
    }
    let sha256 = hex::encode(sha2::Sha256::digest(&bytes));
    let path = crate::commit::view_segment_path(holder.connection_id, &sha256);
    let bounded = store.supervise_lease(clock(), maintenance_remaining(started, timeout)?)?;
    let generation = match store.create_immutable(&path, bytes.clone(), bounded) {
        Ok(generation) if generation > 0 => generation,
        _ => match store.read(&path, bounded)? {
            Some(existing) if existing.generation > 0 && existing.bytes == bytes => {
                existing.generation
            }
            _ => return Err(CommitError::StoreFailure),
        },
    };
    let reference = ViewSegmentRef {
        path,
        generation,
        sha256,
        bytes: bytes.len() as u64,
        objects: count,
    };
    *ref_bytes = ref_bytes
        .checked_add(
            serde_json::to_vec(&reference)
                .map_err(|_| CommitError::InvalidPointer)?
                .len()
                + 1,
        )
        .ok_or(CommitError::PointerTooLarge)?;
    if *ref_bytes > MAX_POINTER_BYTES / 2 {
        return Err(CommitError::PointerTooLarge);
    }
    references.push(reference);
    Ok(())
}

/// Build packed ordered view segments while holding at most one output segment.
pub(in crate::commit) fn maintenance_segments<S: CommitControlPort + ?Sized>(
    store: &mut S,
    handle: &ContinuationHandle,
    holder: &Holder<'_>,
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: Duration,
) -> Result<(Vec<ViewSegmentRef>, Vec<AttemptScope>), CommitError> {
    let started = Instant::now();
    let (pointer, _) = read_active_pointer(
        store,
        holder,
        clock,
        maintenance_remaining(started, timeout)?,
    )?;
    let entry = pointer
        .continuations
        .get(&handle.record.identity.stream)
        .ok_or(CommitError::InvalidPreparedOutput)?;
    if entry.key != handle.key
        || entry.generation_id != handle.record.generation_id
        || entry.attempts != handle.record.attempts
        || entry.attempts.last() != Some(&holder.scope())
    {
        return Err(CommitError::FencedOwner);
    }
    let bounded = store.supervise_lease(clock(), maintenance_remaining(started, timeout)?)?;
    let stored = store
        .read(&record_path(holder.connection_id, &handle.key), bounded)?
        .ok_or(CommitError::InvalidPointer)?;
    if stored.generation != handle.record_generation
        || decode_record(&stored.bytes, &handle.key).as_ref() != Some(&handle.record)
    {
        return Err(CommitError::FencedOwner);
    }
    let mut references = Vec::new();
    let mut reference_bytes = 2usize;
    let mut buffered = Vec::new();
    let mut object_bytes = 0usize;
    walk_with_store(
        store,
        &handle.key,
        &handle.record,
        |store, reference| {
            let bounded =
                store.supervise_lease(clock(), maintenance_remaining(started, timeout)?)?;
            read_verified_record(store, reference, bounded)
        },
        |store, objects| {
            if objects.is_empty() {
                return Ok(false);
            }
            for object in objects {
                let scope = path_scope(&object.path, holder.connection_id)
                    .ok_or(CommitError::InvalidPreparedOutput)?;
                if !entry.attempts.contains(&scope) {
                    return Err(CommitError::InvalidPreparedOutput);
                }
                let bounded =
                    store.supervise_lease(clock(), maintenance_remaining(started, timeout)?)?;
                store.verify_output(object, bounded)?;
            }
            for object in objects.iter().rev() {
                let size = serde_json::to_vec(object)
                    .map_err(|_| CommitError::InvalidPointer)?
                    .len()
                    + 1;
                if size > OUTPUT_SEGMENT_BUDGET {
                    return Err(CommitError::ArchiveEntryTooLarge);
                }
                if object_bytes
                    .checked_add(size)
                    .is_none_or(|n| n > OUTPUT_SEGMENT_BUDGET)
                {
                    write_packed_segment(
                        store,
                        holder,
                        &handle.record.identity.stream,
                        &mut buffered,
                        &mut references,
                        &mut reference_bytes,
                        clock,
                        started,
                        timeout,
                    )?;
                    object_bytes = 0;
                }
                object_bytes += size;
                buffered.push(object.clone());
            }
            Ok(false)
        },
    )?;
    write_packed_segment(
        store,
        holder,
        &handle.record.identity.stream,
        &mut buffered,
        &mut references,
        &mut reference_bytes,
        clock,
        started,
        timeout,
    )?;
    references.reverse();
    Ok((references, entry.attempts.clone()))
}

/// Confirm exactly one complete input object and its verified attempt-scoped outputs.
pub fn confirm_repartition_input<S: CommitControlPort + ?Sized>(
    store: &mut S,
    handle: &mut ContinuationHandle,
    position: MaintenancePosition,
    objects: Vec<ObjectRef>,
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: Duration,
) -> Result<(), CommitError> {
    let started = Instant::now();
    if handle.record.identity.maintenance_sha256.is_none() || objects.len() > MAX_SEGMENT_OBJECTS {
        return Err(CommitError::InvalidPreparedOutput);
    }
    if position.output_objects > handle.maintenance_output_capacity {
        return Err(CommitError::PointerTooLarge);
    }
    let plan = handle
        .maintenance_plan
        .as_ref()
        .cloned()
        .ok_or(CommitError::InvalidPreparedOutput)?;
    let previous = handle
        .record
        .maintenance_position
        .clone()
        .unwrap_or_default();
    if handle
        .maintenance_input_batch
        .as_ref()
        .is_none_or(|(start, batch)| {
            previous.next_input < *start
                || previous.next_input.saturating_sub(*start) >= batch.len() as u64
        })
    {
        handle.maintenance_input_batch = None;
        let bounded = store.supervise_lease(clock(), maintenance_remaining(started, timeout)?)?;
        let batch = crate::commit::repartition::indexed_repartition_batch(
            store,
            &plan,
            &handle.maintenance_input_ends,
            previous.next_input,
            bounded,
        )?;
        handle.maintenance_input_batch = Some((previous.next_input, batch));
    }
    let (start, batch) = handle
        .maintenance_input_batch
        .as_ref()
        .ok_or(CommitError::InvalidPointer)?;
    let input = batch
        .get((previous.next_input - start) as usize)
        .ok_or(CommitError::InvalidPreparedOutput)?;
    let sum = objects
        .iter()
        .try_fold(0u64, |sum, object| sum.checked_add(object.records))
        .ok_or(CommitError::InvalidPreparedOutput)?;
    if sum != input.records
        || previous.next_input.checked_add(1) != Some(position.next_input)
        || previous.input_bytes.checked_add(input.bytes) != Some(position.input_bytes)
        || previous.input_records.checked_add(input.records) != Some(position.input_records)
        || previous.output_objects.checked_add(objects.len() as u64)
            != Some(position.output_objects)
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let scope = handle
        .record
        .attempts
        .last()
        .ok_or(CommitError::InvalidPointer)?;
    let expected_prefix = paths::attempt_staging_prefix(
        &plan.target_prefix,
        &plan.connection_id,
        &scope.run_id,
        &scope.attempt_id,
    );
    let mut parts = handle.maintenance_parts.clone();
    for object in &objects {
        if object.generation == 0
            || !valid_digest(&object.sha256)
            || !object.path.starts_with(&expected_prefix)
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        let relative = object
            .path
            .strip_prefix(&expected_prefix)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let (directory, file) = relative
            .rsplit_once('/')
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let (stem, extension) = file
            .rsplit_once('.')
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let number = stem
            .strip_prefix("part-")
            .and_then(|v| v.parse::<u64>().ok())
            .ok_or(CommitError::InvalidPreparedOutput)?;
        if stem != format!("part-{number:05}")
            || !matches!(extension, "avro" | "parquet" | "csv" | "orc")
            || directory.len() > 1024
            || !directory.contains("/partition_date=")
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        let next = parts.entry(directory.to_owned()).or_default();
        if *next != number {
            return Err(CommitError::InvalidPreparedOutput);
        }
        *next = next
            .checked_add(1)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        if parts.len() > 1024
            || parts
                .keys()
                .map(|key| key.len().saturating_add(32))
                .sum::<usize>()
                > MAX_RECORD_BYTES
        {
            return Err(CommitError::ArchiveEntryTooLarge);
        }
        let bounded = store.supervise_lease(clock(), maintenance_remaining(started, timeout)?)?;
        store.verify_output(object, bounded)?;
    }
    let mut record = handle.record.clone();
    record.pages = position.next_input;
    record.records = position.input_records;
    record.maintenance_position = Some(position);
    record.saved_at = clock();
    record.max_age_seconds = handle.max_age_seconds;
    record.inline.extend(objects);
    if record.inline.len() > INLINE_OBJECTS {
        let moved = std::mem::take(&mut record.inline);
        for chunk in moved.chunks(MAX_SEGMENT_OBJECTS) {
            let segment = ContinuationSegment {
                version: CONTINUATION_SCHEMA_VERSION,
                connection_id: record.identity.connection_id.clone(),
                key: handle.key.clone(),
                objects: chunk.to_vec(),
                previous: record.spilled.take(),
            };
            let bytes =
                serde_json::to_vec(&segment).map_err(|_| CommitError::InvalidPreparedOutput)?;
            if bytes.len() as u64 > MAX_SEGMENT_BYTES {
                return Err(CommitError::ArchiveEntryTooLarge);
            }
            let sha256 = hex::encode(sha2::Sha256::digest(&bytes));
            let path = segment_path(&record.identity.connection_id, &sha256);
            let bounded =
                store.supervise_lease(clock(), maintenance_remaining(started, timeout)?)?;
            let generation = match store.create_immutable(&path, bytes.clone(), bounded) {
                Ok(generation) if generation > 0 => generation,
                _ => match store.read(&path, bounded)? {
                    Some(existing) if existing.generation > 0 && existing.bytes == bytes => {
                        existing.generation
                    }
                    _ => return Err(CommitError::StoreFailure),
                },
            };
            record.spilled_objects = record
                .spilled_objects
                .checked_add(segment.objects.len() as u64)
                .ok_or(CommitError::InvalidPreparedOutput)?;
            record.spilled = Some(ViewSegmentRef {
                path,
                generation,
                sha256,
                bytes: bytes.len() as u64,
                objects: segment.objects.len() as u64,
            });
        }
    }
    let bounded = store.supervise_lease(clock(), maintenance_remaining(started, timeout)?)?;
    let generation = swap(
        store,
        &record_path(&record.identity.connection_id, &handle.key),
        Some(handle.record_generation),
        encode_record(&record)?,
        bounded,
    )?;
    handle.record = record;
    handle.record_generation = generation;
    handle.maintenance_parts = parts;
    Ok(())
}

/// Remove a closed maintenance registry entry under the same fenced lease.
pub(in crate::commit) fn drop_closed_maintenance<S: CommitControlPort + ?Sized>(
    store: &mut S,
    holder: &Holder<'_>,
    identity: &ContinuationIdentity,
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: Duration,
) -> Result<u64, CommitError> {
    let started = Instant::now();
    let key = identity.key()?;
    let (mut pointer, generation) = read_active_pointer(
        store,
        holder,
        clock,
        maintenance_remaining(started, timeout)?,
    )?;
    let entry = pointer
        .continuations
        .get(&identity.stream)
        .ok_or(CommitError::FencedOwner)?;
    if entry.key != key || entry.attempts.last() != Some(&holder.scope()) {
        return Err(CommitError::FencedOwner);
    }
    let bounded = store.supervise_lease(clock(), maintenance_remaining(started, timeout)?)?;
    let stored = store
        .read(&record_path(holder.connection_id, &key), bounded)?
        .ok_or(CommitError::InvalidPointer)?;
    let record = decode_record(&stored.bytes, &key).ok_or(CommitError::InvalidPointer)?;
    if record.identity != *identity
        || record.generation_id != entry.generation_id
        || record.attempts != entry.attempts
        || record.status != ContinuationStatus::Closed
    {
        return Err(CommitError::FencedOwner);
    }
    pointer.drop_continuation(&identity.stream);
    let bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
    let bounded = store.supervise_lease(clock(), maintenance_remaining(started, timeout)?)?;
    swap(
        store,
        &pointer_path(holder.connection_id),
        Some(generation),
        bytes,
        bounded,
    )
}
