//! Bounded inline object lists for stream views (AD-4).
//!
//! A stream view may grow until the pointer no longer fits in [`MAX_POINTER_BYTES`]. When a
//! view holds more than [`VIEW_INLINE_OBJECTS_MAX`] objects inline, or the pointer is still past
//! half its limit after archiving, the writer moves the view's inline objects, oldest first,
//! into immutable view segments, filling the newest segment first, and records each segment's
//! exact reference in the view, inside the pointer CAS that would otherwise have grown the
//! pointer. Replacing a view drops its prior segments just as it drops prior inline objects. With segments of up
//! to 1 MiB, a view's references fit thousands of segments, millions of objects. A segment is created before the CAS and is reachable
//! only after it succeeds; an unreferenced segment is an ignored orphan.
//!
//! A view's objects are its segments' objects in order, then its inline objects. Readers verify
//! every segment's path, generation, size, digest, schema version, connection, stream and count,
//! and fail closed on any mismatch. A pointer holding a segment carries schema version
//! [`POINTER_SCHEMA_VERSION_VIEW_SEGMENTS`], which older binaries refuse rather than drop the
//! segments on their next write.
use super::{
    CommitControlPort, CommitError, CommitPointer, MAX_POINTER_BYTES, ObjectRef, StreamView,
    read_verified_record, valid_digest, valid_segment,
};
use serde::{Deserialize, Serialize};
use sha2::Digest;

pub const VIEW_SEGMENT_SCHEMA_VERSION: u32 = 1;
/// Pointer schema version once a view may hold segments, with or without an archive head.
pub const POINTER_SCHEMA_VERSION_VIEW_SEGMENTS: u32 = 3;
/// Inline objects a view keeps before they move into a segment.
pub const VIEW_INLINE_OBJECTS_MAX: usize = 256;
/// Past this size every view's inline objects move out, whatever their count.
const POINTER_VIEW_TRIGGER_BYTES: usize = MAX_POINTER_BYTES / 2;
/// Room in a segment for its objects; the rest is its header.
const SEGMENT_OBJECT_BUDGET_BYTES: usize = MAX_POINTER_BYTES - 4096;
/// Legacy callers materialize a complete view (including deduplication preflight).
/// Bound the reference count and encoded input size until those callers use the
/// streaming visitor. These ceilings are not a measurement or bound of RSS.
pub const MAX_MATERIALIZED_VIEW_OBJECTS: usize = 100_000;
pub const MAX_MATERIALIZED_VIEW_BYTES: u64 = 16 * 1024 * 1024;

/// Exact reference to one immutable view segment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewSegmentRef {
    pub path: String,
    pub generation: u64,
    pub sha256: String,
    pub bytes: u64,
    /// How many objects the segment lists.
    pub objects: u64,
}

/// Objects moved out of one view's inline list, oldest first.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewSegment {
    pub schema_version: u32,
    pub connection_id: String,
    pub stream: String,
    pub objects: Vec<ObjectRef>,
}

/// Content-addressed: identical content lands on the same path, so a retry after a crash reuses
/// the orphan, and different content never collides with it.
pub fn view_segment_path(connection_id: &str, sha256: &str) -> String {
    format!("connections/{connection_id}/view-segments/{sha256}.json")
}

fn json_len<T: Serialize + ?Sized>(value: &T) -> Result<usize, CommitError> {
    serde_json::to_vec(value)
        .map(|bytes| bytes.len())
        .map_err(|_| CommitError::InvalidPointer)
}

/// One view's objects moving out: its stream and its segment-sized chunks, oldest first.
type MovedObjects = (String, Vec<Vec<ObjectRef>>);

/// Split a verified ordered object inventory into bounded control-record chunks.
fn split_objects(objects: Vec<ObjectRef>) -> Result<Vec<Vec<ObjectRef>>, CommitError> {
    let mut chunks = vec![Vec::new()];
    let mut used = 0;
    for object in objects {
        let size = json_len(&object)? + 1;
        if size > SEGMENT_OBJECT_BUDGET_BYTES {
            return Err(CommitError::ArchiveEntryTooLarge);
        }
        if used + size > SEGMENT_OBJECT_BUDGET_BYTES {
            chunks.push(Vec::new());
            used = 0;
        }
        used += size;
        chunks.last_mut().expect("one chunk at least").push(object);
    }
    Ok(chunks)
}

/// Take the inline objects that move out of each view, each view's split into
/// segment-sized chunks, oldest first.
fn split_view_overflow(pointer: &mut CommitPointer) -> Result<Vec<MovedObjects>, CommitError> {
    let over_size = json_len(pointer)? > POINTER_VIEW_TRIGGER_BYTES;
    let mut moved = Vec::new();
    for (stream, view) in &mut pointer.streams {
        if view.objects.is_empty() || (!over_size && view.objects.len() <= VIEW_INLINE_OBJECTS_MAX)
        {
            continue;
        }
        let chunks = split_objects(std::mem::take(&mut view.objects))?;
        moved.push((stream.clone(), chunks));
    }
    Ok(moved)
}

/// Upper bound on the pointer once its views are segmented: each moved chunk becomes one ref of
/// the widest size. Pure, for the size check made before anything is written.
pub(crate) fn project_view_segments(pointer: &mut CommitPointer) -> Result<(), CommitError> {
    let moved = split_view_overflow(pointer)?;
    if moved.is_empty() {
        return Ok(());
    }
    for (stream, chunks) in moved {
        let view = pointer
            .streams
            .get_mut(&stream)
            .ok_or(CommitError::InvalidPointer)?;
        for chunk in chunks {
            view.segments.push(ViewSegmentRef {
                path: view_segment_path(
                    &"x".repeat(super::MAX_CONTROL_SEGMENT_BYTES),
                    &"0".repeat(64),
                ),
                generation: u64::MAX,
                sha256: "0".repeat(64),
                bytes: u64::MAX,
                objects: chunk.len() as u64,
            });
        }
    }
    pointer.schema_version = pointer
        .schema_version
        .max(POINTER_SCHEMA_VERSION_VIEW_SEGMENTS);
    Ok(())
}

/// Move inline view objects past their bound into new immutable segments and reference them,
/// before the pointer CAS that would otherwise have grown the pointer.
///
/// # Errors
/// `StoreFailure` when a segment cannot be written or read back; `ArchiveEntryTooLarge` for an
/// object too large for any segment.
pub fn segment_stream_views<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    pointer: &mut CommitPointer,
    timeout: std::time::Duration,
) -> Result<(), CommitError> {
    if !valid_segment(connection_id) {
        return Err(CommitError::InvalidConnectionId);
    }
    let moved = split_view_overflow(pointer)?;
    if moved.is_empty() {
        return Ok(());
    }
    for (stream, mut chunks) in moved {
        let view = pointer
            .streams
            .get_mut(&stream)
            .ok_or(CommitError::InvalidPointer)?;
        // The newest segment takes the moved objects while it has room, so segments stay
        // nearly full and the view's list of them grows slowly; the merged segment is a new
        // object, and the one it replaces becomes an orphan.
        if let Some(last) = view.segments.last().cloned() {
            let moving = json_len(&chunks[0])?;
            if (last.bytes as usize).saturating_add(moving) <= SEGMENT_OBJECT_BUDGET_BYTES {
                let mut merged = read_segment(store, connection_id, &stream, &last, timeout)?;
                merged.append(&mut chunks[0]);
                chunks[0] = merged;
                view.segments.pop();
            }
        }
        let references = write_segments(store, connection_id, &stream, chunks, timeout)?;
        pointer
            .streams
            .get_mut(&stream)
            .ok_or(CommitError::InvalidPointer)?
            .segments
            .extend(references);
    }
    pointer.schema_version = pointer
        .schema_version
        .max(POINTER_SCHEMA_VERSION_VIEW_SEGMENTS);
    Ok(())
}

/// Write content-addressed segments, reusing an identical immutable object on retry.
fn write_segments<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    stream: &str,
    chunks: Vec<Vec<ObjectRef>>,
    timeout: std::time::Duration,
) -> Result<Vec<ViewSegmentRef>, CommitError> {
    let mut references = Vec::with_capacity(chunks.len());
    for objects in chunks {
        let count = objects.len() as u64;
        let segment = ViewSegment {
            schema_version: VIEW_SEGMENT_SCHEMA_VERSION,
            connection_id: connection_id.to_owned(),
            stream: stream.to_owned(),
            objects,
        };
        let bytes = serde_json::to_vec(&segment).map_err(|_| CommitError::InvalidPointer)?;
        if bytes.len() > MAX_POINTER_BYTES {
            return Err(CommitError::ArchiveEntryTooLarge);
        }
        let sha256 = hex::encode(sha2::Sha256::digest(&bytes));
        let path = view_segment_path(connection_id, &sha256);
        let generation = match store.create_immutable(&path, bytes.clone(), timeout) {
            Ok(generation) => generation,
            Err(_) => match store.read(&path, timeout)? {
                Some(existing) if existing.generation > 0 && existing.bytes == bytes => {
                    existing.generation
                }
                _ => return Err(CommitError::StoreFailure),
            },
        };
        references.push(ViewSegmentRef {
            path,
            generation,
            sha256,
            bytes: bytes.len() as u64,
            objects: count,
        });
    }
    Ok(references)
}

/// Every object of a view, oldest first: its segments' objects in order, then its inline ones.
///
/// This compatibility API fails closed when the declared object count exceeds
/// [`MAX_MATERIALIZED_VIEW_OBJECTS`] or the encoded references exceed
/// [`MAX_MATERIALIZED_VIEW_BYTES`]. Callers needing larger views must use the
/// bounded visitor instead of collecting the whole view.
///
/// # Errors
/// `InvalidPointer` when a segment is missing, corrupt, or does not match its reference.
pub fn view_objects<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    stream: &str,
    view: &StreamView,
    timeout: std::time::Duration,
) -> Result<Vec<ObjectRef>, CommitError> {
    let mut count = u64::try_from(view.objects.len())
        .map_err(|_| CommitError::ViewMaterializationLimitExceeded)?;
    let mut bytes = 0_u64;
    for reference in &view.segments {
        count = count
            .checked_add(reference.objects)
            .ok_or(CommitError::ViewMaterializationLimitExceeded)?;
        bytes = bytes
            .checked_add(reference.bytes)
            .ok_or(CommitError::ViewMaterializationLimitExceeded)?;
        if count > MAX_MATERIALIZED_VIEW_OBJECTS as u64 || bytes > MAX_MATERIALIZED_VIEW_BYTES {
            return Err(CommitError::ViewMaterializationLimitExceeded);
        }
    }
    if count > MAX_MATERIALIZED_VIEW_OBJECTS as u64 {
        return Err(CommitError::ViewMaterializationLimitExceeded);
    }
    for object in &view.objects {
        let remaining = usize::try_from(MAX_MATERIALIZED_VIEW_BYTES - bytes)
            .map_err(|_| CommitError::ViewMaterializationLimitExceeded)?;
        let size =
            crate::execution::bounded_json_size(object, remaining).map_err(
                |error| match error {
                    crate::execution::BoundedJsonSizeError::LimitExceeded => {
                        CommitError::ViewMaterializationLimitExceeded
                    }
                    crate::execution::BoundedJsonSizeError::Serialization => {
                        CommitError::InvalidPointer
                    }
                },
            )?;
        bytes += size as u64;
    }
    let mut objects = Vec::new();
    for reference in &view.segments {
        objects.extend(read_segment(
            store,
            connection_id,
            stream,
            reference,
            timeout,
        )?);
    }
    objects.extend(view.objects.iter().cloned());
    Ok(objects)
}

/// Stream a view's objects, oldest first, one segment at a time, under one shared history
/// budget. `visit` receives each segment's objects (the inline ones last) and returns `true`
/// to stop early. Only one segment is held at once; a missing or corrupt segment fails closed.
///
/// # Errors
/// As [`view_objects`], plus the deadline and cancellation of `history`.
pub(super) fn visit_view_objects<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    stream: &str,
    view: &StreamView,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
    mut visit: impl FnMut(&[ObjectRef]) -> bool,
) -> Result<(), CommitError> {
    visit_view_objects_with_store(
        store,
        connection_id,
        stream,
        view,
        timeout,
        history,
        |_, objects, _| Ok(visit(objects)),
    )
}

/// As `visit_view_objects`, while allowing the visitor to read referenced output under the
/// same deadline. The callback sees at most one verified segment at a time.
pub(super) fn visit_view_objects_with_store<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    stream: &str,
    view: &StreamView,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
    mut visit: impl FnMut(
        &mut S,
        &[ObjectRef],
        &super::HistoryReadContext<'_>,
    ) -> Result<bool, CommitError>,
) -> Result<(), CommitError> {
    for reference in &view.segments {
        let read_timeout = history.timeout(timeout)?;
        let objects = history.complete(read_segment(
            store,
            connection_id,
            stream,
            reference,
            read_timeout,
        ))?;
        if visit(store, &objects, history)? {
            return history.check();
        }
    }
    history.check()?;
    visit(store, &view.objects, history)?;
    history.check()
}

/// Verify a segmented inventory and its attempt scopes even when a visitor stops early.
#[allow(clippy::too_many_arguments)]
pub(super) fn visit_scoped_segments<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    stream: &str,
    segments: &[ViewSegmentRef],
    attempts: &[super::AttemptScope],
    expected_records: Option<u64>,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
    mut visit: impl FnMut(
        &mut S,
        &[ObjectRef],
        &mut super::HistoryReadContext<'_>,
    ) -> Result<bool, CommitError>,
) -> Result<bool, CommitError> {
    let mut records = 0u64;
    let mut stopped = false;
    for reference in segments {
        let objects = history.complete(read_segment(
            store,
            connection_id,
            stream,
            reference,
            history.timeout(timeout)?,
        ))?;
        for object in &objects {
            let scope = super::continuation::path_scope(&object.path, connection_id)
                .ok_or(CommitError::InvalidManifest)?;
            if object.generation == 0 || !valid_digest(&object.sha256) || !attempts.contains(&scope)
            {
                return Err(CommitError::InvalidManifest);
            }
            records = records
                .checked_add(object.records)
                .ok_or(CommitError::InvalidManifest)?;
        }
        if !stopped {
            stopped = visit(store, &objects, history)?;
        }
        history.check()?;
    }
    if Some(records) != expected_records {
        return Err(CommitError::InvalidManifest);
    }
    Ok(stopped)
}

/// How many objects a view holds: its segments' declared counts plus its inline objects. `None`
/// when the count overflows, which no valid view does.
pub fn view_len(view: &StreamView) -> Option<u64> {
    view.segments
        .iter()
        .try_fold(u64::try_from(view.objects.len()).ok()?, |count, segment| {
            count.checked_add(segment.objects)
        })
}

/// The view's objects at positions `from` up to `to` (exclusive), oldest first at position 0.
/// Only the segments holding those positions are read, each verified against its reference, so a
/// caller that already knows a view's older objects reads only the newer ones. A range past the
/// view's end is cut at the end.
///
/// # Errors
/// As [`view_objects`] for a missing or corrupt segment; `ViewMaterializationLimitExceeded` when
/// the range spans more than [`MAX_MATERIALIZED_VIEW_OBJECTS`].
pub fn view_objects_range<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    stream: &str,
    view: &StreamView,
    from: u64,
    to: u64,
    timeout: std::time::Duration,
) -> Result<Vec<ObjectRef>, CommitError> {
    let to = to.min(view_len(view).ok_or(CommitError::InvalidPointer)?);
    if from >= to {
        return Ok(Vec::new());
    }
    if to - from > MAX_MATERIALIZED_VIEW_OBJECTS as u64 {
        return Err(CommitError::ViewMaterializationLimitExceeded);
    }
    let mut objects = Vec::new();
    let mut start = 0_u64;
    let wanted = |start: u64, items: &[ObjectRef]| {
        items
            .iter()
            .enumerate()
            .filter(|(index, _)| (from..to).contains(&(start + *index as u64)))
            .map(|(_, object)| object.clone())
            .collect::<Vec<_>>()
    };
    for reference in &view.segments {
        let end = start
            .checked_add(reference.objects)
            .ok_or(CommitError::InvalidPointer)?;
        if end > from && start < to {
            let read = read_segment(store, connection_id, stream, reference, timeout)?;
            objects.extend(wanted(start, &read));
        }
        start = end;
    }
    objects.extend(wanted(start, &view.objects));
    Ok(objects)
}

/// One segment's objects, verified against its exact reference.
pub(super) fn read_segment<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    stream: &str,
    reference: &ViewSegmentRef,
    timeout: std::time::Duration,
) -> Result<Vec<ObjectRef>, CommitError> {
    if reference.generation == 0
        || !valid_digest(&reference.sha256)
        || reference.bytes > MAX_POINTER_BYTES as u64
        || reference.path != view_segment_path(connection_id, &reference.sha256)
    {
        return Err(CommitError::InvalidPointer);
    }
    let bytes = read_verified_record(
        store,
        &ObjectRef {
            path: reference.path.clone(),
            generation: reference.generation,
            sha256: reference.sha256.clone(),
            bytes: reference.bytes,
            records: 0,
        },
        timeout,
    )?;
    let segment: ViewSegment =
        serde_json::from_slice(&bytes).map_err(|_| CommitError::InvalidPointer)?;
    if segment.schema_version != VIEW_SEGMENT_SCHEMA_VERSION
        || segment.connection_id != connection_id
        || segment.stream != stream
        || segment.objects.len() as u64 != reference.objects
    {
        return Err(CommitError::InvalidPointer);
    }
    Ok(segment.objects)
}

#[cfg(test)]
#[path = "../../tests/unit/commit/view_segments/tests.rs"]
mod tests;
