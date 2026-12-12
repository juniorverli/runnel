//! Incremental reads of another connection's committed stream view.
//!
//! A reader keeps a cursor of three values: the origin pointer generation it read, how many view
//! objects it consumed, and a SHA-256 over those objects' identities in view order. The view is
//! append-only in normal operation, so the consumed objects form a prefix of the current view. The
//! digest tells a pure append from a rewrite, such as compaction or garbage collection at the
//! origin. A rewrite makes the reader visit the whole view again; the consumer then deduplicates
//! by `_runnel_raw_id`.
//!
//! The cursor keeps a digest rather than the object list. The cursor state is capped at
//! `MAX_SYNC_TOKEN_BYTES`, and a growing view exceeds that cap long before a day of commits ends.
//! A read holds only the objects past the cursor: the consumed prefix is hashed one segment at a
//! time and dropped, so memory follows the unconsumed objects, not the whole view.
use super::view::validate_visible_ref;
use super::view_segments::read_segment;
use super::{
    CommitControlPort, CommitError, HistoryReadContext, ObjectRef, StreamView,
    check_pointer_object, decode_pointer, pointer_path, valid_identity, valid_segment,
};
use crate::mapping::OutputIdentity;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::Duration;

pub const VIEW_CURSOR_SCHEMA_VERSION: u32 = 1;

/// Where a reader stands in one origin stream view.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewCursor {
    pub schema_version: u32,
    /// The origin pointer generation the cursor was taken at. It is recorded for diagnosis only:
    /// the consumed digest decides whether the view is an append or a rewrite, so a later
    /// generation that keeps the same prefix is an append.
    pub pointer_generation: u64,
    /// How many view objects, oldest first, the reader consumed.
    pub consumed_objects: u64,
    /// SHA-256 over the identities (path, generation, digest) of the consumed objects.
    pub consumed_sha256: String,
}

/// What a read of one origin stream view reports once its objects have been visited.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViewStep {
    /// The origin rewrote or compacted an object the cursor had consumed, so the whole view was
    /// visited. The consumer must deduplicate the records it reads, by `_runnel_raw_id`.
    pub rewritten: bool,
    /// The cursor to persist once the records of the visited objects are committed.
    pub cursor: ViewCursor,
}

/// The decision one pass over a view makes before any object is visited.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ViewScan {
    pub(crate) rewritten: bool,
    /// The objects past the cursor, oldest first. Empty when `rewritten`, because the whole view
    /// is visited instead. These are the only references a read holds between its passes.
    pub(crate) pending: Vec<ObjectRef>,
    pub(crate) cursor: ViewCursor,
}

/// The origin and stream a read names.
#[derive(Clone, Copy)]
struct ViewRef<'a> {
    connection_id: &'a str,
    stream: &'a str,
    timeout: Duration,
}

/// A located view, its identity, and what the scan decided about it.
struct Located {
    identity: OutputIdentity,
    view: StreamView,
    scan: ViewScan,
}

/// Visit the objects of `stream` in `connection_id`'s committed view that `cursor` has not
/// consumed, oldest first, through `visit`, and return the cursor to commit with them. `None`
/// means the origin has no pointer or no such stream yet: nothing is visited and the caller keeps
/// its cursor.
///
/// A pure append visits only the objects past the cursor, as one batch. A view with nothing past the
/// cursor is visited once with an empty batch. A rewrite visits the whole
/// view one segment at a time, so no batch holds more than one segment's objects. The reader walks
/// a rewritten view twice: once to compare its prefix with the cursor, and once to visit it. Every
/// reference is validated before it is visited. The bytes are read later through `read_output`,
/// which verifies the exact generation and digest.
///
/// `store_error` maps a store or protocol failure into the caller's error type. An error from
/// `visit` stops the read and is returned as it is.
pub fn read_view_increment<S, E, V>(
    store: &mut S,
    connection_id: &str,
    stream: &str,
    timeout: Duration,
    cursor: Option<&ViewCursor>,
    mut visit: V,
    store_error: impl Fn(CommitError) -> E,
) -> Result<Option<ViewStep>, E>
where
    S: CommitControlPort + ?Sized,
    V: FnMut(&mut S, &OutputIdentity, &[ObjectRef]) -> Result<(), E>,
{
    let at = ViewRef {
        connection_id,
        stream,
        timeout,
    };
    let mut history = HistoryReadContext::new(timeout, None);
    let Some(located) = scan_stream(store, at, &mut history, cursor).map_err(&store_error)? else {
        return Ok(None);
    };
    let Located {
        identity,
        view,
        scan,
    } = located;
    if scan.rewritten {
        for_each_batch(
            store,
            at,
            &mut history,
            &view,
            |store, batch| visit(store, &identity, batch),
            &store_error,
        )?;
    } else if !scan.pending.is_empty() {
        visit(store, &identity, &scan.pending)?;
    } else {
        // Nothing is new. The caller still learns the view's identity, as an empty batch, so that it
        // can type an empty relation for the stream.
        visit(store, &identity, &[])?;
    }
    Ok(Some(ViewStep {
        rewritten: scan.rewritten,
        cursor: scan.cursor,
    }))
}

/// Locate the stream view and scan it against the cursor. The objects are read, in one pass, and
/// only those past the consumed prefix are kept.
fn scan_stream<S: CommitControlPort + ?Sized>(
    store: &mut S,
    at: ViewRef<'_>,
    history: &mut HistoryReadContext<'_>,
    cursor: Option<&ViewCursor>,
) -> Result<Option<Located>, CommitError> {
    if !valid_segment(at.connection_id) || at.stream.is_empty() || at.stream.len() > 512 {
        return Err(CommitError::InvalidPreparedOutput);
    }
    if cursor.is_some_and(|cursor| cursor.schema_version != VIEW_CURSOR_SCHEMA_VERSION) {
        return Err(CommitError::InvalidPointer);
    }
    let path = pointer_path(at.connection_id);
    let Some(object) = history.complete(store.read(&path, history.timeout(at.timeout)?))? else {
        return Ok(None);
    };
    check_pointer_object(&object)?;
    let mut pointer = decode_pointer(&object.bytes)?;
    let Some(view) = pointer.streams.remove(at.stream) else {
        return Ok(None);
    };
    if !valid_identity(&view.identity) {
        return Err(CommitError::InvalidPointer);
    }
    let mut scanner = Scanner::new(at.connection_id, cursor);
    for_each_batch(
        store,
        at,
        history,
        &view,
        |_, batch| scanner.absorb(batch),
        |error| error,
    )?;
    let rewritten = cursor.is_some() && !scanner.matched;
    let scan = ViewScan {
        rewritten,
        pending: if rewritten {
            Vec::new()
        } else {
            scanner.pending
        },
        cursor: ViewCursor {
            schema_version: VIEW_CURSOR_SCHEMA_VERSION,
            pointer_generation: object.generation,
            consumed_objects: scanner.total,
            consumed_sha256: digest_hex(&scanner.digest),
        },
    };
    Ok(Some(Located {
        identity: view.identity.clone(),
        view,
        scan,
    }))
}

/// Call `each` with each segment's objects, oldest first, then with the inline objects. A batch
/// is read and handed on before the next one is read, so only one segment is held at a time. An
/// empty inline list is not handed on.
fn for_each_batch<S, E>(
    store: &mut S,
    at: ViewRef<'_>,
    history: &mut HistoryReadContext<'_>,
    view: &StreamView,
    mut each: impl FnMut(&mut S, &[ObjectRef]) -> Result<(), E>,
    store_error: impl Fn(CommitError) -> E,
) -> Result<(), E>
where
    S: CommitControlPort + ?Sized,
{
    for reference in &view.segments {
        let read_timeout = history.timeout(at.timeout).map_err(&store_error)?;
        let objects = history
            .complete(read_segment(
                store,
                at.connection_id,
                at.stream,
                reference,
                read_timeout,
            ))
            .map_err(&store_error)?;
        each(store, &objects)?;
        history.check().map_err(&store_error)?;
    }
    history.check().map_err(&store_error)?;
    if !view.objects.is_empty() {
        each(store, &view.objects)?;
    }
    history.check().map_err(&store_error)
}

/// Hashes the objects of a view in order, and keeps those past the consumed prefix for as long as
/// the prefix still matches the cursor's digest.
struct Scanner<'a> {
    connection_id: &'a str,
    /// How many objects the cursor consumed. Zero for a first read.
    consumed: u64,
    /// The cursor's digest of the consumed prefix, if there is a cursor.
    expected: Option<&'a str>,
    /// The digest of every object seen so far, in view order.
    digest: Sha256,
    total: u64,
    /// Whether the prefix seen so far matches the cursor. Only decided at the consumed count.
    matched: bool,
    pending: Vec<ObjectRef>,
}

impl<'a> Scanner<'a> {
    fn new(connection_id: &'a str, cursor: Option<&'a ViewCursor>) -> Self {
        let consumed = cursor.map_or(0, |cursor| cursor.consumed_objects);
        let expected = cursor.map(|cursor| cursor.consumed_sha256.as_str());
        // A cursor that consumed nothing matches only the digest of nothing.
        let matched = match cursor {
            None => true,
            Some(_) => consumed == 0 && expected == Some(digest_hex(&Sha256::new()).as_str()),
        };
        Self {
            connection_id,
            consumed,
            expected,
            digest: Sha256::new(),
            total: 0,
            matched,
            pending: Vec::new(),
        }
    }

    /// Absorb one batch in view order. A reference past the consumed prefix is kept only while
    /// that prefix matches the cursor.
    fn absorb(&mut self, batch: &[ObjectRef]) -> Result<(), CommitError> {
        for reference in batch {
            validate_visible_ref(reference, self.connection_id)?;
            absorb_object(&mut self.digest, reference);
            self.total += 1;
            if self.total == self.consumed
                && let Some(expected) = self.expected
            {
                self.matched = digest_hex(&self.digest) == expected;
            }
            if self.matched && self.total > self.consumed {
                self.pending.push(reference.clone());
            }
        }
        Ok(())
    }
}

/// Feed one object's identity into a digest. The path is closed by a NUL byte, which no path may
/// hold, and the generation has a fixed width, so no two lists share a digest input.
fn absorb_object(digest: &mut Sha256, object: &ObjectRef) {
    digest.update(object.path.as_bytes());
    digest.update([0]);
    digest.update(object.generation.to_be_bytes());
    digest.update(object.sha256.as_bytes());
    digest.update([0]);
}

fn digest_hex(digest: &Sha256) -> String {
    hex::encode(digest.clone().finalize())
}

#[cfg(test)]
#[path = "../../tests/unit/commit/view_cursor/tests.rs"]
mod tests;
