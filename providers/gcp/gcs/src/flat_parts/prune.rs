//! Prune published names outside a stream's current list: names a crashed or superseded
//! publisher left.
use super::{
    FlatPartsTarget, FlatStream, MAX_LISTED_OBJECTS, PublishedObjectPort, published_name,
    raw_stream_prefix, read_state,
};
use runnel_core::commit::{CommitControlPort, CommitError, ListingFailure};
use std::time::Duration;

/// What one prune listed and removed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PruneOutcome {
    /// Objects under the stream's published prefix.
    pub listed: u64,
    pub deleted: u64,
    pub deleted_bytes: u64,
    /// The record was absent or the stream's publication was not complete (a list reserved and not
    /// fully copied, a retirement or a probe still owed), so nothing was deleted: the list the
    /// raw readers see is the one a finished publication left, and only a finished publication
    /// says which names are outside it.
    pub publication_pending: bool,
}

/// Delete every published name of a stream outside its current list (`base..base + count`):
/// names a crashed or superseded publisher left. Returns how many were deleted. Only names this
/// layout writes are touched. A stream whose record is absent or whose publication is not complete
/// is left alone ([`PruneOutcome::publication_pending`]).
pub fn prune_flat_parts<C, D>(
    control: &mut C,
    data: &mut D,
    target: FlatPartsTarget<'_>,
    stream: &FlatStream,
    timeout: Duration,
) -> Result<u64, CommitError>
where
    C: CommitControlPort + ?Sized,
    D: PublishedObjectPort + ?Sized,
{
    prune_flat_parts_counted(control, data, target, stream, timeout)
        .map(|pruned| pruned.deleted)
        .map_err(|failure| failure.error)
}

/// As [`prune_flat_parts`], with what the listing held and the size of what was deleted. A failure
/// after the listing carries how many objects it held; one before it reports `0`.
pub fn prune_flat_parts_counted<C, D>(
    control: &mut C,
    data: &mut D,
    target: FlatPartsTarget<'_>,
    stream: &FlatStream,
    timeout: Duration,
) -> Result<PruneOutcome, ListingFailure>
where
    C: CommitControlPort + ?Sized,
    D: PublishedObjectPort + ?Sized,
{
    let stream_prefix = raw_stream_prefix(target.prefix, target.raw_path, &stream.dir);
    let listed = data.list_published(&stream_prefix, MAX_LISTED_OBJECTS, timeout)?;
    // The record is read after the listing. A publisher records the numbers of its parts before it
    // copies them, so every name in the listing that a publisher running beside this prune created
    // is in a record read afterwards; read before, the record would not hold it and the prune would
    // delete a part that is being published.
    let listed_count = listed.len() as u64;
    let after_listing = |error: CommitError| ListingFailure::new(error, listed_count);
    let (state, generation) =
        read_state(control, target.pipeline_id, stream, timeout).map_err(after_listing)?;
    let mut pruned = PruneOutcome {
        listed: listed_count,
        ..PruneOutcome::default()
    };
    // A record that is absent names no list, and one whose publication is not complete names a list
    // whose copies are not all there: deleting what lies outside it could delete the last complete
    // view the raw readers have.
    if generation.is_none() || !state.complete() {
        pruned.publication_pending = true;
        return Ok(pruned);
    }
    for object in listed {
        if published_name(&stream_prefix, &object.path)
            .is_some_and(|name| !state.holds_current(&name))
            && data
                .delete_published(&object.path, object.generation, timeout)
                .map_err(after_listing)?
        {
            pruned.deleted += 1;
            pruned.deleted_bytes += object.bytes;
        }
    }
    Ok(pruned)
}
