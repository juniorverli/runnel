//! The cleanup of a stream's published names that no list holds: names below a list's first number, the
//! names a cut copy may have left, and the copies of a publisher that lost its final write.
use super::{
    DAY_KEY, FlatPartsState, FlatPartsTarget, FlatStream, MAX_LISTED_OBJECTS, PublishedObjectPort,
    SEQUENCE_DIGITS, published_name, read_state,
};
use runnel_core::commit::{CommitControlPort, CommitError};
use std::collections::BTreeMap;
use std::time::Duration;

/// Delete the published names of a stream that lie below each folder's first number of `list`'s
/// current list, or below the folder's counter for a folder the list does not hold. A name of the
/// list, a name at or past a counter (a later publisher's) and a compacted file (named by the
/// compaction record, not by number) stay. Each deletion names the generation it listed. Returns how
/// many were deleted.
pub(super) fn retire_below_first<D: PublishedObjectPort + ?Sized>(
    data: &mut D,
    stream_prefix: &str,
    list: &FlatPartsState,
    timeout: Duration,
) -> Result<u64, CommitError> {
    let mut retired = 0;
    for listed in data.list_published(stream_prefix, MAX_LISTED_OBJECTS, timeout)? {
        if published_name(stream_prefix, &listed.path)
            .is_some_and(|name| name.last < list.superseded_below(&name.folder()))
            && data.delete_published(&listed.path, listed.generation, timeout)?
        {
            retired += 1;
        }
    }
    Ok(retired)
}

/// Per folder, the numbers `[from, to)` of a range.
pub(super) type Ranges = BTreeMap<String, (u64, u64)>;

/// The union of two sets of per-folder ranges: one range per folder, from the lowest start to the
/// highest end.
pub(super) fn merge_ranges(
    a: &BTreeMap<String, (u64, u64)>,
    b: &BTreeMap<String, (u64, u64)>,
) -> BTreeMap<String, (u64, u64)> {
    let mut merged = a.clone();
    for (folder, (from, to)) in b {
        merged
            .entry(folder.clone())
            .and_modify(|range| *range = (range.0.min(*from), range.1.max(*to)))
            .or_insert((*from, *to));
    }
    merged
}

/// Names probed by one publication. A range left over after this many is kept, so the next
/// publication goes on, and the stream is pending meanwhile.
const SWEEP_PROBES: u64 = 1000;

/// Delete the objects a cut copy may have left under the numbers of `owed`, probing each number by
/// name (one listing call with the number's own prefix) rather than listing the stream. Only a
/// number below the list's first of its folder is touched, so a name of the current list never is.
/// Each deletion names the generation it probed. Returns the deletions and the ranges not reached.
pub(super) fn sweep_at_risk<D: PublishedObjectPort + ?Sized>(
    data: &mut D,
    stream_prefix: &str,
    list: &FlatPartsState,
    owed: &BTreeMap<String, (u64, u64)>,
    timeout: Duration,
) -> Result<(u64, Ranges), CommitError> {
    let (mut probes, mut deleted, mut left) = (SWEEP_PROBES, 0, BTreeMap::new());
    for (folder, (from, to)) in owed {
        let below = list.superseded_below(folder);
        let day = if folder.is_empty() {
            String::new()
        } else {
            format!("{DAY_KEY}={folder}/")
        };
        let mut number = *from;
        while number < *to && probes > 0 {
            probes -= 1;
            if number < below {
                let prefix = format!("{stream_prefix}{day}part-{number:0SEQUENCE_DIGITS$}.");
                for listed in data.list_published(&prefix, 4, timeout)? {
                    if published_name(stream_prefix, &listed.path)
                        .is_some_and(|name| name.first == number && name.last == number)
                        && data.delete_published(&listed.path, listed.generation, timeout)?
                    {
                        deleted += 1;
                    }
                }
            }
            number += 1;
        }
        if number < *to {
            left.insert(folder.clone(), (number, *to));
        }
    }
    Ok((deleted, left))
}

/// A publisher that lost its final write to another one deletes the objects it created when the
/// winner moved to another list: those names belong to a replaced view and nothing will retire
/// them, since the winner already listed. Copies of the winner's own list stay. Best effort: a
/// failure leaves them for `runnel-ops flat-parts --prune`.
pub(super) fn remove_if_superseded<C, D>(
    control: &mut C,
    data: &mut D,
    target: FlatPartsTarget<'_>,
    stream: &FlatStream,
    ours: &FlatPartsState,
    created: &[(String, u64)],
    timeout: Duration,
) where
    C: CommitControlPort + ?Sized,
    D: PublishedObjectPort + ?Sized,
{
    let Ok((winner, Some(_))) = read_state(control, target.connection_id, stream, timeout) else {
        return;
    };
    if winner.base == ours.base {
        return;
    }
    for (name, generation) in created {
        let _ = data.delete_published(name, *generation, timeout);
    }
}
