//! Staging garbage: output objects a run staged that nothing ever published. A run stages its
//! parts under `staging/<pipeline>/<run>/<attempt>/`; a commit makes some of them visible
//! (stream views and their segments) and records them (history, inline and archived). An
//! object no view, history entry or live continuation names, outside the active attempt and older than a
//! minimum age, was left by a run that failed or was superseded before publishing it, and no
//! reader can reach it.
use super::{
    CommitControlPort, CommitError, ObjectRef, archive, check_pointer_object, decode_pointer,
    pointer_path, valid_segment,
};
use chrono::{DateTime, Utc};
use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

/// One object a listing of the pipeline's staging prefix returned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagedListing {
    pub path: String,
    pub generation: u64,
    pub updated_at: DateTime<Utc>,
    /// The stored size in bytes.
    pub bytes: u64,
}

/// The listed objects nothing references: a staged part of this pipeline (exactly
/// `staging/<pipeline>/<run>/<attempt>/<stream>/[partition_date=YYYY-MM-DD/]part-NNNNN.<avro|parquet|csv|orc|jsonl>` after any
/// destination prefix, so another pipeline's output under a nested prefix never matches),
/// not in a stream view (segments included), not in the history (inline or archived), not
/// under the active attempt, and last written before `now - min_age`. Without a commit pointer
/// nothing is returned: with no committed record to read, nothing is known unused.
///
/// Every control read shares one `timeout` budget, so the whole traversal is bounded, not each
/// read; any failure leaves the answer unknown and returns an error, never a partial list.
pub fn unreferenced_staging(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    listed: &[StagedListing],
    now: DateTime<Utc>,
    min_age: std::time::Duration,
    timeout: std::time::Duration,
) -> Result<Vec<StagedListing>, CommitError> {
    let mut history = super::HistoryReadContext::new(timeout, None);
    unreferenced_staging_with_history(
        store,
        pipeline_id,
        listed,
        now,
        min_age,
        timeout,
        &mut history,
    )
    .map_err(super::history_read::compatibility_error)
}

/// The context-taking form of [`unreferenced_staging`]: `history` carries the deadline and
/// cancellation shared with the listing and deletion around it, and `timeout` caps each read.
///
/// Memory is bounded by the candidates (the old enough, non-active staged parts of `listed`),
/// not by the history: references are streamed past the candidate set and strike candidates
/// out, and the traversal stops as soon as none is left.
pub fn unreferenced_staging_with_history(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    listed: &[StagedListing],
    now: DateTime<Utc>,
    min_age: std::time::Duration,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<Vec<StagedListing>, CommitError> {
    history.check()?;
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    let cutoff = chrono::Duration::from_std(min_age)
        .ok()
        .and_then(|age| now.checked_sub_signed(age))
        .ok_or(CommitError::InvalidLeasePolicy)?;
    let observed =
        history.complete(store.read(&pointer_path(pipeline_id), history.timeout(timeout)?))?;
    let Some(observed) = observed else {
        return Ok(Vec::new());
    };
    check_pointer_object(&observed)?;
    let pointer = decode_pointer(&observed.bytes)?;
    let active = pointer
        .active_run
        .as_ref()
        .map(|run| (run.run_id.as_str(), run.attempt_id.as_str()));
    // A part a migration wrote is garbage only once the migration it belongs to is complete: until
    // the version is recorded, the part may be one that an interrupted migration will publish.
    let mut completed: BTreeMap<u32, bool> = BTreeMap::new();
    let mut candidates: HashSet<&str> = HashSet::new();
    for object in listed {
        if object.updated_at >= cutoff
            || !staged_part_attempt(&object.path, pipeline_id)
                .is_some_and(|attempt| active != Some(attempt))
        {
            continue;
        }
        if let Some(version) = super::contract_version::migrated_version(&object.path) {
            let done = match completed.get(&version) {
                Some(done) => *done,
                None => {
                    let record = history.complete(store.read(
                        &super::output_contract_version_path(pipeline_id, version),
                        history.timeout(timeout)?,
                    ))?;
                    completed.insert(version, record.is_some());
                    record.is_some()
                }
            };
            if !done {
                continue;
            }
        }
        candidates.insert(object.path.as_str());
    }
    // The history that was written before a migration names a part by the name it had, and its
    // records are never rewritten: the part that took its place has a name that follows from it.
    let moved = candidates
        .iter()
        .any(|path| super::contract_version::is_migrated_part(path));
    let strike = |candidates: &mut HashSet<&str>, objects: &[ObjectRef]| {
        for object in objects {
            candidates.remove(object.path.as_str());
            if moved {
                for step in &super::STEPS {
                    candidates.remove(super::migrated_part_path(&object.path, step.to).as_str());
                }
            }
        }
    };
    for entry in &pointer.history {
        strike(&mut candidates, &entry.objects);
    }
    for (stream, view) in &pointer.streams {
        if candidates.is_empty() {
            break;
        }
        super::view_segments::visit_view_objects(
            store,
            pipeline_id,
            stream,
            view,
            timeout,
            history,
            |objects| {
                strike(&mut candidates, objects);
                candidates.is_empty()
            },
        )?;
    }
    // The shared continuation protocol protects confirmed extraction pages and
    // maintenance input boundaries, including outputs carried from prior attempts.
    if !candidates.is_empty() {
        super::continuation::live_objects(
            store,
            pipeline_id,
            &pointer,
            timeout,
            history,
            |objects| {
                strike(&mut candidates, objects);
                candidates.is_empty()
            },
        )?;
    }
    let maintenance = pointer.schema_version >= super::POINTER_SCHEMA_VERSION_MAINTENANCE;
    if !candidates.is_empty() && maintenance {
        super::repartition::visit_maintenance_refs(
            store,
            pipeline_id,
            &pointer.terminal_outcomes,
            timeout,
            history,
            &mut |objects| {
                strike(&mut candidates, objects);
                candidates.is_empty()
            },
        )?;
    }
    if !candidates.is_empty() {
        let mut next = pointer.archive_head.clone();
        while let Some(reference) = next {
            history.start_segment(reference.sequence)?;
            let segment = archive::read_archive_segment(
                store,
                pipeline_id,
                &reference,
                history.timeout(timeout)?,
            );
            history.check()?;
            let segment = segment.map_err(|error| history.segment_error(error))?;
            history.verified_segment();
            next = segment.parent;
            for entry in &segment.history {
                strike(&mut candidates, &entry.objects);
            }
            if !candidates.is_empty() && maintenance {
                super::repartition::visit_maintenance_refs(
                    store,
                    pipeline_id,
                    &segment.terminal_outcomes,
                    timeout,
                    history,
                    &mut |objects| {
                        strike(&mut candidates, objects);
                        candidates.is_empty()
                    },
                )
                .map_err(|error| history.segment_error(error))?;
            }
            history.check()?;
            if candidates.is_empty() {
                break;
            }
        }
    }
    history.check()?;
    // What was read above is a snapshot, and the objects left are garbage only against it: an
    // attempt that adopted carried pages, or published them, after the snapshot makes them
    // referenced while the continuation record they were checked against is replaced. A pointer
    // that no longer names the same references fails the answer instead of returning objects
    // that may have been published since.
    if !candidates.is_empty() {
        let current =
            history.complete(store.read(&pointer_path(pipeline_id), history.timeout(timeout)?))?;
        let current = current.ok_or(CommitError::ConcurrentModification)?;
        check_pointer_object(&current)?;
        if reference_fingerprint(&decode_pointer(&current.bytes)?)?
            != reference_fingerprint(&pointer)?
        {
            return Err(CommitError::ConcurrentModification);
        }
    }
    Ok(listed
        .iter()
        .filter(|object| candidates.contains(object.path.as_str()))
        .cloned()
        .collect())
}

/// The parts of the pointer that make a staged object referenced: the views, the history, the
/// continuation registry, the terminal outcomes and the archive chain. Lease renewals and cursor
/// progress do not change it.
fn reference_fingerprint(pointer: &super::CommitPointer) -> Result<Vec<u8>, CommitError> {
    serde_json::to_vec(&(
        &pointer.streams,
        &pointer.external_streams,
        &pointer.history,
        &pointer.continuations,
        &pointer.terminal_outcomes,
        &pointer.archive_head,
    ))
    .map_err(|_| CommitError::InvalidPointer)
}

/// Reads the object names one committed part's rows reference: the part's path and bytes in, the
/// names out. The core knows no file format, so the caller supplies the projection of the one
/// column. `Err` means the part could not be read, which ends the traversal: an unreadable part
/// leaves its references unknown.
pub type PartFileReferences<'a> = dyn Fn(&str, &[u8]) -> Result<Vec<String>, ()> + 'a;

/// Strike from `candidates` every object name that a row of a committed part references. The
/// parts are those of the pointer's stream views for which `selected` returns true; each is read
/// at its committed generation and digest under `max_part_bytes`, and nothing outside the views
/// is read. Memory is bounded by the candidates and one part: the traversal stops at once when no
/// candidate is left. Returns `false` when the pipeline has no commit pointer, which leaves the
/// references unknown (nothing may be deleted); `true` means every selected view was read to the
/// end. Any failure, including the deadline and the cancellation of `history`, is an error.
///
/// # Errors
/// As [`super::view_objects`], plus the deadline and cancellation of `history`, and
/// `InvalidPreparedOutput` for a part `references` cannot read.
#[allow(clippy::too_many_arguments)]
pub fn strike_file_references<S: CommitControlPort>(
    store: &mut S,
    pipeline_id: &str,
    selected: &dyn Fn(&str) -> bool,
    candidates: &mut HashSet<String>,
    references: &PartFileReferences<'_>,
    max_part_bytes: usize,
    timeout: Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<bool, CommitError> {
    history.check()?;
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    let observed =
        history.complete(store.read(&pointer_path(pipeline_id), history.timeout(timeout)?))?;
    let Some(observed) = observed else {
        return Ok(false);
    };
    check_pointer_object(&observed)?;
    let pointer = decode_pointer(&observed.bytes)?;
    for (stream, view) in &pointer.streams {
        if candidates.is_empty() {
            break;
        }
        if !selected(stream) {
            continue;
        }
        if !super::valid_identity(&view.identity) {
            return Err(CommitError::InvalidPointer);
        }
        super::view_segments::visit_view_objects_with_store(
            store,
            pipeline_id,
            stream,
            view,
            timeout,
            history,
            |store, objects, history| {
                for object in objects {
                    if candidates.is_empty() {
                        return Ok(true);
                    }
                    super::view::validate_visible_ref(object, pipeline_id)?;
                    let bytes =
                        store.read_output(object, max_part_bytes, history.timeout(timeout)?);
                    history.check()?;
                    let bytes = bytes?;
                    for name in references(&object.path, &bytes)
                        .map_err(|()| CommitError::InvalidPreparedOutput)?
                    {
                        candidates.remove(&name);
                    }
                }
                Ok(candidates.is_empty())
            },
        )?;
    }
    history.check()?;
    Ok(true)
}

/// The run and attempt of a staged part of `pipeline_id`: a path that ends in exactly
/// `staging/<pipeline>/<run>/<attempt>/<stream>/[partition_date=YYYY-MM-DD/]part-NNNNN.<avro|parquet|csv|orc|jsonl>`.
fn staged_part_attempt<'p>(path: &'p str, pipeline_id: &str) -> Option<(&'p str, &'p str)> {
    let mut segments = path.rsplit('/');
    let part = segments.next()?;
    let mut stream = segments.next()?;
    if let Some(date) = stream.strip_prefix("partition_date=") {
        // Only the exact shared writer spelling is eligible for deletion.
        let value = serde_json::Value::String(date.to_owned());
        if date.len() != 10
            || !crate::date_partitioning::PartitionDate::from_column(Some(&value))
                .is_ok_and(|day| day.column_value() == date)
        {
            return None;
        }
        stream = segments.next()?;
    }
    let attempt = segments.next()?;
    let run = segments.next()?;
    let pipeline = segments.next()?;
    let staging = segments.next()?;
    let numbered = |text: &str, prefix: &str| {
        text.strip_prefix(prefix).is_some_and(|digits| {
            digits
                .parse::<u64>()
                .is_ok_and(|value| format!("{value:05}") == digits)
        })
    };
    // A part a migration rewrote keeps its place and its number under `contract-<version>-`.
    let part_ok = part
        .strip_suffix(".avro")
        .or_else(|| part.strip_suffix(".parquet"))
        .or_else(|| part.strip_suffix(".csv"))
        .or_else(|| part.strip_suffix(".orc"))
        .or_else(|| part.strip_suffix(".jsonl"))
        .is_some_and(|stem| {
            let original = if super::contract_version::migrated_version(stem).is_some() {
                stem.split_once('-')
                    .and_then(|(_, rest)| rest.split_once('-'))
                    .map_or(stem, |(_, base)| base)
            } else {
                stem
            };
            numbered(original, "part-")
        });
    (staging == "staging"
        && pipeline == pipeline_id
        && valid_segment(run)
        && valid_segment(attempt)
        && (numbered(stream, "stream-")
            || stream.strip_prefix("stream=").is_some_and(|name| {
                !name.is_empty()
                    && name.bytes().all(|b| {
                        b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'%' | b'.')
                    })
            }))
        && part_ok)
        .then_some((run, attempt))
}

#[cfg(test)]
#[path = "../../tests/unit/commit/gc/tests.rs"]
mod tests;
