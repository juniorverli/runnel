//! External destinations: the terminal-record readers and expired-run hooks
//! they register, and their pointer publication.
use super::{
    ActiveRun, CasResult, CommitControlPort, CommitError, CommitPointer, CommittedRun,
    CursorCheckpoint, EvolutionProof, ExternalStreamView, ExternalTableRef, MAX_POINTER_BYTES,
    ObjectRef, RunManifest, SourceSyncMode, TerminalRunStatus, WriteMode, archive,
};
use crate::mapping::OutputIdentity;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// One external table published by a terminal run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalCommittedOutput {
    pub stream: String,
    pub identity: OutputIdentity,
    pub target: ExternalTableRef,
    pub mode: WriteMode,
    pub source_mode: SourceSyncMode,
    pub records: u64,
    /// Set by the adapter from [`super::external_evolution_proof`] when this append continues an
    /// evolved view. Never persisted: a pointer or a manifest does not carry it, and a document
    /// that does is read with the key ignored.
    #[serde(skip)]
    pub evolution: Option<EvolutionProof>,
}

/// Whether an append into the external view `previous` may write `output`: the same identity,
/// or the identity a proof shows `output` continues from. The target must be the same either way.
pub(super) fn external_view_accepts(
    previous: &ExternalStreamView,
    output: &ExternalCommittedOutput,
) -> bool {
    let identity_continues = previous.identity == output.identity
        || output.evolution.as_ref().is_some_and(|proof| {
            proof.from() == &previous.identity && proof.to() == &output.identity
        });
    identity_continues && previous.target == output.target
}

/// First path segments of the terminal records the core itself writes:
/// prepared GCS successes and failed or cancelled outcomes.
pub const BUILT_IN_TERMINAL_PREFIXES: &[&str] = &["commits", "outcomes", "maintenance"];

/// Result of a registered destination's expired-run recovery hook.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExternalRecovery {
    /// The destination published the expired attempt through the pointer.
    Committed,
    /// The attempt has durable destination state whose outcome must first be
    /// reconciled with the provider; generic recovery must not terminalize it.
    ReconciliationRequired,
    /// Nothing for this destination; continue with generic recovery.
    NotApplicable,
}

/// Terminal records a registered destination publishes at
/// `<record_prefix>/<connection_id>/<run_id>/<attempt_id>.json`, and its hook
/// into expired-run recovery. Registered through
/// [`crate::destinations::register`].
pub trait TerminalRecordReader: Send + Sync {
    /// First path segment of this destination's terminal records.
    fn record_prefix(&self) -> &'static str;
    /// Project a pointer-reachable, digest-verified terminal record.
    ///
    /// # Errors
    /// Returns `InvalidManifest` for a record that fails validation.
    fn run_manifest(
        &self,
        reference: &ObjectRef,
        bytes: &[u8],
        connection_id: &str,
        run_id: &str,
    ) -> Result<RunManifest, CommitError>;
    /// Summarize a pointer-reachable, digest-verified terminal record.
    ///
    /// # Errors
    /// Returns `InvalidManifest` for a record that fails validation.
    fn run_status(
        &self,
        reference: &ObjectRef,
        bytes: &[u8],
        connection_id: &str,
        run_id: &str,
    ) -> Result<TerminalRunStatus, CommitError>;
    /// Called for an expired active run of this destination type before
    /// generic recovery writes an abandoned outcome. `expired` is the pointer
    /// generation and active run the core observed; the hook must refuse
    /// without any effect when its own pointer read differs.
    ///
    /// # Errors
    /// Returns `ConcurrentModification` when the pointer moved on, and
    /// control-store and validation errors from the destination flow.
    fn recover_expired(
        &self,
        store: &mut dyn CommitControlPort,
        connection_id: &str,
        expired: &ExpiredRun<'_>,
        now: DateTime<Utc>,
        timeout: std::time::Duration,
    ) -> Result<ExternalRecovery, CommitError>;

    /// Share the caller's total history deadline and cancellation input with
    /// nested recovery effects. Existing adapters retain the bounded callback
    /// compatibility path; built-in adapters tighten/check every nested effect.
    #[allow(clippy::too_many_arguments)]
    fn recover_expired_with_history(
        &self,
        store: &mut dyn CommitControlPort,
        connection_id: &str,
        expired: &ExpiredRun<'_>,
        now: DateTime<Utc>,
        timeout: std::time::Duration,
        history: &mut super::HistoryReadContext<'_>,
    ) -> Result<ExternalRecovery, CommitError> {
        let result = self.recover_expired(
            store,
            connection_id,
            expired,
            now,
            history.timeout(timeout)?,
        );
        history.complete(result)
    }
}

/// The expired attempt the core observed when it invoked a recovery hook.
#[derive(Clone, Copy, Debug)]
pub struct ExpiredRun<'a> {
    pub pointer_generation: u64,
    pub active: &'a ActiveRun,
}

impl ExpiredRun<'_> {
    /// Whether a freshly read pointer is still the one observed, with the same
    /// active attempt, owner, and fence.
    pub fn is_observed(&self, generation: u64, active: Option<&ActiveRun>) -> bool {
        generation == self.pointer_generation
            && active.is_some_and(|active| {
                active.run_id == self.active.run_id
                    && active.attempt_id == self.active.attempt_id
                    && active.owner == self.active.owner
                    && active.fence == self.active.fence
            })
    }
}

/// Whether a pointer terminal reference's first path segment names a record
/// written by the core or by a registered destination.
pub fn is_terminal_record_prefix(segment: &str) -> bool {
    BUILT_IN_TERMINAL_PREFIXES.contains(&segment)
        || crate::destinations::terminal_record_readers()
            .iter()
            .any(|reader| reader.record_prefix() == segment)
}

/// Fail closed on a destination type without a registered storage contract:
/// [`CommitError::AdapterNotCompiled`] when this build declared it not
/// compiled, otherwise [`CommitError::UnregisteredDestination`].
pub(crate) fn known_destination(destination_type: &str) -> Result<(), CommitError> {
    if crate::destinations::storage_contract(destination_type).is_some() {
        Ok(())
    } else if let Some(message) = crate::destinations::not_compiled(destination_type) {
        Err(CommitError::AdapterNotCompiled(message))
    } else {
        Err(CommitError::UnregisteredDestination)
    }
}

/// Fail closed on a terminal reference whose record prefix no one in this
/// process can read: skipping it could hide a committed run. A prefix of a
/// destination declared not compiled fails with
/// [`CommitError::AdapterNotCompiled`].
pub(crate) fn known_terminal_refs(references: &[ObjectRef]) -> Result<(), CommitError> {
    let readers = crate::destinations::terminal_record_readers();
    let unknown = references.iter().find_map(|reference| {
        let parts: Vec<_> = reference.path.split('/').collect();
        (parts.len() == 4
            && !BUILT_IN_TERMINAL_PREFIXES.contains(&parts[0])
            && !readers
                .iter()
                .any(|reader| reader.record_prefix() == parts[0]))
        .then_some(parts[0])
    });
    match unknown {
        None => Ok(()),
        Some(prefix) => Err(crate::destinations::not_compiled_prefix(prefix)
            .map_or(CommitError::UnregisteredDestination, |message| {
                CommitError::AdapterNotCompiled(message)
            })),
    }
}

pub(crate) fn terminal_record_reader(
    path: &str,
) -> Option<std::sync::Arc<dyn TerminalRecordReader>> {
    crate::destinations::terminal_record_readers()
        .into_iter()
        .find(|reader| {
            path.strip_prefix(reader.record_prefix())
                .is_some_and(|rest| rest.starts_with('/'))
        })
}

/// Advance one stream's cursor and view for a checkpoint that a destination
/// committed in its own transaction. The run stays active and no terminal
/// outcome or history entry is written; the final publication does both.
///
/// # Errors
/// [`CommitError::FencedOwner`] without an active run,
/// [`CommitError::AppendIdentityMismatch`] and
/// [`CommitError::CursorIdentityMismatch`] as the final publication reports them.
pub fn advance_external_checkpoint(
    pointer: &mut CommitPointer,
    output: &ExternalCommittedOutput,
    checkpoint: &CursorCheckpoint,
    now: DateTime<Utc>,
) -> Result<(), CommitError> {
    if !pointer.has_valid_schema_version() {
        return Err(CommitError::InvalidPointer);
    }
    if pointer.active_run.is_none() {
        return Err(CommitError::FencedOwner);
    }
    if !matches!(output.mode, WriteMode::Append | WriteMode::AppendDeduped)
        || output.source_mode != SourceSyncMode::Incremental
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    super::cursor_state::validate_checkpoint(checkpoint)?;
    let stream = &output.stream;
    if pointer
        .external_streams
        .get(stream)
        .is_some_and(|previous| !external_view_accepts(previous, output))
        || pointer
            .streams
            .get(stream)
            .is_some_and(|previous| previous.identity != output.identity)
    {
        return Err(CommitError::AppendIdentityMismatch);
    }
    if pointer.cursor_states.get(stream).is_some_and(|previous| {
        previous.identity != checkpoint.identity || previous.kind != checkpoint.kind
    }) {
        return Err(CommitError::CursorIdentityMismatch);
    }
    let run_id = pointer
        .active_run
        .as_ref()
        .ok_or(CommitError::FencedOwner)?
        .run_id
        .clone();
    super::mark_metadata_published(pointer, &run_id, [stream.as_str()])?;
    super::advance_metadata_ordinal(pointer, &run_id, stream, output.records)?;
    super::begin_next_metadata_unit(pointer, &run_id, stream, now);
    pointer.external_streams.insert(
        stream.clone(),
        ExternalStreamView {
            identity: output.identity.clone(),
            target: output.target.clone(),
        },
    );
    pointer.streams.remove(stream);
    pointer
        .cursor_states
        .insert(stream.clone(), checkpoint.clone());
    Ok(())
}

/// Publish outputs committed by an external table destination, their cursor
/// checkpoints, and the destination's terminal record through one pointer CAS
/// against the observed generation.
///
/// Each output replaces its stream's external view (append modes require the view's
/// output identity, or the one a matching evolution proof continues it to, and an unchanged
/// target) and drops any GCS view of the same stream. An
/// incremental checkpoint advances with its stream, and a full-refresh
/// overwrite clears the stream's cursor. History, the terminal reference, and
/// clearing the active run land in the same write. The observed pointer must
/// still hold this exact attempt, owner, and fence, and the terminal record
/// must be this attempt's record under a registered destination prefix. The
/// caller validates the outputs and the terminal record's contents beforehand.
///
/// Returns the new pointer generation, or `None` when another writer won the
/// race and the caller must re-read the pointer and decide again.
///
/// # Errors
/// Returns `FencedOwner` for another attempt, `InvalidPreparedOutput` for
/// empty or duplicate outputs or a foreign terminal record, identity and size
/// violations, and control-store read failures.
#[allow(clippy::too_many_arguments)]
pub fn compare_and_swap_external_publication<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pointer_path: &str,
    pointer: CommitPointer,
    observed_generation: u64,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    outputs: &[ExternalCommittedOutput],
    cursor_states: &BTreeMap<String, CursorCheckpoint>,
    terminal_record: &ObjectRef,
    timeout: std::time::Duration,
) -> Result<Option<u64>, CommitError> {
    let mut history = super::HistoryReadContext::new(timeout, None);
    compare_and_swap_external_publication_with_history(
        store,
        pointer_path,
        pointer,
        observed_generation,
        run_id,
        attempt_id,
        owner,
        fence,
        outputs,
        cursor_states,
        terminal_record,
        timeout,
        &mut history,
    )
    .map_err(super::history_read::compatibility_error)
}

#[allow(clippy::too_many_arguments)]
pub fn compare_and_swap_external_publication_with_history<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pointer_path: &str,
    mut pointer: CommitPointer,
    observed_generation: u64,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    outputs: &[ExternalCommittedOutput],
    cursor_states: &BTreeMap<String, CursorCheckpoint>,
    terminal_record: &ObjectRef,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<Option<u64>, CommitError> {
    history.check()?;
    if !pointer.has_valid_schema_version() {
        return Err(CommitError::InvalidPointer);
    }
    super::object_revision::check_pointer_namespace(&pointer, store.object_namespace())?;
    if !pointer.active_run.as_ref().is_some_and(|active| {
        active.run_id == run_id
            && active.attempt_id == attempt_id
            && active.owner == owner
            && active.fence == fence
    }) {
        return Err(CommitError::FencedOwner);
    }
    let mut streams = std::collections::BTreeSet::new();
    let parts: Vec<_> = terminal_record.path.split('/').collect();
    if outputs.is_empty()
        || outputs
            .iter()
            .any(|output| !streams.insert(output.stream.as_str()))
        || parts.len() != 4
        || pointer_path != crate::commit::pointer_path(parts[1])
        || parts[2] != run_id
        || parts[3] != format!("{attempt_id}.json")
        || terminal_record_reader(&terminal_record.path).is_none()
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    for output in outputs {
        let stream = &output.stream;
        if matches!(output.mode, WriteMode::Append | WriteMode::AppendDeduped)
            && (pointer
                .external_streams
                .get(stream)
                .is_some_and(|previous| !external_view_accepts(previous, output))
                || pointer
                    .streams
                    .get(stream)
                    .is_some_and(|previous| previous.identity != output.identity))
        {
            return Err(CommitError::AppendIdentityMismatch);
        }
        pointer.external_streams.insert(
            stream.clone(),
            ExternalStreamView {
                identity: output.identity.clone(),
                target: output.target.clone(),
            },
        );
        pointer.streams.remove(stream);
        if let Some(checkpoint) = cursor_states.get(stream) {
            super::cursor_state::validate_checkpoint(checkpoint)?;
            if output.source_mode != SourceSyncMode::Incremental {
                return Err(CommitError::InvalidPreparedOutput);
            }
            if pointer.cursor_states.get(stream).is_some_and(|previous| {
                previous.identity != checkpoint.identity || previous.kind != checkpoint.kind
            }) {
                return Err(CommitError::CursorIdentityMismatch);
            }
            pointer
                .cursor_states
                .insert(stream.clone(), checkpoint.clone());
        } else if output.source_mode == SourceSyncMode::FullRefresh
            && matches!(
                output.mode,
                WriteMode::Overwrite | WriteMode::OverwriteDeduped
            )
        {
            pointer.cursor_states.remove(stream);
        }
        pointer.history.push(CommittedRun {
            repair_id: None,
            source_schema_observation: None,
            run_id: run_id.to_owned(),
            attempt_id: attempt_id.to_owned(),
            stream: stream.clone(),
            mode: output.mode,
            source_mode: output.source_mode,
            objects: Vec::new(),
            prepared_record: Some(terminal_record.clone()),
        });
    }
    super::mark_metadata_published(
        &mut pointer,
        run_id,
        outputs.iter().map(|output| output.stream.as_str()),
    )?;
    pointer.active_run = None;
    pointer.terminal_outcomes.push(terminal_record.clone());
    archive::archive_overflow_with_history(store, parts[1], &mut pointer, timeout, history)?;
    let pointer_bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
    if pointer_bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::PointerTooLarge);
    }
    match history.complete(store.compare_and_swap(
        pointer_path,
        Some(observed_generation),
        pointer_bytes.clone(),
        history.timeout(timeout)?,
    )) {
        Ok(CasResult::Written { generation }) => Ok(Some(generation)),
        Ok(CasResult::Conflict) => Ok(None),
        Err(_) => {
            let latest = history
                .complete(store.read(pointer_path, history.timeout(timeout)?))?
                .ok_or_else(|| history.storage_error(CommitError::StoreFailure))?;
            Ok((latest.bytes == pointer_bytes).then_some(latest.generation))
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commit/external/tests.rs"]
mod tests;
