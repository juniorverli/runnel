//! The schema drift check of a run (experimental): before any source request or output write, a
//! stream's current schema and key are compared with those of its last committed run, and the
//! stream's policy decides. A refusal ends the run before anything is written, so the cursor does
//! not move. A change of the cursor is not compared here: it never stops a stream, and the cursor
//! layer says what the run did about it (`ExecutionPlan::continue_from`).
use crate::commit::{CommitControlPort, CommitError, WriteMode};
use crate::mapping::OutputIdentity;
use crate::schema_drift::{
    CURSOR_FIELD, Change, DriftClass, DriftPolicy, StreamDefinition, classes, classify,
    columns_differ_only, compare_definitions, decide, note, shape_of,
};
use std::time::Duration;

/// What the run is about to write a stream under.
pub(super) struct Current<'a> {
    pub identity: &'a OutputIdentity,
    pub definition: &'a StreamDefinition,
    pub policy: &'a DriftPolicy,
}

/// Compare the stream with its committed output and apply its drift policy.
///
/// The schema of an object view is compared in an append mode only: an overwrite replaces
/// every object, so no earlier row meets the new schema. A table outlives an overwrite, so a
/// stream whose rows live in a table is compared in every mode. A stream whose committed
/// schema was not recorded (written by a build that did not record it) is not compared, and
/// the commit protocol's own identity check decides.
///
/// The primary key matters where it decides what is stored: in a deduplicating mode and in a
/// table. A key change is breaking; the old definition is the one recorded beside the committed
/// state. The cursor of the definition is recorded too, and replaced by the run that continues.
pub(super) fn check(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    stream_key: &str,
    mode: WriteMode,
    current: Current<'_>,
    timeout: Duration,
) -> Result<(), CommitError> {
    let Current {
        identity,
        definition,
        policy,
    } = current;
    let committed = crate::commit::committed_output(store, pipeline_id, stream_key, timeout)?;
    let recorded = crate::commit::read_stream_definition(store, pipeline_id, stream_key, timeout)?;
    // A run that declares no cursor is a full refresh, such as a re-baseline. It does not change
    // the cursor of the stream: the recorded one stays, for the next incremental run to be held to.
    let rebaseline = definition.cursor_field.is_none() && definition.cursor_kind.is_none();
    let kept;
    let definition = match recorded.as_ref().map(|(_, old)| old) {
        Some(old) if rebaseline => {
            kept = StreamDefinition {
                cursor_field: old.cursor_field.clone(),
                cursor_kind: old.cursor_kind.clone(),
                ..definition.clone()
            };
            &kept
        }
        _ => definition,
    };
    if let Some(committed) = &committed {
        decide_committed(
            store,
            pipeline_id,
            stream_key,
            mode,
            committed,
            recorded.as_ref().map(|(_, old)| old),
            &Current {
                identity,
                definition,
                policy,
            },
            timeout,
        )?;
    }
    // The definition is recorded once the run is allowed to continue: with no committed output
    // the record is a leftover that the run replaces, and a record that equals the definition is
    // left alone.
    if recorded.as_ref().map(|(_, old)| old) != Some(definition) {
        crate::commit::record_stream_definition(
            store,
            pipeline_id,
            stream_key,
            recorded.map(|(generation, _)| generation),
            definition,
            timeout,
        );
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn decide_committed(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    stream_key: &str,
    mode: WriteMode,
    committed: &crate::commit::CommittedOutput,
    recorded: Option<&StreamDefinition>,
    current: &Current<'_>,
    timeout: Duration,
) -> Result<(), CommitError> {
    let appends = matches!(mode, WriteMode::Append | WriteMode::AppendDeduped);
    let deduplicates = matches!(mode, WriteMode::AppendDeduped | WriteMode::OverwriteDeduped);
    let mut changes: Vec<Change> = recorded
        .map(|old| compare_definitions(old, current.definition, deduplicates || committed.external))
        .unwrap_or_default();
    // A change of the cursor is not drift: it never stops the stream. The cursor layer decides
    // whether the stored value is continued from or the stream starts again, and says so
    // (`ExecutionPlan::continue_from`); the rows already written stay.
    changes.retain(|change| change.field != CURSOR_FIELD);
    if committed.identity.schema != current.identity.schema
        && committed.identity.format == current.identity.format
        && (appends || committed.external)
        && let Some(old) = crate::commit::read_schema_document(
            store,
            pipeline_id,
            &committed.identity.schema,
            timeout,
        )?
        && let Some(new) = crate::commit::read_schema_document(
            store,
            pipeline_id,
            &current.identity.schema,
            timeout,
        )?
        && columns_differ_only(&old, &new)
        && let (Some(old), Some(new)) = (shape_of(&old), shape_of(&new))
    {
        changes.extend(classify(&old, &new));
    }
    if changes.is_empty() {
        return Ok(());
    }
    let decision = decide(changes, current.policy);
    note(stream_key, &decision);
    if let Some(worst) = decision.refused.iter().map(|change| change.class).max() {
        return Err(CommitError::SchemaDriftRefused(worst));
    }
    let beyond_additive = classes(&decision.applied)
        .into_iter()
        .any(|class| class != DriftClass::Additive);
    if beyond_additive
        && !crate::commit::record_drift_transition(
            store,
            pipeline_id,
            &committed.identity,
            current.identity,
            timeout,
        )?
    {
        // The change cannot be carried to the destination: the protocol's identity check
        // refuses it, as it did before.
        return Err(CommitError::AppendIdentityMismatch);
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/execute_commit/drift_tests.rs"]
mod tests;
