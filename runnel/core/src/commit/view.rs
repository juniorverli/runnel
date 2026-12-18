//! Committed stream views: pointer-only reads and the preflight checks that
//! run before any source request or output write.
use super::{
    CURSOR_STATE_SCHEMA_VERSION, CommitControlPort, CommitError, CursorCheckpoint, CursorIdentity,
    CursorStateKind, LEGACY_CURSOR_STATE_SCHEMA_VERSION, ObjectRef, WriteMode,
    check_pointer_object, decode_pointer, pointer_path, valid_identity, valid_segment,
};
use crate::mapping::OutputIdentity;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorPreflight {
    pub pointer_generation: Option<u64>,
    pub checkpoint: Option<CursorCheckpoint>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VisibleStream {
    pub identity: OutputIdentity,
    /// Oldest-to-newest visible object order. Each ref was verified before return.
    pub objects: Vec<ObjectRef>,
    /// A state reset released `identity`: an append under another identity may continue the view.
    pub identity_reset: bool,
}

/// Resolve a visible view strictly from the pointer and verify every referenced
/// generation. This API never lists object prefixes.
pub fn resolve_stream_view(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    stream: &str,
    timeout: std::time::Duration,
) -> Result<Option<VisibleStream>, CommitError> {
    resolve_stream_view_inner(store, pipeline_id, stream, timeout, true)
}

/// Resolve committed refs for a caller that will read each object through
/// `read_output`, which verifies the exact generation and digest under a byte cap.
pub fn resolve_stream_view_for_read(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    stream: &str,
    timeout: std::time::Duration,
) -> Result<Option<VisibleStream>, CommitError> {
    resolve_stream_view_inner(store, pipeline_id, stream, timeout, false)
}

fn resolve_stream_view_inner(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    stream: &str,
    timeout: std::time::Duration,
    verify: bool,
) -> Result<Option<VisibleStream>, CommitError> {
    if !valid_segment(pipeline_id) || stream.is_empty() || stream.len() > 512 {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let path = pointer_path(pipeline_id);
    let Some(object) = store.read(&path, timeout)? else {
        return Ok(None);
    };
    check_pointer_object(&object)?;
    let pointer = decode_pointer(&object.bytes)?;
    let Some(view) = pointer.streams.get(stream) else {
        return Ok(None);
    };
    if !valid_identity(&view.identity) {
        return Err(CommitError::InvalidPointer);
    }
    let objects = super::view_objects(store, pipeline_id, stream, view, timeout)?;
    for reference in &objects {
        validate_visible_ref(reference, pipeline_id)?;
        if verify {
            store.verify_output(reference, timeout)?;
        }
    }
    Ok(Some(VisibleStream {
        identity: view.identity.clone(),
        objects,
        identity_reset: view.identity_reset,
    }))
}

pub(super) fn validate_visible_ref(
    reference: &ObjectRef,
    pipeline_id: &str,
) -> Result<(), CommitError> {
    // A NUL byte never appears in a path, so the view digest, which closes each path with one, is
    // unambiguous.
    if reference.generation == 0
        || !super::valid_digest(&reference.sha256)
        || reference.path.contains('\0')
        || !namespace_scoped_output(&reference.path, pipeline_id)
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    Ok(())
}

/// Visit a single pointer-captured stream in committed order, holding at most one view
/// segment of references at a time. The visitor must read data using `read_output` and
/// the supplied history budget; a callback may have run before a later error, so callers
/// must not treat partial results as a successful query. No prefix is listed.
pub fn visit_stream_view_for_read<S: CommitControlPort>(
    store: &mut S,
    pipeline_id: &str,
    stream: &str,
    timeout: std::time::Duration,
    mut visit: impl FnMut(
        &mut S,
        &OutputIdentity,
        &[ObjectRef],
        &super::HistoryReadContext<'_>,
    ) -> Result<(), CommitError>,
) -> Result<bool, CommitError> {
    if !valid_segment(pipeline_id) || stream.is_empty() || stream.len() > 512 {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let mut history = super::HistoryReadContext::new(timeout, None);
    let path = pointer_path(pipeline_id);
    let Some(object) = history.complete(store.read(&path, history.timeout(timeout)?))? else {
        return Ok(false);
    };
    check_pointer_object(&object)?;
    let pointer = decode_pointer(&object.bytes)?;
    let Some(view) = pointer.streams.get(stream) else {
        return Ok(false);
    };
    if !valid_identity(&view.identity) {
        return Err(CommitError::InvalidPointer);
    }
    super::view_segments::visit_view_objects_with_store(
        store,
        pipeline_id,
        stream,
        view,
        timeout,
        &mut history,
        |store, objects, history| {
            for reference in objects {
                validate_visible_ref(reference, pipeline_id)?;
            }
            visit(store, &view.identity, objects, history)?;
            Ok(false)
        },
    )?;
    Ok(true)
}

fn namespace_scoped_output(path: &str, pipeline_id: &str) -> bool {
    let parts = path.split('/').collect::<Vec<_>>();
    if parts
        .iter()
        .any(|part| part.is_empty() || *part == "." || *part == "..")
    {
        return false;
    }
    parts.windows(5).any(|window| {
        window[0] == "staging"
            && window[1] == pipeline_id
            && valid_segment(window[2])
            && valid_segment(window[3])
            && !window[4].is_empty()
    })
}

/// Read the stored cursor checkpoint of `stream` and check that its output view continues under
/// `output_identity`. The checkpoint is returned as stored, with the identity it was written
/// under: a cursor identity that is not the current one is not refused here, the plan decides
/// whether the run continues from the value or starts again (`ExecutionPlan::continue_from`).
pub fn preflight_incremental(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    stream: &str,
    output_identity: &OutputIdentity,
    _cursor_identity: &CursorIdentity,
    timeout: std::time::Duration,
) -> Result<CursorPreflight, CommitError> {
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    let path = pointer_path(pipeline_id);
    let Some(object) = store.read(&path, timeout)? else {
        return Ok(CursorPreflight {
            pointer_generation: None,
            checkpoint: None,
        });
    };
    check_pointer_object(&object)?;
    let pointer = decode_pointer(&object.bytes)?;
    if !object_view_continues(
        store,
        pipeline_id,
        &pointer,
        stream,
        output_identity,
        timeout,
    )? || !external_view_continues(
        store,
        pipeline_id,
        &pointer,
        stream,
        output_identity,
        timeout,
    )? {
        return Err(CommitError::AppendIdentityMismatch);
    }
    let mut checkpoint = pointer.cursor_states.get(stream).cloned();
    if let Some(checkpoint) = &mut checkpoint {
        if checkpoint.schema_version == LEGACY_CURSOR_STATE_SCHEMA_VERSION
            && checkpoint.kind == CursorStateKind::Datetime
        {
            checkpoint.schema_version = CURSOR_STATE_SCHEMA_VERSION;
        }
        // Another cursor identity is not refused here: whether the stored value is continued from
        // or the stream starts again is decided by the plan that knows the current cursor
        // (`ExecutionPlan::continue_from`), and the run's publication replaces the checkpoint.
        super::cursor_state::validate_checkpoint(checkpoint)?;
    }
    Ok(CursorPreflight {
        pointer_generation: Some(object.generation),
        checkpoint,
    })
}

/// Check the current append identity before any source request or output write.
pub fn preflight_full_refresh(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    stream: &str,
    identity: &OutputIdentity,
    mode: WriteMode,
    timeout: std::time::Duration,
) -> Result<(), CommitError> {
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    if stream.is_empty() || stream.len() > 512 {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let Some(current) = store.read(&pointer_path(pipeline_id), timeout)? else {
        return Ok(());
    };
    check_pointer_object(&current)?;
    let pointer = decode_pointer(&current.bytes)?;
    if matches!(mode, WriteMode::Append | WriteMode::AppendDeduped)
        && (!object_view_continues(store, pipeline_id, &pointer, stream, identity, timeout)?
            || !external_view_continues(store, pipeline_id, &pointer, stream, identity, timeout)?)
    {
        return Err(CommitError::AppendIdentityMismatch);
    }
    Ok(())
}

/// Whether an append under `identity` may continue the external view of `stream`: there is
/// none, it has this identity, or its schema evolves additively into this one
/// ([`super::external_evolution_proof`]). The publication checks the same proof again.
fn external_view_continues(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    pointer: &super::CommitPointer,
    stream: &str,
    identity: &OutputIdentity,
    timeout: std::time::Duration,
) -> Result<bool, CommitError> {
    match pointer.external_streams.get(stream) {
        None => Ok(true),
        Some(view) if &view.identity == identity => Ok(true),
        Some(view) => Ok(super::external_evolution_proof(
            store,
            pipeline_id,
            &view.identity,
            identity,
            timeout,
        )?
        .is_some()),
    }
}

/// Whether output under `identity` may be added to the stream's object view: there is none, it
/// has this identity, or its schema evolves additively into this one
/// ([`super::evolution_allowed`]).
pub(super) fn object_view_continues(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    pointer: &super::CommitPointer,
    stream: &str,
    identity: &OutputIdentity,
    timeout: std::time::Duration,
) -> Result<bool, CommitError> {
    match pointer.streams.get(stream) {
        None => Ok(true),
        Some(view) => view_continues_under(
            store,
            pipeline_id,
            &view.identity,
            view.identity_reset,
            identity,
            timeout,
        ),
    }
}

/// Whether output under `identity` may join an object view written under `view`: the same
/// identity, an additive evolution ([`super::evolution_allowed`]), or, when a state reset released
/// the view (`released`), a reset adoption that keeps the columns ([`super::reset_adoption_allowed`]).
pub fn view_continues_under<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pipeline_id: &str,
    view: &OutputIdentity,
    released: bool,
    identity: &OutputIdentity,
    timeout: std::time::Duration,
) -> Result<bool, CommitError> {
    if view == identity || super::evolution_allowed(store, pipeline_id, view, identity, timeout)? {
        return Ok(true);
    }
    Ok(released && super::reset_adoption_allowed(store, pipeline_id, view, identity, timeout)?)
}

#[cfg(test)]
#[path = "../../tests/unit/commit/view/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "../../tests/unit/commit/view/pointer_read_guard.rs"]
mod pointer_read_guard;
