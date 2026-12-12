//! Operator state reset: clear one stream's cursor checkpoint, release its committed identity
//! for adoption, and audit the reset. No committed object, view or history entry is changed.
use super::object_revision::decode_pointer_for_write;
use super::{
    CasResult, CommitControlPort, CommitError, CommitPointer, MAX_POINTER_BYTES,
    POINTER_SCHEMA_VERSION, StateResetAudit, archive, find_state_reset_audit, pointer_bytes_ok,
    valid_segment, valid_stream_key,
};
use crate::mapping::OutputIdentity;
use chrono::{DateTime, Utc};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StateResetReceipt {
    pub pointer_generation: u64,
    pub audit: StateResetAudit,
    /// What this reset cleared, for the operator's output. `None` when an earlier attempt with the
    /// same reset ID already applied it: the pointer then no longer shows what that attempt cleared.
    pub cleared: Option<StateResetCleared>,
}

/// What one reset cleared for one stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StateResetCleared {
    /// The cursor checkpoint was present and is removed.
    pub cursor: bool,
    /// The external table reference was present and is removed. The table itself is untouched.
    pub external_table: bool,
    /// The identity the stream's committed view held. A reset releases it: the next append may
    /// continue the same view under a successor identity, when the columns are unchanged (see
    /// `reset_adoption_allowed`). `None` when the stream has no committed object view.
    pub identity: Option<OutputIdentity>,
}

/// Clear one stream's cursor checkpoint, drop its external table reference, and release its
/// committed identity for adoption; then append the audit event through the same
/// generation-fenced pointer transition used by run commits.
///
/// The identity itself stays stored, because the view's readers interpret the committed objects
/// with it until the next publication. The reset sets `identity_reset` on the view instead, and
/// that publication moves the identity forward and records the old one in `previous_identities`.
pub fn reset_stream_state(
    store: &mut impl CommitControlPort,
    connection_id: &str,
    stream_key: &str,
    reset_id: &str,
    reset_at: DateTime<Utc>,
    timeout: std::time::Duration,
) -> Result<StateResetReceipt, CommitError> {
    if !valid_segment(connection_id) || !valid_segment(reset_id) || !valid_stream_key(stream_key) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let pointer_path = super::pointer_path(connection_id);
    let mut pointer_object = store.read(&pointer_path, timeout)?;
    let mut pointer = match pointer_object.as_ref() {
        Some(object) if pointer_bytes_ok(object.generation, object.bytes.len()) => {
            decode_pointer_for_write(&object.bytes, store)?
        }
        Some(_) => return Err(CommitError::InvalidPointer),
        None => CommitPointer {
            schema_version: POINTER_SCHEMA_VERSION,
            ..CommitPointer::default()
        },
    };
    if pointer.active_run.is_some() {
        return Err(CommitError::LeaseAlreadyHeld);
    }
    let audit_record = StateResetAudit {
        schema_version: POINTER_SCHEMA_VERSION,
        connection_id: connection_id.to_owned(),
        stream_key: stream_key.to_owned(),
        reset_id: reset_id.to_owned(),
        reset_at,
    };
    for _ in 0..5 {
        super::object_revision::check_pointer_namespace(&pointer, store.object_namespace())?;
        if let Some(existing) =
            find_state_reset_audit(store, connection_id, &pointer, reset_id, timeout)?
        {
            if existing == audit_record
                && !pointer.cursor_states.contains_key(stream_key)
                && let Some(object) = pointer_object.as_ref()
            {
                return Ok(StateResetReceipt {
                    pointer_generation: object.generation,
                    audit: audit_record,
                    cleared: None,
                });
            }
            return Err(CommitError::ConcurrentModification);
        }
        if pointer.active_run.is_some() {
            return Err(CommitError::LeaseAlreadyHeld);
        }
        let cleared = StateResetCleared {
            cursor: pointer.cursor_states.contains_key(stream_key),
            external_table: pointer.external_streams.contains_key(stream_key),
            identity: pointer
                .streams
                .get(stream_key)
                .map(|view| view.identity.clone()),
        };
        pointer.cursor_states.remove(stream_key);
        // Dropping the committed external table reference is the explicit
        // adoption step: the next run re-syncs into the connection-scoped
        // table instead of failing with a target mismatch. The table itself
        // is left untouched at the destination.
        pointer.external_streams.remove(stream_key);
        if let Some(view) = pointer.streams.get_mut(stream_key) {
            view.identity_reset = true;
        }
        pointer.state_reset_audits.push(audit_record.clone());
        archive::archive_overflow(store, connection_id, &mut pointer, timeout)?;
        let bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
        if bytes.len() > MAX_POINTER_BYTES {
            return Err(CommitError::PointerTooLarge);
        }
        let expected_generation = pointer_object.as_ref().map(|object| object.generation);
        match store.compare_and_swap(&pointer_path, expected_generation, bytes.clone(), timeout) {
            Ok(CasResult::Written { generation }) => {
                return Ok(StateResetReceipt {
                    pointer_generation: generation,
                    audit: audit_record,
                    cleared: Some(cleared),
                });
            }
            Ok(CasResult::Conflict) | Err(_) => {
                pointer_object = store.read(&pointer_path, timeout)?;
                pointer = match pointer_object.as_ref() {
                    Some(object) if pointer_bytes_ok(object.generation, object.bytes.len()) => {
                        let parsed = decode_pointer_for_write(&object.bytes, store)?;
                        if object.bytes == bytes {
                            return Ok(StateResetReceipt {
                                pointer_generation: object.generation,
                                audit: audit_record,
                                cleared: Some(cleared),
                            });
                        }
                        parsed
                    }
                    Some(_) => return Err(CommitError::InvalidPointer),
                    None => CommitPointer {
                        schema_version: POINTER_SCHEMA_VERSION,
                        ..CommitPointer::default()
                    },
                };
            }
        }
    }
    Err(CommitError::ConcurrentModification)
}

#[cfg(test)]
#[path = "../../tests/unit/commit/reset/tests.rs"]
mod tests;
