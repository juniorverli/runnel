//! Atomic import of validated, per-stream exported cursor checkpoints.
use super::object_revision::decode_pointer_for_write;
use super::{
    CasResult, CommitControlPort, CommitError, CommitPointer, CursorCheckpoint, CursorIdentity,
    CursorStateKind, MAX_CURSOR_STATE_BYTES, MAX_POINTER_BYTES, MAX_SELECTED_STREAMS, ObjectRef,
    POINTER_SCHEMA_VERSION, SourceSyncMode, StateImportAudit, pointer_bytes_ok, valid_segment,
    valid_stream_key,
};
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;
use sha2::Digest;
use std::collections::BTreeMap;

const INLINE_IMPORT_AUDITS_MAX: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StateImportReceipt {
    pub pointer_generation: u64,
    pub audit: StateImportAudit,
}

#[derive(Serialize)]
struct ImportEvent<'a> {
    schema_version: u32,
    pipeline_id: &'a str,
    import_id: &'a str,
    imported_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor_identity: Option<&'a CursorIdentity>,
    streams: Vec<ImportedStreamDigest<'a>>,
}

#[derive(Serialize)]
struct ImportedStreamDigest<'a> {
    stream_key: &'a str,
    cursor_value_sha256: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor_identity: Option<&'a CursorIdentity>,
}

/// Publish a set of previously validated stream cursors in one generation-CAS.
/// The immutable event contains only hashes of cursor values; raw values live
/// exclusively in the commit pointer's versioned cursor checkpoints.
#[allow(clippy::too_many_arguments)]
pub fn import_stream_cursor_states(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    import_id: &str,
    imported_at: DateTime<Utc>,
    cursor_identity: &CursorIdentity,
    cursor_values: &BTreeMap<String, Value>,
    replace: bool,
    timeout: std::time::Duration,
) -> Result<StateImportReceipt, CommitError> {
    if !valid_cursor_identity(cursor_identity) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let identities = cursor_values
        .keys()
        .map(|key| (key.clone(), cursor_identity.clone()))
        .collect::<BTreeMap<_, _>>();
    import_stream_cursor_states_inner(
        store,
        pipeline_id,
        import_id,
        imported_at,
        Some(cursor_identity),
        &identities,
        cursor_values,
        replace,
        timeout,
    )
}

/// Publish validated stream cursors where each stream binds its own per-stream [`CursorIdentity`].
#[allow(clippy::too_many_arguments)]
pub fn import_stream_cursor_states_by_identity(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    import_id: &str,
    imported_at: DateTime<Utc>,
    cursor_identities: &BTreeMap<String, CursorIdentity>,
    cursor_values: &BTreeMap<String, Value>,
    replace: bool,
    timeout: std::time::Duration,
) -> Result<StateImportReceipt, CommitError> {
    import_stream_cursor_states_inner(
        store,
        pipeline_id,
        import_id,
        imported_at,
        None,
        cursor_identities,
        cursor_values,
        replace,
        timeout,
    )
}

#[allow(clippy::too_many_arguments)]
fn import_stream_cursor_states_inner(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    import_id: &str,
    imported_at: DateTime<Utc>,
    shared_identity: Option<&CursorIdentity>,
    cursor_identities: &BTreeMap<String, CursorIdentity>,
    cursor_values: &BTreeMap<String, Value>,
    replace: bool,
    timeout: std::time::Duration,
) -> Result<StateImportReceipt, CommitError> {
    if !valid_segment(pipeline_id)
        || !valid_segment(import_id)
        || cursor_values.is_empty()
        || cursor_values.len() > MAX_SELECTED_STREAMS
        || cursor_values.keys().any(|key| {
            !valid_stream_key(key)
                || !cursor_identities
                    .get(key)
                    .is_some_and(valid_cursor_identity)
        })
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    for value in cursor_values.values() {
        if serde_json::to_vec(value)
            .map_err(|_| CommitError::InvalidPreparedOutput)?
            .len()
            > MAX_CURSOR_STATE_BYTES
        {
            return Err(CommitError::CursorStateTooLarge);
        }
        if value.is_object()
            && value.as_object().is_none_or(|states| {
                states.is_empty()
                    || states.keys().any(|key| {
                        key.len() != 64 || !key.bytes().all(|byte| byte.is_ascii_hexdigit())
                    })
            })
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
    }

    // Reject known conflicts before creating the immutable audit event. The
    // generation CAS below repeats these checks to close races after this read.
    let pointer_path = super::pointer_path(pipeline_id);
    let mut pointer_object = store.read(&pointer_path, timeout)?;
    let pointer = match pointer_object.as_ref() {
        Some(object) if pointer_bytes_ok(object.generation, object.bytes.len()) => {
            decode_pointer_for_write(&object.bytes, store)?
        }
        Some(_) => return Err(CommitError::InvalidPointer),
        None => CommitPointer {
            schema_version: POINTER_SCHEMA_VERSION,
            ..CommitPointer::default()
        },
    };
    super::object_revision::check_pointer_namespace(&pointer, store.object_namespace())?;
    if pointer.active_run.is_some() {
        return Err(CommitError::LeaseAlreadyHeld);
    }
    if pointer
        .state_import_audits
        .iter()
        .any(|entry| entry.import_id == import_id)
    {
        return Err(CommitError::ConcurrentModification);
    }
    if !replace
        && cursor_values
            .keys()
            .any(|key| pointer.cursor_states.contains_key(key))
    {
        return Err(CommitError::CursorStateAlreadyExists);
    }
    if pointer.state_import_audits.len() >= INLINE_IMPORT_AUDITS_MAX {
        return Err(CommitError::StateImportAuditLimit);
    }

    let streams = cursor_values
        .iter()
        .map(|(stream_key, value)| {
            let bytes =
                serde_json::to_vec(value).map_err(|_| CommitError::InvalidPreparedOutput)?;
            Ok(ImportedStreamDigest {
                stream_key,
                cursor_value_sha256: hex::encode(sha2::Sha256::digest(bytes)),
                cursor_identity: if shared_identity.is_some() {
                    None
                } else {
                    Some(&cursor_identities[stream_key])
                },
            })
        })
        .collect::<Result<Vec<_>, CommitError>>()?;
    let event = ImportEvent {
        schema_version: POINTER_SCHEMA_VERSION,
        pipeline_id,
        import_id,
        imported_at,
        cursor_identity: shared_identity,
        streams,
    };
    let event_bytes = serde_json::to_vec(&event).map_err(|_| CommitError::InvalidPointer)?;
    if event_bytes.len() > MAX_CURSOR_STATE_BYTES {
        return Err(CommitError::CursorStateTooLarge);
    }
    let event_path = format!("pipelines/{pipeline_id}/events/state-import-{import_id}.json");
    let event_sha256 = hex::encode(sha2::Sha256::digest(&event_bytes));
    let event_generation = match store.create_immutable(&event_path, event_bytes.clone(), timeout) {
        Ok(generation) if generation > 0 => generation,
        Ok(_) => return Err(CommitError::StoreFailure),
        Err(_) => {
            let existing = store
                .read(&event_path, timeout)?
                .ok_or(CommitError::StoreFailure)?;
            if existing.generation == 0 || existing.bytes != event_bytes {
                return Err(CommitError::ConcurrentModification);
            }
            existing.generation
        }
    };
    let audit = StateImportAudit {
        import_id: import_id.to_owned(),
        event: ObjectRef {
            path: event_path,
            generation: event_generation,
            sha256: event_sha256,
            bytes: event_bytes.len() as u64,
            records: cursor_values.len() as u64,
        },
    };

    for _ in 0..5 {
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
        super::object_revision::check_pointer_namespace(&pointer, store.object_namespace())?;
        if pointer.active_run.is_some() {
            return Err(CommitError::LeaseAlreadyHeld);
        }
        if let Some(existing) = pointer
            .state_import_audits
            .iter()
            .find(|entry| entry.import_id == import_id)
        {
            let same_state = cursor_values.iter().all(|(key, value)| {
                pointer.cursor_states.get(key).is_some_and(|checkpoint| {
                    checkpoint.schema_version
                        == if value.is_object() {
                            super::PARTITIONED_CURSOR_STATE_SCHEMA_VERSION
                        } else {
                            super::CURSOR_STATE_SCHEMA_VERSION
                        }
                        && checkpoint.kind == CursorStateKind::Datetime
                        && checkpoint.identity == cursor_identities[key]
                        && checkpoint.sync_mode == SourceSyncMode::Incremental
                        && checkpoint.value == *value
                })
            });
            if existing == &audit
                && same_state
                && let Some(object) = pointer_object.as_ref()
            {
                return Ok(StateImportReceipt {
                    pointer_generation: object.generation,
                    audit,
                });
            }
            return Err(CommitError::ConcurrentModification);
        }
        if !replace
            && cursor_values
                .keys()
                .any(|key| pointer.cursor_states.contains_key(key))
        {
            return Err(CommitError::CursorStateAlreadyExists);
        }
        if pointer.state_import_audits.len() >= INLINE_IMPORT_AUDITS_MAX {
            return Err(CommitError::StateImportAuditLimit);
        }
        for (stream_key, value) in cursor_values {
            pointer.cursor_states.insert(
                stream_key.clone(),
                CursorCheckpoint {
                    boundary_records: Default::default(),
                    http_validators: None,
                    schema_version: if value.is_object() {
                        super::PARTITIONED_CURSOR_STATE_SCHEMA_VERSION
                    } else {
                        super::CURSOR_STATE_SCHEMA_VERSION
                    },
                    kind: CursorStateKind::Datetime,
                    identity: cursor_identities[stream_key].clone(),
                    sync_mode: SourceSyncMode::Incremental,
                    value: value.clone(),
                },
            );
        }
        pointer.state_import_audits.push(audit.clone());
        let bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
        if bytes.len() > MAX_POINTER_BYTES {
            return Err(CommitError::PointerTooLarge);
        }
        let expected_generation = pointer_object.as_ref().map(|object| object.generation);
        match store.compare_and_swap(&pointer_path, expected_generation, bytes.clone(), timeout) {
            Ok(CasResult::Written { generation }) if generation > 0 => {
                return Ok(StateImportReceipt {
                    pointer_generation: generation,
                    audit,
                });
            }
            Ok(CasResult::Written { .. }) => return Err(CommitError::StoreFailure),
            Ok(CasResult::Conflict) | Err(_) => {
                pointer_object = store.read(&pointer_path, timeout)?;
                if let Some(object) = pointer_object.as_ref()
                    && object.bytes == bytes
                {
                    return Ok(StateImportReceipt {
                        pointer_generation: object.generation,
                        audit,
                    });
                }
            }
        }
    }
    Err(CommitError::ConcurrentModification)
}

fn valid_cursor_identity(identity: &CursorIdentity) -> bool {
    !identity.manifest_version.is_empty()
        && identity.manifest_version.len() <= 128
        && super::valid_digest(&identity.manifest_sha256)
        && super::valid_digest(&identity.cursor_definition_sha256)
}

#[cfg(test)]
#[path = "../../tests/unit/commit/state_import/tests.rs"]
mod tests;
