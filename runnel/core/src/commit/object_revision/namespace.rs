//! Namespace authority for data storage composed with numeric control storage.
use super::{remaining, valid_namespace};
use crate::commit::{
    CasResult, CommitControlPort, CommitError, CommitPointer, MAX_POINTER_BYTES,
    check_pointer_object, decode_pointer, valid_segment,
};
use std::time::{Duration, Instant};

/// Older binaries reject this version rather than erase the namespace.
pub const POINTER_SCHEMA_VERSION_OBJECT_NAMESPACE: u32 = 6;

pub(crate) fn check_pointer_namespace(
    pointer: &CommitPointer,
    namespace: Option<&str>,
) -> Result<(), CommitError> {
    if namespace.is_some_and(|namespace| !valid_namespace(namespace))
        || pointer.object_namespace.as_deref() != namespace
    {
        return Err(CommitError::ManifestIntegrity);
    }
    Ok(())
}

/// Mutation readers must enforce scope before history/provider callbacks,
/// immutable outcome creation, or pointer transitions. Read-only inspection may
/// continue to use decode_pointer without selecting a data store.
pub(crate) fn decode_pointer_for_write<S: CommitControlPort + ?Sized>(
    bytes: &[u8],
    store: &S,
) -> Result<CommitPointer, CommitError> {
    let pointer = decode_pointer(bytes)?;
    check_pointer_namespace(&pointer, store.object_namespace())?;
    Ok(pointer)
}

/// Validate incoming pointer bytes for a composed data store, including schema
/// and immutable namespace. The numeric backend separately enforces CAS.
pub fn validate_object_namespace_pointer(bytes: &[u8], namespace: &str) -> Result<(), CommitError> {
    if bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::InvalidPointer);
    }
    let pointer = decode_pointer(bytes)?;
    check_pointer_namespace(&pointer, Some(namespace))
}

fn pointer_path(connection_id: &str, namespace: &str) -> Result<String, CommitError> {
    if !valid_segment(connection_id) || !valid_namespace(namespace) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    Ok(crate::commit::pointer_path(connection_id))
}

fn read_namespace(
    store: &mut (impl CommitControlPort + ?Sized),
    path: &str,
    namespace: &str,
    timeout: Duration,
) -> Result<bool, CommitError> {
    let Some(object) = store.read(path, timeout)? else {
        return Ok(false);
    };
    check_pointer_object(&object)?;
    // Never adopt an existing unbound pointer, including an empty one.
    validate_object_namespace_pointer(&object.bytes, namespace)?;
    Ok(true)
}

/// Initialize only an absent pointer, or verify its existing namespace.
/// Existing legacy/unbound or differently bound pointers are never migrated.
/// An ambiguous CAS is reconciled only by positive namespace authority in a
/// valid nonzero pointer. Initialization never claims a lease or resets a fence.
pub fn ensure_object_namespace<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    namespace: &str,
    timeout: Duration,
) -> Result<(), CommitError> {
    let started = Instant::now();
    let path = pointer_path(connection_id, namespace)?;
    if read_namespace(store, &path, namespace, remaining(started, timeout)?)? {
        remaining(started, timeout)?;
        return Ok(());
    }
    let pointer = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION_OBJECT_NAMESPACE,
        object_namespace: Some(namespace.to_owned()),
        ..CommitPointer::empty()
    };
    let bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
    let result = store.compare_and_swap(&path, None, bytes, remaining(started, timeout)?);
    if matches!(result, Ok(CasResult::Written { generation: 0 })) {
        return Err(CommitError::InvalidPointer);
    }
    if !read_namespace(store, &path, namespace, remaining(started, timeout)?)? {
        return Err(CommitError::StoreFailure);
    }
    remaining(started, timeout)?;
    Ok(())
}

/// Verify the authoritative pointer namespace without creating any state.
/// Missing/corrupt/replaced authority fails before any data-store effect.
pub fn verify_object_namespace<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    namespace: &str,
    timeout: Duration,
) -> Result<(), CommitError> {
    let started = Instant::now();
    let path = pointer_path(connection_id, namespace)?;
    if !read_namespace(store, &path, namespace, remaining(started, timeout)?)? {
        return Err(CommitError::ManifestIntegrity);
    }
    remaining(started, timeout)?;
    Ok(())
}
