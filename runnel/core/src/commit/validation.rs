//! Destination-adapter interface: the record and identifier validation the
//! core applies, exposed so destination adapters validate their own records
//! and pointer entries exactly as the core does. Each helper is re-exported
//! at `runnel_core::commit::<name>`.
use super::{
    CommitControlPort, CommitError, MANIFEST_INPUTS_SCHEMA_VERSION, MAX_CONTROL_SEGMENT_BYTES,
    ManifestInputs, ObjectRef,
};
use crate::digest::sha256_hex;
use crate::mapping::OutputIdentity;
use std::collections::BTreeMap;

/// Whether both output identity digests are 64 hexadecimal characters.
pub fn valid_identity(identity: &OutputIdentity) -> bool {
    [&identity.schema, &identity.format]
        .into_iter()
        .all(|value| value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit()))
}

/// Read a pointer-referenced immutable record and verify its exact generation,
/// size, and SHA-256 digest before returning its bytes.
///
/// # Errors
/// Returns `InvalidPointer` when the record is missing or differs from the ref.
pub fn read_verified_record<S: CommitControlPort + ?Sized>(
    store: &mut S,
    reference: &ObjectRef,
    timeout: std::time::Duration,
) -> Result<Vec<u8>, CommitError> {
    let object = store
        .read(&reference.path, timeout)?
        .ok_or(CommitError::InvalidPointer)?;
    if object.generation != reference.generation
        || object.bytes.len() as u64 != reference.bytes
        || sha256_hex(&object.bytes) != reference.sha256
    {
        return Err(CommitError::InvalidPointer);
    }
    Ok(object.bytes)
}

// Whether a value is a 64-character hexadecimal SHA-256 digest, uppercase included.
pub use crate::digest::is_sha256_hex as valid_digest;

fn manifest_inputs_are_safe(inputs: &ManifestInputs) -> bool {
    [
        &inputs.source_sha256,
        &inputs.source_semantic_sha256,
        &inputs.connection_sha256,
        &inputs.connection_semantic_sha256,
        &inputs.destination_sha256,
        &inputs.destination_semantic_sha256,
    ]
    .into_iter()
    .all(|digest| valid_digest(digest))
        && inputs
            .source_type
            .as_deref()
            .is_none_or(crate::sources::valid_adapter_id)
        && crate::destinations::storage_contract(&inputs.destination_type)
            .is_some_and(|contract| contract.valid_data_storage(&inputs.destination_bucket))
        && inputs
            .runtime_execution_id
            .as_deref()
            .is_none_or(valid_execution_reference)
}

fn valid_execution_reference(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 512
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':' | b'/')
        })
}

/// Whether run record inputs are complete, safe, and consistent with the
/// selected streams and the destination type's declared bucket rule.
pub fn manifest_inputs_complete(inputs: &ManifestInputs) -> bool {
    let selected: std::collections::BTreeSet<_> = inputs
        .selected_stream_names
        .iter()
        .map(String::as_str)
        .collect();
    inputs.schema_version == MANIFEST_INPUTS_SCHEMA_VERSION
        && inputs.selected_streams > 0
        && inputs.selected_stream_names.len() == inputs.selected_streams
        && selected.len() == inputs.selected_stream_names.len()
        && inputs
            .selected_stream_names
            .iter()
            .all(|stream| valid_stream_key(stream))
        && manifest_inputs_are_safe(inputs)
}

/// Whether every resolved secret is a secret version identifier.
pub fn secret_versions_are_safe(versions: &BTreeMap<String, String>) -> bool {
    versions
        .iter()
        .all(|(key, value)| valid_segment(key) && crate::secrets::is_resolved_version(value))
}

/// The key of a stream in commit records, cursor state and the commit pointer: the JSON tuple of
/// its namespace and its name, so `[null,"orders"]` for a stream without a namespace.
pub fn stream_key(namespace: Option<&str>, name: &str) -> String {
    serde_json::to_string(&(namespace, name)).expect("a tuple of strings serializes")
}

/// A stream key as a person reads and types it, in command output and command arguments: the
/// stream's name, or `namespace/name` for a stream with a namespace. Commit records, cursor state
/// and the commit pointer keep the key itself.
pub fn stream_label(key: &str) -> String {
    match serde_json::from_str::<(Option<String>, String)>(key) {
        Ok((Some(namespace), name)) => format!("{namespace}/{name}"),
        Ok((None, name)) => name,
        Err(_) => key.to_owned(),
    }
}

/// The stream key a [`stream_label`] names: the text before the first `/` is the namespace, and
/// a label without one names a stream that has no namespace.
pub fn stream_key_of_label(label: &str) -> String {
    match label.split_once('/') {
        Some((namespace, name)) => stream_key(Some(namespace), name),
        None => stream_key(None, label),
    }
}

/// A map keyed by stream key, keyed by [`stream_label`] instead, for command output.
pub fn labelled_by_stream<V: Clone>(by_key: &BTreeMap<String, V>) -> BTreeMap<String, V> {
    by_key
        .iter()
        .map(|(key, value)| (stream_label(key), value.clone()))
        .collect()
}

/// Whether a stream key is non-empty, bounded, and free of control characters.
pub fn valid_stream_key(value: &str) -> bool {
    !value.is_empty() && value.len() <= 512 && !value.chars().any(char::is_control)
}

/// Whether a value is a safe, bounded control-store path segment.
pub fn valid_segment(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_CONTROL_SEGMENT_BYTES
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

pub(crate) fn output_is_attempt_scoped(
    path: &str,
    connection: &str,
    run: &str,
    attempt: &str,
) -> bool {
    let parts: Vec<_> = path.split('/').collect();
    if parts
        .iter()
        .any(|part| part.is_empty() || *part == "." || *part == "..")
    {
        return false;
    }
    parts
        .windows(4)
        .any(|window| window == ["staging", connection, run, attempt])
        && parts.len() > 4
}

/// As [`output_is_attempt_scoped`], or scoped to one of `carried`: the earlier attempts whose
/// staged objects a full-refresh continuation was authorized to publish.
pub(crate) fn output_is_scoped_to(
    path: &str,
    connection: &str,
    run: &str,
    attempt: &str,
    carried: &[super::AttemptScope],
) -> bool {
    output_is_attempt_scoped(path, connection, run, attempt)
        || carried.iter().any(|scope| {
            output_is_attempt_scoped(path, connection, &scope.run_id, &scope.attempt_id)
        })
}

#[cfg(test)]
#[path = "../../tests/unit/commit/validation/tests.rs"]
mod tests;
