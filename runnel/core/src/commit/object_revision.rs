//! Durable locators for exact immutable data revisions on a separate data store.
//!
//! The numeric identity is the real generation of an immutable control record,
//! never a conversion of a provider version. Mutable control CAS and fencing
//! retain their existing numeric contract. Data adapters must resolve this record
//! and compare its generation, size and digest with the output reference before
//! reading the saved exact version. They must not substitute a current-key read.
use super::{CommitControlPort, CommitError, VersionedObject, valid_digest};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::{Duration, Instant};

mod namespace;
pub use namespace::{
    POINTER_SCHEMA_VERSION_OBJECT_NAMESPACE, ensure_object_namespace,
    validate_object_namespace_pointer, verify_object_namespace,
};
pub(crate) use namespace::{check_pointer_namespace, decode_pointer_for_write};

pub const IMMUTABLE_OBJECT_REVISION_SCHEMA_VERSION: u32 = 1;
pub const MAX_IMMUTABLE_OBJECT_REVISION_BYTES: usize = 16 * 1024;
const MAX_NAMESPACE_BYTES: usize = 2048;
const MAX_PATH_BYTES: usize = 4096;
const MAX_VERSION_BYTES: usize = 2048;

/// A write-once binding to one actual data-store version. `namespace` is the
/// adapter's canonical, credential-free storage identity, including its endpoint
/// when equal bucket names at different endpoints can name different stores.
/// `version` is opaque; provider-specific non-version sentinels must be rejected
/// by the adapter. Binding records are retained and have no delete/rebind API.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImmutableObjectRevision {
    pub schema_version: u32,
    pub namespace: String,
    pub path: String,
    pub version: String,
    pub bytes: u64,
    pub sha256: String,
}

fn bounded_identity(value: &str, maximum: usize) -> bool {
    !value.is_empty() && value.len() <= maximum && !value.chars().any(char::is_control)
}

pub(crate) fn valid_namespace(namespace: &str) -> bool {
    bounded_identity(namespace, MAX_NAMESPACE_BYTES)
}

fn valid_scope(namespace: &str, path: &str) -> bool {
    valid_namespace(namespace) && bounded_identity(path, MAX_PATH_BYTES)
}

fn encode(record: &ImmutableObjectRevision) -> Result<Vec<u8>, CommitError> {
    if record.schema_version != IMMUTABLE_OBJECT_REVISION_SCHEMA_VERSION
        || !valid_scope(&record.namespace, &record.path)
        || !bounded_identity(&record.version, MAX_VERSION_BYTES)
        || !valid_digest(&record.sha256)
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let bytes = serde_json::to_vec(record).map_err(|_| CommitError::InvalidPreparedOutput)?;
    if bytes.len() > MAX_IMMUTABLE_OBJECT_REVISION_BYTES {
        return Err(CommitError::InvalidPreparedOutput);
    }
    Ok(bytes)
}

/// Domain-separated, length-delimited path identity in the numeric control scope.
/// Namespace is validated in the saved record, rather than selecting another
/// locator whose unrelated per-path generation could alias an existing ref.
/// The opaque data version is never turned into a number.
pub fn object_revision_record_path(namespace: &str, path: &str) -> Result<String, CommitError> {
    if !valid_scope(namespace, path) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let mut hash = Sha256::new();
    hash.update(b"runnel-object-revision-path-v1\0");
    hash.update((path.len() as u64).to_be_bytes());
    hash.update(path.as_bytes());
    Ok(format!(
        "object-revisions/v1/{}.json",
        hex::encode(hash.finalize())
    ))
}

fn decode(
    object: &VersionedObject,
    namespace: &str,
    path: &str,
) -> Result<ImmutableObjectRevision, CommitError> {
    if object.generation == 0 || object.bytes.len() > MAX_IMMUTABLE_OBJECT_REVISION_BYTES {
        return Err(CommitError::ManifestIntegrity);
    }
    let record: ImmutableObjectRevision =
        serde_json::from_slice(&object.bytes).map_err(|_| CommitError::ManifestIntegrity)?;
    if record.namespace != namespace
        || record.path != path
        || encode(&record).map_err(|_| CommitError::ManifestIntegrity)? != object.bytes
    {
        return Err(CommitError::ManifestIntegrity);
    }
    Ok(record)
}

fn remaining(started: Instant, timeout: Duration) -> Result<Duration, CommitError> {
    timeout
        .checked_sub(started.elapsed())
        .filter(|remaining| !remaining.is_zero())
        .ok_or(CommitError::StoreFailure)
}

/// Read a canonical bounded binding and its actual nonzero control generation.
/// A caller resolving an existing output must compare that generation and the
/// saved size/digest with its `ObjectRef`; this is not a mutable control token.
pub fn read_object_revision<S: CommitControlPort + ?Sized>(
    store: &mut S,
    namespace: &str,
    path: &str,
    timeout: Duration,
) -> Result<Option<(u64, ImmutableObjectRevision)>, CommitError> {
    let started = Instant::now();
    let key = object_revision_record_path(namespace, path)?;
    let object = store.read(&key, remaining(started, timeout)?)?;
    let value = object
        .as_ref()
        .map(|object| decode(object, namespace, path).map(|record| (object.generation, record)))
        .transpose()?;
    remaining(started, timeout)?;
    Ok(value)
}

/// Create one immutable binding or reuse the exact existing canonical bytes.
/// A lost create reply is reconciled only by a matching positive read. A
/// successful create acknowledgement must also match the read-back generation.
/// All reads/creation share the original timeout; a failure never guesses a
/// version or modifies the visibility pointer. The backing control store must
/// preserve its numeric incarnation guarantees across deletion/recreation.
pub fn bind_object_revision<S: CommitControlPort + ?Sized>(
    store: &mut S,
    record: &ImmutableObjectRevision,
    timeout: Duration,
) -> Result<u64, CommitError> {
    let started = Instant::now();
    let expected = encode(record)?;
    let key = object_revision_record_path(&record.namespace, &record.path)?;
    if let Some(existing) = store.read(&key, remaining(started, timeout)?)? {
        decode(&existing, &record.namespace, &record.path)?;
        if existing.bytes != expected {
            return Err(CommitError::ManifestIntegrity);
        }
        remaining(started, timeout)?;
        return Ok(existing.generation);
    }
    let created = store.create_immutable(&key, expected.clone(), remaining(started, timeout)?);
    if matches!(created, Ok(0)) {
        return Err(CommitError::ManifestIntegrity);
    }
    let existing = store
        .read(&key, remaining(started, timeout)?)?
        .ok_or_else(|| created.err().unwrap_or(CommitError::StoreFailure))?;
    decode(&existing, &record.namespace, &record.path)?;
    if existing.bytes != expected
        || created.is_ok_and(|generation| generation != existing.generation)
    {
        return Err(CommitError::ManifestIntegrity);
    }
    remaining(started, timeout)?;
    Ok(existing.generation)
}

#[cfg(test)]
#[path = "../../tests/unit/commit/object_revision/namespace_tests.rs"]
mod namespace_tests;
#[cfg(test)]
#[path = "../../tests/unit/commit/object_revision/reconciliation_tests.rs"]
mod reconciliation_tests;
#[cfg(test)]
#[path = "../../tests/unit/commit/object_revision/tests.rs"]
mod tests;
