//! Provider-configured attachment inventory from already committed records.
//!
//! This module does not fetch URLs or write objects. Callers must first verify
//! the exact committed pointer and object generation, and must enforce limits
//! across the whole inventory as well as the per-record limits here.
use crate::digest::is_lowercase_sha256_hex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

const MAX_COMPONENT: usize = 1024;
const MAX_PATH_DEPTH: usize = 32;
const MAX_URL_BYTES: usize = 16 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InventoryError {
    InvalidDescriptor,
    InvalidProvenance,
    InvalidParent,
    LimitExceeded,
    InvalidReceipt,
}

/// Paths are object keys, relative to the source JSON payload, or to each item
/// for item paths. No interpolation, wildcards, array indices, or expressions.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttachmentDescriptor {
    pub resource: String,
    pub parent_id: Vec<String>,
    pub declared_count: Option<Vec<String>>,
    pub collection: Collection,
    pub max_items_per_parent: usize,
    pub max_item_bytes: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Collection {
    /// A known coverage gap, including resources that the provider does not expose.
    Unavailable,
    Array {
        path: Vec<String>,
        item_id: Vec<String>,
        url: Vec<String>,
        size: Option<Vec<String>>,
        /// A provider's observed version or timestamp. It is hashed for privacy;
        /// it is not proof that historical binary versions are complete.
        observed_version: Option<Vec<String>>,
    },
}

fn valid_text(s: &str) -> bool {
    !s.is_empty() && s.len() <= MAX_COMPONENT && !s.chars().any(char::is_control)
}

fn valid_path(path: &[String]) -> bool {
    !path.is_empty() && path.len() <= MAX_PATH_DEPTH && path.iter().all(|x| valid_text(x))
}

fn optional_path(path: &Option<Vec<String>>) -> bool {
    path.as_ref().is_none_or(|p| valid_path(p))
}

impl AttachmentDescriptor {
    pub fn validate(&self) -> Result<(), InventoryError> {
        if !valid_text(&self.resource)
            || !valid_path(&self.parent_id)
            || !optional_path(&self.declared_count)
            || self.max_items_per_parent == 0
            || self.max_items_per_parent > 1_000_000
            || self.max_item_bytes == 0
        {
            return Err(InventoryError::InvalidDescriptor);
        }
        if let Collection::Array {
            path,
            item_id,
            url,
            size,
            observed_version,
        } = &self.collection
            && (!valid_path(path)
                || !valid_path(item_id)
                || !valid_path(url)
                || !optional_path(size)
                || !optional_path(observed_version))
        {
            return Err(InventoryError::InvalidDescriptor);
        }
        Ok(())
    }
}

/// All references are from one captured commit pointer. `object_sha256` must
/// have been checked by the committed-object reader before this is constructed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordProvenance {
    pub pointer_generation: u64,
    pub stream: String,
    /// Exact, credential-free output object path from the committed view.
    pub object_path: String,
    pub object_generation: u64,
    pub object_sha256: String,
    pub object_bytes: u64,
    pub row: u64,
}

impl RecordProvenance {
    fn valid(&self) -> bool {
        self.pointer_generation != 0
            && valid_text(&self.stream)
            && valid_object_path(&self.object_path)
            && self.object_generation != 0
            && is_lowercase_sha256_hex(&self.object_sha256)
    }
}

fn valid_object_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= 4096
        && !path.starts_with('/')
        && !path.chars().any(char::is_control)
        && !path.contains(['?', '#', '\\'])
        && !path.contains("://")
        && path
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
}

fn hash_parts(domain: &[u8], parts: &[&str]) -> String {
    let mut hash = Sha256::new();
    hash.update(domain);
    for part in parts {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    hex::encode(hash.finalize())
}

fn at<'a>(value: &'a Value, path: &[String]) -> Option<&'a Value> {
    path.iter()
        .try_fold(value, |current, key| current.as_object()?.get(key))
}

fn scalar(value: &Value) -> Option<String> {
    let value = match value {
        Value::String(s) if valid_text(s) => format!("s:{s}"),
        Value::Number(n) if n.is_i64() || n.is_u64() => format!("i:{n}"),
        _ => return None,
    };
    Some(value)
}

/// Request material is deliberately neither serializable nor printable.
pub struct SensitiveUrl(String);

impl SensitiveUrl {
    pub fn new(url: impl Into<String>) -> Self {
        Self(url.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for SensitiveUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SensitiveUrl([REDACTED])")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PendingReason {
    CollectionUnavailable,
    CollectionMissingOrInvalid,
    /// No provider count or independently verified completeness evidence.
    CountUnverified,
    CountMissingOrInvalid,
    CountMismatch,
    ItemInvalid,
    DuplicateIdentity,
    UrlMissingOrInvalid,
    SizeMissingOrInvalid,
    SizeOverLimit,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemInventory {
    /// Domain-separated hash of connection, resource, parent and attachment ID.
    pub identity: String,
    pub expected_bytes: Option<u64>,
    pub observed_version_hash: Option<String>,
    /// The provider field alone does not bind that field to downloaded bytes.
    #[serde(default)]
    pub version_binding: VersionBinding,
    pub provenance: RecordProvenance,
    pub item_index: u64,
    pub pending: Vec<PendingReason>,
}

/// Even a returned timestamp or version is not proof of a byte binding.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VersionBinding {
    #[default]
    Unverified,
}

impl ItemInventory {
    /// Stable identity for this exact record observation, separate from both
    /// attachment identity and the content hash discovered by downloading.
    pub fn observation_identity(&self) -> Result<String, InventoryError> {
        if !is_lowercase_sha256_hex(&self.identity) || !self.provenance.valid() {
            return Err(InventoryError::InvalidProvenance);
        }
        Ok(hash_parts(
            b"runnel-attachment-observation-v1\0",
            &[
                &self.identity,
                &self.provenance.pointer_generation.to_string(),
                &self.provenance.stream,
                &self.provenance.object_path,
                &self.provenance.object_generation.to_string(),
                &self.provenance.object_sha256,
                &self.provenance.row.to_string(),
                &self.item_index.to_string(),
            ],
        ))
    }
}

#[derive(Debug)]
pub struct ItemRequest {
    pub inventory: ItemInventory,
    /// URL is ephemeral, never part of serializable inventory or receipts.
    pub url: Option<SensitiveUrl>,
}

#[derive(Debug)]
pub struct ParentInventory {
    pub parent_identity: String,
    pub provenance: RecordProvenance,
    pub declared_count: Option<u64>,
    pub observed_count: Option<u64>,
    pub pending: Vec<PendingReason>,
    pub items: Vec<ItemRequest>,
}

/// Explicitly serializable parent summary, without access to request URLs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParentSummary {
    pub parent_identity: String,
    pub provenance: RecordProvenance,
    pub declared_count: Option<u64>,
    pub observed_count: Option<u64>,
    pub pending: Vec<PendingReason>,
    pub items: Vec<ItemInventory>,
}

impl ParentInventory {
    pub fn summary(&self) -> ParentSummary {
        ParentSummary {
            parent_identity: self.parent_identity.clone(),
            provenance: self.provenance.clone(),
            declared_count: self.declared_count,
            observed_count: self.observed_count,
            pending: self.pending.clone(),
            items: self.items.iter().map(|x| x.inventory.clone()).collect(),
        }
    }
}

/// Inspect one verified source payload. `connection` scopes identity to the
/// account/connection selected by the operator, not to a mutable URL.
pub fn inventory_record(
    connection: &str,
    descriptor: &AttachmentDescriptor,
    provenance: RecordProvenance,
    payload: &Value,
) -> Result<ParentInventory, InventoryError> {
    descriptor.validate()?;
    if !valid_text(connection) || !provenance.valid() {
        return Err(InventoryError::InvalidProvenance);
    }
    let parent = at(payload, &descriptor.parent_id)
        .and_then(scalar)
        .ok_or(InventoryError::InvalidParent)?;
    let parent_identity = hash_parts(
        b"runnel-attachment-parent-v1\0",
        &[connection, &descriptor.resource, &parent],
    );
    let declared_count = descriptor
        .declared_count
        .as_ref()
        .and_then(|path| at(payload, path))
        .and_then(Value::as_u64);
    let mut out = ParentInventory {
        parent_identity,
        provenance: provenance.clone(),
        declared_count,
        observed_count: None,
        pending: Vec::new(),
        items: Vec::new(),
    };
    if descriptor.declared_count.is_none() {
        out.pending.push(PendingReason::CountUnverified);
    } else if declared_count.is_none() {
        out.pending.push(PendingReason::CountMissingOrInvalid);
    }
    let Collection::Array {
        path,
        item_id,
        url,
        size,
        observed_version,
    } = &descriptor.collection
    else {
        out.pending.push(PendingReason::CollectionUnavailable);
        return Ok(out);
    };
    let Some(items) = at(payload, path).and_then(Value::as_array) else {
        out.pending.push(PendingReason::CollectionMissingOrInvalid);
        return Ok(out);
    };
    if items.len() > descriptor.max_items_per_parent {
        return Err(InventoryError::LimitExceeded);
    }
    out.observed_count = Some(items.len() as u64);
    if declared_count.is_some_and(|count| count != items.len() as u64) {
        out.pending.push(PendingReason::CountMismatch);
    }
    let mut seen = BTreeSet::new();
    for (item_index, item) in items.iter().enumerate() {
        let Some(id) = at(item, item_id).and_then(scalar) else {
            out.pending.push(PendingReason::ItemInvalid);
            continue;
        };
        let identity = hash_parts(
            b"runnel-attachment-item-v1\0",
            &[connection, &descriptor.resource, &parent, &id],
        );
        if !seen.insert(identity.clone()) {
            out.pending.push(PendingReason::DuplicateIdentity);
        }
        let mut pending = Vec::new();
        let expected_bytes = size
            .as_ref()
            .and_then(|p| at(item, p))
            .and_then(Value::as_u64);
        if size.is_some() && expected_bytes.is_none() {
            pending.push(PendingReason::SizeMissingOrInvalid);
        }
        if expected_bytes.is_some_and(|n| n > descriptor.max_item_bytes) {
            pending.push(PendingReason::SizeOverLimit);
        }
        let request_url = at(item, url)
            .and_then(Value::as_str)
            .filter(|s| {
                !s.is_empty()
                    && s.len() <= MAX_URL_BYTES
                    && crate::execution::safe_https_url(s).is_ok()
            })
            .map(|s| SensitiveUrl(s.to_owned()));
        if request_url.is_none() {
            pending.push(PendingReason::UrlMissingOrInvalid);
        }
        let observed_version_hash = observed_version
            .as_ref()
            .and_then(|p| at(item, p))
            .and_then(scalar)
            .map(|value| hash_parts(b"runnel-attachment-observed-version-v1\0", &[&value]));
        out.items.push(ItemRequest {
            inventory: ItemInventory {
                identity,
                expected_bytes,
                observed_version_hash,
                version_binding: VersionBinding::Unverified,
                provenance: provenance.clone(),
                item_index: item_index as u64,
                pending,
            },
            url: request_url,
        });
    }
    Ok(out)
}

/// Receipt describes observed bytes, not a claim of complete provider history.
/// Store it only after the exact destination generation has been read back and
/// verified; a later reconciliation must repeat that verification.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SuccessReceipt {
    pub item: ItemInventory,
    pub object_generation: u64,
    pub bytes: u64,
    pub sha256: String,
}

/// Durable failure events are append-only under an operator-selected attempt
/// identity. They never contain errors, URLs, headers, or provider responses.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureReason {
    /// The transfer failed, but its source or destination cause is not safely distinguishable.
    TransferUnclassified,
    /// The observed metadata lacks fields required for a safe transfer.
    MetadataUnresolved,
    /// Persisted in failure receipts: an older receipt may carry it even when no code constructs
    /// it today. Removing a variant makes those receipts unreadable.
    SourceResponse,
    /// Persisted in failure receipts; see [`Self::SourceResponse`].
    SourceTransport,
    /// Persisted in failure receipts; see [`Self::SourceResponse`].
    SourcePolicy,
    /// Persisted in failure receipts; see [`Self::SourceResponse`].
    SizeMismatch,
    LimitExceeded,
    Destination,
    /// Persisted in failure receipts; see [`Self::SourceResponse`].
    DestinationConflict,
    Verification,
    /// Persisted in failure receipts; see [`Self::SourceResponse`].
    SourceSnapshotUnavailable,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FailureReceipt {
    pub item: ItemInventory,
    pub reason: FailureReason,
}

impl SuccessReceipt {
    pub fn validate(&self, max_bytes: u64) -> Result<(), InventoryError> {
        if !is_lowercase_sha256_hex(&self.item.identity)
            || !self.item.provenance.valid()
            || self
                .item
                .observed_version_hash
                .as_ref()
                .is_some_and(|s| !is_lowercase_sha256_hex(s))
            || !self.item.pending.is_empty()
            || self.object_generation == 0
            || self.bytes > max_bytes
            || !is_lowercase_sha256_hex(&self.sha256)
            || self
                .item
                .expected_bytes
                .is_some_and(|expected| expected != self.bytes)
        {
            return Err(InventoryError::InvalidReceipt);
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "../tests/unit/attachments/tests.rs"]
mod tests;
