//! One verified attachment observation: content-addressed bytes and a durable,
//! create-only receipt. Source traversal, cumulative budgets and completeness
//! reconciliation belong to the caller; this module does not claim a backup is complete.
use crate::{BinaryObjectSink, transfer_binary_content_addressed};
use runnel_core::{
    attachments::{
        AttachmentDescriptor, FailureReason, FailureReceipt, ItemInventory, ItemRequest,
        ParentSummary, SuccessReceipt,
    },
    commit::CommitControlPort,
    execution::{HttpMethod, HttpPort, HttpRequest, HttpTransportOptions},
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttachmentCopyError {
    InvalidScope,
    Pending,
    Timeout,
    ReceiptUnavailable,
    ReceiptConflict,
    TransferFailed,
    VerificationFailed,
}

/// Run markers contain only operator scope hashes, counts and completion flags.
#[derive(serde::Serialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum AttachmentRunEvent {
    Started {
        source_scope_sha256: String,
        pointer_generation: u64,
        max_attempts: usize,
        max_transfer_bytes: u64,
    },
    Finished {
        observed_parents: usize,
        observed_items: usize,
        copied: usize,
        reused: usize,
        pending_items: usize,
        parent_gaps: usize,
        inventory_complete: bool,
        provider_coverage_unverified: bool,
        backup_complete: bool,
    },
}

/// An absent finish marker means the attempt did not establish a complete traversal.
/// Even a finish marker covers only the observed inventory, not provider-wide coverage.
#[allow(clippy::too_many_arguments)]
pub fn record_attachment_run_event<S: CommitControlPort>(
    store: &mut S,
    descriptor: &AttachmentDescriptor,
    bucket: &str,
    prefix: &str,
    attempt: &str,
    event: &AttachmentRunEvent,
    timeout: Duration,
) -> Result<(), AttachmentCopyError> {
    let start = Instant::now();
    if attempt.is_empty()
        || attempt.len() > 64
        || !attempt
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        || timeout.is_zero()
    {
        return Err(AttachmentCopyError::InvalidScope);
    }
    let phase = match event {
        AttachmentRunEvent::Started {
            source_scope_sha256,
            pointer_generation,
            max_attempts,
            max_transfer_bytes,
        } if source_scope_sha256.len() == 64
            && source_scope_sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            && *pointer_generation > 0
            && *max_attempts > 0
            && *max_transfer_bytes > 0 =>
        {
            "started"
        }
        AttachmentRunEvent::Finished {
            observed_items,
            copied,
            reused,
            pending_items,
            provider_coverage_unverified: true,
            backup_complete: false,
            ..
        } if copied
            .checked_add(*reused)
            .and_then(|n| n.checked_add(*pending_items))
            == Some(*observed_items) =>
        {
            "finished"
        }
        _ => return Err(AttachmentCopyError::InvalidScope),
    };
    let scope = scope_identity(bucket, prefix, descriptor)?;
    let key = format!("{prefix}/runs/{scope}/{attempt}/{phase}.json");
    let bytes = serde_json::to_vec(event).map_err(|_| AttachmentCopyError::InvalidScope)?;
    bind_receipt(store, &key, &bytes, start, timeout)
}

fn remaining(start: Instant, timeout: Duration) -> Result<Duration, AttachmentCopyError> {
    timeout
        .checked_sub(start.elapsed())
        .filter(|v| !v.is_zero())
        .ok_or(AttachmentCopyError::Timeout)
}

fn valid_prefix(prefix: &str) -> bool {
    !prefix.is_empty()
        && prefix.len() <= 700
        && prefix.split('/').all(|part| {
            !part.is_empty()
                && part != "."
                && part != ".."
                && part != "staging"
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        })
}

fn scope_identity(
    bucket: &str,
    prefix: &str,
    descriptor: &AttachmentDescriptor,
) -> Result<String, AttachmentCopyError> {
    descriptor
        .validate()
        .map_err(|_| AttachmentCopyError::InvalidScope)?;
    if !crate::valid_gcs_bucket_name(bucket) || !valid_prefix(prefix) {
        return Err(AttachmentCopyError::InvalidScope);
    }
    let config = serde_json::to_vec(&(bucket, prefix, descriptor))
        .map_err(|_| AttachmentCopyError::InvalidScope)?;
    Ok(hex::encode(Sha256::digest(config)))
}

/// Validate a destination and descriptor before an attachment traversal starts.
pub fn validate_attachment_backup_scope(
    bucket: &str,
    prefix: &str,
    descriptor: &AttachmentDescriptor,
) -> Result<(), AttachmentCopyError> {
    scope_identity(bucket, prefix, descriptor).map(|_| ())
}

fn bind_receipt<S: CommitControlPort>(
    store: &mut S,
    key: &str,
    bytes: &[u8],
    start: Instant,
    timeout: Duration,
) -> Result<(), AttachmentCopyError> {
    if bytes.len() > 65536 {
        return Err(AttachmentCopyError::ReceiptConflict);
    }
    if let Some(existing) = store
        .read(key, remaining(start, timeout)?)
        .map_err(|_| AttachmentCopyError::ReceiptUnavailable)?
    {
        return if existing.generation != 0 && existing.bytes == bytes {
            Ok(())
        } else {
            Err(AttachmentCopyError::ReceiptConflict)
        };
    }
    let created = store.create_immutable(key, bytes.to_vec(), remaining(start, timeout)?);
    if matches!(created, Ok(0)) {
        return Err(AttachmentCopyError::ReceiptConflict);
    }
    let stored = store
        .read(key, remaining(start, timeout)?)
        .map_err(|_| AttachmentCopyError::ReceiptUnavailable)?
        .ok_or(AttachmentCopyError::ReceiptUnavailable)?;
    if stored.generation == 0
        || stored.bytes != bytes
        || created.is_ok_and(|generation| generation != stored.generation)
    {
        return Err(AttachmentCopyError::ReceiptConflict);
    }
    Ok(())
}

/// Persist a sanitized failure event for one immutable observation and attempt.
/// The store must address `bucket`; no URLs, headers or provider errors are stored.
#[allow(clippy::too_many_arguments)]
pub fn record_attachment_failure<S: CommitControlPort>(
    store: &mut S,
    descriptor: &AttachmentDescriptor,
    item: &ItemInventory,
    bucket: &str,
    prefix: &str,
    attempt: &str,
    reason: FailureReason,
    timeout: Duration,
) -> Result<(), AttachmentCopyError> {
    let start = Instant::now();
    if attempt.is_empty()
        || attempt.len() > 64
        || !attempt
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        || timeout.is_zero()
    {
        return Err(AttachmentCopyError::InvalidScope);
    }
    let scope = scope_identity(bucket, prefix, descriptor)?;
    let observation = item
        .observation_identity()
        .map_err(|_| AttachmentCopyError::InvalidScope)?;
    let key = format!("{prefix}/failures/{scope}/{attempt}/{observation}.json");
    let bytes = serde_json::to_vec(&FailureReceipt {
        item: item.clone(),
        reason,
    })
    .map_err(|_| AttachmentCopyError::InvalidScope)?;
    bind_receipt(store, &key, &bytes, start, timeout)
}

/// Persist a compact, URL-free gap for a parent observation with unresolved metadata.
#[allow(clippy::too_many_arguments)]
pub fn record_attachment_parent_gap<S: CommitControlPort>(
    store: &mut S,
    descriptor: &AttachmentDescriptor,
    parent: &ParentSummary,
    bucket: &str,
    prefix: &str,
    attempt: &str,
    timeout: Duration,
) -> Result<(), AttachmentCopyError> {
    let start = Instant::now();
    if parent.pending.is_empty()
        || parent.parent_identity.len() != 64
        || !parent
            .parent_identity
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        || attempt.is_empty()
        || attempt.len() > 64
        || !attempt
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        || timeout.is_zero()
    {
        return Err(AttachmentCopyError::InvalidScope);
    }
    let scope = scope_identity(bucket, prefix, descriptor)?;
    let provenance =
        serde_json::to_vec(&parent.provenance).map_err(|_| AttachmentCopyError::InvalidScope)?;
    let observation = hex::encode(Sha256::digest(provenance));
    let key = format!("{prefix}/gaps/{scope}/{attempt}/{observation}.json");
    let bytes = serde_json::to_vec(&serde_json::json!({
        "parent_identity": parent.parent_identity,
        "observation_sha256": observation,
        "declared_count": parent.declared_count,
        "observed_count": parent.observed_count,
        "pending": parent.pending,
    }))
    .map_err(|_| AttachmentCopyError::InvalidScope)?;
    bind_receipt(store, &key, &bytes, start, timeout)
}

/// Copy an already verified inventory observation, or verify and reuse its exact receipt.
/// The destination store must address `bucket`; `allowed_origins` are independently
/// operator-reviewed and never derived from a source record. No provider credentials are
/// sent. The caller must bound total attempted bytes, item count and full invocation time,
/// and reconcile all pending observations. A receipt never asserts provider completeness.
#[allow(clippy::too_many_arguments)]
pub fn copy_attachment_observation<S: CommitControlPort>(
    store: &mut S,
    sink: &mut dyn BinaryObjectSink,
    http: &mut dyn HttpPort,
    descriptor: &AttachmentDescriptor,
    item: &ItemRequest,
    bucket: &str,
    prefix: &str,
    allowed_origins: &[&str],
    timeout: Duration,
) -> Result<(SuccessReceipt, bool), AttachmentCopyError> {
    let start = Instant::now();
    let scope = scope_identity(bucket, prefix, descriptor)?;
    if allowed_origins.is_empty()
        || descriptor.max_item_bytes > usize::MAX as u64
        || timeout.is_zero()
    {
        return Err(AttachmentCopyError::InvalidScope);
    }
    if !item.inventory.pending.is_empty() || item.url.is_none() {
        return Err(AttachmentCopyError::Pending);
    }
    let observation = item
        .inventory
        .observation_identity()
        .map_err(|_| AttachmentCopyError::InvalidScope)?;
    let receipt_key = format!("{prefix}/receipts/{scope}/{observation}.json");
    let object_prefix = format!("{prefix}/objects/{}", item.inventory.identity);
    let verify = |sink: &mut dyn BinaryObjectSink,
                  bytes: &[u8]|
     -> Result<SuccessReceipt, AttachmentCopyError> {
        if bytes.len() > 65536 {
            return Err(AttachmentCopyError::ReceiptConflict);
        }
        let value = runnel_core::parse_strict_json(bytes)
            .map_err(|_| AttachmentCopyError::ReceiptConflict)?;
        let receipt: SuccessReceipt =
            serde_json::from_value(value).map_err(|_| AttachmentCopyError::ReceiptConflict)?;
        receipt
            .validate(descriptor.max_item_bytes)
            .map_err(|_| AttachmentCopyError::ReceiptConflict)?;
        if receipt.item != item.inventory {
            return Err(AttachmentCopyError::ReceiptConflict);
        }
        let object = format!("{object_prefix}/{}", receipt.sha256);
        sink.verify_generation(
            bucket,
            &object,
            receipt.object_generation,
            receipt.bytes,
            &receipt.sha256,
            remaining(start, timeout)?,
        )
        .map_err(|_| AttachmentCopyError::VerificationFailed)?;
        Ok(receipt)
    };
    if let Some(existing) = store
        .read(&receipt_key, remaining(start, timeout)?)
        .map_err(|_| AttachmentCopyError::ReceiptUnavailable)?
    {
        if existing.generation == 0 {
            return Err(AttachmentCopyError::ReceiptConflict);
        }
        return Ok((verify(sink, &existing.bytes)?, true));
    }
    let request = HttpRequest {
        url: item
            .url
            .as_ref()
            .ok_or(AttachmentCopyError::Pending)?
            .expose()
            .to_owned(),
        method: HttpMethod::Get,
        headers: BTreeMap::new(),
        body: None,
        json_rpc_id: None,
        transport: HttpTransportOptions::default(),
    };
    let object = transfer_binary_content_addressed(
        http,
        sink,
        &request,
        bucket,
        &object_prefix,
        allowed_origins,
        allowed_origins[0],
        descriptor.max_item_bytes as usize,
        item.inventory.expected_bytes,
        remaining(start, timeout)?,
    )
    .map_err(|_| AttachmentCopyError::TransferFailed)?;
    let receipt = SuccessReceipt {
        item: item.inventory.clone(),
        object_generation: object.generation,
        bytes: object.bytes,
        sha256: object.sha256,
    };
    receipt
        .validate(descriptor.max_item_bytes)
        .map_err(|_| AttachmentCopyError::ReceiptConflict)?;
    let bytes = serde_json::to_vec(&receipt).map_err(|_| AttachmentCopyError::ReceiptConflict)?;
    bind_receipt(store, &receipt_key, &bytes, start, timeout)?;
    let stored = store
        .read(&receipt_key, remaining(start, timeout)?)
        .map_err(|_| AttachmentCopyError::ReceiptUnavailable)?
        .ok_or(AttachmentCopyError::ReceiptUnavailable)?;
    if stored.generation == 0 || stored.bytes != bytes {
        return Err(AttachmentCopyError::ReceiptConflict);
    }
    Ok((verify(sink, &stored.bytes)?, false))
}

#[cfg(test)]
#[path = "../tests/unit/attachment_backup/tests.rs"]
mod tests;
