//! Shared cursor checkpoint validation at publication and resume boundaries.
use super::{
    CURSOR_STATE_SCHEMA_VERSION, CommitError, CursorCheckpoint, CursorStateKind, HttpValidators,
    MAX_CURSOR_STATE_BYTES, PARTITIONED_CURSOR_STATE_SCHEMA_VERSION, PreviousCursor,
    SourceSyncMode,
};
use serde_json::Value;

/// Keep the replay metadata below the pointer's bounded cursor-state allowance.
pub(crate) const MAX_BOUNDARY_RECORD_DIGESTS: usize = 256;

pub(crate) const MAX_SYNC_TOKEN_BYTES: usize = 16_384;

/// The longest `ETag` or `Last-Modified` value a checkpoint keeps. A server whose validator is
/// longer is read without conditional requests: the commit stores no validators for it.
pub(crate) const MAX_HTTP_VALIDATOR_BYTES: usize = 512;

/// Whether validators have the supported shape: at least one validator, each of printable ASCII
/// and at most [`MAX_HTTP_VALIDATOR_BYTES`], and the digest of the URL they were sent for.
pub(crate) fn http_validators_are_valid(validators: &HttpValidators) -> bool {
    let printable = |text: &str| {
        !text.is_empty()
            && text.len() <= MAX_HTTP_VALIDATOR_BYTES
            && text.bytes().all(|b| (0x20..0x7f).contains(&b))
    };
    (validators.etag.is_some() || validators.last_modified.is_some())
        && validators.etag.as_deref().is_none_or(printable)
        && validators.last_modified.as_deref().is_none_or(printable)
        && validators.url_sha256.len() == 64
        && validators
            .url_sha256
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Whether a native, unpartitioned opaque-token state has the supported shape and size.
/// The empty marker represents a completed pass that has not yielded a token yet.
pub fn sync_token_state_is_valid(value: &Value) -> bool {
    let Some(state) = value.as_object() else {
        return false;
    };
    if state.get("state_type").and_then(Value::as_str) != Some("sync_token")
        || state
            .keys()
            .any(|key| !matches!(key.as_str(), "state_type" | "token" | "committed_at"))
    {
        return false;
    }
    if let Some(token) = state.get("token") {
        if !token
            .as_str()
            .is_some_and(|token| !token.is_empty() && token.len() <= MAX_SYNC_TOKEN_BYTES)
        {
            return false;
        }
    } else if state.contains_key("committed_at") {
        return false;
    }
    if let Some(at) = state.get("committed_at")
        && !at.as_str().is_some_and(|at| {
            at.len() <= 40
                && chrono::DateTime::parse_from_rfc3339(at)
                    .is_ok_and(|at| at.offset().local_minus_utc() == 0)
        })
    {
        return false;
    }
    serde_json::to_vec(value).is_ok_and(|bytes| bytes.len() <= MAX_CURSOR_STATE_BYTES)
}

/// The checkpoint `next` becomes when it replaces `stored`: the same, with its `previous` slot
/// set. When the cursor changed (another kind, or another cursor definition that is not the
/// accepted earlier form of this one) the slot holds `stored`, kind, identity and value, and
/// replaces whatever the slot held; otherwise it keeps what `stored` held. A value that would
/// take the checkpoint past [`MAX_CURSOR_STATE_BYTES`] is left out of the slot (`null`), and the
/// identity still says which cursor it was.
pub fn carry_previous_cursor(
    stored: Option<&CursorCheckpoint>,
    mut next: CursorCheckpoint,
) -> CursorCheckpoint {
    let Some(stored) = stored else {
        return next;
    };
    let stored_digest = stored.identity.cursor_definition_sha256.as_str();
    let changed = stored.kind != next.kind
        || (stored_digest != next.identity.cursor_definition_sha256
            && next.identity.accepts.as_deref() != Some(stored_digest));
    next.previous = if changed {
        let size =
            |value: &Value| serde_json::to_vec(value).map_or(usize::MAX, |bytes| bytes.len());
        let own = size(&next.value)
            .saturating_add(
                serde_json::to_vec(&next.boundary_records).map_or(usize::MAX, |bytes| bytes.len()),
            )
            .saturating_add(
                serde_json::to_vec(&next.http_validators).map_or(usize::MAX, |bytes| bytes.len()),
            );
        let fits = own.saturating_add(size(&stored.value)) <= MAX_CURSOR_STATE_BYTES;
        Some(PreviousCursor {
            kind: stored.kind,
            identity: stored.identity.clone(),
            value: if fits {
                stored.value.clone()
            } else {
                Value::Null
            },
        })
    } else {
        stored.previous.clone()
    };
    next
}

pub(super) fn validate_checkpoint(checkpoint: &CursorCheckpoint) -> Result<(), CommitError> {
    if !matches!(
        checkpoint.schema_version,
        CURSOR_STATE_SCHEMA_VERSION | PARTITIONED_CURSOR_STATE_SCHEMA_VERSION
    ) || checkpoint.sync_mode != SourceSyncMode::Incremental
    {
        return Err(CommitError::CursorIdentityMismatch);
    }
    if !checkpoint.boundary_records.is_empty()
        && (!matches!(
            checkpoint.kind,
            CursorStateKind::Datetime | CursorStateKind::Incrementing
        ) || checkpoint.schema_version != CURSOR_STATE_SCHEMA_VERSION
            || !(checkpoint.value.is_string() || checkpoint.value.is_number())
            || checkpoint.boundary_records.len() > MAX_BOUNDARY_RECORD_DIGESTS
            || checkpoint.boundary_records.iter().any(|(digest, count)| {
                *count == 0
                    || digest.len() != 64
                    || !digest
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            }))
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    // Validators belong to a scalar incrementing cursor (a stream read in one request); a
    // checkpoint of any other kind, or of per-partition states, never carries them.
    if let Some(validators) = &checkpoint.http_validators
        && (checkpoint.kind != CursorStateKind::Incrementing
            || checkpoint.schema_version != CURSOR_STATE_SCHEMA_VERSION
            || !http_validators_are_valid(validators))
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    if checkpoint.kind == CursorStateKind::SyncToken {
        if checkpoint.schema_version != CURSOR_STATE_SCHEMA_VERSION
            || !sync_token_state_is_valid(&checkpoint.value)
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
    } else {
        let values = if checkpoint.schema_version == PARTITIONED_CURSOR_STATE_SCHEMA_VERSION {
            checkpoint
                .value
                .as_object()
                .filter(|states| {
                    !states.is_empty()
                        && states.keys().all(|key| {
                            key.len() == 64 && key.bytes().all(|b| b.is_ascii_hexdigit())
                        })
                })
                .ok_or(CommitError::CursorIdentityMismatch)?
                .values()
                .collect::<Vec<_>>()
        } else {
            vec![&checkpoint.value]
        };
        if checkpoint.kind == CursorStateKind::Incrementing
            && values
                .iter()
                .any(|value| !incrementing_value_is_valid(value))
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
    }
    let value_bytes = serde_json::to_vec(&checkpoint.value)
        .map_err(|_| CommitError::CursorIdentityMismatch)?
        .len();
    let boundary_bytes = if checkpoint.boundary_records.is_empty() {
        0
    } else {
        serde_json::to_vec(&checkpoint.boundary_records)
            .map_err(|_| CommitError::CursorIdentityMismatch)?
            .len()
    };
    // The validators count in the allowance: two bounded values and a digest.
    let validator_bytes = match &checkpoint.http_validators {
        None => 0,
        Some(validators) => serde_json::to_vec(validators)
            .map_err(|_| CommitError::CursorIdentityMismatch)?
            .len(),
    };
    // The slot of the cursor a change replaced counts too, unless its value was left out.
    let previous_bytes = match &checkpoint.previous {
        Some(previous) if !previous.value.is_null() => serde_json::to_vec(&previous.value)
            .map_err(|_| CommitError::CursorIdentityMismatch)?
            .len(),
        _ => 0,
    };
    if value_bytes
        .saturating_add(boundary_bytes)
        .saturating_add(validator_bytes)
        .saturating_add(previous_bytes)
        > MAX_CURSOR_STATE_BYTES
    {
        return Err(CommitError::CursorStateTooLarge);
    }
    Ok(())
}

fn incrementing_value_is_valid(value: &Value) -> bool {
    match value {
        Value::Number(number) => number.to_string().parse::<i128>().is_ok(),
        Value::String(text) => text.parse::<i128>().is_ok(),
        _ => false,
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commit/cursor_state/tests.rs"]
mod tests;
