//! Credential-scoped CAS claims. There is deliberately no expiry/takeover: an OAuth provider
//! cannot fence a suspended owner, and an unknown exchange may have spent its refresh token.
use super::*;
use runnel_core::commit::CasResult;
use runnel_gcs_client::{GoogleStorageClient, StorageClient};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::Instant;

pub(super) trait RotationCoordinator: Send {
    fn claim(&mut self, secret: &str, timeout: Duration) -> Result<Option<String>, ExecutionError>;
    fn release(
        &mut self,
        secret: &str,
        version: Option<&str>,
        timeout: Duration,
    ) -> Result<(), ExecutionError>;
}

pub(super) struct GcsRotationCoordinator<C = GoogleStorageClient> {
    bucket: String,
    client: C,
    claims: BTreeMap<String, u64>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Guard {
    schema_version: u32,
    claimed: bool,
    claimed_at: Option<chrono::DateTime<chrono::Utc>>,
    version: Option<String>,
}

impl<C> GcsRotationCoordinator<C> {
    pub(super) fn new(bucket: String, client: C) -> Self {
        Self {
            bucket,
            client,
            claims: BTreeMap::new(),
        }
    }
}

fn path(secret: &str) -> String {
    format!(
        "oauth-rotations/{}/guard.json",
        hex::encode(Sha256::digest(secret.as_bytes()))
    )
}

fn remaining(timeout: Duration, start: Instant) -> Result<Duration, ExecutionError> {
    timeout
        .checked_sub(start.elapsed())
        .filter(|d| !d.is_zero())
        .ok_or(ExecutionError::Secret)
}

impl<C: StorageClient> RotationCoordinator for GcsRotationCoordinator<C> {
    fn claim(&mut self, secret: &str, timeout: Duration) -> Result<Option<String>, ExecutionError> {
        let start = Instant::now();
        if self.claims.contains_key(secret) || timeout.is_zero() {
            return Err(ExecutionError::Secret);
        }
        let path = path(secret);
        let current = self
            .client
            .read_control(&self.bucket, &path, remaining(timeout, start)?)
            .map_err(|_| ExecutionError::Secret)?;
        let (generation, version) = match current {
            None => (None, None),
            Some(current) => {
                if current.bytes.len() > 2048 || current.generation == 0 {
                    return Err(ExecutionError::Secret);
                }
                let guard: Guard =
                    serde_json::from_slice(&current.bytes).map_err(|_| ExecutionError::Secret)?;
                if guard.schema_version != 1 || guard.claimed || guard.claimed_at.is_some() {
                    return Err(ExecutionError::Secret);
                }
                if let Some(version) = &guard.version {
                    validate_pin(&format!("{secret}/versions/latest"), version)?;
                }
                (Some(current.generation), guard.version)
            }
        };
        let guard = Guard {
            schema_version: 1,
            claimed: true,
            claimed_at: Some(chrono::Utc::now()),
            version: version.clone(),
        };
        let bytes = serde_json::to_vec(&guard).map_err(|_| ExecutionError::Secret)?;
        match self
            .client
            .compare_exchange_control(
                &self.bucket,
                &path,
                generation,
                bytes,
                remaining(timeout, start)?,
            )
            .map_err(|_| ExecutionError::Secret)?
        {
            CasResult::Written { generation } if generation > 0 => {
                self.claims.insert(secret.to_owned(), generation);
                Ok(version)
            }
            _ => Err(ExecutionError::Secret),
        }
    }

    fn release(
        &mut self,
        secret: &str,
        version: Option<&str>,
        timeout: Duration,
    ) -> Result<(), ExecutionError> {
        if let Some(version) = version {
            validate_pin(&format!("{secret}/versions/latest"), version)?;
        }
        if timeout.is_zero() {
            return Err(ExecutionError::Secret);
        }
        let generation = self
            .claims
            .get(secret)
            .copied()
            .ok_or(ExecutionError::Secret)?;
        let guard = Guard {
            schema_version: 1,
            claimed: false,
            claimed_at: None,
            version: version.map(str::to_owned),
        };
        let bytes = serde_json::to_vec(&guard).map_err(|_| ExecutionError::Secret)?;
        match self
            .client
            .compare_exchange_control(
                &self.bucket,
                &path(secret),
                Some(generation),
                bytes,
                timeout,
            )
            .map_err(|_| ExecutionError::Secret)?
        {
            CasResult::Written { generation: next } if next > 0 => {
                self.claims.remove(secret);
                Ok(())
            }
            _ => Err(ExecutionError::Secret),
        }
    }
}

/// Configuration is independent of destination selection, including source-only CLI commands.
pub(super) fn configured_bucket() -> Result<String, ExecutionError> {
    let configured = std::env::var(runnel_core::product::env::OAUTH_COORDINATION_BUCKET)
        .or_else(|_| std::env::var(runnel_core::product::env::CONTROL_BUCKET))
        .map_err(|_| ExecutionError::Secret)?;
    if !(3..=222).contains(&configured.len())
        || !configured.bytes().all(|c| {
            c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, b'-' | b'_' | b'.')
        })
    {
        return Err(ExecutionError::Secret);
    }
    Ok(configured)
}

#[cfg(test)]
#[path = "../../tests/unit/secret_manager/rotation/tests.rs"]
mod tests;
