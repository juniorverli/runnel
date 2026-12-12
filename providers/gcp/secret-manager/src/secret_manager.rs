//! Secret Manager access with pinned versions and payload integrity checks.
use google_cloud_gax::options::RequestOptionsBuilder;
use google_cloud_secretmanager_v1::{
    client::SecretManagerService,
    model::{AccessSecretVersionResponse, SecretPayload},
};
use runnel_core::execution::{
    ExecutionError, SecretPort, SecretValue, SecretWritePort, validate_pin,
};
use runnel_gcp_auth::LazyRuntime;
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

mod rotation;

#[derive(Default)]
pub struct SecretManager {
    runtime: LazyRuntime,
    client: Option<SecretManagerService>,
    cache: BTreeMap<String, SecretValue>,
    coordination: Option<Box<dyn rotation::RotationCoordinator>>,
}

/// The largest payload Secret Manager stores, and the largest Runnel reads back.
const MAX_PAYLOAD_BYTES: usize = 65_536;

impl SecretPort for SecretManager {
    fn writer(&mut self) -> Option<&mut dyn SecretWritePort> {
        Some(self)
    }

    fn access(&mut self, resource: &str, timeout: Duration) -> Result<SecretValue, ExecutionError> {
        if timeout.is_zero() {
            return Err(ExecutionError::Deadline);
        }
        if let Some(value) = self.cache.get(resource) {
            return Ok(value.clone());
        }
        let runtime = self.runtime.get().map_err(|_| ExecutionError::Secret)?;
        let response = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                if self.client.is_none() {
                    self.client = Some(
                        SecretManagerService::builder()
                            .build()
                            .await
                            .map_err(|_| ExecutionError::Secret)?,
                    );
                }
                self.client
                    .as_ref()
                    .ok_or(ExecutionError::Secret)?
                    .access_secret_version()
                    .set_name(resource)
                    .with_retry_policy(google_cloud_gax::retry_policy::NeverRetry)
                    .send()
                    .await
                    .map_err(|_| ExecutionError::Secret)
            })
            .await
            .map_err(|_| ExecutionError::Deadline)?
        })?;
        let value = decode(resource, response)?;
        self.cache.insert(resource.to_owned(), value.clone());
        self.cache.insert(value.version.clone(), value.clone());
        Ok(value)
    }
}

impl SecretManager {
    /// Whether Secret Manager answers for `resource`, without reading its payload: one
    /// `GetSecretVersion` (metadata only), bounded by `timeout` and never retried. The version must
    /// be enabled. A `PERMISSION_DENIED` answer counts as reachable: the runtime identity usually holds
    /// `secretmanager.versions.access` alone, which cannot read metadata, and the answer still
    /// shows that the service is up and the credentials are accepted. The payload and its version
    /// are never returned, cached or logged.
    pub fn check_version(
        &mut self,
        resource: &str,
        timeout: Duration,
    ) -> Result<(), ExecutionError> {
        use google_cloud_gax::error::rpc::Code;
        use google_cloud_secretmanager_v1::model::secret_version::State;
        if timeout.is_zero() {
            return Err(ExecutionError::Deadline);
        }
        let runtime = self.runtime.get().map_err(|_| ExecutionError::Secret)?;
        runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                if self.client.is_none() {
                    self.client = Some(
                        SecretManagerService::builder()
                            .build()
                            .await
                            .map_err(|_| ExecutionError::Secret)?,
                    );
                }
                let answer = self
                    .client
                    .as_ref()
                    .ok_or(ExecutionError::Secret)?
                    .get_secret_version()
                    .set_name(resource)
                    .with_retry_policy(google_cloud_gax::retry_policy::NeverRetry)
                    .send()
                    .await;
                match answer {
                    Ok(version) if version.state == State::Enabled => Ok(()),
                    Ok(_) => Err(ExecutionError::Secret),
                    Err(error)
                        if error.http_status_code() == Some(403)
                            || error
                                .status()
                                .is_some_and(|status| status.code == Code::PermissionDenied) =>
                    {
                        Ok(())
                    }
                    Err(_) => Err(ExecutionError::Secret),
                }
            })
            .await
            .map_err(|_| ExecutionError::Deadline)?
        })
    }
}

impl SecretWritePort for SecretManager {
    fn begin_rotation(
        &mut self,
        secret: &str,
        timeout: Duration,
    ) -> Result<SecretValue, ExecutionError> {
        let start = Instant::now();
        let secret = canonical_secret(secret)?;
        if self.coordination.is_none() {
            self.coordination = Some(Box::new(rotation::GcsRotationCoordinator::new(
                rotation::configured_bucket()?,
                runnel_gcs_client::GoogleStorageClient::default(),
            )));
        }
        self.check_rotation_permission(secret, left(timeout, start)?)?;
        let previous = self
            .coordination
            .as_mut()
            .ok_or(ExecutionError::Secret)?
            .claim(secret, left(timeout, start)?)?;
        let read = (|| {
            // Earlier loader/run reads can be stale after another connection rotates.
            let prefix = format!("{secret}/versions/");
            self.cache
                .retain(|resource, _| !resource.starts_with(&prefix));
            let mut value =
                self.access(&format!("{secret}/versions/latest"), left(timeout, start)?)?;
            if let Some(previous) = previous.as_ref() {
                let number = |name: &str| {
                    name.rsplit('/')
                        .next()
                        .unwrap_or_default()
                        .trim_start_matches('0')
                        .to_owned()
                };
                let known = number(previous);
                let latest = number(&value.version);
                // Secret Manager's latest alias need not immediately reflect a completed add.
                if (known.len(), &known) > (latest.len(), &latest) {
                    value = self.access(previous, left(timeout, start)?)?;
                }
            }
            Ok(value)
        })();
        if read.is_err() {
            // No provider effect took place. A failed release remains safely claimed.
            if let Some(coordinator) = self.coordination.as_mut() {
                let _ = coordinator.release(secret, previous.as_deref(), Duration::from_secs(5));
            }
        }
        read
    }

    fn finish_rotation(
        &mut self,
        secret: &str,
        version: &str,
        timeout: Duration,
    ) -> Result<(), ExecutionError> {
        let secret = canonical_secret(secret)?;
        self.coordination
            .as_mut()
            .ok_or(ExecutionError::Secret)?
            .release(secret, Some(version), timeout)
    }

    /// Add `value` as a new version of `secret` (AD-7 option a): the runtime identity holds
    /// `secretmanager.versions.add` on that named secret only. The request carries the payload's
    /// CRC32C, is bounded by `timeout`, and is never retried: a repeated add would leave two
    /// versions, and the caller fails the run on any error.
    fn add_version(
        &mut self,
        secret: &str,
        value: &str,
        timeout: Duration,
    ) -> Result<String, ExecutionError> {
        if timeout.is_zero() {
            return Err(ExecutionError::Deadline);
        }
        let secret = secret.rsplit_once("/versions/").map_or(secret, |(s, _)| s);
        let parts = secret.split('/').collect::<Vec<_>>();
        if parts.len() != 4
            || parts[0] != "projects"
            || parts[2] != "secrets"
            || parts.iter().any(|part| part.is_empty())
            || value.is_empty()
            || value.len() > MAX_PAYLOAD_BYTES
        {
            return Err(ExecutionError::Secret);
        }
        let runtime = self.runtime.get().map_err(|_| ExecutionError::Secret)?;
        let payload = SecretPayload::new()
            .set_data(value.as_bytes().to_vec())
            .set_data_crc32c(i64::from(crc32c::crc32c(value.as_bytes())));
        let created = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                if self.client.is_none() {
                    self.client = Some(
                        SecretManagerService::builder()
                            .build()
                            .await
                            .map_err(|_| ExecutionError::Secret)?,
                    );
                }
                self.client
                    .as_ref()
                    .ok_or(ExecutionError::Secret)?
                    .add_secret_version()
                    .set_parent(secret)
                    .set_payload(payload)
                    .with_retry_policy(google_cloud_gax::retry_policy::NeverRetry)
                    .send()
                    .await
                    .map_err(|_| ExecutionError::Secret)
            })
            .await
            .map_err(|_| ExecutionError::Deadline)?
        })?;
        // The answer must be a concrete version of the secret that was written.
        validate_pin(&format!("{secret}/versions/latest"), &created.name)?;
        // Reads of this secret made before the write are stale now.
        let prefix = format!("{secret}/versions/");
        self.cache
            .retain(|resource, _| !resource.starts_with(&prefix));
        self.cache.insert(
            created.name.clone(),
            SecretValue {
                version: created.name.clone(),
                value: value.to_owned(),
            },
        );
        Ok(created.name)
    }
}

fn canonical_secret(resource: &str) -> Result<&str, ExecutionError> {
    let secret = resource
        .rsplit_once("/versions/")
        .map_or(resource, |(secret, _)| secret);
    let parts = secret.split('/').collect::<Vec<_>>();
    if parts.len() != 4
        || parts[0] != "projects"
        || parts[2] != "secrets"
        || parts.iter().any(|part| part.is_empty())
    {
        return Err(ExecutionError::Secret);
    }
    Ok(secret)
}

fn left(timeout: Duration, start: Instant) -> Result<Duration, ExecutionError> {
    timeout
        .checked_sub(start.elapsed())
        .filter(|d| !d.is_zero())
        .ok_or(ExecutionError::Secret)
}

impl SecretManager {
    fn check_rotation_permission(
        &mut self,
        secret: &str,
        timeout: Duration,
    ) -> Result<(), ExecutionError> {
        if timeout.is_zero() {
            return Err(ExecutionError::Secret);
        }
        let runtime = self.runtime.get().map_err(|_| ExecutionError::Secret)?;
        runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                if self.client.is_none() {
                    self.client = Some(
                        SecretManagerService::builder()
                            .build()
                            .await
                            .map_err(|_| ExecutionError::Secret)?,
                    );
                }
                let response = self
                    .client
                    .as_ref()
                    .ok_or(ExecutionError::Secret)?
                    .test_iam_permissions()
                    .set_resource(secret)
                    .set_permissions(["secretmanager.versions.add"])
                    .with_retry_policy(google_cloud_gax::retry_policy::NeverRetry)
                    .send()
                    .await
                    .map_err(|_| ExecutionError::Secret)?;
                if response
                    .permissions
                    .iter()
                    .any(|p| p == "secretmanager.versions.add")
                {
                    Ok(())
                } else {
                    Err(ExecutionError::Secret)
                }
            })
            .await
            .map_err(|_| ExecutionError::Secret)?
        })
    }
}

fn decode(
    resource: &str,
    response: AccessSecretVersionResponse,
) -> Result<SecretValue, ExecutionError> {
    validate_pin(resource, &response.name)?;
    let payload = response.payload.ok_or(ExecutionError::Secret)?;
    if payload.data.is_empty() || payload.data.len() > 65_536 {
        return Err(ExecutionError::Secret);
    }
    let checksum = payload.data_crc32c.ok_or(ExecutionError::Secret)?;
    if checksum != i64::from(crc32c::crc32c(&payload.data)) {
        return Err(ExecutionError::Secret);
    }
    let value = String::from_utf8(payload.data.to_vec()).map_err(|_| ExecutionError::Secret)?;
    Ok(SecretValue {
        version: response.name,
        value,
    })
}

#[cfg(test)]
#[path = "../tests/unit/secret_manager/tests.rs"]
mod tests;
