//! Validated destination credential identity, separate from source configuration pins.
use super::{ExecutionError, Result, SecretPort, SecretValue, validate_pin};
use std::collections::BTreeMap;
use std::time::Duration;

/// Resolve exactly the persisted version when recovering; never retry an alias on failure.
pub fn resolve_destination_secret(
    secrets: &mut impl SecretPort,
    reference: &str,
    persisted_version: Option<&str>,
    timeout: Duration,
) -> Result<SecretValue> {
    if timeout.is_zero()
        || reference.len() > 512
        || !crate::secret_paths::valid_secret_reference(reference)
    {
        return Err(ExecutionError::Secret);
    }
    let access = persisted_version.unwrap_or(reference);
    if access.len() > 512 {
        return Err(ExecutionError::Secret);
    }
    if persisted_version.is_some() {
        validate_pin(reference, access)?;
    }
    let value = secrets
        .access(access, timeout)
        .map_err(|_| ExecutionError::Secret)?;
    if value.version.len() > 512 {
        return Err(ExecutionError::Secret);
    }
    validate_pin(reference, &value.version)?;
    validate_pin(access, &value.version)?;
    Ok(value)
}

/// A resolved secret version to persist under the run's fenced control lease.
/// The value itself is deliberately absent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DestinationSecretPin {
    pub(crate) key: String,
    pub(crate) reference: String,
    pub(crate) version: String,
}

pub(crate) fn pin_map(
    pins: &[DestinationSecretPin],
    source: &BTreeMap<String, crate::secrets::SecretRef>,
    supplied: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>> {
    let mut map = BTreeMap::new();
    for pin in pins {
        if source.contains_key(&pin.key)
            || supplied.contains_key(&pin.key)
            || map.insert(pin.key.clone(), pin.version.clone()).is_some()
        {
            return Err(ExecutionError::Collision);
        }
    }
    Ok(map)
}

impl DestinationSecretPin {
    pub fn new(key: &str, reference: &str, version: &str) -> Result<Self> {
        if !crate::commit::valid_segment(key)
            || reference.len() > 512
            || version.len() > 512
            || !crate::secret_paths::valid_secret_reference(reference)
        {
            return Err(ExecutionError::Secret);
        }
        validate_pin(reference, version)?;
        Ok(Self {
            key: key.into(),
            reference: reference.into(),
            version: version.into(),
        })
    }
}
