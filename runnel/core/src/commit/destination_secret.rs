//! Read-only selection of a pending destination credential version.
use super::{
    CommitControlPort, CommitError, check_pointer_object, decode_pointer, pointer_path,
    valid_segment,
};
use std::time::Duration;

/// Returns the active attempt's exact pin, or `None` only for a fresh/idle pointer.
/// A supplied namespace is checked even for an idle pointer. `None` defers that check
/// until the caller has constructed the destination's canonical namespace.
#[allow(clippy::too_many_arguments)]
pub fn pending_destination_secret_version(
    store: &mut impl CommitControlPort,
    connection_id: &str,
    destination_type: &str,
    key: &str,
    reference: &str,
    expected_namespace: Option<&str>,
    timeout: Duration,
) -> Result<Option<String>, CommitError> {
    if !valid_segment(connection_id)
        || !valid_segment(destination_type)
        || !valid_segment(key)
        || reference.len() > 512
        || !crate::secret_paths::valid_secret_reference(reference)
        || timeout.is_zero()
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let Some(object) = store.read(&pointer_path(connection_id), timeout)? else {
        return Ok(None);
    };
    check_pointer_object(&object)?;
    let pointer = decode_pointer(&object.bytes)?;
    if let Some(namespace) = expected_namespace {
        super::object_revision::validate_object_namespace_pointer(&object.bytes, namespace)?;
    }
    let Some(active) = pointer.active_run else {
        return Ok(None);
    };
    if active.manifest_inputs.destination_type != destination_type {
        return Err(CommitError::ManifestIntegrity);
    }
    let pin = active
        .resolved_secret_versions
        .get(key)
        .ok_or(CommitError::ManifestIntegrity)?;
    if pin.len() > 512 || crate::execution::validate_pin(reference, pin).is_err() {
        return Err(CommitError::ManifestIntegrity);
    }
    Ok(Some(pin.clone()))
}

/// Validate the pin on the actual active record selected by a recovery loop.
pub(crate) fn require_recovery_pins(
    active: &super::ActiveRun,
    destination_type: &str,
    pins: &[crate::execution::DestinationSecretPin],
) -> Result<(), CommitError> {
    if pins.is_empty() {
        return Ok(());
    }
    if active.manifest_inputs.destination_type != destination_type
        || pins
            .iter()
            .any(|pin| active.resolved_secret_versions.get(&pin.key) != Some(&pin.version))
    {
        return Err(CommitError::ManifestIntegrity);
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/unit/commit/destination_secret/tests.rs"]
mod tests;
