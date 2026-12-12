//! The commit control store of a destination, opened for the operator commands.
//!
//! A run writes its commit pointer, its lease and its run history to one control store, and where
//! that store lives depends on the destination type: an object store prefix, a local directory, a
//! database file, or tables of the destination's own database. `status`, `state` and `history` must
//! reach the same store the run wrote. The destination contract opens it
//! ([`super::DestinationContract::open_control`]), so no command keeps a list of types.
use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::commit::{
    CasResult, CommitControlPort, CommitError, ListedObject, ObjectRef, VersionedObject,
};

use super::ControlRequest;

/// What the caller will do with the store it asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlAccess {
    /// Inspect only. Opening the store creates nothing: a database without a control table opens as
    /// no store.
    ReadOnly,
    /// Write the pointer under the lease rule a run obeys (`state reset`, `history index`).
    /// Opening creates nothing: a store that does not exist yet opens as `Ok(None)`.
    ReadWrite,
    /// Write the pointer and initialize the control store if no run has made it yet (`state
    /// import`, which may seed cursors before the first run).
    CreateOrWrite,
}

/// Why a control store could not be opened.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlOpenError {
    /// This destination type registered no way to open its control store.
    Unsupported,
    /// The destination document or the control bucket is not usable. Carries the stable code.
    Invalid(&'static str),
    /// The store could not be reached or is not a control store of this destination.
    Unavailable,
}

/// An open control store and a description of where it is, for messages that must say where the
/// connection was looked for.
pub struct ControlHandle {
    store: Box<dyn CommitControlPort>,
    location: String,
}

impl ControlHandle {
    pub fn new(store: impl CommitControlPort + 'static, location: impl Into<String>) -> Self {
        Self {
            store: Box::new(store),
            location: location.into(),
        }
    }

    /// Where the control records are, with no credential: a bucket and prefix, a directory, a file
    /// or a database schema.
    pub fn location(&self) -> &str {
        &self.location
    }
}

impl CommitControlPort for ControlHandle {
    fn object_namespace(&self) -> Option<&str> {
        self.store.object_namespace()
    }

    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.store.read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.store.create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.store
            .compare_and_swap(path, expected_generation, bytes, timeout)
    }

    fn supervise_lease(
        &mut self,
        now: DateTime<Utc>,
        timeout: Duration,
    ) -> Result<Duration, CommitError> {
        self.store.supervise_lease(now, timeout)
    }

    fn lease_remaining(&self, now: DateTime<Utc>) -> Option<Duration> {
        self.store.lease_remaining(now)
    }

    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.store.verify_output(object, timeout)
    }

    fn output_verification_batch_size(&self) -> usize {
        self.store.output_verification_batch_size()
    }

    fn verify_outputs(
        &mut self,
        objects: &[ObjectRef],
        timeout: Duration,
    ) -> Result<(), CommitError> {
        self.store.verify_outputs(objects, timeout)
    }

    fn collects_objects(&self) -> bool {
        self.store.collects_objects()
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        self.store.list_objects(prefix, max_objects, timeout)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.store
            .delete_object_generation(path, generation, timeout)
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.store.read_output(object, max_bytes, timeout)
    }
}

/// Whether the registered contract of `destination_type` opens its commit control store for the
/// operator commands and `serve`. Pure offline check: touches no network, file or secret.
pub fn supports_control_store(destination_type: &str) -> bool {
    super::registered(destination_type)
        .is_some_and(|registration| registration.contract.supports_control_store())
}

/// Open the control store the run of `request.loaded` writes, through the contract registered for
/// its destination type. `Ok(None)` is a destination whose control store does not exist yet: no run
/// has initialized it, so there is no connection to inspect.
///
/// # Errors
/// [`ControlOpenError::Unsupported`] for a type that is unregistered or registered no opener.
pub fn open_control(
    request: ControlRequest<'_>,
) -> Result<Option<ControlHandle>, ControlOpenError> {
    let registration =
        super::registered(&request.loaded.destination_type).ok_or(ControlOpenError::Unsupported)?;
    registration.contract.open_control(request)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unregistered_destination_type_has_no_control_store() {
        assert!(!supports_control_store("unregistered-control-test-type"));
    }
}
