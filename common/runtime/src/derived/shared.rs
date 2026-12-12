//! One control store for the input run and the nested output runs.
//!
//! The input run holds its store by `&mut` for its whole life, and its sink must run the output
//! runs inside `finish`, on the same store. [`SharedControl`] makes that possible: every clone
//! reaches one store behind a mutex. The lock is taken for one store operation at a time, never
//! across two, so the input run and an output run never wait on each other.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use chrono::{DateTime, Utc};
use runnel_core::commit::{CasResult, CommitControlPort, CommitError, ObjectRef, VersionedObject};

/// A clonable handle on one commit control store.
pub struct SharedControl<C> {
    store: Arc<Mutex<C>>,
    /// Read once at construction: the trait returns a borrow, which a lock cannot lend.
    namespace: Option<String>,
}

impl<C: CommitControlPort> SharedControl<C> {
    pub fn new(store: C) -> Self {
        let namespace = store.object_namespace().map(str::to_owned);
        Self {
            store: Arc::new(Mutex::new(store)),
            namespace,
        }
    }
}

impl<C> Clone for SharedControl<C> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            namespace: self.namespace.clone(),
        }
    }
}

impl<C> SharedControl<C> {
    fn lock(&self) -> MutexGuard<'_, C> {
        self.store.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<C: CommitControlPort> CommitControlPort for SharedControl<C> {
    fn object_namespace(&self) -> Option<&str> {
        self.namespace.as_deref()
    }

    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.lock().read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.lock().create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.lock()
            .compare_and_swap(path, expected_generation, bytes, timeout)
    }

    fn supervise_lease(
        &mut self,
        now: DateTime<Utc>,
        timeout: Duration,
    ) -> Result<Duration, CommitError> {
        self.lock().supervise_lease(now, timeout)
    }

    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.lock().verify_output(object, timeout)
    }

    fn output_verification_batch_size(&self) -> usize {
        self.lock().output_verification_batch_size()
    }

    fn verify_outputs(
        &mut self,
        objects: &[ObjectRef],
        timeout: Duration,
    ) -> Result<(), CommitError> {
        self.lock().verify_outputs(objects, timeout)
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.lock().read_output(object, max_bytes, timeout)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/derived/shared/tests.rs"]
mod tests;
