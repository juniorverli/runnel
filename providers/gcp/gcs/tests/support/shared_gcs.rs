//! A `GcsObjectStore` behind a shared handle: the data port, the control port and the published
//! object port of one store, forwarded in full as the runtime uses them (including listing and
//! exact-generation deletion of control objects), so that a clone is another handle on the same
//! objects. Generic over the storage client; the emulator tests use it with the real SDK client.
#![allow(dead_code)]
use runnel_core::{
    commit::{
        CasResult, CommitControlPort, CommitError, ListedObject, ObjectRef, StagedListing,
        VersionedObject,
    },
    execution::{ExecutionError, ObjectPort},
};
use runnel_gcs::{GcsObjectStore, flat_parts::PublishedObjectPort};
use runnel_gcs_client::StorageClient;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

pub struct SharedGcs<C: StorageClient>(pub Arc<Mutex<GcsObjectStore<C>>>);

impl<C: StorageClient> SharedGcs<C> {
    pub fn new(store: GcsObjectStore<C>) -> Self {
        Self(Arc::new(Mutex::new(store)))
    }
}

impl<C: StorageClient> Clone for SharedGcs<C> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<C: StorageClient> ObjectPort for SharedGcs<C> {
    fn put(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        self.0.lock().unwrap().put(path, bytes, timeout)
    }
}

impl<C: StorageClient> CommitControlPort for SharedGcs<C> {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.0.lock().unwrap().read(path, timeout)
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.0
            .lock()
            .unwrap()
            .create_immutable(path, bytes, timeout)
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.0
            .lock()
            .unwrap()
            .compare_and_swap(path, expected, bytes, timeout)
    }
    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.0.lock().unwrap().verify_output(object, timeout)
    }
    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.0
            .lock()
            .unwrap()
            .read_output(object, max_bytes, timeout)
    }
    fn output_verification_batch_size(&self) -> usize {
        self.0.lock().unwrap().output_verification_batch_size()
    }
    fn verify_outputs(
        &mut self,
        objects: &[ObjectRef],
        timeout: Duration,
    ) -> Result<(), CommitError> {
        self.0.lock().unwrap().verify_outputs(objects, timeout)
    }
    fn collects_objects(&self) -> bool {
        self.0.lock().unwrap().collects_objects()
    }
    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        self.0
            .lock()
            .unwrap()
            .list_objects(prefix, max_objects, timeout)
    }
    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.0
            .lock()
            .unwrap()
            .delete_object_generation(path, generation, timeout)
    }
}

impl<C: StorageClient> PublishedObjectPort for SharedGcs<C> {
    fn copy_create_only(
        &mut self,
        source: &ObjectRef,
        name: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        self.0
            .lock()
            .unwrap()
            .copy_create_only(source, name, timeout)
    }
    fn holds_exactly(
        &mut self,
        name: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.0
            .lock()
            .unwrap()
            .holds_exactly(name, bytes, sha256, timeout)
    }
    fn list_published(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        self.0
            .lock()
            .unwrap()
            .list_published(prefix, max_objects, timeout)
    }
    fn delete_published(
        &mut self,
        name: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.0
            .lock()
            .unwrap()
            .delete_published(name, generation, timeout)
    }
    fn read_published(
        &mut self,
        name: &str,
        generation: u64,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        self.0
            .lock()
            .unwrap()
            .read_published(name, generation, max_bytes, timeout)
    }
    fn put_create_only(
        &mut self,
        name: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.0.lock().unwrap().put_create_only(name, bytes, timeout)
    }
}
