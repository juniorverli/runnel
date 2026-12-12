//! Shared object publication contract through the real GCS adapter and a host-only
//! storage port. These tests never establish native Google Cloud conformance.
#[path = "../../../../common/formats/tests/support/object_publication.rs"]
mod contract;

use runnel_core::{
    commit::{CasResult, CommitControlPort, CommitError, ObjectRef, VersionedObject},
    execution::{ExecutionError, ObjectPort},
};
use runnel_gcs::GcsObjectStore;
use runnel_gcs_client::StorageClient;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Default)]
struct Storage {
    objects: BTreeMap<String, VersionedObject>,
    generation: u64,
}
#[derive(Default)]
struct HostStorage(Storage);
impl StorageClient for HostStorage {
    fn check_write_access(&mut self, _: &str, _: Duration) -> Result<(), ExecutionError> {
        Ok(())
    }
    fn put(
        &mut self,
        _: &str,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, ExecutionError> {
        if self.0.objects.contains_key(path) {
            return Err(ExecutionError::Sink);
        }
        self.0.generation += 1;
        let generation = self.0.generation;
        self.0
            .objects
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(generation)
    }
    fn read_control(
        &mut self,
        _: &str,
        path: &str,
        _: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.0.objects.get(path).cloned())
    }
    fn compare_exchange_control(
        &mut self,
        _: &str,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        if self.0.objects.get(path).map(|v| v.generation) != expected {
            return Ok(CasResult::Conflict);
        }
        self.0.generation += 1;
        let generation = self.0.generation;
        self.0
            .objects
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(CasResult::Written { generation })
    }
    fn verify_output_control(
        &mut self,
        bucket: &str,
        object: &ObjectRef,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        self.read_output_control(bucket, object, usize::MAX, timeout)
            .map(|_| ())
    }
    fn read_output_control(
        &mut self,
        _: &str,
        object: &ObjectRef,
        max_bytes: usize,
        _: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        let stored = self
            .0
            .objects
            .get(&object.path)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        if stored.generation != object.generation
            || stored.bytes.len() > max_bytes
            || stored.bytes.len() as u64 != object.bytes
            || hex::encode(Sha256::digest(&stored.bytes)) != object.sha256
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        Ok(stored.bytes.clone())
    }
}

#[derive(Clone)]
struct HostGcs(Arc<Mutex<GcsObjectStore<HostStorage>>>);
impl Default for HostGcs {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(GcsObjectStore::new(
            "fixture-bucket".into(),
            HostStorage::default(),
        ))))
    }
}
impl ObjectPort for HostGcs {
    fn put(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        self.0.lock().unwrap().put(path, bytes, timeout)
    }
}
impl CommitControlPort for HostGcs {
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
}

#[test]
fn gcs_adapter_shared_format_and_two_commit_contract_on_host_storage() {
    runnel_gcs::register_gcs().unwrap();
    contract::assert_publication_contract(|_| HostGcs::default(), "gcs", "fixture-bucket");
}

#[test]
fn gcs_adapter_shared_fault_and_precondition_contract_on_host_storage() {
    runnel_gcs::register_gcs().unwrap();
    contract::assert_publication_failures(|_| HostGcs::default(), "gcs", "fixture-bucket");
    contract::assert_control_preconditions(HostGcs::default());
}
