//! Baseline consumer of the exact contract offered to object adapters.
#[path = "support/object_publication.rs"]
mod contract;

use runnel_core::{
    commit::{CasResult, CommitControlPort, CommitError, ObjectRef, VersionedObject},
    destinations::{self, DestinationRegistration, ObjectDestinationContract},
    execution::{ExecutionError, ObjectPort},
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Default)]
struct Objects {
    objects: BTreeMap<String, VersionedObject>,
    next_generation: u64,
}
#[derive(Clone, Default)]
struct Memory(Arc<Mutex<Objects>>);
impl CommitControlPort for Memory {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.0.lock().unwrap().objects.get(path).cloned())
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        match self.compare_and_swap(path, None, bytes, timeout)? {
            CasResult::Written { generation } => Ok(generation),
            CasResult::Conflict => Err(CommitError::ConcurrentModification),
        }
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        let mut state = self.0.lock().unwrap();
        if state.objects.get(path).map(|object| object.generation) != expected {
            return Ok(CasResult::Conflict);
        }
        state.next_generation += 1;
        let generation = state.next_generation;
        state
            .objects
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(CasResult::Written { generation })
    }
    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.read_output(object, 1024 * 1024, timeout).map(|_| ())
    }
    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        _: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        let state = self.0.lock().unwrap();
        let stored = state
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
impl ObjectPort for Memory {
    fn put(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        self.create_immutable(path, bytes, timeout)
            .map_err(|_| ExecutionError::Sink)
    }
}
fn register() {
    destinations::register(DestinationRegistration {
        destination_type: "contract-memory",
        contract: Arc::new(ObjectDestinationContract::new("contract-memory")),
        flags: Default::default(),
        terminal_records: None,
    })
    .unwrap();
}

#[test]
fn neutral_objects_publish_real_formats_and_persist_two_runs_without_duplicate_replay() {
    register();
    contract::assert_publication_contract(
        |_| Memory::default(),
        "contract-memory",
        "memory://fixture",
    );
}

#[test]
fn neutral_objects_reconcile_lost_publication_and_preserve_state_on_fencing_or_cancellation() {
    register();
    contract::assert_publication_failures(
        |_| Memory::default(),
        "contract-memory",
        "memory://fixture",
    );
}

#[test]
fn neutral_control_preconditions_reject_create_only_and_stale_generation_writes() {
    contract::assert_control_preconditions(Memory::default());
}
