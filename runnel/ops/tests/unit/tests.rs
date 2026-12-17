//! Fixtures shared by the operator command unit tests.
use std::{collections::HashMap, sync::Mutex, time::Duration};

use chrono::{DateTime, Utc};
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, ListedObject, VersionedObject,
};

/// An in-memory control store with the pointer semantics of the commit port.
#[derive(Default)]
pub(crate) struct Store {
    objects: Mutex<Objects>,
}

#[derive(Default)]
struct Objects {
    objects: HashMap<String, VersionedObject>,
    next_generation: u64,
    /// When each object was last written, from `clock`.
    written_at: HashMap<String, DateTime<Utc>>,
    clock: Option<DateTime<Utc>>,
    deleted: Vec<String>,
    /// Report the store as one that cannot collect, so the archive writer deletes nothing.
    collection_paused: bool,
}

impl Store {
    /// Stamp every object written from now on with `clock`.
    pub(crate) fn set_clock(&self, clock: DateTime<Utc>) {
        self.objects.lock().unwrap().clock = Some(clock);
    }

    /// The paths under `prefix`, sorted.
    pub(crate) fn paths(&self, prefix: &str) -> Vec<String> {
        let mut paths: Vec<_> = self
            .objects
            .lock()
            .unwrap()
            .objects
            .keys()
            .filter(|path| path.starts_with(prefix))
            .cloned()
            .collect();
        paths.sort();
        paths
    }

    /// While paused, the store reports that it cannot collect objects. The automatic collection of
    /// superseded run index objects then skips itself: it runs once any test of this process has
    /// claimed a lease (the longest lease is a process-wide value), and a fixture that counts
    /// deletions must not depend on which tests ran beside it.
    pub(crate) fn pause_collection(&self, paused: bool) {
        self.objects.lock().unwrap().collection_paused = paused;
    }

    pub(crate) fn deleted(&self) -> Vec<String> {
        self.objects.lock().unwrap().deleted.clone()
    }
}

impl CommitControlPort for Store {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.objects.lock().unwrap().objects.get(path).cloned())
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, CommitError> {
        let mut store = self.objects.lock().unwrap();
        if store.objects.contains_key(path) {
            return Err(CommitError::StoreFailure);
        }
        store.next_generation += 1;
        let generation = store.next_generation;
        store
            .objects
            .insert(path.into(), VersionedObject { bytes, generation });
        if let Some(clock) = store.clock {
            store.written_at.insert(path.into(), clock);
        }
        Ok(generation)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        let mut store = self.objects.lock().unwrap();
        let actual = store.objects.get(path).map(|object| object.generation);
        if actual != expected_generation {
            return Ok(CasResult::Conflict);
        }
        store.next_generation += 1;
        let generation = store.next_generation;
        store
            .objects
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(CasResult::Written { generation })
    }

    fn collects_objects(&self) -> bool {
        !self.objects.lock().unwrap().collection_paused
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        _: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        let store = self.objects.lock().unwrap();
        let listed: Vec<_> = store
            .objects
            .iter()
            .filter(|(path, _)| path.starts_with(prefix))
            .map(|(path, object)| ListedObject {
                path: path.clone(),
                generation: object.generation,
                updated_at: store.written_at.get(path).copied().unwrap_or_default(),
                bytes: object.bytes.len() as u64,
            })
            .collect();
        if listed.len() > max_objects {
            return Err(CommitError::StagingLimitExceeded);
        }
        Ok(listed)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        _: Duration,
    ) -> Result<bool, CommitError> {
        let mut store = self.objects.lock().unwrap();
        if store
            .objects
            .get(path)
            .is_some_and(|object| object.generation == generation)
        {
            store.objects.remove(path);
            store.written_at.remove(path);
            store.deleted.push(path.to_owned());
            return Ok(true);
        }
        Ok(false)
    }
}
