//! The behavior the commit protocol needs from a store, as a suite any store can be held to.
//!
//! The protocol relies on four properties of the store beneath it: a create-only write and a
//! compare-and-swap that exactly one of any number of racing writers wins, generations that never
//! name two incarnations, a write that is visible whole and at once to every handle, and an exact
//! read of one generation. [`run`] checks every one of them against a store the caller opens;
//! a store passes when each case passes. [`MemoryObjectStore`] is the reference implementation.
//!
//! The suite panics on the first violated expectation, naming the case.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use chrono::{DateTime, Utc};

use super::{
    CasResult, CommitControlPort, CommitError, ListedObject, MAX_POINTER_BYTES, ObjectRef,
    StagedListing, VersionedObject,
};
use crate::execution::{ExecutionError, ObjectPort};

const TIMEOUT: Duration = Duration::from_secs(10);

/// A store under test: the two ports, plus the listing and exact delete that staging cleanup uses,
/// and a second handle on the same storage.
pub trait ContractStore: CommitControlPort + ObjectPort + Sized {
    /// Every object whose name starts with `prefix`, with its generation.
    ///
    /// # Errors
    /// The store's failure.
    fn list(&mut self, prefix: &str) -> Result<Vec<StagedListing>, CommitError>;

    /// Delete exactly this generation of `path`; `false` when it is no longer the object.
    ///
    /// # Errors
    /// The store's failure.
    fn delete_generation(&mut self, path: &str, generation: u64) -> Result<bool, CommitError>;

    /// Another handle on the same storage, as another process or run would hold.
    fn second_handle(&self) -> Self;
}

/// One named case of the suite.
pub type Case<S> = (&'static str, fn(S));

/// The cases of the suite, by name.
pub fn cases<S: ContractStore>() -> Vec<Case<S>> {
    vec![
        ("create-only", create_only),
        ("compare-and-swap win and lose", compare_and_swap),
        (
            "a stale generation never matches a later incarnation",
            stale_generation,
        ),
        (
            "a write is visible to every handle, a conflict changes nothing",
            visibility,
        ),
        ("put of identical bytes is idempotent", idempotent_put),
        (
            "delete and re-create never reuse a generation",
            delete_and_recreate,
        ),
        ("listing reports names with generations", listing),
        ("exact read of one generation", exact_read),
        ("control reads are bounded, outputs are not", size_bounds),
    ]
}

/// Run every case against a fresh store from `open`.
///
/// # Panics
/// On the first violated expectation.
pub fn run<S: ContractStore>(mut open: impl FnMut() -> S) {
    for (name, case) in cases::<S>() {
        eprintln!("store contract: {name}");
        case(open());
    }
}

fn invalid<T>() -> Result<T, CommitError> {
    Err(CommitError::InvalidPreparedOutput)
}

fn reference(path: &str, generation: u64, bytes: &[u8]) -> ObjectRef {
    ObjectRef {
        path: path.to_owned(),
        generation,
        sha256: crate::digest::sha256_hex(bytes),
        bytes: bytes.len() as u64,
        records: 1,
    }
}

fn written(result: Result<CasResult, CommitError>) -> u64 {
    match result.expect("the store answers") {
        CasResult::Written { generation } => generation,
        CasResult::Conflict => panic!("the write lost a race it should have won"),
    }
}

fn create_only<S: ContractStore>(mut store: S) {
    assert_eq!(
        store.read("a/b", TIMEOUT),
        Ok(None),
        "an absent object reads as None"
    );
    let first = store
        .create_immutable("a/b", b"one".to_vec(), TIMEOUT)
        .unwrap();
    assert_ne!(first, 0, "generations are nonzero");
    assert_eq!(
        store.read("a/b", TIMEOUT).unwrap(),
        Some(VersionedObject {
            bytes: b"one".to_vec(),
            generation: first
        })
    );
    assert_eq!(
        store.create_immutable("a/b", b"two".to_vec(), TIMEOUT),
        Err(CommitError::StoreFailure),
        "create-only refuses an existing object"
    );
    assert_eq!(store.read("a/b", TIMEOUT).unwrap().unwrap().bytes, b"one");
    assert_eq!(
        store.compare_and_swap("a/b", None, b"two".to_vec(), TIMEOUT),
        Ok(CasResult::Conflict),
        "None expects absence"
    );
    let created = written(store.compare_and_swap("a/c", None, b"c".to_vec(), TIMEOUT));
    assert_eq!(
        store.read("a/c", TIMEOUT).unwrap().unwrap().generation,
        created
    );
}

fn compare_and_swap<S: ContractStore>(mut store: S) {
    let first = store.create_immutable("p", b"0".to_vec(), TIMEOUT).unwrap();
    assert_eq!(
        store.compare_and_swap("p", Some(first + 1000), b"x".to_vec(), TIMEOUT),
        Ok(CasResult::Conflict)
    );
    assert_eq!(
        store.compare_and_swap("missing", Some(first), b"x".to_vec(), TIMEOUT),
        Ok(CasResult::Conflict),
        "a generation never matches an absent object"
    );
    let second = written(store.compare_and_swap("p", Some(first), b"1".to_vec(), TIMEOUT));
    assert_ne!(second, first);
    assert_eq!(store.read("p", TIMEOUT).unwrap().unwrap().bytes, b"1");
    // Two writers that read the same generation: the first wins, the second loses.
    let mut other = store.second_handle();
    let winner = written(store.compare_and_swap("p", Some(second), b"2".to_vec(), TIMEOUT));
    assert_eq!(
        other.compare_and_swap("p", Some(second), b"3".to_vec(), TIMEOUT),
        Ok(CasResult::Conflict)
    );
    assert_eq!(
        other.read("p", TIMEOUT).unwrap(),
        Some(VersionedObject {
            bytes: b"2".to_vec(),
            generation: winner
        })
    );
}

fn stale_generation<S: ContractStore>(mut store: S) {
    let first = store
        .create_immutable("p", b"same".to_vec(), TIMEOUT)
        .unwrap();
    let second = written(store.compare_and_swap("p", Some(first), b"same".to_vec(), TIMEOUT));
    assert_ne!(first, second, "identical bytes are still a new incarnation");
    assert_eq!(
        store.compare_and_swap("p", Some(first), b"late".to_vec(), TIMEOUT),
        Ok(CasResult::Conflict),
        "the first incarnation's generation no longer matches"
    );
    assert_eq!(store.read("p", TIMEOUT).unwrap().unwrap().bytes, b"same");
}

fn visibility<S: ContractStore>(mut store: S) {
    let mut other = store.second_handle();
    let first = store.create_immutable("p", b"a".to_vec(), TIMEOUT).unwrap();
    assert_eq!(
        other.read("p", TIMEOUT).unwrap(),
        Some(VersionedObject {
            bytes: b"a".to_vec(),
            generation: first
        }),
        "a handle sees the write another handle completed"
    );
    let second = written(other.compare_and_swap("p", Some(first), b"b".to_vec(), TIMEOUT));
    assert_eq!(
        store.read("p", TIMEOUT).unwrap(),
        Some(VersionedObject {
            bytes: b"b".to_vec(),
            generation: second
        })
    );
    assert_eq!(
        store.compare_and_swap("p", Some(first), b"c".to_vec(), TIMEOUT),
        Ok(CasResult::Conflict)
    );
    assert_eq!(
        store.read("p", TIMEOUT).unwrap(),
        Some(VersionedObject {
            bytes: b"b".to_vec(),
            generation: second
        }),
        "a conflict leaves the object as the winner wrote it"
    );
}

fn idempotent_put<S: ContractStore>(mut store: S) {
    let first = store
        .put("staging/part-0", b"rows".to_vec(), TIMEOUT)
        .unwrap();
    assert_ne!(first, 0);
    assert_eq!(
        store.put("staging/part-0", b"rows".to_vec(), TIMEOUT),
        Ok(first),
        "a retried put of the same bytes returns the generation that exists"
    );
    assert_eq!(
        store.put("staging/part-0", b"other".to_vec(), TIMEOUT),
        Err(ExecutionError::Sink),
        "different bytes never replace a created object"
    );
    assert_eq!(
        store
            .read("staging/part-0", TIMEOUT)
            .unwrap()
            .unwrap()
            .bytes,
        b"rows"
    );
}

fn delete_and_recreate<S: ContractStore>(mut store: S) {
    let first = store.put("o", b"x".to_vec(), TIMEOUT).unwrap();
    assert_eq!(store.delete_generation("o", first + 1000), Ok(false));
    assert_eq!(store.delete_generation("o", first), Ok(true));
    assert_eq!(
        store.delete_generation("o", first),
        Ok(false),
        "a second delete finds nothing"
    );
    assert_eq!(store.read("o", TIMEOUT), Ok(None));
    let second = store.put("o", b"x".to_vec(), TIMEOUT).unwrap();
    assert_ne!(second, first, "a re-created object is a new incarnation");
    assert_eq!(
        store.delete_generation("o", first),
        Ok(false),
        "a delete of the old incarnation keeps the new one"
    );
    assert_eq!(
        store.read("o", TIMEOUT).unwrap().unwrap().generation,
        second
    );
}

fn listing<S: ContractStore>(mut store: S) {
    assert_eq!(store.list("staging/"), Ok(Vec::new()));
    let a = store.put("staging/c1/a", b"a".to_vec(), TIMEOUT).unwrap();
    let b = store.put("staging/c1/b", b"b".to_vec(), TIMEOUT).unwrap();
    store.put("staging/c2/a", b"c".to_vec(), TIMEOUT).unwrap();
    store.put("other", b"d".to_vec(), TIMEOUT).unwrap();
    let mut listed = store.list("staging/c1/").unwrap();
    listed.sort_by(|x, y| x.path.cmp(&y.path));
    assert_eq!(
        listed
            .iter()
            .map(|o| (o.path.as_str(), o.generation))
            .collect::<Vec<_>>(),
        vec![("staging/c1/a", a), ("staging/c1/b", b)]
    );
    assert_eq!(store.list("staging/").unwrap().len(), 3);
    assert_eq!(store.list("").unwrap().len(), 4);
    let replaced =
        written(store.compare_and_swap("staging/c1/a", Some(a), b"a2".to_vec(), TIMEOUT));
    let listed = store.list("staging/c1/a").unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(
        listed[0].generation, replaced,
        "a listing reports the current incarnation"
    );
    assert!(store.delete_generation("staging/c1/b", b).unwrap());
    assert_eq!(store.list("staging/c1/").unwrap().len(), 1);
}

fn exact_read<S: ContractStore>(mut store: S) {
    let bytes = b"committed rows".to_vec();
    let generation = store.put("out/part-0", bytes.clone(), TIMEOUT).unwrap();
    let exact = reference("out/part-0", generation, &bytes);
    assert_eq!(store.verify_output(&exact, TIMEOUT), Ok(()));
    assert_eq!(
        store.read_output(&exact, 1 << 20, TIMEOUT),
        Ok(bytes.clone())
    );
    let wrong_generation = ObjectRef {
        generation: generation + 1000,
        ..exact.clone()
    };
    assert_eq!(store.verify_output(&wrong_generation, TIMEOUT), invalid());
    assert_eq!(
        store.read_output(&wrong_generation, 1 << 20, TIMEOUT),
        invalid()
    );
    let wrong_digest = ObjectRef {
        sha256: "0".repeat(64),
        ..exact.clone()
    };
    assert_eq!(store.verify_output(&wrong_digest, TIMEOUT), invalid());
    assert_eq!(
        store.read_output(&wrong_digest, 1 << 20, TIMEOUT),
        invalid()
    );
    let wrong_size = ObjectRef {
        bytes: exact.bytes + 1,
        ..exact.clone()
    };
    assert_eq!(store.verify_output(&wrong_size, TIMEOUT), invalid());
    assert_eq!(store.read_output(&wrong_size, 1 << 20, TIMEOUT), invalid());
    assert_eq!(
        store.read_output(&exact, exact.bytes as usize - 1, TIMEOUT),
        invalid(),
        "an object over the caller's limit is refused before it is returned"
    );
    let absent = reference("out/none", 1, b"x");
    assert_eq!(store.verify_output(&absent, TIMEOUT), invalid());
    // The object the reference names is gone once the name holds another incarnation.
    assert_eq!(store.delete_generation("out/part-0", generation), Ok(true));
    store.put("out/part-0", bytes, TIMEOUT).unwrap();
    assert_eq!(
        store.verify_output(&exact, TIMEOUT),
        invalid(),
        "a reference to a deleted incarnation fails even when the new one has the same bytes"
    );
}

fn size_bounds<S: ContractStore>(mut store: S) {
    let large = vec![7u8; MAX_POINTER_BYTES + 1];
    assert_eq!(
        store.compare_and_swap("pointer", None, large.clone(), TIMEOUT),
        Err(CommitError::StoreFailure),
        "a control write over the pointer bound is refused"
    );
    let generation = store.put("out/large", large.clone(), TIMEOUT).unwrap();
    assert_eq!(
        store.read("out/large", TIMEOUT),
        Err(CommitError::PointerTooLarge),
        "a control read stops at the pointer bound"
    );
    let exact = reference("out/large", generation, &large);
    assert_eq!(store.read_output(&exact, large.len(), TIMEOUT), Ok(large));
}

#[derive(Default)]
struct MemoryState {
    objects: BTreeMap<String, (VersionedObject, DateTime<Utc>)>,
    last_generation: u64,
}

/// The reference store: every handle shares one map behind a mutex, so each write is whole and
/// at once, and a generation is handed out once.
#[derive(Clone, Default)]
pub struct MemoryObjectStore(Arc<Mutex<MemoryState>>);

impl MemoryObjectStore {
    fn state(&self) -> std::sync::MutexGuard<'_, MemoryState> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(
        &self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
    ) -> Result<u64, Option<VersionedObject>> {
        let mut state = self.state();
        let current = state.objects.get(path).map(|(object, _)| object.clone());
        if current.as_ref().map(|object| object.generation) != expected {
            return Err(current);
        }
        state.last_generation += 1;
        let generation = state.last_generation;
        state.objects.insert(
            path.to_owned(),
            (VersionedObject { bytes, generation }, Utc::now()),
        );
        Ok(generation)
    }

    fn exact(&self, object: &ObjectRef, max_bytes: usize) -> Result<Vec<u8>, CommitError> {
        let invalid = CommitError::InvalidPreparedOutput;
        if max_bytes == 0 || object.bytes > max_bytes as u64 {
            return Err(invalid);
        }
        let state = self.state();
        let (stored, _) = state.objects.get(&object.path).ok_or(invalid)?;
        if stored.generation != object.generation
            || stored.bytes.len() as u64 != object.bytes
            || crate::digest::sha256_hex(&stored.bytes) != object.sha256
        {
            return Err(invalid);
        }
        Ok(stored.bytes.clone())
    }
}

impl CommitControlPort for MemoryObjectStore {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        match self.state().objects.get(path) {
            Some((object, _)) if object.bytes.len() > MAX_POINTER_BYTES => {
                Err(CommitError::PointerTooLarge)
            }
            Some((object, _)) => Ok(Some(object.clone())),
            None => Ok(None),
        }
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, CommitError> {
        self.write(path, None, bytes)
            .map_err(|_| CommitError::StoreFailure)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        if bytes.len() > MAX_POINTER_BYTES {
            return Err(CommitError::StoreFailure);
        }
        Ok(match self.write(path, expected_generation, bytes) {
            Ok(generation) => CasResult::Written { generation },
            Err(_) => CasResult::Conflict,
        })
    }

    fn collects_objects(&self) -> bool {
        true
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        _: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        let listed: Vec<_> = self
            .state()
            .objects
            .iter()
            .filter(|(path, _)| path.starts_with(prefix))
            .map(|(path, (object, updated_at))| ListedObject {
                path: path.clone(),
                generation: object.generation,
                updated_at: *updated_at,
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
        ContractStore::delete_generation(self, path, generation)
    }

    fn verify_output(&mut self, object: &ObjectRef, _: Duration) -> Result<(), CommitError> {
        self.exact(
            object,
            usize::try_from(object.bytes).unwrap_or(usize::MAX).max(1),
        )
        .map(|_| ())
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        _: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.exact(object, max_bytes)
    }
}

impl ObjectPort for MemoryObjectStore {
    fn put(&mut self, path: &str, data: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        match self.write(path, None, data.clone()) {
            Ok(generation) => Ok(generation),
            Err(Some(existing)) if existing.bytes == data => Ok(existing.generation),
            Err(_) => Err(ExecutionError::Sink),
        }
    }
}

impl ContractStore for MemoryObjectStore {
    fn list(&mut self, prefix: &str) -> Result<Vec<StagedListing>, CommitError> {
        Ok(self
            .state()
            .objects
            .iter()
            .filter(|(path, _)| path.starts_with(prefix))
            .map(|(path, (object, updated_at))| StagedListing {
                path: path.clone(),
                generation: object.generation,
                updated_at: *updated_at,
                bytes: object.bytes.len() as u64,
            })
            .collect())
    }

    fn delete_generation(&mut self, path: &str, generation: u64) -> Result<bool, CommitError> {
        let mut state = self.state();
        if state
            .objects
            .get(path)
            .is_some_and(|(object, _)| object.generation == generation)
        {
            state.objects.remove(path);
            return Ok(true);
        }
        Ok(false)
    }

    fn second_handle(&self) -> Self {
        self.clone()
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commit/store_contract/tests.rs"]
mod tests;
