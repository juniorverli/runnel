use super::*;
use crate::commit::store_contract::MemoryObjectStore;
use crate::digest::sha256_hex;
use crate::execution::ObjectPort;

const T: Duration = Duration::from_secs(5);
const PIPELINE: &str = "p";

fn identity(schema: &str) -> OutputIdentity {
    OutputIdentity {
        schema: sha256_hex(schema),
        format: sha256_hex("parquet"),
    }
}

fn stored(store: &mut MemoryObjectStore, path: &str, bytes: &[u8]) -> ObjectRef {
    let generation = store.put(path, bytes.to_vec(), T).unwrap();
    ObjectRef {
        path: path.to_owned(),
        generation,
        sha256: sha256_hex(bytes),
        bytes: bytes.len() as u64,
        records: 1,
    }
}

/// A part the migration moved: the old part is gone, the new one is stored, the record is written.
fn moved(store: &mut MemoryObjectStore) -> (ObjectRef, ObjectRef) {
    let old = stored(store, "out/items/part-1.parquet", b"one");
    let new = stored(store, "out/items/contract-3-part-1.parquet", b"v3:one");
    let (before, after) = (identity("before"), identity("after"));
    write_moved_part(
        store,
        &MovedPart::new_record(PIPELINE, 3, "items", &old, &new, (&before, &after)),
        T,
    )
    .unwrap();
    assert!(
        store
            .delete_object_generation(&old.path, old.generation, T)
            .unwrap()
    );
    (old, new)
}

#[test]
fn a_moved_part_is_found_by_the_path_it_had() {
    let mut store = MemoryObjectStore::default();
    let (old, new) = moved(&mut store);
    let record = read_moved_part(&mut store, PIPELINE, 3, &old.path, T)
        .unwrap()
        .expect("the record is written");
    assert_eq!((record.old, record.new), (old.clone(), new));
    assert_eq!(record.stream, "items");
    assert_ne!(record.old_identity, record.new_identity);
    // Another step, or another path, holds none.
    assert!(
        read_moved_part(&mut store, PIPELINE, 4, &old.path, T)
            .unwrap()
            .is_none()
    );
    assert!(
        read_moved_part(&mut store, PIPELINE, 3, "out/items/part-2.parquet", T)
            .unwrap()
            .is_none()
    );
}

#[test]
fn writing_a_record_again_keeps_it_and_a_changed_one_replaces_it() {
    let mut store = MemoryObjectStore::default();
    let (old, new) = moved(&mut store);
    let (before, after) = (identity("before"), identity("after"));
    let same = MovedPart::new_record(PIPELINE, 3, "items", &old, &new, (&before, &after));
    write_moved_part(&mut store, &same, T).unwrap();
    assert_eq!(
        read_moved_part(&mut store, PIPELINE, 3, &old.path, T).unwrap(),
        Some(same)
    );
    // The new part was written again by a later attempt, under another generation.
    let again = ObjectRef {
        generation: new.generation + 10,
        ..new
    };
    let changed = MovedPart::new_record(PIPELINE, 3, "items", &old, &again, (&before, &after));
    write_moved_part(&mut store, &changed, T).unwrap();
    assert_eq!(
        read_moved_part(&mut store, PIPELINE, 3, &old.path, T).unwrap(),
        Some(changed)
    );
}

#[test]
fn a_part_that_is_gone_is_verified_through_the_part_that_took_its_place() {
    let mut store = MemoryObjectStore::default();
    let (old, new) = moved(&mut store);
    assert_eq!(
        store.verify_output(&old, T),
        Err(CommitError::InvalidPreparedOutput)
    );
    assert_eq!(
        verify_recorded_output(&mut store, PIPELINE, &old, T),
        Ok(())
    );
    assert_eq!(
        verify_recorded_outputs(&mut store, PIPELINE, &[old.clone(), new.clone()], T),
        Ok(())
    );
    assert_eq!(current_part(&mut store, PIPELINE, &old, T).unwrap(), new);
    // A part nothing moved is itself.
    assert_eq!(current_part(&mut store, PIPELINE, &new, T).unwrap(), new);
}

#[test]
fn a_part_that_is_gone_and_was_never_moved_is_lost() {
    let mut store = MemoryObjectStore::default();
    let lost = stored(&mut store, "out/items/part-9.parquet", b"nine");
    assert!(
        store
            .delete_object_generation(&lost.path, lost.generation, T)
            .unwrap()
    );
    assert_eq!(
        verify_recorded_output(&mut store, PIPELINE, &lost, T),
        Err(CommitError::InvalidPreparedOutput)
    );
    assert_eq!(
        verify_recorded_outputs(&mut store, PIPELINE, &[lost], T),
        Err(CommitError::InvalidPreparedOutput)
    );
}

#[test]
fn a_record_that_names_another_generation_of_the_part_is_not_followed() {
    let mut store = MemoryObjectStore::default();
    let (old, new) = moved(&mut store);
    // The record is of the part as it was; a reference to another generation is not that part.
    let other = ObjectRef {
        generation: old.generation + 1,
        ..old
    };
    assert_eq!(
        current_part(&mut store, PIPELINE, &other, T).unwrap(),
        other
    );
    assert_eq!(
        verify_recorded_output(&mut store, PIPELINE, &other, T),
        Err(CommitError::InvalidPreparedOutput)
    );
    store.verify_output(&new, T).unwrap();
}

#[test]
fn a_moved_part_survives_a_new_part_that_is_gone_too() {
    let mut store = MemoryObjectStore::default();
    let (old, new) = moved(&mut store);
    assert!(
        store
            .delete_object_generation(&new.path, new.generation, T)
            .unwrap()
    );
    // Both are gone: the part is lost, and the answer says so.
    assert_eq!(
        verify_recorded_output(&mut store, PIPELINE, &old, T),
        Err(CommitError::InvalidPreparedOutput)
    );
}

/// A store whose first verification of an output fails, once, as a store with a transient fault.
struct FailsOnce {
    inner: MemoryObjectStore,
    armed: bool,
}

impl CommitControlPort for FailsOnce {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<crate::commit::VersionedObject>, CommitError> {
        self.inner.read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.inner.create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<crate::commit::CasResult, CommitError> {
        self.inner.compare_and_swap(path, expected, bytes, timeout)
    }

    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        if std::mem::take(&mut self.armed) {
            return Err(CommitError::InvalidPreparedOutput);
        }
        self.inner.verify_output(object, timeout)
    }
}

#[test]
fn a_verification_that_failed_once_on_a_part_nothing_moved_is_not_asked_again() {
    for batch in [false, true] {
        let mut inner = MemoryObjectStore::default();
        let part = stored(&mut inner, "out/items/part-5.parquet", b"five");
        let mut store = FailsOnce { inner, armed: true };
        let verdict = if batch {
            verify_recorded_outputs(&mut store, PIPELINE, std::slice::from_ref(&part), T)
        } else {
            verify_recorded_output(&mut store, PIPELINE, &part, T)
        };
        assert_eq!(verdict, Err(CommitError::InvalidPreparedOutput));
        // The part is stored: the next verification passes, but this one's verdict was the fault's.
        assert_eq!(store.verify_output(&part, T), Ok(()));
    }
}
