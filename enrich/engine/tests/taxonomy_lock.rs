//! The taxonomy version lock: create-only, the same digest passes, another digest under the same
//! version is refused.

use std::sync::Arc;

use runnel_enrich::{
    InMemoryLockStore, Label, LockError, LockOutcome, TaxonomyIdentity, TaxonomyLockStore,
    ensure_lock, label_set_digest, lock_path,
};

const AT: &str = "2026-11-20T10:00:00Z";

fn label(id: &str, description: &str) -> Label {
    Label {
        id: id.to_owned(),
        description: description.to_owned(),
        examples: Vec::new(),
    }
}

fn identity(version: u32, labels: &[Label]) -> TaxonomyIdentity {
    TaxonomyIdentity {
        name: "growth-topic".to_owned(),
        version,
        labels_digest: label_set_digest(labels),
    }
}

#[test]
fn the_path_is_per_connection_name_and_version() {
    assert_eq!(
        lock_path("example-conn", "growth-topic", 3),
        "enrich/example-conn/taxonomies/growth-topic/v3.lock.json"
    );
}

#[test]
fn the_first_use_writes_the_lock_and_the_same_digest_passes() {
    let store = InMemoryLockStore::default();
    let id = identity(3, &[label("a", "A."), label("b", "B.")]);
    assert_eq!(
        ensure_lock(&store, "example-conn", &id, AT).unwrap(),
        LockOutcome::Created
    );
    let path = lock_path("example-conn", "growth-topic", 3);
    let written: serde_json::Value = serde_json::from_str(&store.contents(&path).unwrap()).unwrap();
    assert_eq!(written["name"], "growth-topic");
    assert_eq!(written["version"], 3);
    assert_eq!(written["labels_digest"], id.labels_digest);
    assert_eq!(written["locked_at"], AT);
    // Reordered labels are the same set.
    let reordered = identity(3, &[label("b", "B."), label("a", "A.")]);
    assert_eq!(
        ensure_lock(&store, "example-conn", &reordered, "2026-12-01T00:00:00Z").unwrap(),
        LockOutcome::Matched
    );
    // The lock is never rewritten.
    assert_eq!(store.write_count(), 1);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&store.contents(&path).unwrap()).unwrap()["locked_at"],
        AT
    );
}

#[test]
fn a_different_digest_under_the_same_version_is_refused() {
    let store = InMemoryLockStore::default();
    ensure_lock(
        &store,
        "example-conn",
        &identity(3, &[label("a", "A.")]),
        AT,
    )
    .unwrap();
    let edited = identity(3, &[label("a", "A, reworded.")]);
    let Err(LockError::Edited(diagnostic)) = ensure_lock(&store, "example-conn", &edited, AT)
    else {
        panic!("must be refused");
    };
    assert_eq!(diagnostic.code, "ENR-TAXONOMY-EDITED-WITHOUT-VERSION");
    assert_eq!(diagnostic.document, "taxonomy");
    assert!(diagnostic.detail.unwrap().contains("growth-topic@3"));
}

#[test]
fn a_new_version_or_another_connection_gets_its_own_lock() {
    let store = InMemoryLockStore::default();
    let a = identity(3, &[label("a", "A.")]);
    let b = identity(4, &[label("a", "A, reworded.")]);
    assert_eq!(
        ensure_lock(&store, "example-conn", &a, AT).unwrap(),
        LockOutcome::Created
    );
    assert_eq!(
        ensure_lock(&store, "example-conn", &b, AT).unwrap(),
        LockOutcome::Created
    );
    assert_eq!(
        ensure_lock(&store, "other-conn", &b, AT).unwrap(),
        LockOutcome::Created
    );
}

#[test]
fn a_lost_race_compares_against_the_winner() {
    // The store reports the object as existing on create although read saw nothing.
    struct Racy(InMemoryLockStore, std::sync::atomic::AtomicBool);
    impl TaxonomyLockStore for Racy {
        fn read(&self, path: &str) -> Result<Option<String>, runnel_enrich::LockStoreError> {
            if self.1.swap(false, std::sync::atomic::Ordering::SeqCst) {
                return Ok(None);
            }
            self.0.read(path)
        }
        fn create(
            &self,
            path: &str,
            contents: &str,
        ) -> Result<runnel_enrich::CreateOutcome, runnel_enrich::LockStoreError> {
            self.0.create(path, contents)
        }
    }
    let winner = identity(3, &[label("a", "A.")]);
    let inner = InMemoryLockStore::default();
    ensure_lock(&inner, "example-conn", &winner, AT).unwrap();
    let racy = Racy(inner, std::sync::atomic::AtomicBool::new(true));
    assert_eq!(
        ensure_lock(&racy, "example-conn", &winner, AT).unwrap(),
        LockOutcome::Matched
    );
    let racy = Racy(racy.0, std::sync::atomic::AtomicBool::new(true));
    let other = identity(3, &[label("a", "Different.")]);
    assert!(matches!(
        ensure_lock(&racy, "example-conn", &other, AT),
        Err(LockError::Edited(_))
    ));
}

#[test]
fn a_corrupt_lock_is_an_error_not_a_pass() {
    let store = InMemoryLockStore::default();
    let id = identity(3, &[label("a", "A.")]);
    let path = lock_path("example-conn", "growth-topic", 3);
    for text in [
        "not json",
        "{}",
        "{\"name\":\"growth-topic\",\"version\":3}",
        "{\"name\":\"other\",\"version\":3,\"labels_digest\":\"x\"}",
    ] {
        let store = InMemoryLockStore::with(&path, text);
        assert!(
            matches!(
                ensure_lock(&store, "example-conn", &id, AT),
                Err(LockError::Corrupt { .. })
            ),
            "{text}"
        );
    }
    let _ = store;
}

#[test]
fn the_store_failure_is_passed_up() {
    let store = InMemoryLockStore::failing("store down");
    let id = identity(3, &[label("a", "A.")]);
    assert!(matches!(
        ensure_lock(&store, "example-conn", &id, AT),
        Err(LockError::Store(_))
    ));
}

#[test]
fn the_store_is_shareable_across_threads() {
    let store = Arc::new(InMemoryLockStore::default());
    let id = identity(3, &[label("a", "A.")]);
    let handles: Vec<_> = (0..4)
        .map(|_| {
            let store = Arc::clone(&store);
            let id = id.clone();
            std::thread::spawn(move || {
                ensure_lock(store.as_ref(), "example-conn", &id, AT).unwrap()
            })
        })
        .collect();
    let outcomes: Vec<LockOutcome> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    assert_eq!(
        outcomes
            .iter()
            .filter(|o| **o == LockOutcome::Created)
            .count(),
        1
    );
    assert_eq!(store.write_count(), 1);
}
