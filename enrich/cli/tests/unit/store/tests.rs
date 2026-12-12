use runnel_core::destinations::DestinationStore;
use std::collections::BTreeMap;

use runnel_core::commit::{CasResult, CommitError, VersionedObject};
use runnel_enrich::{LockOutcome, Usage, ensure_lock};

use super::*;

/// A control port in memory that keeps the object names it was given.
#[derive(Default)]
struct Memory(BTreeMap<String, Vec<u8>>);

impl CommitControlPort for Memory {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.0.get(path).map(|bytes| VersionedObject {
            bytes: bytes.clone(),
            generation: 1,
        }))
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, CommitError> {
        if self.0.contains_key(path) {
            return Err(CommitError::ConcurrentModification);
        }
        self.0.insert(path.to_owned(), bytes);
        Ok(1)
    }

    fn compare_and_swap(
        &mut self,
        _: &str,
        _: Option<u64>,
        _: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        Err(CommitError::StoreFailure)
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        _: usize,
        _: Duration,
    ) -> Result<Vec<runnel_core::commit::ListedObject>, CommitError> {
        Ok(self
            .0
            .iter()
            .filter(|(name, _)| name.starts_with(prefix))
            .map(|(name, bytes)| runnel_core::commit::ListedObject {
                path: name.clone(),
                generation: 1,
                updated_at: chrono::DateTime::UNIX_EPOCH,
                bytes: bytes.len() as u64,
            })
            .collect())
    }
}

fn result(text: &str) -> CachedResult {
    CachedResult {
        output: serde_json::json!({ "summary": text }),
        model_version: "fake-model-001".to_owned(),
        usage: Usage {
            input_tokens: 10,
            input_audio_tokens: 0,
            output_tokens: 5,
            thoughts_tokens: 0,
        },
        cost_usd: 0.001,
    }
}

fn key() -> CacheKey {
    CacheKey {
        operation: "summary".to_owned(),
        result_id: "ab".repeat(32),
    }
}

fn names(store: &ResultStore<Memory>) -> Vec<String> {
    store.store().0.keys().cloned().collect()
}

#[test]
fn a_result_is_kept_create_only_under_the_hidden_area_of_the_destination_prefix() {
    for (prefix, root) in [
        ("", "_runnel"),
        ("derived/enrich/", "derived/enrich/_runnel"),
    ] {
        let store = ResultStore::new(Memory::default(), prefix);
        assert_eq!(store.get(&key()).unwrap(), None);
        store.put(&key(), &result("first")).unwrap();
        assert_eq!(
            names(&store),
            [format!(
                "{root}/control/enrich/shared/cache/summary/{}.json",
                "ab".repeat(32)
            )]
        );
        // A second writer of the same content leaves the first entry as it is, and is no error.
        store.put(&key(), &result("second")).unwrap();
        assert_eq!(store.get(&key()).unwrap(), Some(result("first")));
    }
}

#[test]
fn the_local_cache_reads_lists_and_prunes_only_through_its_own_store() {
    let root = std::env::temp_dir().join(format!("enrich-cache-test-{}", uuid::Uuid::new_v4()));
    let local = runnel_local::LocalObjectStore::new(root.clone()).unwrap();
    // An entry in the object store, outside the checkpointed cache, is not a hit of a local cache.
    let plain = ResultStore::new(local.clone(), "derived");
    plain.put(&key(), &result("object store")).unwrap();
    let store = ResultStore::for_process(
        DestinationStore::new(local).in_directory(root.clone()),
        "derived",
    );
    assert_eq!(store.get(&key()).unwrap(), None);
    assert!(
        store
            .list_objects("enrich/shared/cache/summary/")
            .unwrap()
            .is_empty()
    );

    store.put(&key(), &result("checkpointed")).unwrap();
    assert_eq!(store.get(&key()).unwrap(), Some(result("checkpointed")));
    let names = store.list_objects("enrich/shared/cache/summary/").unwrap();
    assert_eq!(names.len(), 1);
    for name in names {
        assert!(store.delete_object(&name).unwrap());
        assert!(store.read_object(&name).unwrap().is_none());
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn an_entry_that_is_not_a_result_is_a_miss() {
    let store = ResultStore::new(Memory::default(), "");
    store
        .store()
        .0
        .insert(store.name(&cache_name(&key())), b"not json".to_vec());
    assert_eq!(store.get(&key()).unwrap(), None);
}

#[test]
fn a_result_over_one_mebibyte_is_refused() {
    let store = ResultStore::new(Memory::default(), "");
    let big = "x".repeat(MAX_CACHED_RESULT_BYTES);
    assert!(store.put(&key(), &result(&big)).is_err());
    assert!(names(&store).is_empty());
}

#[test]
fn objects_are_written_create_only_listed_by_prefix_and_named_as_the_engine_names_them() {
    let store = ResultStore::new(Memory::default(), "pre");
    let day = "enrich/surveys/stats/dt=2026-11-21/";
    for name in ["derived/summary/run-2.json", "derived/summary/run-1.json"] {
        let path = format!("{day}{name}");
        assert_eq!(
            store.create_object(&path, "first").unwrap(),
            CreateOutcome::Created
        );
        assert_eq!(
            store.create_object(&path, "second").unwrap(),
            CreateOutcome::AlreadyExists
        );
        assert_eq!(store.read_object(&path).unwrap().as_deref(), Some("first"));
    }
    store
        .create_object(
            "enrich/surveys/stats/dt=2026-11-22/derived/summary/run-3.json",
            "x",
        )
        .unwrap();
    assert_eq!(
        store.list_objects(day).unwrap(),
        [
            format!("{day}derived/summary/run-1.json"),
            format!("{day}derived/summary/run-2.json")
        ],
        "one day, in name order"
    );
    assert_eq!(
        names(&store)[0],
        "pre/_runnel/control/enrich/surveys/stats/dt=2026-11-21/derived/summary/run-1.json"
    );
}

#[test]
fn a_taxonomy_lock_is_written_once_under_the_connection_in_the_hidden_area() {
    let store = ResultStore::new(Memory::default(), "pre");
    let identity = runnel_enrich::TaxonomyIdentity {
        name: "survey-reason".to_owned(),
        version: 2,
        labels_digest: "d1".to_owned(),
    };
    assert_eq!(
        ensure_lock(&store, "surveys", &identity, "2026-11-21T00:00:00Z").unwrap(),
        LockOutcome::Created
    );
    assert_eq!(
        names(&store),
        ["pre/_runnel/control/enrich/surveys/taxonomies/survey-reason/v2.lock.json"]
    );
    assert_eq!(
        ensure_lock(&store, "surveys", &identity, "2026-11-22T00:00:00Z").unwrap(),
        LockOutcome::Matched
    );
    let edited = runnel_enrich::TaxonomyIdentity {
        labels_digest: "d2".to_owned(),
        ..identity
    };
    assert!(matches!(
        ensure_lock(&store, "surveys", &edited, "2026-11-22T00:00:00Z"),
        Err(runnel_enrich::LockError::Edited(_))
    ));
}
