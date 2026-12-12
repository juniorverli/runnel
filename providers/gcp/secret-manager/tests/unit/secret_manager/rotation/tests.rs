use super::*;
use runnel_core::commit::{CommitError, ObjectRef, VersionedObject};
use std::sync::{Arc, Mutex};

/// The registry is process-wide and idempotent; the claim and release checks use the Secret Manager rules.
fn register_rules() {
    crate::register_secret_syntax();
}

type Objects = Arc<Mutex<BTreeMap<String, VersionedObject>>>;
#[derive(Clone, Default)]
struct Store(Objects);
impl StorageClient for Store {
    fn check_write_access(&mut self, _: &str, _: Duration) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn put(&mut self, _: &str, _: &str, _: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        unreachable!()
    }
    fn verify_output_control(
        &mut self,
        _: &str,
        _: &ObjectRef,
        _: Duration,
    ) -> Result<(), CommitError> {
        unreachable!()
    }
    fn read_control(
        &mut self,
        bucket: &str,
        object: &str,
        _: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .get(&format!("{bucket}/{object}"))
            .map(|v| VersionedObject {
                bytes: v.bytes.clone(),
                generation: v.generation,
            }))
    }
    fn compare_exchange_control(
        &mut self,
        bucket: &str,
        object: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        let mut objects = self.0.lock().unwrap();
        let key = format!("{bucket}/{object}");
        if objects.get(&key).map(|v| v.generation) != expected {
            return Ok(CasResult::Conflict);
        }
        let generation = expected.unwrap_or(0) + 1;
        objects.insert(key, VersionedObject { bytes, generation });
        Ok(CasResult::Written { generation })
    }
}

const SECRET: &str = "projects/test/secrets/shared";
const VERSION: &str = "projects/test/secrets/shared/versions/7";
const SECOND: Duration = Duration::from_secs(1);

#[test]
fn separate_commands_share_one_credential_owner_and_completed_version() {
    register_rules();
    let store = Store::default();
    let mut first = GcsRotationCoordinator::new("shared-bucket".into(), store.clone());
    let mut second = GcsRotationCoordinator::new("shared-bucket".into(), store);
    assert_eq!(first.claim(SECRET, SECOND).unwrap(), None);
    assert_eq!(second.claim(SECRET, SECOND), Err(ExecutionError::Secret));
    first.release(SECRET, Some(VERSION), SECOND).unwrap();
    assert_eq!(
        second.claim(SECRET, SECOND).unwrap().as_deref(),
        Some(VERSION)
    );
    assert_eq!(first.claim(SECRET, SECOND), Err(ExecutionError::Secret));
    // Unrelated credentials are independent even within the same coordination bucket.
    assert!(first.claim("projects/test/secrets/other", SECOND).is_ok());
}

#[test]
fn an_abandoned_claim_is_never_stolen_even_after_its_owner_disappears() {
    let store = Store::default();
    let guard = Guard {
        schema_version: 1,
        claimed: true,
        claimed_at: Some(chrono::DateTime::UNIX_EPOCH),
        version: Some(VERSION.into()),
    };
    store.0.lock().unwrap().insert(
        format!("bucket/{}", path(SECRET)),
        VersionedObject {
            generation: 10,
            bytes: serde_json::to_vec(&guard).unwrap(),
        },
    );
    let mut contender = GcsRotationCoordinator::new("bucket".into(), store);
    assert_eq!(contender.claim(SECRET, SECOND), Err(ExecutionError::Secret));
}

#[test]
fn a_stale_owner_cannot_release_a_reconciled_generation() {
    let store = Store::default();
    let mut owner = GcsRotationCoordinator::new("bucket".into(), store.clone());
    owner.claim(SECRET, SECOND).unwrap();
    // Explicit operator reconciliation advances the generation. The old process may wake up.
    store
        .0
        .lock()
        .unwrap()
        .get_mut(&format!("bucket/{}", path(SECRET)))
        .unwrap()
        .generation += 1;
    assert_eq!(
        owner.release(SECRET, Some(VERSION), SECOND),
        Err(ExecutionError::Secret)
    );
    assert!(owner.claims.contains_key(SECRET));
    let bytes = &store.0.lock().unwrap()[&format!("bucket/{}", path(SECRET))].bytes;
    assert!(serde_json::from_slice::<Guard>(bytes).unwrap().claimed);
}

#[test]
fn concurrent_claims_have_exactly_one_winner() {
    let store = Store::default();
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let workers = (0..8)
        .map(|_| {
            let (store, barrier) = (store.clone(), barrier.clone());
            std::thread::spawn(move || {
                let mut coordinator = GcsRotationCoordinator::new("bucket".into(), store);
                barrier.wait();
                coordinator.claim(SECRET, SECOND).is_ok()
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(
        workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .filter(|won| *won)
            .count(),
        1
    );
}

#[test]
fn guard_records_contain_no_credential_and_are_strictly_validated() {
    assert_eq!(
        path(SECRET),
        format!(
            "oauth-rotations/{}/guard.json",
            hex::encode(Sha256::digest(SECRET))
        )
    );
    for bytes in [
        b"{}".to_vec(),
        vec![b'x'; 2049],
        serde_json::to_vec(&Guard {
            schema_version: 1,
            claimed: false,
            claimed_at: None,
            version: Some("projects/test/secrets/other/versions/1".into()),
        })
        .unwrap(),
    ] {
        let store = Store::default();
        store.0.lock().unwrap().insert(
            format!("bucket/{}", path(SECRET)),
            VersionedObject {
                generation: 1,
                bytes,
            },
        );
        let mut coordinator = GcsRotationCoordinator::new("bucket".into(), store);
        assert_eq!(
            coordinator.claim(SECRET, SECOND),
            Err(ExecutionError::Secret)
        );
    }
}
