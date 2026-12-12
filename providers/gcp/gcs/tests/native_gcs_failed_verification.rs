//! Host proof for the future GCS failed-verification probe. No native selector
//! is enabled; an in-memory client cannot establish Google provider behavior.
#[allow(dead_code)]
#[path = "../../../../common/formats/tests/support/object_publication.rs"]
mod contract;
#[allow(dead_code)]
#[path = "native_gcs_cas.rs"]
mod prerequisites;

use google_cloud_storage::client::StorageControl;

use runnel_core::{
    commit::{CasResult, CommitControlPort, CommitError, ObjectRef, VersionedObject},
    execution::{ExecutionError, ObjectPort},
};
use runnel_gcs::GcsObjectStore;
use runnel_gcs_client::{GoogleStorageClient, StorageClient};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[path = "support/bounded_gcs.rs"]
mod bounded_gcs;
use bounded_gcs::{BoundedClient, Ledger};

#[derive(Default)]
struct Storage {
    objects: BTreeMap<String, VersionedObject>,
    owned: BTreeSet<(String, u64)>,
    generation: u64,
    fail_after_write: bool,
}
#[derive(Clone, Default)]
struct HostClient(Arc<Mutex<Storage>>);
impl StorageClient for HostClient {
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
        let mut storage = self.0.lock().unwrap();
        if storage.objects.contains_key(path) {
            return Err(ExecutionError::Sink);
        }
        storage.generation += 1;
        let generation = storage.generation;
        storage
            .objects
            .insert(path.into(), VersionedObject { bytes, generation });
        storage.owned.insert((path.into(), generation));
        if storage.fail_after_write {
            return Err(ExecutionError::Sink);
        }
        Ok(generation)
    }
    fn read_control(
        &mut self,
        _: &str,
        path: &str,
        _: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.0.lock().unwrap().objects.get(path).cloned())
    }
    fn compare_exchange_control(
        &mut self,
        _: &str,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        let mut storage = self.0.lock().unwrap();
        if storage.objects.get(path).map(|object| object.generation) != expected {
            return Ok(CasResult::Conflict);
        }
        storage.generation += 1;
        let generation = storage.generation;
        storage
            .objects
            .insert(path.into(), VersionedObject { bytes, generation });
        storage.owned.insert((path.into(), generation));
        Ok(CasResult::Written { generation })
    }
    fn verify_output_control(
        &mut self,
        bucket: &str,
        expected: &ObjectRef,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        self.read_output_control(bucket, expected, usize::MAX, timeout)
            .map(|_| ())
    }
    fn read_output_control(
        &mut self,
        _: &str,
        expected: &ObjectRef,
        max_bytes: usize,
        _: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        let storage = self.0.lock().unwrap();
        let object = storage
            .objects
            .get(&expected.path)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        if object.generation != expected.generation
            || object.bytes.len() > max_bytes
            || object.bytes.len() as u64 != expected.bytes
            || hex::encode(Sha256::digest(&object.bytes)) != expected.sha256
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        Ok(object.bytes.clone())
    }
}

#[derive(Clone, Copy)]
enum Action {
    Missing,
    Permission,
    Timeout,
    Foreign,
    Unconfirmed,
}
#[derive(Default)]
struct Hook {
    armed: bool,
    attempts: usize,
    deletes: usize,
    delegated: bool,
    adapter_result: Option<Result<(), CommitError>>,
    prior_verifications: usize,
}
#[derive(Clone)]
struct HostProbe {
    store: Arc<Mutex<GcsObjectStore<BoundedClient<HostClient>>>>,
    storage: HostClient,
    ledger: Arc<Mutex<Ledger>>,
    hook: Arc<Mutex<Hook>>,
    action: Action,
}
impl HostProbe {
    fn new(action: Action) -> Self {
        let storage = HostClient::default();
        let ledger = Arc::new(Mutex::new(Ledger::new(
            "fixture-bucket",
            "fixture-connection",
            "runnel-conformance/0123456789abcdef",
            512,
            512 * 1024 * 1024,
            Instant::now() + Duration::from_secs(30),
        )));
        Self {
            store: Arc::new(Mutex::new(GcsObjectStore::new(
                "fixture-bucket".into(),
                BoundedClient {
                    inner: storage.clone(),
                    ledger: ledger.clone(),
                },
            ))),
            storage,
            ledger,
            hook: Arc::new(Mutex::new(Hook::default())),
            action,
        }
    }
}
impl ObjectPort for HostProbe {
    fn put(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        self.store.lock().unwrap().put(path, bytes, timeout)
    }
}
impl CommitControlPort for HostProbe {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.store.lock().unwrap().read(path, timeout)
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.store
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
        self.store
            .lock()
            .unwrap()
            .compare_and_swap(path, expected, bytes, timeout)
    }
    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        let target = object.path.starts_with(
            "runnel-conformance/0123456789abcdef/_runnel/staging/fixture-connection/invalid/attempt/",
        );
        let armed = {
            let mut hook = self.hook.lock().unwrap();
            let armed = hook.armed && target;
            if armed {
                // Stays armed: every attempt of the publisher's bounded retry (`verify_staged_output`)
                // must refuse, and none may reach deletion or delegate to the real store.
                hook.attempts += 1;
            } else if hook.armed {
                hook.prior_verifications += 1;
            }
            armed
        };
        if armed {
            // Refuse any simulated foreign key or unconfirmed generation before deletion.
            let mut storage = self.storage.0.lock().unwrap();
            let mut candidate = (object.path.clone(), object.generation);
            match self.action {
                Action::Foreign => candidate.0 = "foreign/staged-object".into(),
                Action::Unconfirmed => candidate.1 = candidate.1.saturating_add(1),
                _ => {}
            }
            let expected_path = candidate.0.starts_with(
                "runnel-conformance/0123456789abcdef/_runnel/staging/fixture-connection/invalid/attempt/",
            );
            let owned = self.ledger.lock().unwrap().confirmed.contains(&candidate);
            let current = storage
                .objects
                .get(&candidate.0)
                .is_some_and(|value| value.generation == candidate.1);
            if !expected_path
                || !owned
                || !current
                || candidate != (object.path.clone(), object.generation)
                || matches!(self.action, Action::Permission | Action::Timeout)
            {
                return Err(CommitError::StoreFailure);
            }
            storage.objects.remove(&object.path);
            assert!(!storage.objects.contains_key(&object.path));
            drop(storage);
            self.hook.lock().unwrap().deletes += 1;
            let result = self.store.lock().unwrap().verify_output(object, timeout);
            let mut hook = self.hook.lock().unwrap();
            hook.delegated = true;
            hook.adapter_result = Some(result);
            return result;
        }
        self.store.lock().unwrap().verify_output(object, timeout)
    }
    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.store
            .lock()
            .unwrap()
            .read_output(object, max_bytes, timeout)
    }
}

#[test]
fn missing_owned_staged_generation_preserves_visible_rows_and_cursor() {
    runnel_gcs::register_gcs().unwrap();
    let probe = HostProbe::new(Action::Missing);
    let state = probe.hook.clone();
    contract::assert_failed_verification_preserves_visible(
        probe,
        "gcs",
        "fixture-bucket",
        "fixture-connection",
        "runnel-conformance/0123456789abcdef",
        |probe| probe.hook.lock().unwrap().armed = true,
        CommitError::InvalidPreparedOutput,
    );
    let state = state.lock().unwrap();
    assert_eq!(
        (state.attempts, state.deletes, state.delegated),
        (1, 1, true)
    );
    assert!(
        state.prior_verifications > 0,
        "prior output verification must pass through"
    );
    assert_eq!(
        state.adapter_result,
        Some(Err(CommitError::InvalidPreparedOutput))
    );
}

#[test]
fn unknown_or_unowned_outcome_refuses_without_deletion() {
    runnel_gcs::register_gcs().unwrap();
    for action in [
        Action::Permission,
        Action::Timeout,
        Action::Foreign,
        Action::Unconfirmed,
    ] {
        let probe = HostProbe::new(action);
        let state = probe.hook.clone();
        contract::assert_failed_verification_preserves_visible(
            probe,
            "gcs",
            "fixture-bucket",
            "fixture-connection",
            "runnel-conformance/0123456789abcdef",
            |probe| probe.hook.lock().unwrap().armed = true,
            CommitError::StoreFailure,
        );
        let state = state.lock().unwrap();
        assert_eq!(
            (state.attempts, state.deletes, state.delegated),
            (3, 0, false)
        );
        assert!(state.prior_verifications > 0);
        assert_eq!(state.adapter_result, None);
    }
}

#[test]
fn bounded_ledger_refuses_wrong_scope_budget_and_unknown_write_ownership() {
    let client = HostClient::default();
    let ledger = Arc::new(Mutex::new(Ledger::new(
        "fixture-bucket",
        "fixture-connection",
        "runnel-conformance/0123456789abcdef",
        8,
        8,
        Instant::now() + Duration::from_secs(30),
    )));
    let mut bounded = BoundedClient {
        inner: client.clone(),
        ledger: ledger.clone(),
    };
    let timeout = Duration::from_secs(1);
    for path in [
        "_runnel/control/connections/foreign/file",
        "_runnel/control/runs/foreign/first.json",
        "_runnel/control/connections/fixture-connection/../escape",
        "runnel-conformance/0123456789abcdef/_runnel/staging/foreign/file",
    ] {
        assert!(
            bounded
                .put("fixture-bucket", path, vec![1], timeout)
                .is_err()
        );
    }
    assert!(
        bounded
            .put(
                "foreign-bucket",
                "_runnel/control/connections/fixture-connection/pointer",
                vec![1],
                timeout
            )
            .is_err()
    );
    assert!(
        bounded
            .put(
                "fixture-bucket",
                "_runnel/control/connections/fixture-connection/pointer",
                vec![0; 9],
                timeout
            )
            .is_err()
    );
    assert!(client.0.lock().unwrap().objects.is_empty());
    let path = "_runnel/control/connections/fixture-connection/pointer";
    client.0.lock().unwrap().fail_after_write = true;
    assert!(
        bounded
            .put("fixture-bucket", path, vec![1], timeout)
            .is_err()
    );
    let state = ledger.lock().unwrap();
    assert!(state.ambiguous_write);
    assert!(
        state.confirmed.is_empty(),
        "ambiguous provider writes are never cleanup-owned"
    );
    drop(state);
    client.0.lock().unwrap().fail_after_write = false;
    assert!(
        bounded
            .put(
                "fixture-bucket",
                "_runnel/control/connections/fixture-connection/second",
                vec![1],
                timeout
            )
            .is_err()
    );
    assert!(
        !client
            .0
            .lock()
            .unwrap()
            .objects
            .contains_key("_runnel/control/connections/fixture-connection/second")
    );
}

#[test]
fn bounded_ledger_requires_confirmed_exact_generation_for_reads() {
    let client = HostClient::default();
    let ledger = Arc::new(Mutex::new(Ledger::new(
        "fixture-bucket",
        "fixture-connection",
        "runnel-conformance/0123456789abcdef",
        8,
        1024,
        Instant::now() + Duration::from_secs(30),
    )));
    let mut bounded = BoundedClient {
        inner: client,
        ledger: ledger.clone(),
    };
    let path =
        "runnel-conformance/0123456789abcdef/_runnel/staging/fixture-connection/run/attempt/part";
    let generation = bounded
        .put(
            "fixture-bucket",
            path,
            b"data".to_vec(),
            Duration::from_secs(1),
        )
        .unwrap();
    let mut object = ObjectRef {
        path: path.into(),
        generation,
        sha256: hex::encode(Sha256::digest(b"data")),
        bytes: 4,
        records: 1,
    };
    assert!(
        bounded
            .verify_output_control("fixture-bucket", &object, Duration::from_secs(1))
            .is_ok()
    );
    object.generation += 1;
    assert_eq!(
        bounded.verify_output_control("fixture-bucket", &object, Duration::from_secs(1)),
        Err(CommitError::StoreFailure)
    );
    assert!(!ledger.lock().unwrap().owns(&object));
}

#[test]
fn ledger_enforces_five_prefixes_operation_limit_and_deadline() {
    let mut ledger = Ledger::new(
        "fixture-bucket",
        "fixture-connection",
        "runnel-conformance/0123456789abcdef",
        5,
        5,
        Instant::now() + Duration::from_secs(30),
    );
    let timeout = Duration::from_secs(1);
    for path in [
        "_runnel/control/connections/fixture-connection/pointer",
        "_runnel/control/commits/fixture-connection/first/attempt.json",
        "_runnel/control/outcomes/fixture-connection/invalid/attempt.json",
        "_runnel/control/runs/fixture-connection/first.json",
        "runnel-conformance/0123456789abcdef/_runnel/staging/fixture-connection/first/attempt/part",
    ] {
        assert!(
            ledger
                .reserve("fixture-bucket", path, 1, false, timeout)
                .is_ok()
        );
    }
    assert!(
        ledger
            .reserve(
                "fixture-bucket",
                "_runnel/control/connections/fixture-connection/pointer",
                0,
                false,
                timeout
            )
            .is_err()
    );
    assert_eq!((ledger.operations, ledger.charged), (5, 5));
    ledger.deadline = Instant::now();
    assert!(
        ledger
            .reserve(
                "fixture-bucket",
                "_runnel/control/connections/fixture-connection/pointer",
                0,
                false,
                timeout
            )
            .is_err()
    );
}

// A source change and independent review are required before this can be enabled.
// Neither this ignored test nor the selector is currently authorized for cloud use.
fn native_failed_verification_gate() -> Result<(), &'static str> {
    Err("native failed-verification driver is disabled pending safety review")
}

#[test]
fn native_failed_verification_gate_refuses_before_preflight() {
    assert!(native_failed_verification_gate().is_err());
}

fn require_fresh_scopes<F>(prefixes: &[String], mut is_empty: F) -> Result<(), &'static str>
where
    F: FnMut(&str) -> Result<bool, ()>,
{
    for prefix in prefixes {
        match is_empty(prefix) {
            Ok(true) => {}
            Ok(false) => return Err("authorized namespace is not fresh"),
            Err(()) => return Err("namespace listing failed or timed out"),
        }
    }
    Ok(())
}

fn cleanup_confirmed<F>(
    confirmed: &BTreeSet<(String, u64)>,
    uncertain: &BTreeSet<(String, u64)>,
    removed: &BTreeSet<(String, u64)>,
    mut cleanup_one: F,
) -> bool
where
    F: FnMut(&str, u64) -> bool,
{
    let mut complete = uncertain.is_empty();
    for (path, generation) in confirmed.iter().rev() {
        let pair = (path.clone(), *generation);
        if uncertain.contains(&pair)
            || (!removed.contains(&pair) && !cleanup_one(path, *generation))
        {
            complete = false;
        }
    }
    complete
}

#[test]
fn freshness_refuses_busy_or_unknown_scope_before_continuing() {
    let scopes = vec![
        "a/".into(),
        "b/".into(),
        "c/".into(),
        "d/".into(),
        "e/".into(),
    ];
    for bad in 0..scopes.len() {
        for failure in [false, true] {
            let mut visited = Vec::new();
            let result = require_fresh_scopes(&scopes, |scope| {
                visited.push(scope.to_owned());
                if scope == scopes[bad] {
                    if failure { Err(()) } else { Ok(false) }
                } else {
                    Ok(true)
                }
            });
            assert!(result.is_err());
            assert_eq!(visited.len(), bad + 1);
        }
    }
    assert!(require_fresh_scopes(&scopes, |_| Ok(true)).is_ok());
}

#[test]
fn cleanup_uses_only_confirmed_generations_and_never_retries_uncertain() {
    let confirmed = BTreeSet::from([
        ("a".to_owned(), 1),
        ("a".to_owned(), 2),
        ("b".to_owned(), 3),
    ]);
    let uncertain = BTreeSet::from([("a".to_owned(), 2)]);
    let removed = BTreeSet::from([("b".to_owned(), 3)]);
    let mut deleted = Vec::new();
    assert!(!cleanup_confirmed(
        &confirmed,
        &uncertain,
        &removed,
        |path, generation| {
            deleted.push((path.to_owned(), generation));
            true
        }
    ));
    assert_eq!(deleted, vec![("a".to_owned(), 1)]);
    assert!(!cleanup_confirmed(
        &confirmed,
        &BTreeSet::new(),
        &removed,
        |_, _| false
    ));
}

// Logical SDK calls only; retries, authentication traffic and provider protocol
// traffic remain outside these caps. Cleanup has a separate reserved allowance.
#[derive(Clone, Copy)]
enum DirectCall {
    Bucket,
    Listing,
    Target,
    Cleanup,
}
#[derive(Default)]
struct DirectCaps {
    bucket: usize,
    listing: usize,
    target: usize,
    cleanup: usize,
}
impl DirectCaps {
    fn reserve(&mut self, call: DirectCall) -> Result<(), ()> {
        let (used, limit) = match call {
            DirectCall::Bucket => (&mut self.bucket, 1),
            DirectCall::Listing => (&mut self.listing, 5),
            DirectCall::Target => (&mut self.target, 2),
            // At most 512 successful writes; one delete and one absence lookup each.
            DirectCall::Cleanup => (&mut self.cleanup, 1024),
        };
        if *used >= limit {
            return Err(());
        }
        *used += 1;
        Ok(())
    }
}
#[test]
fn direct_operation_caps_keep_cleanup_capacity_and_refuse_overflow() {
    let mut caps = DirectCaps::default();
    for (call, count) in [
        (DirectCall::Bucket, 1),
        (DirectCall::Listing, 5),
        (DirectCall::Target, 2),
    ] {
        for _ in 0..count {
            assert!(caps.reserve(call).is_ok());
        }
        assert!(caps.reserve(call).is_err());
    }
    for _ in 0..1024 {
        assert!(caps.reserve(DirectCall::Cleanup).is_ok());
    }
    assert!(caps.reserve(DirectCall::Cleanup).is_err());
}

struct LiveIo {
    control: StorageControl,
    runtime: tokio::runtime::Runtime,
    bucket: String,
    started: Instant,
    work_limit: Duration,
    total_limit: Duration,
    direct: DirectCaps,
}
impl LiveIo {
    fn fresh(&mut self, prefixes: &[String]) -> Result<(), &'static str> {
        require_fresh_scopes(prefixes, |prefix| {
            self.direct.reserve(DirectCall::Listing)?;
            self.runtime.block_on(async {
                let page = tokio::time::timeout(
                    prerequisites::remaining(self.started, self.work_limit).map_err(|_| ())?,
                    self.control
                        .list_objects()
                        .set_parent(format!("projects/_/buckets/{}", self.bucket))
                        .set_prefix(prefix)
                        .set_versions(true)
                        .set_page_size(1)
                        .send(),
                )
                .await
                .map_err(|_| ())?
                .map_err(|_| ())?;
                Ok(prerequisites::empty_object_page(
                    page.objects.len(),
                    page.prefixes.len(),
                    &page.next_page_token,
                ))
            })
        })
    }
    fn delete(
        &mut self,
        path: &str,
        generation: u64,
        limit: Duration,
        call: DirectCall,
    ) -> Result<(), ()> {
        self.direct.reserve(call)?;
        self.runtime.block_on(async {
            let generation = i64::try_from(generation).map_err(|_| ())?;
            tokio::time::timeout(
                prerequisites::remaining(self.started, limit).map_err(|_| ())?,
                self.control
                    .delete_object()
                    .set_bucket(format!("projects/_/buckets/{}", self.bucket))
                    .set_object(path)
                    .set_generation(generation)
                    .send(),
            )
            .await
            .map_err(|_| ())?
            .map_err(|_| ())
        })
    }
    fn confirmed_absent(
        &mut self,
        path: &str,
        generation: u64,
        limit: Duration,
        call: DirectCall,
    ) -> Result<bool, ()> {
        self.direct.reserve(call)?;
        self.runtime.block_on(async {
            let generation = i64::try_from(generation).map_err(|_| ())?;
            let response = tokio::time::timeout(
                prerequisites::remaining(self.started, limit).map_err(|_| ())?,
                self.control
                    .get_object()
                    .set_bucket(format!("projects/_/buckets/{}", self.bucket))
                    .set_object(path)
                    .set_generation(generation)
                    .send(),
            )
            .await
            .map_err(|_| ())?;
            Ok(match response {
                Ok(_) => false,
                Err(error) => error.http_status_code() == Some(404),
            })
        })
    }
}

#[derive(Default)]
struct LiveHook {
    armed: bool,
    hit: usize,
    absent: bool,
    verification: Option<Result<(), CommitError>>,
    // Never retry a target deletion with unknown outcome or confirmed absence.
    uncertain: BTreeSet<(String, u64)>,
    removed: BTreeSet<(String, u64)>,
}
#[derive(Clone)]
struct LiveProbe {
    store: Arc<Mutex<GcsObjectStore<BoundedClient<GoogleStorageClient>>>>,
    ledger: Arc<Mutex<Ledger>>,
    io: Arc<Mutex<LiveIo>>,
    hook: Arc<Mutex<LiveHook>>,
    target_prefix: String,
}
impl ObjectPort for LiveProbe {
    fn put(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        self.store.lock().unwrap().put(path, bytes, timeout)
    }
}
impl CommitControlPort for LiveProbe {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.store.lock().unwrap().read(path, timeout)
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.store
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
        self.store
            .lock()
            .unwrap()
            .compare_and_swap(path, expected, bytes, timeout)
    }
    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        let target = object.path.starts_with(&self.target_prefix);
        let hit = {
            let mut hook = self.hook.lock().unwrap();
            if hook.armed && target {
                hook.armed = false;
                hook.hit += 1;
                true
            } else {
                false
            }
        };
        if hit {
            let pair = (object.path.clone(), object.generation);
            {
                let mut ledger = self.ledger.lock().unwrap();
                if !ledger.owns(object) {
                    return Err(CommitError::StoreFailure);
                }
                let bucket = ledger.bucket.clone();
                // The two scoped metadata operations carry no logical object payload.
                ledger.reserve(&bucket, &object.path, 0, false, timeout)?;
                ledger.reserve(&bucket, &object.path, 0, false, timeout)?;
            }
            // Mark the owned target uncertain before the effect so interruption or
            // panic cannot cause cleanup to retry an ambiguous deletion.
            self.hook.lock().unwrap().uncertain.insert(pair.clone());
            let mut io = self.io.lock().unwrap();
            let work_limit = io.work_limit;
            if io
                .delete(
                    &object.path,
                    object.generation,
                    work_limit,
                    DirectCall::Target,
                )
                .is_err()
            {
                return Err(CommitError::StoreFailure);
            }
            match io.confirmed_absent(
                &object.path,
                object.generation,
                work_limit,
                DirectCall::Target,
            ) {
                Ok(true) => {
                    let mut hook = self.hook.lock().unwrap();
                    hook.absent = true;
                    hook.uncertain.remove(&pair);
                    hook.removed.insert(pair);
                }
                _ => return Err(CommitError::StoreFailure),
            }
            drop(io);
            let result = self.store.lock().unwrap().verify_output(object, timeout);
            self.hook.lock().unwrap().verification = Some(result);
            return result;
        }
        self.store.lock().unwrap().verify_output(object, timeout)
    }
    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.store
            .lock()
            .unwrap()
            .read_output(object, max_bytes, timeout)
    }
}

#[test]
#[ignore = "native cloud effects require explicit disposable authorization and independent review"]
fn native_gcs_failed_verification_preserves_visible_state() {
    native_failed_verification_gate().expect("native GCS publication preflight refused");
    let approved = prerequisites::preflight(prerequisites::Scenario::FailedVerification)
        .expect("native GCS publication preflight refused");
    let started = Instant::now();
    let total_limit = Duration::from_secs(approved.seconds);
    let work_limit = total_limit - Duration::from_secs(10);
    let mut direct = DirectCaps::default();
    direct
        .reserve(DirectCall::Bucket)
        .expect("bucket metadata cap");
    let (runtime, control) = prerequisites::checked_bucket(&approved, started, work_limit);
    let connection = format!("runnel-{}", approved.run_id);
    let prefix = format!("runnel-conformance/{}", approved.run_id);
    let ledger = Arc::new(Mutex::new(Ledger::new(
        &approved.bucket,
        &connection,
        &prefix,
        512,
        approved.max_bytes,
        started + work_limit,
    )));
    let io = Arc::new(Mutex::new(LiveIo {
        runtime,
        control,
        bucket: approved.bucket.clone(),
        started,
        work_limit,
        total_limit,
        direct,
    }));
    let scopes = ledger.lock().unwrap().prefixes.to_vec();
    io.lock()
        .unwrap()
        .fresh(&scopes)
        .expect("five-prefix freshness refused");
    let hook = Arc::new(Mutex::new(LiveHook::default()));
    let probe = LiveProbe {
        store: Arc::new(Mutex::new(GcsObjectStore::new(
            approved.bucket.clone(),
            BoundedClient {
                inner: prerequisites::bound_adapter(&approved, started, work_limit)
                    .expect("bound SDK clients unavailable"),
                ledger: ledger.clone(),
            },
        ))),
        ledger: ledger.clone(),
        io: io.clone(),
        hook: hook.clone(),
        target_prefix: format!("{prefix}/staging/{connection}/invalid/attempt/"),
    };
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        contract::assert_failed_verification_preserves_visible(
            probe,
            "gcs",
            &approved.bucket,
            &connection,
            &prefix,
            |probe| probe.hook.lock().unwrap().armed = true,
            CommitError::InvalidPreparedOutput,
        );
        let (hit, absent, verification) = {
            let hook = hook.lock().unwrap();
            (hook.hit, hook.absent, hook.verification)
        };
        assert_eq!(hit, 1, "second-stage verification was not reached");
        assert!(absent, "exact generation absence was not confirmed");
        assert_eq!(verification, Some(Err(CommitError::InvalidPreparedOutput)));
    }));
    let confirmed = ledger
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .confirmed
        .clone();
    let (uncertain, removed) = {
        let hook = hook.lock().unwrap_or_else(|error| error.into_inner());
        (hook.uncertain.clone(), hook.removed.clone())
    };
    let mut io = io.lock().unwrap_or_else(|error| error.into_inner());
    let cleanup_limit = io.total_limit;
    let cleanup_complete =
        cleanup_confirmed(&confirmed, &uncertain, &removed, |path, generation| {
            // Only recorded positive write receipts are eligible. A separate exact-generation
            // lookup may establish absence after a delete error; unknown is never success.
            io.delete(path, generation, cleanup_limit, DirectCall::Cleanup)
                .is_ok()
                || matches!(
                    io.confirmed_absent(path, generation, cleanup_limit, DirectCall::Cleanup),
                    Ok(true)
                )
        });
    drop(io);
    assert!(
        cleanup_complete,
        "owned cleanup incomplete or unknown; inspect only authorized prefixes"
    );
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
    assert!(
        !ledger.lock().unwrap().ambiguous_write,
        "write outcome unknown; inspect only authorized prefixes"
    );
    println!("native-gcs-failed-verification: passed; cleanup=generation-qualified");
}

#[test]
fn bounded_control_refuses_unowned_generation_after_freshness_race() {
    let bucket = "runnel-conformance-fixture";
    let path = "connections/probe/commit-pointer.json";
    let mut inner = HostClient::default();
    let generation = inner
        .put(bucket, path, b"competitor".to_vec(), Duration::from_secs(1))
        .unwrap();
    let mut bounded = BoundedClient {
        inner: inner.clone(),
        ledger: Arc::new(Mutex::new(Ledger::new(
            bucket,
            "probe",
            "data",
            20,
            8 << 20,
            Instant::now() + Duration::from_secs(10),
        ))),
    };
    assert_eq!(
        bounded.read_control(bucket, path, Duration::from_secs(1)),
        Err(CommitError::StoreFailure)
    );
    assert_eq!(
        bounded.compare_exchange_control(
            bucket,
            path,
            Some(generation),
            b"overwrite".to_vec(),
            Duration::from_secs(1)
        ),
        Err(CommitError::StoreFailure)
    );
    assert_eq!(
        inner
            .read_control(bucket, path, Duration::from_secs(1))
            .unwrap()
            .unwrap()
            .bytes,
        b"competitor"
    );
    assert!(bounded.ledger.lock().unwrap().confirmed.is_empty());
}
