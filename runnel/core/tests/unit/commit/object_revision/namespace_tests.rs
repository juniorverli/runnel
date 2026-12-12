use super::*;
use crate::commit::CasResult;
use crate::commit::{
    AttemptScope, CommitPointer, ContinuationRef, LeasePolicy, MemoryStore, POINTER_SCHEMA_VERSION,
    claim_run_with_manifest_inputs, decode_pointer, test_manifest_inputs,
};

const TIMEOUT: Duration = Duration::from_secs(2);
const CONNECTION: &str = "namespace-test";
const PATH: &str = "connections/namespace-test/commit-pointer.json";
const NAMESPACE: &str = "https://s3.fixture.invalid/bucket";

fn pointer(store: &MemoryStore) -> CommitPointer {
    decode_pointer(&store.objects[PATH].bytes).unwrap()
}

#[test]
fn initialize_and_reopen_preserves_authority_without_claiming_or_resetting_a_fence() {
    let mut store = MemoryStore::default();
    ensure_object_namespace(&mut store, CONNECTION, NAMESPACE, TIMEOUT).unwrap();
    let created = store.objects[PATH].clone();
    assert_ne!(created.generation, 0);
    assert_eq!(pointer(&store).object_namespace.as_deref(), Some(NAMESPACE));
    assert_eq!(
        pointer(&store).schema_version,
        POINTER_SCHEMA_VERSION_OBJECT_NAMESPACE
    );
    assert_eq!(pointer(&store).fencing_epoch, 0);
    assert!(pointer(&store).active_run.is_none());
    let mut reopened = MemoryStore {
        objects: store.objects.clone(),
        next_generation: store.next_generation,
        ..MemoryStore::default()
    };
    ensure_object_namespace(&mut reopened, CONNECTION, NAMESPACE, TIMEOUT).unwrap();
    verify_object_namespace(&mut reopened, CONNECTION, NAMESPACE, TIMEOUT).unwrap();
    assert_eq!(reopened.cas_calls, 0);
    assert_eq!(reopened.objects[PATH], created);
    assert_eq!(
        ensure_object_namespace(&mut reopened, CONNECTION, "another-store", TIMEOUT),
        Err(CommitError::ManifestIntegrity)
    );
    assert_eq!(reopened.objects[PATH], created);
}

#[test]
fn namespace_presence_and_pointer_version_must_agree() {
    let mut bound = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION_OBJECT_NAMESPACE,
        object_namespace: Some(NAMESPACE.into()),
        ..CommitPointer::empty()
    };
    let encoded = serde_json::to_vec(&bound).unwrap();
    assert_eq!(decode_pointer(&encoded).unwrap(), bound);
    for version in 1..=5 {
        bound.schema_version = version;
        assert!(decode_pointer(&serde_json::to_vec(&bound).unwrap()).is_err());
    }
    bound.schema_version = POINTER_SCHEMA_VERSION_OBJECT_NAMESPACE;
    for namespace in [
        None,
        Some("".into()),
        Some("bad\nnamespace".into()),
        Some("x".repeat(2049)),
    ] {
        bound.object_namespace = namespace;
        assert!(decode_pointer(&serde_json::to_vec(&bound).unwrap()).is_err());
    }
    let legacy = CommitPointer::empty();
    let bytes = serde_json::to_vec(&legacy).unwrap();
    assert!(!String::from_utf8_lossy(&bytes).contains("object_namespace"));
    assert_eq!(decode_pointer(&bytes).unwrap(), legacy);
    assert_eq!(legacy.schema_version, POINTER_SCHEMA_VERSION);
}

#[test]
fn absent_legacy_corrupt_and_zero_generation_authority_are_not_adopted() {
    let mut absent = MemoryStore::default();
    assert_eq!(
        verify_object_namespace(&mut absent, CONNECTION, NAMESPACE, TIMEOUT),
        Err(CommitError::ManifestIntegrity)
    );
    assert_eq!(absent.cas_calls, 0);
    let mut legacy = MemoryStore::default();
    legacy
        .create_immutable(
            PATH,
            serde_json::to_vec(&CommitPointer::empty()).unwrap(),
            TIMEOUT,
        )
        .unwrap();
    let before = legacy.objects[PATH].clone();
    assert_eq!(
        ensure_object_namespace(&mut legacy, CONNECTION, NAMESPACE, TIMEOUT),
        Err(CommitError::ManifestIntegrity)
    );
    assert_eq!(legacy.objects[PATH], before);
    assert_eq!(legacy.cas_calls, 0);
    for bytes in [
        b"invalid JSON".to_vec(),
        vec![b' '; crate::commit::MAX_POINTER_BYTES + 1],
    ] {
        let mut store = MemoryStore::default();
        store.create_immutable(PATH, bytes, TIMEOUT).unwrap();
        assert_eq!(
            ensure_object_namespace(&mut store, CONNECTION, NAMESPACE, TIMEOUT),
            Err(CommitError::InvalidPointer)
        );
        assert_eq!(store.cas_calls, 0);
    }
    ensure_object_namespace(&mut absent, CONNECTION, NAMESPACE, TIMEOUT).unwrap();
    absent.objects.get_mut(PATH).unwrap().generation = 0;
    assert_eq!(
        verify_object_namespace(&mut absent, CONNECTION, NAMESPACE, TIMEOUT),
        Err(CommitError::InvalidPointer)
    );
}

#[test]
fn lost_initialization_reply_requires_a_positive_read_and_zero_budget_has_no_effect() {
    let mut store = MemoryStore {
        lose_cas_response_on: Some(1),
        ..MemoryStore::default()
    };
    ensure_object_namespace(&mut store, CONNECTION, NAMESPACE, TIMEOUT).unwrap();
    assert_eq!(store.cas_calls, 1);
    let mut unknown = MemoryStore {
        lose_cas_response_on: Some(1),
        fail_read_on: Some(2),
        ..MemoryStore::default()
    };
    assert_eq!(
        ensure_object_namespace(&mut unknown, CONNECTION, NAMESPACE, TIMEOUT),
        Err(CommitError::StoreFailure)
    );
    ensure_object_namespace(&mut unknown, CONNECTION, NAMESPACE, TIMEOUT).unwrap();
    assert_eq!(unknown.cas_calls, 1);
    let mut zero = MemoryStore::default();
    assert_eq!(
        ensure_object_namespace(&mut zero, CONNECTION, NAMESPACE, Duration::ZERO),
        Err(CommitError::StoreFailure)
    );
    assert_eq!((zero.read_calls, zero.cas_calls), (0, 0));
}

struct Scoped {
    inner: MemoryStore,
    namespace: String,
}
impl CommitControlPort for Scoped {
    fn object_namespace(&self) -> Option<&str> {
        Some(&self.namespace)
    }
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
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
    ) -> Result<CasResult, CommitError> {
        self.inner.compare_and_swap(path, expected, bytes, timeout)
    }
}

fn claim(store: &mut impl CommitControlPort) -> Result<(u64, u64), CommitError> {
    claim_run_with_manifest_inputs(
        store,
        CONNECTION,
        "run",
        "attempt",
        "owner",
        chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap(),
        LeasePolicy::new(
            Duration::from_secs(90),
            Duration::from_secs(10),
            Duration::from_secs(2),
            Duration::from_secs(300),
            Duration::from_secs(10),
        )
        .unwrap(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
    )
}

#[test]
fn claims_require_the_same_bound_store_and_preserve_ordinary_numeric_fences() {
    let mut scope = Scoped {
        inner: MemoryStore::default(),
        namespace: NAMESPACE.into(),
    };
    assert_eq!(claim(&mut scope), Err(CommitError::ManifestIntegrity));
    assert_eq!(scope.inner.cas_calls, 0);
    ensure_object_namespace(&mut scope.inner, CONNECTION, NAMESPACE, TIMEOUT).unwrap();
    assert_eq!(claim(&mut scope.inner), Err(CommitError::ManifestIntegrity));
    scope.namespace = "different".into();
    assert_eq!(claim(&mut scope), Err(CommitError::ManifestIntegrity));
    assert_eq!(scope.inner.cas_calls, 1);
    scope.namespace = NAMESPACE.into();
    let (_, fence) = claim(&mut scope).unwrap();
    assert_eq!(fence, 1);
    assert_eq!(
        pointer(&scope.inner).object_namespace.as_deref(),
        Some(NAMESPACE)
    );
    assert_eq!(
        pointer(&scope.inner).schema_version,
        POINTER_SCHEMA_VERSION_OBJECT_NAMESPACE
    );
}

#[test]
fn dropping_a_continuation_never_downgrades_namespace_authority() {
    let mut bound = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION_OBJECT_NAMESPACE,
        object_namespace: Some(NAMESPACE.into()),
        ..CommitPointer::empty()
    };
    bound.continuations.insert(
        "items".into(),
        ContinuationRef {
            key: "a".repeat(64),
            generation_id: "run-attempt".into(),
            attempts: vec![AttemptScope {
                run_id: "run".into(),
                attempt_id: "attempt".into(),
            }],
        },
    );
    bound.drop_continuation("items");
    assert!(bound.continuations.is_empty());
    assert_eq!(
        bound.schema_version,
        POINTER_SCHEMA_VERSION_OBJECT_NAMESPACE
    );
    assert!(bound.has_valid_schema_version());
}

#[test]
fn native_recovery_cannot_terminalize_a_bound_run_through_an_incompatible_store() {
    use crate::commit::{recover_before_run, recover_expired_run};
    let mut scope = Scoped {
        inner: MemoryStore::default(),
        namespace: NAMESPACE.into(),
    };
    ensure_object_namespace(&mut scope.inner, CONNECTION, NAMESPACE, TIMEOUT).unwrap();
    claim(&mut scope).unwrap();
    let before = scope.inner.objects.clone();
    let before_writes = (scope.inner.cas_calls, scope.inner.create_calls);
    let expired = chrono::DateTime::from_timestamp(1_700_000_120, 0).unwrap();
    assert_eq!(
        recover_expired_run(&mut scope.inner, CONNECTION, expired, TIMEOUT),
        Err(CommitError::ManifestIntegrity)
    );
    let failure = recover_before_run(&mut scope.inner, CONNECTION, expired).unwrap_err();
    assert_eq!(failure.safe_code(), "control_state_invalid");
    scope.namespace = "different-scope".into();
    let failure = recover_before_run(&mut scope, CONNECTION, expired).unwrap_err();
    assert_eq!(failure.safe_code(), "control_state_invalid");
    assert_eq!(scope.inner.objects, before);
    assert_eq!(
        (scope.inner.cas_calls, scope.inner.create_calls),
        before_writes
    );
    let active = pointer(&scope.inner);
    let generation = scope.inner.objects[PATH].generation;
    let terminal = crate::commit::ObjectRef {
        path: "invalid-on-purpose".into(),
        generation: 1,
        sha256: "a".repeat(64),
        bytes: 0,
        records: 0,
    };
    // The adapter-neutral publication boundary rejects a mismatched data
    // store before following records or attempting a pointer mutation.
    assert_eq!(
        crate::commit::compare_and_swap_external_publication(
            &mut scope.inner,
            PATH,
            active,
            generation,
            "run",
            "attempt",
            "owner",
            1,
            &[],
            &Default::default(),
            &terminal,
            TIMEOUT,
        ),
        Err(CommitError::ManifestIntegrity)
    );
    assert_eq!(scope.inner.objects, before);
    assert_eq!(
        (scope.inner.cas_calls, scope.inner.create_calls),
        before_writes
    );
    scope.namespace = NAMESPACE.into();
    recover_before_run(&mut scope, CONNECTION, expired).unwrap();
    let recovered = pointer(&scope.inner);
    assert!(recovered.active_run.is_none());
    assert_eq!(recovered.terminal_outcomes.len(), 1);
    assert_eq!(recovered.object_namespace.as_deref(), Some(NAMESPACE));
    assert_eq!(
        recovered.schema_version,
        POINTER_SCHEMA_VERSION_OBJECT_NAMESPACE
    );
    assert!(scope.inner.cas_calls > before_writes.0);
    assert!(scope.inner.create_calls > before_writes.1);
}
