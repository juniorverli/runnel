use super::*;
use crate::commit::{CasResult, MemoryStore, ObjectRef};

const TIMEOUT: Duration = Duration::from_secs(2);
const OLD_REF: &str = r#"{"path":"base/staging/conn/run/attempt/items/part-00000.avro","generation":9007199254740993,"sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","bytes":123,"records":2}"#;
const BINDING: &str = r#"{"schema_version":1,"namespace":"s3://fixture-bucket","path":"base/staging/conn/run/attempt/items/part-00000.avro","version":"opaque/Version+Id==","bytes":123,"sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}"#;

fn record() -> ImmutableObjectRevision {
    serde_json::from_str(BINDING).unwrap()
}

#[test]
fn historical_numeric_ref_and_new_binding_have_literal_exact_bytes() {
    let reference: ObjectRef = serde_json::from_str(OLD_REF).unwrap();
    assert_eq!(reference.generation, 9_007_199_254_740_993);
    assert_eq!(serde_json::to_string(&reference).unwrap(), OLD_REF);
    let revision = record();
    assert_eq!(encode(&revision).unwrap(), BINDING.as_bytes());
    assert_eq!(revision.version, "opaque/Version+Id==");
    assert_eq!(
        object_revision_record_path(&revision.namespace, &revision.path).unwrap(),
        "object-revisions/v1/5e8920b082225e6ff069557240aec1bed6cdea525ca93f1f4ca5e90ab1d60107.json"
    );
}

#[test]
fn path_is_length_delimited_and_namespaces_cannot_select_an_alias_locator() {
    assert_ne!(
        object_revision_record_path("ab", "c").unwrap(),
        object_revision_record_path("a", "bc").unwrap()
    );
    assert_eq!(
        object_revision_record_path("https://first.invalid/bucket", "key").unwrap(),
        object_revision_record_path("https://second.invalid/bucket", "key").unwrap()
    );
    let mut changed = record();
    let first = object_revision_record_path(&changed.namespace, &changed.path).unwrap();
    changed.version = "a-different-opaque-version".into();
    assert_eq!(
        object_revision_record_path(&changed.namespace, &changed.path).unwrap(),
        first
    );
}

#[test]
fn another_namespace_cannot_alias_the_same_path_or_rebind_its_generation() {
    let revision = record();
    let mut store = MemoryStore::default();
    let generation = bind_object_revision(&mut store, &revision, TIMEOUT).unwrap();
    let changed = ImmutableObjectRevision {
        namespace: "https://another.invalid/bucket".into(),
        ..revision.clone()
    };
    assert_eq!(
        read_object_revision(&mut store, &changed.namespace, &changed.path, TIMEOUT),
        Err(CommitError::ManifestIntegrity)
    );
    assert_eq!(
        bind_object_revision(&mut store, &changed, TIMEOUT),
        Err(CommitError::ManifestIntegrity)
    );
    assert_eq!(store.create_calls, 1);
    // Deletion/recreation at this SAME locator has a different real numeric
    // incarnation, even with identical bytes. An adapter must compare it.
    let key = object_revision_record_path(&revision.namespace, &revision.path).unwrap();
    store.objects.remove(&key);
    let replacement = bind_object_revision(&mut store, &revision, TIMEOUT).unwrap();
    assert_ne!(generation, replacement);
}

#[test]
fn actual_high_control_generation_survives_reopen_and_identical_rebind() {
    let mut store = MemoryStore {
        next_generation: u64::MAX - 2,
        ..MemoryStore::default()
    };
    let revision = record();
    assert_eq!(
        read_object_revision(&mut store, &revision.namespace, &revision.path, TIMEOUT),
        Ok(None)
    );
    let generation = bind_object_revision(&mut store, &revision, TIMEOUT).unwrap();
    assert_eq!(generation, u64::MAX - 1);
    assert_eq!(store.create_calls, 1);
    let mut reopened = MemoryStore {
        objects: store.objects.clone(),
        next_generation: store.next_generation,
        ..MemoryStore::default()
    };
    assert_eq!(
        read_object_revision(&mut reopened, &revision.namespace, &revision.path, TIMEOUT),
        Ok(Some((generation, revision.clone())))
    );
    assert_eq!(
        bind_object_revision(&mut reopened, &revision, TIMEOUT),
        Ok(generation)
    );
    assert_eq!(reopened.create_calls, 0);
    assert_eq!(reopened.next_generation, generation);
}

#[test]
fn lost_create_reply_requires_positive_exact_read_before_success() {
    let revision = record();
    let mut store = MemoryStore {
        lose_create_response_on: Some(1),
        ..MemoryStore::default()
    };
    assert_eq!(bind_object_revision(&mut store, &revision, TIMEOUT), Ok(1));
    assert_eq!(store.create_calls, 1);
    let mut unknown = MemoryStore {
        lose_create_response_on: Some(1),
        fail_read_on: Some(2),
        ..MemoryStore::default()
    };
    assert_eq!(
        bind_object_revision(&mut unknown, &revision, TIMEOUT),
        Err(CommitError::StoreFailure)
    );
    assert_eq!(unknown.create_calls, 1);
    assert_eq!(
        bind_object_revision(&mut unknown, &revision, TIMEOUT),
        Ok(1)
    );
    assert_eq!(unknown.create_calls, 1);
    let mut absent = MemoryStore {
        fail_create_on: Some(1),
        ..MemoryStore::default()
    };
    assert_eq!(
        bind_object_revision(&mut absent, &revision, TIMEOUT),
        Err(CommitError::StoreFailure)
    );
    assert!(absent.objects.is_empty());
}

#[test]
fn conflicting_version_size_or_digest_never_rebinds_the_path() {
    let revision = record();
    let mut store = MemoryStore::default();
    let generation = bind_object_revision(&mut store, &revision, TIMEOUT).unwrap();
    for changed in [
        ImmutableObjectRevision {
            version: "different".into(),
            ..revision.clone()
        },
        ImmutableObjectRevision {
            bytes: 124,
            ..revision.clone()
        },
        ImmutableObjectRevision {
            sha256: "b".repeat(64),
            ..revision.clone()
        },
    ] {
        assert_eq!(
            bind_object_revision(&mut store, &changed, TIMEOUT),
            Err(CommitError::ManifestIntegrity)
        );
        assert_eq!(
            read_object_revision(&mut store, &revision.namespace, &revision.path, TIMEOUT),
            Ok(Some((generation, revision.clone())))
        );
    }
    assert_eq!(store.create_calls, 1);
}

#[test]
fn malformed_noncanonical_and_wrong_scope_records_fail_closed() {
    let revision = record();
    let key = object_revision_record_path(&revision.namespace, &revision.path).unwrap();
    let mut invalid = Vec::new();
    for malformed in [
        ImmutableObjectRevision {
            schema_version: 2,
            ..revision.clone()
        },
        ImmutableObjectRevision {
            namespace: "wrong-store".into(),
            ..revision.clone()
        },
        ImmutableObjectRevision {
            path: "wrong-key".into(),
            ..revision.clone()
        },
        ImmutableObjectRevision {
            version: "".into(),
            ..revision.clone()
        },
        ImmutableObjectRevision {
            version: "contains\ncontrol".into(),
            ..revision.clone()
        },
        ImmutableObjectRevision {
            sha256: "not-a-digest".into(),
            ..revision.clone()
        },
    ] {
        // Serialize the malformed typed value directly, preserving canonical
        // field order so a different defect cannot hide each validation guard.
        invalid.push(serde_json::to_vec(&malformed).unwrap());
    }
    invalid.push(
        BINDING
            .replace("\"version\":\"opaque/Version+Id==\"", "\"version\":null")
            .into_bytes(),
    );
    invalid.push(
        BINDING
            .replace("\"bytes\":123", "\"bytes\":-1")
            .into_bytes(),
    );
    invalid.push(format!("{},\"unknown\":true}}", BINDING.trim_end_matches('}')).into_bytes());
    invalid.push(format!("{BINDING} ").into_bytes());
    invalid.push(format!("{},\"schema_version\":1}}", BINDING.trim_end_matches('}')).into_bytes());
    invalid.push(vec![b' '; MAX_IMMUTABLE_OBJECT_REVISION_BYTES + 1]);
    for bytes in invalid {
        let mut store = MemoryStore::default();
        store.objects.insert(
            key.clone(),
            VersionedObject {
                bytes,
                generation: 1,
            },
        );
        assert_eq!(
            read_object_revision(&mut store, &revision.namespace, &revision.path, TIMEOUT),
            Err(CommitError::ManifestIntegrity)
        );
        assert_eq!(store.create_calls, 0);
    }
    let mut store = MemoryStore::default();
    store.objects.insert(
        key,
        VersionedObject {
            bytes: BINDING.as_bytes().to_vec(),
            generation: 0,
        },
    );
    assert_eq!(
        read_object_revision(&mut store, &revision.namespace, &revision.path, TIMEOUT),
        Err(CommitError::ManifestIntegrity)
    );
}

#[test]
fn invalid_caller_identity_or_record_is_rejected_before_control_io() {
    for revision in [
        ImmutableObjectRevision {
            schema_version: 2,
            ..record()
        },
        ImmutableObjectRevision {
            namespace: "".into(),
            ..record()
        },
        ImmutableObjectRevision {
            path: "bad\0path".into(),
            ..record()
        },
        ImmutableObjectRevision {
            version: "x".repeat(MAX_VERSION_BYTES + 1),
            ..record()
        },
        ImmutableObjectRevision {
            sha256: "bad".into(),
            ..record()
        },
    ] {
        let mut store = MemoryStore::default();
        assert_eq!(
            bind_object_revision(&mut store, &revision, TIMEOUT),
            Err(CommitError::InvalidPreparedOutput)
        );
        assert_eq!((store.read_calls, store.create_calls), (0, 0));
    }
}

#[derive(Default)]
struct Observed {
    inner: MemoryStore,
    timeouts: Vec<Duration>,
    report_generation: Option<u64>,
    competing_record: Option<ImmutableObjectRevision>,
}

impl CommitControlPort for Observed {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.timeouts.push(timeout);
        self.inner.read(path, timeout)
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.timeouts.push(timeout);
        if let Some(winner) = self.competing_record.take() {
            self.inner
                .create_immutable(path, encode(&winner)?, timeout)?;
            return Err(CommitError::StoreFailure);
        }
        let generation = self.inner.create_immutable(path, bytes, timeout)?;
        Ok(self.report_generation.unwrap_or(generation))
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.timeouts.push(timeout);
        self.inner.compare_and_swap(path, expected, bytes, timeout)
    }
}

#[test]
fn simultaneous_identical_binding_reconciles_but_different_version_does_not() {
    let revision = record();
    let mut same = Observed {
        competing_record: Some(revision.clone()),
        ..Observed::default()
    };
    assert_eq!(bind_object_revision(&mut same, &revision, TIMEOUT), Ok(1));
    let mut different = Observed {
        competing_record: Some(ImmutableObjectRevision {
            version: "other".into(),
            ..revision.clone()
        }),
        ..Observed::default()
    };
    assert_eq!(
        bind_object_revision(&mut different, &revision, TIMEOUT),
        Err(CommitError::ManifestIntegrity)
    );
    assert_eq!(different.inner.create_calls, 1);
}

#[test]
fn create_acknowledgement_must_match_a_nonzero_readback_generation() {
    for reported in [0, 2] {
        let mut store = Observed {
            report_generation: Some(reported),
            ..Observed::default()
        };
        assert_eq!(
            bind_object_revision(&mut store, &record(), TIMEOUT),
            Err(CommitError::ManifestIntegrity)
        );
    }
}

#[test]
fn one_timeout_is_shared_and_zero_timeout_performs_no_effect() {
    let mut store = Observed::default();
    assert_eq!(
        bind_object_revision(&mut store, &record(), Duration::ZERO),
        Err(CommitError::StoreFailure)
    );
    assert!(store.timeouts.is_empty());
    assert_eq!(bind_object_revision(&mut store, &record(), TIMEOUT), Ok(1));
    assert_eq!(store.timeouts.len(), 3);
    assert!(
        store
            .timeouts
            .iter()
            .all(|timeout| !timeout.is_zero() && *timeout <= TIMEOUT)
    );
    assert!(store.timeouts.windows(2).all(|pair| pair[1] <= pair[0]));
}

#[test]
fn binding_creation_does_not_replace_numeric_pointer_authority_or_allow_aba() {
    let mut store = MemoryStore::default();
    let first = store
        .create_immutable("pointer", b"same".to_vec(), TIMEOUT)
        .unwrap();
    let binding = bind_object_revision(&mut store, &record(), TIMEOUT).unwrap();
    assert_ne!(first, binding);
    assert_eq!(
        store.read("pointer", TIMEOUT).unwrap().unwrap().generation,
        first
    );
    let CasResult::Written { generation: second } = store
        .compare_and_swap("pointer", Some(first), b"same".to_vec(), TIMEOUT)
        .unwrap()
    else {
        panic!("current numeric incarnation must match")
    };
    assert_ne!(first, second);
    assert_eq!(
        store.compare_and_swap("pointer", Some(first), b"same".to_vec(), TIMEOUT),
        Ok(CasResult::Conflict)
    );
    assert_eq!(
        read_object_revision(&mut store, &record().namespace, &record().path, TIMEOUT)
            .unwrap()
            .unwrap()
            .0,
        binding
    );
}
