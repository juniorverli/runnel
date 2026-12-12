use super::*;
use crate::commit::tests::{MemoryStore, lease_policy, now, test_manifest_inputs};
use crate::commit::{claim_run_with_manifest_inputs, record_secret_versions};
use std::collections::BTreeMap;

#[test]
fn claim_persists_destination_pin_atomically_before_preparation() {
    let mut store = MemoryStore::default();
    let timeout = Duration::from_secs(1);
    let version = "projects/local/secrets/destination/versions/4";
    let pins = BTreeMap::from([("dest".to_owned(), version.to_owned())]);
    let mut history = super::super::HistoryReadContext::new(timeout, None);
    super::super::claim_run_with_initial_secret_versions_with_history(
        &mut store,
        "conn",
        "run",
        "attempt",
        "owner",
        now(),
        lease_policy(),
        timeout,
        test_manifest_inputs(vec!["items".into()]),
        &pins,
        &mut history,
    )
    .unwrap();
    // Simulate interruption immediately after the claim CAS, before preflight or
    // any later fenced audit write. Recovery can still select the exact pin.
    assert_eq!(
        pending_destination_secret_version(
            &mut store,
            "conn",
            "gcs",
            "dest",
            "projects/local/secrets/destination/versions/latest",
            None,
            timeout,
        ),
        Ok(Some(version.to_owned()))
    );
    let pointer =
        decode_pointer(&store.objects["connections/conn/commit-pointer.json"].bytes).unwrap();
    assert_eq!(pointer.active_run.unwrap().resolved_secret_versions, pins);
}

#[test]
fn pending_destination_pin_is_exact_and_missing_active_pin_fails_closed() {
    let mut store = MemoryStore::default();
    let timeout = Duration::from_secs(1);
    let reference = "projects/local/secrets/destination/versions/latest";
    let version = "projects/local/secrets/destination/versions/4";
    let lookup = |store: &mut MemoryStore, kind, reference| {
        pending_destination_secret_version(store, "conn", kind, "dest", reference, None, timeout)
    };
    assert_eq!(lookup(&mut store, "gcs", reference), Ok(None));
    let (generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "run",
        "attempt",
        "owner",
        now(),
        lease_policy(),
        timeout,
        test_manifest_inputs(vec!["items".into()]),
    )
    .unwrap();
    assert_eq!(
        lookup(&mut store, "gcs", reference),
        Err(CommitError::ManifestIntegrity)
    );
    record_secret_versions(
        &mut store,
        "conn",
        generation,
        "owner",
        fence,
        now(),
        &BTreeMap::from([("dest".to_owned(), version.to_owned())]),
        timeout,
    )
    .unwrap();
    assert_eq!(
        lookup(&mut store, "gcs", reference),
        Ok(Some(version.into()))
    );
    assert_eq!(
        lookup(&mut store, "s3", reference),
        Err(CommitError::ManifestIntegrity)
    );
    assert_eq!(
        lookup(
            &mut store,
            "gcs",
            "projects/local/secrets/other/versions/latest"
        ),
        Err(CommitError::ManifestIntegrity)
    );
    assert_eq!(
        lookup(
            &mut store,
            "gcs",
            "projects/local/secrets/destination/versions/3"
        ),
        Err(CommitError::ManifestIntegrity)
    );
    assert_eq!(
        pending_destination_secret_version(
            &mut store,
            "conn",
            "gcs",
            "dest",
            reference,
            Some("https://fixture.invalid/bucket"),
            timeout
        ),
        Err(CommitError::ManifestIntegrity)
    );
}

#[test]
fn recovery_refuses_a_replaced_or_unpinned_active_attempt_before_writes() {
    for replacement in [Some("projects/local/secrets/destination/versions/5"), None] {
        let mut store = MemoryStore::default();
        let timeout = Duration::from_secs(1);
        let reference = "projects/local/secrets/destination/versions/latest";
        let version = "projects/local/secrets/destination/versions/4";
        let (generation, fence) = claim_run_with_manifest_inputs(
            &mut store,
            "conn",
            "run",
            "attempt",
            "owner",
            now(),
            lease_policy(),
            timeout,
            test_manifest_inputs(vec!["items".into()]),
        )
        .unwrap();
        record_secret_versions(
            &mut store,
            "conn",
            generation,
            "owner",
            fence,
            now(),
            &BTreeMap::from([("dest".into(), version.into())]),
            timeout,
        )
        .unwrap();
        assert_eq!(
            pending_destination_secret_version(
                &mut store, "conn", "gcs", "dest", reference, None, timeout
            )
            .unwrap(),
            Some(version.into())
        );
        let path = "connections/conn/commit-pointer.json";
        let object = store.objects.get_mut(path).unwrap();
        let mut pointer = decode_pointer(&object.bytes).unwrap();
        let active = pointer.active_run.as_mut().unwrap();
        active.run_id = "other".into();
        active.attempt_id = "other-attempt".into();
        active.resolved_secret_versions.clear();
        if let Some(version) = replacement {
            active
                .resolved_secret_versions
                .insert("dest".into(), version.into());
        }
        object.generation += 1;
        object.bytes = serde_json::to_vec(&pointer).unwrap();
        let before = object.bytes.clone();
        let writes = (store.create_calls, store.cas_calls);
        let pin = crate::execution::DestinationSecretPin::new("dest", reference, version).unwrap();
        let mut history = super::super::HistoryReadContext::new(timeout, None);
        let result = super::super::recovery::recover_expired_run_guarded_with_history(
            &mut store,
            "conn",
            now() + chrono::Duration::minutes(10),
            timeout,
            &mut history,
            Some(("gcs", &[pin])),
            None,
        );
        assert_eq!(result, Err(CommitError::ManifestIntegrity));
        assert_eq!((store.create_calls, store.cas_calls), writes);
        assert_eq!(store.objects[path].bytes, before);
    }
}
