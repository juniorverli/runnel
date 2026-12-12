use super::*;
use crate::destinations::{
    DestinationFlags, DestinationRegistration, ObjectDestinationContract, register,
    register_not_compiled_with_storage_contract,
};
use std::sync::Arc;

fn historical_inputs() -> crate::commit::ManifestInputs {
    crate::commit::test_manifest_inputs(vec!["items".into()])
}

#[test]
fn unavailable_object_writer_preserves_record_reads_without_advertising_operations() {
    let kind = "read-only-object-test";
    register_not_compiled_with_storage_contract(
        kind,
        "object-writer-test",
        None,
        Arc::new(ObjectDestinationContract::new(kind)),
        DestinationFlags {
            retries_expired_runs: true,
            ..DestinationFlags::default()
        },
    )
    .unwrap();
    let mut inputs = historical_inputs();
    inputs.destination_type = kind.into();
    inputs.destination_bucket = "memory://historical/data".into();
    assert!(crate::commit::manifest_inputs_complete(&inputs));
    assert!(crate::destinations::storage_contract(kind).is_some());
    assert!(crate::destinations::registered(kind).is_none());
    assert!(
        crate::destinations::capabilities(
            kind,
            crate::destinations::DestinationOperation::NativeRun
        )
        .is_none()
    );
    assert!(crate::destinations::specification(kind).is_none());
    assert_eq!(
        crate::destinations::object_uri(kind, &inputs.destination_bucket, "staging/part"),
        Some("memory://historical/data/staging/part".into())
    );
    // Disabling a writer must not change the durable expiry outcome: a
    // later capable build can still retry this logical run.
    let now = chrono::DateTime::from_timestamp(1_790_000_000, 0).unwrap();
    let timeout = std::time::Duration::from_secs(1);
    let mut store = crate::commit::MemoryStore::default();
    crate::commit::claim_run_with_manifest_inputs(
        &mut store,
        "reader",
        "run",
        "attempt",
        "worker",
        now,
        crate::commit::object_run_lease_policy(60).unwrap(),
        timeout,
        inputs.clone(),
    )
    .unwrap();
    let recovered = crate::commit::recover_expired_run(
        &mut store,
        "reader",
        now + chrono::Duration::seconds(100),
        timeout,
    )
    .unwrap()
    .unwrap();
    assert!(crate::commit::ended_by_expiry(&recovered));
    assert_eq!(recovered.configuration, inputs);
    inputs.destination_bucket = "invalid\nnamespace".into();
    assert!(!crate::commit::manifest_inputs_complete(&inputs));
}

#[test]
fn absolute_directories_are_written_one_way() {
    for good in ["/data/raw", "/a", "/tmp/runnel store/x-1", "/a.b/c"] {
        assert!(valid_absolute_directory(good), "{good}");
    }
    for bad in [
        "",
        "/",
        "relative",
        "./x",
        "../x",
        "/a/../b",
        "/a/./b",
        "/a//b",
        "/a/",
        "/a\\b",
        "/a\nb",
        "~/x",
        "file:///x",
    ] {
        assert!(!valid_absolute_directory(bad), "{bad:?}");
    }
    assert!(!valid_absolute_directory(&format!(
        "/{}",
        "a".repeat(MAX_DIRECTORY_PATH_BYTES)
    )));
}

struct Managed;
impl crate::destinations::DestinationContract for Managed {
    fn allowed_fields(&self) -> &'static [&'static str] {
        &["type"]
    }
    fn validate(
        &self,
        _: &serde_json::Value,
        _: &[crate::destinations::StreamSelection],
    ) -> Vec<crate::Diagnostic> {
        Vec::new()
    }
    fn load(
        &self,
        _: &serde_json::Value,
    ) -> Result<Arc<dyn crate::destinations::LoadedDestination>, crate::Diagnostic> {
        unreachable!("record validation only")
    }
}

#[test]
fn adapter_managed_data_has_no_object_namespace() {
    let kind = "managed-data-test";
    register(DestinationRegistration {
        destination_type: kind,
        contract: Arc::new(Managed),
        flags: DestinationFlags::default(),
        terminal_records: None,
    })
    .unwrap();
    let mut inputs = historical_inputs();
    inputs.destination_type = kind.into();
    inputs.destination_bucket.clear();
    assert!(crate::commit::manifest_inputs_complete(&inputs));
    inputs.destination_bucket = "memory://unexpected".into();
    assert!(!crate::commit::manifest_inputs_complete(&inputs));
    assert_eq!(
        crate::destinations::storage_requirements(kind)
            .unwrap()
            .data,
        DataStorage::AdapterManaged
    );
}
