//! The real object planner/coordinator with a destination name and namespace
//! that no cloud provider owns; all execution effects use the existing ports.
#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
use super::*;
use crate::destinations::{DestinationFlags, DestinationRegistration, ObjectDestinationContract};
use crate::fixture_connection;

#[cfg(feature = "airbyte-import")]
#[test]
fn registered_neutral_objects_load_commit_and_reuse_without_provider_names() {
    crate::destinations::register(DestinationRegistration {
        destination_type: "memory-objects",
        contract: Arc::new(ObjectDestinationContract::new("memory-objects")),
        flags: DestinationFlags {
            retries_expired_runs: true,
            ..DestinationFlags::default()
        },
        terminal_records: None,
    })
    .unwrap();
    let directory =
        std::env::temp_dir().join(format!("runnel-neutral-objects-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let (mut source, connection) = documents();
    source["version"] = json!("7.28.0");
    let destination = json!({
        "type":"memory-objects", "bucket":"memory://fixture/data", "format":"avro",
        "write_mode":"overwrite", "schema":{"type":"object","properties":{"id":{"type":"integer"}}}
    });
    for (name, value) in [
        ("source.json", source),
        ("connection.json", connection),
        ("destination.json", destination),
    ] {
        std::fs::write(directory.join(name), serde_json::to_vec(&value).unwrap()).unwrap();
    }
    let loaded = fixture_connection::load(
        &directory.join("source.json"),
        &directory.join("connection.json"),
        &directory.join("destination.json"),
    )
    .unwrap();
    assert_eq!(loaded.destination_type, "memory-objects");
    assert!(loaded.external_destination.is_none());
    assert_eq!(
        loaded.plan.destination().unwrap().bucket,
        "memory://fixture/data"
    );
    let mut store = CommitStore::default();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    let mut secrets = Secrets::default();
    let mut clock = Time::default();
    let policy = crate::commit::object_run_lease_policy(60).unwrap();
    let (manifest, reused) = crate::commit::run_object_with_ports(
        &loaded,
        "neutral-run",
        "neutral-attempt",
        "worker",
        &Limits::default(),
        |_| {
            Ok(PairRunSink {
                run_id: "neutral-run".into(),
                attempt_id: "neutral-attempt".into(),
                records: Vec::new(),
                fail_finish: false,
            })
        },
        &mut store,
        &mut http,
        &mut secrets,
        &mut clock,
        &NeverCancelled,
        policy,
    )
    .unwrap();
    assert!(!reused);
    assert_eq!(manifest.status, crate::commit::TerminalStatus::Succeeded);
    assert_eq!(manifest.counts.records, 1);
    assert_eq!(
        manifest.configuration.destination_bucket,
        "memory://fixture/data"
    );
    assert_eq!(
        manifest.outputs[0].uri,
        "memory://fixture/data/staging/test/neutral-run/neutral-attempt/stream-00000/part.avro"
    );
    let (again, reused) = crate::commit::run_object_with_ports::<PairRunSink>(
        &loaded,
        "neutral-run",
        "retry-attempt",
        "worker",
        &Limits::default(),
        |_| panic!("a delivered invocation must reuse its terminal publication"),
        &mut store,
        &mut http,
        &mut secrets,
        &mut clock,
        &NeverCancelled,
        policy,
    )
    .unwrap();
    assert!(reused);
    assert_eq!(again, manifest);
    assert_eq!(http.requests.len(), 1);
    assert!(secrets.calls.is_empty());
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn low_level_object_compiler_retains_the_historical_serialized_destination_default() {
    use crate::destinations::DestinationContract;
    let (source, connection) = documents();
    let configuration = json!({"type":"fixture", "bucket":"test-bucket", "format":"avro", "write_mode":"overwrite",
        "schema":{"type":"object","properties":{"id":{"type":"integer"}}}});
    let object = ObjectDestinationContract::new("fixture")
        .load(&configuration)
        .unwrap()
        .object_configuration()
        .unwrap();
    let plan = crate::execution::compile::compile_with_mapper(
        &source,
        &connection,
        Some(object.mapper),
        Some(object.config),
    )
    .unwrap();
    let mut legacy = serde_json::to_value(&plan.manifest_inputs).unwrap();
    legacy.as_object_mut().unwrap().remove("destination_type");
    let legacy: crate::commit::ManifestInputs = serde_json::from_value(legacy).unwrap();
    assert_eq!(legacy.destination_type, "gcs");
    assert_eq!(
        plan.manifest_inputs.destination_type,
        legacy.destination_type
    );
}
