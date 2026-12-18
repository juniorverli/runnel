//! The commit protocol's lease, fencing and idle-run rules, run on the local store. The protocol
//! is the core's and does not know the store; these tests show that what it relies on holds for a
//! directory: two runs racing for one pipeline have one winner even through separate handles,
//! an expired lease is recovered and its owner fenced out, and an idle run changes only the epoch.
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Barrier};
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use runnel_core::commit::{
    CURSOR_STATE_SCHEMA_VERSION, CommitControlPort, CommitError, CommitPointer, CursorCheckpoint,
    CursorIdentity, CursorStateKind, LeasePolicy, MANIFEST_INPUTS_SCHEMA_VERSION, ManifestInputs,
    ObjectRef, PreparedStream, SourceSyncMode, WriteMode, claim_run_with_manifest_inputs,
    commit_selected_streams, commit_selected_streams_or_release_idle, ended_by_expiry,
    pointer_path, recover_expired_run, renew_run,
};
use runnel_core::execution::ObjectPort;
use runnel_core::mapping::OutputIdentity;
use runnel_local::LocalObjectStore;

const T: Duration = Duration::from_secs(30);

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "runnel-local-protocol-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path.canonicalize().unwrap())
    }

    fn store(&self) -> LocalObjectStore {
        LocalObjectStore::new(self.0.join("store")).unwrap()
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn start() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-11-20T12:00:00Z")
        .unwrap()
        .to_utc()
}

fn policy() -> LeasePolicy {
    LeasePolicy::new(
        Duration::from_secs(30),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(300),
        Duration::from_secs(10),
    )
    .unwrap()
}

fn inputs(dir: &Dir) -> ManifestInputs {
    runnel_local::register_local().unwrap();
    ManifestInputs {
        schema_version: MANIFEST_INPUTS_SCHEMA_VERSION,
        source_sha256: "a".repeat(64),
        source_semantic_sha256: "b".repeat(64),
        pipeline_sha256: "c".repeat(64),
        pipeline_semantic_sha256: "d".repeat(64),
        destination_sha256: "e".repeat(64),
        destination_semantic_sha256: "f".repeat(64),
        source_type: Some(runnel_core::sources::SourceType::API.as_str().into()),
        destination_type: "local".into(),
        destination_bucket: dir.0.join("store").to_string_lossy().into_owned(),
        selected_streams: 1,
        selected_stream_names: vec!["items".into()],
        runtime_execution_id: None,
    }
}

fn claim(
    store: &mut LocalObjectStore,
    dir: &Dir,
    pipeline: &str,
    run: &str,
    owner: &str,
    now: DateTime<Utc>,
) -> Result<(u64, u64), CommitError> {
    claim_run_with_manifest_inputs(
        store,
        pipeline,
        run,
        &format!("{run}-attempt"),
        owner,
        now,
        policy(),
        T,
        inputs(dir),
    )
}

fn pointer(store: &mut LocalObjectStore, pipeline: &str) -> CommitPointer {
    let object = store
        .read(&pointer_path(pipeline), T)
        .unwrap()
        .expect("the pointer exists");
    serde_json::from_slice(&object.bytes).unwrap()
}

#[test]
fn two_runs_racing_for_one_pipeline_have_one_winner_through_separate_handles() {
    let dir = Dir::new("race");
    let root = dir.0.join("store");
    let inputs = inputs(&dir);
    for round in 0..30 {
        let pipeline = format!("conn-{round}");
        let barrier = Arc::new(Barrier::new(2));
        let racers: Vec<_> = ["a", "b"]
            .into_iter()
            .map(|name| {
                let (root, barrier, inputs, pipeline) = (
                    root.clone(),
                    barrier.clone(),
                    inputs.clone(),
                    pipeline.clone(),
                );
                std::thread::spawn(move || {
                    // Each racer opens its own handle on the directory, as another process would.
                    let mut store = LocalObjectStore::new(root).unwrap();
                    barrier.wait();
                    claim_run_with_manifest_inputs(
                        &mut store,
                        &pipeline,
                        &format!("run-{name}"),
                        &format!("attempt-{name}"),
                        &format!("worker-{name}"),
                        start(),
                        policy(),
                        T,
                        inputs,
                    )
                })
            })
            .collect();
        let results: Vec<_> = racers.into_iter().map(|r| r.join().unwrap()).collect();
        let winners = results.iter().filter(|result| result.is_ok()).count();
        assert_eq!(winners, 1, "round {round}: {results:?}");
        for loser in results.iter().filter_map(|result| result.as_ref().err()) {
            assert!(
                matches!(
                    loser,
                    CommitError::LeaseAlreadyHeld | CommitError::ConcurrentModification
                ),
                "round {round}: {loser:?}"
            );
        }
        let mut store = dir.store();
        let held = pointer(&mut store, &pipeline)
            .active_run
            .expect("one active run");
        assert!(held.run_id == "run-a" || held.run_id == "run-b");
        assert_eq!(held.fence, 1);
    }
}

#[test]
fn a_held_lease_refuses_a_second_run_and_a_renewal_extends_it() {
    let dir = Dir::new("held");
    let mut store = dir.store();
    let (generation, fence) = claim(&mut store, &dir, "conn", "r1", "worker-a", start()).unwrap();
    assert_eq!(fence, 1);
    let mut other = dir.store();
    assert_eq!(
        claim(&mut other, &dir, "conn", "r2", "worker-b", start()),
        Err(CommitError::LeaseAlreadyHeld)
    );
    let later = start() + ChronoDuration::seconds(10);
    let renewed = renew_run(
        &mut store,
        "conn",
        generation,
        "worker-a",
        fence,
        later,
        policy(),
        T,
    )
    .unwrap();
    assert!(renewed > generation);
    // The old generation no longer matches, so a stale renewal cannot overwrite the new one.
    assert_eq!(
        renew_run(
            &mut other,
            "conn",
            generation,
            "worker-a",
            fence,
            later,
            policy(),
            T
        ),
        Err(CommitError::ConcurrentModification)
    );
    let held = pointer(&mut other, "conn").active_run.unwrap();
    assert_eq!(held.owner, "worker-a");
    assert!(held.lease_deadline > start() + ChronoDuration::seconds(30));
}

#[test]
fn an_expired_lease_is_recovered_and_its_owner_is_fenced_out() {
    let dir = Dir::new("expiry");
    let mut store = dir.store();
    let (generation, fence) = claim(&mut store, &dir, "conn", "r1", "worker-a", start()).unwrap();
    let expired = start() + ChronoDuration::seconds(100);
    // An expired attempt is not taken over by a claim: it is reconciled first.
    let mut other = dir.store();
    assert_eq!(
        claim(&mut other, &dir, "conn", "r2", "worker-b", expired),
        Err(CommitError::LeaseExpired)
    );
    let recovered = recover_expired_run(&mut other, "conn", expired, T)
        .unwrap()
        .expect("the expired attempt is terminalized");
    assert!(ended_by_expiry(&recovered));
    assert_eq!(recovered.run_id, "r1");
    let (new_generation, new_fence) =
        claim(&mut other, &dir, "conn", "r2", "worker-b", expired).unwrap();
    assert!(new_fence > fence, "the new owner has a higher fence");
    assert!(new_generation > generation);
    // The old owner cannot renew, and cannot commit under its old fence.
    let renewal = renew_run(
        &mut store,
        "conn",
        generation,
        "worker-a",
        fence,
        expired,
        policy(),
        T,
    );
    assert!(
        matches!(
            renewal,
            Err(CommitError::FencedOwner
                | CommitError::LeaseExpired
                | CommitError::ConcurrentModification)
        ),
        "{renewal:?}"
    );
    let mut stale = stream("r1", &[], Some(generation));
    stale.attempt_id = "r1-attempt".into();
    let commit = commit_selected_streams(&mut store, vec![stale], "worker-a", fence, expired, T);
    assert!(
        matches!(
            commit,
            Err(CommitError::FencedOwner
                | CommitError::LeaseExpired
                | CommitError::ConcurrentModification)
        ),
        "{commit:?}"
    );
    let held = pointer(&mut store, "conn").active_run.unwrap();
    assert_eq!((held.owner.as_str(), held.fence), ("worker-b", new_fence));
}

fn checkpoint() -> CursorCheckpoint {
    CursorCheckpoint {
        boundary_records: Default::default(),
        http_validators: None,
        schema_version: CURSOR_STATE_SCHEMA_VERSION,
        kind: CursorStateKind::Datetime,
        identity: CursorIdentity {
            manifest_version: "v1".into(),
            manifest_sha256: "b".repeat(64),
            cursor_definition_sha256: "cursor-a".into(),
            cursor_meaning: None,
            accepts: None,
        },
        sync_mode: SourceSyncMode::Incremental,
        value: serde_json::json!("2026-11-19"),
        previous: None,
    }
}

/// An incremental append stream of `run` that committed `objects`.
fn stream(run: &str, objects: &[ObjectRef], generation: Option<u64>) -> PreparedStream {
    PreparedStream {
        source_schema_observation: None,
        pipeline_id: "conn".into(),
        run_id: run.into(),
        attempt_id: format!("{run}-attempt"),
        stream: "items".into(),
        identity: OutputIdentity {
            schema: "1".repeat(64),
            format: "2".repeat(64),
        },
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::Incremental,
        cursor_checkpoint: Some(checkpoint()),
        expected_pointer_generation: generation,
        objects: objects.to_vec(),
        evolves_from: None,
        windows_remaining: false,
        partition_states_evicted: 0,
        dedup_delta: false,
        kept_objects: Vec::new(),
    }
}

#[test]
fn an_idle_run_leaves_the_pointer_unchanged_but_for_its_epoch() {
    let dir = Dir::new("idle");
    let mut store = dir.store();
    // A committed run with one staged object and a cursor.
    let bytes = b"rows".to_vec();
    let generation = store
        .put(
            "staging/conn/seed/seed-attempt/part-00000.avro",
            bytes.clone(),
            T,
        )
        .unwrap();
    let object = ObjectRef {
        path: "staging/conn/seed/seed-attempt/part-00000.avro".into(),
        generation,
        sha256: runnel_core::digest::sha256_hex(&bytes),
        bytes: bytes.len() as u64,
        records: 1,
    };
    let (claimed, fence) = claim(&mut store, &dir, "conn", "seed", "worker", start()).unwrap();
    let mut seed = stream("seed", &[object], Some(claimed));
    seed.attempt_id = "seed-attempt".into();
    commit_selected_streams(&mut store, vec![seed], "worker", fence, start(), T).unwrap();
    let before = pointer(&mut store, "conn");
    assert!(before.active_run.is_none());

    // A run that staged nothing and saw the same cursor.
    let later = start() + ChronoDuration::seconds(60);
    let (claimed, fence) = claim(&mut store, &dir, "conn", "idle", "worker", later).unwrap();
    let before_claim_epoch = before.fencing_epoch;
    let receipt = commit_selected_streams_or_release_idle(
        &mut store,
        vec![stream("idle", &[], Some(claimed))],
        "worker",
        fence,
        &|| later,
        T,
        || false,
        None,
        None,
        BTreeMap::new(),
    )
    .unwrap();
    assert!(receipt.idle.expect("an idle run").idle.is_some());
    let mut other = dir.store();
    let mut after = pointer(&mut other, "conn");
    assert!(after.active_run.is_none(), "the lease is released");
    assert_eq!(after.fencing_epoch, before_claim_epoch + 1);
    after.fencing_epoch = before.fencing_epoch;
    assert_eq!(after, before, "nothing but the epoch changed");
    // No record was written for the idle run.
    let records = runnel_local::LocalObjectStore::list(&other, "commits/conn/idle", T).unwrap();
    assert!(records.is_empty(), "{records:?}");
}
