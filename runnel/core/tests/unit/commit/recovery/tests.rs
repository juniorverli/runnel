use super::*;
use crate::commit::lease::cursor_boundary_digest;
use crate::commit::pointer::read_pointer;
use crate::commit::tests::*;
use crate::commit::*;
use chrono::Duration as ChronoDuration;
use std::collections::BTreeMap;

#[test]
fn prepare_failure_keeps_previous_view_and_publishes_failed_outcome() {
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    commit_for_test(
        &mut store,
        prepared(
            "seed",
            "items",
            WriteMode::Append,
            "staging/conn/seed/attempt/part.avro",
        ),
        timeout,
    )
    .unwrap();
    let pointer_path = "pipelines/conn/commit-pointer.json";
    let before: CommitPointer = serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
    store.fail_create_on = Some(store.create_calls + 1);
    assert_eq!(
        commit_for_test(
            &mut store,
            prepared(
                "r1",
                "items",
                WriteMode::Append,
                "staging/conn/r1/attempt/part.avro"
            ),
            timeout
        ),
        Err(CommitError::StoreFailure)
    );
    let after: CommitPointer = serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
    assert_eq!(after.streams, before.streams);
    assert_eq!(after.cursor_states, before.cursor_states);
    assert!(after.active_run.is_none());
    let outcome: TerminalOutcome =
        serde_json::from_slice(&store.objects[&after.terminal_outcomes.last().unwrap().path].bytes)
            .unwrap();
    assert_eq!(outcome.status, TerminalStatus::Failed);
}

#[test]
fn fenced_failure_publishes_terminal_status_without_advancing_views_or_state() {
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    commit_for_test(
        &mut store,
        prepared(
            "seed",
            "items",
            WriteMode::Append,
            "staging/conn/seed/attempt/part.avro",
        ),
        timeout,
    )
    .unwrap();
    let before: CommitPointer =
        serde_json::from_slice(&store.objects["pipelines/conn/commit-pointer.json"].bytes).unwrap();
    let (generation, fence) = claim_run(
        &mut store,
        "conn",
        "r1",
        "a1",
        "worker-a",
        now(),
        lease_policy(),
        timeout,
    )
    .unwrap();
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["pipelines/conn/commit-pointer.json"].bytes).unwrap();
    assert_eq!(pointer.streams, before.streams);
    assert_eq!(pointer.cursor_states, before.cursor_states);
    finish_failed_run(
        &mut store,
        "conn",
        "r1",
        "a1",
        "worker-a",
        fence,
        now(),
        TerminalStatus::Failed,
        Some("execution_failed"),
        timeout,
    )
    .unwrap();
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["pipelines/conn/commit-pointer.json"].bytes).unwrap();
    assert!(pointer.active_run.is_none());
    assert_eq!(pointer.streams, before.streams);
    assert_eq!(
        pointer.terminal_outcomes.len(),
        before.terminal_outcomes.len() + 1
    );
    let outcome: TerminalOutcome = serde_json::from_slice(
        &store.objects[&pointer.terminal_outcomes.last().unwrap().path].bytes,
    )
    .unwrap();
    assert_eq!(outcome.safe_error_code.as_deref(), Some("execution_failed"));
    assert!(generation > 0);
    assert_eq!(
        finish_failed_run(
            &mut store,
            "conn",
            "r1",
            "a1",
            "worker-a",
            fence,
            now(),
            TerminalStatus::Failed,
            Some("execution_failed"),
            timeout
        ),
        Err(CommitError::FencedOwner)
    );
}

#[test]
fn recovery_materializes_a_success_committed_before_process_crash() {
    let mut store = MemoryStore::default();
    let prepared = prepared(
        "r1",
        "items",
        WriteMode::Append,
        "staging/conn/r1/attempt/part.avro",
    );
    commit_for_test(&mut store, prepared, std::time::Duration::from_secs(1)).unwrap();
    let recovered =
        recover_expired_run(&mut store, "conn", now(), std::time::Duration::from_secs(1))
            .unwrap()
            .unwrap();
    assert_eq!(recovered.status, TerminalStatus::Succeeded);
    assert_eq!(recovered.run_id, "r1");
    assert!(store.objects.contains_key("runs/conn/r1.json"));
}

#[test]
fn recovery_rejects_an_unsupported_pointer_schema_without_mutating_it() {
    let mut store = MemoryStore::default();
    let mut pointer = CommitPointer::empty();
    pointer.schema_version += 1;
    store.next_generation = 1;
    let bytes = serde_json::to_vec(&pointer).unwrap();
    store.objects.insert(
        "pipelines/conn/commit-pointer.json".into(),
        VersionedObject {
            bytes: bytes.clone(),
            generation: 1,
        },
    );
    assert_eq!(
        recover_expired_run(
            &mut store,
            "conn",
            now() + ChronoDuration::days(1),
            std::time::Duration::from_secs(1)
        ),
        Err(CommitError::InvalidPointer)
    );
    assert_eq!(
        store.objects["pipelines/conn/commit-pointer.json"].bytes,
        bytes
    );
    assert_eq!(store.cas_calls, 0);
}

#[test]
fn recovery_rejects_a_preexisting_outcome_that_disagrees_with_active_run_metadata() {
    let mut store = MemoryStore::default();
    let created = now();
    let inputs = test_manifest_inputs(vec!["items".into()]);
    claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "r2",
        "att2",
        "worker",
        created,
        lease_policy(),
        std::time::Duration::from_secs(1),
        inputs.clone(),
    )
    .unwrap();
    let mut mismatched_inputs = inputs;
    mismatched_inputs.pipeline_sha256 = "9".repeat(64);
    let outcome = TerminalOutcome {
        source_schema_observations: Default::default(),
        schema_version: POINTER_SCHEMA_VERSION,
        pipeline_id: "conn".into(),
        run_id: "r2".into(),
        attempt_id: "att2".into(),
        status: TerminalStatus::Cancelled,
        finished_at: created,
        created_at: Some(created),
        manifest_inputs: mismatched_inputs,
        cursor_boundaries: BTreeMap::new(),
        safe_error_code: Some("cancelled".into()),
        http_error: None,
        execution_failure: None,
        step_failure: None,
        resolved_secret_versions: BTreeMap::new(),
        ended_by_expiry: false,
    };
    store
        .create_immutable(
            "outcomes/conn/r2/att2.json",
            serde_json::to_vec(&outcome).unwrap(),
            std::time::Duration::from_secs(1),
        )
        .unwrap();
    assert_eq!(
        recover_expired_run(
            &mut store,
            "conn",
            created + ChronoDuration::seconds(31),
            std::time::Duration::from_secs(1)
        ),
        Err(CommitError::InvalidManifest)
    );
    let pointer = read_pointer(&mut store, "conn", std::time::Duration::from_secs(1)).unwrap();
    assert!(pointer.active_run.is_some());
    assert!(pointer.terminal_outcomes.is_empty());
}

#[test]
fn expired_recovery_creates_one_abandoned_outcome_and_never_promotes_prepared_success() {
    let mut store = MemoryStore::default();
    let created = now();
    let inputs = test_manifest_inputs(vec!["items".into()]);
    let mut pointer = CommitPointer::empty();
    let lower_boundary = checkpoint("private-lower-boundary");
    pointer
        .cursor_states
        .insert("items".into(), lower_boundary.clone());
    store.next_generation = 1;
    store.objects.insert(
        "pipelines/conn/commit-pointer.json".into(),
        VersionedObject {
            bytes: serde_json::to_vec(&pointer).unwrap(),
            generation: 1,
        },
    );
    claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "r2",
        "att2",
        "worker",
        created,
        lease_policy(),
        std::time::Duration::from_secs(1),
        inputs.clone(),
    )
    .unwrap();
    let mut pointer = read_pointer(&mut store, "conn", std::time::Duration::from_secs(1)).unwrap();
    pointer
        .active_run
        .as_mut()
        .unwrap()
        .source_schema_observations
        .insert(
            "items".into(),
            crate::execution::SourceSchemaObservation {
                examined: 5,
                matching: 3,
                mismatching: 2,
            },
        );
    store
        .objects
        .get_mut("pipelines/conn/commit-pointer.json")
        .unwrap()
        .bytes = serde_json::to_vec(&pointer).unwrap();
    // An unreferenced prepared success is not a terminal decision.
    store
        .create_immutable(
            "commits/conn/r2/att2.json",
            b"prepared-success".to_vec(),
            std::time::Duration::from_secs(1),
        )
        .unwrap();
    store.conflict_on_cas = Some(store.cas_calls + 1);
    let manifest = recover_expired_run(
        &mut store,
        "conn",
        created + ChronoDuration::seconds(31),
        std::time::Duration::from_secs(1),
    )
    .unwrap()
    .unwrap();
    assert_eq!(manifest.status, TerminalStatus::Failed);
    assert_eq!(
        manifest.source_schema_observations["items"],
        crate::execution::SourceSchemaObservation {
            examined: 5,
            matching: 3,
            mismatching: 2
        }
    );
    assert_eq!(manifest.configuration, inputs);
    assert_eq!(
        manifest.cursor_boundaries["items"],
        cursor_boundary_digest(&lower_boundary).unwrap()
    );
    assert!(
        !serde_json::to_string(&manifest)
            .unwrap()
            .contains("private-lower-boundary")
    );
    assert!(
        store.cas_calls >= 3,
        "recovery should retry the injected conflict"
    );
    let pointer = read_pointer(&mut store, "conn", std::time::Duration::from_secs(1)).unwrap();
    assert!(pointer.active_run.is_none());
    assert_eq!(pointer.terminal_outcomes.len(), 1);
    assert!(pointer.terminal_outcomes[0].path.starts_with("outcomes/"));
    assert!(
        !pointer
            .terminal_outcomes
            .iter()
            .any(|r| r.path.starts_with("commits/"))
    );
    let again = recover_expired_run(
        &mut store,
        "conn",
        created + ChronoDuration::seconds(40),
        std::time::Duration::from_secs(1),
    )
    .unwrap()
    .unwrap();
    assert_eq!(again, manifest);
}

#[test]
fn released_run_keeps_no_terminal_outcome_and_can_be_claimed_again() {
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    let (_, fence) = claim_run(
        &mut store,
        "conn",
        "run-1",
        "attempt-1",
        "owner",
        now(),
        lease_policy(),
        timeout,
    )
    .unwrap();
    assert_eq!(
        release_run_for_retry(
            &mut store,
            "conn",
            "run-1",
            "attempt-1",
            "owner",
            fence + 1,
            now(),
            timeout
        ),
        Err(CommitError::FencedOwner)
    );
    release_run_for_retry(
        &mut store,
        "conn",
        "run-1",
        "attempt-1",
        "owner",
        fence,
        now(),
        timeout,
    )
    .unwrap();
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["pipelines/conn/commit-pointer.json"].bytes).unwrap();
    assert!(pointer.active_run.is_none());
    assert!(pointer.terminal_outcomes.is_empty());
    // Releasing again is idempotent, and the same run_id claims a new attempt.
    release_run_for_retry(
        &mut store,
        "conn",
        "run-1",
        "attempt-1",
        "owner",
        fence,
        now(),
        timeout,
    )
    .unwrap();
    let (_, next_fence) = claim_run(
        &mut store,
        "conn",
        "run-1",
        "attempt-2",
        "owner",
        now(),
        lease_policy(),
        timeout,
    )
    .unwrap();
    assert!(next_fence > fence);
}

#[test]
fn failed_finalization_shares_one_deadline_across_effects_and_retries() {
    use std::time::Duration;
    struct SlowRetry {
        inner: MemoryStore,
        effects: Vec<(&'static str, Duration)>,
        pointer_reads: usize,
    }
    impl CommitControlPort for SlowRetry {
        fn read(
            &mut self,
            path: &str,
            timeout: Duration,
        ) -> Result<Option<VersionedObject>, CommitError> {
            self.effects.push(("read", timeout));
            if path.ends_with("commit-pointer.json") {
                self.pointer_reads += 1;
                if self.pointer_reads == 2 {
                    std::thread::sleep(Duration::from_millis(1100));
                } else {
                    std::thread::sleep(Duration::from_millis(10));
                }
            } else {
                std::thread::sleep(Duration::from_millis(10));
            }
            self.inner.read(path, timeout)
        }
        fn create_immutable(
            &mut self,
            path: &str,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<u64, CommitError> {
            self.effects.push(("create", timeout));
            std::thread::sleep(Duration::from_millis(10));
            self.inner.create_immutable(path, bytes, timeout)
        }
        fn compare_and_swap(
            &mut self,
            path: &str,
            generation: Option<u64>,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<CasResult, CommitError> {
            self.effects.push(("cas", timeout));
            self.inner
                .compare_and_swap(path, generation, bytes, timeout)
        }
    }
    let mut inner = MemoryStore::default();
    let (_, fence) = claim_run(
        &mut inner,
        "conn",
        "r1",
        "a1",
        "worker-a",
        now(),
        lease_policy(),
        Duration::from_secs(2),
    )
    .unwrap();
    inner.fail_create_on = Some(inner.create_calls + 1);
    let mut store = SlowRetry {
        inner,
        effects: Vec::new(),
        pointer_reads: 0,
    };
    let result = finish_failed_run(
        &mut store,
        "conn",
        "r1",
        "a1",
        "worker-a",
        fence,
        now(),
        TerminalStatus::Failed,
        Some("execution_failed"),
        Duration::from_secs(1),
    );
    assert!(matches!(
        result,
        Err(CommitError::HistoryRead(
            super::super::HistoryReadDiagnostic {
                failure: super::super::HistoryReadFailure::DeadlineExceeded,
                ..
            }
        ))
    ));
    assert_eq!(
        store
            .effects
            .iter()
            .map(|(kind, _)| *kind)
            .collect::<Vec<_>>(),
        ["read", "create", "read", "read"]
    );
    assert!(store.effects.windows(2).all(|pair| pair[1].1 < pair[0].1));
    let pointer =
        decode_pointer(&store.inner.objects["pipelines/conn/commit-pointer.json"].bytes).unwrap();
    assert!(pointer.active_run.is_some());
}

#[test]
fn acknowledged_finalization_remains_successful_if_cas_finishes_after_deadline() {
    use std::time::Duration;
    struct LateAck(MemoryStore);
    impl CommitControlPort for LateAck {
        fn read(
            &mut self,
            path: &str,
            timeout: Duration,
        ) -> Result<Option<VersionedObject>, CommitError> {
            self.0.read(path, timeout)
        }
        fn create_immutable(
            &mut self,
            path: &str,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<u64, CommitError> {
            self.0.create_immutable(path, bytes, timeout)
        }
        fn compare_and_swap(
            &mut self,
            path: &str,
            generation: Option<u64>,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<CasResult, CommitError> {
            let result = self.0.compare_and_swap(path, generation, bytes, timeout);
            std::thread::sleep(Duration::from_millis(1100));
            result
        }
    }
    let mut inner = MemoryStore::default();
    let (_, fence) = claim_run(
        &mut inner,
        "conn",
        "r1",
        "a1",
        "worker-a",
        now(),
        lease_policy(),
        Duration::from_secs(2),
    )
    .unwrap();
    let mut store = LateAck(inner);
    let result = finish_failed_run(
        &mut store,
        "conn",
        "r1",
        "a1",
        "worker-a",
        fence,
        now(),
        TerminalStatus::Failed,
        Some("execution_failed"),
        Duration::from_secs(1),
    );
    assert!(result.is_ok(), "{result:?}");
    let pointer =
        decode_pointer(&store.0.objects["pipelines/conn/commit-pointer.json"].bytes).unwrap();
    assert!(pointer.active_run.is_none());
}

/// The last committed run of the pointer, with its manifest already written.
fn committed_seed_with_manifest(timeout: std::time::Duration) -> MemoryStore {
    let mut store = MemoryStore::default();
    commit_for_test(
        &mut store,
        prepared(
            "seed",
            "items",
            WriteMode::Append,
            "staging/conn/seed/attempt/part.avro",
        ),
        timeout,
    )
    .unwrap();
    materialize_run_manifest(&mut store, "conn", "seed", timeout).unwrap();
    store
}

#[test]
fn recovery_before_a_run_reuses_the_last_runs_existing_manifest() {
    let timeout = std::time::Duration::from_secs(1);
    let mut store = committed_seed_with_manifest(timeout);
    let stored = store.objects["runs/conn/seed.json"].clone();
    // A re-read of the previous run's outputs would now fail: the manifest is not rebuilt.
    store
        .corrupt_outputs
        .insert("staging/conn/seed/attempt/part.avro".into());
    let (reads, creates, swaps) = (store.read_calls, store.create_calls, store.cas_calls);
    let manifest = recover_expired_run(&mut store, "conn", now(), timeout)
        .unwrap()
        .unwrap();
    assert_eq!(manifest.run_id, "seed");
    assert_eq!(serde_json::to_vec(&manifest).unwrap(), stored.bytes);
    assert_eq!(
        store.read_calls - reads,
        2,
        "the pointer, then the manifest"
    );
    assert_eq!(store.create_calls - creates, 0, "no manifest is written");
    assert_eq!(store.cas_calls - swaps, 0);
    assert_eq!(store.objects["runs/conn/seed.json"], stored);
}

#[test]
fn recovery_before_a_run_still_writes_a_missing_manifest() {
    let timeout = std::time::Duration::from_secs(1);
    let mut store = committed_seed_with_manifest(timeout);
    let expected = store.objects.remove("runs/conn/seed.json").unwrap().bytes;
    let manifest = recover_expired_run(&mut store, "conn", now(), timeout)
        .unwrap()
        .unwrap();
    assert_eq!(manifest.run_id, "seed");
    assert_eq!(store.objects["runs/conn/seed.json"].bytes, expected);
}

#[test]
fn recovery_before_a_run_does_not_trust_a_manifest_of_another_attempt() {
    let timeout = std::time::Duration::from_secs(1);
    let mut store = committed_seed_with_manifest(timeout);
    let mut other: RunManifest =
        serde_json::from_slice(&store.objects["runs/conn/seed.json"].bytes).unwrap();
    other.attempt_id = "another-attempt".into();
    store.objects.get_mut("runs/conn/seed.json").unwrap().bytes =
        serde_json::to_vec(&other).unwrap();
    // Rebuilt and compared, as before: a manifest that is not this outcome's is an integrity error.
    assert_eq!(
        recover_expired_run(&mut store, "conn", now(), timeout),
        Err(CommitError::ManifestIntegrity)
    );
}

#[test]
fn recovery_before_a_run_does_not_trust_a_manifest_whose_outputs_differ_from_the_pointer() {
    let timeout = std::time::Duration::from_secs(1);
    let mut store = committed_seed_with_manifest(timeout);
    let mut tampered: RunManifest =
        serde_json::from_slice(&store.objects["runs/conn/seed.json"].bytes).unwrap();
    // Same pipeline, run and attempt, so it still names the newest outcome; another digest.
    tampered.outputs[0].sha256 = "b".repeat(64);
    store.objects.get_mut("runs/conn/seed.json").unwrap().bytes =
        serde_json::to_vec(&tampered).unwrap();
    assert_eq!(
        recover_expired_run(&mut store, "conn", now(), timeout),
        Err(CommitError::ManifestIntegrity),
        "rebuilt and compared, as before the reuse"
    );
}

/// What `runnel-ops migrate` does to the pointer of `committed_seed_with_manifest`: the history
/// names `renamed` in place of the part the run wrote, with its own generation, digest and size.
fn replace_the_part_in_the_history(store: &mut MemoryStore, renamed: &str) {
    let object = store
        .objects
        .get_mut("pipelines/conn/commit-pointer.json")
        .unwrap();
    let mut pointer: CommitPointer = serde_json::from_slice(&object.bytes).unwrap();
    let entry = pointer
        .history
        .iter_mut()
        .find(|entry| !entry.objects.is_empty())
        .expect("the seed run is in the history");
    entry.objects[0].path = renamed.to_owned();
    entry.objects[0].generation += 100;
    entry.objects[0].sha256 = "c".repeat(64);
    entry.objects[0].bytes += 7;
    object.bytes = serde_json::to_vec(&pointer).unwrap();
}

#[test]
fn recovery_before_a_run_reuses_the_manifest_of_a_run_whose_part_a_migration_rewrote() {
    let timeout = std::time::Duration::from_secs(1);
    let mut store = committed_seed_with_manifest(timeout);
    let stored = store.objects["runs/conn/seed.json"].clone();
    replace_the_part_in_the_history(&mut store, "staging/conn/seed/attempt/contract-3-part.avro");
    // The migration deleted the part the run wrote, so a rebuilt manifest could not verify it.
    store
        .corrupt_outputs
        .insert("staging/conn/seed/attempt/part.avro".into());
    let manifest = recover_expired_run(&mut store, "conn", now(), timeout)
        .unwrap()
        .unwrap();
    assert_eq!(manifest.run_id, "seed");
    assert_eq!(serde_json::to_vec(&manifest).unwrap(), stored.bytes);
    assert_eq!(store.objects["runs/conn/seed.json"], stored);
}

#[test]
fn a_migrated_part_of_another_name_does_not_stand_for_the_part_the_manifest_names() {
    let timeout = std::time::Duration::from_secs(1);
    let mut store = committed_seed_with_manifest(timeout);
    // The prefix alone is no proof: this part replaced some other part, not the one the run wrote.
    replace_the_part_in_the_history(
        &mut store,
        "staging/conn/seed/attempt/contract-3-other.avro",
    );
    store
        .corrupt_outputs
        .insert("staging/conn/seed/attempt/part.avro".into());
    assert!(recover_expired_run(&mut store, "conn", now(), timeout).is_err());
}

#[test]
fn a_manifest_is_rebuilt_for_a_run_whose_part_a_migration_moved() {
    let timeout = std::time::Duration::from_secs(1);
    let mut store = committed_seed_with_manifest(timeout);
    let stored = store.objects["runs/conn/seed.json"].clone();
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["pipelines/conn/commit-pointer.json"].bytes).unwrap();
    let old = pointer
        .history
        .iter()
        .find_map(|entry| entry.objects.first().cloned())
        .expect("the seed run is in the history");
    let new = ObjectRef {
        path: "staging/conn/seed/attempt/contract-3-part.avro".to_owned(),
        generation: old.generation + 100,
        sha256: "c".repeat(64),
        bytes: old.bytes + 7,
        records: old.records,
    };
    replace_the_part_in_the_history(&mut store, &new.path);
    let identity = identity("schema", "avro");
    crate::commit::moved_parts::write_moved_part(
        &mut store,
        &crate::commit::MovedPart::new_record(
            "conn",
            3,
            "items",
            &old,
            &new,
            (&identity, &identity),
        ),
        timeout,
    )
    .unwrap();
    store.missing_outputs.insert(old.path.clone());
    // A retry of the run id rebuilds the manifest from the record, which names the part the
    // migration deleted: the part that took its place is the one verified.
    let rebuilt = materialize_run_manifest(&mut store, "conn", "seed", timeout).unwrap();
    assert_eq!(serde_json::to_vec(&rebuilt).unwrap(), stored.bytes);
    assert_eq!(store.objects["runs/conn/seed.json"], stored);
    // Without the record of the move the part is lost, and the rebuild says so.
    store
        .objects
        .retain(|path, _| !path.starts_with("pipelines/conn/contract-moved-v3/"));
    assert!(materialize_run_manifest(&mut store, "conn", "seed", timeout).is_err());
}

#[test]
fn recovery_before_a_run_still_rebuilds_when_a_part_differs_and_no_migration_wrote_it() {
    let timeout = std::time::Duration::from_secs(1);
    let mut store = committed_seed_with_manifest(timeout);
    replace_the_part_in_the_history(&mut store, "staging/conn/seed/attempt/other-part.avro");
    store
        .corrupt_outputs
        .insert("staging/conn/seed/attempt/part.avro".into());
    assert!(recover_expired_run(&mut store, "conn", now(), timeout).is_err());
}

#[test]
fn recovery_before_a_run_does_not_check_manifest_fields_the_pointer_does_not_hold() {
    // The reduced check, pinned: a changed timestamp is not visible in the pointer, so the
    // stored manifest is returned (see `docs/architecture/idle-run-note.md`, section 9).
    let timeout = std::time::Duration::from_secs(1);
    let mut store = committed_seed_with_manifest(timeout);
    let mut changed: RunManifest =
        serde_json::from_slice(&store.objects["runs/conn/seed.json"].bytes).unwrap();
    changed.finished_at += chrono::Duration::seconds(1);
    store.objects.get_mut("runs/conn/seed.json").unwrap().bytes =
        serde_json::to_vec(&changed).unwrap();
    let manifest = recover_expired_run(&mut store, "conn", now(), timeout)
        .unwrap()
        .unwrap();
    assert_eq!(manifest.finished_at, changed.finished_at);
}
