use super::*;
use crate::commit::lease::cursor_boundary_digest;
use crate::commit::tests::*;
use crate::commit::*;
use chrono::Duration as ChronoDuration;
use sha2::Digest;
use std::collections::BTreeMap;

#[test]
fn manifest_verification_batches_all_outputs_and_fails_on_a_later_corruption() {
    struct BatchProbe<'a> {
        store: &'a mut MemoryStore,
        batches: Vec<usize>,
    }
    impl CommitControlPort for BatchProbe<'_> {
        fn read(
            &mut self,
            path: &str,
            timeout: std::time::Duration,
        ) -> Result<Option<VersionedObject>, CommitError> {
            self.store.read(path, timeout)
        }
        fn create_immutable(
            &mut self,
            path: &str,
            bytes: Vec<u8>,
            timeout: std::time::Duration,
        ) -> Result<u64, CommitError> {
            self.store.create_immutable(path, bytes, timeout)
        }
        fn compare_and_swap(
            &mut self,
            path: &str,
            generation: Option<u64>,
            bytes: Vec<u8>,
            timeout: std::time::Duration,
        ) -> Result<CasResult, CommitError> {
            self.store
                .compare_and_swap(path, generation, bytes, timeout)
        }
        fn output_verification_batch_size(&self) -> usize {
            8
        }
        fn verify_outputs(
            &mut self,
            objects: &[ObjectRef],
            timeout: std::time::Duration,
        ) -> Result<(), CommitError> {
            self.batches.push(objects.len());
            for object in objects {
                self.store.verify_output(object, timeout)?;
            }
            Ok(())
        }
    }
    let mut store = MemoryStore::default();
    let mut p = prepared(
        "batch-run",
        "items",
        WriteMode::Append,
        "staging/conn/batch-run/attempt/part-0.avro",
    );
    p.objects = (0..19)
        .map(|i| object(&format!("staging/conn/batch-run/attempt/part-{i}.avro"), 1))
        .collect();
    commit_for_test(&mut store, p, std::time::Duration::from_secs(2)).unwrap();
    let mut probe = BatchProbe {
        store: &mut store,
        batches: Vec::new(),
    };
    let manifest = read_run_manifest(
        &mut probe,
        "conn",
        "batch-run",
        std::time::Duration::from_secs(2),
    )
    .unwrap();
    assert_eq!(manifest.outputs.len(), 19);
    assert_eq!(probe.batches, [8, 8, 3]);
    probe
        .store
        .corrupt_outputs
        .insert("staging/conn/batch-run/attempt/part-15.avro".into());
    probe.batches.clear();
    assert!(
        read_run_manifest(
            &mut probe,
            "conn",
            "batch-run",
            std::time::Duration::from_secs(2)
        )
        .is_err()
    );
    assert_eq!(probe.batches, [8, 8]);
}

#[test]
fn partition_eviction_count_survives_commit_and_manifest_recovery() {
    let mut store = MemoryStore::default();
    let mut stream = prepared(
        "eviction-run",
        "items",
        WriteMode::Append,
        "staging/conn/eviction-run/attempt/part.avro",
    );
    stream.objects.clear();
    stream.partition_states_evicted = 73;
    stream.source_schema_observation = Some(crate::execution::SourceSchemaObservation {
        examined: 5,
        matching: 3,
        mismatching: 2,
    });
    commit_for_test(&mut store, stream, std::time::Duration::from_secs(1)).unwrap();
    let manifest = materialize_run_manifest(
        &mut store,
        "conn",
        "eviction-run",
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    assert_eq!(manifest.partition_states_evicted, 73);
    assert_eq!(
        manifest.source_schema_observations["items"],
        crate::execution::SourceSchemaObservation {
            examined: 5,
            matching: 3,
            mismatching: 2
        }
    );
    store.objects.remove("runs/conn/eviction-run.json");
    let recovered = materialize_run_manifest(
        &mut store,
        "conn",
        "eviction-run",
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    assert_eq!(recovered, manifest);
}

#[test]
fn terminal_manifest_is_reconstructed_deterministically_and_mismatch_is_integrity_error() {
    let mut store = MemoryStore::default();
    let mut p = prepared(
        "r1",
        "items",
        WriteMode::Append,
        "staging/conn/r1/attempt/part.avro",
    );
    p.objects.clear();
    commit_for_test(&mut store, p, std::time::Duration::from_secs(1)).unwrap();
    let first =
        materialize_run_manifest(&mut store, "conn", "r1", std::time::Duration::from_secs(1))
            .unwrap();
    assert_eq!(first.status, TerminalStatus::Succeeded);
    let path = "runs/conn/r1.json";
    let original = store.objects[path].bytes.clone();
    let again =
        materialize_run_manifest(&mut store, "conn", "r1", std::time::Duration::from_secs(1))
            .unwrap();
    assert_eq!(first, again);
    assert_eq!(original, store.objects[path].bytes);
    store.objects.get_mut(path).unwrap().bytes.push(b' ');
    assert_eq!(
        materialize_run_manifest(&mut store, "conn", "r1", std::time::Duration::from_secs(1)),
        Err(CommitError::ManifestIntegrity)
    );
}

#[test]
fn manifest_lookup_matches_exact_run_id_segments() {
    let mut store = MemoryStore::default();
    for run_id in ["r1", "r10"] {
        let prepared = prepared(
            run_id,
            "items",
            WriteMode::Append,
            &format!("staging/conn/{run_id}/attempt/part.avro"),
        );
        let mut inputs = test_manifest_inputs(vec![prepared.stream.clone()]);
        if run_id == "r1" {
            inputs.runtime_execution_id = Some("job:runnel-job/execution:runnel-job-abc".into());
        }
        commit_for_test_with_inputs(
            &mut store,
            prepared,
            std::time::Duration::from_secs(1),
            inputs,
        )
        .unwrap();
    }
    let before_count = store.objects.len();
    let cas_calls_before = store.cas_calls;
    let inspection =
        inspect_run_status(&mut store, "conn", "r1", std::time::Duration::from_secs(1))
            .unwrap()
            .unwrap();
    assert!(matches!(
        inspection,
        RunInspection::Terminal(status)
            if status.status == TerminalStatus::Succeeded
                && status.runtime_execution_id.as_deref()
                    == Some("job:runnel-job/execution:runnel-job-abc")
    ));
    assert_eq!(store.objects.len(), before_count);
    assert_eq!(store.cas_calls, cas_calls_before);
    assert!(!store.objects.contains_key("runs/conn/r1.json"));
    assert_eq!(
        inspect_run_status(
            &mut store,
            "conn",
            "missing",
            std::time::Duration::from_secs(1)
        )
        .unwrap(),
        None
    );
    let manifest =
        materialize_run_manifest(&mut store, "conn", "r1", std::time::Duration::from_secs(1))
            .unwrap();
    assert_eq!(manifest.run_id, "r1");
}

#[test]
fn active_status_is_pending_and_preserves_only_a_safe_execution_reference() {
    let mut store = MemoryStore::default();
    let claimed_at = now();
    let mut inputs = test_manifest_inputs(vec!["items".into()]);
    inputs.runtime_execution_id = Some("job:runnel-job/execution:runnel-job-abc".into());
    claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "r1",
        "attempt-1",
        "worker-1",
        claimed_at,
        lease_policy(),
        std::time::Duration::from_secs(1),
        inputs,
    )
    .unwrap();
    let pointer_path = "pipelines/conn/commit-pointer.json";
    let pointer_object = store.objects.get_mut(pointer_path).unwrap();
    let mut pointer: CommitPointer = serde_json::from_slice(&pointer_object.bytes).unwrap();
    let active = pointer.active_run.as_mut().unwrap();
    active.lease_deadline = claimed_at - ChronoDuration::seconds(1);
    active.created_at = Some(active.lease_deadline - ChronoDuration::seconds(1));
    pointer_object.bytes = serde_json::to_vec(&pointer).unwrap();
    let pointer_bytes_before = pointer_object.bytes.clone();
    let before_count = store.objects.len();
    let cas_calls_before = store.cas_calls;
    let inspection =
        inspect_run_status(&mut store, "conn", "r1", std::time::Duration::from_secs(1))
            .unwrap()
            .unwrap();
    assert!(matches!(
        inspection,
        RunInspection::Pending {
            attempt_id,
            runtime_execution_id: Some(reference),
            ..
        } if attempt_id == "attempt-1" && reference == "job:runnel-job/execution:runnel-job-abc"
    ));
    assert_eq!(store.objects.len(), before_count);
    assert_eq!(store.cas_calls, cas_calls_before);
    assert_eq!(store.objects[pointer_path].bytes, pointer_bytes_before);
    assert!(!store.objects.contains_key("runs/conn/r1.json"));
}

#[test]
fn status_rejects_a_corrupt_pointer_and_does_not_mutate_it() {
    let mut empty_store = MemoryStore::default();
    assert_eq!(
        inspect_run_status(
            &mut empty_store,
            "conn",
            "r1",
            std::time::Duration::from_secs(1)
        )
        .unwrap(),
        None
    );
    assert_eq!(empty_store.cas_calls, 0);

    let mut store = MemoryStore::default();
    store.objects.insert(
        "pipelines/conn/commit-pointer.json".into(),
        VersionedObject {
            bytes: b"not a pointer".to_vec(),
            generation: 1,
        },
    );
    let before = store.objects["pipelines/conn/commit-pointer.json"].clone();
    assert_eq!(
        inspect_run_status(&mut store, "conn", "r1", std::time::Duration::from_secs(1)),
        Err(CommitError::InvalidPointer)
    );
    assert_eq!(store.objects["pipelines/conn/commit-pointer.json"], before);
    assert_eq!(store.cas_calls, 0);
}

#[test]
fn status_rejects_a_corrupt_terminal_record_without_recovery_or_writes() {
    let mut store = MemoryStore::default();
    let prepared = prepared(
        "r1",
        "items",
        WriteMode::Append,
        "staging/conn/r1/attempt/part.avro",
    );
    commit_for_test(&mut store, prepared, std::time::Duration::from_secs(1)).unwrap();
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["pipelines/conn/commit-pointer.json"].bytes).unwrap();
    let reference = pointer.terminal_outcomes.last().unwrap();
    let record_path = reference.path.clone();
    let record_before = {
        let record = store.objects.get_mut(&record_path).unwrap();
        record.bytes.push(b' ');
        record.clone()
    };
    let pointer_before = store.objects["pipelines/conn/commit-pointer.json"].clone();
    let cas_calls_before = store.cas_calls;
    assert_eq!(
        inspect_run_status(&mut store, "conn", "r1", std::time::Duration::from_secs(1)),
        Err(CommitError::InvalidPointer)
    );
    assert_eq!(
        store.objects["pipelines/conn/commit-pointer.json"],
        pointer_before
    );
    assert_eq!(store.objects[&record_path], record_before);
    assert_eq!(store.cas_calls, cas_calls_before);
}

#[test]
fn status_rejects_the_latest_malformed_terminal_instead_of_an_older_outcome() {
    let mut store = MemoryStore::default();
    let prepared = prepared(
        "r1",
        "items",
        WriteMode::Append,
        "staging/conn/r1/attempt/part.avro",
    );
    commit_for_test(&mut store, prepared, std::time::Duration::from_secs(1)).unwrap();
    let pointer_path = "pipelines/conn/commit-pointer.json";
    let mut pointer: CommitPointer =
        serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
    let mut malformed = pointer.terminal_outcomes.last().unwrap().clone();
    malformed.path = "outcomes/conn/r1/later-attempt.json".into();
    malformed.generation = 0;
    pointer.terminal_outcomes.push(malformed);
    store.objects.get_mut(pointer_path).unwrap().bytes = serde_json::to_vec(&pointer).unwrap();
    let before = store.objects[pointer_path].clone();
    let cas_calls = store.cas_calls;

    assert_eq!(
        inspect_run_status(&mut store, "conn", "r1", std::time::Duration::from_secs(1)),
        Err(CommitError::InvalidManifest)
    );
    assert_eq!(store.objects[pointer_path], before);
    assert_eq!(store.cas_calls, cas_calls);
}

#[test]
fn status_reports_failed_and_cancelled_outcomes_and_rejects_corruption() {
    let timeout = std::time::Duration::from_secs(1);
    for (run_id, terminal_status, error_code) in [
        ("failed", TerminalStatus::Failed, "execution_failed"),
        ("cancelled", TerminalStatus::Cancelled, "cancelled"),
    ] {
        let mut store = MemoryStore::default();
        let inputs = test_manifest_inputs(vec!["items".into()]);
        let (_, fence) = claim_run_with_manifest_inputs(
            &mut store,
            "conn",
            run_id,
            "attempt-1",
            "worker-1",
            now(),
            lease_policy(),
            timeout,
            inputs,
        )
        .unwrap();
        finish_failed_run(
            &mut store,
            "conn",
            run_id,
            "attempt-1",
            "worker-1",
            fence,
            now(),
            terminal_status,
            Some(error_code),
            timeout,
        )
        .unwrap();
        let inspection = inspect_run_status(&mut store, "conn", run_id, timeout)
            .unwrap()
            .unwrap();
        assert!(matches!(
            inspection,
            RunInspection::Terminal(status)
                if status.status == terminal_status
                    && status.safe_error_code.as_deref() == Some(error_code)
        ));

        let pointer_path = "pipelines/conn/commit-pointer.json";
        let pointer: CommitPointer =
            serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
        let record_path = pointer.terminal_outcomes.last().unwrap().path.clone();
        store
            .objects
            .get_mut(&record_path)
            .unwrap()
            .bytes
            .push(b' ');
        assert_eq!(
            inspect_run_status(&mut store, "conn", run_id, timeout),
            Err(CommitError::InvalidPointer)
        );
    }
}

#[test]
fn successful_manifest_reports_the_exact_prefixed_gcs_output_and_counts() {
    let mut store = MemoryStore::default();
    let prepared = prepared(
        "r1",
        "items",
        WriteMode::Append,
        "configured-base/staging/conn/r1/attempt/part.avro",
    );
    commit_for_test(&mut store, prepared, std::time::Duration::from_secs(1)).unwrap();
    let manifest =
        materialize_run_manifest(&mut store, "conn", "r1", std::time::Duration::from_secs(1))
            .unwrap();
    assert_eq!(manifest.counts.records, 1);
    assert_eq!(manifest.counts.output_objects, 1);
    assert_eq!(
        manifest.outputs[0].uri,
        "gs://test-bucket/configured-base/staging/conn/r1/attempt/part.avro"
    );
}

#[test]
fn manifest_rejects_output_refs_from_another_attempt() {
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    let record = PreparedCommitRecord {
        destination_buffer_peak_bytes: None,
        memory_estimate: None,
        continuation: BTreeMap::new(),
        run_progress: None,
        schema_version: POINTER_SCHEMA_VERSION,
        pipeline_id: "conn".into(),
        run_id: "r1".into(),
        attempt_id: "attempt".into(),
        streams: vec![PreparedStream {
            source_schema_observation: None,
            pipeline_id: "conn".into(),
            run_id: "r1".into(),
            attempt_id: "attempt".into(),
            stream: "items".into(),
            identity: identity("schema", "avro"),
            mode: WriteMode::Append,
            source_mode: SourceSyncMode::FullRefresh,
            cursor_checkpoint: None,
            expected_pointer_generation: Some(1),
            objects: vec![object("staging/conn/r2/attempt/part.avro", 1)],
            evolves_from: None,
            windows_remaining: false,
            partition_states_evicted: 0,
            dedup_delta: false,
            kept_objects: Vec::new(),
        }],
        resolved_secret_versions: BTreeMap::new(),
        created_at: Some(now()),
        finished_at: Some(now()),
        manifest_inputs: test_manifest_inputs(vec!["items".into()]),
        cursor_boundaries: BTreeMap::new(),
        carried: BTreeMap::new(),
    };
    let record_bytes = serde_json::to_vec(&record).unwrap();
    store.next_generation = 2;
    store.objects.insert(
        "commits/conn/r1/attempt.json".into(),
        VersionedObject {
            bytes: record_bytes.clone(),
            generation: 1,
        },
    );
    let mut pointer = CommitPointer::empty();
    pointer.terminal_outcomes.push(ObjectRef {
        path: "commits/conn/r1/attempt.json".into(),
        generation: 1,
        sha256: hex::encode(sha2::Sha256::digest(&record_bytes)),
        bytes: record_bytes.len() as u64,
        records: 1,
    });
    store.objects.insert(
        "pipelines/conn/commit-pointer.json".into(),
        VersionedObject {
            bytes: serde_json::to_vec(&pointer).unwrap(),
            generation: 2,
        },
    );
    assert_eq!(
        materialize_run_manifest(&mut store, "conn", "r1", timeout),
        Err(CommitError::InvalidManifest)
    );
}

#[test]
fn manifest_keeps_cursor_boundary_as_digest_and_never_serializes_checkpoint_value() {
    let mut store = MemoryStore::default();
    let mut pointer = CommitPointer::empty();
    let lower_boundary = CursorCheckpoint {
        boundary_records: Default::default(),
        http_validators: None,
        schema_version: CURSOR_STATE_SCHEMA_VERSION,
        kind: super::super::CursorStateKind::Datetime,
        identity: CursorIdentity {
            manifest_version: "v1".into(),
            manifest_sha256: "1".repeat(64),
            cursor_definition_sha256: "2".repeat(64),
            cursor_meaning: None,
        },
        sync_mode: SourceSyncMode::Incremental,
        value: serde_json::json!("lower-boundary-canary"),
        previous: None,
    };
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
    let mut p = incremental_prepared(
        "r3",
        "staging/conn/r3/attempt/part.avro",
        Some(CursorCheckpoint {
            boundary_records: Default::default(),
            http_validators: None,
            schema_version: CURSOR_STATE_SCHEMA_VERSION,
            kind: super::super::CursorStateKind::Datetime,
            identity: CursorIdentity {
                manifest_version: "v1".into(),
                manifest_sha256: "1".repeat(64),
                cursor_definition_sha256: "2".repeat(64),
                cursor_meaning: None,
            },
            sync_mode: SourceSyncMode::Incremental,
            value: serde_json::json!("private-cursor-canary"),
            previous: None,
        }),
        Some(1),
        0,
    );
    p.objects.clear();
    commit_for_test(&mut store, p, std::time::Duration::from_secs(1)).unwrap();
    let prepared = &store.objects["commits/conn/r3/attempt.json"].bytes;
    assert!(!String::from_utf8_lossy(prepared).contains("private-cursor-canary"));
    let manifest =
        materialize_run_manifest(&mut store, "conn", "r3", std::time::Duration::from_secs(1))
            .unwrap();
    assert!(manifest.cursor_boundaries.contains_key("items"));
    assert_eq!(
        manifest.cursor_boundaries["items"],
        cursor_boundary_digest(&lower_boundary).unwrap()
    );
    assert_ne!(
        manifest.cursor_boundaries["items"],
        cursor_boundary_digest(&checkpoint("private-cursor-canary")).unwrap()
    );
    assert!(
        !String::from_utf8(store.objects["runs/conn/r3.json"].bytes.clone())
            .unwrap()
            .contains("private-cursor-canary")
    );
}

#[test]
fn destination_buffer_peak_survives_prepared_record_and_manifest_recovery() {
    let timeout = std::time::Duration::from_secs(1);
    for peak in [None, Some(123_456)] {
        let mut store = MemoryStore::default();
        let mut stream = prepared(
            "buffer-run",
            "items",
            WriteMode::Append,
            "staging/conn/buffer-run/attempt/part.avro",
        );
        stream.objects.clear();
        let (generation, fence) = claim_run_with_manifest_inputs(
            &mut store,
            "conn",
            "buffer-run",
            "attempt",
            "test-owner",
            now(),
            lease_policy(),
            timeout,
            test_manifest_inputs(vec!["items".into()]),
        )
        .unwrap();
        stream.expected_pointer_generation = Some(generation);
        let receipt = commit_selected_streams_supervised_with_buffer_peak(
            &mut store,
            vec![stream],
            "test-owner",
            fence,
            &now,
            timeout,
            || false,
            peak,
        )
        .unwrap();
        let record: serde_json::Value =
            serde_json::from_slice(&store.objects[&receipt.prepared_path].bytes).unwrap();
        assert_eq!(
            record
                .get("destination_buffer_peak_bytes")
                .and_then(serde_json::Value::as_u64),
            peak
        );
        let manifest = materialize_run_manifest(&mut store, "conn", "buffer-run", timeout).unwrap();
        assert_eq!(manifest.destination_buffer_peak_bytes, peak);
        store.objects.remove("runs/conn/buffer-run.json");
        assert_eq!(
            materialize_run_manifest(&mut store, "conn", "buffer-run", timeout).unwrap(),
            manifest
        );
        let encoded = serde_json::to_value(&manifest).unwrap();
        assert_eq!(
            encoded.get("destination_buffer_peak_bytes").is_some(),
            peak.is_some()
        );
    }
}

#[test]
fn the_memory_estimate_survives_the_prepared_record_manifest_and_status_and_old_records_have_none()
{
    let timeout = std::time::Duration::from_secs(1);
    let metrics = crate::execution::MemoryMetrics {
        limit_bytes: 268_435_456,
        peak_bytes: 4_194_304,
        waits: 2,
        streamed_pages: 9,
        ..Default::default()
    };
    for estimate in [None, Some(metrics)] {
        let mut store = MemoryStore::default();
        let mut stream = prepared(
            "estimate-run",
            "items",
            WriteMode::Append,
            "staging/conn/estimate-run/attempt/part.avro",
        );
        stream.objects.clear();
        let (generation, fence) = claim_run_with_manifest_inputs(
            &mut store,
            "conn",
            "estimate-run",
            "attempt",
            "test-owner",
            now(),
            lease_policy(),
            timeout,
            test_manifest_inputs(vec!["items".into()]),
        )
        .unwrap();
        stream.expected_pointer_generation = Some(generation);
        let receipt = commit_selected_streams_supervised_with_metrics(
            &mut store,
            vec![stream],
            "test-owner",
            fence,
            &now,
            timeout,
            || false,
            None,
            estimate,
            BTreeMap::new(),
        )
        .unwrap();
        let record: serde_json::Value =
            serde_json::from_slice(&store.objects[&receipt.prepared_path].bytes).unwrap();
        assert_eq!(record.get("memory_estimate").is_some(), estimate.is_some());
        let manifest =
            materialize_run_manifest(&mut store, "conn", "estimate-run", timeout).unwrap();
        assert_eq!(manifest.memory_estimate, estimate);
        let encoded = serde_json::to_value(&manifest).unwrap();
        assert_eq!(encoded.get("memory_estimate").is_some(), estimate.is_some());
        let Some(RunInspection::Terminal(status)) =
            inspect_run_status(&mut store, "conn", "estimate-run", timeout).unwrap()
        else {
            panic!("the run is terminal");
        };
        assert_eq!(status.memory_estimate, estimate);
        // A record written before the field existed reads back with none.
        let mut older = record.clone();
        older.as_object_mut().unwrap().remove("memory_estimate");
        let older: PreparedCommitRecord = serde_json::from_value(older).unwrap();
        assert_eq!(older.memory_estimate, None);
    }
    // A build with fewer counters wrote fewer fields: they read back as zero.
    let partial: crate::execution::MemoryMetrics =
        serde_json::from_str(r#"{"limit_bytes":7,"peak_bytes":3}"#).unwrap();
    assert_eq!(
        (partial.limit_bytes, partial.peak_bytes, partial.waits),
        (7, 3, 0)
    );
}

#[test]
fn the_run_progress_survives_the_prepared_record_manifest_and_status_and_old_records_have_none() {
    use crate::run_progress::{Reason, RunProgress, StreamProgress};
    let timeout = std::time::Duration::from_secs(1);
    let stalled = RunProgress {
        progress: false,
        streams: vec![StreamProgress {
            stream: "items".into(),
            progress: false,
            cursor_advanced: false,
            reason: Reason::SteppedWindow,
        }],
        empty: vec!["countries".into()],
    };
    for progress in [None, Some(stalled)] {
        let mut store = MemoryStore::default();
        let mut stream = prepared(
            "progress-run",
            "items",
            WriteMode::Append,
            "staging/conn/progress-run/attempt/part.avro",
        );
        stream.objects.clear();
        let (generation, fence) = claim_run_with_manifest_inputs(
            &mut store,
            "conn",
            "progress-run",
            "attempt",
            "test-owner",
            now(),
            lease_policy(),
            timeout,
            test_manifest_inputs(vec!["items".into()]),
        )
        .unwrap();
        stream.expected_pointer_generation = Some(generation);
        let receipt = commit_selected_streams_with_progress(
            &mut store,
            vec![stream],
            "test-owner",
            fence,
            &now,
            timeout,
            || false,
            None,
            None,
            BTreeMap::new(),
            progress.clone(),
            false,
        )
        .unwrap();
        let record: serde_json::Value =
            serde_json::from_slice(&store.objects[&receipt.prepared_path].bytes).unwrap();
        assert_eq!(record.get("run_progress").is_some(), progress.is_some());
        let manifest =
            materialize_run_manifest(&mut store, "conn", "progress-run", timeout).unwrap();
        assert_eq!(manifest.run_progress, progress);
        let encoded = serde_json::to_value(&manifest).unwrap();
        assert_eq!(encoded.get("run_progress").is_some(), progress.is_some());
        if progress.is_some() {
            assert_eq!(encoded["run_progress"]["progress"], false);
            assert_eq!(
                encoded["run_progress"]["streams"][0]["reason"],
                "stepped_window"
            );
            assert_eq!(encoded["run_progress"]["empty_streams"][0], "countries");
        }
        let Some(RunInspection::Terminal(status)) =
            inspect_run_status(&mut store, "conn", "progress-run", timeout).unwrap()
        else {
            panic!("the run is terminal");
        };
        assert_eq!(status.run_progress, progress);
        // A record written before the field existed reads back as unknown, not as `false`.
        let mut older = record.clone();
        older.as_object_mut().unwrap().remove("run_progress");
        let older: PreparedCommitRecord = serde_json::from_value(older).unwrap();
        assert_eq!(older.run_progress, None);
    }
}

#[test]
fn invalid_destination_buffer_peak_is_refused_before_publication() {
    for peak in [0, (1_u64 << 40) + 1] {
        let mut store = MemoryStore::default();
        assert_eq!(
            commit_selected_streams_supervised_with_buffer_peak(
                &mut store,
                Vec::new(),
                "test-owner",
                1,
                &now,
                std::time::Duration::from_secs(1),
                || false,
                Some(peak),
            ),
            Err(CommitError::InvalidPreparedOutput)
        );
        assert_eq!(store.cas_calls, 0);
        assert!(store.objects.is_empty());
    }
}

#[test]
fn source_schema_checkpoints_reload_latest_snapshot_without_double_counting() {
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    let (_, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "schema-checkpoints",
        "attempt",
        "worker",
        now(),
        lease_policy(),
        timeout,
        test_manifest_inputs(vec!["items".into()]),
    )
    .unwrap();
    for (position, examined) in [(0, 2), (1, 5)] {
        let mut stream = incremental_prepared(
            "schema-checkpoints",
            &format!("staging/conn/schema-checkpoints/attempt/part-{position}.avro"),
            Some(checkpoint("cursor")),
            None,
            1,
        );
        stream.source_schema_observation = Some(crate::execution::SourceSchemaObservation {
            examined,
            matching: examined - 1,
            mismatching: 1,
        });
        commit_checkpoint(
            &mut store,
            stream,
            "worker",
            fence,
            &now,
            &|| Some(std::time::Duration::from_secs(30)),
            timeout,
        )
        .unwrap();
    }
    finish_failed_run(
        &mut store,
        "conn",
        "schema-checkpoints",
        "attempt",
        "worker",
        fence,
        now(),
        TerminalStatus::Failed,
        Some("execution_failed"),
        timeout,
    )
    .unwrap();
    let manifest = read_run_manifest(&mut store, "conn", "schema-checkpoints", timeout).unwrap();
    assert_eq!(
        manifest.source_schema_observations["items"],
        crate::execution::SourceSchemaObservation {
            examined: 5,
            matching: 4,
            mismatching: 1,
        }
    );
    assert_eq!(manifest.checkpoint_outputs.len(), 2);
    // Prepared streams without observations omit the diagnostic metadata entirely.
    let plain = prepared(
        "legacy-schema",
        "items",
        WriteMode::Append,
        "staging/conn/legacy-schema/attempt/p.avro",
    );
    let bytes = serde_json::to_vec(&plain).unwrap();
    assert!(
        !String::from_utf8(bytes.clone())
            .unwrap()
            .contains("source_schema_observation")
    );
    assert_eq!(
        serde_json::from_slice::<PreparedStream>(&bytes)
            .unwrap()
            .source_schema_observation,
        None
    );
}

#[test]
fn source_schema_active_snapshots_reject_unselected_keys_and_invalid_counts() {
    for (key, value) in [
        (
            "unselected",
            crate::execution::SourceSchemaObservation {
                examined: 1,
                matching: 1,
                mismatching: 0,
            },
        ),
        (
            "items",
            crate::execution::SourceSchemaObservation {
                examined: 1,
                matching: 2,
                mismatching: 0,
            },
        ),
    ] {
        let mut store = MemoryStore::default();
        let timeout = std::time::Duration::from_secs(1);
        claim_run_with_manifest_inputs(
            &mut store,
            "conn",
            "invalid-schema",
            "attempt",
            "worker",
            now(),
            lease_policy(),
            timeout,
            test_manifest_inputs(vec!["items".into()]),
        )
        .unwrap();
        let object = store
            .objects
            .get_mut("pipelines/conn/commit-pointer.json")
            .unwrap();
        let mut pointer: CommitPointer = serde_json::from_slice(&object.bytes).unwrap();
        pointer
            .active_run
            .as_mut()
            .unwrap()
            .source_schema_observations
            .insert(key.into(), value);
        object.bytes = serde_json::to_vec(&pointer).unwrap();
        let writes = store.cas_calls;
        assert!(matches!(
            read_pointer(&mut store, "conn", timeout),
            Err(CommitError::InvalidPointer)
        ));
        assert_eq!(store.cas_calls, writes);
    }
}

#[test]
fn read_idle_manifest_handles_absent_pointer_and_pointer_from_another_attempt() {
    let timeout = std::time::Duration::from_secs(1);
    let now = Utc::now();
    let policy = object_run_lease_policy(60).unwrap();

    // Absent pointer returns Ok(None) without writing anything to the store.
    let mut store = MemoryStore::default();
    let cfg = test_manifest_inputs(vec!["items".into()]);
    let absent = read_idle_manifest(
        &mut store,
        "conn",
        "idle-run",
        "idle-attempt",
        cfg.clone(),
        now,
        timeout,
    )
    .unwrap();
    assert!(absent.is_none());
    assert!(store.objects.is_empty());

    // Pointer holding only an active lease from another attempt yields newest_committed_run = None.
    claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "other-run",
        "other-attempt",
        "other-worker",
        now,
        policy,
        timeout,
        cfg.clone(),
    )
    .unwrap();
    let snapshot_before = store.objects[&pointer_path("conn")].clone();
    let before_first_commit = read_idle_manifest(
        &mut store,
        "conn",
        "idle-run",
        "idle-attempt",
        cfg.clone(),
        now,
        timeout,
    )
    .unwrap()
    .expect("pointer exists");
    assert_eq!(before_first_commit.run_id, "idle-run");
    assert_eq!(before_first_commit.attempt_id, "idle-attempt");
    assert_eq!(
        before_first_commit.idle,
        Some(IdleRun {
            newest_committed_run: None,
            ..IdleRun::default()
        })
    );
    assert_eq!(store.objects[&pointer_path("conn")], snapshot_before);

    // Commit a run, then claim another attempt: read_idle_manifest sees newest committed run r1.
    let mut store = MemoryStore::default();
    let mut p = prepared(
        "r1",
        "items",
        WriteMode::Append,
        "staging/conn/r1/a1/part.avro",
    );
    p.objects.clear();
    commit_for_test(&mut store, p, timeout).unwrap();
    claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "other-active-run",
        "other-attempt",
        "other-worker",
        now,
        policy,
        timeout,
        cfg.clone(),
    )
    .unwrap();
    let pointer_after_claim = store.objects[&pointer_path("conn")].clone();
    let after_commit = read_idle_manifest(
        &mut store,
        "conn",
        "idle-run-2",
        "idle-attempt-2",
        cfg,
        now,
        timeout,
    )
    .unwrap()
    .expect("pointer exists");
    assert_eq!(
        after_commit.idle,
        Some(IdleRun {
            newest_committed_run: Some("r1".to_owned()),
            ..IdleRun::default()
        })
    );
    assert_eq!(store.objects[&pointer_path("conn")], pointer_after_claim);
}
