use super::*;
use crate::commit::tests::{MemoryStore, identity, now, object, test_manifest_inputs};
use crate::commit::{
    AttemptScope, RepartitionRecord, StagedListing, VersionedObject, ViewSegment, ViewSegmentRef,
    WriteMode, inspect_run_status, unreferenced_staging, view_segment_path,
};
use sha2::{Digest, Sha256};
use std::time::Duration;

const T: Duration = Duration::from_secs(20);
const POINTER: &str = "connections/conn/commit-pointer.json";

fn fixture(count: usize) -> (MemoryStore, Vec<ObjectRef>, Vec<ViewSegmentRef>) {
    let mut store = MemoryStore::default();
    let objects: Vec<_> = (0..count)
        .map(|index| {
            let attempt = if index % 2 == 0 { "first" } else { "final" };
            object(
                &format!("staging/conn/rewrite/{attempt}/stream-00000/part-{index:05}.avro"),
                index as u64 + 1,
            )
        })
        .collect();
    let segments: Vec<_> = objects
        .chunks(128)
        .map(|chunk| {
            let value = ViewSegment {
                schema_version: crate::commit::VIEW_SEGMENT_SCHEMA_VERSION,
                connection_id: "conn".into(),
                stream: "items".into(),
                objects: chunk.to_vec(),
            };
            let bytes = serde_json::to_vec(&value).unwrap();
            let sha256 = hex::encode(Sha256::digest(&bytes));
            let path = view_segment_path("conn", &sha256);
            let len = bytes.len() as u64;
            let generation = store.create_immutable(&path, bytes, T).unwrap();
            ViewSegmentRef {
                path,
                generation,
                sha256,
                bytes: len,
                objects: chunk.len() as u64,
            }
        })
        .collect();
    let inputs = test_manifest_inputs(vec!["items".into()]);
    let record = RepartitionRecord {
        version: 2,
        connection_id: "conn".into(),
        run_id: "rewrite".into(),
        attempt_id: "final".into(),
        plan_sha256: "a".repeat(64),
        source_semantic_sha256: inputs.source_semantic_sha256.clone(),
        connection_semantic_sha256: inputs.connection_semantic_sha256.clone(),
        stream: "items".into(),
        target_identity: identity("schema", "avro"),
        expected_mode: WriteMode::Append,
        outputs: Vec::new(),
        output_segments: segments.clone(),
        attempts: ["first", "final"]
            .map(|attempt| AttemptScope {
                run_id: "rewrite".into(),
                attempt_id: attempt.into(),
            })
            .into(),
        output_records: Some(count as u64),
        binding_sha256: Some("b".repeat(64)),
        created_at: now(),
        finished_at: now(),
        manifest_inputs: inputs,
    };
    let bytes = serde_json::to_vec(&record).unwrap();
    let sha256 = hex::encode(Sha256::digest(&bytes));
    let path = "maintenance/conn/rewrite/final.json";
    let len = bytes.len() as u64;
    let generation = store.create_immutable(path, bytes, T).unwrap();
    let mut pointer = CommitPointer::empty();
    pointer.schema_version = crate::commit::POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE;
    pointer.terminal_outcomes.push(ObjectRef {
        path: path.into(),
        generation,
        sha256,
        bytes: len,
        records: count as u64,
    });
    store
        .create_immutable(POINTER, serde_json::to_vec(&pointer).unwrap(), T)
        .unwrap();
    (store, objects, segments)
}

#[test]
fn segmented_maintenance_manifest_preserves_cross_attempt_order_and_complete_counts() {
    let (mut store, objects, _) = fixture(6_000);
    let manifest = read_run_manifest(&mut store, "conn", "rewrite", T).unwrap();
    assert_eq!(manifest.counts.output_objects, objects.len());
    assert_eq!(manifest.counts.records, objects.len() as u64);
    for (actual, expected) in manifest.outputs.iter().zip(objects) {
        assert_eq!(actual.uri, format!("gs://test-bucket/{}", expected.path));
        assert_eq!(actual.generation, expected.generation);
        assert_eq!(actual.sha256, expected.sha256);
    }
}

#[test]
fn manifest_refuses_large_materialization_but_run_status_remains_available() {
    let (mut store, _, _) = fixture(MAX_MAINTENANCE_MANIFEST_OBJECTS + 1);
    assert_eq!(
        read_run_manifest(&mut store, "conn", "rewrite", T),
        Err(CommitError::InvalidManifest)
    );
    let creates = store.create_calls;
    assert_eq!(
        materialize_run_manifest(&mut store, "conn", "rewrite", T),
        Err(CommitError::InvalidManifest)
    );
    assert_eq!(store.create_calls, creates);
    assert!(matches!(
        inspect_run_status(&mut store, "conn", "rewrite", T).unwrap(),
        Some(RunInspection::Terminal(status)) if status.status == TerminalStatus::Succeeded
    ));
    assert!(!store.objects.contains_key("runs/conn/rewrite.json"));
}

#[test]
fn maintenance_manifest_rejects_invalid_segments_and_output_evidence() {
    let (mut store, objects, segments) = fixture(300);
    let saved = store.objects.remove(&segments[1].path).unwrap();
    assert!(read_run_manifest(&mut store, "conn", "rewrite", T).is_err());
    store.objects.insert(
        segments[1].path.clone(),
        VersionedObject {
            generation: saved.generation + 1,
            bytes: saved.bytes.clone(),
        },
    );
    assert!(read_run_manifest(&mut store, "conn", "rewrite", T).is_err());
    store.objects.insert(segments[1].path.clone(), saved);
    store.corrupt_outputs.insert(objects[299].path.clone());
    let creates = store.create_calls;
    assert!(materialize_run_manifest(&mut store, "conn", "rewrite", T).is_err());
    assert_eq!(store.create_calls, creates);
    assert!(!store.objects.contains_key("runs/conn/rewrite.json"));
}

#[test]
fn materialized_maintenance_manifest_is_readable_on_retry_or_refused_before_create() {
    let (mut small, _, _) = fixture(100);
    let first = materialize_run_manifest(&mut small, "conn", "rewrite", T).unwrap();
    let saved = small.objects["runs/conn/rewrite.json"].clone();
    assert!(saved.bytes.len() <= MAX_POINTER_BYTES);
    assert_eq!(
        materialize_run_manifest(&mut small, "conn", "rewrite", T).unwrap(),
        first
    );
    assert_eq!(small.objects["runs/conn/rewrite.json"], saved);
    let (mut large, _, _) = fixture(6_000);
    assert!(
        serde_json::to_vec(&read_run_manifest(&mut large, "conn", "rewrite", T).unwrap())
            .unwrap()
            .len()
            > MAX_POINTER_BYTES
    );
    let creates = large.create_calls;
    assert_eq!(
        materialize_run_manifest(&mut large, "conn", "rewrite", T),
        Err(CommitError::InvalidManifest)
    );
    assert_eq!(large.create_calls, creates);
    assert!(!large.objects.contains_key("runs/conn/rewrite.json"));
}

#[test]
fn maintenance_manifest_does_not_project_unrelated_extraction_checkpoints() {
    let (mut store, _, _) = fixture(1);
    let saved = store.objects.get_mut(POINTER).unwrap();
    let mut pointer = decode_pointer(&saved.bytes).unwrap();
    pointer.archive_head = Some(crate::commit::ArchiveRef {
        path: crate::commit::archive_segment_path("conn", 1, &"a".repeat(64)),
        generation: 1000,
        sha256: "a".repeat(64),
        bytes: 200,
        sequence: 1,
    });
    saved.bytes = serde_json::to_vec(&pointer).unwrap();
    let manifest = read_run_manifest(&mut store, "conn", "rewrite", T).unwrap();
    assert_eq!(manifest.counts.output_objects, 1);
    assert!(manifest.checkpoint_outputs.is_empty());
}

#[test]
fn gc_protects_segmented_maintenance_history_and_refuses_unknown_history() {
    let (mut store, objects, segments) = fixture(300);
    let old = now() - chrono::Duration::days(3);
    let listed = [
        StagedListing {
            path: objects[0].path.clone(),
            generation: objects[0].generation,
            updated_at: old,
            bytes: 1,
        },
        StagedListing {
            path: objects[299].path.clone(),
            generation: objects[299].generation,
            updated_at: old,
            bytes: 1,
        },
        StagedListing {
            path: "staging/conn/orphan/attempt/stream-00000/part-00000.avro".into(),
            generation: 999,
            updated_at: old,
            bytes: 1,
        },
    ];
    let garbage = unreferenced_staging(
        &mut store,
        "conn",
        &listed,
        now(),
        Duration::from_secs(86_400),
        T,
    )
    .unwrap();
    assert_eq!(garbage, vec![listed[2].clone()]);
    store.objects.remove(&segments[1].path);
    assert!(
        unreferenced_staging(
            &mut store,
            "conn",
            &listed,
            now(),
            Duration::from_secs(86_400),
            T
        )
        .is_err()
    );
}

#[test]
fn version_eight_survives_ordinary_claim_failure_and_continuation_removal() {
    use crate::commit::tests::lease_policy;
    use crate::commit::{claim_run_with_manifest_inputs, finish_failed_run};
    let (mut store, _, _) = fixture(1);
    let (_, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "next",
        "attempt",
        "owner",
        now(),
        lease_policy(),
        T,
        test_manifest_inputs(vec!["items".into()]),
    )
    .unwrap();
    finish_failed_run(
        &mut store,
        "conn",
        "next",
        "attempt",
        "owner",
        fence,
        now(),
        TerminalStatus::Failed,
        Some("execution_failed"),
        T,
    )
    .unwrap();
    let mut pointer = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    pointer.continuations.insert(
        "items".into(),
        crate::commit::ContinuationRef {
            key: "f".repeat(64),
            generation_id: "next-attempt".into(),
            attempts: vec![AttemptScope {
                run_id: "next".into(),
                attempt_id: "attempt".into(),
            }],
        },
    );
    pointer.drop_continuation("items");
    assert_eq!(
        pointer.schema_version,
        crate::commit::POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE
    );
    assert!(pointer.has_valid_schema_version());
    pointer.schema_version = crate::commit::POINTER_SCHEMA_VERSION_REPAIRS + 1;
    assert!(decode_pointer(&serde_json::to_vec(&pointer).unwrap()).is_err());
}
