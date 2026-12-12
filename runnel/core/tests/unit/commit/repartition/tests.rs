use super::*;
use crate::commit::tests::*;
use crate::commit::*;
use serde_json::json;

const TIMEOUT: Duration = Duration::from_secs(3);
const POINTER: &str = "connections/conn/commit-pointer.json";

fn fixture() -> (MemoryStore, RepartitionPlan) {
    fixture_with_prefix("")
}

fn fixture_with_prefix(prefix: &str) -> (MemoryStore, RepartitionPlan) {
    let mut store = MemoryStore::default();
    let source_doc = json!({"type":"record", "name":"source"});
    let target_doc = json!({"type":"record", "name":"target"});
    let mut source = identity("source", "avro");
    source.schema = crate::mapping::schema_document_identity(&source_doc).unwrap();
    let mut target = source.clone();
    target.schema = crate::mapping::schema_document_identity(&target_doc).unwrap();
    record_output_schema(&mut store, "conn", &source, &source_doc, TIMEOUT).unwrap();
    record_output_schema(&mut store, "conn", &target, &target_doc, TIMEOUT).unwrap();
    let prefix_path = if prefix.is_empty() {
        String::new()
    } else {
        format!("{prefix}/")
    };
    let source_path =
        format!("{prefix_path}_runnel/staging/conn/base/attempt/stream=items/part-00000.avro");
    let mut base = prepared("base", "items", WriteMode::Append, &source_path);
    base.identity = source;
    commit_for_test(&mut store, base, TIMEOUT).unwrap();
    let current = store.objects[POINTER].clone();
    let mut pointer = decode_pointer(&current.bytes).unwrap();
    pointer
        .streams
        .insert("other".into(), pointer.streams["items"].clone());
    pointer
        .cursor_states
        .insert("items".into(), checkpoint("cursor"));
    pointer.metadata_generations.insert(
        "items".into(),
        RecordGeneration {
            published_id: 1,
            reservation: RecordReservation {
                run_id: "base".into(),
                generation_id: 1,
                extracted_at: now(),
                next_ordinal: 4,
                loaded_at: None,
            },
            published_loaded_at: None,
        },
    );
    pointer.metadata_generations.insert(
        "other".into(),
        pointer.metadata_generations["items"].clone(),
    );
    pointer.schema_version = POINTER_SCHEMA_VERSION_RECORD_METADATA;
    assert!(matches!(
        store.compare_and_swap(
            POINTER,
            Some(current.generation),
            serde_json::to_vec(&pointer).unwrap(),
            TIMEOUT
        ),
        Ok(CasResult::Written { .. })
    ));
    let plan = plan_repartition(
        &mut store,
        "conn",
        "items",
        &"b".repeat(64),
        &"d".repeat(64),
        &"f".repeat(64),
        "gcs",
        "test-bucket",
        prefix,
        WriteMode::Append,
        target,
        TIMEOUT,
    )
    .unwrap();
    (store, plan)
}

#[test]
fn producer_scope_uses_the_exact_nested_destination_prefix() {
    let prefix = "_runnel/staging/conn/nested";
    let (_store, plan) = fixture_with_prefix(prefix);
    assert_eq!(plan.target_prefix, prefix);
    assert!(
        plan.source_objects[0]
            .path
            .starts_with(&format!("{prefix}/_runnel/staging/conn/base/attempt/"))
    );
}

#[test]
fn publication_preserves_state_and_reconciles_lost_acknowledgement() {
    let (mut store, plan) = fixture();
    let before = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    // First CAS is claim; second CAS publishes but its response is lost.
    store.lose_cas_response_on = Some(store.cas_calls + 2);
    let result = run_repartition(
        &mut store,
        &plan,
        "maint",
        "attempt",
        "owner",
        &now,
        &crate::execution::NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        |_, _| {
            Ok(vec![object(
                "_runnel/staging/conn/maint/attempt/stream=items/partition_date=2026-01-01/part-00000.avro",
                1,
            )])
        },
    )
    .unwrap();
    assert!(!result.reused);
    let after = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    assert_eq!(after.cursor_states, before.cursor_states);
    assert_eq!(after.metadata_generations, before.metadata_generations);
    assert_eq!(after.streams["other"], before.streams["other"]);
    assert_eq!(after.schema_version, POINTER_SCHEMA_VERSION_MAINTENANCE);
    assert_eq!(after.streams["items"].identity, plan.target_identity);
    assert!(repartition_completed(&mut store, &plan, "maint", TIMEOUT).unwrap());
    let status = read_run_manifest(&mut store, "conn", "maint", TIMEOUT).unwrap();
    assert_eq!(status.status, TerminalStatus::Succeeded);
    assert_eq!(status.counts.records, 1);
    assert_eq!(status.counts.output_objects, 1);
    assert_eq!(status.outputs, vec![ManifestOutput {
        stream: "items".into(),
        uri: "gs://test-bucket/_runnel/staging/conn/maint/attempt/stream=items/partition_date=2026-01-01/part-00000.avro".into(),
        generation: 1, sha256: "a".repeat(64), bytes: 10, records: 1,
    }]);
    let retry = run_repartition(
        &mut store,
        &plan,
        "maint",
        "retry",
        "owner",
        &now,
        &crate::execution::NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        |_, _| panic!("must not rewrite"),
    );
    assert!(retry.unwrap().reused);
}

#[test]
fn changed_checkpoint_rejects_stale_plan_before_rewrite() {
    let (mut store, plan) = fixture();
    let current = store.objects[POINTER].clone();
    let mut pointer = decode_pointer(&current.bytes).unwrap();
    pointer.cursor_states.get_mut("items").unwrap().value = json!("2026-10-02");
    store
        .compare_and_swap(
            POINTER,
            Some(current.generation),
            serde_json::to_vec(&pointer).unwrap(),
            TIMEOUT,
        )
        .unwrap();
    let result = run_repartition(
        &mut store,
        &plan,
        "maint",
        "attempt",
        "owner",
        &now,
        &crate::execution::NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        |_, _| panic!("stale plan must not rewrite"),
    );
    assert_eq!(result.unwrap_err(), CommitError::ConcurrentModification);
    let after = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    assert_eq!(after.streams["items"].identity, plan.source_identity);
}

#[test]
fn failed_verification_cancellation_and_fence_loss_keep_the_old_view_and_state() {
    const OUTPUT: &str =
        "_runnel/staging/conn/maint/attempt/stream=items/partition_date=2026-01-01/part-00000.avro";
    for case in ["verification", "cancel", "fence"] {
        let (mut store, plan) = fixture();
        let before = decode_pointer(&store.objects[POINTER].bytes).unwrap();
        if case == "verification" {
            store.missing_outputs.insert(OUTPUT.into());
        }
        if case == "fence" {
            store.fence_on_conflict_call = Some(store.cas_calls + 2);
        }
        let result = run_repartition(
            &mut store,
            &plan,
            "maint",
            "attempt",
            "owner",
            &now,
            &crate::execution::NeverCancelled,
            lease_policy(),
            TIMEOUT,
            test_manifest_inputs(vec!["items".into()]),
            |_, _| {
                if case == "cancel" {
                    return Err(CommitError::Cancelled);
                }
                Ok(vec![object(OUTPUT, 1)])
            },
        );
        assert!(result.is_err(), "{case}");
        let after = decode_pointer(&store.objects[POINTER].bytes).unwrap();
        assert_eq!(after.streams, before.streams, "{case}");
        assert_eq!(after.cursor_states, before.cursor_states, "{case}");
        assert_eq!(
            after.metadata_generations, before.metadata_generations,
            "{case}"
        );
    }
}

#[test]
fn renewal_and_conflicting_cas_preserve_the_snapshot() {
    let (mut store, plan) = fixture();
    let current = std::cell::Cell::new(now());
    // Claim CAS, lease renewal CAS, then a transient conflict on publication.
    store.conflict_on_cas = Some(store.cas_calls + 3);
    let result = run_repartition(
        &mut store,
        &plan,
        "maint",
        "attempt",
        "owner",
        &|| current.get(),
        &crate::execution::NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        |control, _| {
            current.set(now() + chrono::Duration::seconds(11));
            control.supervise_lease(current.get(), TIMEOUT)?;
            Ok(vec![object(
                "_runnel/staging/conn/maint/attempt/stream=items/partition_date=2026-01-01/part-00000.avro",
                1,
            )])
        },
    );
    assert!(result.is_ok(), "{result:?}");
    let after = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    assert_eq!(after.streams["items"].identity, plan.target_identity);
    assert_eq!(
        after.metadata_generations["items"].reservation.next_ordinal,
        4
    );
}

#[test]
fn excessive_view_is_rejected_before_producer_scanning() {
    let (mut store, _) = fixture();
    let current = store.objects[POINTER].clone();
    let mut pointer = decode_pointer(&current.bytes).unwrap();
    let entry = pointer.streams["items"].objects[0].clone();
    pointer.streams.get_mut("items").unwrap().objects = vec![entry; MAX_REPARTITION_OBJECTS + 1];
    store
        .compare_and_swap(
            POINTER,
            Some(current.generation),
            serde_json::to_vec(&pointer).unwrap(),
            TIMEOUT,
        )
        .unwrap();
    let target = pointer.streams["items"].identity.clone();
    let result = plan_repartition(
        &mut store,
        "conn",
        "items",
        &"b".repeat(64),
        &"d".repeat(64),
        &"f".repeat(64),
        "gcs",
        "test-bucket",
        "",
        WriteMode::Append,
        target,
        TIMEOUT,
    );
    assert_eq!(result.unwrap_err(), CommitError::InvalidPreparedOutput);
}

#[test]
fn unknown_terminal_prefix_still_refuses_claim_at_maintenance_version() {
    let (mut store, _) = fixture();
    let current = store.objects[POINTER].clone();
    let mut pointer = decode_pointer(&current.bytes).unwrap();
    pointer.schema_version = POINTER_SCHEMA_VERSION_MAINTENANCE;
    pointer
        .terminal_outcomes
        .push(object("unknown/conn/alien/attempt.json", 1));
    store
        .compare_and_swap(
            POINTER,
            Some(current.generation),
            serde_json::to_vec(&pointer).unwrap(),
            TIMEOUT,
        )
        .unwrap();
    let result = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "new",
        "attempt",
        "owner",
        now(),
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
    );
    assert_eq!(result.unwrap_err(), CommitError::UnregisteredDestination);
}

#[test]
fn maintenance_outputs_remain_protected_after_overwrite_and_archival() {
    let (mut store, plan) = fixture();
    let path =
        "_runnel/staging/conn/maint/attempt/stream=items/partition_date=2026-01-01/part-00000.avro";
    run_repartition(
        &mut store,
        &plan,
        "maint",
        "attempt",
        "owner",
        &now,
        &crate::execution::NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        |_, _| Ok(vec![object(path, 1)]),
    )
    .unwrap();
    let current = store.objects[POINTER].clone();
    let mut pointer = decode_pointer(&current.bytes).unwrap();
    // Simulate a later whole-stream overwrite and enough outcomes to archive maintenance.
    pointer.streams.get_mut("items").unwrap().objects.clear();
    for i in 0..=INLINE_TERMINAL_OUTCOMES_MAX {
        pointer
            .terminal_outcomes
            .push(object(&format!("outcomes/conn/noise{i}/attempt.json"), 1));
    }
    archive_overflow(&mut store, "conn", &mut pointer, TIMEOUT).unwrap();
    assert!(pointer.archive_head.is_some());
    assert!(
        !pointer
            .terminal_outcomes
            .iter()
            .any(|entry| entry.path.starts_with("maintenance/"))
    );
    store
        .compare_and_swap(
            POINTER,
            Some(current.generation),
            serde_json::to_vec(&pointer).unwrap(),
            TIMEOUT,
        )
        .unwrap();
    let listed = vec![StagedListing {
        path: path.into(),
        generation: 1,
        updated_at: now() - chrono::Duration::days(2),
        bytes: 1,
    }];
    let garbage = unreferenced_staging(
        &mut store,
        "conn",
        &listed,
        now(),
        Duration::from_secs(86_400),
        TIMEOUT,
    )
    .unwrap();
    assert!(garbage.is_empty());
    assert!(repartition_completed(&mut store, &plan, "maint", TIMEOUT).unwrap());
}

#[test]
fn cancellation_after_output_verification_never_publishes() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    struct Cancel(Arc<AtomicBool>);
    impl crate::execution::CancellationPort for Cancel {
        fn is_cancelled(&self) -> bool {
            self.0.load(Ordering::SeqCst)
        }
    }
    struct CancelOnOutput {
        inner: MemoryStore,
        cancel: Arc<AtomicBool>,
    }
    impl CommitControlPort for CancelOnOutput {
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
            generation: Option<u64>,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<CasResult, CommitError> {
            self.inner
                .compare_and_swap(path, generation, bytes, timeout)
        }
        fn verify_output(
            &mut self,
            object: &ObjectRef,
            timeout: Duration,
        ) -> Result<(), CommitError> {
            self.inner.verify_output(object, timeout)?;
            if object.path.contains("_runnel/staging/conn/maint/") {
                self.cancel.store(true, Ordering::SeqCst);
            }
            Ok(())
        }
    }
    let (store, plan) = fixture();
    let before = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    let flag = Arc::new(AtomicBool::new(false));
    let cancel = Cancel(flag.clone());
    let mut wrapped = CancelOnOutput {
        inner: store,
        cancel: flag,
    };
    let result = run_repartition(
        &mut wrapped,
        &plan,
        "maint",
        "attempt",
        "owner",
        &now,
        &cancel,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        |_, _| {
            Ok(vec![object(
                "_runnel/staging/conn/maint/attempt/stream=items/partition_date=2026-01-01/part-00000.avro",
                1,
            )])
        },
    );
    assert_eq!(result.unwrap_err(), CommitError::Cancelled);
    let after = decode_pointer(&wrapped.inner.objects[POINTER].bytes).unwrap();
    assert_eq!(after.streams, before.streams);
    assert_eq!(after.cursor_states, before.cursor_states);
    assert_eq!(after.metadata_generations, before.metadata_generations);
}

#[test]
fn renewal_during_slow_archive_rebases_before_pointer_cas() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    struct SlowArchive {
        inner: MemoryStore,
        advanced: Arc<AtomicBool>,
    }
    impl CommitControlPort for SlowArchive {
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
            let result = self.inner.create_immutable(path, bytes, timeout);
            if path.contains("/pointer-archive/") {
                self.advanced.store(true, Ordering::SeqCst);
            }
            result
        }
        fn compare_and_swap(
            &mut self,
            path: &str,
            generation: Option<u64>,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<CasResult, CommitError> {
            self.inner
                .compare_and_swap(path, generation, bytes, timeout)
        }
        fn verify_output(
            &mut self,
            object: &ObjectRef,
            timeout: Duration,
        ) -> Result<(), CommitError> {
            self.inner.verify_output(object, timeout)
        }
    }
    let (mut store, plan) = fixture();
    let observed = store.objects[POINTER].clone();
    let mut pointer = decode_pointer(&observed.bytes).unwrap();
    while pointer.terminal_outcomes.len() < INLINE_TERMINAL_OUTCOMES_MAX {
        let index = pointer.terminal_outcomes.len();
        // Keep the real base terminal last: idle-run recovery materializes it.
        pointer.terminal_outcomes.insert(
            0,
            object(&format!("outcomes/conn/noise{index}/attempt.json"), 1),
        );
    }
    store
        .compare_and_swap(
            POINTER,
            Some(observed.generation),
            serde_json::to_vec(&pointer).unwrap(),
            TIMEOUT,
        )
        .unwrap();
    let advanced = Arc::new(AtomicBool::new(false));
    let clock_flag = advanced.clone();
    let clock = || {
        if clock_flag.load(Ordering::SeqCst) {
            now() + chrono::Duration::seconds(11)
        } else {
            now()
        }
    };
    let mut store = SlowArchive {
        inner: store,
        advanced,
    };
    let result = run_repartition(
        &mut store,
        &plan,
        "maint",
        "attempt",
        "owner",
        &clock,
        &crate::execution::NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        |_, _| {
            Ok(vec![object(
                "_runnel/staging/conn/maint/attempt/stream=items/partition_date=2026-01-01/part-00000.avro",
                1,
            )])
        },
    );
    assert!(result.is_ok(), "{result:?}");
    assert!(clock_flag.load(Ordering::SeqCst));
    let after = decode_pointer(&store.inner.objects[POINTER].bytes).unwrap();
    assert_eq!(after.streams["items"].identity, plan.target_identity);
    assert_eq!(after.cursor_states, pointer.cursor_states);
    assert_eq!(after.metadata_generations, pointer.metadata_generations);
}

fn rewrite_base_record(store: &mut MemoryStore, update: impl FnOnce(&mut PreparedCommitRecord)) {
    use sha2::{Digest, Sha256};
    let path = "commits/conn/base/attempt.json";
    let mut record: PreparedCommitRecord =
        serde_json::from_slice(&store.objects[path].bytes).unwrap();
    update(&mut record);
    let bytes = serde_json::to_vec(&record).unwrap();
    let sha256 = hex::encode(Sha256::digest(&bytes));
    let records: u64 = record
        .streams
        .iter()
        .flat_map(|stream| &stream.objects)
        .map(|item| item.records)
        .sum();
    store.objects.get_mut(path).unwrap().bytes = bytes.clone();
    let current = store.objects[POINTER].clone();
    let mut pointer = decode_pointer(&current.bytes).unwrap();
    for reference in pointer.terminal_outcomes.iter_mut().chain(
        pointer
            .history
            .iter_mut()
            .filter_map(|entry| entry.prepared_record.as_mut()),
    ) {
        if reference.path == path {
            reference.sha256 = sha256.clone();
            reference.bytes = bytes.len() as u64;
            reference.records = records;
        }
    }
    store
        .compare_and_swap(
            POINTER,
            Some(current.generation),
            serde_json::to_vec(&pointer).unwrap(),
            TIMEOUT,
        )
        .unwrap();
}

#[test]
fn selected_producer_validation_ignores_missing_unrelated_output_but_rejects_malformed_record() {
    let (mut store, original) = fixture();
    let unrelated = "_runnel/staging/conn/base/attempt/stream=other/part-00000.avro";
    rewrite_base_record(&mut store, |record| {
        let mut other = record.streams[0].clone();
        other.stream = "other".into();
        other.objects = vec![object(unrelated, 1)];
        record.streams.push(other);
        record.manifest_inputs.selected_streams = 2;
        record
            .manifest_inputs
            .selected_stream_names
            .push("other".into());
    });
    store.missing_outputs.insert(unrelated.into());
    let plan = plan_repartition(
        &mut store,
        "conn",
        "items",
        &original.source_semantic_sha256,
        &original.connection_semantic_sha256,
        &original.target_destination_semantic_sha256,
        &original.target_destination_type,
        &original.target_bucket,
        &original.target_prefix,
        original.expected_mode,
        original.target_identity.clone(),
        TIMEOUT,
    )
    .unwrap();
    let result = run_repartition(
        &mut store,
        &plan,
        "maint",
        "attempt",
        "owner",
        &now,
        &crate::execution::NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        |_, _| {
            Ok(vec![object(
                "_runnel/staging/conn/maint/attempt/stream=items/partition_date=2026-01-01/part-00000.avro",
                1,
            )])
        },
    );
    assert!(result.is_ok(), "{result:?}");

    let (mut store, original) = fixture();
    rewrite_base_record(&mut store, |record| {
        record.streams[0].connection_id = "wrong".into()
    });
    let result = plan_repartition(
        &mut store,
        "conn",
        "items",
        &original.source_semantic_sha256,
        &original.connection_semantic_sha256,
        &original.target_destination_semantic_sha256,
        &original.target_destination_type,
        &original.target_bucket,
        &original.target_prefix,
        original.expected_mode,
        original.target_identity,
        TIMEOUT,
    );
    assert!(matches!(result, Err(CommitError::InvalidManifest)));
}

#[test]
fn exhausted_operation_budget_does_not_start_cleanup_reads() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    struct Counting {
        inner: MemoryStore,
        reads: Arc<AtomicUsize>,
    }
    impl CommitControlPort for Counting {
        fn read(
            &mut self,
            path: &str,
            timeout: Duration,
        ) -> Result<Option<VersionedObject>, CommitError> {
            self.reads.fetch_add(1, Ordering::SeqCst);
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
            generation: Option<u64>,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<CasResult, CommitError> {
            self.inner
                .compare_and_swap(path, generation, bytes, timeout)
        }
        fn verify_output(
            &mut self,
            object: &ObjectRef,
            timeout: Duration,
        ) -> Result<(), CommitError> {
            self.inner.verify_output(object, timeout)
        }
    }
    let (inner, plan) = fixture();
    let reads = Arc::new(AtomicUsize::new(0));
    let before_cleanup = reads.clone();
    let at_rewrite = std::cell::Cell::new(0);
    let mut store = Counting { inner, reads };
    let result = run_repartition(
        &mut store,
        &plan,
        "maint",
        "attempt",
        "owner",
        &now,
        &crate::execution::NeverCancelled,
        lease_policy(),
        Duration::from_secs(1),
        test_manifest_inputs(vec!["items".into()]),
        |_, _| {
            at_rewrite.set(before_cleanup.load(Ordering::SeqCst));
            std::thread::sleep(Duration::from_millis(1100));
            Err(CommitError::Cancelled)
        },
    );
    assert_eq!(result.unwrap_err(), CommitError::Cancelled);
    assert!(at_rewrite.get() > 0, "rewrite was reached");
    assert_eq!(store.reads.load(Ordering::SeqCst), at_rewrite.get());
}

#[test]
fn a_repartition_whose_clock_stepped_back_stays_readable() {
    let (mut store, plan) = fixture();
    let clock = std::sync::Mutex::new(now());
    let clock_fn = || *clock.lock().unwrap();
    run_repartition(
        &mut store,
        &plan,
        "maint",
        "attempt",
        "owner",
        &clock_fn,
        &crate::execution::NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        |_, _| {
            // The wall clock steps back an hour while the rewrite runs.
            *clock.lock().unwrap() -= chrono::Duration::hours(1);
            Ok(vec![object(
                "_runnel/staging/conn/maint/attempt/stream=items/partition_date=2026-01-01/part-00000.avro",
                1,
            )])
        },
    )
    .unwrap();
    let manifest = read_run_manifest(&mut store, "conn", "maint", TIMEOUT).unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(manifest.created_at, now());
    assert_eq!(manifest.finished_at, manifest.created_at);
    assert!(repartition_completed(&mut store, &plan, "maint", TIMEOUT).unwrap());
}
