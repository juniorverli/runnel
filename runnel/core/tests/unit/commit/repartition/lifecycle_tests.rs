//! Repartition lifecycle: scope, publication, refusal, cancellation, renewal and protection,
//! each driven through the resumable plan, run and completion functions.
use super::resume_scale_tests::{POINTER, TIMEOUT, fixture, fixture_with, output, rewrite_one};
use super::*;
use crate::commit::tests::{MemoryStore, lease_policy, now, object, test_manifest_inputs};
use crate::commit::*;
use crate::execution::NeverCancelled;
use serde_json::json;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

fn binding() -> String {
    "c".repeat(64)
}

/// Confirm every remaining input of the plan, one output object per input.
fn rewrite_all<S: CommitControlPort>(
    control: &mut crate::execution::DestinationRunControl<'_, S>,
    plan: &RepartitionPlan,
    handle: &mut ContinuationHandle,
    mut position: MaintenancePosition,
) -> Result<(), CommitError> {
    let mut cursor = RepartitionCursor::new(plan)?;
    cursor.seek(position.next_input)?;
    while position.next_input < plan.source_object_count() {
        let batch = cursor.next_batch(control, TIMEOUT)?;
        assert!(!batch.is_empty());
        for input in batch {
            let index = position.next_input;
            position.next_input += 1;
            position.input_bytes += input.bytes;
            position.input_records += input.records;
            position.output_objects += 1;
            confirm_repartition_input(
                control,
                handle,
                position.clone(),
                vec![output("first", index)],
                &now,
                TIMEOUT,
            )?;
        }
    }
    Ok(())
}

fn plan_again(
    store: &mut impl CommitControlPort,
    original: &RepartitionPlan,
) -> Result<RepartitionPlan, CommitError> {
    plan_repartition_segmented(
        store,
        "conn",
        "items",
        &original.source_semantic_sha256,
        &original.pipeline_semantic_sha256,
        &original.target_destination_semantic_sha256,
        &original.target_destination_type,
        &original.target_bucket,
        &original.target_prefix,
        original.expected_mode,
        original.target_identity.clone(),
        TIMEOUT,
    )
}

#[test]
fn producer_scope_uses_the_exact_nested_destination_prefix() {
    let prefix = "_runnel/staging/conn/nested";
    let (mut store, plan, _) = fixture_with(1, prefix, false);
    assert_eq!(plan.target_prefix, prefix);
    assert_eq!(plan.source_object_count(), 1);
    let first = next_repartition_input(&mut store, &plan, 0, TIMEOUT)
        .unwrap()
        .unwrap();
    assert!(first.path.starts_with(&format!(
        "{prefix}/_runnel/staging/conn/source-000/attempt/"
    )));
}

#[test]
fn publication_preserves_state_and_reconciles_lost_acknowledgement() {
    let (mut store, plan, _) = fixture_with(1, "", true);
    let before = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    // Claim, continuation record, registry, confirmed input, then the publication, whose
    // response is lost.
    let final_cas = store.cas_calls + 5;
    store.lose_cas_response_on = Some(final_cas);
    let result = run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "first",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding(),
        rewrite_one,
    )
    .unwrap();
    assert!(!result.reused);
    assert!(result.receipt.is_some());
    let after = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    assert_eq!(after.cursor_states, before.cursor_states);
    assert_eq!(after.metadata_generations, before.metadata_generations);
    assert_eq!(after.streams["other"], before.streams["other"]);
    assert!(after.schema_version >= POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE);
    assert_eq!(after.streams["items"].identity, plan.target_identity);
    assert!(
        repartition_completed_resumable(&mut store, &plan, "maintenance", &binding(), TIMEOUT)
            .unwrap()
    );
    let status = read_run_manifest(&mut store, "conn", "maintenance", TIMEOUT).unwrap();
    assert_eq!(status.status, TerminalStatus::Succeeded);
    assert_eq!(status.counts.records, 1);
    assert_eq!(status.counts.output_objects, 1);
    assert_eq!(status.outputs, vec![ManifestOutput {
        stream: "items".into(),
        uri: "gs://test-bucket/_runnel/staging/conn/maintenance/first/stream=items/partition_date=2026-01-01/part-00000.avro".into(),
        generation: 1, sha256: "a".repeat(64), bytes: 10, records: 1,
    }]);
    let retry = run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "retry",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding(),
        |_, _, _, _| panic!("must not rewrite"),
    );
    assert!(retry.unwrap().reused);
}

#[test]
fn changed_checkpoint_rejects_stale_plan_before_rewrite() {
    let (mut store, plan, _) = fixture(1);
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
    let result = run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "first",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding(),
        |_, _, _, _| panic!("stale plan must not rewrite"),
    );
    assert_eq!(result.unwrap_err(), CommitError::ConcurrentModification);
    let after = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    assert_eq!(after.streams["items"].identity, plan.source_identity);
    assert_eq!(after.streams, pointer.streams);
}

#[test]
fn failed_verification_cancellation_and_fence_loss_keep_the_old_view_and_state() {
    for case in ["verification", "cancel", "fence"] {
        let (mut store, plan, _) = fixture(1);
        let before = decode_pointer(&store.objects[POINTER].bytes).unwrap();
        if case == "verification" {
            store.missing_outputs.insert(output("first", 0).path);
        }
        if case == "fence" {
            // Claim, continuation record, registry, confirmed input, then the publication.
            store.fence_on_conflict_call = Some(store.cas_calls + 5);
        }
        let result = run_repartition_resumable(
            &mut store,
            &plan,
            "maintenance",
            "first",
            "owner",
            &now,
            &NeverCancelled,
            lease_policy(),
            TIMEOUT,
            test_manifest_inputs(vec!["items".into()]),
            &binding(),
            |control, plan, handle, position| {
                if case == "cancel" {
                    return Err(CommitError::Cancelled);
                }
                rewrite_one(control, plan, handle, position)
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
        // The run never published. A failure the run cannot retry (a rejected output) closes
        // the run id as failed, which completion answers with `RunAlreadyTerminal`; any other
        // failure leaves the run id open and not completed.
        match repartition_completed_resumable(&mut store, &plan, "maintenance", &binding(), TIMEOUT)
        {
            Ok(completed) => assert!(!completed, "{case}"),
            Err(CommitError::RunAlreadyTerminal) => {
                let manifest =
                    read_run_manifest(&mut store, "conn", "maintenance", TIMEOUT).unwrap();
                assert_eq!(manifest.status, TerminalStatus::Failed, "{case}");
                assert!(manifest.outputs.is_empty(), "{case}");
                let reused = run_repartition_resumable(
                    &mut store,
                    &plan,
                    "maintenance",
                    "again",
                    "owner",
                    &now,
                    &NeverCancelled,
                    lease_policy(),
                    TIMEOUT,
                    test_manifest_inputs(vec!["items".into()]),
                    &binding(),
                    |_, _, _, _| panic!("a closed run id must not rewrite ({case})"),
                );
                assert_eq!(
                    reused.unwrap_err(),
                    CommitError::RunAlreadyTerminal,
                    "{case}"
                );
            }
            Err(error) => panic!("{case}: unexpected {error:?}"),
        }
    }
}

/// Conflict once on the publishing pointer write and count lease renewals.
struct PublicationConflict {
    inner: MemoryStore,
    conflicts: usize,
    renewals: usize,
}

impl CommitControlPort for PublicationConflict {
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
        let mut renewed = false;
        if path == POINTER {
            let old = self
                .inner
                .objects
                .get(path)
                .and_then(|object| decode_pointer(&object.bytes).ok());
            let new = decode_pointer(&bytes).ok();
            let old_run = old.as_ref().and_then(|pointer| pointer.active_run.as_ref());
            let new_run = new.as_ref().and_then(|pointer| pointer.active_run.as_ref());
            if old_run.is_some() && new_run.is_none() && self.conflicts == 0 {
                self.conflicts += 1;
                return Ok(CasResult::Conflict);
            }
            renewed = old_run.zip(new_run).is_some_and(|(old, new)| {
                old.owner == new.owner && new.lease_deadline > old.lease_deadline
            });
        }
        let result = self
            .inner
            .compare_and_swap(path, expected, bytes, timeout)?;
        if renewed && matches!(result, CasResult::Written { .. }) {
            self.renewals += 1;
        }
        Ok(result)
    }
    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.inner.verify_output(object, timeout)
    }
}

#[test]
fn renewal_and_conflicting_cas_preserve_the_snapshot() {
    let (inner, plan, _) = fixture(1);
    let before = decode_pointer(&inner.objects[POINTER].bytes).unwrap();
    let mut store = PublicationConflict {
        inner,
        conflicts: 0,
        renewals: 0,
    };
    let current = Mutex::new(now());
    let clock = || *current.lock().unwrap();
    let result = run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "first",
        "owner",
        &clock,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding(),
        |control, plan, handle, position| {
            *current.lock().unwrap() = now() + chrono::Duration::seconds(11);
            control.supervise_lease(clock(), TIMEOUT)?;
            rewrite_one(control, plan, handle, position)
        },
    );
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(store.conflicts, 1, "the publication conflicted once");
    assert!(store.renewals >= 1, "the lease was renewed");
    let after = decode_pointer(&store.inner.objects[POINTER].bytes).unwrap();
    assert_eq!(after.streams["items"].identity, plan.target_identity);
    assert_eq!(after.cursor_states, before.cursor_states);
    assert_eq!(after.metadata_generations, before.metadata_generations);
    assert_eq!(
        after.metadata_generations["items"].reservation.next_ordinal,
        1
    );
}

#[test]
fn an_output_count_beyond_the_pointer_capacity_is_refused_before_it_is_confirmed() {
    // A snapshot has no limit on the number of inputs (the segmented scale test plans 4097).
    // The bound is the number of output objects one pointer can reference.
    let (mut store, plan, before) = fixture(2);
    let capacity = crate::commit::continuation::maintenance_output_capacity("conn").unwrap();
    let result = run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "first",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding(),
        |control, plan, handle, _| {
            let input = next_repartition_input(control, plan, 0, TIMEOUT)?.unwrap();
            let position = MaintenancePosition {
                next_input: 1,
                input_bytes: input.bytes,
                input_records: input.records,
                output_objects: capacity + 1,
            };
            assert_eq!(
                confirm_repartition_input(
                    control,
                    handle,
                    position,
                    vec![output("first", 0)],
                    &now,
                    TIMEOUT
                ),
                Err(CommitError::PointerTooLarge)
            );
            assert!(handle.maintenance_position().is_none());
            Err(CommitError::StoreFailure)
        },
    );
    assert_eq!(result.unwrap_err(), CommitError::StoreFailure);
    let after = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    assert_eq!(after.streams, before.streams);
    assert_eq!(after.cursor_states, before.cursor_states);
    assert_eq!(after.metadata_generations, before.metadata_generations);
}

#[test]
fn unknown_terminal_prefix_still_refuses_claim_at_maintenance_version() {
    let (mut store, plan, _) = fixture(1);
    let current = store.objects[POINTER].clone();
    let mut pointer = decode_pointer(&current.bytes).unwrap();
    pointer.schema_version = pointer
        .schema_version
        .max(POINTER_SCHEMA_VERSION_MAINTENANCE);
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
    // The resumable run claims through the same path and never reaches the rewrite.
    let result = run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "first",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding(),
        |_, _, _, _| panic!("an unknown terminal prefix must refuse the claim"),
    );
    assert!(result.is_err());
}

#[test]
fn maintenance_outputs_remain_protected_after_overwrite_and_archival() {
    let (mut store, plan, _) = fixture(1);
    let path = output("first", 0).path;
    run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "first",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding(),
        rewrite_one,
    )
    .unwrap();
    let current = store.objects[POINTER].clone();
    let mut pointer = decode_pointer(&current.bytes).unwrap();
    // Simulate a later whole-stream overwrite and enough outcomes to archive maintenance.
    let view = pointer.streams.get_mut("items").unwrap();
    view.objects.clear();
    view.segments.clear();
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
        path,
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
    assert!(
        repartition_completed_resumable(&mut store, &plan, "maintenance", &binding(), TIMEOUT)
            .unwrap()
    );
}

struct Cancel(Arc<AtomicBool>);

impl crate::execution::CancellationPort for Cancel {
    fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

/// Raise the cancellation flag once a maintenance output has verified.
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
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.inner.compare_and_swap(path, expected, bytes, timeout)
    }
    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.inner.verify_output(object, timeout)?;
        if object.path.contains("_runnel/staging/conn/maintenance/") {
            self.cancel.store(true, Ordering::SeqCst);
        }
        Ok(())
    }
}

#[test]
fn cancellation_after_output_verification_never_publishes() {
    let (store, plan, _) = fixture(1);
    let before = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    let flag = Arc::new(AtomicBool::new(false));
    let cancel = Cancel(flag.clone());
    let mut wrapped = CancelOnOutput {
        inner: store,
        cancel: flag,
    };
    let result = run_repartition_resumable(
        &mut wrapped,
        &plan,
        "maintenance",
        "first",
        "owner",
        &now,
        &cancel,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding(),
        rewrite_one,
    );
    assert_eq!(result.unwrap_err(), CommitError::Cancelled);
    let after = decode_pointer(&wrapped.inner.objects[POINTER].bytes).unwrap();
    assert_eq!(after.streams, before.streams);
    assert_eq!(after.cursor_states, before.cursor_states);
    assert_eq!(after.metadata_generations, before.metadata_generations);
    assert!(
        !repartition_completed_resumable(
            &mut wrapped.inner,
            &plan,
            "maintenance",
            &binding(),
            TIMEOUT
        )
        .unwrap()
    );
}

/// Mark the moment a pointer archive is written.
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
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.inner.compare_and_swap(path, expected, bytes, timeout)
    }
    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.inner.verify_output(object, timeout)
    }
}

#[test]
fn renewal_during_slow_archive_rebases_before_pointer_cas() {
    let (mut store, plan, _) = fixture(1);
    let observed = store.objects[POINTER].clone();
    let mut pointer = decode_pointer(&observed.bytes).unwrap();
    while pointer.terminal_outcomes.len() < INLINE_TERMINAL_OUTCOMES_MAX {
        let index = pointer.terminal_outcomes.len();
        // Keep the real producer terminal last: idle-run recovery materializes it.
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
    let result = run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "first",
        "owner",
        &clock,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding(),
        rewrite_one,
    );
    assert!(result.is_ok(), "{result:?}");
    assert!(clock_flag.load(Ordering::SeqCst));
    let after = decode_pointer(&store.inner.objects[POINTER].bytes).unwrap();
    assert_eq!(after.streams["items"].identity, plan.target_identity);
    assert_eq!(after.cursor_states, pointer.cursor_states);
    assert_eq!(after.metadata_generations, pointer.metadata_generations);
}

fn rewrite_base_record(store: &mut MemoryStore, update: impl FnOnce(&mut PreparedCommitRecord)) {
    let path = "commits/conn/source-000/attempt.json";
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
    let (mut store, original, _) = fixture(2);
    let unrelated = "_runnel/staging/conn/source-000/attempt/stream=other/part-00000.avro";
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
    let plan = plan_again(&mut store, &original).unwrap();
    assert_eq!(plan.source_object_count(), 2);
    let result = run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "first",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding(),
        rewrite_all,
    );
    assert!(result.is_ok(), "{result:?}");

    let (mut store, original, _) = fixture(2);
    rewrite_base_record(&mut store, |record| {
        record.streams[0].pipeline_id = "wrong".into()
    });
    let result = plan_again(&mut store, &original);
    assert!(matches!(result, Err(CommitError::InvalidManifest)));
}

/// Count control reads.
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
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.inner.compare_and_swap(path, expected, bytes, timeout)
    }
    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.inner.verify_output(object, timeout)
    }
}

#[test]
fn exhausted_operation_budget_does_not_start_cleanup_reads() {
    let (inner, plan, _) = fixture(1);
    let reads = Arc::new(AtomicUsize::new(0));
    let before_cleanup = reads.clone();
    let at_rewrite = AtomicUsize::new(0);
    let mut store = Counting { inner, reads };
    let result = run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "first",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        Duration::from_secs(1),
        test_manifest_inputs(vec!["items".into()]),
        &binding(),
        |_, _, _, _| {
            at_rewrite.store(before_cleanup.load(Ordering::SeqCst), Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(1100));
            Err(CommitError::Cancelled)
        },
    );
    assert_eq!(result.unwrap_err(), CommitError::Cancelled);
    let at_rewrite = at_rewrite.load(Ordering::SeqCst);
    assert!(at_rewrite > 0, "rewrite was reached");
    assert_eq!(store.reads.load(Ordering::SeqCst), at_rewrite);
}

/// The part a migration wrote in place of `old`: the same rows under a new name.
fn migrated_part(old: &ObjectRef) -> ObjectRef {
    ObjectRef {
        path: old.path.replace("part-", "contract-3-part-"),
        generation: old.generation + 50,
        sha256: "d".repeat(64),
        bytes: old.bytes + 3,
        records: old.records,
    }
}

fn record_move(
    store: &mut MemoryStore,
    old: &ObjectRef,
    new: &ObjectRef,
    identities: (
        &crate::mapping::OutputIdentity,
        &crate::mapping::OutputIdentity,
    ),
) {
    crate::commit::moved_parts::write_moved_part(
        store,
        &MovedPart::new_record("conn", 3, "items", old, new, identities),
        TIMEOUT,
    )
    .unwrap();
}

/// The proof the producer of `part` owes `plan`, asked for a single part of the view.
fn prove(
    store: &mut MemoryStore,
    plan: &RepartitionPlan,
    part: &ObjectRef,
) -> Result<(), CommitError> {
    let pointer = decode_pointer(&store.objects[POINTER].bytes).unwrap();
    let mut history = HistoryReadContext::new(TIMEOUT, None);
    verify_producer_batch(
        store,
        &pointer,
        plan,
        std::slice::from_ref(part),
        TIMEOUT,
        &mut history,
        &mut ProducerProofSession::default(),
    )
}

#[test]
fn a_migrated_part_is_proven_by_the_commit_that_named_the_part_it_replaced() {
    let (mut store, plan, _) = fixture(1);
    let old = next_repartition_input(&mut store, &plan, 0, TIMEOUT)
        .unwrap()
        .unwrap();
    let new = migrated_part(&old);
    // The view was migrated: its identity changed, the old part is gone, the new one is stored.
    let mut migrated = plan.clone();
    migrated.source_identity.schema = "e".repeat(64);
    store.missing_outputs.insert(old.path.clone());

    assert_eq!(
        prove(&mut store, &migrated, &new),
        Err(CommitError::InvalidPreparedOutput),
        "without a record of the move nothing says whose part this is"
    );
    record_move(
        &mut store,
        &old,
        &new,
        (&plan.source_identity, &migrated.source_identity),
    );
    assert_eq!(prove(&mut store, &migrated, &new), Ok(()));

    // The part that took its place is the one that must be stored.
    store.missing_outputs.insert(new.path.clone());
    assert_eq!(
        prove(&mut store, &migrated, &new),
        Err(CommitError::InvalidPreparedOutput)
    );
    store.missing_outputs.remove(&new.path);

    // A record that says the part was another identity before is not the commit's.
    let elsewhere = crate::commit::tests::identity("elsewhere", "avro");
    record_move(
        &mut store,
        &old,
        &new,
        (&elsewhere, &migrated.source_identity),
    );
    assert_eq!(
        prove(&mut store, &migrated, &new),
        Err(CommitError::InvalidPreparedOutput)
    );
}

#[test]
fn a_migrated_part_is_proven_by_the_repartition_that_named_the_part_it_replaced() {
    let (mut store, plan, _) = fixture(1);
    run_repartition_resumable(
        &mut store,
        &plan,
        "maintenance",
        "first",
        "owner",
        &now,
        &NeverCancelled,
        lease_policy(),
        TIMEOUT,
        test_manifest_inputs(vec!["items".into()]),
        &binding(),
        rewrite_one,
    )
    .unwrap();
    // The view is now the repartition's output; plan the next repartition over it.
    let again = plan_again(&mut store, &plan).unwrap();
    let old = output("first", 0);
    assert_eq!(
        prove(&mut store, &again, &old),
        Ok(()),
        "an unmigrated output is proven as before"
    );
    let new = migrated_part(&old);
    let mut migrated = again.clone();
    migrated.source_identity.schema = "e".repeat(64);
    store.missing_outputs.insert(old.path.clone());

    assert_eq!(
        prove(&mut store, &migrated, &new),
        Err(CommitError::InvalidPreparedOutput)
    );
    record_move(
        &mut store,
        &old,
        &new,
        (&again.source_identity, &migrated.source_identity),
    );
    assert_eq!(prove(&mut store, &migrated, &new), Ok(()));
    store.missing_outputs.insert(new.path.clone());
    assert_eq!(
        prove(&mut store, &migrated, &new),
        Err(CommitError::InvalidPreparedOutput)
    );
}
