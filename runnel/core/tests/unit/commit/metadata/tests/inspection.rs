use super::*;
use std::collections::BTreeSet;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

fn inspect(
    store: &mut impl CommitControlPort,
    runs: &[&str],
) -> Result<RecordMetadataInspection, CommitError> {
    inspect_record_metadata_allocations(
        store,
        "conn",
        &runs.iter().map(|run| (*run).into()).collect::<Vec<_>>(),
        TIMEOUT,
        &mut HistoryReadContext::new(TIMEOUT, None),
    )
}

fn reasons(reasons: &[RecordMetadataReference]) -> BTreeSet<RecordMetadataReference> {
    reasons.iter().copied().collect()
}

fn allocated() -> MemoryStore {
    let mut store = MemoryStore::default();
    let fence = claim(&mut store, "run", "attempt", now());
    reserve(&mut store, "run", "attempt", fence, now(), true).unwrap();
    store
}

fn copy_allocation(store: &mut MemoryStore, template: &[u8], run: &str) {
    let mut allocation: Allocation = serde_json::from_slice(template).unwrap();
    allocation.run_id = run.into();
    for reservation in allocation.streams.values_mut() {
        reservation.run_id = run.into();
    }
    store
        .create_immutable(
            &allocation_path("conn", run),
            serde_json::to_vec(&allocation).unwrap(),
            TIMEOUT,
        )
        .unwrap();
}

#[test]
fn inspection_is_idempotent_read_only_and_preserves_released_retry_identity() {
    let mut store = allocated();
    let initial = read_record_context(
        &mut store,
        "conn",
        "run",
        "attempt",
        "worker",
        1,
        now(),
        "items",
        TIMEOUT,
    )
    .unwrap()
    .unwrap();
    let before = store.objects.clone();
    let writes = (store.cas_calls, store.create_calls);
    let report = inspect(&mut store, &["run", "run"]).unwrap();
    assert_eq!(report.retention, RecordMetadataRetention::Indefinite);
    assert_eq!(report.allocations.len(), 1);
    assert_eq!(report.allocation_reads, 1);
    assert_eq!(
        report.allocations[0].references,
        reasons(&[
            RecordMetadataReference::ActiveRun,
            RecordMetadataReference::Reservation
        ])
    );
    assert_eq!(report, inspect(&mut store, &["run"]).unwrap());
    assert_eq!(store.objects, before);
    assert_eq!((store.cas_calls, store.create_calls), writes);

    release_run_for_retry(
        &mut store,
        "conn",
        "run",
        "attempt",
        "worker",
        1,
        now(),
        TIMEOUT,
    )
    .unwrap();
    let report = inspect(&mut store, &["run"]).unwrap();
    assert_eq!(
        report.allocations[0].references,
        reasons(&[RecordMetadataReference::Reservation])
    );
    let retry_at = now() + ChronoDuration::seconds(30);
    let fence = claim(&mut store, "run", "retry", retry_at);
    let (_, retried) = reserve(&mut store, "run", "retry", fence, retry_at, true).unwrap();
    assert_eq!(retried["items"].generation_id, initial.generation_id);
    assert_eq!(retried["items"].extracted_at, initial.extracted_at);
    assert_eq!(retried["items"].record_offset, initial.record_offset);
    assert_eq!(retried["items"].run_id, initial.run_id);
    let mapper = crate::mapping::Mapper::compile_with_metadata(
        &serde_json::json!({"type":"object", "properties":{"id":{"type":"integer"}}}),
        "avro",
    )
    .unwrap();
    let map = |context: &RecordContext| {
        mapper
            .map_record_with_context(
                0,
                context.record_offset as usize,
                &serde_json::json!({"id":1}),
                context,
                &[],
            )
            .unwrap()
    };
    let original_row = map(&initial);
    let retried_row = map(&retried["items"]);
    for field in [
        "_runnel_raw_id",
        "_runnel_extracted_at",
        "_runnel_generation_id",
    ] {
        assert!(original_row.get(field).is_some(), "{field}");
        assert_eq!(retried_row[field], original_row[field]);
    }
    assert_eq!(
        store.objects[&allocation_path("conn", "run")],
        before[&allocation_path("conn", "run")]
    );
    assert_eq!(
        read_record_context(
            &mut store, "conn", "run", "attempt", "worker", 1, retry_at, "items", TIMEOUT
        ),
        Err(CommitError::FencedOwner)
    );
}

#[test]
fn terminal_archived_and_unobserved_allocations_all_have_indefinite_retention() {
    let template = allocated().objects[&allocation_path("conn", "run")]
        .bytes
        .clone();
    let count = INLINE_HISTORY_MAX + 20;
    let mut store = synthetic_history_store(count);
    let first = synthetic_run(0);
    let last = synthetic_run(count - 1);
    for run in [&*first, &*last, "abandoned"] {
        copy_allocation(&mut store, &template, run);
    }
    let before = store.objects.clone();
    let report = inspect(&mut store, &[&last, &first, "abandoned"]).unwrap();
    assert_eq!(report.retention, RecordMetadataRetention::Indefinite);
    assert!(report.archive_segments_verified > 0);
    let by_run = report
        .allocations
        .iter()
        .map(|entry| (entry.run_id.as_str(), entry))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(
        by_run[first.as_str()].references,
        reasons(&[
            RecordMetadataReference::ArchivedHistory,
            RecordMetadataReference::ArchivedTerminal
        ])
    );
    assert_eq!(
        by_run[last.as_str()].references,
        reasons(&[
            RecordMetadataReference::InlineHistory,
            RecordMetadataReference::InlineTerminal
        ])
    );
    assert!(by_run["abandoned"].references.is_empty());
    assert!(
        report
            .allocations
            .iter()
            .all(|entry| entry.object.is_some())
    );
    assert_eq!(store.objects, before);
    // The GC that actually produces deletion candidates accepts staging paths only.
    let listed = vec![StagedListing {
        path: allocation_path("conn", "abandoned"),
        generation: 1,
        updated_at: now() - ChronoDuration::days(3650),
        bytes: 1,
    }];
    assert!(
        unreferenced_staging(&mut store, "conn", &listed, now(), Duration::ZERO, TIMEOUT)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn continuation_registry_is_conservative_even_if_its_record_is_missing() {
    let mut store = allocated();
    let mut state = pointer(&store);
    state.continuations.insert(
        "items".into(),
        ContinuationRef {
            key: "a".repeat(64),
            generation_id: "continuation".into(),
            attempts: vec![
                AttemptScope {
                    run_id: "older".into(),
                    attempt_id: "attempt".into(),
                },
                AttemptScope {
                    run_id: "run".into(),
                    attempt_id: "attempt".into(),
                },
            ],
        },
    );
    store.objects.get_mut(POINTER).unwrap().bytes = serde_json::to_vec(&state).unwrap();
    let before_reads = store.read_calls;
    let report = inspect(&mut store, &["older", "run"]).unwrap();
    assert_eq!(store.read_calls - before_reads, 3);
    assert_eq!(report.allocations[0].run_id, "older");
    assert!(report.allocations[0].object.is_none());
    assert_eq!(
        report.allocations[0].references,
        reasons(&[RecordMetadataReference::Continuation])
    );
    assert!(
        report.allocations[1]
            .references
            .contains(&RecordMetadataReference::Continuation)
    );
    assert_eq!(report.retention, RecordMetadataRetention::Indefinite);
}

#[test]
fn missing_allocation_and_missing_pointer_are_explicit_and_never_collectible() {
    let mut store = allocated();
    store.objects.remove(&allocation_path("conn", "run"));
    let report = inspect(&mut store, &["run"]).unwrap();
    assert!(report.pointer_generation.is_some());
    assert!(report.allocations[0].object.is_none());
    assert!(
        report.allocations[0]
            .references
            .contains(&RecordMetadataReference::Reservation)
    );
    let mut store = allocated();
    store.objects.remove(POINTER);
    let report = inspect(&mut store, &["run"]).unwrap();
    assert_eq!(report.pointer_generation, None);
    assert!(report.allocations[0].object.is_some());
    assert!(report.allocations[0].references.is_empty());
    assert_eq!(report.retention, RecordMetadataRetention::Indefinite);
}

#[test]
fn malformed_allocation_or_identity_mismatch_fails_the_entire_inspection() {
    let template = allocated().objects[&allocation_path("conn", "run")]
        .bytes
        .clone();
    for field in [
        "version",
        "run_id",
        "connection_id",
        "generation",
        "ordinal",
        "base",
        "refresh",
        "json",
        "object_generation",
        "oversize",
    ] {
        let mut store = allocated();
        let mut value: serde_json::Value = serde_json::from_slice(&template).unwrap();
        match field {
            "version" => value["version"] = 2.into(),
            "run_id" => value["run_id"] = "other".into(),
            "connection_id" => value["connection_id"] = "other".into(),
            "generation" => value["streams"]["items"]["generation_id"] = 0.into(),
            "ordinal" => value["streams"]["items"]["next_ordinal"] = 1.into(),
            "base" => value["based_on"]["items"] = (-1).into(),
            "refresh" => value["refresh"] = serde_json::json!({}),
            _ => {}
        }
        let allocation = store
            .objects
            .get_mut(&allocation_path("conn", "run"))
            .unwrap();
        allocation.bytes = serde_json::to_vec(&value).unwrap();
        match field {
            "json" => allocation.bytes = b"not json".to_vec(),
            "object_generation" => allocation.generation = 0,
            "oversize" => allocation.bytes = vec![b' '; MAX_POINTER_BYTES + 1],
            _ => {}
        }
        let before = store.objects.clone();
        assert!(inspect(&mut store, &["absent", "run"]).is_err(), "{field}");
        assert_eq!(store.objects, before);
    }
}

#[test]
fn v1_allocation_without_optional_ordinal_still_reads_and_retries() {
    let mut store = allocated();
    // Version-one fixture predates the optional next_ordinal field.
    store
        .objects
        .get_mut(&allocation_path("conn", "run"))
        .unwrap()
        .bytes = include_bytes!("fixtures/allocation-v1.json").to_vec();
    let before = store.objects[&allocation_path("conn", "run")].clone();
    inspect(&mut store, &["run"]).unwrap();
    let (_, contexts) = reserve(&mut store, "run", "attempt", 1, now(), true).unwrap();
    assert_eq!(contexts["items"].record_offset, 0);
    assert_eq!(store.objects[&allocation_path("conn", "run")], before);
}

#[test]
fn missing_corrupt_archive_and_storage_failures_return_no_partial_report() {
    for corrupt in [false, true] {
        let mut store = synthetic_history_store(INLINE_HISTORY_MAX + 20);
        let path = pointer(&store).archive_head.unwrap().path;
        if corrupt {
            store.objects.get_mut(&path).unwrap().bytes.push(b'x');
        } else {
            store.objects.remove(&path);
        }
        let before = store.objects.clone();
        assert!(inspect(&mut store, &["unobserved"]).is_err());
        assert_eq!(store.objects, before);
    }
    for read in [1, 2] {
        let mut store = allocated();
        store.fail_read_on = Some(store.read_calls + read);
        assert!(matches!(
            inspect(&mut store, &["run"]),
            Err(CommitError::HistoryRead(HistoryReadDiagnostic {
                failure: HistoryReadFailure::StorageFailed,
                ..
            }))
        ));
    }
    let mut store = allocated();
    store.objects.get_mut(POINTER).unwrap().bytes = b"invalid".to_vec();
    assert!(inspect(&mut store, &["run"]).is_err());
}

struct Signal(Arc<AtomicBool>);
impl crate::execution::CancellationPort for Signal {
    fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

struct ReadProbe {
    inner: MemoryStore,
    reads: usize,
    cancel_after: Option<usize>,
    signal: Arc<AtomicBool>,
    replace_pointer: bool,
    timeouts: Vec<Duration>,
    delay: Duration,
}

impl ReadProbe {
    fn new(inner: MemoryStore) -> Self {
        Self {
            inner,
            reads: 0,
            cancel_after: None,
            signal: Arc::default(),
            replace_pointer: false,
            timeouts: Vec::new(),
            delay: Duration::ZERO,
        }
    }
}

impl CommitControlPort for ReadProbe {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.reads += 1;
        self.timeouts.push(timeout);
        std::thread::sleep(self.delay);
        let result = self.inner.read(path, timeout);
        if self.cancel_after == Some(self.reads) {
            self.signal.store(true, Ordering::SeqCst);
        }
        if self.replace_pointer && path == POINTER {
            self.replace_pointer = false;
            let current = self.inner.objects.get_mut(POINTER).unwrap();
            let mut state = decode_pointer(&current.bytes).unwrap();
            state.fencing_epoch += 1;
            state.active_run.as_mut().unwrap().run_id = "winner".into();
            state.active_run.as_mut().unwrap().fence = state.fencing_epoch;
            current.bytes = serde_json::to_vec(&state).unwrap();
            current.generation += 1;
        }
        result
    }
    fn create_immutable(&mut self, _: &str, _: Vec<u8>, _: Duration) -> Result<u64, CommitError> {
        panic!("inspection must never create objects")
    }
    fn compare_and_swap(
        &mut self,
        _: &str,
        _: Option<u64>,
        _: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        panic!("inspection must never mutate the pointer")
    }
}

#[test]
fn cancellation_before_or_after_each_read_boundary_returns_no_report() {
    for boundary in 0..=3 {
        let inner = if boundary == 3 {
            synthetic_history_store(INLINE_HISTORY_MAX + 20)
        } else {
            allocated()
        };
        let mut store = ReadProbe::new(inner);
        store.cancel_after = Some(boundary);
        store.signal.store(boundary == 0, Ordering::SeqCst);
        let signal = Signal(store.signal.clone());
        let result = inspect_record_metadata_allocations(
            &mut store,
            "conn",
            &["run".into()],
            TIMEOUT,
            &mut HistoryReadContext::new(TIMEOUT, Some(&signal)),
        );
        assert!(
            matches!(
                result,
                Err(CommitError::HistoryRead(HistoryReadDiagnostic {
                    failure: HistoryReadFailure::Cancelled,
                    ..
                }))
            ),
            "boundary {boundary}: {result:?}"
        );
        assert_eq!(store.reads, boundary);
    }
}

#[test]
fn all_reads_share_one_budget_and_check_after_a_blocking_read() {
    let mut store = ReadProbe::new(allocated());
    inspect_record_metadata_allocations(
        &mut store,
        "conn",
        &["run".into()],
        TIMEOUT,
        &mut HistoryReadContext::new(Duration::from_millis(100), None),
    )
    .unwrap();
    assert_eq!(store.timeouts.len(), 2);
    assert!(store.timeouts[1] <= store.timeouts[0]);
    assert!(
        store
            .timeouts
            .iter()
            .all(|timeout| *timeout <= Duration::from_millis(100))
    );

    store.delay = Duration::from_millis(20);
    let reads = store.reads;
    let result = inspect_record_metadata_allocations(
        &mut store,
        "conn",
        &["run".into()],
        TIMEOUT,
        &mut HistoryReadContext::new(Duration::from_millis(5), None),
    );
    assert!(matches!(
        result,
        Err(CommitError::HistoryRead(HistoryReadDiagnostic {
            failure: HistoryReadFailure::DeadlineExceeded,
            ..
        }))
    ));
    assert_eq!(store.reads, reads + 1);
}

#[test]
fn concurrent_takeover_does_not_turn_a_snapshot_report_into_fencing_authority() {
    let mut store = ReadProbe::new(allocated());
    let original_generation = store.inner.objects[POINTER].generation;
    let allocation = store.inner.objects[&allocation_path("conn", "run")].clone();
    store.replace_pointer = true;
    let report = inspect(&mut store, &["run", "winner"]).unwrap();
    assert_eq!(report.pointer_generation, Some(original_generation));
    assert!(
        report.allocations[0]
            .references
            .contains(&RecordMetadataReference::ActiveRun)
    );
    assert!(report.allocations[1].references.is_empty());
    assert_eq!(
        store.inner.objects[POINTER].generation,
        original_generation + 1
    );
    assert_eq!(pointer(&store.inner).active_run.unwrap().run_id, "winner");
    assert_eq!(
        store.inner.objects[&allocation_path("conn", "run")],
        allocation
    );
    assert_eq!(
        read_record_context(
            &mut store.inner,
            "conn",
            "run",
            "attempt",
            "worker",
            1,
            now(),
            "items",
            TIMEOUT
        ),
        Err(CommitError::FencedOwner)
    );
}

#[test]
fn invalid_inventory_ids_are_rejected_before_storage_access() {
    let mut store = MemoryStore::default();
    assert_eq!(
        inspect(&mut store, &["../run"]).unwrap_err(),
        CommitError::InvalidPreparedOutput
    );
    assert_eq!(
        inspect_record_metadata_allocations(
            &mut store,
            "../conn",
            &["run".into()],
            TIMEOUT,
            &mut HistoryReadContext::new(TIMEOUT, None)
        )
        .unwrap_err(),
        CommitError::InvalidConnectionId
    );
    assert_eq!(store.read_calls, 0);
}

#[test]
fn synthetic_growth_measures_one_allocation_per_invocation_and_linear_read_cost() {
    let template = allocated().objects[&allocation_path("conn", "run")]
        .bytes
        .clone();
    for count in [16, 1024] {
        let mut store = synthetic_history_store(count);
        let runs = (0..count).map(synthetic_run).collect::<Vec<_>>();
        for run in &runs {
            copy_allocation(&mut store, &template, run);
        }
        let bytes = store
            .objects
            .iter()
            .filter(|(path, _)| path.contains("/record-metadata/"))
            .map(|(_, object)| object.bytes.len() as u64)
            .sum::<u64>();
        let reads_before = store.read_calls;
        let report = inspect_record_metadata_allocations(
            &mut store,
            "conn",
            &runs,
            TIMEOUT,
            &mut HistoryReadContext::new(Duration::from_secs(10), None),
        )
        .unwrap();
        assert_eq!(report.allocations.len(), count);
        assert_eq!(report.allocation_reads, count as u64);
        assert_eq!(report.allocation_bytes, bytes);
        assert_eq!(
            (store.read_calls - reads_before) as u64,
            1 + count as u64 + report.archive_segments_verified
        );
        eprintln!(
            "R7 synthetic invocations={count} allocation_bytes={bytes} control_reads={} archive_segments={}",
            store.read_calls - reads_before,
            report.archive_segments_verified
        );
    }
}

#[test]
fn terminal_reuse_keeps_its_allocation_and_inspection_does_not_reopen_it() {
    let mut store = allocated();
    let generation = store.objects[POINTER].generation;
    publish(
        &mut store,
        "run",
        "attempt",
        1,
        generation,
        now(),
        WriteMode::Overwrite,
    );
    let before = store.objects.clone();
    let report = inspect(&mut store, &["run"]).unwrap();
    assert!(
        report.allocations[0]
            .references
            .contains(&RecordMetadataReference::InlineTerminal)
    );
    assert!(
        report.allocations[0]
            .references
            .contains(&RecordMetadataReference::InlineHistory)
    );
    assert!(report.allocations[0].object.is_some());
    assert_eq!(
        claim_run(
            &mut store,
            "conn",
            "run",
            "retry",
            "worker",
            now(),
            lease_policy(),
            TIMEOUT
        ),
        Err(CommitError::RunAlreadyTerminal)
    );
    assert_eq!(store.objects, before);
}
