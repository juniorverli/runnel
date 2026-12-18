//! Include this contract by path from adapter integration tests. Each factory
//! must return an isolated namespace whose clones share durable storage. The
//! caller registers its real destination contract before invoking these checks.
//! Faults wrap the real port; they do not replace its successful storage calls.
//!
//! Each publication goes through the commit primitives a run uses: recover an expired lease, claim
//! the pipeline, stage with the configured record sink, then publish every stream with one
//! conditional write of the pointer.
use chrono::{DateTime, Utc};
use runnel_core::{
    commit::{self, CasResult, CommitControlPort, CommitError, ObjectRef, VersionedObject},
    execution::{
        CancellationPort, Clock, DestinationConfig, DestinationFormat, ExecutionError,
        NeverCancelled, ObjectPort, RecordSink, WriteMode,
    },
    mapping::Mapper,
};
use serde_json::json;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

const STREAM: &str = "[null,\"items\"]";
const TIMEOUT: Duration = Duration::from_secs(5);
const BYTE_LIMIT: usize = 1024 * 1024;

struct FixedClock;
impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        DateTime::from_timestamp(1_700_000_000, 0).unwrap()
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {
        panic!("bounded publication contract must not sleep")
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Fault {
    #[default]
    None,
    Verification,
    LostPublicationReply,
    FenceAtPublication,
}

#[derive(Default)]
struct Observation {
    fault: Fault,
    triggered: usize,
    puts: usize,
}

#[derive(Clone)]
struct Observed<S> {
    inner: S,
    observation: Arc<Mutex<Observation>>,
}
impl<S> Observed<S> {
    fn new(inner: S) -> Self {
        Self {
            inner,
            observation: Arc::new(Mutex::new(Observation::default())),
        }
    }
    fn arm(&self, fault: Fault) {
        let mut state = self.observation.lock().unwrap();
        state.fault = fault;
        state.triggered = 0;
    }
    fn assert_triggered_once(&self) {
        let state = self.observation.lock().unwrap();
        assert_eq!(
            state.triggered, 1,
            "injection must exercise its actual seam"
        );
        assert_eq!(state.fault, Fault::None);
    }
}

impl<S: ObjectPort> ObjectPort for Observed<S> {
    fn put(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        self.observation.lock().unwrap().puts += 1;
        self.inner.put(path, bytes, timeout)
    }
}

impl<S: CommitControlPort> CommitControlPort for Observed<S> {
    fn object_namespace(&self) -> Option<&str> {
        self.inner.object_namespace()
    }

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
    fn supervise_lease(
        &mut self,
        now: DateTime<Utc>,
        timeout: Duration,
    ) -> Result<Duration, CommitError> {
        self.inner.supervise_lease(now, timeout)
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        let publication = path.ends_with("/commit-pointer.json")
            && commit::decode_pointer(&bytes).is_ok_and(|pointer| {
                pointer.active_run.is_none()
                    && pointer
                        .history
                        .iter()
                        .any(|entry| entry.run_id == "faulted")
            });
        let fault = {
            let mut state = self.observation.lock().unwrap();
            if publication
                && matches!(
                    state.fault,
                    Fault::LostPublicationReply | Fault::FenceAtPublication
                )
            {
                state.triggered += 1;
                std::mem::take(&mut state.fault)
            } else {
                Fault::None
            }
        };
        if fault == Fault::FenceAtPublication {
            let current = self.inner.read(path, timeout).unwrap().unwrap();
            assert_eq!(Some(current.generation), expected);
            let mut pointer = commit::decode_pointer(&current.bytes).unwrap();
            let active = pointer.active_run.as_mut().unwrap();
            active.owner = "replacement-owner".into();
            active.fence += 1;
            pointer.fencing_epoch = active.fence;
            assert!(matches!(
                self.inner.compare_and_swap(
                    path,
                    expected,
                    serde_json::to_vec(&pointer).unwrap(),
                    timeout
                )?,
                CasResult::Written { .. }
            ));
            return Ok(CasResult::Conflict);
        }
        let result = self
            .inner
            .compare_and_swap(path, expected, bytes, timeout)?;
        if fault == Fault::LostPublicationReply {
            assert!(matches!(result, CasResult::Written { .. }));
            Err(CommitError::StoreFailure)
        } else {
            Ok(result)
        }
    }
    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        {
            let mut state = self.observation.lock().unwrap();
            if state.fault == Fault::Verification {
                state.fault = Fault::None;
                state.triggered += 1;
                return Err(CommitError::InvalidPreparedOutput);
            }
        }
        self.inner.verify_output(object, timeout)
    }
    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.inner.read_output(object, max_bytes, timeout)
    }
}

struct Case<'a> {
    kind: &'static str,
    namespace: &'a str,
    pipeline: &'a str,
    prefix: &'a str,
    format: DestinationFormat,
    source_mode: commit::SourceSyncMode,
    mode: WriteMode,
}
impl Case<'_> {
    fn publish<S: Clone + ObjectPort + CommitControlPort>(
        &self,
        store: &mut Observed<S>,
        run: &str,
        id: i64,
        cancellation: &impl CancellationPort,
    ) -> Result<commit::CommitReceipt, CommitError> {
        let mapper = Mapper::compile(
            &json!({"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}),
            if self.format == DestinationFormat::Avro {
                "avro"
            } else {
                "parquet"
            },
        )
        .unwrap();
        let destination = DestinationConfig {
            bucket: self.namespace.into(),
            prefix: self.prefix.into(),
            format: self.format,
            write_mode: self.mode,
            schema: mapper.format_schema().clone(),
            stream_overrides: Default::default(),
            stream_schemas: Default::default(),
            stream_dirs: Default::default(),
            compact_every_runs: 1,
            incremental_merge: false,
            compression: runnel_core::execution::Compression::Default,
            reject_empty_overwrite: false,
            date_partitioning: None,
        };
        let inputs = commit::ManifestInputs {
            schema_version: commit::MANIFEST_INPUTS_SCHEMA_VERSION,
            source_sha256: "a".repeat(64),
            source_semantic_sha256: "b".repeat(64),
            pipeline_sha256: "c".repeat(64),
            pipeline_semantic_sha256: "d".repeat(64),
            destination_sha256: "e".repeat(64),
            destination_semantic_sha256: "f".repeat(64),
            source_type: None,
            destination_type: self.kind.into(),
            destination_bucket: self.namespace.into(),
            selected_streams: 1,
            selected_stream_names: vec![STREAM.into()],
            runtime_execution_id: None,
        };
        let policy = commit::object_run_lease_policy(60).unwrap();
        let clock = FixedClock;
        commit::recover_expired_run(
            store,
            self.pipeline,
            policy.expired_before(clock.now()),
            policy.renewal_timeout,
        )?;
        let (generation, fence) = commit::claim_run_with_manifest_inputs(
            store,
            self.pipeline,
            run,
            "attempt",
            "contract-owner",
            clock.now(),
            policy,
            policy.renewal_timeout,
            inputs,
        )?;
        // The run ends as failed or cancelled without publishing, as a run that stops does.
        let fail = |store: &mut Observed<S>, error: CommitError| {
            let (status, code) = if error == CommitError::Cancelled {
                (commit::TerminalStatus::Cancelled, "cancelled")
            } else {
                (commit::TerminalStatus::Failed, "execution_failed")
            };
            let _ = commit::finish_failed_run(
                store,
                self.pipeline,
                run,
                "attempt",
                "contract-owner",
                fence,
                FixedClock.now(),
                status,
                Some(code),
                policy.renewal_timeout,
            );
            error
        };
        if cancellation.is_cancelled() {
            return Err(fail(store, CommitError::Cancelled));
        }
        let staged = (|| {
            let mut sink = runnel_formats::ConfiguredRecordSink::new(
                store.clone(),
                &destination,
                self.pipeline.to_owned(),
                run.to_owned(),
                "attempt".to_owned(),
                runnel_formats::BatchLimits::run_default(),
            )?;
            sink.page(0, &[mapper.map_record(0, 0, &json!({"id":id})).unwrap()])?;
            Ok::<_, ExecutionError>(runnel_formats::ConfiguredRecordSink::finish(sink)?.objects)
        })();
        let objects = match staged {
            Ok(objects) => objects,
            Err(_) => return Err(fail(store, CommitError::StoreFailure)),
        };
        if cancellation.is_cancelled() {
            return Err(fail(store, CommitError::Cancelled));
        }
        let prepared = commit::PreparedStream {
            source_schema_observation: None,
            pipeline_id: self.pipeline.to_owned(),
            run_id: run.to_owned(),
            attempt_id: "attempt".to_owned(),
            stream: STREAM.into(),
            identity: mapper.identity(),
            mode: self.mode,
            source_mode: self.source_mode,
            cursor_checkpoint: (self.source_mode == commit::SourceSyncMode::Incremental).then(
                || commit::CursorCheckpoint {
                    boundary_records: Default::default(),
                    http_validators: None,
                    schema_version: commit::CURSOR_STATE_SCHEMA_VERSION,
                    kind: commit::CursorStateKind::Incrementing,
                    identity: commit::CursorIdentity {
                        manifest_version: "contract-v1".into(),
                        manifest_sha256: "a".repeat(64),
                        cursor_definition_sha256: "b".repeat(64),
                        cursor_meaning: None,
                        accepts: None,
                    },
                    sync_mode: self.source_mode,
                    value: json!(id),
                    previous: None,
                },
            ),
            expected_pointer_generation: Some(generation),
            objects: objects
                .into_iter()
                .map(runnel_formats::StagedObject::object_ref)
                .collect(),
            evolves_from: None,
            windows_remaining: false,
            partition_states_evicted: 0,
            dedup_delta: false,
            kept_objects: Vec::new(),
        };
        let result = commit::commit_selected_streams_cancellable(
            store,
            vec![prepared],
            "contract-owner",
            fence,
            clock.now(),
            policy.reserved_commit_tail,
            || cancellation.is_cancelled(),
        );
        if result.is_err() {
            let _ = commit::finish_failed_run(
                store,
                self.pipeline,
                run,
                "attempt",
                "contract-owner",
                fence,
                clock.now(),
                commit::TerminalStatus::Failed,
                Some("commit_failed"),
                policy.renewal_timeout,
            );
        }
        result
    }
    fn pointer(&self, store: &mut impl CommitControlPort) -> commit::CommitPointer {
        let object = store
            .read(
                &format!("pipelines/{}/commit-pointer.json", self.pipeline),
                TIMEOUT,
            )
            .unwrap()
            .unwrap();
        commit::decode_pointer(&object.bytes).unwrap()
    }
    fn assert_visible(&self, store: &mut impl CommitControlPort, expected_ids: &[i64]) {
        let pointer = self.pointer(store);
        let mut ids = Vec::new();
        for object in &pointer.streams[STREAM].objects {
            store.verify_output(object, TIMEOUT).unwrap();
            let bytes = store.read_output(object, BYTE_LIMIT, TIMEOUT).unwrap();
            let rows = if self.format == DestinationFormat::Avro {
                runnel_formats::decode_avro_records(&bytes, BYTE_LIMIT, 100)
            } else {
                runnel_formats::decode_parquet_records(&bytes, BYTE_LIMIT, 100)
            }
            .unwrap();
            ids.extend(rows.iter().map(|row| row["id"].as_i64().unwrap()));
            let mut wrong_generation = object.clone();
            wrong_generation.generation = object.generation.checked_add(1).unwrap();
            assert!(store.verify_output(&wrong_generation, TIMEOUT).is_err());
            assert!(
                store
                    .read_output(&wrong_generation, BYTE_LIMIT, TIMEOUT)
                    .is_err()
            );
            let mut wrong_digest = object.clone();
            wrong_digest.sha256 = "0".repeat(64);
            assert!(store.verify_output(&wrong_digest, TIMEOUT).is_err());
            assert!(
                store
                    .read_output(&wrong_digest, BYTE_LIMIT, TIMEOUT)
                    .is_err()
            );
            let mut wrong_length = object.clone();
            wrong_length.bytes = object.bytes.checked_add(1).unwrap();
            assert!(store.verify_output(&wrong_length, TIMEOUT).is_err());
            assert!(
                store
                    .read_output(&wrong_length, BYTE_LIMIT, TIMEOUT)
                    .is_err()
            );
            assert!(
                store
                    .read_output(object, object.bytes as usize - 1, TIMEOUT)
                    .is_err()
            );
        }
        assert_eq!(ids, expected_ids);
        if self.source_mode == commit::SourceSyncMode::Incremental {
            assert_eq!(
                pointer.cursor_states[STREAM].value,
                *expected_ids.last().unwrap()
            );
        } else {
            assert!(!pointer.cursor_states.contains_key(STREAM));
        }
    }
}

/// Six real-format/mode cases; each factory call must isolate its control/data
/// namespace. Run this on the actual adapter, not only its HTTP stand-in.
pub fn assert_publication_contract<S, F>(mut factory: F, kind: &'static str, namespace: &str)
where
    S: Clone + CommitControlPort + ObjectPort,
    F: FnMut(&str) -> S,
{
    for (format_index, format) in [DestinationFormat::Avro, DestinationFormat::Parquet]
        .into_iter()
        .enumerate()
    {
        for (mode_index, (source_mode, mode)) in [
            (commit::SourceSyncMode::FullRefresh, WriteMode::Append),
            (commit::SourceSyncMode::FullRefresh, WriteMode::Overwrite),
            (commit::SourceSyncMode::Incremental, WriteMode::Append),
        ]
        .into_iter()
        .enumerate()
        {
            let pipeline = format!("contract-{format_index}-{mode_index}");
            let case = Case {
                kind,
                namespace,
                pipeline: &pipeline,
                prefix: "",
                format,
                source_mode,
                mode,
            };
            let mut store = Observed::new(factory(&pipeline));
            case.publish(&mut store, "first", 1, &NeverCancelled)
                .unwrap();
            case.assert_visible(&mut store, &[1]);
            let before = case.pointer(&mut store);
            store.arm(Fault::Verification);
            assert!(
                case.publish(&mut store, "invalid", 2, &NeverCancelled)
                    .is_err()
            );
            store.assert_triggered_once();
            let failed = case.pointer(&mut store);
            assert_eq!(failed.streams, before.streams);
            assert_eq!(failed.cursor_states, before.cursor_states);
            case.publish(&mut store, "second", 2, &NeverCancelled)
                .unwrap();
            let expected = if mode == WriteMode::Overwrite {
                vec![2]
            } else {
                vec![1, 2]
            };
            case.assert_visible(&mut store, &expected);
            let delivered = case.pointer(&mut store);
            let puts = store.observation.lock().unwrap().puts;
            assert_eq!(
                case.publish(&mut store, "second", 2, &NeverCancelled),
                Err(CommitError::RunAlreadyTerminal)
            );
            assert_eq!(case.pointer(&mut store), delivered);
            assert_eq!(store.observation.lock().unwrap().puts, puts);
        }
    }
}

/// Exercise the existing publication contract around one instrumented second
/// output. The caller arms its own port wrapper; successful deletion/absence
/// must be established by that wrapper before it delegates verification.
#[allow(dead_code)] // Included by contract crates that exercise other cases.
pub fn assert_failed_verification_preserves_visible<S, F>(
    store: S,
    kind: &'static str,
    namespace: &str,
    pipeline: &str,
    prefix: &str,
    arm: F,
    expected_error: CommitError,
) where
    S: Clone + CommitControlPort + ObjectPort,
    F: FnOnce(&mut S),
{
    let case = Case {
        kind,
        namespace,
        pipeline,
        prefix,
        format: DestinationFormat::Avro,
        source_mode: commit::SourceSyncMode::Incremental,
        mode: WriteMode::Append,
    };
    let mut store = Observed::new(store);
    case.publish(&mut store, "first", 1, &NeverCancelled)
        .unwrap();
    case.assert_visible(&mut store, &[1]);
    let before = case.pointer(&mut store);
    arm(&mut store.inner);
    assert_eq!(
        case.publish(&mut store, "invalid", 2, &NeverCancelled),
        Err(expected_error)
    );
    let after = case.pointer(&mut store);
    assert_eq!(after.streams, before.streams);
    assert_eq!(after.cursor_states, before.cursor_states);
    case.assert_visible(&mut store, &[1]);
}

/// A lost successful pointer reply must reconcile; a competing fence must
/// retain prior visibility. Injection happens at publication, after real writes.
pub fn assert_publication_failures<S, F>(mut factory: F, kind: &'static str, namespace: &str)
where
    S: Clone + CommitControlPort + ObjectPort,
    F: FnMut(&str) -> S,
{
    for (index, fault) in [Fault::LostPublicationReply, Fault::FenceAtPublication]
        .into_iter()
        .enumerate()
    {
        let pipeline = format!("failure-{index}");
        let case = Case {
            kind,
            namespace,
            pipeline: &pipeline,
            prefix: "",
            format: DestinationFormat::Parquet,
            source_mode: commit::SourceSyncMode::Incremental,
            mode: WriteMode::Append,
        };
        let mut store = Observed::new(factory(&pipeline));
        case.publish(&mut store, "first", 1, &NeverCancelled)
            .unwrap();
        let before = case.pointer(&mut store);
        store.arm(fault);
        let result = case.publish(&mut store, "faulted", 2, &NeverCancelled);
        store.assert_triggered_once();
        if fault == Fault::LostPublicationReply {
            result.unwrap();
            case.assert_visible(&mut store, &[1, 2]);
            let delivered = case.pointer(&mut store);
            let puts = store.observation.lock().unwrap().puts;
            assert_eq!(
                case.publish(&mut store, "faulted", 2, &NeverCancelled),
                Err(CommitError::RunAlreadyTerminal)
            );
            assert_eq!(case.pointer(&mut store), delivered);
            assert_eq!(store.observation.lock().unwrap().puts, puts);
        } else {
            assert!(result.is_err());
            let fenced = case.pointer(&mut store);
            assert_eq!(fenced.streams, before.streams);
            assert_eq!(fenced.cursor_states, before.cursor_states);
            case.assert_visible(&mut store, &[1]);
        }
    }
    struct Cancelled;
    impl CancellationPort for Cancelled {
        fn is_cancelled(&self) -> bool {
            true
        }
    }
    let pipeline = "cancelled";
    let case = Case {
        kind,
        namespace,
        pipeline,
        prefix: "",
        format: DestinationFormat::Avro,
        source_mode: commit::SourceSyncMode::Incremental,
        mode: WriteMode::Append,
    };
    let mut store = Observed::new(factory(pipeline));
    case.publish(&mut store, "first", 1, &NeverCancelled)
        .unwrap();
    let before = case.pointer(&mut store);
    let puts = store.observation.lock().unwrap().puts;
    assert!(
        case.publish(&mut store, "cancelled", 2, &Cancelled)
            .is_err()
    );
    let after = case.pointer(&mut store);
    assert_eq!(after.streams, before.streams);
    assert_eq!(after.cursor_states, before.cursor_states);
    assert_eq!(store.observation.lock().unwrap().puts, puts);

    struct CancelAfterPut {
        observation: Arc<Mutex<Observation>>,
        initial_puts: usize,
    }
    impl CancellationPort for CancelAfterPut {
        fn is_cancelled(&self) -> bool {
            self.observation.lock().unwrap().puts > self.initial_puts
        }
    }
    let cancelled_after_stage = CancelAfterPut {
        observation: Arc::clone(&store.observation),
        initial_puts: puts,
    };
    assert_eq!(
        case.publish(
            &mut store,
            "cancelled-after-stage",
            2,
            &cancelled_after_stage
        ),
        Err(CommitError::Cancelled)
    );
    assert!(store.observation.lock().unwrap().puts > puts);
    let after_stage = case.pointer(&mut store);
    assert_eq!(after_stage.streams, before.streams);
    assert_eq!(after_stage.cursor_states, before.cursor_states);
    case.assert_visible(&mut store, &[1]);
}

/// Test the storage preconditions directly as well as through the coordinator.
/// A clone models another handle; adapters still need restart/provider coverage.
pub fn assert_control_preconditions<S: Clone + CommitControlPort>(mut store: S) {
    let path = "pipelines/precondition/commit-pointer.json";
    assert_eq!(store.read(path, TIMEOUT).unwrap(), None);
    let first = match store
        .compare_and_swap(path, None, b"first".to_vec(), TIMEOUT)
        .unwrap()
    {
        CasResult::Written { generation } if generation > 0 => generation,
        result => panic!("initial create-only CAS failed: {result:?}"),
    };
    let mut other = store.clone();
    assert_eq!(other.read(path, TIMEOUT).unwrap().unwrap().bytes, b"first");
    assert_eq!(
        other.compare_and_swap(path, None, b"wrong".to_vec(), TIMEOUT),
        Ok(CasResult::Conflict)
    );
    let next = match other
        .compare_and_swap(path, Some(first), b"next".to_vec(), TIMEOUT)
        .unwrap()
    {
        CasResult::Written { generation } if generation > 0 && generation != first => generation,
        result => panic!("matching generation CAS failed: {result:?}"),
    };
    assert_eq!(
        store.compare_and_swap(path, Some(first), b"stale".to_vec(), TIMEOUT),
        Ok(CasResult::Conflict)
    );
    assert_eq!(
        store.read(path, TIMEOUT).unwrap(),
        Some(VersionedObject {
            bytes: b"next".to_vec(),
            generation: next
        })
    );
    let immutable = "outcomes/precondition/run/attempt.json";
    let generation = store
        .create_immutable(immutable, b"original".to_vec(), TIMEOUT)
        .unwrap();
    assert!(generation > 0);
    assert!(
        other
            .create_immutable(immutable, b"replacement".to_vec(), TIMEOUT)
            .is_err()
    );
    assert_eq!(
        store.read(immutable, TIMEOUT).unwrap(),
        Some(VersionedObject {
            bytes: b"original".to_vec(),
            generation
        })
    );
}
