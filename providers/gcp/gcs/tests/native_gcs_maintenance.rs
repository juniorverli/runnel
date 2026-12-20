//! Opt-in native GCS qualification. Only the source HTTP port is synthetic.
//! Production object execution, formats, maintenance, CAS and exact reads are used.
use runnel_core::{
    commit::*,
    date_partitioning,
    execution::{DestinationFormat, ExecutionError, NeverCancelled, ObjectPort},
};
use runnel_formats::{BatchLimits, ConfiguredRecordSink, RepartitionMapping, RepartitionWriter};
use runnel_gcs::GcsObjectStore;
use runnel_gcs_client::{GoogleStorageClient, StorageClient};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
#[allow(dead_code)]
#[path = "../../../../common/formats/tests/date_partitioning/support.rs"]
mod format_support;
use format_support::{Store, at, schema};
#[allow(dead_code)]
#[path = "../../../../common/formats/tests/date_partitioning/execution.rs"]
mod execution;
use execution::{Fault, Faults, Http, PointerRead, Project};
#[path = "support/bounded_gcs.rs"]
mod bounded_gcs;
use bounded_gcs::{BoundedClient, Ledger};
#[path = "support/maintenance_auth.rs"]
mod auth;

const TIMEOUT: Duration = Duration::from_secs(60);
const MAX_BYTES: usize = 1 << 20;
const STREAM: &str = "[null,\"items\"]";

#[derive(Clone)]
struct SharedClient(Arc<Mutex<GoogleStorageClient>>);
impl StorageClient for SharedClient {
    fn check_write_access(&mut self, _: &str, _: Duration) -> Result<(), ExecutionError> {
        Err(ExecutionError::Sink)
    }
    fn put(&mut self, b: &str, p: &str, v: Vec<u8>, t: Duration) -> Result<u64, ExecutionError> {
        self.0.lock().unwrap().put(b, p, v, t)
    }
    fn read_control(
        &mut self,
        b: &str,
        p: &str,
        t: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.0.lock().unwrap().read_control(b, p, t)
    }
    fn compare_exchange_control(
        &mut self,
        b: &str,
        p: &str,
        g: Option<u64>,
        v: Vec<u8>,
        t: Duration,
    ) -> Result<CasResult, CommitError> {
        self.0
            .lock()
            .unwrap()
            .compare_exchange_control(b, p, g, v, t)
    }
    fn verify_output_control(
        &mut self,
        b: &str,
        o: &ObjectRef,
        t: Duration,
    ) -> Result<(), CommitError> {
        self.0.lock().unwrap().verify_output_control(b, o, t)
    }
    fn read_output_control(
        &mut self,
        b: &str,
        o: &ObjectRef,
        m: usize,
        t: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.0.lock().unwrap().read_output_control(b, o, m, t)
    }
}
#[derive(Clone)]
struct GcsStore {
    inner: Arc<Mutex<GcsObjectStore<BoundedClient<SharedClient>>>>,
    pipeline: String,
    namespace: Option<String>,
}
impl GcsStore {
    fn pointer(&self) -> CommitPointer {
        let path = format!("pipelines/{}/commit-pointer.json", self.pipeline);
        decode_pointer(&self.clone().read(&path, TIMEOUT).unwrap().unwrap().bytes).unwrap()
    }
}
impl PointerRead for GcsStore {
    fn pointer(&self) -> CommitPointer {
        GcsStore::pointer(self)
    }
}
impl ObjectPort for GcsStore {
    fn put(&mut self, p: &str, b: Vec<u8>, t: Duration) -> Result<u64, ExecutionError> {
        self.inner.lock().unwrap().put(p, b, t)
    }
}
impl CommitControlPort for GcsStore {
    fn object_namespace(&self) -> Option<&str> {
        self.namespace.as_deref()
    }
    fn read(&mut self, p: &str, t: Duration) -> Result<Option<VersionedObject>, CommitError> {
        self.inner.lock().unwrap().read(p, t)
    }
    fn create_immutable(&mut self, p: &str, b: Vec<u8>, t: Duration) -> Result<u64, CommitError> {
        self.inner.lock().unwrap().create_immutable(p, b, t)
    }
    fn compare_and_swap(
        &mut self,
        p: &str,
        g: Option<u64>,
        b: Vec<u8>,
        t: Duration,
    ) -> Result<CasResult, CommitError> {
        self.inner.lock().unwrap().compare_and_swap(p, g, b, t)
    }
    fn verify_output(&mut self, o: &ObjectRef, t: Duration) -> Result<(), CommitError> {
        self.inner.lock().unwrap().verify_output(o, t)
    }
    fn read_output(
        &mut self,
        o: &ObjectRef,
        m: usize,
        t: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.inner.lock().unwrap().read_output(o, m, t)
    }
}
struct LiveClock(Instant);
impl runnel_core::execution::Clock for LiveClock {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::Utc::now()
    }
    fn elapsed(&self) -> Duration {
        self.0.elapsed()
    }
    fn sleep(&mut self, _: Duration) {
        panic!("synthetic source must not retry")
    }
}
struct NoSecrets;
impl runnel_core::execution::SecretPort for NoSecrets {
    fn access(
        &mut self,
        _: &str,
        _: Duration,
    ) -> Result<runnel_core::execution::SecretValue, ExecutionError> {
        panic!("no secret access permitted")
    }
}
fn policy() -> LeasePolicy {
    LeasePolicy::new(
        Duration::from_secs(120),
        Duration::from_secs(30),
        Duration::from_secs(5),
        Duration::from_secs(600),
        Duration::from_secs(60),
    )
    .unwrap()
}
fn extract(
    loaded: &runnel_core::ValidatedConfiguration,
    store: &mut GcsStore,
    run: &str,
    rows: Vec<Value>,
) {
    let output = store.clone();
    run_object_with_ports(
        loaded,
        run,
        "attempt",
        "worker",
        &runnel_core::execution::Limits {
            requests: 4,
            pages: 4,
            records: 16,
            response_bytes: MAX_BYTES,
            total_bytes: MAX_BYTES,
            retries: 0,
            ..Default::default()
        },
        |destination| {
            ConfiguredRecordSink::new(
                output,
                destination,
                loaded.pipeline_id.clone(),
                run.into(),
                "attempt".into(),
                BatchLimits {
                    records: 2,
                    bytes: MAX_BYTES,
                    upload_timeout: TIMEOUT,
                },
            )?
            .with_buffer_limit(4 * MAX_BYTES)
        },
        store,
        &mut Http::rows(rows),
        &mut NoSecrets,
        &mut LiveClock(Instant::now()),
        &NeverCancelled,
        policy(),
    )
    .unwrap();
}
fn plan(store: &mut GcsStore, target: &runnel_core::ValidatedConfiguration) -> RepartitionPlan {
    let inputs = target.plan.manifest_inputs();
    let d = target.plan.destination().unwrap();
    plan_repartition_segmented(
        store,
        &target.pipeline_id,
        STREAM,
        &inputs.source_semantic_sha256,
        &inputs.pipeline_semantic_sha256,
        &inputs.destination_semantic_sha256,
        &target.destination_type,
        &d.bucket,
        &d.prefix,
        WriteMode::Append,
        target.plan.output_identity_of(0).unwrap().clone(),
        TIMEOUT,
    )
    .unwrap()
}
struct Progress;
impl runnel_core::execution::DeduplicationProgress for Progress {
    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        Ok(())
    }
    fn bound_write_timeout(&mut self, t: Duration) -> Result<Duration, ExecutionError> {
        Ok(t.min(Duration::from_secs(10)))
    }
}
fn rewrite(
    store: &mut Faults<GcsStore>,
    target: &runnel_core::ValidatedConfiguration,
    plan: &RepartitionPlan,
    run: &str,
) -> Result<RepartitionOutcome, CommitError> {
    let source = read_schema_document(
        store,
        &target.pipeline_id,
        &plan.source_identity.schema,
        TIMEOUT,
    )?
    .unwrap();
    let mapper = target.plan.mapper_of(0).unwrap();
    record_output_schema(
        store,
        &target.pipeline_id,
        &plan.target_identity,
        mapper.identity_document(),
        TIMEOUT,
    )?;
    let d = target.plan.destination().unwrap();
    let mapping = RepartitionMapping::new(
        &source,
        &plan.source_identity,
        mapper.identity_document(),
        &plan.target_identity,
        d.format,
        d.date_partitioning.clone().unwrap(),
    )
    .map_err(|_| CommitError::InvalidPreparedOutput)?;
    let output = store.clone();
    let mut inputs = target.plan.manifest_inputs().clone();
    inputs.selected_streams = 1;
    inputs.selected_stream_names = vec![plan.stream.clone()];
    let binding = "c".repeat(64);
    run_repartition_resumable(
        store,
        plan,
        run,
        "rewrite",
        "worker",
        &chrono::Utc::now,
        &NeverCancelled,
        policy(),
        TIMEOUT,
        inputs,
        &binding,
        |control, plan, handle, mut position| {
            let mut writer = RepartitionWriter::new(
                mapping,
                output,
                d,
                target.pipeline_id.clone(),
                run.into(),
                "rewrite".into(),
                BatchLimits {
                    records: 2,
                    bytes: MAX_BYTES,
                    upload_timeout: Duration::from_secs(10),
                },
                8 * MAX_BYTES,
                0,
                32,
            )
            .and_then(|writer| writer.with_confirmed_output_objects(position.output_objects))
            .and_then(|writer| writer.with_boundary_object_limit(MAX_CONTINUATION_PAGE_OBJECTS))
            .map_err(|_| CommitError::InvalidPreparedOutput)?;
            let mut cursor = RepartitionCursor::new(plan)?;
            cursor.seek(position.next_input)?;
            while position.next_input < plan.source_object_count() {
                let bounded = control.supervise_lease(chrono::Utc::now(), TIMEOUT)?;
                let batch = cursor.next_batch(control, bounded)?;
                if batch.is_empty() {
                    return Err(CommitError::InvalidPointer);
                }
                for object in batch {
                    let bounded = control.supervise_lease(chrono::Utc::now(), TIMEOUT)?;
                    let bytes = control.read_output(&object, MAX_BYTES, bounded)?;
                    let count = writer
                        .rewrite_object(&bytes, 16, &mut Progress)
                        .map_err(|_| CommitError::InvalidPreparedOutput)?;
                    assert_eq!(count as u64, object.records);
                    // Each input object is confirmed with the outputs it completed.
                    let objects = writer
                        .finish_input_object()
                        .map_err(|_| CommitError::InvalidPreparedOutput)?;
                    position.next_input += 1;
                    position.input_bytes += object.bytes;
                    position.input_records += object.records;
                    position.output_objects += objects.len() as u64;
                    let bounded = control.supervise_lease(chrono::Utc::now(), TIMEOUT)?;
                    confirm_repartition_input(
                        control,
                        handle,
                        position.clone(),
                        objects,
                        &chrono::Utc::now,
                        bounded,
                    )?;
                }
            }
            if !writer
                .finish()
                .map_err(|_| CommitError::InvalidPreparedOutput)?
                .objects
                .is_empty()
            {
                return Err(CommitError::InvalidPreparedOutput);
            }
            Ok(())
        },
    )
}
fn rows(store: &mut GcsStore, format: DestinationFormat) -> Vec<Value> {
    let pipeline = store.pipeline.clone();
    let view = resolve_stream_view_for_read(store, &pipeline, STREAM, TIMEOUT)
        .unwrap()
        .unwrap();
    view.objects
        .iter()
        .flat_map(|o| {
            let b = store.read_output(o, MAX_BYTES, TIMEOUT).unwrap();
            match format {
                DestinationFormat::Avro => runnel_formats::decode_avro_records(&b, MAX_BYTES, 16),
                DestinationFormat::Parquet => {
                    runnel_formats::decode_parquet_records(&b, MAX_BYTES, 16)
                }
                DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
            }
            .unwrap()
        })
        .collect()
}
fn without_date(mut rows: Vec<Value>) -> Vec<Value> {
    for row in &mut rows {
        row.as_object_mut()
            .unwrap()
            .remove(date_partitioning::PARTITION_COLUMN);
    }
    rows
}
fn scenario(scope: &auth::Scope, store: &mut GcsStore, format: &str) -> Value {
    let mut project = Project::new("native-maintenance", format, "append", true, true);
    project.source["version"] = json!("7.45.0");
    project.pipeline["pipeline_id"] = json!(store.pipeline);
    project.destination["type"] = json!("gcs");
    project.destination["bucket"] = json!(scope.bucket);
    project.destination["prefix"] = json!(scope.prefix);
    project
        .destination
        .as_object_mut()
        .unwrap()
        .remove("date_partitioning");
    let initial = project.load().unwrap();
    let format_kind = initial.plan.destination().unwrap().format;
    extract(
        &initial,
        store,
        "extract",
        vec![
            json!({"id":1,"revision":1,"modified":"2026-11-01T00:30:00+02:00"}),
            json!({"id":2,"revision":2}),
            json!({"id":3,"revision":3,"modified":"2026-11-02T00:00:00Z"}),
            json!({"id":3,"revision":3,"modified":"2026-11-02T00:00:00Z"}),
        ],
    );
    let before = store.pointer();
    let original = rows(store, format_kind);
    assert_eq!(original.len(), 4);
    project.destination["date_partitioning"] =
        json!({"source_path":["modified"],"source_type":"date-time"});
    let target = project.load().unwrap();
    let snapshot = plan(store, &target);
    let mut faulty = Faults::new(store.clone());
    faulty.arm(Fault::Verify);
    assert!(rewrite(&mut faulty, &target, &snapshot, "verify-failure").is_err());
    assert!(faulty.triggered());
    assert_eq!(store.pointer().streams, before.streams);
    assert_eq!(store.pointer().cursor_states, before.cursor_states);
    assert_eq!(rows(store, format_kind), original);
    faulty.arm(Fault::LostReply);
    assert!(
        !rewrite(&mut faulty, &target, &snapshot, "maintenance")
            .unwrap()
            .reused
    );
    assert!(faulty.triggered());
    let after = store.pointer();
    assert_eq!(after.cursor_states, before.cursor_states);
    assert_eq!(after.metadata_generations, before.metadata_generations);
    assert_eq!(after.history, before.history);
    let rewritten = rows(store, format_kind);
    let fallback =
        chrono::DateTime::parse_from_rfc3339(original[1]["_runnel_extracted_at"].as_str().unwrap())
            .unwrap()
            .date_naive()
            .to_string();
    assert_eq!(
        rewritten
            .iter()
            .map(|row| row[date_partitioning::PARTITION_COLUMN]
                .as_str()
                .unwrap()
                .to_owned())
            .collect::<Vec<_>>(),
        vec![
            "2026-10-31".to_owned(),
            fallback,
            "2026-11-02".to_owned(),
            "2026-11-02".to_owned()
        ]
    );
    assert_eq!(without_date(rewritten), original);
    assert!(
        rewrite(&mut faulty, &target, &snapshot, "maintenance")
            .unwrap()
            .reused
    );
    let published_path = format!("pipelines/{}/commit-pointer.json", store.pipeline);
    let published = store.read(&published_path, TIMEOUT).unwrap().unwrap();
    extract(
        &target,
        store,
        "incremental",
        vec![json!({"id":4,"revision":4,"modified":"2026-11-03T00:00:00Z"})],
    );
    let resumed = store.pointer();
    assert_ne!(resumed.cursor_states, before.cursor_states);
    let current_rows = rows(store, format_kind);
    assert_eq!(current_rows.len(), 5);
    assert_eq!(without_date(current_rows[..4].to_vec()), original);
    assert_eq!(current_rows[4]["id"], 4);
    assert_eq!(current_rows[4]["revision"], 4);
    assert_eq!(
        current_rows[4][date_partitioning::PARTITION_COLUMN],
        "2026-11-03"
    );
    assert_eq!(resumed.cursor_states[STREAM].value, 4);
    assert_eq!(
        store
            .compare_and_swap(
                &published_path,
                Some(published.generation),
                published.bytes,
                TIMEOUT
            )
            .unwrap(),
        CasResult::Conflict
    );
    assert_eq!(store.pointer(), resumed);
    let stale = rewrite(&mut faulty, &target, &snapshot, "stale-plan");
    assert!(stale.is_err());
    assert_eq!(store.pointer().streams, resumed.streams);
    // Native conditional CAS interleaving: a competing fenced owner wins before the old writer commits.
    let next = plan(store, &target);
    faulty.arm(Fault::Fence);
    assert!(rewrite(&mut faulty, &target, &next, "fenced-maintenance").is_err());
    assert!(faulty.triggered());
    assert_eq!(store.pointer().active_run.as_ref().unwrap().owner, "other");
    assert_eq!(store.pointer().streams, resumed.streams);
    assert_eq!(store.pointer().cursor_states, resumed.cursor_states);
    assert_eq!(rows(store, format_kind), current_rows);
    json!({"format":format,"initial_records":4,"records_after_incremental":5,"published_pointer_generation":published.generation,"checks":["failed-verification-preserves-view","lost-ack-reconciled","same-run-reused","metadata-and-order-preserved","incremental-progress","stale-generation-conflict","stale-plan-refused","fenced-writer-refused"]})
}

#[test]
#[ignore = "explicit development scope, verified gcloud identity and native effects required"]
fn native_gcs_repartition_qualification() {
    let scope = auth::Scope::from_env();
    runnel_gcs::register_gcs().unwrap();
    let raw = SharedClient(Arc::new(Mutex::new(auth::adapter(&scope))));
    let started = Instant::now();
    let mut outcomes = Vec::new();
    for format in ["avro", "parquet"] {
        let pipeline = format!("{}-{format}", scope.pipeline);
        let mut ledger = Ledger::new(
            &scope.bucket,
            &pipeline,
            &scope.prefix,
            1000,
            512 * 1024 * 1024,
            started + Duration::from_secs(600),
        );
        ledger.prefixes.push(format!("maintenance/{pipeline}/"));
        for prefix in &ledger.prefixes {
            let listed = raw
                .0
                .lock()
                .unwrap()
                .list_objects_limited(&scope.bucket, prefix, 1, Duration::from_secs(20))
                .expect("fresh scope lookup failed");
            assert!(listed.is_empty(), "existing namespace refused");
        }
        let ledger = Arc::new(Mutex::new(ledger));
        let adapter = GcsObjectStore::new(
            scope.bucket.clone(),
            BoundedClient {
                inner: raw.clone(),
                ledger: ledger.clone(),
            },
        );
        let namespace = adapter.object_namespace().map(str::to_owned);
        let mut store = GcsStore {
            inner: Arc::new(Mutex::new(adapter)),
            pipeline,
            namespace,
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            scenario(&scope, &mut store, format)
        }));
        if let Ok(value) = &result {
            println!("native-maintenance-functional {value}");
        }
        let entries = ledger
            .lock()
            .unwrap()
            .confirmed
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        let mut removed = 0;
        let mut absent = 0;
        let mut cleanup_errors = 0;
        let cleanup_deadline = Instant::now() + Duration::from_secs(120);
        for (path, generation) in &entries {
            let Some(left) = cleanup_deadline.checked_duration_since(Instant::now()) else {
                cleanup_errors += 1;
                continue;
            };
            match raw.0.lock().unwrap().delete_generation(
                &scope.bucket,
                path,
                *generation,
                left.min(Duration::from_secs(10)),
            ) {
                Ok(true) => removed += 1,
                Ok(false) => absent += 1,
                Err(_) => cleanup_errors += 1,
            }
        }
        let prefixes = ledger.lock().unwrap().prefixes.clone();
        let mut empty_scopes = 0;
        for prefix in &prefixes {
            let Some(left) = cleanup_deadline.checked_duration_since(Instant::now()) else {
                cleanup_errors += 1;
                continue;
            };
            match raw.0.lock().unwrap().list_objects_limited(
                &scope.bucket,
                prefix,
                1,
                left.min(Duration::from_secs(10)),
            ) {
                Ok(listed) if listed.is_empty() => empty_scopes += 1,
                _ => cleanup_errors += 1,
            }
        }
        let ledger = ledger.lock().unwrap();
        let evidence = json!({"format":format,"pipeline":store.pipeline,"logical_operations":ledger.operations,"logical_charged_bytes":ledger.charged,"confirmed_generations":entries,"deleted":removed,"already_absent":absent,"empty_scopes":empty_scopes,"cleanup_errors":cleanup_errors,"ambiguous_write":ledger.ambiguous_write});
        println!("native-maintenance-cleanup {evidence}");
        assert_eq!(cleanup_errors, 0, "exact-generation cleanup incomplete");
        match result {
            Ok(value) => outcomes.push(value),
            Err(error) => std::panic::resume_unwind(error),
        }
    }
    println!(
        "native-maintenance-result {}",
        json!({"project":scope.project,"bucket":scope.bucket,"location":scope.location,"verified_identity":scope.account,"elapsed_ms":started.elapsed().as_millis(),"outcomes":outcomes,"source":"synthetic HttpPort","storage":"GoogleStorageClient native SDK","execution":"Rust core coordinator and production formats; not CLI subprocess"})
    );
}

#[test]
fn native_qualification_refuses_without_explicit_opt_in() {
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "native_gcs_repartition_qualification",
            "--nocapture",
        ])
        .env_remove("RUNNEL_MAINTENANCE_NATIVE")
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("explicit native opt-in required"));
}
