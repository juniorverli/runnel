//! Host-only configured execution harness. HTTP is an injected port, not a live client.
#[path = "../../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

use super::*;
use runnel_core::execution::{
    CancellationPort, Clock, HttpPort, HttpRequest, HttpResponse, Limits, SecretPort, SecretValue,
};
use std::{
    collections::{BTreeMap, VecDeque},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

pub struct Project {
    pub source: Value,
    pub pipeline: Value,
    pub destination: Value,
    dir: PathBuf,
}
impl Project {
    pub fn new(label: &str, format: &str, mode: &str, incremental: bool, _metadata: bool) -> Self {
        // A hand-written native manifest (`kind: manifest`). Both sync modes declare a typed cursor
        // for the existing dedup winner rule. The config keys some tests read are declared, because
        // a template may read only what `config_schema` declares.
        let source = json!({
            "api_version":"runnel/v1","kind":"manifest","id":"fixture-source","version":"0.1.0",
            "base_url":"https://fixture.invalid/",
            "config_schema":{"type":"object","additionalProperties":false,"properties":{
                "scope":{"type":"string"},"include":{"type":"boolean"},"secret":{"type":"string"}
            }},
            "check":{"stream_names":["items"]},
            "streams":[{
                "name":"items","path":"items","primary_key":["id"],"records_path":["items"],
                "pagination":{"type":"cursor","cursor_path":["next"],"param":"page","inject_into":"request_parameter"},
                "incremental":{"type":"incrementing_count","cursor_field":"revision","start":0},
                "schema":schema(false)
            }]
        });
        let pipeline = json!({"id":"conn","streams":[{"name":"items","sync_mode":if incremental {"incremental"} else {"full_refresh"}}]});
        let destination = json!({"type":"date-fixture","bucket":"disposable-memory","prefix":"fixture",
            "format":format,"write_mode":mode,"schema":schema(false),
            "date_partitioning":{"source_path":["modified"],"source_type":"date-time"}});
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "runnel-date-routing-{}-{}-{label}-{}",
            std::process::id(),
            module_path!().replace("::", "-"),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self {
            source,
            pipeline,
            destination,
            dir,
        }
    }
    pub fn load(
        &self,
    ) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
        for (name, value) in [
            ("source", &self.source),
            ("pipeline", &self.pipeline),
            ("destination", &self.destination),
        ] {
            std::fs::write(
                self.dir.join(format!("{name}.json")),
                serde_json::to_vec(value).unwrap(),
            )
            .unwrap();
        }
        fixture_pipeline::load(
            &self.dir.join("source.json"),
            &self.dir.join("pipeline.json"),
            &self.dir.join("destination.json"),
        )
    }
}
impl Drop for Project {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.dir).unwrap();
    }
}

#[derive(Clone)]
pub struct Time(pub Arc<Mutex<chrono::DateTime<chrono::Utc>>>);
impl Time {
    pub fn new(text: &str) -> Self {
        Self(Arc::new(Mutex::new(at(text))))
    }
}
impl Clock for Time {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        *self.0.lock().unwrap()
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {
        panic!("bounded fixture must not retry/sleep");
    }
}

pub struct Http {
    pub replies: VecDeque<Value>,
    pub calls: usize,
    pub expire_at: Option<Time>,
}
impl Http {
    pub fn rows(rows: Vec<Value>) -> Self {
        Self {
            replies: VecDeque::from([json!({"items":rows,"next":null})]),
            calls: 0,
            expire_at: None,
        }
    }
    pub fn pages(pages: Vec<Vec<Value>>) -> Self {
        let count = pages.len();
        Self { replies:pages.into_iter().enumerate().map(|(i,rows)|json!({"items":rows,"next":if i+1<count {json!(format!("page-{}",i+1))} else {Value::Null}})).collect(),calls:0,expire_at:None }
    }
}
impl HttpPort for Http {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.calls += 1;
        if self.calls == 2
            && let Some(time) = &self.expire_at
        {
            *time.0.lock().unwrap() = at("2026-11-01T00:01:00Z");
            return Err(ExecutionError::Http);
        }
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&self.replies.pop_front().expect("unexpected source read"))
                .unwrap(),
        })
    }
}
struct NoSecrets;
impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        panic!("no secret backend may be accessed")
    }
}

pub fn run<S: Clone + ObjectPort + CommitControlPort>(
    loaded: &runnel_core::ValidatedConfiguration,
    store: &mut S,
    run: &str,
    attempt: &str,
    http: &mut Http,
    time: &mut Time,
    cancellation: &impl CancellationPort,
) -> Result<(RunManifest, bool), RunFailure> {
    run_parts(loaded, store, (run, attempt), http, time, cancellation, 1)
}

pub fn run_parts<S: Clone + ObjectPort + CommitControlPort>(
    loaded: &runnel_core::ValidatedConfiguration,
    store: &mut S,
    identity: (&str, &str),
    http: &mut Http,
    time: &mut Time,
    cancellation: &impl CancellationPort,
    part_records: usize,
) -> Result<(RunManifest, bool), RunFailure> {
    let (run, attempt) = identity;
    let output = store.clone();
    run_object_with_ports(
        loaded,
        run,
        attempt,
        "worker",
        &Limits {
            requests: 16,
            pages: 16,
            records: 32,
            response_bytes: MAX_BYTES,
            total_bytes: MAX_BYTES,
            retries: 0,
            ..Limits::default()
        },
        |destination| {
            ConfiguredRecordSink::new(
                output,
                destination,
                loaded.pipeline_id.clone(),
                run.into(),
                attempt.into(),
                BatchLimits {
                    records: part_records,
                    bytes: MAX_BYTES,
                    upload_timeout: TIMEOUT,
                },
            )?
            .with_buffer_limit(64 * 1024)
        },
        store,
        http,
        &mut NoSecrets,
        time,
        cancellation,
        LeasePolicy::new(
            Duration::from_secs(30),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(300),
            Duration::from_secs(10),
        )
        .unwrap(),
    )
}

#[path = "faults.rs"]
mod faults;
#[allow(unused_imports)]
pub use faults::*;

#[test]
fn committed_execution_keeps_destination_reservation_through_final_upload() {
    struct CheckedOutput {
        store: Store,
        budget: Arc<runnel_core::execution::MemoryBudget>,
        uploads: Arc<AtomicUsize>,
    }
    impl ObjectPort for CheckedOutput {
        fn put(
            &mut self,
            path: &str,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<u64, ExecutionError> {
            assert!(self.budget.used() >= 64 * 1024);
            std::thread::sleep(Duration::from_millis(10));
            assert!(self.budget.used() >= 64 * 1024);
            self.uploads.fetch_add(1, Ordering::Relaxed);
            self.store.put(path, bytes, timeout)
        }
    }
    let mut store = Store::new("reservation");
    let project = Project::new("reservation", "parquet", "overwrite", false, false);
    let mut loaded = project.load().unwrap();
    let budget = runnel_core::execution::MemoryBudget::new(256 * 1024 * 1024);
    loaded.plan.share_memory_budget(Arc::clone(&budget));
    let uploads = Arc::new(AtomicUsize::new(0));
    let output = CheckedOutput {
        store: store.clone(),
        budget: Arc::clone(&budget),
        uploads: Arc::clone(&uploads),
    };
    let result = run_object_with_ports(
        &loaded,
        "run",
        "attempt",
        "worker",
        &Limits::default(),
        |destination| {
            ConfiguredRecordSink::new(
                output,
                destination,
                loaded.pipeline_id.clone(),
                "run".into(),
                "attempt".into(),
                BatchLimits {
                    records: 100,
                    bytes: MAX_BYTES,
                    upload_timeout: TIMEOUT,
                },
            )?
            .with_buffer_limit(64 * 1024)
        },
        &mut store,
        &mut Http::rows(vec![json!({"id": 1, "revision": 1})]),
        &mut NoSecrets,
        &mut Time::new("2026-11-01T01:00:00Z"),
        &NeverCancelled,
        LeasePolicy::new(
            Duration::from_secs(30),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(300),
            Duration::from_secs(10),
        )
        .unwrap(),
    );
    assert!(result.is_ok());
    assert_eq!(uploads.load(Ordering::Relaxed), 1);
    assert_eq!(budget.used(), 0);

    // Terminal reuse does not construct a sink or require destination memory.
    let occupied = budget.reserve_or_fail(budget.limit()).unwrap();
    let mut no_requests = Http::rows(vec![]);
    let reused = run_object_with_ports(
        &loaded,
        "run",
        "attempt-again",
        "worker",
        &Limits::default(),
        |_| -> Result<ConfiguredRecordSink<Store>, ExecutionError> {
            panic!("terminal reuse must not construct the sink")
        },
        &mut store,
        &mut no_requests,
        &mut NoSecrets,
        &mut Time::new("2026-11-01T01:00:00Z"),
        &NeverCancelled,
        LeasePolicy::new(
            Duration::from_secs(30),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(300),
            Duration::from_secs(10),
        )
        .unwrap(),
    )
    .unwrap();
    assert!(reused.1);
    assert_eq!(no_requests.calls, 0);
    drop(occupied);
}

#[test]
fn destination_admission_refuses_before_claim_under_pressure_and_accepts_a_small_cap() {
    use runnel_core::execution::{CommittedExecutionError, MemoryBudget, ResourceLimits};
    let store = Store::new("admission");
    let project = Project::new("admission", "parquet", "overwrite", false, false);
    let mut loaded = project.load().unwrap();
    let budget = MemoryBudget::new(4 * 1024 * 1024);
    loaded.plan.share_memory_budget(Arc::clone(&budget));
    loaded
        .plan
        .set_resources(ResourceLimits {
            memory_bytes: 4 * 1024 * 1024,
            batch_records: 10,
            batch_bytes: 128 * 1024,
            record_bytes: 128 * 1024,
            parent_cache_bytes: 4 * 1024 * 1024,
        })
        .unwrap();
    let lease = LeasePolicy::new(
        Duration::from_secs(30),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(300),
        Duration::from_secs(10),
    )
    .unwrap();
    let make_sink = |cap| {
        ConfiguredRecordSink::new(
            store.clone(),
            loaded.plan.destination().unwrap(),
            loaded.pipeline_id.clone(),
            "run".into(),
            "attempt".into(),
            BatchLimits {
                records: 100,
                bytes: MAX_BYTES,
                upload_timeout: TIMEOUT,
            },
        )
        .unwrap()
        .with_buffer_limit(cap)
        .unwrap()
    };
    let mut http = Http::rows(vec![json!({"id": 1, "revision": 1})]);
    let too_large = make_sink(4 * 1024 * 1024);
    let result = loaded.plan.execute_and_commit_selected_streams(
        &mut store.clone(),
        &loaded.pipeline_id,
        "run".into(),
        "attempt".into(),
        "worker",
        lease,
        &NeverCancelled,
        &mut http,
        &mut NoSecrets,
        &mut Time::new("2026-11-01T01:00:00Z"),
        too_large,
        &Limits::default(),
        &BTreeMap::new(),
    );
    assert!(matches!(
        result,
        Err(CommittedExecutionError::Execution(ExecutionError::Budget))
    ));
    assert_eq!(store.object_count(), 0);
    assert_eq!(http.calls, 0);
    assert_eq!(budget.used(), 0);

    let busy = budget
        .reserve_or_fail(4 * 1024 * 1024 - 512 * 1024)
        .unwrap();
    let result = loaded.plan.execute_and_commit_selected_streams(
        &mut store.clone(),
        &loaded.pipeline_id,
        "run".into(),
        "attempt".into(),
        "worker",
        lease,
        &NeverCancelled,
        &mut http,
        &mut NoSecrets,
        &mut Time::new("2026-11-01T01:00:00Z"),
        make_sink(64 * 1024),
        &Limits::default(),
        &BTreeMap::new(),
    );
    assert!(matches!(
        result,
        Err(CommittedExecutionError::Execution(ExecutionError::Budget))
    ));
    assert_eq!(store.object_count(), 0);
    assert_eq!(http.calls, 0);
    drop(busy);

    struct Cancelled;
    impl CancellationPort for Cancelled {
        fn is_cancelled(&self) -> bool {
            true
        }
    }
    let result = loaded.plan.execute_and_commit_selected_streams(
        &mut store.clone(),
        &loaded.pipeline_id,
        "run".into(),
        "attempt".into(),
        "worker",
        lease,
        &Cancelled,
        &mut http,
        &mut NoSecrets,
        &mut Time::new("2026-11-01T01:00:00Z"),
        make_sink(64 * 1024),
        &Limits::default(),
        &BTreeMap::new(),
    );
    assert!(matches!(
        result,
        Err(CommittedExecutionError::Execution(
            ExecutionError::Cancelled
        ))
    ));
    assert_eq!(store.object_count(), 0);
    assert_eq!(http.calls, 0);
    assert_eq!(budget.used(), 0);

    let result = loaded.plan.execute_and_commit_selected_streams(
        &mut store.clone(),
        &loaded.pipeline_id,
        "run".into(),
        "attempt".into(),
        "worker",
        lease,
        &NeverCancelled,
        &mut http,
        &mut NoSecrets,
        &mut Time::new("2026-11-01T01:00:00Z"),
        make_sink(64 * 1024),
        &Limits::default(),
        &BTreeMap::new(),
    );
    assert!(result.is_ok());
    assert_eq!(http.calls, 1);
    assert_eq!(budget.used(), 0);
}
