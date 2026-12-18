//! An incremental run of a destination, against a declarative source that answers from memory.
//!
//! The stream `items` reads a day range of `updated_at` (`start` and `end` request parameters) and
//! the first request of a run answers the records the test gives, every later one none. A test
//! reads which `start` the run asked for first, and so which cursor the destination handed back.
//!
//! The including test declares `mod fixture_pipeline;` (the sibling file `pipeline.rs`), then
//! `mod buffered_run;` (the sibling file of that name), then `mod incremental_run;`.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, ListedObject, ObjectRef, RunFailure, RunManifest,
    TerminalStatus, VersionedObject,
};
use runnel_core::destinations::{
    DestinationRuntime, DestinationStore, RunInvocation, RunOutputs, RunResult, StoreAccess,
    StoreRefusal, StoreRequest,
};
use runnel_core::execution::{ExecutionError, HttpPort, HttpRequest, HttpResponse, ObjectPort};
use serde_json::{Value, json};

use super::buffered_run::{Answer, NotCancelled, SOURCE_HOST, SteppingClock, Token, limits};

/// The declared properties of the stream.
pub(crate) fn properties() -> Value {
    json!({
        "id": {"type": "integer"},
        "name": {"type": "string"},
        "updated_at": {"type": "string", "format": "date"}
    })
}

pub(crate) fn record(id: i64, updated_at: &str) -> Value {
    json!({"id": id, "name": format!("name-{id}"), "updated_at": updated_at})
}

fn source_yaml(incremental: bool) -> String {
    let cursor = if incremental {
        r#"    incremental:
      cursor_field: updated_at
      format: "%Y-%m-%d"
      start: "2024-01-01"
      end: "2024-01-04"
      step: P1D
      granularity: P1D
      start_param: start
      end_param: end
      inject_into: request_parameter
"#
    } else {
        ""
    };
    format!(
        r#"api_version: runnel/v1
kind: manifest
id: items-api
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  properties: {{}}
base_url: {SOURCE_HOST}api/
auth:
  type: none
check:
  stream_names: ["items"]
streams:
  - name: items
    path: items
    method: GET
    primary_key: [id]
    records_path: [results]
{cursor}    schema:
      type: object
      properties: {properties}
"#,
        properties = properties(),
    )
}

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// One directory of documents, removed when it goes out of scope.
pub(crate) struct Documents {
    dir: PathBuf,
}

impl Documents {
    pub(crate) fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-incremental-{label}-{}-{}-{}",
            std::process::id(),
            module_path!().replace("::", "-"),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self { dir }
    }

    /// A directory of this fixture, for a test that needs one (a control location).
    pub(crate) fn directory(&self, name: &str) -> PathBuf {
        let path = self.dir.join(name);
        std::fs::create_dir_all(&path).unwrap();
        path
    }

    /// Load the source, a pipeline of its one stream (`incremental` or `full_refresh`), and
    /// `destination` (the text of the destination document).
    pub(crate) fn try_load(
        &self,
        destination: &str,
        incremental: bool,
    ) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
        let source = self.dir.join("source.yaml");
        let pipeline = self.dir.join("pipeline.yaml");
        let destination_path = self.dir.join("destination.yaml");
        std::fs::write(&source, source_yaml(incremental)).unwrap();
        let sync_mode = if incremental {
            "incremental"
        } else {
            "full_refresh"
        };
        std::fs::write(
            &pipeline,
            format!(
                "id: items-pipeline\nstreams:\n  - name: items\n    sync_mode: {sync_mode}\nconfig: {{}}\n"
            ),
        )
        .unwrap();
        std::fs::write(&destination_path, destination).unwrap();
        super::fixture_pipeline::load(&source, &pipeline, &destination_path)
    }

    pub(crate) fn load(
        &self,
        destination: &str,
        incremental: bool,
    ) -> runnel_core::ValidatedConfiguration {
        self.try_load(destination, incremental)
            .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"))
    }
}

impl Drop for Documents {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Answers the first request of a run to the source with `records` and every later one with none;
/// hands every other request to `destination`.
pub(crate) struct SourceHttp {
    pub(crate) records: Vec<Value>,
    pub(crate) source_urls: Arc<Mutex<Vec<String>>>,
    pub(crate) destination_requests: Arc<Mutex<Vec<(String, String)>>>,
    pub(crate) destination: Answer,
    requests: AtomicUsize,
}

impl SourceHttp {
    pub(crate) fn new(records: Vec<Value>, destination: Answer) -> Self {
        Self {
            records,
            source_urls: Arc::new(Mutex::new(Vec::new())),
            destination_requests: Arc::new(Mutex::new(Vec::new())),
            destination,
            requests: AtomicUsize::new(0),
        }
    }

    /// The `start` the run asked the source for first.
    pub(crate) fn first_start(&self) -> String {
        let urls = self.source_urls.lock().unwrap();
        let url = urls.first().expect("the source was asked");
        let (_, rest) = url.split_once("start=").expect("the request names a start");
        rest.split('&').next().unwrap().to_owned()
    }
}

impl HttpPort for SourceHttp {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        if request.url.starts_with(SOURCE_HOST) {
            self.source_urls.lock().unwrap().push(request.url.clone());
            let first = self.requests.fetch_add(1, Ordering::SeqCst) == 0;
            let records = if first {
                self.records.clone()
            } else {
                Vec::new()
            };
            return Ok(HttpResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: serde_json::to_vec(&json!({ "results": records })).unwrap(),
            });
        }
        self.destination_requests.lock().unwrap().push((
            request.url.clone(),
            String::from_utf8(request.body.clone().unwrap_or_default()).unwrap(),
        ));
        let (status, body) = (self.destination)(request);
        Ok(HttpResponse {
            status,
            headers: BTreeMap::new(),
            body,
        })
    }
}

/// Run `runtime` once as the attempt `attempt_id` of the run `run_id`, at the clock's reading
/// `start_second`.
pub(crate) fn run_attempt(
    runtime: &dyn DestinationRuntime,
    loaded: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    attempt_id: &str,
    start_second: i64,
    http: &mut dyn HttpPort,
) -> Result<(RunManifest, bool), RunFailure> {
    run_attempt_with(
        runtime,
        loaded,
        run_id,
        attempt_id,
        &mut SteppingClock::fine_from_seconds(start_second),
        &NotCancelled,
        http,
    )
}

/// A clock that a test pushes forward: the seconds in `lag` are added to every reading, so a
/// slow stand-in service can make a write take longer than the lease without a real wait.
pub(crate) struct LaggingClock {
    inner: SteppingClock,
    pub(crate) lag: Arc<AtomicU64>,
}

impl LaggingClock {
    pub(crate) fn new(start_second: i64, lag: Arc<AtomicU64>) -> Self {
        Self {
            inner: SteppingClock::fine_from_seconds(start_second),
            lag,
        }
    }
}

impl runnel_core::execution::Clock for LaggingClock {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        self.inner.now() + chrono::Duration::seconds(self.lag.load(Ordering::SeqCst) as i64)
    }

    fn elapsed(&self) -> Duration {
        self.inner.elapsed() + Duration::from_secs(self.lag.load(Ordering::SeqCst))
    }

    fn sleep(&mut self, _: Duration) {}
}

/// A cancellation that a test raises, for example from inside a stand-in service's answer.
pub(crate) struct Raised(pub(crate) Arc<std::sync::atomic::AtomicBool>);

impl runnel_core::execution::CancellationPort for Raised {
    fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }

    fn fork_for_worker(&self) -> Option<Box<dyn runnel_core::execution::CancellationPort + Send>> {
        None
    }
}

/// Run `runtime` once as the attempt `attempt_id` of the run `run_id`, with the clock and the
/// cancellation the test gives.
pub(crate) fn run_attempt_with(
    runtime: &dyn DestinationRuntime,
    loaded: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    attempt_id: &str,
    clock: &mut dyn runnel_core::execution::Clock,
    cancellation: &dyn runnel_core::execution::CancellationPort,
    http: &mut dyn HttpPort,
) -> Result<(RunManifest, bool), RunFailure> {
    runtime.run(
        RunInvocation {
            loaded,
            run_id,
            attempt_id,
            owner: &format!("owner-{attempt_id}"),
            limits: &limits(),
            deadline_seconds: 60,
            instance: None,
            control_bucket: "",
            control_database: None,
            http,
            secrets: &mut Token,
            clock,
            cancellation,
        },
        None,
    )
}

pub(crate) fn succeeded(result: Result<(RunManifest, bool), RunFailure>) -> RunManifest {
    match result {
        Ok((manifest, _)) => {
            assert_eq!(manifest.status, TerminalStatus::Succeeded);
            manifest
        }
        // The step the run noted (component, step, closed code; never a value) says which
        // execution error ended it, which the generic `execution_failed` does not.
        Err(failure) => {
            let noted = runnel_core::sources::failure::take_failure();
            panic!("the run failed: {failure:?}; noted step: {noted:?}")
        }
    }
}

/// The stable code of a run that failed, whether it returned a failed outcome or a failure.
pub(crate) fn failure_code(result: &Result<(RunManifest, bool), RunFailure>) -> String {
    let (state, code) = runnel_core::commit::run_outcome_state(result);
    assert_eq!(state, "failed", "the run was expected to fail");
    code.expect("a failed run carries a code").to_owned()
}

/// The control directories whose next conditional write fails, set by [`fail_next_pointer_write`].
static ARMED: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// Make the next conditional write to the control directory `directory` fail, as a store that
/// refuses it. A run calls this from inside its publication, so the target has taken the rows
/// when the commit pointer cannot be written.
pub(crate) fn fail_next_pointer_write(directory: &std::path::Path) {
    ARMED.lock().unwrap().push(directory.to_path_buf());
}

/// A local store whose next conditional write fails when the test armed it.
struct Faulty {
    inner: runnel_local::LocalObjectStore,
    root: PathBuf,
}

impl Faulty {
    fn armed(&self) -> bool {
        let mut armed = ARMED.lock().unwrap();
        match armed.iter().position(|root| *root == self.root) {
            Some(index) => {
                armed.remove(index);
                true
            }
            None => false,
        }
    }
}

impl CommitControlPort for Faulty {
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

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        if self.armed() {
            return Err(CommitError::StoreFailure);
        }
        self.inner
            .compare_and_swap(path, expected_generation, bytes, timeout)
    }

    fn lease_remaining(&self, now: chrono::DateTime<chrono::Utc>) -> Option<Duration> {
        self.inner.lease_remaining(now)
    }

    fn supervise_lease(
        &mut self,
        now: chrono::DateTime<chrono::Utc>,
        timeout: Duration,
    ) -> Result<Duration, CommitError> {
        self.inner.supervise_lease(now, timeout)
    }

    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.inner.verify_output(object, timeout)
    }

    fn collects_objects(&self) -> bool {
        self.inner.collects_objects()
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        self.inner.list_objects(prefix, max_objects, timeout)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.inner
            .delete_object_generation(path, generation, timeout)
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

impl ObjectPort for Faulty {
    fn put(&mut self, path: &str, data: Vec<u8>, timeout: Duration) -> Result<u64, ExecutionError> {
        self.inner.put(path, data, timeout)
    }
}

/// A directory as a control location: the runtime of the type `local`, reduced to opening the
/// store, which is all a control location asks of its type. The test crate registers it once.
struct LocalControl;

impl DestinationRuntime for LocalControl {
    fn run(
        &self,
        _: RunInvocation<'_>,
        _: Option<&runnel_core::destinations::Prepared>,
    ) -> RunResult {
        Err(RunFailure::Execution("destination_invalid"))
    }

    fn describe_outputs(&self, _: &RunManifest) -> RunOutputs {
        RunOutputs {
            lines: Vec::new(),
            json: Vec::new(),
        }
    }

    fn opens_store(&self) -> bool {
        true
    }

    fn open_store(
        &self,
        request: StoreRequest<'_>,
    ) -> Result<Option<DestinationStore>, StoreRefusal> {
        let root = PathBuf::from(request.bucket);
        let store = match request.access {
            StoreAccess::Create => runnel_local::LocalObjectStore::new(root.clone()),
            StoreAccess::ExistingOnly if !root.is_dir() => return Ok(None),
            StoreAccess::ExistingOnly => {
                runnel_local::LocalObjectStore::open_existing(root.clone())
            }
        }
        .map_err(|_| StoreRefusal::Failed("storage_failed"))?;
        Ok(Some(
            DestinationStore::new(Faulty {
                inner: store,
                root: root.clone(),
            })
            .in_directory(root),
        ))
    }
}

/// Register the `local` runtime of this fixture (a second call changes nothing).
pub(crate) fn register_local_control() {
    runnel_core::secrets::register_syntax(std::sync::Arc::new(runnel_core::secrets::EnvSyntax));
    runnel_core::destinations::register_runtime("local", std::sync::Arc::new(LocalControl));
}
