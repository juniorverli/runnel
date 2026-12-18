//! A whole run of a destination that buffers the rows of a run, against a declarative source that
//! answers from memory. The test reads what the destination sent and checks the control values
//! the run wrote, so a wrong value in the wiring of the runtime (not only in an encoding
//! function) fails it.
//!
//! The including test declares `mod fixture_pipeline;` (the sibling file `pipeline.rs`)
//! and then `mod buffered_run;`.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use runnel_core::commit::{RunFailure, RunManifest, TerminalStatus};
use runnel_core::destinations::{DestinationRuntime, RunInvocation};
use runnel_core::execution::{
    CancellationPort, Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits,
    SecretPort, SecretValue,
};
use serde_json::{Value, json};

pub(crate) type RunResult = Result<(RunManifest, bool), RunFailure>;

/// The host the stand-in source answers for. Every other URL is the destination's.
pub(crate) const SOURCE_HOST: &str = "https://fake.example/";

/// A clock that moves at every reading, from a fixed first instant: one second for
/// [`SteppingClock::from_seconds`], ten milliseconds for [`SteppingClock::fine_from_seconds`]. A
/// run reads it at its start and again when its load begins, so the two instants always differ,
/// and a later run always starts after an earlier one.
///
/// A whole run reads the clock about a dozen times for each request window, and the engine reads
/// it once more for every page. A run that holds a lease for at most its deadline (60 s) would
/// spend that on the readings alone with a one-second step, so a test that reads several windows
/// takes the fine step: the lease then measures the readings in hundredths of a second.
pub(crate) struct SteppingClock {
    next: AtomicI64,
    step_millis: i64,
    origin: std::time::Instant,
}

impl SteppingClock {
    pub(crate) fn from_seconds(seconds: i64) -> Self {
        Self::stepping(seconds, 1_000)
    }

    /// The same first instant, and ten milliseconds between readings.
    pub(crate) fn fine_from_seconds(seconds: i64) -> Self {
        Self::stepping(seconds, 10)
    }

    fn stepping(seconds: i64, step_millis: i64) -> Self {
        Self {
            next: AtomicI64::new(seconds * 1_000),
            step_millis,
            origin: std::time::Instant::now(),
        }
    }
}

impl Clock for SteppingClock {
    fn now(&self) -> DateTime<Utc> {
        let millis = self.next.fetch_add(self.step_millis, Ordering::SeqCst);
        Utc.timestamp_millis_opt(millis).unwrap()
    }

    fn elapsed(&self) -> Duration {
        self.origin.elapsed()
    }

    fn sleep(&mut self, _: Duration) {}
}

/// What the destination received: the URL, the body text and the answer given.
#[derive(Clone, Debug)]
pub(crate) struct Sent {
    pub(crate) url: String,
    pub(crate) body: String,
}

/// How the stand-in destination answers a request: the status and the body.
pub(crate) type Answer = Box<dyn FnMut(&HttpRequest) -> (u16, Vec<u8>) + Send>;

/// Answers the source's first request with the records and every later one with none; hands every
/// other request to `destination`, which answers it.
pub(crate) struct RunHttp {
    pub(crate) records: Vec<Value>,
    pub(crate) requests: AtomicUsize,
    pub(crate) sent: Arc<Mutex<Vec<Sent>>>,
    pub(crate) destination: Answer,
}

impl HttpPort for RunHttp {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        if request.url.starts_with(SOURCE_HOST) {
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
        self.sent.lock().unwrap().push(Sent {
            url: request.url.clone(),
            body: String::from_utf8(request.body.clone().unwrap_or_default()).unwrap(),
        });
        let (status, body) = (self.destination)(request);
        Ok(HttpResponse {
            status,
            headers: BTreeMap::new(),
            body,
        })
    }
}

/// Answers every secret with a token.
pub(crate) struct Token;

impl SecretPort for Token {
    fn access(&mut self, resource: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Ok(SecretValue {
            version: format!("{resource}@1"),
            value: "test-token".into(),
        })
    }
}

pub(crate) struct NotCancelled;

impl CancellationPort for NotCancelled {
    fn is_cancelled(&self) -> bool {
        false
    }

    fn fork_for_worker(&self) -> Option<Box<dyn CancellationPort + Send>> {
        Some(Box::new(Self))
    }
}

pub(crate) fn limits() -> Limits {
    Limits {
        requests: 100,
        pages: 100,
        records: 100_000,
        response_bytes: 8 * 1024 * 1024,
        total_bytes: 64 * 1024 * 1024,
        partitions: 1_000,
        retries: 0,
        retry_delay: Duration::from_secs(1),
        elapsed: Duration::from_secs(60),
    }
}

pub(crate) fn properties() -> Value {
    json!({
        "id": {"type": "integer"},
        "name": {"type": "string"}
    })
}

fn source_yaml() -> String {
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
    schema:
      type: object
      properties: {properties}
"#,
        properties = properties(),
    )
}

/// One directory of documents, removed when it goes out of scope.
pub(crate) struct Documents {
    dir: PathBuf,
}

static NEXT: AtomicUsize = AtomicUsize::new(0);

impl Documents {
    pub(crate) fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-run-{label}-{}-{}-{}",
            std::process::id(),
            module_path!().replace("::", "-"),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self { dir }
    }

    /// Load the source, a full-refresh pipeline of its one stream, and `destination` (the text
    /// of the destination document).
    pub(crate) fn load(&self, destination: &str) -> runnel_core::ValidatedConfiguration {
        let source = self.dir.join("source.yaml");
        let pipeline = self.dir.join("pipeline.yaml");
        let destination_path = self.dir.join("destination.yaml");
        std::fs::write(&source, source_yaml()).unwrap();
        std::fs::write(
            &pipeline,
            "id: items-pipeline\nstreams:\n  - name: items\n    sync_mode: full_refresh\nconfig: {}\n",
        )
        .unwrap();
        std::fs::write(&destination_path, destination).unwrap();
        super::fixture_pipeline::load(&source, &pipeline, &destination_path)
            .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"))
    }
}

impl Drop for Documents {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Run `runtime` once, at the clock's reading `start_second`, as the attempt `attempt_id` of the
/// run `run_id`, against `http`.
pub(crate) fn run(
    runtime: &dyn DestinationRuntime,
    loaded: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    attempt_id: &str,
    start_second: i64,
    http: &mut RunHttp,
) -> RunManifest {
    let result = runtime.run(
        RunInvocation {
            loaded,
            run_id,
            attempt_id,
            owner: "owner",
            limits: &limits(),
            deadline_seconds: 60,
            instance: None,
            control_bucket: "",
            control_database: None,
            http,
            secrets: &mut Token,
            clock: &mut SteppingClock::from_seconds(start_second),
            cancellation: &NotCancelled,
        },
        None,
    );
    match result {
        Ok((manifest, _)) => {
            assert_eq!(manifest.status, TerminalStatus::Succeeded);
            manifest
        }
        Err(failure) => panic!("the run failed: {failure:?}"),
    }
}

pub(crate) fn records(ids: &[i64]) -> Vec<Value> {
    ids.iter()
        .map(|id| json!({"id": id, "name": format!("name-{id}")}))
        .collect()
}

/// The instant of the clock's reading `second` (see [`SteppingClock`]).
pub(crate) fn at(second: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(second, 0).unwrap()
}

/// The identity the shared derivation gives the row at `offset` of the run `run_id`'s extraction
/// of the stand-in stream.
pub(crate) fn raw_id(run_id: &str, offset: usize) -> String {
    let context = runnel_core::mapping::RecordContext {
        pipeline_id: "items-pipeline".to_owned(),
        stream_key: "[null,\"items\"]".to_owned(),
        record_offset: 0,
        generation_id: 1,
        extracted_at: at(0),
        loaded_at: at(0),
        run_id: run_id.to_owned(),
        attempt_id: "attempt".to_owned(),
    };
    runnel_core::output_contract::ControlValues::derive(&runnel_core::output_contract::RowInput {
        context: Some(&context),
        stream_index: 0,
        record_index: offset,
        canonical: "{}",
        content_identity: false,
        extracted_at: at(0),
        changes: &[],
    })
    .unwrap()
    .raw_id
    .to_string()
}
