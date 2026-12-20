//! End-to-end object-store proofs for `gcs`, `s3` and `azure_blob` against their local emulators
//! (`floci-gcp`, `floci` and `floci-az`).
//!
//! Each store runs through one shared battery over its real client and the shipped `runnel` binary:
//! - full refresh (`append`, `overwrite`, `overwrite_deduped`) and incremental (`append`,
//!   `append_deduped`) runs against a local loopback HTTP source;
//! - `runnel status` on a committed run;
//! - `runnel state reset` (refused on mismatching confirmation, committed on exact confirmation,
//!   followed by a fresh incremental replay from the start cursor);
//! - two concurrent `runnel run` processes on one pipeline (one commits, the other is refused);
//! - a run killed between staging and the commit pointer write, followed by recovery on the next
//!   run (committed view intact) and staging garbage collection of the killed attempt's leftover;
//! - the output contract migration of `runnel-ops migrate` on a destination made version 2
//!   (`object_store_emulators/migration.rs`), through the `runnel` and `runnel-ops` binaries.
//!
//! Every test is `#[ignore]`d by default and returns early unless its emulator environment variable
//! is set.
#![cfg(all(feature = "http", feature = "gcs"))]

use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::Duration;

use chrono::Utc;
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, CommitPointer, LeasePolicy, ListedObject, ObjectRef,
    VersionedObject, decode_pointer, pointer_path,
};
use runnel_core::execution::{
    Clock, ExecutionError, Limits, NeverCancelled, ObjectPort, SecretPort, SecretValue,
};
use runnel_core::sources::SourceObjectStore;
use runnel_gcs::{GcsObjectStore as ObjectStore, StagingGarbage, StagingGcOptions};
use serde_json::{Value, json};
use tiny_http::{Header, Response, Server};

#[path = "support/companion_binary.rs"]
mod companion_binary;
#[path = "support/contract_version_two.rs"]
mod contract_version_two;

static NEXT: AtomicUsize = AtomicUsize::new(0);
const TIMEOUT: Duration = Duration::from_secs(20);

/// Local loopback HTTP source serving `GET /api/v2/items` with optional `updated_since` filtering,
/// request recording, and an optional pause gate so tests can overlap a second run cleanly.
struct LocalHttpSource {
    authority: String,
    state: Arc<SourceState>,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

struct SourceState {
    rows: Mutex<Vec<Value>>,
    requests: Mutex<Vec<String>>,
    hold: Mutex<Option<Arc<HoldGate>>>,
}

struct HoldGate {
    notified: Mutex<Option<mpsc::Sender<()>>>,
    released: (Mutex<bool>, Condvar),
}

impl HoldGate {
    fn new() -> (Arc<Self>, mpsc::Receiver<()>) {
        let (tx, rx) = mpsc::channel();
        (
            Arc::new(Self {
                notified: Mutex::new(Some(tx)),
                released: (Mutex::new(false), Condvar::new()),
            }),
            rx,
        )
    }

    fn release(&self) {
        let (lock, cvar) = &self.released;
        let mut guard = lock.lock().unwrap();
        *guard = true;
        cvar.notify_all();
    }

    fn wait_here(&self) {
        if let Some(tx) = self.notified.lock().unwrap().take() {
            let _ = tx.send(());
        }
        let (lock, cvar) = &self.released;
        let mut guard = lock.lock().unwrap();
        while !*guard {
            guard = cvar.wait(guard).unwrap();
        }
    }
}

impl LocalHttpSource {
    fn start(initial_rows: Vec<Value>) -> Self {
        let server = Server::http("127.0.0.1:0").expect("bind loopback HTTP source");
        let addr = server.server_addr().to_ip().expect("IPv4 address");
        let authority = format!("127.0.0.1:{}", addr.port());
        let state = Arc::new(SourceState {
            rows: Mutex::new(initial_rows),
            requests: Mutex::new(Vec::new()),
            hold: Mutex::new(None),
        });
        let stop = Arc::new(AtomicBool::new(false));
        let st = Arc::clone(&state);
        let flag = Arc::clone(&stop);
        let handle = std::thread::spawn(move || {
            while !flag.load(Ordering::Relaxed) {
                let Ok(Some(req)) = server.recv_timeout(Duration::from_millis(50)) else {
                    continue;
                };
                let url = req.url().to_owned();
                st.requests.lock().unwrap().push(url.clone());

                // Hold the request if a concurrency gate is installed.
                let gate = st.hold.lock().unwrap().take();
                if let Some(gate) = gate {
                    let st_clone = Arc::clone(&st);
                    std::thread::spawn(move || {
                        gate.wait_here();
                        respond_items(req, &url, &st_clone);
                    });
                } else {
                    respond_items(req, &url, &st);
                }
            }
        });
        Self {
            authority,
            state,
            stop,
            handle: Some(handle),
        }
    }

    fn set_rows(&self, rows: Vec<Value>) {
        *self.state.rows.lock().unwrap() = rows;
    }

    fn requests(&self) -> Vec<String> {
        self.state.requests.lock().unwrap().clone()
    }

    fn hold_next_request(&self) -> (Arc<HoldGate>, mpsc::Receiver<()>) {
        let (gate, rx) = HoldGate::new();
        *self.state.hold.lock().unwrap() = Some(Arc::clone(&gate));
        (gate, rx)
    }
}

impl Drop for LocalHttpSource {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn respond_items(req: tiny_http::Request, url: &str, state: &SourceState) {
    let query = url.split_once('?').map(|(_, q)| q).unwrap_or("");
    let mut updated_since: Option<String> = None;
    let mut offset: usize = 0;
    let mut limit: usize = 100;
    for pair in query.split('&').filter(|p| !p.is_empty()) {
        if let Some((k, v)) = pair.split_once('=') {
            match k {
                "updated_since" => updated_since = Some(v.to_owned()),
                "offset" => offset = v.parse().unwrap_or(0),
                "limit" => limit = v.parse().unwrap_or(100),
                _ => {}
            }
        }
    }
    let rows = state.rows.lock().unwrap();
    let filtered: Vec<Value> = rows
        .iter()
        .filter(|row| match &updated_since {
            None => true,
            Some(since) => row["updated_at"]
                .as_str()
                .is_some_and(|at| at >= since.as_str()),
        })
        .cloned()
        .collect();
    let page: Vec<Value> = filtered.into_iter().skip(offset).take(limit).collect();
    let body = serde_json::to_vec(&json!({ "results": page })).unwrap();
    let header = Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..]).unwrap();
    let _ = req.respond(Response::from_data(body).with_header(header));
}

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-obj-emu-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn write(&self, rel: &str, contents: &str) -> PathBuf {
        let path = self.0.join(rel);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, contents).unwrap();
        path
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn write_manifest(workspace: &Workspace, source_authority: &str) {
    workspace.write(
        "manifests/proof-items/manifest.yaml",
        &format!(
            r#"api_version: runnel/v1
kind: manifest
id: proof-items
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  properties:
    page_size: {{ type: integer, minimum: 1, maximum: 1000, default: 50 }}
    start_date: {{ type: string }}
base_url: http://{source_authority}/api/v2/
auth:
  type: none
streams:
  - name: items
    path: items
    method: GET
    primary_key: [id]
    records_path: [results]
    pagination:
      type: offset
      page_size: "{{{{ config.page_size }}}}"
      offset_param: offset
      limit_param: limit
    incremental:
      cursor_field: updated_at
      format: "%Y-%m-%d"
      start: "{{{{ config.start_date }}}}"
      start_param: updated_since
      inject_into: request_parameter
    schema:
      type: object
      properties:
        id: {{ type: integer }}
        name: {{ type: string }}
        updated_at: {{ type: string, format: date }}
      required: [id, name, updated_at]
"#
        ),
    );
}

fn write_pipeline(
    workspace: &Workspace,
    pipeline_id: &str,
    source_authority: &str,
    destination_yaml: &str,
    prefix: &str,
    sync_mode: &str,
    write_mode: &str,
) -> PathBuf {
    let file = format!("pipelines/{pipeline_id}.yaml");
    workspace.write(
        &file,
        &format!(
            "api_version: runnel/v1
kind: pipeline
id: {pipeline_id}
source:
  manifest: proof-items
  config:
    page_size: 50
    start_date: \"2026-01-01\"
  network:
    insecure_http_hosts: [\"{source_authority}\"]
{destination_yaml}streams:
  - name: items
    sync_mode: {sync_mode}
output:
  prefix: {prefix}
  write_mode: {write_mode}
  schema:
    type: object
    properties:
      id: {{ type: integer }}
      name: {{ type: string }}
      updated_at: {{ type: string, format: date }}
    required: [id, name, updated_at]
"
        ),
    )
}

fn runnel_cmd(workspace: &Workspace, args: &[&str], envs: &[(&str, &str)]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_runnel"));
    cmd.current_dir(workspace.path())
        .args(args)
        .stdin(Stdio::null())
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .env_remove("RUNNEL_GCS_LOOPBACK_ENDPOINT")
        .env_remove("RUNNEL_PIPELINE_CONFIG_SHA256")
        .env_remove("GOOGLE_APPLICATION_CREDENTIALS")
        .env_remove("AWS_ACCESS_KEY_ID")
        .env_remove("AWS_SECRET_ACCESS_KEY")
        .env_remove("AWS_SESSION_TOKEN");
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd
}

/// Hard limit for one `runnel` child process; a hang fails the test with a message.
const CHILD_LIMIT: Duration = Duration::from_secs(180);

/// Kills the child process when dropped, so a failed assertion never leaves a `runnel` running.
struct ChildGuard(Option<Child>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Waits for `child` at most `limit`, collecting stdout and stderr; kills it and panics on timeout.
fn wait_output(child: Child, limit: Duration) -> Output {
    let mut guard = ChildGuard(Some(child));
    let child = guard.0.as_mut().unwrap();
    let mut stdout = child.stdout.take().expect("piped stdout");
    let mut stderr = child.stderr.take().expect("piped stderr");
    let out_reader = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = stdout.read_to_end(&mut buf);
        buf
    });
    let err_reader = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = stderr.read_to_end(&mut buf);
        buf
    });
    let deadline = std::time::Instant::now() + limit;
    let status = loop {
        if let Some(status) = child.try_wait().expect("poll runnel child") {
            break status;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the runnel child process did not finish within {limit:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    guard.0 = None;
    Output {
        status,
        stdout: out_reader.join().expect("stdout reader"),
        stderr: err_reader.join().expect("stderr reader"),
    }
}

fn run_sync(workspace: &Workspace, args: &[&str], envs: &[(&str, &str)]) -> (Output, Value) {
    let child = runnel_cmd(workspace, args, envs)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn runnel");
    let output = wait_output(child, CHILD_LIMIT);
    let json = serde_json::from_slice(&output.stdout).unwrap_or(Value::Null);
    (output, json)
}

fn spawn_run(workspace: &Workspace, pipeline: &Path, key: &str, envs: &[(&str, &str)]) -> Child {
    runnel_cmd(
        workspace,
        &[
            "run",
            "--json",
            "--idempotency-key",
            key,
            "--pipeline",
            pipeline.to_str().unwrap(),
        ],
        envs,
    )
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .expect("spawn runnel run")
}

/// Read all visible rows of the `items` stream from the committed view in `store`, decoding each
/// Parquet part and verifying its generation, length and SHA-256 through `read_output`.
fn read_committed_rows<S: CommitControlPort>(
    store: &mut S,
    pipeline_id: &str,
) -> (CommitPointer, Vec<Value>) {
    let raw = store
        .read(&pointer_path(pipeline_id), TIMEOUT)
        .expect("read commit pointer")
        .expect("commit pointer exists");
    let pointer = decode_pointer(&raw.bytes).expect("decode commit pointer");
    let stream_key = r#"[null,"items"]"#;
    let view = pointer
        .streams
        .get(stream_key)
        .expect("items stream view exists");
    let mut rows = Vec::new();
    for object in &view.objects {
        let bytes = store
            .read_output(object, 64 << 20, TIMEOUT)
            .expect("read committed parquet part");
        let decoded = runnel_formats::decode_parquet_records(&bytes, 64 << 20, 1_000_000)
            .expect("decode parquet records");
        assert_eq!(decoded.len() as u64, object.records);
        rows.extend(decoded);
    }
    (pointer, rows)
}

fn row_pairs(rows: &[Value]) -> Vec<(i64, String)> {
    let mut out: Vec<(i64, String)> = rows
        .iter()
        .map(|row| {
            (
                row["id"].as_i64().unwrap(),
                row["name"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    out.sort();
    out
}

/// Wrapper around a real store that forwards every operation to the emulator until
/// `verify_output` has succeeded and the commit pointer `compare_and_swap` is attempted, at which
/// point it aborts the attempt without releasing the lease (simulating a kill right between
/// staging and the commit pointer write).
struct KillBeforeCommit<S> {
    inner: S,
    saw_verify: bool,
    killed: bool,
}

impl<S: CommitControlPort> CommitControlPort for KillBeforeCommit<S> {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        if self.killed {
            return Err(CommitError::StoreFailure);
        }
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
        // Intercept only the final commit pointer write after staged outputs have been verified.
        if self.saw_verify && path.ends_with("/commit-pointer.json") {
            self.killed = true;
            return Err(CommitError::StoreFailure);
        }
        self.inner
            .compare_and_swap(path, expected_generation, bytes, timeout)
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

    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        let result = self.inner.verify_output(object, timeout);
        if result.is_ok() {
            self.saw_verify = true;
        }
        result
    }

    fn output_verification_batch_size(&self) -> usize {
        self.inner.output_verification_batch_size()
    }

    fn verify_outputs(
        &mut self,
        objects: &[ObjectRef],
        timeout: Duration,
    ) -> Result<(), CommitError> {
        let result = self.inner.verify_outputs(objects, timeout);
        if result.is_ok() {
            self.saw_verify = true;
        }
        result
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

struct RealClock;
impl Clock for RealClock {
    fn now(&self) -> chrono::DateTime<Utc> {
        Utc::now()
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, duration: Duration) {
        std::thread::sleep(duration);
    }
}

struct NoSecrets;
impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Err(ExecutionError::Secret)
    }
}

trait ProofStore: CommitControlPort + ObjectPort + SourceObjectStore {
    fn collect_garbage(
        &mut self,
        pipeline_id: &str,
        prefix: &str,
        now: chrono::DateTime<Utc>,
        options: &StagingGcOptions<'_>,
    ) -> Result<StagingGarbage, CommitError>;
}

impl ProofStore for ObjectStore<runnel_gcs_client::GoogleStorageClient> {
    fn collect_garbage(
        &mut self,
        pipeline_id: &str,
        prefix: &str,
        now: chrono::DateTime<Utc>,
        options: &StagingGcOptions<'_>,
    ) -> Result<StagingGarbage, CommitError> {
        self.collect_staging_garbage(pipeline_id, prefix, now, options)
    }
}

#[cfg(feature = "s3")]
impl ProofStore for ObjectStore<runnel_s3::S3StorageClient> {
    fn collect_garbage(
        &mut self,
        pipeline_id: &str,
        prefix: &str,
        now: chrono::DateTime<Utc>,
        options: &StagingGcOptions<'_>,
    ) -> Result<StagingGarbage, CommitError> {
        self.collect_staging_garbage(pipeline_id, prefix, now, options)
    }
}

#[cfg(feature = "azure")]
impl ProofStore for ObjectStore<runnel_azure_blob::AzureBlobClient> {
    fn collect_garbage(
        &mut self,
        pipeline_id: &str,
        prefix: &str,
        now: chrono::DateTime<Utc>,
        options: &StagingGcOptions<'_>,
    ) -> Result<StagingGarbage, CommitError> {
        self.collect_staging_garbage(pipeline_id, prefix, now, options)
    }
}

/// Shared end-to-end proof harness executed identically for GCS, S3 and Azure Blob Storage.
fn run_full_proof<S, F>(
    label: &str,
    destination_yaml: &str,
    envs: &[(&str, &str)],
    mut make_store: F,
) where
    S: ProofStore + 'static,
    F: FnMut(&str) -> S,
{
    let source = LocalHttpSource::start(vec![]);
    let workspace = Workspace::new(label);
    write_manifest(&workspace, &source.authority);

    // -------------------------------------------------------------------------
    // 1. Full refresh + append
    // -------------------------------------------------------------------------
    let conn_fr_append = write_pipeline(
        &workspace,
        &format!("{label}-fr-append"),
        &source.authority,
        destination_yaml,
        "fr-append",
        "full_refresh",
        "append",
    );
    source.set_rows(vec![
        json!({"id": 1, "name": "a1", "updated_at": "2026-01-02"}),
        json!({"id": 2, "name": "a2", "updated_at": "2026-01-03"}),
        json!({"id": 3, "name": "a3", "updated_at": "2026-01-04"}),
    ]);
    let (out, res) = run_sync(
        &workspace,
        &[
            "run",
            "--json",
            "--idempotency-key",
            "fr-app-1",
            "--pipeline",
            conn_fr_append.to_str().unwrap(),
        ],
        envs,
    );
    assert_eq!(
        out.status.code(),
        Some(0),
        "fr append 1: {res} {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(res["status"], "succeeded", "{res}");

    source.set_rows(vec![
        json!({"id": 4, "name": "a4", "updated_at": "2026-01-05"}),
        json!({"id": 5, "name": "a5", "updated_at": "2026-01-06"}),
    ]);
    let (out, res) = run_sync(
        &workspace,
        &[
            "run",
            "--json",
            "--idempotency-key",
            "fr-app-2",
            "--pipeline",
            conn_fr_append.to_str().unwrap(),
        ],
        envs,
    );
    assert_eq!(out.status.code(), Some(0), "fr append 2: {res}");
    let mut store = make_store("fr-append");
    let (_, rows) = read_committed_rows(&mut store, &format!("{label}-fr-append"));
    assert_eq!(
        row_pairs(&rows),
        vec![
            (1, "a1".into()),
            (2, "a2".into()),
            (3, "a3".into()),
            (4, "a4".into()),
            (5, "a5".into()),
        ]
    );

    // -------------------------------------------------------------------------
    // 2. Full refresh + overwrite
    // -------------------------------------------------------------------------
    let conn_fr_overwrite = write_pipeline(
        &workspace,
        &format!("{label}-fr-overwrite"),
        &source.authority,
        destination_yaml,
        "fr-overwrite",
        "full_refresh",
        "overwrite",
    );
    source.set_rows(vec![
        json!({"id": 1, "name": "old1", "updated_at": "2026-01-02"}),
        json!({"id": 2, "name": "old2", "updated_at": "2026-01-03"}),
    ]);
    let (out, res) = run_sync(
        &workspace,
        &[
            "run",
            "--json",
            "--idempotency-key",
            "fr-ow-1",
            "--pipeline",
            conn_fr_overwrite.to_str().unwrap(),
        ],
        envs,
    );
    assert_eq!(out.status.code(), Some(0), "fr overwrite 1: {res}");

    source.set_rows(vec![
        json!({"id": 10, "name": "new10", "updated_at": "2026-01-08"}),
        json!({"id": 11, "name": "new11", "updated_at": "2026-01-09"}),
    ]);
    let (out, res) = run_sync(
        &workspace,
        &[
            "run",
            "--json",
            "--idempotency-key",
            "fr-ow-2",
            "--pipeline",
            conn_fr_overwrite.to_str().unwrap(),
        ],
        envs,
    );
    assert_eq!(out.status.code(), Some(0), "fr overwrite 2: {res}");
    let mut store = make_store("fr-overwrite");
    let (_, rows) = read_committed_rows(&mut store, &format!("{label}-fr-overwrite"));
    assert_eq!(
        row_pairs(&rows),
        vec![(10, "new10".into()), (11, "new11".into())]
    );

    // -------------------------------------------------------------------------
    // 3. Full refresh + overwrite_deduped
    // -------------------------------------------------------------------------
    let conn_ow_dedup = write_pipeline(
        &workspace,
        &format!("{label}-ow-dedup"),
        &source.authority,
        destination_yaml,
        "ow-dedup",
        "full_refresh",
        "overwrite_deduped",
    );
    source.set_rows(vec![
        json!({"id": 1, "name": "first", "updated_at": "2026-01-02"}),
        json!({"id": 1, "name": "second", "updated_at": "2026-01-05"}),
        json!({"id": 2, "name": "two", "updated_at": "2026-01-03"}),
    ]);
    let (out, res) = run_sync(
        &workspace,
        &[
            "run",
            "--json",
            "--idempotency-key",
            "ow-dedup-1",
            "--pipeline",
            conn_ow_dedup.to_str().unwrap(),
        ],
        envs,
    );
    assert_eq!(
        out.status.code(),
        Some(0),
        "ow dedup 1: {res} {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let mut store = make_store("ow-dedup");
    let (_, rows) = read_committed_rows(&mut store, &format!("{label}-ow-dedup"));
    assert_eq!(
        row_pairs(&rows),
        vec![(1, "second".into()), (2, "two".into())]
    );

    source.set_rows(vec![
        json!({"id": 20, "name": "v1", "updated_at": "2026-01-07"}),
        json!({"id": 20, "name": "v2", "updated_at": "2026-01-08"}),
    ]);
    let (out, res) = run_sync(
        &workspace,
        &[
            "run",
            "--json",
            "--idempotency-key",
            "ow-dedup-2",
            "--pipeline",
            conn_ow_dedup.to_str().unwrap(),
        ],
        envs,
    );
    assert_eq!(out.status.code(), Some(0), "ow dedup 2: {res}");
    let (_, rows) = read_committed_rows(&mut store, &format!("{label}-ow-dedup"));
    assert_eq!(row_pairs(&rows), vec![(20, "v2".into())]);

    // -------------------------------------------------------------------------
    // 4. Incremental + append, status, and state reset with confirmation
    // -------------------------------------------------------------------------
    let inc_conn_id = format!("{label}-inc-append");
    let conn_inc_append = write_pipeline(
        &workspace,
        &inc_conn_id,
        &source.authority,
        destination_yaml,
        "inc-append",
        "incremental",
        "append",
    );
    source.set_rows(vec![
        json!({"id": 1, "name": "r1", "updated_at": "2026-01-02"}),
        json!({"id": 2, "name": "r2", "updated_at": "2026-01-04"}),
    ]);
    let (out, res1) = run_sync(
        &workspace,
        &[
            "run",
            "--json",
            "--idempotency-key",
            "inc-1",
            "--pipeline",
            conn_inc_append.to_str().unwrap(),
        ],
        envs,
    );
    assert_eq!(out.status.code(), Some(0), "inc 1: {res1}");
    let run1_id = res1["run_id"]
        .as_str()
        .expect("run_id in JSON output")
        .to_owned();

    // runnel status on the committed run
    let (status_out, status_json) = run_sync(
        &workspace,
        &[
            "status",
            "--pipeline",
            conn_inc_append.to_str().unwrap(),
            "--run-id",
            &run1_id,
            "--json",
        ],
        envs,
    );
    assert_eq!(
        status_out.status.code(),
        Some(0),
        "status: {status_json} {}",
        String::from_utf8_lossy(&status_out.stderr)
    );
    assert_eq!(status_json["state"], "succeeded", "{status_json}");
    assert_eq!(status_json["run_id"], run1_id, "{status_json}");

    // Second incremental run with one newer row
    source.set_rows(vec![
        json!({"id": 1, "name": "r1", "updated_at": "2026-01-02"}),
        json!({"id": 2, "name": "r2", "updated_at": "2026-01-04"}),
        json!({"id": 3, "name": "r3", "updated_at": "2026-01-06"}),
    ]);
    let (out, res2) = run_sync(
        &workspace,
        &[
            "run",
            "--json",
            "--idempotency-key",
            "inc-2",
            "--pipeline",
            conn_inc_append.to_str().unwrap(),
        ],
        envs,
    );
    assert_eq!(out.status.code(), Some(0), "inc 2: {res2}");
    let mut store = make_store("inc-append");
    let (_, rows) = read_committed_rows(&mut store, &inc_conn_id);
    assert_eq!(
        row_pairs(&rows),
        vec![(1, "r1".into()), (2, "r2".into()), (3, "r3".into())]
    );

    // state reset with wrong confirmation is refused (exit 2)
    let (bad_reset, _) = run_sync(
        &workspace,
        &[
            "state",
            "reset",
            "--pipeline",
            conn_inc_append.to_str().unwrap(),
            "--stream-key",
            "items",
            "--confirm",
            "wrong-stream",
        ],
        envs,
    );
    assert_eq!(bad_reset.status.code(), Some(2));

    // state reset with matching confirmation succeeds
    let (good_reset, _) = run_sync(
        &workspace,
        &[
            "state",
            "reset",
            "--pipeline",
            conn_inc_append.to_str().unwrap(),
            "--stream-key",
            "items",
            "--confirm",
            "items",
        ],
        envs,
    );
    assert_eq!(
        good_reset.status.code(),
        Some(0),
        "state reset stderr={}",
        String::from_utf8_lossy(&good_reset.stderr)
    );
    let reset_stdout = String::from_utf8_lossy(&good_reset.stdout);
    assert!(
        reset_stdout.contains("Cursor reset committed at pointer generation"),
        "{reset_stdout}"
    );

    // Next incremental run after reset queries from the initial start_date again (2026-01-01).
    let before_reqs = source.requests().len();
    let (out, res3) = run_sync(
        &workspace,
        &[
            "run",
            "--json",
            "--idempotency-key",
            "inc-after-reset",
            "--pipeline",
            conn_inc_append.to_str().unwrap(),
        ],
        envs,
    );
    assert_eq!(out.status.code(), Some(0), "inc after reset: {res3}");
    let new_reqs = &source.requests()[before_reqs..];
    assert!(
        new_reqs
            .iter()
            .any(|req| req.contains("updated_since=2026-01-01")),
        "expected start_date after reset, got {new_reqs:?}"
    );

    // -------------------------------------------------------------------------
    // 5. Incremental + append_deduped
    // -------------------------------------------------------------------------
    let dedup_conn_id = format!("{label}-inc-dedup");
    let conn_inc_dedup = write_pipeline(
        &workspace,
        &dedup_conn_id,
        &source.authority,
        destination_yaml,
        "inc-dedup",
        "incremental",
        "append_deduped",
    );
    source.set_rows(vec![
        json!({"id": 1, "name": "v1", "updated_at": "2026-01-02"}),
        json!({"id": 2, "name": "v1", "updated_at": "2026-01-03"}),
    ]);
    let (out, res) = run_sync(
        &workspace,
        &[
            "run",
            "--json",
            "--idempotency-key",
            "inc-dedup-1",
            "--pipeline",
            conn_inc_dedup.to_str().unwrap(),
        ],
        envs,
    );
    assert_eq!(out.status.code(), Some(0), "inc dedup 1: {res}");

    source.set_rows(vec![
        json!({"id": 1, "name": "v2", "updated_at": "2026-01-05"}),
        json!({"id": 2, "name": "v1", "updated_at": "2026-01-03"}),
        json!({"id": 3, "name": "v1", "updated_at": "2026-01-06"}),
    ]);
    let (out, res) = run_sync(
        &workspace,
        &[
            "run",
            "--json",
            "--idempotency-key",
            "inc-dedup-2",
            "--pipeline",
            conn_inc_dedup.to_str().unwrap(),
        ],
        envs,
    );
    assert_eq!(
        out.status.code(),
        Some(0),
        "inc dedup 2: {res} {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let mut store = make_store("inc-dedup");
    let (_, rows) = read_committed_rows(&mut store, &dedup_conn_id);
    assert_eq!(
        row_pairs(&rows),
        vec![(1, "v2".into()), (2, "v1".into()), (3, "v1".into()),]
    );

    // -------------------------------------------------------------------------
    // 6. Two concurrent runs on one pipeline: one commits, the other is refused
    // -------------------------------------------------------------------------
    let conc_conn_id = format!("{label}-concurrent");
    let conn_conc = write_pipeline(
        &workspace,
        &conc_conn_id,
        &source.authority,
        destination_yaml,
        "concurrent",
        "full_refresh",
        "overwrite",
    );
    source.set_rows(vec![
        json!({"id": 100, "name": "winner", "updated_at": "2026-01-10"}),
    ]);
    let (gate, entered_rx) = source.hold_next_request();
    let run1 = ChildGuard(Some(spawn_run(&workspace, &conn_conc, "conc-1", envs)));
    entered_rx
        .recv_timeout(Duration::from_secs(15))
        .expect("run 1 entered HTTP source while holding active lease");

    // While run 1 holds the lease on the emulator, run 2 is refused with pipeline_active.
    let (run2_out, run2_json) = run_sync(
        &workspace,
        &[
            "run",
            "--json",
            "--idempotency-key",
            "conc-2",
            "--pipeline",
            conn_conc.to_str().unwrap(),
        ],
        envs,
    );
    let stderr = String::from_utf8_lossy(&run2_out.stderr);
    assert_eq!(
        run2_out.status.code(),
        Some(75),
        "concurrent run 2 must be refused: {run2_json} {stderr}"
    );
    let reported_active = run2_json["error_code"] == "pipeline_active"
        || run2_json["code"] == "pipeline_active"
        || stderr.lines().any(|line| {
            serde_json::from_str::<Value>(line).is_ok_and(|ev| {
                ev["code"] == "pipeline_active"
                    || ev["error_code"] == "pipeline_active"
                    || ev["diagnostic"] == "pipeline_active"
            })
        });
    assert!(
        reported_active,
        "expected pipeline_active in stdout={run2_json} stderr={stderr}"
    );

    // Release run 1: it finishes and commits its view cleanly.
    gate.release();
    let mut run1 = run1;
    let run1_out = wait_output(run1.0.take().expect("run 1 child"), CHILD_LIMIT);
    let run1_json: Value = serde_json::from_slice(&run1_out.stdout).unwrap_or(Value::Null);
    assert_eq!(
        run1_out.status.code(),
        Some(0),
        "run 1 should commit: {run1_json} {}",
        String::from_utf8_lossy(&run1_out.stderr)
    );
    assert_eq!(run1_json["status"], "succeeded", "{run1_json}");
    let mut store = make_store("concurrent");
    let (_, rows) = read_committed_rows(&mut store, &conc_conn_id);
    assert_eq!(row_pairs(&rows), vec![(100, "winner".into())]);

    // -------------------------------------------------------------------------
    // 7. Run killed between staging and the commit pointer write, then next run + staging GC
    // -------------------------------------------------------------------------
    let kill_conn_id = format!("{label}-kill");
    let conn_kill = write_pipeline(
        &workspace,
        &kill_conn_id,
        &source.authority,
        destination_yaml,
        "kill-proof",
        "full_refresh",
        "overwrite",
    );
    source.set_rows(vec![
        json!({"id": 1, "name": "v1", "updated_at": "2026-01-01"}),
        json!({"id": 2, "name": "v1", "updated_at": "2026-01-02"}),
    ]);
    let (out, res) = run_sync(
        &workspace,
        &[
            "run",
            "--json",
            "--idempotency-key",
            "kill-seed",
            "--pipeline",
            conn_kill.to_str().unwrap(),
        ],
        envs,
    );
    assert_eq!(out.status.code(), Some(0), "kill seed: {res}");

    // Run 2 claims a short 2 s lease on the real emulator, stages v2 Parquet, passes output
    // verification, and dies right before writing the commit pointer.
    source.set_rows(vec![
        json!({"id": 10, "name": "v2", "updated_at": "2026-01-08"}),
        json!({"id": 11, "name": "v2", "updated_at": "2026-01-09"}),
    ]);
    let loaded = runnel_core::load_pipeline(&conn_kill, runnel_core::LoadScope::Selected, None)
        .expect("load kill connection");
    let mut killer = KillBeforeCommit {
        inner: make_store("kill-proof"),
        saw_verify: false,
        killed: false,
    };
    let objects = make_store("");
    let short_lease = LeasePolicy::new(
        Duration::from_secs(3),
        Duration::from_secs(1),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(10),
    )
    .unwrap();
    let mut http = runnel_http::HttpsClient::with_settings(
        runnel_http::ClientSettings::new(runnel_http::EgressPolicy::strict([
            "127.0.0.1".to_owned()
        ]))
        .insecure_http_hosts(
            runnel_core::InsecureHttpHosts::parse([source.authority.as_str()]).unwrap(),
        ),
    )
    .expect("loopback http client");
    let killed_run_id = "22222222-2222-4222-8222-222222222222";
    let killed_attempt_id = "killed-attempt-1";
    let result = runnel_runtime::object::run_with_ports(
        &loaded,
        killed_run_id,
        killed_attempt_id,
        "killed-owner",
        &Limits::default(),
        objects,
        &mut killer,
        &mut http,
        &mut NoSecrets,
        &mut RealClock,
        &NeverCancelled,
        short_lease,
    );
    assert!(result.is_err(), "killed attempt must fail");
    assert!(
        killer.killed,
        "attempt must have been killed right before commit pointer write"
    );

    // Committed view is still intact (v1) and the killed attempt's staged object is in staging.
    let mut inspect = make_store("kill-proof");
    let (ptr_after_kill, rows_after_kill) = read_committed_rows(&mut inspect, &kill_conn_id);
    assert_eq!(
        row_pairs(&rows_after_kill),
        vec![(1, "v1".into()), (2, "v1".into())],
        "committed view must remain intact after kill before commit"
    );
    assert!(
        ptr_after_kill.active_run.is_some(),
        "killed attempt left its active lease on the pointer"
    );
    let staging_prefix = format!("kill-proof/_runnel/staging/{kill_conn_id}/");
    let staged_before = inspect
        .list(&staging_prefix, 1000, TIMEOUT)
        .expect("list staging after kill");
    assert!(
        staged_before
            .iter()
            .any(|o| o.path.contains(killed_attempt_id)),
        "expected killed attempt staged object in {staged_before:?}"
    );

    // Wait for the 3 s lease + 2 s tolerated clock skew of `runnel run` to expire, then run the next `runnel run`.
    std::thread::sleep(Duration::from_secs(6));
    let (next_out, next_json) = run_sync(
        &workspace,
        &[
            "run",
            "--json",
            "--idempotency-key",
            "kill-recovery-next",
            "--pipeline",
            conn_kill.to_str().unwrap(),
        ],
        envs,
    );
    assert_eq!(
        next_out.status.code(),
        Some(0),
        "next run after kill must recover and commit: {next_json} {}",
        String::from_utf8_lossy(&next_out.stderr)
    );
    assert_eq!(next_json["status"], "succeeded", "{next_json}");
    let (ptr_after_recovery, rows_after_recovery) =
        read_committed_rows(&mut inspect, &kill_conn_id);
    assert!(ptr_after_recovery.active_run.is_none());
    assert_eq!(
        row_pairs(&rows_after_recovery),
        vec![(10, "v2".into()), (11, "v2".into())]
    );

    // Collect staging garbage: the killed attempt's unreferenced staged object is deleted, while
    // the committed view remains intact and readable.
    let gc = inspect
        .collect_garbage(
            &kill_conn_id,
            "kill-proof",
            Utc::now() + chrono::Duration::hours(2),
            &StagingGcOptions {
                min_age: Duration::from_secs(3600),
                delete: true,
                timeout: TIMEOUT,
                max_listed_objects: 1000,
                cancellation: None,
            },
        )
        .expect("collect staging garbage after kill");
    assert!(
        gc.deleted
            .iter()
            .any(|o| o.path.contains(killed_attempt_id)),
        "expected killed attempt leftover to be collected: {gc:?}"
    );
    assert!(gc.failed.is_empty(), "no gc delete failures: {gc:?}");

    // Verify committed view is still completely intact after GC.
    let (_, rows_after_gc) = read_committed_rows(&mut inspect, &kill_conn_id);
    assert_eq!(
        row_pairs(&rows_after_gc),
        vec![(10, "v2".into()), (11, "v2".into())]
    );
}

#[cfg(feature = "gcs")]
#[path = "object_store_emulators/drift.rs"]
mod drift;

#[cfg(feature = "gcs")]
#[path = "object_store_emulators/migration.rs"]
mod migration;

mod gcs_proof {
    use super::*;
    use runnel_gcs_client::GoogleStorageClient;

    pub(crate) fn create_bucket(endpoint: &str) -> String {
        let name = format!(
            "proof-gcs-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
        let body = format!(r#"{{"name":"{name}"}}"#);
        let mut socket = TcpStream::connect(authority).expect("connect floci-gcp");
        socket.set_read_timeout(Some(TIMEOUT)).unwrap();
        socket.set_write_timeout(Some(TIMEOUT)).unwrap();
        write!(
            socket,
            "POST /storage/v1/b?project=test HTTP/1.1\r\nHost: {authority}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        let mut answer = String::new();
        socket.read_to_string(&mut answer).unwrap();
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        name
    }

    #[test]
    #[ignore = "needs the floci-gcp emulator"]
    fn gcs_end_to_end_proof() {
        if std::env::var_os("RUNNEL_TEST_FLOCI_GCP").is_none() {
            return;
        }
        let endpoint = std::env::var("RUNNEL_FLOCI_GCP_ENDPOINT")
            .unwrap_or_else(|_| "http://127.0.0.1:4588".to_owned());
        runnel_gcs::register_gcs().unwrap();
        let bucket = create_bucket(&endpoint);
        let dest = format!(
            "destination:\n  manifest: gcs\n  config:\n    bucket: {bucket}\n    format: parquet\n"
        );
        run_full_proof(
            "gcs",
            &dest,
            &[("RUNNEL_GCS_LOOPBACK_ENDPOINT", &endpoint)],
            |prefix| {
                let store = ObjectStore::new(
                    bucket.clone(),
                    GoogleStorageClient::loopback(&endpoint).expect("loopback gcs"),
                );
                if prefix.is_empty() {
                    store
                } else {
                    store.in_prefix(prefix)
                }
            },
        );
    }
}

#[cfg(feature = "s3")]
mod s3_proof {
    use super::*;
    use runnel_s3::S3StorageClient;

    pub(crate) fn create_bucket(endpoint: &str) -> String {
        let name = format!(
            "proof-s3-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
        let mut socket = TcpStream::connect(authority).expect("connect floci");
        socket.set_read_timeout(Some(TIMEOUT)).unwrap();
        socket.set_write_timeout(Some(TIMEOUT)).unwrap();
        write!(
            socket,
            "PUT /{name} HTTP/1.1\r\nHost: {authority}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut answer = String::new();
        socket.read_to_string(&mut answer).unwrap();
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        name
    }

    #[test]
    #[ignore = "needs the floci AWS emulator (RUNNEL_TEST_FLOCI_AWS=1)"]
    fn s3_end_to_end_proof() {
        if std::env::var("RUNNEL_TEST_FLOCI_AWS").ok().as_deref() != Some("1") {
            return;
        }
        let endpoint = std::env::var("FLOCI_AWS_ENDPOINT")
            .unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned());
        runnel_s3::register_s3().unwrap();
        let bucket = create_bucket(&endpoint);
        let dest = format!(
            "destination:\n  manifest: s3\n  config:\n    bucket: {bucket}\n    region: us-east-1\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    format: parquet\n"
        );
        run_full_proof(
            "s3",
            &dest,
            &[
                ("AWS_ACCESS_KEY_ID", "test"),
                ("AWS_SECRET_ACCESS_KEY", "test"),
            ],
            |prefix| {
                let store = ObjectStore::new(
                    bucket.clone(),
                    S3StorageClient::loopback(&endpoint).expect("loopback s3"),
                );
                if prefix.is_empty() {
                    store
                } else {
                    store.in_prefix(prefix)
                }
            },
        );
    }
}

#[cfg(feature = "azure")]
mod azure_proof {
    use super::*;
    use runnel_azure_blob::AzureBlobConfig;

    pub(crate) const ACCOUNT: &str = "devacct";
    pub(crate) const KEY_ENV: &str = "RUNNEL_TEST_FLOCI_AZ_KEY";
    pub(crate) const KEY_DEFAULT: &str = "cnVubmVsLWVtdWxhdG9yLXRlc3Qta2V5LTAwMDA=";

    pub(crate) fn create_container(base: &str) -> String {
        let name = format!(
            "proof-az-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let authority = base.trim_start_matches("http://").trim_end_matches('/');
        let mut socket = TcpStream::connect(authority).expect("connect floci-az");
        socket.set_read_timeout(Some(TIMEOUT)).unwrap();
        socket.set_write_timeout(Some(TIMEOUT)).unwrap();
        write!(
            socket,
            "PUT /{ACCOUNT}/{name}?restype=container HTTP/1.1\r\nHost: {authority}\r\nx-ms-version: 2021-08-06\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut answer = String::new();
        socket.read_to_string(&mut answer).unwrap();
        assert!(answer.starts_with("HTTP/1.1 201"), "{answer}");
        name
    }

    #[test]
    #[ignore = "needs the floci-az emulator (RUNNEL_TEST_FLOCI_AZ)"]
    fn azure_end_to_end_proof() {
        let Ok(base) = std::env::var("RUNNEL_TEST_FLOCI_AZ") else {
            return;
        };
        let key = std::env::var(KEY_ENV).unwrap_or_else(|_| KEY_DEFAULT.to_owned());
        runnel_azure_blob::register_azure_blob().unwrap();
        runnel_core::secrets::register_syntax(std::sync::Arc::new(runnel_core::secrets::EnvSyntax));
        let container = create_container(&base);
        let dest = format!(
            "destination:\n  manifest: azure_blob\n  config:\n    account: {ACCOUNT}\n    container: {container}\n    endpoint: {base}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n  secrets:\n    secret: env:{KEY_ENV}\n"
        );
        let config_doc = json!({
            "type": "azure_blob",
            "account": ACCOUNT,
            "container": container,
            "endpoint": base,
            "allow_insecure_loopback": true,
            "auth": "shared_key",
            "secret": format!("env:{KEY_ENV}"),
            "format": "parquet",
            "write_mode": "overwrite",
            "schema": {"type": "object"}
        });
        let config = AzureBlobConfig::parse(&config_doc).expect("parse azure config");
        run_full_proof("azure", &dest, &[(KEY_ENV, &key)], |prefix| {
            let client = config
                .build_client(Some(&key), runnel_http::current_egress_policy)
                .expect("build azure client");
            let store = ObjectStore::new(container.clone(), client);
            if prefix.is_empty() {
                store
            } else {
                store.in_prefix(prefix)
            }
        });
    }
}
