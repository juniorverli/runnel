//! End-to-end `runnel repair` proof against the three object-store emulators:
//!
//! - Google Cloud Storage (`floci-gcp`, `RUNNEL_TEST_FLOCI_GCP=1`, default `http://127.0.0.1:4588`)
//! - Amazon S3 (`floci`, `RUNNEL_TEST_FLOCI_AWS=1`, default `http://127.0.0.1:4566`)
//! - Azure Blob Storage (`floci-az`, `RUNNEL_TEST_FLOCI_AZ=http://127.0.0.1:4577`)
//!
//! Each store runs the same suite through the real `runnel` binary:
//! 1. Live run seeds February rows and establishes the live cursor.
//! 2. `repair plan` (`metadata`, `data`, and `source` counts) resolves defaults without writing.
//! 3. `repair run` over several windows stops cleanly at `max_partitions` and resumes to completion.
//! 4. A live run interleaves with a repair through `repair-yield.json` without either losing a window.
//! 5. `repair abandon` on an open partial repair leaves zero unreferenced staged objects.
//! 6. Deduplication with `--dedup skip_existing` and `--dedup when_changed` writes only missing or
//!    changed rows against committed Parquet objects in the emulator.
#![cfg(any(feature = "gcs", feature = "s3", feature = "azure"))]

use std::collections::BTreeSet;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tiny_http::{Header, Response, Server};

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// Longest a plain HTTP exchange with an emulator may take before the test fails.
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
/// Longest one `runnel` child may run before the test kills it and fails with its output.
const CHILD_TIMEOUT: Duration = Duration::from_secs(240);
/// Longest the test waits for the source to see the first request of a repair.
const GATE_TIMEOUT: Duration = Duration::from_secs(120);

#[cfg(feature = "azure")]
const AZURE_ACCOUNT: &str = "devacct";
/// The account key: the one the emulator script generates, or a fixed test key.
#[cfg(feature = "azure")]
fn azure_key() -> String {
    std::env::var("RUNNEL_TEST_FLOCI_AZ_KEY")
        .unwrap_or_else(|_| "cnVubmVsLWVtdWxhdG9yLXRlc3Qta2V5LTAwMDA=".to_owned())
}

#[derive(Clone, Copy)]
enum StoreKind {
    #[cfg(feature = "gcs")]
    Gcs,
    #[cfg(feature = "s3")]
    S3,
    #[cfg(feature = "azure")]
    Azure,
}

impl StoreKind {
    fn label(self) -> &'static str {
        match self {
            #[cfg(feature = "gcs")]
            Self::Gcs => "gcs",
            #[cfg(feature = "s3")]
            Self::S3 => "s3",
            #[cfg(feature = "azure")]
            Self::Azure => "azure_blob",
        }
    }
}

/// One-shot gate that pauses a request until released (or aborted on drop), avoiding deadlocks.
struct Gate {
    state: Mutex<(bool, bool)>, // (entered, released)
    cvar: Condvar,
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new((false, false)),
            cvar: Condvar::new(),
        })
    }

    /// Called by the source: marks the gate entered and blocks until it is released, for at most
    /// `GATE_TIMEOUT`, so that a test that gave up never leaves the source thread blocked.
    fn arrive_and_wait(&self) {
        let deadline = Instant::now() + GATE_TIMEOUT;
        let mut s = self.state.lock().unwrap();
        s.0 = true;
        self.cvar.notify_all();
        while !s.1 {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return;
            }
            s = self.cvar.wait_timeout(s, left).unwrap().0;
        }
    }

    /// Waits until the source entered the gate. Returns `false` when `abandoned` says the waiting
    /// is pointless (the child that should reach the gate has ended) or the time is up.
    fn wait_entered(&self, mut abandoned: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + GATE_TIMEOUT;
        let mut s = self.state.lock().unwrap();
        while !s.0 {
            if abandoned() || Instant::now() >= deadline {
                return false;
            }
            s = self
                .cvar
                .wait_timeout(s, Duration::from_millis(100))
                .unwrap()
                .0;
        }
        true
    }

    fn release(&self) {
        let mut s = self.state.lock().unwrap();
        s.1 = true;
        self.cvar.notify_all();
    }
}

/// Shared state for the loopback HTTP source serving items across Jan, Feb, and Mar 2026.
struct SourceState {
    /// When set, item with this `id` gets `"v2"` instead of `"v1"` for `when_changed`.
    mutated_id: Mutex<Option<i64>>,
    /// When `true`, March rows (`2026-03-02`, `2026-03-03`) are also served.
    include_march: AtomicBool,
    /// Optional one-shot pause when `updated_since` matches this string (for yield interleaving).
    pause_on_start: Mutex<Option<(String, Arc<Gate>)>>,
    /// Active gate currently blocking the server thread, released on drop.
    active_gate: Mutex<Option<Arc<Gate>>>,
    requests: AtomicUsize,
}

struct MockApi {
    base_url: String,
    host: String,
    state: Arc<SourceState>,
    shutdown: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

/// Answers one request of the loopback source, pausing first when a gate matches its start bound.
fn serve_request(request: tiny_http::Request, st: &SourceState) {
    st.requests.fetch_add(1, Ordering::Relaxed);
    let url = request.url().to_owned();
    let query = url.split_once('?').map_or("", |(_, q)| q);
    let mut start = String::new();
    let mut end = String::new();
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            match k {
                "updated_since" => start = v.to_owned(),
                "updated_until" => end = v.to_owned(),
                _ => {}
            }
        }
    }
    let pause = {
        let mut guard = st.pause_on_start.lock().unwrap();
        if guard.as_ref().is_some_and(|(s, _)| *s == start) {
            guard.take()
        } else {
            None
        }
    };
    if let Some((_, gate)) = pause {
        *st.active_gate.lock().unwrap() = Some(Arc::clone(&gate));
        gate.arrive_and_wait();
        *st.active_gate.lock().unwrap() = None;
    }
    let mutated = *st.mutated_id.lock().unwrap();
    let include_march = st.include_march.load(Ordering::Relaxed);
    let rows: Vec<Value> = all_rows(mutated, include_march)
        .into_iter()
        .filter(|row| {
            let date = row["updated_at"].as_str().unwrap();
            (start.is_empty() || date >= start.as_str()) && (end.is_empty() || date <= end.as_str())
        })
        .collect();
    let body = serde_json::to_vec(&json!({ "items": rows })).unwrap();
    let header = Header::from_bytes("Content-Type", "application/json").unwrap();
    let _ = request.respond(Response::from_data(body).with_header(header));
}

impl MockApi {
    fn start() -> Self {
        let server = Server::http("127.0.0.1:0").expect("bind loopback source");
        let addr = server.server_addr().to_ip().expect("ip addr");
        let host = format!("127.0.0.1:{}", addr.port());
        let base_url = format!("http://{host}");
        let state = Arc::new(SourceState {
            mutated_id: Mutex::new(None),
            include_march: AtomicBool::new(false),
            pause_on_start: Mutex::new(None),
            active_gate: Mutex::new(None),
            requests: AtomicUsize::new(0),
        });
        let shutdown = Arc::new(AtomicBool::new(false));
        let st = Arc::clone(&state);
        let sd = Arc::clone(&shutdown);
        let handle = thread::spawn(move || {
            while !sd.load(Ordering::Relaxed) {
                let Ok(Some(request)) = server.recv_timeout(Duration::from_millis(50)) else {
                    continue;
                };
                // One thread for each request: a request paused at a gate never blocks another.
                let st = Arc::clone(&st);
                thread::spawn(move || serve_request(request, &st));
            }
        });
        Self {
            base_url,
            host,
            state,
            shutdown,
            handle: Some(handle),
        }
    }

    fn request_count(&self) -> usize {
        self.state.requests.load(Ordering::Relaxed)
    }
}

impl Drop for MockApi {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        if let Some(gate) = self.state.active_gate.lock().unwrap().take() {
            gate.release();
        }
        if let Some((_, gate)) = self.state.pause_on_start.lock().unwrap().take() {
            gate.release();
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// Deterministic rows: 12 in January (2026-01-02..=2026-01-24 every 2 days), 6 in February
/// (2026-02-02..=2026-02-12 every 2 days), and optionally 2 in March (2026-03-02, 2026-03-04).
fn all_rows(mutated_id: Option<i64>, include_march: bool) -> Vec<Value> {
    let mut rows = Vec::new();
    for i in 1..=12_i64 {
        let day = i * 2;
        let val = if mutated_id == Some(i) { "v2" } else { "v1" };
        rows.push(json!({
            "id": i,
            "updated_at": format!("2026-01-{day:02}"),
            "val": val,
        }));
    }
    for i in 1..=6_i64 {
        let id = 100 + i;
        let day = i * 2;
        rows.push(json!({
            "id": id,
            "updated_at": format!("2026-02-{day:02}"),
            "val": "v1",
        }));
    }
    if include_march {
        for (idx, day) in [(201_i64, 2_i64), (202_i64, 4_i64)] {
            rows.push(json!({
                "id": idx,
                "updated_at": format!("2026-03-{day:02}"),
                "val": "v1",
            }));
        }
    }
    rows
}

fn plain_http(authority: &str, request: &str) -> (u16, Vec<u8>) {
    let address = std::net::ToSocketAddrs::to_socket_addrs(authority)
        .expect("resolve emulator address")
        .next()
        .expect("emulator address");
    let mut stream = TcpStream::connect_timeout(&address, HTTP_TIMEOUT).expect("connect emulator");
    stream
        .set_read_timeout(Some(HTTP_TIMEOUT))
        .expect("read timeout");
    stream
        .set_write_timeout(Some(HTTP_TIMEOUT))
        .expect("write timeout");
    stream.write_all(request.as_bytes()).expect("write request");
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .unwrap_or_else(|error| panic!("read response from {authority}: {error}"));
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("http headers");
    let header_str = String::from_utf8_lossy(&raw[..split]);
    let status = header_str
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or(0);
    let body = if header_str
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        decode_chunked(&raw[split + 4..])
    } else {
        raw[split + 4..].to_vec()
    };
    (status, body)
}

fn decode_chunked(mut input: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    while let Some(pos) = input.windows(2).position(|w| w == b"\r\n") {
        let size_str = std::str::from_utf8(&input[..pos])
            .unwrap_or("0")
            .split(';')
            .next()
            .unwrap_or("0")
            .trim();
        let Ok(size) = usize::from_str_radix(size_str, 16) else {
            break;
        };
        if size == 0 {
            break;
        }
        input = &input[pos + 2..];
        if input.len() < size {
            break;
        }
        out.extend_from_slice(&input[..size]);
        input = &input[size..];
        if input.starts_with(b"\r\n") {
            input = &input[2..];
        }
    }
    out
}

fn create_store_namespace(kind: StoreKind, endpoint: &str, label: &str) -> String {
    let name = format!(
        "repair-{label}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    match kind {
        #[cfg(feature = "gcs")]
        StoreKind::Gcs => {
            let body = format!(r#"{{"name":"{name}"}}"#);
            let req = format!(
                "POST /storage/v1/b?project=test HTTP/1.1\r\nHost: {authority}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let (status, resp) = plain_http(authority, &req);
            assert!(
                status == 200 || status == 201,
                "GCS bucket create failed ({status}): {}",
                String::from_utf8_lossy(&resp)
            );
        }
        #[cfg(feature = "s3")]
        StoreKind::S3 => {
            let req = format!(
                "PUT /{name} HTTP/1.1\r\nHost: {authority}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            let (status, resp) = plain_http(authority, &req);
            assert_eq!(
                status,
                200,
                "S3 bucket create failed ({status}): {}",
                String::from_utf8_lossy(&resp)
            );
        }
        #[cfg(feature = "azure")]
        StoreKind::Azure => {
            let req = format!(
                "PUT /{AZURE_ACCOUNT}/{name}?restype=container HTTP/1.1\r\nHost: {authority}\r\nx-ms-version: 2021-08-06\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            let (status, resp) = plain_http(authority, &req);
            assert_eq!(
                status,
                201,
                "Azure container create failed ({status}): {}",
                String::from_utf8_lossy(&resp)
            );
        }
    }
    name
}

fn list_objects(kind: StoreKind, endpoint: &str, bucket: &str) -> Vec<String> {
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    match kind {
        #[cfg(feature = "gcs")]
        StoreKind::Gcs => {
            let req = format!(
                "GET /storage/v1/b/{bucket}/o HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n"
            );
            let (status, body) = plain_http(authority, &req);
            assert_eq!(status, 200, "GCS list failed ({status})");
            let doc: Value = serde_json::from_slice(&body).expect("GCS list JSON");
            doc["items"]
                .as_array()
                .map(|items| {
                    items
                        .iter()
                        .filter_map(|item| item["name"].as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default()
        }
        #[cfg(feature = "s3")]
        StoreKind::S3 => {
            let req = format!(
                "GET /{bucket}?list-type=2 HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n"
            );
            let (status, body) = plain_http(authority, &req);
            assert_eq!(status, 200, "S3 list failed ({status})");
            extract_xml_tag(&String::from_utf8_lossy(&body), "Key")
        }
        #[cfg(feature = "azure")]
        StoreKind::Azure => {
            let req = format!(
                "GET /{AZURE_ACCOUNT}/{bucket}?restype=container&comp=list HTTP/1.1\r\nHost: {authority}\r\nx-ms-version: 2021-08-06\r\nConnection: close\r\n\r\n"
            );
            let (status, body) = plain_http(authority, &req);
            assert_eq!(status, 200, "Azure list failed ({status})");
            extract_xml_tag(&String::from_utf8_lossy(&body), "Name")
        }
    }
}

fn get_object(kind: StoreKind, endpoint: &str, bucket: &str, name: &str) -> Vec<u8> {
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    // Only the GCS request names the object percent-encoded.
    #[cfg(feature = "gcs")]
    let encoded: String = name
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            other => format!("%{other:02X}"),
        })
        .collect();
    let req = match kind {
        #[cfg(feature = "gcs")]
        StoreKind::Gcs => format!(
            "GET /storage/v1/b/{bucket}/o/{encoded}?alt=media HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n"
        ),
        #[cfg(feature = "s3")]
        StoreKind::S3 => format!(
            "GET /{bucket}/{name} HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n"
        ),
        #[cfg(feature = "azure")]
        StoreKind::Azure => format!(
            "GET /{AZURE_ACCOUNT}/{bucket}/{name} HTTP/1.1\r\nHost: {authority}\r\nx-ms-version: 2021-08-06\r\nConnection: close\r\n\r\n"
        ),
    };
    let (status, body) = plain_http(authority, &req);
    assert_eq!(status, 200, "GET {name} failed ({status})");
    body
}

#[cfg(any(feature = "s3", feature = "azure"))]
fn extract_xml_tag(xml: &str, tag: &str) -> Vec<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open) {
        rest = &rest[start + open.len()..];
        let Some(end) = rest.find(&close) else {
            break;
        };
        out.push(rest[..end].to_owned());
        rest = &rest[end + close.len()..];
    }
    out
}

/// Reads a pipe to its end on its own thread, so a child that fills a pipe never blocks.
fn drain<R: Read + Send + 'static>(pipe: Option<R>) -> thread::JoinHandle<Vec<u8>> {
    thread::spawn(move || {
        let mut bytes = Vec::new();
        if let Some(mut pipe) = pipe {
            let _ = pipe.read_to_end(&mut bytes);
        }
        bytes
    })
}

/// Waits for a child for at most `limit`. A child that is still running then is killed by its own
/// process ID and the test fails with what it printed, so a hang never holds the build lock.
fn finish(mut child: std::process::Child, what: &str, limit: Duration) -> std::process::Output {
    let stdout = drain(child.stdout.take());
    let stderr = drain(child.stderr.take());
    let deadline = Instant::now() + limit;
    let status = loop {
        match child.try_wait().expect("poll child") {
            Some(status) => break status,
            None if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                let out = stdout.join().unwrap_or_default();
                let err = stderr.join().unwrap_or_default();
                panic!(
                    "{what} did not end within {limit:?} and was killed\nstdout: {}\nstderr: {}",
                    String::from_utf8_lossy(&out),
                    String::from_utf8_lossy(&err)
                );
            }
            None => thread::sleep(Duration::from_millis(50)),
        }
    };
    std::process::Output {
        status,
        stdout: stdout.join().unwrap_or_default(),
        stderr: stderr.join().unwrap_or_default(),
    }
}

struct Workspace {
    dir: PathBuf,
    kind: StoreKind,
    endpoint: String,
    bucket: String,
}

impl Workspace {
    fn new(kind: StoreKind, endpoint: &str, bucket: &str, api: &MockApi) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-emu-repair-{}-{}-{}",
            kind.label(),
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(dir.join("manifests/items")).expect("create manifest dir");
        fs::create_dir_all(dir.join("pipelines/emu-repair")).expect("create pipeline dir");
        let manifest = format!(
            r#"api_version: runnel/v1
kind: manifest
id: items
version: "1.0.0"
config_schema:
  type: object
  additionalProperties: false
  properties:
    start_date: {{ type: string }}
    end_date: {{ type: string }}
  required: [start_date, end_date]
base_url: "{}"
auth:
  type: none
streams:
  - name: items
    path: /items
    method: GET
    primary_key: [id]
    records_path: [items]
    incremental:
      cursor_field: updated_at
      format: "%Y-%m-%d"
      start: "{{{{ config.start_date }}}}"
      end: "{{{{ config.end_date }}}}"
      start_param: updated_since
      end_param: updated_until
      inject_into: request_parameter
      step: P10D
      granularity: P1D
    schema:
      type: object
      properties:
        id: {{ type: integer }}
        updated_at: {{ type: string }}
        val: {{ type: string }}
      required: [id, updated_at, val]
"#,
            api.base_url
        );
        fs::write(dir.join("manifests/items/manifest.yaml"), manifest).expect("write manifest");
        let ws = Self {
            dir,
            kind,
            endpoint: endpoint.to_owned(),
            bucket: bucket.to_owned(),
        };
        ws.write_pipeline("2026-02-01", "2026-02-20", None, &api.host);
        ws
    }

    fn write_pipeline(
        &self,
        start_date: &str,
        end_date: &str,
        max_partitions: Option<usize>,
        api_host: &str,
    ) {
        let limits = match max_partitions {
            Some(n) => format!("limits:\n  max_partitions: {n}\n"),
            None => String::new(),
        };
        let destination = match self.kind {
            #[cfg(feature = "gcs")]
            StoreKind::Gcs => format!(
                "destination:\n  manifest: gcs\n  config:\n    bucket: {}\n    format: parquet\n",
                self.bucket
            ),
            #[cfg(feature = "s3")]
            StoreKind::S3 => format!(
                "destination:\n  manifest: s3\n  config:\n    bucket: {}\n    region: us-east-1\n    endpoint: {}\n    allow_insecure_loopback: true\n    format: parquet\n",
                self.bucket, self.endpoint
            ),
            #[cfg(feature = "azure")]
            StoreKind::Azure => format!(
                "destination:\n  manifest: azure_blob\n  config:\n    account: {AZURE_ACCOUNT}\n    container: {}\n    endpoint: {}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n  secrets:\n    secret: env:AZURE_KEY\n",
                self.bucket, self.endpoint
            ),
        };
        let conn = format!(
            r#"api_version: runnel/v1
kind: pipeline
id: emu-repair
source:
  manifest: items
  config:
    start_date: "{start_date}"
    end_date: "{end_date}"
  network:
    insecure_http_hosts: ["{api_host}"]
{destination}{limits}streams:
  - name: items
    sync_mode: incremental
output:
  write_mode: append
  schema:
    type: object
    properties:
      id: {{ type: integer }}
      updated_at: {{ type: string }}
      val: {{ type: string }}
    required: [id, updated_at, val]
"#
        );
        fs::write(self.dir.join("pipelines/emu-repair/pipeline.yaml"), conn)
            .expect("write pipeline");
    }

    fn command(&self) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_runnel"));
        cmd.current_dir(&self.dir)
            .env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env("TMPDIR", std::env::temp_dir())
            .stdin(Stdio::null());
        match self.kind {
            #[cfg(feature = "gcs")]
            StoreKind::Gcs => {
                cmd.env("RUNNEL_GCS_LOOPBACK_ENDPOINT", &self.endpoint);
            }
            #[cfg(feature = "s3")]
            StoreKind::S3 => {
                cmd.env("AWS_ACCESS_KEY_ID", "test")
                    .env("AWS_SECRET_ACCESS_KEY", "test")
                    .env("AWS_REGION", "us-east-1");
            }
            #[cfg(feature = "azure")]
            StoreKind::Azure => {
                cmd.env("AZURE_KEY", azure_key());
            }
        }
        cmd
    }

    fn exec(&self, args: &[&str]) -> (Option<i32>, String, String) {
        let child = self
            .command()
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start runnel");
        let out = finish(child, &format!("runnel {}", args.join(" ")), CHILD_TIMEOUT);
        (
            out.status.code(),
            String::from_utf8_lossy(&out.stdout).into_owned(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    }

    fn exec_json(&self, args: &[&str]) -> (Option<i32>, Value, String) {
        let (code, stdout, stderr) = self.exec(args);
        let value = serde_json::from_str(stdout.trim()).unwrap_or(Value::Null);
        (code, value, stderr)
    }

    fn pointer(&self) -> Value {
        let objects = list_objects(self.kind, &self.endpoint, &self.bucket);
        let pointer_name = objects
            .iter()
            .find(|name| name.ends_with("commit-pointer.json"))
            .unwrap_or_else(|| panic!("no commit-pointer.json in {objects:?}"));
        let bytes = get_object(self.kind, &self.endpoint, &self.bucket, pointer_name);
        serde_json::from_slice(&bytes).expect("parse commit-pointer.json")
    }

    fn assert_no_unreferenced_staging(&self) {
        let objects = list_objects(self.kind, &self.endpoint, &self.bucket);
        let pointer = self.pointer();
        let mut referenced = BTreeSet::new();
        for view in pointer["streams"].as_object().unwrap().values() {
            for obj in view["objects"].as_array().unwrap() {
                referenced.insert(obj["path"].as_str().unwrap().to_owned());
            }
        }
        let unreferenced: Vec<&String> = objects
            .iter()
            .filter(|name| name.contains("staging/") && !referenced.contains(*name))
            .collect();
        assert!(
            unreferenced.is_empty(),
            "{}: unreferenced staged objects found: {unreferenced:?}",
            self.kind.label()
        );
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn run_emulator_repair_suite(kind: StoreKind, endpoint: &str) {
    let api = MockApi::start();
    let bucket = create_store_namespace(kind, endpoint, "suite");
    let ws = Workspace::new(kind, endpoint, &bucket, &api);

    // 1. Live run seeds February (6 rows) and establishes the live cursor at 2026-02-12.
    let (code, live, err) = ws.exec_json(&[
        "run",
        "--pipeline",
        "pipelines/emu-repair/pipeline.yaml",
        "--json",
    ]);
    assert_eq!(code, Some(0), "live run failed on {}: {err}", kind.label());
    assert_eq!(live["status"], "succeeded", "{live}");
    let live_cursor_before = ws.pointer()["cursor_states"].clone();

    // Move start_date back to January.
    ws.write_pipeline("2026-01-01", "2026-02-20", None, &api.host);

    // 2. `repair plan` with metadata, data, and source counts.
    let reqs_before = api.request_count();
    let (code, plan_meta, err) = ws.exec_json(&[
        "repair",
        "plan",
        "--pipeline",
        "pipelines/emu-repair/pipeline.yaml",
        "--stream",
        "items",
        "--to",
        "2026-02-01",
        "--json",
    ]);
    assert_eq!(code, Some(0), "plan metadata: {err}");
    assert_eq!(plan_meta["count"]["basis"], "metadata");
    assert_eq!(plan_meta["dedup"]["value"], "skip_existing");
    assert_eq!(plan_meta["windows"], 4);
    assert_eq!(api.request_count(), reqs_before);

    let (code, plan_data, err) = ws.exec_json(&[
        "repair",
        "plan",
        "--pipeline",
        "pipelines/emu-repair/pipeline.yaml",
        "--stream",
        "items",
        "--from",
        "2026-01-01",
        "--to",
        "2026-02-12",
        "--count",
        "data",
        "--json",
    ]);
    assert_eq!(code, Some(0), "plan data: {err}");
    assert_eq!(plan_data["count"]["basis"], "data");
    assert_eq!(api.request_count(), reqs_before);
    assert!(plan_data["totals"]["rows"].as_u64().unwrap_or(0) > 0);

    let (code, plan_src, err) = ws.exec_json(&[
        "repair",
        "plan",
        "--pipeline",
        "pipelines/emu-repair/pipeline.yaml",
        "--stream",
        "items",
        "--from",
        "2026-01-01",
        "--to",
        "2026-02-01",
        "--dedup",
        "skip_existing",
        "--count",
        "source",
        "--json",
    ]);
    assert_eq!(code, Some(0), "plan source: {err}");
    assert_eq!(plan_src["count"]["basis"], "source");
    let src_write: u64 = plan_src["days"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["would_write"].as_u64().unwrap())
        .sum();
    assert_eq!(src_write, 12, "all 12 Jan rows would be written");

    // 3. `repair run` over several windows (max_partitions: 2), then resume to completion.
    ws.write_pipeline("2026-01-01", "2026-02-20", Some(2), &api.host);
    let (code, part1, err) = ws.exec_json(&[
        "repair",
        "run",
        "--pipeline",
        "pipelines/emu-repair/pipeline.yaml",
        "--stream",
        "items",
        "--from",
        "2026-01-01",
        "--to",
        "2026-02-01",
        "--dedup",
        "skip_existing",
        "--step",
        "P10D",
        "--json",
    ]);
    assert_eq!(code, Some(0), "repair part1: {err}");
    assert_eq!(part1["repair_status"], "open", "{part1}");
    assert_eq!(part1["stopped_by"], "window_limit", "{part1}");
    assert_eq!(part1["windows"]["committed_this_run"], 2);

    // Resume the interrupted repair to finish remaining windows.
    let (code, part2, err) = ws.exec_json(&[
        "repair",
        "run",
        "--pipeline",
        "pipelines/emu-repair/pipeline.yaml",
        "--stream",
        "items",
        "--from",
        "2026-01-01",
        "--to",
        "2026-02-01",
        "--dedup",
        "skip_existing",
        "--step",
        "P10D",
        "--json",
    ]);
    assert_eq!(code, Some(0), "repair part2: {err}");
    assert_eq!(part2["repair_id"], "r1");
    assert_eq!(part2["repair_status"], "complete", "{part2}");
    assert_eq!(part2["windows"]["committed_total"], 4);
    assert_eq!(
        ws.pointer()["cursor_states"],
        live_cursor_before,
        "repair never moves the live cursor"
    );

    // 4. Deduplication: abandon r1 and run skip_existing (0 written, 12 skipped).
    ws.write_pipeline("2026-01-01", "2026-02-20", None, &api.host);
    let (code, _, err) = ws.exec_json(&[
        "repair",
        "abandon",
        "--pipeline",
        "pipelines/emu-repair/pipeline.yaml",
        "r1",
        "--json",
    ]);
    assert_eq!(code, Some(0), "abandon r1: {err}");

    let (code, skip_run, err) = ws.exec_json(&[
        "repair",
        "run",
        "--pipeline",
        "pipelines/emu-repair/pipeline.yaml",
        "--stream",
        "items",
        "--from",
        "2026-01-01",
        "--to",
        "2026-02-01",
        "--dedup",
        "skip_existing",
        "--step",
        "P10D",
        "--json",
    ]);
    assert_eq!(code, Some(0), "skip_existing run: {err}");
    assert_eq!(skip_run["rows"]["written"], 0, "{skip_run}");
    assert_eq!(skip_run["rows"]["skipped_existing"], 12, "{skip_run}");

    // 5. Deduplication: abandon r2, mutate row id=3 to v2, run when_changed (1 written, 11 skipped).
    let (code, _, err) = ws.exec_json(&[
        "repair",
        "abandon",
        "--pipeline",
        "pipelines/emu-repair/pipeline.yaml",
        "r2",
        "--json",
    ]);
    assert_eq!(code, Some(0), "abandon r2: {err}");
    *api.state.mutated_id.lock().unwrap() = Some(3);
    let (code, changed_run, err) = ws.exec_json(&[
        "repair",
        "run",
        "--pipeline",
        "pipelines/emu-repair/pipeline.yaml",
        "--stream",
        "items",
        "--from",
        "2026-01-01",
        "--to",
        "2026-02-01",
        "--dedup",
        "when_changed",
        "--step",
        "P10D",
        "--json",
    ]);
    assert_eq!(code, Some(0), "when_changed run: {err}");
    assert_eq!(changed_run["rows"]["written"], 1, "{changed_run}");
    assert_eq!(
        changed_run["rows"]["skipped_unchanged"], 11,
        "{changed_run}"
    );
    *api.state.mutated_id.lock().unwrap() = None;

    // 6. Abandon an open partial repair and assert zero unreferenced staged objects.
    let (code, _, err) = ws.exec_json(&[
        "repair",
        "abandon",
        "--pipeline",
        "pipelines/emu-repair/pipeline.yaml",
        "r3",
        "--json",
    ]);
    assert_eq!(code, Some(0), "abandon r3: {err}");
    ws.write_pipeline("2026-01-01", "2026-02-20", Some(1), &api.host);
    let (code, open_run, err) = ws.exec_json(&[
        "repair",
        "run",
        "--pipeline",
        "pipelines/emu-repair/pipeline.yaml",
        "--stream",
        "items",
        "--from",
        "2026-01-01",
        "--to",
        "2026-02-01",
        "--dedup",
        "none",
        "--step",
        "P10D",
        "--json",
    ]);
    assert_eq!(code, Some(0), "open repair: {err}");
    assert_eq!(open_run["repair_status"], "open");
    let (code, ab, err) = ws.exec_json(&[
        "repair",
        "abandon",
        "--pipeline",
        "pipelines/emu-repair/pipeline.yaml",
        "r4",
        "--json",
    ]);
    assert_eq!(code, Some(0), "abandon open r4: {err}");
    assert_eq!(ab["previous_status"], "open");
    ws.assert_no_unreferenced_staging();

    // 7. Live run and repair interleave through repair-yield.json without losing a window.
    api.state.include_march.store(true, Ordering::Relaxed);
    ws.write_pipeline("2026-01-01", "2026-03-10", None, &api.host);
    let gate = Gate::new();
    *api.state.pause_on_start.lock().unwrap() = Some(("2026-01-01".to_owned(), Arc::clone(&gate)));
    let mut repair_child = ws
        .command()
        .args([
            "repair",
            "run",
            "--pipeline",
            "pipelines/emu-repair/pipeline.yaml",
            "--stream",
            "items",
            "--from",
            "2026-01-01",
            "--to",
            "2026-02-01",
            "--dedup",
            "none",
            "--step",
            "P10D",
            "--json",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn repair");

    // Wait until the repair holds the lease and is reading window 1. A repair that ends before it
    // reaches the source fails the test with what it printed.
    let reached = gate.wait_entered(|| repair_child.try_wait().expect("poll repair").is_some());
    if !reached {
        gate.release();
        let out = finish(
            repair_child,
            "runnel repair run (before the source)",
            Duration::from_secs(5),
        );
        panic!(
            "{}: the repair never reached the source (status {:?})\nstdout: {}\nstderr: {}",
            kind.label(),
            out.status.code(),
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
    // Wait briefly so the live run's timestamp is strictly after the repair's claim instant.
    thread::sleep(Duration::from_millis(1100));
    let (live_code, live_blocked, live_err) = ws.exec_json(&[
        "run",
        "--pipeline",
        "pipelines/emu-repair/pipeline.yaml",
        "--json",
    ]);
    assert_eq!(
        live_code,
        Some(75),
        "live run sees pipeline_active: {live_err}"
    );
    assert!(
        live_blocked["error_code"] == "pipeline_active" || live_err.contains("pipeline_active"),
        "expected pipeline_active in stdout ({live_blocked}) or stderr ({live_err})"
    );

    // Release the repair: it commits window 1 and yields at the next window boundary.
    gate.release();
    let repair_out = finish(repair_child, "the yielded repair", CHILD_TIMEOUT);
    assert_eq!(
        repair_out.status.code(),
        Some(0),
        "yielded repair stderr: {}",
        String::from_utf8_lossy(&repair_out.stderr)
    );
    let yielded: Value =
        serde_json::from_slice(&repair_out.stdout).expect("parse yielded repair JSON");
    assert_eq!(yielded["repair_status"], "open", "{yielded}");
    assert_eq!(yielded["stopped_by"], "yield", "{yielded}");
    assert_eq!(yielded["windows"]["committed_this_run"], 1, "{yielded}");

    // Now the live run takes the free lease and advances the live cursor into March.
    let (code, live_ok, err) = ws.exec_json(&[
        "run",
        "--pipeline",
        "pipelines/emu-repair/pipeline.yaml",
        "--json",
    ]);
    assert_eq!(code, Some(0), "live run after yield: {err}");
    assert_eq!(live_ok["status"], "succeeded", "{live_ok}");
    let cursor_after_live = ws.pointer()["cursor_states"].clone();
    assert_ne!(
        cursor_after_live, live_cursor_before,
        "live run advanced the cursor with March rows"
    );

    // Repair resumes and commits the remaining 3 windows without touching the live cursor.
    let (code, resumed, err) = ws.exec_json(&[
        "repair",
        "run",
        "--pipeline",
        "pipelines/emu-repair/pipeline.yaml",
        "--stream",
        "items",
        "--from",
        "2026-01-01",
        "--to",
        "2026-02-01",
        "--dedup",
        "none",
        "--step",
        "P10D",
        "--json",
    ]);
    assert_eq!(code, Some(0), "resumed repair after yield: {err}");
    assert_eq!(resumed["repair_status"], "complete", "{resumed}");
    assert_eq!(resumed["windows"]["committed_this_run"], 3, "{resumed}");
    assert_eq!(resumed["windows"]["committed_total"], 4, "{resumed}");
    assert_eq!(
        ws.pointer()["cursor_states"],
        cursor_after_live,
        "resumed repair preserved the advanced live cursor"
    );
    ws.assert_no_unreferenced_staging();
}

/// The rows the committed views of the pointer hold, summed over every stream.
fn committed_records(pointer: &Value) -> u64 {
    pointer["streams"]
        .as_object()
        .expect("streams")
        .values()
        .flat_map(|view| view["objects"].as_array().expect("objects").iter())
        .map(|object| object["records"].as_u64().expect("records"))
        .sum()
}

/// Repairs one middle day of a stream that a live run already loaded, through the real binary:
/// the plan names one window, the run rewrites only the row that changed at the source, the same
/// command again runs nothing, a repeated repair of the same day writes nothing, an abandoned repair leaves no staged object, and the
/// live cursor is the same after every step.
fn run_middle_day_proof(kind: StoreKind, endpoint: &str) {
    const PIPELINE: &str = "pipelines/emu-repair/pipeline.yaml";
    let api = MockApi::start();
    let bucket = create_store_namespace(kind, endpoint, "middle-day");
    let ws = Workspace::new(kind, endpoint, &bucket, &api);

    // The live run loads January and February: 12 + 6 rows, cursor at the last February day.
    ws.write_pipeline("2026-01-01", "2026-02-20", None, &api.host);
    let (code, live, err) = ws.exec_json(&["run", "--pipeline", PIPELINE, "--json"]);
    assert_eq!(code, Some(0), "{}: live run: {err}", kind.label());
    assert_eq!(live["status"], "succeeded", "{live}");
    let cursor = ws.pointer()["cursor_states"].clone();
    assert_eq!(committed_records(&ws.pointer()), 18, "live rows");

    // The source changes the row of 2026-01-12 (id 6) afterwards.
    *api.state.mutated_id.lock().unwrap() = Some(6);
    let day = [
        "--from",
        "2026-01-12",
        "--to",
        "2026-01-13",
        "--step",
        "P1D",
    ];

    // The plan names exactly one window and writes nothing.
    let objects_before = list_objects(kind, endpoint, &bucket);
    let mut plan_args = vec![
        "repair",
        "plan",
        "--pipeline",
        PIPELINE,
        "--stream",
        "items",
    ];
    plan_args.extend_from_slice(&day);
    plan_args.extend_from_slice(&["--dedup", "when_changed", "--json"]);
    let (code, plan, err) = ws.exec_json(&plan_args);
    assert_eq!(code, Some(0), "{}: plan: {err}", kind.label());
    assert_eq!(plan["windows"], 1, "{plan}");
    assert_eq!(
        list_objects(kind, endpoint, &bucket),
        objects_before,
        "plan wrote nothing"
    );

    // The run rewrites that one day: one row written, none else touched.
    let run_args = |dedup: &'static str| {
        let mut args = vec!["repair", "run", "--pipeline", PIPELINE, "--stream", "items"];
        args.extend_from_slice(&day);
        args.extend_from_slice(&["--dedup", dedup, "--json"]);
        args
    };
    let (code, first, err) = ws.exec_json(&run_args("when_changed"));
    assert_eq!(code, Some(0), "{}: repair run: {err}", kind.label());
    assert_eq!(first["repair_status"], "complete", "{first}");
    assert_eq!(first["windows"]["committed_total"], 1, "{first}");
    assert_eq!(first["rows"]["written"], 1, "{first}");
    assert_eq!(committed_records(&ws.pointer()), 19, "one row added");
    assert_eq!(
        ws.pointer()["cursor_states"],
        cursor,
        "live cursor unchanged"
    );

    // The same repair again answers `complete` and runs nothing.
    let (code, again, err) = ws.exec_json(&run_args("when_changed"));
    assert_eq!(code, Some(0), "{}: repeated repair: {err}", kind.label());
    assert_eq!(again["repair_status"], "complete", "{again}");
    assert_eq!(again["ran"], false, "{again}");
    assert_eq!(again["repair_id"], first["repair_id"], "{again}");
    assert_eq!(committed_records(&ws.pointer()), 19, "still 19 rows");

    // To repeat the range, the complete repair is abandoned first. The new repair converges:
    // nothing changed at the source since, so it writes nothing.
    let first_id = first["repair_id"].as_str().expect("repair id").to_owned();
    let (code, _, err) = ws.exec_json(&[
        "repair",
        "abandon",
        "--pipeline",
        PIPELINE,
        first_id.as_str(),
        "--json",
    ]);
    assert_eq!(code, Some(0), "{}: abandon complete: {err}", kind.label());
    let (code, second, err) = ws.exec_json(&run_args("when_changed"));
    assert_eq!(code, Some(0), "{}: second repair: {err}", kind.label());
    assert_eq!(second["repair_status"], "complete", "{second}");
    assert_eq!(second["ran"], true, "{second}");
    assert_ne!(second["repair_id"], first["repair_id"], "a new repair");
    assert_eq!(second["rows"]["written"], 0, "{second}");
    assert_eq!(second["rows"]["skipped_unchanged"], 1, "{second}");
    assert_eq!(committed_records(&ws.pointer()), 19, "still 19 rows");
    assert_eq!(
        ws.pointer()["cursor_states"],
        cursor,
        "live cursor unchanged"
    );

    // `repair list` shows the repeated repair complete.
    let (code, list, err) = ws.exec_json(&["repair", "list", "--pipeline", PIPELINE, "--json"]);
    assert_eq!(code, Some(0), "{}: repair list: {err}", kind.label());
    let complete = list["repairs"]
        .as_array()
        .unwrap_or_else(|| panic!("repairs array in {list}"))
        .iter()
        .filter(|repair| repair["status"] == "complete")
        .count();
    assert_eq!(complete, 1, "{list}");

    // A repair that stops after one of two windows is abandoned: no staged object stays.
    ws.write_pipeline("2026-01-01", "2026-02-20", Some(1), &api.host);
    let (code, open, err) = ws.exec_json(&[
        "repair",
        "run",
        "--pipeline",
        PIPELINE,
        "--stream",
        "items",
        "--from",
        "2026-01-10",
        "--to",
        "2026-01-12",
        "--step",
        "P1D",
        "--dedup",
        "none",
        "--json",
    ]);
    assert_eq!(code, Some(0), "{}: partial repair: {err}", kind.label());
    assert_eq!(open["repair_status"], "open", "{open}");
    let id = open["repair_id"].as_str().expect("repair id").to_owned();
    let (code, abandoned, err) = ws.exec_json(&[
        "repair",
        "abandon",
        "--pipeline",
        PIPELINE,
        id.as_str(),
        "--json",
    ]);
    assert_eq!(code, Some(0), "{}: abandon: {err}", kind.label());
    assert_eq!(abandoned["previous_status"], "open", "{abandoned}");
    ws.assert_no_unreferenced_staging();
    assert_eq!(
        ws.pointer()["cursor_states"],
        cursor,
        "live cursor unchanged"
    );
}

/// Repairs one middle day of an `append_deduped` stream: the plan takes no row filter, a filter of
/// the append write mode is refused, the run replaces the one row that changed at the source (the
/// same cursor, extracted later) without adding a second copy, a repeated repair runs nothing, and
/// the live cursor is the same after every step.
fn run_append_deduped_proof(kind: StoreKind, endpoint: &str) {
    const PIPELINE: &str = "pipelines/emu-repair/pipeline.yaml";
    let api = MockApi::start();
    let bucket = create_store_namespace(kind, endpoint, "append-deduped");
    let ws = Workspace::new(kind, endpoint, &bucket, &api);
    ws.write_pipeline("2026-01-01", "2026-02-20", None, &api.host);
    let path = ws.dir.join(PIPELINE);
    let text = fs::read_to_string(&path).expect("read pipeline");
    assert!(text.contains("  write_mode: append\n"));
    fs::write(
        &path,
        text.replacen(
            "  write_mode: append\n",
            "  write_mode: append_deduped\n",
            1,
        ),
    )
    .expect("write pipeline");

    let (code, live, err) = ws.exec_json(&["run", "--pipeline", PIPELINE, "--json"]);
    assert_eq!(code, Some(0), "{}: live run: {err}", kind.label());
    assert_eq!(live["status"], "succeeded", "{live}");
    let cursor = ws.pointer()["cursor_states"].clone();
    assert_eq!(committed_records(&ws.pointer()), 18, "live rows");

    *api.state.mutated_id.lock().unwrap() = Some(6);
    let day = [
        "--from",
        "2026-01-12",
        "--to",
        "2026-01-13",
        "--step",
        "P1D",
    ];
    let run_args = |dedup: &'static str| {
        let mut args = vec!["repair", "run", "--pipeline", PIPELINE, "--stream", "items"];
        args.extend_from_slice(&day);
        args.extend_from_slice(&["--dedup", dedup, "--json"]);
        args
    };

    // The plan names one window and says that the write mode sets the row filter.
    let mut plan_args = vec![
        "repair",
        "plan",
        "--pipeline",
        PIPELINE,
        "--stream",
        "items",
    ];
    plan_args.extend_from_slice(&day);
    plan_args.push("--json");
    let (code, plan, err) = ws.exec_json(&plan_args);
    assert_eq!(code, Some(0), "{}: plan: {err}", kind.label());
    assert_eq!(plan["windows"], 1, "{plan}");
    assert_eq!(plan["dedup"]["value"], "none", "{plan}");
    assert_eq!(
        plan["dedup"]["basis"], "write_mode_append_deduped",
        "{plan}"
    );

    // A row filter of the append write mode does not apply: refused, nothing written.
    let objects_before = list_objects(kind, endpoint, &bucket);
    let (code, _, err) = ws.exec_json(&run_args("skip_existing"));
    assert_eq!(code, Some(2), "{}: {err}", kind.label());
    assert!(err.contains("RNL-REPAIR-DEDUP-NOT-APPLICABLE"), "{err}");
    assert_eq!(
        list_objects(kind, endpoint, &bucket),
        objects_before,
        "a refusal wrote nothing"
    );

    // The run merges the day into the view: the changed row replaces its stored copy, so the view
    // holds the same 18 rows, and the live cursor stays.
    let (code, first, err) = ws.exec_json(&run_args("none"));
    assert_eq!(code, Some(0), "{}: repair run: {err}", kind.label());
    assert_eq!(first["repair_status"], "complete", "{first}");
    assert_eq!(first["windows"]["committed_total"], 1, "{first}");
    assert_eq!(
        committed_records(&ws.pointer()),
        18,
        "one row replaced, none added"
    );
    assert_eq!(
        ws.pointer()["cursor_states"],
        cursor,
        "live cursor unchanged"
    );

    // The same repair again answers `complete` and runs nothing.
    let (code, again, err) = ws.exec_json(&run_args("none"));
    assert_eq!(code, Some(0), "{}: repeated repair: {err}", kind.label());
    assert_eq!(again["repair_status"], "complete", "{again}");
    assert_eq!(again["ran"], false, "{again}");
    assert_eq!(committed_records(&ws.pointer()), 18, "still 18 rows");
}

#[cfg(feature = "gcs")]
#[test]
#[ignore = "needs the floci-gcp emulator (RUNNEL_TEST_FLOCI_GCP=1)"]
fn gcs_emulator_repair_full_suite() {
    if std::env::var("RUNNEL_TEST_FLOCI_GCP").ok().as_deref() != Some("1") {
        eprintln!("gcs_emulator_repair_full_suite: skipped, RUNNEL_TEST_FLOCI_GCP is not 1");
        return;
    }
    let endpoint = std::env::var("RUNNEL_FLOCI_GCP_ENDPOINT")
        .unwrap_or_else(|_| "http://127.0.0.1:4588".to_owned());
    run_emulator_repair_suite(StoreKind::Gcs, &endpoint);
}

#[cfg(feature = "s3")]
#[test]
#[ignore = "needs the floci AWS S3 emulator (RUNNEL_TEST_FLOCI_AWS=1)"]
fn s3_emulator_repair_full_suite() {
    if std::env::var("RUNNEL_TEST_FLOCI_AWS").ok().as_deref() != Some("1") {
        eprintln!("s3_emulator_repair_full_suite: skipped, RUNNEL_TEST_FLOCI_AWS is not 1");
        return;
    }
    let endpoint =
        std::env::var("FLOCI_AWS_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned());
    run_emulator_repair_suite(StoreKind::S3, &endpoint);
}

#[cfg(feature = "azure")]
#[test]
#[ignore = "needs the floci-az Azure Blob emulator (RUNNEL_TEST_FLOCI_AZ=http://127.0.0.1:4577)"]
fn azure_blob_emulator_repair_full_suite() {
    let Ok(endpoint) = std::env::var("RUNNEL_TEST_FLOCI_AZ") else {
        eprintln!("azure_blob_emulator_repair_full_suite: skipped, RUNNEL_TEST_FLOCI_AZ is unset");
        return;
    };
    run_emulator_repair_suite(StoreKind::Azure, &endpoint);
}

#[cfg(feature = "gcs")]
#[test]
#[ignore = "needs the floci-gcp emulator (RUNNEL_TEST_FLOCI_GCP=1)"]
fn gcs_emulator_repair_middle_day() {
    if std::env::var("RUNNEL_TEST_FLOCI_GCP").ok().as_deref() != Some("1") {
        eprintln!("gcs_emulator_repair_middle_day: skipped, RUNNEL_TEST_FLOCI_GCP is not 1");
        return;
    }
    let endpoint = std::env::var("RUNNEL_FLOCI_GCP_ENDPOINT")
        .unwrap_or_else(|_| "http://127.0.0.1:4588".to_owned());
    run_middle_day_proof(StoreKind::Gcs, &endpoint);
}

#[cfg(feature = "s3")]
#[test]
#[ignore = "needs the floci AWS S3 emulator (RUNNEL_TEST_FLOCI_AWS=1)"]
fn s3_emulator_repair_middle_day() {
    if std::env::var("RUNNEL_TEST_FLOCI_AWS").ok().as_deref() != Some("1") {
        eprintln!("s3_emulator_repair_middle_day: skipped, RUNNEL_TEST_FLOCI_AWS is not 1");
        return;
    }
    let endpoint =
        std::env::var("FLOCI_AWS_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned());
    run_middle_day_proof(StoreKind::S3, &endpoint);
}

#[cfg(feature = "azure")]
#[test]
#[ignore = "needs the floci-az Azure Blob emulator (RUNNEL_TEST_FLOCI_AZ=http://127.0.0.1:4577)"]
fn azure_blob_emulator_repair_middle_day() {
    let Ok(endpoint) = std::env::var("RUNNEL_TEST_FLOCI_AZ") else {
        eprintln!("azure_blob_emulator_repair_middle_day: skipped, RUNNEL_TEST_FLOCI_AZ is unset");
        return;
    };
    run_middle_day_proof(StoreKind::Azure, &endpoint);
}

#[cfg(feature = "gcs")]
#[test]
#[ignore = "needs the floci-gcp emulator (RUNNEL_TEST_FLOCI_GCP=1)"]
fn gcs_emulator_repair_append_deduped() {
    if std::env::var("RUNNEL_TEST_FLOCI_GCP").ok().as_deref() != Some("1") {
        eprintln!("gcs_emulator_repair_append_deduped: skipped, RUNNEL_TEST_FLOCI_GCP is not 1");
        return;
    }
    let endpoint = std::env::var("RUNNEL_FLOCI_GCP_ENDPOINT")
        .unwrap_or_else(|_| "http://127.0.0.1:4588".to_owned());
    run_append_deduped_proof(StoreKind::Gcs, &endpoint);
}

#[cfg(feature = "s3")]
#[test]
#[ignore = "needs the floci AWS S3 emulator (RUNNEL_TEST_FLOCI_AWS=1)"]
fn s3_emulator_repair_append_deduped() {
    if std::env::var("RUNNEL_TEST_FLOCI_AWS").ok().as_deref() != Some("1") {
        eprintln!("s3_emulator_repair_append_deduped: skipped, RUNNEL_TEST_FLOCI_AWS is not 1");
        return;
    }
    let endpoint =
        std::env::var("FLOCI_AWS_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned());
    run_append_deduped_proof(StoreKind::S3, &endpoint);
}

#[cfg(feature = "azure")]
#[test]
#[ignore = "needs the floci-az Azure Blob emulator (RUNNEL_TEST_FLOCI_AZ=http://127.0.0.1:4577)"]
fn azure_blob_emulator_repair_append_deduped() {
    let Ok(endpoint) = std::env::var("RUNNEL_TEST_FLOCI_AZ") else {
        eprintln!(
            "azure_blob_emulator_repair_append_deduped: skipped, RUNNEL_TEST_FLOCI_AZ is unset"
        );
        return;
    };
    run_append_deduped_proof(StoreKind::Azure, &endpoint);
}
