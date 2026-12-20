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
//! 7. `--dedup replace` replaces the period of each window (no duplicate, empty windows keep their
//!    period), deletes the superseded objects only after the commit, settles a crash between the commit
//!    and the delete on the next run, and leaves a window whose source failed as it was.
//!
//! The proof matrix (`proof_*` functions) runs one test per destination and cell, against a
//! loopback source: `gcs` (`staging` and `flat_parts`), `s3` and `azure_blob` on their emulators,
//! and `local` on a directory. The test names are `<destination>_repair_proof_<cell>`. The cells:
//! `replace` (a period with duplicates and a row the source no longer returns ends with the
//! source's rows, the rows outside stay), `deduplicate` (`skip_existing` and `when_changed` counts
//! and rows), `append_deduped` (one row per key, the newest cursor wins, a tie goes to the later
//! extraction, no `--dedup`), `resume` (a kill after the first committed window, then the next
//! run goes on at the next window and never reads a committed window again), `source_failure` (a
//! failed or killed window leaves the view as it was), `plan_list_abandon` (and the live cursor)
//! `telemetry` (spans, counters and events of the repair, the replace ones included) and
//! `partitioned` (a stream with two partitions is replaced as one period). `local` and `gcs`
//! with `flat_parts` add `cell_9`, a crash between the commit and the delete; the other stores have
//! `*_emulator_repair_replace_crash_before_delete`. The test-only hook that causes the crash is
//! named in one place, `crash_before_delete`, and exists only in a test build with
//! `--features crash-points`; the crash cells are compiled only with it.
#![cfg(all(
    feature = "localfs",
    any(feature = "gcs", feature = "s3", feature = "azure")
))]

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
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

#[cfg(feature = "otel-otlp")]
#[allow(dead_code)]
#[path = "../../../dev/test-fixtures/src/otlp.rs"]
mod otlp;

#[derive(Clone, Copy)]
enum StoreKind {
    /// A directory on this machine: no emulator.
    Local,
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
            Self::Local => "local",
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
    /// Ids the source no longer returns.
    dropped: Mutex<BTreeSet<i64>>,
    /// Ids the source returns twice in one answer.
    doubled: Mutex<BTreeSet<i64>>,
    /// Ids the source returns under another cursor value (`updated_at`).
    moved: Mutex<BTreeMap<i64, String>>,
    /// Ids the source returns with another `val`.
    values: Mutex<BTreeMap<i64, String>>,
    /// A request whose `updated_since` is this value or later is answered with a server error.
    fail_from: Mutex<Option<String>>,
    /// The `updated_since` of every request, in the order the source received them.
    starts: Mutex<Vec<String>>,
    /// When set, a request whose `updated_since` is this string is answered with a 400.
    fail_on_start: Mutex<Option<String>>,
    /// When `true`, the source serves two partitions through the `region` parameter: `a` holds the
    /// rows of even ids and `b` those of odd ids.
    partitioned: AtomicBool,
    /// A request of this partition (`a` or `b`) is answered with a server error.
    fail_region: Mutex<Option<String>>,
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
    let mut region = String::new();
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            match k {
                "updated_since" => start = v.to_owned(),
                "updated_until" => end = v.to_owned(),
                "region" => region = v.to_owned(),
                _ => {}
            }
        }
    }
    st.starts.lock().unwrap().push(start.clone());
    if st.fail_on_start.lock().unwrap().as_deref() == Some(start.as_str()) {
        let _ = request.respond(Response::from_string("{}").with_status_code(400));
        return;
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
    let failing = st
        .fail_from
        .lock()
        .unwrap()
        .as_ref()
        .is_some_and(|from| start.as_str() >= from.as_str());
    if failing {
        let _ = request.respond(Response::from_string("unavailable").with_status_code(500));
        return;
    }
    if !region.is_empty() && st.fail_region.lock().unwrap().as_deref() == Some(region.as_str()) {
        let _ = request.respond(Response::from_string("unavailable").with_status_code(500));
        return;
    }
    let partitioned = st.partitioned.load(Ordering::Relaxed);
    let mutated = *st.mutated_id.lock().unwrap();
    let include_march = st.include_march.load(Ordering::Relaxed);
    let dropped = st.dropped.lock().unwrap().clone();
    let doubled = st.doubled.lock().unwrap().clone();
    let moved = st.moved.lock().unwrap().clone();
    let values = st.values.lock().unwrap().clone();
    let mut rows: Vec<Value> = all_rows(mutated, include_march)
        .into_iter()
        .filter(|row| !dropped.contains(&row["id"].as_i64().unwrap()))
        .filter(|row| {
            !partitioned || (row["id"].as_i64().unwrap() % 2 == 0) == (region.as_str() == "a")
        })
        .map(|mut row| {
            if let Some(date) = moved.get(&row["id"].as_i64().unwrap()) {
                row["updated_at"] = json!(date);
            }
            if let Some(val) = values.get(&row["id"].as_i64().unwrap()) {
                row["val"] = json!(val);
            }
            row
        })
        .filter(|row| {
            let date = row["updated_at"].as_str().unwrap();
            (start.is_empty() || date >= start.as_str()) && (end.is_empty() || date <= end.as_str())
        })
        .collect();
    let copies: Vec<Value> = rows
        .iter()
        .filter(|row| doubled.contains(&row["id"].as_i64().unwrap()))
        .cloned()
        .collect();
    rows.extend(copies);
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
            dropped: Mutex::new(BTreeSet::new()),
            doubled: Mutex::new(BTreeSet::new()),
            moved: Mutex::new(BTreeMap::new()),
            values: Mutex::new(BTreeMap::new()),
            fail_from: Mutex::new(None),
            starts: Mutex::new(Vec::new()),
            fail_on_start: Mutex::new(None),
            partitioned: AtomicBool::new(false),
            fail_region: Mutex::new(None),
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

    /// How many requests named `start` as their window start so far.
    fn requests_starting(&self, start: &str) -> usize {
        self.state
            .starts
            .lock()
            .unwrap()
            .iter()
            .filter(|seen| seen.as_str() == start)
            .count()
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
        StoreKind::Local => {
            // The namespace of a directory store is the directory itself.
            let dir = std::env::temp_dir().join(&name);
            fs::create_dir_all(&dir).expect("create the local store directory");
            return dir.to_string_lossy().into_owned();
        }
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
        StoreKind::Local => local_objects(bucket).into_keys().collect(),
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
    if let StoreKind::Local = kind {
        return local_objects(bucket)
            .remove(name)
            .unwrap_or_else(|| panic!("no object {name} in {bucket}"));
    }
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
        StoreKind::Local => unreachable!("a directory store is read above"),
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

/// The objects of a `local` destination directory by name: each file of `objects/` has a header of
/// the generation (u64), the name length (u32) and the body length (u64), big-endian, then the name
/// and the body. A file that starts with a dot is the leftover of an interrupted write, not an object.
fn local_objects(root: &str) -> BTreeMap<String, Vec<u8>> {
    let mut objects = BTreeMap::new();
    let Ok(entries) = fs::read_dir(PathBuf::from(root).join("objects")) else {
        return objects;
    };
    for entry in entries.flatten() {
        if entry.file_name().to_string_lossy().starts_with('.') {
            continue;
        }
        let Ok(bytes) = fs::read(entry.path()) else {
            continue;
        };
        if bytes.len() < 20 {
            continue;
        }
        let name_len = u32::from_be_bytes(bytes[8..12].try_into().unwrap()) as usize;
        let body_len = u64::from_be_bytes(bytes[12..20].try_into().unwrap()) as usize;
        if 20 + name_len + body_len != bytes.len() {
            continue;
        }
        let Ok(name) = String::from_utf8(bytes[20..20 + name_len].to_vec()) else {
            continue;
        };
        objects.insert(name, bytes[20 + name_len..].to_vec());
    }
    objects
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
    /// The `gcs` destination writes `layout: flat_parts` instead of `staging`.
    flat_parts: bool,
    /// A `limits.deadline_seconds` for the run: a source that fails ends the repair in seconds.
    deadline_seconds: Cell<Option<u32>>,
}

impl Workspace {
    fn new(kind: StoreKind, endpoint: &str, bucket: &str, api: &MockApi) -> Self {
        Self::with_layout(kind, endpoint, bucket, api, false)
    }

    fn with_layout(
        kind: StoreKind,
        endpoint: &str,
        bucket: &str,
        api: &MockApi,
        flat_parts: bool,
    ) -> Self {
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
            flat_parts,
            deadline_seconds: Cell::new(None),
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
        let mut limit_lines = String::new();
        if let Some(n) = max_partitions {
            limit_lines.push_str(&format!("  max_partitions: {n}\n"));
        }
        if let Some(seconds) = self.deadline_seconds.get() {
            limit_lines.push_str(&format!("  deadline_seconds: {seconds}\n"));
        }
        let limits = if limit_lines.is_empty() {
            String::new()
        } else {
            format!("limits:\n{limit_lines}")
        };
        let destination = match self.kind {
            StoreKind::Local => format!(
                "destination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\n",
                self.bucket
            ),
            #[cfg(feature = "gcs")]
            StoreKind::Gcs => format!(
                "destination:\n  manifest: gcs\n  config:\n    bucket: {}\n    format: parquet\n{}",
                self.bucket,
                if self.flat_parts {
                    "    layout: flat_parts\n"
                } else {
                    ""
                }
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
      updated_at: {{ type: string, format: date }}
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
            StoreKind::Local => {}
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

    /// `exec_json` with extra environment variables for the child.
    #[cfg(feature = "crash-points")]
    fn exec_env_json(&self, env: &[(&str, &str)], args: &[&str]) -> (Option<i32>, Value, String) {
        let child = self
            .command()
            .envs(env.iter().copied())
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start runnel");
        let out = finish(child, &format!("runnel {}", args.join(" ")), CHILD_TIMEOUT);
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        (
            out.status.code(),
            serde_json::from_str(stdout.trim()).unwrap_or(Value::Null),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    }

    /// Writes the pipeline's destination with `layout: flat_parts` (`gcs` only).
    fn use_flat_parts(&self) {
        let path = self.dir.join("pipelines/emu-repair/pipeline.yaml");
        let text = fs::read_to_string(&path).expect("read pipeline");
        assert!(text.contains("    format: parquet\n"));
        fs::write(
            &path,
            text.replacen(
                "    format: parquet\n",
                "    format: parquet\n    layout: flat_parts\n",
                1,
            ),
        )
        .expect("write pipeline");
    }

    /// Gives the stream two partitions, `a` and `b`, read through the `region` parameter: the
    /// source then serves the rows of even ids to `a` and those of odd ids to `b`.
    fn use_partitions(&self) {
        let path = self.dir.join("manifests/items/manifest.yaml");
        let text = fs::read_to_string(&path).expect("read manifest");
        assert!(text.contains("    schema:\n"));
        fs::write(
            &path,
            text.replacen(
                "    schema:\n",
                "    partitions:\n      values: [a, b]\n      param: region\n      inject_into: request_parameter\n    schema:\n",
                1,
            ),
        )
        .expect("write manifest");
    }

    /// Gives the pipeline the shortest run deadline, so the lease of a killed run ends soon.
    #[cfg(feature = "crash-points")]
    fn use_short_deadline(&self) {
        let path = self.dir.join("pipelines/emu-repair/pipeline.yaml");
        let text = fs::read_to_string(&path).expect("read pipeline");
        assert!(text.contains("streams:\n  - name: items\n"));
        fs::write(
            &path,
            text.replacen(
                "streams:\n  - name: items\n",
                "limits:\n  deadline_seconds: 20\nstreams:\n  - name: items\n",
                1,
            ),
        )
        .expect("write pipeline");
    }

    /// The paths of the objects the stream's committed view names.
    fn view_paths(&self) -> BTreeSet<String> {
        let pointer = self.pointer();
        pointer["streams"]
            .as_object()
            .expect("streams")
            .values()
            .flat_map(|view| view["objects"].as_array().expect("objects").iter())
            .map(|object| object["path"].as_str().expect("path").to_owned())
            .collect()
    }

    /// The objects the repair's superseded record names, or none when it is absent or empty.
    fn superseded_record(&self) -> Vec<String> {
        let objects = list_objects(self.kind, &self.endpoint, &self.bucket);
        let Some(name) = objects
            .iter()
            .find(|name| name.ends_with("repair-superseded.json"))
        else {
            return Vec::new();
        };
        let bytes = get_object(self.kind, &self.endpoint, &self.bucket, name);
        let record: Value = serde_json::from_slice(&bytes).expect("parse repair-superseded.json");
        record["objects"]
            .as_array()
            .expect("objects")
            .iter()
            .map(|object| object["path"].as_str().expect("path").to_owned())
            .collect()
    }

    /// The rows the plan counts for `day` from the data (`--count data`), over January.
    fn rows_of_day(&self, day: &str) -> u64 {
        let (code, plan, err) = self.exec_json(&[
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
            "--count",
            "data",
            "--json",
        ]);
        assert_eq!(
            code,
            Some(0),
            "{}: plan --count data: {err}",
            self.kind.label()
        );
        plan["days"]
            .as_array()
            .expect("days")
            .iter()
            .find(|entry| entry["day"] == day)
            .and_then(|entry| entry["rows"].as_u64())
            .unwrap_or_else(|| panic!("no rows for {day} in {plan}"))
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
        if let StoreKind::Local = self.kind {
            let _ = fs::remove_dir_all(&self.bucket);
        }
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
        "replace",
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
            "replace",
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
        "replace",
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
        "replace",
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
    let run_args = |dedup: Option<&'static str>| {
        let mut args = vec!["repair", "run", "--pipeline", PIPELINE, "--stream", "items"];
        args.extend_from_slice(&day);
        if let Some(dedup) = dedup {
            args.extend_from_slice(&["--dedup", dedup]);
        }
        args.push("--json");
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
    assert_eq!(plan["dedup"]["value"], "merge", "{plan}");
    assert_eq!(
        plan["dedup"]["basis"], "write_mode_append_deduped",
        "{plan}"
    );
    assert!(
        plan["run_arguments"].get("dedup").is_none(),
        "the arguments carry no --dedup: {plan}"
    );

    // A row filter does not apply to this write mode: refused, nothing written.
    let objects_before = list_objects(kind, endpoint, &bucket);
    let (code, _, err) = ws.exec_json(&run_args(Some("skip_existing")));
    assert_eq!(code, Some(2), "{}: {err}", kind.label());
    assert!(err.contains("RNL-REPAIR-DEDUP-NOT-APPLICABLE"), "{err}");
    assert_eq!(
        list_objects(kind, endpoint, &bucket),
        objects_before,
        "a refusal wrote nothing"
    );

    // The run merges the day into the view: the changed row replaces its stored copy, so the view
    // holds the same 18 rows, and the live cursor stays.
    let (code, first, err) = ws.exec_json(&run_args(None));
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
    let (code, again, err) = ws.exec_json(&run_args(None));
    assert_eq!(code, Some(0), "{}: repeated repair: {err}", kind.label());
    assert_eq!(again["repair_status"], "complete", "{again}");
    assert_eq!(again["ran"], false, "{again}");
    assert_eq!(committed_records(&ws.pointer()), 18, "still 18 rows");
}

/// Arguments of a `--dedup replace` repair of `from..to` by one-day windows.
fn replace_args<'a>(from: &'a str, to: &'a str) -> Vec<&'a str> {
    vec![
        "repair",
        "run",
        "--pipeline",
        "pipelines/emu-repair/pipeline.yaml",
        "--stream",
        "items",
        "--from",
        from,
        "--to",
        to,
        "--step",
        "P1D",
        "--dedup",
        "replace",
        "--json",
    ]
}

/// A `--dedup replace` repair of four days of a stream a live run loaded: the day that changed at
/// the source holds one row (the old copy is gone, not beside the new one), the two quiet days keep
/// their period, no object the view dropped is left in the store, the record of superseded objects
/// is empty, the live cursor is the same, and a second repair of the range converges. When the
/// source then fails inside a later window, the committed windows stay and the failed one leaves
/// its period as it was.
fn run_replace_proof(kind: StoreKind, endpoint: &str, flat_parts: bool) {
    const PIPELINE: &str = "pipelines/emu-repair/pipeline.yaml";
    let api = MockApi::start();
    let bucket = create_store_namespace(kind, endpoint, "replace");
    let ws = Workspace::new(kind, endpoint, &bucket, &api);
    ws.write_pipeline("2026-01-01", "2026-02-20", None, &api.host);
    if flat_parts {
        ws.use_flat_parts();
    }
    let (code, live, err) = ws.exec_json(&["run", "--pipeline", PIPELINE, "--json"]);
    assert_eq!(code, Some(0), "{}: live run: {err}", kind.label());
    assert_eq!(live["status"], "succeeded", "{live}");
    let cursor = ws.pointer()["cursor_states"].clone();
    assert_eq!(committed_records(&ws.pointer()), 18, "live rows");
    assert_eq!(ws.rows_of_day("2026-01-10"), 1);
    assert_eq!(ws.rows_of_day("2026-01-12"), 1);
    let view_before = ws.view_paths();

    // The source changes the row of 2026-01-12 (id 6). Days 10 and 12 have a row, 11 and 13 none.
    *api.state.mutated_id.lock().unwrap() = Some(6);
    let (code, first, err) = ws.exec_json(&replace_args("2026-01-10", "2026-01-14"));
    assert_eq!(code, Some(0), "{}: replace repair: {err}", kind.label());
    assert_eq!(first["repair_status"], "complete", "{first}");
    assert_eq!(first["windows"]["committed_total"], 4, "{first}");
    assert_eq!(first["rows"]["written"], 2, "{first}");
    assert_eq!(
        committed_records(&ws.pointer()),
        18,
        "the period was replaced, not added to"
    );
    assert_eq!(ws.rows_of_day("2026-01-10"), 1, "no duplicate on 10");
    assert_eq!(ws.rows_of_day("2026-01-12"), 1, "no duplicate on 12");
    assert_eq!(
        ws.pointer()["cursor_states"],
        cursor,
        "live cursor unchanged"
    );
    // Nothing the view dropped is left behind, and nothing is pending.
    let view_after = ws.view_paths();
    let stored = list_objects(kind, endpoint, &bucket);
    for gone in view_before.difference(&view_after) {
        assert!(
            !stored.contains(gone),
            "{}: a superseded object was not deleted: {gone}",
            kind.label()
        );
    }
    assert!(ws.superseded_record().is_empty(), "no object is pending");
    ws.assert_no_unreferenced_staging();

    // Repeating the repair converges on the same rows.
    let id = first["repair_id"].as_str().expect("repair id").to_owned();
    let (code, _, err) = ws.exec_json(&[
        "repair",
        "abandon",
        "--pipeline",
        PIPELINE,
        id.as_str(),
        "--json",
    ]);
    assert_eq!(code, Some(0), "{}: abandon: {err}", kind.label());
    let (code, second, err) = ws.exec_json(&replace_args("2026-01-10", "2026-01-14"));
    assert_eq!(code, Some(0), "{}: second repair: {err}", kind.label());
    assert_eq!(second["ran"], true, "{second}");
    assert_eq!(committed_records(&ws.pointer()), 18, "still 18 rows");
    assert_eq!(ws.rows_of_day("2026-01-12"), 1, "still no duplicate");
    assert!(ws.superseded_record().is_empty(), "no object is pending");

    // The source fails inside the second window of a new repair: the first window stays committed,
    // and the failed one leaves its period as it was.
    *api.state.fail_on_start.lock().unwrap() = Some("2026-01-16".to_owned());
    let (code, failed, _) = ws.exec_json(&replace_args("2026-01-14", "2026-01-18"));
    assert_eq!(code, Some(3), "{}: the run failed: {failed}", kind.label());
    assert_eq!(
        committed_records(&ws.pointer()),
        18,
        "no row lost, none added"
    );
    assert_eq!(
        ws.view_rows_of_day("2026-01-14"),
        1,
        "the first window replaced day 14"
    );
    assert_eq!(
        ws.view_rows_of_day("2026-01-16"),
        1,
        "the failed window kept day 16"
    );
    *api.state.fail_on_start.lock().unwrap() = None;
    let (code, done, err) = ws.exec_json(&replace_args("2026-01-14", "2026-01-18"));
    assert_eq!(code, Some(0), "{}: resumed repair: {err}", kind.label());
    assert_eq!(done["repair_status"], "complete", "{done}");
    assert_eq!(committed_records(&ws.pointer()), 18, "still 18 rows");
    assert_eq!(ws.rows_of_day("2026-01-16"), 1, "day 16 replaced once");
    assert!(ws.superseded_record().is_empty(), "no object is pending");
    ws.assert_no_unreferenced_staging();
}

/// The one place that names the test-only hook which stops a repair after the commit that replaced
/// a period and before the objects it superseded are deleted, as a crash does. It is an environment
/// variable that only a build with `--features crash-points` reads.
#[cfg(feature = "crash-points")]
fn crash_before_delete() -> [(&'static str, &'static str); 1] {
    [("RUNNEL_TEST_ABORT_AT", "repair_before_delete")]
}

/// A process that dies after the commit that replaced a period and before the delete of what the
/// commit superseded leaves the objects in the record, out of the view; the next run deletes them
/// and the repair completes without a duplicate. `flat_parts` is the `gcs` layout of that name.
#[cfg(feature = "crash-points")]
fn run_replace_crash_proof(kind: StoreKind, endpoint: &str, flat_parts: bool) {
    const PIPELINE: &str = "pipelines/emu-repair/pipeline.yaml";
    let Proof { api, ws } = Proof::start(kind, endpoint, flat_parts, "replace-crash");
    let (code, live, err) = ws.exec_json(&["run", "--pipeline", PIPELINE, "--json"]);
    assert_eq!(code, Some(0), "{}: live run: {err}", kind.label());
    assert_eq!(live["status"], "succeeded", "{live}");
    // The repair runs under the shortest deadline, so the lease of the aborted run ends soon.
    ws.use_short_deadline();
    let cursor = ws.pointer()["cursor_states"].clone();
    let view_before = ws.view_paths();

    *api.state.mutated_id.lock().unwrap() = Some(5);
    let args = replace_args("2026-01-10", "2026-01-12");
    let (code, _, _) = ws.exec_env_json(&crash_before_delete(), &args);
    assert_ne!(code, Some(0), "{}: the process aborted", kind.label());

    // The commit landed: the view no longer holds the superseded objects, and the record names
    // them, and they are still in the store.
    let pending = ws.superseded_record();
    assert!(
        !pending.is_empty(),
        "{}: the record names the objects",
        kind.label()
    );
    let view_now = ws.view_paths();
    let stored = list_objects(kind, endpoint, &ws.bucket);
    for path in &pending {
        assert!(
            !view_now.contains(path),
            "a superseded object is in the view: {path}"
        );
        assert!(
            stored.contains(path),
            "the object is deleted only after the commit: {path}"
        );
    }
    assert!(
        view_before.difference(&view_now).count() > 0,
        "the commit replaced objects of the view"
    );
    assert_eq!(
        committed_records(&ws.pointer()),
        18,
        "the new view holds 18 rows"
    );
    assert_eq!(
        ws.pointer()["cursor_states"],
        cursor,
        "live cursor unchanged"
    );

    // The dead run holds the lease until it ends; the same command then settles the record.
    let started = Instant::now();
    let (done, settled_log) = loop {
        let (code, done, err) = ws.exec_json(&args);
        if code == Some(0) {
            break (done, err);
        }
        assert!(
            err.contains("pipeline_active") || done.to_string().contains("pipeline_active"),
            "{}: only the lease may refuse the run: {err} {done}",
            kind.label()
        );
        assert!(
            started.elapsed() < Duration::from_secs(180),
            "the lease did not end"
        );
        thread::sleep(Duration::from_secs(5));
    };
    assert_eq!(done["repair_status"], "complete", "{done}");
    assert!(
        settled_log.contains("runnel_repair_replace_settled"),
        "{}: the run that settled the record says so: {settled_log}",
        kind.label()
    );
    let stored = list_objects(kind, endpoint, &ws.bucket);
    for path in &pending {
        assert!(!stored.contains(path), "the next run deleted {path}");
    }
    assert!(ws.superseded_record().is_empty(), "nothing is pending");
    assert_eq!(committed_records(&ws.pointer()), 18, "still 18 rows");
    assert_eq!(ws.rows_of_day("2026-01-10"), 1, "no duplicate");
    ws.assert_no_unreferenced_staging();
}

#[cfg(feature = "gcs")]
#[test]
#[ignore = "needs the floci-gcp emulator (RUNNEL_TEST_FLOCI_GCP=1)"]
fn gcs_emulator_repair_replace_staging() {
    if let Some(endpoint) = gcs_endpoint() {
        run_replace_proof(StoreKind::Gcs, &endpoint, false);
    }
}

#[cfg(feature = "gcs")]
#[test]
#[ignore = "needs the floci-gcp emulator (RUNNEL_TEST_FLOCI_GCP=1)"]
fn gcs_emulator_repair_replace_flat_parts() {
    if let Some(endpoint) = gcs_endpoint() {
        run_replace_proof(StoreKind::Gcs, &endpoint, true);
    }
}

#[cfg(feature = "gcs")]
#[cfg(feature = "crash-points")]
#[test]
#[ignore = "needs the floci-gcp emulator (RUNNEL_TEST_FLOCI_GCP=1)"]
fn gcs_emulator_repair_replace_crash_before_delete() {
    if let Some(endpoint) = gcs_endpoint() {
        run_replace_crash_proof(StoreKind::Gcs, &endpoint, false);
    }
}

#[cfg(feature = "s3")]
#[test]
#[ignore = "needs the floci AWS S3 emulator (RUNNEL_TEST_FLOCI_AWS=1)"]
fn s3_emulator_repair_replace() {
    if let Some(endpoint) = s3_endpoint() {
        run_replace_proof(StoreKind::S3, &endpoint, false);
    }
}

#[cfg(feature = "s3")]
#[cfg(feature = "crash-points")]
#[test]
#[ignore = "needs the floci AWS S3 emulator (RUNNEL_TEST_FLOCI_AWS=1)"]
fn s3_emulator_repair_replace_crash_before_delete() {
    if let Some(endpoint) = s3_endpoint() {
        run_replace_crash_proof(StoreKind::S3, &endpoint, false);
    }
}

#[cfg(feature = "azure")]
#[test]
#[ignore = "needs the floci-az Azure Blob emulator (RUNNEL_TEST_FLOCI_AZ=http://127.0.0.1:4577)"]
fn azure_blob_emulator_repair_replace() {
    if let Some(endpoint) = azure_endpoint() {
        run_replace_proof(StoreKind::Azure, &endpoint, false);
    }
}

#[cfg(feature = "azure")]
#[cfg(feature = "crash-points")]
#[test]
#[ignore = "needs the floci-az Azure Blob emulator (RUNNEL_TEST_FLOCI_AZ=http://127.0.0.1:4577)"]
fn azure_blob_emulator_repair_replace_crash_before_delete() {
    if let Some(endpoint) = azure_endpoint() {
        run_replace_crash_proof(StoreKind::Azure, &endpoint, false);
    }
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

// ---- The proof matrix: one test for each destination and cell -----------------------------------

const PROOF_PIPELINE: &str = "pipelines/emu-repair/pipeline.yaml";

/// One committed row of the stream: id, cursor value (`updated_at`) and `val`.
type Row = (i64, String, String);

impl Workspace {
    /// The committed rows of the stream whose cursor is `day`, read from its view. Unlike
    /// `rows_of_day` it plans nothing, so it answers while a repair is open.
    fn view_rows_of_day(&self, day: &str) -> u64 {
        self.rows().iter().filter(|row| row.1 == day).count() as u64
    }

    /// Every committed row of the stream, decoded from the Parquet objects of its view, sorted.
    fn rows(&self) -> Vec<Row> {
        let pointer = self.pointer();
        let mut rows = Vec::new();
        for view in pointer["streams"].as_object().expect("streams").values() {
            for object in view["objects"].as_array().expect("objects") {
                let path = object["path"].as_str().expect("object path");
                let bytes = get_object(self.kind, &self.endpoint, &self.bucket, path);
                let decoded = runnel_formats::decode_parquet_records(&bytes, 64 << 20, 1_000_000)
                    .unwrap_or_else(|error| panic!("{path}: unreadable Parquet: {error:?}"));
                for row in decoded {
                    rows.push((
                        row["id"].as_i64().expect("id"),
                        row["updated_at"].as_str().expect("updated_at").to_owned(),
                        row["val"].as_str().expect("val").to_owned(),
                    ));
                }
            }
        }
        rows.sort();
        rows
    }
}

/// The arguments of `repair <verb>` for stream `items`: `dedup` is left out for `None`.
fn repair_args<'a>(
    verb: &'a str,
    from: &'a str,
    to: &'a str,
    step: &'a str,
    dedup: Option<&'a str>,
) -> Vec<&'a str> {
    let mut args = vec![
        "repair",
        verb,
        "--pipeline",
        PROOF_PIPELINE,
        "--stream",
        "items",
        "--from",
        from,
        "--to",
        to,
        "--step",
        step,
    ];
    if let Some(dedup) = dedup {
        args.extend_from_slice(&["--dedup", dedup]);
    }
    args.push("--json");
    args
}

fn in_period(row: &Row, from: &str, to: &str) -> bool {
    row.1.as_str() >= from && row.1.as_str() < to
}

fn inside(rows: &[Row], from: &str, to: &str) -> Vec<Row> {
    rows.iter()
        .filter(|row| in_period(row, from, to))
        .cloned()
        .collect()
}

fn outside(rows: &[Row], from: &str, to: &str) -> Vec<Row> {
    rows.iter()
        .filter(|row| !in_period(row, from, to))
        .cloned()
        .collect()
}

fn row(id: i64, day: &str, val: &str) -> Row {
    (id, day.to_owned(), val.to_owned())
}

/// A repair run again until the lease a killed process left behind has run out: a run is refused
/// as `pipeline_active` (exit 75) until then, which is the fence working as designed.
fn run_after_a_kill(ws: &Workspace, label: &str, args: &[&str]) -> Value {
    let started = Instant::now();
    loop {
        let (code, out, err) = ws.exec_json(args);
        if code == Some(0) {
            return out;
        }
        assert!(
            code == Some(75)
                && (out["error_code"] == "pipeline_active" || err.contains("pipeline_active")),
            "{label}: the run after the kill failed for another reason: {code:?} {out} {err}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(240),
            "{label}: the killed repair's lease did not run out: {out} {err}"
        );
        thread::sleep(Duration::from_secs(5));
    }
}

/// A source, a store namespace and a pipeline for one proof.
struct Proof {
    api: MockApi,
    ws: Workspace,
}

impl Proof {
    fn start(kind: StoreKind, endpoint: &str, flat_parts: bool, what: &str) -> Self {
        let api = MockApi::start();
        let bucket = create_store_namespace(kind, endpoint, what);
        let ws = Workspace::with_layout(kind, endpoint, &bucket, &api, flat_parts);
        // The live run reads January and February.
        ws.write_pipeline("2026-01-01", "2026-02-20", None, &api.host);
        Self { api, ws }
    }

    fn label(&self) -> &'static str {
        self.ws.kind.label()
    }

    /// The live run over January and February: 18 rows, the live cursor at the last February day.
    fn live(&self) {
        let (code, live, err) = self
            .ws
            .exec_json(&["run", "--pipeline", PROOF_PIPELINE, "--json"]);
        assert_eq!(code, Some(0), "{}: live run: {err}", self.label());
        assert_eq!(live["status"], "succeeded", "{}: {live}", self.label());
    }

    fn cursor(&self) -> Value {
        self.ws.pointer()["cursor_states"].clone()
    }

    fn run(&self, from: &str, to: &str, step: &str, dedup: Option<&str>) -> Value {
        let (code, out, err) = self
            .ws
            .exec_json(&repair_args("run", from, to, step, dedup));
        assert_eq!(code, Some(0), "{}: repair run: {out} {err}", self.label());
        out
    }

    /// The pipeline file with `write_mode: append_deduped`.
    fn make_append_deduped(&self) {
        let path = self.ws.dir.join(PROOF_PIPELINE);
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
    }
}

/// Cell 1. A period with a repeated row and a row the source no longer returns ends with exactly
/// the rows the source returns for the period; the rows outside the period are untouched.
fn proof_replace(kind: StoreKind, endpoint: &str, flat_parts: bool) {
    let p = Proof::start(kind, endpoint, flat_parts, "proof-replace");
    let label = p.label();
    // The source serves id 6 twice: the live run appends both copies.
    p.api.state.doubled.lock().unwrap().insert(6);
    p.live();
    let seeded = p.ws.rows();
    assert_eq!(seeded.len(), 19, "{label}: 18 rows and the repeated one");
    let cursor = p.cursor();

    // The source now returns id 6 once, no longer returns id 7 and has changed id 8.
    p.api.state.doubled.lock().unwrap().clear();
    p.api.state.dropped.lock().unwrap().insert(7);
    p.api
        .state
        .values
        .lock()
        .unwrap()
        .insert(8, "v2".to_owned());
    let (from, to) = ("2026-01-09", "2026-01-17");
    let first = p.run(from, to, "P8D", Some("replace"));
    assert_eq!(first["repair_status"], "complete", "{label}: {first}");
    assert_eq!(first["windows"]["committed_total"], 1, "{label}: {first}");
    assert_eq!(first["rows"]["written"], 3, "{label}: {first}");

    let rows = p.ws.rows();
    assert_eq!(
        inside(&rows, from, to),
        vec![
            row(5, "2026-01-10", "v1"),
            row(6, "2026-01-12", "v1"),
            row(8, "2026-01-16", "v2"),
        ],
        "{label}: the period holds the source's rows, once each"
    );
    assert_eq!(
        outside(&rows, from, to),
        outside(&seeded, from, to),
        "{label}: the rows outside the period are untouched"
    );
    assert_eq!(p.cursor(), cursor, "{label}: the live cursor is unchanged");
    p.ws.assert_no_unreferenced_staging();

    // The same repair again runs nothing and changes nothing.
    let again = p.run(from, to, "P8D", Some("replace"));
    assert_eq!(again["repair_status"], "complete", "{label}: {again}");
    assert_eq!(again["ran"], false, "{label}: {again}");
    assert_eq!(p.ws.rows(), rows, "{label}: a repeated repair converges");
}

/// Cell 2. `skip_existing` writes the row the destination lacks and skips the others;
/// `when_changed` writes the row whose content changed and skips the rest.
fn proof_deduplicate(kind: StoreKind, endpoint: &str) {
    let p = Proof::start(kind, endpoint, false, "proof-dedup");
    let label = p.label();
    // The live run misses id 4: the source did not have it yet.
    p.api.state.dropped.lock().unwrap().insert(4);
    p.live();
    assert_eq!(p.ws.rows().len(), 17, "{label}: the live rows");
    let cursor = p.cursor();
    p.api.state.dropped.lock().unwrap().clear();

    let (from, to) = ("2026-01-01", "2026-02-01");
    let skipped = p.run(from, to, "P10D", Some("skip_existing"));
    assert_eq!(skipped["repair_status"], "complete", "{label}: {skipped}");
    assert_eq!(skipped["rows"]["written"], 1, "{label}: {skipped}");
    assert_eq!(
        skipped["rows"]["skipped_existing"], 11,
        "{label}: {skipped}"
    );
    let after_skip = p.ws.rows();
    assert_eq!(after_skip.len(), 18, "{label}: the missing row arrived");
    assert!(after_skip.contains(&row(4, "2026-01-08", "v1")), "{label}");

    // The range is repeated with the other filter: the first repair is abandoned.
    let id = skipped["repair_id"].as_str().expect("repair id");
    let (code, _, err) = p.ws.exec_json(&[
        "repair",
        "abandon",
        "--pipeline",
        PROOF_PIPELINE,
        id,
        "--json",
    ]);
    assert_eq!(code, Some(0), "{label}: abandon: {err}");
    p.api
        .state
        .values
        .lock()
        .unwrap()
        .insert(3, "v2".to_owned());
    let changed = p.run(from, to, "P10D", Some("when_changed"));
    assert_eq!(changed["repair_status"], "complete", "{label}: {changed}");
    assert_eq!(changed["rows"]["written"], 1, "{label}: {changed}");
    assert_eq!(
        changed["rows"]["skipped_unchanged"], 11,
        "{label}: {changed}"
    );
    let after_change = p.ws.rows();
    assert_eq!(after_change.len(), 19, "{label}: the changed row was added");
    let versions: Vec<&str> = after_change
        .iter()
        .filter(|row| row.0 == 3)
        .map(|row| row.2.as_str())
        .collect();
    assert_eq!(versions, ["v1", "v2"], "{label}: both versions of id 3");
    assert_eq!(p.cursor(), cursor, "{label}: the live cursor is unchanged");
}

/// Cell 3. An `append_deduped` stream keeps one row per key: the newest cursor wins, and a tie
/// goes to the later extraction. The repair takes no `--dedup`.
fn proof_append_deduped(kind: StoreKind, endpoint: &str) {
    let p = Proof::start(kind, endpoint, false, "proof-merge");
    let label = p.label();
    p.make_append_deduped();
    p.live();
    let seeded = p.ws.rows();
    assert_eq!(seeded.len(), 18, "{label}: one row per key");
    let cursor = p.cursor();

    // id 4 comes back with the same cursor and a new value (a tie: the later extraction wins), id 6
    // with a newer cursor (it wins), id 8 with an older cursor and a new value (the stored row wins).
    p.api
        .state
        .values
        .lock()
        .unwrap()
        .insert(4, "v2".to_owned());
    p.api
        .state
        .moved
        .lock()
        .unwrap()
        .insert(6, "2026-01-13".to_owned());
    p.api
        .state
        .moved
        .lock()
        .unwrap()
        .insert(8, "2026-01-15".to_owned());
    p.api
        .state
        .values
        .lock()
        .unwrap()
        .insert(8, "v2".to_owned());

    // The plan takes no row filter and says the write mode sets the basis.
    let (code, plan, err) = p.ws.exec_json(&repair_args(
        "plan",
        "2026-01-05",
        "2026-01-17",
        "P6D",
        None,
    ));
    assert_eq!(code, Some(0), "{label}: plan: {err}");
    assert_eq!(plan["windows"], 2, "{label}: {plan}");
    assert_eq!(
        plan["dedup"]["basis"], "write_mode_append_deduped",
        "{label}: {plan}"
    );

    // Any `--dedup` is refused, and nothing is written.
    let objects_before = list_objects(kind, endpoint, &p.ws.bucket);
    let (code, _, err) = p.ws.exec_json(&repair_args(
        "run",
        "2026-01-05",
        "2026-01-17",
        "P6D",
        Some("replace"),
    ));
    assert_eq!(code, Some(2), "{label}: {err}");
    assert!(err.contains("RNL-REPAIR-DEDUP-NOT-APPLICABLE"), "{err}");
    assert_eq!(
        list_objects(kind, endpoint, &p.ws.bucket),
        objects_before,
        "{label}: a refusal wrote nothing"
    );

    let first = p.run("2026-01-05", "2026-01-17", "P6D", None);
    assert_eq!(first["repair_status"], "complete", "{label}: {first}");
    assert_eq!(first["windows"]["committed_total"], 2, "{label}: {first}");
    let rows = p.ws.rows();
    let expected: Vec<Row> = {
        let mut expected: Vec<Row> = seeded
            .iter()
            .map(|(id, day, val)| match id {
                4 => row(4, day, "v2"),
                6 => row(6, "2026-01-13", val),
                _ => row(*id, day, val),
            })
            .collect();
        expected.sort();
        expected
    };
    assert_eq!(rows, expected, "{label}: one row per key, the newest wins");
    assert_eq!(p.cursor(), cursor, "{label}: the live cursor is unchanged");
}

/// Cell 4. A repair killed after its first committed window is run again: it goes on at the next
/// window and never reads the committed one again.
fn proof_resume(kind: StoreKind, endpoint: &str) {
    let p = Proof::start(kind, endpoint, false, "proof-resume");
    let label = p.label();
    p.live();
    let seeded = p.ws.rows();
    let cursor = p.cursor();
    // The live run asked for the window that starts on 2026-01-01 too.
    let live_requests = p.api.requests_starting("2026-01-01");
    p.api
        .state
        .values
        .lock()
        .unwrap()
        .insert(4, "v2".to_owned());

    // Two windows, [01-01, 01-06) and [01-06, 01-11): the second waits at the source and is killed.
    let args = repair_args("run", "2026-01-01", "2026-01-11", "P5D", Some("replace"));
    let gate = Gate::new();
    *p.api.state.pause_on_start.lock().unwrap() =
        Some(("2026-01-06".to_owned(), Arc::clone(&gate)));
    let mut child =
        p.ws.command()
            .args(&args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn repair");
    let reached = gate.wait_entered(|| child.try_wait().expect("poll repair").is_some());
    assert!(reached, "{label}: the repair reached the second window");
    child.kill().expect("kill the repair");
    let _ = child.wait();
    gate.release();
    assert_eq!(
        p.ws.rows(),
        seeded,
        "{label}: the killed window changed nothing"
    );
    assert_eq!(
        p.api.requests_starting("2026-01-01"),
        live_requests + 1,
        "{label}"
    );
    assert_eq!(p.api.requests_starting("2026-01-06"), 1, "{label}");

    // The next run continues at the second window: one window this run, two in all.
    let resumed = run_after_a_kill(&p.ws, label, &args);
    assert_eq!(resumed["repair_id"], "r1", "{label}: {resumed}");
    assert_eq!(resumed["repair_status"], "complete", "{label}: {resumed}");
    assert_eq!(
        resumed["windows"]["committed_this_run"], 1,
        "{label}: {resumed}"
    );
    assert_eq!(
        resumed["windows"]["committed_total"], 2,
        "{label}: {resumed}"
    );
    assert_eq!(
        p.api.requests_starting("2026-01-01"),
        live_requests + 1,
        "{label}: the committed window was never read again"
    );
    assert_eq!(p.api.requests_starting("2026-01-06"), 2, "{label}");
    let mut expected = seeded.clone();
    for entry in &mut expected {
        if entry.0 == 4 {
            entry.2 = "v2".to_owned();
        }
    }
    assert_eq!(p.ws.rows(), expected, "{label}: the period is the source's");
    assert_eq!(p.cursor(), cursor, "{label}: the live cursor is unchanged");
    p.ws.assert_no_unreferenced_staging();
}

/// Cell 5. A source that fails at a window leaves the destination as it was, the period not
/// emptied, and the committed window stays; and while a window is read at the source nothing of
/// the period has been removed yet.
fn proof_source_failure(kind: StoreKind, endpoint: &str, flat_parts: bool) {
    let p = Proof::start(kind, endpoint, flat_parts, "proof-failure");
    let label = p.label();
    p.live();
    let seeded = p.ws.rows();
    let cursor = p.cursor();
    let live_requests = p.api.requests_starting("2026-01-01");
    // A failing source ends the run in seconds, not after the retries.
    p.ws.deadline_seconds.set(Some(30));
    p.ws.write_pipeline("2026-01-01", "2026-02-20", None, &p.api.host);

    // The second window's request fails: the first window (id 1 changes) is committed, the second
    // (id 4 changes) is not touched and the period is not emptied.
    p.api
        .state
        .values
        .lock()
        .unwrap()
        .insert(1, "v9".to_owned());
    p.api
        .state
        .values
        .lock()
        .unwrap()
        .insert(4, "v9".to_owned());
    *p.api.state.fail_from.lock().unwrap() = Some("2026-01-06".to_owned());
    let args = repair_args("run", "2026-01-01", "2026-01-11", "P5D", Some("replace"));
    let (code, failed, _) = p.ws.exec_json(&args);
    assert_ne!(code, Some(0), "{label}: the second window fails: {failed}");
    let partial = p.ws.rows();
    assert_eq!(partial.len(), seeded.len(), "{label}: no row was lost");
    assert_eq!(
        inside(&partial, "2026-01-06", "2026-01-11"),
        inside(&seeded, "2026-01-06", "2026-01-11"),
        "{label}: the failed window changed nothing"
    );
    assert_eq!(
        inside(&partial, "2026-01-01", "2026-01-06"),
        vec![row(1, "2026-01-02", "v9"), row(2, "2026-01-04", "v1")],
        "{label}: the first window stayed"
    );
    assert_eq!(p.cursor(), cursor, "{label}: the live cursor is unchanged");

    // The source is back: the run goes on at the second window.
    *p.api.state.fail_from.lock().unwrap() = None;
    let resumed = p.run("2026-01-01", "2026-01-11", "P5D", Some("replace"));
    assert_eq!(resumed["repair_status"], "complete", "{label}: {resumed}");
    assert_eq!(
        resumed["windows"]["committed_this_run"], 1,
        "{label}: {resumed}"
    );
    assert_eq!(
        p.api.requests_starting("2026-01-01"),
        live_requests + 1,
        "{label}: the committed window was never read again"
    );
    let finished = p.ws.rows();
    assert!(finished.contains(&row(4, "2026-01-08", "v9")), "{label}");
    assert_eq!(finished.len(), seeded.len(), "{label}");

    // While the second window of a later repair waits at the source, the first has replaced its rows
    // and the second's rows are all still there: new rows are written before old ones go.
    p.api
        .state
        .values
        .lock()
        .unwrap()
        .insert(7, "v8".to_owned());
    p.api
        .state
        .values
        .lock()
        .unwrap()
        .insert(9, "v8".to_owned());
    let args = repair_args("run", "2026-01-11", "2026-01-21", "P5D", Some("replace"));
    let gate = Gate::new();
    *p.api.state.pause_on_start.lock().unwrap() =
        Some(("2026-01-16".to_owned(), Arc::clone(&gate)));
    let child =
        p.ws.command()
            .args(&args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn repair");
    let mut child = child;
    let reached = gate.wait_entered(|| child.try_wait().expect("poll repair").is_some());
    assert!(reached, "{label}: the repair reached the second window");
    let held = p.ws.rows();
    assert_eq!(held.len(), seeded.len(), "{label}: no row is missing");
    assert!(
        held.contains(&row(7, "2026-01-14", "v8")),
        "{label}: the first window is committed"
    );
    assert!(
        held.contains(&row(9, "2026-01-18", "v1")),
        "{label}: the second window's rows are still there"
    );
    gate.release();
    let out = finish(child, "the held repair", CHILD_TIMEOUT);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{label}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(p.ws.rows().contains(&row(9, "2026-01-18", "v8")), "{label}");
    p.ws.assert_no_unreferenced_staging();
}

/// Cell 6. `plan` writes nothing and asks the source for nothing, `list` shows the open repair,
/// `abandon` ends it and removes no committed row, and the live cursor never moves.
fn proof_plan_list_abandon(kind: StoreKind, endpoint: &str) {
    let p = Proof::start(kind, endpoint, false, "proof-plan");
    let label = p.label();
    p.live();
    let seeded = p.ws.rows();
    let cursor = p.cursor();
    let objects = list_objects(kind, endpoint, &p.ws.bucket);
    let requests = p.api.request_count();

    for count in ["metadata", "data"] {
        let mut args = repair_args("plan", "2026-01-01", "2026-02-01", "P10D", Some("replace"));
        args.insert(args.len() - 1, "--count");
        args.insert(args.len() - 1, count);
        let (code, plan, err) = p.ws.exec_json(&args);
        assert_eq!(code, Some(0), "{label}: plan {count}: {err}");
        assert_eq!(plan["count"]["basis"], count, "{label}: {plan}");
        assert_eq!(plan["dedup"]["value"], "replace", "{label}: {plan}");
        assert_eq!(plan["windows"], 4, "{label}: {plan}");
        if count == "data" {
            assert_eq!(plan["totals"]["rows"], 12, "{label}: the January rows");
        }
    }
    assert_eq!(
        p.api.request_count(),
        requests,
        "{label}: a plan asks for nothing"
    );
    assert_eq!(
        list_objects(kind, endpoint, &p.ws.bucket),
        objects,
        "{label}: a plan writes nothing"
    );

    // One window per run: the repair stays open.
    p.ws.write_pipeline("2026-01-01", "2026-02-20", Some(1), &p.api.host);
    let open = p.run("2026-01-01", "2026-02-01", "P10D", Some("replace"));
    assert_eq!(open["repair_status"], "open", "{label}: {open}");
    assert_eq!(open["stopped_by"], "window_limit", "{label}: {open}");
    let id = open["repair_id"].as_str().expect("repair id").to_owned();
    let (code, list, err) =
        p.ws.exec_json(&["repair", "list", "--pipeline", PROOF_PIPELINE, "--json"]);
    assert_eq!(code, Some(0), "{label}: list: {err}");
    let listed = list["repairs"].as_array().expect("repairs");
    assert_eq!(listed.len(), 1, "{label}: {list}");
    assert_eq!(listed[0]["id"], id.as_str(), "{label}: {list}");
    assert_eq!(listed[0]["status"], "open", "{label}: {list}");

    let (code, abandoned, err) = p.ws.exec_json(&[
        "repair",
        "abandon",
        "--pipeline",
        PROOF_PIPELINE,
        id.as_str(),
        "--json",
    ]);
    assert_eq!(code, Some(0), "{label}: abandon: {err}");
    assert_eq!(abandoned["previous_status"], "open", "{label}: {abandoned}");
    let (_, list, _) =
        p.ws.exec_json(&["repair", "list", "--pipeline", PROOF_PIPELINE, "--json"]);
    assert!(
        list["repairs"]
            .as_array()
            .is_none_or(|items| items.iter().all(|item| item["status"] != "open")),
        "{label}: nothing stays open: {list}"
    );
    assert_eq!(
        p.ws.rows(),
        seeded,
        "{label}: abandon removed no committed row"
    );
    assert_eq!(p.cursor(), cursor, "{label}: the live cursor is unchanged");
    p.ws.assert_no_unreferenced_staging();
}

/// Cell 8. A stream with two partitions is replaced as one period: when the source fails for one
/// partition the window commits nothing and the rows of both stay as they were; when it answers,
/// the rows of both partitions are replaced together in one window, a repeated row goes, a dropped
/// row goes, and no partition's cursor moves.
fn proof_partitioned_replace(kind: StoreKind, endpoint: &str, flat_parts: bool) {
    let p = Proof::start(kind, endpoint, flat_parts, "proof-partitioned");
    let label = p.label();
    p.ws.use_partitions();
    p.api.state.partitioned.store(true, Ordering::Relaxed);
    // Id 6 (partition `a`) is served twice: the live run appends both copies.
    p.api.state.doubled.lock().unwrap().insert(6);
    p.live();
    let seeded = p.ws.rows();
    assert_eq!(seeded.len(), 19, "{label}: 18 rows and the repeated one");
    let cursor = p.cursor();
    assert!(!cursor.is_null(), "{label}: the live run left cursors");

    // The source now returns id 6 once, no longer returns id 7 (partition `b`) and has changed id 8
    // (partition `a`). Partition `b` is down: the window commits nothing, and both partitions keep
    // their rows of the period.
    p.api.state.doubled.lock().unwrap().clear();
    p.api.state.dropped.lock().unwrap().insert(7);
    p.api
        .state
        .values
        .lock()
        .unwrap()
        .insert(8, "v2".to_owned());
    p.ws.deadline_seconds.set(Some(30));
    p.ws.write_pipeline("2026-01-01", "2026-02-20", None, &p.api.host);
    *p.api.state.fail_region.lock().unwrap() = Some("b".to_owned());
    let (from, to) = ("2026-01-09", "2026-01-17");
    let args = repair_args("run", from, to, "P8D", Some("replace"));
    let (code, failed, _) = p.ws.exec_json(&args);
    assert_ne!(code, Some(0), "{label}: a partition failed: {failed}");
    assert_eq!(
        p.ws.rows(),
        seeded,
        "{label}: a window with one partition down changes no row of either"
    );
    assert_eq!(
        p.cursor(),
        cursor,
        "{label}: the live cursors are unchanged"
    );

    // Partition `b` is back: one window replaces the period of both partitions.
    *p.api.state.fail_region.lock().unwrap() = None;
    let done = p.run(from, to, "P8D", Some("replace"));
    assert_eq!(done["repair_status"], "complete", "{label}: {done}");
    assert_eq!(done["windows"]["committed_total"], 1, "{label}: {done}");
    assert_eq!(done["rows"]["written"], 3, "{label}: {done}");
    let rows = p.ws.rows();
    assert_eq!(
        inside(&rows, from, to),
        vec![
            row(5, "2026-01-10", "v1"),
            row(6, "2026-01-12", "v1"),
            row(8, "2026-01-16", "v2"),
        ],
        "{label}: the period holds the rows of both partitions, once each"
    );
    assert_eq!(
        outside(&rows, from, to),
        outside(&seeded, from, to),
        "{label}: the rows outside the period are untouched"
    );
    assert_eq!(
        p.cursor(),
        cursor,
        "{label}: the live cursors are unchanged"
    );
    assert!(
        p.ws.superseded_record().is_empty(),
        "{label}: no object is pending"
    );
    p.ws.assert_no_unreferenced_staging();
}

/// Cell 7. A repair exports its spans, counters and events: the window span and the replace span
/// of the period, the counters of windows, rows, rows removed and objects deleted, and, for a
/// window whose source answered with no row, the kept counter and event (the period stays). The
/// settled event of the delete after the commit is in the process log.
#[cfg(feature = "otel-otlp")]
fn proof_telemetry(kind: StoreKind, endpoint: &str) {
    let p = Proof::start(kind, endpoint, false, "proof-telemetry");
    let label = p.label();
    p.live();
    let receiver = otlp::Receiver::start();
    let mut command = p.ws.command();
    command
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", receiver.endpoint())
        .args(repair_args(
            "run",
            "2026-01-09",
            "2026-01-17",
            "P8D",
            Some("replace"),
        ));
    let output = otlp::run(&mut command, b"");
    let log = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(output.status.success(), "{label}: {log}");
    let spans = receiver.span_names("runnel");
    for name in ["runnel.repair.window", "runnel.repair.replace"] {
        assert!(
            spans.iter().any(|seen| seen == name),
            "{label}: {name} in {spans:?}"
        );
    }
    let metrics = receiver.metric_names("runnel");
    for name in [
        "runnel.repair.windows",
        "runnel.repair.rows",
        "runnel.repair.rows_removed",
        "runnel.repair.objects_deleted",
    ] {
        assert!(
            metrics.iter().any(|seen| seen == name),
            "{label}: {name} in {metrics:?}"
        );
        assert!(
            receiver.metric_total("runnel", name, None) >= 1,
            "{label}: {name} counted nothing"
        );
    }
    // The delete after the commit is announced in the log, as an event or an OTLP log record.
    assert!(
        log.contains("runnel_repair_replace_settled")
            || receiver
                .log_text()
                .contains("runnel_repair_replace_settled"),
        "{label}: no settled event: {log}"
    );

    // A window whose source answers with no row keeps its period: the kept counter and event.
    p.api.state.dropped.lock().unwrap().insert(5);
    let mut command = p.ws.command();
    command
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", receiver.endpoint())
        .args(repair_args(
            "run",
            "2026-01-10",
            "2026-01-11",
            "P1D",
            Some("replace"),
        ));
    let output = otlp::run(&mut command, b"");
    let log = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(output.status.success(), "{label}: {log}");
    assert!(
        receiver.metric_total("runnel", "runnel.repair.replace.kept", None) >= 1,
        "{label}: the kept counter counted nothing"
    );
    assert!(
        log.contains("runnel_repair_replace_kept")
            || receiver.log_text().contains("runnel_repair_replace_kept"),
        "{label}: no kept event: {log}"
    );
    assert!(
        p.ws.rows().contains(&row(5, "2026-01-10", "v1")),
        "{label}: a source that returned nothing did not empty the period"
    );
}

/// The eight cells of one destination as tests. `$endpoint` is an `Option<String>`: `None` when the
/// emulator is not configured, which the test reports as skipped and the Gate counts as a failure.
macro_rules! proof_cells {
    ($(#[$meta:meta])* store: $kind:expr, $endpoint:expr) => {
        $(#[$meta])*
        #[test]
        fn cell_1_replace_leaves_exactly_the_sources_rows_of_the_period() {
            match $endpoint {
                Some(endpoint) => proof_replace($kind, &endpoint, false),
                None => eprintln!("cell 1: skipped, the store is not configured"),
            }
        }

        $(#[$meta])*
        #[test]
        fn cell_2_skip_existing_and_when_changed_count_written_and_skipped_rows() {
            match $endpoint {
                Some(endpoint) => proof_deduplicate($kind, &endpoint),
                None => eprintln!("cell 2: skipped, the store is not configured"),
            }
        }

        $(#[$meta])*
        #[test]
        fn cell_3_append_deduped_keeps_one_row_per_key_and_takes_no_dedup() {
            match $endpoint {
                Some(endpoint) => proof_append_deduped($kind, &endpoint),
                None => eprintln!("cell 3: skipped, the store is not configured"),
            }
        }

        $(#[$meta])*
        #[test]
        fn cell_4_a_run_after_a_kill_goes_on_at_the_next_window() {
            match $endpoint {
                Some(endpoint) => proof_resume($kind, &endpoint),
                None => eprintln!("cell 4: skipped, the store is not configured"),
            }
        }

        $(#[$meta])*
        #[test]
        fn cell_5_a_source_failure_leaves_the_destination_as_it_was() {
            match $endpoint {
                Some(endpoint) => proof_source_failure($kind, &endpoint, false),
                None => eprintln!("cell 5: skipped, the store is not configured"),
            }
        }

        $(#[$meta])*
        #[test]
        fn cell_6_plan_list_abandon_and_the_live_cursor() {
            match $endpoint {
                Some(endpoint) => proof_plan_list_abandon($kind, &endpoint),
                None => eprintln!("cell 6: skipped, the store is not configured"),
            }
        }

        $(#[$meta])*
        #[test]
        fn cell_8_a_partitioned_stream_is_replaced_as_one_period() {
            match $endpoint {
                Some(endpoint) => proof_partitioned_replace($kind, &endpoint, false),
                None => eprintln!("cell 8: skipped, the store is not configured"),
            }
        }

        $(#[$meta])*
        #[cfg(feature = "otel-otlp")]
        #[test]
        fn cell_7_the_repair_exports_its_spans_and_counters() {
            match $endpoint {
                Some(endpoint) => proof_telemetry($kind, &endpoint),
                None => eprintln!("cell 7: skipped, the store is not configured"),
            }
        }
    };
}

/// `local`: a directory, no emulator. The cells are ignored in the `gate` job and run in the
/// `repair-emulators` job (`--include-ignored`).
mod local_repair_proof {
    use super::*;

    // The repair-emulators job runs these with --include-ignored; the feature groups that link
    // DuckDB dynamically cannot start the child binary without the shared library.
    proof_cells!(
        #[ignore = "runs in the repair-emulators job"]
        store: StoreKind::Local,
        Some(String::new())
    );

    /// A crash between the commit and the delete: the same proof the three emulators have
    /// (`*_emulator_repair_replace_crash_before_delete`), on a directory.
    #[cfg(feature = "crash-points")]
    #[test]
    #[ignore = "runs in the repair-emulators job"]
    fn cell_9_a_crash_between_the_commit_and_the_delete_is_settled_by_the_next_run() {
        run_replace_crash_proof(StoreKind::Local, "", false);
    }
}

/// The endpoint of an emulator, or `None` after a line the Gate counts as a skip (a job that skips
/// a proof fails).
fn emulator_endpoint(
    variable: &str,
    wanted: &str,
    default: &str,
    override_variable: &str,
) -> Option<String> {
    let set = std::env::var(variable).ok();
    if set.as_deref() != Some(wanted) {
        eprintln!("{variable}: skipped, it is not {wanted}");
        return None;
    }
    Some(std::env::var(override_variable).unwrap_or_else(|_| default.to_owned()))
}

#[cfg(feature = "gcs")]
fn gcs_endpoint() -> Option<String> {
    emulator_endpoint(
        "RUNNEL_TEST_FLOCI_GCP",
        "1",
        "http://127.0.0.1:4588",
        "RUNNEL_FLOCI_GCP_ENDPOINT",
    )
}

#[cfg(feature = "s3")]
fn s3_endpoint() -> Option<String> {
    emulator_endpoint(
        "RUNNEL_TEST_FLOCI_AWS",
        "1",
        "http://127.0.0.1:4566",
        "FLOCI_AWS_ENDPOINT",
    )
}

#[cfg(feature = "azure")]
fn azure_endpoint() -> Option<String> {
    let endpoint = std::env::var("RUNNEL_TEST_FLOCI_AZ").ok();
    if endpoint.is_none() {
        eprintln!("RUNNEL_TEST_FLOCI_AZ: skipped, it is unset");
    }
    endpoint
}

#[cfg(feature = "gcs")]
mod gcs_emulator_repair_proof {
    use super::*;

    proof_cells!(
        #[ignore = "needs the floci-gcp emulator (RUNNEL_TEST_FLOCI_GCP=1)"]
        store: StoreKind::Gcs,
        gcs_endpoint()
    );
}

#[cfg(feature = "s3")]
mod s3_emulator_repair_proof {
    use super::*;

    proof_cells!(
        #[ignore = "needs the floci AWS S3 emulator (RUNNEL_TEST_FLOCI_AWS=1)"]
        store: StoreKind::S3,
        s3_endpoint()
    );
}

#[cfg(feature = "azure")]
mod azure_blob_emulator_repair_proof {
    use super::*;

    proof_cells!(
        #[ignore = "needs the floci-az Azure Blob emulator (RUNNEL_TEST_FLOCI_AZ=http://127.0.0.1:4577)"]
        store: StoreKind::Azure,
        azure_endpoint()
    );
}

/// `gcs` with `layout: flat_parts`: the replace and the failure cells, and the raw parts.
#[cfg(feature = "gcs")]
mod gcs_emulator_repair_flat_parts_proof {
    use super::*;

    #[test]
    #[ignore = "needs the floci-gcp emulator (RUNNEL_TEST_FLOCI_GCP=1)"]
    fn cell_1_replace_leaves_exactly_the_sources_rows_of_the_period() {
        match gcs_endpoint() {
            Some(endpoint) => proof_replace(StoreKind::Gcs, &endpoint, true),
            None => eprintln!("cell 1: skipped, the store is not configured"),
        }
    }

    #[test]
    #[ignore = "needs the floci-gcp emulator (RUNNEL_TEST_FLOCI_GCP=1)"]
    fn cell_5_a_source_failure_leaves_the_destination_as_it_was() {
        match gcs_endpoint() {
            Some(endpoint) => proof_source_failure(StoreKind::Gcs, &endpoint, true),
            None => eprintln!("cell 5: skipped, the store is not configured"),
        }
    }

    #[test]
    #[ignore = "needs the floci-gcp emulator (RUNNEL_TEST_FLOCI_GCP=1)"]
    fn cell_8_a_partitioned_stream_is_replaced_as_one_period() {
        match gcs_endpoint() {
            Some(endpoint) => proof_partitioned_replace(StoreKind::Gcs, &endpoint, true),
            None => eprintln!("cell 8: skipped, the store is not configured"),
        }
    }

    /// A crash between the commit and the delete with `layout: flat_parts`: the staging layout has
    /// `gcs_emulator_repair_replace_crash_before_delete`.
    #[cfg(feature = "crash-points")]
    #[test]
    #[ignore = "needs the floci-gcp emulator (RUNNEL_TEST_FLOCI_GCP=1)"]
    fn cell_9_a_crash_between_the_commit_and_the_delete_is_settled_by_the_next_run() {
        match gcs_endpoint() {
            Some(endpoint) => run_replace_crash_proof(StoreKind::Gcs, &endpoint, true),
            None => eprintln!("cell 9: skipped, the store is not configured"),
        }
    }

    /// After a replace the raw part files hold the rows of the view, and no superseded part stays.
    #[test]
    #[ignore = "needs the floci-gcp emulator (RUNNEL_TEST_FLOCI_GCP=1)"]
    fn the_raw_parts_hold_the_rows_of_the_view_after_a_replace() {
        let Some(endpoint) = gcs_endpoint() else {
            eprintln!("raw parts: skipped, the store is not configured");
            return;
        };
        let p = Proof::start(StoreKind::Gcs, &endpoint, true, "proof-raw-parts");
        p.api.state.doubled.lock().unwrap().insert(6);
        p.live();
        p.api.state.doubled.lock().unwrap().clear();
        p.api.state.dropped.lock().unwrap().insert(7);
        let run = p.run("2026-01-09", "2026-01-17", "P8D", Some("replace"));
        assert_eq!(run["repair_status"], "complete", "{run}");
        let view = p.ws.rows();
        let mut raw: Vec<Row> = Vec::new();
        for name in list_objects(StoreKind::Gcs, &endpoint, &p.ws.bucket) {
            // The bucket has no prefix, so the raw folder is at its root.
            let in_raw = name.starts_with("raw/") || name.contains("/raw/");
            if !in_raw || !name.contains("part-") {
                continue;
            }
            let bytes = get_object(StoreKind::Gcs, &endpoint, &p.ws.bucket, &name);
            let decoded = runnel_formats::decode_parquet_records(&bytes, 64 << 20, 1_000_000)
                .unwrap_or_else(|error| panic!("{name}: unreadable Parquet: {error:?}"));
            for entry in decoded {
                raw.push(row(
                    entry["id"].as_i64().expect("id"),
                    entry["updated_at"].as_str().expect("updated_at"),
                    entry["val"].as_str().expect("val"),
                ));
            }
        }
        raw.sort();
        assert_eq!(raw, view, "the raw parts are the view's rows, once each");
    }
}
