#![cfg(all(unix, feature = "http", feature = "localfs"))]
//! A serve project that hosts a raw connection and its derived connection, chained with `after`, as
//! a user runs it: the real `runnel` and `runnel-transform` binaries, a fake API on loopback and local
//! destinations, no cloud. The derived connection has a `transform` block, so each of its runs is a
//! `runnel-transform run` child; it runs once after each raw run that committed new rows, never after an idle
//! or a reused one. A failing derived child leaves the raw connection healthy, and SIGTERM reaches
//! the child, which records its run cancelled. A fake `runnel-transform` shows the child's share of the
//! process memory.

#[path = "support/native.rs"]
mod native;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use runnel_core::commit::{CommitControlPort, ObjectRef, ViewCursor, read_view_increment};
use runnel_core::execution::DestinationFormat;
use runnel_local::LocalObjectStore;
use serde_json::{Value, json};

#[cfg(feature = "otel-otlp")]
#[allow(dead_code)]
#[path = "../../../dev/test-fixtures/src/otlp.rs"]
mod otlp;

static NEXT: AtomicUsize = AtomicUsize::new(0);
/// How long a test waits for the service, a run or an event.
const TIMEOUT: Duration = Duration::from_secs(60);
/// A daily schedule: the raw connection never ticks during a test, so only requests run it.
const DAILY: &str = "schedule: \"0 4 * * *\"";

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-serve-transform-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        // The workspace is the `connections` folder of a bundle, beside its `manifests`.
        let dir = dir.join("connections");
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, native::native_text(contents)).unwrap();
        path
    }

    fn raw(&self) -> PathBuf {
        self.0.join("raw-store")
    }

    fn derived(&self) -> PathBuf {
        self.0.join("derived-store")
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A fake API over rows the test changes. `GET /items?since=T` answers the rows whose cursor field
/// is strictly after T, so a run with nothing new reads nothing and is idle.
struct Api {
    port: u16,
    rows: Arc<Mutex<Vec<Value>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Api {
    fn start(cursor_field: &'static str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let rows = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let (rows, stop) = (rows.clone(), stop.clone());
            thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    let Ok((mut socket, _)) = listener.accept() else {
                        thread::sleep(Duration::from_millis(2));
                        continue;
                    };
                    socket.set_nonblocking(false).unwrap();
                    socket
                        .set_read_timeout(Some(Duration::from_secs(5)))
                        .unwrap();
                    let mut head = Vec::new();
                    let mut byte = [0];
                    while !head.ends_with(b"\r\n\r\n") && head.len() < 8192 {
                        if socket.read_exact(&mut byte).is_err() {
                            break;
                        }
                        head.push(byte[0]);
                    }
                    let head = String::from_utf8_lossy(&head).into_owned();
                    let target = head
                        .lines()
                        .next()
                        .and_then(|line| line.split(' ').nth(1))
                        .unwrap_or("")
                        .to_owned();
                    let since = target
                        .split_once("since=")
                        .map(|(_, rest)| rest.split('&').next().unwrap_or(""))
                        .map(|value| value.replace("%3A", ":").replace("%3a", ":"))
                        .unwrap_or_default();
                    let body: Vec<Value> = rows
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|row: &&Value| {
                            row[cursor_field].as_str().unwrap_or("") > since.as_str()
                        })
                        .cloned()
                        .collect();
                    let body = serde_json::to_vec(&body).unwrap();
                    let _ = socket.write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        )
                        .as_bytes(),
                    );
                    let _ = socket.write_all(&body);
                }
            })
        };
        Self {
            port,
            rows,
            stop,
            handle: Some(handle),
        }
    }

    fn push(&self, row: Value) {
        self.rows.lock().unwrap().push(row);
    }
}

impl Drop for Api {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// An incremental manifest over `GET /items?since=`, its cursor `cursor_field`.
fn manifest(port: u16, stream: &str, cursor_field: &str, schema: &str) -> String {
    format!(
        "type: DeclarativeSource
version: 0.1.0
check: {{type: CheckStream, stream_names: [{stream}]}}
streams:
  - type: DeclarativeStream
    name: {stream}
    retriever:
      type: SimpleRetriever
      requester:
        type: HttpRequester
        url_base: http://127.0.0.1:{port}/
        path: items
        http_method: GET
        authenticator: {{type: NoAuth}}
      record_selector:
        type: RecordSelector
        extractor: {{type: DpathExtractor, field_path: []}}
    incremental_sync:
      type: DatetimeBasedCursor
      cursor_field: {cursor_field}
      datetime_format: \"%Y-%m-%dT%H:%M:%SZ\"
      start_datetime: {{type: MinMaxDatetime, datetime: \"2026-01-01T00:00:00Z\", datetime_format: \"%Y-%m-%dT%H:%M:%SZ\"}}
      start_time_option: {{type: RequestOption, inject_into: request_parameter, field_name: since}}
    schema_loader:
      type: InlineSchemaLoader
      schema: {schema}
"
    )
}

const ITEM_SCHEMA: &str = "{type: object, properties: {id: {type: integer}, name: {type: string}, updated_at: {type: string}}}";

/// The raw connection `raw-items` in its one-document form, in `raw/`.
fn raw_connection(workspace: &Workspace, api: &Api) {
    workspace.write(
        "../manifests/raw-source/manifest.yaml",
        &manifest(api.port, "items", "updated_at", ITEM_SCHEMA),
    );
    workspace.write(
        "raw/connection.yaml",
        &format!(
            "api_version: runnel/v1
kind: connection
id: raw-items
source:
  manifest: raw-source
  network:
    insecure_http_hosts: [\"127.0.0.1:{}\"]
destination:
  manifest: local
  config:
    path: {}
    format: parquet
{DAILY}
limits:
  deadline_seconds: 30
streams:
  - name: items
    sync_mode: incremental
output:
  write_mode: append
  schema: {ITEM_SCHEMA}
",
            api.port,
            workspace.raw().display()
        ),
    );
}

/// The derived connection `derived-items` in its one-document form, in `derived/`: a `runnel-view`
/// source over `raw-items` and a transform block whose SQL is `sql`.
fn derived_connection(workspace: &Workspace, sql: &str) {
    workspace.write("derived/items_clean.sql", sql);
    workspace.write(
        "../manifests/origin/manifest.yaml",
        &format!(
            "api_version: runnel/v1\nkind: runnel-view\norigin:\n  connection_id: raw-items\n  path: {}\n  format: parquet\nstreams:\n  - name: items\n",
            workspace.raw().display()
        ),
    );
    workspace.write(
        "derived/connection.yaml",
        &format!(
            "api_version: runnel/v1
kind: connection
id: derived-items
source:
  manifest: origin
destination:
  manifest: local
  config:
    path: {}
    format: parquet
streams:
  - name: items
    sync_mode: incremental
transform:
  outputs:
    items_clean:
      sql: items_clean.sql
      primary_key: [id]
output:
  write_mode: append_deduped
  schema:
    type: object
    properties:
      value: {{type: integer}}
  stream_schemas:
    items_clean:
      type: object
      properties:
        id: {{type: integer}}
        name: {{type: string}}
        updated_at: {{type: string}}
",
            workspace.derived().display()
        ),
    );
}

/// The serve project of the raw connection and the derived one after it.
fn project(workspace: &Workspace, limits: &str) -> PathBuf {
    workspace.write(
        "serve.yaml",
        &format!(
            "api_version: runnel/v1\nkind: serve\nlimits: {limits}\nconnections:\n  - connection: raw/connection.yaml\n  - connection: derived/connection.yaml\n    after: raw-items\n"
        ),
    )
}

const LIMITS: &str = "{max_concurrent_runs: 2, shutdown_seconds: 5}";

/// The `runnel-transform` binary of the same build profile, built when it is not there. `runnel-transform-cli` cannot
/// be a dependency of this package, so the test builds the binary the way a user would.
fn transform_binary() -> PathBuf {
    let runnel = Path::new(env!("CARGO_BIN_EXE_runnel"));
    let profile_dir = runnel.parent().expect("the binary has a directory");
    let target_dir = profile_dir.parent().expect("the profile has a target dir");
    let mut build = Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()));
    build
        .args([
            "build",
            "--locked",
            "-p",
            "runnel-transform-cli",
            "--bin",
            "runnel-transform",
        ])
        .arg("--target-dir")
        .arg(target_dir);
    if profile_dir
        .file_name()
        .is_some_and(|name| name == "release")
    {
        build.arg("--release");
    }
    let status = build
        .status()
        .expect("run cargo build for runnel-transform");
    assert!(
        status.success(),
        "the runnel-transform binary did not build"
    );
    profile_dir.join("runnel-transform")
}

fn runnel(transform: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
    command
        .env("RUNNEL_TRANSFORM_BIN", transform)
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .env_remove("RUNNEL_CONNECTION_CONFIG_SHA256")
        .env_remove("RUNNEL_INSTANCE_MEMORY_BYTES")
        .env_remove("RUNNEL_TEST_EGRESS_STRICT");
    command
}

fn rendered(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// A running serve project, killed when dropped. Its structured events are collected as they come.
struct Service {
    child: Child,
    address: SocketAddr,
    events: Arc<Mutex<Vec<Value>>>,
    reader: Option<thread::JoinHandle<()>>,
}

impl Service {
    fn start(project: &Path, transform: &Path) -> Self {
        Self::start_with(project, transform, &[])
    }

    fn start_with(project: &Path, transform: &Path, environment: &[(&str, &str)]) -> Self {
        let port = {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap().port()
        };
        let mut child = runnel(transform)
            .args(["serve", "--bind", "127.0.0.1", "--port", &port.to_string()])
            .arg("--serve-project")
            .arg(project)
            .envs(environment.iter().copied())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stderr = child.stderr.take().unwrap();
        let events = Arc::new(Mutex::new(Vec::new()));
        let collected = Arc::clone(&events);
        let reader = thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                let event = serde_json::from_str(&line).unwrap_or_else(|_| json!({"text": line}));
                collected.lock().unwrap().push(event);
            }
        });
        Self {
            child,
            address: SocketAddr::from(([127, 0, 0, 1], port)),
            events,
            reader: Some(reader),
        }
    }

    fn request(&mut self, method: &str, path: &str) -> (u16, Value) {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                panic!(
                    "runnel serve exited early with {status}: {:?}",
                    self.events.lock().unwrap()
                );
            }
            if let Ok(mut stream) = TcpStream::connect(self.address) {
                stream.set_read_timeout(Some(TIMEOUT)).unwrap();
                write!(
                    stream,
                    "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
                let mut answer = String::new();
                stream.read_to_string(&mut answer).unwrap();
                let status = answer.split(' ').nth(1).unwrap().parse().unwrap();
                let body = answer.split("\r\n\r\n").nth(1).unwrap_or_default();
                return (status, serde_json::from_str(body).unwrap_or(Value::Null));
            }
            assert!(Instant::now() < deadline, "runnel serve never listened");
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// A raw run requested under `key`: its status and body.
    fn run_raw(&mut self, key: &str) -> (u16, Value) {
        let target = "/run?connection=raw-items";
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Ok(mut stream) = TcpStream::connect(self.address) {
                stream.set_read_timeout(Some(TIMEOUT)).unwrap();
                write!(
                    stream,
                    "POST {target} HTTP/1.1\r\nHost: localhost\r\nX-Runnel-Idempotency-Key: {key}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
                let mut answer = String::new();
                stream.read_to_string(&mut answer).unwrap();
                let status = answer.split(' ').nth(1).unwrap().parse().unwrap();
                let body = answer.split("\r\n\r\n").nth(1).unwrap_or_default();
                return (status, serde_json::from_str(body).unwrap_or(Value::Null));
            }
            assert!(Instant::now() < deadline, "runnel serve never listened");
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn events_named(&self, message: &str) -> Vec<Value> {
        self.events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event["event"] == message)
            .cloned()
            .collect()
    }

    /// Wait until `count` events named `message` were logged; they are returned.
    fn wait_for(&self, message: &str, count: usize) -> Vec<Value> {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let found = self.events_named(message);
            if found.len() >= count {
                return found;
            }
            assert!(
                Instant::now() < deadline,
                "{count} {message} never came: {:?}",
                self.events.lock().unwrap()
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    /// SIGTERM, then the exit status and every event.
    fn terminate(mut self) -> (Option<i32>, Vec<Value>) {
        let terminated = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(terminated.success());
        let status = self.child.wait().unwrap();
        if let Some(reader) = self.reader.take() {
            reader.join().unwrap();
        }
        let events = self.events.lock().unwrap().clone();
        (status.code(), events)
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn summary(events: &[Value]) -> Value {
    events
        .iter()
        .find(|event| event["event"] == "runnel_serve_summary")
        .cloned()
        .unwrap_or_else(|| panic!("a stopping process logs its summary: {events:?}"))
}

/// Every row of a stream's committed view in a local store.
fn view_rows(root: &Path, connection_id: &str, stream: &str) -> Vec<Value> {
    let mut store = LocalObjectStore::open_existing(root.to_owned()).unwrap();
    let key = serde_json::to_string(&(None::<&str>, stream)).unwrap();
    let mut rows = Vec::new();
    let _: Option<_> = read_view_increment(
        &mut store,
        connection_id,
        &key,
        TIMEOUT,
        None::<&ViewCursor>,
        |store, identity, batch: &[ObjectRef]| {
            let schema = runnel_core::commit::read_schema_document(
                store,
                connection_id,
                &identity.schema,
                TIMEOUT,
            )
            .map_err(|e| format!("{e:?}"))?
            .ok_or("no schema document")?;
            for object in batch {
                let bytes = store
                    .read_output(object, 64 << 20, TIMEOUT)
                    .map_err(|e| format!("{e:?}"))?;
                rows.extend(
                    runnel_formats::decode_committed_records(
                        DestinationFormat::Parquet,
                        &bytes,
                        &schema,
                        identity,
                        64 << 20,
                        1_000_000,
                        512 << 20,
                    )
                    .map_err(|e| format!("{e:?}"))?,
                );
            }
            Ok::<(), String>(())
        },
        |e| format!("{e:?}"),
    )
    .unwrap();
    rows
}

fn item(id: i64, name: &str, updated_at: &str) -> Value {
    json!({"id": id, "name": name, "updated_at": updated_at})
}

#[test]
fn the_derived_connection_runs_after_each_committed_raw_run_and_never_after_an_idle_or_reused_one()
{
    let workspace = Workspace::new("chain");
    let api = Api::start("updated_at");
    raw_connection(&workspace, &api);
    derived_connection(&workspace, "SELECT id, name, updated_at FROM items");
    let path = project(&workspace, LIMITS);
    let transform = transform_binary();

    // Offline, with the real runnel-transform validate as a child.
    let output = runnel(&transform)
        .args(["validate", "--json", "--serve-project"])
        .arg(&path)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0), "{}", rendered(&output));
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["connections"][1]["runner"], "runnel-transform");
    assert_eq!(report["connections"][1]["after"], "raw-items");
    assert_eq!(report["connections"][1]["budget_group"], Value::Null);
    assert_eq!(report["warnings"], json!([]));

    let mut service = Service::start(&path, &transform);
    let (status, ready) = service.request("GET", "/readyz");
    assert_eq!(status, 200, "{ready}");
    assert_eq!(ready["connections"]["derived-items"]["ready"], true);

    // 1. Two new rows: raw commits, and derived follows once.
    api.push(item(1, "alpha", "2026-01-02T00:00:00Z"));
    api.push(item(2, "beta", "2026-01-03T00:00:00Z"));
    let (status, first) = service.run_raw("raw-1");
    assert_eq!(status, 200, "{first}");
    assert!(first.get("idle").is_none(), "{first}");
    let finished = service.wait_for("runnel_serve_after_finished", 1);
    assert_eq!(finished[0]["connection_id"], "derived-items");
    assert_eq!(finished[0]["after"], "raw-items");
    assert_eq!(finished[0]["outcome"], "succeeded");

    // 2. Nothing new: the raw run writes nothing. 3. The same key again: reused. Neither starts
    // derived.
    let (status, empty) = service.run_raw("raw-2");
    assert_eq!(status, 200, "{empty}");
    assert_eq!(empty["outputs"], json!([]), "{empty}");
    let (status, reused) = service.run_raw("raw-1");
    assert_eq!(
        (status, reused["reused"].clone()),
        (200, json!(true)),
        "{reused}"
    );

    // 4. A changed row and a new one: raw commits, derived follows again.
    api.push(item(1, "alpha-renamed", "2026-01-04T00:00:00Z"));
    api.push(item(3, "gamma", "2026-01-05T00:00:00Z"));
    let (status, second) = service.run_raw("raw-3");
    assert_eq!(status, 200, "{second}");
    service.wait_for("runnel_serve_after_finished", 2);
    // Time for a wrongly started follow-up of the idle or reused run to show.
    thread::sleep(Duration::from_millis(500));

    let (code, events) = service.terminate();
    assert_eq!(code, Some(0));
    let summary = summary(&events);
    let derived = &summary["connections"]["derived-items"];
    assert_eq!(derived["started"], 2, "{summary}");
    assert_eq!(derived["succeeded"], 2, "{summary}");
    assert_eq!(summary["connections"]["raw-items"]["succeeded"], 4);
    // The runnel-transform child exits 0 each time, and its structured events reach the service log.
    let exits: Vec<&Value> = events
        .iter()
        .filter(|event| event["event"] == "runnel_serve_transform_exited")
        .collect();
    assert_eq!(exits.len(), 2, "{events:?}");
    assert!(exits.iter().all(|event| event["exit_code"] == 0));
    assert!(
        events
            .iter()
            .any(|event| event["event"] == "runnel_run_lifecycle"
                && event["connection_id"] == "derived-items"),
        "{events:?}"
    );
    // One row per key in derived, the newest version of each.
    let mut rows = view_rows(
        &workspace.derived(),
        "derived-items--items_clean",
        "items_clean",
    );
    rows.sort_by_key(|row| row["id"].as_i64());
    let names: Vec<(i64, &str)> = rows
        .iter()
        .map(|row| (row["id"].as_i64().unwrap(), row["name"].as_str().unwrap()))
        .collect();
    assert_eq!(names, [(1, "alpha-renamed"), (2, "beta"), (3, "gamma")]);
}

/// With a collector, each lifecycle event of the derived connection reaches it once: the `runnel-transform`
/// child exports it, and the service that relays the child's line does not export it again.
#[cfg(feature = "otel-otlp")]
#[test]
fn a_transform_child_event_is_exported_once() {
    let receiver = otlp::Receiver::start();
    let workspace = Workspace::new("otlp");
    let api = Api::start("updated_at");
    raw_connection(&workspace, &api);
    derived_connection(&workspace, "SELECT id, name, updated_at FROM items");
    let path = project(&workspace, LIMITS);
    let transform = transform_binary();
    let mut service = Service::start_with(
        &path,
        &transform,
        &[("OTEL_EXPORTER_OTLP_ENDPOINT", receiver.endpoint())],
    );
    api.push(item(1, "alpha", "2026-01-02T00:00:00Z"));
    let (status, first) = service.run_raw("raw-1");
    assert_eq!(status, 200, "{first}");
    service.wait_for("runnel_serve_after_finished", 1);
    let (code, _) = service.terminate();
    assert_eq!(code, Some(0));
    let mut seen = std::collections::BTreeMap::<String, usize>::new();
    for event in receiver.log_events() {
        if event["event"] == "runnel_run_lifecycle" && event["connection_id"] == "derived-items" {
            let key = format!("{} {} {}", event["run_id"], event["phase"], event["state"]);
            *seen.entry(key).or_default() += 1;
        }
    }
    assert!(!seen.is_empty(), "no derived lifecycle event was exported");
    for (event, count) in &seen {
        assert_eq!(*count, 1, "{event} was exported {count} times: {seen:?}");
    }
}

#[test]
fn a_failing_derived_child_leaves_the_raw_connection_healthy() {
    let workspace = Workspace::new("failing");
    let api = Api::start("updated_at");
    raw_connection(&workspace, &api);
    // It parses, so runnel-transform validate passes it, but it names no column of the input: the run fails.
    derived_connection(
        &workspace,
        "SELECT id, no_such_column AS name, updated_at FROM items",
    );
    let path = project(&workspace, LIMITS);
    let transform = transform_binary();
    let mut service = Service::start(&path, &transform);
    for (key, id) in [("raw-1", 1), ("raw-2", 2)] {
        api.push(item(id, "row", &format!("2026-01-0{}T00:00:00Z", id + 1)));
        let (status, body) = service.run_raw(key);
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["status"], "succeeded", "{body}");
        let finished = service.wait_for("runnel_serve_after_finished", id as usize);
        assert_eq!(finished[id as usize - 1]["outcome"], "failed");
    }
    let (status, ready) = service.request("GET", "/readyz");
    assert_eq!(status, 200, "{ready}");
    let (code, events) = service.terminate();
    assert_eq!(code, Some(0));
    let summary = summary(&events);
    assert_eq!(summary["connections"]["raw-items"]["succeeded"], 2);
    assert_eq!(summary["connections"]["raw-items"]["failed"], 0);
    assert_eq!(summary["connections"]["derived-items"]["failed"], 2);
    let exits: Vec<&Value> = events
        .iter()
        .filter(|event| event["event"] == "runnel_serve_transform_exited")
        .collect();
    assert!(
        exits.iter().all(|event| event["exit_code"] == 3),
        "a failed run exits 3: {exits:?}"
    );
}

/// A fake `runnel-transform` that passes `validate` and, for `run`, records its arguments and its instance
/// memory, then waits; SIGTERM makes it record the stop and answer a cancelled run with exit 4.
fn fake_transform(workspace: &Workspace) -> PathBuf {
    let dir = workspace.0.join("fake");
    let script = workspace.write(
        "fake/runnel-transform",
        &format!(
            "#!/bin/sh\nif [ \"$*\" = '--version --json' ]; then echo '{{\"product\":\"runnel-transform\",\"version\":\"{version}\"}}'; exit 0; fi
if [ \"$1\" = validate ]; then exit 0; fi
echo \"$@\" > {dir}/args
echo \"$RUNNEL_INSTANCE_MEMORY_BYTES\" > {dir}/memory
trap 'echo terminated > {dir}/terminated; echo \"{{\\\"run_id\\\":\\\"00000000-0000-4000-8000-000000000009\\\",\\\"status\\\":\\\"cancelled\\\",\\\"reused\\\":false}}\"; exit 4' TERM
touch {dir}/started
while :; do sleep 0.05; done
",
            dir = dir.display(),
            version = env!("CARGO_PKG_VERSION")
        ),
    );
    std::fs::set_permissions(&script, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    script
}

fn wait_for_file(path: &Path) {
    let deadline = Instant::now() + TIMEOUT;
    while !path.exists() {
        assert!(
            Instant::now() < deadline,
            "{} never appeared",
            path.display()
        );
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn sigterm_cancels_the_transform_child_which_holds_one_run_share_of_the_memory() {
    let workspace = Workspace::new("cancel");
    let api = Api::start("updated_at");
    raw_connection(&workspace, &api);
    derived_connection(&workspace, "SELECT id, name, updated_at FROM items");
    // 1 GiB for two runs: each run, the runnel-transform child included, gets 512 MiB.
    let path = project(
        &workspace,
        "{max_concurrent_runs: 2, memory_bytes: 1073741824, shutdown_seconds: 5}",
    );
    let transform = fake_transform(&workspace);
    let mut service = Service::start(&path, &transform);
    api.push(item(1, "alpha", "2026-01-02T00:00:00Z"));
    let (status, body) = service.run_raw("raw-1");
    assert_eq!(status, 200, "{body}");
    wait_for_file(&workspace.0.join("fake/started"));

    let args = std::fs::read_to_string(workspace.0.join("fake/args")).unwrap();
    assert!(
        args.starts_with(&format!(
            "run --connection {} --idempotency-key=after:{} --json",
            workspace.0.join("derived/connection.yaml").display(),
            body["run_id"].as_str().unwrap()
        )),
        "{args}"
    );
    assert!(args.contains("--memory-limit-bytes 536870912"), "{args}");
    let memory = std::fs::read_to_string(workspace.0.join("fake/memory")).unwrap();
    assert_eq!(memory.trim(), "536870912");
    // The child holds a slot: with the raw run done, one of the two is in use.
    let (status, busy) = service.request("POST", "/run?connection=derived-items");
    assert_eq!(
        status, 503,
        "a running follower is not started twice: {busy}"
    );

    let stopped = Instant::now();
    let (code, events) = service.terminate();
    assert_eq!(code, Some(0));
    assert!(
        stopped.elapsed() < Duration::from_secs(5),
        "within the deadline"
    );
    assert!(
        workspace.0.join("fake/terminated").exists(),
        "SIGTERM reached the child"
    );
    let summary = summary(&events);
    assert_eq!(
        summary["connections"]["derived-items"]["failed"], 1,
        "{summary}"
    );
    let exits: Vec<&Value> = events
        .iter()
        .filter(|event| event["event"] == "runnel_serve_transform_exited")
        .collect();
    assert_eq!(exits.len(), 1, "{events:?}");
    assert_eq!(exits[0]["exit_code"], 4);
}

#[test]
fn serve_refuses_to_start_without_transform_and_validate_warns() {
    let workspace = Workspace::new("missing");
    let api = Api::start("updated_at");
    raw_connection(&workspace, &api);
    derived_connection(&workspace, "SELECT id, name, updated_at FROM items");
    let path = project(&workspace, LIMITS);
    let missing = workspace.0.join("no-such-transform");
    let output = runnel(&missing)
        .args(["validate", "--json", "--serve-project"])
        .arg(&path)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0), "{}", rendered(&output));
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["warnings"][0]["code"], "RNL-SERVE-TRANSFORM-MISSING");
    let output = runnel(&missing)
        .args([
            "serve",
            "--bind",
            "127.0.0.1",
            "--port",
            "0",
            "--serve-project",
        ])
        .arg(&path)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2), "{}", rendered(&output));
    assert!(
        rendered(&output).contains("RNL-SERVE-TRANSFORM-MISSING"),
        "{}",
        rendered(&output)
    );
}

#[test]
fn serve_refuses_an_incompatible_transform_at_startup() {
    let workspace = Workspace::new("incompatible");
    let api = Api::start("updated_at");
    raw_connection(&workspace, &api);
    derived_connection(&workspace, "SELECT id, name, updated_at FROM items");
    let path = project(&workspace, LIMITS);
    let executable = fake_transform(&workspace);
    std::fs::write(&executable, "#!/bin/sh\nexit 1\n").unwrap();
    let output = runnel(&executable)
        .args([
            "serve",
            "--bind",
            "127.0.0.1",
            "--port",
            "0",
            "--serve-project",
        ])
        .arg(path)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2), "{}", rendered(&output));
    for expected in [
        "RNL-COMPANION-INCOMPATIBLE",
        executable.to_str().unwrap(),
        "RUNNEL_TRANSFORM_BIN",
    ] {
        assert!(
            rendered(&output).contains(expected),
            "{}",
            rendered(&output)
        );
    }
}
