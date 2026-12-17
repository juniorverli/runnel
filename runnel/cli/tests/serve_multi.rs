#![allow(dead_code, unused_imports)]
#![cfg(all(unix, feature = "http", feature = "localfs"))]
//! `runnel serve --serve-project` and `runnel validate --serve-project` as a user runs them: two
//! pipelines whose sources share one `budget_group`, a fake API on loopback and local
//! destinations, no cloud. The runs execute inside the serve process, so the group's window holds
//! across both pipelines.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("runnel-serve-multi-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        // The workspace is the `pipelines` folder of a bundle, beside its `manifests`.
        let dir = dir.join("pipelines");
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, contents).unwrap();
        path
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A fake API that answers every request with one row and counts the requests.
struct Api {
    port: u16,
    requests: Arc<Mutex<usize>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Api {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let requests = Arc::new(Mutex::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let (counted, stopped) = (Arc::clone(&requests), Arc::clone(&stop));
        let handle = thread::spawn(move || {
            while !stopped.load(Ordering::SeqCst) {
                let Ok((mut socket, _)) = listener.accept() else {
                    thread::sleep(Duration::from_millis(5));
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
                *counted.lock().unwrap() += 1;
                let body = br#"[{"id": 1}]"#;
                let _ = socket.write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                );
                let _ = socket.write_all(body);
            }
        });
        Self {
            port,
            requests,
            stop,
            handle: Some(handle),
        }
    }

    fn requests(&self) -> usize {
        *self.requests.lock().unwrap()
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

fn manifest(port: u16, per_minute: u32) -> String {
    format!(
        "type: DeclarativeSource
version: 0.1.0
check: {{type: CheckStream, stream_names: [items]}}
api_budget:
  type: HTTPAPIBudget
  policies:
    - type: MovingWindowCallRatePolicy
      rates:
        - limit: {per_minute}
          interval: PT1M
      matchers: []
streams:
  - type: DeclarativeStream
    name: items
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
    schema_loader:
      type: InlineSchemaLoader
      schema: {{type: object, properties: {{id: {{type: integer}}}}}}
"
    )
}

/// One pipeline in its own directory: a source in `group` with `per_minute` requests a minute, a
/// local destination, and a pipeline on `schedule` (with `interval` when given).
fn pipeline(
    workspace: &Workspace,
    name: &str,
    port: u16,
    group: &str,
    per_minute: u32,
    cadence: &str,
) {
    workspace.write(
        &format!("../manifests/items-{per_minute}/manifest.yaml"),
        &manifest(port, per_minute),
    );
    let output = workspace.0.join(name).join("out");
    std::fs::create_dir_all(&output).unwrap();
    let output = output.display();
    workspace.write(
        &format!("{name}/pipeline.yaml"),
        &format!(
            "api_version: runnel/v1
kind: pipeline
id: {name}
source:
  manifest: items-{per_minute}
  budget_group: {group}
  network:
    insecure_http_hosts: [\"127.0.0.1:{port}\"]
destination:
  manifest: local
  config:
    path: {output}
    format: parquet
{cadence}
limits:
  deadline_seconds: 20
streams:
  - name: items
    sync_mode: full_refresh
output:
  write_mode: overwrite
  schema:
    type: object
    properties:
      id: {{type: integer}}
"
        ),
    );
}

const EVERY_MINUTE: &str = "schedule: \"* * * * *\"\ninterval_seconds: 60";

fn project(workspace: &Workspace, names: &[&str], extra: &str) -> PathBuf {
    let mut text = format!(
        "api_version: runnel/v1\nkind: serve\nlimits: {{max_concurrent_runs: 2, shutdown_seconds: 5}}\n{extra}pipelines:\n"
    );
    for name in names {
        text.push_str(&format!("  - pipeline: {name}/pipeline.yaml\n"));
    }
    workspace.write("serve.yaml", &text)
}

fn runnel() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
    command
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .env_remove("RUNNEL_PIPELINE_CONFIG_SHA256")
        .env_remove("RUNNEL_TEST_EGRESS_STRICT");
    command
}

fn validate(project: &Path) -> Output {
    runnel()
        .args(["validate", "--json", "--serve-project"])
        .arg(project)
        .output()
        .unwrap()
}

fn first_code(output: &Output) -> String {
    let diagnostics: Value = serde_json::from_slice(&output.stderr).unwrap_or_else(|_| {
        panic!("not JSON: {}", String::from_utf8_lossy(&output.stderr));
    });
    diagnostics[0]["code"].as_str().unwrap().to_owned()
}

/// A running serve project, killed when dropped.
struct Service {
    child: Child,
    address: SocketAddr,
}

impl Service {
    fn start(project: &Path) -> Self {
        let port = {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap().port()
        };
        let child = runnel()
            .args(["serve", "--bind", "127.0.0.1", "--port", &port.to_string()])
            .arg("--serve-project")
            .arg(project)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        Self {
            child,
            address: SocketAddr::from(([127, 0, 0, 1], port)),
        }
    }

    fn request(&mut self, method: &str, path: &str) -> (u16, Value) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                panic!("runnel serve exited early with {status}");
            }
            if let Ok(mut stream) = TcpStream::connect(self.address) {
                stream
                    .set_read_timeout(Some(Duration::from_secs(30)))
                    .unwrap();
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
            thread::sleep(Duration::from_millis(50));
        }
    }

    /// SIGTERM, then the exit status and the events printed on stderr.
    fn terminate(mut self) -> (Option<i32>, Vec<Value>) {
        let terminated = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(terminated.success());
        let child = std::mem::replace(&mut self.child, Command::new("true").spawn().unwrap());
        let output = child.wait_with_output().unwrap();
        let events = String::from_utf8_lossy(&output.stderr)
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect();
        (output.status.code(), events)
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn a_project_refuses_a_single_global_manifest_pin() {
    let output = runnel()
        .env("RUNNEL_MANIFEST_SHA256", "0".repeat(64))
        .args(["serve", "--serve-project", "/not-used.yaml"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("RUNNEL_MANIFEST_SHA256"));
}
