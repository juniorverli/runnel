#![cfg(all(unix, feature = "http", feature = "duckdb"))]
//! A real `runnel run` process that receives SIGTERM while it reads from a slow loopback source
//! stops, records `cancelled` and exits `4`: the contract an orchestrator relies on when it stops a
//! task (`docs/operations/orchestrators.md`). A second run with the same idempotency key returns the
//! stored outcome without reading the source again.
//!
//! The source answers after a delay, so the signal arrives while the first request is in flight. The
//! run stops at the next checkpoint, which is after the answer. Written without being run: if the
//! run finishes instead of stopping, the assertion on the exit code names what the process did.

#[path = "support/document_args.rs"]
mod document_args;

use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use serde_json::Value;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

/// How long the source holds its answer back.
const SOURCE_DELAY: Duration = Duration::from_secs(3);
/// The longest the process may take to stop after the signal.
const STOP_LIMIT: Duration = Duration::from_secs(60);

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("runnel-sigterm-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A source that tells the test it has the request, waits, then answers one record.
fn slow_source() -> (u16, mpsc::Receiver<()>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (sender, receiver) = mpsc::channel();
    let handle = thread::spawn(move || {
        let Ok((mut socket, _)) = listener.accept() else {
            return;
        };
        let mut head = Vec::new();
        let mut byte = [0];
        while !head.ends_with(b"\r\n\r\n") && head.len() < 8192 {
            if socket.read_exact(&mut byte).is_err() {
                break;
            }
            head.push(byte[0]);
        }
        let _ = sender.send(());
        thread::sleep(SOURCE_DELAY);
        let body = br#"[{"id":1}]"#;
        let _ = socket.write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )
            .as_bytes(),
        );
        let _ = socket.write_all(body);
        let _ = socket.flush();
    });
    (port, receiver, handle)
}

fn write_documents(workspace: &Workspace, port: u16) -> Vec<String> {
    let dir = &workspace.0;
    std::fs::write(
        dir.join("source.yaml"),
        format!(
            "api_version: runnel/v1
kind: manifest
id: source
version: 0.1.0
base_url: http://127.0.0.1:{port}/
auth:
  type: none
streams:
  - name: items
    path: items
    method: GET
    records_path: []
    schema: {{type: object, properties: {{id: {{type: integer}}}}}}
"
        ),
    )
    .unwrap();
    std::fs::write(
        dir.join("pipeline.yaml"),
        format!(
            "id: sigterm-exit\nnetwork:\n  insecure_http_hosts: [\"127.0.0.1:{port}\"]\nlimits:\n  max_retries: 0\nstreams:\n  - name: items\n    sync_mode: full_refresh\n"
        ),
    )
    .unwrap();
    std::fs::write(
        dir.join("destination.yaml"),
        format!(
            "type: duckdb\npath: {:?}\nwrite_mode: overwrite\nschema: {{type: object, properties: {{id: {{type: integer}}}}}}\n",
            dir.join("out.duckdb")
        ),
    )
    .unwrap();
    let args = vec![
        "run".to_owned(),
        "--source".to_owned(),
        dir.join("source.yaml").to_string_lossy().into_owned(),
        "--pipeline".to_owned(),
        dir.join("pipeline.yaml").to_string_lossy().into_owned(),
        "--destination".to_owned(),
        dir.join("destination.yaml").to_string_lossy().into_owned(),
        "--idempotency-key".to_owned(),
        "sigterm-key".to_owned(),
        "--json".to_owned(),
    ];
    document_args::expand_in(&args, dir)
}

fn collect_within(mut child: Child, limit: Duration) -> Output {
    let mut stdout = child.stdout.take().expect("piped stdout");
    let mut stderr = child.stderr.take().expect("piped stderr");
    let out = thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = stdout.read_to_end(&mut bytes);
        bytes
    });
    let err = thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = stderr.read_to_end(&mut bytes);
        bytes
    });
    let deadline = Instant::now() + limit;
    let status = loop {
        match child.try_wait().expect("poll runnel") {
            Some(status) => break status,
            None if Instant::now() < deadline => thread::sleep(Duration::from_millis(20)),
            None => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("runnel did not stop within {limit:?} of SIGTERM; it was killed");
            }
        }
    };
    Output {
        status,
        stdout: out.join().unwrap(),
        stderr: err.join().unwrap(),
    }
}

fn rendered(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// The `state` of the `runnel_run_terminal` event on stderr, if the run printed one.
fn terminal_state(output: &Output) -> Option<String> {
    String::from_utf8_lossy(&output.stderr)
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|event| event["event"] == "runnel_run_terminal")
        .and_then(|event| event["state"].as_str().map(str::to_owned))
}

#[test]
fn sigterm_during_a_run_exits_4_and_the_key_returns_the_cancelled_outcome() {
    let workspace = Workspace::new("run");
    let (port, requested, server) = slow_source();
    let args = write_documents(&workspace, port);

    let child = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(&args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn runnel");
    let pid = Pid::from_raw(child.id() as i32);
    requested
        .recv_timeout(Duration::from_secs(30))
        .expect("the run never asked the source for its first page");
    kill(pid, Signal::SIGTERM).expect("send SIGTERM");

    let output = collect_within(child, STOP_LIMIT);
    let text = rendered(&output);
    assert_eq!(output.status.code(), Some(4), "{text}");
    assert_eq!(
        terminal_state(&output).as_deref(),
        Some("cancelled"),
        "{text}"
    );
    server.join().unwrap();

    // The same key returns the stored outcome and does not read the source again: nothing listens
    // on the port any more.
    let again = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(&args)
        .output()
        .expect("run runnel again");
    let text = rendered(&again);
    assert_eq!(again.status.code(), Some(4), "{text}");
    let stored: Value = serde_json::from_slice(&again.stdout)
        .unwrap_or_else(|error| panic!("no result on stdout ({error}): {text}"));
    assert_eq!(stored["status"], "cancelled", "{text}");
    assert_eq!(stored["reused"], true, "{text}");
}
