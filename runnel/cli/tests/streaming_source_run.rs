#![cfg(feature = "http")]
// Most of its helpers serve the tests of the local destination; a build without it leaves some unused.
#![cfg_attr(not(feature = "localfs"), allow(dead_code, unused_imports))]
//! End-to-end tests of streaming sources through the `runnel` binary against a local test server:
//! server-sent events committed in micro-batches over time on local, GCS, S3, and Azure Blob
//! destinations, disconnect resumption without losing the uncommitted tail, destination commit
//! failure leaving the cursor unchanged, oversized event refusal, maximum duration clean commit,
//! signal cancellation discarding the open batch, and incremental-only validation.

#[cfg(feature = "gcs")]
#[allow(dead_code)]
#[path = "audit_regression/fake_gcs.rs"]
mod fake_gcs;
#[cfg(any(feature = "s3", feature = "azure"))]
#[path = "support/object_doubles.rs"]
mod object_doubles;
// What the conformance tests below read back from the local destination, and the receiver of the
// telemetry test. Neither is used in full by every build of this file.
#[cfg(all(feature = "otel-otlp", feature = "localfs"))]
#[allow(dead_code)]
#[path = "../../../dev/test-fixtures/src/otlp.rs"]
mod otlp;
#[cfg(feature = "localfs")]
#[allow(dead_code)]
#[path = "support/output_contract_check.rs"]
mod output_contract_check;

use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use serde_json::Value;

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// The longest any child `runnel` process may run in these tests. A hang fails the test with a
/// message and kills the child instead of holding the shared build lock.
const CHILD_LIMIT: Duration = Duration::from_secs(120);

/// Wait for `child` for at most `limit`, collecting its output; kill it and fail on timeout.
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
                panic!("runnel did not finish within {limit:?}; it was killed");
            }
        }
    };
    Output {
        status,
        stdout: out.join().expect("stdout reader"),
        stderr: err.join().expect("stderr reader"),
    }
}

/// Run `command` to completion within [`CHILD_LIMIT`].
fn output_within(mut command: Command) -> Output {
    let child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn runnel");
    collect_within(child, CHILD_LIMIT)
}

const EXAMPLE: &str = include_str!("../../../docs/examples/streaming-source/manifest.yaml");

#[cfg(feature = "azure")]
const AZURE_KEY_ENV: &str = "RUNNEL_STREAMING_TEST_AZURE_KEY";
#[cfg(feature = "azure")]
const AZURE_KEY_VALUE: &str = "cnVubmVsLWVtdWxhdG9yLXRlc3Qta2V5LTAwMDA=";

/// What the SSE test server does with connections.
#[derive(Default)]
struct Script {
    /// Events to send: (id, data). A connection sends those after its `Last-Event-ID`.
    events: Vec<(u64, String)>,
    /// Close the connection after this many events sent on it, once, optionally writing a partial
    /// cut-off event right before dropping the socket.
    drop_after: Option<(usize, Option<String>)>,
    /// End the stream cleanly (HTTP 204) once all events up to this id have been sent on a prior
    /// connection, or close cleanly once `end_after` events are sent.
    end_after_id: Option<u64>,
    /// The `Last-Event-ID` of each connection made.
    resumed_from: Vec<String>,
    /// Observed `Accept` header of each connection made.
    accept_headers: Vec<String>,
}

struct Server {
    port: u16,
    script: Arc<Mutex<Script>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

fn reading(sensor: &str, value: u64) -> String {
    format!(r#"{{"readings":[{{"sensor":"{sensor}","value":{value}}}]}}"#)
}

impl Server {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let script = Arc::new(Mutex::new(Script::default()));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let (script, stop) = (script.clone(), stop.clone());
            thread::spawn(move || {
                let mut workers = Vec::new();
                while !stop.load(Ordering::SeqCst) {
                    let Ok((socket, _)) = listener.accept() else {
                        thread::sleep(Duration::from_millis(5));
                        continue;
                    };
                    let (script, stop) = (script.clone(), stop.clone());
                    workers.push(thread::spawn(move || serve(socket, &script, &stop)));
                }
                for worker in workers {
                    let _ = worker.join();
                }
            })
        };
        Self {
            port,
            script,
            stop,
            handle: Some(handle),
        }
    }

    fn push(&self, id: u64, data: String) {
        self.script.lock().unwrap().events.push((id, data));
    }

    fn resumed_from(&self) -> Vec<String> {
        self.script.lock().unwrap().resumed_from.clone()
    }

    fn accept_headers(&self) -> Vec<String> {
        self.script.lock().unwrap().accept_headers.clone()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn header_value(head: &str, expected: &str) -> String {
    head.lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case(expected)
                .then(|| value.trim().to_owned())
        })
        .unwrap_or_default()
}

fn serve(mut socket: TcpStream, script: &Mutex<Script>, stop: &AtomicBool) {
    socket.set_nonblocking(false).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut head = Vec::new();
    let mut byte = [0];
    while !head.ends_with(b"\r\n\r\n") && head.len() < 8192 {
        if socket.read_exact(&mut byte).is_err() {
            return;
        }
        head.push(byte[0]);
    }
    let head = String::from_utf8_lossy(&head).into_owned();
    let last_id = header_value(&head, "last-event-id");
    let accept = header_value(&head, "accept");
    let mut position: u64 = last_id.parse().unwrap_or(0);
    let (drop_after, end_after_id) = {
        let mut script = script.lock().unwrap();
        script.resumed_from.push(last_id);
        script.accept_headers.push(accept);
        (script.drop_after.take(), script.end_after_id)
    };
    if end_after_id.is_some_and(|limit| position >= limit) {
        let _ = socket.write_all(
            b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        );
        return;
    }
    if socket
        .write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n",
        )
        .is_err()
    {
        return;
    }
    let mut sent = 0;
    while !stop.load(Ordering::SeqCst) {
        let next = script
            .lock()
            .unwrap()
            .events
            .iter()
            .find(|(id, _)| *id > position)
            .cloned();
        match next {
            Some((id, data)) => {
                if socket
                    .write_all(format!("id: {id}\ndata: {data}\n\n").as_bytes())
                    .is_err()
                {
                    return;
                }
                position = id;
                sent += 1;
                if let Some((limit, ref partial)) = drop_after
                    && sent >= limit
                {
                    if let Some(tail) = partial {
                        let _ = socket.write_all(tail.as_bytes());
                    }
                    return;
                }
                if end_after_id.is_some_and(|limit| position >= limit) {
                    return;
                }
            }
            None => {
                if socket.write_all(b": keep-alive\n\n").is_err() {
                    return;
                }
                thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

/// A bundle in a temporary directory with the example manifest pointed at the test server.
struct Bundle {
    root: PathBuf,
    store: PathBuf,
    env: Vec<(String, String)>,
}

impl Bundle {
    fn new(
        port: u16,
        destination: &str,
        output: &str,
        sync_mode: &str,
        store: PathBuf,
        streaming: &[(&str, &str)],
        env: Vec<(String, String)>,
    ) -> Self {
        let root = std::env::temp_dir().join(format!(
            "runnel-streaming-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("pipelines")).unwrap();
        std::fs::create_dir_all(root.join("manifests/event-feed")).unwrap();
        let mut manifest = EXAMPLE.replace(
            "https://events.example.com/v1/",
            &format!("http://127.0.0.1:{port}/v1/"),
        );
        for (from, to) in streaming {
            assert!(manifest.contains(from), "the example has no `{from}`");
            manifest = manifest.replace(from, to);
        }
        std::fs::write(root.join("manifests/event-feed/manifest.yaml"), manifest).unwrap();
        std::fs::write(
            root.join("pipelines/pipeline.yaml"),
            format!(
                "api_version: runnel/v1
kind: pipeline
id: event-feed
source:
  manifest: event-feed
  network:
    allow_hosts: [\"127.0.0.1\"]
    insecure_http_hosts: [\"127.0.0.1:{port}\"]
destination:
{destination}
output:
{output}
streams:
  - name: readings
    sync_mode: {sync_mode}
"
            ),
        )
        .unwrap();
        Self { root, store, env }
    }

    #[cfg(feature = "localfs")]
    fn local(port: u16, streaming: &[(&str, &str)]) -> Self {
        let store = std::env::temp_dir().join(format!(
            "runnel-streaming-store-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&store);
        Self::new(
            port,
            &format!(
                "  manifest: local\n  config:\n    path: {}\n    format: csv",
                serde_json::to_string(store.to_str().unwrap()).unwrap()
            ),
            "  write_mode: append\n  schema: {type: object, additionalProperties: true}",
            "incremental",
            store,
            streaming,
            Vec::new(),
        )
    }

    #[cfg(feature = "gcs")]
    fn gcs(port: u16, bucket: &str, endpoint: &str, streaming: &[(&str, &str)]) -> Self {
        Self::new(
            port,
            &format!("  manifest: gcs\n  config:\n    bucket: {bucket}\n    format: csv"),
            "  prefix: stream/\n  write_mode: append\n  schema: {type: object, additionalProperties: true}",
            "incremental",
            PathBuf::new(),
            streaming,
            vec![("RUNNEL_GCS_LOOPBACK_ENDPOINT".into(), endpoint.to_owned())],
        )
    }

    #[cfg(feature = "s3")]
    fn s3(port: u16, bucket: &str, endpoint: &str, streaming: &[(&str, &str)]) -> Self {
        Self::new(
            port,
            &format!(
                "  manifest: s3\n  config:\n    bucket: {bucket}\n    region: us-east-1\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    format: parquet"
            ),
            "  prefix: stream/\n  write_mode: append\n  schema: {type: object, additionalProperties: true}",
            "incremental",
            PathBuf::new(),
            streaming,
            vec![
                ("AWS_ACCESS_KEY_ID".into(), "test".into()),
                ("AWS_SECRET_ACCESS_KEY".into(), "test".into()),
            ],
        )
    }

    #[cfg(feature = "azure")]
    fn azure(port: u16, container: &str, endpoint: &str, streaming: &[(&str, &str)]) -> Self {
        Self::new(
            port,
            &format!(
                "  manifest: azure_blob\n  config:\n    account: devacct\n    container: {container}\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n  secrets:\n    secret: env:{AZURE_KEY_ENV}"
            ),
            "  prefix: stream/\n  write_mode: append\n  schema: {type: object, additionalProperties: true}",
            "incremental",
            PathBuf::new(),
            streaming,
            vec![(AZURE_KEY_ENV.into(), AZURE_KEY_VALUE.into())],
        )
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
        command
            .current_dir(self.root.join("pipelines"))
            .args(args)
            .env_remove("RUNNEL_CONTROL_BUCKET")
            .env_remove("RUNNEL_PIPELINE_CONFIG_SHA256")
            .env_remove("RUNNEL_TEST_EGRESS_STRICT");
        for (key, value) in &self.env {
            command.env(key, value);
        }
        command
    }

    fn run(&self, key: &str) -> Output {
        output_within(self.command(&[
            "run",
            "--json",
            "--pipeline",
            "pipeline.yaml",
            "--idempotency-key",
            key,
        ]))
    }

    fn validate(&self) -> Output {
        output_within(self.command(&["validate", "--json", "--pipeline", "pipeline.yaml"]))
    }
}

impl Drop for Bundle {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
        if !self.store.as_os_str().is_empty() {
            let _ = std::fs::remove_dir_all(&self.store);
        }
    }
}

fn rendered(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn result(output: &Output) -> Value {
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .rev()
        .find_map(|line| serde_json::from_str(line).ok())
        .unwrap_or_else(|| panic!("no JSON result: {}", rendered(output)))
}

/// Extract the sensor values committed into CSV part objects stored under `local` store's `objects/`.
#[cfg(feature = "localfs")]
fn local_committed_values(store: &Path) -> Vec<u64> {
    let mut values = Vec::new();
    let objects_dir = store.join("objects");
    if !objects_dir.is_dir() {
        return values;
    }
    let mut entries: Vec<PathBuf> = std::fs::read_dir(&objects_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    entries.sort();
    for path in entries {
        let bytes = std::fs::read(&path).unwrap();
        let text = String::from_utf8_lossy(&bytes);
        if !text.contains("part-00000.csv") {
            continue;
        }
        values.extend(csv_reading_values(&text));
    }
    values.sort();
    values
}

fn csv_reading_values(text: &str) -> Vec<u64> {
    let mut values = Vec::new();
    for line in text.lines() {
        if let Some(start) = line.find("\"\"value\"\":") {
            let rest = &line[start + "\"\"value\"\":".len()..];
            let digits: String = rest.chars().take_while(|ch| ch.is_ascii_digit()).collect();
            if let Ok(value) = digits.parse::<u64>() {
                values.push(value);
            }
        }
    }
    values
}

fn pointer_token(bytes: &[u8]) -> Option<String> {
    let pointer: Value = serde_json::from_slice(bytes).ok()?;
    pointer["cursor_states"]["[null,\"readings\"]"]["value"]["token"]
        .as_str()
        .map(str::to_owned)
}

#[cfg(feature = "localfs")]
fn local_committed_token(store: &Path) -> Option<String> {
    let objects_dir = store.join("objects");
    if !objects_dir.is_dir() {
        return None;
    }
    let marker = b"pipelines/event-feed/commit-pointer.json";
    for entry in std::fs::read_dir(&objects_dir).ok()? {
        let bytes = std::fs::read(entry.ok()?.path()).ok()?;
        if let Some(pos) = bytes
            .windows(marker.len())
            .position(|window| window == marker)
        {
            return pointer_token(&bytes[pos + marker.len()..]);
        }
    }
    None
}

#[cfg(feature = "gcs")]
fn gcs_committed_token(fake: &fake_gcs::FakeGcs, bucket: &str) -> Option<String> {
    fake.objects(bucket)
        .into_iter()
        .find(|(name, _)| name.ends_with("/commit-pointer.json"))
        .and_then(|(_, (_, body))| pointer_token(&body))
}

#[cfg(feature = "s3")]
fn s3_committed_token(fake: &object_doubles::FakeS3, bucket: &str) -> Option<String> {
    fake.keys()
        .into_iter()
        .find(|key| key.ends_with("/commit-pointer.json"))
        .and_then(|key| key.strip_prefix(&format!("{bucket}/")).map(str::to_owned))
        .and_then(|key| fake.get(bucket, &key))
        .and_then(|body| pointer_token(&body))
}

#[cfg(feature = "azure")]
fn azure_committed_token(
    fake: &object_doubles::FakeAzureBlob,
    account: &str,
    container: &str,
) -> Option<String> {
    let prefix = format!("{account}/{container}/");
    fake.keys()
        .into_iter()
        .find(|key| key.ends_with("/commit-pointer.json"))
        .and_then(|key| key.strip_prefix(&prefix).map(str::to_owned))
        .and_then(|blob| fake.get(account, container, &blob))
        .and_then(|body| pointer_token(&body))
}

#[cfg(feature = "localfs")]
#[test]
fn an_event_stream_is_committed_in_batches_over_time() {
    let server = Server::start();
    for id in 1..=3 {
        server.push(id, reading("a", id));
    }
    let bundle = Bundle::local(
        server.port,
        &[
            ("window_seconds: 5", "window_seconds: 1"),
            ("max_duration_seconds: 3600", "max_duration_seconds: 4"),
        ],
    );
    let started = Instant::now();
    let feeder = {
        let script = server.script.clone();
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(1800));
            for id in 4..=6 {
                script.lock().unwrap().events.push((id, reading("b", id)));
            }
        })
    };
    let output = bundle.run("stream-batches-1");
    feeder.join().unwrap();
    let result = result(&output);
    assert_eq!(result["status"], "succeeded", "{}", rendered(&output));
    assert!(
        result["runs"].as_u64().unwrap_or(1) >= 2,
        "events spread over time must commit in several batches: {result}"
    );
    assert_eq!(
        result["run_ids"].as_array().map(Vec::len),
        result["runs"].as_u64().map(|runs| runs as usize),
        "the chain names every run it made: {result}"
    );
    assert!(started.elapsed() < Duration::from_secs(30));
    assert_eq!(local_committed_values(&bundle.store), [1, 2, 3, 4, 5, 6]);
    assert_eq!(local_committed_token(&bundle.store).as_deref(), Some("6"));
    assert!(
        server
            .accept_headers()
            .iter()
            .all(|header| header.eq_ignore_ascii_case("text/event-stream")),
        "event_stream sends Accept: text/event-stream: {:?}",
        server.accept_headers()
    );
}

#[cfg(feature = "localfs")]
#[test]
fn a_dropped_connection_resumes_from_the_committed_position_without_losing_the_tail() {
    let server = Server::start();
    for id in 1..=6 {
        server.push(id, reading("s", id));
    }
    {
        let mut script = server.script.lock().unwrap();
        // Drop after 3 whole events and a partial cut-off 4th event.
        script.drop_after = Some((
            3,
            Some("id: 4\ndata: {\"readings\":[{\"sensor\":\"cut".into()),
        ));
        script.end_after_id = Some(6);
    }
    let bundle = Bundle::local(
        server.port,
        &[
            ("max_records: 500", "max_records: 2"),
            ("window_seconds: 5", "window_seconds: 1"),
            ("max_duration_seconds: 3600", "max_duration_seconds: 10"),
            ("initial_delay_ms: 1000", "initial_delay_ms: 50"),
        ],
    );
    let output = bundle.run("stream-drop-1");
    let result = result(&output);
    assert_eq!(result["status"], "succeeded", "{}", rendered(&output));
    assert_eq!(local_committed_values(&bundle.store), [1, 2, 3, 4, 5, 6]);
    assert_eq!(local_committed_token(&bundle.store).as_deref(), Some("6"));
    let resumed = server.resumed_from();
    assert!(
        resumed.len() >= 2 && resumed[0].is_empty() && resumed[1] == "3",
        "expected reconnect from Last-Event-ID 3 after batch 1 (1,2) and batch 2 (3) committed, got {resumed:?}"
    );
}

#[cfg(feature = "localfs")]
#[test]
fn an_oversized_event_is_refused_without_advancing_the_cursor() {
    let server = Server::start();
    server.push(1, reading("ok", 1));
    server.push(2, reading("ok", 2));
    let bundle = Bundle::local(
        server.port,
        &[
            ("max_records: 500", "max_records: 2"),
            ("window_seconds: 5", "window_seconds: 1"),
            ("max_event_bytes: 262144", "max_event_bytes: 1024"),
            ("max_duration_seconds: 3600", "max_duration_seconds: 2"),
        ],
    );
    let first = bundle.run("stream-oversize-1");
    let first_result = result(&first);
    assert_eq!(first_result["status"], "succeeded", "{}", rendered(&first));
    assert_eq!(local_committed_values(&bundle.store), [1, 2]);
    assert_eq!(local_committed_token(&bundle.store).as_deref(), Some("2"));

    server.push(
        3,
        format!(
            r#"{{"readings":[{{"sensor":"{}","value":3}}]}}"#,
            "x".repeat(2048)
        ),
    );
    let output = bundle.run("stream-oversize-2");
    assert!(
        !output.status.success(),
        "oversized event must fail the run: {}",
        rendered(&output)
    );
    let result = result(&output);
    assert_eq!(
        result["error_code"],
        "execution_failed",
        "{}",
        rendered(&output)
    );
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("RNL-EXECUTION-STREAM-EVENT-TOO-LARGE"),
        "expected RNL-EXECUTION-STREAM-EVENT-TOO-LARGE diagnostic: {}",
        rendered(&output)
    );
    // Batch 1 (events 1 and 2) remains committed; event 3 was refused and did not advance the cursor.
    assert_eq!(local_committed_values(&bundle.store), [1, 2]);
    assert_eq!(local_committed_token(&bundle.store).as_deref(), Some("2"));
}

#[cfg(feature = "localfs")]
#[test]
fn maximum_duration_ends_the_run_with_a_clean_commit() {
    let server = Server::start();
    for id in 1..=3 {
        server.push(id, reading("m", id));
    }
    let bundle = Bundle::local(
        server.port,
        &[
            // Window is much longer than max_duration, so max_duration cuts and commits the batch.
            ("window_seconds: 5", "window_seconds: 60"),
            ("max_duration_seconds: 3600", "max_duration_seconds: 2"),
        ],
    );
    let started = Instant::now();
    let output = bundle.run("stream-max-duration-1");
    let result = result(&output);
    assert_eq!(result["status"], "succeeded", "{}", rendered(&output));
    assert!(
        started.elapsed() < Duration::from_secs(15),
        "run must stop at max_duration, not wait for the 60s window"
    );
    assert_eq!(local_committed_values(&bundle.store), [1, 2, 3]);
    assert_eq!(local_committed_token(&bundle.store).as_deref(), Some("3"));
}

#[cfg(all(unix, feature = "localfs"))]
#[test]
fn a_signal_ends_the_run_and_discards_the_open_batch() {
    use nix::sys::signal::{Signal, kill};
    use nix::unistd::Pid;

    let server = Server::start();
    server.push(1, reading("sig", 1));
    server.push(2, reading("sig", 2));
    let bundle = Bundle::local(
        server.port,
        &[
            ("max_records: 500", "max_records: 2"),
            ("window_seconds: 5", "window_seconds: 30"),
            ("max_duration_seconds: 3600", "max_duration_seconds: 60"),
        ],
    );
    let child = bundle
        .command(&[
            "run",
            "--json",
            "--pipeline",
            "pipeline.yaml",
            "--idempotency-key",
            "stream-sig-1",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn runnel");
    let pid = child.id() as i32;

    // Wait until batch 1 (events 1 and 2) commits its cursor.
    let deadline = Instant::now() + Duration::from_secs(15);
    while local_committed_token(&bundle.store).as_deref() != Some("2") {
        assert!(Instant::now() < deadline, "batch 1 never committed");
        thread::sleep(Duration::from_millis(50));
    }
    // Push event 3 (open batch, waiting on 30s window), let Runnel read it, then send SIGTERM.
    server.push(3, reading("sig", 3));
    thread::sleep(Duration::from_millis(300));
    kill(Pid::from_raw(pid), Signal::SIGTERM).unwrap();

    let output = collect_within(child, CHILD_LIMIT);
    assert!(
        !output.status.success(),
        "signalled run should exit cancelled: {}",
        rendered(&output)
    );
    assert_eq!(local_committed_values(&bundle.store), [1, 2]);
    assert_eq!(local_committed_token(&bundle.store).as_deref(), Some("2"));

    // A follow-up run resumes from Last-Event-ID 2 and commits events 3 and 4 cleanly.
    server.push(4, reading("sig", 4));
    server.script.lock().unwrap().end_after_id = Some(4);
    let rerun = bundle.run("stream-sig-2");
    let rerun_result = result(&rerun);
    assert_eq!(rerun_result["status"], "succeeded", "{}", rendered(&rerun));
    assert_eq!(local_committed_values(&bundle.store), [1, 2, 3, 4]);
    assert_eq!(local_committed_token(&bundle.store).as_deref(), Some("4"));
    assert!(
        server.resumed_from().iter().any(|id| id == "2"),
        "rerun must resume from committed position 2: {:?}",
        server.resumed_from()
    );
}

#[cfg(feature = "localfs")]
#[test]
fn full_refresh_selection_is_refused_for_a_streaming_stream() {
    let server = Server::start();
    let store = std::env::temp_dir().join(format!(
        "runnel-streaming-fullref-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let bundle = Bundle::new(
        server.port,
        &format!(
            "  manifest: local\n  config:\n    path: {}\n    format: csv",
            serde_json::to_string(store.to_str().unwrap()).unwrap()
        ),
        "  write_mode: append\n  schema: {type: object, additionalProperties: true}",
        "full_refresh",
        store,
        &[],
        Vec::new(),
    );
    let output = bundle.validate();
    assert_eq!(
        output.status.code(),
        Some(2),
        "full_refresh on a streaming stream must be refused: {}",
        rendered(&output)
    );
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("RNL-SYNC-MODE-INCOMPATIBLE"),
        "expected RNL-SYNC-MODE-INCOMPATIBLE: {}",
        rendered(&output)
    );
}

#[cfg(feature = "gcs")]
#[test]
fn event_stream_commits_to_gcs_and_destination_failure_does_not_advance_the_cursor() {
    let fake = fake_gcs::FakeGcs::start();
    let server = Server::start();
    for id in 1..=2 {
        server.push(id, reading("g", id));
    }
    let bundle = Bundle::gcs(
        server.port,
        "stream-gcs-bucket",
        &fake.endpoint(),
        &[
            ("max_records: 500", "max_records: 2"),
            ("window_seconds: 5", "window_seconds: 1"),
            ("max_duration_seconds: 3600", "max_duration_seconds: 3"),
        ],
    );
    // Run 1: commits events 1 and 2, then max_duration ends cleanly.
    let first = bundle.run("stream-gcs-1");
    let first_result = result(&first);
    assert_eq!(first_result["status"], "succeeded", "{}", rendered(&first));
    assert_eq!(
        gcs_committed_token(&fake, "stream-gcs-bucket").as_deref(),
        Some("2")
    );

    // Push events 3 and 4, and inject a GCS staging write failure (500) so the stream is read
    // and destination publication fails.
    for id in 3..=4 {
        server.push(id, reading("g", id));
    }
    fake.rules(vec![
        fake_gcs::Rule::new(
            "POST",
            "stream/_runnel/staging/",
            fake_gcs::Action::Status(500),
        )
        .times(10),
    ]);
    let failed = bundle.run("stream-gcs-2");
    assert!(
        !failed.status.success(),
        "destination commit failure must fail the run: {}",
        rendered(&failed)
    );
    // Cursor MUST still be at 2, not 4.
    assert_eq!(
        gcs_committed_token(&fake, "stream-gcs-bucket").as_deref(),
        Some("2")
    );

    // Clear the fault and run again: Runnel resumes from Last-Event-ID 2 and commits 3 and 4.
    fake.rules(Vec::new());
    let recovered = bundle.run("stream-gcs-3");
    let recovered_result = result(&recovered);
    assert_eq!(
        recovered_result["status"],
        "succeeded",
        "{}",
        rendered(&recovered)
    );
    assert_eq!(
        gcs_committed_token(&fake, "stream-gcs-bucket").as_deref(),
        Some("4")
    );
    let mut values = Vec::new();
    for (name, (_, body)) in fake.objects("stream-gcs-bucket") {
        if name.ends_with(".csv") {
            values.extend(csv_reading_values(&String::from_utf8_lossy(&body)));
        }
    }
    values.sort();
    values.dedup();
    assert_eq!(values, [1, 2, 3, 4]);
    assert!(
        server.resumed_from().iter().filter(|id| *id == "2").count() >= 2,
        "both the failed run and the recovered run must resume from position 2: {:?}",
        server.resumed_from()
    );
}

#[cfg(feature = "s3")]
#[test]
fn event_stream_commits_in_batches_to_s3_and_resumes() {
    let fake = object_doubles::FakeS3::start();
    let server = Server::start();
    for id in 1..=2 {
        server.push(id, reading("s3", id));
    }
    let bundle = Bundle::s3(
        server.port,
        "stream-s3-bucket",
        fake.endpoint(),
        &[
            ("max_records: 500", "max_records: 2"),
            ("window_seconds: 5", "window_seconds: 1"),
            ("max_duration_seconds: 3600", "max_duration_seconds: 3"),
        ],
    );
    let first = bundle.run("stream-s3-1");
    let first_result = result(&first);
    assert_eq!(first_result["status"], "succeeded", "{}", rendered(&first));
    assert_eq!(
        s3_committed_token(&fake, "stream-s3-bucket").as_deref(),
        Some("2")
    );

    for id in 3..=4 {
        server.push(id, reading("s3", id));
    }
    let second = bundle.run("stream-s3-2");
    let second_result = result(&second);
    assert_eq!(
        second_result["status"],
        "succeeded",
        "{}",
        rendered(&second)
    );
    assert_eq!(
        s3_committed_token(&fake, "stream-s3-bucket").as_deref(),
        Some("4")
    );
    assert!(
        fake.keys()
            .iter()
            .filter(|k| k.ends_with(".parquet"))
            .count()
            >= 2,
        "S3 must hold committed parquet parts for both batches: {:?}",
        fake.keys()
    );
    assert!(
        server.resumed_from().iter().any(|id| id == "2"),
        "S3 rerun must resume from Last-Event-ID 2: {:?}",
        server.resumed_from()
    );
}

#[cfg(feature = "azure")]
#[test]
fn event_stream_commits_in_batches_to_azure_blob_and_resumes() {
    let fake = object_doubles::FakeAzureBlob::start();
    let server = Server::start();
    for id in 1..=2 {
        server.push(id, reading("az", id));
    }
    let bundle = Bundle::azure(
        server.port,
        "stream-az-container",
        fake.endpoint(),
        &[
            ("max_records: 500", "max_records: 2"),
            ("window_seconds: 5", "window_seconds: 1"),
            ("max_duration_seconds: 3600", "max_duration_seconds: 3"),
        ],
    );
    let first = bundle.run("stream-az-1");
    let first_result = result(&first);
    assert_eq!(first_result["status"], "succeeded", "{}", rendered(&first));
    assert_eq!(
        azure_committed_token(&fake, "devacct", "stream-az-container").as_deref(),
        Some("2")
    );

    for id in 3..=4 {
        server.push(id, reading("az", id));
    }
    let second = bundle.run("stream-az-2");
    let second_result = result(&second);
    assert_eq!(
        second_result["status"],
        "succeeded",
        "{}",
        rendered(&second)
    );
    assert_eq!(
        azure_committed_token(&fake, "devacct", "stream-az-container").as_deref(),
        Some("4")
    );
    assert!(
        fake.keys()
            .iter()
            .filter(|k| k.ends_with(".parquet"))
            .count()
            >= 2,
        "Azure Blob must hold committed parquet parts for both batches: {:?}",
        fake.keys()
    );
    assert!(
        server.resumed_from().iter().any(|id| id == "2"),
        "Azure Blob rerun must resume from Last-Event-ID 2: {:?}",
        server.resumed_from()
    );
}

fn write_chunk(socket: &mut TcpStream, data: &[u8]) -> std::io::Result<()> {
    write!(socket, "{:x}\r\n", data.len())?;
    socket.write_all(data)?;
    socket.write_all(b"\r\n")?;
    socket.flush()
}

fn query_param(head: &str, name: &str) -> String {
    let target = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or("");
    let Some((_, query)) = target.split_once('?') else {
        return String::new();
    };
    query
        .split('&')
        .find_map(|pair| {
            let (k, v) = pair.split_once('=')?;
            (k == name).then(|| v.to_owned())
        })
        .unwrap_or_default()
}

fn ndjson_reading(seq: u64, sensor: &str) -> String {
    format!(r#"{{"seq":{seq},"readings":[{{"sensor":"{sensor}","value":{seq}}}]}}"#)
}

/// Chunked NDJSON server (also supports long-polling mode where each connection waits before
/// returning one item and closing cleanly).
#[derive(Default)]
struct NdjsonScript {
    events: Vec<(u64, String)>,
    drop_after: Option<(usize, Option<String>)>,
    end_after_id: Option<u64>,
    long_poll_delay: Option<Duration>,
    /// Answer this many requests with an empty body that ends cleanly, as a long-polling
    /// endpoint does when nothing happened.
    empty_answers: usize,
    resumed_from: Vec<String>,
}

struct NdjsonServer {
    port: u16,
    script: Arc<Mutex<NdjsonScript>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl NdjsonServer {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let script = Arc::new(Mutex::new(NdjsonScript::default()));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let (script, stop) = (script.clone(), stop.clone());
            thread::spawn(move || {
                let mut workers = Vec::new();
                while !stop.load(Ordering::SeqCst) {
                    let Ok((socket, _)) = listener.accept() else {
                        thread::sleep(Duration::from_millis(5));
                        continue;
                    };
                    let (script, stop) = (script.clone(), stop.clone());
                    workers.push(thread::spawn(move || serve_ndjson(socket, &script, &stop)));
                }
                for worker in workers {
                    let _ = worker.join();
                }
            })
        };
        Self {
            port,
            script,
            stop,
            handle: Some(handle),
        }
    }

    fn push(&self, seq: u64, line: String) {
        self.script.lock().unwrap().events.push((seq, line));
    }

    fn resumed_from(&self) -> Vec<String> {
        self.script.lock().unwrap().resumed_from.clone()
    }
}

impl Drop for NdjsonServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn serve_ndjson(mut socket: TcpStream, script: &Mutex<NdjsonScript>, stop: &AtomicBool) {
    socket.set_nonblocking(false).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut head = Vec::new();
    let mut byte = [0];
    while !head.ends_with(b"\r\n\r\n") && head.len() < 8192 {
        if socket.read_exact(&mut byte).is_err() {
            return;
        }
        head.push(byte[0]);
    }
    let head = String::from_utf8_lossy(&head).into_owned();
    let after = query_param(&head, "after");
    let mut position: u64 = after.parse().unwrap_or(0);
    let (drop_after, end_after_id, long_poll_delay, empty) = {
        let mut script = script.lock().unwrap();
        script.resumed_from.push(after);
        let empty = script.empty_answers > 0;
        script.empty_answers = script.empty_answers.saturating_sub(1);
        (
            script.drop_after.take(),
            script.end_after_id,
            script.long_poll_delay,
            empty,
        )
    };
    if empty {
        let _ = socket.write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n0\r\n\r\n",
        );
        let _ = socket.flush();
        return;
    }
    if let Some(delay) = long_poll_delay {
        thread::sleep(delay);
    }
    if socket
        .write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
        )
        .is_err()
    {
        return;
    }
    let mut sent = 0;
    while !stop.load(Ordering::SeqCst) {
        let next = script
            .lock()
            .unwrap()
            .events
            .iter()
            .find(|(id, _)| *id > position)
            .cloned();
        match next {
            Some((id, line)) => {
                let mut payload = line.into_bytes();
                payload.push(b'\n');
                if write_chunk(&mut socket, &payload).is_err() {
                    return;
                }
                position = id;
                sent += 1;
                if long_poll_delay.is_some() {
                    // Long-poll response: one item delivered, end chunked body cleanly.
                    let _ = socket.write_all(b"0\r\n\r\n");
                    let _ = socket.flush();
                    return;
                }
                if let Some((limit, ref partial)) = drop_after
                    && sent >= limit
                {
                    if let Some(tail) = partial {
                        let _ = write_chunk(&mut socket, tail.as_bytes());
                    }
                    // Drop without final 0-length chunk to simulate mid-stream reset.
                    return;
                }
                if end_after_id.is_some_and(|limit| position >= limit) {
                    let _ = socket.write_all(b"0\r\n\r\n");
                    let _ = socket.flush();
                    return;
                }
            }
            None => {
                if write_chunk(&mut socket, b"\n").is_err() {
                    return;
                }
                thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

#[cfg(feature = "localfs")]
fn custom_local_bundle(port: u16, manifest: &str) -> Bundle {
    let root = std::env::temp_dir().join(format!(
        "runnel-streaming-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let store = std::env::temp_dir().join(format!(
        "runnel-streaming-store-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&store);
    std::fs::create_dir_all(root.join("pipelines")).unwrap();
    std::fs::create_dir_all(root.join("manifests/event-feed")).unwrap();
    std::fs::write(root.join("manifests/event-feed/manifest.yaml"), manifest).unwrap();
    std::fs::write(
        root.join("pipelines/pipeline.yaml"),
        format!(
            "api_version: runnel/v1
kind: pipeline
id: event-feed
source:
  manifest: event-feed
  network:
    allow_hosts: [\"127.0.0.1\"]
    insecure_http_hosts: [\"127.0.0.1:{port}\"]
destination:
  manifest: local
  config:
    path: {}
    format: csv
output:
  write_mode: append
  schema: {{type: object, additionalProperties: true}}
streams:
  - name: readings
    sync_mode: incremental
",
            serde_json::to_string(store.to_str().unwrap()).unwrap()
        ),
    )
    .unwrap();
    Bundle {
        root,
        store,
        env: Vec::new(),
    }
}

#[cfg(feature = "localfs")]
#[test]
fn chunked_ndjson_commits_in_batches_resumes_by_query_parameter_and_handles_drops() {
    let server = NdjsonServer::start();
    for id in 1..=6 {
        server.push(id, ndjson_reading(id, "nd"));
    }
    {
        let mut script = server.script.lock().unwrap();
        script.drop_after = Some((3, Some(r#"{"seq":4,"readings":[{"sensor":"cut"#.into())));
        script.end_after_id = Some(6);
    }
    let manifest = format!(
        "api_version: runnel/v1
kind: manifest
id: event-feed
version: 0.1.0
base_url: http://127.0.0.1:{}/v1/
auth:
  type: none
streams:
  - name: readings
    path: readings/ndjson
    method: GET
    streaming:
      form: ndjson
      records_path: [readings]
      position:
        field: [seq]
        send_as: request_parameter
        name: after
        start: \"0\"
      on_close: finish
      batch:
        max_records: 2
        window_seconds: 1
      max_duration_seconds: 10
      reconnect:
        initial_delay_ms: 50
        max_delay_seconds: 1
        max_attempts: 5
    schema:
      type: object
      properties:
        sensor: {{type: string}}
        value: {{type: number}}
      required: [sensor, value]
",
        server.port
    );
    let bundle = custom_local_bundle(server.port, &manifest);
    let output = bundle.run("stream-ndjson-1");
    let res = result(&output);
    assert_eq!(res["status"], "succeeded", "{}", rendered(&output));
    assert!(
        res["runs"].as_u64().unwrap_or(1) >= 3,
        "chunked NDJSON must commit in several batches: {res}"
    );
    assert_eq!(local_committed_values(&bundle.store), [1, 2, 3, 4, 5, 6]);
    assert_eq!(local_committed_token(&bundle.store).as_deref(), Some("6"));
    let resumed = server.resumed_from();
    assert_eq!(
        resumed,
        ["0", "3"],
        "initial start uses 0, reconnect after drop resumes from committed position 3"
    );
}

#[cfg(feature = "localfs")]
#[test]
fn long_polling_holds_open_until_events_arrive_commits_and_polls_again_with_cursor() {
    let server = NdjsonServer::start();
    server.script.lock().unwrap().long_poll_delay = Some(Duration::from_millis(200));
    for id in 1..=3 {
        server.push(id, ndjson_reading(id, "lp"));
    }
    let manifest = format!(
        "api_version: runnel/v1
kind: manifest
id: event-feed
version: 0.1.0
base_url: http://127.0.0.1:{}/v1/
auth:
  type: none
streams:
  - name: readings
    path: readings/poll
    method: GET
    streaming:
      form: ndjson
      records_path: [readings]
      position:
        field: [seq]
        send_as: request_parameter
        name: after
      on_close: reconnect
      batch:
        max_records: 10
        window_seconds: 1
      max_duration_seconds: 3
      reconnect:
        initial_delay_ms: 20
        max_delay_seconds: 1
        max_attempts: 5
    schema:
      type: object
      properties:
        sensor: {{type: string}}
        value: {{type: number}}
      required: [sensor, value]
",
        server.port
    );
    let bundle = custom_local_bundle(server.port, &manifest);
    let output = bundle.run("stream-longpoll-1");
    let res = result(&output);
    assert_eq!(res["status"], "succeeded", "{}", rendered(&output));
    assert_eq!(local_committed_values(&bundle.store), [1, 2, 3]);
    assert_eq!(local_committed_token(&bundle.store).as_deref(), Some("3"));
    let polls = server.resumed_from();
    assert!(
        polls.len() >= 3 && polls[0].is_empty() && polls[1] == "1" && polls[2] == "2",
        "each long-poll round must advance the query cursor from committed state: {polls:?}"
    );
}

/// The manifest of an NDJSON stream with the given extra `streaming` lines.
#[cfg(feature = "localfs")]
fn ndjson_manifest(port: u16, streaming: &str) -> String {
    format!(
        "api_version: runnel/v1
kind: manifest
id: event-feed
version: 0.1.0
base_url: http://127.0.0.1:{port}/v1/
auth:
  type: none
streams:
  - name: readings
    path: readings/poll
    method: GET
    streaming:
      form: ndjson
      records_path: [readings]
      position:
        field: [seq]
        send_as: request_parameter
        name: after
{streaming}
    schema:
      type: object
      properties:
        sensor: {{type: string}}
        value: {{type: number}}
      required: [sensor, value]
"
    )
}

#[cfg(feature = "localfs")]
#[test]
fn a_long_polling_endpoint_that_answers_empty_again_and_again_does_not_exhaust_the_attempts() {
    let server = NdjsonServer::start();
    server.script.lock().unwrap().empty_answers = 8;
    for id in 1..=3 {
        server.push(id, ndjson_reading(id, "quiet"));
    }
    // Eight empty answers in a row against `max_attempts: 3`: a server that has nothing to say
    // is not a connection that failed.
    let manifest = ndjson_manifest(
        server.port,
        "      on_close: reconnect
      batch:
        max_records: 10
        window_seconds: 1
      max_duration_seconds: 4
      reconnect:
        initial_delay_ms: 20
        max_delay_seconds: 1
        max_attempts: 3",
    );
    let bundle = custom_local_bundle(server.port, &manifest);
    let output = bundle.run("stream-quiet-longpoll-1");
    let res = result(&output);
    assert_eq!(res["status"], "succeeded", "{}", rendered(&output));
    assert_eq!(local_committed_values(&bundle.store), [1, 2, 3]);
    let polls = server.resumed_from();
    assert!(
        polls.len() >= 9,
        "every empty answer opened the next request: {polls:?}"
    );
}

/// A line of three readings, `seq * 10 + 0..3` as their values.
#[cfg(feature = "localfs")]
fn ndjson_three_readings(seq: u64) -> String {
    let readings: Vec<String> = (0..3)
        .map(|k| format!(r#"{{"sensor":"cap","value":{}}}"#, seq * 10 + k))
        .collect();
    format!(r#"{{"seq":{seq},"readings":[{}]}}"#, readings.join(","))
}

#[cfg(feature = "localfs")]
fn with_run_limit(bundle: &Bundle, max_records: u32) {
    let pipeline = bundle.root.join("pipelines/pipeline.yaml");
    let mut text = std::fs::read_to_string(&pipeline).unwrap();
    text.push_str(&format!("limits:\n  max_records: {max_records}\n"));
    std::fs::write(&pipeline, text).unwrap();
}

#[cfg(feature = "localfs")]
#[test]
fn a_run_record_cap_below_the_batch_size_reads_whole_events_over_several_runs() {
    let server = NdjsonServer::start();
    for id in 1..=4 {
        server.push(id, ndjson_three_readings(id));
    }
    server.script.lock().unwrap().end_after_id = Some(4);
    // `limits.max_records: 5` under the default batch of 1000 records and events of 3 records:
    // each run takes one whole event, the next run the next one, and the stream never wedges.
    let manifest = ndjson_manifest(
        server.port,
        "      on_close: finish
      batch:
        window_seconds: 1
      max_duration_seconds: 20
      reconnect:
        initial_delay_ms: 20
        max_delay_seconds: 1
        max_attempts: 3",
    );
    let bundle = custom_local_bundle(server.port, &manifest);
    with_run_limit(&bundle, 5);
    let output = bundle.run("stream-cap-1");
    let res = result(&output);
    assert_eq!(res["status"], "succeeded", "{}", rendered(&output));
    assert_eq!(
        local_committed_values(&bundle.store),
        [10, 11, 12, 20, 21, 22, 30, 31, 32, 40, 41, 42],
        "every event once, whole"
    );
    assert_eq!(local_committed_token(&bundle.store).as_deref(), Some("4"));
}

#[cfg(feature = "localfs")]
#[test]
fn an_event_with_more_records_than_the_run_cap_fails_with_a_named_diagnostic() {
    let server = NdjsonServer::start();
    server.push(1, ndjson_three_readings(1));
    server.script.lock().unwrap().end_after_id = Some(1);
    let manifest = ndjson_manifest(
        server.port,
        "      on_close: finish
      batch:
        window_seconds: 1
      max_duration_seconds: 20
      reconnect:
        initial_delay_ms: 20
        max_delay_seconds: 1
        max_attempts: 3",
    );
    let bundle = custom_local_bundle(server.port, &manifest);
    with_run_limit(&bundle, 2);
    let output = bundle.run("stream-cap-2");
    assert!(!output.status.success(), "{}", rendered(&output));
    assert!(
        rendered(&output).contains("RNL-EXECUTION-STREAM-EVENT-TOO-MANY-RECORDS"),
        "{}",
        rendered(&output)
    );
    assert_eq!(local_committed_token(&bundle.store), None);
}

fn ws_sha1_accept(key: &str) -> String {
    use base64::Engine;
    // RFC 6455 §1.3 SHA-1 over key + GUID.
    let mut input = key.as_bytes().to_vec();
    input.extend_from_slice(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    let bit_len = (input.len() as u64).wrapping_mul(8);
    input.push(0x80);
    while input.len() % 64 != 56 {
        input.push(0);
    }
    input.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in input.as_chunks::<64>().0 {
        let mut w = [0u32; 80];
        for (i, word) in chunk.as_chunks::<4>().0.iter().enumerate() {
            w[i] = u32::from_be_bytes(*word);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = h;
        for (i, &word) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDCu32),
                _ => (b ^ c ^ d, 0xCA62C1D6u32),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(word);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    let mut digest = [0u8; 20];
    for (i, word) in h.iter().enumerate() {
        digest[i * 4..(i + 1) * 4].copy_from_slice(&word.to_be_bytes());
    }
    base64::engine::general_purpose::STANDARD.encode(digest)
}

fn ws_write_server_frame(
    socket: &mut TcpStream,
    fin: bool,
    opcode: u8,
    payload: &[u8],
) -> std::io::Result<()> {
    let mut frame = Vec::with_capacity(10 + payload.len());
    frame.push((if fin { 0x80 } else { 0x00 }) | (opcode & 0x0F));
    if payload.len() <= 125 {
        frame.push(payload.len() as u8);
    } else if payload.len() <= u16::MAX as usize {
        frame.push(126);
        frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    } else {
        frame.push(127);
        frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    }
    frame.extend_from_slice(payload);
    socket.write_all(&frame)?;
    socket.flush()
}

#[derive(Default)]
struct WsScript {
    events: Vec<(u64, String)>,
    drop_after: Option<usize>,
    end_after_id: Option<u64>,
    /// Refuse the handshake with this status.
    refuse_with: Option<u16>,
    resumed_from: Vec<String>,
    pongs_received: usize,
}

struct WsServer {
    port: u16,
    script: Arc<Mutex<WsScript>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl WsServer {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let script = Arc::new(Mutex::new(WsScript::default()));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let (script, stop) = (script.clone(), stop.clone());
            thread::spawn(move || {
                let mut workers = Vec::new();
                while !stop.load(Ordering::SeqCst) {
                    let Ok((socket, _)) = listener.accept() else {
                        thread::sleep(Duration::from_millis(5));
                        continue;
                    };
                    let (script, stop) = (script.clone(), stop.clone());
                    workers.push(thread::spawn(move || serve_ws(socket, &script, &stop)));
                }
                for worker in workers {
                    let _ = worker.join();
                }
            })
        };
        Self {
            port,
            script,
            stop,
            handle: Some(handle),
        }
    }

    fn push(&self, seq: u64, msg: String) {
        self.script.lock().unwrap().events.push((seq, msg));
    }

    fn resumed_from(&self) -> Vec<String> {
        self.script.lock().unwrap().resumed_from.clone()
    }

    fn pongs_received(&self) -> usize {
        self.script.lock().unwrap().pongs_received
    }
}

impl Drop for WsServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn serve_ws(mut socket: TcpStream, script: &Mutex<WsScript>, stop: &AtomicBool) {
    socket.set_nonblocking(false).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut head = Vec::new();
    let mut byte = [0];
    while !head.ends_with(b"\r\n\r\n") && head.len() < 8192 {
        if socket.read_exact(&mut byte).is_err() {
            return;
        }
        head.push(byte[0]);
    }
    let head = String::from_utf8_lossy(&head).into_owned();
    let key = header_value(&head, "sec-websocket-key");
    let resume = header_value(&head, "x-resume-after");
    let mut position: u64 = resume.parse().unwrap_or(0);
    let (drop_after, end_after_id, refuse_with) = {
        let mut script = script.lock().unwrap();
        script.resumed_from.push(resume);
        (
            script.drop_after.take(),
            script.end_after_id,
            script.refuse_with,
        )
    };
    if let Some(status) = refuse_with {
        let _ = socket.write_all(
            format!("HTTP/1.1 {status} Refused\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        );
        return;
    }
    let accept = ws_sha1_accept(&key);
    let response = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: {accept}\r\n\r\n"
    );
    if socket.write_all(response.as_bytes()).is_err() {
        return;
    }
    // Send a Ping frame and read the client's masked Pong reply.
    if ws_write_server_frame(&mut socket, true, 0x9, b"ping").is_err() {
        return;
    }
    let mut pong = [0u8; 10];
    if socket.read_exact(&mut pong).is_ok() && (pong[0] & 0x0F) == 0xA && (pong[1] & 0x80) != 0 {
        let mask = &pong[2..6];
        let payload: Vec<u8> = pong[6..10]
            .iter()
            .enumerate()
            .map(|(i, b)| b ^ mask[i & 3])
            .collect();
        if payload == b"ping" {
            script.lock().unwrap().pongs_received += 1;
        }
    }
    let mut sent = 0;
    while !stop.load(Ordering::SeqCst) {
        let next = script
            .lock()
            .unwrap()
            .events
            .iter()
            .find(|(id, _)| *id > position)
            .cloned();
        match next {
            Some((id, msg)) => {
                // Deliver event 2 as two fragmented frames to exercise RFC 6455 continuation.
                let bytes = msg.as_bytes();
                let write_res = if id == 2 && bytes.len() > 10 {
                    let mid = bytes.len() / 2;
                    ws_write_server_frame(&mut socket, false, 0x1, &bytes[..mid])
                        .and_then(|()| ws_write_server_frame(&mut socket, true, 0x0, &bytes[mid..]))
                } else {
                    ws_write_server_frame(&mut socket, true, 0x1, bytes)
                };
                if write_res.is_err() {
                    return;
                }
                position = id;
                sent += 1;
                if drop_after.is_some_and(|limit| sent >= limit) {
                    // Drop TCP without a Close frame to force reconnect from committed cursor.
                    return;
                }
                if end_after_id.is_some_and(|limit| position >= limit) {
                    let _ = ws_write_server_frame(&mut socket, true, 0x8, &[]);
                    return;
                }
            }
            None => {
                thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

#[cfg(feature = "localfs")]
#[test]
fn websocket_commits_in_batches_answers_pings_and_resumes_after_drop() {
    let server = WsServer::start();
    for id in 1..=6 {
        server.push(id, ndjson_reading(id, "ws"));
    }
    {
        let mut script = server.script.lock().unwrap();
        script.drop_after = Some(3);
        script.end_after_id = Some(6);
    }
    let manifest = format!(
        "api_version: runnel/v1
kind: manifest
id: event-feed
version: 0.1.0
base_url: http://127.0.0.1:{}/v1/
auth:
  type: none
streams:
  - name: readings
    path: readings/ws
    method: GET
    streaming:
      form: websocket
      records_path: [readings]
      position:
        field: [seq]
        send_as: header
        name: X-Resume-After
      on_close: finish
      batch:
        max_records: 2
        window_seconds: 1
      max_duration_seconds: 10
      reconnect:
        initial_delay_ms: 50
        max_delay_seconds: 1
        max_attempts: 5
    schema:
      type: object
      properties:
        sensor: {{type: string}}
        value: {{type: number}}
      required: [sensor, value]
",
        server.port
    );
    let bundle = custom_local_bundle(server.port, &manifest);
    let output = bundle.run("stream-ws-1");
    let res = result(&output);
    assert_eq!(res["status"], "succeeded", "{}", rendered(&output));
    assert!(
        res["runs"].as_u64().unwrap_or(1) >= 3,
        "WebSocket must commit in several batches: {res}"
    );
    assert_eq!(local_committed_values(&bundle.store), [1, 2, 3, 4, 5, 6]);
    assert_eq!(local_committed_token(&bundle.store).as_deref(), Some("6"));
    assert_eq!(
        server.resumed_from(),
        ["", "3"],
        "WebSocket must reconnect with X-Resume-After: 3 after batch 1 (1,2) and batch 2 (3)"
    );
    assert!(
        server.pongs_received() >= 2,
        "WebSocket client must answer Ping with masked Pong on each connection, got {}",
        server.pongs_received()
    );
}

#[cfg(feature = "localfs")]
fn ws_manifest(port: u16) -> String {
    format!(
        "api_version: runnel/v1
kind: manifest
id: event-feed
version: 0.1.0
base_url: http://127.0.0.1:{port}/v1/
auth:
  type: none
streams:
  - name: readings
    path: readings/ws
    method: GET
    streaming:
      form: websocket
      records_path: [readings]
      position:
        field: [seq]
        send_as: header
        name: X-Resume-After
      batch:
        max_records: 2
        window_seconds: 1
      max_duration_seconds: 5
      reconnect:
        initial_delay_ms: 50
        max_delay_seconds: 1
        max_attempts: 5
    schema:
      type: object
      properties:
        sensor: {{type: string}}
        value: {{type: number}}
      required: [sensor, value]
"
    )
}

#[cfg(feature = "localfs")]
#[test]
fn websocket_plain_text_is_refused_for_a_host_the_pipeline_does_not_list() {
    let server = WsServer::start();
    server.push(1, ndjson_reading(1, "ws"));
    let bundle = custom_local_bundle(server.port, &ws_manifest(server.port));
    let pipeline = bundle.root.join("pipelines/pipeline.yaml");
    let text = std::fs::read_to_string(&pipeline).unwrap();
    let without = text
        .lines()
        .filter(|line| !line.contains("insecure_http_hosts"))
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(&pipeline, without).unwrap();
    let output = bundle.run("stream-ws-plain-1");
    assert!(!output.status.success(), "{}", rendered(&output));
    assert!(
        rendered(&output).contains("RNL-EGRESS-INSECURE-HTTP-HOST-NOT-LISTED"),
        "{}",
        rendered(&output)
    );
    assert!(server.resumed_from().is_empty(), "no handshake was sent");
}

#[cfg(feature = "localfs")]
#[test]
fn a_websocket_401_with_no_credential_to_refresh_fails_the_run_after_one_handshake() {
    let server = WsServer::start();
    server.push(1, ndjson_reading(1, "ws"));
    server.script.lock().unwrap().refuse_with = Some(401);
    let bundle = custom_local_bundle(server.port, &ws_manifest(server.port));
    let output = bundle.run("stream-ws-401-1");
    assert!(!output.status.success(), "{}", rendered(&output));
    assert_eq!(
        server.resumed_from().len(),
        1,
        "a refused credential is not retried like a lost connection"
    );
    assert_eq!(local_committed_token(&bundle.store), None);
}

#[cfg(feature = "localfs")]
#[test]
fn websocket_refuses_oversized_message_without_advancing_cursor() {
    let server = WsServer::start();
    server.push(1, ndjson_reading(1, "ws"));
    server.push(2, ndjson_reading(2, "ws"));
    let manifest = format!(
        "api_version: runnel/v1
kind: manifest
id: event-feed
version: 0.1.0
base_url: http://127.0.0.1:{}/v1/
auth:
  type: none
streams:
  - name: readings
    path: readings/ws
    method: GET
    streaming:
      form: websocket
      records_path: [readings]
      position:
        field: [seq]
        send_as: header
        name: X-Resume-After
      batch:
        max_records: 2
        window_seconds: 1
      max_event_bytes: 1024
      max_duration_seconds: 2
      reconnect:
        initial_delay_ms: 50
        max_delay_seconds: 1
        max_attempts: 5
    schema:
      type: object
      properties:
        sensor: {{type: string}}
        value: {{type: number}}
      required: [sensor, value]
",
        server.port
    );
    let bundle = custom_local_bundle(server.port, &manifest);
    let first = bundle.run("stream-ws-oversize-1");
    assert_eq!(
        result(&first)["status"],
        "succeeded",
        "{}",
        rendered(&first)
    );
    assert_eq!(local_committed_token(&bundle.store).as_deref(), Some("2"));

    server.push(
        3,
        format!(
            r#"{{"seq":3,"readings":[{{"sensor":"{}","value":3}}]}}"#,
            "x".repeat(2048)
        ),
    );
    let second = bundle.run("stream-ws-oversize-2");
    assert!(!second.status.success(), "{}", rendered(&second));
    assert!(
        String::from_utf8_lossy(&second.stderr).contains("RNL-EXECUTION-STREAM-EVENT-TOO-LARGE"),
        "expected RNL-EXECUTION-STREAM-EVENT-TOO-LARGE: {}",
        rendered(&second)
    );
    assert_eq!(local_committed_values(&bundle.store), [1, 2]);
    assert_eq!(local_committed_token(&bundle.store).as_deref(), Some("2"));
}

/// The replacements that declare `min_records: 2` as the manifest stream's default and cut a
/// micro-batch every two records, so five events make the batches 2, 2 and 1.
#[cfg(feature = "localfs")]
fn two_records_per_batch(on_fail: &str) -> Vec<(&'static str, String)> {
    vec![
        (
            "    streaming:\n",
            format!(
                "    quality:\n      min_records:\n        count: 2\n        on_fail: {on_fail}\n    streaming:\n"
            ),
        ),
        ("max_records: 500", "max_records: 2".to_owned()),
        ("window_seconds: 5", "window_seconds: 1".to_owned()),
        (
            "max_duration_seconds: 3600",
            "max_duration_seconds: 10".to_owned(),
        ),
    ]
}

/// The results of the `runnel_quality_checks` events a run wrote, one list per micro-batch.
#[cfg(feature = "localfs")]
fn quality_events(output: &Output) -> Vec<Vec<(String, String)>> {
    String::from_utf8_lossy(&output.stderr)
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|event| event["event"] == "runnel_quality_checks")
        .map(|event| {
            event["quality"]["results"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|result| {
                    (
                        result["check"].as_str().unwrap_or("").to_owned(),
                        result["status"].as_str().unwrap_or("").to_owned(),
                    )
                })
                .collect()
        })
        .collect()
}

#[cfg(feature = "localfs")]
fn quality_bundle(server: &Server, on_fail: &str) -> Bundle {
    for id in 1..=5 {
        server.push(id, reading("q", id));
    }
    server.script.lock().unwrap().end_after_id = Some(5);
    let replacements = two_records_per_batch(on_fail);
    let borrowed: Vec<(&str, &str)> = replacements
        .iter()
        .map(|(from, to)| (*from, to.as_str()))
        .collect();
    Bundle::local(server.port, &borrowed)
}

/// Each micro-batch is a commit unit: the batches that meet `min_records` commit, and the short
/// last one stops with the quality code, leaving the cursor at the last committed batch.
#[cfg(feature = "localfs")]
#[test]
fn a_check_judges_each_micro_batch_and_a_failed_one_leaves_the_earlier_batches_committed() {
    let server = Server::start();
    let bundle = quality_bundle(&server, "fail");
    let output = bundle.run("stream-quality-fail-1");
    assert_eq!(output.status.code(), Some(3), "{}", rendered(&output));
    assert!(
        rendered(&output).contains("RNL-QUALITY-CHECK-FAILED"),
        "{}",
        rendered(&output)
    );
    assert_eq!(local_committed_values(&bundle.store), [1, 2, 3, 4]);
    assert_eq!(local_committed_token(&bundle.store).as_deref(), Some("4"));
    let events = quality_events(&output);
    assert_eq!(
        events.last().map(Vec::as_slice),
        Some(&[("min_records".to_owned(), "fail".to_owned())][..]),
        "{events:?}"
    );
    assert!(events.len() >= 3, "one event per micro-batch: {events:?}");
}

/// With `on_fail: warn` the short batch is recorded and committed as well.
#[cfg(feature = "localfs")]
#[test]
fn a_warning_on_a_micro_batch_is_recorded_and_the_batch_commits() {
    let server = Server::start();
    let bundle = quality_bundle(&server, "warn");
    let output = bundle.run("stream-quality-warn-1");
    assert_eq!(
        result(&output)["status"],
        "succeeded",
        "{}",
        rendered(&output)
    );
    assert_eq!(local_committed_values(&bundle.store), [1, 2, 3, 4, 5]);
    assert_eq!(local_committed_token(&bundle.store).as_deref(), Some("5"));
    // Two batches of two records pass. The batch of one record warns, and so does the run after
    // it that finds nothing new: its commit unit holds no record.
    let events = quality_events(&output);
    let status = |batch: usize| events[batch][0].1.as_str();
    assert!(events.len() >= 3, "{events:?}");
    assert_eq!((status(0), status(1), status(2)), ("pass", "pass", "warn"));
}

/// A run killed with SIGKILL between the moment a micro-batch is staged at the destination and
/// the moment its commit (the rows and the position together) completes.
///
/// The hook is the test-only `RUNNEL_TEST_HOLD_AT=after_upload:2`: the run stages the first
/// batch and commits it, stages the second batch and then waits, so the test kills a process
/// that sits exactly between the staging and the commit of its second batch. What the test
/// pins down about the delivery guarantee:
///
/// * what is durable right after the kill is the first batch's rows and its position, and
///   the staged second batch is in no view and in no position;
/// * a restart, once the dead run's lease is over, reads on from the committed position, so
///   the batch that was staged and not committed is read again;
/// * the destination then holds every row of the stream. A row may arrive again (delivery is
///   at-least-once), and only rows of the uncommitted batch may; a deduplicating destination
///   keeps one row for each key;
/// * the position never moves past data that is not in the view;
/// * the part that was staged and never committed stays unreferenced until the destination's
///   collector (`runnel-ops gc`) removes it, and removing it changes nothing a reader sees.
#[cfg(all(unix, feature = "localfs"))]
mod killed_between_staging_and_commit {
    use super::{Bundle, NEXT, Server, reading, rendered, result};
    use std::{
        collections::BTreeSet,
        io::{BufRead, BufReader, Read},
        os::unix::process::ExitStatusExt,
        process::{Child, Stdio},
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        thread,
        time::{Duration, Instant},
    };

    use chrono::Utc;
    use runnel_core::commit::{
        CommitControlPort, ObjectRef, StagedListing, ViewCursor, hidden_area, pointer_path,
        read_view_increment,
    };
    use runnel_core::execution::DestinationFormat;
    use runnel_local::{LocalObjectStore, LocalStagingGarbage, LocalStagingGcOptions};
    use serde_json::Value;

    const PIPELINE: &str = "event-feed";
    const STREAM: &str = "readings";
    const TIMEOUT: Duration = Duration::from_secs(30);
    /// The process waits after the second staged part: the first batch is committed by then.
    const HOLD: &str = "after_upload:2";
    /// The 90 s lease of a dead run, the 2 s of clock skew the store tolerates, and room to spare.
    const LEASE_WAIT: Duration = Duration::from_secs(100);
    /// Six events of one record each, two to a batch: batches (1, 2), (3, 4) and (5, 6).
    const EVENTS: u64 = 6;

    type Row = (String, u64);

    fn bundle(port: u16, deduped: bool) -> Bundle {
        let store = std::env::temp_dir().join(format!(
            "runnel-streaming-kill-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&store);
        let mut streaming = vec![
            ("max_records: 500", "max_records: 2"),
            ("window_seconds: 5", "window_seconds: 30"),
            ("max_duration_seconds: 3600", "max_duration_seconds: 60"),
        ];
        if deduped {
            streaming.push((
                "    method: GET\n    streaming:",
                "    method: GET\n    primary_key: [sensor]\n    streaming:",
            ));
        }
        let write_mode = if deduped { "append_deduped" } else { "append" };
        Bundle::new(
            port,
            &format!(
                "  manifest: local\n  config:\n    path: {}\n    format: parquet",
                serde_json::to_string(store.to_str().unwrap()).unwrap()
            ),
            &format!(
                "  write_mode: {write_mode}\n  schema: {{type: object, properties: {{sensor: {{type: string}}, value: {{type: number}}}}}}"
            ),
            "incremental",
            store,
            &streaming,
            Vec::new(),
        )
    }

    /// A `runnel run` that waits at the hook, with both pipes read so that it never blocks on them.
    struct Held {
        child: Child,
        held: Arc<AtomicBool>,
        stdout: thread::JoinHandle<String>,
        stderr: thread::JoinHandle<String>,
    }

    fn spawn_held(bundle: &Bundle, key: &str) -> Held {
        let mut child = bundle
            .command(&[
                "run",
                "--json",
                "--pipeline",
                "pipeline.yaml",
                "--idempotency-key",
                key,
            ])
            .env("RUNNEL_TEST_HOLD_AT", HOLD)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn runnel");
        let mut stdout = child.stdout.take().expect("piped stdout");
        let stdout = thread::spawn(move || {
            let mut text = String::new();
            let _ = stdout.read_to_string(&mut text);
            text
        });
        let stderr = child.stderr.take().expect("piped stderr");
        let held = Arc::new(AtomicBool::new(false));
        let flag = held.clone();
        let stderr = thread::spawn(move || {
            let mut text = String::new();
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if line.contains("runnel_test_hold") {
                    flag.store(true, Ordering::SeqCst);
                }
                text.push_str(&line);
                text.push('\n');
            }
            text
        });
        Held {
            child,
            held,
            stdout,
            stderr,
        }
    }

    impl Held {
        /// Wait until the process reports that it stands between staging and commit.
        fn wait_until_held(&mut self) {
            let deadline = Instant::now() + Duration::from_secs(60);
            while !self.held.load(Ordering::SeqCst) {
                if let Some(status) = self.child.try_wait().expect("poll runnel") {
                    let err = std::mem::replace(&mut self.stderr, thread::spawn(String::new));
                    panic!(
                        "the run ended ({status}) before it reached the hook: {}",
                        err.join().unwrap_or_default()
                    );
                }
                if Instant::now() >= deadline {
                    let _ = self.child.kill();
                    let _ = self.child.wait();
                    panic!("the run never reached the hook");
                }
                thread::sleep(Duration::from_millis(20));
            }
        }

        /// SIGKILL the process; returns when it was gone.
        fn kill(mut self) -> Instant {
            self.child.kill().expect("kill the run");
            let status = self.child.wait().expect("wait for the killed run");
            let killed_at = Instant::now();
            let (out, err) = (
                self.stdout.join().unwrap_or_default(),
                self.stderr.join().unwrap_or_default(),
            );
            assert_eq!(
                status.signal(),
                Some(9),
                "the run ended by SIGKILL, not by itself: {status:?}\n{out}\n{err}"
            );
            killed_at
        }
    }

    fn open(bundle: &Bundle) -> LocalObjectStore {
        LocalObjectStore::open_existing(bundle.store.clone()).expect("open the store")
    }

    /// The commit pointer: the cursor, the lease and the references to the committed parts.
    fn pointer(bundle: &Bundle) -> Value {
        let observed = open(bundle)
            .read(&pointer_path(PIPELINE), TIMEOUT)
            .expect("read the pointer")
            .expect("a commit pointer");
        serde_json::from_slice(&observed.bytes).expect("the pointer is JSON")
    }

    fn token(pointer: &Value) -> Option<String> {
        pointer["cursor_states"]["[null,\"readings\"]"]["value"]["token"]
            .as_str()
            .map(str::to_owned)
    }

    fn pair(row: &Value) -> Row {
        (
            row["sensor"]
                .as_str()
                .unwrap_or_else(|| panic!("no sensor in {row}"))
                .to_owned(),
            row["value"]
                .as_f64()
                .unwrap_or_else(|| panic!("no value in {row}")) as u64,
        )
    }

    /// Every row of the committed view, decoded as a reader of the destination decodes it, sorted.
    fn view(bundle: &Bundle) -> Vec<Row> {
        let mut store = open(bundle);
        let key = serde_json::to_string(&(None::<&str>, STREAM)).unwrap();
        let mut rows = Vec::new();
        let _: Option<_> = read_view_increment(
            &mut store,
            PIPELINE,
            &key,
            TIMEOUT,
            None::<&ViewCursor>,
            |store, identity, batch: &[ObjectRef]| {
                let schema = runnel_core::commit::read_schema_document(
                    store,
                    PIPELINE,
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
        let mut rows: Vec<Row> = rows.iter().map(pair).collect();
        rows.sort();
        rows
    }

    fn paths_named(value: &Value, found: &mut BTreeSet<String>) {
        match value {
            Value::Object(map) => {
                for (key, value) in map {
                    match value.as_str() {
                        Some(path) if key == "path" => {
                            found.insert(path.to_owned());
                        }
                        _ => paths_named(value, found),
                    }
                }
            }
            Value::Array(list) => list.iter().for_each(|value| paths_named(value, found)),
            _ => {}
        }
    }

    /// The staged parts of the pipeline that no committed view and no history entry names.
    fn unreferenced(bundle: &Bundle) -> Vec<String> {
        let pointer = pointer(bundle);
        let mut referenced = BTreeSet::new();
        paths_named(&pointer["streams"], &mut referenced);
        paths_named(&pointer["history"], &mut referenced);
        let prefix = format!("{}/{PIPELINE}/", hidden_area::staging_root(""));
        open(bundle)
            .list(&prefix, TIMEOUT)
            .expect("list the staged parts")
            .into_iter()
            .map(|object| object.path)
            .filter(|path| !referenced.contains(path))
            .collect()
    }

    /// The rows of one staged part.
    fn rows_of(bundle: &Bundle, path: &str) -> Vec<Row> {
        let observed = open(bundle)
            .read(path, TIMEOUT)
            .expect("read the staged part")
            .expect("the staged part exists");
        let mut rows: Vec<Row> =
            runnel_formats::decode_parquet_records(&observed.bytes, 64 << 20, 1_000_000)
                .expect("a staged part is Parquet")
                .iter()
                .map(pair)
                .collect();
        rows.sort();
        rows
    }

    /// What `runnel-ops gc` does to the staged parts of a local destination, a day from now with
    /// the one hour minimum age, so that every part of an ended run is old enough.
    fn collect(bundle: &Bundle, delete: bool) -> LocalStagingGarbage {
        let mut store = LocalObjectStore::open_existing_writable(bundle.store.clone())
            .expect("open the store for writing")
            .expect("a store");
        store
            .collect_staging_garbage(
                PIPELINE,
                Utc::now() + chrono::Duration::days(1),
                &LocalStagingGcOptions {
                    min_age: Duration::from_secs(3600),
                    delete,
                    timeout: TIMEOUT,
                    max_listed_objects: 10_000,
                    cancellation: None,
                },
            )
            .expect("collect the staged parts")
    }

    fn paths(listed: &[StagedListing]) -> BTreeSet<String> {
        listed.iter().map(|object| object.path.clone()).collect()
    }

    fn expected(range: std::ops::RangeInclusive<u64>) -> Vec<Row> {
        range.map(|id| (format!("s{id}"), id)).collect()
    }

    fn story(deduped: bool) {
        let server = Server::start();
        for id in 1..=EVENTS {
            server.push(id, reading(&format!("s{id}"), id));
        }
        server.script.lock().unwrap().end_after_id = Some(EVENTS);
        let bundle = bundle(server.port, deduped);
        let context = if deduped { "append_deduped" } else { "append" };

        // Run A stages and commits batch (1, 2), stages batch (3, 4) and waits; it is killed there.
        let mut run = spawn_held(&bundle, "kill-a");
        run.wait_until_held();
        let killed_at = run.kill();

        // Durable now: batch (1, 2) with its position, and the dead run's lease. The staged
        // batch is in no view and in no position.
        let killed = pointer(&bundle);
        assert_eq!(token(&killed).as_deref(), Some("2"), "{context}: {killed}");
        assert!(
            !killed["active_run"].is_null(),
            "{context}: the dead run holds its lease: {killed}"
        );
        assert_eq!(view(&bundle), expected(1..=2), "{context}");
        let orphans = unreferenced(&bundle);
        assert_eq!(orphans.len(), 1, "{context}: {orphans:?}");
        let staged_rows = rows_of(&bundle, &orphans[0]);
        for row in expected(3..=4) {
            assert!(
                staged_rows.contains(&row),
                "{context}: the staged part holds the uncommitted batch: {staged_rows:?}"
            );
        }
        if !deduped {
            assert_eq!(staged_rows, expected(3..=4), "{context}");
        }

        // A restart while the lease lasts is refused and moves nothing.
        let early = bundle.run("restart-early");
        assert!(!early.status.success(), "{context}: {}", rendered(&early));
        assert!(
            rendered(&early).contains("pipeline_active"),
            "{context}: {}",
            rendered(&early)
        );
        assert_eq!(token(&pointer(&bundle)).as_deref(), Some("2"), "{context}");
        assert_eq!(view(&bundle), expected(1..=2), "{context}");

        // The restart, once the lease is over, reads on from the committed position.
        if let Some(left) = (killed_at + LEASE_WAIT).checked_duration_since(Instant::now()) {
            thread::sleep(left);
        }
        let restart = bundle.run("restart-b");
        assert_eq!(
            result(&restart)["status"],
            "succeeded",
            "{context}: {}",
            rendered(&restart)
        );
        let resumed = server.resumed_from();
        assert_eq!(
            resumed.get(1).map(String::as_str),
            Some("2"),
            "{context}: the restart resumes from the committed position, not past the uncommitted batch: {resumed:?}"
        );

        let done = pointer(&bundle);
        assert_eq!(
            token(&done).as_deref(),
            Some(EVENTS.to_string().as_str()),
            "{context}: {done}"
        );
        assert!(done["active_run"].is_null(), "{context}: {done}");
        let rows = view(&bundle);
        let all = expected(1..=EVENTS);
        // No committed row is missing and nothing else appears.
        assert_eq!(
            rows.iter().cloned().collect::<BTreeSet<_>>(),
            all.iter().cloned().collect::<BTreeSet<_>>(),
            "{context}: {rows:?}"
        );
        // A row may arrive again, and only a row of the batch that was not committed.
        for row in &rows {
            let copies = rows.iter().filter(|other| *other == row).count();
            assert!(
                copies == 1 || expected(3..=4).contains(row),
                "{context}: {row:?} appears {copies} times: {rows:?}"
            );
        }
        // The batch that was staged and not committed is neither lost nor repeated: its rows
        // were not in the view when it was read again.
        assert_eq!(rows, all, "{context}");

        // A further run finds nothing new and changes nothing.
        let idle = bundle.run("restart-c");
        assert_eq!(
            result(&idle)["status"],
            "succeeded",
            "{context}: {}",
            rendered(&idle)
        );
        assert_eq!(view(&bundle), all, "{context}");
        assert_eq!(
            token(&pointer(&bundle)).as_deref(),
            Some(EVENTS.to_string().as_str()),
            "{context}"
        );

        // The killed batch's part is still staged and referenced by nothing; the collector
        // finds it, removes it, and no reader sees a difference.
        let left = unreferenced(&bundle);
        assert!(left.contains(&orphans[0]), "{context}: {left:?}");
        let found = collect(&bundle, false);
        assert!(
            paths(&found.found).contains(&orphans[0]),
            "{context}: {found:?}"
        );
        assert_eq!(
            paths(&found.found),
            left.iter().cloned().collect(),
            "{context}: the collector finds what no view or history names"
        );
        let deleted = collect(&bundle, true);
        assert_eq!(paths(&deleted.deleted), paths(&found.found), "{context}");
        assert!(
            deleted.failed.is_empty() && deleted.skipped.is_empty(),
            "{context}: {deleted:?}"
        );
        assert!(unreferenced(&bundle).is_empty(), "{context}");
        assert!(collect(&bundle, false).found.is_empty(), "{context}");
        assert_eq!(view(&bundle), all, "{context}");
    }

    #[test]
    #[ignore = "full profile: waits for the 90 s lease of the killed run"]
    fn full_a_kill_between_staging_and_commit_leaves_no_committed_row_missing() {
        story(false);
    }

    #[test]
    #[ignore = "full profile: waits for the 90 s lease of the killed run"]
    fn full_a_kill_between_staging_and_commit_converges_under_deduplication() {
        story(true);
    }
}

/// Every form that reads from a server (server-sent events, newline-delimited JSON, long polling
/// and WebSocket) run through `runnel run` into a local destination that writes Avro, and judged
/// against the output contract and the schema drift policy of a batch run. The webhook and the
/// gRPC forms have the same control-column test in their own files.
///
/// What a test here pins down:
///
/// * the six `_runnel_*` columns are in each part with the names and the types of the contract
///   (`runnel_core::output_contract`), and each row holds a value in each of them;
/// * the control store records the current contract version, and so does the header of each part;
/// * under `append_deduped` a replay of the same messages leaves one row per key;
/// * a new field is applied and reported with the code of a batch run, a type change that loses
///   data is refused with `RNL-SCHEMA-DRIFT-BREAKING` before anything is committed, and the stream
///   goes on when the schema is declared again.
#[cfg(feature = "localfs")]
mod output_contract_conformance {
    use super::{
        Bundle, EXAMPLE, NEXT, NdjsonServer, Server, WsServer, ndjson_manifest, ndjson_reading,
        output_contract_check as check, output_within, reading, rendered, result, ws_manifest,
    };
    use serde_json::Value;
    use std::{process::Output, sync::atomic::Ordering, time::Duration};

    const PIPELINE: &str = "event-feed";
    /// The schema the destination declares: two typed columns.
    const TYPED: &str =
        "{type: object, properties: {sensor: {type: string}, value: {type: number}}}";
    /// The same with a column added.
    const WITH_REGION: &str = "{type: object, properties: {sensor: {type: string}, value: {type: number}, region: {type: string}}}";
    /// A column that changes from `number` to `integer`, which loses data.
    const VALUE_AS_INTEGER: &str = "{type: object, properties: {sensor: {type: string}, value: {type: integer}, region: {type: string}}}";

    /// The two settings of a manifest that make an NDJSON run end by itself.
    const NDJSON_SESSION: &str = "      on_close: finish
      batch:
        max_records: 2
        window_seconds: 1
      max_duration_seconds: 10
      reconnect:
        initial_delay_ms: 50
        max_delay_seconds: 1
        max_attempts: 5";

    /// The same, for a long-polling endpoint: each answer commits, the next request opens at once.
    const LONG_POLL_SESSION: &str = "      on_close: reconnect
      batch:
        max_records: 10
        window_seconds: 1
      max_duration_seconds: 3
      reconnect:
        initial_delay_ms: 20
        max_delay_seconds: 1
        max_attempts: 5";

    /// A bundle that writes Avro to a local directory, and whose output document the test can
    /// declare again between two runs, as an operator edits a pipeline.
    struct Flow {
        bundle: Bundle,
        port: u16,
    }

    impl Flow {
        fn new(port: u16, manifest: &str, write_mode: &str, schema: &str) -> Self {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let root = std::env::temp_dir().join(format!(
                "runnel-streaming-contract-{}-{id}",
                std::process::id()
            ));
            let store = std::env::temp_dir().join(format!(
                "runnel-streaming-contract-store-{}-{id}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&root);
            let _ = std::fs::remove_dir_all(&store);
            std::fs::create_dir_all(root.join("pipelines")).unwrap();
            std::fs::create_dir_all(root.join("manifests/event-feed")).unwrap();
            std::fs::write(root.join("manifests/event-feed/manifest.yaml"), manifest).unwrap();
            let flow = Self {
                bundle: Bundle {
                    root,
                    store,
                    env: Vec::new(),
                },
                port,
            };
            flow.declare(write_mode, schema);
            flow
        }

        /// Write the pipeline with `write_mode` and the output `schema` (a YAML mapping).
        fn declare(&self, write_mode: &str, schema: &str) {
            let store = serde_json::to_string(self.bundle.store.to_str().unwrap()).unwrap();
            std::fs::write(
                self.bundle.root.join("pipelines/pipeline.yaml"),
                format!(
                    "api_version: runnel/v1
kind: pipeline
id: {PIPELINE}
source:
  manifest: event-feed
  network:
    allow_hosts: [\"127.0.0.1\"]
    insecure_http_hosts: [\"127.0.0.1:{port}\"]
destination:
  manifest: local
  config:
    path: {store}
    format: avro
output:
  write_mode: {write_mode}
  schema: {schema}
streams:
  - name: readings
    sync_mode: incremental
",
                    port = self.port
                ),
            )
            .unwrap();
        }

        /// `runnel run --json` of the pipeline, with its own idempotency key.
        fn run(&self, key: &str) -> Output {
            self.bundle.run(key)
        }

        fn stream() -> String {
            check::stream_key("readings")
        }

        fn token(&self) -> Option<String> {
            check::committed_token(&self.bundle.store, PIPELINE, &Self::stream())
        }

        fn rows(&self) -> Vec<Value> {
            check::view_rows(&self.bundle.store, PIPELINE, &Self::stream())
        }

        /// The rows, judged against the output contract.
        fn judged_rows(&self) -> Vec<Value> {
            check::assert_output_contract(&self.bundle.store, PIPELINE, &Self::stream())
        }
    }

    /// The example manifest of the event stream, pointed at the test server and made quick. With
    /// `keyed`, the stream declares `sensor` as its primary key.
    fn sse_manifest(port: u16, keyed: bool) -> String {
        let manifest = EXAMPLE
            .replace(
                "https://events.example.com/v1/",
                &format!("http://127.0.0.1:{port}/v1/"),
            )
            .replace("window_seconds: 5", "window_seconds: 1")
            .replace("max_duration_seconds: 3600", "max_duration_seconds: 30")
            .replace("initial_delay_ms: 1000", "initial_delay_ms: 50");
        if !keyed {
            return manifest;
        }
        let with_key = manifest.replace(
            "    method: GET\n    streaming:",
            "    method: GET\n    primary_key: [sensor]\n    streaming:",
        );
        assert_ne!(
            with_key, manifest,
            "the example has no stream to give a key"
        );
        with_key
    }

    /// The server ends the stream once it has sent the event `id`.
    fn end_at(server: &Server, id: u64) {
        server.script.lock().unwrap().end_after_id = Some(id);
    }

    fn succeeded(output: &Output) {
        assert!(output.status.success(), "{}", rendered(output));
        assert_eq!(
            result(output)["status"],
            "succeeded",
            "{}",
            rendered(output)
        );
    }

    /// The schema drift diagnostics a refused run printed, one JSON line each.
    fn refusals(output: &Output) -> Vec<Value> {
        assert!(!output.status.success(), "{}", rendered(output));
        String::from_utf8_lossy(&output.stderr)
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|value| {
                value["code"]
                    .as_str()
                    .is_some_and(|code| code.starts_with("RNL-SCHEMA-DRIFT-"))
            })
            .collect()
    }

    /// `(sensor, value)` pairs, sorted.
    fn pairs(list: &[(&str, u64)]) -> Vec<(String, u64)> {
        let mut pairs: Vec<(String, u64)> = list
            .iter()
            .map(|(sensor, value)| ((*sensor).to_owned(), *value))
            .collect();
        pairs.sort();
        pairs
    }

    /// The `(sensor, value)` of the record of each row, sorted.
    fn records(rows: &[Value]) -> Vec<(String, u64)> {
        let mut found: Vec<(String, u64)> = rows
            .iter()
            .map(|row| {
                let record = check::payload(row);
                (
                    record["sensor"].as_str().expect("a sensor").to_owned(),
                    record["value"].as_u64().expect("a value"),
                )
            })
            .collect();
        found.sort();
        found
    }

    /// A run that read the readings 1, 2 and 3 of `sensor`: the contract holds for what it wrote.
    fn delivers_three_readings(flow: &Flow, output: &Output, sensor: &str) {
        succeeded(output);
        let rows = flow.judged_rows();
        let expected: Vec<(String, u64)> =
            (1..=3).map(|value| (sensor.to_owned(), value)).collect();
        assert_eq!(records(&rows), expected);
        assert_eq!(flow.token().as_deref(), Some("3"));
    }

    #[test]
    fn an_event_stream_delivers_the_output_contract_and_a_replay_leaves_one_row_per_key() {
        let server = Server::start();
        for (id, sensor) in [(1, "a"), (2, "b"), (3, "c"), (4, "d")] {
            server.push(id, reading(sensor, id));
        }
        end_at(&server, 4);
        let flow = Flow::new(
            server.port,
            &sse_manifest(server.port, true),
            "append_deduped",
            TYPED,
        );
        let first = flow.run("contract-sse-1");
        succeeded(&first);
        let keys = pairs(&[("a", 1), ("b", 2), ("c", 3), ("d", 4)]);
        assert_eq!(records(&flow.judged_rows()), keys);
        assert_eq!(flow.token().as_deref(), Some("4"));

        // The sender sends the same four messages again, as new events.
        for (id, sensor, value) in [(5, "a", 1), (6, "b", 2), (7, "c", 3), (8, "d", 4)] {
            server.push(id, reading(sensor, value));
        }
        end_at(&server, 8);
        let replay = flow.run("contract-sse-2");
        succeeded(&replay);
        assert_eq!(flow.token().as_deref(), Some("8"), "the replay was read");
        assert_eq!(
            records(&flow.judged_rows()),
            keys,
            "one row for each key after the replay"
        );
    }

    #[test]
    fn an_event_stream_follows_the_schema_drift_policy_of_a_batch_run() {
        let server = Server::start();
        for id in 1..=3 {
            server.push(id, reading("a", id));
        }
        end_at(&server, 3);
        let flow = Flow::new(
            server.port,
            &sse_manifest(server.port, false),
            "append",
            TYPED,
        );
        succeeded(&flow.run("drift-sse-1"));
        assert_eq!(flow.token().as_deref(), Some("3"));
        assert_eq!(flow.rows().len(), 3);

        // An additive field is applied by default, and the run reports it with the batch code. The
        // text form of the result is read: the JSON of a chain of runs holds the last run only.
        server.push(4, reading("a", 4));
        end_at(&server, 4);
        flow.declare("append", WITH_REGION);
        let applied = output_within(flow.bundle.command(&[
            "run",
            "--pipeline",
            "pipeline.yaml",
            "--idempotency-key",
            "drift-sse-2",
        ]));
        assert!(applied.status.success(), "{}", rendered(&applied));
        assert!(
            rendered(&applied).contains("RNL-SCHEMA-DRIFT-ADDITIVE"),
            "{}",
            rendered(&applied)
        );
        assert_eq!(flow.token().as_deref(), Some("4"));
        assert_eq!(flow.rows().len(), 4);
        assert!(
            check::view_parts(&flow.bundle.store, PIPELINE, &Flow::stream())
                .iter()
                .any(|part| check::avro_columns(part)
                    .iter()
                    .any(|name| name == "region")),
            "the files written after the change hold the new column"
        );

        // A type change that loses data is refused before anything is committed.
        server.push(5, reading("a", 5));
        end_at(&server, 5);
        flow.declare("append", VALUE_AS_INTEGER);
        let before = flow.rows();
        let refused = flow.run("drift-sse-3");
        let found = refusals(&refused);
        assert_eq!(found.len(), 1, "{}", rendered(&refused));
        assert_eq!(found[0]["code"], "RNL-SCHEMA-DRIFT-BREAKING");
        assert_eq!(found[0]["field"], "value");
        assert_eq!(found[0]["outcome"], "refused");
        let message = found[0]["message"].as_str().unwrap_or_default();
        assert!(message.contains("Nothing was written"), "{message}");
        let action = found[0]["action"].as_str().unwrap_or_default();
        assert!(action.contains("runnel state reset"), "{action}");
        assert_eq!(flow.token().as_deref(), Some("4"), "the position moved");
        assert_eq!(flow.rows(), before, "the refused run committed rows");

        // The stream goes on when the schema is declared as it was.
        flow.declare("append", WITH_REGION);
        succeeded(&flow.run("drift-sse-4"));
        assert_eq!(flow.token().as_deref(), Some("5"));
        assert_eq!(flow.rows().len(), 5);
    }

    #[test]
    fn an_ndjson_stream_delivers_the_output_contract() {
        let server = NdjsonServer::start();
        for id in 1..=3 {
            server.push(id, ndjson_reading(id, "nd"));
        }
        server.script.lock().unwrap().end_after_id = Some(3);
        let manifest = ndjson_manifest(server.port, NDJSON_SESSION);
        let flow = Flow::new(server.port, &manifest, "append", TYPED);
        let output = flow.run("contract-ndjson-1");
        delivers_three_readings(&flow, &output, "nd");
    }

    #[test]
    fn a_long_polling_stream_delivers_the_output_contract() {
        let server = NdjsonServer::start();
        server.script.lock().unwrap().long_poll_delay = Some(Duration::from_millis(100));
        for id in 1..=3 {
            server.push(id, ndjson_reading(id, "lp"));
        }
        let manifest = ndjson_manifest(server.port, LONG_POLL_SESSION);
        let flow = Flow::new(server.port, &manifest, "append", TYPED);
        let output = flow.run("contract-longpoll-1");
        delivers_three_readings(&flow, &output, "lp");
    }

    #[test]
    fn a_websocket_stream_delivers_the_output_contract() {
        let server = WsServer::start();
        for id in 1..=3 {
            server.push(id, ndjson_reading(id, "ws"));
        }
        let flow = Flow::new(server.port, &ws_manifest(server.port), "append", TYPED);
        let output = flow.run("contract-ws-1");
        delivers_three_readings(&flow, &output, "ws");
    }

    /// The span of a streaming batch and the streaming metrics reach a collector from a real
    /// run, as the other signals do (`otlp.rs`): the unit tests of the telemetry module call the
    /// helpers, and this one goes through the binary. The first connection drops, so that the
    /// reconnect counter has a point too.
    #[cfg(feature = "otel-otlp")]
    #[test]
    fn the_batch_span_and_the_streaming_metrics_are_exported_through_a_run() {
        use super::otlp;

        let receiver = otlp::Receiver::start();
        let server = Server::start();
        for id in 1..=4 {
            server.push(id, reading("t", id));
        }
        {
            let mut script = server.script.lock().unwrap();
            script.drop_after = Some((3, None));
            script.end_after_id = Some(4);
        }
        // Two records to a batch, so that the four events make several commits.
        let manifest =
            sse_manifest(server.port, false).replace("max_records: 500", "max_records: 2");
        let flow = Flow::new(server.port, &manifest, "append", TYPED);
        let mut command = flow.bundle.command(&[
            "run",
            "--pipeline",
            "pipeline.yaml",
            "--idempotency-key",
            "stream-otlp-1",
        ]);
        otlp::clean_environment(&mut command);
        command.env("OTEL_EXPORTER_OTLP_ENDPOINT", receiver.endpoint());
        let output = otlp::run(&mut command, b"");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(flow.token().as_deref(), Some("4"));

        let batch = receiver.assert_span("runnel", "runnel.streaming.batch");
        assert!(
            !batch.parent_span_id.is_empty(),
            "a batch span is a child of the span of its run"
        );
        let metrics = receiver.metric_names("runnel");
        for name in [
            "runnel.streaming.batches",
            "runnel.streaming.batch.records",
            "runnel.streaming.batch.window.duration",
            "runnel.streaming.batch.commit.lag",
            "runnel.streaming.reconnects",
        ] {
            assert!(
                metrics.iter().any(|exported| exported == name),
                "{name} was not exported: {metrics:?}"
            );
        }
        let pipeline = Some(("pipeline_id", PIPELINE));
        assert!(
            receiver.metric_total("runnel", "runnel.streaming.batches", pipeline) >= 2,
            "a counter point for each committed batch, labelled with the pipeline"
        );
        assert!(
            receiver.metric_total("runnel", "runnel.streaming.reconnects", pipeline) >= 1,
            "the dropped connection was counted"
        );
    }
}
