#![cfg(feature = "http")]
// Most of its helpers serve the tests of the local destination; a build without it leaves some unused.
#![cfg_attr(not(feature = "localfs"), allow(dead_code, unused_imports))]
//! End-to-end tests of webhook streaming sources through the `runnel` binary with a local test
//! client: signed requests committed in micro-batches over time and acknowledged only after the
//! commit, on local, GCS, S3 and Azure Blob destinations; a wrong or missing signature, a replayed
//! timestamp and an oversized body refused; the verification handshake; a full queue answered with
//! the retryable status and nothing lost on resend; a destination commit failure that is not
//! acknowledged; and the same listener run by `runnel serve`.

#[cfg(feature = "gcs")]
#[allow(dead_code)]
#[path = "audit_regression/fake_gcs.rs"]
mod fake_gcs;
#[cfg(any(feature = "s3", feature = "azure"))]
#[path = "support/object_doubles.rs"]
mod object_doubles;
// What the conformance test at the end of this file reads back from the local destination.
#[cfg(feature = "localfs")]
#[allow(dead_code)]
#[path = "support/output_contract_check.rs"]
mod output_contract_check;

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use runnel_core::streaming::webhook_auth::{HmacAlgorithm, hmac};
use serde_json::{Value, json};

static NEXT: AtomicUsize = AtomicUsize::new(0);

const EXAMPLE: &str = include_str!("../../../docs/examples/streaming-webhook/manifest.yaml");
const SECRET: &str = "example-signing-secret";
const SECRET_ENV: &str = "RUNNEL_WEBHOOK_TEST_SECRET";
#[cfg(feature = "azure")]
const AZURE_KEY_ENV: &str = "RUNNEL_STREAMING_TEST_AZURE_KEY";
#[cfg(feature = "azure")]
const AZURE_KEY_VALUE: &str = "cnVubmVsLWVtdWxhdG9yLXRlc3Qta2V5LTAwMDA=";

/// A port nothing listens on at this moment, for the one case that cannot keep a listener:
/// `runnel serve --webhook-port` refuses port 0 (a sender must know where to post) and binds the
/// port itself, so the test cannot hand it a socket. Every other test lets the child bind port 0
/// and reads the port from the child's own event, so nothing is probed and bound again.
fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// What the listener answered.
#[derive(Debug)]
struct Answer {
    status: u16,
    headers: String,
    body: String,
}

/// One HTTP/1.1 request on a fresh connection. `declared` replaces the Content-Length the body
/// would have, to show that a declared length over the limit is refused before the body is sent.
fn send(
    port: u16,
    method: &str,
    target: &str,
    headers: &[(&str, String)],
    body: &[u8],
    declared: Option<usize>,
) -> std::io::Result<Answer> {
    let mut socket = TcpStream::connect(("127.0.0.1", port))?;
    socket.set_read_timeout(Some(Duration::from_secs(40)))?;
    let mut head = format!(
        "{method} {target} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\nContent-Length: {}\r\n",
        declared.unwrap_or(body.len())
    );
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    socket.write_all(head.as_bytes())?;
    if declared.is_none() {
        socket.write_all(body)?;
    }
    let mut raw = Vec::new();
    // The listener may close after its answer while we still hold unsent bytes: a reset after
    // the answer is read is fine.
    let _ = socket.read_to_end(&mut raw);
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((text.as_str(), ""));
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|status| status.parse().ok())
        .ok_or_else(|| std::io::Error::other(format!("no status in {head:?}")))?;
    Ok(Answer {
        status,
        headers: head.to_owned(),
        body: body.to_owned(),
    })
}

fn signed_headers(body: &[u8], timestamp: u64, secret: &str) -> Vec<(&'static str, String)> {
    let digest = hmac(
        HmacAlgorithm::Sha256,
        secret.as_bytes(),
        &[timestamp.to_string().as_bytes(), b".", body],
    );
    vec![
        (
            "X-Example-Signature",
            format!("sha256={}", hex::encode(digest)),
        ),
        ("X-Example-Timestamp", timestamp.to_string()),
    ]
}

fn reading_body(sequence: u64) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "sequence": sequence,
        "readings": [{"sensor": "w", "value": sequence}],
    }))
    .unwrap()
}

/// A correctly signed request carrying the one record numbered `sequence`; the caller sees a
/// failure to reach the listener.
fn try_post_reading(port: u16, sequence: u64) -> std::io::Result<Answer> {
    let body = reading_body(sequence);
    let headers = signed_headers(&body, now(), SECRET);
    send(port, "POST", "/hooks/readings", &headers, &body, None)
}

/// A correctly signed request carrying the one record numbered `sequence`.
fn post_reading(port: u16, sequence: u64) -> Answer {
    try_post_reading(port, sequence).expect("post a reading")
}

/// A `runnel` child, killed when the test ends however it ends. Its output is read as it comes,
/// as `serve` does: a child whose pipes nobody empties stops once they are full.
struct Running {
    child: Option<Child>,
    output: Vec<thread::JoinHandle<Vec<u8>>>,
}

fn drain(mut pipe: impl Read + Send + 'static) -> thread::JoinHandle<Vec<u8>> {
    thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = pipe.read_to_end(&mut bytes);
        bytes
    })
}

/// Read a child's standard error to its end and keep it, and send `port` the port of its webhook
/// listener when the `runnel_webhook_listening` event goes by.
fn drain_announcing_port(
    pipe: impl Read + Send + 'static,
    port: mpsc::Sender<u16>,
) -> thread::JoinHandle<Vec<u8>> {
    thread::spawn(move || {
        let mut all = Vec::new();
        let mut reader = BufReader::new(pipe);
        let mut line = Vec::new();
        loop {
            line.clear();
            if !matches!(reader.read_until(b'\n', &mut line), Ok(read) if read > 0) {
                break;
            }
            if let Some(listening) = listening_port(&line) {
                let _ = port.send(listening);
            }
            all.extend_from_slice(&line);
        }
        all
    })
}

/// The port a `runnel_webhook_listening` event line says the listener is bound to.
fn listening_port(line: &[u8]) -> Option<u16> {
    let event: Value = serde_json::from_slice(line).ok()?;
    if event["event"] != "runnel_webhook_listening" {
        return None;
    }
    u16::try_from(event["webhook"]["port"].as_u64()?).ok()
}

impl Running {
    fn new(mut child: Child) -> Self {
        let output = vec![
            drain(child.stdout.take().unwrap()),
            drain(child.stderr.take().unwrap()),
        ];
        Self {
            child: Some(child),
            output,
        }
    }

    /// A child whose listener chose its own port: the receiver gets the port as soon as the child
    /// logs it, and nothing if the child ends first.
    fn announcing_port(mut child: Child) -> (Self, mpsc::Receiver<u16>) {
        let (sender, receiver) = mpsc::channel();
        let output = vec![
            drain(child.stdout.take().unwrap()),
            drain_announcing_port(child.stderr.take().unwrap(), sender),
        ];
        let running = Self {
            child: Some(child),
            output,
        };
        (running, receiver)
    }

    /// Kill the child, if it still runs, and collect what it wrote.
    fn stop(mut self) -> Output {
        if let Some(child) = self.child.as_mut() {
            let _ = child.kill();
        }
        self.finish()
    }

    fn finish(mut self) -> Output {
        let status = self.child.take().unwrap().wait().expect("wait for runnel");
        let mut streams = std::mem::take(&mut self.output)
            .into_iter()
            .map(|reader| reader.join().unwrap());
        Output {
            status,
            stdout: streams.next().unwrap(),
            stderr: streams.next().unwrap(),
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Whether something other than a self-connection accepts connections on `port`.
///
/// A port that nothing listens on yet and that lies in the range the system also uses for the
/// local side of outgoing connections can be chosen as the local port of the probe itself. TCP
/// then connects the socket to itself (a simultaneous open), `connect` returns `Ok` with no
/// listener, and a probe that only looks at that result says "ready" while the next connection
/// is still refused. A connection whose local address is its peer address is such a
/// self-connect: it is dropped and the probe goes on.
fn wait_for_listener(port: u16) {
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(probe) = TcpStream::connect(("127.0.0.1", port))
            && probe.local_addr().ok() != probe.peer_addr().ok()
        {
            return;
        }
        assert!(Instant::now() < until, "the listener never started");
        thread::sleep(Duration::from_millis(50));
    }
}

/// Stop a child that did not do what the test waited for, and fail with everything it logged.
fn stopped(run: Running, why: &str) -> ! {
    let output = run.stop();
    panic!("{why}\n{}", rendered(&output));
}

/// A bundle in a temporary directory with the example manifest and a pipeline to a destination.
struct Bundle {
    root: PathBuf,
    store: PathBuf,
    env: Vec<(String, String)>,
}

impl Bundle {
    fn new(
        destination: &str,
        output: &str,
        store: PathBuf,
        webhook: &[(&str, &str)],
        mut env: Vec<(String, String)>,
    ) -> Self {
        let root = std::env::temp_dir().join(format!(
            "runnel-webhook-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("pipelines")).unwrap();
        std::fs::create_dir_all(root.join("manifests/webhook-feed")).unwrap();
        let mut manifest = EXAMPLE.to_owned();
        for (from, to) in webhook {
            assert!(manifest.contains(from), "the example has no `{from}`");
            manifest = manifest.replace(from, to);
        }
        std::fs::write(root.join("manifests/webhook-feed/manifest.yaml"), manifest).unwrap();
        std::fs::write(
            root.join("pipelines/pipeline.yaml"),
            format!(
                "api_version: runnel/v1
kind: pipeline
id: webhook-feed
source:
  manifest: webhook-feed
  secrets:
    signing_secret: env:{SECRET_ENV}
destination:
{destination}
output:
{output}
streams:
  - name: readings
    sync_mode: incremental
"
            ),
        )
        .unwrap();
        env.push((SECRET_ENV.into(), SECRET.into()));
        Self { root, store, env }
    }

    #[cfg(feature = "localfs")]
    fn local(webhook: &[(&str, &str)]) -> Self {
        let store = std::env::temp_dir().join(format!(
            "runnel-webhook-store-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&store);
        Self::new(
            &format!(
                "  manifest: local\n  config:\n    path: {}\n    format: csv",
                serde_json::to_string(store.to_str().unwrap()).unwrap()
            ),
            "  write_mode: append\n  schema: {type: object, additionalProperties: true}",
            store,
            webhook,
            Vec::new(),
        )
    }

    #[cfg(feature = "gcs")]
    fn gcs(bucket: &str, endpoint: &str, webhook: &[(&str, &str)]) -> Self {
        Self::new(
            &format!("  manifest: gcs\n  config:\n    bucket: {bucket}\n    format: csv"),
            "  prefix: stream/\n  write_mode: append\n  schema: {type: object, additionalProperties: true}",
            PathBuf::new(),
            webhook,
            vec![("RUNNEL_GCS_LOOPBACK_ENDPOINT".into(), endpoint.to_owned())],
        )
    }

    #[cfg(feature = "s3")]
    fn s3(bucket: &str, endpoint: &str, webhook: &[(&str, &str)]) -> Self {
        Self::new(
            &format!(
                "  manifest: s3\n  config:\n    bucket: {bucket}\n    region: us-east-1\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    format: parquet"
            ),
            "  prefix: stream/\n  write_mode: append\n  schema: {type: object, additionalProperties: true}",
            PathBuf::new(),
            webhook,
            vec![
                ("AWS_ACCESS_KEY_ID".into(), "test".into()),
                ("AWS_SECRET_ACCESS_KEY".into(), "test".into()),
            ],
        )
    }

    #[cfg(feature = "azure")]
    fn azure(container: &str, endpoint: &str, webhook: &[(&str, &str)]) -> Self {
        Self::new(
            &format!(
                "  manifest: azure_blob\n  config:\n    account: devacct\n    container: {container}\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n  secrets:\n    secret: env:{AZURE_KEY_ENV}"
            ),
            "  prefix: stream/\n  write_mode: append\n  schema: {type: object, additionalProperties: true}",
            PathBuf::new(),
            webhook,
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

    fn spawn(&self, key: &str, port: u16) -> Child {
        let port = port.to_string();
        self.command(&[
            "run",
            "--json",
            "--pipeline",
            "pipeline.yaml",
            "--idempotency-key",
            key,
            "--webhook-port",
            &port,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn runnel")
    }

    /// `runnel run`, listening on a port the system chooses at the moment the listener binds,
    /// which is read from the `runnel_webhook_listening` event the child logs. No other socket
    /// of the test binary can have been given the port in between, and a connection to it is a
    /// connection to this child.
    fn start_listening(&self, key: &str) -> (Running, u16) {
        let (running, port) = Running::announcing_port(self.spawn(key, 0));
        match port.recv_timeout(Duration::from_secs(60)) {
            Ok(port) => (running, port),
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                stopped(running, "runnel ended before its listener started")
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                stopped(running, "the listener never announced its port")
            }
        }
    }

    fn validate(&self) -> Output {
        self.command(&["validate", "--json", "--pipeline", "pipeline.yaml"])
            .output()
            .expect("validate runnel")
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
        let Ok(bytes) = std::fs::read(&path) else {
            continue;
        };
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
    let marker = b"pipelines/webhook-feed/commit-pointer.json";
    // Superseded pointers can still be in the store while a newer one is, and a file can vanish
    // between the listing and the read, so every match counts and the largest token wins.
    let mut tokens = Vec::new();
    for entry in std::fs::read_dir(&objects_dir).ok()? {
        let Ok(entry) = entry else { continue };
        let Ok(bytes) = std::fs::read(entry.path()) else {
            continue;
        };
        if let Some(pos) = bytes
            .windows(marker.len())
            .position(|window| window == marker)
        {
            tokens.extend(pointer_token(&bytes[pos + marker.len()..]));
        }
    }
    tokens
        .into_iter()
        .max_by_key(|token| token.parse::<u64>().unwrap_or(0))
}

#[cfg(feature = "gcs")]
fn gcs_committed_token(fake: &fake_gcs::FakeGcs, bucket: &str) -> Option<String> {
    fake.objects(bucket)
        .into_iter()
        .find(|(name, _)| name.ends_with("/commit-pointer.json"))
        .and_then(|(_, (_, body))| pointer_token(&body))
}

/// Whether the destination received a write of staged records within `timeout`: the batch that
/// holds the first request has left the queue and its commit is in progress. The fake logs a
/// request as it arrives, before any delay a rule puts on its answer.
#[cfg(feature = "gcs")]
fn staged_write_started(fake: &fake_gcs::FakeGcs, timeout: Duration) -> bool {
    let until = Instant::now() + timeout;
    loop {
        if fake
            .log()
            .iter()
            .any(|logged| logged.method == "POST" && logged.object.starts_with(STAGING_PREFIX))
        {
            return true;
        }
        if Instant::now() >= until {
            return false;
        }
        thread::sleep(Duration::from_millis(10));
    }
}

/// The objects under which a commit stages the records of a batch, in the `gcs` bundles.
#[cfg(feature = "gcs")]
const STAGING_PREFIX: &str = "stream/_runnel/staging/";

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
/// The same behaviour on every destination: requests are answered with success only after the
/// batch that holds them is committed, so the stream's position at the time of the answer is
/// already the request's. `token` reads the committed position from the destination.
fn commits_in_batches_and_answers_after_the_commit(
    bundle: &Bundle,
    token: &dyn Fn() -> Option<String>,
) {
    let (run, port) = bundle.start_listening("webhook-flow-1");
    assert_eq!(token(), None);
    for sequence in 1..=3 {
        let answer = post_reading(port, sequence);
        assert_eq!(answer.status, 200, "{answer:?}");
        assert_eq!(
            token().as_deref(),
            Some(sequence.to_string().as_str()),
            "the answer came before the commit"
        );
    }
    // Two requests at once may share a batch; both are durable when both are answered.
    let senders: Vec<_> = [4u64, 5]
        .into_iter()
        .map(|sequence| thread::spawn(move || post_reading(port, sequence)))
        .collect();
    for sender in senders {
        assert_eq!(sender.join().unwrap().status, 200);
    }
    assert!(
        matches!(token().as_deref(), Some("4" | "5")),
        "{:?}",
        token()
    );
    let output = run.finish();
    let result = result(&output);
    assert_eq!(result["status"], "succeeded", "{}", rendered(&output));
    assert!(
        result["runs"].as_u64().unwrap_or(1) >= 3,
        "requests spread over time commit in several batches: {result}"
    );
}

const SHORT_SESSION: (&str, &str) = ("max_duration_seconds: 3600", "max_duration_seconds: 16");

#[cfg(feature = "localfs")]
#[test]
fn local_webhook_requests_are_acknowledged_after_each_batch_commits() {
    let bundle = Bundle::local(&[SHORT_SESSION]);
    commits_in_batches_and_answers_after_the_commit(&bundle, &|| {
        local_committed_token(&bundle.store)
    });
    assert_eq!(local_committed_values(&bundle.store), [1, 2, 3, 4, 5]);
}

#[cfg(feature = "gcs")]
#[test]
fn gcs_webhook_requests_are_acknowledged_after_each_batch_commits() {
    let fake = fake_gcs::FakeGcs::start();
    let bundle = Bundle::gcs("webhook-gcs-bucket", &fake.endpoint(), &[SHORT_SESSION]);
    commits_in_batches_and_answers_after_the_commit(&bundle, &|| {
        gcs_committed_token(&fake, "webhook-gcs-bucket")
    });
    let mut values = Vec::new();
    for (name, (_, body)) in fake.objects("webhook-gcs-bucket") {
        if name.ends_with(".csv") {
            values.extend(csv_reading_values(&String::from_utf8_lossy(&body)));
        }
    }
    values.sort();
    assert_eq!(values, [1, 2, 3, 4, 5]);
}

#[cfg(feature = "s3")]
#[test]
fn s3_webhook_requests_are_acknowledged_after_each_batch_commits() {
    let fake = object_doubles::FakeS3::start();
    let bundle = Bundle::s3("webhook-s3-bucket", fake.endpoint(), &[SHORT_SESSION]);
    commits_in_batches_and_answers_after_the_commit(&bundle, &|| {
        s3_committed_token(&fake, "webhook-s3-bucket")
    });
    let parts = fake
        .keys()
        .iter()
        .filter(|key| key.ends_with(".parquet"))
        .count();
    assert!(parts >= 3, "one part per batch at least: {:?}", fake.keys());
}

#[cfg(feature = "azure")]
#[test]
fn azure_blob_webhook_requests_are_acknowledged_after_each_batch_commits() {
    let fake = object_doubles::FakeAzureBlob::start();
    let bundle = Bundle::azure("webhook-az-container", fake.endpoint(), &[SHORT_SESSION]);
    commits_in_batches_and_answers_after_the_commit(&bundle, &|| {
        azure_committed_token(&fake, "devacct", "webhook-az-container")
    });
    let parts = fake
        .keys()
        .iter()
        .filter(|key| key.ends_with(".parquet"))
        .count();
    assert!(parts >= 3, "one part per batch at least: {:?}", fake.keys());
}

#[cfg(feature = "localfs")]
#[test]
fn unsigned_stale_and_oversized_requests_are_refused_and_the_handshake_is_echoed() {
    let bundle = Bundle::local(&[
        ("max_duration_seconds: 3600", "max_duration_seconds: 8"),
        ("max_event_bytes: 65536", "max_event_bytes: 2048"),
    ]);
    let (run, port) = bundle.start_listening("webhook-refusals-1");
    let body = reading_body(1);
    let path = "/hooks/readings";
    let refused = |headers: &[(&str, String)], body: &[u8]| {
        let answer = send(port, "POST", path, headers, body, None).unwrap();
        assert_eq!(answer.status, 401, "{answer:?}");
        // The answer never says which check failed.
        assert_eq!(answer.body, r#"{"code":"unauthorized"}"#);
    };
    refused(&signed_headers(&body, now(), "a-different-secret"), &body);
    refused(&[], &body);
    refused(&signed_headers(&body, now() - 3_600, SECRET), &body);
    refused(&signed_headers(&body, now() + 3_600, SECRET), &body);
    // Signed for another body.
    refused(&signed_headers(&reading_body(2), now(), SECRET), &body);
    // A signature that is not hex.
    refused(
        &[
            ("X-Example-Signature", "sha256=zz".into()),
            ("X-Example-Timestamp", now().to_string()),
        ],
        &body,
    );

    // A body over the limit: refused by its declared length before it is sent, and by its size
    // when the sender does not declare the truth.
    let big = vec![b' '; 3_000];
    let headers = signed_headers(&big, now(), SECRET);
    let declared = send(port, "POST", path, &headers, &[], Some(3_000)).unwrap();
    assert_eq!(declared.status, 413, "{declared:?}");
    let actual = send(port, "POST", path, &headers, &big, None).unwrap();
    assert_eq!(actual.status, 413, "{actual:?}");

    // No other route exists, and only POST is taken on this one.
    let other = send(port, "POST", "/", &[], &body, None).unwrap();
    assert_eq!(other.status, 404, "{other:?}");
    let nested = send(port, "POST", "/hooks/readings/x", &[], &body, None).unwrap();
    assert_eq!(nested.status, 404, "{nested:?}");
    let get = send(port, "GET", path, &[], &[], None).unwrap();
    assert_eq!(get.status, 405, "{get:?}");
    assert!(get.headers.to_ascii_lowercase().contains("allow: post"));

    // A body that is not records is refused after its signature is checked.
    let text = b"not json".to_vec();
    let malformed = send(
        port,
        "POST",
        path,
        &signed_headers(&text, now(), SECRET),
        &text,
        None,
    )
    .unwrap();
    assert_eq!(malformed.status, 400, "{malformed:?}");

    // The handshake: a signed request that asks for an echo.
    let challenge =
        serde_json::to_vec(&json!({"type": "url_verification", "challenge": "c-123"})).unwrap();
    let echoed = send(
        port,
        "POST",
        path,
        &signed_headers(&challenge, now(), SECRET),
        &challenge,
        None,
    )
    .unwrap();
    assert_eq!(echoed.status, 200, "{echoed:?}");
    assert_eq!(echoed.body, r#"{"challenge":"c-123"}"#);
    // Unsigned, it is not echoed.
    let unsigned = send(port, "POST", path, &[], &challenge, None).unwrap();
    assert_eq!(unsigned.status, 401, "{unsigned:?}");

    // None of that committed anything; a good request still does.
    assert_eq!(local_committed_token(&bundle.store), None);
    assert_eq!(post_reading(port, 1).status, 200);
    assert_eq!(local_committed_token(&bundle.store).as_deref(), Some("1"));
    let output = run.finish();
    assert_eq!(
        result(&output)["status"],
        "succeeded",
        "{}",
        rendered(&output)
    );
    assert_eq!(local_committed_values(&bundle.store), [1]);
    // Nothing the listener logged carries a secret, a signature or a body.
    let logs = rendered(&output);
    assert!(!logs.contains(SECRET) && !logs.contains("c-123") && !logs.contains("sha256="));
}

#[cfg(feature = "gcs")]
#[test]
fn a_full_queue_gets_the_retry_status_and_the_resend_loses_nothing() {
    let fake = fake_gcs::FakeGcs::start();
    let bundle = Bundle::gcs(
        "webhook-queue-bucket",
        &fake.endpoint(),
        &[
            ("queue_limit: 1000", "queue_limit: 1"),
            ("max_records: 500", "max_records: 1"),
            ("max_duration_seconds: 3600", "max_duration_seconds: 40"),
        ],
    );
    // The first write of staged records takes four seconds, so the batch of one record is still
    // being committed while the next requests arrive. This test has its own destination, so no
    // other request can use the rule up.
    fake.rules(vec![
        fake_gcs::Rule::new(
            "POST",
            STAGING_PREFIX,
            fake_gcs::Action::Delay(Duration::from_secs(4)),
        )
        .times(1),
    ]);
    // The listener takes a port from the system as it binds, and the test reads it from the
    // listener's own event: no other test of this binary can be given the same port first.
    let (run, port) = bundle.start_listening("webhook-queue-1");
    let first = thread::spawn(move || try_post_reading(port, 1));
    // The first request is a batch of its own (one record). Its commit has begun when the
    // destination has the write: the queue is empty again and stays unread for four seconds.
    if !staged_write_started(&fake, Duration::from_secs(30)) {
        stopped(run, "the first batch never began its commit");
    }
    // Two requests arrive while the committer is busy. The queue holds one request, so it takes
    // whichever came first and the other is sent away at once, with nothing committed. Which of
    // the two that is does not matter, so neither is timed.
    let (answers, arrived) = mpsc::channel();
    for sequence in [2, 3] {
        let answers = answers.clone();
        thread::spawn(move || {
            let _ = answers.send((sequence, try_post_reading(port, sequence)));
        });
    }
    drop(answers);
    let (refused_sequence, refused) = match arrived.recv_timeout(Duration::from_secs(2)) {
        Ok((sequence, Ok(answer))) => (sequence, answer),
        other => stopped(run, &format!("no request was sent away at once: {other:?}")),
    };
    assert_eq!(refused.status, 503, "{refused:?}");
    assert!(
        refused
            .headers
            .to_ascii_lowercase()
            .contains("retry-after:"),
        "{refused:?}"
    );
    assert!(refused.body.contains("queue_full"), "{refused:?}");
    assert_eq!(gcs_committed_token(&fake, "webhook-queue-bucket"), None);

    let first = first.join().unwrap().expect("post a reading");
    assert_eq!(first.status, 200, "{first:?}");
    assert_eq!(
        gcs_committed_token(&fake, "webhook-queue-bucket").as_deref(),
        Some("1")
    );
    // The request the queue took is committed by the next batch.
    let (queued_sequence, queued) = arrived
        .recv_timeout(Duration::from_secs(30))
        .expect("the queued request is answered");
    let queued = queued.expect("post a reading");
    assert_eq!(queued.status, 200, "{queued:?}");
    assert_ne!(queued_sequence, refused_sequence);
    assert_eq!(
        gcs_committed_token(&fake, "webhook-queue-bucket").as_deref(),
        Some(queued_sequence.to_string().as_str())
    );
    // The sender resends the request it was sent away with; nothing before it was lost or needed
    // to be sent again.
    let resent = post_reading(port, refused_sequence);
    assert_eq!(resent.status, 200, "{resent:?}");
    assert_eq!(
        gcs_committed_token(&fake, "webhook-queue-bucket").as_deref(),
        Some(refused_sequence.to_string().as_str())
    );
    let mut values = Vec::new();
    for (name, (_, body)) in fake.objects("webhook-queue-bucket") {
        if name.ends_with(".csv") {
            values.extend(csv_reading_values(&String::from_utf8_lossy(&body)));
        }
    }
    values.sort();
    assert_eq!(values, [1, 2, 3]);
    drop(run);
}

#[cfg(feature = "gcs")]
#[test]
fn a_failed_commit_is_not_acknowledged_and_the_resend_commits_after_recovery() {
    let fake = fake_gcs::FakeGcs::start();
    let bundle = Bundle::gcs(
        "webhook-fail-bucket",
        &fake.endpoint(),
        &[("max_duration_seconds: 3600", "max_duration_seconds: 30")],
    );
    // The destination refuses every staging write.
    fake.rules(vec![
        fake_gcs::Rule::new(
            "POST",
            "stream/_runnel/staging/",
            fake_gcs::Action::Status(403),
        )
        .times(100),
    ]);
    let (run, port) = bundle.start_listening("webhook-fail-1");
    let answer = send(
        port,
        "POST",
        "/hooks/readings",
        &signed_headers(&reading_body(1), now(), SECRET),
        &reading_body(1),
        None,
    );
    // Never a success: the sender is told to send again, and it is answered before the listener
    // stops, because the run that failed answers what it owes.
    let answer = answer.expect("the sender is answered before the listener stops");
    assert_eq!(answer.status, 503, "{answer:?}");
    let failed = run.finish();
    assert!(!failed.status.success(), "{}", rendered(&failed));
    assert_eq!(gcs_committed_token(&fake, "webhook-fail-bucket"), None);

    // The destination recovers, runnel starts again, and the sender posts the request again.
    fake.rules(Vec::new());
    // The sender is told where the new run listens: the system gives it a port of its own.
    let (run, port) = bundle.start_listening("webhook-fail-2");
    let resent = post_reading(port, 1);
    assert_eq!(resent.status, 200, "{resent:?}");
    assert_eq!(
        gcs_committed_token(&fake, "webhook-fail-bucket").as_deref(),
        Some("1")
    );
    drop(run);
}

#[cfg(feature = "localfs")]
#[test]
fn a_webhook_pipeline_needs_a_port_and_a_declared_secret() {
    let bundle = Bundle::local(&[]);
    let output = bundle
        .command(&["run", "--json", "--pipeline", "pipeline.yaml"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        rendered(&output).contains("RNL-RUN-WEBHOOK-NOT-CONFIGURED"),
        "{}",
        rendered(&output)
    );
    // A secret the pipeline does not supply is a start failure, never an open listener.
    let manifest = bundle.root.join("pipelines/pipeline.yaml");
    let pipeline = std::fs::read_to_string(&manifest).unwrap();
    std::fs::write(
        &manifest,
        pipeline.replace(
            &format!("  secrets:\n    signing_secret: env:{SECRET_ENV}\n"),
            "",
        ),
    )
    .unwrap();
    // The run stops at its missing secret before it binds anything, so the port is never taken.
    let output = bundle
        .command(&[
            "run",
            "--json",
            "--pipeline",
            "pipeline.yaml",
            "--webhook-port",
            "0",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success(), "{}", rendered(&output));
}

#[cfg(feature = "localfs")]
#[test]
fn a_public_looking_manifest_still_validates_without_network_access() {
    let bundle = Bundle::local(&[]);
    let output = bundle.validate();
    assert!(output.status.success(), "{}", rendered(&output));
    let _ = Path::new("");
}

/// `runnel serve` for the bundle's pipeline, with a control port the system chooses as it binds
/// (no test here contacts it).
#[cfg(feature = "localfs")]
fn serve(bundle: &Bundle, extra: &[&str]) -> Running {
    serve_with(bundle, extra, &[])
}

/// The same, with environment variables set for the service and for the runs it starts.
#[cfg(feature = "localfs")]
fn serve_with(bundle: &Bundle, extra: &[&str], env: &[(&str, &str)]) -> Running {
    let mut args = vec!["serve", "--pipeline", "pipeline.yaml", "--port", "0"];
    args.extend_from_slice(extra);
    Running::new(
        bundle
            .command(&args)
            .envs(env.iter().copied())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn runnel serve"),
    )
}

/// Wait for a started `runnel serve` to end by itself.
#[cfg(feature = "localfs")]
fn ends_within(mut service: Running, seconds: u64) -> Output {
    let until = Instant::now() + Duration::from_secs(seconds);
    loop {
        let ended = service
            .child
            .as_mut()
            .unwrap()
            .try_wait()
            .expect("wait for runnel serve")
            .is_some();
        if ended {
            return service.finish();
        }
        assert!(Instant::now() < until, "runnel serve did not end");
        thread::sleep(Duration::from_millis(100));
    }
}

#[cfg(feature = "localfs")]
#[test]
fn serve_refuses_a_webhook_port_that_changes_and_a_second_run_slot() {
    let bundle = Bundle::local(&[]);
    let port = free_port().to_string();
    let zero = ends_within(serve(&bundle, &["--webhook-port", "0"]), 60);
    assert_eq!(zero.status.code(), Some(2), "{}", rendered(&zero));
    assert!(
        rendered(&zero).contains("RNL-SERVE-WEBHOOK-PORT-REQUIRED"),
        "{}",
        rendered(&zero)
    );
    let slots = ends_within(
        serve(
            &bundle,
            &["--webhook-port", &port, "--max-active-runs", "2"],
        ),
        60,
    );
    assert_eq!(slots.status.code(), Some(2), "{}", rendered(&slots));
    assert!(
        rendered(&slots).contains("RNL-SERVE-WEBHOOK-ACTIVE-RUNS"),
        "{}",
        rendered(&slots)
    );
}

#[cfg(feature = "localfs")]
#[test]
fn serve_stops_instead_of_restarting_a_listener_run_that_cannot_start() {
    let bundle = Bundle::local(&[]);
    // The secret the webhook block names is empty in the environment: the run it starts fails at
    // its start every time, and a restart cannot change that.
    let port = free_port().to_string();
    let started = Instant::now();
    let output = ends_within(
        serve_with(&bundle, &["--webhook-port", &port], &[(SECRET_ENV, "")]),
        60,
    );
    assert_eq!(output.status.code(), Some(2), "{}", rendered(&output));
    let text = rendered(&output);
    assert!(text.contains("RNL-SERVE-WEBHOOK-STOPPED"), "{text}");
    assert!(text.contains("runnel_serve_webhook_stopped"), "{text}");
    assert!(
        text.contains("RNL-SECRET-BACKEND-UNAVAILABLE"),
        "the service names the code the run gave: {text}"
    );
    // One start, no wait that grows: it ends in seconds, not after a restart loop.
    assert!(started.elapsed() < Duration::from_secs(45));
}

#[cfg(feature = "localfs")]
#[test]
fn serve_hosts_the_listener_commits_before_answering_and_stops_on_sigterm() {
    let bundle = Bundle::local(&[]);
    let port = free_port();
    let service = serve(&bundle, &["--webhook-port", &port.to_string()]);
    wait_for_listener(port);
    let answer = post_reading(port, 1);
    assert_eq!(answer.status, 200, "{answer:?}");
    // The answer came after the commit.
    assert_eq!(local_committed_values(&bundle.store), [1]);
    let id = service.child.as_ref().unwrap().id().to_string();
    assert!(
        Command::new("kill")
            .args(["-TERM", &id])
            .status()
            .unwrap()
            .success()
    );
    let output = ends_within(service, 60);
    assert!(output.status.success(), "{}", rendered(&output));
    assert_eq!(local_committed_values(&bundle.store), [1]);
}

/// The webhook form through `runnel run` into a local destination that writes Avro, judged against
/// the output contract (`output_contract_check`, the same code that judges the pull forms in
/// `streaming_source_run.rs`): the six `_runnel_*` columns in the names and types of the contract,
/// the recorded contract version, and one row for each key after the sender repeats its messages.
#[cfg(feature = "localfs")]
mod output_contract_conformance {
    use super::{
        Answer, Bundle, NEXT, SECRET, SHORT_SESSION, now, output_contract_check as check, rendered,
        result, send, signed_headers,
    };
    use serde_json::{Value, json};
    use std::sync::atomic::Ordering;

    const PIPELINE: &str = "webhook-feed";
    /// The stream declares `sensor` as its primary key.
    const KEYED: (&str, &str) = (
        "  - name: readings\n    streaming:",
        "  - name: readings\n    primary_key: [sensor]\n    streaming:",
    );

    /// A correctly signed request that carries one reading.
    fn post(port: u16, sequence: u64, sensor: &str, value: u64) -> Answer {
        let body = serde_json::to_vec(&json!({
            "sequence": sequence,
            "readings": [{"sensor": sensor, "value": value}],
        }))
        .unwrap();
        let headers = signed_headers(&body, now(), SECRET);
        send(port, "POST", "/hooks/readings", &headers, &body, None).expect("post a reading")
    }

    fn avro_bundle() -> Bundle {
        let store = std::env::temp_dir().join(format!(
            "runnel-webhook-contract-store-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&store);
        Bundle::new(
            &format!(
                "  manifest: local\n  config:\n    path: {}\n    format: avro",
                serde_json::to_string(store.to_str().unwrap()).unwrap()
            ),
            "  write_mode: append_deduped\n  schema: {type: object, properties: {sensor: {type: string}, value: {type: number}}}",
            store,
            &[SHORT_SESSION, KEYED],
            Vec::new(),
        )
    }

    #[test]
    fn webhook_rows_carry_the_output_contract_and_a_repeated_message_leaves_one_row_per_key() {
        let bundle = avro_bundle();
        let (run, port) = bundle.start_listening("webhook-contract-1");
        // The answer of each request comes after its batch is committed. The sender then sends
        // the same three messages again, as a sender does that did not see the answers.
        for (sequence, sensor, value) in [
            (1, "a", 1),
            (2, "b", 2),
            (3, "c", 3),
            (4, "a", 1),
            (5, "b", 2),
            (6, "c", 3),
        ] {
            let answer = post(port, sequence, sensor, value);
            assert_eq!(answer.status, 200, "{answer:?}");
        }
        let output = run.finish();
        assert_eq!(
            result(&output)["status"],
            "succeeded",
            "{}",
            rendered(&output)
        );
        let stream = check::stream_key("readings");
        let rows = check::assert_output_contract(&bundle.store, PIPELINE, &stream);
        let mut found: Vec<(String, u64)> = rows
            .iter()
            .map(|row| {
                let record: Value = check::payload(row);
                (
                    record["sensor"].as_str().expect("a sensor").to_owned(),
                    record["value"].as_u64().expect("a value"),
                )
            })
            .collect();
        found.sort();
        assert_eq!(
            found,
            [
                ("a".to_owned(), 1),
                ("b".to_owned(), 2),
                ("c".to_owned(), 3)
            ]
        );
        assert_eq!(
            check::committed_token(&bundle.store, PIPELINE, &stream).as_deref(),
            Some("6")
        );
    }
}
