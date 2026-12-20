#![cfg(feature = "grpc")]
//! End-to-end tests of gRPC streaming sources through the `runnel` binary against a gRPC server the
//! test builds on `h2`: messages committed in micro-batches over time on local, GCS, S3 and Azure
//! Blob destinations, a dropped call resumed from the committed position, an oversized message,
//! an unknown method, a descriptor that does not match the server, refused credentials, and message
//! types read from server reflection. Delivery is at least once, so the tests compare sets.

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
    io::Read,
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use prost::Message;
use prost_types::{
    DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    MethodDescriptorProto, ServiceDescriptorProto,
    field_descriptor_proto::{Label, Type},
};
use serde_json::Value;

static NEXT: AtomicUsize = AtomicUsize::new(0);

const EXAMPLE: &str = include_str!("../../../docs/examples/streaming-grpc/manifest.yaml");
const EXAMPLE_DESCRIPTOR: &[u8] = include_bytes!("../../../docs/examples/streaming-grpc/feed.pb");
const TOKEN: &str = "grpc-test-token";
const TOKEN_ENV: &str = "RUNNEL_GRPC_TEST_TOKEN";
const SERVICE: &str = "/example.feed.v1.Feed/Subscribe";

// The messages of docs/examples/streaming-grpc/feed.proto, as the test server reads and writes them.
#[derive(Clone, PartialEq, Message)]
struct SubscribeRequest {
    #[prost(string, tag = "1")]
    topic: String,
    #[prost(uint64, tag = "2")]
    after: u64,
}

#[derive(Clone, PartialEq, Message)]
struct Reading {
    #[prost(string, tag = "1")]
    sensor: String,
    #[prost(int64, tag = "2")]
    value: i64,
}

#[derive(Clone, PartialEq, Message)]
struct ReadingBatch {
    #[prost(uint64, tag = "1")]
    seq: u64,
    #[prost(message, repeated, tag = "2")]
    readings: Vec<Reading>,
}

// The slice of the reflection protocol the test server answers.
#[derive(Clone, PartialEq, Message)]
struct ReflectionRequest {
    #[prost(string, tag = "1")]
    host: String,
    #[prost(oneof = "reflection_request::Kind", tags = "3, 4")]
    kind: Option<reflection_request::Kind>,
}

mod reflection_request {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Kind {
        #[prost(string, tag = "3")]
        ByFilename(String),
        #[prost(string, tag = "4")]
        ContainingSymbol(String),
    }
}

#[derive(Clone, PartialEq, Message)]
struct ReflectionResponse {
    #[prost(oneof = "reflection_response::Kind", tags = "4")]
    kind: Option<reflection_response::Kind>,
}

mod reflection_response {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Kind {
        #[prost(message, tag = "4")]
        Files(super::FileDescriptors),
    }
}

#[derive(Clone, PartialEq, Message)]
struct FileDescriptors {
    #[prost(bytes = "vec", repeated, tag = "1")]
    file_descriptor_proto: Vec<Vec<u8>>,
}

/// How the descriptor the manifest ships differs from the server's types.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Types {
    /// Exactly what the server speaks (and what docs/examples/streaming-grpc/feed.pb holds).
    Server,
    /// `seq` is declared as a string, which the server sends as a varint.
    SeqAsString,
}

fn field(
    name: &str,
    number: i32,
    kind: Type,
    label: Label,
    type_name: Option<&str>,
) -> FieldDescriptorProto {
    FieldDescriptorProto {
        name: Some(name.into()),
        number: Some(number),
        label: Some(label as i32),
        r#type: Some(kind as i32),
        type_name: type_name.map(str::to_owned),
        ..Default::default()
    }
}

fn file(types: Types, extra_method: Option<&str>) -> FileDescriptorProto {
    let seq = if types == Types::SeqAsString {
        Type::String
    } else {
        Type::Uint64
    };
    let mut methods = vec![MethodDescriptorProto {
        name: Some("Subscribe".into()),
        input_type: Some(".example.feed.v1.SubscribeRequest".into()),
        output_type: Some(".example.feed.v1.ReadingBatch".into()),
        server_streaming: Some(true),
        ..Default::default()
    }];
    if let Some(name) = extra_method {
        methods.push(MethodDescriptorProto {
            name: Some(name.into()),
            input_type: Some(".example.feed.v1.SubscribeRequest".into()),
            output_type: Some(".example.feed.v1.ReadingBatch".into()),
            server_streaming: Some(true),
            ..Default::default()
        });
    }
    FileDescriptorProto {
        name: Some("feed.proto".into()),
        package: Some("example.feed.v1".into()),
        syntax: Some("proto3".into()),
        message_type: vec![
            DescriptorProto {
                name: Some("SubscribeRequest".into()),
                field: vec![
                    field("topic", 1, Type::String, Label::Optional, None),
                    field("after", 2, Type::Uint64, Label::Optional, None),
                ],
                ..Default::default()
            },
            DescriptorProto {
                name: Some("ReadingBatch".into()),
                field: vec![
                    field("seq", 1, seq, Label::Optional, None),
                    field(
                        "readings",
                        2,
                        Type::Message,
                        Label::Repeated,
                        Some(".example.feed.v1.Reading"),
                    ),
                ],
                ..Default::default()
            },
            DescriptorProto {
                name: Some("Reading".into()),
                field: vec![
                    field("sensor", 1, Type::String, Label::Optional, None),
                    field("value", 2, Type::Int64, Label::Optional, None),
                ],
                ..Default::default()
            },
        ],
        service: vec![ServiceDescriptorProto {
            name: Some("Feed".into()),
            method: methods,
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn descriptor_set(types: Types, extra_method: Option<&str>) -> Vec<u8> {
    FileDescriptorSet {
        file: vec![file(types, extra_method)],
    }
    .encode_to_vec()
}

#[test]
fn the_example_descriptor_describes_the_example_service() {
    assert_eq!(
        EXAMPLE_DESCRIPTOR,
        descriptor_set(Types::Server, None).as_slice(),
        "docs/examples/streaming-grpc/feed.pb is out of date: run the ignored test \
         `regenerate_the_example_descriptor`"
    );
}

#[test]
#[ignore = "writes docs/examples/streaming-grpc/feed.pb"]
fn regenerate_the_example_descriptor() {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/examples/streaming-grpc/feed.pb");
    std::fs::write(path, descriptor_set(Types::Server, None)).unwrap();
}

/// What the test server does with calls.
#[derive(Default)]
struct Script {
    /// The log: (seq, sensor, value). A call sends those after the `after` of its request.
    log: Vec<(u64, String, i64)>,
    /// Drop the whole connection after this many messages sent on a call, once.
    drop_after: Option<usize>,
    /// End a call with status UNAVAILABLE after this many messages sent on it, once.
    unavailable_after: Option<usize>,
    /// End the stream with status OK once the message with this seq has been sent.
    end_after_seq: Option<u64>,
    /// Answer UNIMPLEMENTED to the method.
    unimplemented: bool,
    /// Serve the reflection service with the descriptor of the example service.
    reflection: bool,
    /// The `after` of each call made.
    resumed_from: Vec<u64>,
    /// The `authorization` metadata of each call made.
    authorization: Vec<String>,
    /// The topic of each call made.
    topics: Vec<String>,
    /// Reflection calls made.
    reflection_calls: usize,
}

struct Server {
    port: u16,
    script: Arc<Mutex<Script>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

fn frame(message: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(message.len() + 5);
    out.put_u8(0);
    out.put_u32(message.len() as u32);
    out.extend_from_slice(message);
    out.freeze()
}

/// The messages of every complete frame in `buffer`, removed from it.
fn take_frames(buffer: &mut BytesMut) -> Vec<Bytes> {
    let mut frames = Vec::new();
    while buffer.len() >= 5 {
        let len = u32::from_be_bytes([buffer[1], buffer[2], buffer[3], buffer[4]]) as usize;
        if buffer.len() < 5 + len {
            break;
        }
        buffer.advance(5);
        frames.push(buffer.split_to(len).freeze());
    }
    frames
}

fn trailers_only(
    respond: &mut h2::server::SendResponse<Bytes>,
    status: u32,
) -> Result<(), h2::Error> {
    let response = http::Response::builder()
        .status(200)
        .header("content-type", "application/grpc")
        .header("grpc-status", status.to_string())
        .body(())
        .unwrap();
    respond.send_response(response, true).map(|_| ())
}

fn ok_trailers(send: &mut h2::SendStream<Bytes>, status: u32) {
    let mut trailers = http::HeaderMap::new();
    trailers.insert("grpc-status", status.to_string().parse().unwrap());
    let _ = send.send_trailers(trailers);
}

async fn handle(
    request: http::Request<h2::RecvStream>,
    mut respond: h2::server::SendResponse<Bytes>,
    script: Arc<Mutex<Script>>,
    stop: Arc<AtomicBool>,
    kill: Arc<tokio::sync::Notify>,
) -> Result<(), h2::Error> {
    let (parts, mut body) = request.into_parts();
    let path = parts.uri.path().to_owned();
    let mut buffer = BytesMut::new();
    let reflection = path.ends_with(".ServerReflection/ServerReflectionInfo");
    if reflection {
        script.lock().unwrap().reflection_calls += 1;
        if !script.lock().unwrap().reflection {
            return trailers_only(&mut respond, 12);
        }
        let response = http::Response::builder()
            .status(200)
            .header("content-type", "application/grpc")
            .body(())
            .unwrap();
        let mut send = respond.send_response(response, false)?;
        while let Some(chunk) = body.data().await {
            let chunk = chunk?;
            body.flow_control().release_capacity(chunk.len())?;
            buffer.extend_from_slice(&chunk);
            for message in take_frames(&mut buffer) {
                let _ = ReflectionRequest::decode(message);
                let reply = ReflectionResponse {
                    kind: Some(reflection_response::Kind::Files(FileDescriptors {
                        file_descriptor_proto: vec![file(Types::Server, None).encode_to_vec()],
                    })),
                };
                send.send_data(frame(&reply.encode_to_vec()), false)?;
            }
        }
        ok_trailers(&mut send, 0);
        return Ok(());
    }
    while let Some(chunk) = body.data().await {
        let chunk = chunk?;
        body.flow_control().release_capacity(chunk.len())?;
        buffer.extend_from_slice(&chunk);
    }
    let request = take_frames(&mut buffer)
        .into_iter()
        .next()
        .and_then(|message| SubscribeRequest::decode(message).ok())
        .unwrap_or_default();
    let authorization = parts
        .headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let (unimplemented, drop_after, unavailable_after, end_after_seq) = {
        let mut script = script.lock().unwrap();
        script.resumed_from.push(request.after);
        script.authorization.push(authorization.clone());
        script.topics.push(request.topic.clone());
        (
            script.unimplemented,
            script.drop_after.take(),
            script.unavailable_after.take(),
            script.end_after_seq,
        )
    };
    if path != SERVICE || unimplemented {
        return trailers_only(&mut respond, 12);
    }
    if authorization != format!("Bearer {TOKEN}") {
        return trailers_only(&mut respond, 16);
    }
    let response = http::Response::builder()
        .status(200)
        .header("content-type", "application/grpc")
        .body(())
        .unwrap();
    let mut send = respond.send_response(response, false)?;
    let mut position = request.after;
    let mut sent = 0usize;
    while !stop.load(Ordering::SeqCst) {
        let next = script
            .lock()
            .unwrap()
            .log
            .iter()
            .find(|(seq, _, _)| *seq > position)
            .cloned();
        match next {
            Some((seq, sensor, value)) => {
                let message = ReadingBatch {
                    seq,
                    readings: vec![Reading { sensor, value }],
                };
                send.send_data(frame(&message.encode_to_vec()), false)?;
                position = seq;
                sent += 1;
                if drop_after.is_some_and(|limit| sent >= limit) {
                    // Give the client time to read what was sent: an abrupt reset can discard
                    // messages that are still buffered, which would only repeat the first call.
                    tokio::time::sleep(Duration::from_millis(400)).await;
                    kill.notify_one();
                    return Ok(());
                }
                if unavailable_after.is_some_and(|limit| sent >= limit) {
                    ok_trailers(&mut send, 14);
                    return Ok(());
                }
                if end_after_seq.is_some_and(|limit| seq >= limit) {
                    ok_trailers(&mut send, 0);
                    return Ok(());
                }
            }
            None => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    }
    Ok(())
}

async fn connection(
    socket: tokio::net::TcpStream,
    script: Arc<Mutex<Script>>,
    stop: Arc<AtomicBool>,
) {
    let Ok(mut connection) = h2::server::handshake(socket).await else {
        return;
    };
    let kill = Arc::new(tokio::sync::Notify::new());
    loop {
        tokio::select! {
            accepted = connection.accept() => {
                let Some(Ok((request, respond))) = accepted else { return };
                let (script, stop, kill) = (script.clone(), stop.clone(), kill.clone());
                tokio::spawn(async move {
                    let _ = handle(request, respond, script, stop, kill).await;
                });
            }
            () = kill.notified() => return,
        }
    }
}

impl Server {
    fn start() -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let script = Arc::new(Mutex::new(Script::default()));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let (script, stop) = (script.clone(), stop.clone());
            thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                runtime.block_on(async move {
                    let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                    while !stop.load(Ordering::SeqCst) {
                        if let Ok(Ok((socket, _))) =
                            tokio::time::timeout(Duration::from_millis(50), listener.accept()).await
                        {
                            tokio::spawn(connection(socket, script.clone(), stop.clone()));
                        }
                    }
                });
            })
        };
        Self {
            port,
            script,
            stop,
            handle: Some(handle),
        }
    }

    fn push(&self, seq: u64, sensor: &str, value: i64) {
        self.script
            .lock()
            .unwrap()
            .log
            .push((seq, sensor.to_owned(), value));
    }

    fn resumed_from(&self) -> Vec<u64> {
        self.script.lock().unwrap().resumed_from.clone()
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

/// A bundle in a temporary directory with the example manifest pointed at the test server.
struct Bundle {
    root: PathBuf,
    store: PathBuf,
    env: Vec<(String, String)>,
}

/// What a test changes in the example manifest and its descriptor.
struct Variant<'a> {
    replace: &'a [(&'a str, &'a str)],
    descriptor: Vec<u8>,
    token: &'a str,
}

impl Default for Variant<'_> {
    fn default() -> Self {
        Self {
            replace: &[],
            descriptor: EXAMPLE_DESCRIPTOR.to_vec(),
            token: TOKEN,
        }
    }
}

impl Bundle {
    fn new(
        port: u16,
        destination: &str,
        output: &str,
        store: PathBuf,
        variant: Variant<'_>,
        mut env: Vec<(String, String)>,
    ) -> Self {
        let root = std::env::temp_dir().join(format!(
            "runnel-grpc-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("pipelines")).unwrap();
        std::fs::create_dir_all(root.join("manifests/grpc-feed")).unwrap();
        let mut manifest = EXAMPLE.replace(
            "https://feed.example.com:443",
            &format!("http://127.0.0.1:{port}"),
        );
        for (from, to) in variant.replace {
            assert!(manifest.contains(from), "the example has no `{from}`");
            manifest = manifest.replace(from, to);
        }
        std::fs::write(root.join("manifests/grpc-feed/manifest.yaml"), manifest).unwrap();
        std::fs::write(root.join("manifests/grpc-feed/feed.pb"), variant.descriptor).unwrap();
        std::fs::write(
            root.join("pipelines/pipeline.yaml"),
            format!(
                "api_version: runnel/v1
kind: pipeline
id: grpc-feed
source:
  manifest: grpc-feed
  config:
    topic: readings
  secrets:
    api_key: env:{TOKEN_ENV}
  network:
    allow_hosts: [\"127.0.0.1\"]
    insecure_http_hosts: [\"127.0.0.1:{port}\"]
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
        env.push((TOKEN_ENV.into(), variant.token.into()));
        Self { root, store, env }
    }

    #[cfg(feature = "localfs")]
    fn local(port: u16, variant: Variant<'_>) -> Self {
        let store = std::env::temp_dir().join(format!(
            "runnel-grpc-store-{}-{}",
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
            store,
            variant,
            Vec::new(),
        )
    }

    #[cfg(feature = "gcs")]
    fn gcs(port: u16, bucket: &str, endpoint: &str, variant: Variant<'_>) -> Self {
        Self::new(
            port,
            &format!("  manifest: gcs\n  config:\n    bucket: {bucket}\n    format: csv"),
            "  prefix: stream/\n  write_mode: append\n  schema: {type: object, additionalProperties: true}",
            PathBuf::new(),
            variant,
            vec![("RUNNEL_GCS_LOOPBACK_ENDPOINT".into(), endpoint.to_owned())],
        )
    }

    #[cfg(feature = "s3")]
    fn s3(port: u16, bucket: &str, endpoint: &str, variant: Variant<'_>) -> Self {
        Self::new(
            port,
            &format!(
                "  manifest: s3\n  config:\n    bucket: {bucket}\n    region: us-east-1\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    format: parquet"
            ),
            "  prefix: stream/\n  write_mode: append\n  schema: {type: object, additionalProperties: true}",
            PathBuf::new(),
            variant,
            vec![
                ("AWS_ACCESS_KEY_ID".into(), "test".into()),
                ("AWS_SECRET_ACCESS_KEY".into(), "test".into()),
            ],
        )
    }

    #[cfg(feature = "azure")]
    fn azure(port: u16, container: &str, endpoint: &str, variant: Variant<'_>) -> Self {
        const KEY_ENV: &str = "RUNNEL_GRPC_TEST_AZURE_KEY";
        Self::new(
            port,
            &format!(
                "  manifest: azure_blob\n  config:\n    account: devacct\n    container: {container}\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n  secrets:\n    secret: env:{KEY_ENV}"
            ),
            "  prefix: stream/\n  write_mode: append\n  schema: {type: object, additionalProperties: true}",
            PathBuf::new(),
            variant,
            vec![(
                KEY_ENV.into(),
                "cnVubmVsLWVtdWxhdG9yLXRlc3Qta2V5LTAwMDA=".into(),
            )],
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

/// The longest one `runnel` child may run before the test kills it and fails with a message.
const CHILD_LIMIT: Duration = Duration::from_secs(120);

/// Wait for `child` for at most `limit`, collecting its output; kill it and fail on timeout, so a
/// hang never holds the shared build lock.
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

fn assert_failed_with(output: &Output, code: &str) {
    assert!(
        !output.status.success(),
        "the run must fail: {}",
        rendered(output)
    );
    assert!(
        rendered(output).contains(code),
        "expected {code}: {}",
        rendered(output)
    );
}

fn csv_values(text: &str) -> Vec<u64> {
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

/// The values committed into the local store, as a sorted set (delivery is at least once).
#[cfg(feature = "localfs")]
fn local_values(store: &Path) -> Vec<u64> {
    let mut values = Vec::new();
    let Ok(entries) = std::fs::read_dir(store.join("objects")) else {
        return values;
    };
    for entry in entries {
        let text =
            String::from_utf8_lossy(&std::fs::read(entry.unwrap().path()).unwrap()).into_owned();
        if text.contains("part-00000.csv") {
            values.extend(csv_values(&text));
        }
    }
    values.sort_unstable();
    values.dedup();
    values
}

#[cfg(feature = "localfs")]
fn local_token(store: &Path) -> Option<String> {
    let marker = b"pipelines/grpc-feed/commit-pointer.json";
    for entry in std::fs::read_dir(store.join("objects")).ok()? {
        let bytes = std::fs::read(entry.ok()?.path()).ok()?;
        if let Some(at) = bytes
            .windows(marker.len())
            .position(|window| window == marker)
        {
            return pointer_token(&bytes[at + marker.len()..]);
        }
    }
    None
}

#[cfg(feature = "localfs")]
#[test]
fn messages_over_time_are_committed_in_several_batches() {
    let server = Server::start();
    for seq in 1..=3 {
        server.push(seq, "a", seq as i64);
    }
    let bundle = Bundle::local(
        server.port,
        Variant {
            replace: &[
                ("window_seconds: 5", "window_seconds: 1"),
                ("max_duration_seconds: 3600", "max_duration_seconds: 4"),
            ],
            ..Variant::default()
        },
    );
    let feeder = {
        let script = server.script.clone();
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(1800));
            for seq in 4..=6 {
                script
                    .lock()
                    .unwrap()
                    .log
                    .push((seq, "b".into(), seq as i64));
            }
        })
    };
    let started = Instant::now();
    let output = bundle.run("grpc-batches-1");
    feeder.join().unwrap();
    let result = result(&output);
    assert_eq!(result["status"], "succeeded", "{}", rendered(&output));
    assert!(
        result["runs"].as_u64().unwrap_or(1) >= 2,
        "messages spread over time must commit in several batches: {result}"
    );
    assert!(started.elapsed() < Duration::from_secs(30));
    assert_eq!(local_values(&bundle.store), [1, 2, 3, 4, 5, 6]);
    assert_eq!(local_token(&bundle.store).as_deref(), Some("6"));
    let script = server.script.lock().unwrap();
    assert!(
        script
            .authorization
            .iter()
            .all(|value| value == &format!("Bearer {TOKEN}")),
        "the credential travels as metadata: {:?}",
        script.authorization
    );
    assert!(script.topics.iter().all(|topic| topic == "readings"));
}

#[cfg(feature = "localfs")]
#[test]
fn changing_a_grpc_position_field_warns_and_does_not_stop_the_stream() {
    let server = Server::start();
    server.push(1, "a", 1);
    server.script.lock().unwrap().end_after_seq = Some(1);
    let bundle = Bundle::local(
        server.port,
        Variant {
            replace: &[("form: grpc", "form: grpc\n      on_close: finish")],
            ..Variant::default()
        },
    );
    let output = bundle.run("grpc-before-drift");
    assert_eq!(
        result(&output)["status"],
        "succeeded",
        "{}",
        rendered(&output)
    );
    assert_eq!(local_token(&bundle.store).as_deref(), Some("1"));

    let path = bundle.root.join("manifests/grpc-feed/manifest.yaml");
    let manifest = std::fs::read_to_string(&path).unwrap();
    std::fs::write(
        &path,
        manifest.replace("field: [seq]", "field: [readings, '0', value]"),
    )
    .unwrap();
    // A changed cursor is not drift and never stops the stream: the run warns, and goes on from
    // the stored position when it still reads, or starts the feed again when it does not. The
    // feed has one more message, and ends after it, so the run finishes either way.
    server.push(2, "a", 2);
    server.script.lock().unwrap().end_after_seq = Some(2);
    let output = bundle.run("grpc-position-change");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stderr.contains("RNL-SCHEMA-DRIFT-BREAKING"), "{stderr}");
    let diagnostic = stderr
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|diagnostic| diagnostic["code"] == "RNL-STATE-IDENTITY-MISMATCH")
        .expect("the changed cursor is reported");
    assert!(
        matches!(
            diagnostic["outcome"].as_str(),
            Some("continued" | "restarted")
        ),
        "{diagnostic}"
    );
    assert_eq!(diagnostic["field"], "cursor_field");
    assert_eq!(diagnostic["old_type"], "seq");
    assert_eq!(diagnostic["new_type"], "readings.0.value");
}

#[cfg(feature = "localfs")]
#[test]
fn a_dropped_connection_resumes_from_the_committed_position() {
    let server = Server::start();
    for seq in 1..=6 {
        server.push(seq, "s", seq as i64);
    }
    {
        let mut script = server.script.lock().unwrap();
        script.drop_after = Some(3);
        script.end_after_seq = Some(6);
    }
    let bundle = Bundle::local(
        server.port,
        Variant {
            replace: &[
                ("max_records: 500", "max_records: 2"),
                ("window_seconds: 5", "window_seconds: 1"),
                ("max_duration_seconds: 3600", "max_duration_seconds: 10"),
                ("initial_delay_ms: 1000", "initial_delay_ms: 50"),
            ],
            ..Variant::default()
        },
    );
    let output = bundle.run("grpc-drop-1");
    let result = result(&output);
    assert_eq!(result["status"], "succeeded", "{}", rendered(&output));
    assert_eq!(local_values(&bundle.store), [1, 2, 3, 4, 5, 6]);
    assert_eq!(local_token(&bundle.store).as_deref(), Some("6"));
    let resumed = server.resumed_from();
    assert!(
        resumed.len() >= 2 && resumed[0] == 0 && resumed[1] == 3,
        "expected a second call from position 3 after batches (1,2) and (3) committed, got {resumed:?}"
    );
}

#[cfg(feature = "localfs")]
#[test]
fn a_call_ended_with_unavailable_is_resumed_from_the_committed_position() {
    let server = Server::start();
    for seq in 1..=4 {
        server.push(seq, "u", seq as i64);
    }
    {
        let mut script = server.script.lock().unwrap();
        script.unavailable_after = Some(2);
        script.end_after_seq = Some(4);
    }
    let bundle = Bundle::local(
        server.port,
        Variant {
            replace: &[
                ("max_records: 500", "max_records: 2"),
                ("window_seconds: 5", "window_seconds: 1"),
                ("max_duration_seconds: 3600", "max_duration_seconds: 10"),
                ("initial_delay_ms: 1000", "initial_delay_ms: 50"),
            ],
            ..Variant::default()
        },
    );
    let output = bundle.run("grpc-unavailable-1");
    let result = result(&output);
    assert_eq!(result["status"], "succeeded", "{}", rendered(&output));
    assert_eq!(local_values(&bundle.store), [1, 2, 3, 4]);
    assert_eq!(server.resumed_from().get(1), Some(&2));
}

#[cfg(feature = "localfs")]
#[test]
fn an_oversized_message_is_refused_without_advancing_the_position() {
    let server = Server::start();
    server.push(1, "ok", 1);
    server.push(2, "ok", 2);
    let bundle = Bundle::local(
        server.port,
        Variant {
            replace: &[
                ("max_records: 500", "max_records: 2"),
                ("window_seconds: 5", "window_seconds: 1"),
                ("max_event_bytes: 262144", "max_event_bytes: 1024"),
                ("max_duration_seconds: 3600", "max_duration_seconds: 2"),
            ],
            ..Variant::default()
        },
    );
    let first = bundle.run("grpc-oversize-1");
    assert_eq!(
        result(&first)["status"],
        "succeeded",
        "{}",
        rendered(&first)
    );
    assert_eq!(local_values(&bundle.store), [1, 2]);
    assert_eq!(local_token(&bundle.store).as_deref(), Some("2"));

    server.push(3, &"x".repeat(2048), 3);
    let output = bundle.run("grpc-oversize-2");
    assert_failed_with(&output, "RNL-EXECUTION-STREAM-EVENT-TOO-LARGE");
    assert_eq!(local_values(&bundle.store), [1, 2]);
    assert_eq!(local_token(&bundle.store).as_deref(), Some("2"));
}

#[cfg(feature = "localfs")]
#[test]
fn a_method_the_descriptor_does_not_define_is_refused() {
    let server = Server::start();
    server.push(1, "m", 1);
    let bundle = Bundle::local(
        server.port,
        Variant {
            replace: &[("Feed/Subscribe", "Feed/Missing")],
            ..Variant::default()
        },
    );
    let output = bundle.run("grpc-method-1");
    assert_failed_with(&output, "RNL-EXECUTION-STREAM-GRPC-METHOD");
    assert!(
        server.resumed_from().is_empty(),
        "no call is made for a method nobody defines"
    );
}

#[cfg(feature = "localfs")]
#[test]
fn a_method_the_server_does_not_offer_is_refused() {
    let server = Server::start();
    server.push(1, "m", 1);
    server.script.lock().unwrap().unimplemented = true;
    let bundle = Bundle::local(server.port, Variant::default());
    let output = bundle.run("grpc-method-2");
    assert_failed_with(&output, "RNL-EXECUTION-STREAM-GRPC-METHOD");
}

#[cfg(feature = "localfs")]
#[test]
fn a_descriptor_that_does_not_match_the_server_is_refused() {
    let server = Server::start();
    server.push(1, "d", 1);
    let bundle = Bundle::local(
        server.port,
        Variant {
            descriptor: descriptor_set(Types::SeqAsString, None),
            ..Variant::default()
        },
    );
    let output = bundle.run("grpc-descriptor-1");
    assert_failed_with(&output, "RNL-EXECUTION-STREAM-GRPC-DESCRIPTOR");
    assert_eq!(local_token(&bundle.store), None);
}

#[cfg(feature = "localfs")]
#[test]
fn a_request_that_does_not_fit_the_request_message_is_refused() {
    let server = Server::start();
    server.push(1, "d", 1);
    let bundle = Bundle::local(
        server.port,
        Variant {
            replace: &[("topic: \"{{ config['topic'] }}\"", "nonexistent_field: 1")],
            ..Variant::default()
        },
    );
    let output = bundle.run("grpc-descriptor-2");
    assert_failed_with(&output, "RNL-EXECUTION-STREAM-GRPC-DESCRIPTOR");
}

#[cfg(feature = "localfs")]
#[test]
fn refused_credentials_fail_as_a_configuration_error() {
    let server = Server::start();
    server.push(1, "c", 1);
    let bundle = Bundle::local(
        server.port,
        Variant {
            token: "not-the-token",
            ..Variant::default()
        },
    );
    let output = bundle.run("grpc-auth-1");
    assert_failed_with(&output, "RNL-EXECUTION-CONFIGURATION");
    assert_eq!(
        server.resumed_from().len(),
        1,
        "a refusal that retrying cannot change is not retried"
    );
}

#[cfg(feature = "localfs")]
#[test]
fn message_types_can_come_from_server_reflection() {
    let server = Server::start();
    for seq in 1..=3 {
        server.push(seq, "r", seq as i64);
    }
    {
        let mut script = server.script.lock().unwrap();
        script.reflection = true;
        script.end_after_seq = Some(3);
    }
    let bundle = Bundle::local(
        server.port,
        Variant {
            replace: &[
                ("descriptor_file: feed.pb", "reflection: true"),
                ("window_seconds: 5", "window_seconds: 1"),
                ("max_duration_seconds: 3600", "max_duration_seconds: 10"),
            ],
            ..Variant::default()
        },
    );
    let output = bundle.run("grpc-reflection-1");
    assert_eq!(
        result(&output)["status"],
        "succeeded",
        "{}",
        rendered(&output)
    );
    assert_eq!(local_values(&bundle.store), [1, 2, 3]);
    assert!(server.script.lock().unwrap().reflection_calls >= 1);
}

#[cfg(feature = "localfs")]
#[test]
fn a_descriptor_file_outside_the_manifest_folder_is_refused() {
    let server = Server::start();
    let bundle = Bundle::local(
        server.port,
        Variant {
            replace: &[("descriptor_file: feed.pb", "descriptor_file: ../feed.pb")],
            ..Variant::default()
        },
    );
    let output = bundle.validate();
    assert_failed_with(&output, "RNL-GRPC-DESCRIPTOR-OUTSIDE-BUNDLE");
}

#[cfg(feature = "localfs")]
#[test]
fn plain_text_is_refused_for_a_host_the_pipeline_does_not_list() {
    let server = Server::start();
    server.push(1, "p", 1);
    let bundle = Bundle::local(server.port, Variant::default());
    let pipeline = bundle.root.join("pipelines/pipeline.yaml");
    let text = std::fs::read_to_string(&pipeline).unwrap();
    let without = text
        .lines()
        .filter(|line| !line.contains("insecure_http_hosts"))
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(&pipeline, without).unwrap();
    let output = bundle.run("grpc-plain-1");
    assert_failed_with(&output, "RNL-EGRESS-INSECURE-HTTP-HOST-NOT-LISTED");
    assert!(server.resumed_from().is_empty());
}

#[cfg(feature = "gcs")]
#[test]
fn a_grpc_stream_commits_to_gcs_and_resumes() {
    let fake = fake_gcs::FakeGcs::start();
    let server = Server::start();
    for seq in 1..=2 {
        server.push(seq, "g", seq as i64);
    }
    let bundle = Bundle::gcs(
        server.port,
        "grpc-gcs-bucket",
        &fake.endpoint(),
        Variant {
            replace: &[
                ("max_records: 500", "max_records: 2"),
                ("window_seconds: 5", "window_seconds: 1"),
                ("max_duration_seconds: 3600", "max_duration_seconds: 3"),
            ],
            ..Variant::default()
        },
    );
    let first = bundle.run("grpc-gcs-1");
    assert_eq!(
        result(&first)["status"],
        "succeeded",
        "{}",
        rendered(&first)
    );
    let token = |fake: &fake_gcs::FakeGcs| {
        fake.objects("grpc-gcs-bucket")
            .into_iter()
            .find(|(name, _)| name.ends_with("/commit-pointer.json"))
            .and_then(|(_, (_, body))| pointer_token(&body))
    };
    assert_eq!(token(&fake).as_deref(), Some("2"));
    for seq in 3..=4 {
        server.push(seq, "g", seq as i64);
    }
    let second = bundle.run("grpc-gcs-2");
    assert_eq!(
        result(&second)["status"],
        "succeeded",
        "{}",
        rendered(&second)
    );
    assert_eq!(token(&fake).as_deref(), Some("4"));
    let mut values = Vec::new();
    for (name, (_, body)) in fake.objects("grpc-gcs-bucket") {
        if name.ends_with(".csv") {
            values.extend(csv_values(&String::from_utf8_lossy(&body)));
        }
    }
    values.sort_unstable();
    values.dedup();
    assert_eq!(values, [1, 2, 3, 4]);
    assert!(
        server.resumed_from().contains(&2),
        "{:?}",
        server.resumed_from()
    );
}

#[cfg(feature = "s3")]
#[test]
fn a_grpc_stream_commits_to_s3_and_resumes() {
    let fake = object_doubles::FakeS3::start();
    let server = Server::start();
    for seq in 1..=2 {
        server.push(seq, "s3", seq as i64);
    }
    let bundle = Bundle::s3(
        server.port,
        "grpc-s3-bucket",
        fake.endpoint(),
        Variant {
            replace: &[
                ("max_records: 500", "max_records: 2"),
                ("window_seconds: 5", "window_seconds: 1"),
                ("max_duration_seconds: 3600", "max_duration_seconds: 3"),
            ],
            ..Variant::default()
        },
    );
    let token = |fake: &object_doubles::FakeS3| {
        fake.keys()
            .into_iter()
            .find(|key| key.ends_with("/commit-pointer.json"))
            .and_then(|key| key.strip_prefix("grpc-s3-bucket/").map(str::to_owned))
            .and_then(|key| fake.get("grpc-s3-bucket", &key))
            .and_then(|body| pointer_token(&body))
    };
    let first = bundle.run("grpc-s3-1");
    assert_eq!(
        result(&first)["status"],
        "succeeded",
        "{}",
        rendered(&first)
    );
    assert_eq!(token(&fake).as_deref(), Some("2"));
    for seq in 3..=4 {
        server.push(seq, "s3", seq as i64);
    }
    let second = bundle.run("grpc-s3-2");
    assert_eq!(
        result(&second)["status"],
        "succeeded",
        "{}",
        rendered(&second)
    );
    assert_eq!(token(&fake).as_deref(), Some("4"));
    assert!(
        fake.keys()
            .iter()
            .filter(|key| key.ends_with(".parquet"))
            .count()
            >= 2,
        "S3 holds committed parts for both batches: {:?}",
        fake.keys()
    );
    assert!(
        server.resumed_from().contains(&2),
        "{:?}",
        server.resumed_from()
    );
}

#[cfg(feature = "azure")]
#[test]
fn a_grpc_stream_commits_to_azure_blob_and_resumes() {
    let fake = object_doubles::FakeAzureBlob::start();
    let server = Server::start();
    for seq in 1..=2 {
        server.push(seq, "az", seq as i64);
    }
    let bundle = Bundle::azure(
        server.port,
        "grpc-az-container",
        fake.endpoint(),
        Variant {
            replace: &[
                ("max_records: 500", "max_records: 2"),
                ("window_seconds: 5", "window_seconds: 1"),
                ("max_duration_seconds: 3600", "max_duration_seconds: 3"),
            ],
            ..Variant::default()
        },
    );
    let token = |fake: &object_doubles::FakeAzureBlob| {
        let prefix = "devacct/grpc-az-container/";
        fake.keys()
            .into_iter()
            .find(|key| key.ends_with("/commit-pointer.json"))
            .and_then(|key| key.strip_prefix(prefix).map(str::to_owned))
            .and_then(|blob| fake.get("devacct", "grpc-az-container", &blob))
            .and_then(|body| pointer_token(&body))
    };
    let first = bundle.run("grpc-az-1");
    assert_eq!(
        result(&first)["status"],
        "succeeded",
        "{}",
        rendered(&first)
    );
    assert_eq!(token(&fake).as_deref(), Some("2"));
    for seq in 3..=4 {
        server.push(seq, "az", seq as i64);
    }
    let second = bundle.run("grpc-az-2");
    assert_eq!(
        result(&second)["status"],
        "succeeded",
        "{}",
        rendered(&second)
    );
    assert_eq!(token(&fake).as_deref(), Some("4"));
    assert!(
        fake.keys()
            .iter()
            .filter(|key| key.ends_with(".parquet"))
            .count()
            >= 2,
        "Azure Blob holds committed parts for both batches: {:?}",
        fake.keys()
    );
    assert!(
        server.resumed_from().contains(&2),
        "{:?}",
        server.resumed_from()
    );
}

/// The gRPC form through `runnel run` into a local destination that writes Avro, judged against
/// the output contract (`output_contract_check`, the same code that judges the other streaming
/// forms): the six `_runnel_*` columns in the names and types of the contract and the recorded
/// contract version.
#[cfg(feature = "localfs")]
mod output_contract_conformance {
    use super::{Bundle, NEXT, Server, Variant, output_contract_check as check, rendered, result};
    use std::sync::atomic::Ordering;

    #[test]
    fn grpc_rows_carry_the_output_contract() {
        let server = Server::start();
        for seq in 1..=3 {
            server.push(seq, "g", seq as i64);
        }
        server.script.lock().unwrap().end_after_seq = Some(3);
        let store = std::env::temp_dir().join(format!(
            "runnel-grpc-contract-store-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&store);
        let bundle = Bundle::new(
            server.port,
            &format!(
                "  manifest: local\n  config:\n    path: {}\n    format: avro",
                serde_json::to_string(store.to_str().unwrap()).unwrap()
            ),
            "  write_mode: append\n  schema: {type: object, properties: {sensor: {type: string}, value: {type: integer}}}",
            store,
            Variant {
                replace: &[
                    ("window_seconds: 5", "window_seconds: 1"),
                    ("max_duration_seconds: 3600", "max_duration_seconds: 10"),
                    ("initial_delay_ms: 1000", "initial_delay_ms: 50"),
                ],
                ..Variant::default()
            },
            Vec::new(),
        );
        let output = bundle.run("grpc-contract-1");
        assert_eq!(
            result(&output)["status"],
            "succeeded",
            "{}",
            rendered(&output)
        );
        let stream = check::stream_key("readings");
        let rows = check::assert_output_contract(&bundle.store, "grpc-feed", &stream);
        let mut values: Vec<i64> = rows
            .iter()
            .map(|row| {
                let record = check::payload(row);
                assert_eq!(record["sensor"], "g");
                record["value"].as_i64().expect("a value")
            })
            .collect();
        values.sort_unstable();
        assert_eq!(values, [1, 2, 3]);
        assert_eq!(
            check::committed_token(&bundle.store, "grpc-feed", &stream).as_deref(),
            Some("3")
        );
    }
}
