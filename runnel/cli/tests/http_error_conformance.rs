#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
#![cfg(all(feature = "http", any(feature = "gcs", feature = "localfs")))]

//! Independent expectations from pinned CDK v7.32.0, exercised through the real
//! CLI and HTTPS adapter. See docs/compatibility/http-error-conformance.md.
#[path = "support/native.rs"]
mod native;
use serde_json::{Value, json};
#[path = "support/legacy_args.rs"]
mod legacy_args;
use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::PathBuf,
    process::{Command, Output, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

#[path = "http_error_conformance/followup.rs"]
mod followup;
#[path = "http_error_conformance/operational.rs"]
mod operational;
#[path = "http_error_conformance/url_secret.rs"]
mod url_secret;

#[cfg(feature = "duckdb")]
#[path = "http_error_conformance/local_composition.rs"]
mod local_composition;

const CANARY: &str = "HTTP-PROVIDER-SECRET-MUST-NOT-LEAK";
const RECORDS: &[u8] = br#"{"items":[{"id":7}]}"#;

#[derive(Clone)]
struct Reply {
    status: Option<u16>,
    body: Vec<u8>,
    retry_after: Option<u64>,
    content_length: bool,
    allow_disconnect: bool,
    /// `Location` names the request's own target, as a server that redirects to itself does.
    echo_target: bool,
}
impl Reply {
    fn new(status: u16, body: &[u8]) -> Self {
        Self {
            status: Some(status),
            body: body.to_vec(),
            retry_after: None,
            content_length: true,
            allow_disconnect: false,
            echo_target: false,
        }
    }
    fn echoing_target(mut self) -> Self {
        self.echo_target = true;
        self
    }
    fn error(status: u16) -> Self {
        Self::new(status, format!("{{\"error\":\"{CANARY}\"}}").as_bytes())
    }
    fn oversized(status: u16, content_length: bool) -> Self {
        let mut reply = Self::new(
            status,
            format!("{{\"secret\":\"{}\"}}", CANARY.repeat(64)).as_bytes(),
        );
        reply.content_length = content_length;
        reply.allow_disconnect = true;
        reply
    }
    fn retry_after(mut self, seconds: u64) -> Self {
        self.retry_after = Some(seconds);
        self
    }
    fn close_before_headers() -> Self {
        Self {
            status: None,
            body: Vec::new(),
            retry_after: None,
            content_length: true,
            allow_disconnect: false,
            echo_target: false,
        }
    }
}

/// One self-signed `localhost` certificate for every fixture of this process. Debug-build key
/// generation is CPU-heavy; generating one per fixture, in parallel tests, starved the fixtures'
/// own I/O timeouts under load. Each fixture still writes the CA file it hands its client.
struct FixtureCertificate {
    pem: String,
    key_der: Vec<u8>,
    cert_der: rustls::pki_types::CertificateDer<'static>,
}

fn shared_certificate() -> &'static FixtureCertificate {
    static CERTIFICATE: std::sync::OnceLock<FixtureCertificate> = std::sync::OnceLock::new();
    CERTIFICATE.get_or_init(|| {
        let certificate = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        FixtureCertificate {
            pem: certificate.cert.pem(),
            key_der: certificate.signing_key.serialize_der(),
            cert_der: certificate.cert.der().clone(),
        }
    })
}

struct Fixture {
    dir: PathBuf,
    url: String,
    requests: Arc<Mutex<Vec<String>>>,
    request_times: Arc<Mutex<Vec<Instant>>>,
    stop: Arc<AtomicBool>,
    server: Option<thread::JoinHandle<()>>,
}
impl Fixture {
    fn new(replies: Vec<Reply>) -> Self {
        assert!(!replies.is_empty());
        Self::with_backend(replies, None)
    }

    fn postman(address: SocketAddr, scenario: &str) -> Self {
        assert!(address.ip().is_loopback(), "simulation must remain local");
        Self::with_backend(
            Vec::new(),
            Some((address, format!("/api/{scenario}/{}", uuid::Uuid::new_v4()))),
        )
    }

    fn with_backend(replies: Vec<Reply>, upstream: Option<(SocketAddr, String)>) -> Self {
        let dir =
            std::env::temp_dir().join(format!("runnel-http-conformance-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let certificate = shared_certificate();
        std::fs::write(dir.join("ca.pem"), &certificate.pem).unwrap();
        let key = rustls::pki_types::PrivatePkcs8KeyDer::from(certificate.key_der.clone());
        let config = Arc::new(
            rustls::ServerConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![certificate.cert_der.clone()], key.into())
            .unwrap(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!(
            "https://localhost:{}/items",
            listener.local_addr().unwrap().port()
        );
        let requests = Arc::new(Mutex::new(Vec::new()));
        let request_times = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let server_requests = requests.clone();
        let server_times = request_times.clone();
        let server_stop = stop.clone();
        let server = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(30);
            while !server_stop.load(Ordering::Acquire) && Instant::now() < deadline {
                let socket = match listener.accept() {
                    Ok((socket, _)) => socket,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    Err(error) => panic!("TLS fixture accept failed: {error}"),
                };
                // Accepted sockets inherit nonblocking mode on some platforms.
                socket.set_nonblocking(false).unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                socket
                    .set_write_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                let mut tls = rustls::StreamOwned::new(
                    rustls::ServerConnection::new(config.clone()).unwrap(),
                    socket,
                );
                let mut request = Vec::new();
                let mut byte = [0; 1];
                while !request.ends_with(b"\r\n\r\n") {
                    tls.read_exact(&mut byte)
                        .expect("fixture receives HTTPS request");
                    request.push(byte[0]);
                    assert!(request.len() < 16_384, "unbounded fixture request");
                }
                let request = String::from_utf8(request).unwrap();
                let first_line = request.lines().next().unwrap().to_owned();
                let body_length = request
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap())
                    })
                    .unwrap_or(0);
                assert!(body_length <= 16_384, "bounded fixture request body");
                let mut body = vec![0; body_length];
                tls.read_exact(&mut body)
                    .expect("fixture receives complete request body");
                let index = {
                    let mut observed = server_requests.lock().unwrap();
                    let index = observed.len();
                    observed.push(first_line);
                    index
                };
                server_times.lock().unwrap().push(Instant::now());
                if let Some((address, prefix)) = &upstream {
                    // The production client still performs HTTPS and validates the fixture CA.
                    // Forward the complete HTTP exchange to the actual local Postman member.
                    let mut remote = TcpStream::connect_timeout(address, Duration::from_secs(5))
                        .expect("local Postman simulation is listening");
                    remote
                        .set_read_timeout(Some(Duration::from_secs(10)))
                        .unwrap();
                    remote
                        .set_write_timeout(Some(Duration::from_secs(10)))
                        .unwrap();
                    let mut lines = request.lines();
                    let first = lines.next().unwrap().split_whitespace().collect::<Vec<_>>();
                    write!(
                        remote,
                        "{} {prefix}{} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n",
                        first[0], first[1]
                    )
                    .unwrap();
                    for line in lines.filter(|line| !line.is_empty()) {
                        let name = line.split_once(':').unwrap().0;
                        if !name.eq_ignore_ascii_case("host")
                            && !name.eq_ignore_ascii_case("connection")
                        {
                            write!(remote, "{line}\r\n").unwrap();
                        }
                    }
                    remote.write_all(b"\r\n").unwrap();
                    remote.write_all(&body).unwrap();
                    let mut response = Vec::new();
                    remote
                        .take(16 * 1024 * 1024)
                        .read_to_end(&mut response)
                        .unwrap();
                    assert!(response.starts_with(b"HTTP/1.1 "), "Postman returned HTTP");
                    tls.write_all(&response).unwrap();
                    tls.flush().unwrap();
                    continue;
                }
                let reply = &replies[index.min(replies.len() - 1)];
                let Some(status) = reply.status else {
                    // TLS and the request succeeded, but no HTTP response arrived.
                    drop(tls);
                    continue;
                };
                // A same-origin Location proves that rejected 3xx responses are
                // never followed, including when the target would be reachable.
                let retry_after = reply
                    .retry_after
                    .map(|seconds| format!("Retry-After: {seconds}\r\n"))
                    .unwrap_or_default();
                let content_length = if reply.content_length {
                    format!("Content-Length: {}\r\n", reply.body.len())
                } else {
                    String::new()
                };
                let location = if reply.echo_target {
                    let target = request
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or("/")
                        .to_owned();
                    format!("Location: {target}\r\n")
                } else {
                    "Location: /redirect-target\r\n".to_owned()
                };
                let headers = format!(
                    "HTTP/1.1 {status} Fixture\r\nContent-Type: application/json\r\n{content_length}{location}X-Provider-Secret: {CANARY}\r\n{retry_after}Connection: close\r\n\r\n"
                );
                let sent = (|| -> std::io::Result<()> {
                    tls.write_all(headers.as_bytes())?;
                    tls.flush()?;
                    // Close-framed bodies cross the adapter's limit while streaming.
                    for chunk in reply.body.chunks(64) {
                        tls.write_all(chunk)?;
                        tls.flush()?;
                    }
                    Ok(())
                })();
                if !reply.allow_disconnect {
                    sent.unwrap();
                }
            }
        });
        Self {
            dir,
            url,
            requests,
            request_times,
            stop,
            server: Some(server),
        }
    }

    fn read(&self, handler: Option<Value>, path: Value, max_retries: usize) -> Output {
        self.command(handler, path, max_retries, "read")
    }

    fn command(
        &self,
        handler: Option<Value>,
        path: Value,
        max_retries: usize,
        operation: &str,
    ) -> Output {
        self.custom_command(handler, path, max_retries, operation, None, &[])
    }

    #[allow(clippy::too_many_arguments)]
    fn custom_command(
        &self,
        handler: Option<Value>,
        path: Value,
        max_retries: usize,
        operation: &str,
        authenticator: Option<Value>,
        args: &[&str],
    ) -> Output {
        let mut requester = json!({"type":"HttpRequester", "url":self.url});
        if let Some(authenticator) = authenticator {
            requester["authenticator"] = authenticator;
        }
        if let Some(handler) = handler {
            requester["error_handler"] = handler;
        }
        let mut source = json!({
            "type":"DeclarativeSource", "version":"7.32.0",
            "check":{"type":"CheckStream", "stream_names":["items"]},
            "streams":[{"type":"DeclarativeStream", "name":"items", "retriever":{
                "type":"SimpleRetriever", "requester":requester,
                "record_selector":{"type":"RecordSelector", "extractor":{"type":"DpathExtractor", "field_path":path}}
            }}]
        });
        if operation == "discover" {
            // Static catalog discovery makes no request. A dynamic schema forces
            // discovery through the real requester and HTTP error boundary.
            source["streams"][0]["schema_loader"] = json!({
                "type":"DynamicSchemaLoader",
                "retriever":source["streams"][0]["retriever"].clone(),
                "schema_type_identifier":{
                    "schema_pointer":["fields"], "key_pointer":["name"],
                    "type_pointer":["kind"]
                }
            });
        }
        source["spec"] = json!({"type":"Spec", "connection_specification":{
            "type":"object", "properties":{"sensitive_canary":{"type":"string"}}
        }});
        self.run_source(native::native_value(source), max_retries, operation, args)
    }

    /// `check`, `discover` or `read` over a native manifest of the stream `items` at this
    /// fixture, with the zero-second constant backoff of `fast_handler`.
    fn native_command(&self, records_path: Value, max_retries: usize, operation: &str) -> Output {
        let (origin, _) = self
            .url
            .rsplit_once("/items")
            .expect("the fixture serves /items");
        let stream = json!({
            "name": "items", "path": "items", "records_path": records_path,
            "retry": {"backoff": [{"constant": {"delay_seconds": 0}}]}
        });
        let mut manifest_extra = json!({});
        if operation == "discover" {
            // Static catalog discovery makes no request. A group of dynamic streams whose
            // instances are the records of a request sends it when the manifest loads, through
            // the real requester and HTTP error boundary. (A schema read from an endpoint,
            // `schema.from_endpoint`, is refused when the manifest loads.)
            manifest_extra = json!({"dynamic_streams": [{
                "name": "listed",
                "instances": {"request": {
                    "path": "items", "records_path": ["items"],
                    "retry": {"backoff": [{"constant": {"delay_seconds": 0}}]}
                }},
                "template": {
                    "name": "item_{{ instance.id }}", "path": "items", "records_path": ["items"],
                    "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
                }
            }]});
        }
        let source = json!({
            "api_version": "runnel/v1", "kind": "manifest", "id": "http-conformance",
            "version": "0.1.0", "base_url": format!("{origin}/"),
            "config_schema": {"type": "object", "additionalProperties": false,
                "properties": {"sensitive_canary": {"type": "string"}}},
            "check": {"stream_names": ["items"]},
            "streams": [stream]
        });
        let mut source = source;
        source
            .as_object_mut()
            .unwrap()
            .extend(manifest_extra.as_object().unwrap().clone());
        self.run_source(source, max_retries, operation, &[])
    }

    fn run_source(
        &self,
        source: Value,
        max_retries: usize,
        operation: &str,
        args: &[&str],
    ) -> Output {
        std::fs::write(
            self.dir.join("source.json"),
            serde_json::to_vec(&source).unwrap(),
        )
        .unwrap();
        let mut limits = serde_json::Map::new();
        limits.insert("max_retries".into(), json!(max_retries));
        limits.insert("deadline_seconds".into(), json!(20));
        let mut extra_args: Vec<String> = Vec::new();
        let mut idx = 0;
        while idx < args.len() {
            let key = match args[idx] {
                "--max-requests" => Some("max_requests"),
                "--max-pages" => Some("max_pages"),
                "--max-records" => Some("max_records"),
                "--max-response-bytes" => Some("max_response_bytes"),
                "--max-total-bytes" => Some("max_total_bytes"),
                "--max-partitions" => Some("max_partitions"),
                "--max-retries" => Some("max_retries"),
                "--max-retry-delay-seconds" => Some("max_retry_delay_seconds"),
                "--deadline-seconds" => Some("deadline_seconds"),
                _ => None,
            };
            if let Some(key) = key
                && let Some(val) = args.get(idx + 1)
            {
                limits.insert(key.into(), json!(val.parse::<u64>().unwrap()));
                idx += 2;
            } else {
                extra_args.push(args[idx].to_owned());
                idx += 1;
            }
        }
        std::fs::write(
            self.dir.join("connection.json"),
            serde_json::to_vec(&json!({
                "id":"http-conformance", "streams":[{"name":"items", "sync_mode":"full_refresh"}],
                "config":{"sensitive_canary":CANARY},
                "limits": Value::Object(limits)
            }))
            .unwrap(),
        )
        .unwrap();
        let mut command_args: Vec<String> = Vec::new();

        command_args.extend([
            operation.to_owned(),
            "--connection".to_owned(),
            self.dir
                .join("connection.json")
                .to_string_lossy()
                .into_owned(),
        ]);
        if operation != "read" {
            command_args.push("--json".to_owned());
        }

        command_args.extend([
            "--source".to_owned(),
            self.dir.join("source.json").to_string_lossy().into_owned(),
        ]);
        command_args.extend(extra_args);
        let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
        command
            .args(legacy_args::expand(&command_args))
            .env("RUNNEL_TEST_CA_CERT", self.dir.join("ca.pem"));
        bounded_output(&mut command)
    }

    fn session_authenticator(&self) -> Value {
        json!({
            "type":"SessionTokenAuthenticator",
            "login_requester":{"type":"HttpRequester", "url":self.url.replace("/items", "/login"), "http_method":"POST"},
            "session_token_path":["token"],
            "request_authentication":{"type":"Bearer"}
        })
    }

    fn observed_requests(&self) -> Vec<String> {
        self.requests.lock().unwrap().clone()
    }

    fn attempts(&self) -> usize {
        let requests = self.requests.lock().unwrap();
        assert!(
            requests.iter().all(|line| line == "GET /items HTTP/1.1"),
            "unexpected request: {requests:?}"
        );
        requests.len()
    }

    #[cfg(feature = "duckdb")]
    fn local_run(&self, source: &Value) -> Output {
        for (name, document) in [
            ("source.json", source.clone()),
            (
                "connection.json",
                json!({"id":"postman-hardening", "streams":[{"name":"items", "sync_mode":"full_refresh"}]}),
            ),
            (
                "destination.json",
                json!({"type":"duckdb", "path":self.dir.join("data.duckdb"), "table_prefix":"runnel", "write_mode":"overwrite", "schema":{"type":"object","properties":{"id":{"type":"integer"}}}}),
            ),
        ] {
            std::fs::write(
                self.dir.join(name),
                serde_json::to_vec(&native::native_value(document)).unwrap(),
            )
            .unwrap();
        }
        bounded_output(
            Command::new(env!("CARGO_BIN_EXE_runnel"))
                .args(legacy_args::expand(&[
                    "run".to_owned(),
                    "--source".to_owned(),
                    self.dir.join("source.json").to_string_lossy().into_owned(),
                    "--connection".to_owned(),
                    self.dir
                        .join("connection.json")
                        .to_string_lossy()
                        .into_owned(),
                    "--destination".to_owned(),
                    self.dir
                        .join("destination.json")
                        .to_string_lossy()
                        .into_owned(),
                    "--idempotency-key".to_owned(),
                    "local-postman".to_owned(),
                    "--json".to_owned(),
                ]))
                .env("RUNNEL_TEST_CA_CERT", self.dir.join("ca.pem")),
        )
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(server) = self.server.take() {
            let result = server.join();
            if !thread::panicking() {
                result.unwrap();
            }
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn bounded_output(command: &mut Command) -> Output {
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // Drain both pipes while waiting, so either stream can exceed pipe capacity.
    let drain = |mut pipe: Box<dyn Read + Send>| {
        thread::spawn(move || {
            let mut bytes = Vec::new();
            pipe.read_to_end(&mut bytes).unwrap();
            bytes
        })
    };
    let stdout = drain(Box::new(child.stdout.take().unwrap()));
    let stderr = drain(Box::new(child.stderr.take().unwrap()));
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut timed_out = false;
    let mut poll_failed = false;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() < deadline => thread::sleep(Duration::from_millis(10)),
            result => {
                let _ = child.kill();
                let status = child.wait().expect("watchdog reaps CLI child");
                poll_failed = result.is_err();
                timed_out = true;
                break status;
            }
        }
    };
    let output = Output {
        status,
        stdout: stdout.join().unwrap(),
        stderr: stderr.join().unwrap(),
    };
    assert!(!poll_failed, "could not poll CLI child");
    assert!(!timed_out, "CLI exceeded its external 30-second watchdog");
    output
}

fn fast_handler() -> Value {
    json!({"type":"DefaultErrorHandler", "backoff_strategies":[{"type":"ConstantBackoffStrategy", "backoff_time_in_seconds":0}]})
}
fn rule(status: u16, action: &str) -> Value {
    let mut handler = fast_handler();
    handler["response_filters"] =
        json!([{"type":"HttpResponseFilter", "http_codes":[status], "action":action}]);
    handler
}
fn safe_output(output: &Output) -> String {
    let stderr = String::from_utf8(output.stderr.clone()).unwrap();
    assert!(!stderr.contains(CANARY));
    assert!(!String::from_utf8_lossy(&output.stdout).contains(CANARY));
    assert!(!stderr.contains("https://localhost"));
    stderr
}
fn success(output: &Output, expected: Vec<Value>) {
    let stderr = safe_output(output);
    assert!(output.status.success(), "CLI failed: {stderr}");
    assert!(stderr.is_empty(), "unexpected diagnostics: {stderr}");
    let messages: Vec<Value> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let records: Vec<Value> = messages
        .iter()
        .filter_map(|message| message.get("record").map(|record| record["data"].clone()))
        .collect();
    assert_eq!(records, expected);
    assert_eq!(messages.len(), expected.len() + 1);
    assert!(messages.last().unwrap().get("state").is_some());
}
fn failure(output: &Output) -> String {
    let stderr = safe_output(output);
    assert!(!output.status.success(), "unexpected CLI success");
    assert!(
        output.stdout.is_empty(),
        "failure emitted uncommitted records/state"
    );
    stderr
}

fn http_failure(
    output: &Output,
    status: u16,
    category: &str,
    action: &str,
    attempts: u32,
    exhausted: bool,
) {
    let stderr = failure(output);
    assert!(
        stderr.contains("RNL-SOURCE-HTTP:"),
        "missing HTTP error: {stderr}"
    );
    let fields = format!(
        "status={status} category={category} action={action} attempts={attempts} retry_exhausted={exhausted}"
    );
    assert!(
        stderr.contains(&fields),
        "expected {fields}, received {stderr}"
    );
}

#[test]
fn native_check_and_discover_json_preserve_http_diagnostics() {
    for operation in ["check", "discover"] {
        for (status, category, action, attempts, exhausted) in [
            (401, "config_error", "FAIL", 1, false),
            (403, "config_error", "FAIL", 1, false),
            (404, "system_error", "FAIL", 1, false),
            (429, "transient_error", "RATE_LIMITED", 2, true),
            (501, "system_error", "RETRY", 2, true),
        ] {
            let fixture = Fixture::new(vec![Reply::error(status)]);
            let output = fixture.native_command(json!(["items"]), 1, operation);
            let message: Value = serde_json::from_str(&failure(&output)).unwrap();
            assert_eq!(
                message["http_error"],
                json!({
                    "status":status, "category":category, "action":action,
                    "attempts":attempts, "retry_exhausted":exhausted
                }),
                "{operation} {status}: {message}"
            );
            // `check --json` separates the machine code from the message; `discover --json`
            // prints the message under `error`. One shape for both is the error contract.
            let text = if operation == "check" {
                assert_eq!(message["code"], "RNL-SOURCE-HTTP");
                message["message"].as_str().unwrap()
            } else {
                assert!(message.get("code").is_none());
                message["error"].as_str().unwrap()
            };
            // The native discover route that reaches HTTP resolves dynamic streams, which
            // wraps the request failure in RNL-MANIFEST-DYNAMIC-RESOLUTION-FAILED instead of
            // printing the RNL-SOURCE-HTTP prefix; the diagnostic fields stay in the text.
            let prefix = if operation == "check" {
                "RNL-SOURCE-HTTP:"
            } else {
                "RNL-MANIFEST-DYNAMIC-RESOLUTION-FAILED"
            };
            assert!(text.contains(prefix), "{operation} {status}: {message}");
            let fields = format!(
                "status={status} category={category} action={action} attempts={attempts} retry_exhausted={exhausted}"
            );
            assert!(text.contains(&fields), "{operation} {status}: {message}");
            assert_eq!(fixture.attempts(), attempts);
        }
    }

    let fixture = Fixture::new(vec![Reply::new(200, RECORDS)]);
    let output = fixture.native_command(json!(["items"]), 1, "discover");
    assert!(output.status.success(), "{}", safe_output(&output));
    assert!(output.stderr.is_empty());
    let catalog: Value = serde_json::from_slice(&output.stdout).unwrap();
    let names: Vec<&str> = catalog["streams"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|stream| stream["name"].as_str())
        .collect();
    assert!(names.contains(&"item_7"), "{catalog}");
    assert_eq!(fixture.attempts(), 1, "discovery really lists the streams");
}

#[test]
fn no_response_is_a_transport_failure_in_every_native_output() {
    let fields =
        "status=none category=transient_error action=RETRY attempts=2 retry_exhausted=true";
    let fixture = Fixture::new(vec![Reply::close_before_headers()]);
    let output = fixture.native_command(json!(["items"]), 1, "read");
    assert!(failure(&output).contains(fields));
    assert_eq!(fixture.attempts(), 2);

    for operation in ["check", "discover"] {
        let fixture = Fixture::new(vec![Reply::close_before_headers()]);
        let output = fixture.native_command(json!(["items"]), 1, operation);
        let message: Value = serde_json::from_str(&failure(&output)).unwrap();
        assert_eq!(
            message["http_error"],
            json!({
                "status":null, "category":"transient_error", "action":"RETRY",
                "attempts":2, "retry_exhausted":true
            }),
            "{operation}: {message}"
        );
        assert_eq!(fixture.attempts(), 2);
    }

    let fixture = Fixture::new(vec![
        Reply::close_before_headers(),
        Reply::new(200, RECORDS),
    ]);
    success(
        &fixture.native_command(json!(["items"]), 1, "read"),
        vec![json!({"id":7})],
    );
    assert_eq!(fixture.attempts(), 2);
}

#[cfg(feature = "airbyte-import")]
#[test]
fn successful_statuses_emit_records_and_zero_byte_responses_emit_only_state() {
    for status in [200, 201, 202] {
        let fixture = Fixture::new(vec![Reply::new(status, RECORDS)]);
        success(
            &fixture.read(None, json!(["items"]), 1),
            vec![json!({"id":7})],
        );
        assert_eq!(fixture.attempts(), 1);
    }
    for (status, body) in [
        (200, b"".as_slice()),
        (204, b"".as_slice()),
        (200, b"{}".as_slice()),
    ] {
        for path in [json!([]), json!(["items"])] {
            let fixture = Fixture::new(vec![Reply::new(status, body)]);
            success(&fixture.read(None, path, 1), vec![]);
            assert_eq!(fixture.attempts(), 1);
        }
    }
}

#[cfg(feature = "airbyte-import")]
#[test]
fn permanent_statuses_fail_without_retries_and_redirects_are_not_followed() {
    for status in [400, 401, 403, 404, 405, 301, 302, 304, 307, 308] {
        let fixture = Fixture::new(vec![Reply::error(status), Reply::new(200, RECORDS)]);
        let category = if matches!(status, 401 | 403) {
            "config_error"
        } else {
            "system_error"
        };
        http_failure(
            &fixture.read(None, json!(["items"]), 1),
            status,
            category,
            "FAIL",
            1,
            false,
        );
        assert_eq!(fixture.attempts(), 1, "status {status}");
    }
}

#[cfg(feature = "airbyte-import")]
#[test]
fn transient_and_unmapped_errors_retry_then_recover_or_exhaust() {
    for status in [408, 429, 500, 502, 503, 504, 409, 422, 501, 599, 600] {
        let fixture = Fixture::new(vec![Reply::error(status), Reply::new(200, RECORDS)]);
        success(
            &fixture.read(Some(fast_handler()), json!(["items"]), 1),
            vec![json!({"id":7})],
        );
        assert_eq!(fixture.attempts(), 2, "recovered status {status}");
        let fixture = Fixture::new(vec![Reply::error(status)]);
        let category = if matches!(status, 409 | 422 | 501 | 599 | 600) {
            "system_error"
        } else {
            "transient_error"
        };
        let action = if status == 429 {
            "RATE_LIMITED"
        } else {
            "RETRY"
        };
        http_failure(
            &fixture.read(Some(fast_handler()), json!(["items"]), 1),
            status,
            category,
            action,
            2,
            true,
        );
        assert_eq!(fixture.attempts(), 2, "exhausted status {status}");
    }
}

#[cfg(feature = "airbyte-import")]
#[test]
fn default_handler_and_global_backoff_retry_known_and_unmapped_statuses() {
    for status in [500, 409] {
        let fixture = Fixture::new(vec![Reply::error(status), Reply::new(200, RECORDS)]);
        success(
            &fixture.read(None, json!(["items"]), 1),
            vec![json!({"id":7})],
        );
        assert_eq!(fixture.attempts(), 2);
    }
}

#[cfg(feature = "airbyte-import")]
#[test]
fn filters_and_composites_choose_the_pinned_actions() {
    let fixture = Fixture::new(vec![Reply::error(404)]);
    success(
        &fixture.read(Some(rule(404, "IGNORE")), json!(["items"]), 1),
        vec![],
    );
    assert_eq!(fixture.attempts(), 1);

    let fixture = Fixture::new(vec![Reply::error(429), Reply::new(200, RECORDS)]);
    http_failure(
        &fixture.read(Some(rule(429, "FAIL")), json!(["items"]), 1),
        429,
        "transient_error",
        "FAIL",
        1,
        false,
    );
    assert_eq!(fixture.attempts(), 1);

    let fixture = Fixture::new(vec![Reply::error(429)]);
    let mut configured = rule(429, "FAIL");
    configured["response_filters"][0]["failure_type"] = json!("config_error");
    http_failure(
        &fixture.read(Some(configured), json!(["items"]), 1),
        429,
        "config_error",
        "FAIL",
        1,
        false,
    );
    assert_eq!(fixture.attempts(), 1);

    let fixture = Fixture::new(vec![Reply::error(429), Reply::new(200, RECORDS)]);
    let composite = json!({"type":"CompositeErrorHandler", "error_handlers":[rule(429, "FAIL"), rule(429, "RETRY")]});
    success(
        &fixture.read(Some(composite.clone()), json!(["items"]), 1),
        vec![json!({"id":7})],
    );
    assert_eq!(fixture.attempts(), 2);

    // Retry count belongs to the first child, even when a later child chooses RETRY.
    let fixture = Fixture::new(vec![Reply::error(429), Reply::new(200, RECORDS)]);
    let mut composite = composite;
    composite["error_handlers"][0]["max_retries"] = json!(0);
    composite["error_handlers"][1]["max_retries"] = json!(5);
    http_failure(
        &fixture.read(Some(composite), json!(["items"]), 5),
        429,
        "transient_error",
        "RETRY",
        1,
        true,
    );
    assert_eq!(fixture.attempts(), 1);
}

#[cfg(feature = "airbyte-import")]
#[test]
fn malformed_nonempty_json_rejects_and_application_errors_need_a_predicate() {
    for body in [
        b"<html>upstream unavailable</html>".as_slice(),
        b" ",
        b"{\"items\":",
    ] {
        let fixture = Fixture::new(vec![Reply::new(200, body)]);
        assert!(
            failure(&fixture.read(None, json!(["items"]), 1)).contains("RNL-EXECUTION-RESPONSE")
        );
        assert_eq!(fixture.attempts(), 1);
    }
    let body = br#"{"error":"application failure","items":[{"id":7}]}"#;
    let fixture = Fixture::new(vec![Reply::new(200, body)]);
    success(
        &fixture.read(None, json!(["items"]), 1),
        vec![json!({"id":7})],
    );
    assert_eq!(fixture.attempts(), 1);
    let fixture = Fixture::new(vec![Reply::new(200, body)]);
    let mut handler = fast_handler();
    handler["response_filters"] = json!([{"type":"HttpResponseFilter", "predicate":"{{ 'error' in response }}", "action":"FAIL", "error_message":CANARY}]);
    http_failure(
        &fixture.read(Some(handler), json!(["items"]), 1),
        200,
        "system_error",
        "FAIL",
        1,
        false,
    );
    assert_eq!(fixture.attempts(), 1);
}

/// The JSON failure carries the original error and its safe context.
fn context_failure(output: &Output, code: &str, diagnostic: Value) {
    let message: Value = serde_json::from_str(&failure(output)).unwrap();
    assert_eq!(message["http_error"], diagnostic);
    // The machine code alone; the original reason with its safe context is the message.
    assert_eq!(message["code"], code);
    let reason = message["message"].as_str().unwrap().to_owned();
    assert!(
        reason.starts_with(&format!("{code}:")),
        "original reason: {reason}"
    );
    let status = diagnostic["status"]
        .as_u64()
        .map_or_else(|| "none".to_owned(), |value| value.to_string());
    let fields = format!(
        "status={status} category={} action={} attempts={} retry_exhausted={} stop_reason={}",
        diagnostic["category"].as_str().unwrap(),
        diagnostic["action"].as_str().unwrap(),
        diagnostic["attempts"],
        diagnostic["retry_exhausted"],
        diagnostic["stop_reason"].as_str().unwrap()
    );
    assert!(
        reason.contains(&fields),
        "expected {fields}, received {reason}"
    );
    assert!(!reason.contains("https://localhost"));
}

#[cfg(feature = "airbyte-import")]
#[test]
fn session_endpoint_refusal_exhaustion_and_token_failures_keep_the_primary_reason() {
    for (reply, code, status, category, action, attempts, exhausted, stop) in [
        (
            Reply::error(400),
            "RNL-EXECUTION-SESSION-LOGIN-ENDPOINT",
            Some(400),
            "system_error",
            "FAIL",
            1,
            false,
            "session_login_endpoint",
        ),
        (
            Reply::error(401),
            "RNL-EXECUTION-SESSION-LOGIN-ENDPOINT",
            Some(401),
            "config_error",
            "FAIL",
            1,
            false,
            "session_login_endpoint",
        ),
        (
            Reply::error(403),
            "RNL-EXECUTION-SESSION-LOGIN-ENDPOINT",
            Some(403),
            "config_error",
            "FAIL",
            1,
            false,
            "session_login_endpoint",
        ),
        (
            Reply::error(429),
            "RNL-EXECUTION-SESSION-LOGIN-ENDPOINT",
            Some(429),
            "transient_error",
            "RATE_LIMITED",
            2,
            true,
            "session_login_endpoint",
        ),
        (
            Reply::error(503),
            "RNL-EXECUTION-SESSION-LOGIN-ENDPOINT",
            Some(503),
            "transient_error",
            "RETRY",
            2,
            true,
            "session_login_endpoint",
        ),
        (
            Reply::close_before_headers(),
            "RNL-EXECUTION-SESSION-LOGIN-ENDPOINT",
            None,
            "transient_error",
            "RETRY",
            2,
            true,
            "session_login_endpoint",
        ),
        (
            Reply::new(
                200,
                format!("{{\"token\":{{\"secret\":\"{CANARY}\"}}}}").as_bytes(),
            ),
            "RNL-EXECUTION-SESSION-TOKEN-MALFORMED",
            Some(200),
            "system_error",
            "SUCCESS",
            1,
            false,
            "session_token_malformed",
        ),
        (
            Reply::new(200, format!("{{\"other\":\"{CANARY}\"}}").as_bytes()),
            "RNL-EXECUTION-SESSION-TOKEN-MISSING",
            Some(200),
            "system_error",
            "SUCCESS",
            1,
            false,
            "session_token_missing",
        ),
    ] {
        let fixture = Fixture::new(vec![reply]);
        let output = fixture.custom_command(
            Some(fast_handler()),
            json!(["items"]),
            1,
            "check",
            Some(fixture.session_authenticator()),
            &[],
        );
        context_failure(
            &output,
            code,
            json!({
                "status":status, "category":category, "action":action, "attempts":attempts,
                "retry_exhausted":exhausted, "stop_reason":stop
            }),
        );
        assert_eq!(
            fixture.observed_requests(),
            vec!["POST /login HTTP/1.1"; attempts],
            "auth refusal/exhaustion must prevent the data request"
        );
    }
}

#[cfg(feature = "airbyte-import")]
#[test]
fn session_endpoint_recovery_discards_failure_context() {
    let fixture = Fixture::new(vec![
        Reply::error(503),
        Reply::new(200, format!("{{\"token\":\"{CANARY}\"}}").as_bytes()),
        Reply::new(200, RECORDS),
    ]);
    let output = fixture.custom_command(
        Some(fast_handler()),
        json!(["items"]),
        1,
        "read",
        Some(fixture.session_authenticator()),
        &[],
    );
    success(&output, vec![json!({"id":7})]);
    assert_eq!(
        fixture.observed_requests(),
        [
            "POST /login HTTP/1.1",
            "POST /login HTTP/1.1",
            "GET /items HTTP/1.1"
        ]
    );
}

fn header_wait(max: Option<u64>) -> Value {
    let mut strategy = json!({"type":"WaitTimeFromHeader", "header":"Retry-After"});
    if let Some(max) = max {
        strategy["max_waiting_time_in_seconds"] = json!(max);
    }
    json!({"type":"DefaultErrorHandler", "backoff_strategies":[strategy]})
}

#[cfg(feature = "airbyte-import")]
#[test]
fn retry_stops_keep_http_evidence_without_a_prohibited_next_request() {
    for (handler, args, code, stop) in [
        (
            fast_handler(),
            vec!["--max-requests", "1"],
            "RNL-RUN-BUDGET",
            "budget",
        ),
        (
            json!({"type":"DefaultErrorHandler", "backoff_strategies":[{"type":"ConstantBackoffStrategy", "backoff_time_in_seconds":5}]}),
            vec!["--max-retry-delay-seconds", "0"],
            "RNL-RUN-BUDGET",
            "budget",
        ),
        (
            header_wait(None),
            vec!["--max-retry-delay-seconds", "0"],
            "RNL-EXECUTION-WAIT-EXCEEDS-BUDGET",
            "wait_exceeds_budget",
        ),
        (
            header_wait(Some(5)),
            vec![],
            "RNL-EXECUTION-WAIT-EXCEEDS-MAXIMUM",
            "wait_exceeds_maximum",
        ),
        (
            json!({"type":"DefaultErrorHandler", "backoff_strategies":[{"type":"ConstantBackoffStrategy", "backoff_time_in_seconds":30}]}),
            vec![
                "--max-retry-delay-seconds",
                "60",
                "--deadline-seconds",
                "20",
            ],
            "RNL-EXECUTION-DEADLINE",
            "deadline",
        ),
        (
            header_wait(None),
            vec![
                "--max-retry-delay-seconds",
                "60",
                "--deadline-seconds",
                "20",
            ],
            "RNL-EXECUTION-WAIT-EXCEEDS-BUDGET",
            "wait_exceeds_budget",
        ),
    ] {
        let fixture = Fixture::new(vec![
            Reply::error(429).retry_after(25),
            Reply::new(200, RECORDS),
        ]);
        let output =
            fixture.custom_command(Some(handler), json!(["items"]), 1, "check", None, &args);
        context_failure(
            &output,
            code,
            json!({"status":429, "category":"transient_error",
                "action":"RATE_LIMITED", "attempts":1, "retry_exhausted":false, "stop_reason":stop}),
        );
        assert_eq!(
            fixture.attempts(),
            1,
            "{code} must stop before another request"
        );
    }
}

#[cfg(feature = "airbyte-import")]
#[test]
fn oversized_responses_keep_their_fresh_status_in_native_json() {
    for content_length in [true, false] {
        for after_failure in [false, true] {
            let status = if after_failure { 200 } else { 503 };
            let mut replies = Vec::new();
            if after_failure {
                replies.push(Reply::error(503));
            }
            replies.push(Reply::oversized(status, content_length));
            replies.push(Reply::new(200, RECORDS));
            let fixture = Fixture::new(replies);
            let output = fixture.custom_command(
                Some(fast_handler()),
                json!(["items"]),
                1,
                "check",
                None,
                &["--max-response-bytes", "256"],
            );
            let attempts = if after_failure { 2 } else { 1 };
            context_failure(
                &output,
                "RNL-RUN-BUDGET",
                json!({
                    "status":status,
                    "category":if after_failure {"system_error"} else {"transient_error"},
                    "action":if after_failure {"SUCCESS"} else {"RETRY"},
                    "attempts":attempts,
                    "retry_exhausted":false,
                    "stop_reason":"budget"
                }),
            );
            assert_eq!(
                fixture.attempts(),
                attempts,
                "body budget must stop before another request; content_length={content_length}, after_failure={after_failure}"
            );
        }
    }
}

/// Registers the Secret Manager reference rules for this test process, as the binary does at
/// start. The registry is process-wide and idempotent; a pin is fail-closed without it.
fn register_rules() {
    use runnel_core::secrets::{Segment, SlashPathSyntax, register_syntax};
    const SECRET_MANAGER: SlashPathSyntax = SlashPathSyntax::new(
        "secret-manager",
        &[
            Segment::Literal("projects"),
            Segment::Any,
            Segment::Literal("secrets"),
            Segment::Any,
            Segment::Literal("versions"),
            Segment::Any,
        ],
        Some(1),
    );
    register_syntax(std::sync::Arc::new(SECRET_MANAGER));
}

/// OAuth credentials use an injected SecretPort; transport is the production
/// HTTPS adapter against this same TLS fixture. CLI projection is asserted
/// separately by the source_failure unit tests, because subprocess
/// execution deliberately has no local replacement for Google Secret Manager.
#[cfg(feature = "airbyte-import")]
#[test]
fn oauth_https_auth_failures_and_budget_stops_keep_original_codes_and_context() {
    register_rules();
    use runnel_core::execution::{Limits, Mode, SystemClock};
    for (reply, code, status, category, action, attempts, exhausted, stop, delay_budget) in [
        (
            Reply::error(401),
            "RNL-EXECUTION-OAUTH-TOKEN-ENDPOINT",
            401,
            "config_error",
            "FAIL",
            1,
            false,
            "oauth_token_endpoint",
            30,
        ),
        (
            Reply::error(403),
            "RNL-EXECUTION-OAUTH-TOKEN-ENDPOINT",
            403,
            "config_error",
            "FAIL",
            1,
            false,
            "oauth_token_endpoint",
            30,
        ),
        (
            Reply::error(429),
            "RNL-EXECUTION-OAUTH-TOKEN-ENDPOINT",
            429,
            "transient_error",
            "RATE_LIMITED",
            2,
            true,
            "oauth_token_endpoint",
            30,
        ),
        (
            Reply::error(503),
            "RNL-EXECUTION-OAUTH-TOKEN-ENDPOINT",
            503,
            "transient_error",
            "RETRY",
            2,
            true,
            "oauth_token_endpoint",
            30,
        ),
        (
            Reply::new(
                200,
                format!("{{\"access_token\":{{\"secret\":\"{CANARY}\"}}}}").as_bytes(),
            ),
            "RNL-EXECUTION-OAUTH-TOKEN-MALFORMED",
            200,
            "system_error",
            "SUCCESS",
            1,
            false,
            "oauth_token_malformed",
            30,
        ),
        (
            Reply::new(200, format!("{{\"other\":\"{CANARY}\"}}").as_bytes()),
            "RNL-EXECUTION-OAUTH-TOKEN-MISSING",
            200,
            "system_error",
            "SUCCESS",
            1,
            false,
            "oauth_token_missing",
            30,
        ),
        (
            Reply::error(429),
            "RNL-RUN-BUDGET",
            429,
            "transient_error",
            "RATE_LIMITED",
            1,
            false,
            "budget",
            0,
        ),
    ] {
        let fixture = Fixture::new(vec![reply]);
        let mut http = runnel_http::HttpsClient::with_root_certificate_pem(
            &std::fs::read(fixture.dir.join("ca.pem")).unwrap(),
        )
        .unwrap();
        let plan = oauth_fixture_plan(&fixture);
        let mut sink = CountOAuthRecords::default();
        let mut secrets = OAuthFixtureSecrets::default();
        let error = plan
            .execute(
                &mut http,
                &mut secrets,
                &mut SystemClock::default(),
                &mut sink,
                &Limits {
                    retries: 1,
                    retry_delay: Duration::from_secs(delay_budget),
                    ..Limits::default()
                },
                Mode::Read,
                &Default::default(),
            )
            .err()
            .expect("OAuth failure must stop execution");
        assert_eq!(error.primary_error().to_string(), code);
        assert!(
            error.to_string().starts_with(&format!("{code}:")),
            "{error}"
        );
        assert_eq!(
            serde_json::to_value(error.source_http_diagnostic().unwrap()).unwrap(),
            json!({
                "status":status, "category":category, "action":action, "attempts":attempts,
                "retry_exhausted":exhausted, "stop_reason":stop
            })
        );
        assert!(!format!("{error:?} {error}").contains(CANARY));
        assert!(!format!("{error:?} {error}").contains("https://localhost"));
        assert_eq!(
            fixture.observed_requests(),
            vec!["POST /token HTTP/1.1"; attempts],
            "OAuth failure must prevent the data request"
        );
        assert_eq!(sink.0, 0);
        assert_eq!(
            secrets.0, 2,
            "credentials are resolved only through the test port"
        );
    }
}

#[cfg(feature = "airbyte-import")]
#[test]
fn oauth_https_recovery_uses_the_token_and_discards_failure_context() {
    register_rules();
    use runnel_core::execution::{Limits, Mode, SystemClock};
    let fixture = Fixture::new(vec![
        Reply::error(503),
        Reply::new(
            200,
            format!("{{\"access_token\":\"{CANARY}\",\"expires_in\":3600}}").as_bytes(),
        ),
        Reply::new(200, RECORDS),
    ]);
    let mut http = runnel_http::HttpsClient::with_root_certificate_pem(
        &std::fs::read(fixture.dir.join("ca.pem")).unwrap(),
    )
    .unwrap();
    let mut sink = CountOAuthRecords::default();
    let outcome = oauth_fixture_plan(&fixture)
        .execute(
            &mut http,
            &mut OAuthFixtureSecrets::default(),
            &mut SystemClock::default(),
            &mut sink,
            &Limits {
                retries: 1,
                ..Limits::default()
            },
            Mode::Read,
            &Default::default(),
        )
        .expect("OAuth endpoint recovers through the production HTTPS adapter");
    assert_eq!(outcome.report.requests, 3);
    assert_eq!(sink.0, 1);
    assert_eq!(
        fixture.observed_requests(),
        [
            "POST /token HTTP/1.1",
            "POST /token HTTP/1.1",
            "GET /items HTTP/1.1"
        ]
    );
}

fn oauth_fixture_plan(fixture: &Fixture) -> runnel_core::execution::ExecutionPlan {
    let source = json!({
        "type":"DeclarativeSource", "version":"7.32.0",
        "check":{"type":"CheckStream", "stream_names":["items"]},
        "streams":[{"type":"DeclarativeStream", "name":"items", "retriever":{
            "type":"SimpleRetriever", "requester":{"type":"HttpRequester", "url":fixture.url,
                "authenticator":{"type":"OAuthAuthenticator", "grant_type":"client_credentials",
                    "client_id":"{{ config['client_id'] }}", "client_secret":"{{ config['client_secret'] }}",
                    "token_refresh_endpoint":fixture.url.replace("/items", "/token")}},
            "record_selector":{"type":"RecordSelector", "extractor":{"type":"DpathExtractor", "field_path":["items"]}}
        }}]
    });
    let connection = json!({
        "id":"oauth-conformance", "streams":[{"name":"items", "sync_mode":"full_refresh"}],
        "secrets":{
            "client_id":"projects/test/secrets/client-id/versions/1",
            "client_secret":"projects/test/secrets/client-secret/versions/1"
        }
    });
    let source_path = fixture.dir.join("oauth-source.json");
    std::fs::write(
        &source_path,
        serde_json::to_vec(&native::native_value(source)).unwrap(),
    )
    .unwrap();
    runnel_core::load_source_execution(&source_path, connection)
        .unwrap()
        .plan
}

#[derive(Default)]
struct OAuthFixtureSecrets(usize);
impl runnel_core::execution::SecretPort for OAuthFixtureSecrets {
    fn access(
        &mut self,
        resource: &str,
        _: Duration,
    ) -> Result<runnel_core::execution::SecretValue, runnel_core::execution::ExecutionError> {
        assert!(matches!(
            resource,
            "projects/test/secrets/client-id/versions/1"
                | "projects/test/secrets/client-secret/versions/1"
        ));
        self.0 += 1;
        Ok(runnel_core::execution::SecretValue {
            version: resource.into(),
            value: CANARY.into(),
        })
    }
}

#[derive(Default)]
struct CountOAuthRecords(usize);
impl runnel_core::execution::RecordSink for CountOAuthRecords {
    fn page(
        &mut self,
        _: usize,
        records: &[Value],
    ) -> Result<(), runnel_core::execution::ExecutionError> {
        self.0 += records.len();
        Ok(())
    }
}

/// Start the checked-in local Postman simulation first; its listening event supplies
/// RUNNEL_POSTMAN_ADDRESS=127.0.0.1:PORT. This opt-in test invokes the rebuilt CLI,
/// keeps TLS in the production transport, and never contacts a real provider.
#[test]
#[ignore = "requires the local Postman light-hardening simulation"]
fn postman_light_hardening_https_cli() {
    let address: SocketAddr = std::env::var("RUNNEL_POSTMAN_ADDRESS")
        .expect("set RUNNEL_POSTMAN_ADDRESS from the Postman listening event")
        .parse()
        .unwrap();
    assert!(address.ip().is_loopback());
    let mut evidence = Vec::new();
    // The core and production HTTPS adapter run in this test process with an injected
    // SecretPort; unlike the other cases this does not invoke the CLI subprocess.
    {
        use runnel_core::execution::{Limits, Mode, SystemClock};
        let fixture = Fixture::postman(address, "oauth-classified");
        let mut http = runnel_http::HttpsClient::with_root_certificate_pem(
            &std::fs::read(fixture.dir.join("ca.pem")).unwrap(),
        )
        .unwrap();
        let mut secrets = OAuthFixtureSecrets::default();
        let mut sink = CountOAuthRecords::default();
        let error = oauth_fixture_plan(&fixture)
            .execute(
                &mut http,
                &mut secrets,
                &mut SystemClock::default(),
                &mut sink,
                &Limits::default(),
                Mode::Read,
                &Default::default(),
            )
            .err()
            .expect("OAuth failure stops the exchange");
        assert_eq!(
            serde_json::to_value(error.source_http_diagnostic().unwrap()).unwrap(),
            json!({"status":400,"category":"config_error","action":"FAIL","attempts":1,
                "retry_exhausted":false,"stop_reason":"oauth_token_endpoint"})
        );
        assert!(
            error
                .to_string()
                .starts_with("RNL-EXECUTION-OAUTH-TOKEN-ENDPOINT:")
        );
        assert!(
            !format!(
                "{error} {error:?} {}",
                serde_json::to_string(&error).unwrap()
            )
            .contains(CANARY)
        );
        assert_eq!(fixture.observed_requests(), ["POST /token HTTP/1.1"]);
        assert_eq!(secrets.0, 2);
        assert_eq!(sink.0, 0);
        evidence.push(json!({"case":"oauth-classified","requests":1,"execution":"test-process-core-https-adapter"}));
    }
    for (kind, strategy, lower, upper) in [
        (
            "constant",
            json!({"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0.1,"jitter_range_in_seconds":0.1}),
            0.1,
            0.3,
        ),
        (
            "exponential",
            json!({"type":"ExponentialBackoffStrategy","factor":0.5,"jitter_range_in_seconds":0.1}),
            1.0,
            1.2,
        ),
    ] {
        let fixture = Fixture::postman(address, &format!("{kind}-recover"));
        let handler = json!({"type":"DefaultErrorHandler","backoff_strategies":[strategy]});
        let output = fixture.read(Some(handler), json!(["items"]), 1);
        success(&output, vec![json!({"id":7})]);
        assert_eq!(fixture.attempts(), 2);
        let times = fixture.request_times.lock().unwrap();
        let observed = times[1].duration_since(times[0]).as_secs_f64();
        // Live check: the declared base wait was really applied. The observed interval is that
        // wait plus Postman, forwarder, TLS and scheduler overhead, which no fixed tolerance can
        // bound on a loaded machine, so it is recorded but not capped. The exact backoff plus
        // jitter endpoints and the "refused waits sleep nothing" behaviour are asserted
        // deterministically, with a fake clock, in `retry::jitter_tests`; the command deadline
        // bounds completion.
        assert!(
            observed >= lower,
            "{kind} shortened its base wait: {observed}"
        );
        evidence.push(json!({"case":format!("{kind}-recover"),"requests":2,"observed_interval_seconds":observed,"declared_wait_bounds_seconds":[lower,upper],"interval_includes_transport_overhead":true}));
    }
    for (kind, strategy, expected_code) in [
        (
            "constant",
            json!({"type":"ConstantBackoffStrategy","backoff_time_in_seconds":3,"jitter_range_in_seconds":1}),
            "RNL-RUN-BUDGET",
        ),
        (
            "exponential",
            json!({"type":"ExponentialBackoffStrategy","factor":2,"jitter_range_in_seconds":1}),
            "RNL-EXECUTION-WAIT-EXCEEDS-BUDGET",
        ),
    ] {
        for stop in ["budget", "deadline"] {
            let fixture = Fixture::postman(address, &format!("{kind}-stop"));
            let handler = json!({"type":"DefaultErrorHandler","backoff_strategies":[strategy]});
            let args = if stop == "budget" {
                ["--max-retry-delay-seconds", "2"]
            } else {
                ["--deadline-seconds", "20"]
            };
            let start = Instant::now();
            let output =
                fixture.custom_command(Some(handler), json!(["items"]), 1, "check", None, &args);
            let diagnostic: Value = serde_json::from_str(&failure(&output)).unwrap();
            let code = if stop == "deadline" && kind == "constant" {
                "RNL-EXECUTION-DEADLINE"
            } else {
                expected_code
            };
            assert!(
                diagnostic["code"]
                    .as_str()
                    .unwrap()
                    .starts_with(&format!("{code}:")),
                "{diagnostic}"
            );
            assert_eq!(diagnostic["http_error"]["status"], 429);
            assert_eq!(diagnostic["http_error"]["attempts"], 1);
            assert_eq!(diagnostic["http_error"]["retry_exhausted"], false);
            assert_eq!(
                diagnostic["http_error"]["stop_reason"],
                if kind == "exponential" {
                    "wait_exceeds_budget"
                } else if stop == "deadline" {
                    "deadline"
                } else {
                    "budget"
                }
            );
            assert_eq!(
                fixture.attempts(),
                1,
                "refused wait cannot send another request"
            );
            evidence.push(json!({"case":format!("{kind}-{stop}"),"requests":1,"elapsed_seconds":start.elapsed().as_secs_f64(),"diagnostic":diagnostic}));
        }
    }

    let fixture = Fixture::postman(address, "numbers");
    let output = fixture.read(None, json!(["items"]), 0);
    let expected: Value = serde_json::from_str(r#"{"id":7,"nested":{"values":[9007199254740993,18446744073709551616,-9223372036854775809,1.234567890123456789]},"extra":{"large":9007199254740993}}"#).unwrap();
    success(&output, vec![expected.clone()]);
    let messages = String::from_utf8(output.stdout).unwrap();
    let extracted: Value = messages
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find_map(|message| message.get("record").map(|record| record["data"].clone()))
        .unwrap();
    for format in ["avro", "parquet"] {
        let mapper = runnel_core::mapping::Mapper::compile(
            &json!({"type":"object","properties":{"id":{"type":"integer"},"nested":{"type":"object"}}}), format,
        ).unwrap();
        let mapped = mapper.map_record(0, 0, &extracted).unwrap();
        assert_eq!(
            mapped["nested"],
            r#"{"values":[9007199254740993,18446744073709551616,-9223372036854775809,1.234567890123456789]}"#
        );
        assert_eq!(
            mapped["_runnel_data_json"],
            r#"{"extra":{"large":9007199254740993}}"#
        );
        evidence.push(
            json!({"case":format!("numeric-cli-extraction-{format}-mapper"),"mapped":mapped}),
        );
    }
    assert_eq!(fixture.attempts(), 1);

    #[cfg(feature = "duckdb")]
    {
        let source = json!({"type":"DeclarativeSource","version":"7.32.0","check":{"type":"CheckStream","stream_names":["items"]},"streams":[{
            "type":"DeclarativeStream","name":"items","retriever":{
                "type":"SimpleRetriever","requester":{"type":"HttpRequester","url":fixture.url},
                "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}
            }
        }]});
        let published = fixture.local_run(&source);
        assert!(
            published.status.success(),
            "numeric local publication: {}",
            String::from_utf8_lossy(&published.stderr)
        );
        let database = runnel_duckdb::open(fixture.dir.join("data.duckdb")).unwrap();
        let stored: String = database
            .query_row(
                "SELECT CAST(data AS VARCHAR) FROM runnel_items",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(serde_json::from_str::<Value>(&stored).unwrap(), expected);
        assert_eq!(fixture.attempts(), 2);
        evidence.push(json!({"case":"numeric-cli-duckdb-publication","stored":stored}));
    }

    #[cfg(feature = "duckdb")]
    for phase in ["create", "poll", "download"] {
        let fixture = Fixture::postman(address, &format!("async-{phase}-ignore"));
        let endpoint = |operation: &str| fixture.url.replace("/items", &format!("/{operation}"));
        let ignore = json!({"type":"DefaultErrorHandler","response_filters":[{"type":"HttpResponseFilter","action":"IGNORE","http_codes":[404]}]});
        let source = json!({"type":"DeclarativeSource","version":"7.32.0","check":{"type":"CheckStream","stream_names":["items"]},"streams":[{
            "type":"DeclarativeStream","name":"items","retriever":{
                "type":"AsyncRetriever",
                "creation_requester":{"type":"HttpRequester","url":endpoint("create"),"http_method":"POST","request_body_json":{"kind":"daily"},"error_handler":ignore},
                "polling_requester":{"type":"HttpRequester","url":format!("{}?job={{{{ creation_response.id }}}}", endpoint("poll")),"request_headers":{"x-download-url":endpoint("download")},"error_handler":ignore},
                "status_mapping":{"type":"AsyncJobStatusMap","running":["RUNNING"],"completed":["DONE"],"failed":["ERROR"],"timeout":["EXPIRED"]},
                "status_extractor":{"type":"DpathExtractor","field_path":["status"]},
                "download_target_extractor":{"type":"DpathExtractor","field_path":["download_url"]},
                "download_extractor":{"type":"DpathExtractor","field_path":["records"]},
                "download_requester":{"type":"HttpRequester","url":endpoint("download"),"error_handler":ignore},
                "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["records"]}},
                "download_decoder":{"type":"JsonDecoder"}
            }
        }]});
        let output = fixture.local_run(&source);
        assert!(
            output.status.success(),
            "local durable {phase} run: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let expected_requests = match phase {
            "create" => 1,
            "poll" => 2,
            _ => 3,
        };
        assert_eq!(fixture.observed_requests().len(), expected_requests);
        let bytes: Vec<u8> = {
            let database = runnel_duckdb::open(fixture.dir.join("data.duckdb")).unwrap();
            assert_eq!(database.query_row("SELECT COUNT(*) FROM runnel_control_objects WHERE path LIKE '%/source-jobs/%'", [], |row| row.get::<_, i64>(0)).unwrap(), 1);
            database
                .query_row(
                    "SELECT bytes FROM runnel_control_objects WHERE path LIKE '%/source-jobs/%'",
                    [],
                    |row| row.get(0),
                )
                .unwrap()
        };
        let job = runnel_core::execution::SourceJobRecord::decode(&bytes).unwrap();
        assert_eq!(job.status, runnel_core::execution::SourceJobStatus::Skipped);
        assert_eq!(
            job.provider_job_id.as_deref(),
            (phase != "create").then_some("job-1")
        );
        let replay = fixture.local_run(&source);
        assert!(
            replay.status.success(),
            "terminal local invocation replay: {}",
            String::from_utf8_lossy(&replay.stderr)
        );
        assert_eq!(
            fixture.observed_requests().len(),
            expected_requests,
            "reused invocation cannot send another request"
        );
        evidence.push(json!({"case":format!("async-{phase}-ignore"),"requests":expected_requests,"persisted_job":serde_json::from_slice::<Value>(&bytes).unwrap(),"terminal_invocation_replay_requests":0}));
    }
    let report =
        json!({"passed":true,"duckdb_durable_checks":cfg!(feature="duckdb"),"cases":evidence});
    if let Some(path) = std::env::var_os("RUNNEL_POSTMAN_EVIDENCE") {
        std::fs::write(path, serde_json::to_vec_pretty(&report).unwrap()).unwrap();
    }
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
}
