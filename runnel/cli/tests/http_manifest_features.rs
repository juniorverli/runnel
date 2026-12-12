#![cfg(all(feature = "http", feature = "localfs"))]
//! The three experimental features of the native HTTP manifest, through the binary against a local
//! test server: dynamic streams (one stream for each item a request lists), a pool of several
//! credentials for one API, and normalization of the Connection's config. The example manifests
//! are in `tests/fixtures/http-manifest-features/`; the server answers on `127.0.0.1` and the
//! Connection lists that host in `network.insecure_http_hosts`, as a test of plain HTTP must.

#[path = "support/legacy_args.rs"]
mod legacy_args;
use std::{
    io::{Read, Write},
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use serde_json::{Value, json};

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// A value that must never appear in any output.
const CANARY_A: &str = "canary-credential-aaaa";
const CANARY_B: &str = "canary-credential-bbbb";
const CANARY_C: &str = "canary-credential-cccc";

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-http-features-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let dir = dir.join("connections");
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join(name);
        std::fs::write(&path, contents).unwrap();
        path
    }

    fn raw(&self) -> PathBuf {
        self.0.join("raw")
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(self.0.parent().unwrap());
    }
}

fn rendered(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// What the server saw of one request.
#[derive(Clone, Debug)]
struct Seen {
    target: String,
    authorization: Option<String>,
}

struct Reply {
    status: u16,
    headers: Vec<(&'static str, String)>,
    body: Value,
}

fn ok(body: Value) -> Reply {
    Reply {
        status: 200,
        headers: Vec::new(),
        body,
    }
}

/// A plain HTTP server on a free loopback port. `handler` gets each request and the number of
/// requests before it, and answers.
struct Server {
    port: u16,
    seen: Arc<Mutex<Vec<Seen>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Server {
    fn start(handler: impl Fn(&Seen, usize) -> Reply + Send + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let (seen, stop) = (seen.clone(), stop.clone());
            thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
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
                    while !head.ends_with(b"\r\n\r\n") && head.len() < 16384 {
                        if socket.read_exact(&mut byte).is_err() {
                            break;
                        }
                        head.push(byte[0]);
                    }
                    let head = String::from_utf8_lossy(&head).into_owned();
                    let request = Seen {
                        target: head
                            .lines()
                            .next()
                            .and_then(|line| line.split(' ').nth(1))
                            .unwrap_or("")
                            .to_owned(),
                        authorization: head.lines().find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("authorization")
                                .then(|| value.trim().to_owned())
                        }),
                    };
                    let before = {
                        let mut seen = seen.lock().unwrap();
                        seen.push(request.clone());
                        seen.len() - 1
                    };
                    let reply = handler(&request, before);
                    let body = serde_json::to_vec(&reply.body).unwrap();
                    let mut text = format!(
                        "HTTP/1.1 {} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
                        reply.status,
                        body.len()
                    );
                    for (name, value) in &reply.headers {
                        text.push_str(&format!("{name}: {value}\r\n"));
                    }
                    text.push_str("\r\n");
                    let _ = socket.write_all(text.as_bytes());
                    let _ = socket.write_all(&body);
                    let _ = socket.flush();
                }
            })
        };
        Self {
            port,
            seen,
            stop,
            handle: Some(handle),
        }
    }

    fn requests(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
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

fn fixture(name: &str, port: u16) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/http-manifest-features")
        .join(name);
    std::fs::read_to_string(path).unwrap().replace(
        "https://api.example.test",
        &format!("http://127.0.0.1:{port}"),
    )
}

/// The settings of a Connection: the streams it selects, the source `extra` (YAML lines) and the
/// plain-HTTP host the server needs.
fn connection(port: u16, streams: &[&str], extra: &str) -> String {
    let streams: String = streams
        .iter()
        .map(|name| format!("  - name: {name}\n    sync_mode: full_refresh\n"))
        .collect();
    format!(
        "id: http-features\nnetwork:\n  insecure_http_hosts: [\"127.0.0.1:{port}\"]\n{extra}limits:\n  max_retries: 0\nstreams:\n{streams}"
    )
}

fn runnel(
    workspace: &Workspace,
    command: &[&str],
    manifest: &str,
    connection: &str,
    environment: &[(&str, &str)],
) -> Output {
    let source = workspace.write("source.yaml", manifest);
    let connection = workspace.write("connection.yaml", connection);
    let destination = workspace.write(
        "destination.yaml",
        &format!(
            "type: local\npath: {}\nformat: avro\nwrite_mode: append\nschema: {{type: object, additionalProperties: true}}\n",
            workspace.raw().display()
        ),
    );
    let mut args: Vec<String> = command
        .iter()
        .map(|argument| (*argument).to_owned())
        .collect();
    args.extend([
        "--source".to_owned(),
        source.to_string_lossy().into_owned(),
        "--connection".to_owned(),
        connection.to_string_lossy().into_owned(),
        "--destination".to_owned(),
        destination.to_string_lossy().into_owned(),
    ]);
    let mut run = Command::new(env!("CARGO_BIN_EXE_runnel"));
    run.args(legacy_args::expand_in(&args, &workspace.0))
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .env_remove("RUNNEL_CONNECTION_CONFIG_SHA256")
        .env_remove("RUNNEL_TEST_EGRESS_STRICT")
        .current_dir(&workspace.0);
    for (name, value) in environment {
        run.env(name, value);
    }
    run.output().expect("run the Runnel CLI")
}

/// The JSON result of `run --json`, after asserting it succeeded.
fn succeeded(output: &Output) -> Value {
    assert_eq!(output.status.code(), Some(0), "{}", rendered(output));
    let stdout = String::from_utf8_lossy(&output.stdout);
    let result: Value = stdout
        .lines()
        .rev()
        .find_map(|line| serde_json::from_str(line).ok())
        .unwrap_or_else(|| panic!("no JSON result: {}", rendered(output)));
    assert_eq!(result["status"], "succeeded", "{result}");
    result
}

fn records(result: &Value) -> u64 {
    result["outputs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|output| output["records"].as_u64().unwrap())
        .sum()
}

// ---------------------------------------------------------------------------------------------
// Dynamic streams
// ---------------------------------------------------------------------------------------------

fn boards(listed: &'static [(&'static str, &'static str)]) -> impl Fn(&Seen, usize) -> Reply {
    move |request, _| {
        let path = request.target.split('?').next().unwrap();
        match path {
            "/v1/boards" => ok(json!({"boards": listed
                .iter()
                .map(|(id, slug)| json!({"id": id, "slug": slug}))
                .collect::<Vec<_>>()})),
            path if path.ends_with("/cards") => ok(json!({"cards": [
                {"id": 1, "title": format!("first of {path}")},
                {"id": 2, "title": format!("second of {path}")}
            ]})),
            _ => Reply {
                status: 404,
                headers: Vec::new(),
                body: json!({}),
            },
        }
    }
}

#[test]
fn a_request_lists_the_boards_and_each_board_is_a_stream() {
    let workspace = Workspace::new("dynamic");
    let server = Server::start(boards(&[("b1", "design"), ("b2", "ops")]));
    let manifest = fixture("dynamic-streams.yaml", server.port);
    // Discovery lists the generated streams beside the declared one.
    let output = runnel(
        &workspace,
        &["discover"],
        &manifest,
        &connection(server.port, &["cards_design"], ""),
        &[],
    );
    let text = rendered(&output);
    assert!(output.status.success(), "{text}");
    for name in ["cards_design", "cards_ops", "boards"] {
        assert!(text.contains(name), "discover lists {name}: {text}");
    }
    // Each generated stream reads its own board.
    let output = runnel(
        &workspace,
        &["run", "--json", "--idempotency-key", "dynamic-1"],
        &manifest,
        &connection(server.port, &["cards_design", "cards_ops"], ""),
        &[],
    );
    let result = succeeded(&output);
    assert_eq!(records(&result), 4, "{result}");
    let targets: Vec<String> = server.requests().into_iter().map(|r| r.target).collect();
    for path in ["/v1/boards/b1/cards", "/v1/boards/b2/cards"] {
        assert!(
            targets.iter().any(|target| target.starts_with(path)),
            "{path} in {targets:?}"
        );
    }
}

#[test]
fn a_board_that_disappears_is_reported_and_not_silently_dropped() {
    let workspace = Workspace::new("dynamic-gone");
    let server = Server::start(boards(&[("b1", "design")]));
    let manifest = fixture("dynamic-streams.yaml", server.port);
    // The Connection still selects the stream of the board the API no longer lists.
    let output = runnel(
        &workspace,
        &["run", "--json", "--idempotency-key", "dynamic-gone-1"],
        &manifest,
        &connection(server.port, &["cards_design", "cards_ops"], ""),
        &[],
    );
    let text = rendered(&output);
    assert_ne!(output.status.code(), Some(0), "{text}");
    assert!(
        text.contains("RNL-STREAM-DYNAMIC-INSTANCE-MISSING"),
        "{text}"
    );
    assert!(
        text.contains("/streams/1"),
        "the selected stream is named by its place: {text}"
    );
    // The list the API answered is not echoed.
    assert!(!text.contains("\"b1\""), "{text}");
}

// ---------------------------------------------------------------------------------------------
// A pool of credentials
// ---------------------------------------------------------------------------------------------

const POOL_ENVIRONMENT: [(&str, &str); 3] = [
    ("EXAMPLE_POOL_TOKEN_A", CANARY_A),
    ("EXAMPLE_POOL_TOKEN_B", CANARY_B),
    ("EXAMPLE_POOL_TOKEN_C", CANARY_C),
];
const POOL_SECRETS: &str = "secrets:\n  token_a: env:EXAMPLE_POOL_TOKEN_A\n  token_b: env:EXAMPLE_POOL_TOKEN_B\n  token_c: env:EXAMPLE_POOL_TOKEN_C\n";

/// Pages of one record each, `pages` of them; `refuse` answers the credential it names.
fn paged(
    pages: usize,
    refuse: Option<(&'static str, u16)>,
) -> impl Fn(&Seen, usize) -> Reply + Send + 'static {
    move |request, _| {
        let credential = request.authorization.clone().unwrap_or_default();
        if let Some((canary, status)) = refuse
            && credential == format!("Bearer {canary}")
        {
            return Reply {
                status,
                headers: vec![("Retry-After", "600".to_owned())],
                body: json!({"error": "no"}),
            };
        }
        let page: usize = request
            .target
            .split("cursor=p")
            .nth(1)
            .and_then(|rest| rest.split('&').next())
            .and_then(|number| number.parse().ok())
            .unwrap_or(1);
        let mut body = json!({"data": [{"id": page}]});
        if page < pages {
            body["next"] = json!(format!("p{}", page + 1));
        }
        ok(body)
    }
}

fn credentials_used(server: &Server) -> Vec<String> {
    server
        .requests()
        .into_iter()
        .map(|request| request.authorization.unwrap_or_default())
        .collect()
}

#[test]
fn requests_rotate_across_the_credentials() {
    let workspace = Workspace::new("pool-rotate");
    let server = Server::start(paged(6, None));
    let manifest = fixture("token-pool.yaml", server.port);
    let output = runnel(
        &workspace,
        &["run", "--json", "--idempotency-key", "pool-1"],
        &manifest,
        &connection(server.port, &["items"], POOL_SECRETS),
        &POOL_ENVIRONMENT,
    );
    let result = succeeded(&output);
    assert_eq!(records(&result), 6, "{result}");
    let used = credentials_used(&server);
    assert_eq!(used.len(), 6);
    for canary in [CANARY_A, CANARY_B, CANARY_C] {
        assert_eq!(
            used.iter()
                .filter(|header| **header == format!("Bearer {canary}"))
                .count(),
            2,
            "each credential sent two of six requests: {used:?}"
        );
    }
    // No credential value is printed.
    let text = rendered(&output);
    for canary in [CANARY_A, CANARY_B, CANARY_C] {
        assert!(!text.contains(canary), "{text}");
    }
}

#[test]
fn a_rate_limited_credential_rests_and_a_refused_one_is_reported() {
    let workspace = Workspace::new("pool-rest");
    let server = Server::start(paged(5, Some((CANARY_A, 429))));
    let manifest = fixture("token-pool.yaml", server.port);
    let output = runnel(
        &workspace,
        &["run", "--json", "--idempotency-key", "pool-rest-1"],
        &manifest,
        &connection(server.port, &["items"], POOL_SECRETS),
        &POOL_ENVIRONMENT,
    );
    let result = succeeded(&output);
    assert_eq!(records(&result), 5, "{result}");
    // The first credential was limited once and rested for the rest of the run.
    let used = credentials_used(&server);
    let by_a = used
        .iter()
        .filter(|header| **header == format!("Bearer {CANARY_A}"))
        .count();
    assert_eq!(by_a, 1, "{used:?}");

    let workspace = Workspace::new("pool-refused");
    let server = Server::start(paged(5, Some((CANARY_B, 401))));
    let manifest = fixture("token-pool.yaml", server.port);
    let output = runnel(
        &workspace,
        &["run", "--json", "--idempotency-key", "pool-refused-1"],
        &manifest,
        &connection(server.port, &["items"], POOL_SECRETS),
        &POOL_ENVIRONMENT,
    );
    let result = succeeded(&output);
    assert_eq!(records(&result), 5, "{result}");
    let used = credentials_used(&server);
    assert_eq!(
        used.iter()
            .filter(|header| **header == format!("Bearer {CANARY_B}"))
            .count(),
        1,
        "a refused credential never sends again: {used:?}"
    );
    let text = rendered(&output);
    assert!(
        text.contains("runnel_credential_removed") && text.contains("token_b"),
        "the log names the removed credential by its config key: {text}"
    );
    for canary in [CANARY_A, CANARY_B, CANARY_C] {
        assert!(!text.contains(canary), "{text}");
    }
}

// ---------------------------------------------------------------------------------------------
// Config normalization
// ---------------------------------------------------------------------------------------------

#[test]
fn an_old_config_is_normalized_once_and_inspect_shows_the_normalized_form() {
    let workspace = Workspace::new("normalize");
    let server = Server::start(|_, _| ok(json!({"data": [{"id": 1}, {"id": 2}]})));
    let manifest = fixture("config-normalization.yaml", server.port);
    // The Connection written for the manifest's earlier version: `org`, `region_name: europe`, no
    // page size, and a secret by reference.
    let old = connection(
        server.port,
        &["items"],
        "config:\n  org: acme\n  region_name: europe\nsecrets:\n  token: env:EXAMPLE_NORMALIZED_TOKEN\n",
    );
    let environment = [("EXAMPLE_NORMALIZED_TOKEN", CANARY_A)];
    let output = runnel(
        &workspace,
        &["run", "--json", "--idempotency-key", "normalize-1"],
        &manifest,
        &old,
        &environment,
    );
    let result = succeeded(&output);
    assert_eq!(records(&result), 2, "{result}");
    let request = &server.requests()[0];
    assert!(
        request.target.starts_with("/v1/acme/items?"),
        "{}",
        request.target
    );
    assert!(request.target.contains("region=eu"), "{}", request.target);
    assert!(request.target.contains("limit=50"), "{}", request.target);

    // `inspect` reads the Connection the run was given, offline.
    let (_, document) = legacy_args::last_documents().expect("the run composed its documents");
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["inspect", "--json", "--file"])
        .arg(document)
        .output()
        .expect("run runnel inspect");
    let text = rendered(&output);
    assert!(output.status.success(), "{text}");
    let summary: Value = serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|_| panic!("inspect prints one JSON document: {text}"));
    assert_eq!(
        summary["config"],
        json!({"organization": "acme", "region": "eu", "page_size": 50}),
        "{summary}"
    );
    assert_eq!(summary["secrets"], json!(["token"]));
    assert!(!text.contains(CANARY_A), "{text}");
}
