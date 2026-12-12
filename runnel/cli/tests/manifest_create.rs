#![cfg(all(feature = "http", feature = "localfs"))]
//! `runnel manifest create` through the binary: the manifest it writes goes the whole way a first
//! connector goes, against a local server that answers on `127.0.0.1` (the Connection lists that
//! host in `network.insecure_http_hosts`, as a test of plain HTTP must): `connection create` with a
//! local destination, `manifest detect-pagination`, `manifest infer-schema`, `validate`, `check`
//! and `read`. Every command runs under a hard timeout.
//!
//! The API, its host and its fields are invented.

use std::{
    io::{Read, Write},
    net::TcpListener,
    path::PathBuf,
    process::{Command, Output, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use serde_json::Value;

/// The token of the test API. It is given to the commands only as the value of an environment
/// variable the Connection names, and must never appear in a file or in any output.
const TOKEN: &str = "orders-token-canary-7731";
/// How long one command may run before the test fails.
const COMMAND_TIMEOUT: Duration = Duration::from_secs(120);

struct Workspace(PathBuf);

impl Workspace {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "runnel-manifest-create-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path.canonicalize().unwrap())
    }

    fn path(&self, relative: &str) -> PathBuf {
        self.0.join(relative)
    }

    fn read(&self, relative: &str) -> String {
        std::fs::read_to_string(self.path(relative)).unwrap()
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// One request the server saw.
#[derive(Clone, Debug)]
struct Seen {
    target: String,
    authorization: Option<String>,
}

/// A plain HTTP server on a free loopback port: two pages of orders, behind a bearer token.
struct Server {
    port: u16,
    seen: Arc<Mutex<Vec<Seen>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Server {
    fn start() -> Self {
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
                    let mut buffer = [0u8; 8192];
                    let read = socket.read(&mut buffer).unwrap_or(0);
                    let request = String::from_utf8_lossy(&buffer[..read]).into_owned();
                    let target = request
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or("/")
                        .to_owned();
                    let authorization = request.lines().find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.trim()
                            .eq_ignore_ascii_case("authorization")
                            .then(|| value.trim().to_owned())
                    });
                    seen.lock().unwrap().push(Seen {
                        target: target.clone(),
                        authorization: authorization.clone(),
                    });
                    let (status, body) = answer(&target, authorization.as_deref());
                    let response = format!(
                        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes());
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

/// The reply of the API to one request.
fn answer(target: &str, authorization: Option<&str>) -> (u16, String) {
    if authorization != Some(&format!("Bearer {TOKEN}")) {
        return (401, r#"{"error":"unauthorized"}"#.to_owned());
    }
    if !target.starts_with("/v1/orders") {
        return (404, r#"{"error":"not found"}"#.to_owned());
    }
    if target.contains("cursor=c2") {
        (
            200,
            r#"{"data":{"items":[{"order_id":3,"status":"shipped","total":7.25,"note":null}]},"next_cursor":null}"#
                .to_owned(),
        )
    } else {
        (
            200,
            r#"{"data":{"items":[{"order_id":1,"status":"open","total":10.5,"note":"gift"},{"order_id":2,"status":"open","total":3,"note":null}]},"next_cursor":"c2"}"#
                .to_owned(),
        )
    }
}

/// `runnel` with `args` in `workspace`, killed and failed when it outlives [`COMMAND_TIMEOUT`].
fn runnel(workspace: &Workspace, args: &[&str]) -> Output {
    let out = workspace.path(&format!(".out-{}", uuid::Uuid::new_v4()));
    let err = workspace.path(&format!(".err-{}", uuid::Uuid::new_v4()));
    let mut child = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(args)
        .current_dir(&workspace.0)
        .env("ORDERS_API_TOKEN", TOKEN)
        .env("NO_PROXY", "127.0.0.1,localhost")
        .env("no_proxy", "127.0.0.1,localhost")
        .env_remove("RUNNEL_CONFIG_DIR")
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .stdin(Stdio::null())
        .stdout(std::fs::File::create(&out).unwrap())
        .stderr(std::fs::File::create(&err).unwrap())
        .spawn()
        .unwrap();
    let started = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if started.elapsed() > COMMAND_TIMEOUT {
            let _ = child.kill();
            let _ = child.wait();
            panic!(
                "`runnel {}` ran longer than {COMMAND_TIMEOUT:?}",
                args.join(" ")
            );
        }
        thread::sleep(Duration::from_millis(25));
    };
    Output {
        status,
        stdout: std::fs::read(&out).unwrap(),
        stderr: std::fs::read(&err).unwrap(),
    }
}

fn rendered(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn succeeded(output: &Output, what: &str) -> String {
    assert_eq!(
        output.status.code(),
        Some(0),
        "{what}\n{}",
        rendered(output)
    );
    rendered(output)
}

fn yaml(text: &str) -> Value {
    serde_saphyr::from_str(text).unwrap()
}

const CONNECTION: &str = "connections/orders/connection.yaml";
const MANIFEST: &str = "manifests/orders-api/manifest.yaml";

#[test]
fn a_created_manifest_goes_the_whole_way_to_a_read() {
    let workspace = Workspace::new();
    let server = Server::start();
    let store = workspace.path("out");
    let store = store.to_str().unwrap();

    // 1. The manifest, offline.
    let created = runnel(
        &workspace,
        &[
            "manifest",
            "create",
            "--id",
            "orders-api",
            "--base-url",
            "https://api.example.test/v1/",
            "--auth",
            "bearer",
            "--stream",
            "orders=orders",
            "--records-path",
            "orders=data.items",
            "--primary-key",
            "orders=order_id",
            "--documentation",
            "https://docs.example.test/orders-api",
            "--out",
            MANIFEST,
            "--report-json",
        ],
    );
    let text = succeeded(&created, "manifest create");
    let report: Value = serde_json::from_str(text.trim()).unwrap();
    assert_eq!(report["status"], "ok");
    assert_eq!(report["secrets"], serde_json::json!(["api_token"]));
    let manifest = yaml(&workspace.read(MANIFEST));
    assert_eq!(manifest["kind"], "manifest");
    assert_eq!(manifest["auth"]["type"], "bearer");
    assert_eq!(
        manifest["config_schema"]["properties"]["api_token"]["secret"],
        true
    );
    assert_eq!(
        manifest["description"],
        "Documentation: https://docs.example.test/orders-api"
    );
    assert!(manifest["streams"][0].get("pagination").is_none());

    // It does not replace what exists, unless it is told to.
    let again = runnel(
        &workspace,
        &[
            "manifest",
            "create",
            "--id",
            "orders-api",
            "--base-url",
            "https://api.example.test/v1/",
            "--stream",
            "orders=orders",
            "--out",
            MANIFEST,
        ],
    );
    assert_eq!(again.status.code(), Some(2), "{}", rendered(&again));
    assert!(rendered(&again).contains("RNL-MANIFEST-CREATE-FILE-EXISTS"));
    assert!(workspace.read(MANIFEST).contains("bearer"));

    // 2. The Connection, with a local destination; the secret is a reference.
    let connection = runnel(
        &workspace,
        &[
            "connection",
            "create",
            "--connection",
            "orders",
            "--source",
            "orders-api",
            "--source-secret",
            "api_token=env:ORDERS_API_TOKEN",
            "--destination",
            "local",
            "--destination-value",
            &format!("path={store}"),
            "--destination-value",
            "format=parquet",
            "--stream",
            "orders",
            "--yes",
        ],
    );
    succeeded(&connection, "connection create");
    assert!(server.requests().is_empty(), "creating contacted the API");

    // The test API is plain HTTP on loopback: the Connection lists it, as a test must.
    let manifest_text = workspace.read(MANIFEST);
    let local = format!("http://127.0.0.1:{}/v1/", server.port);
    std::fs::write(
        workspace.path(MANIFEST),
        manifest_text.replace("https://api.example.test/v1/", &local),
    )
    .unwrap();
    let mut document = yaml(&workspace.read(CONNECTION));
    document["source"]["network"] = serde_json::json!({
        "allow_hosts": ["127.0.0.1"],
        "insecure_http_hosts": [format!("127.0.0.1:{}", server.port)],
    });
    std::fs::write(
        workspace.path(CONNECTION),
        serde_saphyr::to_string(&document).unwrap(),
    )
    .unwrap();

    // 3. The commands that add pagination and the schema.
    let detected = runnel(
        &workspace,
        &[
            "manifest",
            "detect-pagination",
            "--connection",
            CONNECTION,
            "--stream",
            "orders",
            "--write",
        ],
    );
    succeeded(&detected, "manifest detect-pagination");
    assert_eq!(
        yaml(&workspace.read(MANIFEST))["streams"][0]["pagination"]["type"],
        "cursor"
    );

    let inferred = runnel(
        &workspace,
        &[
            "manifest",
            "infer-schema",
            "--connection",
            CONNECTION,
            "--write",
        ],
    );
    succeeded(&inferred, "manifest infer-schema");
    let schema = &yaml(&workspace.read(MANIFEST))["streams"][0]["schema"];
    assert_eq!(
        schema["properties"]["order_id"]["type"], "integer",
        "{schema}"
    );
    assert_eq!(schema["properties"]["status"]["type"], "string", "{schema}");

    // 4. The documents are valid, the check passes and the read returns every page.
    let validated = runnel(&workspace, &["validate", "--connection", CONNECTION]);
    succeeded(&validated, "validate");
    let checked = runnel(&workspace, &["check", "--connection", CONNECTION, "--json"]);
    succeeded(&checked, "check");
    let read = runnel(&workspace, &["read", "--connection", CONNECTION]);
    let output = succeeded(&read, "read");
    let records = String::from_utf8_lossy(&read.stdout)
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|line| line.get("record").is_some())
        .count();
    assert_eq!(records, 3, "{output}");

    // The credential reached the API as a bearer token and nowhere else.
    let requests = server.requests();
    assert!(!requests.is_empty());
    assert!(
        requests
            .iter()
            .all(|request| request.target.starts_with("/v1/orders")),
        "{requests:?}"
    );
    assert!(
        requests
            .iter()
            .any(|request| request.target.contains("cursor=c2")),
        "the second page was never asked for: {requests:?}"
    );
    assert!(
        requests
            .iter()
            .all(|request| request.authorization.as_deref() == Some(&format!("Bearer {TOKEN}"))),
        "{requests:?}"
    );
    for file in [MANIFEST, CONNECTION] {
        assert!(
            !workspace.read(file).contains(TOKEN),
            "{file} holds the token"
        );
    }
    for output in [
        &created,
        &connection,
        &detected,
        &inferred,
        &validated,
        &checked,
        &read,
    ] {
        assert!(
            !rendered(output).contains(TOKEN),
            "an output holds the token"
        );
    }
}

#[test]
fn a_refusal_writes_nothing_and_names_the_field() {
    let workspace = Workspace::new();
    let refused = runnel(
        &workspace,
        &[
            "manifest",
            "create",
            "--id",
            "Orders",
            "--base-url",
            "http://api.example.test/",
            "--stream",
            "orders=orders",
            "--out",
            MANIFEST,
            "--report-json",
        ],
    );
    assert_eq!(refused.status.code(), Some(2), "{}", rendered(&refused));
    assert!(refused.stdout.is_empty());
    let diagnostics: Value = serde_json::from_slice(&refused.stderr).unwrap();
    let pairs: Vec<(&str, &str, &str)> = diagnostics
        .as_array()
        .unwrap()
        .iter()
        .map(|found| {
            (
                found["code"].as_str().unwrap(),
                found["document"].as_str().unwrap(),
                found["path"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        pairs,
        [
            ("RNL-MANIFEST-CREATE-ID-INVALID", "manifest", "/id"),
            (
                "RNL-MANIFEST-CREATE-BASE-URL-INVALID",
                "manifest",
                "/base_url"
            ),
        ]
    );
    assert!(!workspace.path(MANIFEST).exists());

    // Without --report-json the same refusals are text lines, and stdout stays empty.
    let text = runnel(
        &workspace,
        &[
            "manifest",
            "create",
            "--id",
            "orders",
            "--base-url",
            "https://api.example.test/",
            "--stream",
            "orders=orders",
            "--auth",
            "api_key",
        ],
    );
    assert_eq!(text.status.code(), Some(2), "{}", rendered(&text));
    assert!(text.stdout.is_empty());
    assert!(rendered(&text).contains("RNL-MANIFEST-CREATE-AUTH-INVALID"));
}

#[test]
fn without_out_the_manifest_goes_to_stdout_and_nothing_is_contacted() {
    let workspace = Workspace::new();
    let created = runnel(
        &workspace,
        &[
            "manifest",
            "create",
            "--id",
            "orders-api",
            "--base-url",
            "https://api.example.test/v1/",
            "--stream",
            "orders=orders",
            "--stream",
            "refunds=refunds",
            "--auth",
            "api_key",
            "--auth-param",
            "key",
        ],
    );
    succeeded(&created, "manifest create");
    let manifest = yaml(&String::from_utf8_lossy(&created.stdout));
    assert_eq!(manifest["auth"]["param"], "key");
    assert_eq!(manifest["streams"].as_array().unwrap().len(), 2);
    assert!(
        std::fs::read_dir(&workspace.0)
            .unwrap()
            .filter_map(Result::ok)
            .all(
                |entry| entry.file_name().to_string_lossy().starts_with(".out-")
                    || entry.file_name().to_string_lossy().starts_with(".err-")
            )
    );
}

/// Each authentication choice gives a manifest that a Connection over it validates, with every
/// credential given as a reference.
#[test]
fn every_authentication_choice_validates_through_a_connection() {
    let cases: [(&str, &[&str], &[&str]); 5] = [
        ("none", &[], &[]),
        (
            "bearer",
            &[],
            &["--source-secret", "api_token=env:ORDERS_API_TOKEN"],
        ),
        (
            "api_key",
            &["--auth-header", "X-Orders-Key"],
            &["--source-secret", "api_key=env:ORDERS_API_TOKEN"],
        ),
        (
            "api_key",
            &["--auth-param", "key"],
            &["--source-secret", "api_key=env:ORDERS_API_TOKEN"],
        ),
        (
            "basic",
            &[],
            &[
                "--source-value",
                "username=service",
                "--source-secret",
                "password=env:ORDERS_API_TOKEN",
            ],
        ),
    ];
    for (index, (auth, place, given)) in cases.into_iter().enumerate() {
        let workspace = Workspace::new();
        let id = format!("orders-{index}");
        let manifest = format!("manifests/{id}/manifest.yaml");
        let mut create = vec![
            "manifest",
            "create",
            "--id",
            &id,
            "--base-url",
            "https://api.example.test/v1/",
            "--stream",
            "orders=orders",
            "--auth",
            auth,
            "--out",
            &manifest,
        ];
        create.extend_from_slice(place);
        succeeded(&runnel(&workspace, &create), "manifest create");
        let store = workspace.path("out");
        let store = format!("path={}", store.display());
        let mut connection = vec![
            "connection",
            "create",
            "--connection",
            "orders",
            "--source",
            &id,
            "--destination",
            "local",
            "--destination-value",
            &store,
            "--destination-value",
            "format=parquet",
            "--stream",
            "orders",
            "--yes",
        ];
        connection.extend_from_slice(given);
        succeeded(&runnel(&workspace, &connection), "connection create");
        let validated = runnel(
            &workspace,
            &[
                "validate",
                "--connection",
                "connections/orders/connection.yaml",
            ],
        );
        succeeded(&validated, &format!("validate with {auth} {place:?}"));
        assert!(!workspace.read(&manifest).contains(TOKEN));
    }
}
