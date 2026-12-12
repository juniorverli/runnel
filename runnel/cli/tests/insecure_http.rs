#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
#![cfg(all(feature = "http", feature = "gcs"))]
//! Plain HTTP for a listed host, seen from the CLI. `validate` refuses an `http://` URL whose host
//! the connection does not list and names the setting; for a listed host it prints the warning
//! block, naming each host. `dry-run` reaches a listed host over plain HTTP and keeps the egress
//! policy as it was. `network.extra_ca_file` adds a private CA to the trusted roots. Nothing here
//! disables a certificate check, and no secret reaches any output.

#[path = "support/native.rs"]
mod native;
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
#[path = "support/legacy_args.rs"]
mod legacy_args;
use std::{
    io::{Read, Write},
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::Arc,
    thread,
    time::Duration,
};

const DESTINATION: &str = "type: gcs\nbucket: example-bucket\nprefix: test/\nformat: avro\nwrite_mode: append\nschema: {type: object, additionalProperties: true}\n";
/// A secret reference name that must never appear in any output of these commands.
const SECRET_REFERENCE: &str = "projects/p/secrets/example-token-canary/versions/1";

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("runnel-insecure-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join(name);
        std::fs::write(&path, native::native_text(contents)).unwrap();
        path
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn source(url_base: &str, with_auth: bool) -> String {
    let auth = if with_auth {
        "{type: BearerAuthenticator, api_token: \"{{ config['token'] }}\"}"
    } else {
        "{type: NoAuth}"
    };
    format!(
        "type: DeclarativeSource
version: 0.1.0
check: {{type: CheckStream, stream_names: [items]}}
streams:
  - type: DeclarativeStream
    name: items
    retriever:
      type: SimpleRetriever
      requester:
        type: HttpRequester
        url_base: {url_base}
        path: items
        http_method: GET
        authenticator: {auth}
      record_selector:
        type: RecordSelector
        extractor: {{type: DpathExtractor, field_path: []}}
    schema_loader:
      type: InlineSchemaLoader
      schema: {{type: object, properties: {{id: {{type: integer}}}}}}
"
    )
}

/// A connection, with `extra` appended as written (YAML lines).
fn connection(extra: &str, with_secret: bool) -> String {
    let secret = if with_secret {
        format!("secrets:\n  token: {SECRET_REFERENCE}\n")
    } else {
        String::new()
    };
    format!(
        "id: insecure-http\n{secret}{extra}streams:\n  - name: items\n    sync_mode: full_refresh\n"
    )
}

fn runnel(workspace: &Workspace, args: &[&str], source: &str, connection: &str) -> Output {
    let source = workspace.write("source.yaml", source);
    let connection_text = if args[0] != "validate" && !connection.contains("limits:") {
        format!("{connection}\nlimits:\n  max_retries: 0\n")
    } else {
        connection.to_owned()
    };
    let connection = workspace.write("connection.yaml", &connection_text);
    let destination = workspace.write("destination.yaml", DESTINATION);
    let mut expanded: Vec<String> = args.iter().map(|argument| (*argument).to_owned()).collect();
    expanded.extend([
        "--source".to_owned(),
        source.to_string_lossy().into_owned(),
        "--connection".to_owned(),
        connection.to_string_lossy().into_owned(),
    ]);
    expanded.push("--destination".to_owned());
    expanded.push(destination.to_string_lossy().into_owned());
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
    command.args(legacy_args::expand(&expanded));
    command
        .env_remove("RUNNEL_TEST_CA_CERT")
        .env_remove("RUNNEL_TEST_EGRESS_STRICT");
    command.output().expect("run the Runnel CLI")
}

fn rendered(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[cfg(feature = "airbyte-import")]
#[test]
fn validate_refuses_plain_http_without_the_list_and_names_the_setting() {
    let workspace = Workspace::new("refused");
    let output = runnel(
        &workspace,
        &["validate"],
        &source("http://assets.example.internal:8080/api/v1/", false),
        &connection("", false),
    );
    let text = rendered(&output);
    assert_eq!(output.status.code(), Some(2), "{text}");
    assert!(
        text.contains("RNL-EGRESS-INSECURE-HTTP-HOST-NOT-LISTED"),
        "{text}"
    );
    assert!(text.contains("insecure_http_hosts"), "{text}");
    assert!(
        !text.contains("assets.example.internal"),
        "the host is not echoed: {text}"
    );
}

#[cfg(feature = "airbyte-import")]
#[test]
fn validate_prints_the_warning_block_naming_each_insecure_host() {
    let workspace = Workspace::new("warning");
    let listed = "network:\n  insecure_http_hosts: [assets.example.internal:8080, 10.0.0.5]\n";
    let output = runnel(
        &workspace,
        &["validate"],
        &source("http://assets.example.internal:8080/api/v1/", true),
        &connection(listed, true),
    );
    let text = rendered(&output);
    assert!(output.status.success(), "{text}");
    for line in [
        "Warning: plain HTTP is enabled (insecure_http_hosts). It is for a proof of concept, a test or a private network. Production should use HTTPS.",
        "  Insecure host: 10.0.0.5",
        "  Insecure host: assets.example.internal:8080",
        "  Credentials and data sent to these hosts, including the credentials of the authenticator, travel unencrypted.",
        "  The identity of the server is not verified: whatever answers at the address is trusted.",
        "  Anyone on the network path can read or change the requests and the responses.",
        "  Every other host still requires HTTPS, and redirects are never followed.",
    ] {
        assert!(
            text.lines().any(|found| found == line),
            "missing {line:?}:\n{text}"
        );
    }
    // The block carries host entries only: no path, no secret.
    assert!(!text.contains("/api/v1"), "{text}");
    assert!(!text.contains("example-token-canary"), "{text}");

    let json = runnel(
        &workspace,
        &["validate", "--json"],
        &source("http://assets.example.internal:8080/api/v1/", true),
        &connection(listed, true),
    );
    assert!(json.status.success(), "{}", rendered(&json));
    let report: serde_json::Value = serde_json::from_slice(&json.stdout).unwrap();
    assert_eq!(
        report["insecure_transport"]["insecure_http_hosts"],
        serde_json::json!(["10.0.0.5", "assets.example.internal:8080"])
    );
    assert!(
        report["insecure_transport"]["warning"]
            .as_str()
            .unwrap()
            .contains("production should use HTTPS")
    );
    assert!(!String::from_utf8_lossy(&json.stdout).contains("example-token-canary"));
}

#[cfg(feature = "airbyte-import")]
#[test]
fn validate_prints_no_warning_when_nothing_is_listed() {
    let workspace = Workspace::new("quiet");
    for args in [&["validate"][..], &["validate", "--json"][..]] {
        let output = runnel(
            &workspace,
            args,
            &source("https://assets.example.invalid/api/v1/", false),
            &connection("", false),
        );
        let text = rendered(&output);
        assert!(output.status.success(), "{text}");
        assert!(!text.contains("plain HTTP"), "{text}");
        assert!(!text.contains("insecure_transport"), "{text}");
    }
}

/// A plain HTTP server that answers `requests` requests with a JSON array and records each head.
fn plain_server(requests: usize) -> (u16, thread::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = thread::spawn(move || {
        let mut heads = Vec::new();
        for _ in 0..requests {
            let (mut socket, _) = listener.accept().unwrap();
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
            heads.push(String::from_utf8_lossy(&head).into_owned());
            let body = br#"[{"id":1},{"id":2}]"#;
            let _ = socket.write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .as_bytes(),
            );
            let _ = socket.write_all(body);
            let _ = socket.flush();
        }
        heads
    });
    (port, handle)
}

#[cfg(feature = "airbyte-import")]
#[test]
fn dry_run_reaches_a_listed_host_over_plain_http() {
    let workspace = Workspace::new("dry-run");
    let (port, server) = plain_server(1);
    let url = format!("http://127.0.0.1:{port}/");
    let listed = format!("network:\n  insecure_http_hosts: [\"127.0.0.1:{port}\"]\n");
    let output = runnel(
        &workspace,
        &["dry-run", "--json"],
        &source(&url, false),
        &connection(&listed, false),
    );
    let text = rendered(&output);
    assert!(output.status.success(), "{text}");
    let heads = server.join().unwrap();
    assert!(heads[0].starts_with("GET /items "), "{}", heads[0]);
}

#[cfg(feature = "airbyte-import")]
#[test]
fn every_command_that_sends_requests_prints_the_warning_to_stderr_only() {
    let workspace = Workspace::new("warn-all");
    for command in ["read", "check", "discover", "dry-run"] {
        // The server is not joined: `discover` may send nothing, and the warning must not
        // depend on a request.
        let (port, _server) = plain_server(1);
        let url = format!("http://127.0.0.1:{port}/");
        let listed = format!("network:\n  insecure_http_hosts: [\"127.0.0.1:{port}\"]\n");
        let output = runnel(
            &workspace,
            &[command],
            &source(&url, false),
            &connection(&listed, false),
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{command}: {stdout}{stderr}");
        for line in [
            "Warning: plain HTTP is enabled (insecure_http_hosts). It is for a proof of concept, a test or a private network. Production should use HTTPS.".to_owned(),
            format!("  Insecure host: 127.0.0.1:{port}"),
            "  Every other host still requires HTTPS, and redirects are never followed.".to_owned(),
        ] {
            assert!(
                stderr.lines().any(|found| found == line),
                "{command} missing {line:?}:\n{stderr}"
            );
        }
        assert!(
            !stdout.contains("plain HTTP") && !stdout.contains("Insecure host"),
            "{command} polluted stdout:\n{stdout}"
        );
        // Every stdout line of `read` and `discover` stays one JSON document.
        if command == "read" || command == "discover" {
            for line in stdout.lines() {
                serde_json::from_str::<serde_json::Value>(line)
                    .unwrap_or_else(|_| panic!("{command}: not JSON: {line}"));
            }
        }
    }
}

#[test]
fn the_request_commands_print_no_warning_when_nothing_is_listed() {
    let workspace = Workspace::new("warn-none");
    let output = runnel(
        &workspace,
        &["dry-run"],
        &source("https://assets.example.invalid/api/v1/", false),
        &connection("", false),
    );
    assert!(!rendered(&output).contains("plain HTTP"));
}

/// A native manifest whose only stream is resolved by one request to `resolver_url` at load time.
fn resolver_source(resolver_url: &str) -> String {
    serde_json::json!({
        "api_version": "runnel/v1", "kind": "manifest", "id": "resolver-api", "version": "0.1.0",
        "base_url": "https://api.example.invalid/",
        "streams": [],
        "dynamic_streams": [{
            "name": "resolved",
            "check": {"stream_count": 1},
            "instances": {"request": {"url": resolver_url, "records_path": []}},
            "template": {
                "name": "{{ instance.id }}", "path": "placeholder", "records_path": ["items"],
                "schema": {"type": "object", "properties": {}}
            }
        }]
    })
    .to_string()
}

#[test]
fn a_wrong_connection_pin_stops_a_run_before_the_load_sends_any_request() {
    let workspace = Workspace::new("pin-first");
    let (port, server) = plain_server(1);
    let source = workspace.write(
        "source.yaml",
        &resolver_source(&format!("http://127.0.0.1:{port}/catalog")),
    );
    let connection = workspace.write(
        "connection.yaml",
        &format!(
            "id: insecure-http\nlimits:\n  max_retries: 0\nnetwork:\n  insecure_http_hosts: [\"127.0.0.1:{port}\"]\nstreams:\n  - name: \"1\"\n    sync_mode: full_refresh\n"
        ),
    );
    let destination = workspace.write("destination.yaml", DESTINATION);
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(legacy_args::expand(&[
            "run".to_owned(),
            "--json".to_owned(),
            "--source".to_owned(),
            source.to_string_lossy().into_owned(),
            "--connection".to_owned(),
            connection.to_string_lossy().into_owned(),
            "--destination".to_owned(),
            destination.to_string_lossy().into_owned(),
        ]))
        .env("RUNNEL_CONNECTION_CONFIG_SHA256", "0".repeat(64))
        .env_remove("RUNNEL_TEST_CA_CERT")
        .env_remove("RUNNEL_TEST_EGRESS_STRICT")
        .output()
        .expect("run the Runnel CLI");
    let text = rendered(&output);
    assert_eq!(output.status.code(), Some(2), "{text}");
    assert!(
        text.contains("RNL-RUN-CONNECTION-CONFIG-MISMATCH"),
        "{text}"
    );
    assert!(
        !server.is_finished(),
        "the load sent a request before the pin was checked"
    );
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_listed_private_host_still_needs_allow_hosts() {
    let (port, server) = plain_server(1);
    let url = format!("http://127.0.0.1:{port}/");
    let listed = format!("network:\n  insecure_http_hosts: [\"127.0.0.1:{port}\"]\n");
    // Strict egress, the way a release build runs: loopback is refused although it is listed.
    let strict = |workspace: &Workspace, extra: &str| {
        let source = workspace.write("source.yaml", &source(&url, false));
        let connection = workspace.write(
            "connection.yaml",
            &format!("{}limits:\n  max_retries: 0\n", connection(extra, false)),
        );
        Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(legacy_args::expand(&[
                "dry-run".to_owned(),
                "--json".to_owned(),
                "--source".to_owned(),
                source.to_string_lossy().into_owned(),
                "--connection".to_owned(),
                connection.to_string_lossy().into_owned(),
            ]))
            .env_remove("RUNNEL_TEST_CA_CERT")
            .env("RUNNEL_TEST_EGRESS_STRICT", "1")
            .output()
            .unwrap()
    };
    let workspace = Workspace::new("strict-listed");
    let refused = strict(&workspace, &listed);
    let refused_text = rendered(&refused);
    assert!(!refused.status.success(), "{refused_text}");
    assert!(
        refused_text.contains("RNL-EXECUTION-UNSAFE-REQUEST"),
        "{refused_text}"
    );
    // Named in allow_hosts as well, the same run reaches it.
    let both = format!("{listed}  allow_hosts: [\"127.0.0.1\"]\n");
    let allowed = strict(&workspace, &both);
    assert!(allowed.status.success(), "{}", rendered(&allowed));
    server.join().unwrap();
}

/// A TLS server whose certificate a private CA signed, for 127.0.0.1. Returns the CA's PEM.
fn private_ca_server(requests: usize) -> (u16, String, thread::JoinHandle<()>) {
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params
        .distinguished_name
        .push(DnType::CommonName, "runnel cli test ca");
    let ca_key = KeyPair::generate().unwrap();
    let ca = params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::from_params(&params, &ca_key);
    let key = KeyPair::generate().unwrap();
    let cert = CertificateParams::new(vec!["127.0.0.1".into()])
        .unwrap()
        .signed_by(&key, &issuer)
        .unwrap();
    let config = Arc::new(
        rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.der().clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )
        .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = thread::spawn(move || {
        for _ in 0..requests {
            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut tls = rustls::StreamOwned::new(
                rustls::ServerConnection::new(config.clone()).unwrap(),
                socket,
            );
            let mut head = Vec::new();
            let mut byte = [0];
            while !head.ends_with(b"\r\n\r\n") && head.len() < 8192 {
                if tls.read_exact(&mut byte).is_err() {
                    break;
                }
                head.push(byte[0]);
            }
            let body = br#"[{"id":1}]"#;
            let _ = tls.write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .as_bytes(),
            );
            let _ = tls.write_all(body);
            let _ = tls.flush();
        }
    });
    (port, ca.pem(), handle)
}

#[cfg(feature = "airbyte-import")]
#[test]
fn extra_ca_file_trusts_a_private_ca_and_nothing_else_changes() {
    let workspace = Workspace::new("private-ca");
    let (port, ca_pem, server) = private_ca_server(2);
    let url = format!("https://127.0.0.1:{port}/");
    let ca_path = workspace.write("private-ca.pem", &ca_pem);

    // Without the file the certificate is an unknown issuer, and is not retried.
    let without = runnel(
        &workspace,
        &["dry-run", "--json"],
        &source(&url, false),
        &connection("", false),
    );
    let without_text = rendered(&without);
    assert!(!without.status.success(), "{without_text}");
    assert!(
        without_text.contains("RNL-EXECUTION-HTTP-CERTIFICATE"),
        "{without_text}"
    );

    // With it, the same request passes.
    let with = runnel(
        &workspace,
        &["dry-run", "--json"],
        &source(&url, false),
        &connection(&extra_ca(&ca_path), false),
    );
    assert!(with.status.success(), "{}", rendered(&with));
    server.join().unwrap();
}

fn extra_ca(path: &Path) -> String {
    format!("network:\n  extra_ca_file: {}\n", path.display())
}

#[test]
fn an_extra_ca_file_that_is_missing_or_holds_no_certificate_stops_the_run_before_any_request() {
    let workspace = Workspace::new("bad-ca");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!(
        "https://127.0.0.1:{}/",
        listener.local_addr().unwrap().port()
    );
    let empty = workspace.write("empty.pem", "not a certificate\n");
    for path in [workspace.0.join("missing.pem"), empty] {
        let output = runnel(
            &workspace,
            &["dry-run", "--json"],
            &source(&url, false),
            &connection(&extra_ca(&path), false),
        );
        let text = rendered(&output);
        assert!(!output.status.success(), "{text}");
        assert!(text.contains("RNL-EXECUTION-CONFIGURATION"), "{text}");
        assert!(
            !text.contains("missing.pem") && !text.contains("empty.pem"),
            "{text}"
        );
    }
    assert_eq!(
        listener.accept().err().map(|error| error.kind()),
        Some(std::io::ErrorKind::WouldBlock),
        "no connection was made"
    );
}
