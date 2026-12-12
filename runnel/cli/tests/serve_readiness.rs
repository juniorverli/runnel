#![cfg(all(feature = "http", feature = "localfs"))]
//! `runnel serve` answers `GET /readyz` from its real checks: the configuration, the secret
//! references of the connection and the control store, and `GET /healthz` stays liveness only.
//! The service runs as a child process on a loopback port, with a local destination and no cloud.

#[path = "support/legacy_args.rs"]
mod legacy_args;
#[path = "support/native.rs"]
mod native;
use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

/// An environment variable the connection's secret reference names. Its value must never appear.
const TOKEN_VARIABLE: &str = "RUNNEL_SERVE_READINESS_TOKEN";
const TOKEN_VALUE: &str = "canary-token-value-8f3a";

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-serve-readiness-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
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

const SOURCE: &str = "type: DeclarativeSource
version: 0.1.0
check: {type: CheckStream, stream_names: [items]}
streams:
  - type: DeclarativeStream
    name: items
    retriever:
      type: SimpleRetriever
      requester:
        type: HttpRequester
        url_base: https://example.invalid
        path: items
        http_method: GET
        authenticator: {type: BearerAuthenticator, api_token: \"{{ config['token'] }}\"}
      record_selector:
        type: RecordSelector
        extractor: {type: DpathExtractor, field_path: []}
    schema_loader:
      type: InlineSchemaLoader
      schema: {type: object, properties: {id: {type: integer}}}
";

/// A running `runnel serve`, killed when dropped.
struct Service {
    child: Child,
    address: SocketAddr,
}

impl Service {
    /// Start the service on a free loopback port with the token variable set or not.
    fn start(workspace: &Workspace, control_path: &str, token: bool) -> Self {
        Self::start_with_env(workspace, control_path, token, &[])
    }

    /// Like `start`, with more environment variables for the service.
    fn start_with_env(
        workspace: &Workspace,
        control_path: &str,
        token: bool,
        environment: &[(&str, &str)],
    ) -> Self {
        let port = {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap().port()
        };
        let source = workspace.write("source.yaml", SOURCE);
        let connection = workspace.write(
            "connection.yaml",
            &format!(
                "id: serve-readiness\nsecrets:\n  token: env:{TOKEN_VARIABLE}\nstreams:\n  - name: items\n    sync_mode: full_refresh\n"
            ),
        );
        let destination = workspace.write(
            "destination.yaml",
            &format!(
                "type: local\npath: {control_path}\nformat: avro\nwrite_mode: append\nschema: {{type: object, additionalProperties: true}}\n"
            ),
        );
        let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
        command
            .args(legacy_args::expand(&[
                "serve".to_owned(),
                "--bind".to_owned(),
                "127.0.0.1".to_owned(),
                "--port".to_owned(),
                port.to_string(),
                "--source".to_owned(),
                source.to_string_lossy().into_owned(),
                "--connection".to_owned(),
                connection.to_string_lossy().into_owned(),
                "--destination".to_owned(),
                destination.to_string_lossy().into_owned(),
            ]))
            .env_remove(TOKEN_VARIABLE)
            .env_remove("RUNNEL_LOCAL_SECRETS_FILE")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if token {
            command.env(TOKEN_VARIABLE, TOKEN_VALUE);
        }
        command
            .env_remove("RUNNEL_SERVE_AUTH_TOKEN")
            .env_remove("RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN")
            .env_remove("RUNNEL_SERVE_AUTH_TOKEN_SHA256")
            .env_remove("RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN_SHA256")
            .env_remove("RUNNEL_SERVE_AUTH_HEADER")
            .envs(environment.iter().copied());
        Self {
            child: command.spawn().expect("start runnel serve"),
            address: SocketAddr::from(([127, 0, 0, 1], port)),
        }
    }

    /// `GET path`: the status code and the body, once the service answers at all.
    fn get(&mut self, path: &str) -> (u16, String) {
        let (status, _, body) = self.get_with(path, "");
        (status, body)
    }

    /// `GET path` with `headers` (each line ends in `\r\n`): the status code, the head and the
    /// body.
    fn get_with(&mut self, path: &str, headers: &str) -> (u16, String, String) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                panic!("runnel serve exited early with {status}");
            }
            if let Ok(mut stream) = TcpStream::connect(self.address) {
                stream
                    .set_read_timeout(Some(Duration::from_secs(20)))
                    .unwrap();
                write!(
                    stream,
                    "GET {path} HTTP/1.1\r\nHost: localhost\r\n{headers}Connection: close\r\n\r\n"
                )
                .unwrap();
                let mut answer = String::new();
                stream.read_to_string(&mut answer).unwrap();
                let status = answer.split(' ').nth(1).unwrap().parse().unwrap();
                let (head, body) = answer.split_once("\r\n\r\n").unwrap_or((&answer, ""));
                return (status, head.to_owned(), body.to_owned());
            }
            assert!(Instant::now() < deadline, "runnel serve never listened");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Wait for the service to exit by itself: its exit status and everything it printed.
    fn child_after_exit(mut self) -> (std::process::ExitStatus, String) {
        let output = std::mem::replace(
            &mut self.child,
            Command::new("true").spawn().expect("spawn true"),
        )
        .wait_with_output()
        .unwrap();
        (
            output.status,
            format!(
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            ),
        )
    }

    /// Stop the service and everything it printed.
    fn stop(mut self) -> String {
        let _ = self.child.kill();
        let output = std::mem::replace(
            &mut self.child,
            Command::new("true").spawn().expect("spawn true"),
        )
        .wait_with_output()
        .unwrap();
        format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn control_directory(workspace: &Workspace) -> String {
    let directory = workspace.0.join("control");
    std::fs::create_dir_all(&directory).unwrap();
    directory.display().to_string()
}

#[test]
fn a_service_that_can_run_is_ready_and_healthy() {
    let workspace = Workspace::new("ready");
    let control = control_directory(&workspace);
    let mut service = Service::start(&workspace, &control, true);
    assert_eq!(
        service.get("/readyz"),
        (
            200,
            r#"{"ready":true,"checks":{"configuration":"ok","secrets":"ok","control_store":"ok"}}"#
                .to_owned()
        )
    );
    assert_eq!(
        service.get("/healthz"),
        (200, r#"{"status":"ok"}"#.to_owned())
    );
}

#[test]
fn a_secret_reference_the_backend_cannot_serve_is_named_and_leaks_nothing() {
    let workspace = Workspace::new("secret");
    let control = control_directory(&workspace);
    // The variable the connection's reference names is not set.
    let mut service = Service::start(&workspace, &control, false);
    let (status, body) = service.get("/readyz");
    assert_eq!(status, 503);
    assert_eq!(
        body,
        r#"{"ready":false,"checks":{"configuration":"ok","secrets":"fail","control_store":"ok"}}"#
    );
    // Liveness does not look at any of it.
    assert_eq!(service.get("/healthz").0, 200);
    let printed = service.stop();
    for text in [&body, &printed] {
        assert!(!text.contains(TOKEN_VARIABLE), "{text}");
        assert!(!text.contains(TOKEN_VALUE), "{text}");
    }
}

#[test]
fn a_control_store_that_cannot_be_read_is_named() {
    let workspace = Workspace::new("control");
    // A regular file where the destination's directory should be.
    let file = workspace.write("not-a-directory", "x");
    let mut service = Service::start(&workspace, &file.display().to_string(), true);
    let (status, body) = service.get("/readyz");
    assert_eq!(status, 503);
    assert_eq!(
        body,
        r#"{"ready":false,"checks":{"configuration":"ok","secrets":"ok","control_store":"fail"}}"#
    );
    assert_eq!(service.get("/healthz").0, 200);
    let printed = service.stop();
    assert!(!printed.contains(TOKEN_VALUE), "{printed}");
}

const SERVE_TOKEN: &str = "0123456789abcdef0123456789abcdef-serve";

#[test]
fn a_serve_token_under_32_bytes_refuses_the_start_with_the_registered_code() {
    for variable in [
        "RUNNEL_SERVE_AUTH_TOKEN",
        "RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN",
    ] {
        let workspace = Workspace::new("short-token");
        let control = control_directory(&workspace);
        let short = "short-secret-value";
        let service = Service::start_with_env(&workspace, &control, true, &[(variable, short)]);
        let child = service.child_after_exit();
        let status = child.0.code();
        assert_eq!(status, Some(2), "{variable}: {}", child.1);
        assert!(
            child.1.contains("RNL-SERVE-AUTH-TOKEN-TOO-SHORT") && child.1.contains(variable),
            "{}",
            child.1
        );
        assert!(!child.1.contains(short), "{}", child.1);
    }
}

#[test]
fn a_serve_token_with_a_trailing_newline_refuses_the_start_with_the_registered_code() {
    for variable in [
        "RUNNEL_SERVE_AUTH_TOKEN",
        "RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN",
    ] {
        let workspace = Workspace::new("newline-token");
        let control = control_directory(&workspace);
        let token = format!("{SERVE_TOKEN}\n");
        let service = Service::start_with_env(&workspace, &control, true, &[(variable, &token)]);
        let child = service.child_after_exit();
        assert_eq!(child.0.code(), Some(2), "{variable}: {}", child.1);
        assert!(
            child.1.contains("RNL-SERVE-AUTH-TOKEN-MALFORMED") && child.1.contains(variable),
            "{}",
            child.1
        );
        assert!(!child.1.contains(SERVE_TOKEN), "{}", child.1);
    }
}

#[test]
fn the_token_header_passes_next_to_a_stripped_identity_token_and_a_wrong_one_is_challenged() {
    let workspace = Workspace::new("token-header");
    let control = control_directory(&workspace);
    let mut service = Service::start_with_env(
        &workspace,
        &control,
        true,
        &[("RUNNEL_SERVE_AUTH_TOKEN", SERVE_TOKEN)],
    );
    let iam = "Authorization: Bearer eyJ.eyJ.SIGNATURE_REMOVED_BY_GOOGLE\r\n";
    // Probes need no token. A route behind the token answers 404 once the token passes.
    assert_eq!(service.get("/healthz").0, 200);
    let (status, _, _) = service.get_with(
        "/nothing",
        &format!("{iam}X-Runnel-Token: {SERVE_TOKEN}\r\n"),
    );
    assert_eq!(status, 404);
    let (status, _, _) = service.get_with(
        "/nothing",
        &format!("Authorization: Bearer {SERVE_TOKEN}\r\n"),
    );
    assert_eq!(status, 404);
    let (status, head, body) =
        service.get_with("/nothing", &format!("{iam}X-Runnel-Token: wrong\r\n"));
    assert_eq!(status, 401);
    assert!(
        head.to_ascii_lowercase()
            .contains("www-authenticate: bearer"),
        "{head}"
    );
    assert_eq!(body, r#"{"code":"unauthorized"}"#);
    let (status, _, _) = service.get_with("/nothing?x=1", iam);
    assert_eq!(status, 401);
    // The warning names the route label and holds no token material.
    let log = service.stop();
    assert!(log.contains("runnel_serve_unauthorized"), "{log}");
    for end in 4..=SERVE_TOKEN.len() {
        assert!(
            !log.contains(&SERVE_TOKEN[..end]),
            "log holds a token prefix"
        );
    }
}

#[test]
fn a_renamed_token_header_replaces_the_default() {
    let workspace = Workspace::new("token-header-name");
    let control = control_directory(&workspace);
    let mut service = Service::start_with_env(
        &workspace,
        &control,
        true,
        &[
            ("RUNNEL_SERVE_AUTH_TOKEN", SERVE_TOKEN),
            ("RUNNEL_SERVE_AUTH_HEADER", "X-Example-Key"),
        ],
    );
    let (status, _, _) =
        service.get_with("/nothing", &format!("X-Runnel-Token: {SERVE_TOKEN}\r\n"));
    assert_eq!(status, 401);
    let (status, _, _) = service.get_with("/nothing", &format!("X-Example-Key: {SERVE_TOKEN}\r\n"));
    assert_eq!(status, 404);
}

/// The digest `runnel serve-token-digest` prints for `token`, read on standard input.
fn digest_of(token: &str) -> String {
    use std::io::Write as _;
    let mut child = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .arg("serve-token-digest")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(token.as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(0));
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

const OLD_SERVE_TOKEN: &str = "fedcba9876543210fedcba9876543210-previous";

fn status_with(service: &mut Service, token: &str) -> u16 {
    service
        .get_with("/nothing", &format!("Authorization: Bearer {token}\r\n"))
        .0
}

#[test]
fn a_serve_token_digest_accepts_its_token_and_refuses_anything_else() {
    let workspace = Workspace::new("digest");
    let control = control_directory(&workspace);
    let digest = digest_of(SERVE_TOKEN);
    let mut service = Service::start_with_env(
        &workspace,
        &control,
        true,
        &[("RUNNEL_SERVE_AUTH_TOKEN_SHA256", &digest)],
    );
    // A route behind the token answers 404 once the token passes.
    assert_eq!(status_with(&mut service, SERVE_TOKEN), 404);
    let (status, _, _) =
        service.get_with("/nothing", &format!("X-Runnel-Token: {SERVE_TOKEN}\r\n"));
    assert_eq!(status, 404);
    assert_eq!(status_with(&mut service, OLD_SERVE_TOKEN), 401);
    assert_eq!(status_with(&mut service, "wrong"), 401);
    // The digest string is not a credential, with or without its prefix.
    assert_eq!(status_with(&mut service, &digest), 401);
    assert_eq!(
        status_with(&mut service, digest.trim_start_matches("sha256:")),
        401
    );
    let (status, _, _) = service.get_with("/nothing", &format!("X-Runnel-Token: {digest}\r\n"));
    assert_eq!(status, 401);
    assert_eq!(service.get("/healthz").0, 200);
    let printed = service.stop();
    assert!(!printed.contains(SERVE_TOKEN), "{printed}");
    assert!(
        !printed.contains(digest.trim_start_matches("sha256:")),
        "{printed}"
    );
}

#[test]
fn digests_rotate_and_mix_with_a_plaintext_slot() {
    for (current, previous) in [
        (
            ("RUNNEL_SERVE_AUTH_TOKEN_SHA256", digest_of(SERVE_TOKEN)),
            (
                "RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN_SHA256",
                digest_of(OLD_SERVE_TOKEN),
            ),
        ),
        (
            ("RUNNEL_SERVE_AUTH_TOKEN", SERVE_TOKEN.to_owned()),
            (
                "RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN_SHA256",
                digest_of(OLD_SERVE_TOKEN),
            ),
        ),
    ] {
        let workspace = Workspace::new("digest-rotation");
        let control = control_directory(&workspace);
        let mut service = Service::start_with_env(
            &workspace,
            &control,
            true,
            &[(current.0, &current.1), (previous.0, &previous.1)],
        );
        assert_eq!(status_with(&mut service, SERVE_TOKEN), 404, "{}", current.0);
        assert_eq!(
            status_with(&mut service, OLD_SERVE_TOKEN),
            404,
            "{}",
            previous.0
        );
        assert_eq!(status_with(&mut service, "wrong"), 401);
        assert_eq!(status_with(&mut service, &previous.1), 401);
    }
}

#[test]
fn a_malformed_serve_token_digest_refuses_the_start_with_the_registered_code() {
    let good = digest_of(SERVE_TOKEN);
    let hex = good.trim_start_matches("sha256:").to_owned();
    for variable in [
        "RUNNEL_SERVE_AUTH_TOKEN_SHA256",
        "RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN_SHA256",
    ] {
        for bad in [
            hex.clone(),
            format!("sha256:{}", &hex[1..]),
            format!("sha256:{}", hex.to_uppercase()),
            format!("sha256:{hex}\n"),
            format!("sha512:{hex}"),
            SERVE_TOKEN.to_owned(),
        ] {
            let workspace = Workspace::new("bad-digest");
            let control = control_directory(&workspace);
            let service = Service::start_with_env(&workspace, &control, true, &[(variable, &bad)]);
            let child = service.child_after_exit();
            assert_eq!(child.0.code(), Some(2), "{variable}: {}", child.1);
            assert!(
                child.1.contains("RNL-SERVE-AUTH-DIGEST-MALFORMED") && child.1.contains(variable),
                "{}",
                child.1
            );
            assert!(
                !child.1.contains(&hex) && !child.1.contains(SERVE_TOKEN),
                "{}",
                child.1
            );
        }
    }
}

#[test]
fn a_slot_given_as_a_token_and_a_digest_refuses_the_start_with_the_registered_code() {
    let digest = digest_of(SERVE_TOKEN);
    for (token, digest_variable) in [
        ("RUNNEL_SERVE_AUTH_TOKEN", "RUNNEL_SERVE_AUTH_TOKEN_SHA256"),
        (
            "RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN",
            "RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN_SHA256",
        ),
    ] {
        let workspace = Workspace::new("both-forms");
        let control = control_directory(&workspace);
        let service = Service::start_with_env(
            &workspace,
            &control,
            true,
            &[(token, SERVE_TOKEN), (digest_variable, &digest)],
        );
        let child = service.child_after_exit();
        assert_eq!(child.0.code(), Some(2), "{token}: {}", child.1);
        assert!(
            child.1.contains("RNL-SERVE-AUTH-TOKEN-AND-DIGEST")
                && child.1.contains(token)
                && child.1.contains(digest_variable),
            "{}",
            child.1
        );
        assert!(!child.1.contains(SERVE_TOKEN), "{}", child.1);
        assert!(
            !child.1.contains(digest.trim_start_matches("sha256:")),
            "{}",
            child.1
        );
    }
}
