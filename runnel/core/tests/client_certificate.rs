//! A Source's `network.client_certificate` names one secret: the client certificate chain and its
//! private key as one PEM bundle. A run installs that bundle on its transport once, before the
//! first request, and fails before any request when the transport cannot present it.
#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
mod common;
#[path = "../../../dev/test-fixtures/src/native.rs"]
mod native;

use runnel_core::execution::{
    DiscardSink, ExecutionError, ExecutionOutcome, ExecutionPlan, HttpPort, HttpRequest,
    HttpResponse, Limits, Mode, SecretBackend, SecretValue, SystemClock,
};
use runnel_core::load_source_execution;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

type Outcome<T> = Result<T, ExecutionError>;

/// Appears only inside the private key of the test bundle. No URL, header, state, diagnostic or
/// error may carry it.
const CANARY: &str = "CANARY-PRIVATE-KEY-7f3a91";
const SECRET: &str = "projects/p/secrets/client/versions/latest";

/// A certificate chain, then one private key, as one buffer.
fn bundle(version: u32) -> String {
    format!(
        "-----BEGIN CERTIFICATE-----\nMIIB-CERT-{version}\n-----END CERTIFICATE-----\n\
         -----BEGIN PRIVATE KEY-----\n{CANARY}-{version}\n-----END PRIVATE KEY-----\n"
    )
}

/// The manifest's spec declares the secret field, so the config validator accepts the value a
/// run puts into `config`.
fn manifest() -> Value {
    json!({
        "type": "DeclarativeSource",
        "version": "0.1.0",
        "spec": {
            "type": "Spec",
            "connection_specification": {
                "type": "object",
                "additionalProperties": false,
                "properties": {"client_pem": {"type": "string", "secret": true}}
            }
        },
        "check": {"type": "CheckStream", "stream_names": ["items"]},
        "streams": [{
            "type": "DeclarativeStream",
            "name": "items",
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {
                    "type": "HttpRequester",
                    "url_base": "https://api.example.invalid/",
                    "path": "items",
                    "http_method": "GET",
                    "authenticator": {"type": "NoAuth"}
                },
                "record_selector": {
                    "type": "RecordSelector",
                    "extractor": {"type": "DpathExtractor", "field_path": ["results"]}
                }
            },
            "schema_loader": {
                "type": "InlineSchemaLoader",
                "schema": {"type": "object", "properties": {"name": {"type": "string"}}}
            }
        }]
    })
}

fn connection(with_certificate: bool) -> Value {
    let mut connection = json!({
        "id": "mtls-example",
        "streams": [{"name": "items", "sync_mode": "full_refresh"}],
        "secrets": {"client_pem": SECRET}
    });
    if with_certificate {
        connection["network"]["client_certificate"] = json!("client_pem");
    } else {
        connection
            .as_object_mut()
            .expect("a connection is an object")
            .remove("secrets");
    }
    connection
}

/// Compiles the connection against a manifest written under the test's own directory.
fn load(name: &str, connection: Value) -> ExecutionPlan {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("client-certificate")
        .join(name);
    std::fs::create_dir_all(&dir).expect("a test directory");
    let path = dir.join("manifest.json");
    std::fs::write(&path, manifest().to_string()).expect("a test manifest");
    native::nativize(&path);
    load_source_execution(&path, connection)
        .unwrap_or_else(|failure| panic!("the fixture must load: {:?}", failure.0))
        .plan
}

/// Everything a fake transport saw, in order.
#[derive(Default)]
struct Seen {
    /// `install` or `send <url>`, one entry per call.
    calls: Vec<String>,
    /// The bytes each `install_client_identity` call received.
    identities: Vec<Vec<u8>>,
    /// Every request header as `name: value`.
    headers: Vec<String>,
}

fn answer(seen: &mut Seen, request: &HttpRequest) -> HttpResponse {
    seen.calls.push(format!("send {}", request.url));
    seen.headers.extend(
        request
            .headers
            .iter()
            .map(|(name, value)| format!("{name}: {value}")),
    );
    HttpResponse {
        status: 200,
        headers: BTreeMap::new(),
        body: br#"{"results":[]}"#.to_vec(),
    }
}

/// Presents a client identity: overrides `install_client_identity` and records it.
#[derive(Default)]
struct Presenting {
    seen: Seen,
}

impl HttpPort for Presenting {
    fn send(
        &mut self,
        request: &HttpRequest,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Outcome<HttpResponse> {
        Ok(answer(&mut self.seen, request))
    }

    fn install_client_identity(&mut self, pem: &[u8]) -> Outcome<()> {
        self.seen.calls.push("install".into());
        self.seen.identities.push(pem.to_vec());
        Ok(())
    }
}

/// Keeps the default `install_client_identity`, which refuses.
#[derive(Default)]
struct Plain {
    seen: Seen,
}

impl HttpPort for Plain {
    fn send(
        &mut self,
        request: &HttpRequest,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Outcome<HttpResponse> {
        Ok(answer(&mut self.seen, request))
    }
}

/// Keeps every version it is given. `latest` resolves to the highest version.
#[derive(Default)]
struct Vault {
    versions: BTreeMap<u32, String>,
}

impl SecretBackend for Vault {
    fn access(&mut self, resource: &str, _timeout: Duration) -> Outcome<SecretValue> {
        let version = if resource.ends_with("/versions/latest") {
            *self
                .versions
                .keys()
                .next_back()
                .ok_or(ExecutionError::Secret)?
        } else {
            resource
                .rsplit('/')
                .next()
                .and_then(|version| version.parse().ok())
                .ok_or(ExecutionError::Secret)?
        };
        let value = self
            .versions
            .get(&version)
            .ok_or(ExecutionError::Secret)?
            .clone();
        Ok(SecretValue {
            version: format!("projects/p/secrets/client/versions/{version}"),
            value,
        })
    }
}

fn run<T: HttpPort>(
    plan: &ExecutionPlan,
    http: &mut T,
    vault: &mut Vault,
    pins: &BTreeMap<String, String>,
) -> Outcome<ExecutionOutcome> {
    let mut clock = SystemClock::default();
    plan.execute(
        http,
        vault,
        &mut clock,
        &mut DiscardSink,
        &Limits::default(),
        Mode::Extract,
        pins,
    )
}

/// The outcome of a run that must complete.
fn ran(result: Outcome<ExecutionOutcome>, what: &str) -> ExecutionOutcome {
    result.unwrap_or_else(|error| panic!("{what}: {error:?}"))
}

fn vault_with(version: u32) -> Vault {
    let mut vault = Vault::default();
    vault.versions.insert(version, bundle(version));
    vault
}

/// The canary appears in no request, header, state document or error text.
fn assert_no_canary(
    seen: &Seen,
    outcome: Option<&ExecutionOutcome>,
    error: Option<&ExecutionError>,
) {
    for text in seen.calls.iter().chain(&seen.headers) {
        assert!(!text.contains(CANARY), "{text}");
    }
    if let Some(outcome) = outcome {
        let state = serde_json::to_string(&outcome.next_cursor_states).expect("state");
        assert!(!state.contains(CANARY), "{state}");
        let report = format!("{:?}", outcome.report);
        assert!(!report.contains(CANARY), "{report}");
    }
    if let Some(error) = error {
        assert!(!format!("{error:?}").contains(CANARY));
    }
}

#[test]
fn the_connection_schema_declares_the_field_as_a_bounded_string() {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schemas/runnel-connection.schema.json");
    let text = std::fs::read_to_string(&path).expect("the connection schema");
    let schema: Value = serde_json::from_str(&text).expect("the connection schema is JSON");
    let field = &schema["properties"]["source"]["properties"]["network"]["properties"]["client_certificate"];
    assert_eq!(field["type"], "string");
    assert_eq!(field["minLength"], 1);
    assert_eq!(field["maxLength"], 128);

    let validator = common::compile_schema(&schema);
    let document = |value: Value| {
        let mut document = json!({
            "api_version": "runnel/v1",
            "kind": "connection",
            "id": "mtls-example",
            "source": {"manifest": "mtls-source"},
            "streams": [{"name": "items", "sync_mode": "full_refresh"}],
        });
        document["source"]["network"]["client_certificate"] = value;
        document
    };
    assert!(validator.is_valid(&document(json!("client_pem"))));
    for refused in [json!(7), json!(""), json!("a".repeat(129))] {
        assert!(!validator.is_valid(&document(refused.clone())), "{refused}");
    }
}

#[cfg(feature = "airbyte-import")]
#[test]
fn run_installs_the_identity_once_before_the_first_request() {
    common::register_objects();
    let plan = load("installs-once", connection(true));
    let mut vault = vault_with(1);
    let mut http = Presenting::default();

    let first = ran(
        run(&plan, &mut http, &mut vault, &BTreeMap::new()),
        "first run",
    );
    assert_eq!(http.seen.calls.first().map(String::as_str), Some("install"));
    assert_eq!(
        http.seen
            .calls
            .iter()
            .filter(|call| *call == "install")
            .count(),
        1
    );
    assert_eq!(http.seen.identities, vec![bundle(1).into_bytes()]);
    assert!(http.seen.calls.iter().any(|call| call.starts_with("send ")));
    assert_eq!(
        first.secret_pins.get("client_pem").map(String::as_str),
        Some("projects/p/secrets/client/versions/1")
    );
    assert_no_canary(&http.seen, Some(&first), None);

    // A rotation after the first run: the second run pins the version the first run used.
    vault.versions.insert(2, bundle(2));
    let pins = first.secret_pins.clone();
    let second = ran(run(&plan, &mut http, &mut vault, &pins), "second run");
    assert_eq!(http.seen.identities.len(), 2, "one install per run");
    assert_eq!(http.seen.identities[1], bundle(1).into_bytes());
    assert_eq!(second.secret_pins, pins);
    assert_no_canary(&http.seen, Some(&second), None);
}

#[cfg(feature = "airbyte-import")]
#[test]
fn run_without_identity_support_fails_before_any_request() {
    common::register_objects();
    let plan = load("refuses", connection(true));
    let mut vault = vault_with(1);
    let mut http = Plain::default();

    let error = run(&plan, &mut http, &mut vault, &BTreeMap::new())
        .err()
        .expect("a transport that cannot present the certificate fails the run");
    assert_eq!(error, ExecutionError::Unsupported);
    assert!(
        http.seen
            .calls
            .iter()
            .all(|call| !call.starts_with("send ")),
        "no request leaves without the identity: {:?}",
        http.seen.calls
    );
    assert_no_canary(&http.seen, None, Some(&error));
}

#[cfg(feature = "airbyte-import")]
#[test]
fn no_field_means_no_install() {
    common::register_objects();
    let plan = load("no-field", connection(false));
    let mut vault = Vault::default();

    let mut presenting = Presenting::default();
    ran(
        run(&plan, &mut presenting, &mut vault, &BTreeMap::new()),
        "a connection without the field runs",
    );
    assert!(
        presenting.seen.calls.iter().all(|call| call != "install"),
        "{:?}",
        presenting.seen.calls
    );
    assert!(presenting.seen.identities.is_empty());

    let mut plain = Plain::default();
    ran(
        run(&plan, &mut plain, &mut vault, &BTreeMap::new()),
        "a transport without identity support runs such a connection",
    );
    assert!(
        plain
            .seen
            .calls
            .iter()
            .any(|call| call.starts_with("send "))
    );
}
