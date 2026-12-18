//! The authentication matrix against a mock server: each
//! mechanism of a native manifest with the right and a wrong credential, renewal on expiry,
//! a token revoked by the server, a secret in the URL path and a redirect.
//!
//! The matrix has 33 cases, most of them over HTTPS. This battery runs the 26 that need no TLS
//! over loopback HTTP, with the host listed in `insecure_http_hosts`. The 7 that need a TLS
//! server are not here: `02` (anonymous over HTTPS), `03` (unknown CA) and `50` to `53` (mTLS).
//!
//! Each case writes a native manifest, source, `local` destination and pipeline, runs
//! `runnel --json --log-level debug run`, and checks the exit code, the error code, the
//! records, what the fake API counted, and that no credential is in any output or file.

use super::scenario::{Outcome, isolated_command, scenario_dir};
use super::secrets::Evidence;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

const BEARER: &str = "TOKEN_SINTETICO_F3";
const API_KEY: &str = "CHAVE_SINTETICA_F3";
const PASSWORD: &str = "SENHA_SINTETICA_F3";
const CLIENT_SECRET: &str = "SEGREDO_CLIENTE_F3";
const REFRESH_TOKEN: &str = "REFRESH_SINTETICO_F3";
const HMAC_SECRET: &str = "SEGREDO_HMAC_F3";
/// What the signer of `/hmac` signs: the method, the request target, the time and the body digest.
const HMAC_TEXT: &str = "{{ request.method }}\n{{ request.path_and_query }}\n{{ timestamp }}\n{{ request.body_sha256 }}";
const PATH_KEY: &str = "CHAVE_NO_CAMINHO_F3";
const WRONG: &str = "ERRADA_F3_9f3a7c";

// ---------------------------------------------------------------------------------------------
// The fake API
// ---------------------------------------------------------------------------------------------

struct ApiState {
    /// How long an issued token is valid.
    ttl: Duration,
    /// The delay of each data page.
    delay: Duration,
    revoke_after_page: bool,
    tokens: HashMap<String, Instant>,
    issued: usize,
    stats: BTreeMap<String, usize>,
}

/// The fake API of the matrix: 25 rows behind each mechanism, at `GET <mechanism>/items`.
///
///   `/none`      anonymous
///   `/bearer`    `Authorization: Bearer TOKEN_SINTETICO_F3`
///   `/apikey-h`  `X-Api-Key: CHAVE_SINTETICA_F3`      `/apikey-q`  `?api_key=CHAVE_SINTETICA_F3`
///   `/basic`     Basic `usuario_f3:SENHA_SINTETICA_F3`
///   `/cc`, `/rt` a bearer issued by `POST /oauth/token`, valid for the configured time;
///                `POST /oauth/basic-token` issues it too, but accepts the client only by Basic
///   `/sess`      `X-Session-Token` issued by `POST /session/login`
///   `/hmac`      `X-Signature`, the HMAC-SHA256 of the method, the target, `X-Timestamp` and the body digest
///   `/path/<CHAVE_NO_CAMINHO_F3>/items`  the credential is a path segment
///   `/redir/items`  302 to `/bearer/items`
/// A refused request echoes its target in the error body.
struct AuthApi {
    port: u16,
    state: Arc<Mutex<ApiState>>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

fn respond(request: tiny_http::Request, status: u16, body: &Value) {
    let response = tiny_http::Response::from_data(body.to_string().into_bytes())
        .with_status_code(status)
        .with_header(
            tiny_http::Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..])
                .expect("header"),
        );
    let _ = request.respond(response);
}

/// The signature the manifest's text gives for a request with no body, computed from RFC 2104
/// over the SHA-256 the test crate already has.
fn hmac_signature(secret: &str, method: &str, target: &str, timestamp: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut block = [0u8; 64];
    block[..secret.len()].copy_from_slice(secret.as_bytes());
    let text = format!(
        "{method}\n{target}\n{timestamp}\n{}",
        hex::encode(Sha256::new().finalize())
    );
    let mut inner = Sha256::new();
    inner.update(block.map(|byte| byte ^ 0x36));
    inner.update(text.as_bytes());
    let mut outer = Sha256::new();
    outer.update(block.map(|byte| byte ^ 0x5c));
    outer.update(inner.finalize());
    hex::encode(outer.finalize())
}

fn form_or_json(content_type: &str, body: &[u8]) -> HashMap<String, String> {
    if content_type.contains("json") {
        return serde_json::from_slice::<Value>(body)
            .ok()
            .and_then(|value| value.as_object().cloned())
            .map(|object| {
                object
                    .into_iter()
                    .filter_map(|(key, value)| Some((key, value.as_str()?.to_owned())))
                    .collect()
            })
            .unwrap_or_default();
    }
    String::from_utf8_lossy(body)
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect()
}

impl ApiState {
    fn bump(&mut self, name: &str) {
        *self.stats.entry(name.to_owned()).or_default() += 1;
    }

    fn issue(&mut self, prefix: &str) -> String {
        self.issued += 1;
        let token = format!("{prefix}-{}", self.issued);
        self.tokens.insert(token.clone(), Instant::now() + self.ttl);
        token
    }

    fn valid(&self, token: &str) -> bool {
        self.tokens
            .get(token)
            .is_some_and(|expiry| *expiry > Instant::now())
    }
}

fn serve(state: &Mutex<ApiState>, mut request: tiny_http::Request) {
    let header = |request: &tiny_http::Request, name: &'static str| {
        request
            .headers()
            .iter()
            .find(|header| header.field.equiv(name))
            .map(|header| header.value.as_str().to_owned())
            .unwrap_or_default()
    };
    let target = request.url().to_owned();
    let (path, query_text) = target.split_once('?').unwrap_or((&target, ""));
    let query: HashMap<&str, &str> = query_text
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .collect();
    let authorization = header(&request, "Authorization");
    if request.method() == &tiny_http::Method::Post {
        let mut body = Vec::new();
        let _ = request.as_reader().read_to_end(&mut body);
        let fields = form_or_json(&header(&request, "Content-Type"), &body);
        let field = |name: &str| fields.get(name).map(String::as_str);
        let mut state = state.lock().unwrap();
        return match path {
            "/oauth/token" | "/oauth/basic-token" => {
                let basic_only = path == "/oauth/basic-token";
                let basic = authorization
                    .strip_prefix("Basic ")
                    .and_then(|encoded| STANDARD.decode(encoded).ok())
                    .and_then(|bytes| String::from_utf8(bytes).ok());
                if basic_only && (field("client_id").is_some() || field("client_secret").is_some())
                {
                    state.bump("client_in_form");
                    return respond(request, 400, &json!({"error": "invalid_request"}));
                }
                let (client, secret) = match basic.as_deref().and_then(|pair| pair.split_once(':'))
                {
                    Some((client, secret)) => (Some(client), Some(secret)),
                    None if basic_only => (None, None),
                    None => (field("client_id"), field("client_secret")),
                };
                if client != Some("cliente_f3") || secret != Some(CLIENT_SECRET) {
                    state.bump("token_denied");
                    return respond(request, 401, &json!({"error": "invalid_client"}));
                }
                match field("grant_type") {
                    Some("refresh_token") if field("refresh_token") != Some(REFRESH_TOKEN) => {
                        state.bump("token_denied");
                        return respond(request, 400, &json!({"error": "invalid_grant"}));
                    }
                    Some("refresh_token" | "client_credentials") => {}
                    _ => {
                        return respond(request, 400, &json!({"error": "unsupported_grant_type"}));
                    }
                }
                let token = state.issue("at");
                state.bump("token_issued");
                let expires_in = state.ttl.as_secs();
                respond(
                    request,
                    200,
                    &json!({"access_token": token, "token_type": "bearer", "expires_in": expires_in}),
                )
            }
            "/session/login" => {
                if field("username") != Some("usuario_f3") || field("password") != Some(PASSWORD) {
                    state.bump("login_denied");
                    return respond(request, 401, &json!({"error": "bad login"}));
                }
                let token = state.issue("st");
                state.bump("login_ok");
                respond(request, 200, &json!({"token": token}))
            }
            _ => respond(request, 404, &json!({"error": "not found"})),
        };
    }
    let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
    let kind = parts[0];
    let allowed = {
        let state = state.lock().unwrap();
        match kind {
            "none" => Some(true),
            "bearer" => Some(authorization == format!("Bearer {BEARER}")),
            "apikey-h" => Some(header(&request, "X-Api-Key") == API_KEY),
            "apikey-q" => Some(query.get("api_key") == Some(&API_KEY)),
            "basic" => Some(
                authorization
                    == format!(
                        "Basic {}",
                        STANDARD.encode(format!("usuario_f3:{PASSWORD}"))
                    ),
            ),
            "cc" | "rt" => Some(
                authorization
                    .strip_prefix("Bearer ")
                    .is_some_and(|token| state.valid(token)),
            ),
            "sess" => Some(state.valid(&header(&request, "X-Session-Token"))),
            "hmac" => Some(
                header(&request, "X-Signature")
                    == hmac_signature(
                        HMAC_SECRET,
                        request.method().as_str(),
                        &target,
                        &header(&request, "X-Timestamp"),
                    ),
            ),
            "path" if parts.len() == 3 => Some(parts[1] == PATH_KEY),
            "redir" => {
                drop(state);
                let response = tiny_http::Response::from_data(Vec::new())
                    .with_status_code(302)
                    .with_header(
                        tiny_http::Header::from_bytes(&b"Location"[..], &b"/bearer/items"[..])
                            .expect("header"),
                    );
                let _ = request.respond(response);
                return;
            }
            _ => None,
        }
    };
    let Some(allowed) = allowed.filter(|_| parts.last() == Some(&"items")) else {
        return respond(request, 404, &json!({"error": "not found"}));
    };
    if !allowed {
        state.lock().unwrap().bump(&format!("{kind}_401"));
        return respond(
            request,
            401,
            &json!({"error": "unauthorized", "echo": target}),
        );
    }
    let delay = state.lock().unwrap().delay;
    if !delay.is_zero() {
        std::thread::sleep(delay);
    }
    let number = |name: &str, default: usize| {
        query
            .get(name)
            .and_then(|value| value.parse().ok())
            .unwrap_or(default)
    };
    let (offset, limit) = (number("offset", 0), number("limit", 5));
    let rows: Vec<Value> = (1..=25usize)
        .skip(offset)
        .take(limit)
        .map(|id| {
            json!({
                "id": id,
                "name": format!("item-{id:03}"),
                "updated_at": format!("2026-01-{:02}", id % 28 + 1),
            })
        })
        .collect();
    {
        let mut state = state.lock().unwrap();
        state.bump(&format!("{kind}_200"));
        if std::mem::take(&mut state.revoke_after_page) {
            state.tokens.clear();
        }
    }
    respond(request, 200, &json!({"results": rows, "count": 25}));
}

impl AuthApi {
    fn start(ttl: Duration, delay: Duration, revoke_after_page: bool) -> Self {
        let server = tiny_http::Server::http("127.0.0.1:0").expect("bind a loopback port");
        let port = server.server_addr().to_ip().expect("an IP address").port();
        let state = Arc::new(Mutex::new(ApiState {
            ttl,
            delay,
            revoke_after_page,
            tokens: HashMap::new(),
            issued: 0,
            stats: BTreeMap::new(),
        }));
        let stop = Arc::new(AtomicBool::new(false));
        let thread = {
            let (state, stop) = (state.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    if let Ok(Some(request)) = server.recv_timeout(Duration::from_millis(25)) {
                        let state = state.clone();
                        std::thread::spawn(move || serve(&state, request));
                    }
                }
            })
        };
        Self {
            port,
            state,
            stop,
            thread: Some(thread),
        }
    }

    fn stats(&self) -> BTreeMap<String, usize> {
        self.state.lock().unwrap().stats.clone()
    }

    fn stat(&self, name: &str) -> usize {
        self.stats().get(name).copied().unwrap_or(0)
    }
}

impl Drop for AuthApi {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

// ---------------------------------------------------------------------------------------------
// One case
// ---------------------------------------------------------------------------------------------

/// The authentication of a case and the resource that asks for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mechanism {
    None,
    Bearer,
    ApiKeyHeader,
    ApiKeyQuery,
    Basic,
    ClientCredentials,
    /// Client credentials at a token endpoint that takes the client only by HTTP Basic.
    ClientCredentialsBasic,
    RefreshToken,
    Session,
    Hmac,
    /// No authenticator; the secret is a segment of the stream path.
    PathSecret,
    /// A bearer token on a resource that answers 302.
    Redirect,
}

impl Mechanism {
    /// The first path segment of the resource, which is also the prefix of its counters.
    fn kind(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Bearer => "bearer",
            Self::ApiKeyHeader => "apikey-h",
            Self::ApiKeyQuery => "apikey-q",
            Self::Basic => "basic",
            Self::ClientCredentials | Self::ClientCredentialsBasic => "cc",
            Self::RefreshToken => "rt",
            Self::Session => "sess",
            Self::Hmac => "hmac",
            Self::PathSecret => "path",
            Self::Redirect => "redir",
        }
    }

    /// The `auth` block of the manifest, the stream path, the secrets (config name and right
    /// value; the first is the one a wrong-credential case replaces) and the plain config.
    #[allow(clippy::type_complexity)]
    fn documents(
        self,
        base: &str,
        ttl: Duration,
    ) -> (
        Value,
        String,
        Vec<(&'static str, &'static str)>,
        Vec<(&'static str, &'static str)>,
    ) {
        let oauth = |kind: &str| {
            json!({
                "type": kind,
                "token_url": format!("{base}oauth/token"),
                "client_id": "{{ config.client_id }}",
                "client_secret": "{{ config.client_secret }}",
            })
        };
        let items = format!("{}/items", self.kind());
        match self {
            Self::None => (json!({"type": "none"}), items, vec![], vec![]),
            Self::Bearer => (
                json!({"type": "bearer", "token": "{{ config.api_token }}"}),
                items,
                vec![("api_token", BEARER)],
                vec![],
            ),
            Self::Redirect => (
                json!({"type": "bearer", "token": "{{ config.api_token }}"}),
                items,
                vec![("api_token", BEARER)],
                vec![],
            ),
            Self::ApiKeyHeader => (
                json!({"type": "api_key", "header": "X-Api-Key", "token": "{{ config.api_key }}"}),
                items,
                vec![("api_key", API_KEY)],
                vec![],
            ),
            Self::ApiKeyQuery => (
                json!({"type": "api_key", "param": "api_key", "token": "{{ config.api_key }}"}),
                items,
                vec![("api_key", API_KEY)],
                vec![],
            ),
            Self::Basic => (
                json!({"type": "basic", "username": "usuario_f3", "password": "{{ config.password }}"}),
                items,
                vec![("password", PASSWORD)],
                vec![],
            ),
            Self::ClientCredentials => (
                oauth("oauth2_client_credentials"),
                items,
                vec![("client_secret", CLIENT_SECRET)],
                vec![("client_id", "cliente_f3")],
            ),
            Self::ClientCredentialsBasic => {
                let mut auth = oauth("oauth2_client_credentials");
                auth["token_url"] = json!(format!("{base}oauth/basic-token"));
                auth["client_auth"] = json!("basic");
                (
                    auth,
                    items,
                    vec![("client_secret", CLIENT_SECRET)],
                    vec![("client_id", "cliente_f3")],
                )
            }
            Self::RefreshToken => {
                let mut auth = oauth("oauth2_refresh_token");
                auth["refresh_token"] = json!("{{ config.refresh_token }}");
                (
                    auth,
                    items,
                    vec![
                        ("refresh_token", REFRESH_TOKEN),
                        ("client_secret", CLIENT_SECRET),
                    ],
                    vec![("client_id", "cliente_f3")],
                )
            }
            Self::Session => (
                json!({
                    "type": "session_token",
                    "login": {
                        "base_url": format!("{}/", base.trim_end_matches('/')),
                        "path": "session/login",
                        "method": "POST",
                        "body": {
                            "username": "usuario_f3",
                            "password": "{{ config['password'] }}",
                        },
                    },
                    "session_token_path": ["token"],
                    "expiration_duration": format!("PT{}S", ttl.as_secs()),
                    "inject": {"header": "X-Session-Token"},
                }),
                items,
                vec![("password", PASSWORD)],
                vec![],
            ),
            Self::Hmac => (
                json!({
                    "type": "hmac",
                    "secret": "{{ config.secret }}",
                    "signature_header": "X-Signature",
                    "timestamp_header": "X-Timestamp",
                    "string_to_sign": HMAC_TEXT,
                }),
                items,
                vec![("secret", HMAC_SECRET)],
                vec![],
            ),
            Self::PathSecret => (
                json!({"type": "none"}),
                "path/{{ config.path_key }}/items".to_owned(),
                vec![("path_key", PATH_KEY)],
                vec![],
            ),
        }
    }
}

/// What a finished case left: the outcome, the counters of the API and the place to search.
struct Finished {
    outcome: Outcome,
    api: AuthApi,
}

/// Run one case: `mechanism` with its right credential or `wrong` in its place, against an API
/// whose tokens live `ttl` and whose pages take `delay`; `revoke_after_page` invalidates the token
/// when the first data page succeeds. Asserts that no credential is in any output
/// or file of the case.
fn run_case(
    name: &str,
    mechanism: Mechanism,
    wrong: Option<&str>,
    ttl: Duration,
    delay: Duration,
    revoke_after_page: bool,
) -> Finished {
    let api = AuthApi::start(ttl, delay, revoke_after_page);
    let host = format!("127.0.0.1:{}", api.port);
    let base = format!("http://{host}/");
    let (auth, path, secrets, config) = mechanism.documents(&base, ttl);
    let mut secrets: Vec<(&str, String)> = secrets
        .into_iter()
        .map(|(key, value)| (key, value.to_owned()))
        .collect();
    if let (Some(wrong), Some(first)) = (wrong, secrets.first_mut()) {
        first.1 = wrong.to_owned();
    }
    let dir = scenario_dir(name);
    let schema = json!({"type": "object", "properties": {
        "id": {"type": "integer"}, "name": {"type": "string"}, "updated_at": {"type": "string"},
    }});
    let mut properties = serde_json::Map::new();
    let mut references = serde_json::Map::new();
    let mut envs = Vec::new();
    for (key, value) in &secrets {
        properties.insert((*key).to_owned(), json!({"type": "string", "secret": true}));
        let variable = format!("F3_{}", key.to_uppercase());
        references.insert((*key).to_owned(), json!(format!("env:{variable}")));
        envs.push((variable, value.clone()));
    }
    for (key, _) in &config {
        properties.insert((*key).to_owned(), json!({"type": "string"}));
    }
    // JSON is YAML: the two documents of the bundle are written as JSON.
    let manifest_id = format!("f3-{name}");
    std::fs::create_dir_all(dir.join("../manifests").join(&manifest_id)).unwrap();
    let manifest_file = format!("../manifests/{manifest_id}/manifest.yaml");
    let documents = [
        (
            manifest_file.as_str(),
            json!({
                "api_version": "runnel/v1", "kind": "manifest", "id": format!("f3-{name}"),
                "version": "0.1.0",
                "config_schema": {
                    "type": "object", "additionalProperties": false, "properties": properties,
                },
                "base_url": base,
                "auth": auth,
                "streams": [{
                    "name": "items", "path": path, "method": "GET",
                    "records_path": ["results"], "primary_key": ["id"],
                    "pagination": {"type": "offset", "page_size": 5,
                                   "offset_param": "offset", "limit_param": "limit"},
                    "schema": schema,
                }],
            }),
        ),
        (
            "pipeline.yaml",
            json!({
                "api_version": "runnel/v1", "kind": "pipeline",
                "id": format!("f3-{name}"),
                "source": {
                    "manifest": manifest_id,
                    "config": config.iter().copied().collect::<BTreeMap<_, _>>(),
                    "secrets": references,
                    "network": {"insecure_http_hosts": [host]},
                },
                "destination": {
                    "manifest": "local",
                    "config": {"path": "data", "format": "parquet"},
                },
                "streams": [{"name": "items", "sync_mode": "full_refresh"}],
                "output": {"write_mode": "overwrite", "schema": schema},
            }),
        ),
    ];
    for (file, document) in &documents {
        std::fs::write(
            dir.join(file),
            serde_json::to_string_pretty(document).unwrap(),
        )
        .unwrap();
    }
    let mut command = isolated_command(&dir);
    for (variable, value) in &envs {
        command.env(variable, value);
    }
    let output = command
        .args([
            "--json",
            "--log-level",
            "debug",
            "run",
            "--pipeline",
            "pipeline.yaml",
        ])
        .stdin(std::process::Stdio::null())
        .output()
        .expect("run runnel");
    let outcome = Outcome {
        exit: output.status.code(),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    };
    let mut evidence = Evidence::default();
    evidence.add_outcome(name, &outcome);
    evidence.add_files(&dir);
    let values: Vec<&str> = secrets.iter().map(|(_, value)| value.as_str()).collect();
    if !values.is_empty() {
        evidence.assert_holds_none_of(&values, name);
    }
    let _ = std::fs::remove_dir_all(&dir);
    Finished { outcome, api }
}

const NO_DELAY: Duration = Duration::ZERO;
const LONG_LIVED: Duration = Duration::from_secs(3600);

/// The mechanisms that run with a right and a wrong credential, each with the counter the API
/// bumps when it refuses the wrong one.
const WITH_CREDENTIAL: [(&str, Mechanism, &str); 8] = [
    ("10-bearer", Mechanism::Bearer, "bearer_401"),
    ("11-apikey-header", Mechanism::ApiKeyHeader, "apikey-h_401"),
    ("12-apikey-query", Mechanism::ApiKeyQuery, "apikey-q_401"),
    ("13-basic", Mechanism::Basic, "basic_401"),
    ("20-oauth-cc", Mechanism::ClientCredentials, "token_denied"),
    ("21-oauth-refresh", Mechanism::RefreshToken, "token_denied"),
    ("22-session", Mechanism::Session, "login_denied"),
    ("23-hmac", Mechanism::Hmac, "hmac_401"),
];

/// A succeeded run that read the 25 rows in six requests (five pages of 5 and an empty one).
#[track_caller]
fn assert_read_everything(finished: &Finished, kind: &str, context: &str) {
    finished.outcome.assert_succeeded(context);
    assert_eq!(finished.outcome.records(), 25, "{context}");
    assert_eq!(
        finished.api.stat(&format!("{kind}_200")),
        6,
        "{context}: {:?}",
        finished.api.stats()
    );
}

/// Cases `01` and `10` to `23` with the right credential: anonymous, bearer, API key in a
/// header and in the query, Basic, OAuth client credentials and refresh token, a session
/// token and an HMAC signature. Each reads the 25 rows; the token mechanisms authenticate once.
#[test]
fn every_mechanism_reads_everything_with_the_right_credential() {
    let anonymous = run_case(
        "01-anonymous",
        Mechanism::None,
        None,
        LONG_LIVED,
        NO_DELAY,
        false,
    );
    assert_read_everything(&anonymous, "none", "01-anonymous");
    for (name, mechanism, _) in WITH_CREDENTIAL {
        let finished = run_case(name, mechanism, None, LONG_LIVED, NO_DELAY, false);
        assert_read_everything(&finished, mechanism.kind(), name);
        let logins = finished.api.stat("token_issued") + finished.api.stat("login_ok");
        let dynamic = matches!(
            mechanism,
            Mechanism::ClientCredentials | Mechanism::RefreshToken | Mechanism::Session
        );
        assert_eq!(
            logins,
            usize::from(dynamic),
            "{name}: {:?}",
            finished.api.stats()
        );
    }
}

/// Cases `10` to `23` with a wrong credential: the run fails with exit 3 and
/// `execution_failed` after one refusal, with no record, and the wrong credential (which the
/// API echoes in its error body when it is in the URL) is in no output.
#[test]
fn every_mechanism_fails_closed_with_a_wrong_credential() {
    for (name, mechanism, refusal) in WITH_CREDENTIAL {
        let finished = run_case(name, mechanism, Some(WRONG), LONG_LIVED, NO_DELAY, false);
        finished
            .outcome
            .assert_failed_with("execution_failed", name);
        assert_eq!(finished.outcome.records(), 0, "{name}");
        assert_eq!(
            finished.api.stat(refusal),
            1,
            "{name}: {:?}",
            finished.api.stats()
        );
        assert_eq!(
            finished.api.stat(&format!("{}_200", mechanism.kind())),
            0,
            "{name}"
        );
    }
}

/// Case `24`: `client_auth: basic` against a token endpoint that takes the client only by HTTP
/// Basic, with a client ID that is plain config. The right secret reads the 25 rows after one
/// token request and sends no client in the form; a wrong secret is refused once, with no record.
#[test]
fn oauth_client_auth_basic_reaches_a_basic_only_token_endpoint() {
    let name = "24-oauth-cc-basic";
    let finished = run_case(
        name,
        Mechanism::ClientCredentialsBasic,
        None,
        LONG_LIVED,
        NO_DELAY,
        false,
    );
    assert_read_everything(&finished, "cc", name);
    assert_eq!(
        finished.api.stat("token_issued"),
        1,
        "{:?}",
        finished.api.stats()
    );
    assert_eq!(
        finished.api.stat("client_in_form"),
        0,
        "{:?}",
        finished.api.stats()
    );
    let name = "24-oauth-cc-basic-wrong";
    let finished = run_case(
        name,
        Mechanism::ClientCredentialsBasic,
        Some(WRONG),
        LONG_LIVED,
        NO_DELAY,
        false,
    );
    finished
        .outcome
        .assert_failed_with("execution_failed", name);
    assert_eq!(finished.outcome.records(), 0, "{name}");
    assert_eq!(
        finished.api.stat("token_denied"),
        1,
        "{:?}",
        finished.api.stats()
    );
    assert_eq!(finished.api.stat("cc_200"), 0, "{name}");
}

/// Cases `30` to `32`: a token valid for 2 s against pages that take 0.8 s. The run renews the
/// token on expiry and reads the 25 rows.
#[test]
fn an_expiring_token_is_renewed_during_the_run() {
    for (name, mechanism, issued) in [
        (
            "30-oauth-cc-renewal",
            Mechanism::ClientCredentials,
            "token_issued",
        ),
        (
            "31-oauth-refresh-renewal",
            Mechanism::RefreshToken,
            "token_issued",
        ),
        ("32-session-renewal", Mechanism::Session, "login_ok"),
    ] {
        let finished = run_case(
            name,
            mechanism,
            None,
            Duration::from_secs(2),
            Duration::from_millis(800),
            false,
        );
        assert_read_everything(&finished, mechanism.kind(), name);
        assert!(
            finished.api.stat(issued) >= 2,
            "{name}: {:?}",
            finished.api.stats()
        );
    }
}

/// cases `40` to `42`. The server revokes a token that the
/// client still holds as valid, in the middle of the run. The run authenticates once more and
/// ends with 0 and 25 records.
#[test]
fn open_a_token_revoked_by_the_server_is_renewed_once() {
    for (name, mechanism, issued) in [
        (
            "40-oauth-cc-revoked",
            Mechanism::ClientCredentials,
            "token_issued",
        ),
        (
            "41-oauth-refresh-revoked",
            Mechanism::RefreshToken,
            "token_issued",
        ),
        ("42-session-revoked", Mechanism::Session, "login_ok"),
    ] {
        let finished = run_case(name, mechanism, None, LONG_LIVED, NO_DELAY, true);
        assert_read_everything(&finished, mechanism.kind(), name);
        assert_eq!(
            finished.api.stat(&format!("{}_401", mechanism.kind())),
            1,
            "{name}"
        );
        assert_eq!(
            finished.api.stat(issued),
            2,
            "{name}: {:?}",
            finished.api.stats()
        );
    }
}

/// Cases `60` and `61`: a secret in a segment of the URL path. The right one reads the 25
/// rows; a wrong one fails after one refusal, and neither is in any output, although the API
/// echoes the refused URL in its error body.
#[test]
fn a_secret_in_the_url_path_is_in_no_output() {
    let right = run_case(
        "60-path-secret",
        Mechanism::PathSecret,
        None,
        LONG_LIVED,
        NO_DELAY,
        false,
    );
    assert_read_everything(&right, "path", "60-path-secret");
    let wrong = format!("{WRONG}_caminho");
    let refused = run_case(
        "61-path-secret-wrong",
        Mechanism::PathSecret,
        Some(&wrong),
        LONG_LIVED,
        NO_DELAY,
        false,
    );
    refused
        .outcome
        .assert_failed_with("execution_failed", "61-path-secret-wrong");
    assert_eq!(refused.api.stat("path_401"), 1, "{:?}", refused.api.stats());
}

/// Case `62`: a resource that answers 302 to a resource the bearer token opens. The redirect
/// is never followed: the run fails and the token reaches no second request.
#[test]
fn a_redirect_is_never_followed() {
    let finished = run_case(
        "62-redirect",
        Mechanism::Redirect,
        None,
        LONG_LIVED,
        NO_DELAY,
        false,
    );
    finished
        .outcome
        .assert_failed_with("execution_failed", "62-redirect");
    assert_eq!(finished.outcome.records(), 0);
    assert!(
        finished.api.stats().is_empty(),
        "{:?}",
        finished.api.stats()
    );
}
