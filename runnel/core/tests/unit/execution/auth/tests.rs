//! OAuthAuthenticator compile and runtime tests. Every credential
//! and token is a `CANARY` value that must never reach an error or report.
use super::oauth::{FORM_CONTENT_TYPE, expires_at};
use super::token::{DEFAULT_LIFETIME_SECS, refresh_at};
use super::*;
use crate::execution::compile::compile;
use crate::execution::{
    ExecutionOutcome, ExecutionPlan, HttpMethod, HttpResponse, Limits, Mode, SecretPort,
    SecretValue,
};
use chrono::{DateTime, Utc};
use serde_json::{Map, json};
use std::collections::BTreeMap;
use std::{cell::Cell, collections::VecDeque, rc::Rc, time::Duration};

/// 2026-09-21T14:13:20Z.
const BASE: i64 = 1_790_000_000;

/// A clock the test drives: `now` and `elapsed` advance only when the fake
/// HTTP port or a retry sleep moves them.
#[derive(Clone, Default)]
struct TestClock {
    now: Rc<Cell<i64>>,
    elapsed: Rc<Cell<u64>>,
}
impl Clock for TestClock {
    fn now(&self) -> DateTime<Utc> {
        DateTime::from_timestamp(BASE + self.now.get(), 0).unwrap()
    }
    fn elapsed(&self) -> Duration {
        Duration::from_secs(self.elapsed.get())
    }
    fn sleep(&mut self, d: Duration) {
        self.now.set(self.now.get() + d.as_secs() as i64);
    }
}

struct Sent {
    url: String,
    method: HttpMethod,
    headers: BTreeMap<String, String>,
    body: Option<Vec<u8>>,
    max_bytes: usize,
    timeout: Duration,
}

/// Scripted replies; each send advances the clock by `step` seconds and
/// the run's elapsed time by `elapsed_step` seconds.
struct Http {
    /// The headers of the replies, in order; a reply past the end has none.
    reply_headers: VecDeque<BTreeMap<String, String>>,
    replies: VecDeque<(u16, Vec<u8>)>,
    sent: Vec<Sent>,
    clock: TestClock,
    step: i64,
    elapsed_step: u64,
}
impl Http {
    fn new(clock: &TestClock, replies: Vec<(u16, Value)>) -> Self {
        Self::raw(
            clock,
            replies
                .into_iter()
                .map(|(status, v)| (status, serde_json::to_vec(&v).unwrap()))
                .collect(),
        )
    }
    fn raw(clock: &TestClock, replies: Vec<(u16, Vec<u8>)>) -> Self {
        Self {
            reply_headers: VecDeque::new(),
            replies: replies.into(),
            sent: Vec::new(),
            clock: clock.clone(),
            step: 0,
            elapsed_step: 0,
        }
    }
    fn authorization(&self) -> Vec<Option<&str>> {
        self.sent
            .iter()
            .map(|s| s.headers.get("authorization").map(String::as_str))
            .collect()
    }
    fn form(&self, index: usize) -> Vec<(String, String)> {
        url::form_urlencoded::parse(self.sent[index].body.as_deref().unwrap())
            .into_owned()
            .collect()
    }
}
impl HttpPort for Http {
    fn send(
        &mut self,
        r: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse> {
        self.sent.push(Sent {
            url: r.url.clone(),
            method: r.method,
            headers: r.headers.clone(),
            body: r.body.clone(),
            max_bytes,
            timeout,
        });
        self.clock.now.set(self.clock.now.get() + self.step);
        self.clock
            .elapsed
            .set(self.clock.elapsed.get() + self.elapsed_step);
        let (status, body) = self.replies.pop_front().ok_or(ExecutionError::Http)?;
        Ok(HttpResponse {
            status,
            headers: self.reply_headers.pop_front().unwrap_or_default(),
            body,
        })
    }
}

/// Each secret resolves to `CANARY-<secret name>` at version 1.
#[derive(Default)]
struct Secrets(Vec<String>);
impl SecretPort for Secrets {
    fn access(&mut self, resource: &str, _: Duration) -> Result<SecretValue> {
        self.0.push(resource.into());
        let name = resource.split('/').nth(3).unwrap();
        Ok(SecretValue {
            version: resource.into(),
            value: format!("CANARY-{name}"),
        })
    }
}

#[derive(Default)]
struct Sink(Vec<Vec<Value>>);
impl RecordSink for Sink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
        self.0.push(records.to_vec());
        Ok(())
    }
}

fn stream(name: &str, auth: &Value) -> Value {
    json!({"type":"DeclarativeStream","name":name,"retriever":{"type":"SimpleRetriever",
        "requester":{"type":"HttpRequester","url_base":"https://api.example.invalid/","path":name,"authenticator":auth},
        "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}}})
}

/// One `items` stream with `auth`, and a pipeline whose `secrets` are
/// Secret Manager references.
fn documents(auth: Value, secrets: &[&str]) -> (Value, Value) {
    let references: Map<String, Value> = secrets
        .iter()
        .map(|s| {
            (
                (*s).to_owned(),
                format!("projects/test/secrets/{s}/versions/1").into(),
            )
        })
        .collect();
    (
        json!({"type":"DeclarativeSource","version":"0.1.0","check":{"type":"CheckStream","stream_names":["items"]},"streams":[stream("items", &auth)]}),
        json!({"id":"test","streams":[{"name":"items","sync_mode":"full_refresh"}],
            "config":{"tenant":"acme"},"secrets":references}),
    )
}

fn refresh_grant() -> Value {
    json!({
        "type":"OAuthAuthenticator",
        "client_id":"{{ config['client_id'] }}",
        "client_secret":"{{ config['client_secret'] }}",
        "refresh_token":"{{ config['refresh_token'] }}",
        "token_refresh_endpoint":"https://auth.example.invalid/token"
    })
}
const GRANT_SECRETS: &[&str] = &["client_id", "client_secret", "refresh_token"];

#[test]
fn a_token_url_read_from_config_may_carry_a_query_but_a_written_one_may_not() {
    let grant = |endpoint: &str| {
        json!({"type":"OAuthAuthenticator","grant_type":"client_credentials",
            "client_id":"{{ config['client_id'] }}","client_secret":"{{ config['client_secret'] }}",
            "token_refresh_endpoint":endpoint})
    };
    let secrets: &[&str] = &["client_id", "client_secret"];
    let build = |endpoint: &str, token_url: Option<&str>| {
        let (source, mut pipeline) = documents(grant(endpoint), secrets);
        if let Some(url) = token_url {
            pipeline["config"]["token_url"] = json!(url);
        }
        compile(&source, &pipeline)
    };
    let read = "{{ config.get('token_url', 'https://auth.example.invalid/token?grant_type=client_credentials&scope=org') }}";
    // The default, or the operator's own URL, may name a scope in its query.
    assert!(build(read, None).is_ok());
    assert!(build(read, Some("https://other.invalid/t?scope=x")).is_ok());
    // A credential-like parameter, userinfo, another scheme, or a query written in the
    // manifest itself is still refused.
    for url in [
        "https://other.invalid/t?client_secret=x",
        "https://other.invalid/t?access_token=x",
        "https://user:pw@other.invalid/t",
        "ftp://other.invalid/t?scope=x",
        "https://other.invalid/t#frag",
    ] {
        assert!(build(read, Some(url)).is_err(), "{url}");
    }
    assert!(build("https://auth.example.invalid/token?scope=org", None).is_err());
    assert!(
        build(
            "{{ config['token_url'] }}/x?scope=o",
            Some("https://a.invalid")
        )
        .is_err()
    );
}

#[test]
fn a_token_endpoint_may_choose_between_https_hosts_with_an_if_else() {
    // lever-hiring: a sandbox host or the live one, picked by an `environment` option.
    let endpoint = "{{ 'https://sandbox.example.invalid/oauth/token' if config['environment'] == 'Sandbox' else 'https://auth.example.invalid/oauth/token' }}";
    let build = |endpoint: &str, environment: &str| {
        let (source, mut pipeline) = documents(
            json!({"type":"OAuthAuthenticator","grant_type":"client_credentials",
                "client_id":"{{ config['client_id'] }}","client_secret":"{{ config['client_secret'] }}",
                "token_refresh_endpoint":endpoint}),
            &["client_id", "client_secret"],
        );
        pipeline["config"]["environment"] = json!(environment);
        compile(&source, &pipeline)
    };
    assert!(build(endpoint, "Sandbox").is_ok());
    assert!(build(endpoint, "Production").is_ok());
    // What the choice renders is still checked: another scheme, a secret key, or a clock is not
    // an endpoint. Plain `http` is a scheme the pipeline's `insecure_http_hosts` decides on.
    assert!(
        build(
            "{{ 'ftp://a.example.invalid/t' if config['environment'] == 'Sandbox' else 'https://b.example.invalid/t' }}",
            "Sandbox"
        )
        .is_err()
    );
    assert!(
        build(
            "{{ 'https://a.example.invalid/t' if config['client_id'] == 'x' else 'https://b.example.invalid/t' }}",
            "Sandbox"
        )
        .is_err()
    );
    assert!(
        build(
            "{{ 'https://a.example.invalid/t' if now_utc() else 'https://b.example.invalid/t' }}",
            "Sandbox"
        )
        .is_err()
    );
}

fn plan(auth: Value, secrets: &[&str]) -> ExecutionPlan {
    let (source, pipeline) = documents(auth, secrets);
    compile(&source, &pipeline).unwrap()
}

/// One page per record: a `PageIncrement` paginator with page size 1.
fn paged(auth: Value, secrets: &[&str]) -> ExecutionPlan {
    let (mut source, pipeline) = documents(auth, secrets);
    source["streams"][0]["retriever"]["paginator"] = json!({"type":"DefaultPaginator",
        "pagination_strategy":{"type":"PageIncrement","page_size":1,"start_from_page":1},
        "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}});
    compile(&source, &pipeline).unwrap()
}

fn run(
    plan: &ExecutionPlan,
    http: &mut Http,
    clock: &TestClock,
    limits: &Limits,
) -> (Result<ExecutionOutcome>, Sink) {
    let mut sink = Sink::default();
    let outcome = plan.execute(
        http,
        &mut Secrets::default(),
        &mut clock.clone(),
        &mut sink,
        limits,
        Mode::Extract,
        &BTreeMap::new(),
    );
    (outcome, sink)
}

fn page(id: u64) -> (u16, Value) {
    (200, json!({"items":[{"id":id}]}))
}
fn token(value: &str, expires_in: Value) -> (u16, Value) {
    (200, json!({"access_token":value,"expires_in":expires_in}))
}

/// Errors and reports carry no credential, token, or response value.
fn assert_clean(text: &str) {
    assert!(!text.contains("CANARY"), "{text}");
}

#[test]
fn an_oauth_client_id_may_be_a_plain_config_value_but_the_secret_may_not() {
    // harvest and lever-hiring: the spec marks the client secret and the refresh token
    // `secret` and leaves the client ID, which names the application, plain.
    let (source, mut pipeline) = documents(refresh_grant(), &["client_secret", "refresh_token"]);
    pipeline["config"]["client_id"] = json!("plain-id");
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![token("CANARY-ACCESS-1", json!(3600)), page(1)]);
    run(&plan, &mut http, &clock, &Limits::default()).0.unwrap();
    assert_eq!(
        http.form(0),
        [
            ("grant_type", "refresh_token"),
            ("refresh_token", "CANARY-refresh_token"),
            ("client_id", "plain-id"),
            ("client_secret", "CANARY-client_secret"),
        ]
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
    );
    // The secret and the refresh token stay references, and a client ID that is neither
    // mapped nor set is no credential at all.
    let (source, mut pipeline) = documents(refresh_grant(), &["client_id", "refresh_token"]);
    pipeline["config"]["client_secret"] = json!("plain-secret");
    assert!(compile(&source, &pipeline).is_err());
    let (source, mut pipeline) = documents(refresh_grant(), &["client_id", "client_secret"]);
    pipeline["config"]["refresh_token"] = json!("plain-token");
    assert!(compile(&source, &pipeline).is_err());
    let (source, pipeline) = documents(refresh_grant(), &["client_secret", "refresh_token"]);
    assert!(compile(&source, &pipeline).is_err());
}

#[test]
fn an_empty_refresh_token_is_sent_empty() {
    // auth0: `refresh_token: ""` beside a plain client ID and a secret; the standard
    // arguments always carry the field, and `requests` writes it with no value.
    let auth = json!({
        "type":"OAuthAuthenticator",
        "client_id":"{{ config['client_id'] }}",
        "client_secret":"{{ config['client_secret'] }}",
        "refresh_token":"",
        "token_refresh_endpoint":"https://auth.example.invalid/token"
    });
    let (source, mut pipeline) = documents(auth.clone(), &["client_secret"]);
    pipeline["config"]["client_id"] = json!("plain-id");
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![token("CANARY-ACCESS-1", json!(3600)), page(1)]);
    run(&plan, &mut http, &clock, &Limits::default()).0.unwrap();
    assert_eq!(
        http.form(0),
        [
            ("grant_type", "refresh_token"),
            ("refresh_token", ""),
            ("client_id", "plain-id"),
            ("client_secret", "CANARY-client_secret"),
        ]
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
    );
    // Only an empty literal: a text is a credential and needs its reference, and a rotating
    // updater needs a real token.
    for text in ["literal-token", " "] {
        let mut changed = auth.clone();
        changed["refresh_token"] = json!(text);
        let (source, mut pipeline) = documents(changed, &["client_secret"]);
        pipeline["config"]["client_id"] = json!("plain-id");
        assert!(compile(&source, &pipeline).is_err(), "{text:?}");
    }
}

#[test]
fn a_token_endpoint_may_read_a_secret_in_its_path_after_a_literal_host() {
    // Microsoft: `https://login.microsoftonline.com/{{ config['tenant_id'] }}/oauth2/v2.0/token`,
    // a tenant the spec marks `secret`; the owner allowed a secret in a path.
    let grant = |endpoint: &str| {
        json!({"type":"OAuthAuthenticator","grant_type":"client_credentials",
            "client_id":"{{ config['client_id'] }}","client_secret":"{{ config['client_secret'] }}",
            "token_refresh_endpoint":endpoint})
    };
    let secrets: &[&str] = &["client_id", "client_secret", "tenant_id"];
    let endpoint = "https://auth.example.invalid/{{ config['tenant_id'] }}/oauth2/v2.0/token";
    let (source, pipeline) = documents(grant(endpoint), secrets);
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![token("CANARY-ACCESS-1", json!(3600)), page(1)]);
    run(&plan, &mut http, &clock, &Limits::default()).0.unwrap();
    // The token request went to the tenant's own path, the value read from the secret.
    assert_eq!(
        http.sent[0].url,
        "https://auth.example.invalid/CANARY-tenant_id/oauth2/v2.0/token"
    );
    // A nested leaf (microsoft-teams: `credentials.tenant_id`) reads the same way.
    let nested =
        "https://auth.example.invalid/{{ config['credentials']['tenant_id'] }}/oauth2/token";
    let (source, pipeline) = nested_documents(
        json!({"type":"OAuthAuthenticator","grant_type":"client_credentials",
            "client_id":"{{ config['credentials']['client_id'] }}",
            "client_secret":"{{ config['credentials']['client_secret'] }}",
            "token_refresh_endpoint":nested}),
        &[
            "credentials.client_id",
            "credentials.client_secret",
            "credentials.tenant_id",
        ],
    );
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(&clock, vec![token("CANARY-ACCESS-2", json!(3600)), page(1)]);
    run(&plan, &mut http, &clock, &Limits::default()).0.unwrap();
    assert_eq!(
        http.sent[0].url,
        "https://auth.example.invalid/CANARY-credentials.tenant_id/oauth2/token"
    );
    // The host, a filter, an alternative, the object that holds a leaf, and a host that is not
    // literal stay refused.
    for refused in [
        "https://{{ config['tenant_id'] }}.example.invalid/token",
        "https://auth.example.invalid/{{ config['tenant_id'] | lower }}/token",
        "https://auth.example.invalid/{{ config['tenant_id'] or 'x' }}/token",
        "{{ config['tenant_id'] }}/oauth2/token",
        "https://auth.example.invalid/token?tenant={{ config['tenant_id'] }}",
    ] {
        let (source, pipeline) = documents(grant(refused), secrets);
        assert!(compile(&source, &pipeline).is_err(), "{refused}");
    }
}

#[test]
fn an_oauth_refresh_may_send_its_fields_on_the_query_with_an_empty_body() {
    // gong: `send_refresh_request_as_query_params`. The secrets then travel in the token URL, to
    // the endpoint the manifest fixes.
    let mut grant = refresh_grant();
    grant["send_refresh_request_as_query_params"] = json!(true);
    let plan = plan(grant, GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![token("CANARY-ACCESS-1", json!(3600)), page(1)]);
    let (outcome, _) = run(&plan, &mut http, &clock, &Limits::default());
    outcome.unwrap();
    let request = &http.sent[0];
    assert_eq!(request.method, HttpMethod::Post);
    assert!(request.body.is_none());
    let query: BTreeMap<String, String> = url::Url::parse(&request.url)
        .unwrap()
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    assert_eq!(query["grant_type"], "refresh_token");
    assert_eq!(query["refresh_token"], "CANARY-refresh_token");
    assert_eq!(http.authorization(), [None, Some("Bearer CANARY-ACCESS-1")]);
}

#[test]
fn oauth_refresh_token_grant_posts_a_form_and_applies_bearer() {
    let plan = plan(refresh_grant(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![token("CANARY-ACCESS-1", json!(3600)), page(1)]);
    let (outcome, sink) = run(&plan, &mut http, &clock, &Limits::default());
    let outcome = outcome.unwrap();
    assert_eq!(sink.0, vec![vec![json!({"id":1})]]);
    let request = &http.sent[0];
    assert_eq!(request.url, "https://auth.example.invalid/token");
    assert_eq!(request.method, HttpMethod::Post);
    assert_eq!(
        request.headers,
        BTreeMap::from([("content-type".into(), FORM_CONTENT_TYPE.into())])
    );
    assert_eq!(
        http.form(0),
        [
            ("grant_type", "refresh_token"),
            ("refresh_token", "CANARY-refresh_token"),
            ("client_id", "CANARY-client_id"),
            ("client_secret", "CANARY-client_secret"),
        ]
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
    );
    assert_eq!(http.authorization(), [None, Some("Bearer CANARY-ACCESS-1")]);
    assert_eq!(http.sent[1].url, "https://api.example.invalid/items");
    // The token request counts against the run's request and byte budgets.
    assert_eq!(outcome.report.requests, 2);
    assert_eq!(
        outcome.report.response_bytes,
        serde_json::to_vec(&token("CANARY-ACCESS-1", json!(3600)).1)
            .unwrap()
            .len()
            + serde_json::to_vec(&page(1).1).unwrap().len()
    );
    assert_clean(&serde_json::to_string(&outcome.report).unwrap());
    // Each credential is pinned to one version, like every other secret.
    assert_eq!(
        outcome.secret_pins.keys().collect::<Vec<_>>(),
        ["client_id", "client_secret", "refresh_token"]
    );
}

#[test]
fn oauth_client_credentials_grant_sends_scopes_and_extras() {
    let auth = json!({
        "type":"OAuthAuthenticator",
        "grant_type":"client_credentials",
        "client_id_name":"app_id",
        "client_id":"{{ config['client_id'] }}",
        "client_secret":"{{ config['client_secret'] }}",
        "token_refresh_endpoint":"https://auth.example.invalid/{{ config['tenant'] }}/token",
        "scopes":["read","write"],
        // The standard fields win over extras of the same name.
        "refresh_request_body":{"audience":"https://api.example.invalid","grant_type":"other","limit":5},
        "refresh_request_headers":{"X-Tenant":"{{ config['tenant'] }}","Content-Type":"application/x-www-form-urlencoded"},
        "access_token_name":"token",
        "expires_in_name":"ttl",
        "refresh_token_error_status_codes":[400],
        "refresh_token_error_key":"error",
        "refresh_token_error_values":["invalid_grant"],
        "send_refresh_request_as_query_params":false,
        "use_profile_assertion":false
    });
    let plan = plan(auth, &["client_id", "client_secret"]);
    let clock = TestClock::default();
    // Token fields are found in nested objects too.
    let mut http = Http::new(
        &clock,
        vec![
            (200, json!({"data":{"token":"CANARY-ACCESS-1","ttl":"120"}})),
            page(1),
        ],
    );
    let (outcome, _) = run(&plan, &mut http, &clock, &Limits::default());
    outcome.unwrap();
    assert_eq!(http.sent[0].url, "https://auth.example.invalid/acme/token");
    assert_eq!(
        http.form(0),
        [
            ("grant_type", "client_credentials"),
            ("app_id", "CANARY-client_id"),
            ("client_secret", "CANARY-client_secret"),
            ("scopes", "read"),
            ("scopes", "write"),
            ("audience", "https://api.example.invalid"),
            ("limit", "5"),
        ]
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
    );
    assert_eq!(http.sent[0].headers["x-tenant"], "acme");
    assert_eq!(http.sent[0].headers["content-type"], FORM_CONTENT_TYPE);
    assert_eq!(http.authorization()[1], Some("Bearer CANARY-ACCESS-1"));
}

#[test]
fn oauth_authorization_refresh_header_replaces_form_client_credentials() {
    let auth = json!({
        "type":"OAuthAuthenticator",
        "grant_type":"client_credentials",
        "token_refresh_endpoint":"https://auth.example.invalid/token",
        "refresh_request_headers":{"Authorization":"Basic {{ config['basic'] }}"}
    });
    let plan = plan(auth, &["basic"]);
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![token("CANARY-ACCESS-1", json!(60)), page(1)]);
    run(&plan, &mut http, &clock, &Limits::default()).0.unwrap();
    assert_eq!(
        http.form(0),
        [("grant_type".to_owned(), "client_credentials".to_owned())]
    );
    assert_eq!(
        http.authorization(),
        [Some("Basic CANARY-basic"), Some("Bearer CANARY-ACCESS-1")]
    );
}

/// The Basic header the native manifest's `client_auth: basic` lowers to.
fn basic_client_auth() -> Value {
    json!({
        "type":"OAuthAuthenticator",
        "grant_type":"client_credentials",
        "token_refresh_endpoint":"https://auth.example.invalid/token",
        "client_id":"{{ config['client_id'] }}",
        "client_secret":"{{ config['client_secret'] }}",
        "refresh_request_headers":{
            "Authorization":"Basic {{ [config['client_id'], config['client_secret']] | join(':') | base64encode }}"
        }
    })
}

#[test]
fn oauth_basic_client_auth_joins_the_two_credentials_and_keeps_them_out_of_the_form() {
    let plan = plan(basic_client_auth(), &["client_id", "client_secret"]);
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![token("CANARY-ACCESS-1", json!(60)), page(1)]);
    run(&plan, &mut http, &clock, &Limits::default()).0.unwrap();
    assert_eq!(
        http.form(0),
        [("grant_type".to_owned(), "client_credentials".to_owned())]
    );
    assert_eq!(
        http.authorization(),
        [
            Some("Basic Q0FOQVJZLWNsaWVudF9pZDpDQU5BUlktY2xpZW50X3NlY3JldA=="),
            Some("Bearer CANARY-ACCESS-1")
        ]
    );
}

#[test]
fn oauth_basic_client_auth_accepts_a_plain_client_id_and_refuses_other_plain_reads() {
    // The client ID names the application: a plain config value is a Basic user name.
    let (source, mut pipeline) = documents(basic_client_auth(), &["client_secret"]);
    pipeline["config"]["client_id"] = json!("plain-id");
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![token("CANARY-ACCESS-1", json!(60)), page(1)]);
    run(&plan, &mut http, &clock, &Limits::default()).0.unwrap();
    assert_eq!(
        http.authorization(),
        [
            Some("Basic cGxhaW4taWQ6Q0FOQVJZLWNsaWVudF9zZWNyZXQ="),
            Some("Bearer CANARY-ACCESS-1")
        ]
    );
    // The header may still read no plain value besides the client ID, and no header without a
    // secret in it.
    for header in [
        "Basic {{ [config['client_id'], config['tenant']] | join(':') | base64encode }}",
        "Basic {{ config['client_id'] | base64encode }}",
    ] {
        let mut changed = basic_client_auth();
        changed["refresh_request_headers"]["Authorization"] = json!(header);
        let (source, mut pipeline) = documents(changed, &["client_secret"]);
        pipeline["config"]["client_id"] = json!("plain-id");
        assert!(compile(&source, &pipeline).is_err(), "{header}");
    }
}

#[test]
fn oauth_supplied_access_token_is_sent_and_never_refreshed() {
    let auth =
        json!({"type":"OAuthAuthenticator","access_token_value":"{{ config['access_token'] }}"});
    let plan = paged(auth, &["access_token"]);
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![page(1), page(2), (200, json!({"items":[]}))]);
    // A day passes per request: far beyond any default lifetime.
    http.step = 86_400;
    let (outcome, sink) = run(&plan, &mut http, &clock, &Limits::default());
    outcome.unwrap();
    assert_eq!(sink.0.len(), 3);
    assert_eq!(http.sent.len(), 3, "no token endpoint request");
    assert!(
        http.authorization()
            .iter()
            .all(|a| *a == Some("Bearer CANARY-access_token"))
    );
}

#[test]
fn oauth_token_is_refreshed_mid_run_before_it_expires() {
    let plan = paged(refresh_grant(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![
            token("CANARY-ACCESS-1", json!(120)),
            page(1),
            page(2),
            token("CANARY-ACCESS-2", json!(120)),
            page(3),
            (200, json!({"items":[]})),
        ],
    );
    // 40 seconds per request. The first token, received at t=40, is used
    // until t=100 (expiry t=160 less the 60-second margin); page 3 is due at
    // t=120 and waits for a fresh token.
    http.step = 40;
    let (outcome, sink) = run(&plan, &mut http, &clock, &Limits::default());
    let outcome = outcome.unwrap();
    assert_eq!(sink.0.len(), 4);
    assert_eq!(
        http.authorization(),
        [
            None,
            Some("Bearer CANARY-ACCESS-1"),
            Some("Bearer CANARY-ACCESS-1"),
            None,
            Some("Bearer CANARY-ACCESS-2"),
            Some("Bearer CANARY-ACCESS-2"),
        ]
    );
    assert_eq!(http.sent[3].url, "https://auth.example.invalid/token");
    assert_eq!(http.form(3), http.form(0), "the same grant refreshes");
    assert_eq!(outcome.report.requests, 6);
    assert_clean(&serde_json::to_string(&outcome.report).unwrap());
}

#[test]
fn oauth_retry_after_expiry_sends_a_refreshed_token() {
    let mut auth = refresh_grant();
    auth["expires_in_name"] = json!("lifetime");
    let (mut source, pipeline) = documents(auth, GRANT_SECRETS);
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[503],"action":"RETRY"}],
        "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":70}]
    });
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![
            (
                200,
                json!({"access_token":"CANARY-ACCESS-1","lifetime":120}),
            ),
            (503, json!({})),
            (
                200,
                json!({"access_token":"CANARY-ACCESS-2","lifetime":120}),
            ),
            page(1),
        ],
    );
    let limits = Limits {
        retry_delay: Duration::from_secs(120),
        elapsed: Duration::from_secs(600),
        ..Limits::default()
    };
    let (outcome, sink) = run(&plan, &mut http, &clock, &limits);
    assert_eq!(outcome.unwrap().report.retries, 1);
    assert_eq!(sink.0.len(), 1);
    assert_eq!(
        http.authorization(),
        [
            None,
            Some("Bearer CANARY-ACCESS-1"),
            None,
            Some("Bearer CANARY-ACCESS-2")
        ]
    );
}

#[test]
fn oauth_streams_with_one_declaration_share_a_token() {
    let (mut source, pipeline) = documents(refresh_grant(), GRANT_SECRETS);
    source["streams"]
        .as_array_mut()
        .unwrap()
        .push(stream("other", &refresh_grant()));
    source["check"]["stream_names"] = json!(["items", "other"]);
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![token("CANARY-ACCESS-1", json!(3600)), page(1), page(2)],
    );
    let outcome = plan.execute(
        &mut http,
        &mut Secrets::default(),
        &mut clock.clone(),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Check,
        &BTreeMap::new(),
    );
    assert_eq!(outcome.unwrap().report.checked_streams, 2);
    assert_eq!(
        http.authorization(),
        [
            None,
            Some("Bearer CANARY-ACCESS-1"),
            Some("Bearer CANARY-ACCESS-1")
        ]
    );
}

#[test]
fn oauth_expiry_is_floored_and_only_an_absent_field_gets_the_default() {
    let now = DateTime::from_timestamp(BASE, 0).unwrap();
    let after = |s: i64| Ok(now + chrono::Duration::seconds(s));
    let at = |t: &str| Ok(DateTime::parse_from_rfc3339(t).unwrap().to_utc());
    let malformed = Err(ExecutionError::OAuthTokenMalformed);
    for (value, format, expected) in [
        // Only an absent (or null) field gets the default lifetime.
        (None, None, after(DEFAULT_LIFETIME_SECS)),
        (Some(json!(null)), None, after(DEFAULT_LIFETIME_SECS)),
        (Some(json!(120)), None, after(120)),
        (Some(json!("120")), None, after(120)),
        (Some(json!(" 90 ")), None, after(90)),
        // Fractions are floored, as numbers or strings.
        (Some(json!(300.0)), None, after(300)),
        (Some(json!(12.9)), None, after(12)),
        (Some(json!("300.5")), None, after(300)),
        // A far-future lifetime is capped.
        (Some(json!(10_000_000_000_i64)), None, after(86_400)),
        // Zero, negative, unparseable, or non-numeric values are malformed.
        (Some(json!(0)), None, malformed.clone()),
        (Some(json!(0.5)), None, malformed.clone()),
        (Some(json!(-5)), None, malformed.clone()),
        (Some(json!("-5")), None, malformed.clone()),
        (Some(json!("1e3")), None, malformed.clone()),
        (Some(json!("soon")), None, malformed.clone()),
        (Some(json!("")), None, malformed.clone()),
        (Some(json!("3.")), None, malformed.clone()),
        (Some(json!(true)), None, malformed.clone()),
        (Some(json!({"seconds":60})), None, malformed.clone()),
        (
            Some(json!("2026-09-21T16:13:20Z")),
            Some("%Y-%m-%dT%H:%M:%SZ"),
            at("2026-09-21T16:13:20Z"),
        ),
        (
            Some(json!("2026-09-21 16:13:20")),
            Some("%Y-%m-%d %H:%M:%S"),
            at("2026-09-21T16:13:20Z"),
        ),
        (
            Some(json!("2026-09-22")),
            Some("%Y-%m-%d"),
            at("2026-09-22T00:00:00Z"),
        ),
        (Some(json!("2100-01-01")), Some("%Y-%m-%d"), after(86_400)),
        // A past date, today's date (midnight, before now), the current
        // instant, a wrong format, or a number is malformed.
        (
            Some(json!("2020-01-01T00:00:00Z")),
            Some("%Y-%m-%dT%H:%M:%SZ"),
            malformed.clone(),
        ),
        (
            Some(json!("2026-09-21")),
            Some("%Y-%m-%d"),
            malformed.clone(),
        ),
        (
            Some(json!("2026-09-21 14:13:20")),
            Some("%Y-%m-%d %H:%M:%S"),
            malformed.clone(),
        ),
        (
            Some(json!("21/09/2026")),
            Some("%Y-%m-%d"),
            malformed.clone(),
        ),
    ] {
        assert_eq!(
            expires_at(value.as_ref(), format, now),
            expected,
            "{value:?} {format:?}"
        );
    }
}

#[test]
fn oauth_unusable_expiry_in_a_token_response_fails_the_run() {
    let plan = plan(refresh_grant(), GRANT_SECRETS);
    for expires_in in [json!(0), json!(-1), json!("1e3"), json!("never")] {
        let clock = TestClock::default();
        let mut http = Http::new(&clock, vec![token("CANARY-ACCESS-1", expires_in), page(1)]);
        let (outcome, sink) = run(&plan, &mut http, &clock, &Limits::default());
        assert_eq!(
            outcome.err().map(|error| error.primary_error().clone()),
            Some(ExecutionError::OAuthTokenMalformed)
        );
        assert!(sink.0.is_empty());
        assert_eq!(http.sent.len(), 1);
    }
}

#[test]
fn oauth_short_lived_token_is_refreshed_at_half_its_lifetime() {
    let now = DateTime::from_timestamp(BASE, 0).unwrap();
    let after = |s: i64| now + chrono::Duration::seconds(s);
    assert_eq!(refresh_at(now, after(3600)), after(3540));
    assert_eq!(refresh_at(now, after(120)), after(60));
    assert_eq!(refresh_at(now, after(30)), after(15));
    // A 30-second token serves three pages fetched within 15 seconds: one
    // token request, not one per page.
    let plan = paged(refresh_grant(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![
            token("CANARY-ACCESS-1", json!(30)),
            page(1),
            page(2),
            (200, json!({"items":[]})),
        ],
    );
    http.step = 4;
    let (outcome, sink) = run(&plan, &mut http, &clock, &Limits::default());
    assert_eq!(outcome.unwrap().report.requests, 4);
    assert_eq!(sink.0.len(), 3);
    assert_eq!(
        http.sent
            .iter()
            .filter(|s| s.url == "https://auth.example.invalid/token")
            .count(),
        1
    );
}

#[test]
fn oauth_missing_expiry_refreshes_after_the_default_lifetime() {
    let plan = paged(refresh_grant(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![
            (200, json!({"access_token":"CANARY-ACCESS-1"})),
            page(1),
            (200, json!({"access_token":"CANARY-ACCESS-2"})),
            (200, json!({"items":[]})),
        ],
    );
    // An hour per request: the default-lifetime token is due for refresh
    // 60 seconds before the second page.
    http.step = DEFAULT_LIFETIME_SECS;
    run(&plan, &mut http, &clock, &Limits::default()).0.unwrap();
    assert_eq!(
        http.authorization(),
        [
            None,
            Some("Bearer CANARY-ACCESS-1"),
            None,
            Some("Bearer CANARY-ACCESS-2")
        ]
    );
}

#[test]
fn oauth_token_endpoint_failures_fail_safely_without_values() {
    let canary = |v: Value| serde_json::to_vec(&v).unwrap();
    // `None`: the port cannot reach the endpoint.
    type Reply = Option<(u16, Vec<u8>)>;
    let cases: Vec<(Reply, ExecutionError)> = vec![
        (
            Some((
                401,
                canary(json!({"error":"invalid_grant","error_description":"CANARY-detail"})),
            )),
            ExecutionError::OAuthTokenEndpoint,
        ),
        (
            Some((503, canary(json!({"access_token":"CANARY-ACCESS-1"})))),
            ExecutionError::OAuthTokenEndpoint,
        ),
        (
            Some((302, canary(json!({"location":"CANARY-url"})))),
            ExecutionError::OAuthTokenEndpoint,
        ),
        // The port could not reach the endpoint.
        (None, ExecutionError::OAuthTokenEndpoint),
        (
            Some((200, b"access_token=CANARY-ACCESS-1".to_vec())),
            ExecutionError::OAuthTokenMalformed,
        ),
        (
            Some((200, canary(json!(["CANARY-ACCESS-1"])))),
            ExecutionError::OAuthTokenMalformed,
        ),
        (
            Some((200, canary(json!({"access_token":12345})))),
            ExecutionError::OAuthTokenMalformed,
        ),
        (
            Some((
                200,
                canary(json!({"access_token":{"value":"CANARY-ACCESS-1"}})),
            )),
            ExecutionError::OAuthTokenMalformed,
        ),
        (
            Some((200, canary(json!({"access_token":"CANARY ACCESS"})))),
            ExecutionError::OAuthTokenMalformed,
        ),
        (
            Some((
                200,
                canary(json!({"access_token":"CANARY\r\nX-Injected: 1"})),
            )),
            ExecutionError::OAuthTokenMalformed,
        ),
        (
            Some((200, canary(json!({"token":"CANARY-ACCESS-1"})))),
            ExecutionError::OAuthTokenMissing,
        ),
        (
            Some((200, canary(json!({"access_token":""})))),
            ExecutionError::OAuthTokenMissing,
        ),
        (
            Some((200, canary(json!({"access_token":null,"refresh":"CANARY"})))),
            ExecutionError::OAuthTokenMissing,
        ),
        // The token response is bounded well below the page limit.
        (
            Some((
                200,
                canary(json!({"access_token":"CANARY","pad":"x".repeat(70_000)})),
            )),
            ExecutionError::Budget,
        ),
    ];
    let plan = plan(refresh_grant(), GRANT_SECRETS);
    for (reply, expected) in cases {
        let clock = TestClock::default();
        // A retried status repeats; a transport failure is an empty script.
        let replies: Vec<_> = match &reply {
            Some((503, body)) => vec![(503, body.clone()); 8],
            other => other.iter().cloned().collect(),
        };
        let mut http = Http::raw(&clock, replies);
        let (outcome, sink) = run(&plan, &mut http, &clock, &Limits::default());
        let error = outcome.err().unwrap();
        assert_eq!(error.primary_error(), &expected);
        assert!(error.to_string().starts_with(expected.code()));
        assert_clean(&format!(
            "{error} {error:?} {}",
            serde_json::to_string(&error).unwrap()
        ));
        assert!(sink.0.is_empty(), "no record reaches the sink");
        // 503 and transport failures are retried under the per-request cap
        // (the token endpoint's rule allows five); nothing else is. The stream
        // request is never sent.
        let retried = matches!(&reply, None | Some((503, _)));
        let attempts = if retried {
            1 + Limits::default().request_retries(5)
        } else {
            1
        };
        assert_eq!(http.sent.len(), attempts);
        assert!(
            http.sent
                .iter()
                .all(|s| s.url == "https://auth.example.invalid/token")
        );
        assert!(http.sent[0].max_bytes <= 64 * 1024);
    }
}

#[test]
fn oauth_token_request_stays_inside_the_run_budget() {
    let plan = plan(refresh_grant(), GRANT_SECRETS);
    // The token request uses the run's only request.
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![token("CANARY-ACCESS-1", json!(3600)), page(1)]);
    let limits = Limits {
        requests: 1,
        ..Limits::default()
    };
    let (outcome, _) = run(&plan, &mut http, &clock, &limits);
    assert_eq!(
        outcome.err().map(|error| error.primary_error().clone()),
        Some(ExecutionError::Budget)
    );
    assert_eq!(http.sent.len(), 1);
    assert!(http.sent[0].timeout <= Limits::default().elapsed);

    // A token request that spends the run's time leaves none for the stream.
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![token("CANARY-ACCESS-1", json!(3600)), page(1)]);
    http.elapsed_step = Limits::default().elapsed.as_secs();
    let (outcome, _) = run(&plan, &mut http, &clock, &Limits::default());
    assert_eq!(
        outcome.err().map(|error| error.primary_error().clone()),
        Some(ExecutionError::Deadline)
    );
    assert_eq!(http.sent.len(), 1);

    // The token response counts against the run's byte budget.
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![token("CANARY-ACCESS-1", json!(3600)), page(1)]);
    let limits = Limits {
        total_bytes: 60,
        ..Limits::default()
    };
    let (outcome, _) = run(&plan, &mut http, &clock, &limits);
    assert_eq!(
        outcome.err().map(|error| error.primary_error().clone()),
        Some(ExecutionError::Budget)
    );
    assert_eq!(http.sent[0].max_bytes, 60);
}

#[test]
fn oauth_unsupported_fields_and_forms_fail_compilation() {
    let base = refresh_grant();
    let with = |field: &str, value: Value| {
        let mut auth = base.clone();
        auth[field] = value;
        auth
    };
    let without = |field: &str| {
        let mut auth = base.clone();
        auth.as_object_mut().unwrap().remove(field);
        auth
    };
    let supplied =
        json!({"type":"OAuthAuthenticator","access_token_value":"{{ config['refresh_token'] }}"});
    let mut supplied_with_endpoint = supplied.clone();
    supplied_with_endpoint["token_refresh_endpoint"] = json!("https://auth.example.invalid/token");
    for (auth, expected) in [
        (
            // The default path is no secret reference of this pipeline (AD-7: rotation needs one).
            with("refresh_token_updater", json!({})),
            ExecutionError::RefreshTokenUpdater,
        ),
        (
            with("profile_assertion", json!({"type":"JwtAuthenticator"})),
            ExecutionError::Unsupported,
        ),
        // The flag without an assertion has nothing to sign.
        (
            with("use_profile_assertion", json!(true)),
            ExecutionError::Unsupported,
        ),
        (
            with("send_refresh_request_as_query_params", json!("yes")),
            ExecutionError::Configuration,
        ),
        (
            with("token_expiry_date", json!("2026-01-01")),
            ExecutionError::Unsupported,
        ),
        (
            with("grant_type", json!("authorization_code")),
            ExecutionError::Unsupported,
        ),
        (
            with(
                "grant_type",
                json!("urn:ietf:params:oauth:grant-type:jwt-bearer"),
            ),
            ExecutionError::Unsupported,
        ),
        (
            with("scopes", json!(["{{ config['tenant'] }}"])),
            ExecutionError::Unsupported,
        ),
        (
            with("refresh_request_body", json!({"nested":{"a":1}})),
            ExecutionError::Unsupported,
        ),
        (
            with(
                "refresh_request_body",
                json!({"slice":"{{ stream_slice['id'] }}"}),
            ),
            ExecutionError::Template,
        ),
        (
            with(
                "refresh_request_headers",
                json!({"Content-Type":"application/json"}),
            ),
            ExecutionError::Unsupported,
        ),
        (
            with(
                "refresh_request_headers",
                json!({"Authorization":"Basic literal"}),
            ),
            ExecutionError::Secret,
        ),
        (
            with(
                "refresh_request_headers",
                json!({"Authorization":"Basic {{ config['tenant'] }}"}),
            ),
            ExecutionError::Secret,
        ),
        (
            with(
                "refresh_request_headers",
                json!({"Host":"auth.example.invalid"}),
            ),
            ExecutionError::UnsafeRequest,
        ),
        (
            with("refresh_request_headers", json!({"X-A":"1","x-a":"2"})),
            ExecutionError::Collision,
        ),
        (
            with(
                "token_refresh_endpoint",
                json!("ftp://auth.example.invalid/token"),
            ),
            ExecutionError::UnsafeRequest,
        ),
        (
            with(
                "token_refresh_endpoint",
                json!("https://{{ config['client_secret'] }}.invalid/"),
            ),
            ExecutionError::UnsafeRequest,
        ),
        (
            with("client_secret", json!("{{ config['tenant'] }}")),
            ExecutionError::Secret,
        ),
        (
            with("client_id", json!("literal-client")),
            ExecutionError::Secret,
        ),
        (without("refresh_token"), ExecutionError::Secret),
        (without("client_secret"), ExecutionError::Secret),
        (
            without("token_refresh_endpoint"),
            ExecutionError::UnsafeRequest,
        ),
        (supplied_with_endpoint, ExecutionError::Unsupported),
        (
            json!({"type":"OAuthAuthenticator","access_token_value":"{{ config['tenant'] }}"}),
            ExecutionError::Secret,
        ),
    ] {
        let (source, pipeline) = documents(auth.clone(), GRANT_SECRETS);
        assert_eq!(
            compile(&source, &pipeline).err(),
            Some(expected.clone()),
            "{auth}"
        );
    }
    // An explicit Authorization request header would collide with the token.
    let (mut source, pipeline) = documents(base, GRANT_SECRETS);
    source["streams"][0]["retriever"]["requester"]["request_headers"] =
        json!({"authorization":"spoof"});
    assert_eq!(
        compile(&source, &pipeline).err(),
        Some(ExecutionError::Collision)
    );
}

#[test]
fn oauth_token_endpoint_retries_429_5xx_and_transport_failures() {
    let plan = plan(refresh_grant(), GRANT_SECRETS);
    // A 503 then a 200 succeeds, after one backoff.
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![
            (503, json!({})),
            token("CANARY-ACCESS-1", json!(3600)),
            page(1),
        ],
    );
    let (outcome, sink) = run(&plan, &mut http, &clock, &Limits::default());
    let report = outcome.unwrap().report;
    assert_eq!((report.requests, report.retries), (3, 1));
    assert_eq!(sink.0.len(), 1);
    // The first retry waits the default backoff's first step: one second.
    assert_eq!(clock.now.get(), 1);
    assert_eq!(http.authorization()[2], Some("Bearer CANARY-ACCESS-1"));

    // A 429 and a transport failure retry too.
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![(429, json!({}))]);
    http.replies.extend([
        (500, b"{}".to_vec()),
        (
            200,
            serde_json::to_vec(&token("CANARY-ACCESS-1", json!(3600)).1).unwrap(),
        ),
        (200, serde_json::to_vec(&page(1).1).unwrap()),
    ]);
    run(&plan, &mut http, &clock, &Limits::default()).0.unwrap();
    assert_eq!(http.sent.len(), 4);

    // Repeated 503s fail as the endpoint's error once the run's attempt cap
    // is spent, without values and before the stream request.
    for retries in [0, 2] {
        let clock = TestClock::default();
        let mut http = Http::new(&clock, vec![(503, json!({"detail":"CANARY"})); 10]);
        let limits = Limits {
            retries,
            ..Limits::default()
        };
        let (outcome, _) = run(&plan, &mut http, &clock, &limits);
        assert_eq!(
            outcome.err().map(|error| error.primary_error().clone()),
            Some(ExecutionError::OAuthTokenEndpoint)
        );
        assert_eq!(http.sent.len(), 1 + retries);
    }

    // The retry delay budget and the run deadline bound the retries.
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![(503, json!({})); 10]);
    let limits = Limits {
        retry_delay: Duration::from_secs(1),
        ..Limits::default()
    };
    let (outcome, _) = run(&plan, &mut http, &clock, &limits);
    let error = outcome.err().unwrap();
    assert_eq!(error.primary_error(), &ExecutionError::WaitExceedsBudget);
    let diagnostic = error.source_http_diagnostic().unwrap();
    assert_eq!((diagnostic.status, diagnostic.attempts), (Some(503), 2));
    assert!(!diagnostic.retry_exhausted);
    assert_eq!(http.sent.len(), 2);
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![(503, json!({})); 10]);
    http.elapsed_step = Limits::default().elapsed.as_secs() - 1;
    let (outcome, _) = run(&plan, &mut http, &clock, &Limits::default());
    assert_eq!(
        outcome.err().map(|error| error.primary_error().clone()),
        Some(ExecutionError::WaitExceedsBudget)
    );
    assert_eq!(http.sent.len(), 1);
}

#[test]
fn oauth_endpoint_config_values_cannot_reshape_the_url() {
    let mut auth = refresh_grant();
    auth["token_refresh_endpoint"] =
        json!("https://{{ config['tenant'] }}.auth.example.invalid/{{ config['realm'] }}/token");
    for (tenant, accepted) in [
        (json!("acme"), true),
        (json!("acme-eu_1"), true),
        (json!(42), true),
        (json!("evil.example/x?"), false),
        (json!("evil.example#"), false),
        (json!("user@evil"), false),
        (json!("evil:8443"), false),
        (json!("a\\b"), false),
        (json!("a%2Fb"), false),
        (json!("a b"), false),
        (json!("a\tb"), false),
        (json!(""), false),
        (json!(["acme"]), false),
    ] {
        let (source, mut pipeline) = documents(auth.clone(), GRANT_SECRETS);
        pipeline["config"]["tenant"] = tenant.clone();
        pipeline["config"]["realm"] = json!("main");
        let compiled = compile(&source, &pipeline);
        assert_eq!(compiled.is_ok(), accepted, "{tenant}");
        if !accepted {
            assert_eq!(compiled.err(), Some(ExecutionError::UnsafeRequest));
        }
        let codes = validate(&auth, &pipeline);
        assert_eq!(codes.is_empty(), accepted, "{tenant}: {codes:?}");
        if !accepted {
            assert_eq!(codes, ["RNL-AUTH-OAUTH-ENDPOINT-CONFIG-UNSAFE"]);
        }
    }
    // Probe: a host-steering value never reaches the port.
    let (source, mut pipeline) = documents(auth, GRANT_SECRETS);
    pipeline["config"]["tenant"] = json!("evil.example/x?");
    pipeline["config"]["realm"] = json!("main");
    assert!(compile(&source, &pipeline).is_err());
}

/// The validation codes for `auth` as a requester's authenticator, with the
/// pipeline's config and secret references.
fn validate(auth: &Value, pipeline: &Value) -> Vec<&'static str> {
    let references = pipeline["secrets"]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    let requester =
        json!({"type":"HttpRequester","url":"https://api.example.invalid/","authenticator":auth});
    let mut errors = Vec::new();
    crate::components::validate_component_semantics(
        &requester,
        "",
        &references,
        pipeline["config"].as_object().unwrap(),
        &mut errors,
    );
    errors.into_iter().map(|e| e.code).collect()
}

#[test]
fn oauth_validation_and_compilation_share_one_verdict() {
    let with = |field: &str, value: Value| {
        let mut auth = refresh_grant();
        auth[field] = value;
        auth
    };
    let endpoint = |url: &str| with("token_refresh_endpoint", json!(url));
    let cases = [
        // An endpoint made only of config renders from URL-safe values to
        // https, or fails; a whole URL in one value is not URL-safe.
        (
            endpoint(
                "{{ config['scheme'] }}://{{ config['tenant'] }}.example.invalid/{{ config['realm'] }}",
            ),
            true,
            "",
        ),
        (
            endpoint("{{ config['insecure'] }}://{{ config['tenant'] }}.example.invalid/token"),
            false,
            "RNL-AUTH-OAUTH-ENDPOINT-UNSAFE",
        ),
        // The whole endpoint may be one non-secret config read that is an `https` URL.
        (endpoint("{{ config['url'] }}"), true, ""),
        (
            endpoint("{{ config['tenant'] }}"),
            false,
            "RNL-AUTH-OAUTH-ENDPOINT-UNSAFE",
        ),
        (
            endpoint("https://{{ config['tenant'] }}.example.invalid/token"),
            true,
            "",
        ),
        (
            endpoint("https://{{ config['client_secret'] }}.example.invalid/token"),
            false,
            "RNL-AUTH-OAUTH-ENDPOINT-UNSAFE",
        ),
        (
            endpoint("https://auth.example.invalid/{{ stream_partition.id }}"),
            false,
            "RNL-AUTH-OAUTH-ENDPOINT-UNSAFE",
        ),
        (
            endpoint("https://auth.example.invalid/{{ today_utc() }}/token"),
            false,
            "RNL-AUTH-OAUTH-ENDPOINT-UNSAFE",
        ),
        (
            endpoint("https://auth.example.invalid/token?client_secret=literal"),
            false,
            "RNL-AUTH-OAUTH-ENDPOINT-UNSAFE",
        ),
        (
            endpoint("https://user:pass@auth.example.invalid/token"),
            false,
            "RNL-AUTH-OAUTH-ENDPOINT-UNSAFE",
        ),
        (
            endpoint("https://auth.example.invalid/token#x"),
            false,
            "RNL-AUTH-OAUTH-ENDPOINT-UNSAFE",
        ),
        (
            endpoint("ftp://auth.example.invalid/token"),
            false,
            "RNL-AUTH-OAUTH-ENDPOINT-UNSAFE",
        ),
        (endpoint("http://auth.example.invalid/token"), true, ""),
        (
            endpoint("https://auth.example.invalid/{{ config['missing'] }}"),
            false,
            "RNL-AUTH-OAUTH-ENDPOINT-UNSAFE",
        ),
        // Every key an Authorization refresh header reads must be a secret.
        (
            with(
                "refresh_request_headers",
                json!({"Authorization":"{{ config['client_id'] }}:{{ config['client_secret'] }}"}),
            ),
            true,
            "",
        ),
        (
            with(
                "refresh_request_headers",
                json!({"Authorization":"{{ config['client_id'] }}:{{ config['tenant'] }}"}),
            ),
            false,
            "RNL-SECRET-REFERENCE-REQUIRED",
        ),
        (
            with("scopes", json!(["a{b"])),
            false,
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (with("scopes", json!(["read"])), true, ""),
        (
            with("refresh_request_headers", json!({"host":"x"})),
            false,
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with("refresh_request_headers", json!({"Content-Length":"1"})),
            false,
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with("refresh_request_headers", json!({"Bad Name":"1"})),
            false,
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with("refresh_request_headers", json!({"X-A":"1","x-a":"2"})),
            false,
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with(
                "refresh_request_body",
                json!({"slice":"{{ stream_partition.id }}"}),
            ),
            false,
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with(
                "client_id",
                json!("{{ config['client_id'] }}-{{ config['tenant'] }}"),
            ),
            false,
            "RNL-SECRET-REFERENCE-REQUIRED",
        ),
        // A client ID names the application: a plain config value the pipeline sets may carry
        // it (harvest, lever-hiring); a key it neither sets nor maps does not.
        (with("client_id", json!("{{ config['tenant'] }}")), true, ""),
        (
            with("client_id", json!("{{ config['unset'] }}")),
            false,
            "RNL-SECRET-REFERENCE-REQUIRED",
        ),
    ];
    for (auth, accepted, code) in cases {
        let (source, mut pipeline) = documents(auth.clone(), GRANT_SECRETS);
        let config = pipeline["config"].as_object_mut().unwrap();
        config.insert("scheme".into(), json!("https"));
        config.insert("insecure".into(), json!("ftp"));
        config.insert("realm".into(), json!("token"));
        config.insert("url".into(), json!("https://auth.example.invalid/token"));
        let compiled = compile(&source, &pipeline).is_ok();
        let codes = validate(&auth, &pipeline);
        assert_eq!(compiled, accepted, "compile: {auth}");
        assert_eq!(codes.is_empty(), accepted, "validate: {auth}: {codes:?}");
        if !accepted {
            assert!(codes.contains(&code), "{auth}: {codes:?}");
        }
    }
}

// ---- Object-valued secrets: `credentials.client_secret` leaves --------------

const NESTED_GRANT_SECRETS: &[&str] = &[
    "credentials.client_id",
    "credentials.client_secret",
    "credentials.refresh_token",
];

fn nested_grant() -> Value {
    json!({
        "type":"OAuthAuthenticator",
        "client_id":"{{ config['credentials']['client_id'] }}",
        "client_secret":"{{ config[\"credentials\"][\"client_secret\"] }}",
        "refresh_token":"{{ config['credentials']['refresh_token'] }}",
        "token_refresh_endpoint":"https://auth.example.invalid/token"
    })
}

/// The literal half of the `credentials` object; the secret leaves are references.
fn nested_documents(auth: Value, secrets: &[&str]) -> (Value, Value) {
    let (source, mut pipeline) = documents(auth, secrets);
    pipeline["config"]["credentials"] = json!({"auth_method":"oauth2.0"});
    (source, pipeline)
}

#[test]
fn oauth_reads_its_credentials_from_leaves_of_an_object_field() {
    let (source, pipeline) = nested_documents(nested_grant(), NESTED_GRANT_SECRETS);
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![token("CANARY-ACCESS-1", json!(3600)), page(1)]);
    let (outcome, sink) = run(&plan, &mut http, &clock, &Limits::default());
    let outcome = outcome.unwrap();
    assert_eq!(sink.0, vec![vec![json!({"id":1})]]);
    assert_eq!(
        http.form(0),
        [
            ("grant_type", "refresh_token"),
            ("refresh_token", "CANARY-credentials.refresh_token"),
            ("client_id", "CANARY-credentials.client_id"),
            ("client_secret", "CANARY-credentials.client_secret"),
        ]
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
    );
    assert_eq!(http.authorization(), [None, Some("Bearer CANARY-ACCESS-1")]);
    assert_clean(&serde_json::to_string(&outcome.report).unwrap());
    assert_eq!(
        outcome.secret_pins.keys().collect::<Vec<_>>(),
        [
            "credentials.client_id",
            "credentials.client_secret",
            "credentials.refresh_token"
        ]
    );
}

#[test]
fn a_selective_authenticator_drops_a_stream_name_pasted_into_it() {
    // lever-hiring: `name: opportunities` beside the selection, which is never read.
    let selective = |extra: (&str, Value)| {
        let mut a = json!({
            "type":"SelectiveAuthenticator",
            "authenticator_selection_path":["credentials","auth_method"],
            "authenticators":{
                "api_key": {"type":"BearerAuthenticator","api_token":"{{ config['credentials']['api_key'] }}"}
            }
        });
        a[extra.0] = extra.1;
        let (source, mut pipeline) = nested_documents(a, &["credentials.api_key"]);
        pipeline["config"]["credentials"]["auth_method"] = "api_key".into();
        compile(&source, &pipeline)
    };
    assert!(selective(("name", json!("opportunities"))).is_ok());
    // Anything that is not a plain stream field stays refused.
    assert!(selective(("name", json!("{{ config['credentials']['api_key'] }}"))).is_err());
    assert!(selective(("timeout", json!(5))).is_err());
}

#[test]
fn a_selective_authenticator_chooses_by_the_literal_half_of_the_object() {
    let selective = json!({
        "type":"SelectiveAuthenticator",
        "authenticator_selection_path":["credentials","auth_method"],
        "authenticators":{
            "oauth2.0": nested_grant(),
            "api_key": {"type":"BearerAuthenticator","api_token":"{{ config['credentials']['api_key'] }}"}
        }
    });
    // OAuth selected.
    let (source, pipeline) = nested_documents(
        selective.clone(),
        &[
            "credentials.client_id",
            "credentials.client_secret",
            "credentials.refresh_token",
            "credentials.api_key",
        ],
    );
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![token("CANARY-ACCESS-1", json!(3600)), page(1)]);
    run(&plan, &mut http, &clock, &Limits::default()).0.unwrap();
    assert_eq!(http.sent[0].url, "https://auth.example.invalid/token");

    // API key selected: only the bearer secret is used, no token request.
    let (source, mut pipeline) = nested_documents(
        selective,
        &[
            "credentials.client_id",
            "credentials.client_secret",
            "credentials.refresh_token",
            "credentials.api_key",
        ],
    );
    pipeline["config"]["credentials"]["auth_method"] = "api_key".into();
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(&clock, vec![page(1)]);
    run(&plan, &mut http, &clock, &Limits::default()).0.unwrap();
    assert_eq!(
        http.authorization(),
        [Some("Bearer CANARY-credentials.api_key")]
    );
    assert_eq!(http.sent.len(), 1);
}

#[test]
fn a_selection_that_points_at_a_secret_leaf_cannot_be_made() {
    let selective = json!({
        "type":"SelectiveAuthenticator",
        "authenticator_selection_path":["credentials","auth_method"],
        "authenticators":{"x": {"type":"BearerAuthenticator","api_token":"{{ config['credentials']['api_key'] }}"}}
    });
    // `auth_method` is itself a secret reference, so the compile-time config does not hold it.
    let (source, mut pipeline) = nested_documents(
        selective,
        &["credentials.api_key", "credentials.auth_method"],
    );
    pipeline["config"]["credentials"] = json!({});
    assert!(compile(&source, &pipeline).is_err());
}

#[test]
fn a_secret_leaf_and_a_literal_at_the_same_path_collide_before_any_effect() {
    let (source, mut pipeline) = nested_documents(nested_grant(), NESTED_GRANT_SECRETS);
    pipeline["config"]["credentials"]["client_secret"] = "literal".into();
    assert!(matches!(
        compile(&source, &pipeline),
        Err(ExecutionError::Collision)
    ));
    // A literal where the path needs an object.
    let (source, mut pipeline) = nested_documents(nested_grant(), NESTED_GRANT_SECRETS);
    pipeline["config"]["credentials"] = json!("flat");
    assert!(matches!(
        compile(&source, &pipeline),
        Err(ExecutionError::Collision)
    ));
}

/// What a pipeline run would accept: the manifest audit `load` applies, then compilation.
fn accepted(source: &Value, pipeline: &Value) -> bool {
    let config = pipeline["config"].as_object().unwrap();
    let secrets = crate::secret_paths::key_set_of(pipeline["secrets"].as_object().unwrap());
    crate::manifest::audit(source, "", config, &secrets).is_ok()
        && compile(source, pipeline).is_ok()
}

/// The places a template can sit, each with the way to put one there.
type Place = fn(&mut Value, &str);
fn places() -> [(&'static str, Place); 8] {
    [
        ("path", |source, t| {
            source["streams"][0]["retriever"]["requester"]["path"] = t.into()
        }),
        ("url_base", |source, t| {
            source["streams"][0]["retriever"]["requester"]["url_base"] =
                format!("https://api.example.invalid/{t}/").into()
        }),
        ("request_parameters", |source, t| {
            source["streams"][0]["retriever"]["requester"]["request_parameters"] = json!({"q": t})
        }),
        ("request_headers", |source, t| {
            source["streams"][0]["retriever"]["requester"]["request_headers"] = json!({"X-Leak": t})
        }),
        ("request_body_json", |source, t| {
            source["streams"][0]["retriever"]["requester"]["request_body_json"] = json!({"q": t})
        }),
        ("request_body_data", |source, t| {
            source["streams"][0]["retriever"]["requester"]["request_body_data"] = json!({"q": t})
        }),
        ("paginator cursor_value", |source, t| {
            source["streams"][0]["retriever"]["paginator"] = json!({
                "type":"DefaultPaginator",
                "pagination_strategy":{"type":"CursorPagination","cursor_value":t},
                "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"c"}
            })
        }),
        ("AddFields value", |source, t| {
            source["streams"][0]["transformations"] = json!([
                {"type":"AddFields","fields":[{"type":"AddedFieldDefinition","path":["leak"],"value":t}]}
            ])
        }),
    ]
}

/// A secret leaf of an object field must be refused wherever a single-field secret is: the
/// nested spelling of every template is judged exactly as its flat twin, in every place.
#[test]
fn a_nested_secret_leaf_is_refused_wherever_a_flat_secret_is() {
    let nested = [
        "{{ config['credentials']['client_secret'] }}",
        "{{ config[\"credentials\"][\"client_secret\"] }}",
        "{{ config.credentials.client_secret }}",
        "{{ config['credentials'].get('client_secret') }}",
        "prefix-{{ config['credentials']['client_secret'] }}-suffix",
    ];
    let flat = |text: &str| {
        text.replace("['credentials']['client_secret']", "['client_secret']")
            .replace("[\"credentials\"][\"client_secret\"]", "['client_secret']")
            .replace(
                "config.credentials.client_secret",
                "config['client_secret']",
            )
            .replace(
                "['credentials'].get('client_secret')",
                ".get('client_secret')",
            )
            .replace("config['credentials']", "config['client_secret']")
    };
    let mut refused = 0;
    for (place, apply) in places() {
        for template in nested {
            let (mut source, pipeline) =
                nested_documents(json!({"type":"NoAuth"}), &["credentials.client_secret"]);
            apply(&mut source, template);
            let nested_result = accepted(&source, &pipeline);

            let (mut source, mut pipeline) =
                documents(json!({"type":"NoAuth"}), &["client_secret"]);
            pipeline["config"]["tenant"] = "acme".into();
            apply(&mut source, &flat(template));
            let flat_result = accepted(&source, &pipeline);
            assert_eq!(
                nested_result, flat_result,
                "{place}: {template} is judged differently from its flat twin"
            );
            refused += usize::from(!nested_result);
        }
    }
    // The channels that must never carry a secret do refuse it: this is not a vacuous match.
    assert!(refused >= 2 * nested.len(), "{refused}");
}

/// The whole parent object is never a value a request can carry, in any place.
#[test]
fn the_whole_object_that_holds_a_secret_leaf_is_never_a_request_value() {
    for (place, apply) in places() {
        let (mut source, pipeline) =
            nested_documents(json!({"type":"NoAuth"}), &["credentials.client_secret"]);
        apply(&mut source, "{{ config['credentials'] }}");
        assert!(!accepted(&source, &pipeline), "{place}");
    }
}

/// A literal sibling shares the object with a secret leaf, so reading it where a secret may
/// not go is refused too (the object is secret-bearing as a whole).
#[test]
fn a_literal_sibling_of_a_secret_leaf_is_refused_where_a_secret_is() {
    for (place, apply) in places() {
        let sibling = "{{ config['credentials']['auth_method'] }}";
        let leaf = "{{ config['credentials']['client_secret'] }}";
        let (mut source, pipeline) =
            nested_documents(json!({"type":"NoAuth"}), &["credentials.client_secret"]);
        apply(&mut source, leaf);
        let leaf_ok = accepted(&source, &pipeline);
        let (mut source, pipeline) =
            nested_documents(json!({"type":"NoAuth"}), &["credentials.client_secret"]);
        apply(&mut source, sibling);
        assert_eq!(accepted(&source, &pipeline), leaf_ok, "{place}");
    }
}

#[test]
fn a_nested_secret_is_not_in_the_error_of_a_failed_run() {
    let (source, pipeline) = nested_documents(nested_grant(), NESTED_GRANT_SECRETS);
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    // The token endpoint refuses: the run fails without echoing any credential.
    let mut http = Http::new(
        &clock,
        vec![(400, json!({"error":"CANARY-credentials.client_secret"}))],
    );
    let (outcome, _) = run(&plan, &mut http, &clock, &Limits::default());
    let error = outcome.err().expect("the run fails");
    assert_clean(&format!("{error:?} {error}"));
}

fn refresh_on_401() -> Value {
    json!({
        "type":"DefaultErrorHandler","max_retries":2,
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[401],"action":"REFRESH_TOKEN_THEN_RETRY"}]
    })
}

#[test]
fn a_401_refreshes_the_token_and_retries_once_and_a_second_401_fails() {
    let (mut source, pipeline) = documents(refresh_grant(), GRANT_SECRETS);
    source["streams"][0]["retriever"]["requester"]["error_handler"] = refresh_on_401();
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![
            token("CANARY-ACCESS-1", json!(3600)),
            (401, json!({"errors":{"detail":"expired"}})),
            token("CANARY-ACCESS-2", json!(3600)),
            page(1),
        ],
    );
    let (outcome, sink) = run(&plan, &mut http, &clock, &Limits::default());
    let outcome = outcome.unwrap();
    assert_eq!(sink.0, vec![vec![json!({"id":1})]]);
    assert_eq!(
        http.authorization(),
        [
            None,
            Some("Bearer CANARY-ACCESS-1"),
            None,
            Some("Bearer CANARY-ACCESS-2")
        ]
    );
    assert_clean(&serde_json::to_string(&outcome.report).unwrap());
    // A second 401 after the refresh is not retried again: the run fails.
    let mut http = Http::new(
        &clock,
        vec![
            token("CANARY-ACCESS-1", json!(3600)),
            (401, json!({})),
            token("CANARY-ACCESS-2", json!(3600)),
            (401, json!({})),
            token("CANARY-ACCESS-3", json!(3600)),
            page(1),
        ],
    );
    let (outcome, _) = run(&plan, &mut http, &clock, &Limits::default());
    assert!(outcome.is_err());
    assert_eq!(http.sent.len(), 4, "one refresh only");
}

#[test]
fn refresh_then_retry_needs_a_token_to_refresh() {
    // A static credential has nothing to refresh: the filter is refused at compilation.
    let (mut source, pipeline) = documents(
        json!({"type":"BearerAuthenticator","api_token":"{{ config['api_token'] }}"}),
        &["api_token"],
    );
    source["streams"][0]["retriever"]["requester"]["error_handler"] = refresh_on_401();
    assert!(compile(&source, &pipeline).is_err());
}

#[test]
fn oauth_password_grant_posts_the_extras_and_never_leaks_the_credentials() {
    let auth = json!({
        "type":"OAuthAuthenticator",
        "grant_type":"password",
        "client_id":"{{ config['client_id'] }}",
        "client_secret":"{{ config['client_secret'] }}",
        "token_refresh_endpoint":"https://auth.example.invalid/token",
        "refresh_request_body":{"username":"{{ config['tenant'] }}","password":"{{ config['password'] }}"}
    });
    let plan = plan(auth.clone(), &["client_id", "client_secret", "password"]);
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![token("CANARY-ACCESS-1", json!(3600)), page(1)]);
    let (outcome, sink) = run(&plan, &mut http, &clock, &Limits::default());
    let outcome = outcome.unwrap();
    assert_eq!(sink.0, vec![vec![json!({"id":1})]]);
    assert_eq!(
        http.form(0),
        [
            ("grant_type", "password"),
            ("client_id", "CANARY-client_id"),
            ("client_secret", "CANARY-client_secret"),
            ("password", "CANARY-password"),
            ("username", "acme"),
        ]
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
    );
    assert_eq!(http.authorization(), [None, Some("Bearer CANARY-ACCESS-1")]);
    assert_clean(&serde_json::to_string(&outcome.report).unwrap());
    // Other grants stay outside the subset.
    let mut other = auth;
    other["grant_type"] = json!("authorization_code");
    let (source, pipeline) = documents(other, &["client_id", "client_secret", "password"]);
    assert!(compile(&source, &pipeline).is_err());
}

#[path = "tests/rotation.rs"]
mod rotation;
#[path = "tests/sharing.rs"]
mod sharing;

#[test]
fn auth_http_context_retains_policy_status_and_actual_attempts() {
    use crate::execution::{SourceHttpAction as Action, SourceHttpFailureCategory as Category};
    let plan = plan(refresh_grant(), GRANT_SECRETS);
    for (status, action, category, retried) in [
        (400, Action::Fail, Category::SystemError, false),
        (401, Action::Fail, Category::ConfigError, false),
        (403, Action::Fail, Category::ConfigError, false),
        // Unlike ordinary source requests, auth does not retry a 408 or extension code.
        (408, Action::Fail, Category::SystemError, false),
        (600, Action::Fail, Category::SystemError, false),
        (429, Action::RateLimited, Category::TransientError, true),
        (501, Action::Retry, Category::TransientError, true),
        (503, Action::Retry, Category::TransientError, true),
    ] {
        let clock = TestClock::default();
        let mut http = Http::new(&clock, vec![(status, json!({"error":"CANARY-detail"})); 3]);
        let limits = Limits {
            retries: 2,
            ..Limits::default()
        };
        let (outcome, sink) = run(&plan, &mut http, &clock, &limits);
        let error = outcome.err().unwrap();
        assert_eq!(error.primary_error(), &ExecutionError::OAuthTokenEndpoint);
        let diagnostic = error.source_http_diagnostic().unwrap();
        assert_eq!(diagnostic.status, Some(status));
        assert_eq!(diagnostic.action, action);
        assert_eq!(diagnostic.category, category);
        assert_eq!(diagnostic.attempts, if retried { 3 } else { 1 });
        assert_eq!(diagnostic.retry_exhausted, retried);
        assert!(diagnostic.stop_reason.is_some());
        assert!(diagnostic.is_valid());
        assert_eq!(http.sent.len(), diagnostic.attempts as usize);
        assert!(sink.0.is_empty());
        assert_clean(&format!(
            "{error} {error:?} {}",
            serde_json::to_string(&error).unwrap()
        ));
    }
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![]);
    let (outcome, _) = run(
        &plan,
        &mut http,
        &clock,
        &Limits {
            retries: 2,
            ..Limits::default()
        },
    );
    let error = outcome.err().unwrap();
    assert_eq!(error.primary_error(), &ExecutionError::OAuthTokenEndpoint);
    let diagnostic = error.source_http_diagnostic().unwrap();
    assert_eq!(
        (
            diagnostic.status,
            diagnostic.attempts,
            diagnostic.retry_exhausted
        ),
        (None, 3, true)
    );
    assert!(diagnostic.is_valid());
}

#[test]
fn auth_recovery_discards_prior_endpoint_context() {
    let plan = plan(refresh_grant(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![
            (503, json!({"error":"CANARY-detail"})),
            token("CANARY-ACCESS-1", json!(3600)),
            (403, json!({"error":"CANARY-resource"})),
        ],
    );
    let (outcome, _) = run(&plan, &mut http, &clock, &Limits::default());
    let error = outcome.err().unwrap();
    let diagnostic = error.source_http_diagnostic().unwrap();
    assert_eq!((diagnostic.status, diagnostic.attempts), (Some(403), 1));
    assert!(diagnostic.stop_reason.is_none());
    assert!(!diagnostic.retry_exhausted);
    assert_eq!(http.sent.len(), 3);
    assert_clean(&error.to_string());
}

#[test]
fn auth_request_budget_stops_with_preceding_failure_and_no_extra_send() {
    let plan = plan(refresh_grant(), GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![(429, json!({"error":"CANARY-detail"})); 3]);
    let (outcome, _) = run(
        &plan,
        &mut http,
        &clock,
        &Limits {
            requests: 1,
            ..Limits::default()
        },
    );
    let error = outcome.err().unwrap();
    assert_eq!(error.primary_error(), &ExecutionError::Budget);
    let diagnostic = error.source_http_diagnostic().unwrap();
    assert_eq!((diagnostic.status, diagnostic.attempts), (Some(429), 1));
    assert!(!diagnostic.retry_exhausted);
    assert_eq!(http.sent.len(), 1);
}

#[test]
fn auth_final_response_replaces_earlier_retry_context() {
    use crate::execution::{SourceHttpAction, SourceHttpStopReason};
    let plan = plan(refresh_grant(), GRANT_SECRETS);
    for (last, expected_error, action, reason) in [
        (
            (401, json!({"error":"CANARY-refusal"})),
            ExecutionError::OAuthTokenEndpoint,
            SourceHttpAction::Fail,
            SourceHttpStopReason::OAuthTokenEndpoint,
        ),
        (
            (200, json!({"other":"CANARY-missing"})),
            ExecutionError::OAuthTokenMissing,
            SourceHttpAction::Success,
            SourceHttpStopReason::OAuthTokenMissing,
        ),
    ] {
        let status = last.0;
        let clock = TestClock::default();
        let mut http = Http::new(&clock, vec![(503, json!({"error":"CANARY-busy"})), last]);
        let (outcome, sink) = run(&plan, &mut http, &clock, &Limits::default());
        let error = outcome.err().unwrap();
        assert_eq!(error.primary_error(), &expected_error);
        let diagnostic = error.source_http_diagnostic().unwrap();
        assert_eq!((diagnostic.status, diagnostic.attempts), (Some(status), 2));
        assert_eq!(diagnostic.action, action);
        assert_eq!(diagnostic.stop_reason, Some(reason));
        assert!(!diagnostic.retry_exhausted);
        assert!(diagnostic.is_valid());
        assert_eq!(http.sent.len(), 2);
        assert!(sink.0.is_empty());
        assert_clean(&format!(
            "{error} {}",
            serde_json::to_string(&error).unwrap()
        ));
    }
}

#[test]
fn auth_response_budget_prefers_current_status_and_plain_budget_keeps_prior_failure() {
    struct BudgetPort {
        inner: Http,
        fail_at: usize,
        error: ExecutionError,
    }
    impl HttpPort for BudgetPort {
        fn send(
            &mut self,
            request: &HttpRequest,
            max_bytes: usize,
            timeout: Duration,
        ) -> Result<HttpResponse> {
            let response = self.inner.send(request, max_bytes, timeout);
            if self.inner.sent.len() == self.fail_at {
                Err(self.error.clone())
            } else {
                response
            }
        }
    }
    let plan = plan(refresh_grant(), GRANT_SECRETS);
    for (fail_at, adapter_error, expected_status, expected_attempts) in [
        (
            2,
            ExecutionError::HttpResponseBudget { status: 200 },
            Some(200),
            2,
        ),
        (
            2,
            ExecutionError::HttpResponseBudget { status: 401 },
            Some(401),
            2,
        ),
        (2, ExecutionError::Budget, Some(503), 1),
        (1, ExecutionError::Budget, None, 0),
    ] {
        let clock = TestClock::default();
        let mut http = BudgetPort {
            inner: Http::new(
                &clock,
                vec![
                    (503, json!({"error":"CANARY-busy"})),
                    token("CANARY-access", json!(3600)),
                ],
            ),
            fail_at,
            error: adapter_error,
        };
        let mut sink = Sink::default();
        let error = plan
            .execute(
                &mut http,
                &mut Secrets::default(),
                &mut clock.clone(),
                &mut sink,
                &Limits::default(),
                Mode::Extract,
                &BTreeMap::new(),
            )
            .err()
            .unwrap();
        assert_eq!(error.primary_error(), &ExecutionError::Budget);
        if let Some(status) = expected_status {
            let diagnostic = error.source_http_diagnostic().unwrap();
            assert_eq!(
                (diagnostic.status, diagnostic.attempts),
                (Some(status), expected_attempts)
            );
            assert_eq!(
                diagnostic.stop_reason,
                Some(crate::execution::SourceHttpStopReason::Budget)
            );
            assert!(!diagnostic.retry_exhausted);
            assert!(diagnostic.is_valid());
        } else {
            assert!(error.source_http_diagnostic().is_none());
        }
        assert_eq!(http.inner.sent.len(), fail_at);
        assert!(sink.0.is_empty());
        assert_clean(&format!(
            "{error} {}",
            serde_json::to_string(&error).unwrap()
        ));
    }
}

#[test]
fn a_successful_oauth_exchange_at_the_byte_limit_stops_without_waiting_on_itself() {
    struct AdvancingClock(Cell<u64>);
    impl Clock for AdvancingClock {
        fn now(&self) -> DateTime<Utc> {
            DateTime::from_timestamp(BASE, 0).unwrap()
        }
        fn elapsed(&self) -> Duration {
            let tick = self.0.get();
            self.0.set(tick + 1);
            Duration::from_millis(tick)
        }
        fn sleep(&mut self, _: Duration) {
            panic!("no retry should sleep");
        }
    }
    let plan = plan(refresh_grant(), GRANT_SECRETS);
    let fixture_clock = TestClock::default();
    let reply = token("CANARY-ACCESS-1", json!(3600));
    let exact_bytes = serde_json::to_vec(&reply.1).unwrap().len();
    let mut http = Http::new(&fixture_clock, vec![reply, page(1)]);
    let mut clock = AdvancingClock(Cell::new(0));
    let error = plan
        .execute(
            &mut http,
            &mut Secrets::default(),
            &mut clock,
            &mut Sink::default(),
            &Limits {
                total_bytes: exact_bytes,
                elapsed: Duration::from_millis(100),
                ..Limits::default()
            },
            Mode::Extract,
            &BTreeMap::new(),
        )
        .err()
        .unwrap();
    assert_eq!(error, ExecutionError::Budget);
    assert_eq!(http.sent.len(), 1);
    assert!(
        clock.0.get() < 20,
        "the completed token request must not leave a pending reservation"
    );
}

#[test]
fn a_pin_may_name_the_project_by_number_when_the_reference_names_it_by_id() {
    let reference = "projects/test-project/secrets/key/versions/latest";
    assert!(validate_pin(reference, "projects/12345/secrets/key/versions/7").is_ok());
    assert!(validate_pin(reference, "projects/12345/secrets/other/versions/7").is_err());
    assert!(
        validate_pin(
            "projects/12345/secrets/key/versions/latest",
            "projects/test-project/secrets/key/versions/7"
        )
        .is_err(),
        "a numeric reference never accepts a different project spelling"
    );
    assert!(
        validate_pin(
            "projects/test-project/secrets/key/versions/7",
            "projects/12345/secrets/key/versions/8"
        )
        .is_err(),
        "a pinned reference still requires its own version"
    );
    assert!(
        validate_pin(
            "projects/test-project/secrets/key/versions/7",
            "projects/12345/secrets/key/versions/7"
        )
        .is_ok()
    );
}

#[path = "tests/classification.rs"]
mod classification;
#[path = "tests/token_wait.rs"]
mod token_wait;
