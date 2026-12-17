//! The REST catalog client against a scripted HTTP port: request shapes, authentication, prefix
//! rules, refusals and the canary rule. Every reply is scripted; nothing leaves the process.
use runnel_iceberg::rest::{
    BasicCredentials, BearerToken, CatalogHttpPort, CatalogHttpResponse, CatalogMethod, NoAuth,
    OAuth2ClientCredentials, RestCatalog, StaticBearer,
};
use runnel_iceberg::{CatalogError, ClientAuth};
use serde_json::{Value, json};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const BASE: &str = "https://catalog.example.com/api/catalog";
const TIMEOUT: Duration = Duration::from_secs(30);
const TOKEN_URL_FORM: &str = "application/x-www-form-urlencoded";

/// One request the scripted port received.
#[derive(Clone, Debug, PartialEq)]
struct Sent {
    method: CatalogMethod,
    url: String,
    token: Option<String>,
    /// The id and secret of an HTTP Basic request, when the port was asked to send one.
    basic: Option<(String, String)>,
    content_type: String,
    body: Option<String>,
}

/// A scripted port: replies are served in order, and every request is recorded. The handles are
/// shared, so a test keeps a copy after the catalog takes ownership of one.
#[derive(Clone, Default)]
struct Wire {
    replies: Rc<RefCell<VecDeque<CatalogHttpResponse>>>,
    sent: Rc<RefCell<Vec<Sent>>>,
}

impl Wire {
    fn new(replies: Vec<CatalogHttpResponse>) -> Self {
        Self {
            replies: Rc::new(RefCell::new(replies.into())),
            sent: Rc::default(),
        }
    }

    fn sent(&self) -> Vec<Sent> {
        self.sent.borrow().clone()
    }
}

impl CatalogHttpPort for Wire {
    fn send(
        &mut self,
        method: CatalogMethod,
        url: &str,
        token: Option<&BearerToken>,
        body: Option<Vec<u8>>,
        content_type: &str,
        _timeout: Duration,
    ) -> Result<CatalogHttpResponse, CatalogError> {
        self.sent.borrow_mut().push(Sent {
            method,
            url: url.to_owned(),
            token: token.map(|token| token.expose().to_owned()),
            basic: None,
            content_type: content_type.to_owned(),
            body: body.map(|bytes| String::from_utf8(bytes).unwrap()),
        });
        self.replies
            .borrow_mut()
            .pop_front()
            .ok_or(CatalogError::Transport)
    }

    fn send_basic(
        &mut self,
        url: &str,
        credentials: &BasicCredentials,
        body: Vec<u8>,
        content_type: &str,
        _timeout: Duration,
    ) -> Result<CatalogHttpResponse, CatalogError> {
        self.sent.borrow_mut().push(Sent {
            method: CatalogMethod::Post,
            url: url.to_owned(),
            token: None,
            basic: Some((
                credentials.expose_id().to_owned(),
                credentials.expose_secret().to_owned(),
            )),
            content_type: content_type.to_owned(),
            body: Some(String::from_utf8(body).unwrap()),
        });
        self.replies
            .borrow_mut()
            .pop_front()
            .ok_or(CatalogError::Transport)
    }
}

fn reply(status: u16, body: Value) -> CatalogHttpResponse {
    CatalogHttpResponse {
        status,
        body: serde_json::to_vec(&body).unwrap(),
    }
}

fn raw(status: u16, body: &str) -> CatalogHttpResponse {
    CatalogHttpResponse {
        status,
        body: body.as_bytes().to_vec(),
    }
}

fn token_reply(access_token: &str, expires_in: Option<u64>) -> CatalogHttpResponse {
    let mut body = json!({"access_token": access_token, "token_type": "bearer"});
    if let Some(seconds) = expires_in {
        body["expires_in"] = json!(seconds);
    }
    reply(200, body)
}

fn table_found() -> CatalogHttpResponse {
    reply(
        200,
        json!({"metadata-location": "s3://lake/records/metadata/1.json", "metadata": {"format-version": 2}}),
    )
}

/// The clock the tests move by hand. The OAuth2 authentication reads it through `with_clock`.
#[derive(Clone)]
struct Clock {
    base: Instant,
    now: Arc<Mutex<Instant>>,
}

impl Clock {
    fn new() -> Self {
        let base = Instant::now();
        Self {
            base,
            now: Arc::new(Mutex::new(base)),
        }
    }
    fn set(&self, seconds: u64) {
        *self.now.lock().unwrap() = self.base + Duration::from_secs(seconds);
    }
    fn reader(&self) -> impl Fn() -> Instant + Send + 'static {
        let shared = self.now.clone();
        move || *shared.lock().unwrap()
    }
}

/// The namespace URL the catalog built after its configuration reply.
fn namespace_url_after(config: Value) -> Result<String, CatalogError> {
    let wire = Wire::new(vec![reply(200, config), reply(200, json!({}))]);
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), NoAuth)?;
    catalog.ensure_namespace("raw", TIMEOUT)?;
    Ok(wire.sent()[1].url.clone())
}

#[test]
fn rest_catalog_bearer_and_no_auth() {
    // No authentication: the catalog gets no bearer on any call, and the config URL has no query.
    let wire = Wire::new(vec![reply(200, json!({})), reply(200, json!({}))]);
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), NoAuth).unwrap();
    catalog.ensure_namespace("raw", TIMEOUT).unwrap();
    let sent = wire.sent();
    assert_eq!(sent.len(), 2);
    assert!(sent.iter().all(|request| request.token.is_none()));
    assert_eq!(sent[0].url, format!("{BASE}/v1/config"));
    assert_eq!(sent[1].url, format!("{BASE}/v1/namespaces"));
    assert_eq!(sent[1].content_type, "application/json");
    let body: Value = serde_json::from_str(sent[1].body.as_deref().unwrap()).unwrap();
    assert_eq!(body, json!({"namespace": ["raw"], "properties": {}}));

    // A static bearer: the same token on every call, the warehouse in the config query.
    let token = BearerToken::new("abc.DEF-1_2~3+4/5=6").unwrap();
    let wire = Wire::new(vec![
        reply(200, json!({})),
        reply(200, json!({})),
        reply(404, json!({})),
    ]);
    let mut catalog = RestCatalog::new(
        BASE,
        Some("bl://projects/p/catalogs/c"),
        wire.clone(),
        StaticBearer::new(token),
    )
    .unwrap();
    catalog.ensure_namespace("raw", TIMEOUT).unwrap();
    assert_eq!(catalog.load_table("raw", "records", TIMEOUT), Ok(None));
    let sent = wire.sent();
    assert_eq!(sent.len(), 3);
    assert!(
        sent.iter()
            .all(|request| request.token.as_deref() == Some("abc.DEF-1_2~3+4/5=6"))
    );
    assert_eq!(
        sent[0].url,
        format!("{BASE}/v1/config?warehouse=bl%3A%2F%2Fprojects%2Fp%2Fcatalogs%2Fc")
    );

    // A static bearer is never retried: a 401 is one request and an Unauthorized result.
    let wire = Wire::new(vec![reply(200, json!({})), reply(401, json!({}))]);
    let mut catalog = RestCatalog::new(
        BASE,
        None,
        wire.clone(),
        StaticBearer::new(BearerToken::new("static-token").unwrap()),
    )
    .unwrap();
    assert_eq!(
        catalog.load_table("raw", "records", TIMEOUT),
        Err(CatalogError::Unauthorized)
    );
    assert_eq!(wire.sent().len(), 2);
}

#[test]
fn rest_catalog_oauth2_form_cache_and_refresh() {
    // Golden form with a scope: values percent-encoded, the default token URL under the base.
    let scoped = OAuth2ClientCredentials::new(
        "runnel-client",
        "s3cr+t/=",
        Some("PRINCIPAL_ROLE:ALL".into()),
        None,
    )
    .unwrap();
    let wire = Wire::new(vec![
        token_reply("tok-1", Some(3600)),
        reply(200, json!({})),
        reply(200, json!({})),
    ]);
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), scoped).unwrap();
    catalog.ensure_namespace("raw", TIMEOUT).unwrap();
    let sent = wire.sent();
    assert_eq!(sent[0].url, format!("{BASE}/v1/oauth/tokens"));
    assert_eq!(sent[0].content_type, TOKEN_URL_FORM);
    assert_eq!(sent[0].token, None);
    assert_eq!(
        sent[0].body.as_deref(),
        Some(
            "grant_type=client_credentials&client_id=runnel-client&client_secret=s3cr%2Bt%2F%3D&scope=PRINCIPAL_ROLE%3AALL"
        )
    );
    assert_eq!(sent[1].token.as_deref(), Some("tok-1"));
    assert_eq!(sent[2].token.as_deref(), Some("tok-1"));

    // Golden form without a scope, and with an explicit token URL that is not under the base.
    let unscoped = OAuth2ClientCredentials::new("runnel-client", "s3cr+t/=", None, None).unwrap();
    let wire = Wire::new(vec![
        token_reply("tok-1", Some(3600)),
        reply(200, json!({})),
        reply(200, json!({})),
    ]);
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), unscoped).unwrap();
    catalog.ensure_namespace("raw", TIMEOUT).unwrap();
    assert_eq!(
        wire.sent()[0].body.as_deref(),
        Some("grant_type=client_credentials&client_id=runnel-client&client_secret=s3cr%2Bt%2F%3D")
    );
    let elsewhere = OAuth2ClientCredentials::new(
        "runnel-client",
        "s3cr+t/=",
        None,
        Some("https://auth.example.com/token".into()),
    )
    .unwrap();
    let wire = Wire::new(vec![
        token_reply("tok-1", Some(3600)),
        reply(200, json!({})),
        reply(200, json!({})),
    ]);
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), elsewhere).unwrap();
    catalog.ensure_namespace("raw", TIMEOUT).unwrap();
    assert_eq!(wire.sent()[0].url, "https://auth.example.com/token");

    // The token is cached across calls: one token request for several API calls.
    let wire = Wire::new(vec![
        token_reply("tok-1", Some(3600)),
        reply(200, json!({})),
        reply(200, json!({})),
        reply(404, json!({})),
    ]);
    let auth = OAuth2ClientCredentials::new("runnel-client", "s3cr+t/=", None, None).unwrap();
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), auth).unwrap();
    catalog.ensure_namespace("raw", TIMEOUT).unwrap();
    assert_eq!(catalog.load_table("raw", "records", TIMEOUT), Ok(None));
    let token_requests = wire
        .sent()
        .iter()
        .filter(|request| request.url.ends_with("/v1/oauth/tokens"))
        .count();
    assert_eq!(token_requests, 1);
}

/// With `client_auth: basic` the id and secret travel as HTTP Basic authentication, raw and not
/// form-encoded, and the form body carries neither of them; the scope stays in the form.
#[test]
fn rest_catalog_oauth2_basic_client_auth_leaves_the_credentials_out_of_the_form() {
    let auth =
        OAuth2ClientCredentials::new("runnel-client", "s3cr+t/=", Some("all-apis".into()), None)
            .unwrap()
            .with_client_auth(ClientAuth::Basic);
    let wire = Wire::new(vec![
        token_reply("tok-1", Some(3600)),
        reply(200, json!({})),
        reply(200, json!({})),
    ]);
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), auth).unwrap();
    catalog.ensure_namespace("raw", TIMEOUT).unwrap();
    let sent = wire.sent();
    assert_eq!(sent[0].url, format!("{BASE}/v1/oauth/tokens"));
    assert_eq!(sent[0].content_type, TOKEN_URL_FORM);
    assert_eq!(sent[0].token, None);
    assert_eq!(
        sent[0].basic,
        Some(("runnel-client".to_owned(), "s3cr+t/=".to_owned()))
    );
    assert_eq!(
        sent[0].body.as_deref(),
        Some("grant_type=client_credentials&scope=all-apis")
    );
    // The catalog calls carry the bearer and no Basic credentials.
    assert_eq!(sent[1].token.as_deref(), Some("tok-1"));
    assert_eq!(sent[1].basic, None);
}

/// The default client auth is unchanged: the credentials are in the form, none as Basic.
#[test]
fn rest_catalog_oauth2_body_client_auth_is_the_default() {
    let auth = OAuth2ClientCredentials::new("runnel-client", "s3cr+t/=", None, None).unwrap();
    // The token, the configuration read (no prefix is set), then the namespace.
    let wire = Wire::new(vec![
        token_reply("tok-1", Some(3600)),
        reply(200, json!({})),
        reply(200, json!({})),
    ]);
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), auth).unwrap();
    catalog.ensure_namespace("raw", TIMEOUT).unwrap();
    assert_eq!(wire.sent()[0].basic, None);
    assert!(
        wire.sent()[0]
            .body
            .as_deref()
            .unwrap()
            .contains("client_secret=")
    );
}

/// A client id with a colon cannot be sent as Basic (the user name would end early), so the token
/// fetch fails as a credential error, before any request.
#[test]
fn rest_catalog_oauth2_basic_refuses_a_client_id_with_a_colon() {
    let auth = OAuth2ClientCredentials::new("run:nel", "secret", None, None)
        .unwrap()
        .with_client_auth(ClientAuth::Basic);
    let wire = Wire::new(vec![]);
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), auth).unwrap();
    assert!(catalog.ensure_namespace("raw", TIMEOUT).is_err());
    assert!(wire.sent().is_empty());
}

#[test]
fn rest_catalog_oauth2_refetches_after_expiry_by_the_injected_clock() {
    // expires_in 3600 is cached until 60 seconds before expiry: at 3539 s the first token serves,
    // and at 3541 s a second token is fetched.
    let clock = Clock::new();
    let auth = OAuth2ClientCredentials::new("runnel-client", "s3cr+t/=", None, None)
        .unwrap()
        .with_clock(clock.reader());
    let wire = Wire::new(vec![
        token_reply("tok-1", Some(3600)),
        reply(200, json!({})),
        reply(404, json!({})),
        reply(404, json!({})),
        token_reply("tok-2", Some(3600)),
        reply(404, json!({})),
    ]);
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), auth).unwrap();
    clock.set(0);
    assert_eq!(catalog.load_table("raw", "records", TIMEOUT), Ok(None));
    clock.set(3539);
    assert_eq!(catalog.load_table("raw", "records", TIMEOUT), Ok(None));
    clock.set(3541);
    assert_eq!(catalog.load_table("raw", "records", TIMEOUT), Ok(None));
    let sent = wire.sent();
    let token_posts: Vec<&Sent> = sent
        .iter()
        .filter(|request| request.url.ends_with("/v1/oauth/tokens"))
        .collect();
    assert_eq!(token_posts.len(), 2);
    assert_eq!(sent[2].token.as_deref(), Some("tok-1"));
    assert_eq!(sent[3].token.as_deref(), Some("tok-1"));
    assert_eq!(sent[5].token.as_deref(), Some("tok-2"));
}

#[test]
fn rest_catalog_oauth2_default_lifetime_is_300_seconds() {
    // No expires_in: the token is cached for 240 seconds (300 less the 60 second margin).
    let clock = Clock::new();
    let auth = OAuth2ClientCredentials::new("runnel-client", "s3cr+t/=", None, None)
        .unwrap()
        .with_clock(clock.reader());
    let wire = Wire::new(vec![
        token_reply("tok-1", None),
        reply(200, json!({})),
        reply(404, json!({})),
        reply(404, json!({})),
        token_reply("tok-2", None),
        reply(404, json!({})),
    ]);
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), auth).unwrap();
    clock.set(0);
    assert_eq!(catalog.load_table("raw", "records", TIMEOUT), Ok(None));
    clock.set(239);
    assert_eq!(catalog.load_table("raw", "records", TIMEOUT), Ok(None));
    clock.set(240);
    assert_eq!(catalog.load_table("raw", "records", TIMEOUT), Ok(None));
    let token_posts = wire
        .sent()
        .iter()
        .filter(|request| request.url.ends_with("/v1/oauth/tokens"))
        .count();
    assert_eq!(token_posts, 2);
}

#[test]
fn a_catalog_that_refuses_the_token_twice_says_its_one_retry_with_step_and_class_and_no_text() {
    let auth = OAuth2ClientCredentials::new("runnel-client", "s3cr+t/=", None, None).unwrap();
    let wire = Wire::new(vec![
        token_reply("tok-1", Some(3600)),
        reply(200, json!({})),
        reply(401, json!({"error": "secret-catalog-text"})),
        token_reply("tok-2", Some(3600)),
        reply(401, json!({"error": "secret-catalog-text"})),
    ]);
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), auth).unwrap();
    let (result, events) = runnel_core::object_failure::capture(|| {
        catalog.load_table("secret-namespace", "secret-table", TIMEOUT)
    });
    assert_eq!(result, Err(CatalogError::Unauthorized));
    assert_eq!(events.len(), 1, "{events:?}");
    let event = &events[0];
    assert_eq!(event["severity"], "WARNING");
    assert_eq!(event["message"], "runnel_destination_retry");
    assert_eq!(event["component"], "iceberg");
    assert_eq!(event["step"], "catalog_request");
    assert_eq!(event["reason"], "unauthenticated");
    assert_eq!(event["attempt"], 1);
    assert_eq!(event["max_attempts"], 2);
    let line = event.to_string();
    for text in [
        "secret-namespace",
        "secret-table",
        "secret-catalog-text",
        "tok-1",
        "tok-2",
        "s3cr+t",
        "catalog.example.com",
    ] {
        assert!(!line.contains(text), "{line}");
    }
}

#[test]
fn rest_catalog_oauth2_refetches_once_after_a_401_then_refuses() {
    // A 401 invalidates the token, the request is sent once more with a new token, and it succeeds.
    let auth = OAuth2ClientCredentials::new("runnel-client", "s3cr+t/=", None, None).unwrap();
    let wire = Wire::new(vec![
        token_reply("tok-1", Some(3600)),
        reply(200, json!({})),
        reply(401, json!({})),
        token_reply("tok-2", Some(3600)),
        table_found(),
    ]);
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), auth).unwrap();
    let table = catalog
        .load_table("raw", "records", TIMEOUT)
        .unwrap()
        .expect("table after refresh");
    assert_eq!(table.metadata["format-version"], 2);
    let sent = wire.sent();
    assert_eq!(sent.len(), 5);
    assert_eq!(sent[2].token.as_deref(), Some("tok-1"));
    assert_eq!(sent[4].token.as_deref(), Some("tok-2"));

    // A second 401 after the refresh is Unauthorized, with no third attempt.
    let auth = OAuth2ClientCredentials::new("runnel-client", "s3cr+t/=", None, None).unwrap();
    let wire = Wire::new(vec![
        token_reply("tok-1", Some(3600)),
        reply(200, json!({})),
        reply(401, json!({})),
        token_reply("tok-2", Some(3600)),
        reply(401, json!({})),
    ]);
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), auth).unwrap();
    assert_eq!(
        catalog.load_table("raw", "records", TIMEOUT),
        Err(CatalogError::Unauthorized)
    );
    assert_eq!(wire.sent().len(), 5);

    // A token endpoint that refuses the client is Credentials, and no API call is made.
    let auth = OAuth2ClientCredentials::new("runnel-client", "wrong", None, None).unwrap();
    let wire = Wire::new(vec![reply(401, json!({"error": "unauthorized_client"}))]);
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), auth).unwrap();
    assert_eq!(
        catalog.load_table("raw", "records", TIMEOUT),
        Err(CatalogError::Credentials)
    );
    assert_eq!(wire.sent().len(), 1);

    // A token type other than bearer, or a token with a space, is refused before any API call.
    let auth = OAuth2ClientCredentials::new("runnel-client", "s3cr+t/=", None, None).unwrap();
    let wire = Wire::new(vec![reply(
        200,
        json!({"access_token": "tok-1", "token_type": "mac"}),
    )]);
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), auth).unwrap();
    assert_eq!(
        catalog.load_table("raw", "records", TIMEOUT),
        Err(CatalogError::InvalidResponse)
    );
    let auth = OAuth2ClientCredentials::new("runnel-client", "s3cr+t/=", None, None).unwrap();
    let wire = Wire::new(vec![reply(
        200,
        json!({"access_token": "tok 1", "expires_in": 3600}),
    )]);
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), auth).unwrap();
    assert_eq!(
        catalog.load_table("raw", "records", TIMEOUT),
        Err(CatalogError::Credentials)
    );
    assert_eq!(wire.sent().len(), 1);
}

#[test]
fn rest_catalog_prefix_rules() {
    // overrides wins over defaults; defaults serve when overrides is absent or null; empty otherwise.
    assert_eq!(
        namespace_url_after(json!({
            "defaults": {"prefix": "d"},
            "overrides": {"prefix": "o/p"}
        })),
        Ok(format!("{BASE}/v1/o/p/namespaces"))
    );
    assert_eq!(
        namespace_url_after(json!({"defaults": {"prefix": "d-1"}})),
        Ok(format!("{BASE}/v1/d-1/namespaces"))
    );
    assert_eq!(
        namespace_url_after(json!({"overrides": {"prefix": null}, "defaults": {"prefix": "d_2"}})),
        Ok(format!("{BASE}/v1/d_2/namespaces"))
    );
    assert_eq!(
        namespace_url_after(json!({})),
        Ok(format!("{BASE}/v1/namespaces"))
    );

    // The warehouse is in the config query only when one is set.
    let wire = Wire::new(vec![reply(200, json!({}))]);
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), NoAuth).unwrap();
    catalog.prefix(TIMEOUT).unwrap();
    assert_eq!(wire.sent()[0].url, format!("{BASE}/v1/config"));
    let wire = Wire::new(vec![reply(200, json!({}))]);
    let mut catalog = RestCatalog::new(BASE, Some("lake house"), wire.clone(), NoAuth).unwrap();
    catalog.prefix(TIMEOUT).unwrap();
    assert_eq!(
        wire.sent()[0].url,
        format!("{BASE}/v1/config?warehouse=lake%20house")
    );

    // A prefix outside the allowed characters, or a prefix of the wrong type, is refused.
    assert_eq!(
        namespace_url_after(json!({"defaults": {"prefix": "a?b"}})),
        Err(CatalogError::InvalidResponse)
    );
    assert_eq!(
        namespace_url_after(json!({"overrides": {"prefix": "a b"}})),
        Err(CatalogError::InvalidResponse)
    );
    assert_eq!(
        namespace_url_after(json!({"overrides": {"prefix": 7}})),
        Err(CatalogError::InvalidResponse)
    );
}

/// A federated catalog names its warehouse in the prefix, with percent escapes and colons. They are
/// sent as they came; an escape that hides a dot, a control byte or a stray percent is refused.
#[test]
fn rest_catalog_prefix_takes_escapes_and_colons_but_not_hidden_dots() {
    let arn = "arn%3Aaws%3As3tables%3Aus-east-1%3A123456789012%3Abucket%2Fdata";
    assert_eq!(
        namespace_url_after(json!({"overrides": {"prefix": arn}})),
        Ok(format!("{BASE}/v1/{arn}/namespaces"))
    );
    assert_eq!(
        namespace_url_after(json!({"defaults": {"prefix": "a:b"}})),
        Ok(format!("{BASE}/v1/a:b/namespaces"))
    );
    for refused in [
        "a%2eb", "a%2Eb", "%2e%2e", "a..b", "a%", "a%4", "a%zz", "a%00b", "a%1fb", "a%7fb", "a%+1",
        "a#b",
    ] {
        assert_eq!(
            namespace_url_after(json!({"defaults": {"prefix": refused}})),
            Err(CatalogError::InvalidResponse),
            "{refused}"
        );
    }
}

/// A namespace of several levels is created level by level, outermost first, and every path carries
/// its levels joined by the unit separator written `%1F`, while every body carries a level array.
#[test]
fn rest_catalog_nested_namespaces_use_the_unit_separator() {
    let wire = Wire::new(vec![
        reply(200, json!({})),
        reply(200, json!({})),
        reply(409, json!({"error": {"message": "exists"}})),
        reply(200, json!({})),
        reply(404, json!({"error": {"message": "no table"}})),
        reply(
            200,
            json!({"metadata-location": "gs://b/t/metadata/1.json", "metadata": {}}),
        ),
    ]);
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), NoAuth).unwrap();
    catalog.ensure_namespace("area.sales.eu", TIMEOUT).unwrap();
    assert_eq!(
        catalog.load_table("area.sales.eu", "orders", TIMEOUT),
        Ok(None)
    );
    catalog
        .commit("area.sales.eu", "orders", Vec::new(), Vec::new(), TIMEOUT)
        .unwrap();
    let sent = wire.sent();
    assert_eq!(sent.len(), 6);
    let bodies: Vec<Value> = sent[1..4]
        .iter()
        .map(|request| serde_json::from_str(request.body.as_deref().unwrap()).unwrap())
        .collect();
    assert_eq!(
        bodies,
        [
            json!({"namespace": ["area"], "properties": {}}),
            json!({"namespace": ["area", "sales"], "properties": {}}),
            json!({"namespace": ["area", "sales", "eu"], "properties": {}}),
        ]
    );
    assert!(
        sent[1..4]
            .iter()
            .all(|request| request.url == format!("{BASE}/v1/namespaces"))
    );
    assert_eq!(
        sent[4].url,
        format!("{BASE}/v1/namespaces/area%1Fsales%1Feu/tables/orders")
    );
    assert_eq!(sent[5].url, sent[4].url);
    let commit: Value = serde_json::from_str(sent[5].body.as_deref().unwrap()).unwrap();
    assert_eq!(
        commit["identifier"],
        json!({"namespace": ["area", "sales", "eu"], "name": "orders"})
    );

    // A namespace of one level is what it was: one request, the name in the path as it is.
    let wire = Wire::new(vec![reply(200, json!({})), reply(404, json!({}))]);
    let mut catalog = RestCatalog::new(BASE, None, wire.clone(), NoAuth).unwrap();
    assert_eq!(catalog.load_table("raw", "records", TIMEOUT), Ok(None));
    assert_eq!(
        wire.sent()[1].url,
        format!("{BASE}/v1/namespaces/raw/tables/records")
    );
}

/// An empty level, a stray dot, a character outside the identifier set or more than eight levels is
/// refused before any request, so no path or body is built from it.
#[test]
fn rest_catalog_refuses_a_malformed_nested_namespace_before_any_request() {
    let nine = ["l"; 9].join(".");
    let eight = ["l"; 8].join(".");
    for refused in [
        "",
        ".",
        "a.",
        ".a",
        "a..b",
        "a b",
        "a/b",
        "a%1Fb",
        "a\u{1f}b",
        nine.as_str(),
    ] {
        let wire = Wire::new(vec![reply(200, json!({}))]);
        let mut catalog = RestCatalog::new(BASE, None, wire.clone(), NoAuth).unwrap();
        assert_eq!(
            catalog.ensure_namespace(refused, TIMEOUT),
            Err(CatalogError::InvalidResponse),
            "{refused:?}"
        );
        assert_eq!(
            catalog.load_table(refused, "t", TIMEOUT),
            Err(CatalogError::InvalidResponse),
            "{refused:?}"
        );
        assert!(wire.sent().is_empty(), "{refused:?} reached the wire");
    }
    let wire = Wire::new(vec![reply(200, json!({})), reply(404, json!({}))]);
    let mut catalog = RestCatalog::new(BASE, None, wire, NoAuth).unwrap();
    assert_eq!(catalog.load_table(&eight, "t", TIMEOUT), Ok(None));
}

#[test]
fn rest_catalog_refusals_and_canaries() {
    // Base URI refusals: plain HTTP, userinfo, a query, a fragment, no host, a space.
    for base in [
        "http://catalog.example.com/api",
        "https://user@catalog.example.com/api",
        "https://catalog.example.com/api?x=1",
        "https://catalog.example.com/api#frag",
        "https://",
        "https:///api",
        "https://catalog.example.com/a b",
    ] {
        assert!(
            RestCatalog::new(base, None, Wire::default(), NoAuth).is_err(),
            "{base} must be refused"
        );
    }

    // Warehouse refusals: empty and oversize (over 2,048 bytes); exactly 2,048 is accepted.
    let long = "w".repeat(2049);
    let exact = "w".repeat(2048);
    assert!(RestCatalog::new(BASE, Some(""), Wire::default(), NoAuth).is_err());
    assert!(RestCatalog::new(BASE, Some(long.as_str()), Wire::default(), NoAuth).is_err());
    assert!(RestCatalog::new(BASE, Some(exact.as_str()), Wire::default(), NoAuth).is_ok());

    // OAuth2 refusals: a token URL that is not https, with userinfo or a query, and empty secrets.
    assert!(
        OAuth2ClientCredentials::new(
            "id",
            "secret",
            None,
            Some("http://auth.example.com/token".into())
        )
        .is_err()
    );
    assert!(
        OAuth2ClientCredentials::new(
            "id",
            "secret",
            None,
            Some("https://auth.example.com/token?x=1".into())
        )
        .is_err()
    );
    assert!(OAuth2ClientCredentials::new("", "secret", None, None).is_err());
    assert!(OAuth2ClientCredentials::new("id", "", None, None).is_err());
    assert!(OAuth2ClientCredentials::new("id", "secret", Some(String::new()), None).is_err());

    // Bearer refusals: empty, a space, a control byte, a quote, and over 8,192 bytes.
    let long_token = "t".repeat(8193);
    for bad in [
        "",
        "a b",
        "a\nb",
        "tok\u{7f}",
        "tok\"x",
        long_token.as_str(),
    ] {
        assert!(BearerToken::new(bad).is_err(), "{bad:?} must be refused");
    }
    assert!(BearerToken::new("t".repeat(8192)).is_ok());

    // Canaries: no client id, client secret or access token in any error, Debug output or URL.
    const CLIENT_ID: &str = "canary-client-id-41a7";
    const CLIENT_SECRET: &str = "canary-client-secret-93de";
    const ACCESS: &str = "canary-access-token-07bc";
    let canaries = [CLIENT_ID, CLIENT_SECRET, ACCESS];
    let auth =
        OAuth2ClientCredentials::new(CLIENT_ID, CLIENT_SECRET, Some("scope:canary".into()), None)
            .unwrap();
    assert!(!format!("{auth:?}").contains(CLIENT_ID));
    assert!(!format!("{auth:?}").contains(CLIENT_SECRET));
    let wire = Wire::new(vec![
        token_reply(ACCESS, Some(3600)),
        reply(500, json!({"echo": ACCESS})),
    ]);
    let mut catalog = RestCatalog::new(BASE, Some("lakehouse"), wire.clone(), auth).unwrap();
    let error = catalog.load_table("raw", "records", TIMEOUT).unwrap_err();
    let rendered = format!(
        "{error:?} {catalog:?} {:?} {:?}",
        BearerToken::new(ACCESS).unwrap(),
        CatalogHttpResponse {
            status: 200,
            body: ACCESS.as_bytes().to_vec(),
        }
    );
    for canary in canaries {
        assert!(!rendered.contains(canary), "canary in output: {rendered}");
    }
    for request in wire.sent() {
        for canary in [CLIENT_ID, CLIENT_SECRET, ACCESS] {
            // The form body carries the client id and secret by design; URLs never do.
            assert!(
                !request.url.contains(canary),
                "canary in URL {}",
                request.url
            );
        }
    }

    // A token endpoint that echoes the secret in a malformed reply: InvalidResponse, value-free.
    let auth = OAuth2ClientCredentials::new(CLIENT_ID, CLIENT_SECRET, None, None).unwrap();
    let echo = format!("{{\"access_token\": 5, \"echo\": \"{CLIENT_SECRET}\"}}");
    let wire = Wire::new(vec![raw(200, &echo)]);
    let mut catalog = RestCatalog::new(BASE, None, wire, auth).unwrap();
    let error = catalog.load_table("raw", "records", TIMEOUT).unwrap_err();
    assert_eq!(error, CatalogError::InvalidResponse);
    assert!(!format!("{error:?}").contains(CLIENT_SECRET));

    // A refused token endpoint that echoes the secret: Credentials, and the secret stays out.
    let auth = OAuth2ClientCredentials::new(CLIENT_ID, CLIENT_SECRET, None, None).unwrap();
    let wire = Wire::new(vec![raw(401, &echo)]);
    let mut catalog = RestCatalog::new(BASE, None, wire, auth).unwrap();
    let error = catalog.load_table("raw", "records", TIMEOUT).unwrap_err();
    assert_eq!(error, CatalogError::Credentials);
    assert!(!format!("{error:?}").contains(CLIENT_SECRET));
}

/// A catalog the document marks for loopback takes plain http on a loopback address, and only there:
/// the same endpoint rule the S3 destination applies. The URL rules of an https catalog stay.
#[test]
fn rest_catalog_loopback_endpoint_rules() {
    for base in [
        "http://127.0.0.1:8181/api/catalog",
        "http://localhost:8181/api/catalog",
        "http://[::1]:8181/api/catalog",
        "https://catalog.example.com/api/catalog",
    ] {
        assert!(
            RestCatalog::new_allowing_loopback(base, None, Wire::default(), NoAuth).is_ok(),
            "{base} must be accepted"
        );
    }
    for base in [
        // Not a loopback host, a port 80 or none, userinfo, a query, a fragment and a space.
        "http://catalog.example.com:8181/api",
        "http://127.0.0.1/api",
        "http://127.0.0.1:80/api",
        "http://127.0.0.1.example.com:8181/api",
        "http://user@127.0.0.1:8181/api",
        "http://127.0.0.1:8181/api?x=1",
        "http://127.0.0.1:8181/api#frag",
        "http://127.0.0.1:8181/a b",
        "ftp://127.0.0.1:8181/api",
    ] {
        assert!(
            RestCatalog::new_allowing_loopback(base, None, Wire::default(), NoAuth).is_err(),
            "{base} must be refused"
        );
    }
    // Without the switch, plain http stays refused even on a loopback address.
    assert!(RestCatalog::new("http://127.0.0.1:8181/api", None, Wire::default(), NoAuth).is_err());
}

#[test]
fn rest_catalog_loopback_http_catalog_sends_its_requests_to_the_loopback_url() {
    let wire = Wire::new(vec![reply(200, json!({})), table_found()]);
    let mut catalog = RestCatalog::new_allowing_loopback(
        "http://127.0.0.1:8181/api/catalog",
        None,
        wire.clone(),
        NoAuth,
    )
    .unwrap();
    catalog.load_table("raw", "t", TIMEOUT).unwrap();
    assert!(
        wire.sent()
            .iter()
            .all(|sent| sent.url.starts_with("http://127.0.0.1:8181/api/catalog/v1")),
        "{:?}",
        wire.sent()
    );
}

/// The token URL of an OAuth2 client follows the same rule as the catalog's endpoint.
#[test]
fn rest_catalog_loopback_token_url_rules() {
    let loopback = "http://127.0.0.1:8181/api/catalog/v1/oauth/tokens";
    assert!(
        OAuth2ClientCredentials::new_allowing_loopback("id", "secret", None, Some(loopback.into()))
            .is_ok()
    );
    assert!(OAuth2ClientCredentials::new("id", "secret", None, Some(loopback.into())).is_err());
    assert!(
        OAuth2ClientCredentials::new_allowing_loopback(
            "id",
            "secret",
            None,
            Some("http://auth.example.com:8181/token".into())
        )
        .is_err()
    );
}
