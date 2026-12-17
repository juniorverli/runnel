//! The provider-neutral Iceberg REST catalog client. The paths and bodies follow the Iceberg REST
//! specification: `GET /v1/config` returns the prefix every later path uses, and a table commit is
//! a single atomic request guarded by requirements. The HTTP transport and the authentication are
//! injected: production sends through the hardened builder in `runnel-http`, and tests script
//! both. A provider adapter supplies only its authentication (BigLake passes Google's token).
//!
//! Secrets (client id, client secret, bearer tokens) never reach an error, a `Debug` output or a
//! URL. Errors are the value-free variants of `CatalogError`.
use crate::catalog::{CatalogError, ClientAuth, CommitOutcome, IcebergCatalog, LoadedTable};
use reqwest::header::{CONTENT_TYPE, HeaderName, HeaderValue};
use runnel_core::file_download::StorageClass;
use runnel_core::object_failure;
use runnel_http::{HardenedOptions, hardened_blocking_client};
use serde_json::{Value, json};
use std::fmt;
use std::time::{Duration, Instant};

mod names;
use names::{NAMESPACE_SEPARATOR, namespace_levels, namespace_segment, prefix_from};

/// The component the catalog client names in the events it says.
const COMPONENT: &str = "iceberg";
/// The step of a catalog request that is sent again after the catalog refused its token.
const REQUEST_STEP: &str = "catalog_request";
const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
const MAX_REQUEST_BYTES: usize = 8 * 1024 * 1024;
const MAX_TOKEN_BYTES: usize = 8_192;
const MAX_WAREHOUSE_BYTES: usize = 2_048;
const MAX_SECRET_BYTES: usize = 4_096;
const MAX_HEADER_VALUE_BYTES: usize = 256;
/// A token is refetched this long before it expires, so no request leaves with a dying token.
const EXPIRY_MARGIN: Duration = Duration::from_secs(60);
/// The lifetime assumed when the token response has no `expires_in`.
const DEFAULT_TOKEN_LIFETIME: Duration = Duration::from_secs(300);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CatalogMethod {
    Get,
    Post,
}

/// A catalog reply. Its `Debug` output omits the body, which can carry a token.
#[derive(Clone, PartialEq, Eq)]
pub struct CatalogHttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

impl fmt::Debug for CatalogHttpResponse {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CatalogHttpResponse")
            .field("status", &self.status)
            .field("body_bytes", &self.body.len())
            .finish()
    }
}

/// A bearer token for the `Authorization` header. The value is accepted only in the token
/// alphabet, so it can never split a header, and its `Debug` output is redacted.
#[derive(Clone)]
pub struct BearerToken(String);

impl BearerToken {
    pub fn new(value: impl Into<String>) -> Result<Self, CatalogError> {
        let value = value.into();
        if value.is_empty()
            || value.len() > MAX_TOKEN_BYTES
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-._~+/=".contains(&byte))
        {
            return Err(CatalogError::Credentials);
        }
        Ok(Self(value))
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for BearerToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("BearerToken([redacted])")
    }
}

/// A credential text (client id or client secret). Its `Debug` output is redacted.
#[derive(Clone)]
struct CatalogSecret(String);

impl CatalogSecret {
    fn new(value: impl Into<String>) -> Result<Self, CatalogError> {
        let value = value.into();
        if !printable(&value, MAX_SECRET_BYTES) {
            return Err(CatalogError::Credentials);
        }
        Ok(Self(value))
    }

    fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for CatalogSecret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CatalogSecret([redacted])")
    }
}

/// A client id and secret for HTTP Basic authentication at a token endpoint. Its `Debug` output is
/// redacted. The values are sent as given, not form-encoded first.
#[derive(Clone)]
pub struct BasicCredentials {
    id: CatalogSecret,
    secret: CatalogSecret,
}

impl BasicCredentials {
    /// The id and the secret are printable ASCII, non-empty, and the id holds no colon (a colon in
    /// the user name would end it early).
    pub fn new(id: impl Into<String>, secret: impl Into<String>) -> Result<Self, CatalogError> {
        let id = id.into();
        if id.contains(':') {
            return Err(CatalogError::Credentials);
        }
        Ok(Self {
            id: CatalogSecret::new(id)?,
            secret: CatalogSecret::new(secret)?,
        })
    }

    pub fn expose_id(&self) -> &str {
        self.id.expose()
    }

    pub fn expose_secret(&self) -> &str {
        self.secret.expose()
    }
}

impl fmt::Debug for BasicCredentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("BasicCredentials([redacted])")
    }
}

/// Injectable HTTP boundary for the catalog. Production sends through reqwest; tests script it.
/// The token is optional, so a catalog without authentication sends no `Authorization` header.
pub trait CatalogHttpPort {
    fn send(
        &mut self,
        method: CatalogMethod,
        url: &str,
        token: Option<&BearerToken>,
        body: Option<Vec<u8>>,
        content_type: &str,
        timeout: Duration,
    ) -> Result<CatalogHttpResponse, CatalogError>;

    /// A POST authenticated with HTTP Basic, for a token endpoint that wants the client's id and
    /// secret that way. It carries no bearer. A port that cannot do it refuses with `Credentials`, so
    /// only a transport that implements it serves a catalog with `client_auth: basic`.
    fn send_basic(
        &mut self,
        _url: &str,
        _credentials: &BasicCredentials,
        _body: Vec<u8>,
        _content_type: &str,
        _timeout: Duration,
    ) -> Result<CatalogHttpResponse, CatalogError> {
        Err(CatalogError::Credentials)
    }
}

/// The form exchange an authentication may need, such as an OAuth2 token request. It sends
/// without a bearer; the catalog supplies its base URI so a default token URL can be derived.
pub trait CatalogExchange {
    fn base_uri(&self) -> &str;
    fn post_form(
        &mut self,
        url: &str,
        form: &str,
        timeout: Duration,
    ) -> Result<CatalogHttpResponse, CatalogError>;
    /// [`CatalogExchange::post_form`] with the client authenticated by HTTP Basic.
    fn post_form_basic(
        &mut self,
        url: &str,
        form: &str,
        credentials: &BasicCredentials,
        timeout: Duration,
    ) -> Result<CatalogHttpResponse, CatalogError>;
}

/// How a catalog authenticates. `bearer` returns the token for the next request, or `None` when
/// the catalog takes no authentication.
pub trait CatalogAuth {
    fn bearer(
        &mut self,
        exchange: &mut dyn CatalogExchange,
        timeout: Duration,
    ) -> Result<Option<BearerToken>, CatalogError>;

    /// Drops a cached token. The catalog calls it after a `401` only when
    /// `retries_unauthorized` is true.
    fn invalidate(&mut self) {}

    /// `true` when a fresh token can cure a `401`: the request is then sent once more after
    /// `invalidate`. A static token cannot be refreshed, so it is `false`.
    fn retries_unauthorized(&self) -> bool {
        false
    }
}

/// No authentication: the catalog sends no `Authorization` header.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoAuth;

impl CatalogAuth for NoAuth {
    fn bearer(
        &mut self,
        _exchange: &mut dyn CatalogExchange,
        _timeout: Duration,
    ) -> Result<Option<BearerToken>, CatalogError> {
        Ok(None)
    }
}

/// A token supplied by the caller, sent on every call.
#[derive(Clone, Debug)]
pub struct StaticBearer {
    token: BearerToken,
}

impl StaticBearer {
    pub fn new(token: BearerToken) -> Self {
        Self { token }
    }
}

impl CatalogAuth for StaticBearer {
    fn bearer(
        &mut self,
        _exchange: &mut dyn CatalogExchange,
        _timeout: Duration,
    ) -> Result<Option<BearerToken>, CatalogError> {
        Ok(Some(self.token.clone()))
    }
}

/// OAuth2 client credentials. The token is requested with a form POST, cached until 60 seconds
/// before it expires, and fetched again after a `401`.
pub struct OAuth2ClientCredentials {
    client_id: CatalogSecret,
    client_secret: CatalogSecret,
    scope: Option<String>,
    token_uri: Option<String>,
    client_auth: ClientAuth,
    clock: Box<dyn Fn() -> Instant + Send>,
    cached: Option<(BearerToken, Instant)>,
}

impl OAuth2ClientCredentials {
    /// `token_uri`, when set, must be an https URL without userinfo or a query. Without it the
    /// token is requested at `{base}/v1/oauth/tokens`.
    pub fn new(
        client_id: impl Into<String>,
        client_secret: impl Into<String>,
        scope: Option<String>,
        token_uri: Option<String>,
    ) -> Result<Self, CatalogError> {
        Self::build(client_id, client_secret, scope, token_uri, false)
    }

    /// [`OAuth2ClientCredentials::new`] that also takes a plain `http://` token URL on a loopback
    /// address (`127.0.0.1`, `localhost` or `[::1]`, on a port other than 80). For a catalog the
    /// document marks `allow_insecure_loopback`, such as a container on the same machine; never for a
    /// remote host.
    pub fn new_allowing_loopback(
        client_id: impl Into<String>,
        client_secret: impl Into<String>,
        scope: Option<String>,
        token_uri: Option<String>,
    ) -> Result<Self, CatalogError> {
        Self::build(client_id, client_secret, scope, token_uri, true)
    }

    fn build(
        client_id: impl Into<String>,
        client_secret: impl Into<String>,
        scope: Option<String>,
        token_uri: Option<String>,
        allow_loopback: bool,
    ) -> Result<Self, CatalogError> {
        if let Some(scope) = &scope
            && !printable(scope, MAX_SECRET_BYTES)
        {
            return Err(CatalogError::InvalidResponse);
        }
        if let Some(uri) = &token_uri {
            validate_endpoint(uri, allow_loopback)?;
        }
        Ok(Self {
            client_id: CatalogSecret::new(client_id)?,
            client_secret: CatalogSecret::new(client_secret)?,
            scope,
            token_uri,
            client_auth: ClientAuth::Body,
            clock: Box::new(Instant::now),
            cached: None,
        })
    }

    /// How the client proves itself at the token endpoint: in the form (the default) or by HTTP
    /// Basic authentication, which also leaves the id and secret out of the form.
    pub fn with_client_auth(mut self, client_auth: ClientAuth) -> Self {
        self.client_auth = client_auth;
        self
    }

    /// Replaces the clock that decides when a cached token expires. Production keeps `Instant::now`.
    pub fn with_clock(mut self, clock: impl Fn() -> Instant + Send + 'static) -> Self {
        self.clock = Box::new(clock);
        self
    }

    fn form(&self) -> String {
        let mut form = match self.client_auth {
            ClientAuth::Body => format!(
                "grant_type=client_credentials&client_id={}&client_secret={}",
                percent_encode(self.client_id.expose()),
                percent_encode(self.client_secret.expose()),
            ),
            ClientAuth::Basic => "grant_type=client_credentials".to_owned(),
        };
        if let Some(scope) = &self.scope {
            form.push_str("&scope=");
            form.push_str(&percent_encode(scope));
        }
        form
    }
}

impl fmt::Debug for OAuth2ClientCredentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OAuth2ClientCredentials")
            .field("client_id", &self.client_id)
            .field("client_secret", &self.client_secret)
            .field("scope", &self.scope)
            .field("token_uri", &self.token_uri)
            .field("client_auth", &self.client_auth)
            .field("cached", &self.cached.is_some())
            .finish()
    }
}

impl CatalogAuth for OAuth2ClientCredentials {
    fn bearer(
        &mut self,
        exchange: &mut dyn CatalogExchange,
        timeout: Duration,
    ) -> Result<Option<BearerToken>, CatalogError> {
        let now = (self.clock)();
        if let Some((token, valid_until)) = &self.cached
            && now < *valid_until
        {
            return Ok(Some(token.clone()));
        }
        self.cached = None;
        let url = match &self.token_uri {
            Some(uri) => uri.clone(),
            None => format!("{}/v1/oauth/tokens", exchange.base_uri()),
        };
        let form = self.form();
        let sent = match self.client_auth {
            ClientAuth::Body => exchange.post_form(&url, &form, timeout),
            ClientAuth::Basic => {
                let credentials =
                    BasicCredentials::new(self.client_id.expose(), self.client_secret.expose())?;
                exchange.post_form_basic(&url, &form, &credentials, timeout)
            }
        };
        let response = sent.map_err(|error| match error {
            CatalogError::Deadline => CatalogError::Deadline,
            _ => CatalogError::Credentials,
        })?;
        if !(200..=299).contains(&response.status) {
            return Err(CatalogError::Credentials);
        }
        let (token, lifetime) = parse_token_response(&response.body)?;
        if lifetime > EXPIRY_MARGIN
            && let Some(valid_until) = now.checked_add(lifetime - EXPIRY_MARGIN)
        {
            self.cached = Some((token.clone(), valid_until));
        }
        Ok(Some(token))
    }

    fn invalidate(&mut self) {
        self.cached = None;
    }

    fn retries_unauthorized(&self) -> bool {
        true
    }
}

/// Signs a request after its body is final, for a catalog that authenticates each request with a
/// signature instead of a bearer token (AWS Signature Version 4). It returns the headers to add:
/// name and value. Its `Debug` output must hold no credential, and a failure must name no value.
pub trait RequestSigner: Send + fmt::Debug {
    fn sign(
        &mut self,
        method: CatalogMethod,
        url: &str,
        body: &[u8],
    ) -> Result<Vec<(String, String)>, CatalogError>;
}

/// The blocking reqwest port. Every request goes through the hardened builder in `runnel-http`:
/// HTTPS only, no redirects, no proxy, no implicit decoding.
#[derive(Default)]
pub struct ReqwestCatalogHttp {
    client: Option<reqwest::blocking::Client>,
    headers: Vec<(HeaderName, HeaderValue)>,
    allow_loopback: bool,
    signer: Option<Box<dyn RequestSigner>>,
}

/// The port prints no signature and no header value: a signer is only reported as set.
impl fmt::Debug for ReqwestCatalogHttp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReqwestCatalogHttp")
            .field("client", &self.client.is_some())
            .field(
                "headers",
                &self
                    .headers
                    .iter()
                    .map(|(name, _)| name)
                    .collect::<Vec<_>>(),
            )
            .field("allow_loopback", &self.allow_loopback)
            .field("signer", &self.signer.is_some())
            .finish()
    }
}

impl ReqwestCatalogHttp {
    /// The same port, with plain `http://` allowed for a loopback address (`127.0.0.1`, `localhost` or
    /// `[::1]`, on a port other than 80) and for nothing else: any other `http://` URL is refused
    /// before a connection is made, as the S3 client refuses it. For a catalog on the same machine,
    /// such as a container used to test a pipeline; never for a remote catalog.
    pub fn with_loopback(mut self) -> Self {
        self.allow_loopback = true;
        self
    }

    /// Signs every request with `signer` after its body is final. The signature headers are marked
    /// sensitive, so no log prints them. A catalog that is signed takes no bearer token.
    pub fn with_signer(mut self, signer: impl RequestSigner + 'static) -> Self {
        self.signer = Some(Box::new(signer));
        self
    }

    /// The headers the signer adds to this request, none without a signer. A header the signer returns
    /// that is not a valid header is a `Credentials` failure, which names no value.
    fn signature_headers(
        &mut self,
        method: CatalogMethod,
        url: &str,
        body: Option<&[u8]>,
    ) -> Result<Vec<(HeaderName, HeaderValue)>, CatalogError> {
        let Some(signer) = self.signer.as_mut() else {
            return Ok(Vec::new());
        };
        signer
            .sign(method, url, body.unwrap_or_default())?
            .into_iter()
            .map(|(name, value)| {
                let name = HeaderName::from_bytes(name.as_bytes())
                    .map_err(|_| CatalogError::Credentials)?;
                let mut value =
                    HeaderValue::from_str(&value).map_err(|_| CatalogError::Credentials)?;
                value.set_sensitive(true);
                Ok((name, value))
            })
            .collect()
    }

    /// Adds a constant header to every request, such as a quota project. Authentication headers
    /// and framing headers are refused, and so is a name that names a credential.
    pub fn with_header(mut self, name: &str, value: &str) -> Result<Self, CatalogError> {
        const FRAMING: &[&str] = &[
            "content-type",
            "content-length",
            "host",
            "transfer-encoding",
        ];
        const CREDENTIAL_PARTS: &[&str] = &[
            "auth", "token", "secret", "password", "cookie", "session", "key",
        ];
        let lowered = name.to_ascii_lowercase();
        if FRAMING.contains(&lowered.as_str())
            || CREDENTIAL_PARTS.iter().any(|part| lowered.contains(part))
        {
            return Err(CatalogError::InvalidResponse);
        }
        let name =
            HeaderName::from_bytes(name.as_bytes()).map_err(|_| CatalogError::InvalidResponse)?;
        if value.len() > MAX_HEADER_VALUE_BYTES || !printable(value, MAX_HEADER_VALUE_BYTES) {
            return Err(CatalogError::InvalidResponse);
        }
        let value = HeaderValue::from_str(value).map_err(|_| CatalogError::InvalidResponse)?;
        self.headers.push((name, value));
        Ok(self)
    }

    fn build_request(
        &self,
        client: &reqwest::blocking::Client,
        method: CatalogMethod,
        url: &str,
        token: Option<&BearerToken>,
        body: Option<Vec<u8>>,
        content_type: &str,
    ) -> reqwest::blocking::RequestBuilder {
        let mut request = match method {
            CatalogMethod::Get => client.get(url),
            CatalogMethod::Post => client.post(url),
        };
        if let Some(token) = token {
            request = request.bearer_auth(token.expose());
        }
        for (name, value) in &self.headers {
            request = request.header(name.clone(), value.clone());
        }
        if let Some(body) = body {
            request = request.header(CONTENT_TYPE, content_type).body(body);
        }
        request
    }
}

impl CatalogHttpPort for ReqwestCatalogHttp {
    fn send(
        &mut self,
        method: CatalogMethod,
        url: &str,
        token: Option<&BearerToken>,
        body: Option<Vec<u8>>,
        content_type: &str,
        timeout: Duration,
    ) -> Result<CatalogHttpResponse, CatalogError> {
        self.dispatch(method, url, token, None, body, content_type, timeout)
    }

    fn send_basic(
        &mut self,
        url: &str,
        credentials: &BasicCredentials,
        body: Vec<u8>,
        content_type: &str,
        timeout: Duration,
    ) -> Result<CatalogHttpResponse, CatalogError> {
        self.dispatch(
            CatalogMethod::Post,
            url,
            None,
            Some(credentials),
            Some(body),
            content_type,
            timeout,
        )
    }
}

impl ReqwestCatalogHttp {
    /// One request through the hardened client: the bearer or the Basic credentials, when given, the
    /// constant headers, the signature when a signer is set, and the bounded reply.
    #[allow(clippy::too_many_arguments)]
    fn dispatch(
        &mut self,
        method: CatalogMethod,
        url: &str,
        token: Option<&BearerToken>,
        basic: Option<&BasicCredentials>,
        body: Option<Vec<u8>>,
        content_type: &str,
        timeout: Duration,
    ) -> Result<CatalogHttpResponse, CatalogError> {
        use std::io::Read;
        if timeout.is_zero() {
            return Err(CatalogError::Deadline);
        }
        if body
            .as_ref()
            .is_some_and(|body| body.len() > MAX_REQUEST_BYTES)
        {
            return Err(CatalogError::InvalidResponse);
        }
        if self.allow_loopback && !scheme_allowed(url) {
            return Err(CatalogError::Transport);
        }
        if self.client.is_none() {
            let options = HardenedOptions {
                https_only: !self.allow_loopback,
                ..HardenedOptions::https()
            };
            self.client =
                Some(hardened_blocking_client(&options).map_err(|_| CatalogError::Transport)?);
        }
        let client = self.client.as_ref().ok_or(CatalogError::Transport)?.clone();
        // Signed last, from the final body: the signature covers exactly the bytes that are sent.
        let signature = self.signature_headers(method, url, body.as_deref())?;
        let mut request = self.build_request(&client, method, url, token, body, content_type);
        if let Some(basic) = basic {
            request = request.basic_auth(basic.expose_id(), Some(basic.expose_secret()));
        }
        for (name, value) in signature {
            request = request.header(name, value);
        }
        let mut response = request.timeout(timeout).send().map_err(|error| {
            if error.is_timeout() {
                CatalogError::Deadline
            } else {
                CatalogError::Transport
            }
        })?;
        let status = response.status().as_u16();
        let mut bytes = Vec::new();
        response
            .by_ref()
            .take((MAX_RESPONSE_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(|_| CatalogError::Transport)?;
        if bytes.len() > MAX_RESPONSE_BYTES {
            return Err(CatalogError::InvalidResponse);
        }
        Ok(CatalogHttpResponse {
            status,
            body: bytes,
        })
    }
}

/// The REST catalog client. `H` sends the requests and `A` authenticates them.
pub struct RestCatalog<H, A> {
    base_uri: String,
    warehouse: Option<String>,
    http: H,
    auth: A,
    prefix: Option<String>,
}

impl<H: CatalogHttpPort, A: CatalogAuth> RestCatalog<H, A> {
    /// `base_uri` is the catalog's endpoint before `/v1`, for example
    /// `https://catalog.example.com/api/catalog`. `warehouse`, when given, is sent as the config
    /// query; it is non-empty and at most 2,048 bytes.
    pub fn new(
        base_uri: &str,
        warehouse: Option<&str>,
        http: H,
        auth: A,
    ) -> Result<Self, CatalogError> {
        Self::build(base_uri, warehouse, http, auth, false)
    }

    /// [`RestCatalog::new`] that also takes a plain `http://` endpoint on a loopback address
    /// (`127.0.0.1`, `localhost` or `[::1]`, on a port other than 80). The transport must refuse
    /// every other `http://` URL as well, as `ReqwestCatalogHttp::with_loopback` does.
    pub fn new_allowing_loopback(
        base_uri: &str,
        warehouse: Option<&str>,
        http: H,
        auth: A,
    ) -> Result<Self, CatalogError> {
        Self::build(base_uri, warehouse, http, auth, true)
    }

    fn build(
        base_uri: &str,
        warehouse: Option<&str>,
        http: H,
        auth: A,
        allow_loopback: bool,
    ) -> Result<Self, CatalogError> {
        validate_endpoint(base_uri, allow_loopback)?;
        if let Some(warehouse) = warehouse
            && (warehouse.is_empty() || warehouse.len() > MAX_WAREHOUSE_BYTES)
        {
            return Err(CatalogError::InvalidResponse);
        }
        Ok(Self {
            base_uri: base_uri.trim_end_matches('/').to_owned(),
            warehouse: warehouse.map(str::to_owned),
            http,
            auth,
            prefix: None,
        })
    }

    /// `GET /v1/config`: the catalog returns the prefix every later path uses. Only the first call
    /// contacts the catalog; the prefix is then kept.
    pub fn prefix(&mut self, timeout: Duration) -> Result<String, CatalogError> {
        self.prefix_within(Within::new(timeout))
    }

    fn prefix_within(&mut self, within: Within) -> Result<String, CatalogError> {
        if let Some(prefix) = &self.prefix {
            return Ok(prefix.clone());
        }
        let url = match &self.warehouse {
            Some(warehouse) => format!(
                "{}/v1/config?warehouse={}",
                self.base_uri,
                percent_encode(warehouse)
            ),
            None => format!("{}/v1/config", self.base_uri),
        };
        let response = self.request(CatalogMethod::Get, &url, None, within)?;
        let prefix = prefix_from(&parse_object(&response.body)?)?;
        self.prefix = Some(prefix.clone());
        Ok(prefix)
    }

    /// `POST /v1/{prefix}/namespaces`. A namespace that already exists is success.
    pub fn ensure_namespace(
        &mut self,
        namespace: &str,
        timeout: Duration,
    ) -> Result<(), CatalogError> {
        let within = Within::new(timeout);
        let levels = namespace_levels(namespace)?;
        let url = self.url(&["namespaces"], within)?;
        // A nested namespace is created level by level, outermost first: a catalog refuses a child
        // whose parent does not exist. A level that exists already is success.
        for depth in 1..=levels.len() {
            let body = json!({"namespace": &levels[..depth], "properties": {}});
            match self.request(CatalogMethod::Post, &url, Some(body), within) {
                Ok(_) | Err(CatalogError::Conflict) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// `GET /v1/{prefix}/namespaces/{namespace}/tables/{table}`; a missing table is `None`.
    pub fn load_table(
        &mut self,
        namespace: &str,
        table: &str,
        timeout: Duration,
    ) -> Result<Option<LoadedTable>, CatalogError> {
        let within = Within::new(timeout);
        let namespace = namespace_segment(namespace)?;
        let url = self.url(&["namespaces", &namespace, "tables", table], within)?;
        match self.request(CatalogMethod::Get, &url, None, within) {
            Ok(response) => {
                let body = parse_object(&response.body)?;
                let metadata_location = body
                    .get("metadata-location")
                    .and_then(Value::as_str)
                    .ok_or(CatalogError::InvalidResponse)?
                    .to_string();
                let metadata = body
                    .get("metadata")
                    .cloned()
                    .ok_or(CatalogError::InvalidResponse)?;
                Ok(Some(LoadedTable {
                    metadata_location,
                    metadata,
                }))
            }
            Err(CatalogError::NotFound) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// `POST /v1/{prefix}/namespaces/{namespace}/tables`: create the table with its schema, its
    /// partition spec and its location. Creation with an existing table name is a conflict.
    pub fn create_table(
        &mut self,
        namespace: &str,
        table: &str,
        location: Option<&str>,
        schema: &Value,
        partition_spec: &Value,
        timeout: Duration,
    ) -> Result<LoadedTable, CatalogError> {
        let within = Within::new(timeout);
        let namespace = namespace_segment(namespace)?;
        let url = self.url(&["namespaces", &namespace, "tables"], within)?;
        let mut body = json!({
            "name": table,
            "schema": schema,
            "partition-spec": partition_spec,
            "write-order": {"order-id": 0, "fields": []},
            "properties": {},
            "stage-create": false,
        });
        if let Some(location) = location {
            body["location"] = json!(location);
        }
        let response = self.request(CatalogMethod::Post, &url, Some(body), within)?;
        let body = parse_object(&response.body)?;
        Ok(LoadedTable {
            metadata_location: body
                .get("metadata-location")
                .and_then(Value::as_str)
                .ok_or(CatalogError::InvalidResponse)?
                .to_string(),
            metadata: body
                .get("metadata")
                .cloned()
                .ok_or(CatalogError::InvalidResponse)?,
        })
    }

    /// `POST /v1/{prefix}/namespaces/{namespace}/tables/{table}`: one atomic commit. The
    /// requirements (for example `assert-ref-snapshot-id` on `main`) make the catalog refuse the
    /// commit when the table moved, which surfaces as `Conflict` and changes nothing.
    pub fn commit(
        &mut self,
        namespace: &str,
        table: &str,
        requirements: Vec<Value>,
        updates: Vec<Value>,
        timeout: Duration,
    ) -> Result<CommitOutcome, CatalogError> {
        let within = Within::new(timeout);
        let levels = namespace_levels(namespace)?;
        let namespace = namespace_segment(namespace)?;
        let url = self.url(&["namespaces", &namespace, "tables", table], within)?;
        let body = json!({
            "identifier": {"namespace": levels, "name": table},
            "requirements": requirements,
            "updates": updates,
        });
        let response = self.request(CatalogMethod::Post, &url, Some(body), within)?;
        let body = parse_object(&response.body)?;
        let metadata_location = body
            .get("metadata-location")
            .and_then(Value::as_str)
            .ok_or(CatalogError::InvalidResponse)?
            .to_string();
        Ok(CommitOutcome { metadata_location })
    }

    fn url(&mut self, segments: &[&str], within: Within) -> Result<String, CatalogError> {
        let prefix = self.prefix_within(within)?;
        let mut url = format!("{}/v1", self.base_uri);
        if !prefix.is_empty() {
            url.push('/');
            url.push_str(&prefix);
        }
        for segment in segments {
            // The levels of a nested namespace are joined by the unit separator, which the path
            // carries as `%1F`. Every other byte of a segment is a letter, a digit, `-` or `_`.
            if segment.is_empty()
                || !segment.bytes().all(|b| {
                    b.is_ascii_alphanumeric() || b"-_".contains(&b) || b == NAMESPACE_SEPARATOR
                })
            {
                return Err(CatalogError::InvalidResponse);
            }
            url.push('/');
            url.push_str(&segment.replace(char::from(NAMESPACE_SEPARATOR), "%1F"));
        }
        Ok(url)
    }

    fn request(
        &mut self,
        method: CatalogMethod,
        url: &str,
        body: Option<Value>,
        within: Within,
    ) -> Result<CatalogHttpResponse, CatalogError> {
        let mut payload = body
            .map(|body| serde_json::to_vec(&body).map_err(|_| CatalogError::InvalidResponse))
            .transpose()?;
        let retries = self.auth.retries_unauthorized();
        let mut retried = false;
        loop {
            // The token, the request and the request sent again after a 401 share one deadline.
            let token = self.auth.bearer(
                &mut HttpExchange {
                    base_uri: &self.base_uri,
                    http: &mut self.http,
                },
                within.left()?,
            )?;
            // A retry needs the body again, so it is kept; otherwise it moves into the request.
            let bytes = if retries {
                payload.clone()
            } else {
                payload.take()
            };
            let response = self.http.send(
                method,
                url,
                token.as_ref(),
                bytes,
                "application/json",
                within.left()?,
            )?;
            if response.status == 401 && retries && !retried {
                retried = true;
                self.auth.invalidate();
                // The one repeat of a request: said once, with the class of the answer that earned it.
                object_failure::retry(
                    COMPONENT,
                    REQUEST_STEP,
                    StorageClass::Unauthenticated,
                    (1, 2),
                );
                continue;
            }
            return match response.status {
                200..=299 => Ok(response),
                401 | 403 => Err(CatalogError::Unauthorized),
                404 => Err(CatalogError::NotFound),
                409 => Err(CatalogError::Conflict),
                _ => Err(CatalogError::Unexpected),
            };
        }
    }
}

/// The end of one catalog operation, fixed when it starts. Everything the operation does (the
/// configuration read, the token, the request, and the request sent again after a refused token)
/// draws on what is left of it, so an operation never takes more than the timeout it was given.
#[derive(Clone, Copy)]
struct Within(Instant);

impl Within {
    fn new(timeout: Duration) -> Self {
        let now = Instant::now();
        Self(now.checked_add(timeout).unwrap_or(now))
    }

    fn left(self) -> Result<Duration, CatalogError> {
        let left = self.0.saturating_duration_since(Instant::now());
        if left.is_zero() {
            Err(CatalogError::Deadline)
        } else {
            Ok(left)
        }
    }
}

impl<H, A> fmt::Debug for RestCatalog<H, A> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RestCatalog")
            .field("base_uri", &self.base_uri)
            .field("warehouse", &self.warehouse)
            .finish_non_exhaustive()
    }
}

impl<H: CatalogHttpPort, A: CatalogAuth> IcebergCatalog for RestCatalog<H, A> {
    fn ensure_namespace(&mut self, namespace: &str, timeout: Duration) -> Result<(), CatalogError> {
        RestCatalog::ensure_namespace(self, namespace, timeout)
    }
    fn load_table(
        &mut self,
        namespace: &str,
        table: &str,
        timeout: Duration,
    ) -> Result<Option<LoadedTable>, CatalogError> {
        RestCatalog::load_table(self, namespace, table, timeout)
    }
    fn create_table(
        &mut self,
        namespace: &str,
        table: &str,
        location: Option<&str>,
        schema: &Value,
        partition_spec: &Value,
        timeout: Duration,
    ) -> Result<LoadedTable, CatalogError> {
        RestCatalog::create_table(
            self,
            namespace,
            table,
            location,
            schema,
            partition_spec,
            timeout,
        )
    }
    fn commit(
        &mut self,
        namespace: &str,
        table: &str,
        requirements: Vec<Value>,
        updates: Vec<Value>,
        timeout: Duration,
    ) -> Result<CommitOutcome, CatalogError> {
        RestCatalog::commit(self, namespace, table, requirements, updates, timeout)
    }
}

/// The exchange a catalog lends to its authentication: the same port, with no bearer. It borrows
/// the port and the base URI as separate fields, so the authentication can borrow the auth field.
struct HttpExchange<'a, H> {
    base_uri: &'a str,
    http: &'a mut H,
}

impl<H: CatalogHttpPort> CatalogExchange for HttpExchange<'_, H> {
    fn base_uri(&self) -> &str {
        self.base_uri
    }

    fn post_form(
        &mut self,
        url: &str,
        form: &str,
        timeout: Duration,
    ) -> Result<CatalogHttpResponse, CatalogError> {
        self.http.send(
            CatalogMethod::Post,
            url,
            None,
            Some(form.as_bytes().to_vec()),
            "application/x-www-form-urlencoded",
            timeout,
        )
    }

    fn post_form_basic(
        &mut self,
        url: &str,
        form: &str,
        credentials: &BasicCredentials,
        timeout: Duration,
    ) -> Result<CatalogHttpResponse, CatalogError> {
        self.http.send_basic(
            url,
            credentials,
            form.as_bytes().to_vec(),
            "application/x-www-form-urlencoded",
            timeout,
        )
    }
}

/// The token and its lifetime from an OAuth2 token response. The body is never echoed in an error.
fn parse_token_response(body: &[u8]) -> Result<(BearerToken, Duration), CatalogError> {
    let value: Value = serde_json::from_slice(body).map_err(|_| CatalogError::InvalidResponse)?;
    let object = value.as_object().ok_or(CatalogError::InvalidResponse)?;
    let access_token = object
        .get("access_token")
        .and_then(Value::as_str)
        .ok_or(CatalogError::InvalidResponse)?;
    if let Some(kind) = object.get("token_type")
        && !kind
            .as_str()
            .is_some_and(|kind| kind.eq_ignore_ascii_case("bearer"))
    {
        return Err(CatalogError::InvalidResponse);
    }
    let lifetime = match object.get("expires_in") {
        None => DEFAULT_TOKEN_LIFETIME,
        Some(seconds) => {
            Duration::from_secs(seconds.as_u64().ok_or(CatalogError::InvalidResponse)?)
        }
    };
    Ok((BearerToken::new(access_token)?, lifetime))
}

fn parse_object(body: &[u8]) -> Result<Value, CatalogError> {
    let value: Value = serde_json::from_slice(body).map_err(|_| CatalogError::InvalidResponse)?;
    value
        .is_object()
        .then_some(value)
        .ok_or(CatalogError::InvalidResponse)
}

/// An https URL with a host, and no userinfo, query, fragment, space or control byte. With
/// `allow_loopback`, a plain `http://` URL on a loopback address is accepted as well.
fn validate_endpoint(uri: &str, allow_loopback: bool) -> Result<(), CatalogError> {
    let (secure, rest) = match uri.strip_prefix("https://") {
        Some(rest) => (true, rest),
        None if allow_loopback => (
            false,
            uri.strip_prefix("http://")
                .ok_or(CatalogError::InvalidResponse)?,
        ),
        None => return Err(CatalogError::InvalidResponse),
    };
    let authority = rest.split('/').next().unwrap_or_default();
    let valid = !authority.is_empty()
        && !authority.contains('@')
        && !uri.contains(['?', '#'])
        && uri.bytes().all(|byte| byte > 0x20 && byte < 0x7f)
        && (secure || is_loopback_authority(authority));
    if valid {
        Ok(())
    } else {
        Err(CatalogError::InvalidResponse)
    }
}

/// Whether a request URL is https, or plain http on a loopback address.
fn scheme_allowed(url: &str) -> bool {
    match url.strip_prefix("http://") {
        Some(rest) => is_loopback_authority(rest.split(['/', '?', '#']).next().unwrap_or_default()),
        None => url.starts_with("https://"),
    }
}

/// A loopback host (`127.0.0.1`, `localhost` or `[::1]`) with an explicit port other than 80.
fn is_loopback_authority(authority: &str) -> bool {
    let Some((host, port)) = authority.rsplit_once(':') else {
        return false;
    };
    matches!(host, "127.0.0.1" | "localhost" | "[::1]")
        && port
            .parse::<u16>()
            .is_ok_and(|port| port != 0 && port != 80)
}

/// Printable ASCII (space included), non-empty, at most `max` bytes.
fn printable(value: &str, max: usize) -> bool {
    !value.is_empty()
        && value.len() <= max
        && value.bytes().all(|byte| (0x20..=0x7e).contains(&byte))
}

/// Percent-encode everything outside the URL unreserved set, so a value stays one query or form
/// value.
fn percent_encode(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            encoded.push(byte as char);
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

#[cfg(test)]
#[path = "../tests/unit/rest/tests.rs"]
mod tests;
