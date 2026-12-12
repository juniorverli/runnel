//! Login sessions.
//!
//! `SessionTokenAuthenticator` sends its `login_requester` (a safe
//! `HttpRequester` subset: an `https` endpoint from `url`, or `url_base` and
//! `path`; GET or POST; `config`-only `request_headers`,
//! `request_parameters`, and object `request_body_json`; NoAuth, Basic, or
//! API-key login authentication), reads the token at `session_token_path`
//! from the JSON response, and injects it as `Authorization: Bearer` or
//! through the declared API-key option and `{{ session_token }}` template.
//! It logs in again only once `expiration_duration` (ISO 8601; one hour when
//! absent, at most 24 hours) is within the shared refresh margin.
//!
//! `LegacySessionTokenAuthenticator` uses its pre-defined `session_token`
//! after one GET of `validate_session_url` succeeds, or, when there is none
//! or it answers 401, POSTs `{"username", "password"}` as JSON to
//! `login_url`; both paths join the requester's base URL as the CDK
//! concatenates them. The token is sent in `header`.
//!
//! Every login request goes through the run's `HttpPort` inside its budgets;
//! tokens live only in memory, and failures are value-free
//! `Session*` errors.
use super::token::{
    DEFAULT_LIFETIME_SECS, EndpointIssue, MAX_LIFETIME_SECS, MAX_TOKEN_BYTES, Token, endpoint,
    endpoint_whole_url, refresh_at, render_safe, session_host_url, usable,
};
use super::{AuthIssue, credential};
use crate::execution::request::{
    BodyValue, OptionField, header_name_ok, header_value_ok, join_request_path, safe_url,
};
use crate::execution::runner::Runner;
use crate::execution::{
    Clock, ExecutionError, HttpMethod, HttpPort, HttpRequest, RecordSink, Result,
};
use crate::expression::{Context, Template, scalar};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

/// The `SessionTokenAuthenticator` fields of the pinned CDK v7.32.0 schema.
pub(crate) const SESSION_FIELDS: &[&str] = &[
    "login_requester",
    "session_token_path",
    "expiration_duration",
    "request_authentication",
    "decoder",
];
/// The login `HttpRequester` fields Runnel sends.
const LOGIN_FIELDS: &[&str] = &[
    "url",
    "url_base",
    "path",
    "http_method",
    "request_headers",
    "request_parameters",
    "request_body_json",
    "request_body_data",
    "request_body",
    "authenticator",
    "error_handler",
    "connect_timeout_in_seconds",
    "read_timeout_in_seconds",
    "use_tcp_keepalive",
];
/// The `LegacySessionTokenAuthenticator` fields of the pinned schema.
pub(crate) const LEGACY_FIELDS: &[&str] = &[
    "header",
    "login_url",
    "session_token",
    "session_token_response_key",
    "username",
    "password",
    "validate_session_url",
];
const JSON: &str = "application/json";
const FORM: &str = "application/x-www-form-urlencoded";

/// How the login request authenticates. Keys are config keys that resolve
/// through secret references.
enum LoginAuth {
    Basic {
        username: String,
        password: Option<String>,
    },
    ApiKey {
        key: String,
        option: OptionField,
    },
}

struct Login {
    transport: crate::execution::HttpTransportOptions,
    url: String,
    method: HttpMethod,
    query: Vec<(String, Template)>,
    /// Lower-cased names.
    headers: Vec<(String, Template)>,
    body: Option<BodyValue>,
    /// The body is a form (`request_body_data`, or a typed `RequestBodyUrlEncodedForm`), not JSON.
    form: bool,
    auth: Option<LoginAuth>,
}

/// A `SessionTokenRequestApiKeyAuthenticator.api_token` template: literal
/// text around one or more `{{ session_token }}` placeholders (`None`).
pub(crate) struct TokenTemplate(Vec<Option<String>>);

impl TokenTemplate {
    /// Parse `text`, or `None` when it reads anything but the session token.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let mut parts = Vec::new();
        let mut rest = text;
        while let Some((prefix, after)) = rest.split_once("{{") {
            if prefix.contains(['{', '}']) {
                return None;
            }
            if !prefix.is_empty() {
                parts.push(Some(prefix.to_owned()));
            }
            let (expression, tail) = after.split_once("}}")?;
            if expression.trim() != "session_token" {
                return None;
            }
            parts.push(None);
            rest = tail;
        }
        if rest.contains(['{', '}']) {
            return None;
        }
        if !rest.is_empty() {
            parts.push(Some(rest.to_owned()));
        }
        parts.iter().any(Option::is_none).then_some(Self(parts))
    }

    /// Whether `text` carries no literal credential: exactly
    /// `{{ session_token }}`, optionally after one fixed authorization
    /// scheme (`Bearer `, `Token `, `Session `), as in the CDK's examples.
    /// Any other literal text is scanned as a possible inline secret.
    pub(crate) fn plain(text: &str) -> bool {
        let rest = ["Bearer ", "Token ", "Session "]
            .iter()
            .find_map(|scheme| text.strip_prefix(scheme))
            .unwrap_or(text);
        Self::parse(rest).is_some_and(|t| matches!(t.0.as_slice(), [None]))
    }

    pub(in crate::execution) fn render(&self, token: &str) -> String {
        self.0
            .iter()
            .map(|part| part.as_deref().unwrap_or(token))
            .collect()
    }
}

/// How the session token reaches data requests.
pub(in crate::execution) enum Injection {
    Bearer,
    ApiKey {
        option: OptionField,
        template: TokenTemplate,
    },
}

pub(in crate::execution) struct Session {
    login: Login,
    path: Vec<String>,
    lifetime: i64,
    pub(in crate::execution) injection: Injection,
}

impl Session {
    pub(in crate::execution) fn transport(&self) -> crate::execution::HttpTransportOptions {
        self.login.transport
    }
    pub(in crate::execution) fn option(&self) -> OptionField {
        match &self.injection {
            Injection::Bearer => OptionField {
                header: true,
                name: "Authorization".into(),
                ..Default::default()
            },
            Injection::ApiKey { option, .. } => option.clone(),
        }
    }

    pub(in crate::execution) fn preflight(&self, context: &Context<'_>) -> Result<()> {
        self.login.request(context).map(drop)
    }
}

pub(in crate::execution) struct Legacy {
    /// Lower-cased.
    pub(in crate::execution) header: String,
    login_url: String,
    validate_url: String,
    token_key: String,
    session_token: Option<String>,
    credentials: Option<(String, String)>,
}

impl Legacy {
    pub(super) fn cache_endpoints(&self) -> (&str, &str) {
        (&self.login_url, &self.validate_url)
    }
}

fn endpoint_issue(issue: EndpointIssue) -> AuthIssue {
    match issue {
        EndpointIssue::Endpoint => AuthIssue::LoginEndpoint,
        EndpointIssue::Config => AuthIssue::LoginEndpointConfig,
    }
}

/// Seconds in an ISO 8601 duration of whole designators (`P1DT2H`, `PT30M`,
/// `P1W`). Years and months count as 365 and 30 days. Fractional values
/// (`PT0.5H`), signs, and empty or zero durations are rejected, and so is a
/// value whose seconds overflow `i64` (it is not capped). The caller caps
/// every accepted lifetime at 24 hours.
///
/// Not [`crate::time::parse_iso_duration`]: this rule counts years as 365 days and rejects zero.
fn duration_secs(text: &str) -> Option<i64> {
    let rest = text.strip_prefix('P')?;
    let (date, time) = match rest.split_once('T') {
        Some((date, time)) if !time.is_empty() => (date, Some(time)),
        Some(_) => return None,
        None => (rest, None),
    };
    let mut total: i64 = 0;
    let mut any = false;
    let mut take = |part: &str, units: &[(char, i64)]| -> Option<()> {
        let mut number = String::new();
        let mut next = 0;
        for c in part.chars() {
            if c.is_ascii_digit() {
                number.push(c);
                continue;
            }
            let index = next + units[next..].iter().position(|(unit, _)| *unit == c)?;
            let value: i64 = number.parse().ok()?;
            number.clear();
            total = total.checked_add(value.checked_mul(units[index].1)?)?;
            any = true;
            next = index + 1;
        }
        number.is_empty().then_some(())
    };
    let day = 86_400;
    take(
        date,
        &[
            ('Y', 365 * day),
            ('M', 30 * day),
            ('W', 7 * day),
            ('D', day),
        ],
    )?;
    if let Some(time) = time {
        take(time, &[('H', 3_600), ('M', 60), ('S', 1)])?;
    }
    (any && total > 0).then_some(total)
}

/// A request map: static names and scalar values read as `config`-only
/// templates.
fn templates(value: Option<&Value>) -> std::result::Result<Vec<(String, Template)>, AuthIssue> {
    let Some(map) = value else {
        return Ok(Vec::new());
    };
    map.as_object()
        .ok_or(AuthIssue::SessionUnsupported)?
        .iter()
        .map(|(name, value)| {
            if name.is_empty() || name.contains(['{', '}', '\r', '\n']) {
                return Err(AuthIssue::SessionUnsupported);
            }
            if !matches!(value, Value::String(_) | Value::Number(_) | Value::Bool(_)) {
                return Err(AuthIssue::SessionUnsupported);
            }
            let template = scalar(value)
                .ok()
                .and_then(|v| Template::parse(&v).ok())
                .filter(Template::config_only)
                .ok_or(AuthIssue::SessionUnsupported)?;
            Ok((name.clone(), template))
        })
        .collect()
}

/// Every string in a JSON body is a `config`-only template.
fn config_only_body(value: &Value, depth: usize) -> bool {
    depth <= 32
        && match value {
            Value::String(text) => Template::parse(text).is_ok_and(|t| t.config_only()),
            Value::Array(items) => items.iter().all(|v| config_only_body(v, depth + 1)),
            Value::Object(map) => map.values().all(|v| config_only_body(v, depth + 1)),
            _ => true,
        }
}

/// Parameter names that carry credentials on the wire without containing a word the secret
/// scan knows (`key`, `sig`, `auth`, `pwd`, ...), after dropping separators and case.
fn credential_like_parameter(name: &str) -> bool {
    let flat: String = name
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .collect::<String>()
        .to_ascii_lowercase();
    [
        "key",
        "sig",
        "auth",
        "pwd",
        "pass",
        "cred",
        "bearer",
        "jwt",
        "session",
        "sid",
        "nonce",
        "signature",
        "apikey",
    ]
    .iter()
    .any(|word| flat.contains(word))
}

/// A fully literal `https` URL whose query is a few plain `name=value` pairs: no template, no
/// fragment or userinfo, no parameter name that looks like a credential, and short values
/// of URL-safe characters. Such a query holds nothing secret and nothing computed.
/// A literal `https` URL with a path and no query, fragment, userinfo or template: written in the
/// manifest, so there is nothing computed to check.
fn literal_plain_url(text: &str) -> bool {
    !text.contains(['{', '}', '#', '@', ' ', '\\', '?'])
        && !text.chars().any(char::is_control)
        && safe_url(text).is_ok_and(|url| url.username().is_empty() && url.password().is_none())
}

fn literal_plain_query_url(text: &str) -> bool {
    if text.contains(['{', '}', '#', '@', ' ', '\\']) || text.chars().any(char::is_control) {
        return false;
    }
    let Some(url) = safe_url(text).ok() else {
        return false;
    };
    let Some(query) = text.split_once('?').map(|(_, query)| query) else {
        return false;
    };
    let pairs: Vec<&str> = query.split('&').collect();
    url.password().is_none()
        && url.username().is_empty()
        && !query.is_empty()
        && pairs.len() <= 8
        && pairs.iter().all(|pair| {
            pair.split_once('=').is_some_and(|(name, value)| {
                !name.is_empty()
                    && name.len() <= 64
                    && value.len() <= 256
                    && !crate::validation::secret_key(name)
                    && !credential_like_parameter(name)
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
                    && value.bytes().all(|b| {
                        b.is_ascii_alphanumeric()
                            || matches!(b, b'_' | b'-' | b'.' | b':' | b'/' | b'~' | b'+' | b',')
                    })
            })
        })
}

/// The login endpoint: `url`, or `url_base` joined with `path` as stream
/// requests join them, staying on the base origin.
fn login_url(
    r: &Map<String, Value>,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<String, AuthIssue> {
    let text = |key: &str| {
        r.get(key)
            .map(|v| v.as_str().ok_or(AuthIssue::LoginEndpoint))
    };
    let (base, path) = match (text("url"), text("url_base"), text("path")) {
        (Some(url), None, None) => (url?, None),
        (None, Some(base), path) => (base?, path.transpose()?),
        _ => return Err(AuthIssue::SessionUnsupported),
    };
    // A literal base may carry a plain query (`https://auth.example/token?service=x`) when
    // there is no path to join: it is sent as written. Anything computed stays refused.
    if path.is_none_or(str::is_empty) && (literal_plain_query_url(base) || literal_plain_url(base))
    {
        return Ok(base.to_owned());
    }
    // With no path to join, the whole URL may come from one config read (a provider's
    // `{{ config['token_refresh_endpoint'] }}`), as an OAuth token endpoint's may.
    let Some(path) = path.filter(|p| !p.is_empty()) else {
        return endpoint_whole_url(Some(base), config, is_secret).map_err(endpoint_issue);
    };
    let base = endpoint(Some(base), config, is_secret).map_err(endpoint_issue)?;
    let path = render_safe(Some(path), config, is_secret).map_err(endpoint_issue)?;
    if path.contains(['?', '#', '\\']) {
        return Err(AuthIssue::LoginEndpoint);
    }
    let base = safe_url(&base).map_err(|_| AuthIssue::LoginEndpoint)?;
    let joined = join_request_path(&base, &path).map_err(|_| AuthIssue::LoginEndpoint)?;
    if joined.origin() != base.origin() || joined.query().is_some() {
        return Err(AuthIssue::LoginEndpoint);
    }
    safe_url(joined.as_str()).map_err(|_| AuthIssue::LoginEndpoint)?;
    Ok(joined.into())
}

/// A user name that is a plain config value the connection sets: the sole config read of `field`,
/// present in `config`. The name names the account; the password is the credential.
fn plain_user_name(
    a: &Value,
    field: &str,
    config: &Map<String, Value>,
) -> std::result::Result<String, AuthIssue> {
    a.get(field)
        .and_then(Value::as_str)
        .and_then(|text| Template::parse(text).ok())
        .and_then(|template| template.sole_config_path())
        .filter(|path| crate::secret_paths::lookup(config, path).is_some())
        .ok_or(AuthIssue::Secret)
}

fn login_auth(
    a: Option<&Value>,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<Option<LoginAuth>, AuthIssue> {
    let Some(a) = a else { return Ok(None) };
    let object = a.as_object().ok_or(AuthIssue::SessionUnsupported)?;
    let only = |allowed: &[&str]| {
        object
            .keys()
            .all(|k| k == "type" || allowed.contains(&k.as_str()))
    };
    Ok(match a.get("type").and_then(Value::as_str) {
        Some("NoAuth") if only(&[]) => None,
        Some("BasicHttpAuthenticator") if only(&["username", "password"]) => {
            let password = a
                .get("password")
                .and_then(Value::as_str)
                .filter(|p| !p.is_empty())
                .map(|_| credential(a, "password", is_secret))
                .transpose()?;
            // The user name may be a plain config value the connection sets, as some providers allow:
            // it names the account, the password is the credential.
            let username = credential(a, "username", is_secret)
                .or_else(|_| plain_user_name(a, "username", config))?;
            Some(LoginAuth::Basic { username, password })
        }
        Some("ApiKeyAuthenticator") if only(&["api_token", "inject_into", "header"]) => {
            let option = match (a.get("inject_into"), a.get("header")) {
                (Some(o), None) => super::auth_option(o, AuthIssue::SessionUnsupported)?,
                (None, Some(Value::String(name)))
                    if !name.is_empty() && !name.contains(['{', '}']) =>
                {
                    OptionField {
                        header: true,
                        name: super::auth_header(name)?,
                        ..Default::default()
                    }
                }
                _ => return Err(AuthIssue::SessionUnsupported),
            };
            Some(LoginAuth::ApiKey {
                key: credential(a, "api_token", is_secret)?,
                option,
            })
        }
        _ => return Err(AuthIssue::SessionUnsupported),
    })
}

fn login(
    r: &Value,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<Login, AuthIssue> {
    let object = r
        .as_object()
        .filter(|o| o.get("type").and_then(Value::as_str) == Some("HttpRequester"))
        .ok_or(AuthIssue::SessionUnsupported)?;
    if object
        .keys()
        .any(|k| k != "type" && !LOGIN_FIELDS.contains(&k.as_str()))
    {
        return Err(AuthIssue::SessionUnsupported);
    }
    // The login is sent through `auth_send`, which retries a 429, a 5xx and a transport failure
    // inside the run's budgets. A plain handler (retry count and backoff) asks for no more; one
    // with response filters would change what counts as a failure, and is not supported.
    if let Some(handler) = object.get("error_handler")
        && !handler.as_object().is_some_and(|handler| {
            handler.get("type").and_then(Value::as_str) == Some("DefaultErrorHandler")
                && handler
                    .keys()
                    .all(|k| matches!(k.as_str(), "type" | "max_retries" | "backoff_strategies"))
        })
    {
        return Err(AuthIssue::SessionUnsupported);
    }
    let url = login_url(object, config, is_secret)?;
    let method = match object.get("http_method").map(Value::as_str) {
        None | Some(Some("GET")) => HttpMethod::Get,
        Some(Some("POST")) => HttpMethod::Post,
        _ => return Err(AuthIssue::SessionUnsupported),
    };
    let query = templates(object.get("request_parameters"))?;
    let headers: Vec<(String, Template)> = templates(object.get("request_headers"))?
        .into_iter()
        .map(|(name, template)| (name.to_ascii_lowercase(), template))
        .collect();
    let (body, form) = login_body(object)?;
    if method == HttpMethod::Get && body.is_some() {
        return Err(AuthIssue::SessionUnsupported);
    }
    let mut seen = BTreeSet::new();
    for (name, template) in &headers {
        if !header_name_ok(name) {
            return Err(AuthIssue::SessionUnsupported);
        }
        if !seen.insert((true, name.clone())) {
            return Err(AuthIssue::Collision);
        }
        // A literal content type of the body's own kind, and no other.
        if name == "content-type"
            && !(template.config_keys().is_empty()
                && template
                    .render(&super::token::static_context(&Map::new()))
                    .is_ok_and(|v| v.eq_ignore_ascii_case(if form { FORM } else { JSON })))
        {
            return Err(AuthIssue::SessionUnsupported);
        }
    }
    // A literal query on the login URL counts too: a parameter may not repeat one of its names.
    if let Some((_, literal)) = url.split_once('?') {
        for pair in literal.split('&') {
            let name = pair.split_once('=').map_or(pair, |(name, _)| name);
            if !seen.insert((false, name.to_owned())) {
                return Err(AuthIssue::Collision);
            }
        }
    }
    for (name, _) in &query {
        if !seen.insert((false, name.clone())) {
            return Err(AuthIssue::Collision);
        }
    }
    let auth = login_auth(object.get("authenticator"), config, is_secret)?;
    let reserved = match &auth {
        None => None,
        Some(LoginAuth::Basic { .. }) => Some((true, "authorization".to_owned())),
        Some(LoginAuth::ApiKey { option, .. }) => Some(if option.header {
            (true, option.name.to_ascii_lowercase())
        } else {
            (false, option.name.clone())
        }),
    };
    if let Some(reserved) = reserved
        && !seen.insert(reserved)
    {
        return Err(AuthIssue::Collision);
    }
    Ok(Login {
        transport: crate::execution::requester_transport::parse(object)
            .map_err(|_| AuthIssue::SessionUnsupported)?,
        url,
        method,
        query,
        headers,
        body,
        form,
        auth,
    })
}

/// The login body: `request_body_json`, `request_body_data` (a form) or a typed `request_body`
/// (`RequestBodyJsonObject` or `RequestBodyUrlEncodedForm`), only one of them, and every value a
/// template over config. An empty object sends no body, as the CDK sends none for a falsy one.
fn login_body(
    object: &Map<String, Value>,
) -> std::result::Result<(Option<BodyValue>, bool), AuthIssue> {
    let unsupported = AuthIssue::SessionUnsupported;
    let declared: Vec<&str> = ["request_body_json", "request_body_data", "request_body"]
        .into_iter()
        .filter(|key| object.contains_key(*key))
        .collect();
    let (value, form) = match declared.as_slice() {
        [] => return Ok((None, false)),
        ["request_body_json"] => (&object["request_body_json"], false),
        ["request_body_data"] => (&object["request_body_data"], true),
        ["request_body"] => {
            let typed = object["request_body"].as_object().ok_or(unsupported)?;
            if typed
                .keys()
                .any(|key| !matches!(key.as_str(), "type" | "value"))
            {
                return Err(unsupported);
            }
            let form = match typed.get("type").and_then(Value::as_str) {
                Some("RequestBodyJsonObject") => false,
                Some("RequestBodyUrlEncodedForm") => true,
                _ => return Err(unsupported),
            };
            (typed.get("value").ok_or(unsupported)?, form)
        }
        _ => return Err(unsupported),
    };
    let fields = value.as_object().ok_or(unsupported)?;
    if fields.is_empty() {
        return Ok((None, false));
    }
    // A form has flat text fields; a JSON body may nest.
    if !config_only_body(value, 0)
        || (form
            && !fields
                .values()
                .all(|v| matches!(v, Value::String(_) | Value::Number(_) | Value::Bool(_))))
    {
        return Err(unsupported);
    }
    Ok((
        Some(BodyValue::compile(value, 0).map_err(|_| unsupported)?),
        form,
    ))
}

/// The shared `SessionTokenAuthenticator` check: validation and the
/// compiler both call it, so both reach one verdict.
pub(in crate::execution) fn check(
    a: &Value,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<Session, AuthIssue> {
    let unsupported = AuthIssue::SessionUnsupported;
    let object = a.as_object().ok_or(unsupported)?;
    if object
        .keys()
        .any(|k| k != "type" && !SESSION_FIELDS.contains(&k.as_str()))
    {
        return Err(unsupported);
    }
    if let Some(decoder) = a.get("decoder")
        && (decoder.get("type").and_then(Value::as_str) != Some("JsonDecoder")
            || decoder.as_object().is_none_or(|d| d.len() != 1))
    {
        return Err(unsupported);
    }
    let path = a
        .get("session_token_path")
        .and_then(Value::as_array)
        .filter(|parts| !parts.is_empty())
        .ok_or(unsupported)?
        .iter()
        .map(|part| {
            part.as_str()
                .filter(|s| !s.is_empty() && !s.contains(['{', '}']))
                .map(str::to_owned)
                .ok_or(unsupported)
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let lifetime = match a.get("expiration_duration") {
        None => DEFAULT_LIFETIME_SECS,
        Some(value) => value
            .as_str()
            .and_then(duration_secs)
            .ok_or(unsupported)?
            .min(MAX_LIFETIME_SECS),
    };
    let injection = {
        let r = a.get("request_authentication").ok_or(unsupported)?;
        let fields = r.as_object().ok_or(unsupported)?;
        match r.get("type").and_then(Value::as_str) {
            Some("Bearer") if fields.len() == 1 => Injection::Bearer,
            Some("ApiKey")
                if fields
                    .keys()
                    .all(|k| matches!(k.as_str(), "type" | "inject_into" | "api_token")) =>
            {
                let option =
                    super::auth_option(r.get("inject_into").ok_or(unsupported)?, unsupported)?;
                let template = match r.get("api_token") {
                    None => TokenTemplate(vec![None]),
                    Some(text) => text
                        .as_str()
                        .and_then(TokenTemplate::parse)
                        .ok_or(unsupported)?,
                };
                Injection::ApiKey { option, template }
            }
            _ => return Err(unsupported),
        }
    };
    let login = login(
        a.get("login_requester").ok_or(unsupported)?,
        config,
        is_secret,
    )?;
    Ok(Session {
        login,
        path,
        lifetime,
        injection,
    })
}

/// A legacy session URL: the CDK's `f"{api_url}{path}"` string join, kept
/// on the base's scheme, host, and port. Both templates render from
/// non-secret, URL-component-safe config. The join must meet at a `/` (the
/// base ends with one or the path starts with one), and the path may not
/// start with `//` or contain `@ : ? # \`, whitespace, or control
/// characters, so it can never reach another authority.
fn legacy_url(
    base: &str,
    path: &str,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<String, AuthIssue> {
    // A base that is one config read holds the whole API address: its host is vetted
    // as a bare host, which the per-character rule of `render_safe` cannot express for a URL.
    let whole_address = Template::parse(base)
        .ok()
        .and_then(|template| template.sole_config_read().map(str::to_owned))
        .filter(|key| !is_secret(key))
        .and_then(|key| crate::secret_paths::lookup(config, &key))
        .and_then(|value| scalar(value).ok());
    let base = match whole_address {
        Some(address) if session_host_url(&address) => address,
        Some(_) => return Err(AuthIssue::LoginHost),
        None => render_safe(Some(base), config, is_secret).map_err(endpoint_issue)?,
    };
    let path = render_safe(Some(path), config, is_secret).map_err(endpoint_issue)?;
    let origin = safe_url(&base).map_err(|_| AuthIssue::LoginEndpoint)?;
    if base.contains('?')
        || path.is_empty()
        || !(base.ends_with('/') || path.starts_with('/'))
        || path.starts_with("//")
        || path.chars().any(|c| {
            matches!(c, '@' | ':' | '?' | '#' | '\\') || c.is_whitespace() || c.is_control()
        })
    {
        return Err(AuthIssue::LoginEndpoint);
    }
    let joined = safe_url(&format!("{base}{path}")).map_err(|_| AuthIssue::LoginEndpoint)?;
    if joined.origin() != origin.origin() || joined.query().is_some() {
        return Err(AuthIssue::LoginEndpoint);
    }
    Ok(joined.into())
}

/// The shared `LegacySessionTokenAuthenticator` check. `base` is the
/// requester's `url` or `url_base` template, which the CDK prefixes to
/// `login_url` and `validate_session_url`.
pub(in crate::execution) fn check_legacy(
    a: &Value,
    base: Option<&str>,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<Legacy, AuthIssue> {
    let unsupported = AuthIssue::LegacyUnsupported;
    let object = a.as_object().ok_or(unsupported)?;
    if object
        .keys()
        .any(|k| k != "type" && !LEGACY_FIELDS.contains(&k.as_str()))
    {
        return Err(unsupported);
    }
    let name = |field: &str| {
        a.get(field)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty() && !s.contains(['{', '}']))
            .ok_or(unsupported)
    };
    let header = name("header")?.to_ascii_lowercase();
    let header = super::auth_header(&header)?;
    let token_key = name("session_token_response_key")?.to_owned();
    let filled = |field: &str| {
        a.get(field)
            .is_some_and(|v| v.as_str().is_none_or(|s| !s.is_empty()))
    };
    let session_token = filled("session_token")
        .then(|| credential(a, "session_token", is_secret))
        .transpose()?;
    // The user name follows the Basic login: a plain config value the connection sets is enough,
    // the password stays a secret reference.
    let credentials = (filled("username") || filled("password"))
        .then(|| {
            Ok::<_, AuthIssue>((
                credential(a, "username", is_secret)
                    .or_else(|_| plain_user_name(a, "username", config))?,
                credential(a, "password", is_secret)?,
            ))
        })
        .transpose()?;
    if session_token.is_none() && credentials.is_none() {
        return Err(unsupported);
    }
    let url = |field: &str| {
        let path = a
            .get(field)
            .and_then(Value::as_str)
            .ok_or(AuthIssue::LoginEndpoint)?;
        legacy_url(
            base.ok_or(AuthIssue::LoginEndpoint)?,
            path,
            config,
            is_secret,
        )
    };
    Ok(Legacy {
        header,
        login_url: url("login_url")?,
        validate_url: url("validate_session_url")?,
        token_key,
        session_token,
        credentials,
    })
}

impl Login {
    fn request(&self, context: &Context<'_>) -> Result<HttpRequest> {
        let secret = |key: &str| {
            scalar(crate::secret_paths::lookup(context.config, key).ok_or(ExecutionError::Secret)?)
        };
        let mut url = safe_url(&self.url)?;
        let mut headers = BTreeMap::new();
        let mut header = |name: String, value: String| {
            if !header_value_ok(&value) {
                return Err(ExecutionError::UnsafeRequest);
            }
            headers.insert(name, value);
            Ok(())
        };
        for (name, template) in &self.headers {
            header(name.clone(), template.render(context)?)?;
        }
        let mut query = Vec::new();
        for (name, template) in &self.query {
            query.push((name.clone(), template.render(context)?));
        }
        match &self.auth {
            None => {}
            Some(LoginAuth::Basic { username, password }) => {
                let username = secret(username)?;
                let password = password.as_deref().map(secret).transpose()?;
                header(
                    "authorization".into(),
                    format!(
                        "Basic {}",
                        STANDARD.encode(format!("{username}:{}", password.unwrap_or_default()))
                    ),
                )?;
            }
            Some(LoginAuth::ApiKey { key, option }) if option.header => {
                header(option.name.to_ascii_lowercase(), secret(key)?)?;
            }
            Some(LoginAuth::ApiKey { key, option }) => {
                query.push((option.name.clone(), secret(key)?));
            }
        }
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(&query);
        }
        let body = self
            .body
            .as_ref()
            .map(|b| b.render(context, 0))
            .transpose()?
            .map(|v| {
                if self.form {
                    let mut form = url::form_urlencoded::Serializer::new(String::new());
                    for (name, value) in v.as_object().ok_or(ExecutionError::Configuration)? {
                        form.append_pair(name, &scalar(value)?);
                    }
                    Ok(form.finish().into_bytes())
                } else {
                    serde_json::to_vec(&v).map_err(|_| ExecutionError::Configuration)
                }
            })
            .transpose()?;
        if let Some(body) = &body {
            if body.len() > MAX_TOKEN_BYTES {
                return Err(ExecutionError::Budget);
            }
            headers
                .entry("content-type".into())
                .or_insert_with(|| if self.form { FORM } else { JSON }.into());
        }
        Ok(HttpRequest {
            transport: self.transport,
            url: url.into(),
            method: self.method,
            headers,
            body,
            json_rpc_id: None,
        })
    }
}

/// A session token from a decoded login response: a usable string, or a
/// number in its decimal form.
fn token_value(value: Option<&Value>) -> Result<String> {
    let value = match value {
        None | Some(Value::Null) => return Err(ExecutionError::SessionTokenMissing),
        Some(Value::String(s)) if s.is_empty() => return Err(ExecutionError::SessionTokenMissing),
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        Some(_) => return Err(ExecutionError::SessionTokenMalformed),
    };
    if usable(&value) {
        Ok(value)
    } else {
        Err(ExecutionError::SessionTokenMalformed)
    }
}

/// The value at `path`: object keys, or array indices for arrays.
fn at_path<'a>(value: &'a Value, path: &[String]) -> Option<&'a Value> {
    path.iter().try_fold(value, |value, key| match value {
        Value::Object(map) => map.get(key),
        Value::Array(items) => key.parse::<usize>().ok().and_then(|i| items.get(i)),
        _ => None,
    })
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    fn token_for(&self, value: String, lifetime: i64) -> Token {
        let now = self.clock.now();
        Token {
            value,
            refresh_at: Some(refresh_at(now, now + chrono::Duration::seconds(lifetime))),
        }
    }

    /// Log in with the session's login requester.
    pub(in crate::execution) fn session_token(&mut self, session: &Session) -> Result<Token> {
        let empty = Map::new();
        let request = session.login.request(&Context {
            config: &self.config,
            partition: &empty,
            interval: &empty,
            state: &empty,
            now: self.now,
        })?;
        let (response, attempts) =
            self.auth_send(&request, ExecutionError::SessionLoginEndpoint)?;
        let diagnostic = super::token::response_diagnostic(response.status, attempts)
            .with_request_id(&response.headers);
        if !(200..300).contains(&response.status) {
            return Err(ExecutionError::SessionLoginEndpoint.with_http_diagnostic(diagnostic));
        }
        let json = crate::parse_strict_json(&response.body).map_err(|_| {
            ExecutionError::SessionTokenMalformed.with_http_diagnostic(diagnostic.clone())
        })?;
        let value = token_value(at_path(&json, &session.path))
            .map_err(|error| error.with_http_diagnostic(diagnostic))?;
        Ok(self.token_for(value, session.lifetime))
    }

    /// Use the pre-defined token once validation accepts it; otherwise log
    /// in with the username and password.
    pub(in crate::execution) fn legacy_token(&mut self, legacy: &Legacy) -> Result<Token> {
        let secret = |runner: &Self, key: &str| {
            scalar(crate::secret_paths::lookup(&runner.config, key).ok_or(ExecutionError::Secret)?)
        };
        let mut validation_failure = None;
        if let Some(key) = &legacy.session_token {
            let token = secret(self, key)?;
            if !token.is_empty() {
                if !usable(&token) {
                    return Err(ExecutionError::Secret);
                }
                let request = HttpRequest {
                    transport: Default::default(),
                    url: safe_url(&legacy.validate_url)?.into(),
                    method: HttpMethod::Get,
                    headers: BTreeMap::from([(legacy.header.clone(), token.clone())]),
                    body: None,
                    json_rpc_id: None,
                };
                let (response, attempts) =
                    self.auth_send(&request, ExecutionError::SessionLoginEndpoint)?;
                let diagnostic = super::token::response_diagnostic(response.status, attempts)
                    .with_request_id(&response.headers);
                match response.status {
                    200..=299 => return Ok(self.token_for(token, DEFAULT_LIFETIME_SECS)),
                    401 => validation_failure = Some(diagnostic),
                    _ => {
                        return Err(
                            ExecutionError::SessionLoginEndpoint.with_http_diagnostic(diagnostic)
                        );
                    }
                }
            }
        }
        let validation_context = |error: ExecutionError| match &validation_failure {
            Some(diagnostic) if error.source_http_diagnostic().is_none() => {
                error.with_http_diagnostic(diagnostic.clone())
            }
            _ => error,
        };
        let Some((username, password)) = &legacy.credentials else {
            return Err(validation_context(ExecutionError::SessionLoginEndpoint));
        };
        let (username, password) = (secret(self, username)?, secret(self, password)?);
        if username.is_empty() || password.is_empty() {
            return Err(validation_context(ExecutionError::SessionLoginEndpoint));
        }
        let body = serde_json::to_vec(&serde_json::json!({
            "username": username,
            "password": password,
        }))
        .map_err(|_| ExecutionError::Configuration)?;
        if body.len() > MAX_TOKEN_BYTES {
            return Err(validation_context(ExecutionError::Budget));
        }
        let request = HttpRequest {
            transport: Default::default(),
            url: safe_url(&legacy.login_url)?.into(),
            method: HttpMethod::Post,
            headers: BTreeMap::from([("content-type".into(), JSON.into())]),
            body: Some(body),
            json_rpc_id: None,
        };
        let (response, attempts) = self
            .auth_send(&request, ExecutionError::SessionLoginEndpoint)
            .map_err(validation_context)?;
        let diagnostic = super::token::response_diagnostic(response.status, attempts)
            .with_request_id(&response.headers);
        if !(200..300).contains(&response.status) {
            return Err(ExecutionError::SessionLoginEndpoint.with_http_diagnostic(diagnostic));
        }
        let json = crate::parse_strict_json(&response.body)
            .ok()
            .filter(Value::is_object)
            .ok_or_else(|| {
                ExecutionError::SessionTokenMalformed.with_http_diagnostic(diagnostic.clone())
            })?;
        let value = token_value(json.get(&legacy.token_key))
            .map_err(|error| error.with_http_diagnostic(diagnostic))?;
        Ok(self.token_for(value, DEFAULT_LIFETIME_SECS))
    }
}
