//! Authenticators and the secret version pins their credentials resolve through.
//!
//! The static authenticators (`NoAuth`, `ApiKeyAuthenticator`,
//! `BasicHttpAuthenticator`, `BearerAuthenticator`) render from secret
//! config into the request itself; an API key may also go into a top-level
//! JSON body field. The token authenticators live in their own modules and
//! share [`token`]: the in-memory token cache, the refresh margin, and the
//! bounded auth-endpoint request. The runner sets their credential on every
//! send, retries included.
//!
//! - `oauth`: `OAuthAuthenticator` grants and the pre-supplied token.
//! - `jwt`: `JwtAuthenticator` signing.
//! - `hmac`, `sigv4`: request signers, set on each send.
//! - `pbes2`: the encrypted PKCS#8 key decryption that `jwt` signs with.
//! - `session`: `SessionTokenAuthenticator` and `LegacySessionTokenAuthenticator`.
//! - `selective`: `SelectiveAuthenticator` resolution while compiling.
//!
//! Validation and the compiler share each check ([`check`] and the
//! `oauth_*` rules), so both reach one verdict.
mod cache;
mod hmac;
mod jwt;
mod oauth;
mod oauth_errors;
mod pbes2;
mod pool;
mod selective;
mod session;
mod sigv4;
mod token;

use super::compile::{fields_of, static_name, string};
use super::request::{OptionField, credential_header_ok, credential_option, header_value_ok};
use super::runner::Runner;
use super::secret_refs::SecretRefs;
use super::{Clock, ExecutionError, HttpPort, HttpRequest, RecordSink, Result, Stream};
use crate::expression::{Context, Template};
use crate::extensions::Extension;
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use serde_json::{Map, Value};
use std::sync::Arc;

pub(super) use cache::{AuthReceipt, CachedAuthorization, TokenCache};
use hmac::Hmac;
pub(crate) use jwt::JWT_FIELDS;
use jwt::Jwt;
use oauth::OAuth;
pub(super) use oauth::latest_version;
pub(crate) use oauth::{
    OAUTH_FIELDS, OAuthForm, OAuthIssue, oauth_credential, oauth_credential_in, oauth_credentials,
    oauth_endpoint_in, oauth_form, oauth_headers, oauth_scopes, oauth_templates, oauth_updater,
};
pub(crate) use oauth_errors::oauth_error_classifier;
pub(super) use pool::{PoolRun, TokenPool, Verdict};
pub(crate) use selective::{SELECTIVE_FIELDS, Unselected, effective, selected, unselected};
use session::{Injection, Legacy, Session};
pub(crate) use session::{LEGACY_FIELDS, SESSION_FIELDS, TokenTemplate};
use sigv4::Sigv4;
pub use sigv4::{SigV4Credentials, SigV4Error, SigV4Scope, sigv4_headers};
pub(super) use token::{Token, static_context, url_component_safe};

/// The password of a `BasicHttpAuthenticator`: a secret `config` key, or the one-character
/// placeholder some APIs take beside an API key sent as the username (`x`), which no
/// credential fits in.
#[derive(Clone)]
pub(super) enum BasicPassword {
    Config(String),
    Placeholder(String),
}

/// The user name of a `BasicHttpAuthenticator`: a config key (a secret or a plain value), or text
/// written in the manifest beside a password that is a secret reference (`api` for a provider's key).
#[derive(Clone)]
pub(super) enum BasicUser {
    Config(String),
    Literal(String),
}

/// Whether `text` can be written as a user name: plain, bounded, and without the `:` that
/// separates it from the password.
pub(crate) fn literal_user(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 128
        && !text
            .chars()
            .any(|c| c.is_control() || matches!(c, '{' | '}' | ':'))
}

/// Whether `text` is such a placeholder: one ASCII alphanumeric character, or a lowercase snake_case word.
pub(crate) fn password_placeholder(text: &str) -> bool {
    // A Basic password that is the word `api_token`: a snake_case name with no digit or capital is
    // a fixed word of the API, not a key a person chose.
    (text.len() == 1 && text.bytes().all(|b| b.is_ascii_alphanumeric()))
        || (text.contains('_')
            && (4..=32).contains(&text.len())
            && text.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
            && !text.starts_with('_')
            && !text.ends_with('_'))
}

/// Whether a password reads a config key the pipeline neither maps to a secret nor sets
/// (for example `{{ config['unused_password'] }}`): an undefined name renders as empty
/// text, so the password is empty. A key that is set stays a credential and needs its mapping.
pub(crate) fn undefined_password(
    text: &str,
    config: &Map<String, Value>,
    is_secret: impl Fn(&str) -> bool,
) -> bool {
    Template::parse(text)
        .ok()
        .and_then(|template| template.sole_config_path())
        .is_some_and(|key| !is_secret(&key) && crate::secret_paths::lookup(config, &key).is_none())
}

/// One piece of an API key's token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TokenPart {
    Text(String),
    /// The config path of a secret reference.
    Secret(String),
}

#[derive(Clone)]
pub(super) enum Authenticator {
    ApiKey {
        option: OptionField,
        /// The token: literal text and the secrets it reads (`Token token={{ ... }}`, or
        /// `UserId={{ ... }}, UserToken={{ ... }}`).
        parts: Vec<TokenPart>,
    },
    /// An API key in a top-level body field: a JSON field, or a form field (`body_data`).
    ApiKeyBody {
        key: String,
        field: String,
        form: bool,
    },
    Basic {
        username: BasicUser,
        password: Option<BasicPassword>,
    },
    Bearer {
        token: String,
    },
    OAuth(Arc<Dynamic<OAuth>>),
    Jwt(Arc<Dynamic<Jwt>>),
    /// A request-signing authenticator: each request is signed just before it is sent, from the
    /// run's config. It holds no token, so it is not `dynamic`.
    Sigv4(Arc<Sigv4>),
    /// A generic HMAC request signer: set just before each send, like a SigV4 signature.
    Hmac(Arc<Hmac>),
    /// Several credentials for one API, rotated per request. Like a signature, it is set just
    /// before each send; it holds only the config keys of its credentials.
    TokenPool(Arc<TokenPool>),
    Session(Arc<Dynamic<Session>>),
    Legacy(Arc<Dynamic<Legacy>>),
}

/// A token authenticator's declaration. Streams with identical declarations
/// share one cached token, keyed by `id`.
pub(super) struct Dynamic<T> {
    pub(super) id: usize,
    pub(super) inner: T,
}

fn authorization() -> OptionField {
    OptionField {
        header: true,
        name: "Authorization".into(),
        ..Default::default()
    }
}

impl Authenticator {
    pub(super) fn session_transport(&self) -> Option<super::HttpTransportOptions> {
        match self {
            Self::Session(session) => Some(session.inner.transport()),
            _ => None,
        }
    }
    fn token_id(&self) -> Option<usize> {
        match self {
            Self::OAuth(d) => Some(d.id),
            Self::Jwt(d) => Some(d.id),
            Self::Session(d) => Some(d.id),
            Self::Legacy(d) => Some(d.id),
            _ => None,
        }
    }

    /// The header or query parameter the credential occupies, if any.
    pub(super) fn option(&self) -> Option<OptionField> {
        Some(match self {
            Self::ApiKey { option, .. } => option.clone(),
            Self::ApiKeyBody { .. } | Self::Sigv4(_) | Self::Hmac(_) => return None,
            Self::TokenPool(pool) => pool.option(),
            Self::Basic { .. } | Self::Bearer { .. } | Self::OAuth(_) => authorization(),
            Self::Jwt(jwt) => jwt.inner.option.clone(),
            Self::Session(session) => session.inner.option(),
            Self::Legacy(legacy) => OptionField {
                header: true,
                name: legacy.inner.header.clone(),
                ..Default::default()
            },
        })
    }

    /// Whether the runner sets the credential on each send.
    pub(super) fn dynamic(&self) -> bool {
        matches!(
            self,
            Self::OAuth(_) | Self::Jwt(_) | Self::Session(_) | Self::Legacy(_)
        )
    }

    /// Offline checks of a token authenticator's own requests and templates,
    /// with placeholder credentials, so a missing config key fails before
    /// any effect.
    pub(super) fn preflight(&self, context: &Context<'_>) -> Result<()> {
        match self {
            Self::OAuth(oauth) => oauth.inner.preflight(context),
            Self::Jwt(jwt) => jwt.inner.preflight(context),
            Self::Session(session) => session.inner.preflight(context),
            _ => Ok(()),
        }
    }
}

/// Why a token authenticator, a selective declaration, or API-key body
/// injection fails a rule validation and the compiler share. Carries no
/// value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AuthIssue {
    /// A credential is not a sole `config` reference to a secret reference.
    Secret,
    JwtUnsupported,
    /// A JWT header, claim, or prefix template reads a secret reference.
    JwtSecretTemplate,
    /// A credential header name Runnel may not send.
    HeaderName,
    SessionUnsupported,
    /// A login or validation URL is not a safe `https` endpoint.
    LoginEndpoint,
    /// A config value substituted into a login URL is not URL-component safe.
    LoginEndpointConfig,
    /// A config value that supplies a legacy session API's whole address does not hold a bare host.
    LoginHost,
    LegacyUnsupported,
    SelectiveUnsupported,
    SelectionMissing,
    SelectionUnknown,
    SelectionUnsupported,
    ApiKeyBody,
    /// The credential's location is already used by the request.
    Collision,
    /// A SigV4 declaration outside the supported subset: its fields, its scope, or its scope value.
    Sigv4Unsupported,
    /// An HMAC signer outside the supported subset: its fields, its algorithm, its encoding, its headers or its text to sign.
    HmacUnsupported,
    /// A token pool outside the supported subset: its fields, its credentials, its header or its rest.
    TokenPoolUnsupported,
}

impl AuthIssue {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::Secret => "RNL-SECRET-REFERENCE-REQUIRED",
            Self::JwtUnsupported => "RNL-AUTH-JWT-UNSUPPORTED",
            Self::JwtSecretTemplate => "RNL-AUTH-JWT-SECRET-TEMPLATE",
            Self::HeaderName => "RNL-AUTH-HEADER-UNSAFE",
            Self::SessionUnsupported => "RNL-AUTH-SESSION-UNSUPPORTED",
            Self::LoginEndpoint => "RNL-AUTH-SESSION-ENDPOINT-UNSAFE",
            Self::LoginEndpointConfig => "RNL-AUTH-SESSION-ENDPOINT-CONFIG-UNSAFE",
            Self::LoginHost => "RNL-AUTH-SESSION-HOST-INVALID",
            Self::LegacyUnsupported => "RNL-AUTH-LEGACY-SESSION-UNSUPPORTED",
            Self::SelectiveUnsupported => "RNL-AUTH-SELECTIVE-UNSUPPORTED",
            Self::SelectionMissing => "RNL-AUTH-SELECTIVE-SELECTION-MISSING",
            Self::SelectionUnknown => "RNL-AUTH-SELECTIVE-SELECTION-UNKNOWN",
            Self::SelectionUnsupported => "RNL-AUTH-SELECTIVE-CHILD-UNSUPPORTED",
            Self::ApiKeyBody => "RNL-AUTH-API-KEY-BODY-UNSUPPORTED",
            Self::Collision => "RNL-AUTH-OPTION-COLLISION",
            Self::Sigv4Unsupported => "RNL-AUTH-SIGV4-UNSUPPORTED",
            Self::HmacUnsupported => "RNL-AUTH-HMAC-UNSUPPORTED",
            Self::TokenPoolUnsupported => "RNL-AUTH-TOKEN-POOL-UNSUPPORTED",
        }
    }

    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::Secret => "Authentication credentials must map to Runnel secret references.",
            Self::JwtUnsupported => {
                "JWT authenticator uses a field or value outside the supported subset: HS256/384/512, RS256/384/512, PS256/384/512, ES256, ES384, or EdDSA; token_duration of 1 to 86400 seconds; config-only header, claim, and prefix templates with scalar values and no reserved names; base64_encode_secret_key only with HMAC; a header or request-parameter request_option."
            }
            Self::JwtSecretTemplate => {
                "JWT header, claim, and header_prefix templates are sent in cleartext and may read only non-secret config; they must not reference a secret, including the signing key."
            }
            Self::HeaderName => {
                "An authenticator may not set its credential in this header: it must be an RFC 9110 token and not Host, Content-Length, Transfer-Encoding, Content-Type, or Connection."
            }
            Self::SessionUnsupported => {
                "Session token authenticator uses a field or form outside the supported subset: a login HttpRequester with url, or url_base and path; GET or POST; config-only request_headers, request_parameters, and object request_body_json; NoAuth, Basic, or API-key login authentication; a static session_token_path; an ISO 8601 expiration_duration; JsonDecoder; and Bearer or header/request-parameter API-key injection of a {{ session_token }} template."
            }
            Self::LoginEndpoint => {
                "Session login and validation URLs must render, from non-secret config only, to an https URL without query, userinfo, or fragment; clock and stream expressions are not allowed."
            }
            Self::LoginEndpointConfig => {
                "A config value substituted into a session login or validation URL must not contain / ? # @ \\ :, %, whitespace, or control characters."
            }
            Self::LoginHost => {
                "A config value that supplies a session API's address must be an https URL whose host is a bare host (letters, digits, dots and hyphens) with an optional port, followed only by a plain path: no userinfo, query, fragment, or / ? # @ \\ % in the host."
            }
            Self::LegacyUnsupported => {
                "Legacy session token authenticator needs a sendable header name, a static session_token_response_key, and a pre-defined session_token or a username and password, and no other field."
            }
            Self::SelectiveUnsupported => {
                "SelectiveAuthenticator needs a non-empty authenticator_selection_path of strings and an authenticators map, and no other field."
            }
            Self::SelectionMissing => {
                "authenticator_selection_path does not resolve to a value in the pipeline's non-secret config."
            }
            Self::SelectionUnknown => {
                "The value at authenticator_selection_path does not name an entry of authenticators."
            }
            Self::SelectionUnsupported => {
                "The selected authenticator is one Runnel does not run; custom and rate-limited multiple-token authenticators are rejected."
            }
            Self::ApiKeyBody => {
                "API-key body injection needs inject_into body_json with a static field_name, on a POST requester whose request body, if any, is a JSON object."
            }
            Self::Collision => {
                "Authentication injection conflicts with a request option or body field; remove one of the duplicates."
            }
            Self::Sigv4Unsupported => {
                "SigV4 authenticator needs access_key_id, secret_access_key, region, and service, and optionally session_token and content_type, and no other field; service is never s3, and secret_access_key and session_token are secret references."
            }
            Self::HmacUnsupported => {
                "An HMAC signer needs a secret reference, a signature_header and a string_to_sign that reads at least one request placeholder (request.method, request.path, request.query, request.path_and_query, request.host, request.body_sha256 or timestamp), may set algorithm (sha256, sha384 or sha512), encoding (hex or base64) and a timestamp_header of another name, and no other field. It cannot run a job."
            }
            Self::TokenPoolUnsupported => {
                "A token pool needs credentials: two to sixteen different secret references, and may set a header, a prefix of plain text and default_rest_seconds from 1 to 86400, and no other field. It cannot run a job or download a file."
            }
        }
    }
}

impl From<AuthIssue> for ExecutionError {
    fn from(issue: AuthIssue) -> Self {
        match issue {
            AuthIssue::Secret => Self::Secret,
            AuthIssue::LoginEndpoint
            | AuthIssue::LoginEndpointConfig
            | AuthIssue::LoginHost
            | AuthIssue::HeaderName => Self::UnsafeRequest,
            AuthIssue::JwtSecretTemplate => Self::Template,
            AuthIssue::SelectionMissing | AuthIssue::SelectionUnknown => Self::Configuration,
            AuthIssue::Collision => Self::Collision,
            _ => Self::Unsupported,
        }
    }
}

/// The requester facts an authenticator depends on.
pub(crate) struct Requester<'a> {
    /// The `url` or `url_base` template.
    endpoint: Option<&'a str>,
    post: bool,
    /// The configured JSON body (`request_body.value` or `request_body_json`).
    body: Option<&'a Value>,
}

impl<'a> Requester<'a> {
    pub(crate) fn of(q: &'a Value) -> Self {
        Self {
            endpoint: q
                .get("url")
                .or_else(|| q.get("url_base"))
                .and_then(Value::as_str),
            post: q.get("http_method").and_then(Value::as_str) == Some("POST"),
            body: q
                .get("request_body")
                .and_then(|b| b.get("value"))
                .or_else(|| q.get("request_body_json"))
                .or_else(|| q.get("request_body_data")),
        }
    }
}

/// The config key a credential field names: exactly one `config` reference
/// that maps to a secret reference.
fn credential(
    a: &Value,
    field: &str,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<String, AuthIssue> {
    oauth_credential(a, field, is_secret).map_err(|_| AuthIssue::Secret)
}

/// A credential header name: [`credential_header_ok`], or the named
/// `HeaderName` issue.
fn auth_header(name: &str) -> std::result::Result<String, AuthIssue> {
    if credential_header_ok(name) {
        Ok(name.to_owned())
    } else {
        Err(AuthIssue::HeaderName)
    }
}

/// An authenticator's `RequestOption`: a header must pass [`auth_header`];
/// any other fault is `unsupported`.
fn auth_option(v: &Value, unsupported: AuthIssue) -> std::result::Result<OptionField, AuthIssue> {
    if v.get("inject_into").and_then(Value::as_str) == Some("header")
        && let Some(name) = v.get("field_name").and_then(Value::as_str)
        && !name.contains(['{', '}'])
    {
        auth_header(name)?;
    }
    credential_option(v).map_err(|_| unsupported)
}

/// Whether an `ApiKeyAuthenticator` injects into the body: the JSON body, or a form (`body_data`).
pub(crate) fn api_key_in_body(a: &Value) -> bool {
    matches!(
        a.get("inject_into")
            .and_then(|o| o.get("inject_into"))
            .and_then(Value::as_str),
        Some("body_json" | "body_data")
    )
}

/// Whether that body is a form.
fn api_key_body_is_form(a: &Value) -> bool {
    a.get("inject_into")
        .and_then(|o| o.get("inject_into"))
        .and_then(Value::as_str)
        == Some("body_data")
}

/// API-key body injection: the static top-level field it sets.
fn api_key_body(a: &Value, requester: &Requester<'_>) -> std::result::Result<String, AuthIssue> {
    let o = a.get("inject_into").ok_or(AuthIssue::ApiKeyBody)?;
    let field = o
        .as_object()
        .filter(|o| {
            o.keys()
                .all(|k| matches!(k.as_str(), "type" | "inject_into" | "field_name"))
                && a.get("header").is_none()
        })
        .and_then(|o| o.get("field_name"))
        .and_then(Value::as_str)
        .filter(|f| !f.is_empty() && !f.contains(['{', '}', '\r', '\n']))
        .ok_or(AuthIssue::ApiKeyBody)?;
    if !requester.post {
        return Err(AuthIssue::ApiKeyBody);
    }
    match requester.body {
        None => {}
        Some(Value::Object(body)) if body.contains_key(field) => return Err(AuthIssue::Collision),
        Some(Value::Object(_)) => {}
        Some(_) => return Err(AuthIssue::ApiKeyBody),
    }
    Ok(field.to_owned())
}

/// Check a `JwtAuthenticator` declaration offline (the one inside an OAuth `profile_assertion`).
pub(crate) fn check_jwt(
    a: &Value,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<(), AuthIssue> {
    jwt::check(a, is_secret).map(|_| ())
}

/// What the shared check yields for each authenticator it covers.
enum Checked {
    Jwt(Jwt),
    Sigv4(Sigv4),
    Hmac(Hmac),
    Pool(TokenPool),
    Session(Session),
    Legacy(Legacy),
    ApiKeyBody(String, bool),
    /// Static and OAuth authenticators have their own rules.
    Other,
}

fn checked(
    a: &Value,
    requester: &Requester<'_>,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<Checked, AuthIssue> {
    Ok(match a.get("type").and_then(Value::as_str) {
        Some("JwtAuthenticator") => Checked::Jwt(jwt::check(a, is_secret)?),
        Some("CustomAuthenticator")
            if a.as_object().and_then(Extension::of) == Some(Extension::Sigv4) =>
        {
            Checked::Sigv4(sigv4::check(a, config, is_secret)?)
        }
        Some("CustomAuthenticator")
            if a.as_object().and_then(Extension::of) == Some(Extension::Hmac) =>
        {
            Checked::Hmac(hmac::check(a, is_secret)?)
        }
        Some("CustomAuthenticator")
            if a.as_object().and_then(Extension::of) == Some(Extension::TokenPool) =>
        {
            Checked::Pool(pool::check(a, is_secret)?)
        }
        Some("SessionTokenAuthenticator") => {
            Checked::Session(session::check(a, config, is_secret)?)
        }
        Some("LegacySessionTokenAuthenticator") => Checked::Legacy(session::check_legacy(
            a,
            requester.endpoint,
            config,
            is_secret,
        )?),
        Some("ApiKeyAuthenticator") if api_key_in_body(a) => {
            Checked::ApiKeyBody(api_key_body(a, requester)?, api_key_body_is_form(a))
        }
        _ => Checked::Other,
    })
}

/// The shared check of the authenticator `a` that runs on requester `q`
/// (already resolved through any selective declaration): the token
/// authenticators and API-key body injection. On success it returns where
/// a token authenticator's credential goes, for collision checks.
pub(crate) fn check(
    a: &Value,
    q: &Value,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<Option<(bool, String)>, AuthIssue> {
    let option = match checked(a, &Requester::of(q), config, is_secret)? {
        Checked::Jwt(jwt) => Some(jwt.option),
        Checked::Session(session) => Some(session.option()),
        Checked::Legacy(legacy) => Some(OptionField {
            header: true,
            name: legacy.header,
            ..Default::default()
        }),
        Checked::Pool(pool) => Some(pool.option()),
        Checked::ApiKeyBody(..) | Checked::Sigv4(_) | Checked::Hmac(_) | Checked::Other => None,
    };
    Ok(option.map(|o| (o.header, o.name)))
}

/// The config key a credential field names: exactly one `config` reference
/// that the pipeline maps to a secret reference.
/// An API key token: literal text, one plain `{{ config... }}` read, literal text. The secret is
/// the only part that is read; the text around it is sent as written, and only to the credential
/// header or parameter the authenticator names.
/// An API key's token as parts: literal text and the plain `{{ config... }}` reads it holds, in
/// order, with at least one read. The text around a read is short and plain (letters, digits,
/// spaces and ordinary punctuation, no run that looks like a key), so it cannot be a credential.
pub(crate) fn api_key_parts(text: &str) -> Option<Vec<TokenPart>> {
    let plain = |part: &str| {
        part.len() <= 64
            && part
                .chars()
                .all(|c| c.is_ascii_graphic() && !matches!(c, '{' | '}' | '%') || c == ' ')
            && !part
                .split(|c: char| !c.is_ascii_alphanumeric())
                .any(|run| run.len() >= 20)
    };
    let mut parts = Vec::new();
    let mut rest = text;
    while let Some((before, after)) = rest.split_once("{{") {
        let (inner, tail) = after.split_once("}}")?;
        if !plain(before) {
            return None;
        }
        if !before.is_empty() {
            parts.push(TokenPart::Text(before.to_owned()));
        }
        let path = Template::parse(&format!("{{{{{inner}}}}}"))
            .ok()?
            .sole_config_path()?;
        parts.push(TokenPart::Secret(path));
        rest = tail;
    }
    if !plain(rest) || parts.is_empty() {
        return None;
    }
    if !rest.is_empty() {
        parts.push(TokenPart::Text(rest.to_owned()));
    }
    Some(parts)
}

/// Whether every secret an API key's token reads has its reference (a provider reads a user id
/// and a user token, and both need one), or the text is not a token form at all.
pub(crate) fn api_key_secrets_mapped(
    token: Option<&str>,
    secret_references: &std::collections::BTreeSet<String>,
) -> bool {
    token.and_then(api_key_parts).is_none_or(|parts| {
        parts.iter().all(|part| match part {
            TokenPart::Secret(path) => secret_references.contains(path),
            TokenPart::Text(_) => true,
        })
    })
}

pub(crate) fn api_key_token(text: &str) -> Option<(String, String, String)> {
    let (prefix, rest) = text.split_once("{{")?;
    let (inner, suffix) = rest.split_once("}}")?;
    let literal = |part: &str| {
        part.len() <= 64
            && part
                .chars()
                .all(|c| c.is_ascii_graphic() && !matches!(c, '{' | '}' | '%') || c == ' ')
    };
    if !literal(prefix) || !literal(suffix) {
        return None;
    }
    let path = Template::parse(&format!("{{{{{inner}}}}}"))
        .ok()?
        .sole_config_path()?;
    Some((prefix.to_owned(), path, suffix.to_owned()))
}

fn secret_key(a: &Value, field: &str, secrets: &SecretRefs) -> Result<String> {
    Template::parse(&string(a, field)?)?
        .sole_config_path()
        .filter(|path| secrets.contains_key(path))
        .ok_or(ExecutionError::Secret)
}

/// The id identical token declarations share: the position of `a` among the
/// declarations compiled so far.
fn declaration_id(a: &Value, declarations: &mut Vec<Value>) -> usize {
    declarations.iter().position(|d| d == a).unwrap_or_else(|| {
        declarations.push(a.clone());
        declarations.len() - 1
    })
}

/// Compile requester `q`'s `authenticator`, if any. A selective declaration
/// resolves to its selected child here. `declarations` holds the token
/// declarations compiled so far, so identical ones share a token.
pub(super) fn compile(
    q: &Value,
    secrets: &SecretRefs,
    context: &Context<'_>,
    declarations: &mut Vec<Value>,
) -> Result<Option<Authenticator>> {
    let Some(a) = q.get("authenticator") else {
        return Ok(None);
    };
    let a = effective(a, context.config)?;
    let is_secret = |key: &str| secrets.contains_key(key);
    let dynamic = |declarations: &mut Vec<Value>| declaration_id(a, declarations);
    Ok(
        match checked(a, &Requester::of(q), context.config, &is_secret)? {
            Checked::Jwt(inner) => Some(Authenticator::Jwt(Arc::new(Dynamic {
                id: dynamic(declarations),
                inner,
            }))),
            Checked::Session(inner) => Some(Authenticator::Session(Arc::new(Dynamic {
                id: dynamic(declarations),
                inner,
            }))),
            Checked::Legacy(inner) => Some(Authenticator::Legacy(Arc::new(Dynamic {
                // Legacy URLs are relative to the requester. Raw declaration equality
                // alone does not identify the provider that issued this session.
                id: declaration_id(
                    &serde_json::json!([a, inner.cache_endpoints()]),
                    declarations,
                ),
                inner,
            }))),
            Checked::Sigv4(inner) => Some(Authenticator::Sigv4(Arc::new(inner))),
            Checked::Hmac(inner) => Some(Authenticator::Hmac(Arc::new(inner))),
            Checked::Pool(inner) => Some(Authenticator::TokenPool(Arc::new(
                inner.with_id(dynamic(declarations)),
            ))),
            Checked::ApiKeyBody(field, form) => {
                fields_of(a, "ApiKey")?;
                Some(Authenticator::ApiKeyBody {
                    key: secret_key(a, "api_token", secrets)?,
                    field,
                    form,
                })
            }
            Checked::Other => static_or_oauth(a, secrets, context, declarations)?,
        },
    )
}

/// A static credential a file download sends in one request header. Only the forms that need no
/// token cache compile for files: an API key in a header, basic and bearer.
#[derive(Clone)]
pub(crate) struct FileCredential(Authenticator);

/// Compile a file requester's `authenticator` from the pipeline's config and secrets.
///
/// # Errors
/// [`ExecutionError::Configuration`] for a form a file cannot use, and [`ExecutionError::Secret`]
/// when the pipeline does not name a secret the form reads.
pub(crate) fn compile_file_credential(
    authenticator: &Value,
    pipeline: &Value,
) -> Result<FileCredential> {
    let config = pipeline
        .get("config")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let secrets = SecretRefs::from_pipeline(pipeline, &config)?;
    let empty = Map::new();
    let context = Context {
        config: &config,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now: chrono::DateTime::from_timestamp(0, 0).unwrap(),
    };
    let query = serde_json::json!({ "authenticator": authenticator });
    match compile(&query, &secrets, &context, &mut Vec::new())? {
        Some(auth @ (Authenticator::Basic { .. } | Authenticator::Bearer { .. })) => {
            Ok(FileCredential(auth))
        }
        Some(auth @ Authenticator::ApiKey { .. }) if auth.is_header_api_key() => {
            Ok(FileCredential(auth))
        }
        _ => Err(ExecutionError::Configuration),
    }
}

impl Authenticator {
    /// An API key the request sends in a header, not in the URL or a body.
    fn is_header_api_key(&self) -> bool {
        matches!(self, Self::ApiKey { option, .. } if option.header)
    }
}

impl FileCredential {
    /// The header this credential sends, with its secret read from `config`. The value is never
    /// printed or logged.
    ///
    /// # Errors
    /// [`ExecutionError::Secret`] when a secret the credential reads is missing from `config`.
    pub(crate) fn header(&self, config: &Map<String, Value>) -> Result<(String, String)> {
        let secret = |path: &str| -> Result<String> {
            let value = crate::secret_paths::lookup(config, path).ok_or(ExecutionError::Secret)?;
            crate::expression::scalar(value)
        };
        match &self.0 {
            Authenticator::ApiKey { option, parts } => {
                let mut token = String::new();
                for part in parts {
                    match part {
                        TokenPart::Text(text) => token.push_str(text),
                        TokenPart::Secret(path) => token.push_str(&secret(path)?),
                    }
                }
                Ok((option.name.clone(), token))
            }
            Authenticator::Basic { username, password } => {
                let user = match username {
                    BasicUser::Config(path) => secret(path)?,
                    BasicUser::Literal(text) => text.clone(),
                };
                let pass = match password {
                    Some(BasicPassword::Config(path)) => secret(path)?,
                    Some(BasicPassword::Placeholder(text)) => text.clone(),
                    None => String::new(),
                };
                Ok((
                    authorization().name,
                    format!("Basic {}", BASE64_STANDARD.encode(format!("{user}:{pass}"))),
                ))
            }
            Authenticator::Bearer { token } => {
                Ok((authorization().name, format!("Bearer {}", secret(token)?)))
            }
            _ => Err(ExecutionError::Configuration),
        }
    }

    /// The credential the stream's own requester authenticator gives, for `files.auth: inherit`:
    /// the same authenticator object, so a token it names is the requester's token.
    ///
    /// # Errors
    /// [`ExecutionError::Configuration`] for a form a file cannot use, or a stream with none.
    pub(super) fn inherit(authenticator: Authenticator) -> Result<Self> {
        match authenticator {
            Authenticator::Basic { .. }
            | Authenticator::Bearer { .. }
            | Authenticator::OAuth(_) => Ok(Self(authenticator)),
            Authenticator::ApiKey { .. } if authenticator.is_header_api_key() => {
                Ok(Self(authenticator))
            }
            _ => Err(ExecutionError::Configuration),
        }
    }

    /// Whether the run acquires this credential's token: an inherited OAuth requester's.
    pub(crate) fn is_dynamic(&self) -> bool {
        self.0.dynamic()
    }

    /// The token authenticator a run acquires for this credential, when it has one.
    pub(super) fn token_authenticator(&self) -> Option<&Authenticator> {
        self.is_dynamic().then_some(&self.0)
    }

    /// A token credential whose token the test supplies per pass, as the run would for an inherited
    /// OAuth requester. Its declaration is never fetched: the stage tests pass the tokens in.
    #[cfg(test)]
    pub(crate) fn supplied_for_tests() -> Self {
        Self(Authenticator::OAuth(Arc::new(Dynamic {
            id: 0,
            inner: OAuth {
                source: oauth::TokenSource::Supplied {
                    key: "access_token".to_owned(),
                },
            },
        })))
    }

    /// The header a token sets on one attempt. The value is never printed or logged.
    ///
    /// # Errors
    /// [`ExecutionError::Configuration`] when the credential takes no token in a header.
    pub(crate) fn token_header(&self, token: &str) -> Result<(String, String)> {
        let option = self
            .0
            .option()
            .filter(|option| option.header)
            .ok_or(ExecutionError::Configuration)?;
        let value = format!("Bearer {token}");
        if !credential_header_ok(&option.name) || !header_value_ok(&value) {
            return Err(ExecutionError::UnsafeRequest);
        }
        Ok((option.name, value))
    }
}

fn static_or_oauth(
    a: &Value,
    secrets: &SecretRefs,
    context: &Context<'_>,
    declarations: &mut Vec<Value>,
) -> Result<Option<Authenticator>> {
    Ok(match a["type"].as_str() {
        Some("NoAuth") => {
            fields_of(a, "NoAuth")?;
            None
        }
        Some("ApiKeyAuthenticator") => {
            fields_of(a, "ApiKeyAuthenticator")?;
            let parts = api_key_parts(&string(a, "api_token")?)
                .filter(|parts| {
                    parts.iter().all(|part| match part {
                        TokenPart::Secret(path) => secrets.contains_key(path),
                        TokenPart::Text(_) => true,
                    })
                })
                .ok_or(ExecutionError::Secret)?;
            let location = if let Some(o) = a.get("inject_into") {
                credential_option(o)?
            } else {
                let name = static_name(a, "header")?;
                if !credential_header_ok(&name) {
                    return Err(ExecutionError::UnsafeRequest);
                }
                OptionField {
                    header: true,
                    name,
                    ..Default::default()
                }
            };
            Some(Authenticator::ApiKey {
                option: location,
                parts,
            })
        }
        Some("BasicHttpAuthenticator") => {
            fields_of(a, "BasicHttpAuthenticator")?;
            let password = match a
                .get("password")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
            {
                None => None,
                Some(text) if password_placeholder(text) => {
                    Some(BasicPassword::Placeholder(text.to_owned()))
                }
                Some(text)
                    if undefined_password(text, context.config, |key| {
                        secrets.contains_key(key)
                    }) =>
                {
                    None
                }
                Some(_) => Some(BasicPassword::Config(secret_key(a, "password", secrets)?)),
            };
            // The user name of some APIs is an identifier, not a credential: a plain config
            // value may name it, and so may text in the manifest when the password is a secret
            // reference. The password never is a literal.
            let username = secret_key(a, "username", secrets)
                .or_else(|_| {
                    Template::parse(&string(a, "username")?)?
                        .sole_config_path()
                        .filter(|path| crate::secret_paths::lookup(context.config, path).is_some())
                        .ok_or(ExecutionError::Secret)
                })
                .map(BasicUser::Config)
                .or_else(|error| match (&password, string(a, "username")) {
                    (Some(BasicPassword::Config(_)), Ok(text)) if literal_user(&text) => {
                        Ok(BasicUser::Literal(text))
                    }
                    _ => Err(error),
                })?;
            Some(Authenticator::Basic { username, password })
        }
        Some("BearerAuthenticator") => {
            fields_of(a, "BearerAuthenticator")?;
            let token = secret_key(a, "api_token", secrets)?;
            Some(Authenticator::Bearer { token })
        }
        Some("OAuthAuthenticator") => {
            let source = oauth::token_source(a, secrets, context)?;
            Some(Authenticator::OAuth(Arc::new(Dynamic {
                id: declaration_id(a, declarations),
                inner: OAuth { source },
            })))
        }
        _ => return Err(ExecutionError::Unsupported),
    })
}

/// Set a credential at its option: a header, or a query parameter that
/// replaces any earlier copy (a retried request keeps one).
pub(super) fn set_credential(
    request: &mut HttpRequest,
    option: &OptionField,
    value: String,
) -> Result<()> {
    if option.header {
        if !credential_header_ok(&option.name) || !header_value_ok(&value) {
            return Err(ExecutionError::UnsafeRequest);
        }
        request
            .headers
            .insert(option.name.to_ascii_lowercase(), value);
        return Ok(());
    }
    let mut url = url::Url::parse(&request.url).map_err(|_| ExecutionError::UnsafeRequest)?;
    let kept = url
        .query()
        .unwrap_or("")
        .split('&')
        .filter(|segment| {
            !segment.is_empty()
                && url::form_urlencoded::parse(segment.as_bytes())
                    .next()
                    .is_none_or(|(k, _)| k != option.name.as_str())
        })
        .collect::<Vec<_>>()
        .join("&");
    url.set_query((!kept.is_empty()).then_some(kept.as_str()));
    url.query_pairs_mut().append_pair(&option.name, &value);
    request.url = url.into();
    Ok(())
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Invalidate only the credential this request actually sent. A delayed rejection of an
    /// older token cannot discard a replacement acquired by another worker.
    pub(super) fn forget_token(&mut self, receipt: Option<AuthReceipt>) {
        if let Some(receipt) = receipt {
            self.tokens.invalidate(receipt);
        }
    }

    /// The token of an inherited file credential, through the run's cache: the requester's own
    /// acquisition, so a download and a request share one grant. Returns the token and its receipt.
    ///
    /// # Errors
    /// [`ExecutionError::Configuration`] when the credential takes no run token, and the errors of
    /// acquiring one.
    pub(super) fn file_token(
        &mut self,
        credential: &FileCredential,
    ) -> Result<(String, AuthReceipt)> {
        let auth = credential
            .token_authenticator()
            .ok_or(ExecutionError::Configuration)?;
        let (token, receipt) = self.acquire_auth_token(auth)?;
        Ok((token.value, receipt))
    }

    /// Apply a fresh cache entry without any provider effect. Capacity holders use this after
    /// waits; a missing/expired entry tells them to return capacity before refreshing.
    pub(super) fn try_authorize_cached(
        &mut self,
        auth: Option<&Authenticator>,
        request: &mut HttpRequest,
    ) -> Result<CachedAuthorization> {
        // A signature is current only for its own time: signing again here gives the last
        // one before the send, after any budget wait.
        match auth {
            Some(Authenticator::Sigv4(sigv4)) => {
                sigv4.sign(request, &self.config, self.clock.now())?;
                return Ok(CachedAuthorization::Ready(None));
            }
            Some(Authenticator::Hmac(hmac)) => {
                hmac.sign(request, &self.config, self.clock.now())?;
                return Ok(CachedAuthorization::Ready(None));
            }
            _ => {}
        }
        let Some(auth) = auth.filter(|a| a.dynamic()) else {
            return Ok(CachedAuthorization::Ready(None));
        };
        let id = auth.token_id().ok_or(ExecutionError::Configuration)?;
        let Some((token, receipt)) = self.tokens.ready(id, self.clock.now()) else {
            return Ok(CachedAuthorization::RefreshRequired);
        };
        apply_token(auth, &token.value, &self.context(), request)?;
        Ok(CachedAuthorization::Ready(Some(receipt)))
    }

    /// Set a token authenticator's credential, sharing one bounded acquisition with peers.
    pub(super) fn authorize(
        &mut self,
        auth: Option<&Authenticator>,
        request: &mut HttpRequest,
    ) -> Result<Option<AuthReceipt>> {
        match auth {
            Some(Authenticator::Sigv4(sigv4)) => {
                sigv4.sign(request, &self.config, self.clock.now())?;
                return Ok(None);
            }
            Some(Authenticator::Hmac(hmac)) => {
                hmac.sign(request, &self.config, self.clock.now())?;
                return Ok(None);
            }
            _ => {}
        }
        let Some(auth) = auth.filter(|a| a.dynamic()) else {
            return Ok(None);
        };
        let (token, receipt) = self.acquire_auth_token(auth)?;
        apply_token(auth, &token.value, &self.context(), request)?;
        Ok(Some(receipt))
    }

    fn acquire_auth_token(&mut self, auth: &Authenticator) -> Result<(Token, AuthReceipt)> {
        let id = auth.token_id().ok_or(ExecutionError::Configuration)?;
        loop {
            self.before_effect()?;
            let remaining = self.remaining()?;
            match self.tokens.acquire(id, self.clock.now())? {
                cache::Acquisition::Ready(token, receipt) => return Ok((token, receipt)),
                cache::Acquisition::Fetch(owner) => {
                    let now = self.clock.now();
                    let result = match auth {
                        Authenticator::OAuth(d) => self.oauth_token(&d.inner),
                        Authenticator::Jwt(d) => d.inner.sign(&self.context(), now),
                        Authenticator::Session(d) => self.session_token(&d.inner),
                        Authenticator::Legacy(d) => self.legacy_token(&d.inner),
                        _ => Err(ExecutionError::Configuration),
                    };
                    return owner.complete(result);
                }
                cache::Acquisition::Wait(generation) => {
                    self.tokens.wait(
                        id,
                        generation,
                        remaining.min(std::time::Duration::from_millis(25)),
                    );
                }
            }
        }
    }

    /// Auxiliary requesters use the same declaration registry and run cache as their parent.
    /// Their already acquired snapshots remain subject to the async job's expiry checks.
    pub(super) fn prime_tokens(&mut self, streams: &[&Stream]) -> Result<Vec<(usize, Token)>> {
        let mut primed = Vec::new();
        for (position, stream) in streams.iter().enumerate() {
            if let Some(auth) = stream.auth.as_ref().filter(|auth| auth.dynamic()) {
                let (token, _) = self.acquire_auth_token(auth)?;
                primed.push((position, token));
            }
        }
        Ok(primed)
    }

    /// The run's `config` (secrets resolved), with no stream context.
    fn context(&self) -> Context<'_> {
        static EMPTY: std::sync::LazyLock<Map<String, Value>> = std::sync::LazyLock::new(Map::new);
        Context {
            config: &self.config,
            partition: &EMPTY,
            interval: &EMPTY,
            state: &EMPTY,
            now: self.now,
        }
    }
}

/// A requester as the authenticator check reads it. A reusable fragment under `definitions` names
/// no method (the stream that uses it does, and is checked again when it compiles): a
/// body-injected API key reads as the POST it will need there.
pub(crate) fn fragment_requester(object: &Map<String, Value>, path: &str) -> Value {
    let mut requester = object.clone();
    if path.starts_with("/definitions/") && !requester.contains_key("http_method") {
        requester.insert("http_method".into(), Value::String("POST".into()));
    }
    Value::Object(requester)
}

/// Set `auth`'s credential, built from `token`, on `request`.
pub(super) fn apply_token(
    auth: &Authenticator,
    token: &str,
    context: &Context<'_>,
    request: &mut HttpRequest,
) -> Result<()> {
    let value = match auth {
        Authenticator::Jwt(d) => d.inner.prefixed(context, token)?,
        Authenticator::Session(d) => match &d.inner.injection {
            Injection::ApiKey { template, .. } => template.render(token),
            Injection::Bearer => format!("Bearer {token}"),
        },
        Authenticator::Legacy(_) => token.to_owned(),
        _ => format!("Bearer {token}"),
    };
    let option = auth.option().ok_or(ExecutionError::Configuration)?;
    set_credential(request, &option, value)
}

pub use crate::secrets::validate_pin;

#[cfg(test)]
#[path = "../../tests/unit/execution/auth/tests.rs"]
mod tests;
