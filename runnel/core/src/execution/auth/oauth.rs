//! `OAuthAuthenticator` runs in three forms: a `refresh_token` grant, a
//! `client_credentials` grant, or a pre-supplied `access_token_value`. Every
//! credential is a config key mapped to a secret reference, so the
//! run's secret pins cover it. The two grants POST an RFC 6749 form to the
//! `https` token endpoint through the run's `HttpPort`, inside its request,
//! byte, and time budgets. The token is fetched lazily before the first
//! request that needs it and again once it is within the refresh margin of
//! expiry (see [`super::token`]). It lives only in the runner's memory and is
//! sent as `Authorization: Bearer`. A pre-supplied token is never refreshed.
//! Token endpoint failures map to value-free `OAuthToken*` errors.
use super::oauth_errors::{OAuthErrorClassifier, oauth_error_classifier};
use super::token::{
    DEFAULT_LIFETIME_SECS, EndpointIssue, MAX_LIFETIME_SECS, MAX_TOKEN_BYTES, Token, refresh_at,
    static_context, usable,
};
use crate::execution::compile::{fields, static_name};
use crate::execution::request::{header_name_ok, header_value_ok, safe_url};
use crate::execution::runner::Runner;
use crate::execution::{
    Clock, ExecutionError, HttpMethod, HttpPort, HttpRequest, RecordSink, Result, RotationStage,
    SecretClass, SourceHttpAction, SourceHttpFailureCategory,
};
use crate::expression::{Context, Template, scalar};
use chrono::{DateTime, NaiveDate, Utc};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

/// The `OAuthAuthenticator` fields of the `runnel/v1` manifest schema that
/// Runnel runs. Every other field (`token_expiry_date`) is rejected.
pub(crate) const OAUTH_FIELDS: &[&str] = &[
    "client_id_name",
    "client_id",
    "client_secret_name",
    "client_secret",
    "refresh_token_name",
    "refresh_token",
    "token_refresh_endpoint",
    "access_token_name",
    "access_token_value",
    "expires_in_name",
    "grant_type_name",
    "grant_type",
    "refresh_request_body",
    "refresh_request_headers",
    "send_refresh_request_as_query_params",
    "scopes",
    "token_expiry_date_format",
    "refresh_token_error_status_codes",
    "refresh_token_error_key",
    "refresh_token_error_values",
    "refresh_token_error_messages",
    "use_profile_assertion",
    "profile_assertion",
    "refresh_token_updater",
];

/// The `refresh_token_updater` fields Runnel reads. Config paths hold names, never values.
const UPDATER_FIELDS: &[&str] = &[
    "refresh_token_name",
    "access_token_config_path",
    "refresh_token_config_path",
    "token_expiry_date_config_path",
    // The updater also carries the deprecated error classifier fields.
    "refresh_token_error_status_codes",
    "refresh_token_error_key",
    "refresh_token_error_values",
];

/// A `refresh_token_updater` (AD-7 option a): the response field that carries a rotated refresh
/// token and the secret-backed config key it replaces. The access token and its expiry are
/// held in memory only, so their config paths are accepted and not used.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Updater {
    pub(crate) refresh_token_name: String,
    pub(crate) key: String,
}

/// How deep the token response is searched for its fields.
const MAX_SEARCH_DEPTH: usize = 5;
pub(in crate::execution) const FORM_CONTENT_TYPE: &str = "application/x-www-form-urlencoded";

pub(in crate::execution) struct OAuth {
    pub(in crate::execution) source: TokenSource,
}

pub(in crate::execution) enum TokenSource {
    /// `access_token_value`: sent as-is and never refreshed.
    Supplied {
        key: String,
    },
    Endpoint(Box<Refresh>),
}

/// A grant against the token endpoint. Names are form field names; keys are
/// config keys that resolve through secret references.
pub(in crate::execution) struct Refresh {
    endpoint: String,
    /// The endpoint as written, and the secret references it reads in its path (a tenant id the
    /// spec marks `secret`): rendered again with the real values when the request is built.
    endpoint_template: Option<Template>,
    endpoint_secrets: Vec<String>,
    grant_type_name: String,
    /// `refresh_token_name` and its key, for the `refresh_token` grant.
    refresh_token: Option<(String, String)>,
    /// A `password` grant: the same fields as `client_credentials`, another grant name.
    password: bool,
    /// `profile_assertion`: the JWT signed for each token request.
    assertion: Option<Box<super::jwt::Jwt>>,
    /// Client ID and secret names and keys, unless an `Authorization` refresh
    /// header carries the client credentials instead.
    client: Option<[(String, String); 2]>,
    scopes: Vec<String>,
    body: Vec<(String, Template)>,
    headers: Vec<(String, Template)>,
    access_token_name: String,
    expires_in_name: String,
    expiry_format: Option<String>,
    /// `refresh_token_updater`: where a rotated refresh token goes.
    updater: Option<Updater>,
    /// The value-free classification applied to a returned token endpoint failure.
    error_classifier: OAuthErrorClassifier,
    /// `send_refresh_request_as_query_params`: the standard fields go on the URL's query and the
    /// body is empty (gong). The secrets then travel in the token URL, to the endpoint the
    /// manifest fixes (owner decision 2026-10-13).
    query: bool,
}

impl Refresh {
    fn grant_type(&self) -> &'static str {
        if self.refresh_token.is_some() {
            "refresh_token"
        } else if self.password {
            "password"
        } else {
            "client_credentials"
        }
    }

    /// The endpoint URL: as compiled, or rendered with the secrets in its path, each of which must
    /// be one URL component (the error names no value).
    fn endpoint_url(&self, context: &Context<'_>) -> Result<url::Url> {
        let Some(template) = &self.endpoint_template else {
            return safe_url(&self.endpoint);
        };
        for key in &self.endpoint_secrets {
            let value =
                crate::secret_paths::lookup(context.config, key).ok_or(ExecutionError::Secret)?;
            if !scalar(value).is_ok_and(|value| super::url_component_safe(&value)) {
                return Err(ExecutionError::UnsafeRequest);
            }
        }
        safe_url(&template.render(context)?)
    }

    /// The token request: the standard fields, then `scopes` (one pair per
    /// scope), then `refresh_request_body` extras the standard fields do not
    /// already set.
    fn request(&self, context: &Context<'_>) -> Result<HttpRequest> {
        let credential = |key: &str| {
            if key.is_empty() {
                return Ok(String::new());
            }
            scalar(crate::secret_paths::lookup(context.config, key).ok_or(ExecutionError::Secret)?)
        };
        if let Some(assertion) = &self.assertion {
            // The JWT-bearer grant sends the grant type and the signed assertion, and nothing else.
            let signed = assertion.sign(context, context.now)?;
            let pairs = [
                (
                    self.grant_type_name.clone(),
                    "urn:ietf:params:oauth:grant-type:jwt-bearer".to_owned(),
                ),
                ("assertion".to_owned(), signed.value),
            ];
            return self.form_request(context, &pairs);
        }
        let mut pairs = vec![(self.grant_type_name.clone(), self.grant_type().to_owned())];
        if let Some((name, key)) = &self.refresh_token {
            pairs.push((name.clone(), credential(key)?));
        }
        for (name, key) in self.client.iter().flatten() {
            pairs.push((name.clone(), credential(key)?));
        }
        for scope in &self.scopes {
            pairs.push(("scopes".into(), scope.clone()));
        }
        let standard: BTreeSet<String> = pairs.iter().map(|(name, _)| name.clone()).collect();
        for (name, template) in &self.body {
            if !standard.contains(name) {
                pairs.push((name.clone(), template.render(context)?));
            }
        }
        self.form_request(context, &pairs)
    }

    /// The token request carrying `pairs` as a form, with the declared headers.
    fn form_request(
        &self,
        context: &Context<'_>,
        pairs: &[(String, String)],
    ) -> Result<HttpRequest> {
        let body = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(pairs)
            .finish();
        if body.len() > MAX_TOKEN_BYTES {
            return Err(ExecutionError::Budget);
        }
        let mut url = self.endpoint_url(context)?;
        if self.query {
            url.query_pairs_mut().extend_pairs(pairs);
        }
        let mut headers = BTreeMap::new();
        for (name, template) in &self.headers {
            let value = template.render(context)?;
            if !header_value_ok(&value) {
                return Err(ExecutionError::UnsafeRequest);
            }
            headers.insert(name.clone(), value);
        }
        if !self.query {
            headers
                .entry("content-type".into())
                .or_insert_with(|| FORM_CONTENT_TYPE.into());
        }
        Ok(HttpRequest {
            transport: Default::default(),
            url: url.into(),
            method: HttpMethod::Post,
            headers,
            body: (!self.query).then(|| body.into_bytes()),
            json_rpc_id: None,
        })
    }
}

impl OAuth {
    /// Render the token request offline, with placeholder credentials, so a
    /// missing config key fails before any effect.
    pub(in crate::execution) fn preflight(&self, context: &Context<'_>) -> Result<()> {
        match &self.source {
            TokenSource::Supplied { .. } => Ok(()),
            // The placeholder credential cannot sign: the JWT renders its parts offline, and the
            // token form is built from a stand-in assertion.
            TokenSource::Endpoint(refresh) => match &refresh.assertion {
                Some(assertion) => {
                    assertion.preflight(context)?;
                    refresh
                        .form_request(context, &[("assertion".to_owned(), String::new())])
                        .map(drop)
                }
                None => refresh.request(context).map(drop),
            },
        }
    }
}

/// Why an OAuth declaration fails a rule that validation and the compiler
/// share, so both reach the same verdict. Carries no value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OAuthIssue {
    /// `token_refresh_endpoint` is not an `https` URL without query,
    /// userinfo, or fragment after rendering, or it reads a secret, the
    /// clock, or stream context.
    Endpoint,
    /// A config value substituted into the endpoint is not URL-component safe.
    EndpointConfig,
    /// A credential is not a sole `config` reference to a secret reference,
    /// or an `Authorization` refresh header reads anything but secrets.
    Secret,
    /// A field has an unsupported value or shape.
    Unsupported,
    /// A refresh header name Runnel may not send.
    HeaderName,
    /// Two refresh headers differ only in case.
    DuplicateHeader,
    /// A body or header template reads more than `config`.
    Template,
    /// A `refresh_token_updater` that is malformed, or whose refresh-token path is not the
    /// secret reference the grant reads (AD-7).
    Updater,
}

impl OAuthIssue {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::Endpoint => "RNL-AUTH-OAUTH-ENDPOINT-UNSAFE",
            Self::EndpointConfig => "RNL-AUTH-OAUTH-ENDPOINT-CONFIG-UNSAFE",
            Self::Secret => "RNL-SECRET-REFERENCE-REQUIRED",
            Self::Updater => "RNL-AUTH-OAUTH-REFRESH-TOKEN-UPDATER",
            Self::Unsupported | Self::HeaderName | Self::DuplicateHeader | Self::Template => {
                "RNL-AUTH-OAUTH-UNSUPPORTED"
            }
        }
    }

    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::Endpoint => {
                "OAuth token_refresh_endpoint must render, from non-secret config only, to an https URL without query, userinfo, or fragment; clock and stream expressions are not allowed."
            }
            Self::EndpointConfig => {
                "A config value substituted into the OAuth token_refresh_endpoint must not contain / ? # @ \\ :, %, whitespace, or control characters."
            }
            Self::Secret => {
                "OAuth credentials must map to Runnel secret references; an Authorization refresh header may read only secret references."
            }
            Self::Updater => {
                "An OAuth refresh_token_updater needs only refresh_token_name and config paths of strings, on a refresh_token grant, and its refresh_token_config_path must be the config key of the refresh_token secret reference that the grant reads (AD-7: the rotated token becomes a new version of that secret only)."
            }
            _ => {
                "OAuth authenticator uses a field or form outside the supported refresh-token, client-credentials, and access-token forms."
            }
        }
    }
}

impl From<OAuthIssue> for ExecutionError {
    fn from(issue: OAuthIssue) -> Self {
        match issue {
            OAuthIssue::Endpoint | OAuthIssue::EndpointConfig | OAuthIssue::HeaderName => {
                Self::UnsafeRequest
            }
            OAuthIssue::Secret => Self::Secret,
            OAuthIssue::Unsupported => Self::Unsupported,
            OAuthIssue::DuplicateHeader => Self::Collision,
            OAuthIssue::Template => Self::Template,
            OAuthIssue::Updater => Self::RefreshTokenUpdater,
        }
    }
}

/// Which supported form an OAuth declaration takes.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum OAuthForm {
    /// `access_token_value`, alone.
    Supplied,
    /// A token endpoint grant; `true` for `refresh_token`.
    Grant { refresh: bool },
    /// `use_profile_assertion`: the JWT-bearer grant with a signed `profile_assertion`.
    Assertion,
}

/// The declaration's form. Fields named by `inert` (the type and fields with
/// their own diagnostics) never make a pre-supplied token mixed.
pub(crate) fn oauth_form(a: &Value, inert: &[&str]) -> std::result::Result<OAuthForm, OAuthIssue> {
    let object = a.as_object().ok_or(OAuthIssue::Unsupported)?;
    if object.contains_key("access_token_value") {
        return if object
            .keys()
            .all(|k| k == "type" || k == "access_token_value" || inert.contains(&k.as_str()))
        {
            Ok(OAuthForm::Supplied)
        } else {
            Err(OAuthIssue::Unsupported)
        };
    }
    // The JWT-bearer flow: the assertion is a `JwtAuthenticator`, and the client fields and
    // the `grant_type` are not read (only the bearer grant and the assertion are sent).
    // An assertion the flag does not enable would never be sent: refuse it.
    if a.get("profile_assertion").is_some()
        && a.get("use_profile_assertion") != Some(&Value::Bool(true))
    {
        return Err(OAuthIssue::Unsupported);
    }
    if let Some(flag) = a.get("use_profile_assertion")
        && flag != &Value::Bool(false)
    {
        return if flag == &Value::Bool(true)
            && a.pointer("/profile_assertion/type").and_then(Value::as_str)
                == Some("JwtAuthenticator")
        {
            Ok(OAuthForm::Assertion)
        } else {
            Err(OAuthIssue::Unsupported)
        };
    }
    match a.get("grant_type").map(Value::as_str) {
        None | Some(Some("refresh_token")) => Ok(OAuthForm::Grant { refresh: true }),
        // The password grant sends the standard client fields; the user's name and password
        // travel in `refresh_request_body`.
        Some(Some("client_credentials" | "password")) => Ok(OAuthForm::Grant { refresh: false }),
        _ => Err(OAuthIssue::Unsupported),
    }
}

/// The `refresh_token_updater`, if declared. Validation and the compiler share this verdict.
/// `is_leaf` answers whether a config key is exactly one secret reference (not an object that
/// holds one). The updater needs the `refresh_token` grant, and its `refresh_token_config_path`
/// (default `credentials.refresh_token`) must be the key the grant reads, so the
/// rotated token is the one the next refresh sends.
pub(crate) fn oauth_updater(
    a: &Value,
    form: OAuthForm,
    is_leaf: &dyn Fn(&str) -> bool,
) -> std::result::Result<Option<Updater>, OAuthIssue> {
    let Some(updater) = a.get("refresh_token_updater") else {
        return Ok(None);
    };
    let bad = OAuthIssue::Updater;
    let object = updater.as_object().ok_or(bad)?;
    if form != (OAuthForm::Grant { refresh: true })
        || object.keys().any(|k| !UPDATER_FIELDS.contains(&k.as_str()))
    {
        return Err(bad);
    }
    let name = match object.get("refresh_token_name") {
        None => "refresh_token",
        Some(Value::String(s)) if !s.is_empty() && !s.contains(['{', '}']) => s,
        Some(_) => return Err(bad),
    };
    let path = |field: &str, default: &[&str]| -> std::result::Result<Vec<String>, OAuthIssue> {
        let Some(value) = object.get(field) else {
            return Ok(default.iter().map(|s| (*s).to_owned()).collect());
        };
        let segments = value.as_array().ok_or(bad)?;
        if segments.is_empty() || segments.len() > 8 {
            return Err(bad);
        }
        segments
            .iter()
            .map(|s| {
                s.as_str()
                    .filter(|s| !s.is_empty() && !s.contains(['{', '}', '.']))
                    .map(str::to_owned)
                    .ok_or(bad)
            })
            .collect()
    };
    path("access_token_config_path", &["credentials", "access_token"])?;
    path(
        "token_expiry_date_config_path",
        &["credentials", "token_expiry_date"],
    )?;
    let key = path(
        "refresh_token_config_path",
        &["credentials", "refresh_token"],
    )?
    .join(".");
    if !crate::secret_paths::valid_reference_key(&key) || !is_leaf(&key) {
        return Err(bad);
    }
    // The grant must read the very secret the updater rotates; an empty token is none.
    if oauth_credential(a, "refresh_token", &|k| k == key).map_err(|_| bad)? != key {
        return Err(bad);
    }
    Ok(Some(Updater {
        refresh_token_name: name.to_owned(),
        key,
    }))
}

/// The config key a credential field names: exactly one `config` reference
/// that maps to a secret reference.
pub(crate) fn oauth_credential(
    a: &Value,
    field: &str,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<String, OAuthIssue> {
    // An empty `refresh_token` (auth0) is no credential: the field is sent with no value.
    if field == "refresh_token" && a.get(field).and_then(Value::as_str) == Some("") {
        return Ok(String::new());
    }
    a.get(field)
        .and_then(Value::as_str)
        .and_then(|s| Template::parse(s).ok())
        .and_then(|t| t.sole_config_path())
        .filter(|key| is_secret(key))
        .ok_or(OAuthIssue::Secret)
}

/// As [`oauth_credential`], except that the client ID may also be a plain config value the
/// pipeline sets: it names the application (a Basic user name is the same kind of value), and
/// the secret, the refresh token and the access token stay references.
pub(crate) fn oauth_credential_in(
    a: &Value,
    field: &str,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<String, OAuthIssue> {
    if field == "client_id" {
        oauth_credential(a, field, &|key| {
            is_secret(key) || crate::secret_paths::lookup(config, key).is_some()
        })
    } else {
        oauth_credential(a, field, is_secret)
    }
}

/// The credential fields the declaration's form requires. With an
/// `Authorization` refresh header the client ID and secret are optional,
/// but checked when present.
pub(crate) fn oauth_credentials(a: &Value, form: OAuthForm) -> Vec<&'static str> {
    let OAuthForm::Grant { refresh } = form else {
        return if form == OAuthForm::Assertion {
            Vec::new()
        } else {
            vec!["access_token_value"]
        };
    };
    let header_credentials = oauth_authorization_header(a).is_some();
    let mut fields = Vec::new();
    if refresh {
        fields.push("refresh_token");
    }
    for field in ["client_id", "client_secret"] {
        if !header_credentials || a.get(field).is_some() {
            fields.push(field);
        }
    }
    fields
}

fn oauth_authorization_header(a: &Value) -> Option<&Value> {
    a.get("refresh_request_headers")
        .and_then(Value::as_object)?
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
        .map(|(_, value)| value)
}

/// Check and render `token_refresh_endpoint` against the pipeline's
/// non-secret config.
pub(crate) fn oauth_endpoint(
    a: &Value,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<String, OAuthIssue> {
    // As a session login URL, the whole endpoint may be one non-secret config read (for example
    // `{{ config["token_url"] }}`): the user who sets it owns it.
    super::token::endpoint_whole_url(
        a.get("token_refresh_endpoint").and_then(Value::as_str),
        config,
        is_secret,
    )
    .map_err(|issue| match issue {
        EndpointIssue::Endpoint => OAuthIssue::Endpoint,
        EndpointIssue::Config => OAuthIssue::EndpointConfig,
    })
}

/// As [`oauth_endpoint`], and a secret reference may sit in the endpoint's path when the endpoint
/// opens with a literal `https://host/` and reads the secret as one plain `{{ config[...] }}`
/// (Microsoft's `.../{{ config['tenant_id'] }}/oauth2/v2.0/token`): the path is rendered with a
/// stand-in value here, and the secrets it reads are returned to be checked at the request.
pub(crate) fn oauth_endpoint_in(
    a: &Value,
    config: &Map<String, Value>,
    secrets: &crate::execution::SecretRefs,
) -> std::result::Result<(String, Vec<String>), OAuthIssue> {
    let text = a.get("token_refresh_endpoint").and_then(Value::as_str);
    let reads = text
        .and_then(|text| Template::parse(text).ok())
        .and_then(|template| template.plain_secret_reads(secrets));
    if let (Some(text), Some(reads)) = (text, reads)
        && !reads.leaves.is_empty()
        && !reads.sibling
        && crate::execution::literal_origin(text)
    {
        let mut stand_in = config.clone();
        for key in secrets.paths() {
            crate::secret_paths::insert(&mut stand_in, key, "secret-reference".into());
        }
        return oauth_endpoint(a, &stand_in, &|_| false).map(|url| (url, reads.leaves));
    }
    oauth_endpoint(a, config, &|key| secrets.contains_key(key)).map(|url| (url, Vec::new()))
}

/// A `refresh_request_body` or `refresh_request_headers` map: static names,
/// scalar values, and templates that read only `config`.
pub(crate) fn oauth_templates(
    a: &Value,
    field: &str,
) -> std::result::Result<Vec<(String, Template)>, OAuthIssue> {
    let Some(map) = a.get(field) else {
        return Ok(Vec::new());
    };
    map.as_object()
        .ok_or(OAuthIssue::Unsupported)?
        .iter()
        .map(|(name, value)| {
            if name.is_empty() || name.contains(['{', '}', '\r', '\n']) {
                return Err(OAuthIssue::HeaderName);
            }
            if !matches!(value, Value::String(_) | Value::Number(_) | Value::Bool(_)) {
                return Err(OAuthIssue::Unsupported);
            }
            let template = scalar(value)
                .ok()
                .and_then(|v| Template::parse(&v).ok())
                .filter(Template::config_only)
                .ok_or(OAuthIssue::Template)?;
            Ok((name.clone(), template))
        })
        .collect()
}

/// `refresh_request_headers`, lower-cased: sendable names, no duplicates, a
/// literal form `Content-Type` only, and an `Authorization` value that reads
/// secret references and, as a Basic user name does, the plain config value
/// the client ID names; at least one of what it reads is a secret.
pub(crate) fn oauth_headers(
    a: &Value,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<Vec<(String, Template)>, OAuthIssue> {
    let headers: Vec<(String, Template)> = oauth_templates(a, "refresh_request_headers")?
        .into_iter()
        .map(|(name, template)| (name.to_ascii_lowercase(), template))
        .collect();
    let client_id = a
        .get("client_id")
        .and_then(Value::as_str)
        .and_then(|s| Template::parse(s).ok())
        .and_then(|t| t.sole_config_path())
        .filter(|key| crate::secret_paths::lookup(config, key).is_some());
    let mut seen = BTreeSet::new();
    let empty = Map::new();
    for (name, template) in &headers {
        if !header_name_ok(name) {
            return Err(OAuthIssue::HeaderName);
        }
        if !seen.insert(name.as_str()) {
            return Err(OAuthIssue::DuplicateHeader);
        }
        let keys = template.config_keys();
        // The body is always a form: only a literal form content type is accepted.
        if name == "content-type"
            && (!keys.is_empty()
                || !template
                    .render(&static_context(&empty))
                    .is_ok_and(|v| v.eq_ignore_ascii_case(FORM_CONTENT_TYPE)))
        {
            return Err(OAuthIssue::Unsupported);
        }
        if name == "authorization"
            && (!keys.iter().any(|k| is_secret(k))
                || keys
                    .iter()
                    .any(|k| !is_secret(k) && client_id.as_deref() != Some(k.as_str())))
        {
            return Err(OAuthIssue::Secret);
        }
    }
    Ok(headers)
}

/// `scopes`: literal strings, never templates.
pub(crate) fn oauth_scopes(a: &Value) -> std::result::Result<Vec<String>, OAuthIssue> {
    let Some(scopes) = a.get("scopes") else {
        return Ok(Vec::new());
    };
    scopes
        .as_array()
        .ok_or(OAuthIssue::Unsupported)?
        .iter()
        .map(|s| {
            s.as_str()
                .filter(|s| !s.contains(['{', '}']))
                .map(str::to_owned)
                .ok_or(OAuthIssue::Unsupported)
        })
        .collect()
}

pub(in crate::execution) fn token_source(
    a: &Value,
    secrets: &super::super::secret_refs::SecretRefs,
    context: &Context<'_>,
) -> Result<TokenSource> {
    fields(a, OAUTH_FIELDS)?;
    if a.get("send_refresh_request_as_query_params")
        .is_some_and(|v| !v.is_boolean())
    {
        return Err(ExecutionError::Configuration);
    }
    let error_classifier = oauth_error_classifier(a)?;
    let is_secret = |key: &str| secrets.contains_key(key);
    let credential = |field: &str| -> Result<String> {
        Ok(oauth_credential_in(a, field, context.config, &is_secret)?)
    };
    let form = oauth_form(a, &["refresh_token_updater"])?;
    let updater = oauth_updater(a, form, &|key| secrets.resource(key).is_some())?;
    let refresh = match form {
        OAuthForm::Grant { refresh } => refresh,
        OAuthForm::Assertion => false,
        OAuthForm::Supplied => {
            return Ok(TokenSource::Supplied {
                key: credential("access_token_value")?,
            });
        }
    };
    let assertion = (form == OAuthForm::Assertion)
        .then(|| {
            super::jwt::check(&a["profile_assertion"], &is_secret)
                .map(Box::new)
                .map_err(ExecutionError::from)
        })
        .transpose()?;
    let (endpoint, endpoint_secrets) = oauth_endpoint_in(a, context.config, secrets)?;
    let endpoint_template = (!endpoint_secrets.is_empty())
        .then(|| {
            a.get("token_refresh_endpoint")
                .and_then(Value::as_str)
                .and_then(|text| Template::parse(text).ok())
        })
        .flatten();
    let name = |field: &str, default: &str| -> Result<String> {
        a.get(field)
            .map(|_| static_name(a, field))
            .unwrap_or_else(|| Ok(default.into()))
    };
    let headers = oauth_headers(a, context.config, &is_secret)?;
    let required = oauth_credentials(a, form);
    for field in &required {
        credential(field)?;
    }
    // An `Authorization` refresh header carries the client credentials, and
    // they stay out of the form; the JWT-bearer grant has none.
    let client = (oauth_authorization_header(a).is_none() && assertion.is_none())
        .then(|| {
            Ok::<_, ExecutionError>([
                (
                    name("client_id_name", "client_id")?,
                    credential("client_id")?,
                ),
                (
                    name("client_secret_name", "client_secret")?,
                    credential("client_secret")?,
                ),
            ])
        })
        .transpose()?;
    let expiry_format = match a.get("token_expiry_date_format") {
        None => None,
        Some(Value::String(f)) if f.is_empty() => None,
        Some(Value::String(f)) => Some(f.clone()),
        Some(_) => return Err(ExecutionError::Unsupported),
    };
    Ok(TokenSource::Endpoint(Box::new(Refresh {
        endpoint,
        endpoint_template,
        endpoint_secrets,
        grant_type_name: name("grant_type_name", "grant_type")?,
        refresh_token: refresh
            .then(|| {
                Ok::<_, ExecutionError>((
                    name("refresh_token_name", "refresh_token")?,
                    credential("refresh_token")?,
                ))
            })
            .transpose()?,
        client,
        password: a.get("grant_type").and_then(Value::as_str) == Some("password"),
        assertion,
        scopes: oauth_scopes(a)?,
        body: oauth_templates(a, "refresh_request_body")?,
        headers,
        access_token_name: name("access_token_name", "access_token")?,
        expires_in_name: name("expires_in_name", "expires_in")?,
        expiry_format,
        updater,
        error_classifier,
        query: a.get("send_refresh_request_as_query_params") == Some(&Value::Bool(true)),
    })))
}

/// Find `name` in the token response: at the top level first, then in
/// nested objects and arrays, at most [`MAX_SEARCH_DEPTH`] levels down.
/// Nested objects are searched in key order.
fn find<'a>(value: &'a Value, name: &str, depth: usize) -> Option<&'a Value> {
    if depth > MAX_SEARCH_DEPTH {
        return None;
    }
    match value {
        Value::Object(o) => o
            .get(name)
            .or_else(|| o.values().find_map(|v| find(v, name, depth + 1))),
        Value::Array(items) => items.iter().find_map(|v| find(v, name, depth + 1)),
        _ => None,
    }
}

/// Whole seconds from an `expires_in` value: an integer, a finite
/// non-negative float, or a decimal string (`300` or `300.5`), floored.
fn whole_seconds(value: &Value) -> Option<i64> {
    if let Some(n) = value.as_i64() {
        return Some(n);
    }
    if let Some(n) = value.as_f64() {
        return n.is_finite().then(|| n.floor() as i64);
    }
    let text = value.as_str()?.trim();
    let (whole, fraction) = text.split_once('.').unwrap_or((text, "0"));
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let negative = whole.strip_prefix('-');
    if !digits(negative.unwrap_or(whole)) || !digits(fraction) {
        return None;
    }
    whole.parse::<i64>().ok()
}

/// An expiry time as the token response writes it, in UTC.
fn parse_expiry(value: &Value) -> Option<DateTime<Utc>> {
    if let Some(seconds) = whole_seconds(value) {
        return DateTime::from_timestamp(seconds, 0);
    }
    let text = value.as_str()?.trim();
    if let Ok(at) = DateTime::parse_from_rfc3339(text) {
        return Some(at.with_timezone(&Utc));
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f%z", "%Y-%m-%d %H:%M:%S%.f%z"] {
        if let Ok(at) = DateTime::parse_from_str(text, format) {
            return Some(at.with_timezone(&Utc));
        }
    }
    if let Some(at) = crate::time::parse_naive_timestamp(text) {
        return Some(at.and_utc());
    }
    NaiveDate::parse_from_str(text, "%Y-%m-%d")
        .ok()?
        .and_hms_opt(0, 0, 0)
        .map(|at| at.and_utc())
}

/// When a fetched token expires. `expires_in` is seconds (floored); with
/// `token_expiry_date_format` it is the expiry time in that format. Only an
/// absent (or null) field gets the default lifetime. Zero, negative,
/// unparseable, or past values fail as malformed, and no lifetime exceeds
/// the maximum.
pub(in crate::execution) fn expires_at(
    value: Option<&Value>,
    format: Option<&str>,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>> {
    let seconds = chrono::Duration::seconds;
    let max = now + seconds(MAX_LIFETIME_SECS);
    let Some(value) = value.filter(|v| !v.is_null()) else {
        return Ok(now + seconds(DEFAULT_LIFETIME_SECS));
    };
    let parsed = match format {
        None => whole_seconds(value)
            .filter(|n| *n > 0)
            .map(|n| now + seconds(n.min(MAX_LIFETIME_SECS))),
        // Only the presence of the format is required: the value is read as ISO 8601 with or
        // without an offset, a date, or a Unix timestamp, whatever the format says.
        Some(_) => parse_expiry(value),
    };
    parsed
        .filter(|at| *at > now)
        .map(|at| at.min(max))
        .ok_or(ExecutionError::OAuthTokenMalformed)
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// A current OAuth token: the pre-supplied one, or a fresh grant.
    pub(in crate::execution) fn oauth_token(&mut self, oauth: &OAuth) -> Result<Token> {
        match &oauth.source {
            TokenSource::Supplied { key } => {
                let value = scalar(
                    crate::secret_paths::lookup(&self.config, key).ok_or(ExecutionError::Secret)?,
                )?;
                if !usable(&value) {
                    return Err(ExecutionError::Secret);
                }
                Ok(Token {
                    value,
                    refresh_at: None,
                })
            }
            TokenSource::Endpoint(refresh) => self.fetch_token(refresh),
        }
    }

    fn fetch_token(&mut self, refresh: &Refresh) -> Result<Token> {
        // A run lease protects a pipeline, whereas a credential can be shared by many
        // pipelines and source-only commands. Claim its own guard before rendering the
        // request, then replace any earlier run pin with the fresh value read under it.
        let rotation = if let Some(updater) = &refresh.updater {
            self.before_effect()?;
            let timeout = self.remaining()?;
            let resource = self
                .plan
                .secrets
                .resource(&updater.key)
                .ok_or(ExecutionError::Secret)?
                .clone();
            let secret = crate::secrets::secret_of(&resource);
            let begun = self
                .secrets
                .as_deref_mut()
                .and_then(|s| s.writer())
                .ok_or(ExecutionError::Secret)?
                .begin_rotation(&secret, timeout);
            let value =
                begun.map_err(|error| self.rotation_failed(RotationStage::Claim, &error))?;
            let prepared = (|| {
                super::super::validate_pin(&latest_version(&resource), &value.version)?;
                if !usable(&value.value) {
                    return Err(ExecutionError::Secret);
                }
                let mut changed = false;
                for (key, reference) in self.plan.secrets.as_map() {
                    if self.plan.rotating_keys.contains(key)
                        && crate::secrets::secret_of(reference) == secret
                    {
                        if !crate::secret_paths::insert(
                            &mut self.config,
                            key,
                            value.value.clone().into(),
                        ) {
                            return Err(ExecutionError::Secret);
                        }
                        changed |= self.pinned.get(key) != Some(&value.version);
                        self.pinned.insert(key.clone(), value.version.clone());
                    }
                }
                if changed && let Some(supervisor) = self.lease_supervisor.as_deref_mut() {
                    supervisor.record_secret_versions(self.pinned, self.clock.now())?;
                }
                Ok(())
            })();
            if let Err(error) = prepared {
                // Nothing was sent to the provider, so the claim can safely be released.
                let _ = self.finish_rotation(&secret, &value.version);
                return Err(error);
            }
            Some((secret, updater.key.clone()))
        } else {
            None
        };
        let empty = Map::new();
        let request = refresh.request(&Context {
            config: &self.config,
            partition: &empty,
            interval: &empty,
            state: &empty,
            now: self.now,
        });
        let request = match request {
            Ok(request) => request,
            Err(error) => {
                if let Some((secret, key)) = &rotation {
                    let version = self.pinned[key].clone();
                    self.finish_rotation(secret, &version)?;
                }
                return Err(error);
            }
        };
        // A pending stop (cancelled, lease lost, deadline passed) comes back beside the answer,
        // and wins over every error but a failed rotation write.
        let (response, attempts, stop) = if rotation.is_some() {
            // An error or unparseable success leaves the durable claim in place: the provider
            // may already have spent the token. Only explicit reconciliation can release it.
            let mut attempted = false;
            match self.auth_exchange_once(
                &request,
                ExecutionError::OAuthTokenEndpoint,
                &mut attempted,
            ) {
                Ok(answer) => answer,
                Err(error) => {
                    if !attempted && let Some((secret, key)) = &rotation {
                        let version = self.pinned[key].clone();
                        self.finish_rotation(secret, &version)?;
                    }
                    return Err(error);
                }
            }
        } else {
            self.auth_exchange(&request, ExecutionError::OAuthTokenEndpoint)?
        };
        let mut diagnostic = super::token::response_diagnostic(response.status, attempts)
            .with_request_id(&response.headers);
        if !(200..300).contains(&response.status)
            && refresh
                .error_classifier
                .matches(response.status, &response.body)
        {
            diagnostic.action = SourceHttpAction::Fail;
            diagnostic.category = SourceHttpFailureCategory::ConfigError;
        }
        let contextualize = |error: ExecutionError| error.with_http_diagnostic(diagnostic.clone());
        if !(200..300).contains(&response.status) {
            stop?;
            return Err(contextualize(ExecutionError::OAuthTokenEndpoint));
        }
        let Some(json) = crate::parse_strict_json(&response.body)
            .ok()
            .filter(Value::is_object)
        else {
            stop?;
            return Err(contextualize(ExecutionError::OAuthTokenMalformed));
        };
        // Rotation comes first: once the provider has answered, the refresh token that was just
        // sent may be spent, so a response that is bad in any other way, or a run that must
        // stop, must not lose its replacement.
        if let Some(updater) = &refresh.updater {
            match find(&json, &updater.refresh_token_name, 0) {
                None | Some(Value::Null) => {}
                Some(Value::String(new)) if usable(new) => self.rotate(updater, new)?,
                Some(_) => {
                    stop?;
                    return Err(contextualize(ExecutionError::OAuthTokenMalformed));
                }
            }
        }
        if let Some((secret, key)) = &rotation {
            let version = self.pinned[key].clone();
            self.finish_rotation(secret, &version)?;
        }
        // The replacement is kept; a run that must stop stops here, before using the token.
        stop?;
        let value = match find(&json, &refresh.access_token_name, 0) {
            None | Some(Value::Null) => {
                return Err(contextualize(ExecutionError::OAuthTokenMissing));
            }
            Some(Value::String(s)) if s.is_empty() => {
                return Err(contextualize(ExecutionError::OAuthTokenMissing));
            }
            Some(Value::String(s)) if usable(s) => s.clone(),
            Some(_) => return Err(contextualize(ExecutionError::OAuthTokenMalformed)),
        };
        let now = self.clock.now();
        let expires = expires_at(
            find(&json, &refresh.expires_in_name, 0),
            refresh.expiry_format.as_deref(),
            now,
        )
        .map_err(contextualize)?;
        Ok(Token {
            value,
            refresh_at: Some(refresh_at(now, expires)),
        })
    }
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    fn finish_rotation(&mut self, secret: &str, version: &str) -> Result<()> {
        let timeout = self
            .remaining()
            .map_or(ROTATION_WRITE_FLOOR, |left| left.max(ROTATION_WRITE_FLOOR));
        let released = self
            .secrets
            .as_deref_mut()
            .and_then(|s| s.writer())
            .ok_or(ExecutionError::Secret)?
            .finish_rotation(secret, version, timeout);
        released.map_err(|error| self.rotation_failed(RotationStage::Release, &error))
    }

    /// Say that a step of a rotation failed, to the run's observer: the closed step and the class
    /// the backend gives the failure, never a name or a value. The answer is the value-free
    /// `Secret` every rotation failure has always been.
    fn rotation_failed(&self, stage: RotationStage, error: &ExecutionError) -> ExecutionError {
        let class = self
            .secrets
            .as_deref()
            .map_or(SecretClass::Unavailable, |secrets| {
                secrets.failure_class(error)
            });
        if let Some(observer) = &self.plan.request_observer {
            observer.secret_rotation_failed(stage, class);
        }
        ExecutionError::Secret
    }

    /// Persist a rotated refresh token (AD-7 option a): write it as a new version of the secret
    /// the pipeline references for `updater.key`, then use it in memory, then record the new
    /// version id (never the value) with the lease holder. A write that fails or is not
    /// acknowledged with a version of that same secret fails the run, so the spent token is
    /// never sent again and nothing is committed. Every failure is the value-free `Secret`.
    fn rotate(&mut self, updater: &Updater, new: &str) -> Result<()> {
        let current =
            crate::secret_paths::lookup(&self.config, &updater.key).and_then(Value::as_str);
        if current == Some(new) {
            return Ok(());
        }
        let resource = self
            .plan
            .secrets
            .resource(&updater.key)
            .ok_or(ExecutionError::Secret)?
            .clone();
        let secret = crate::secrets::secret_of(&resource);
        // The provider has already spent the token that was sent, so this write is made without
        // checking for a stop first (the caller reports a pending one after it, and the lease
        // is not renewed in between), and it gets at least `ROTATION_WRITE_FLOOR`, even past
        // the run deadline.
        let timeout = self.remaining().map_or(ROTATION_WRITE_FLOOR, |remaining| {
            remaining.max(ROTATION_WRITE_FLOOR)
        });
        let added = self
            .secrets
            .as_deref_mut()
            .and_then(|secrets| secrets.writer())
            .ok_or(ExecutionError::Secret)?
            .add_version(&secret, new, timeout);
        let version =
            added.map_err(|error| self.rotation_failed(RotationStage::Persist, &error))?;
        super::super::validate_pin(&latest_version(&resource), &version).map_err(|_| {
            // The write was acknowledged with a name that is not a version of this secret.
            if let Some(observer) = &self.plan.request_observer {
                observer.secret_rotation_failed(RotationStage::Persist, SecretClass::Invalid);
            }
            ExecutionError::Secret
        })?;
        // Every updater alias follows the same provider token chain. Ordinary references,
        // including explicitly numbered versions of this secret, retain their own pins.
        for key in &self.plan.rotating_keys {
            if self
                .plan
                .secrets
                .resource(key)
                .is_some_and(|reference| crate::secrets::secret_of(reference) == secret)
            {
                if !crate::secret_paths::insert(&mut self.config, key, new.to_owned().into()) {
                    return Err(ExecutionError::Secret);
                }
                self.pinned.insert(key.clone(), version.clone());
            }
        }
        let now = self.clock.now();
        if let Some(supervisor) = self.lease_supervisor.as_deref_mut() {
            supervisor
                .record_secret_versions(self.pinned, now)
                .map_err(|_| ExecutionError::Secret)?;
        }
        Ok(())
    }
}

/// The least time a rotated refresh token's write is given, even when the run has less left:
/// losing the write loses the only usable token. Kept well inside the ten seconds Cloud Run
/// leaves between SIGTERM and SIGKILL.
const ROTATION_WRITE_FLOOR: std::time::Duration = std::time::Duration::from_secs(5);

/// The reference to the newest version of the same secret: what a version rotated into a pinned
/// or numbered reference is checked against.
pub(in crate::execution) fn latest_version(resource: &str) -> String {
    crate::secrets::latest(resource)
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/auth/oauth/expiry_tests.rs"]
mod expiry_tests;
