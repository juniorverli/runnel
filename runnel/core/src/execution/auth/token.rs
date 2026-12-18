//! What every token-based authenticator shares: the in-memory token cache and
//! its refresh margin, the bounded auth-endpoint request through the run's
//! `HttpPort` (with the stream retry policy), and the URL-component-safe
//! substitution rule for config values rendered into an auth endpoint.
use crate::execution::request::safe_url;
use crate::execution::retry::{token_endpoint_rule, transport_diagnostic};
use crate::execution::runner::Runner;
use crate::execution::{
    Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, RecordSink, RequestPurpose, Result,
    SourceHttpAction, SourceHttpDiagnostic, SourceHttpFailureCategory, status_class_of,
};
use crate::expression::{Context, Template, scalar};
use chrono::{DateTime, Utc};
use serde_json::{Map, Value};

/// A token is refreshed once it is this close to its expiry.
pub(in crate::execution) const SAFETY_MARGIN_SECS: i64 = 60;
/// The lifetime of a token whose response has no usable expiry.
pub(in crate::execution) const DEFAULT_LIFETIME_SECS: i64 = 3_600;
/// No token is trusted for longer than this.
pub(in crate::execution) const MAX_LIFETIME_SECS: i64 = 86_400;
/// The largest auth endpoint response Runnel reads, in bytes.
pub(in crate::execution) const MAX_TOKEN_RESPONSE_BYTES: usize = 64 * 1024;
/// The largest token request body or token Runnel sends, in bytes.
pub(in crate::execution) const MAX_TOKEN_BYTES: usize = 16_384;

/// A token held for the run. Never logged, reported, or persisted.
#[derive(Clone)]
pub(in crate::execution) struct Token {
    pub(in crate::execution) value: String,
    /// When to obtain a new token; `None` for a token that never expires
    /// within the run (a pre-supplied one).
    pub(in crate::execution) refresh_at: Option<DateTime<Utc>>,
}

impl Token {
    pub(in crate::execution) fn fresh(&self, now: DateTime<Utc>) -> bool {
        self.refresh_at.is_none_or(|at| now < at)
    }
}

/// A token Runnel will send: printable ASCII without spaces, bounded.
pub(in crate::execution) fn usable(token: &str) -> bool {
    !token.is_empty()
        && token.len() <= MAX_TOKEN_BYTES
        && token.bytes().all(|b| (0x21..=0x7e).contains(&b))
}

/// When to refresh a token received at `now`: [`SAFETY_MARGIN_SECS`] before
/// it expires, or halfway through a lifetime shorter than twice that.
pub(in crate::execution) fn refresh_at(
    now: DateTime<Utc>,
    expires: DateTime<Utc>,
) -> DateTime<Utc> {
    let margin = chrono::Duration::seconds(SAFETY_MARGIN_SECS).min((expires - now) / 2);
    expires - margin
}

/// A config value safe inside one URL component: no delimiter, escape,
/// whitespace, or control character can reshape the endpoint.
pub(in crate::execution) fn url_component_safe(value: &str) -> bool {
    !value.is_empty()
        && !value.chars().any(|c| {
            matches!(c, '/' | '?' | '#' | '@' | '\\' | ':' | '%')
                || c.is_whitespace()
                || c.is_control()
        })
}

/// The key of the config read a template opens with, when its text starts with exactly one
/// `{{ config['key'] }}` (or `config["key"]`, `config.get('key')`).
fn opening_config_key(text: &str) -> Option<&str> {
    let inner = text.strip_prefix("{{")?;
    let (expression, _) = inner.split_once("}}")?;
    let expression = expression.trim();
    // The trailing slash of an origin is trimmed (a provider's `.rstrip('/')`): the value still has to
    // be a bare origin.
    let expression = expression
        .strip_suffix(".rstrip('/')")
        .unwrap_or(expression);
    for (open, close) in [("config[", "]"), ("config.get(", ")")] {
        if let Some(rest) = expression
            .strip_prefix(open)
            .and_then(|r| r.strip_suffix(close))
        {
            let quote = rest.chars().next().filter(|c| matches!(c, '\'' | '"'))?;
            let rest = rest.strip_prefix(quote)?;
            let end = rest.find(quote)?;
            // `config.get('k', 'https://default')`: a literal default may follow the key.
            let after = rest[end + 1..].trim();
            if !(after.is_empty() || open == "config.get(" && after.starts_with(',')) {
                return None;
            }
            let key = &rest[..end];
            return (!key.is_empty()
                && key
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')))
            .then_some(key);
        }
    }
    None
}

/// A bare `https://host[:port]` origin: no path beyond `/`, query, fragment or userinfo.
pub(in crate::execution) fn origin_only_https(value: &str) -> bool {
    let Ok(url) = url::Url::parse(value) else {
        return false;
    };
    matches!(url.scheme(), "https" | "http")
        && url.host_str().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
        && matches!(url.path(), "" | "/")
        && !value.contains(['\\', ' '])
        && !value.chars().any(char::is_control)
}

/// A config value that supplies a session API's whole address (a config key such as `instance_api_url`):
/// `https`, a bare host (letters, digits, dots and hyphens) with an optional port, and an optional
/// path of plain segments. No userinfo, query or fragment, and no `/ ? # @ \` or `%` inside the
/// host. The egress policy still refuses a non-public host when a request is sent.
pub(in crate::execution) fn session_host_url(value: &str) -> bool {
    let Some(rest) = value
        .strip_prefix("https://")
        .or_else(|| value.strip_prefix("http://"))
    else {
        return false;
    };
    let (authority, path) = match rest.find('/') {
        Some(slash) => rest.split_at(slash),
        None => (rest, ""),
    };
    // A bracketed IPv6 literal keeps its colons; any other host ends at the first colon.
    let (host, port, bracketed) = if let Some(inner) = authority.strip_prefix('[') {
        match inner.split_once(']') {
            Some((literal, "")) => (literal, None, true),
            Some((literal, tail)) => match tail.strip_prefix(':') {
                Some(port) => (literal, Some(port), true),
                None => return false,
            },
            None => return false,
        }
    } else {
        match authority.split_once(':') {
            Some((host, port)) => (host, Some(port), false),
            None => (authority, None, false),
        }
    };
    let host_ok = if bracketed {
        host.parse::<std::net::Ipv6Addr>().is_ok()
    } else {
        !host.is_empty()
            && host.len() <= 253
            && host.split('.').all(|label| {
                !label.is_empty()
                    && label.len() <= 63
                    && !label.starts_with('-')
                    && !label.ends_with('-')
                    && label
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
            })
    };
    let port_ok = port.is_none_or(|port| {
        !port.is_empty()
            && port.len() <= 5
            && port.bytes().all(|byte| byte.is_ascii_digit())
            && port
                .parse::<u32>()
                .is_ok_and(|port| (1..=65_535).contains(&port))
    });
    // After the first slash: plain segments, with at most one empty segment at the very end
    // (a trailing slash). `//` and dot segments are not plain.
    let segments: Vec<&str> = path
        .strip_prefix('/')
        .map_or_else(Vec::new, |tail| tail.split('/').collect());
    let path_ok = path.is_empty()
        || (path.starts_with('/')
            && segments.iter().enumerate().all(|(index, segment)| {
                (segment.is_empty() && index + 1 == segments.len() && index > 0)
                    || (segments.len() == 1 && segment.is_empty())
                    || (!matches!(*segment, "" | "." | "..")
                        && segment.bytes().all(|byte| {
                            byte.is_ascii_alphanumeric()
                                || matches!(byte, b'-' | b'.' | b'_' | b'~')
                        }))
            }));
    host_ok && port_ok && path_ok
}

/// Why an auth endpoint template fails: the endpoint itself, or a config
/// value substituted into it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::execution) enum EndpointIssue {
    /// Not an `https` URL without query, userinfo, or fragment after
    /// rendering, or it reads a secret, the clock, or stream context.
    Endpoint,
    /// A substituted config value is not URL-component safe.
    Config,
}

/// Check and render an auth endpoint template against the pipeline's
/// non-secret config.
pub(in crate::execution) fn endpoint(
    text: Option<&str>,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<String, EndpointIssue> {
    let rendered = render_safe(text, config, is_secret)?;
    let url = safe_url(&rendered).map_err(|_| EndpointIssue::Endpoint)?;
    if url.query().is_some() || rendered.contains('?') {
        return Err(EndpointIssue::Endpoint);
    }
    Ok(url.into())
}

/// An OAuth token endpoint: as `endpoint`, or, when the template is exactly one config read
/// (`config.get('token_url', 'https://host/path?scope=x')`), a whole `https` URL that may carry
/// a query (Apple's token URL names its scope there). The query holds no
/// credential-like parameter, and the URL no userinfo or fragment.
pub(in crate::execution) fn endpoint_with_query(
    text: Option<&str>,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<String, EndpointIssue> {
    let refusal = match endpoint(text, config, is_secret) {
        Ok(url) => return Ok(url),
        Err(issue) => issue,
    };
    // Only a URL that has a query is this form's business; any other verdict stands.
    let with_query = || -> Option<String> {
        let template = text.and_then(|s| Template::parse(s).ok())?;
        template.sole_config_read().filter(|key| !is_secret(key))?;
        let rendered = template.render(&static_context(config)).ok()?;
        let url = safe_url(&rendered).ok()?;
        let credential_like = url
            .query_pairs()
            .any(|(name, _)| crate::validation::secret_key(&name));
        (url.query().is_some() && !credential_like && !rendered.contains('@')).then(|| url.into())
    };
    with_query().ok_or(refusal)
}

/// A session login URL: as [`endpoint_with_query`], or, when the template is exactly one config
/// read, a whole `https` URL with a path (a provider's `{{ config['token_refresh_endpoint'] }}`): the
/// user who sets it owns it, it is no secret, and `https` with no userinfo, fragment or
/// credential-like query holds.
pub(in crate::execution) fn endpoint_whole_url(
    text: Option<&str>,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<String, EndpointIssue> {
    let refusal = match endpoint_with_query(text, config, is_secret) {
        Ok(url) => return Ok(url),
        Err(issue) => issue,
    };
    let whole = || -> Option<String> {
        let template = text.and_then(|s| Template::parse(s).ok())?;
        template.sole_config_read().filter(|key| !is_secret(key))?;
        let rendered = template.render(&static_context(config)).ok()?;
        let url = safe_url(&rendered).ok()?;
        let credential_like = url
            .query_pairs()
            .any(|(name, _)| crate::validation::secret_key(&name));
        (!credential_like && !rendered.contains('@')).then(|| url.into())
    };
    whole().ok_or(refusal)
}

/// Render an endpoint (or endpoint path) template from non-secret config
/// only, without clock or stream context, substituting only URL-component
/// safe values.
pub(in crate::execution) fn render_safe(
    text: Option<&str>,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<String, EndpointIssue> {
    let template = text
        .and_then(|s| Template::parse(s).ok())
        .ok_or(EndpointIssue::Endpoint)?;
    let keys = template.config_keys();
    // Filters and `if ... else` are the template language's own (lever-hiring picks a sandbox endpoint
    // that way); every value they read is still vetted below and the rendered URL is checked.
    if !template.config_only() || template.reads_clock() || keys.iter().any(|k| is_secret(k)) {
        return Err(EndpointIssue::Endpoint);
    }
    // A template that opens with one config read may take a whole `https://host[:port]`
    // origin from it (`{{ config['host'] }}/api/oauth`): the value then fixes the endpoint's
    // origin, which the rendered URL must still keep (checked by `endpoint` and the caller).
    // The template must open with `{{ config[...] }}` itself: text or another expression
    // ahead of it would put the origin-shaped value somewhere other than the URL's start.
    let leading = text
        .and_then(opening_config_key)
        .and_then(|key| keys.iter().find(|candidate| candidate.as_str() == key));
    // The paths a template reads plainly (`credentials.tenant_id`), else the keys it names.
    let reads = template
        .plain_config_paths()
        .unwrap_or_else(|| keys.clone());
    for key in &reads {
        if let Some(value) = crate::secret_paths::lookup(config, key) {
            let text_value = scalar(value);
            if text_value.as_ref().is_ok_and(|v| url_component_safe(v)) {
                continue;
            }
            if leading == Some(key) && text_value.is_ok_and(|v| origin_only_https(&v)) {
                continue;
            }
            return Err(EndpointIssue::Config);
        }
    }
    template
        .render(&static_context(config))
        .map_err(|_| EndpointIssue::Endpoint)
}

/// A context with only `config`, for templates that read nothing else.
pub(in crate::execution) fn static_context(config: &Map<String, Value>) -> Context<'_> {
    static EMPTY: std::sync::LazyLock<Map<String, Value>> = std::sync::LazyLock::new(Map::new);
    Context {
        config,
        partition: &EMPTY,
        interval: &EMPTY,
        state: &EMPTY,
        now: DateTime::UNIX_EPOCH,
    }
}

/// Auth endpoints have a fixed retry policy, independent of the stream's handler.
/// This records only the response status and the requests actually sent.
pub(in crate::execution) fn response_diagnostic(
    status: u16,
    attempts: u32,
) -> SourceHttpDiagnostic {
    let (action, category) = match status {
        200..=299 => (
            SourceHttpAction::Success,
            SourceHttpFailureCategory::SystemError,
        ),
        401 | 403 => (
            SourceHttpAction::Fail,
            SourceHttpFailureCategory::ConfigError,
        ),
        429 => (
            SourceHttpAction::RateLimited,
            SourceHttpFailureCategory::TransientError,
        ),
        500..=599 => (
            SourceHttpAction::Retry,
            SourceHttpFailureCategory::TransientError,
        ),
        _ => (
            SourceHttpAction::Fail,
            SourceHttpFailureCategory::SystemError,
        ),
    };
    SourceHttpDiagnostic {
        status: Some(status),
        category,
        action,
        attempts,
        retry_exhausted: false,
        stop_reason: None,
        request_id: None,
    }
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Send one auth endpoint request inside the run's request, byte, and
    /// time budgets, with a response capped at [`MAX_TOKEN_RESPONSE_BYTES`].
    /// 429, 5xx, and transport failures retry under the run's retry budgets;
    /// any other status returns at once for the caller to judge. Exhausted
    /// retries fail as `exhausted`; the run deadline stays a deadline.
    pub(in crate::execution) fn auth_send(
        &mut self,
        request: &HttpRequest,
        exhausted: ExecutionError,
    ) -> Result<(HttpResponse, u32)> {
        let (response, attempts, stop) = self.auth_exchange(request, exhausted)?;
        stop?;
        Ok((response, attempts))
    }

    /// [`Self::auth_send`], but an answer is handed back even when the run must stop
    /// (cancelled, lease lost, deadline passed), with that stop beside it: a token endpoint's
    /// answer may carry a refresh token that replaced the one just sent, and it must be kept
    /// before the run stops. Only a retry is refused once a stop is pending.
    pub(in crate::execution) fn auth_exchange(
        &mut self,
        request: &HttpRequest,
        exhausted: ExecutionError,
    ) -> Result<(HttpResponse, u32, Result<()>)> {
        self.auth_exchange_with_retry(request, exhausted, true, None)
    }

    /// A rotating refresh token may be spent even when its answer is lost. Never replay it.
    pub(in crate::execution) fn auth_exchange_once(
        &mut self,
        request: &HttpRequest,
        exhausted: ExecutionError,
        attempted: &mut bool,
    ) -> Result<(HttpResponse, u32, Result<()>)> {
        self.auth_exchange_with_retry(request, exhausted, false, Some(attempted))
    }

    /// One attempt at the token endpoint, traced and said to the run's observer (purpose
    /// `token_endpoint`). The answer is returned as the transport gave it.
    fn send_token_request(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: std::time::Duration,
    ) -> Result<HttpResponse> {
        let started = self
            .plan
            .request_observer
            .as_ref()
            .map(|_| self.clock.elapsed());
        #[cfg(feature = "otel")]
        let sent = crate::telemetry::auxiliary_request(
            RequestPurpose::TokenEndpoint,
            None,
            request.method.as_str(),
            || self.http.send(request, max_bytes, timeout),
            |response| response.status,
        );
        #[cfg(not(feature = "otel"))]
        let sent = self.http.send(request, max_bytes, timeout);
        if let (Some(observer), Some(started)) = (&self.plan.request_observer, started) {
            observer.auxiliary_attempt_finished(
                RequestPurpose::TokenEndpoint,
                None,
                status_class_of(&sent, |response| response.status),
                self.clock.elapsed().saturating_sub(started),
            );
        }
        sent
    }

    fn auth_exchange_with_retry(
        &mut self,
        request: &HttpRequest,
        exhausted: ExecutionError,
        allow_retry: bool,
        mut attempted: Option<&mut bool>,
    ) -> Result<(HttpResponse, u32, Result<()>)> {
        let rule = token_endpoint_rule();
        let mut attempts = 0;
        let mut requests = 0;
        let mut last_failure: Option<SourceHttpDiagnostic> = None;
        // The answer that sent the loop round again, so the wait can read its `Retry-After`; none
        // after a transport failure.
        let mut last_response: Option<HttpResponse> = None;
        loop {
            crate::execution::requester_transport::ensure_supported(self.http, &request.transport)?;
            let contextualize = |error: ExecutionError| match &last_failure {
                Some(diagnostic) => error.with_http_diagnostic(diagnostic.clone()),
                None => error,
            };
            let usage = std::sync::Arc::clone(&self.usage);
            let reservation = crate::execution::concurrency::wait_for_response_capacity(
                &usage,
                MAX_TOKEN_RESPONSE_BYTES.min(self.limits.response_bytes),
                self.limits.total_bytes,
                || {
                    self.before_effect()?;
                    self.remaining()?;
                    if usage.requests() >= self.limits.requests {
                        return Err(ExecutionError::Budget);
                    }
                    Ok(())
                },
            )
            .map_err(contextualize)?;
            // Recheck after the grant: waiting must never dispatch with stale
            // cancellation, lease or timeout information.
            self.before_effect().map_err(contextualize)?;
            let timeout = self
                .remaining()
                .map_err(contextualize)?
                .min(crate::execution::limits::REQUEST_TIMEOUT);
            usage
                .reserve_request(self.limits.requests)
                .map_err(contextualize)?;
            let max_bytes = reservation.amount();
            self.report.requests += 1;
            requests += 1;
            if let Some(attempted) = attempted.as_deref_mut() {
                *attempted = true;
            }
            let sent = self.send_token_request(request, max_bytes, timeout);
            // Refund unused capacity and settle before any stop or response error can return.
            // A completed auth exchange must never leave other workers waiting for its bytes.
            match &sent {
                Ok(response) if response.body.len() <= max_bytes => {
                    reservation.consume(response.body.len());
                }
                _ => drop(reservation),
            }
            let stop = self
                .before_effect()
                .and_then(|()| self.remaining().map(drop));
            match sent {
                Ok(response) => {
                    if response.body.len() > max_bytes {
                        return Err(ExecutionError::Budget.with_http_diagnostic(
                            response_diagnostic(response.status, requests)
                                .with_request_id(&response.headers),
                        ));
                    }
                    self.report.response_bytes += response.body.len();
                    let diagnostic = response_diagnostic(response.status, requests)
                        .with_request_id(&response.headers);
                    if !rule.codes.contains(&response.status) {
                        let stop = stop.map_err(|error| error.with_http_diagnostic(diagnostic));
                        return Ok((response, requests, stop));
                    }
                    last_failure = Some(diagnostic);
                    last_response = Some(response);
                }
                Err(ExecutionError::Http) => {
                    last_failure = Some(transport_diagnostic(requests));
                    last_response = None;
                }
                Err(ExecutionError::HttpResponseBudget { status }) => {
                    return Err(ExecutionError::Budget
                        .with_http_diagnostic(response_diagnostic(status, requests)));
                }
                Err(other) => {
                    return Err(match &last_failure {
                        Some(diagnostic) => other.with_http_diagnostic(diagnostic.clone()),
                        None => other,
                    });
                }
            }
            let diagnostic = last_failure.as_ref().expect("failed auth request").clone();
            stop.map_err(|error| error.with_http_diagnostic(diagnostic.clone()))?;
            if !allow_retry {
                return Err(exhausted.with_http_diagnostic(diagnostic));
            }
            self.back_off_source(
                None,
                &rule,
                &mut attempts,
                last_response.as_ref(),
                diagnostic,
            )
            .map_err(|error| match error {
                ExecutionError::SourceHttp(diagnostic) => {
                    exhausted.clone().with_http_diagnostic(diagnostic)
                }
                other => other,
            })?;
        }
    }
}

/// JWT, session, legacy session, selective, and API-key body tests: they
/// exercise the shared token machinery through each authenticator.
#[cfg(test)]
#[path = "../../../tests/unit/execution/auth/token/tests.rs"]
mod tests;
