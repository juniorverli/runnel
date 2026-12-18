//! Error handlers, response filters, and backoff compiled from the manifest,
//! and the bounded wait before a retry.
//!
//! `ErrorRules` declares up to [`MAX_STRATEGIES`] backoff
//! strategies. The first one that yields a wait wins:
//! `ConstantBackoff` and `ExponentialBackoff` always yield,
//! while the header strategies (`WaitFromHeader`, `WaitUntilFromHeader`)
//! yield nothing for an absent, malformed, negative, past, or zero header
//! value, so the next strategy decides. When no strategy is declared or none
//! yields, two defaults apply in turn. A 429 or 503 that carries a usable
//! `Retry-After` (seconds, or an HTTP date) waits that long, exactly. Anything else
//! waits the default exponential backoff (1, 2, 4, 8, 16 seconds) plus up to
//! 20 percent of jitter, drawn from the run's [`Clock`]; it is never a zero wait.
//! Every non-constant wait is at
//! least one second. Every wait fits the retry-delay budget and the time
//! left before the run deadline minus the reserved commit tail, or the run
//! fails before sleeping; it then sleeps in slices that observe cancellation
//! and renew the run lease. Header values are never logged or reported.
//!
//! A request retries at most `limits::MAX_RETRIES_PER_REQUEST` times and a run at most
//! `Limits::retries` times in all. A status that cannot recover (410, 413, 414, 415) is
//! never retried by default, and neither is a certificate error.
//!
//! Validation ([`check_backoff`]) and the compiler share [`backoff_strategy`],
//! so both reach one verdict.
use super::compile::{fields_of, string};
use super::runner::Runner;
use super::{
    Clock, ExecutionError, HttpPort, HttpResponse, RecordSink, Result, SourceHttpAction,
    SourceHttpDiagnostic, SourceHttpFailureCategory,
};
use crate::expression::{Context, Page, Template};
use chrono::{DateTime, NaiveDateTime, Utc};
use regex::Regex;
use serde_json::{Map, Value};
use std::{sync::Arc, time::Duration};

mod response;
use response::ResponseWait;

#[derive(Clone)]
pub(super) struct Rule {
    pub(super) codes: Vec<u16>,
    /// `predicate`: a template over the response body, headers, and request URL; the rule matches when
    /// the status is one of `codes` or the predicate holds.
    pub(super) predicate: Option<Template>,
    /// `error_message_contains`: the rule also matches a response whose body holds this text.
    pub(super) contains: Option<String>,
    pub(super) action: String,
    pub(super) failure_type: Option<SourceHttpFailureCategory>,
    /// The declared backoff strategies, in order, shared by every filter of the handler.
    /// An empty slice means the default backoff.
    pub(super) backoff: Arc<[Strategy]>,
    pub(super) retries: usize,
    /// The handler's `max_total_wait_seconds`: the run's retry-wait budget when the Pipeline does
    /// not fix one ([`super::Limits::wait_budget`]). None means the engine's default.
    pub(super) wait_budget: Option<Duration>,
    /// The default mapping, which also retries a request that got no answer at all
    /// (`requests.RequestException`): a timeout, a reset connection. This default rule also
    /// marks the end of one compiled ErrorRules in a composite.
    pub(super) transport: bool,
}

/// Explicit transient mappings; other unmapped failures use RETRY/system_error.
const DEFAULT_RETRY_CODES: [u16; 6] = [408, 429, 500, 502, 503, 504];

/// One handler decision. The compiled default-mapping rule marks each child handler's end,
/// so composite resolution preserves handler precedence instead of flattening its filters.
#[derive(Clone, Copy)]
pub(super) struct Resolution<'a> {
    pub(super) rule: &'a Rule,
    pub(super) action: SourceHttpAction,
    pub(super) category: SourceHttpFailureCategory,
}
impl Resolution<'_> {
    pub(super) fn diagnostic(&self, status: Option<u16>, attempts: u32) -> SourceHttpDiagnostic {
        SourceHttpDiagnostic {
            status,
            category: self.category,
            action: self.action,
            attempts,
            retry_exhausted: false,
            stop_reason: None,
            request_id: None,
        }
    }
}

fn mapped_response(status: u16) -> (SourceHttpAction, SourceHttpFailureCategory) {
    use SourceHttpAction::{Fail, RateLimited, Retry, Success};
    use SourceHttpFailureCategory::{ConfigError, SystemError, TransientError};
    match status {
        200..=299 => (Success, SystemError),
        // Runnel refuses redirects without following them, even though requests.Response.ok
        // includes 3xx. This is the runtime's deliberate security boundary.
        300..=399 | 400 | 404 | 405 => (Fail, SystemError),
        // Gone, content too large, URI too long, unsupported media type: the same request gets
        // the same answer, so a retry only spends the retry budget. Runnel does not retry them.
        410 | 413 | 414 | 415 => (Fail, SystemError),
        401 | 403 => (Fail, ConfigError),
        429 => (RateLimited, TransientError),
        408 | 500 | 502 | 503 | 504 => (Retry, TransientError),
        _ => (Retry, SystemError),
    }
}

/// Resolve every child in order, retaining the stop/continue distinction.
/// FAIL, RATE_LIMITED and REFRESH_TOKEN_THEN_RETRY continue to the next child;
/// a single handler simply returns that handler's decision.
pub(super) fn resolve_response<'a>(
    rules: &'a [Rule],
    response: &HttpResponse,
    request_url: &str,
) -> Option<Resolution<'a>> {
    let request_url = predicate_request_url(request_url);
    let mut matched = None;
    let mut last = None;
    for rule in rules {
        if !rule.transport {
            if matched.is_none() && rule.matches(response, &request_url) {
                let action = SourceHttpAction::parse(&rule.action)?;
                let category = if action == SourceHttpAction::Fail {
                    rule.failure_type
                        .unwrap_or_else(|| mapped_response(response.status).1)
                } else if (200..300).contains(&response.status)
                    && matches!(
                        action,
                        SourceHttpAction::Retry | SourceHttpAction::RateLimited
                    )
                {
                    // A 2xx a rule asks to retry (a resource still being prepared) is not a
                    // system fault: when the attempts run out it fails as a transient error.
                    SourceHttpFailureCategory::TransientError
                } else {
                    mapped_response(response.status).1
                };
                matched = Some(Resolution {
                    rule,
                    action,
                    category,
                });
            }
            continue;
        }
        let resolution = matched.take().unwrap_or_else(|| {
            let (action, category) = mapped_response(response.status);
            Resolution {
                rule,
                action,
                category,
            }
        });
        last = Some(resolution);
        if matches!(
            resolution.action,
            SourceHttpAction::Success
                | SourceHttpAction::Retry
                | SourceHttpAction::Ignore
                | SourceHttpAction::ResetPagination
                | SourceHttpAction::ReducePageSize
                | SourceHttpAction::SplitRequestWindow
        ) {
            return last;
        }
    }
    last
}

/// Safe status-only evidence for a response stopped before its body can be inspected.
pub(in crate::execution) fn status_diagnostic(status: u16, attempts: u32) -> SourceHttpDiagnostic {
    let (action, category) = mapped_response(status);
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

pub(super) fn transport_diagnostic(attempts: u32) -> SourceHttpDiagnostic {
    SourceHttpDiagnostic {
        status: None,
        category: SourceHttpFailureCategory::TransientError,
        action: SourceHttpAction::Retry,
        attempts,
        retry_exhausted: false,
        stop_reason: None,
        request_id: None,
    }
}

/// The default error mapping as the last rule of an error handler, with that handler's
/// backoff and attempts: what answers a status none of its filters matched, and a request
/// that got no answer.
pub(super) fn default_mapping_rule(backoff: impl Into<Arc<[Strategy]>>, retries: usize) -> Rule {
    Rule {
        codes: DEFAULT_RETRY_CODES.to_vec(),
        predicate: None,
        contains: None,
        action: "RETRY".into(),
        failure_type: None,
        backoff: backoff.into(),
        retries,
        wait_budget: None,
        transport: true,
    }
}

/// The rules of a requester with no error handler: the default error handler's.
pub(super) fn default_rules() -> Vec<Rule> {
    vec![default_mapping_rule(Vec::new(), DEFAULT_MAX_RETRIES)]
}

/// A `ResponseRule.predicate`: text that parses in the page grammar and reads only the
/// response, its headers and the URL of the request that received it.
pub(crate) fn response_predicate(text: &str) -> Result<Template> {
    if text.len() > 1024 {
        return Err(ExecutionError::Unsupported);
    }
    let template = Template::parse_response_predicate(text)?;
    if !template.response_predicate_ok() {
        return Err(ExecutionError::Unsupported);
    }
    Ok(template)
}

/// The URL exposed to a predicate is ephemeral and never enters diagnostics. The transport
/// does not follow redirects, so this is the URL of the request that received the response.
fn predicate_request_url(request_url: &str) -> String {
    let Ok(mut url) = url::Url::parse(request_url) else {
        return String::new();
    };
    if url.host_str().is_none()
        || (url.password().is_some() && url.set_password(None).is_err())
        || (!url.username().is_empty() && url.set_username("").is_err())
    {
        return String::new();
    }
    url.set_query(None);
    url.set_fragment(None);
    url.into()
}

/// An `error_message_contains` text: bounded, free of control bytes, never rendered.
pub(crate) fn message_fragment_ok(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 512
        && !text
            .chars()
            .any(|c| c.is_control() && !matches!(c, '\n' | '\t'))
}

/// `InterpolatedBoolean`: a string result is false when it reads as false
/// (`"false"`, `"False"`, `"0"`, `"0.0"`, `"None"`, `""`, `"[]"`, `"{}"`, `"()"`).
fn predicate_holds(value: &Value) -> bool {
    match value {
        Value::String(text) => !matches!(
            text.as_str(),
            "" | "false" | "False" | "0" | "0.0" | "None" | "[]" | "{}" | "()"
        ),
        other => crate::expression::truthy(other),
    }
}

impl Rule {
    /// Whether judging a response needs its body: a text it must hold or a predicate over it.
    pub(super) fn reads_body(&self) -> bool {
        self.predicate.is_some()
            || self.contains.is_some()
            || self.backoff.iter().any(|strategy| {
                matches!(strategy, Strategy::WaitResponse { expression, .. } if expression.reads_body())
            })
    }

    /// Whether this rule applies to the response: its status is declared, or its predicate
    /// holds over the body (read as JSON, `{}` when it is not) and the headers.
    fn matches(&self, response: &HttpResponse, request_url: &str) -> bool {
        if self.codes.contains(&response.status) {
            return true;
        }
        if let Some(text) = &self.contains
            && String::from_utf8_lossy(&response.body).contains(text.as_str())
        {
            return true;
        }
        let Some(predicate) = &self.predicate else {
            return false;
        };
        let body = if predicate.may_read_response() {
            crate::parse_strict_json(&response.body).unwrap_or_else(|_| Value::Object(Map::new()))
        } else {
            Value::Object(Map::new())
        };
        let Ok(headers) = serde_json::to_value(&response.headers) else {
            return false;
        };
        let (empty, null) = (Map::new(), Value::Null);
        let context = Context {
            config: &empty,
            partition: &empty,
            interval: &empty,
            state: &empty,
            now: DateTime::UNIX_EPOCH,
        };
        let page = Page {
            response: &body,
            headers: &headers,
            last_record: &null,
            record: &null,
            last_page_size: 0,
            last_page_token_value: None,
            page_size: None,
            parameters: &null,
        };
        // A predicate that cannot be evaluated on this body (a number, say) matches nothing,
        // so the response follows the status handling that applies without the filter.
        predicate
            .response_predicate_value(&context, &page, request_url)
            .is_ok_and(|value| predicate_holds(&value))
    }

    #[cfg(test)]
    pub(super) fn retry_wait(
        &self,
        attempts: usize,
        response: Option<&HttpResponse>,
        now: DateTime<Utc>,
    ) -> Result<(Duration, bool)> {
        self.retry_wait_in(
            attempts,
            response,
            now,
            &super::MemoryBudget::new(64 * 1024 * 1024),
        )
    }

    /// [`Rule::retry_wait_drawing`] with no jitter draws: every wait is exact.
    #[cfg(test)]
    pub(super) fn retry_wait_in(
        &self,
        attempts: usize,
        response: Option<&HttpResponse>,
        now: DateTime<Utc>,
        memory: &Arc<super::MemoryBudget>,
    ) -> Result<(Duration, bool)> {
        self.retry_wait_drawing(attempts, response, now, memory, &mut || 0.0)
    }

    /// The wait before retry number `attempts + 1` and whether it is a constant one. Every random
    /// draw (a declared jitter, the default backoff's jitter) comes from `sample`, a value in
    /// `[0, 1]`, so the caller decides where randomness comes from.
    pub(super) fn retry_wait_drawing(
        &self,
        attempts: usize,
        response: Option<&HttpResponse>,
        now: DateTime<Utc>,
        memory: &Arc<super::MemoryBudget>,
        sample: &mut impl FnMut() -> f64,
    ) -> Result<(Duration, bool)> {
        self.retry_wait_with_budget(attempts, response, now, memory, sample)
    }

    #[cfg(test)]
    fn retry_wait_with_jitter(
        &self,
        attempts: usize,
        response: Option<&HttpResponse>,
        now: DateTime<Utc>,
        sample: &mut impl FnMut() -> f64,
    ) -> Result<(Duration, bool)> {
        self.retry_wait_with_budget(
            attempts,
            response,
            now,
            &super::MemoryBudget::new(64 * 1024 * 1024),
            sample,
        )
    }

    fn retry_wait_with_budget(
        &self,
        attempts: usize,
        response: Option<&HttpResponse>,
        now: DateTime<Utc>,
        memory: &Arc<super::MemoryBudget>,
        sample: &mut impl FnMut() -> f64,
    ) -> Result<(Duration, bool)> {
        self.retry_wait_classified(attempts, response, now, memory, sample)
            .map(|(delay, constant, _)| (delay, constant))
    }

    pub(super) fn retry_wait_classified(
        &self,
        attempts: usize,
        response: Option<&HttpResponse>,
        now: DateTime<Utc>,
        memory: &Arc<super::MemoryBudget>,
        sample: &mut impl FnMut() -> f64,
    ) -> Result<(Duration, bool, super::RetryReason)> {
        let reason = if response.is_some() {
            super::RetryReason::Status
        } else {
            super::RetryReason::Transport
        };
        let attempt = u32::try_from(attempts + 1).unwrap_or(u32::MAX);
        for strategy in self.backoff.iter() {
            if let Some(delay) = strategy.wait(attempt, response, now, memory, sample)? {
                return Ok((
                    delay,
                    matches!(
                        strategy,
                        Strategy::Constant(_) | Strategy::ConstantJitter { .. }
                    ),
                    if matches!(strategy, Strategy::WaitTime { header, .. } | Strategy::WaitUntil { header, .. } if header.eq_ignore_ascii_case("retry-after"))
                    {
                        super::RetryReason::RetryAfter
                    } else {
                        reason
                    },
                ));
            }
        }
        // No declared strategy yielded. A server that says how long to wait is believed, exactly.
        if let Some(seconds) = response.and_then(|response| retry_after_seconds(response, now)) {
            return Ok((floored(seconds)?, false, super::RetryReason::RetryAfter));
        }
        let base = DEFAULT_BACKOFF_SECS * 2f64.powi(attempts.min(64) as i32);
        let seconds = base + base * DEFAULT_JITTER_FRACTION * draw(sample)?;
        Ok((floored(seconds)?, false, reason))
    }
}

/// One compiled backoff strategy.
#[derive(Clone)]
pub(super) enum Strategy {
    WaitResponse {
        expression: ResponseWait,
    },
    Constant(Duration),
    ConstantJitter {
        base: Duration,
        range: f64,
    },
    /// `factor * 2^attempt` seconds, the attempt counted from 1.
    Exponential {
        factor: f64,
        jitter: Option<f64>,
    },
    /// Seconds to wait, from a response header.
    WaitTime {
        header: String,
        regex: Option<Regex>,
        max: Option<f64>,
    },
    /// An epoch time to wait until, from a response header.
    WaitUntil {
        header: String,
        regex: Option<Regex>,
        min_wait: Option<f64>,
        max: Option<f64>,
    },
}

/// The retry count an error handler gets when it declares no `max_retries`.
const DEFAULT_MAX_RETRIES: usize = 5;
/// The largest `max_total_wait_seconds` an error handler may declare: the Pipeline's own bound on
/// `limits.max_retry_delay_seconds`.
const MAX_WAIT_BUDGET_SECONDS: u64 = 3_600;
/// The most backoff strategies one error handler may declare.
const MAX_STRATEGIES: usize = 8;
/// The default `ExponentialBackoff.factor`, for a declared strategy that names none.
const DEFAULT_FACTOR_SECS: f64 = 5.0;
/// The first wait of the default backoff, when no handler or strategy says otherwise: 1, 2, 4, 8
/// and 16 seconds (an exponential backoff with its default factor).
const DEFAULT_BACKOFF_SECS: f64 = 1.0;
/// The most jitter the default backoff adds, as a fraction of the wait: up to 20 percent.
const DEFAULT_JITTER_FRACTION: f64 = 0.2;
/// The largest number of seconds a backoff field may declare.
const MAX_DECLARED_SECS: f64 = 1_000_000.0;
/// The longest regex pattern Runnel compiles, in bytes.
const MAX_PATTERN_BYTES: usize = 512;
/// The compiled size limit of one regex, in bytes.
const REGEX_SIZE_LIMIT: usize = 1 << 18;
/// The shortest wait a non-constant strategy or the default backoff sleeps.
const MIN_COMPUTED_WAIT: Duration = Duration::from_secs(1);
/// Header values longer than this are malformed.
pub(super) const MAX_HEADER_VALUE_BYTES: usize = 256;

/// The token endpoint's retry rule: 429 and every 5xx (and, in the runner,
/// transport failures) retry, under the same attempt cap a default error handler gets and the
/// run's retry budgets. The wait is the one a source request gets: the server's `Retry-After`
/// (seconds or an HTTP date, under the 300 s request ceiling), otherwise the default
/// exponential backoff with jitter (1, 2, 4 s and on).
pub(super) fn token_endpoint_rule() -> Rule {
    Rule {
        codes: std::iter::once(429).chain(500..=599).collect(),
        predicate: None,
        contains: None,
        action: "RETRY".into(),
        failure_type: None,
        backoff: Arc::from([Strategy::WaitTime {
            header: "retry-after".into(),
            regex: None,
            max: Some(super::limits::REQUEST_TIMEOUT.as_secs_f64()),
        }]),
        retries: DEFAULT_MAX_RETRIES,
        wait_budget: None,
        transport: true,
    }
}

/// Why a backoff strategy is outside the supported subset.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BackoffIssue {
    /// A strategy, field, value, or strategy count Runnel does not run.
    Unsupported,
    /// A template that reads more than non-secret config, or does not render
    /// to a usable value.
    Template,
    /// Invalid or secret-bearing response expression or parameter bag.
    ResponseTemplate,
    /// A response header name that is not an RFC 9110 token.
    Header,
    /// A regex that does not compile within Runnel's limits.
    Regex,
}

impl BackoffIssue {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::Unsupported => "RNL-RETRY-BACKOFF-UNSUPPORTED",
            Self::Template => "RNL-RETRY-BACKOFF-TEMPLATE-UNSUPPORTED",
            Self::ResponseTemplate => "RNL-RETRY-BACKOFF-TEMPLATE-UNSUPPORTED",
            Self::Header => "RNL-RETRY-BACKOFF-HEADER-INVALID",
            Self::Regex => "RNL-RETRY-BACKOFF-REGEX-INVALID",
        }
    }

    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::ResponseTemplate => {
                "A response backoff must be a bounded template over non-secret config, response, headers and plain parameters."
            }
            Self::Unsupported => {
                "Backoff uses a strategy, field, or value outside the supported subset: one to eight constant, exponential, header-based or response-based strategies; constant/exponential jitter_range_in_seconds must be a finite non-negative number within the declared wait bound. Header and response strategies do not accept jitter."
            }
            Self::Template => {
                "A backoff template may read only non-secret pipeline config (no clock, stream, or secret values) and must render to a non-negative number or a usable value; WaitFromHeader.regex is not interpolated."
            }
            Self::Header => {
                "A backoff response header name must be a non-empty RFC 9110 token of at most 128 bytes."
            }
            Self::Regex => {
                "A backoff regex must compile with the Rust regex engine (no look-around or backreferences) within 512 bytes of pattern and Runnel's compiled size limit."
            }
        }
    }
}

impl From<BackoffIssue> for ExecutionError {
    fn from(issue: BackoffIssue) -> Self {
        match issue {
            BackoffIssue::Unsupported => Self::Unsupported,
            BackoffIssue::Template | BackoffIssue::ResponseTemplate => Self::Template,
            BackoffIssue::Header | BackoffIssue::Regex => Self::Configuration,
        }
    }
}

/// Whether an error handler may declare `count` backoff strategies.
pub(crate) fn backoff_count_ok(count: usize) -> bool {
    (1..=MAX_STRATEGIES).contains(&count)
}

/// Compile each supported strategy against the pipeline's non-secret config.
pub(super) fn backoff_strategy(
    v: &Value,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<Strategy, BackoffIssue> {
    let object = v.as_object().ok_or(BackoffIssue::Unsupported)?;
    let kind = object.get("type").and_then(Value::as_str);
    // The `runnel/v1` manifest schema has already refused a field the strategy does not declare; what else is on
    // the object is a stream's `$params` (`name`, `primary_key`, `path`) copied onto every
    // component below it, which is ignored.
    if !matches!(
        kind,
        Some(
            "ConstantBackoff"
                | "ExponentialBackoff"
                | "WaitFromHeader"
                | "WaitUntilFromHeader"
                | "WaitFromResponse"
        )
    ) {
        return Err(BackoffIssue::Unsupported);
    }
    let jitter = match object.get("jitter_range_in_seconds") {
        None | Some(Value::Null) => None,
        Some(value) if matches!(kind, Some("ConstantBackoff" | "ExponentialBackoff")) => {
            let range = value
                .as_f64()
                .filter(|range| range.is_finite() && (0.0..=MAX_DECLARED_SECS).contains(range))
                .ok_or(BackoffIssue::Unsupported)?;
            (range > 0.0).then_some(range)
        }
        Some(_) => return Err(BackoffIssue::Unsupported),
    };
    let number = |key: &str| -> std::result::Result<Option<f64>, BackoffIssue> {
        object
            .get(key)
            .map(|value| seconds_field(value, config, is_secret))
            .transpose()
    };
    let header = || -> std::result::Result<String, BackoffIssue> {
        let text = object
            .get("header")
            .and_then(Value::as_str)
            .ok_or(BackoffIssue::Unsupported)?;
        let name = render_config(text, config, is_secret).ok_or(BackoffIssue::Template)?;
        if !header_token(&name) {
            return Err(BackoffIssue::Header);
        }
        Ok(name.to_ascii_lowercase())
    };
    // An empty regex is none.
    let regex = |interpolated: bool| -> std::result::Result<Option<Regex>, BackoffIssue> {
        let Some(value) = object.get("regex") else {
            return Ok(None);
        };
        let text = value.as_str().ok_or(BackoffIssue::Unsupported)?;
        let text = if interpolated {
            render_config(text, config, is_secret).ok_or(BackoffIssue::Template)?
        } else if text.contains("{{") || text.contains("}}") {
            return Err(BackoffIssue::Template);
        } else {
            text.to_owned()
        };
        if text.is_empty() {
            return Ok(None);
        }
        pattern(&text).map(Some).ok_or(BackoffIssue::Regex)
    };
    Ok(match kind {
        Some("ConstantBackoff") => {
            let seconds = number("backoff_time_in_seconds")?.ok_or(BackoffIssue::Unsupported)?;
            let base =
                Duration::try_from_secs_f64(seconds).map_err(|_| BackoffIssue::Unsupported)?;
            match jitter {
                Some(range) => Strategy::ConstantJitter { base, range },
                None => Strategy::Constant(base),
            }
        }
        // A zero factor would retry at once: a zero wait counts as
        // none and falls back to the default, so Runnel asks for a positive one.
        Some("ExponentialBackoff") => {
            let factor = number("factor")?.unwrap_or(DEFAULT_FACTOR_SECS);
            if factor <= 0.0 {
                return Err(BackoffIssue::Unsupported);
            }
            Strategy::Exponential { factor, jitter }
        }
        Some("WaitFromHeader") => Strategy::WaitTime {
            header: header()?,
            regex: regex(false)?,
            max: number("max_waiting_time_in_seconds")?,
        },
        Some("WaitFromResponse") => Strategy::WaitResponse {
            expression: ResponseWait::compile(object, config, is_secret)?,
        },
        _ => Strategy::WaitUntil {
            header: header()?,
            regex: regex(true)?,
            min_wait: number("min_wait")?,
            max: number("max_waiting_time_in_seconds")?,
        },
    })
}

/// Validation's view of [`backoff_strategy`]: the same verdict, no plan.
pub(crate) fn check_backoff(
    v: &Value,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<(), BackoffIssue> {
    backoff_strategy(v, config, is_secret).map(|_| ())
}

/// A non-negative number of seconds: a JSON number, or a template that
/// renders one from non-secret config.
fn seconds_field(
    value: &Value,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<f64, BackoffIssue> {
    let seconds = match value {
        Value::Number(n) => n.as_f64().ok_or(BackoffIssue::Unsupported)?,
        Value::String(text) => render_config(text, config, is_secret)
            .as_deref()
            .and_then(decimal)
            .ok_or(BackoffIssue::Template)?,
        _ => return Err(BackoffIssue::Unsupported),
    };
    declared_seconds(seconds)
}

fn declared_seconds(seconds: f64) -> std::result::Result<f64, BackoffIssue> {
    if !seconds.is_finite() || !(0.0..=MAX_DECLARED_SECS).contains(&seconds) {
        return Err(BackoffIssue::Unsupported);
    }
    Ok(seconds)
}

/// Render a field that may interpolate only non-secret `config`: no clock,
/// stream context, or secret reference. `None` when it cannot.
pub(super) fn render_config(
    text: &str,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> Option<String> {
    let template = Template::parse(text).ok()?;
    // A Jinja template names the paths it reads, so a read of a non-secret leaf of an object that
    // also holds a secret (`config.get('credentials', {}).get('auth_type')`) is not a read of the
    // secret; the older grammar and anything the analysis cannot place keep the first-key rule.
    if !template.config_only() || template.reads_clock() || reads_secret(&template, is_secret) {
        return None;
    }
    template.render(&super::auth::static_context(config)).ok()
}

fn reads_secret(template: &Template, is_secret: &dyn Fn(&str) -> bool) -> bool {
    match template.whole_config_reads() {
        Some(paths) => paths.iter().any(|path| is_secret(path)),
        None => template.config_keys().iter().any(|key| is_secret(key)),
    }
}

/// An RFC 9110 token of at most 128 bytes.
pub(super) fn header_token(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

/// Compile a regex within Runnel's pattern, size, and nesting limits.
pub(super) fn pattern(text: &str) -> Option<Regex> {
    if text.len() > MAX_PATTERN_BYTES {
        return None;
    }
    regex::RegexBuilder::new(text)
        .size_limit(REGEX_SIZE_LIMIT)
        .dfa_size_limit(REGEX_SIZE_LIMIT)
        .nest_limit(32)
        .build()
        .ok()
}

/// A non-negative decimal: digits with an optional fraction, between optional
/// ASCII whitespace. No sign, exponent, `inf`, or `nan`.
pub(super) fn decimal(text: &str) -> Option<f64> {
    let text = text.trim_matches(|c: char| c.is_ascii_whitespace());
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if text.len() > 32 || whole.len() + fraction.len() == 0 || !digits(whole) || !digits(fraction) {
        return None;
    }
    text.parse::<f64>().ok().filter(|v| v.is_finite())
}

/// The numeric value of a response header, as the shared header helper
/// extracts it for both header strategies: the whole leftmost match of
/// `regex` found anywhere in the value (`re.search`), or the value itself
/// when there is no regex or it does not match.
fn header_text<'a>(
    response: &'a HttpResponse,
    header: &str,
    regex: Option<&Regex>,
) -> Option<&'a str> {
    let value = response.headers.get(header)?;
    if value.is_empty() || value.len() > MAX_HEADER_VALUE_BYTES {
        return None;
    }
    Some(
        regex
            .and_then(|r| r.find(value))
            .map_or(value.as_str(), |m| m.as_str()),
    )
}

/// The seconds from `now` until an HTTP-date (`Retry-After`'s other form):
/// IMF-fixdate, or the obsolete RFC 850 and asctime forms.
fn http_date_wait(text: &str, now: DateTime<Utc>) -> Option<f64> {
    let text = text.trim();
    let at = [
        "%a, %d %b %Y %H:%M:%S GMT",
        "%A, %d-%b-%y %H:%M:%S GMT",
        "%a %b %e %H:%M:%S %Y",
    ]
    .iter()
    .find_map(|format| NaiveDateTime::parse_from_str(text, format).ok())?
    .and_utc();
    let wait = (at - now).num_milliseconds();
    (wait > 0).then(|| wait as f64 / 1000.0)
}

impl Strategy {
    /// The wait this strategy yields after failed attempt `attempt` (counted
    /// from 1), or `None` when it yields none and the next strategy decides.
    /// A header wait at or above `max_waiting_time_in_seconds` stops the run.
    fn wait(
        &self,
        attempt: u32,
        response: Option<&HttpResponse>,
        now: DateTime<Utc>,
        memory: &Arc<super::MemoryBudget>,
        sample: &mut impl FnMut() -> f64,
    ) -> Result<Option<Duration>> {
        let seconds = match self {
            Self::WaitResponse { expression } => {
                let Some(seconds) = expression.seconds(response, now, memory)? else {
                    return Ok(None);
                };
                if expression.maximum.is_some_and(|max| seconds >= max) {
                    return Err(ExecutionError::WaitExceedsMaximum);
                }
                seconds
            }
            Self::Constant(delay) => return Ok(Some(*delay)),
            Self::ConstantJitter { base, range } => {
                return Duration::try_from_secs_f64(add_jitter(
                    base.as_secs_f64(),
                    *range,
                    sample,
                )?)
                .map(Some)
                .map_err(|_| ExecutionError::WaitExceedsBudget);
            }
            Self::Exponential { factor, jitter } => {
                let base = factor * 2f64.powi(attempt.min(64) as i32);
                match jitter {
                    Some(range) => add_jitter(base, *range, sample)?,
                    None => base,
                }
            }
            Self::WaitTime { header, regex, max } => {
                let Some(text) = response.and_then(|r| header_text(r, header, regex.as_ref()))
                else {
                    return Ok(None);
                };
                let Some(seconds) = decimal(text).or_else(|| http_date_wait(text, now)) else {
                    return Ok(None);
                };
                // A zero wait yields none.
                if seconds <= 0.0 {
                    return Ok(None);
                }
                if max.is_some_and(|max| seconds >= max) {
                    return Err(ExecutionError::WaitExceedsMaximum);
                }
                seconds
            }
            Self::WaitUntil {
                header,
                regex,
                min_wait,
                max,
            } => {
                let until = response
                    .and_then(|r| header_text(r, header, regex.as_ref()))
                    .and_then(decimal)
                    .filter(|epoch| *epoch > 0.0);
                let now = now.timestamp_millis() as f64 / 1000.0;
                let seconds = match (until.map(|epoch| epoch - now), min_wait) {
                    (None, min_wait) => *min_wait,
                    (Some(wait), Some(min_wait)) => Some(wait.max(*min_wait)),
                    (Some(wait), None) => Some(wait).filter(|wait| *wait >= 0.0),
                };
                let Some(seconds) = seconds.filter(|seconds| *seconds > 0.0) else {
                    return Ok(None);
                };
                if max.is_some_and(|max| seconds >= max) {
                    return Err(ExecutionError::WaitExceedsMaximum);
                }
                seconds
            }
        };
        floored(seconds).map(Some)
    }
}

fn add_jitter(base: f64, range: f64, sample: &mut impl FnMut() -> f64) -> Result<f64> {
    Ok(base + draw(sample)? * range * 2.0)
}

/// One draw in `[0, 1]`; anything else is a broken source of randomness.
fn draw(sample: &mut impl FnMut() -> f64) -> Result<f64> {
    let unit = sample();
    if !unit.is_finite() || !(0.0..=1.0).contains(&unit) {
        return Err(ExecutionError::Configuration);
    }
    Ok(unit)
}

/// The seconds a 429 or 503 asks the client to wait in `Retry-After`: a number of seconds or an
/// HTTP date. A missing, malformed, zero, negative or past value asks for nothing, and so does
/// every other status.
pub(super) fn retry_after_seconds(response: &HttpResponse, now: DateTime<Utc>) -> Option<f64> {
    if !matches!(response.status, 429 | 503) {
        return None;
    }
    let text = header_text(response, "retry-after", None)?;
    decimal(text)
        .or_else(|| http_date_wait(text, now))
        .filter(|seconds| *seconds > 0.0)
}

/// A computed (non-constant) wait: at least [`MIN_COMPUTED_WAIT`], so no
/// tiny factor or header value can retry in a tight loop.
fn floored(seconds: f64) -> Result<Duration> {
    Duration::try_from_secs_f64(seconds)
        .map(|wait| wait.max(MIN_COMPUTED_WAIT))
        .map_err(|_| ExecutionError::WaitExceedsBudget)
}

pub(super) fn rules(
    v: &Value,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> Result<Vec<Rule>> {
    if v["type"] == "ErrorRuleChain" {
        fields_of(v, "ErrorRuleChain")?;
        let handlers = v["error_rule_chain"]
            .as_array()
            .ok_or(ExecutionError::Configuration)?;
        if handlers.is_empty() {
            return Err(ExecutionError::Configuration);
        }
        let mut result = Vec::new();
        let mut backoff = Vec::new();
        for h in handlers {
            if h["type"] != "ErrorRules" {
                return Err(ExecutionError::Unsupported);
            }
            let child = rules(h, config, is_secret)?;
            if let Some(default) = child.last() {
                backoff.extend(default.backoff.iter().cloned());
            }
            result.extend(child);
        }
        let retries = result.first().ok_or(ExecutionError::Configuration)?.retries;
        // The largest budget a child declares serves every child: a handler cannot lower the
        // budget another one raised.
        let wait_budget = result.iter().filter_map(|rule| rule.wait_budget).max();
        // Request receives the composite's flattened strategies and first child's cap.
        // Keep one allocation regardless of the number of handlers and filters.
        let backoff: Arc<[Strategy]> = backoff.into();
        for rule in &mut result {
            rule.retries = retries;
            rule.wait_budget = wait_budget;
            rule.backoff = backoff.clone();
        }
        return Ok(result);
    }
    fields_of(v, "ErrorRules")?;
    let mut backoff = Vec::new();
    if let Some(b) = v.get("backoffs") {
        let b = b.as_array().ok_or(ExecutionError::Configuration)?;
        if !backoff_count_ok(b.len()) {
            return Err(ExecutionError::Unsupported);
        }
        for strategy in b {
            backoff.push(backoff_strategy(strategy, config, is_secret)?);
        }
    }
    let backoff: Arc<[Strategy]> = backoff.into();
    let mut result = Vec::new();
    let retries = match v.get("max_retries") {
        None => DEFAULT_MAX_RETRIES,
        Some(Value::String(_)) => return Err(ExecutionError::Unsupported),
        Some(value) => value
            .as_u64()
            .and_then(|value| usize::try_from(value).ok())
            .ok_or(ExecutionError::Configuration)?,
    };
    if let Some(filters) = v.get("response_rules") {
        for f in filters.as_array().ok_or(ExecutionError::Configuration)? {
            fields_of(f, "ResponseRule")?;
            let codes = f
                .get("http_codes")
                .map(|codes| codes.as_array().ok_or(ExecutionError::Configuration))
                .transpose()?
                .map_or(&[][..], Vec::as_slice)
                .iter()
                .map(|c| {
                    c.as_u64()
                        .filter(|c| (100..=599).contains(c))
                        .map(|c| c as u16)
                        .ok_or(ExecutionError::Configuration)
                })
                .collect::<Result<Vec<_>>>()?;
            let action = string(f, "action")?;
            if let Some(message) = f.get("error_message") {
                let message = message.as_str().ok_or(ExecutionError::Configuration)?;
                // Inert: the text is never rendered, matched or emitted, so templates in
                // it are plain characters. It is still bounded and free of control bytes.
                if message.len() > 4096
                    || message
                        .chars()
                        .any(|c| c.is_control() && !matches!(c, '\n' | '\t'))
                {
                    return Err(ExecutionError::Unsupported);
                }
            }
            // It is used only to classify the error raised.
            if let Some(kind) = f.get("failure_type")
                && !matches!(
                    kind.as_str(),
                    Some("system_error" | "config_error" | "transient_error")
                )
            {
                return Err(ExecutionError::Unsupported);
            }
            let contains = match f.get("error_message_contains") {
                None => None,
                // An empty `error_message_contains` never matches.
                Some(Value::String(text)) if text.is_empty() => None,
                Some(Value::String(text)) if message_fragment_ok(text) => Some(text.clone()),
                Some(_) => return Err(ExecutionError::Unsupported),
            };
            let predicate = match f.get("predicate") {
                None => None,
                Some(Value::String(text)) if text.trim().is_empty() => None,
                Some(Value::String(text)) => Some(response_predicate(text)?),
                Some(_) => return Err(ExecutionError::Configuration),
            };
            if !matches!(
                action.as_str(),
                "SUCCESS"
                    | "FAIL"
                    | "RETRY"
                    | "RATE_LIMITED"
                    | "IGNORE"
                    | "RESET_PAGINATION"
                    | "REDUCE_PAGE_SIZE"
                    | "SPLIT_REQUEST_WINDOW"
                    | "REFRESH_TOKEN_THEN_RETRY"
            ) {
                return Err(ExecutionError::Unsupported);
            }
            // A filter with no status and no predicate matches
            // nothing: it never applies, so it is left out (its action was checked above).
            if codes.is_empty() && predicate.is_none() && contains.is_none() {
                continue;
            }
            result.push(Rule {
                codes,
                predicate,
                contains,
                action,
                failure_type: match f.get("failure_type").and_then(Value::as_str) {
                    Some("config_error") => Some(SourceHttpFailureCategory::ConfigError),
                    Some("transient_error") => Some(SourceHttpFailureCategory::TransientError),
                    Some("system_error") => Some(SourceHttpFailureCategory::SystemError),
                    _ => None,
                },
                backoff: backoff.clone(),
                retries,
                wait_budget: None,
                transport: false,
            });
        }
    }
    result.push(default_mapping_rule(backoff, retries));
    let wait_budget = match v.get("max_total_wait_seconds") {
        None => None,
        Some(value) => Some(
            value
                .as_u64()
                .filter(|seconds| (1..=MAX_WAIT_BUDGET_SECONDS).contains(seconds))
                .map(Duration::from_secs)
                .ok_or(ExecutionError::Configuration)?,
        ),
    };
    for rule in &mut result {
        rule.wait_budget = wait_budget;
    }
    Ok(result)
}

mod wait;

/// Backoff strategy and API budget tests.
#[cfg(test)]
#[path = "../../tests/unit/execution/retry/tests.rs"]
mod tests;
