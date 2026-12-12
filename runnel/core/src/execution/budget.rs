//! The source's `api_budget` (`HTTPAPIBudget`): call-rate policies that each
//! request is matched against in order. The first matching policy governs
//! the request; an unmatched request is unlimited. A request that would
//! exceed its window waits, through the run's clock, for the window to
//! free, but only when the wait fits the time left before the run deadline
//! (minus the reserved commit tail); otherwise the run fails before waiting.
//! After each response, the matched policy is updated from the declared
//! rate-limit headers and rate-limit status codes, as the CDK does.
//!
//! Stream requests (retries included) are governed; auth endpoint requests
//! are not, as in the CDK. Header values are never logged or reported.
//!
//! Validation ([`check_api_budget`]) and the compiler share [`api_budget`], so
//! both reach one verdict.
//!
//! A source that names a `budget_group` draws from windows shared with the other runs of the
//! process in that group ([`group`]) instead of windows of its own.
mod group;
pub(super) use group::budget_group;
pub(crate) use group::validate_budget_group;
pub use group::{BUDGET_GROUP_FIELD, BudgetGroups, MAX_GROUP_WAIT};

use super::cursor::duration;
use super::retry::{header_token, pattern, render_config};
use super::runner::Runner;
use super::{Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, RecordSink, Result};
use regex::Regex;
use serde_json::{Map, Value};
use std::{collections::BTreeMap, collections::VecDeque, time::Duration};

/// The most policies, matchers per policy, or entries in one matcher map.
const MAX_ITEMS: usize = 64;
/// The most rates one moving-window policy may declare.
const MAX_RATES: usize = 16;
/// The largest call limit or weight.
const MAX_CALLS: u64 = 1_000_000_000;
/// The shortest wait for a window to free, so a boundary never spins.
const MIN_WAIT: Duration = Duration::from_millis(1);
/// How many times one request waits for its window before failing.
const MAX_ACQUIRE_ATTEMPTS: usize = 8;
/// How many times one request of a group member waits: the group's other members may take the
/// call a window frees, so a member waits more often, within [`MAX_GROUP_WAIT`] in all.
const MAX_GROUP_ACQUIRE_ATTEMPTS: usize = 1024;
/// The latest epoch second a rate-limit reset header may name (9999-12-31).
const MAX_EPOCH_SECS: i64 = 253_402_300_799;
/// Reset header values below this (2001-09-09T01:46:40Z as an epoch) are
/// delta-seconds from now, as the IETF `RateLimit-Reset` draft and many
/// providers send them. The CDK reads every value as an epoch time.
const MIN_EPOCH_SECS: i64 = 1_000_000_000;

const BUDGET_FIELDS: &[&str] = &[
    "policies",
    "ratelimit_reset_header",
    "ratelimit_remaining_header",
    "status_codes_for_ratelimit_hit",
];
const MATCHER_FIELDS: &[&str] = &[
    "method",
    "url_base",
    "url_path_pattern",
    "params",
    "headers",
    "weight",
];

/// A compiled `HTTPAPIBudget`.
#[derive(Clone)]
pub(super) struct ApiBudget {
    policies: Vec<Policy>,
    reset_header: String,
    remaining_header: String,
    hit_codes: Vec<u16>,
}

#[derive(Clone)]
struct Policy {
    kind: Kind,
    /// No matcher matches every request, as in the CDK.
    matchers: Vec<Matcher>,
}

#[derive(Clone)]
enum Kind {
    Fixed { period: Duration, limit: u64 },
    Moving { rates: Vec<(u64, Duration)> },
    Unlimited,
}

#[derive(Clone)]
struct Matcher {
    /// A matcher field that names a template: the CDK reads the text as written, so it equals no
    /// request and the matcher matches nothing.
    never: bool,
    method: Option<String>,
    origin: Option<url::Origin>,
    path: Option<Regex>,
    params: Vec<(String, String)>,
    headers: Vec<(String, String)>,
    weight: u64,
}

/// Why an `api_budget` is outside the supported subset.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BudgetIssue {
    /// The budget's own fields or values.
    Unsupported,
    /// A policy's type, fields, limits, period, or rates.
    Policy,
    /// A request matcher's fields or values.
    Matcher,
    /// A `url_path_pattern` that does not compile within Runnel's limits.
    Regex,
    /// A template that reads more than non-secret config, or does not render
    /// to a positive integer.
    Template,
}

impl BudgetIssue {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::Unsupported => "RNL-API-BUDGET-UNSUPPORTED",
            Self::Policy => "RNL-API-BUDGET-POLICY-INVALID",
            Self::Matcher => "RNL-API-BUDGET-MATCHER-UNSUPPORTED",
            Self::Regex => "RNL-API-BUDGET-REGEX-INVALID",
            Self::Template => "RNL-API-BUDGET-TEMPLATE-UNSUPPORTED",
        }
    }

    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::Unsupported => {
                "api_budget must be an HTTPAPIBudget with at most 64 policies, RFC 9110 token names for ratelimit_reset_header and ratelimit_remaining_header, at most 64 HTTP status codes in status_codes_for_ratelimit_hit, and no other field."
            }
            Self::Policy => {
                "An API budget policy must be a FixedWindowCallRatePolicy (an ISO 8601 period of seconds, minutes, hours, or days, and a call_limit of 1 to 1000000000), a MovingWindowCallRatePolicy (1 to 16 rates, each a limit and an ISO 8601 interval), or an UnlimitedCallRatePolicy, with a matchers list and no other field; no matcher weight may exceed a limit."
            }
            Self::Matcher => {
                "An API budget request matcher may declare only a method token, a url_base that is an https origin (scheme and host, no path, query, userinfo, or fragment), a url_path_pattern, literal string params and headers, and a weight of 1 to 1000000000."
            }
            Self::Regex => {
                "An API budget url_path_pattern must compile with the Rust regex engine (no look-around or backreferences) within 512 bytes of pattern and Runnel's compiled size limit."
            }
            Self::Template => {
                "An API budget rate limit or matcher weight template may read only non-secret connection config (no clock, stream, or secret values) and must render to a positive integer."
            }
        }
    }
}

impl From<BudgetIssue> for ExecutionError {
    fn from(issue: BudgetIssue) -> Self {
        match issue {
            BudgetIssue::Unsupported | BudgetIssue::Matcher => Self::Unsupported,
            BudgetIssue::Policy | BudgetIssue::Regex => Self::Configuration,
            BudgetIssue::Template => Self::Template,
        }
    }
}

/// Compile an `HTTPAPIBudget` against the connection's non-secret config.
pub(super) fn api_budget(
    v: &Value,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<ApiBudget, BudgetIssue> {
    let object = v.as_object().ok_or(BudgetIssue::Unsupported)?;
    if object.get("type").and_then(Value::as_str) != Some("HTTPAPIBudget")
        || object
            .keys()
            .any(|key| key != "type" && !BUDGET_FIELDS.contains(&key.as_str()))
    {
        return Err(BudgetIssue::Unsupported);
    }
    let header = |key: &str, default: &str| -> std::result::Result<String, BudgetIssue> {
        match object.get(key) {
            None => Ok(default.to_owned()),
            Some(Value::String(name)) if header_token(name) => Ok(name.to_ascii_lowercase()),
            Some(_) => Err(BudgetIssue::Unsupported),
        }
    };
    let hit_codes = match object.get("status_codes_for_ratelimit_hit") {
        None => vec![429],
        Some(codes) => codes
            .as_array()
            .filter(|codes| codes.len() <= MAX_ITEMS)
            .ok_or(BudgetIssue::Unsupported)?
            .iter()
            .map(|code| {
                code.as_u64()
                    .filter(|code| (100..=599).contains(code))
                    .map(|code| code as u16)
                    .ok_or(BudgetIssue::Unsupported)
            })
            .collect::<std::result::Result<_, _>>()?,
    };
    let policies = object
        .get("policies")
        .and_then(Value::as_array)
        .filter(|policies| policies.len() <= MAX_ITEMS)
        .ok_or(BudgetIssue::Unsupported)?
        .iter()
        .map(|p| policy(p, config, is_secret))
        .collect::<std::result::Result<_, _>>()?;
    Ok(ApiBudget {
        policies,
        reset_header: header("ratelimit_reset_header", "ratelimit-reset")?,
        remaining_header: header("ratelimit_remaining_header", "ratelimit-remaining")?,
        hit_codes,
    })
}

/// Validation's view of [`api_budget`]: the same verdict, no plan.
pub(crate) fn check_api_budget(
    v: &Value,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<(), BudgetIssue> {
    api_budget(v, config, is_secret).map(|_| ())
}

fn policy(
    v: &Value,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<Policy, BudgetIssue> {
    let object = v.as_object().ok_or(BudgetIssue::Policy)?;
    let kind = object.get("type").and_then(Value::as_str);
    let allowed: &[&str] = match kind {
        Some("FixedWindowCallRatePolicy") => &["period", "call_limit", "matchers"],
        Some("MovingWindowCallRatePolicy") => &["rates", "matchers"],
        Some("UnlimitedCallRatePolicy") => &["matchers"],
        _ => return Err(BudgetIssue::Policy),
    };
    if object
        .keys()
        .any(|key| key != "type" && !allowed.contains(&key.as_str()))
    {
        return Err(BudgetIssue::Policy);
    }
    let matchers = object
        .get("matchers")
        .and_then(Value::as_array)
        .filter(|matchers| matchers.len() <= MAX_ITEMS)
        .ok_or(BudgetIssue::Policy)?
        .iter()
        .map(|m| matcher(m, config, is_secret))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let kind = match kind {
        Some("FixedWindowCallRatePolicy") => Kind::Fixed {
            period: interval(object.get("period"))?,
            limit: object
                .get("call_limit")
                .and_then(Value::as_u64)
                .filter(|limit| (1..=MAX_CALLS).contains(limit))
                .ok_or(BudgetIssue::Policy)?,
        },
        Some("MovingWindowCallRatePolicy") => Kind::Moving {
            rates: object
                .get("rates")
                .and_then(Value::as_array)
                .filter(|rates| (1..=MAX_RATES).contains(&rates.len()))
                .ok_or(BudgetIssue::Policy)?
                .iter()
                .map(|rate| {
                    let rate = rate.as_object().ok_or(BudgetIssue::Policy)?;
                    if rate
                        .keys()
                        .any(|key| !matches!(key.as_str(), "limit" | "interval"))
                    {
                        return Err(BudgetIssue::Policy);
                    }
                    let limit = rate.get("limit").ok_or(BudgetIssue::Policy)?;
                    Ok((
                        calls(limit, config, is_secret, BudgetIssue::Policy)?,
                        interval(rate.get("interval"))?,
                    ))
                })
                .collect::<std::result::Result<_, _>>()?,
        },
        _ => Kind::Unlimited,
    };
    let smallest = match &kind {
        Kind::Fixed { limit, .. } => *limit,
        Kind::Moving { rates } => rates.iter().map(|(limit, _)| *limit).min().unwrap_or(0),
        Kind::Unlimited => u64::MAX,
    };
    // A request heavier than a limit could never be sent.
    if matchers.iter().any(|m| m.weight > smallest) {
        return Err(BudgetIssue::Policy);
    }
    Ok(Policy { kind, matchers })
}

/// A positive ISO 8601 duration of seconds, minutes, hours, or days.
fn interval(v: Option<&Value>) -> std::result::Result<Duration, BudgetIssue> {
    v.and_then(Value::as_str)
        .filter(|text| !text.contains("{{"))
        .and_then(|text| duration(text, false).ok())
        .and_then(|d| d.to_std().ok())
        .filter(|d| !d.is_zero())
        .ok_or(BudgetIssue::Policy)
}

/// A call count of 1 to [`MAX_CALLS`]: a JSON integer, or a template that
/// renders one from non-secret config.
fn calls(
    v: &Value,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
    issue: BudgetIssue,
) -> std::result::Result<u64, BudgetIssue> {
    let count = match v {
        Value::Number(n) => n.as_u64().ok_or(issue)?,
        Value::String(text) => render_config(text, config, is_secret)
            .map(|text| text.trim().to_owned())
            .filter(|text| !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|text| text.parse().ok())
            .ok_or(BudgetIssue::Template)?,
        _ => return Err(issue),
    };
    if !(1..=MAX_CALLS).contains(&count) {
        return Err(issue);
    }
    Ok(count)
}

fn matcher(
    v: &Value,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<Matcher, BudgetIssue> {
    let object = v.as_object().ok_or(BudgetIssue::Matcher)?;
    // Real manifests name the component (`type: HttpRequestRegexMatcher`); nothing else
    // may stand in the `type` slot.
    if object
        .get("type")
        .is_some_and(|kind| kind.as_str() != Some("HttpRequestRegexMatcher"))
        || object
            .keys()
            .any(|key| key != "type" && !MATCHER_FIELDS.contains(&key.as_str()))
    {
        return Err(BudgetIssue::Matcher);
    }
    // Matcher fields are literal: the CDK does not interpolate them. A field that names a template
    // (for example `url_base: "https://{{ config['subdomain'] }}/api/"`) is therefore text that
    // equals no request: the matcher matches nothing, and the field is not read further.
    let never = std::cell::Cell::new(false);
    let templated = |text: &str| text.contains("{{") || text.contains("}}") || text.contains("{%");
    let literal = |key: &str| -> std::result::Result<Option<&str>, BudgetIssue> {
        match object.get(key) {
            None => Ok(None),
            Some(Value::String(s)) if templated(s) => {
                never.set(true);
                Ok(None)
            }
            Some(Value::String(s)) => Ok(Some(s)),
            Some(_) => Err(BudgetIssue::Matcher),
        }
    };
    let method = literal("method")?
        .map(|method| {
            header_token(method)
                .then(|| method.to_ascii_uppercase())
                .ok_or(BudgetIssue::Matcher)
        })
        .transpose()?;
    let origin = literal("url_base")?
        .map(|base| {
            let url = url::Url::parse(base).map_err(|_| BudgetIssue::Matcher)?;
            if !matches!(url.scheme(), "https" | "http")
                || url.host_str().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
                || url.path() != "/"
            {
                return Err(BudgetIssue::Matcher);
            }
            Ok(url.origin())
        })
        .transpose()?;
    let path = literal("url_path_pattern")?
        .map(|text| pattern(text).ok_or(BudgetIssue::Regex))
        .transpose()?;
    let map =
        |key: &str, header: bool| -> std::result::Result<Vec<(String, String)>, BudgetIssue> {
            let Some(entries) = object.get(key) else {
                return Ok(Vec::new());
            };
            let entries = entries
                .as_object()
                .filter(|entries| entries.len() <= MAX_ITEMS)
                .ok_or(BudgetIssue::Matcher)?;
            entries
                .iter()
                .map(|(name, value)| {
                    let value = value.as_str().ok_or(BudgetIssue::Matcher)?;
                    if templated(value) {
                        never.set(true);
                    }
                    if name.is_empty() || (header && !header_token(name)) {
                        return Err(BudgetIssue::Matcher);
                    }
                    let name = if header {
                        name.to_ascii_lowercase()
                    } else {
                        name.clone()
                    };
                    Ok((name, value.to_owned()))
                })
                .collect()
        };
    let params = map("params", false)?;
    let headers = map("headers", true)?;
    Ok(Matcher {
        never: never.get(),
        method,
        origin,
        path,
        params,
        headers,
        weight: object
            .get("weight")
            .map(|w| calls(w, config, is_secret, BudgetIssue::Matcher))
            .transpose()?
            .unwrap_or(1),
    })
}

impl Matcher {
    /// The CDK's `HttpRequestRegexMatcher`: every declared part must match.
    fn matches(&self, request: &HttpRequest) -> bool {
        if self.never {
            return false;
        }
        if self
            .method
            .as_deref()
            .is_some_and(|method| method != request.method.as_str())
        {
            return false;
        }
        let Ok(url) = url::Url::parse(&request.url) else {
            return false;
        };
        if self.origin.as_ref().is_some_and(|o| *o != url.origin()) {
            return false;
        }
        if self
            .path
            .as_ref()
            .is_some_and(|path| !path.is_match(url.path()))
        {
            return false;
        }
        if !self.params.is_empty() {
            // A repeated parameter keeps its last value, as Python's dict does.
            let query: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
            if self
                .params
                .iter()
                .any(|(name, value)| query.get(name) != Some(value))
            {
                return false;
            }
        }
        self.headers.iter().all(|(name, value)| {
            request
                .headers
                .iter()
                .any(|(k, v)| k.eq_ignore_ascii_case(name) && v == value)
        })
    }
}

impl ApiBudget {
    /// The first policy that matches `request`, and the request's weight.
    fn matching(&self, request: &HttpRequest) -> Option<(usize, u64)> {
        self.policies
            .iter()
            .enumerate()
            .find_map(|(index, policy)| {
                if policy.matchers.is_empty() {
                    return Some((index, 1));
                }
                policy
                    .matchers
                    .iter()
                    .find(|m| m.matches(request))
                    .map(|m| (index, m.weight))
            })
    }
}

/// Run-time state of each policy's window, on the run's monotonic clock, or the run's place in
/// the group whose windows it shares.
#[derive(Clone)]
pub(super) struct BudgetState {
    windows: Vec<Window>,
    group: Option<group::Member>,
}

#[derive(Clone)]
enum Window {
    Fixed {
        next_reset: Duration,
        calls: u64,
    },
    /// One call log per rate, so a rate-limit hit fills only its own window.
    Moving {
        calls: Vec<VecDeque<(Duration, u64)>>,
    },
    Unlimited,
}

impl BudgetState {
    /// Fresh windows for a run that starts at `start`; a fixed window first
    /// resets one period after it, as the CDK starts it at creation.
    pub(super) fn new(budget: Option<&ApiBudget>, start: Duration) -> Self {
        let windows = budget
            .into_iter()
            .flat_map(|b| &b.policies)
            .map(|policy| match &policy.kind {
                Kind::Fixed { period, .. } => Window::Fixed {
                    next_reset: start.saturating_add(*period),
                    calls: 0,
                },
                Kind::Moving { rates } => Window::Moving {
                    calls: vec![VecDeque::new(); rates.len()],
                },
                Kind::Unlimited => Window::Unlimited,
            })
            .collect();
        Self {
            windows,
            group: None,
        }
    }

    /// Whether this run shares its group's windows.
    pub(super) fn grouped(&self) -> bool {
        self.group.is_some()
    }

    /// How many times one request may wait for its window.
    pub(super) fn max_waits(&self) -> usize {
        if self.grouped() {
            MAX_GROUP_ACQUIRE_ATTEMPTS
        } else {
            MAX_ACQUIRE_ATTEMPTS
        }
    }

    /// The error a wait that cannot be taken ends the run with: the group's own when grouped.
    pub(super) fn wait_error(&self) -> ExecutionError {
        if self.grouped() {
            ExecutionError::BudgetGroupWaitExceeded
        } else {
            ExecutionError::WaitExceedsBudget
        }
    }

    /// Take a matching call or return the delay until its policy permits it.
    pub(super) fn try_acquire_call(
        &mut self,
        budget: Option<&ApiBudget>,
        request: &HttpRequest,
        now: Duration,
    ) -> Option<Duration> {
        let budget = budget?;
        if let Some(member) = &self.group {
            return member.try_acquire(budget, request, now);
        }
        let (index, weight) = budget.matching(request)?;
        let kind = &budget.policies[index].kind;
        self.windows[index].try_acquire(kind, now, weight).err()
    }

    /// Apply rate-limit headers to the policy governing this request.
    pub(super) fn update_response(
        &mut self,
        budget: Option<&ApiBudget>,
        request: &HttpRequest,
        response: &HttpResponse,
        now: Duration,
        wall_millis: i64,
    ) {
        let Some(budget) = budget else { return };
        let index = budget.matching(request).map(|(index, _)| index);
        if index.is_none() && self.group.is_none() {
            return;
        }
        let available = integer_header(response, &budget.remaining_header)
            .or_else(|| budget.hit_codes.contains(&response.status).then_some(0));
        let reset = budget
            .reset_in(response, wall_millis)
            .map(|wait| now.saturating_add(wait));
        if let Some(member) = &self.group {
            let wall = chrono::DateTime::from_timestamp_millis(wall_millis);
            member.update(budget, index, response, now, wall, (available, reset));
        } else if let Some(index) = index {
            self.windows[index].update(&budget.policies[index].kind, now, available, reset);
        }
    }
}

impl ApiBudget {
    /// How long until the reset the response's reset header names: epoch seconds, or
    /// delta-seconds below [`MIN_EPOCH_SECS`]. A missing, malformed or elapsed value is none.
    pub(super) fn reset_in(&self, response: &HttpResponse, wall_millis: i64) -> Option<Duration> {
        integer_header(response, &self.reset_header)
            .and_then(|value| i64::try_from(value).ok())
            .filter(|value| *value > 0 && *value <= MAX_EPOCH_SECS)
            .and_then(|value| {
                let millis = if value < MIN_EPOCH_SECS {
                    value.saturating_mul(1000)
                } else {
                    value.saturating_mul(1000).saturating_sub(wall_millis)
                };
                u64::try_from(millis)
                    .ok()
                    .filter(|millis| *millis > 0)
                    .map(Duration::from_millis)
            })
    }
}

/// Move a fixed window past `now` by whole periods, emptying it. A window
/// ends at its reset time: a call at that instant opens the next one.
fn roll(next_reset: &mut Duration, calls: &mut u64, period: Duration, now: Duration) {
    if *next_reset <= now {
        let periods = (now - *next_reset).as_nanos() / period.as_nanos() + 1;
        let next = next_reset
            .as_nanos()
            .saturating_add(period.as_nanos().saturating_mul(periods));
        *next_reset = Duration::from_nanos(u64::try_from(next).unwrap_or(u64::MAX));
        *calls = 0;
    }
}

/// The calls a moving window holds within `interval` before `now`.
fn used(calls: &VecDeque<(Duration, u64)>, now: Duration, interval: Duration) -> u64 {
    calls
        .iter()
        .filter(|(at, _)| now.checked_sub(interval).is_none_or(|start| *at > start))
        .map(|(_, weight)| weight)
        .sum()
}

impl Window {
    /// Take `weight` calls at `now`, or return how long until they fit.
    fn try_acquire(
        &mut self,
        kind: &Kind,
        now: Duration,
        weight: u64,
    ) -> std::result::Result<(), Duration> {
        match (self, kind) {
            (Self::Fixed { next_reset, calls }, Kind::Fixed { period, limit }) => {
                roll(next_reset, calls, *period, now);
                if calls.saturating_add(weight) > *limit {
                    return Err(next_reset.saturating_sub(now).max(MIN_WAIT));
                }
                *calls += weight;
                Ok(())
            }
            (Self::Moving { calls: logs }, Kind::Moving { rates }) => {
                let mut wait = Duration::ZERO;
                for (calls, (limit, interval)) in logs.iter_mut().zip(rates) {
                    while calls
                        .front()
                        .is_some_and(|(at, _)| now.checked_sub(*interval).is_some_and(|s| *at <= s))
                    {
                        calls.pop_front();
                    }
                    let used = used(calls, now, *interval);
                    if used.saturating_add(weight) <= *limit {
                        continue;
                    }
                    // Wait until enough of the oldest calls leave the window.
                    let mut excess = used.saturating_add(weight) - limit;
                    for (at, call) in calls
                        .iter()
                        .filter(|(at, _)| now.checked_sub(*interval).is_none_or(|s| *at > s))
                    {
                        if *call >= excess {
                            wait = wait.max(at.saturating_add(*interval).saturating_sub(now));
                            break;
                        }
                        excess -= call;
                    }
                    wait = wait.max(MIN_WAIT);
                }
                if !wait.is_zero() {
                    return Err(wait);
                }
                for calls in logs {
                    calls.push_back((now, weight));
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Adjust the window to the server's view, as the CDK's policies do.
    fn update(
        &mut self,
        kind: &Kind,
        now: Duration,
        available: Option<u64>,
        reset: Option<Duration>,
    ) {
        match (self, kind) {
            (Self::Fixed { next_reset, calls }, Kind::Fixed { period, limit }) => {
                roll(next_reset, calls, *period, now);
                if let Some(available) = available
                    && limit.saturating_sub(*calls) > available
                {
                    *calls = limit - available;
                }
                // A reset that is not in the future never empties the
                // window: it keeps its own period instead.
                if let Some(reset) = reset.filter(|reset| *reset > now) {
                    *next_reset = reset;
                }
            }
            // The CDK syncs a moving window only from an exhausted count
            // without a reset time. The hit is charged to the shortest rate,
            // in its own log: the least wait that honours it. Longer rates
            // keep their own counts, so one 429 never blocks a day-long window.
            (Self::Moving { calls: logs }, Kind::Moving { rates })
                if available == Some(0) && reset.is_none() =>
            {
                let shortest = rates
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, (_, interval))| *interval)
                    .map(|(index, _)| index);
                if let Some(index) = shortest {
                    let (limit, interval) = rates[index];
                    let calls = &mut logs[index];
                    let missing = limit.saturating_sub(used(calls, now, interval));
                    if missing > 0 {
                        calls.push_back((now, missing));
                    }
                }
            }
            _ => {}
        }
    }
}

/// A rate-limit header holding a non-negative integer, as the CDK's `int()`
/// reads it. A malformed value is ignored.
pub(super) fn integer_header(response: &HttpResponse, name: &str) -> Option<u64> {
    let value = response.headers.get(name)?.trim();
    if value.is_empty() || value.len() > 20 || !value.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    value.parse().ok()
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Take a call for `request` from its policy, waiting for the window to
    /// free within the time left before the run deadline (minus the reserved
    /// commit tail), sleeping in slices that observe cancellation and renew
    /// the lease. A stale cached credential returns before granting a call, so
    /// its caller can release response capacity before fetching another token.
    pub(super) fn acquire_call(
        &mut self,
        request: &mut HttpRequest,
        auth: Option<&super::auth::Authenticator>,
    ) -> Result<super::auth::CachedAuthorization> {
        let budget = self.plan.budget.as_ref();
        let (grouped, wait_error, attempts) = {
            let state = self
                .budget
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (state.grouped(), state.wait_error(), state.max_waits())
        };
        let mut waited = Duration::ZERO;
        for _ in 0..attempts {
            self.before_effect()?;
            self.remaining()?;
            let authorization = self.try_authorize_cached(auth, request)?;
            if matches!(
                authorization,
                super::auth::CachedAuthorization::RefreshRequired
            ) {
                return Ok(authorization);
            }
            let now = self.clock.elapsed();
            let wait = self
                .budget
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .try_acquire_call(budget, request, now);
            let Some(wait) = wait else {
                if let (Some(observer), Some(group)) =
                    (&self.plan.request_observer, self.plan.budget_group())
                {
                    observer.budget_group_request(group);
                }
                return Ok(authorization);
            };
            if self.usage.requests() >= self.limits.requests {
                return Err(ExecutionError::Budget);
            }
            if grouped && waited.saturating_add(wait) > MAX_GROUP_WAIT {
                return Err(wait_error);
            }
            if wait >= self.work_remaining()? {
                return Err(wait_error);
            }
            self.sleep_within_run(wait)?;
            waited = waited.saturating_add(wait);
            if let (Some(observer), Some(group)) =
                (&self.plan.request_observer, self.plan.budget_group())
            {
                observer.budget_group_waited(group, wait);
            }
        }
        Err(wait_error)
    }

    /// Update the policy `request` matched from its response: the remaining
    /// calls (or zero after a rate-limit status) and the reset time: epoch
    /// seconds, or delta-seconds below [`MIN_EPOCH_SECS`].
    pub(super) fn update_budget(&mut self, request: &HttpRequest, response: &HttpResponse) {
        self.budget
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .update_response(
                self.plan.budget.as_ref(),
                request,
                response,
                self.clock.elapsed(),
                self.clock.now().timestamp_millis(),
            );
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/budget/tests.rs"]
mod tests;
