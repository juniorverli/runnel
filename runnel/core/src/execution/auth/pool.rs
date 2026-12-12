//! Several credentials for one API (`runnel.ext.token_pool`).
//!
//! A pool names two or more config keys, each a secret reference, and the header that carries the
//! credential. Each request takes the next credential that is neither resting nor removed and
//! whose own rate budget has a call free. A credential that gets a rate-limit response rests until
//! its reset; one that gets an authentication failure is removed for the run and reported. The
//! pool holds the names of the config keys, never a value: a value is read from the run's config
//! when a request is sent, and goes into that request's header only.
use super::{AuthIssue, auth_header};
use crate::execution::budget::{ApiBudget, BudgetState, integer_header};
use crate::execution::request::{OptionField, header_value_ok};
use crate::execution::runner::Runner;
use crate::execution::{
    Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, RecordSink, Result,
};
use crate::extensions::Extension;
use serde_json::Value;
use std::time::Duration;

/// The fewest and most credentials of a pool.
const MIN_CREDENTIALS: usize = 2;
const MAX_CREDENTIALS: usize = 16;
/// How long a credential rests when the response names no reset, in seconds: the default and the
/// bounds of the declared value.
const DEFAULT_REST_SECONDS: u64 = 60;
const MAX_REST_SECONDS: u64 = 86_400;
/// A rest is never shorter than this, so a server that answers `Retry-After: 0` cannot make the
/// run spin.
const MIN_REST: Duration = Duration::from_secs(1);
/// The most waits one request takes for a credential to free up.
const MAX_ACQUIRE_ATTEMPTS: usize = 64;

/// A compiled pool declaration.
pub(in crate::execution) struct TokenPool {
    /// The declaration, shared by every stream that declares the same pool: its run state is one.
    pub(super) id: usize,
    option: OptionField,
    /// Text before the credential in the header value (`Bearer `).
    prefix: String,
    /// The config key of each credential. These are labels: they name a credential in a report.
    credentials: Vec<String>,
    default_rest: Duration,
}

impl TokenPool {
    /// The header the pool sets.
    pub(super) fn option(&self) -> OptionField {
        self.option.clone()
    }

    /// The pool as the declaration number `id` of the run.
    pub(super) fn with_id(mut self, id: usize) -> Self {
        self.id = id;
        self
    }
}

/// Check the pool declaration `node` (`CustomAuthenticator` with `class_name`
/// `runnel.ext.token_pool`) offline. Validation and the compiler both call it.
pub(in crate::execution) fn check(
    node: &Value,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<TokenPool, AuthIssue> {
    let object = node.as_object().ok_or(AuthIssue::TokenPoolUnsupported)?;
    if Extension::of(object) != Some(Extension::TokenPool)
        || object.keys().any(|key| {
            !matches!(key.as_str(), "type" | "class_name")
                && !Extension::TokenPool.fields().contains(&key.as_str())
        })
    {
        return Err(AuthIssue::TokenPoolUnsupported);
    }
    let tokens = node
        .get("credentials")
        .and_then(Value::as_array)
        .filter(|tokens| (MIN_CREDENTIALS..=MAX_CREDENTIALS).contains(&tokens.len()))
        .ok_or(AuthIssue::TokenPoolUnsupported)?;
    let mut credentials: Vec<String> = Vec::with_capacity(tokens.len());
    for token in tokens {
        let key = crate::expression::Template::parse(token.as_str().unwrap_or_default())
            .ok()
            .and_then(|template| template.sole_config_path())
            .filter(|key| is_secret(key))
            .ok_or(AuthIssue::Secret)?;
        // One credential twice would be one credential with two shares of the budget.
        if credentials.contains(&key) {
            return Err(AuthIssue::TokenPoolUnsupported);
        }
        credentials.push(key);
    }
    let name = match node.get("header") {
        None => "Authorization",
        Some(Value::String(name)) if !name.contains(['{', '}']) => name,
        Some(_) => return Err(AuthIssue::TokenPoolUnsupported),
    };
    let name = auth_header(name)?;
    let prefix = match node.get("prefix") {
        None => "Bearer ".to_owned(),
        Some(Value::String(text))
            if text.len() <= 64
                && text.chars().all(|c| c.is_ascii_graphic() || c == ' ')
                && !text.contains(['{', '}', '%']) =>
        {
            text.clone()
        }
        Some(_) => return Err(AuthIssue::TokenPoolUnsupported),
    };
    let default_rest = match node.get("default_rest_seconds") {
        None => DEFAULT_REST_SECONDS,
        Some(value) => value
            .as_u64()
            .filter(|seconds| (1..=MAX_REST_SECONDS).contains(seconds))
            .ok_or(AuthIssue::TokenPoolUnsupported)?,
    };
    Ok(TokenPool {
        id: 0,
        option: OptionField {
            header: true,
            name,
            ..Default::default()
        },
        prefix,
        credentials,
        default_rest: Duration::from_secs(default_rest),
    })
}

/// The run state of one pool: for each credential whether it rests, whether it is removed, and
/// its own rate budget.
pub(in crate::execution) struct PoolRun {
    entries: Vec<Entry>,
    /// Where the next request starts looking, so requests rotate.
    next: usize,
}

struct Entry {
    resting_until: Option<Duration>,
    removed: bool,
    budget: BudgetState,
}

/// What asking the pool for a credential gave.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::execution) enum Take {
    Granted(usize),
    /// Every credential that is left is resting or has no call free for this long.
    Wait(Duration),
    /// Every credential is removed.
    Exhausted,
}

impl PoolRun {
    pub(in crate::execution) fn new(
        credentials: usize,
        budget: Option<&ApiBudget>,
        start: Duration,
    ) -> Self {
        Self {
            entries: (0..credentials)
                .map(|_| Entry {
                    resting_until: None,
                    removed: false,
                    budget: BudgetState::new(budget, start),
                })
                .collect(),
            next: 0,
        }
    }

    /// Take a call from the next credential that can send `request` at `now`.
    pub(in crate::execution) fn take(
        &mut self,
        budget: Option<&ApiBudget>,
        request: &HttpRequest,
        now: Duration,
    ) -> Take {
        let count = self.entries.len();
        let mut soonest: Option<Duration> = None;
        for offset in 0..count {
            let index = (self.next + offset) % count;
            let entry = &mut self.entries[index];
            if entry.removed {
                continue;
            }
            let wait = match entry.resting_until {
                Some(until) if until > now => Some(until - now),
                _ => {
                    entry.resting_until = None;
                    entry.budget.try_acquire_call(budget, request, now)
                }
            };
            match wait {
                None => {
                    self.next = (index + 1) % count;
                    return Take::Granted(index);
                }
                Some(wait) => soonest = Some(soonest.map_or(wait, |other| other.min(wait))),
            }
        }
        soonest.map_or(Take::Exhausted, Take::Wait)
    }

    /// Rest credential `index` until `until`; a later rest never shortens an earlier one.
    pub(in crate::execution) fn rest(&mut self, index: usize, until: Duration) {
        if let Some(entry) = self.entries.get_mut(index) {
            entry.resting_until = Some(entry.resting_until.map_or(until, |at| at.max(until)));
        }
    }

    /// Remove credential `index` for the run. True when it was in the pool until now.
    pub(in crate::execution) fn remove(&mut self, index: usize) -> bool {
        self.entries
            .get_mut(index)
            .is_some_and(|entry| !std::mem::replace(&mut entry.removed, true))
    }

    /// Whether any credential is left.
    pub(in crate::execution) fn any_left(&self) -> bool {
        self.entries.iter().any(|entry| !entry.removed)
    }

    /// Apply the rate-limit headers of `response` to credential `index`'s own budget.
    pub(in crate::execution) fn update(
        &mut self,
        index: usize,
        budget: Option<&ApiBudget>,
        request: &HttpRequest,
        response: &HttpResponse,
        now: Duration,
        wall_millis: i64,
    ) {
        if let Some(entry) = self.entries.get_mut(index) {
            entry
                .budget
                .update_response(budget, request, response, now, wall_millis);
        }
    }
}

/// What a response means for the credential that sent the request.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::execution) enum Verdict {
    /// The credential is fine: carry on with the response.
    Keep,
    /// The credential was rate limited and rests; send the request again with another.
    Rested,
    /// The credential was refused and is out for the run; send the request again with another.
    Removed,
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Choose a credential for `request` and set it, waiting within the run's time for one to
    /// free up. Returns the credential's index, for [`pool_verdict`](Self::pool_verdict).
    pub(in crate::execution) fn acquire_pooled_call(
        &mut self,
        pool: &TokenPool,
        request: &mut HttpRequest,
    ) -> Result<usize> {
        for _ in 0..MAX_ACQUIRE_ATTEMPTS {
            self.before_effect()?;
            self.remaining()?;
            let now = self.clock.elapsed();
            let taken = {
                let mut pools = self.tokens.pools();
                let budget = self.plan.budget.as_ref();
                pools
                    .entry(pool.id)
                    .or_insert_with(|| PoolRun::new(pool.credentials.len(), budget, now))
                    .take(budget, request, now)
            };
            match taken {
                Take::Granted(index) => {
                    let value = crate::secret_paths::lookup(&self.config, &pool.credentials[index])
                        .ok_or(ExecutionError::Secret)
                        .and_then(crate::expression::scalar)?;
                    let value = format!("{}{value}", pool.prefix);
                    if !header_value_ok(&value) {
                        return Err(ExecutionError::UnsafeRequest);
                    }
                    super::set_credential(request, &pool.option, value)?;
                    return Ok(index);
                }
                Take::Exhausted => return Err(ExecutionError::TokenPoolExhausted),
                Take::Wait(wait) => {
                    if self.usage.requests() >= self.limits.requests {
                        return Err(ExecutionError::Budget);
                    }
                    if wait >= self.work_remaining()? {
                        return Err(ExecutionError::WaitExceedsBudget);
                    }
                    self.sleep_within_run(wait)?;
                }
            }
        }
        Err(ExecutionError::WaitExceedsBudget)
    }

    /// Apply a response's rate-limit headers to the credential that sent the request.
    pub(in crate::execution) fn update_pooled_budget(
        &mut self,
        pool: &TokenPool,
        index: usize,
        request: &HttpRequest,
        response: &HttpResponse,
    ) {
        let now = self.clock.elapsed();
        let wall = self.clock.now().timestamp_millis();
        if let Some(run) = self.tokens.pools().get_mut(&pool.id) {
            run.update(
                index,
                self.plan.budget.as_ref(),
                request,
                response,
                now,
                wall,
            );
        }
    }

    /// Decide what `response` means for credential `index` and record it: a rate-limit response
    /// rests the credential until its reset, an authentication failure removes it for the run.
    /// The report names the credential by its config key, never by its value.
    ///
    /// # Errors
    /// [`ExecutionError::TokenPoolExhausted`] when the failure removed the last credential.
    pub(in crate::execution) fn pool_verdict(
        &mut self,
        pool: &TokenPool,
        index: usize,
        stream: &str,
        response: &HttpResponse,
        rate_limited: bool,
    ) -> Result<Verdict> {
        let label = &pool.credentials[index];
        if response.status == 401 {
            let (newly, left) = {
                let mut pools = self.tokens.pools();
                let run = pools
                    .get_mut(&pool.id)
                    .ok_or(ExecutionError::Configuration)?;
                (run.remove(index), run.any_left())
            };
            if newly {
                self.report.credentials_removed.push(label.clone());
                if let Some(observer) = &self.plan.request_observer {
                    observer.credential_removed(stream, label);
                }
            }
            return if left {
                Ok(Verdict::Removed)
            } else {
                Err(ExecutionError::TokenPoolExhausted)
            };
        }
        if rate_limited || response.status == 429 {
            let now = self.clock.elapsed();
            let wait = self.rest_for(pool, response);
            if let Some(run) = self.tokens.pools().get_mut(&pool.id) {
                run.rest(index, now.saturating_add(wait));
            }
            self.report.credentials_rested += 1;
            if let Some(observer) = &self.plan.request_observer {
                observer.credential_rested(stream, label);
            }
            return Ok(Verdict::Rested);
        }
        Ok(Verdict::Keep)
    }

    /// How long a rate-limited credential rests: the response's `Retry-After` seconds, or the
    /// reset the `api_budget` reads, or the pool's default; never under a second.
    fn rest_for(&self, pool: &TokenPool, response: &HttpResponse) -> Duration {
        let named = integer_header(response, "retry-after")
            .map(Duration::from_secs)
            .or_else(|| {
                self.plan.budget.as_ref().and_then(|budget| {
                    budget.reset_in(response, self.clock.now().timestamp_millis())
                })
            });
        named
            .unwrap_or(pool.default_rest)
            .clamp(MIN_REST, Duration::from_secs(MAX_REST_SECONDS))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn request() -> HttpRequest {
        HttpRequest {
            url: "https://api.example.com/items".into(),
            method: crate::execution::HttpMethod::Get,
            headers: std::collections::BTreeMap::new(),
            body: None,
            json_rpc_id: None,
            transport: Default::default(),
        }
    }

    fn declaration(extra: Value) -> Value {
        let mut node = json!({
            "type": "CustomAuthenticator", "class_name": "runnel.ext.token_pool",
            "credentials": ["{{ config['token_a'] }}", "{{ config['token_b'] }}"]
        });
        for (key, value) in extra.as_object().unwrap() {
            node[key] = value.clone();
        }
        node
    }

    fn secret(key: &str) -> bool {
        key.starts_with("token_")
    }

    #[test]
    fn a_declaration_names_two_or_more_distinct_secret_references() {
        let pool = check(&declaration(json!({})), &secret).unwrap();
        assert_eq!(pool.credentials, ["token_a", "token_b"]);
        for bad in [
            json!({"credentials": ["{{ config['token_a'] }}"]}),
            json!({"credentials": ["{{ config['token_a'] }}", "{{ config['token_a'] }}"]}),
            json!({"header": "Host"}),
            json!({"prefix": "{{ config.x }}"}),
            json!({"default_rest_seconds": 0}),
            json!({"unknown": 1}),
        ] {
            assert!(check(&declaration(bad), &secret).is_err());
        }
        // A key that is not a secret reference is never a credential.
        let plain = declaration(
            json!({"credentials": ["{{ config['token_a'] }}", "{{ config['name'] }}"]}),
        );
        assert_eq!(check(&plain, &secret).err(), Some(AuthIssue::Secret));
    }

    #[test]
    fn requests_rotate_and_a_resting_or_removed_credential_is_skipped() {
        let mut run = PoolRun::new(3, None, Duration::ZERO);
        let now = Duration::from_secs(10);
        let taken: Vec<_> = (0..4).map(|_| run.take(None, &request(), now)).collect();
        assert_eq!(
            taken,
            [
                Take::Granted(0),
                Take::Granted(1),
                Take::Granted(2),
                Take::Granted(0)
            ]
        );
        run.rest(1, now + Duration::from_secs(30));
        assert!(run.remove(2));
        assert!(!run.remove(2));
        assert_eq!(run.take(None, &request(), now), Take::Granted(0));
        assert_eq!(run.take(None, &request(), now), Take::Granted(0));
        // Credential 0 is out too: the one left rests for 30 seconds.
        assert!(run.remove(0));
        assert_eq!(
            run.take(None, &request(), now),
            Take::Wait(Duration::from_secs(30))
        );
        assert_eq!(
            run.take(None, &request(), now + Duration::from_secs(30)),
            Take::Granted(1)
        );
        assert!(run.remove(1));
        assert!(!run.any_left());
        assert_eq!(run.take(None, &request(), now), Take::Exhausted);
    }
}
