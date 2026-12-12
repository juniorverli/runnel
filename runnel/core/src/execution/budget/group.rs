//! Budget groups: one `api_budget` window shared by every run of a process that names the same
//! `budget_group`, for connections that spend one provider allowance (one OAuth client, one API
//! key). A run without a group keeps windows of its own, as before.
//!
//! - **One window.** The members draw from the group's windows, so two runs in one process never
//!   pass the group's limit together. The first member fixes the limits; a member whose
//!   `api_budget` declares other limits is refused before it sends a request.
//! - **One pause.** A `429` with `Retry-After` on any member pauses every member for the stated
//!   time.
//! - **A bounded wait.** A request waits for the group; when the wait would pass
//!   [`MAX_GROUP_WAIT`] or the run's deadline, the run fails with
//!   `RNL-EXECUTION-BUDGET-GROUP-WAIT-EXCEEDED` before waiting.
//!
//! The group's clock is wall time since the Unix epoch, taken once per run and then carried on
//! the run's monotonic clock, so members with clocks of their own agree on one time line. A
//! group is shared within one process only: separate processes (two deployed services, or a run
//! child of `runnel serve`) each hold their own group and need their share of the provider's
//! limit set by hand.
use super::{ApiBudget, BudgetState, Kind, Window};
use crate::diagnostics::{Diagnostic, diagnostic};
use crate::execution::{ExecutionError, ExecutionPlan, HttpResponse, Result};
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::Duration;

/// The source document field (and legacy connection field) that names a run's group.
pub const BUDGET_GROUP_FIELD: &str = "budget_group";
/// The longest one request waits for its group, a pause included, before the run fails.
pub const MAX_GROUP_WAIT: Duration = Duration::from_secs(300);
/// The longest pause one `Retry-After` may set: a larger value still pauses the group this long.
const MAX_GROUP_PAUSE: Duration = Duration::from_secs(3_600);
/// The most groups one process holds; a run naming one more is refused.
const MAX_GROUPS: usize = 64;
/// The longest group name, in bytes.
const MAX_NAME_BYTES: usize = 64;
/// The status that pauses a whole group.
const TOO_MANY_REQUESTS: u16 = 429;

/// The groups of one process, by name. A group lives as long as its registry, so runs that follow
/// one another within a window still share it.
#[derive(Default)]
pub struct BudgetGroups {
    groups: Mutex<BTreeMap<String, Arc<BudgetGroup>>>,
}

static PROCESS_GROUPS: LazyLock<Arc<BudgetGroups>> =
    LazyLock::new(|| Arc::new(BudgetGroups::default()));

impl BudgetGroups {
    /// An empty registry, for a host that keeps groups apart from the process's own.
    pub fn new() -> Self {
        Self::default()
    }

    /// The registry every plan uses unless it was given another.
    pub fn process() -> Arc<Self> {
        Arc::clone(&PROCESS_GROUPS)
    }

    /// Join `name` with `budget`'s limits at group time `now`, creating the group on first use.
    fn join(&self, name: &str, budget: &ApiBudget, now: Duration) -> Result<Arc<BudgetGroup>> {
        let limits = limits_of(budget);
        let mut groups = self.groups.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(group) = groups.get(name) {
            if group.limits != limits {
                return Err(ExecutionError::BudgetGroupMismatch);
            }
            return Ok(Arc::clone(group));
        }
        if groups.len() >= MAX_GROUPS {
            return Err(ExecutionError::Budget);
        }
        let group = Arc::new(BudgetGroup {
            limits,
            state: Mutex::new(GroupState {
                windows: BudgetState::new(Some(budget), now).windows,
                paused_until: Duration::ZERO,
            }),
        });
        groups.insert(name.to_owned(), Arc::clone(&group));
        Ok(group)
    }
}

/// The limits a member declares: each policy's kind and numbers, without its matchers.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Limit {
    Fixed(Duration, u64),
    Moving(Vec<(u64, Duration)>),
    Unlimited,
}

fn limits_of(budget: &ApiBudget) -> Vec<Limit> {
    budget
        .policies
        .iter()
        .map(|policy| match &policy.kind {
            Kind::Fixed { period, limit } => Limit::Fixed(*period, *limit),
            Kind::Moving { rates } => Limit::Moving(rates.clone()),
            Kind::Unlimited => Limit::Unlimited,
        })
        .collect()
}

pub(crate) struct BudgetGroup {
    limits: Vec<Limit>,
    state: Mutex<GroupState>,
}

struct GroupState {
    /// One window per policy, in the members' (equal) policy order.
    windows: Vec<Window>,
    /// No member sends before this group time.
    paused_until: Duration,
}

/// A run's place in its group: the group, and what turns the run's monotonic clock into group
/// time.
#[derive(Clone)]
pub(in crate::execution) struct Member {
    group: Arc<BudgetGroup>,
    offset: Duration,
}

impl Member {
    pub(super) fn try_acquire(
        &self,
        budget: &ApiBudget,
        request: &crate::execution::HttpRequest,
        now: Duration,
    ) -> Option<Duration> {
        let now = now.saturating_add(self.offset);
        let mut state = self.lock();
        if now < state.paused_until {
            return Some(state.paused_until - now);
        }
        let (index, weight) = budget.matching(request)?;
        state.windows[index]
            .try_acquire(&budget.policies[index].kind, now, weight)
            .err()
    }

    /// Apply one response: a `429` with `Retry-After` pauses the group, then the governing
    /// policy's window follows the declared rate-limit headers, as a run's own window does.
    pub(super) fn update(
        &self,
        budget: &ApiBudget,
        index: Option<usize>,
        response: &HttpResponse,
        now: Duration,
        wall: Option<DateTime<Utc>>,
        server: (Option<u64>, Option<Duration>),
    ) {
        let now = now.saturating_add(self.offset);
        let mut state = self.lock();
        if response.status == TOO_MANY_REQUESTS
            && let Some(seconds) =
                wall.and_then(|wall| crate::execution::retry::retry_after_seconds(response, wall))
            && let Ok(pause) = Duration::try_from_secs_f64(seconds)
        {
            let until = now.saturating_add(pause.min(MAX_GROUP_PAUSE));
            state.paused_until = state.paused_until.max(until);
        }
        if let Some(index) = index {
            let (available, reset) = server;
            let reset = reset.map(|reset| reset.saturating_add(self.offset));
            state.windows[index].update(&budget.policies[index].kind, now, available, reset);
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, GroupState> {
        self.group
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// Wall time since the Unix epoch; an instant before it counts as the epoch.
fn since_epoch(now: DateTime<Utc>) -> Duration {
    u64::try_from(now.timestamp_millis())
        .map(Duration::from_millis)
        .unwrap_or_default()
}

impl ExecutionPlan {
    /// The `api_budget` windows of a run that starts at `start` on its monotonic clock and at
    /// `now` on the wall: its own, or its group's.
    pub(in crate::execution) fn budget_state(
        &self,
        start: Duration,
        now: DateTime<Utc>,
    ) -> Result<BudgetState> {
        let Some(name) = &self.budget_group else {
            return Ok(BudgetState::new(self.budget.as_ref(), start));
        };
        let budget = self.budget.as_ref().ok_or(ExecutionError::Configuration)?;
        let offset = since_epoch(now).saturating_sub(start);
        let registry = self
            .budget_groups
            .clone()
            .unwrap_or_else(BudgetGroups::process);
        let group = registry.join(name, budget, start.saturating_add(offset))?;
        Ok(BudgetState {
            windows: Vec::new(),
            group: Some(Member { group, offset }),
        })
    }

    /// Draw this plan's grouped runs from `groups` instead of the process's registry.
    pub fn share_budget_groups(&mut self, groups: Arc<BudgetGroups>) {
        self.budget_groups = Some(groups);
    }

    /// The `budget_group` this plan's runs share, when the source names one.
    pub fn budget_group(&self) -> Option<&str> {
        self.budget_group.as_deref()
    }

    /// Whether this plan's `api_budget` declares the limits `other`'s does: the same policies, in
    /// the same order, with the same numbers. Two members of one group must agree, or the second
    /// to run is refused with `RNL-EXECUTION-BUDGET-GROUP-MISMATCH`; a host that knows its plans in
    /// advance checks this before any run.
    pub fn budget_limits_match(&self, other: &ExecutionPlan) -> bool {
        match (&self.budget, &other.budget) {
            (Some(own), Some(theirs)) => limits_of(own) == limits_of(theirs),
            (None, None) => true,
            _ => false,
        }
    }
}

/// Whether `name` is a group name: a lowercase letter, then lowercase letters, digits, hyphens or
/// underscores, at most [`MAX_NAME_BYTES`] bytes.
fn valid_name(name: &str) -> bool {
    name.len() <= MAX_NAME_BYTES
        && name.bytes().next().is_some_and(|b| b.is_ascii_lowercase())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'))
}

/// The compiler's reading of `budget_group`: a valid name on a source with an `api_budget`.
pub(in crate::execution) fn budget_group(
    connection: &Value,
    budget: Option<&ApiBudget>,
) -> Result<Option<String>> {
    match connection.get(BUDGET_GROUP_FIELD) {
        None => Ok(None),
        Some(Value::String(name)) if valid_name(name) && budget.is_some() => Ok(Some(name.clone())),
        Some(_) => Err(ExecutionError::Configuration),
    }
}

/// Validation's reading of `budget_group`, with a diagnostic for each way it is wrong.
pub(crate) fn validate_budget_group(
    source: &Value,
    connection: &Value,
    errors: &mut Vec<Diagnostic>,
) {
    let Some(field) = connection.get(BUDGET_GROUP_FIELD) else {
        return;
    };
    if !field.as_str().is_some_and(valid_name) {
        errors.push(diagnostic(
            "RNL-SOURCE-BUDGET-GROUP-INVALID",
            "source",
            "/budget_group",
            "budget_group must be a lowercase letter, then lowercase letters, digits, hyphens or underscores, at most 64 bytes.",
        ));
    } else if source.get("api_budget").is_none() {
        errors.push(diagnostic(
            "RNL-SOURCE-BUDGET-GROUP-WITHOUT-BUDGET",
            "source",
            "/budget_group",
            "budget_group needs a manifest that declares an api_budget: the group shares that budget's window.",
        ));
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/budget/group_tests.rs"]
mod tests;
