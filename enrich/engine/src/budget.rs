//! Runnel Enrich's token limits. The executor checks them in a fixed order before each call, per call (the
//! item's input, in the executor), then per Pipeline stage (`budget.max_tokens`), then global
//! (`RUNNEL_TOKEN_LIMIT`, through [`GlobalTokens`]), and a refusal names the level that stopped it.
//!
//! The executor reserves what a call may cost before it makes the call, so a limit stops the run
//! before the call that would pass it, and settles the reservation against what the call really
//! cost. Tokens are input plus output, as the provider bills them. USD figures are for reports
//! only: no limit is stated in USD.

use crate::block::{BudgetConfig, LimitsConfig, Period, Pricing};
use crate::cache::{CacheKey, CachedResult, ResultCache};
use crate::executor::StopReason;
use crate::model::{Charge, TokenCount};

/// Persists the billed usage of provider attempts as they complete.
pub trait SpendRecorder: Sync {
    fn record(&self, charge: Charge) -> Result<(), String>;

    /// Checkpoints the charge and any accepted answer. A store can commit both in one group.
    fn record_with_results(
        &self,
        charge: Charge,
        cache: &dyn ResultCache,
        entries: &[(CacheKey, CachedResult)],
    ) -> Result<(), StopReason> {
        let cached = cache.put_many(entries);
        self.record(charge).map_err(StopReason::Spend)?;
        cached.map_err(|error| StopReason::Cache(error.0))
    }
}

/// The installation's total of tokens, shared by every Pipeline of one installation. The
/// implementation lives where the ledger does (`runnel-enrich-cli`); the executor only asks it.
pub trait GlobalTokens: Send + Sync + std::fmt::Debug {
    /// Adds `tokens` to what this invocation has reserved in the ledger, then reads the
    /// installation's total. When the total would pass the limit the reservation is taken back and
    /// the refusal says by how much.
    fn reserve(&self, tokens: u64) -> Result<(), GlobalError>;

    /// Moves `reserved` tokens from the reservation to `used`, the tokens the call really cost
    /// (zero when it cost nothing).
    fn settle(&self, reserved: u64, used: u64) -> Result<(), String>;

    /// Reads the installation's total and says whether `tokens` more would pass the limit. Nothing
    /// is reserved: a batch job is checked once, when it is submitted.
    fn check(&self, tokens: u64) -> Result<(), GlobalError>;

    /// Adds `used` tokens, what a batch job cost, when its results are collected.
    fn record(&self, used: u64) -> Result<(), String>;

    /// Holds `tokens`, the upper bound of the batch job `job`, against the installation's total
    /// before the job is sent: the hold is written first and the total read after it, so two jobs
    /// submitted at the same moment see one another's and together cannot pass the limit. The hold
    /// is its own entry, keyed by the job, so the invocation that settles it need not be the one that
    /// made it. Returns the handle ([`Self::settle_job`] takes it back); `Over` and `Unreachable` leave
    /// nothing held.
    ///
    /// The default checks the total without holding anything, which is what a ledger that keeps no
    /// per-job entries can do.
    fn reserve_job(&self, _job: &str, tokens: u64) -> Result<String, GlobalError> {
        self.check(tokens).map(|()| String::new())
    }

    /// Ends the hold of `job`: the hold becomes the `used` tokens the job really cost, zero when it
    /// cost nothing that can be read. `used` is the job's whole figure, not an increment, so a second
    /// settlement of the same job leaves the ledger as it was.
    ///
    /// The default adds `used` to the invocation's own record, as [`Self::record`] does.
    fn settle_job(&self, _job: &str, _handle: &str, used: u64) -> Result<(), String> {
        self.record(used)
    }
}

/// Why the global total did not let a call through.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GlobalError {
    /// The call would pass the limit.
    Over(LimitReached),
    /// The ledger could not be read or written, so no call may be made.
    Unreachable(String),
}

/// The level of a total that stopped a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Level {
    /// The stage's `budget.max_tokens`.
    Pipeline,
    /// The installation's `RUNNEL_TOKEN_LIMIT`.
    Global,
}

impl Level {
    pub fn name(self) -> &'static str {
        match self {
            Self::Pipeline => "pipeline",
            Self::Global => "global",
        }
    }
}

/// A total that the next call would pass: what the person needs to read to act.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LimitReached {
    pub level: Level,
    /// The key to change: `enrich.budget.max_tokens` (the stage's `budget.max_tokens`, held at
    /// `enrich.<stage>.budget.max_tokens`) or `RUNNEL_TOKEN_LIMIT`.
    pub key: String,
    /// The pointer into the Pipeline document of a stage's key; empty for the global limit.
    pub pointer: String,
    /// Tokens used in the period, or in all when there is none.
    pub used: u64,
    pub limit: u64,
    /// What the refused call may cost at most: its input plus the most output.
    pub needed: u64,
    pub period: Option<Period>,
    /// Where the global ledger lives; empty for a stage's limit.
    pub ledger: String,
}

impl LimitReached {
    pub fn remaining(&self) -> u64 {
        self.limit.saturating_sub(self.used)
    }
}

/// What a call may cost at most: the input it will send and the most output it may return.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct Estimate {
    pub usd: f64,
    pub tokens: u64,
}

impl Estimate {
    pub(crate) fn actual(charge: Charge) -> Self {
        Self {
            usd: charge.cost_usd,
            tokens: charge
                .usage
                .input_tokens
                .saturating_add(charge.usage.billed_output_tokens().unwrap_or(0)),
        }
    }

    /// The worst case of a call with `input` tokens (of which `input.audio_tokens` are audio) and at
    /// most `max_output_tokens` of output, at `pricing`. Without prices the USD figure is zero.
    pub(crate) fn of(input: TokenCount, max_output_tokens: u64, pricing: Option<&Pricing>) -> Self {
        let text = input.total_tokens.saturating_sub(input.audio_tokens);
        let usd = pricing.map_or(0.0, |price| {
            (text as f64 * price.input_text
                + input.audio_tokens as f64 * price.input_audio
                + max_output_tokens as f64 * price.output)
                / 1_000_000.0
        });
        Self {
            usd,
            tokens: input.total_tokens.saturating_add(max_output_tokens),
        }
    }
}

/// What stopped a reservation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// The run would make one call more than `limits.max_calls_per_run` allows.
    Calls(u64),
    Limit(LimitReached),
}

/// What the stage has spent and what is reserved for the calls in flight.
#[derive(Debug)]
pub(crate) struct Spend {
    max_tokens: Option<u64>,
    period: Option<Period>,
    max_calls: Option<u64>,
    /// The pointer of the stage in the Pipeline document: `/enrich` today. A stage id goes in it
    /// when stages exist, and the key shown to the person follows.
    pointer: String,
    spent_tokens: u64,
    reserved_tokens: u64,
    /// What earlier attempts of the same period paid, and what open batch jobs may still cost.
    prior_tokens: u64,
    /// Generation attempts in this run, including retries and calls from previous tables.
    calls: u64,
}

/// The key of `pointer`'s `budget.max_tokens`, as the person writes it in a message.
pub(crate) fn dotted_key(pointer: &str, leaf: &str) -> String {
    let base = pointer.trim_matches('/').replace('/', ".");
    format!("{base}.{leaf}")
}

impl Spend {
    /// `prior_tokens` is what earlier attempts of the period paid.
    pub(crate) fn new(
        budget: Option<&BudgetConfig>,
        limits: Option<&LimitsConfig>,
        pointer: &str,
        prior_tokens: u64,
        calls: u64,
    ) -> Self {
        Self {
            max_tokens: budget.and_then(|b| b.max_tokens),
            period: budget.and_then(|b| b.period),
            max_calls: limits.and_then(|l| l.max_calls_per_run),
            pointer: pointer.to_owned(),
            spent_tokens: 0,
            reserved_tokens: 0,
            prior_tokens,
            calls,
        }
    }

    /// Tokens used so far in the period: earlier attempts, this run's paid calls and its open
    /// reservations.
    pub(crate) fn used(&self) -> u64 {
        self.prior_tokens
            .saturating_add(self.spent_tokens)
            .saturating_add(self.reserved_tokens)
    }

    /// Reserves `estimate`, or says which limit it would pass.
    pub(crate) fn reserve(&mut self, estimate: Estimate) -> Result<(), Refused> {
        if self.max_calls.is_some_and(|cap| self.calls >= cap) {
            return Err(Refused::Calls(self.max_calls.unwrap_or_default()));
        }
        if let Some(limit) = self.max_tokens
            && self.used().saturating_add(estimate.tokens) > limit
        {
            return Err(Refused::Limit(LimitReached {
                level: Level::Pipeline,
                key: dotted_key(&self.pointer, "budget.max_tokens"),
                pointer: format!("{}/budget/max_tokens", self.pointer),
                used: self.used(),
                limit,
                needed: estimate.tokens,
                period: self.period,
                ledger: String::new(),
            }));
        }
        self.reserved_tokens = self.reserved_tokens.saturating_add(estimate.tokens);
        self.calls += 1;
        Ok(())
    }

    /// Ends a reservation. `actual` is what the call cost, or `None` when it cost nothing.
    pub(crate) fn settle(&mut self, estimate: Estimate, actual: Option<Estimate>) {
        self.reserved_tokens = self.reserved_tokens.saturating_sub(estimate.tokens);
        if let Some(actual) = actual {
            self.spent_tokens = self.spent_tokens.saturating_add(actual.tokens);
        }
    }

    /// Takes a reservation back: the call was never made.
    pub(crate) fn release(&mut self, estimate: Estimate) {
        self.settle(estimate, None);
        self.calls = self.calls.saturating_sub(1);
    }
}

/// Why a call of a [`Meter`] was refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MeterStop {
    /// The call's input or output passes a per-call limit; `key` is the key to change.
    Call { key: String, used: u64, limit: u64 },
    /// The stage or the installation total would be passed.
    Limit(LimitReached),
    /// The installation's ledger cannot be read or written.
    Ledger(String),
}

/// The three limits for a caller that is not the executor and makes its own calls one at a time (the
/// taxonomy proposal): the same order as the executor, per call, per stage, then global, with the
/// same reservation of a call's worst case before it is made.
pub struct Meter {
    budget: Option<BudgetConfig>,
    pointer: String,
    spend: std::sync::Mutex<Spend>,
    global: Option<std::sync::Arc<dyn GlobalTokens>>,
}

impl Meter {
    /// `prior_tokens` is what the stage has used in the current period.
    pub fn new(
        budget: Option<&BudgetConfig>,
        pointer: &str,
        prior_tokens: u64,
        global: Option<std::sync::Arc<dyn GlobalTokens>>,
    ) -> Self {
        Self {
            budget: budget.cloned(),
            pointer: pointer.to_owned(),
            spend: std::sync::Mutex::new(Spend::new(budget, None, pointer, prior_tokens, 0)),
            global,
        }
    }

    fn spend(&self) -> std::sync::MutexGuard<'_, Spend> {
        self.spend
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Reserves a call of `input_tokens` that may return `max_output_tokens`. Returns the tokens
    /// reserved, to give back to [`Self::settle`].
    ///
    /// # Errors
    /// The limit that refuses the call. Nothing stays reserved then.
    pub fn reserve(&self, input_tokens: u64, max_output_tokens: u64) -> Result<u64, MeterStop> {
        if let Some(limit) = self
            .budget
            .as_ref()
            .and_then(|b| b.max_input_tokens_per_item)
            && input_tokens > limit
        {
            return Err(MeterStop::Call {
                key: dotted_key(&self.pointer, "budget.max_input_tokens_per_item"),
                used: input_tokens,
                limit,
            });
        }
        if let Some(limit) = self
            .budget
            .as_ref()
            .and_then(|b| b.max_output_tokens_per_item)
            && max_output_tokens > limit
        {
            return Err(MeterStop::Call {
                key: dotted_key(&self.pointer, "budget.max_output_tokens_per_item"),
                used: max_output_tokens,
                limit,
            });
        }
        let estimate = Estimate {
            usd: 0.0,
            tokens: input_tokens.saturating_add(max_output_tokens),
        };
        self.spend()
            .reserve(estimate)
            .map_err(|refused| match refused {
                Refused::Limit(reached) => MeterStop::Limit(reached),
                Refused::Calls(_) => unreachable!("a meter sets no call cap"),
            })?;
        if let Some(global) = &self.global
            && let Err(error) = global.reserve(estimate.tokens)
        {
            self.spend().release(estimate);
            return Err(match error {
                GlobalError::Over(reached) => MeterStop::Limit(reached),
                GlobalError::Unreachable(message) => MeterStop::Ledger(message),
            });
        }
        Ok(estimate.tokens)
    }

    /// Ends a reservation: `used` is what the call cost, zero when it cost nothing.
    ///
    /// # Errors
    /// The ledger cannot record it.
    pub fn settle(&self, reserved: u64, used: u64) -> Result<(), String> {
        let estimate = Estimate {
            usd: 0.0,
            tokens: reserved,
        };
        self.spend().settle(
            estimate,
            Some(Estimate {
                usd: 0.0,
                tokens: used,
            }),
        );
        match &self.global {
            Some(global) => global.settle(reserved, used),
            None => Ok(()),
        }
    }
}
