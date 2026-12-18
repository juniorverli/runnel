//! The executor: runs the operations of one output table over a list of items.
//!
//! Operations run in dependency order, and the independent ones of an item run in parallel, on up to
//! `max_concurrency` worker threads that each own one [`Model`]. Every paid result goes to the
//! [`ResultCache`] before the row that holds it is returned. The executor owns the retries, the rate
//! limits (requests and tokens per minute, and a concurrency limit that halves on 429 and recovers),
//! the budget caps and the circuit breaker. It reads no file and opens no connection: the model, the
//! cache and the clock are ports.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::analysis::{self, PlannedUnit};
use crate::block::{EnrichBlock, OperationKind, Source};
use crate::budget::{
    Estimate, GlobalError, GlobalTokens, LimitReached, Refused, Spend, SpendRecorder,
};
use crate::cache::{CacheKey, CachedResult, ResultCache, result_id};
use crate::clock::Clock;
use crate::columns::operation_column_names;
use crate::digest::canonical_json;
use crate::model::{Model, ModelErrorKind, ModelPart, ModelRequest, Usage};
use crate::prompt::{self, AudioRef, CODE_INPUT_MISSING, Inputs, ItemError, PlannedOperation};
use crate::rate::{Aimd, TokenBucket};

mod call;
mod estimate;
mod pending;
mod plan;
mod texts;
use call::Sink;
use estimate::estimate_tokens;
pub use pending::PendingCall;
pub use plan::{OperationEstimate, PlanEstimate, UnitEstimate};

/// The failures in a row after which the run stops: the provider is down.
pub const DEFAULT_BREAKER_THRESHOLD: u32 = 20;
/// The most output tokens a call may return when `max_output_tokens_per_item` is not set.
pub const DEFAULT_MAX_OUTPUT_TOKENS: u64 = 8192;
const CHARS_PER_TOKEN: u64 = 4;
const AUDIO_TOKENS_PER_SECOND: f64 = 32.0;
/// The bitrate (128 kbit/s) assumed for an audio object whose length is not known.
const FALLBACK_AUDIO_BYTES_PER_SECOND: f64 = 16_000.0;
const BACKOFF_BASE: Duration = Duration::from_secs(1);
const BACKOFF_CAP: Duration = Duration::from_secs(60);
/// A blocked-by-recitation or invalid answer is asked for once more, and then it is final.
const SPECIAL_RETRIES: u32 = 1;
const CODE_DEPENDENCY_FAILED: &str = "dependency_failed";
const CODE_SKIPPED_TOO_LARGE: &str = "skipped_too_large";
/// The key a row over the input limit names in `_runnel_enrich_errors_json`.
const KEY_MAX_INPUT: &str = "max_input_tokens_per_item";

/// Knobs of one run that are not in the `enrich` block.
#[derive(Clone, Debug)]
pub struct RunOptions {
    /// The pipeline id, sent as a billing label.
    pub pipeline: String,
    /// The value of the `_runnel_enrich_enriched_at` column of every row of the run.
    pub enriched_at: String,
    /// The failures in a row that open the circuit breaker.
    pub breaker_threshold: u32,
    /// What earlier attempts of the current period paid (input plus output tokens), for
    /// `budget.max_tokens`. Cached results cost nothing here: they were counted when they were paid.
    pub period_tokens: u64,
    /// The installation's total, when `RUNNEL_TOKEN_LIMIT` is set.
    pub global: Option<Arc<dyn GlobalTokens>>,
    /// Where the stage sits in the Pipeline document, `/enrich/<stage>`, which its limits name in a
    /// refusal. The default, `/enrich`, names no stage.
    pub limit_pointer: String,
    /// Generation attempts used by earlier output tables in this invocation.
    pub prior_run_calls: u64,
    /// When set, the run backfills these analysis fields: each row asks only for the named fields
    /// that its cache lacks, and the rows that need nothing make no call.
    pub backfill: Option<Vec<String>>,
}

impl RunOptions {
    pub fn new(pipeline: impl Into<String>, enriched_at: impl Into<String>) -> Self {
        Self {
            pipeline: pipeline.into(),
            enriched_at: enriched_at.into(),
            breaker_threshold: DEFAULT_BREAKER_THRESHOLD,
            period_tokens: 0,
            global: None,
            limit_pointer: "/enrich".to_owned(),
            prior_run_calls: 0,
            backfill: None,
        }
    }
}

/// The audio object of an item. The executor never reads it: it names it.
#[derive(Clone, Debug, PartialEq)]
pub struct AudioInput {
    pub uri: String,
    pub mime_type: String,
    /// The SHA-256 of the object: the cache key names the audio by content.
    pub sha256: String,
    pub bytes: u64,
    /// The length, when the caller knows it. Without it the length is estimated from `bytes`.
    pub duration_seconds: Option<f64>,
}

/// One input row.
#[derive(Clone, Debug, PartialEq)]
pub struct ExecItem {
    /// The row's primary key, as the caller names it. It identifies the row in the outcome.
    pub key: String,
    /// The input columns: what `from: input.<column>` and `metadata` read.
    pub columns: Map<String, Value>,
    pub audio: Option<AudioInput>,
}

/// One output row: the operation columns and the row columns (`_runnel_enrich_*`). The caller
/// adds the input columns it copies.
#[derive(Clone, Debug, PartialEq)]
pub struct EnrichedRow {
    pub key: String,
    pub columns: BTreeMap<String, Value>,
}

impl EnrichedRow {
    pub fn status(&self) -> &str {
        self.columns
            .get("_runnel_enrich_status")
            .and_then(Value::as_str)
            .unwrap_or_default()
    }
}

/// Why a run stopped before it was done.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StopReason {
    /// The caller asked to stop. In-flight results were cached. The run ends `cancelled`.
    Cancelled,
    /// The run would make one call more than `limits.max_calls_per_run` allows. The run fails
    /// uncommitted; the cache keeps the paid work.
    CallsExhausted(u64),
    /// The next call would pass a total (the stage's `budget.max_tokens` or the installation's
    /// `RUNNEL_TOKEN_LIMIT`). Nothing of the window is committed; the cache keeps the paid work.
    TokenLimit(LimitReached),
    /// The global ledger could not be read or written, so no call was made.
    Ledger(String),
    /// Too many failures in a row: the provider is down.
    CircuitOpen,
    /// The provider refused the credentials.
    Auth,
    /// The result cache failed.
    Cache(String),
    /// The store that records billed usage failed.
    Spend(String),
    /// The checkpoint callback failed.
    Checkpoint(String),
}

impl StopReason {
    /// The closed name of this stop: the `stop_reason` label of the run's counter and the `reason` of
    /// its log line. It never carries the text of the failure that caused it.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Cancelled => "cancelled",
            Self::CallsExhausted(_) => "calls_exhausted",
            Self::TokenLimit(_) => "token_limit",
            Self::Ledger(_) => "ledger_unreachable",
            Self::CircuitOpen => "circuit_open",
            Self::Auth => "auth_failed",
            Self::Cache(_) => "cache_failed",
            Self::Spend(_) => "spend_failed",
            Self::Checkpoint(_) => "checkpoint_failed",
        }
    }

    /// The registered `ENR-*` code the composition root reports for this stop, where the design
    /// gives one.
    pub fn diagnostic_code(&self) -> Option<&'static str> {
        match self {
            Self::CallsExhausted(_) => Some("ENR-BUDGET-EXHAUSTED"),
            Self::TokenLimit(_) => Some("ENR-TOKEN-LIMIT-REACHED"),
            Self::Ledger(_) => Some("ENR-TOKEN-LEDGER-UNREACHABLE"),
            _ => None,
        }
    }
}

/// Why the executor asked the model again. A closed set: it is the `reason` label of the retry
/// counter, so it never names the provider's answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryReason {
    /// The provider answered 429.
    RateLimited,
    /// The provider answered 500, 502, 503 or 504.
    Unavailable,
    /// A timeout or a connection failure.
    Transport,
    /// The answer was not JSON that fits the schema.
    InvalidOutput,
    /// A `RECITATION` block: the model often answers on the second try.
    Recitation,
}

impl RetryReason {
    /// Every reason, in the order [`RetryReasons`] counts them.
    pub const ALL: [RetryReason; 5] = [
        RetryReason::RateLimited,
        RetryReason::Unavailable,
        RetryReason::Transport,
        RetryReason::InvalidOutput,
        RetryReason::Recitation,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Self::RateLimited => "rate_limited",
            Self::Unavailable => "unavailable",
            Self::Transport => "transport",
            Self::InvalidOutput => "invalid_output",
            Self::Recitation => "recitation",
        }
    }

    const fn index(self) -> usize {
        self as usize
    }

    /// The reason a retryable provider error is retried for. `None` for a kind that is not retried.
    pub fn of_kind(kind: ModelErrorKind) -> Option<Self> {
        match kind {
            ModelErrorKind::RateLimited => Some(Self::RateLimited),
            ModelErrorKind::Unavailable => Some(Self::Unavailable),
            ModelErrorKind::Transport => Some(Self::Transport),
            ModelErrorKind::InvalidOutput => Some(Self::InvalidOutput),
            ModelErrorKind::Recitation => Some(Self::Recitation),
            _ => None,
        }
    }
}

/// How many retries each [`RetryReason`] caused.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RetryReasons([u64; 5]);

impl RetryReasons {
    pub fn note(&mut self, reason: RetryReason) {
        self.0[reason.index()] += 1;
    }

    pub fn get(&self, reason: RetryReason) -> u64 {
        self.0[reason.index()]
    }

    pub fn add(&mut self, other: &Self) {
        for (mine, theirs) in self.0.iter_mut().zip(other.0) {
            *mine += theirs;
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct RunStats {
    /// `generateContent` calls made, retries included.
    pub provider_calls: u64,
    pub count_token_calls: u64,
    pub retries: u64,
    /// `retries`, by the reason of each.
    pub retry_reasons: RetryReasons,
    pub cache_hits: u64,
    /// What this run paid, not what cached results cost when they were paid.
    pub cost_usd: f64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    /// Items whose row was built.
    pub items_done: u64,
    pub items_skipped_too_large: u64,
    /// The lowest and the last value of the concurrency limit.
    pub lowest_concurrency: u32,
    pub final_concurrency: u32,
}

impl RunStats {
    /// Counts one retry, in the total and under its reason.
    pub(crate) fn note_retry(&mut self, reason: RetryReason) {
        self.retries += 1;
        self.retry_reasons.note(reason);
    }
}

/// What one operation did in a run: the part of [`RunStats`] that belongs to it. A cache hit costs
/// nothing here, as in the run's totals.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct OperationStats {
    pub provider_calls: u64,
    pub cache_hits: u64,
    pub cost_usd: f64,
    pub input_tokens: u64,
    pub output_tokens: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RunOutcome {
    /// The rows of the items that finished, in input order.
    pub rows: Vec<EnrichedRow>,
    pub stats: RunStats,
    /// What each operation paid, by operation name.
    pub operations: BTreeMap<String, OperationStats>,
    pub stop: Option<StopReason>,
}

/// What the checkpoint callback is told after each item.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Checkpoint {
    pub items_done: u64,
    pub items_total: u64,
    pub provider_calls: u64,
    pub cost_usd: f64,
}

/// The ports and the cancel flag of one run.
pub struct RunContext<'a> {
    /// Makes the model of one worker thread.
    pub make_model: &'a (dyn Fn() -> Box<dyn Model> + Sync),
    pub cache: &'a dyn ResultCache,
    pub clock: &'a dyn Clock,
    /// Records billed usage before the operation returns or retries.
    pub spend: Option<&'a dyn SpendRecorder>,
    /// Set from outside (a signal handler) to stop claiming work.
    pub cancel: &'a AtomicBool,
}

type CheckpointFn<'a> = &'a mut (dyn FnMut(&Checkpoint) -> Result<(), String> + Send);

/// The plan of one output table, ready to run over items.
pub struct Executor {
    block: EnrichBlock,
    /// In an order that runs each operation after the one it reads.
    plans: Vec<PlannedOperation>,
    /// For each plan, the plan it reads the text of.
    source: Vec<Option<usize>>,
    /// For each plan, the plans that read it.
    dependents: Vec<Vec<usize>>,
    output_digest: String,
    options: RunOptions,
    /// For each plan, its analysis units when the plan is an analysis.
    units: Vec<Option<Vec<PlannedUnit>>>,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Executor {
    /// Plans `table` of `block` with one [`PlannedOperation`] per operation, in any order.
    pub fn new(
        block: &EnrichBlock,
        table: &str,
        plans: Vec<PlannedOperation>,
        options: RunOptions,
    ) -> Result<Self, String> {
        let output = block
            .outputs
            .iter()
            .find(|o| o.table == table)
            .ok_or_else(|| format!("the block has no output table `{table}`"))?;
        let mut by_name: BTreeMap<String, PlannedOperation> = BTreeMap::new();
        for plan in plans {
            if output.operation(&plan.operation.name).is_none() {
                return Err(format!(
                    "`{}` is not an operation of `{table}`",
                    plan.operation.name
                ));
            }
            by_name.insert(plan.operation.name.clone(), plan);
        }
        let mut ordered = Vec::new();
        for name in &output.order {
            ordered.push(
                by_name
                    .remove(name)
                    .ok_or_else(|| format!("operation `{name}` has no plan"))?,
            );
        }
        let index_of = |name: &str| ordered.iter().position(|p| p.operation.name == name);
        let source: Vec<Option<usize>> = ordered
            .iter()
            .map(|plan| match &plan.operation.from {
                Source::Operation(from) => index_of(from),
                _ => None,
            })
            .collect();
        let mut dependents = vec![Vec::new(); ordered.len()];
        for (index, from) in source.iter().enumerate() {
            if let Some(from) = from {
                dependents[*from].push(index);
            }
        }
        // The digest of the table: the operation digests in name order, as `output_digest` has it.
        let mut digests: Vec<(&str, &str)> = ordered
            .iter()
            .map(|p| (p.operation.name.as_str(), p.digest.as_str()))
            .collect();
        digests.sort();
        let output_digest = hex::encode(Sha256::digest(canonical_json(&json!(digests)).as_bytes()));
        let mut units = Vec::with_capacity(ordered.len());
        for plan in &ordered {
            units.push(match plan.operation.kind {
                OperationKind::Analysis(_) => Some(
                    analysis::analysis_units(&block.model, &plan.operation).map_err(|path| {
                        format!(
                            "the instruction file `{path}` of `{}` is not read",
                            plan.operation.name
                        )
                    })?,
                ),
                _ => None,
            });
        }
        Ok(Self {
            block: block.clone(),
            plans: ordered,
            source,
            dependents,
            output_digest,
            options,
            units,
        })
    }

    /// The most model calls one run may make: `limits.max_calls_per_run`, when the block sets it.
    pub fn max_calls_per_run(&self) -> Option<u64> {
        self.block.limits.as_ref().and_then(|l| l.max_calls_per_run)
    }

    /// The period of the stage's total, when it has one.
    pub fn period(&self) -> Option<crate::block::Period> {
        self.block.budget.as_ref().and_then(|budget| budget.period)
    }

    /// Whether the stage declares a total, so the caller must read what the period has paid.
    pub fn has_token_limit(&self) -> bool {
        self.block
            .budget
            .as_ref()
            .is_some_and(|budget| budget.max_tokens.is_some())
    }

    /// Runs `items`. The checkpoint callback runs after each item that finishes: it is where the
    /// caller renews its lease. A callback that fails stops the run.
    pub fn run(
        &self,
        items: &[ExecItem],
        ctx: &RunContext<'_>,
        checkpoint: &mut (dyn FnMut(&Checkpoint) -> Result<(), String> + Send),
    ) -> RunOutcome {
        self.session(ctx).run(items, checkpoint)
    }

    /// Starts one table execution. Its rate limits, breaker and budget carry across batches.
    pub fn session<'a, 'r>(&'a self, ctx: &'a RunContext<'r>) -> RunSession<'a, 'r> {
        let now = ctx.clock.now();
        RunSession {
            exec: self,
            ctx,
            aimd: Aimd::new(self.block.rate.max_concurrency),
            rpm: TokenBucket::new(u64::from(self.block.rate.requests_per_minute), now),
            tpm: TokenBucket::new(self.block.rate.tokens_per_minute, now),
            consecutive_failures: 0,
            spend: Spend::new(
                // Batch mode checks paid calls before submission. The executor only replays them.
                self.block
                    .budget
                    .as_ref()
                    .filter(|_| self.block.mode != crate::block::Mode::Batch),
                self.block
                    .limits
                    .as_ref()
                    .filter(|_| self.block.mode != crate::block::Mode::Batch),
                &self.options.limit_pointer,
                self.options.period_tokens,
                self.options.prior_run_calls,
            ),
            stop: None,
            models: (0..self.block.rate.max_concurrency.max(1))
                .map(|_| None)
                .collect(),
        }
    }
}

/// State shared by all batches of one table execution.
pub struct RunSession<'a, 'r> {
    exec: &'a Executor,
    ctx: &'a RunContext<'r>,
    aimd: Aimd,
    rpm: TokenBucket,
    tpm: TokenBucket,
    consecutive_failures: u32,
    spend: Spend,
    stop: Option<StopReason>,
    models: Vec<Option<Box<dyn Model>>>,
}

impl RunSession<'_, '_> {
    /// Runs a batch in input order and reports what this batch did. A stopped session stays stopped.
    pub fn run(
        &mut self,
        items: &[ExecItem],
        checkpoint: &mut (dyn FnMut(&Checkpoint) -> Result<(), String> + Send),
    ) -> RunOutcome {
        let shared = Shared {
            exec: self.exec,
            items,
            ctx: self.ctx,
            state: Mutex::new(State::new(
                self.exec,
                items.len(),
                checkpoint,
                &mut self.spend,
                self.consecutive_failures,
                self.stop.clone(),
            )),
            wake: Condvar::new(),
            aimd: &self.aimd,
            rpm: &self.rpm,
            tpm: &self.tpm,
        };
        std::thread::scope(|scope| {
            for model in &mut self.models {
                let shared = &shared;
                scope.spawn(move || {
                    let model = model.get_or_insert_with(shared.ctx.make_model);
                    shared.work(model.as_mut());
                });
            }
        });
        let state = shared
            .state
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut stats = state.stats;
        stats.lowest_concurrency = self.aimd.lowest();
        stats.final_concurrency = self.aimd.limit();
        self.consecutive_failures = state.consecutive_failures;
        self.stop.clone_from(&state.stop);
        let operations = self
            .exec
            .plans
            .iter()
            .zip(state.operations)
            .map(|(plan, stats)| (plan.operation.name.clone(), stats))
            .collect();
        RunOutcome {
            rows: state.rows.into_iter().flatten().collect(),
            stats,
            operations,
            stop: state.stop,
        }
    }
}

/// How one operation ended on one item.
#[derive(Clone, Debug)]
enum OpOutcome {
    Done(Box<Done>),
    Failed(ItemError),
    /// The input is over a per-call limit, named by its key: the item is skipped.
    TooLarge(&'static str),
}

#[derive(Clone, Debug)]
struct Done {
    output: Value,
    columns: BTreeMap<String, Value>,
    model_version: String,
    usage: Usage,
    cost_usd: f64,
}

struct ItemState {
    outcomes: Vec<Option<OpOutcome>>,
    remaining: usize,
    /// The per-call limit the item is over, once it is.
    too_large: Option<&'static str>,
}

struct State<'a> {
    next_item: usize,
    /// Operations whose source has finished, waiting for a worker: `(item, plan)`.
    ready: VecDeque<(usize, usize)>,
    in_flight: usize,
    items: Vec<Option<ItemState>>,
    rows: Vec<Option<EnrichedRow>>,
    stop: Option<StopReason>,
    stats: RunStats,
    /// For each plan, what the operation did.
    operations: Vec<OperationStats>,
    consecutive_failures: u32,
    spend: &'a mut Spend,
    checkpoint: CheckpointFn<'a>,
}

impl<'a> State<'a> {
    fn new(
        exec: &Executor,
        items: usize,
        checkpoint: CheckpointFn<'a>,
        spend: &'a mut Spend,
        consecutive_failures: u32,
        stop: Option<StopReason>,
    ) -> Self {
        Self {
            next_item: 0,
            ready: VecDeque::new(),
            in_flight: 0,
            items: (0..items).map(|_| None).collect(),
            rows: (0..items).map(|_| None).collect(),
            stop,
            stats: RunStats::default(),
            operations: vec![OperationStats::default(); exec.plans.len()],
            consecutive_failures,
            spend,
            checkpoint,
        }
    }

    fn stop(&mut self, reason: StopReason) {
        self.stop.get_or_insert(reason);
        self.ready.clear();
    }
}

/// A claimed operation on an item, with the text it reads.
struct Task {
    item: usize,
    plan: usize,
    text: Option<String>,
}

struct Shared<'a, 'r> {
    exec: &'a Executor,
    items: &'a [ExecItem],
    ctx: &'a RunContext<'r>,
    state: Mutex<State<'a>>,
    wake: Condvar,
    aimd: &'a Aimd,
    rpm: &'a TokenBucket,
    tpm: &'a TokenBucket,
}

impl Shared<'_, '_> {
    fn with<T>(&self, f: impl FnOnce(&mut State<'_>) -> T) -> T {
        f(&mut locked(&self.state))
    }

    fn stop(&self, reason: StopReason) {
        self.with(|state| state.stop(reason));
        self.wake.notify_all();
    }

    fn stopped(&self) -> bool {
        self.with(|state| state.stop.is_some())
    }

    /// One worker thread: claims operations until there are none.
    fn work(&self, model: &mut dyn Model) {
        while let Some(task) = self.next_task() {
            let outcome = self.execute(model, &task);
            let mut state = locked(&self.state);
            state.in_flight -= 1;
            if let Some(outcome) = outcome {
                self.complete(&mut state, task.item, task.plan, outcome);
            }
            drop(state);
            self.wake.notify_all();
        }
    }

    /// The next operation to run, or `None` when the run is over: everything is done, or it stopped
    /// and the calls in flight have ended.
    fn next_task(&self) -> Option<Task> {
        let mut state = locked(&self.state);
        loop {
            let work_left = state.next_item < self.items.len() || !state.ready.is_empty();
            if state.stop.is_none() && work_left && self.ctx.cancel.load(Ordering::SeqCst) {
                state.stop(StopReason::Cancelled);
            }
            if state.stop.is_some() {
                if state.in_flight == 0 {
                    self.wake.notify_all();
                    return None;
                }
            } else if let Some((item, plan)) = state.ready.pop_front() {
                if let Some(task) = self.resolve(&mut state, item, plan) {
                    state.in_flight += 1;
                    return Some(task);
                }
                continue;
            } else if state.next_item < self.items.len() {
                let item = state.next_item;
                state.next_item += 1;
                self.claim(&mut state, item);
                continue;
            } else if state.in_flight == 0 {
                self.wake.notify_all();
                return None;
            }
            state = self
                .wake
                .wait(state)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// Starts an item: its operations that read no other operation are ready.
    fn claim(&self, state: &mut State<'_>, item: usize) {
        let exec = self.exec;
        let audio = &self.items[item].audio;
        let audio_config = &exec.block.audio;
        let too_large = audio.as_ref().and_then(|audio| {
            if audio.bytes > audio_config.max_bytes {
                Some("audio.max_bytes")
            } else if audio
                .duration_seconds
                .is_some_and(|s| s > f64::from(audio_config.max_seconds))
            {
                Some("audio.max_seconds")
            } else {
                None
            }
        });
        state.items[item] = Some(ItemState {
            outcomes: vec![None; exec.plans.len()],
            remaining: exec.plans.len(),
            too_large,
        });
        for (plan, source) in exec.source.iter().enumerate() {
            if source.is_none() {
                state.ready.push_back((item, plan));
            }
        }
    }

    /// Turns a ready operation into a task, or ends it without a call (its source failed, or the
    /// item is too large) and returns `None`.
    fn resolve(&self, state: &mut State<'_>, item: usize, plan: usize) -> Option<Task> {
        let exec = self.exec;
        let too_large = state.items[item].as_ref().and_then(|i| i.too_large);
        if let Some(key) = too_large {
            self.complete(state, item, plan, OpOutcome::TooLarge(key));
            return None;
        }
        let text = match (&exec.plans[plan].operation.from, exec.source[plan]) {
            (Source::Operation(_), Some(source)) => {
                let outcome = state.items[item].as_ref()?.outcomes[source].clone();
                match outcome {
                    Some(OpOutcome::Done(done)) => {
                        match prompt::text_of(&exec.plans[source], &done.output) {
                            Some(text) => Some(text),
                            None => {
                                let error = ItemError::permanent(CODE_INPUT_MISSING);
                                self.complete(state, item, plan, OpOutcome::Failed(error));
                                return None;
                            }
                        }
                    }
                    Some(OpOutcome::Failed(error)) => {
                        let error = ItemError {
                            code: CODE_DEPENDENCY_FAILED,
                            retryable: error.retryable,
                        };
                        self.complete(state, item, plan, OpOutcome::Failed(error));
                        return None;
                    }
                    Some(OpOutcome::TooLarge(key)) => {
                        self.complete(state, item, plan, OpOutcome::TooLarge(key));
                        return None;
                    }
                    None => {
                        let key = state.items[item]
                            .as_ref()
                            .and_then(|i| i.too_large)
                            .unwrap_or(KEY_MAX_INPUT);
                        self.complete(state, item, plan, OpOutcome::TooLarge(key));
                        return None;
                    }
                }
            }
            (Source::Input(column), _) => {
                match self.items[item].columns.get(column).and_then(Value::as_str) {
                    Some(text) => Some(text.to_owned()),
                    None => {
                        let error = ItemError::permanent(CODE_INPUT_MISSING);
                        self.complete(state, item, plan, OpOutcome::Failed(error));
                        return None;
                    }
                }
            }
            _ => None,
        };
        Some(Task { item, plan, text })
    }

    /// Records the end of one operation, readies the operations that read it and builds the row
    /// when it was the last one of the item.
    fn complete(&self, state: &mut State<'_>, item: usize, plan: usize, outcome: OpOutcome) {
        let exec = self.exec;
        let Some(item_state) = state.items[item].as_mut() else {
            return;
        };
        if let OpOutcome::TooLarge(key) = &outcome {
            item_state.too_large.get_or_insert(*key);
        }
        item_state.outcomes[plan] = Some(outcome);
        item_state.remaining -= 1;
        let finished = item_state.remaining == 0;
        if state.stop.is_none() {
            for dependent in &exec.dependents[plan] {
                state.ready.push_back((item, *dependent));
            }
        }
        if !finished {
            return;
        }
        let Some(done) = state.items[item].take() else {
            return;
        };
        let row = self.build_row(item, &done);
        if row.status() == "skipped_too_large" {
            state.stats.items_skipped_too_large += 1;
        }
        state.rows[item] = Some(row);
        state.stats.items_done += 1;
        let report = Checkpoint {
            items_done: state.stats.items_done,
            items_total: self.items.len() as u64,
            provider_calls: state.stats.provider_calls,
            cost_usd: state.stats.cost_usd,
        };
        if let Err(message) = (state.checkpoint)(&report) {
            state.stop(StopReason::Checkpoint(message));
        }
    }

    fn build_row(&self, item: usize, state: &ItemState) -> EnrichedRow {
        let exec = self.exec;
        let mut columns: BTreeMap<String, Value> = BTreeMap::new();
        let mut errors = Vec::new();
        let mut input_tokens = 0u64;
        let mut output_tokens = 0u64;
        let mut cost = 0.0f64;
        let mut models = BTreeSet::new();
        let mut model_version: Option<&str> = None;
        let mut succeeded = 0usize;
        for (index, plan) in exec.plans.iter().enumerate() {
            for name in operation_column_names(&plan.operation) {
                columns.insert(name, Value::Null);
            }
            match state.outcomes[index].as_ref() {
                Some(OpOutcome::Done(done)) => {
                    succeeded += 1;
                    models.insert(plan.operation.model_name(&exec.block.model));
                    columns.extend(done.columns.clone());
                    input_tokens += done.usage.input_tokens;
                    output_tokens += done.usage.billed_output_tokens().unwrap_or(0);
                    cost += done.cost_usd;
                    if !done.model_version.is_empty() {
                        model_version.get_or_insert(&done.model_version);
                    }
                }
                Some(OpOutcome::Failed(error)) => errors.push(json!({
                    "operation": plan.operation.name,
                    "code": error.code,
                    "retryable": error.retryable,
                })),
                Some(OpOutcome::TooLarge(_)) | None => errors.push(json!({
                    "operation": plan.operation.name,
                    "code": CODE_SKIPPED_TOO_LARGE,
                    "retryable": false,
                    "limit": state.too_large.unwrap_or(KEY_MAX_INPUT),
                })),
            }
        }
        let status = if state.too_large.is_some() {
            "skipped_too_large"
        } else if succeeded == exec.plans.len() {
            "succeeded"
        } else if succeeded == 0 {
            "failed"
        } else {
            "partial"
        };
        let mut put = |name: &str, value: Value| {
            columns.insert(name.to_owned(), value);
        };
        put("_runnel_enrich_status", json!(status));
        put(
            "_runnel_enrich_errors_json",
            json!(canonical_json(&Value::Array(errors))),
        );
        put(
            "_runnel_enrich_model",
            (!models.is_empty())
                .then(|| models.into_iter().collect::<Vec<_>>().join(","))
                .map_or(Value::Null, |names| json!(names)),
        );
        put(
            "_runnel_enrich_model_version",
            model_version.map_or(Value::Null, |v| json!(v)),
        );
        put("_runnel_enrich_digest", json!(exec.output_digest));
        put("_runnel_enrich_mode", json!(exec.block.mode.name()));
        put("_runnel_enrich_input_tokens", json!(input_tokens));
        put("_runnel_enrich_output_tokens", json!(output_tokens));
        put("_runnel_enrich_cost_usd", json!(cost));
        put(
            "_runnel_enrich_enriched_at",
            json!(exec.options.enriched_at),
        );
        EnrichedRow {
            key: self.items[item].key.clone(),
            columns,
        }
    }

    /// Runs one operation on one item: a cache hit, or a paid call. `None` means the run stopped
    /// and the operation did not finish.
    fn execute(&self, model: &mut dyn Model, task: &Task) -> Option<OpOutcome> {
        let exec = self.exec;
        let plan = &exec.plans[task.plan];
        let item = &self.items[task.item];
        let audio = item.audio.as_ref();
        let rendered = match prompt::render_operation(
            plan,
            &Inputs {
                columns: &item.columns,
                allow: exec.block.allow_input.as_deref(),
                text: task.text.as_deref(),
            },
            audio.map(|a| AudioRef {
                uri: &a.uri,
                mime_type: &a.mime_type,
            }),
        ) {
            Ok(rendered) => rendered,
            Err(error) => return Some(OpOutcome::Failed(error)),
        };
        let budget = exec.block.budget.as_ref();
        let max_output = budget
            .and_then(|b| b.max_output_tokens_per_item)
            .unwrap_or(DEFAULT_MAX_OUTPUT_TOKENS);
        let texts: Vec<&str> = rendered
            .parts
            .iter()
            .filter_map(|part| match part {
                ModelPart::Text(text) => Some(text.as_str()),
                ModelPart::Audio { .. } => None,
            })
            .collect();
        if let Some(units) = exec.units[task.plan].as_deref() {
            return self.execute_analysis(model, task, units, rendered, audio);
        }
        let audio_sha = matches!(plan.operation.from, Source::Audio)
            .then(|| audio.map(|a| a.sha256.as_str()))
            .flatten();
        let key = CacheKey {
            operation: plan.operation.name.clone(),
            result_id: result_id(
                audio_sha,
                &plan.operation.name,
                &plan.digest,
                &json!([rendered.system_instruction, texts]),
            ),
        };
        match self.ctx.cache.get(&key) {
            Ok(Some(hit)) => {
                if let Ok(columns) = prompt::columns(plan, &hit.output) {
                    self.with(|state| {
                        state.stats.cache_hits += 1;
                        state.operations[task.plan].cache_hits += 1;
                    });
                    return Some(OpOutcome::Done(Box::new(Done {
                        output: hit.output,
                        columns,
                        model_version: hit.model_version,
                        usage: hit.usage,
                        cost_usd: hit.cost_usd,
                    })));
                }
                // An entry that no longer fits the schema is paid for again.
            }
            Ok(None) => {}
            Err(error) => {
                self.stop(StopReason::Cache(error.0));
                return None;
            }
        }
        let request = match prompt::request(
            plan,
            rendered,
            &exec.options.pipeline,
            &exec.block.model,
            u32::try_from(max_output).unwrap_or(u32::MAX),
        ) {
            Ok(request) => request,
            Err(error) => return Some(OpOutcome::Failed(error)),
        };
        let sink = Sink::Operation { plan, key: &key };
        self.priced(model, task, &request, audio, max_output, &sink)
    }

    /// One analysis on one item. The units whose cache entry is missing (for a backfill, the named
    /// ones among them) are asked in one call with their groups; the rest come from the cache.
    fn execute_analysis(
        &self,
        model: &mut dyn Model,
        task: &Task,
        units: &[PlannedUnit],
        rendered: prompt::Rendered,
        audio: Option<&AudioInput>,
    ) -> Option<OpOutcome> {
        let exec = self.exec;
        let plan = &exec.plans[task.plan];
        let input = if matches!(plan.operation.from, Source::Audio) {
            audio.and_then(|a| analysis::input_key(Some(&a.sha256), None))
        } else {
            task.text
                .as_deref()
                .and_then(|text| analysis::input_key(None, Some(text)))
        };
        let Some(input) = input else {
            return Some(OpOutcome::Failed(ItemError::permanent(CODE_INPUT_MISSING)));
        };
        let mut known: Map<String, Value> = Map::new();
        let mut missing = Vec::new();
        let mut hits = 0u64;
        let mut version = String::new();
        for (index, unit) in units.iter().enumerate() {
            match self
                .ctx
                .cache
                .get(&analysis::field_key(&unit.digest, &input))
            {
                Ok(Some(entry)) => match analysis::values_of(unit, &entry) {
                    Some(values) => {
                        hits += 1;
                        known.extend(values);
                        if version.is_empty() {
                            version.clone_from(&entry.model_version);
                        }
                    }
                    None => missing.push(index),
                },
                Ok(None) => missing.push(index),
                Err(error) => {
                    self.stop(StopReason::Cache(error.0));
                    return None;
                }
            }
        }
        if hits > 0 {
            self.with(|state| {
                state.stats.cache_hits += hits;
                state.operations[task.plan].cache_hits += hits;
            });
        }
        let asked = analysis::requested_units(units, &missing, exec.options.backfill.as_deref());
        if asked.is_empty() {
            return Some(OpOutcome::Done(Box::new(Done {
                columns: analysis::columns(&plan.operation.name, units, &known),
                output: Value::Object(known),
                model_version: version,
                usage: Usage::default(),
                cost_usd: 0.0,
            })));
        }
        let budget = exec.block.budget.as_ref();
        let max_output = budget
            .and_then(|b| b.max_output_tokens_per_item)
            .unwrap_or(DEFAULT_MAX_OUTPUT_TOKENS);
        let request = analysis::request(
            units,
            &asked,
            rendered.parts,
            &exec.options.pipeline,
            &plan.operation,
            &exec.block.model,
            u32::try_from(max_output).unwrap_or(u32::MAX),
        );
        let sink = Sink::Units {
            plan,
            units,
            asked: &asked,
            input: &input,
            stored_at: &exec.options.enriched_at,
            known: &known,
        };
        self.priced(model, task, &request, audio, max_output, &sink)
    }
}
