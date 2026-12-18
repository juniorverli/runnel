//! The stage of an enrich pipeline: from the captured input rows of the window to the rows of each
//! output table.
//!
//! [`EnrichProducer`] is the closure the shared derived-output runner calls for each output. It reads
//! the input stream's rows as items, runs the table's operations over them with the executor
//! (model calls, result cache, rate limits, budget, breaker), builds one output row per item and
//! checks the rows against the table's declared schema. The runner then commits the tables. A stop
//! of the executor (budget, breaker, credentials, cache, cancellation) fails the stage, so nothing
//! commits and the cursor stays where it was; every paid result is already in the cache, so the next
//! run repeats the window for the price of the calls that are missing.
//!
//! The model calls take minutes, so the stage runs the executor on a thread of its own and renews the
//! lease from this one: a tick every [`TICK`] and when item completions signal progress. The stage converts
//! each batch into Arrow before releasing its input rows and model results.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow::json::ReaderBuilder;
use runnel_core::execution::{DeduplicationProgress, ExecutionError};
use runnel_enrich::stats::{OperationRows, OperationRunStats};
use runnel_enrich::{
    Checkpoint, EnrichBlock, EnrichedRow, ExecItem, Executor, GlobalTokens, Level, LimitReached,
    Model, OperationStats, OutputSpec as EnrichOutput, Period, ResultCache, RetryReasons,
    RunContext, RunOptions, RunStats, StopReason, SystemClock,
};
use runnel_runtime::derived::convert::batches_to_rows;
use runnel_runtime::derived::output::OutputSpec;
use runnel_runtime::derived::run::{OutputProducer, Relations};
use serde_json::{Map, Value};

use crate::batch::replay::ReplayModel;
use crate::batch::{BatchStage, Step, Unaccounted, Waiting};
use crate::models::ModelFactory;
use crate::notice::{self, Concern, Stop};
use crate::plans::{BATCH_ROWS, Skips, TablePlan, Window, WindowFilter, input_count, item_limit};
use crate::spend::Journal;
use runnel_core::destinations::DestinationStore;

/// How often the stage renews the lease while the model calls run.
const TICK: Duration = Duration::from_millis(50);

/// What a run did, summed over its tables. The command prints it with the run's result.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Totals {
    pub provider_calls: u64,
    pub cache_hits: u64,
    pub cost_usd: f64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    /// The input rows left out by the guards, by the first guard that left each one out.
    pub skips: Skips,
    /// Rows enriched.
    pub items: u64,
    pub items_skipped_too_large: u64,
    /// The retries of the model calls, by the reason of each.
    pub retries: RetryReasons,
}

impl Totals {
    fn add(&mut self, stats: &RunStats) {
        self.provider_calls += stats.provider_calls;
        self.cache_hits += stats.cache_hits;
        self.cost_usd += stats.cost_usd;
        self.input_tokens += stats.input_tokens;
        self.output_tokens += stats.output_tokens;
        self.items += stats.items_done;
        self.items_skipped_too_large += stats.items_skipped_too_large;
        self.retries.add(&stats.retry_reasons);
    }
}

/// The totals of a run, shared with the producer that fills them.
#[derive(Clone, Default)]
pub struct SharedTotals(Arc<Mutex<Totals>>);

impl SharedTotals {
    fn lock(&self) -> MutexGuard<'_, Totals> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn get(&self) -> Totals {
        *self.lock()
    }
}

/// The stats of each operation of a run, shared with the producer that fills them. The run writes
/// them to the store only after its output commit, so a run that fails leaves none.
#[derive(Clone, Default)]
pub struct SharedStats(Arc<Mutex<BTreeMap<(String, String), OperationRunStats>>>);

impl SharedStats {
    fn put(&self, stats: OperationRunStats) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert((stats.table.clone(), stats.operation.clone()), stats);
    }

    /// The stats collected so far, in table and operation order.
    pub fn all(&self) -> Vec<OperationRunStats> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }
}

/// What a batch run waits for, shared with the producer that finds it out. A run that ends with
/// this set ends `waiting_for_batch`, not failed.
#[derive(Clone, Default)]
pub struct SharedWaiting(Arc<Mutex<Option<Waiting>>>);

impl SharedWaiting {
    fn set(&self, waiting: Waiting) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(waiting);
    }

    pub fn get(&self) -> Option<Waiting> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// Why a run stopped at a token total, with how far the window had got. A run that ends with this
/// set ends `limit_reached`, not failed: it published nothing, and the next run finds what was
/// paid in the result cache.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LimitStop {
    pub reached: LimitReached,
    /// Items of the window that are done, with their results in the cache.
    pub done: u64,
    /// Items of the window that still wait for a call.
    pub remaining: u64,
}

/// The limit stop of a run, shared with the producer that finds it.
#[derive(Clone, Default)]
pub struct SharedLimit(Arc<Mutex<Option<LimitStop>>>);

impl SharedLimit {
    fn set(&self, stop: LimitStop) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(stop);
    }

    pub fn get(&self) -> Option<LimitStop> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// Reports one refusal of the stage `stage` by its registered code, and fails the stage. `path` is
/// the JSON pointer of the value the refusal is about, in the rebuilt block (`/enrich/model`) or in
/// the stage already; the log line carries it as `pointer` in the stage (`/enrich/<stage>/model`).
/// `message` says it for a reader of the source and can hold a count, so the line leaves it out, and
/// the code names the remedy in the diagnostics reference.
pub fn refuse(stage: &str, code: &'static str, path: &str, _message: &str) -> ExecutionError {
    stop_about(
        Stop::REFUSED,
        code,
        &Concern::default().pointer(&crate::validate::at_stage(stage, path)),
    )
}

/// [`refuse`] for the refusal of a row: its pointer and the column it names.
pub fn refuse_row(stage: &str, error: &crate::plans::RowError) -> ExecutionError {
    let mut concern = Concern::default().pointer(&crate::validate::at_stage(stage, &error.path));
    if let Some(column) = &error.column {
        concern = concern.column(column);
    }
    stop_about(Stop::REFUSED, error.code, &concern)
}

/// Reports the stop of the stage with the registered code that names it, and fails the stage.
fn stop_with_code(stop: Stop, code: &'static str) -> ExecutionError {
    stop_about(stop, code, &Concern::default())
}

/// [`stop_with_code`] with what the stop concerns.
fn stop_about(stop: Stop, code: &'static str, concern: &Concern) -> ExecutionError {
    notice::stopped_about(stop, Some(code), None, concern);
    ExecutionError::Configuration
}

/// The producer of the rows of each output table.
pub struct EnrichProducer {
    pub block: EnrichBlock,
    pub skip_base: std::path::PathBuf,
    pub pipeline: String,
    /// The planned operations of each table.
    pub tables: BTreeMap<String, TablePlan>,
    pub cache: Arc<dyn ResultCache>,
    pub models: Arc<ModelFactory>,
    pub totals: SharedTotals,
    /// The online invocation's spend record. Batch jobs account for their own spend.
    journal: Option<Journal<DestinationStore>>,
    /// The run these rows belong to, and where the stats of its operations are collected.
    run_id: String,
    stats: SharedStats,
    targets: BTreeMap<String, SchemaRef>,
    /// Batch mode: the step that submits and collects the jobs, and where a wait is reported.
    batch: Option<(Arc<BatchStage>, SharedWaiting)>,
    /// `--backfill`: the analysis fields to fill in. Only the rows that lack one of them are asked.
    pub backfill: Option<Vec<String>>,
    /// The installation's total (`RUNNEL_TOKEN_LIMIT`), when one is set.
    global: Option<Arc<dyn GlobalTokens>>,
    /// Where a stop at a token total is reported.
    limit: SharedLimit,
}

impl EnrichProducer {
    pub fn new(
        block: EnrichBlock,
        pipeline: String,
        tables: BTreeMap<String, TablePlan>,
        cache: Arc<dyn ResultCache>,
        models: Arc<ModelFactory>,
        totals: SharedTotals,
    ) -> Self {
        Self {
            block,
            skip_base: std::path::PathBuf::from("."),
            pipeline,
            tables,
            cache,
            models,
            totals,
            journal: None,
            run_id: String::new(),
            stats: SharedStats::default(),
            targets: BTreeMap::new(),
            batch: None,
            backfill: None,
            global: None,
            limit: SharedLimit::default(),
        }
    }

    /// Counts every call against the installation's total, and reports a stop at any total in
    /// `limit`.
    #[must_use]
    pub fn with_limits(
        mut self,
        global: Option<Arc<dyn GlobalTokens>>,
        limit: SharedLimit,
    ) -> Self {
        self.global = global;
        self.limit = limit;
        self
    }

    /// Runs in batch mode: the window waits for its jobs, and commits when they have answered.
    #[must_use]
    pub fn with_batch(mut self, stage: Arc<BatchStage>, waiting: SharedWaiting) -> Self {
        self.batch = Some((stage, waiting));
        self
    }

    /// Collects the stats of each operation into `stats`, as the stats of the run `run_id`.
    #[must_use]
    pub fn with_stats(mut self, run_id: impl Into<String>, stats: SharedStats) -> Self {
        self.run_id = run_id.into();
        self.stats = stats;
        self
    }

    #[must_use]
    pub(crate) fn with_spend(mut self, journal: Journal<DestinationStore>) -> Self {
        self.journal = Some(journal);
        self
    }

    fn table<'a>(
        &'a self,
        table: &str,
    ) -> Result<(&'a EnrichOutput, &'a TablePlan, &'a SchemaRef), ExecutionError> {
        let output = self.block.outputs.iter().find(|o| o.table == table);
        match (output, self.tables.get(table), self.targets.get(table)) {
            (Some(output), Some(plan), Some(target)) => Ok((output, plan, target)),
            _ => Err(refuse(
                &self.pipeline,
                "ENR-OUTPUT-INVALID",
                &format!("/enrich/outputs/{table}"),
                "The table is not an output of the enrich stage.",
            )),
        }
    }

    /// Produces one table as Arrow batches, releasing the working items and rows after each batch.
    fn run_table(
        &mut self,
        relations: &Relations,
        spec: &OutputSpec,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<Vec<RecordBatch>, ExecutionError> {
        let table = spec.table.clone();
        let (output, plan, target) = self.table(&table)?;
        let batches = relations
            .get(&self.block.stream)
            .map_or(&[][..], Vec::as_slice);
        let has_status = batches.first().is_some_and(|batch| {
            batch
                .schema()
                .column_with_name(&self.block.audio.status)
                .is_some()
        });
        let count = input_count(batches);
        let limit = item_limit(&self.block);
        if count > limit {
            return Err(stop_about(
                Stop::REFUSED,
                "ENR-ITEM-LIMIT",
                &Concern::default()
                    .pointer(&format!(
                        "{}/limits/max_items_per_run",
                        crate::limits::stage_pointer(&self.pipeline)
                    ))
                    .counts(count, limit),
            ));
        }
        if count == 0 {
            return Ok(Vec::new());
        }
        let filter = WindowFilter::new(
            &self.block,
            output,
            has_status,
            relations,
            &self.skip_base,
            chrono::Utc::now(),
        )
        .map_err(|error| refuse_row(&self.pipeline, &error))?;
        let chunks = || {
            batches
                .iter()
                .flat_map(|batch| {
                    (0..batch.num_rows())
                        .step_by(BATCH_ROWS)
                        .map(|start| batch.slice(start, BATCH_ROWS.min(batch.num_rows() - start)))
                })
                .map(|batch| {
                    filter
                        .read(batches_to_rows(&[batch])?)
                        .map_err(|error| refuse_row(&self.pipeline, &error))
                })
        };
        let at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let mut options = RunOptions::new(self.pipeline.clone(), at.clone());
        options.limit_pointer = crate::limits::stage_pointer(&self.pipeline);
        options.prior_run_calls = self.totals.get().provider_calls;
        if let Some(journal) = &self.journal
            && let Some(budget) = self.block.budget.as_ref()
            && budget.max_tokens.is_some()
        {
            let period = budget.period;
            options.period_tokens = supervise(progress, |_, _| {
                journal
                    .spent_in(period)
                    .map(|(_, tokens)| tokens)
                    .map_err(|error| stopped(&StopReason::Spend(error)))
            })?;
        }
        options.global.clone_from(&self.global);
        options.backfill = self.backfill.clone();
        let executor = Executor::new(&self.block, &table, plan.operations.clone(), options)
            .map_err(|_| {
                notice::stopped(Stop::INPUT_FAILED, None, Some("plan"));
                ExecutionError::Configuration
            })?;
        let mut batch_items = Vec::new();
        let mut unaccounted = Unaccounted::default();
        let models: Arc<ModelFactory> = match &self.batch {
            None => Arc::clone(&self.models),
            Some((stage, waiting)) => {
                // Batch submission identifies outstanding jobs across the whole window.
                let step = supervise(progress, |cancel, _| {
                    for window in chunks() {
                        let window = window?;
                        self.totals.lock().skips.add(&window.skipped);
                        batch_items.extend(self.backfill_items(&executor, window.items)?);
                    }
                    if batch_items.is_empty() {
                        return Ok(Step::Ready(Unaccounted::default()));
                    }
                    let mut inner = SupervisedProgress(cancel);
                    stage
                        .advance(
                            &table,
                            &executor,
                            &batch_items,
                            chrono::Utc::now(),
                            &mut inner,
                        )
                        .map_err(|error| match stage.take_limit() {
                            Some(reached) => {
                                let done = self.items_answered(&executor, &batch_items);
                                let total = batch_items.len() as u64;
                                self.limit_reached(&reached, done, total.saturating_sub(done))
                            }
                            None => error,
                        })
                })?;
                match step {
                    Step::Waiting(found) => {
                        waiting.set(found);
                        return Err(ExecutionError::Configuration);
                    }
                    Step::Ready(spend) => unaccounted = spend,
                }
                let store = Arc::clone(stage.store());
                Arc::new(move || Box::new(ReplayModel::new(Arc::clone(&store))) as Box<dyn Model>)
            }
        };
        let mut batch_items = batch_items.into_iter();
        let output_batches = supervise(progress, |cancel, sender| {
            let mut window_items = 0u64;
            if self.batch.is_none() {
                // Validate the entire input before the first charge, without retaining it, and
                // count the items the window will ask about.
                for window in chunks() {
                    if cancel.load(Ordering::SeqCst) {
                        return Err(ExecutionError::Cancelled);
                    }
                    window_items += self.backfill_items(&executor, window?.items)?.len() as u64;
                }
            }
            let clock = SystemClock::new();
            let make = || (*models)();
            let context = RunContext {
                make_model: &make,
                cache: self.cache.as_ref(),
                clock: &clock,
                spend: self
                    .journal
                    .as_ref()
                    .map(|journal| journal as &dyn runnel_enrich::SpendRecorder),
                cancel,
            };
            let mut executor_session = executor.session(&context);
            let replay_chunks = std::iter::from_fn(|| {
                let items: Vec<_> = batch_items.by_ref().take(BATCH_ROWS).collect();
                (!items.is_empty()).then_some(Ok(Window {
                    items,
                    skipped: Skips::default(),
                }))
            });
            let online_chunks = self.batch.is_none().then(chunks).into_iter().flatten();
            let mut batches = Vec::new();
            let mut stats = BTreeMap::<String, OperationStats>::new();
            let mut counts: Vec<_> = output
                .operations
                .iter()
                .map(|_| OperationRows::default())
                .collect();
            let mut visited = false;
            let mut all_retryable = true;
            let mut done_items = 0u64;
            for window in replay_chunks.chain(online_chunks) {
                let Window { items, skipped } = window?;
                self.totals.lock().skips.add(&skipped);
                let items = if self.batch.is_none() {
                    self.backfill_items(&executor, items)?
                } else {
                    items
                };
                if items.is_empty() {
                    continue;
                }
                visited = true;
                let outcome = executor_session.run(&items, &mut |_: &Checkpoint| {
                    let _ = sender.try_send(());
                    Ok(())
                });
                self.totals.lock().add(&outcome.stats);
                done_items += outcome.rows.len() as u64;
                if let Some(stop) = outcome.stop {
                    if let StopReason::TokenLimit(reached) = &stop {
                        return Err(self.limit_reached(
                            reached,
                            done_items,
                            window_items.saturating_sub(done_items),
                        ));
                    }
                    return Err(stopped(&stop));
                }
                all_retryable &= outcome
                    .rows
                    .iter()
                    .all(|row| row.status() == "failed" && retryable_errors(row) == Some(true));
                for (name, batch) in outcome.operations {
                    let paid = stats.entry(name).or_default();
                    paid.provider_calls += batch.provider_calls;
                    paid.cache_hits += batch.cache_hits;
                    paid.cost_usd += batch.cost_usd;
                    paid.input_tokens += batch.input_tokens;
                    paid.output_tokens += batch.output_tokens;
                }
                for (counts, operation) in counts.iter_mut().zip(&output.operations) {
                    counts.add(operation, &outcome.rows);
                }
                let rows = output_rows(target, &items, &outcome.rows);
                batches.extend(to_batches(&self.pipeline, target, &table, &rows)?);
            }
            if visited && all_retryable {
                return Err(refuse(
                    &self.pipeline,
                    "ENR-CIRCUIT-OPEN",
                    &format!("/enrich/outputs/{table}"),
                    "Every row of the window failed on a retryable error, so the run committed nothing. The paid results are cached.",
                ));
            }
            adopt_batch_spend(&mut self.totals.lock(), &mut stats, &unaccounted);
            if visited {
                for (operation, counts) in output.operations.iter().zip(counts) {
                    let paid = stats.get(&operation.name).copied().unwrap_or_default();
                    self.stats.put(OperationRunStats::of_batches(
                        &table,
                        operation,
                        &self.run_id,
                        &at,
                        &paid,
                        counts,
                    ));
                }
            }
            Ok(batches)
        })?;
        if let Some((stage, _)) = &self.batch {
            stage.mark_accounted(&unaccounted.jobs)?;
        }
        Ok(output_batches)
    }

    /// Records the stop at a token total and prints it. Nothing of the window is published: the
    /// run fails before any output run starts, and what was paid is in the result cache.
    fn limit_reached(&self, reached: &LimitReached, done: u64, remaining: u64) -> ExecutionError {
        self.limit.set(LimitStop {
            reached: reached.clone(),
            done,
            remaining,
        });
        stop_about(
            Stop::TOKEN_LIMIT,
            "ENR-TOKEN-LIMIT-REACHED",
            &Concern::default()
                .pointer(&reached.pointer)
                .counts(reached.used, reached.limit)
                .needed(reached.needed),
        )
    }

    /// How many of `items` need no call: every answer they need is in the cache.
    fn items_answered(&self, executor: &Executor, items: &[ExecItem]) -> u64 {
        items
            .iter()
            .filter(|item| {
                executor
                    .pending_calls(std::slice::from_ref(*item), self.cache.as_ref())
                    .is_ok_and(|calls| calls.is_empty())
            })
            .count() as u64
    }

    /// A backfill visits only the rows that lack a named field.
    fn backfill_items(
        &self,
        executor: &Executor,
        mut items: Vec<ExecItem>,
    ) -> Result<Vec<ExecItem>, ExecutionError> {
        if self.backfill.is_some() {
            let needed = executor
                .analysis_needs_call(&items, self.cache.as_ref())
                .map_err(|_| {
                    notice::stopped(Stop::INPUT_FAILED, None, Some("backfill"));
                    ExecutionError::Sink
                })?;
            let mut needed = needed.into_iter();
            items.retain(|_| needed.next() == Some(true));
        }
        Ok(items)
    }
}

/// Runs `work` on a worker thread while renewing the run lease every [`TICK`] on this thread.
/// When `progress.checkpoint()` fails, `cancel` is set so the worker stops at its next check.
fn supervise<T: Send>(
    progress: &mut dyn DeduplicationProgress,
    work: impl FnOnce(&AtomicBool, mpsc::SyncSender<()>) -> Result<T, ExecutionError> + Send,
) -> Result<T, ExecutionError> {
    let cancel = AtomicBool::new(false);
    let (sender, receiver) = mpsc::sync_channel::<()>(1);
    let mut interrupted = None;
    let outcome = std::thread::scope(|scope| {
        let cancel = &cancel;
        // The sender moves into the worker: when the worker ends, or panics, the channel closes
        // and the loop below ends with it.
        let worker = scope.spawn(move || work(cancel, sender));
        loop {
            match receiver.recv_timeout(TICK) {
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Ok(()) | Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
            if interrupted.is_none()
                && let Err(error) = progress.checkpoint()
            {
                interrupted = Some(error);
                cancel.store(true, Ordering::SeqCst);
            }
        }
        worker.join()
    });
    let outcome = outcome.map_err(|_| {
        notice::stopped(Stop::WORKER_PANIC, None, Some("model_workers"));
        ExecutionError::Configuration
    })?;
    match interrupted {
        Some(error) => Err(error),
        None => outcome,
    }
}

/// Progress adapter passed to [`BatchStage::advance`] inside [`supervise`]: the supervisor thread
/// renews the real lease, while this adapter surfaces cancellation/lease loss to the batch loop.
struct SupervisedProgress<'a>(&'a AtomicBool);

impl DeduplicationProgress for SupervisedProgress<'_> {
    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        if self.0.load(Ordering::SeqCst) {
            Err(ExecutionError::Cancelled)
        } else {
            Ok(())
        }
    }

    fn bound_write_timeout(&mut self, requested: Duration) -> Result<Duration, ExecutionError> {
        Ok(requested)
    }
}

impl OutputProducer for EnrichProducer {
    fn prepare(&mut self, outputs: &[OutputSpec]) -> Result<(), ExecutionError> {
        self.targets.clear();
        for output in outputs {
            let target =
                runnel_formats::declared_table_schema(&output.schema, false).inspect_err(|_| {
                    notice::stopped(Stop::REFUSED, None, Some("output_schema"));
                })?;
            self.targets.insert(output.table.clone(), target);
        }
        Ok(())
    }

    fn produce(
        &mut self,
        relations: &Relations,
        output: &OutputSpec,
        _budget: Duration,
    ) -> Result<Vec<RecordBatch>, ExecutionError> {
        self.run_table(relations, output, &mut Unsupervised)
    }

    fn produce_supervised(
        &mut self,
        relations: &Relations,
        output: &OutputSpec,
        _budget: Duration,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<Vec<RecordBatch>, ExecutionError> {
        self.run_table(relations, output, progress)
    }
}

/// Counts what the collected jobs of a window paid as the spend of this run: the answers are
/// cache hits of the executor, and were paid when their jobs were collected.
fn adopt_batch_spend(
    run: &mut Totals,
    operations: &mut BTreeMap<String, OperationStats>,
    spend: &Unaccounted,
) {
    for (operation, paid) in &spend.operations {
        let stats = operations.entry(operation.clone()).or_default();
        stats.provider_calls += paid.calls;
        stats.cost_usd += paid.cost_usd;
        stats.input_tokens += paid.input_tokens;
        stats.output_tokens += paid.output_tokens;
        stats.cache_hits = stats.cache_hits.saturating_sub(paid.calls);
        run.provider_calls += paid.calls;
        run.cost_usd += paid.cost_usd;
        run.input_tokens += paid.input_tokens;
        run.output_tokens += paid.output_tokens;
        run.cache_hits = run.cache_hits.saturating_sub(paid.calls);
    }
}

/// A stage run with no lease to renew.
struct Unsupervised;

impl DeduplicationProgress for Unsupervised {
    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        Ok(())
    }

    fn bound_write_timeout(&mut self, requested: Duration) -> Result<Duration, ExecutionError> {
        Ok(requested)
    }
}

/// The failure of a stage the executor stopped, with its registered code reported.
pub(crate) fn stopped(stop: &StopReason) -> ExecutionError {
    let reason = Stop::of(stop);
    match stop {
        StopReason::Cancelled => {
            notice::stopped(reason, None, None);
            ExecutionError::Cancelled
        }
        // The run stopped before the next call would pass the calls one run may make, and committed
        // nothing. The paid results are cached: the next run makes only the calls that are missing.
        StopReason::CallsExhausted(cap) => stop_about(
            reason,
            "ENR-BUDGET-EXHAUSTED",
            &Concern::default().limit(*cap),
        ),
        StopReason::TokenLimit(reached) => stop_about(
            reason,
            "ENR-TOKEN-LIMIT-REACHED",
            &Concern::default()
                .pointer(&reached.pointer)
                .counts(reached.used, reached.limit)
                .needed(reached.needed),
        ),
        // No model call was made, and nothing of the window is published.
        StopReason::Ledger(_) => stop_with_code(reason, "ENR-TOKEN-LEDGER-UNREACHABLE"),
        // The model failed too many calls in a row. The paid results are cached.
        StopReason::CircuitOpen => stop_with_code(reason, "ENR-CIRCUIT-OPEN"),
        StopReason::Auth => stop_with_code(reason, "ENR-MODEL-AUTH-FAILED"),
        // The run never pays for a result it cannot keep.
        StopReason::Cache(_) => stop_with_code(reason, "ENR-RESULT-CACHE-FAILED"),
        StopReason::Spend(_) => stop_with_code(reason, "ENR-SPEND-STORE-FAILED"),
        StopReason::Checkpoint(_) => {
            notice::stopped(reason, None, Some("checkpoint"));
            ExecutionError::Sink
        }
    }
}

/// The sentence a stop at a total prints and the result carries. `progress` is the items done and
/// the items that remain, when the run knows them.
pub fn limit_message(
    reached: &LimitReached,
    progress: Option<(u64, u64)>,
    today: chrono::NaiveDate,
) -> String {
    let (period_name, until) = match reached.period {
        Some(Period::Day) => (
            " today",
            today.succ_opt().map(|date| format!(" or wait for {date}")),
        ),
        Some(Period::Month) => (
            " this month",
            first_of_next_month(today).map(|date| format!(" or wait for {date}")),
        ),
        None => ("", None),
    };
    let raise = match reached.level {
        Level::Pipeline => format!("Raise {}", reached.key),
        Level::Global => format!("Raise RUNNEL_TOKEN_LIMIT (ledger {})", reached.ledger),
    };
    let mut text = format!(
        "{} of {} tokens used{period_name}; the next call needs about {}. {raise}{}.",
        grouped(reached.used),
        grouped(reached.limit),
        grouped(reached.needed),
        until.unwrap_or_default(),
    );
    if let Some((done, remaining)) = progress {
        text.push_str(&format!(
            " Nothing of this window is published yet: {done} item(s) are done and cached, {remaining} remain. The next run reuses them at no cost."
        ));
    }
    text
}

fn first_of_next_month(today: chrono::NaiveDate) -> Option<chrono::NaiveDate> {
    use chrono::Datelike;
    let (year, month) = if today.month() == 12 {
        (today.year() + 1, 1)
    } else {
        (today.year(), today.month() + 1)
    };
    chrono::NaiveDate::from_ymd_opt(year, month, 1)
}

/// `4980000` as `4,980,000`.
fn grouped(value: u64) -> String {
    let digits = value.to_string();
    let mut out = String::new();
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

/// Whether every error recorded on `row` is retryable. `None` when the list does not read.
fn retryable_errors(row: &EnrichedRow) -> Option<bool> {
    let text = row.columns.get("_runnel_enrich_errors_json")?.as_str()?;
    let errors: Vec<Value> = serde_json::from_str(text).ok()?;
    Some(
        !errors.is_empty()
            && errors
                .iter()
                .all(|error| error["retryable"].as_bool() == Some(true)),
    )
}

/// One output row per enriched row: each declared column from the enrichment when it holds it,
/// otherwise from the input row, otherwise absent (a null cell).
fn output_rows(
    target: &SchemaRef,
    items: &[runnel_enrich::ExecItem],
    rows: &[EnrichedRow],
) -> Vec<Value> {
    let inputs: BTreeMap<&str, &Map<String, Value>> = items
        .iter()
        .map(|item| (item.key.as_str(), &item.columns))
        .collect();
    rows.iter()
        .map(|row| {
            let mut out = Map::new();
            for field in target.fields() {
                let name = field.name();
                let value = match row.columns.get(name) {
                    Some(value) => Some(value.clone()),
                    None => inputs
                        .get(row.key.as_str())
                        .and_then(|columns| columns.get(name))
                        .cloned(),
                };
                if let Some(value) = value.filter(|value| !value.is_null()) {
                    out.insert(name.clone(), value);
                }
            }
            Value::Object(out)
        })
        .collect()
}

/// The rows as Arrow batches typed by the table's declared schema. A row that does not fit it (a
/// required column that holds nothing) refuses the stage.
fn to_batches(
    stage: &str,
    target: &SchemaRef,
    table: &str,
    rows: &[Value],
) -> Result<Vec<RecordBatch>, ExecutionError> {
    let invalid = |reason: String| {
        refuse(
            stage,
            "ENR-OUTPUT-INVALID",
            &format!("/output/stream_schemas/{table}"),
            &format!("The enriched rows do not fit the declared table schema: {reason}"),
        )
    };
    // The rows go through their JSON text, not through serde: a number of the workspace's JSON values
    // is not a primitive to a serializer.
    let mut text = Vec::new();
    for row in rows {
        serde_json::to_writer(&mut text, row).map_err(|error| invalid(error.to_string()))?;
        text.push(b'\n');
    }
    let reader = ReaderBuilder::new(target.clone())
        .with_batch_size(BATCH_ROWS)
        .build(std::io::Cursor::new(text))
        .map_err(|error| invalid(error.to_string()))?;
    let mut batches = Vec::new();
    for batch in reader {
        batches.push(batch.map_err(|error| invalid(error.to_string()))?);
    }
    Ok(batches)
}

#[cfg(test)]
#[path = "../tests/unit/enrich/tests.rs"]
mod tests;
