//! `runnel-enrich plan`: what a run of the pipeline would call and cost, with nothing paid and nothing
//! written.
//!
//! The command reads the pipeline and its input like `runnel-enrich run` does, through the same input
//! run, and stops at the stage: the stage estimates the window instead of calling the model, and
//! ends the run uncommitted. The run's own records (its lease, its outcome) go to memory, over the
//! destination's real control state, which is only read: the window is the one the next run would
//! read from the pipeline's cursor, and a result already in the cache is a hit, not a call. The
//! estimate is the executor's: the input is measured with the executor's own estimate, or with the
//! a local estimate, and the output is priced at the most each call
//! may return, so the dollar figure is an upper bound.

use runnel_core::destinations::DestinationStore;
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arrow::array::RecordBatch;
use runnel_core::commit::{CasResult, CommitControlPort, CommitError, ObjectRef, VersionedObject};
use runnel_core::execution::{DeduplicationProgress, ExecutionError, NeverCancelled, SystemClock};
use runnel_enrich::{EnrichBlock, Executor, MemoryCache, PlanEstimate, ResultCache, RunOptions};
use runnel_runtime::composition;
use runnel_runtime::derived::Block;
use runnel_runtime::derived::convert::batches_to_rows;
use runnel_runtime::derived::output::{OutputSpec, output_configurations};
use runnel_runtime::derived::publication::{ProductionPublication, output_runner_shared};
use runnel_runtime::derived::run::{NoHttp, OutputProducer, Relations, Stage, run_derived};
use runnel_runtime::limits;
use runnel_runtime::result::{Console, Process, start_failed};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::cost::OperationCost;
use crate::enrich::refuse_row;
use crate::models::{self, ModelFactory};
use crate::notice::{self, Stop};
use crate::plans::{Skips, TablePlan, WindowFilter, input_count, item_limit};
use crate::run::{failure_of, output_specs, tables};
use crate::store::{ProcessStores, ResultStore};
use crate::telemetry::{Outcome, Usage};
use crate::validate::{self, ValidateArgs};

/// The memory the planning run may buffer for the window: the run's own budget for a stage.
const PLAN_MEMORY_BYTES: u64 = 1 << 30;

#[derive(clap::Args, Clone, Default)]
pub struct PlanArgs {
    /// Pipeline document that holds the `enrich` block. It names its source and
    /// destination documents itself.
    #[arg(long)]
    pub pipeline: Option<PathBuf>,
    /// The stage of the Pipeline to plan: its key under `enrich`. Needed only when the
    /// Pipeline holds more than one.
    #[arg(long)]
    pub stage: Option<String>,
    /// Print the estimate as JSON.
    #[arg(long)]
    pub json: bool,
    /// Estimate a backfill of these analysis fields (comma-separated), as `runnel-enrich run --backfill`
    /// would run it: the input from its start, and only the rows that lack one of them.
    #[arg(long, value_delimiter = ',')]
    pub backfill: Vec<String>,
    /// Unsupported: planning never makes provider calls.
    #[arg(long)]
    pub count_tokens: bool,
}

/// A store that reads the pipeline's real state and keeps every write in memory.
pub(crate) struct Overlay {
    real: Option<DestinationStore>,
    written: BTreeMap<String, VersionedObject>,
    counter: u64,
}

impl Overlay {
    /// An overlay over nothing: the pipeline looks new, so its input is read from the start.
    pub(crate) fn fresh() -> Self {
        Self {
            real: None,
            written: BTreeMap::new(),
            counter: 0,
        }
    }

    fn visible(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        if let Some(object) = self.written.get(path) {
            return Ok(Some(object.clone()));
        }
        match self.real.as_mut() {
            Some(real) => real.read(path, timeout),
            None => Ok(None),
        }
    }

    fn write(&mut self, path: &str, bytes: Vec<u8>) -> u64 {
        self.counter += 1;
        // Generations the overlay hands out are far above the real ones, so a stale one never matches.
        let generation = u64::MAX / 2 + self.counter;
        self.written
            .insert(path.to_owned(), VersionedObject { bytes, generation });
        generation
    }
}

impl CommitControlPort for Overlay {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.visible(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        match self.compare_and_swap(path, None, bytes, timeout)? {
            CasResult::Written { generation } => Ok(generation),
            CasResult::Conflict => Err(CommitError::ConcurrentModification),
        }
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        let current = self.visible(path, timeout)?.map(|object| object.generation);
        if current != expected_generation {
            return Ok(CasResult::Conflict);
        }
        Ok(CasResult::Written {
            generation: self.write(path, bytes),
        })
    }

    fn verify_output(&mut self, _: &ObjectRef, _: Duration) -> Result<(), CommitError> {
        // A planning run writes no output object.
        Err(CommitError::StoreFailure)
    }
}

/// The stage of a planning run: the estimate of each table, then a stop before anything commits.
struct PlanProducer {
    block: EnrichBlock,
    skip_base: PathBuf,
    pipeline: String,
    tables: BTreeMap<String, TablePlan>,
    cache: Arc<dyn ResultCache>,
    models: Option<Arc<ModelFactory>>,
    found: Arc<Mutex<Vec<TableEstimate>>>,
    input_items: Arc<AtomicU64>,
    backfill: Option<Vec<String>>,
}

/// What a table would do.
struct TableEstimate {
    table: String,
    /// The rows left out by the guards, and the rows that wait for a later run under the run cap.
    skips: Skips,
    estimate: PlanEstimate,
}

impl OutputProducer for PlanProducer {
    fn produce(
        &mut self,
        relations: &Relations,
        output: &OutputSpec,
        _: Duration,
    ) -> Result<Vec<RecordBatch>, ExecutionError> {
        let table = &output.table;
        let spec = self.block.outputs.iter().find(|o| &o.table == table);
        let (Some(spec), Some(plan)) = (spec, self.tables.get(table)) else {
            return Err(ExecutionError::Configuration);
        };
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
        self.input_items.store(count, Ordering::Relaxed);
        if count > item_limit(&self.block) {
            return Err(ExecutionError::Configuration);
        }
        let rows = batches_to_rows(batches)?;
        let window = WindowFilter::new(
            &self.block,
            spec,
            has_status,
            relations,
            &self.skip_base,
            chrono::Utc::now(),
        )
        .and_then(|filter| filter.read(rows))
        .map_err(|error| refuse_row(&self.pipeline, &error))?;
        let mut options = RunOptions::new(self.pipeline.clone(), "1970-01-01T00:00:00Z");
        options.backfill = self.backfill.clone();
        let executor = Executor::new(&self.block, table, plan.operations.clone(), options)
            .map_err(|_| ExecutionError::Configuration)?;
        let visited: Vec<runnel_enrich::ExecItem> = match &self.backfill {
            None => window.items,
            Some(_) => {
                let needed = executor
                    .analysis_needs_call(&window.items, self.cache.as_ref())
                    .map_err(|_| {
                        notice::stopped(Stop::INPUT_FAILED, None, Some("backfill"));
                        ExecutionError::Sink
                    })?;
                window
                    .items
                    .into_iter()
                    .zip(needed)
                    .filter_map(|(item, needed)| needed.then_some(item))
                    .collect()
            }
        };
        let mut model = self.models.as_ref().map(|models| models());
        let estimate = executor
            .estimate(
                &visited,
                self.cache.as_ref(),
                model
                    .as_mut()
                    .map(|model| &mut **model as &mut dyn runnel_enrich::Model),
            )
            .map_err(|_| {
                notice::stopped(Stop::INPUT_FAILED, None, Some("estimate"));
                ExecutionError::Sink
            })?;
        // The rows past the run cap wait for a later run: the plan is the only one that counts them.
        let mut skips = window.skipped;
        skips.over_run_cap = estimate.over_run_cap;
        self.found
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(TableEstimate {
                table: table.clone(),
                skips,
                estimate,
            });
        Ok(Vec::new())
    }

    fn produce_supervised(
        &mut self,
        relations: &Relations,
        output: &OutputSpec,
        budget: Duration,
        _: &mut dyn DeduplicationProgress,
    ) -> Result<Vec<RecordBatch>, ExecutionError> {
        self.produce(relations, output, budget)?;
        // The estimate is made: stop before anything commits.
        Err(ExecutionError::Cancelled)
    }
}

/// The model and the cost line of operation `name` of `table`: what the operation will call and the
/// prices that apply, with the online and the batch rate apart.
fn operation_cost(
    block: &EnrichBlock,
    stage: &str,
    table: &str,
    name: &str,
) -> Option<OperationCost> {
    block
        .outputs
        .iter()
        .find(|output| output.table == table)
        .and_then(|output| output.operation(name))
        .map(|operation| OperationCost::of(block, operation, stage))
}

fn table_value(block: &EnrichBlock, stage: &str, found: &TableEstimate) -> Value {
    json!({
        "table": found.table,
        "items": found.estimate.items,
        "skipped": found.skips.total(),
        "skipped_reasons": found.skips.to_json(),
        "items_skipped_too_large": found.estimate.items_skipped_too_large,
        "calls": found.estimate.calls(),
        "cache_hits": found.estimate.cache_hits(),
        "operations": found.estimate.operations.iter().map(|op| json!({
            "operation": op.operation,
            "model": operation_cost(block, stage, &found.table, &op.operation).map(|cost| cost.model),
            "cost": operation_cost(block, stage, &found.table, &op.operation).map(|cost| cost.to_json()),
            "calls": op.calls,
            "cache_hits": op.cache_hits,
            "input_tokens": op.input_tokens,
            "audio_tokens": op.audio_tokens,
            "max_output_tokens": op.max_output_tokens,
            "usd": op.usd,
            "units": op.units.iter().map(|unit| json!({
                "field": unit.name,
                "cached": unit.cached,
                "missing": unit.missing,
            })).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
    })
}

/// The process entry of `runnel-enrich plan`.
pub fn plan(args: &PlanArgs) -> ExitCode {
    ExitCode::from(execute(args, &mut Process))
}

/// Runs the command on `console` and returns its exit code: `0` with an estimate, `2` when the
/// pipeline or its input could not be read.
pub fn execute(args: &PlanArgs, console: &mut dyn Console) -> u8 {
    let json = args.json;
    if args.count_tokens {
        // `plan` must not make provider calls, so the option has no use here.
        notice::stopped(Stop::NOT_STARTED, None, Some("count_tokens"));
        return EXIT_NOT_STARTED;
    }
    let documents = ValidateArgs {
        pipeline: args.pipeline.clone(),
        stage: args.stage.clone(),
        json: false,
    };
    let valid = match validate::check(&documents) {
        Ok(valid) => valid,
        Err(failure) => {
            return start_failed(
                console,
                json,
                None,
                None,
                "configuration_invalid",
                Some(failure_of(failure)),
            );
        }
    };
    crate::validate::warn_if_unpriced(&valid, console);
    let loaded = &valid.loaded;
    notice::begin(&loaded.pipeline_id, None);
    let limits = limits::run_limits(&runnel_core::read_pipeline_limits(args.pipeline.as_deref()));
    let (bucket, prefix) = loaded
        .plan
        .destination()
        .map(|destination| (destination.bucket.clone(), destination.prefix.clone()))
        .unwrap_or_default();
    crate::store::remember_prefix(loaded, &prefix);
    let (real, cache): (Option<DestinationStore>, Arc<dyn ResultCache>) =
        match ProcessStores::open_existing(loaded, &bucket, &prefix) {
            Err(code) => return start_failed(console, json, None, None, code, None),
            Ok(None) => (None, Arc::new(MemoryCache::new())),
            Ok(Some(store)) => match ProcessStores::open_existing(loaded, &bucket, &prefix) {
                Ok(Some(second)) => (
                    Some(store),
                    Arc::new(ResultStore::for_process(second, &prefix)),
                ),
                _ => (None, Arc::new(MemoryCache::new())),
            },
        };
    let models = if args.count_tokens {
        match models::factory(&valid.block) {
            Ok(models) => Some(models),
            Err(_) => return start_failed(console, json, None, None, "model_invalid", None),
        }
    } else {
        None
    };
    let Ok(mut secrets) = composition::secrets() else {
        return start_failed(
            console,
            json,
            None,
            None,
            "RNL-SECRET-BACKEND-UNAVAILABLE",
            None,
        );
    };
    let specs = match output_specs(loaded, &valid) {
        Ok(specs) => specs,
        Err(failure) => {
            return start_failed(
                console,
                json,
                None,
                None,
                "configuration_invalid",
                Some(failure),
            );
        }
    };
    let content_identity = loaded.source_type == runnel_files::SOURCE_TYPE;
    let outputs = match output_configurations(Block::ENRICH, loaded, &specs, content_identity) {
        Ok(outputs) => outputs,
        Err(failure) => {
            return start_failed(
                console,
                json,
                None,
                None,
                "configuration_invalid",
                Some(failure),
            );
        }
    };
    let found = Arc::new(Mutex::new(Vec::new()));
    let input_items = Arc::new(AtomicU64::new(0));
    let producer = PlanProducer {
        backfill: (!args.backfill.is_empty()).then(|| args.backfill.clone()),
        block: valid.block.clone(),
        skip_base: loaded
            .pipeline_dir
            .as_deref()
            .or_else(|| args.pipeline.as_deref().and_then(std::path::Path::parent))
            .unwrap_or(std::path::Path::new("."))
            .to_path_buf(),
        pipeline: loaded.pipeline_id.clone(),
        tables: tables(&valid),
        cache,
        models,
        found: Arc::clone(&found),
        input_items: Arc::clone(&input_items),
    };
    let stage = Stage {
        block: Block::ENRICH,
        specs,
        outputs,
        producer: Box::new(producer),
        runner: output_runner_shared(
            || Err::<DestinationStore, _>("plan_writes_nothing"),
            Arc::new(Mutex::new(Default::default())),
            ProductionPublication,
        ),
        retry_pending: None,
        now: Box::new(chrono::Utc::now),
        memory_bytes: PLAN_MEMORY_BYTES,
    };
    // A backfill estimate reads the input from its start, as the backfill run does.
    let overlay = if args.backfill.is_empty() {
        Overlay {
            real,
            written: BTreeMap::new(),
            counter: 0,
        }
    } else {
        Overlay::fresh()
    };
    let mut clock = SystemClock::default();
    let lease = match runnel_core::commit::object_run_lease_policy(limits.elapsed.as_secs()) {
        Ok(lease) => lease,
        Err(_) => return start_failed(console, json, None, None, "deadline_invalid", None),
    };
    let key = format!("plan-{}", Uuid::new_v4());
    let run_id = runnel_runtime::invocation::chained_run_id(&loaded.pipeline_id, &key, 1);
    // The run ends cancelled by design once the stage has its estimate: only `found` matters.
    let _ = run_derived(
        loaded,
        stage,
        &run_id,
        &Uuid::new_v4().to_string(),
        "plan",
        &limits,
        overlay,
        &mut NoHttp,
        &mut secrets,
        &mut clock,
        &NeverCancelled,
        lease,
    );
    let found = found.lock().unwrap_or_else(PoisonError::into_inner);
    let input_items = input_items.load(Ordering::Relaxed);
    if found.is_empty() && input_items <= item_limit(&valid.block) {
        let note = "the pipeline has no new input rows: nothing would be called";
        if json {
            console.out(&json!({"pipeline": loaded.pipeline_id, "items": 0, "skipped": 0, "skipped_reasons": Skips::default().to_json(), "max_items_per_run": item_limit(&valid.block), "input_items": 0, "over_max_items_per_run": false, "max_calls_per_run": valid.block.limits.as_ref().and_then(|l| l.max_calls_per_run), "max_tokens": valid.block.budget.as_ref().and_then(|b| b.max_tokens), "estimated_tokens": 0, "calls": 0, "cache_hits": 0, "estimated_usd": 0.0, "tables": [], "note": note}).to_string());
        } else {
            console.out(&format!("Plan for {}: {note}.", loaded.pipeline_id));
        }
        return EXIT_SUCCESS;
    }
    report(
        console,
        args,
        &valid.block,
        &loaded.pipeline_id,
        input_items,
        &found,
    );
    EXIT_SUCCESS
}

fn report(
    console: &mut dyn Console,
    args: &PlanArgs,
    block: &EnrichBlock,
    pipeline: &str,
    input_items: u64,
    found: &[TableEstimate],
) {
    let calls: u64 = found.iter().map(|f| f.estimate.calls()).sum();
    let hits: u64 = found.iter().map(|f| f.estimate.cache_hits()).sum();
    let items: u64 = found.iter().map(|f| f.estimate.items).sum();
    let mut skips = Skips::default();
    for table in found {
        skips.add(&table.skips);
    }
    let input: u64 = found.iter().map(|f| f.estimate.input_tokens()).sum();
    let output: u64 = found.iter().map(|f| f.estimate.max_output_tokens()).sum();
    let usd: f64 = found.iter().map(|f| f.estimate.usd()).sum();
    crate::telemetry::usage(&Usage {
        mode: "plan",
        pipeline_id: pipeline,
        outcome: Outcome::Completed,
        calls,
        input_tokens: input,
        output_tokens: output,
        cost: usd,
        retries: runnel_enrich::RetryReasons::default(),
        stop_reason: None,
    });
    let counted: u64 = found.iter().map(|f| f.estimate.count_token_calls).sum();
    let tokens = input.saturating_add(output);
    let total = block.budget.as_ref().and_then(|b| b.max_tokens);
    let period = block.budget.as_ref().and_then(|b| b.period);
    let run_cap = block.limits.as_ref().and_then(|l| l.max_calls_per_run);
    let limit = item_limit(block);
    if args.json {
        console.out(
            &json!({
                "pipeline": pipeline,
                "items": items,
                "skipped": skips.total(),
                "skipped_reasons": skips.to_json(),
                "calls": calls,
                "cache_hits": hits,
                "input_tokens": input,
                "max_output_tokens": output,
                "estimated_usd": usd,
                "count_token_calls": counted,
                "estimated_tokens": tokens,
                "max_tokens": total,
                "period": period.map(runnel_enrich::Period::name),
                "over_max_tokens": total.is_some_and(|cap| tokens > cap),
                "max_items_per_run": limit,
                "input_items": input_items,
                "over_max_items_per_run": input_items > limit,
                "max_calls_per_run": run_cap,
                "over_max_calls_per_run": run_cap.is_some_and(|cap| calls > cap),
                "tables": found.iter().map(|table| table_value(block, pipeline, table)).collect::<Vec<_>>(),
            })
            .to_string(),
        );
        return;
    }
    console.out(&format!("Plan for {pipeline}:"));
    console.out(&format!(
        "  {items} item(s) to enrich, {} skipped.",
        skips.total()
    ));
    for (reason, count) in [
        ("not_in_population", skips.not_in_population),
        ("too_old", skips.too_old),
        ("media_too_small", skips.media_too_small),
        ("media_too_large", skips.media_too_large),
        ("no_file", skips.no_file),
        ("status", skips.status),
        ("skip_list", skips.skip_list),
        ("over_run_cap", skips.over_run_cap),
    ] {
        if count > 0 {
            console.out(&format!("    {reason}: {count}"));
        }
    }
    console.out(&format!(
        "  {calls} model call(s), {hits} result(s) already in the cache."
    ));
    console.out(&format!(
        "  {input} input token(s), at most {output} output token(s)."
    ));
    console.out(&format!("  Estimated cost: at most ${usd:.6}."));
    if let Some(cap) = total
        && tokens > cap
    {
        let each = period.map_or(String::new(), |period| format!(" each {}", period.name()));
        console.out(&format!(
            "  Over {} ({cap}{each}): a run stops at the limit and publishes nothing; paid results stay cached, and the window is published by the run that completes it.",
            crate::limits::stage_key(pipeline)
        ));
    }
    if input_items > limit {
        console.out(&format!(
            "  Input window has {input_items} rows and would exceed enrich.{pipeline}.limits.max_items_per_run ({limit})."
        ));
    }
    if let Some(cap) = run_cap
        && calls > cap
    {
        let rest = skips.over_run_cap;
        if block.mode == runnel_enrich::Mode::Batch {
            console.out(&format!(
                "  Over enrich.{pipeline}.limits.max_calls_per_run ({cap}): a job holds {cap} call(s); {rest} row(s) wait for a later submission."
            ));
        } else {
            console.out(&format!(
                "  Over enrich.{pipeline}.limits.max_calls_per_run ({cap}): a run stops at {cap} call(s); {rest} row(s) wait for a later run."
            ));
        }
    }
    for found in found {
        for op in &found.estimate.operations {
            console.out(&format!(
                "  {}.{}: {} call(s), {} cache hit(s), ${:.6}",
                found.table, op.operation, op.calls, op.cache_hits, op.usd
            ));
            if let Some(cost) = operation_cost(block, pipeline, &found.table, &op.operation) {
                console.out(&format!("    model and cost: {}", cost.line()));
            }
            // An analysis: one call per row that lacks a field, asking the missing fields together.
            for unit in &op.units {
                console.out(&format!(
                    "    field {}: {} row(s) cached, {} row(s) missing",
                    unit.name, unit.cached, unit.missing
                ));
            }
        }
    }
}
