//! The stage that commits a derived output: the input run, the output runs and the commit protocol.
//!
//! A pipeline that derives tables reads the committed view of another pipeline (a `runnel-view`
//! source) or the Parquet objects under a storage prefix (a `files` source). That read is the *input
//! run*. Its sink ([`super::sink`]) captures every page and writes nothing. When the source has read
//! everything, the sink's finish runs [`finish_derived`]: an [`OutputProducer`] (the caller's closure
//! from the captured inputs to each output's rows) runs for every output, and every check completes
//! first, so a failure there commits nothing. Then each output table is written by a nested *output
//! run*, in table order, through the output source family ([`super::family`]) and the same
//! destination writer as any run. The input run commits last, with no object of its own, and that
//! commit advances the origin cursor.
//!
//! Rows move in batches from end to end. The captured input and each output wait in the run's
//! spool files ([`super::spool`]), a producer that streams reads the input batch by batch and hands
//! each result batch on as it is made, and the output family converts one batch at a time into the
//! rows its run writes. The stage therefore holds a few batches, whatever the number of rows. A run
//! with no spool directory holds the input and the outputs in memory, against its memory budget.
//!
//! The outputs commit one by one. A failure of the second leaves the first committed, and the
//! origin cursor where it was, so the next run reads the same increment again, or a larger one
//! when the origin view grew. Each output declares its `primary_key` and is written with
//! `append_deduped` on it, so a retry over a larger window does not duplicate rows. The key of an
//! output run, `H(window, table, n)`, is what makes the retry safe for a run that already
//! succeeded: it returns its stored manifest and is not committed twice. A terminal failure is
//! final for its key (see `docs/operations/orchestrators.md`), so `n` counts the failed
//! runs the window already has, and the retry runs under the next one.

use std::cell::OnceCell;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::RecordBatch;
use chrono::{DateTime, Utc};
use runnel_core::Diagnostic;
use runnel_core::ValidatedConfiguration;
use runnel_core::commit::{
    CommitControlPort, LeasePolicy, RunFailure, RunManifest, TerminalStatus,
    object_run_lease_policy,
};
use runnel_core::execution::{
    CancellationPort, Clock, DeduplicationProgress, ExecutionError, HttpPort, HttpRequest,
    HttpResponse, Limits, SecretPort, SecretValue,
};
use runnel_core::sources::failure::note_failure;
use serde_json::{Value, json};

use super::Block;
use crate::budget::AfterRunBudget;

use super::convert::batch_to_rows;
use super::family;
use super::guard;
use super::output::{OutputConfig, OutputSpec, owner_marker_path, stream_names};
use super::run_key::{Key, probe_key};
use super::shared::SharedControl;
use super::sink::{CaptureSink, Captured, Finisher};
use super::spool::{SpoolConfig, SpoolError, SpoolSession, SpoolWriter, Spooled};

/// The least time an output run needs to start: the shortest run deadline the core accepts for a run
/// (`valid_run_deadline`). The stage checks the time left against it before each output.
const OUTPUT_RUN_MIN: Duration = Duration::from_secs(20);

/// The input relations of a run, held in memory: the typed batches of each input stream by name,
/// with an empty batch for a stream that has no new row.
pub type Relations = BTreeMap<String, Vec<RecordBatch>>;

/// The input relations of a run as the stage keeps them: each input stream by name, in the run's
/// spool or in memory, with an empty relation for a stream that has no new row.
///
/// A producer that streams reads [`Inputs::spooled`] batch by batch. A producer that needs the
/// rows at once asks for [`Inputs::held`], which reads them into memory against the stage's memory
/// budget, once for the whole run.
pub struct Inputs {
    block: Block,
    relations: BTreeMap<String, Spooled>,
    memory_bytes: u64,
    held: OnceCell<Relations>,
}

impl Inputs {
    /// `memory_bytes` is the most [`Inputs::held`] may take. `block` is the block the run is for.
    pub fn new(block: Block, relations: BTreeMap<String, Spooled>, memory_bytes: u64) -> Self {
        Self {
            block,
            relations,
            memory_bytes,
            held: OnceCell::new(),
        }
    }

    /// Each relation, to scan batch by batch.
    pub fn spooled(&self) -> &BTreeMap<String, Spooled> {
        &self.relations
    }

    /// Every relation in memory. Refused, with the limit and the value, when the relations
    /// together pass the stage's memory budget; nothing is read then.
    pub fn held(&self) -> Result<&Relations, ExecutionError> {
        if let Some(held) = self.held.get() {
            return Ok(held);
        }
        let mut total = 0_u64;
        for (name, relation) in &self.relations {
            total = total.saturating_add(relation.array_bytes());
            if total > self.memory_bytes {
                let refusal = super::diagnostic(
                    "RNL-TRANSFORM-LIMIT-EXCEEDED",
                    self.block.stream_path(name),
                    "The origin rows the run buffers for the transform passed its memory budget, so the run stopped before any output committed.",
                );
                eprintln!(
                    "transform: {} at {}: {} ({total} bytes held, budget {})",
                    refusal.code, refusal.path, refusal.message, self.memory_bytes
                );
                note_failure(STAGE_COMPONENT, "input_buffer", &ExecutionError::Budget);
                return Err(ExecutionError::Budget);
            }
        }
        let mut held = Relations::new();
        for (name, relation) in &self.relations {
            let batches = relation
                .load()
                .map_err(|error| spool_failure(&self.block.stream_path(name), &error))?;
            held.insert(name.clone(), batches);
        }
        Ok(self.held.get_or_init(|| held))
    }
}

/// Takes one result batch of an output, in order. An error stops the output's production.
pub type Emit<'a> = dyn FnMut(RecordBatch) -> Result<(), ExecutionError> + 'a;

/// The stage of a derived output: from the captured input relations to the rows of each output.
///
/// A closure `FnMut(&Relations, &OutputSpec, Duration) -> Result<Vec<RecordBatch>, ExecutionError>`
/// is a producer with nothing to prepare.
pub trait OutputProducer {
    /// Checks every output before any of them is produced, so that a refusal commits nothing. Runs
    /// once, after the run knows it has input rows.
    fn prepare(&mut self, _outputs: &[OutputSpec]) -> Result<(), ExecutionError> {
        Ok(())
    }

    /// The rows of one output over `relations`, as Arrow batches in the table's column order.
    /// `budget` is the time the lease leaves the query. A refusal is a [`refused`] error.
    fn produce(
        &mut self,
        relations: &Relations,
        output: &OutputSpec,
        budget: Duration,
    ) -> Result<Vec<RecordBatch>, ExecutionError>;

    /// [`Self::produce`] with the run's lease supervision, for a stage that runs longer than the
    /// lease time to live and must renew the lease while it works (Runnel Enrich's model calls). The
    /// default ignores `progress`: a stage that fits in `budget` needs no renewal.
    fn produce_supervised(
        &mut self,
        relations: &Relations,
        output: &OutputSpec,
        budget: Duration,
        _progress: &mut dyn DeduplicationProgress,
    ) -> Result<Vec<RecordBatch>, ExecutionError> {
        self.produce(relations, output, budget)
    }

    /// [`Self::produce_supervised`] that can also stop once the invocation's `cancellation` is
    /// set. The default ignores it: a stage that cannot stop mid-query is stopped between queries.
    fn produce_cancellable(
        &mut self,
        relations: &Relations,
        output: &OutputSpec,
        budget: Duration,
        progress: &mut dyn DeduplicationProgress,
        _cancellation: &dyn CancellationPort,
    ) -> Result<Vec<RecordBatch>, ExecutionError> {
        self.produce_supervised(relations, output, budget, progress)
    }

    /// The rows of one output over `inputs`, handed to `emit` batch by batch in the table's
    /// column order. The stage calls only this.
    ///
    /// The default holds the input in memory ([`Inputs::held`]) and emits what
    /// [`Self::produce_cancellable`] returns, so its memory grows with the rows. A producer that
    /// can read its input batch by batch overrides it, scans [`Inputs::spooled`] and emits each
    /// result batch as it is made.
    fn produce_streaming(
        &mut self,
        inputs: &Inputs,
        output: &OutputSpec,
        budget: Duration,
        progress: &mut dyn DeduplicationProgress,
        cancellation: &dyn CancellationPort,
        emit: &mut Emit<'_>,
    ) -> Result<(), ExecutionError> {
        let batches =
            self.produce_cancellable(inputs.held()?, output, budget, progress, cancellation)?;
        for batch in batches {
            emit(batch)?;
        }
        Ok(())
    }
}

impl<F> OutputProducer for F
where
    F: FnMut(&Relations, &OutputSpec, Duration) -> Result<Vec<RecordBatch>, ExecutionError>,
{
    fn produce(
        &mut self,
        relations: &Relations,
        output: &OutputSpec,
        budget: Duration,
    ) -> Result<Vec<RecordBatch>, ExecutionError> {
        self(relations, output, budget)
    }
}

/// What an output run needs from the stage: the shared store, the run's identity, and the time and
/// cancellation the invocation leaves it.
pub struct NestedRun<'a, C> {
    pub control: &'a mut SharedControl<C>,
    pub output: &'a OutputConfig,
    pub run_id: &'a str,
    pub attempt_id: &'a str,
    pub owner: &'a str,
    pub limits: &'a Limits,
    /// The output run's lease policy. Its run deadline is the time the invocation has left.
    pub lease_policy: LeasePolicy,
    /// The invocation's cancellation, as a worker view.
    pub cancellation: &'a dyn CancellationPort,
    /// How long the output's publication after its run may take. The outer run's lease sets it:
    /// the publication ends before the lease does and leaves what it did not finish pending.
    pub publication: AfterRunBudget,
}

/// Runs one output table through the destination writer. The composition root supplies it, so this
/// module names no destination provider.
pub type OutputRunner<C> =
    Box<dyn for<'a> FnMut(NestedRun<'a, C>) -> Result<RunManifest, RunFailure>>;

/// Retries pending post-commit publication for an output whose run was already committed,
/// bounded by `remaining` and `cancellation`. Failures are recorded as per-output warnings rather
/// than failing the outer run.
pub type OutputRetry<C> = Box<
    dyn FnMut(
        &mut SharedControl<C>,
        &OutputConfig,
        &str,
        DateTime<Utc>,
        Duration,
        &dyn CancellationPort,
    ),
>;

/// Everything the input run's finish needs, besides what the source read.
pub struct Stage<C> {
    /// The block of the pipeline document the stage runs for. Its refusals point at it.
    pub block: Block,
    /// Outputs in table order.
    pub specs: Vec<OutputSpec>,
    pub outputs: Vec<OutputConfig>,
    pub producer: Box<dyn OutputProducer>,
    pub runner: OutputRunner<C>,
    /// Called when probing an output finds it was already committed in an earlier attempt, so
    /// pending Iceberg snapshots and domain events are still retried before returning.
    pub retry_pending: Option<OutputRetry<C>>,
    /// The time the output key probe asks the store about expired runs at.
    pub now: Box<dyn Fn() -> DateTime<Utc>>,
    /// The memory budget of the stage, in bytes: the working memory of one query, and what a
    /// producer that does not stream holds of the input. A run with no spool directory also holds
    /// the buffered origin rows and the buffered outputs to it.
    pub memory_bytes: u64,
}

/// Runs the input run of a pipeline with derived outputs, then its outputs, and returns the
/// input run's manifest. `control` becomes the one store of the input run and every output run.
#[allow(clippy::too_many_arguments)]
pub fn run_derived<C: CommitControlPort + 'static>(
    loaded: &ValidatedConfiguration,
    stage: Stage<C>,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    limits: &Limits,
    control: C,
    http: &mut impl HttpPort,
    secrets: &mut impl SecretPort,
    clock: &mut impl Clock,
    cancellation: &impl CancellationPort,
    lease_policy: LeasePolicy,
) -> Result<(RunManifest, bool), RunFailure> {
    let names =
        stream_names(loaded).ok_or(RunFailure::Execution(stage.block.input_invalid_code()))?;
    let block = stage.block;
    let shared = SharedControl::new(control);
    let mut outer = shared.clone();
    // The contract version of the stage and of each output pipeline `<stage>--<table>` is read
    // before the origin is read, a query runs or a model is called. The nested run of an output
    // reaches its own check only after the producer has finished, so without this read an output
    // still on an older version would refuse after the work was done, and after the outputs
    // before it had committed. Nothing is written.
    for pipeline_id in std::iter::once(&loaded.pipeline_id)
        .chain(stage.outputs.iter().map(|output| &output.pipeline_id))
    {
        runnel_core::commit::check_current_contract(
            &mut outer,
            pipeline_id,
            Duration::from_secs(10),
        )?;
    }
    let memory_bytes = stage.memory_bytes;
    let budget = lease_policy.work_budget()?;
    // An output run shares the invocation's clock and cancellation. Without a worker view of either, the
    // output run would have no deadline or no cancellation, so the transform is refused before it starts.
    let invocation_clock = clock
        .fork_for_worker()
        .ok_or_else(|| worker_unavailable(block))?;
    let nested_cancellation = cancellation
        .fork_for_worker()
        .ok_or_else(|| worker_unavailable(block))?;
    let context = StageContext {
        limits: limits.clone(),
        attempt_id: attempt_id.to_owned(),
        owner: owner.to_owned(),
        lease: lease_policy,
        budget,
        invocation_clock,
        cancellation: nested_cancellation,
        input_pipeline: loaded.pipeline_id.clone(),
    };
    // The input and the outputs wait in spool files. Without a usable directory they wait in
    // memory, against the stage's memory budget.
    let spool = open_spool(&loaded.pipeline_id, run_id, attempt_id);
    let stage_spool = spool.clone();
    let finisher: Finisher = Box::new(move |captured, progress| {
        finish_spooled(stage, captured, progress, shared, &context, stage_spool)
    });
    runnel_core::commit::run_object_with_destination_pins(
        loaded,
        run_id,
        attempt_id,
        owner,
        limits,
        |_destination| {
            let sink = CaptureSink::new(block, names, memory_bytes, finisher);
            Ok(match spool {
                Some(session) => sink.spooling(session),
                None => sink,
            })
        },
        &mut outer,
        http,
        secrets,
        clock,
        cancellation,
        lease_policy,
        &[],
    )
}

/// The spool of one run, in the directory the environment gives. `None`, with one line that says
/// so, when there is no directory or it cannot be written: the run then holds its rows in memory.
fn open_spool(pipeline_id: &str, run_id: &str, attempt_id: &str) -> Option<Arc<SpoolSession>> {
    let config = SpoolConfig::from_environment()?;
    let identity = format!("{pipeline_id}\n{run_id}\n{attempt_id}");
    match SpoolSession::create(&config, &identity) {
        Ok(session) => Some(session),
        Err(error) => {
            eprintln!(
                "transform: no spool under {}: {error}; the run holds its rows in memory",
                config.dir.display()
            );
            None
        }
    }
}

/// A spool failure that is not a limit, printed with where it happened. The text holds no row.
fn spool_failure(path: &str, error: &SpoolError) -> ExecutionError {
    match error {
        SpoolError::CapExceeded { bytes, max_bytes } => {
            let refusal = super::diagnostic(
                "RNL-TRANSFORM-LIMIT-EXCEEDED",
                path.to_owned(),
                "The rows the run spools to local files for the transform passed the spool byte limit, so the run stopped before any output committed.",
            );
            eprintln!(
                "transform: {} at {}: {} ({bytes} bytes spooled, limit {max_bytes})",
                refusal.code, refusal.path, refusal.message
            );
            ExecutionError::Configuration
        }
        other => {
            eprintln!("transform: {path}: {other}");
            ExecutionError::Sink
        }
    }
}

/// What the end of the input run needs besides the stage and what the source read.
pub struct StageContext {
    pub limits: Limits,
    pub attempt_id: String,
    pub owner: String,
    /// The input run's lease policy. Its time to live bounds each query, and its clock skew allowance
    /// decides when another instance may take over a nested run's lease.
    pub lease: LeasePolicy,
    /// The input run's work budget: its run deadline less the commit tail it reserves.
    pub budget: Duration,
    /// The invocation's clock, as a worker view that shares its origin. The time spent is read here.
    pub invocation_clock: Box<dyn Clock + Send>,
    /// The invocation's cancellation, as a worker view for the output runs.
    pub cancellation: Box<dyn CancellationPort + Send>,
    /// The input pipeline's ID, which owns the output pipeline IDs.
    pub input_pipeline: String,
}

impl StageContext {
    /// The work time the invocation has left.
    pub fn remaining(&self) -> Duration {
        self.budget.saturating_sub(self.invocation_clock.elapsed())
    }
}

/// The component a failure of the stage names (see [`runnel_core::sources::failure`]).
pub const STAGE_COMPONENT: &str = "derived";

/// The steps of the stage, as a failure names them.
pub mod step {
    /// Registering the input relations and preparing the queries.
    pub const PREPARE: &str = "prepare";
    /// One output's query.
    pub const QUERY: &str = "query";
    /// The memory budget of the outputs held between the queries and their runs.
    pub const MEMORY: &str = "memory";
    /// The checks of every output before the first commits: key columns and record limit.
    pub const OUTPUT_CHECK: &str = "output_check";
    /// The conversion of an output's Arrow batches to the rows its run writes.
    pub const CONVERT: &str = "convert";
    /// The claim of the output pipeline IDs.
    pub const CLAIM: &str = "claim";
    /// The lookup of each output's run for this window, and its merge budget.
    pub const OUTPUT_PLAN: &str = "output_plan";
    /// One output's run.
    pub const OUTPUT_RUN: &str = "output_run";
    /// The lease renewal between the steps.
    pub const LEASE: &str = "lease";
}

/// The end of the input run: the stage, then each output run in table order. A failure notes the
/// step it stopped in, which the tool prints beside the outcome. The outputs wait in memory.
pub fn finish_derived<C: CommitControlPort + 'static>(
    stage: Stage<C>,
    captured: Captured,
    progress: &mut dyn DeduplicationProgress,
    control: SharedControl<C>,
    context: &StageContext,
) -> Result<(), ExecutionError> {
    finish_spooled(stage, captured, progress, control, context, None)
}

/// [`finish_derived`] with the outputs kept in the files of `spool`, when the run has one.
pub fn finish_spooled<C: CommitControlPort + 'static>(
    stage: Stage<C>,
    captured: Captured,
    progress: &mut dyn DeduplicationProgress,
    control: SharedControl<C>,
    context: &StageContext,
    spool: Option<Arc<SpoolSession>>,
) -> Result<(), ExecutionError> {
    runnel_core::sources::failure::with_step(STAGE_COMPONENT, step::PREPARE, |at| {
        finish_steps(
            stage,
            captured,
            progress,
            control,
            context,
            spool.as_ref(),
            at,
        )
    })
}

fn finish_steps<C: CommitControlPort + 'static>(
    mut stage: Stage<C>,
    mut captured: Captured,
    progress: &mut dyn DeduplicationProgress,
    mut control: SharedControl<C>,
    context: &StageContext,
    spool: Option<&Arc<SpoolSession>>,
    at: &std::cell::Cell<&'static str>,
) -> Result<(), ExecutionError> {
    let StageContext {
        limits,
        attempt_id,
        owner,
        lease,
        input_pipeline,
        ..
    } = context;
    let lease_ttl = lease.ttl;
    // The origin has nothing the cursor has not consumed: there is nothing to derive.
    if captured.inputs.is_empty() {
        return Ok(());
    }
    // A stream with no new row is an empty relation with its origin schema: a query that joins it plans and
    // reads nothing from it, which is what "no new data" means. The run had rows in another stream,
    // or it would have stopped above.
    let mut relations = std::mem::take(&mut captured.inputs);
    for (name, batch) in &captured.idle {
        if !relations.contains_key(name)
            && let Some(empty) = Spooled::held(vec![batch.clone()])
        {
            relations.insert(name.clone(), empty);
        }
    }
    let block = stage.block;
    let inputs = Inputs::new(block, relations, stage.memory_bytes);
    stage.producer.prepare(&stage.specs)?;
    // Each query runs inside the time the lease leaves it: the lease is renewed before it, and the
    // query is stopped before the lease would run out, so a window cannot fail as a lost lease.
    // Every output is produced and checked here, into the spool, while nothing has committed.
    // An output whose producer gave no batch has no rows and no schema: `None`.
    let mut produced: BTreeMap<String, Option<Spooled>> = BTreeMap::new();
    let mut held_arrow = 0_u64;
    for output in &stage.specs {
        at.set(step::LEASE);
        progress.checkpoint()?;
        let budget = progress.bound_write_timeout(lease_ttl)? + lease_ttl / 2;
        at.set(step::QUERY);
        let path = block.output_path(&output.table);
        let mut writer = SpoolWriter::for_session(spool);
        let held_before = held_arrow;
        let mut emit = |batch: RecordBatch| -> Result<(), ExecutionError> {
            // Everything a nested run could refuse in these rows is found as they arrive.
            at.set(step::OUTPUT_CHECK);
            guard::check_output(
                block,
                &output.table,
                &output.primary_key,
                std::slice::from_ref(&batch),
                (limits.records as u64).saturating_sub(writer.rows()),
            )
            .map_err(refused)?;
            at.set(step::MEMORY);
            writer
                .push(&batch)
                .map_err(|error| spool_failure(&path, &error))?;
            if writer.is_held() {
                // The outputs wait as Arrow in memory: held against the stage's budget.
                guard::check_memory(
                    &block.outputs_path(),
                    held_before.saturating_add(writer.array_bytes()),
                    stage.memory_bytes,
                )
                .map_err(refused)?;
            }
            at.set(step::QUERY);
            Ok(())
        };
        stage.producer.produce_streaming(
            &inputs,
            output,
            budget,
            progress,
            &*context.cancellation,
            &mut emit,
        )?;
        at.set(step::MEMORY);
        if writer.is_held() {
            held_arrow = held_before.saturating_add(writer.array_bytes());
        }
        let spooled = writer
            .finish()
            .map_err(|error| spool_failure(&path, &error))?;
        produced.insert(output.table.clone(), spooled);
    }
    // The input is read; the output runs below need none of it.
    drop(inputs);
    at.set(step::CLAIM);
    claim_output_ids(&mut control, block, input_pipeline, &stage.outputs)?;
    at.set(step::OUTPUT_PLAN);
    let max_view_bytes = limits.total_bytes.min(runnel_core::dedup::MAX_DEDUP_BYTES) as u64;
    let mut keys = Vec::with_capacity(stage.outputs.len());
    for (output, spec) in stage.outputs.iter().zip(&stage.specs) {
        let key = probe_key(
            &mut control,
            &*stage.now,
            context.lease,
            &output.pipeline_id,
            &captured.window,
            &spec.definition_digest(),
        )?;
        if matches!(key, Key::Free(_)) {
            let (view_records, view_bytes) = committed_view(&mut control, output)?;
            guard::check_merge_budget(
                block,
                &output.table,
                produced
                    .get(&output.table)
                    .and_then(Option::as_ref)
                    .map_or(0, Spooled::rows),
                view_records,
                view_bytes,
                limits.records as u64,
                max_view_bytes,
            )
            .map_err(refused)?;
        }
        keys.push(key);
    }
    // Before the first output commits, the time the invocation has left must cover every output that still
    // has to run, at the least an output run takes.
    let pending = keys
        .iter()
        .filter(|key| matches!(key, Key::Free(_)))
        .count();
    let needed = OUTPUT_RUN_MIN.saturating_mul(u32::try_from(pending).unwrap_or(u32::MAX));
    if context.remaining() < needed {
        return Err(deadline_exceeded(block.outputs_path()));
    }
    for (index, key) in keys.into_iter().enumerate() {
        at.set(step::LEASE);
        progress.checkpoint()?;
        at.set(step::OUTPUT_RUN);
        let output = &stage.outputs[index];
        let run_id = match key {
            Key::Done(manifest) => {
                eprintln!(
                    "transform output {}: already committed by run {}",
                    output.table, manifest.run_id
                );
                let remaining = publication_time(progress, context)?;
                if let Some(retry) = stage.retry_pending.as_mut() {
                    retry(
                        &mut control,
                        output,
                        attempt_id,
                        (stage.now)(),
                        remaining,
                        &*context.cancellation,
                    );
                }
                continue;
            }
            Key::Free(run_id) => run_id,
        };
        // The output's policy is read before its rows are staged, so a refusal leaves nothing staged.
        let lease_policy = output_run_policy(context, block, &output.table)?;
        // The outer lease is renewed above and is not renewed again until the next output, so the
        // output's publication ends by the time that lease allows from here.
        let publication = AfterRunBudget::within(publication_time(progress, context)?);
        // The slot keeps the spool file until its run has read it.
        let staged = match produced.remove(&output.table).flatten() {
            Some(spooled) => staged_rows(&spooled),
            None => family::Staged::from_rows(Vec::new()),
        };
        family::stage(&output.pipeline_id, staged);
        let result = (stage.runner)(NestedRun {
            control: &mut control,
            output,
            run_id: &run_id,
            attempt_id,
            owner,
            limits,
            lease_policy,
            cancellation: &*context.cancellation,
            publication,
        });
        family::clear_rows(&output.pipeline_id);
        let output = &stage.outputs[index];
        match result {
            Ok(manifest) if manifest.status == TerminalStatus::Succeeded => {
                eprintln!(
                    "transform output {}: committed by run {run_id}",
                    output.table
                );
            }
            Ok(manifest) => {
                eprintln!(
                    "transform output {}: run {run_id} {}",
                    output.table,
                    manifest
                        .safe_error_code
                        .as_deref()
                        .unwrap_or("did not succeed")
                );
                return Err(if manifest.status == TerminalStatus::Cancelled {
                    ExecutionError::Cancelled
                } else {
                    ExecutionError::Sink
                });
            }
            Err(failure) => {
                eprintln!(
                    "transform output {}: run {run_id} did not start: {}",
                    output.table,
                    failure.safe_code()
                );
                return Err(
                    if failure.safe_code() == runnel_core::raw_names::RAW_FOLDER_OWNED {
                        raw_folder_owned(&output.table)
                    } else {
                        ExecutionError::Sink
                    },
                );
            }
        }
    }
    Ok(())
}

/// The rows of a produced output as its run reads them: pages of at most [`family::PAGE_ROWS`]
/// rows, each converted when the run asks for it, through one JSON buffer that every page reuses.
fn staged_rows(spooled: &Spooled) -> family::Staged {
    let mut batches = spooled.scan();
    let mut current: Option<(RecordBatch, usize)> = None;
    let mut json = Vec::new();
    let pages = std::iter::from_fn(move || {
        loop {
            if let Some((batch, offset)) = &mut current
                && *offset < batch.num_rows()
            {
                let length = family::PAGE_ROWS.min(batch.num_rows() - *offset);
                let page = batch.slice(*offset, length);
                *offset += length;
                return Some(batch_to_rows(&page, &mut json));
            }
            match batches.next()? {
                Ok(batch) => current = Some((batch, 0)),
                Err(error) => {
                    eprintln!("transform: an output could not be read back: {error}");
                    return Some(Err(ExecutionError::Sink));
                }
            }
        }
    });
    family::Staged::new(spooled.rows(), Box::new(pages))
}

/// Marks each output pipeline ID as this transform's, in the control store, before anything
/// commits. An ID that a plain pipeline already uses (its pointer exists with no mark), or that
/// another transform marked, is refused: the nested run would write into that pipeline's view.
fn claim_output_ids<C: CommitControlPort>(
    control: &mut SharedControl<C>,
    block: Block,
    input_pipeline: &str,
    outputs: &[OutputConfig],
) -> Result<(), ExecutionError> {
    let timeout = Duration::from_secs(10);
    let in_use = |output: &OutputConfig| {
        refused(Diagnostic {
            code: "RNL-TRANSFORM-OUTPUT-PIPELINE-IN-USE",
            document: "pipeline",
            path: block.output_path(&output.table),
            message: "The pipeline ID of an output run is used by another pipeline or another transform, so the run would write into its view.",
            http_error: None,
        })
    };
    let mark = serde_json::to_vec(&json!({"input_pipeline": input_pipeline}))
        .map_err(|_| ExecutionError::Sink)?;
    for output in outputs {
        let path = owner_marker_path(&output.pipeline_id);
        // A lost race for the mark is read again once; the input lease keeps another run of this
        // pipeline out, so the second read settles it.
        for _ in 0..2 {
            match control
                .read(&path, timeout)
                .map_err(|_| ExecutionError::Sink)?
            {
                Some(marker) => {
                    let owner: Value = serde_json::from_slice(&marker.bytes).unwrap_or(Value::Null);
                    if owner["input_pipeline"] == input_pipeline {
                        break;
                    }
                    return Err(in_use(output));
                }
                None => {
                    let pointer = runnel_core::commit::pointer_path(&output.pipeline_id);
                    if control
                        .read(&pointer, timeout)
                        .map_err(|_| ExecutionError::Sink)?
                        .is_some()
                    {
                        return Err(in_use(output));
                    }
                    match control.create_immutable(&path, mark.clone(), timeout) {
                        Ok(_) => break,
                        Err(runnel_core::commit::CommitError::ConcurrentModification) => {}
                        Err(_) => return Err(ExecutionError::Sink),
                    }
                }
            }
        }
    }
    Ok(())
}

/// The refusal of an output run that found its raw folder owned by another pipeline. A new
/// pipeline ID gives every output a new ID (`pipeline--table`), so an older pipeline's marker
/// on the same `raw_path` and stream refuses the new one before it writes anything.
fn raw_folder_owned(table: &str) -> ExecutionError {
    refused(Diagnostic {
        code: "RNL-TRANSFORM-OUTPUT-RAW-FOLDER-OWNED",
        document: "destination",
        path: format!("/raw_path (output {table})"),
        message: "The raw folder of this output belongs to another pipeline, so its run stopped before writing. A new pipeline ID gives the output a new ID, which cannot publish into the folder an older pipeline owns. Set a raw_path of its own in the pipeline's output block, or keep the old pipeline ID.",
        http_error: None,
    })
}

/// A stage refusal, printed with its registered code and pointer. The run fails before any commit.
pub fn refused(diagnostic: Diagnostic) -> ExecutionError {
    eprintln!(
        "transform: {} at {}: {}",
        diagnostic.code, diagnostic.path, diagnostic.message
    );
    ExecutionError::Configuration
}

/// The refusal of a run whose time left cannot cover the next output. Printed with its registered code. The
/// run fails with the outputs committed so far, and the next run replays them by key.
fn deadline_exceeded(path: String) -> ExecutionError {
    refused(Diagnostic {
        code: "RNL-TRANSFORM-DEADLINE-EXCEEDED",
        document: "pipeline",
        path,
        message: "The run deadline left too little time for the next output table, so the run stopped without committing it.",
        http_error: None,
    })
}

/// The refusal of a transform whose clock or cancellation has no worker view. Printed with its registered
/// code before the input run starts, so nothing is committed.
fn worker_unavailable(block: Block) -> RunFailure {
    let diagnostic = Diagnostic {
        code: "RNL-TRANSFORM-WORKER-UNAVAILABLE",
        document: "pipeline",
        path: block.path(),
        message: "The run's clock or cancellation signal has no worker view, so the output runs could not share its deadline or its cancellation. Nothing is committed.",
        http_error: None,
    };
    eprintln!(
        "transform: {} at {}: {}",
        diagnostic.code, diagnostic.path, diagnostic.message
    );
    RunFailure::Execution(diagnostic.code)
}

/// The lease policy of the output run that starts now. Its run deadline is the whole seconds the invocation
/// has left, so the output run ends before the input run's own work budget does.
fn output_run_policy(
    context: &StageContext,
    block: Block,
    table: &str,
) -> Result<LeasePolicy, ExecutionError> {
    let path = block.output_path(table);
    let remaining = context.remaining();
    if remaining < OUTPUT_RUN_MIN {
        return Err(deadline_exceeded(path));
    }
    object_run_lease_policy(remaining.as_secs()).map_err(|_| deadline_exceeded(path))
}

/// How long the publications after the next output run may take: what the outer run's lease
/// allows (it is renewed first when due, and the publication ends a third of its time to live
/// before it lapses, as a checkpoint publication does), and no more than the invocation has left.
fn publication_time(
    progress: &mut dyn DeduplicationProgress,
    context: &StageContext,
) -> Result<Duration, ExecutionError> {
    let remaining = context.remaining();
    Ok(progress
        .lease_window()?
        .map_or(remaining, |window| window.min(remaining)))
}

/// The records and bytes the output's committed view holds: the merge of the next run reads them
/// with the new rows.
fn committed_view<C: CommitControlPort>(
    control: &mut SharedControl<C>,
    output: &OutputConfig,
) -> Result<(u64, u64), ExecutionError> {
    let stream_key = runnel_core::commit::stream_key(None, &output.table);
    let view = runnel_core::commit::resolve_stream_view(
        control,
        &output.pipeline_id,
        &stream_key,
        Duration::from_secs(10),
    )
    .map_err(|_| ExecutionError::Sink)?;
    Ok(view.map_or((0, 0), |view| {
        view.objects
            .iter()
            .fold((0_u64, 0_u64), |(records, bytes), object| {
                (
                    records.saturating_add(object.records),
                    bytes.saturating_add(object.bytes),
                )
            })
    }))
}

/// An HTTP port for a run that makes no request: the output family reads memory.
pub struct NoHttp;

impl HttpPort for NoHttp {
    fn send(
        &mut self,
        _request: &HttpRequest,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        Err(ExecutionError::Http)
    }
}

/// A secret port for a run that resolves none: the output family has no secret reference, and the
/// destination credential of an output run is resolved before the input run starts.
pub struct NoSecrets;

impl SecretPort for NoSecrets {
    fn access(&mut self, _secret: &str, _timeout: Duration) -> Result<SecretValue, ExecutionError> {
        Err(ExecutionError::Secret)
    }
}

#[cfg(all(test, feature = "gcs"))]
#[path = "../../tests/unit/derived/run/tests.rs"]
mod tests;
