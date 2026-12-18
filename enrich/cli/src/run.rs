//! `runnel-enrich run`: enrich what Runnel committed, and write each output table to the pipeline's GCS or
//! local destination.
//!
//! The command does what `runnel-transform run` does for a transform pipeline, step for step: read the limits
//! and the transport pin, load the documents offline and check the `enrich` stage ([`crate::validate`]),
//! load them again with the run's ports, then run the logical run the idempotency key names. The run is
//! the input run of the shared derived-output runner (`runnel_runtime::derived`). It reads its source
//! (the committed view of another pipeline through a `runnel-view` source, or Parquet under a
//! prefix through a `files` source) and writes nothing. When the source has read everything, the
//! runner's finish calls [`EnrichProducer`] for each output table and writes each result through a
//! nested run of the output pipeline `<pipeline>--<table>`, then commits the source cursor.
//! Commit protocol, lease, run record and idempotency-key reuse are the core's.
//!
//! The JSON result and the exit codes are `runnel-transform run`'s: `2` for a run that could not start, `3` for
//! a failed run (a calls stop, the breaker, a model that refuses the credentials), `4` for a
//! cancelled one. A run that would pass a token total (`budget.max_tokens`, or the installation's
//! `RUNNEL_TOKEN_LIMIT`) makes no further call, publishes nothing of its window and exits `0` with
//! status `limit_reached` and a `limit` object. The result adds `provider_calls`, `cache_hits`, `cost_usd`, `skipped` and the token
//! totals of the run.

use runnel_core::destinations::DestinationStore;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use runnel_core::commit::hidden_area::hidden_root;
use runnel_core::commit::{CommitControlPort, RunFailure, RunManifest, TerminalStatus};
use runnel_core::destinations::RunResult;
use runnel_core::execution::SystemClock;
use runnel_core::execution::{CancellationPort, Clock, HttpPort, Limits, ObjectPort, SecretPort};
use runnel_core::{ValidatedConfiguration, ValidationFailure};
use runnel_enrich::LockError;
use runnel_runtime::cancellation::{self, SignalCancellation};
use runnel_runtime::cloud_execution::{attach_cloud_run_execution, cloud_run_execution_reference};
use runnel_runtime::composition;
use runnel_runtime::derived::Block;
use runnel_runtime::derived::output::{
    OutputConfig, OutputSpec, destination_value, output_configurations,
};
use runnel_runtime::derived::publication::{
    Catalogs, ProductionPublication, PublicationDriver, output_needs_publication,
    output_retry_shared, output_runner_reporting, retry_idle_outputs,
};
use runnel_runtime::derived::run::{NoHttp, OutputProducer, Stage, run_derived};
use runnel_runtime::exit::{EXIT_SUCCESS, failed_exit_code, run_failure_exit_code};
use runnel_runtime::invocation::{
    chained_run_id, configured_pipeline_digest, pipeline_digest_matches, runs_again,
    valid_idempotency_key,
};
use runnel_runtime::limits;
use runnel_runtime::resources::{self, ResourceArgs};
use runnel_runtime::result::{
    self, Console, Process, RunLogEvent, committed_attempt, emit_run_log_events, idle_published,
    resources_invalid, run_resources_event, start_failed,
};
use runnel_runtime::{load, log, panic_hook};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::batch::blobs::{Blobs, GcsBlobs, LocalBlobs};
use crate::batch::{BatchStage, BatchStore, WAITING_FOR_BATCH, Waiting};
use crate::documents::{self, GCS, LOCAL};
use crate::enrich::{
    EnrichProducer, SharedLimit, SharedStats, SharedTotals, SharedWaiting, Totals,
};
use crate::ledger;
pub use crate::limit_result::{LIMIT_REACHED, limit_value};
use crate::limit_result::{emit_limit_event, print_limit};
use crate::models;
use crate::notice::{self, Stop, Warning};
use crate::plans::{TablePlan, plan_output};
use crate::stats;
use crate::store::{ProcessStores, ResultStore};
use crate::telemetry::Outcome;
use crate::validate::{self, Valid, ValidateArgs};

/// The most runs one invocation chains with `--max-runs`.
const MAX_RUNS: u32 = 1000;

#[derive(clap::Args, Clone, Default)]
pub struct RunArgs {
    /// Pipeline document that holds the `enrich` stage. It names its source and
    /// destination documents itself.
    #[arg(long)]
    pub pipeline: Option<PathBuf>,
    /// The stage of the Pipeline to run: its key under `enrich`. Needed only when the Pipeline
    /// holds more than one.
    #[arg(long)]
    pub stage: Option<String>,
    /// Names this run: a run started again with the same key returns the outcome of the first
    /// instead of running twice.
    #[arg(long)]
    pub idempotency_key: Option<String>,
    /// Print the result, or the failure, as JSON.
    #[arg(long)]
    pub json: bool,
    #[command(flatten)]
    pub resources: ResourceArgs,
    /// Run again, up to this many runs in all (1 to 1000), while each succeeds leaving windows for
    /// the next (`windows_remaining`). Each run has its own deadline and limits.
    #[arg(long, default_value_t = 1)]
    pub max_runs: u32,
    /// Backfill these analysis fields (comma-separated): the input is read from its start, and each
    /// row that lacks one of them asks the model once, for the missing fields only. The cursor of
    /// the pipeline is not moved, and rows that need nothing make no call.
    #[arg(long, value_delimiter = ',')]
    pub backfill: Vec<String>,
}

impl RunArgs {
    /// The same documents, as the arguments of `runnel-enrich validate`.
    pub fn validate_args(&self) -> ValidateArgs {
        ValidateArgs {
            pipeline: self.pipeline.clone(),
            stage: self.stage.clone(),
            json: false,
        }
    }
}

/// The process entry of `runnel-enrich run`.
pub fn run(args: &RunArgs) -> ExitCode {
    // First, so a SIGTERM that arrives while the run is still loading cancels it instead of
    // killing it.
    cancellation::reset();
    if cancellation::install_signal_handler().is_err() {
        return ExitCode::from(start_failed(
            &mut Process,
            args.json,
            None,
            None,
            "signal_handler_unavailable",
            None,
        ));
    }
    ExitCode::from(execute(args, &SignalCancellation, &mut Process))
}

/// The refusals of the checks as the failure a run that cannot start prints.
pub fn failure_of(found: validate::Failure) -> ValidationFailure {
    ValidationFailure(
        found
            .0
            .into_iter()
            .map(validate::in_stage)
            .map(|d| runnel_core::Diagnostic {
                code: d.code,
                document: d.document,
                path: d.path,
                message: d.message,
                http_error: None,
            })
            .collect(),
    )
}

/// The output tables of the block, as the shared runner reads them: the definition digest takes the
/// output's enrichment digest, so a change of model, prompt or taxonomy is another output.
pub fn output_specs(
    loaded: &ValidatedConfiguration,
    valid: &Valid,
) -> Result<Vec<OutputSpec>, ValidationFailure> {
    let destination = destination_value(loaded);
    let mut specs = Vec::with_capacity(valid.block.outputs.len());
    for output in &valid.block.outputs {
        let schema = destination
            .pointer(&format!("/stream_schemas/{}", output.table))
            .filter(|schema| schema.is_object())
            .cloned()
            .ok_or_else(|| {
                failure_of(validate::Failure(vec![runnel_enrich::Diagnostic::new(
                    "ENR-STREAM-SCHEMA-MISSING",
                    "pipeline",
                    format!(
                        "{}/outputs/{}/schema",
                        crate::limits::stage_pointer(&loaded.pipeline_id),
                        output.table
                    ),
                    "An output table has no `schema` under `outputs.<table>` of its enrich stage.",
                )]))
            })?;
        let digest = valid
            .outputs
            .iter()
            .find(|report| report.table == output.table)
            .map(|report| report.digest.clone())
            .unwrap_or_default();
        // The greatest `_runnel_enrich_enriched_at` wins a key unless the block names another column.
        let order_by = output.order_by.clone().or_else(|| {
            let declared = schema.pointer("/properties/_runnel_enrich_enriched_at/format");
            declared
                .is_some_and(|format| format == "date-time")
                .then(|| "_runnel_enrich_enriched_at".to_owned())
        });
        specs.push(OutputSpec {
            table: output.table.clone(),
            sql: digest,
            primary_key: output.primary_key.clone(),
            order_by,
            schema,
        });
    }
    Ok(specs)
}

/// The planned operations of each output table of the block.
pub fn tables(valid: &Valid) -> BTreeMap<String, TablePlan> {
    valid
        .block
        .outputs
        .iter()
        .map(|output| {
            (
                output.table.clone(),
                plan_output(&valid.block, output, &valid.files),
            )
        })
        .collect()
}

/// Everything the run of one enrich pipeline takes, besides its ports.
pub struct Invocation<'a> {
    pub loaded: &'a ValidatedConfiguration,
    pub valid: &'a Valid,
    pub run_id: &'a str,
    pub attempt_id: &'a str,
    pub owner: &'a str,
    pub limits: &'a Limits,
    pub deadline_seconds: u64,
    /// The memory budget of the stage, in bytes (`runnel_runtime::resources::transform_memory_bytes`).
    pub memory_bytes: u64,
    /// The stage: from the captured input rows to the rows of each output table.
    pub producer: Box<dyn OutputProducer>,
}

/// Runs the pipeline: opens each output's catalog, executes the input run (whose finish enriches,
/// writes and publishes each output), and retries pending output publications if the outer run
/// ends idle.
#[allow(clippy::too_many_arguments)]
pub fn run_enrich_pipeline<C, O, F, D>(
    invocation: Invocation<'_>,
    control: C,
    objects: F,
    http: &mut impl HttpPort,
    secrets: &mut impl SecretPort,
    clock: &mut impl Clock,
    cancellation: &impl CancellationPort,
    mut driver: D,
) -> RunResult
where
    C: CommitControlPort + 'static,
    O: ObjectPort,
    F: Fn() -> Result<O, &'static str> + 'static,
    D: PublicationDriver + Clone + 'static,
{
    let Invocation {
        loaded,
        valid,
        run_id,
        attempt_id,
        owner,
        limits,
        deadline_seconds,
        memory_bytes,
        producer,
    } = invocation;
    let specs = output_specs(loaded, valid).map_err(refused_start)?;
    let content_identity = loaded.source_type == runnel_files::SOURCE_TYPE;
    let outputs = output_configurations(Block::ENRICH, loaded, &specs, content_identity)
        .map_err(refused_start)?;
    let mut prepared_catalogs = Catalogs::new();
    for output in &outputs {
        prepared_catalogs.insert(
            output.table.clone(),
            driver.prepare_catalog(&output.loaded, secrets)?,
        );
    }
    let catalogs = Arc::new(Mutex::new(prepared_catalogs));
    let retry = outputs
        .iter()
        .any(|output| output_needs_publication(&output.loaded));
    let lease_policy = runnel_core::commit::object_run_lease_policy(deadline_seconds)?;
    let deadline = Duration::from_secs(deadline_seconds);
    let warnings = Arc::new(Mutex::new(Vec::<String>::new()));
    let mut shared_control = runnel_runtime::derived::shared::SharedControl::new(control);
    let local = outputs.iter().all(|output| {
        output.loaded.destination_type == LOCAL
            && !runnel_runtime::flat_parts::declares(&output.loaded)
            && !output.loaded.plan.lands_files()
            && !runnel_iceberg::declares_iceberg_table(&output.loaded.destination_bytes)
    });
    let committed = runnel_runtime::derived::table::CommittedTables::default();
    let runner = if crate::output::all_tables(&outputs) {
        crate::output::table_runner(&committed)
    } else if local {
        crate::output::local_runner(objects, driver.clone())
    } else {
        output_runner_reporting(
            objects,
            Arc::clone(&catalogs),
            driver.clone(),
            Arc::clone(&warnings),
        )
    };
    let stage = Stage {
        block: Block::ENRICH,
        specs,
        outputs,
        producer,
        runner,
        retry_pending: Some(output_retry_shared(
            Arc::clone(&catalogs),
            Arc::clone(&warnings),
            driver.clone(),
        )),
        now: Box::new(chrono::Utc::now),
        memory_bytes,
    };
    let (mut manifest, reused) = run_derived(
        loaded,
        stage,
        run_id,
        attempt_id,
        owner,
        limits,
        shared_control.clone(),
        http,
        secrets,
        clock,
        cancellation,
        lease_policy,
    )?;
    if let Ok(mut key_done_warnings) = warnings.lock() {
        manifest.publication_warnings.append(&mut key_done_warnings);
    }
    if let Ok(mut tables) = committed.lock() {
        manifest.external_outputs.append(&mut tables);
    }
    if manifest.status == TerminalStatus::Succeeded && (reused || manifest.idle.is_some()) && retry
    {
        let specs = output_specs(loaded, valid).map_err(refused_start)?;
        let retry_outputs: Vec<OutputConfig> =
            output_configurations(Block::ENRICH, loaded, &specs, content_identity)
                .map_err(refused_start)?;
        retry_idle_outputs(
            run_id,
            attempt_id,
            clock,
            deadline,
            cancellation,
            &retry_outputs,
            &mut shared_control,
            &catalogs,
            &mut driver,
            &mut manifest,
        );
    }
    Ok((manifest, reused))
}

fn refused_start(failure: ValidationFailure) -> RunFailure {
    for diagnostic in &failure.0 {
        notice::stopped(Stop::REFUSED, Some(diagnostic.code), Some("validate"));
    }
    RunFailure::Execution("enrich_invalid")
}

/// Checks the taxonomy locks of the block's classifications against the store, writing the lock of a
/// version that has none. A version whose labels changed is refused before the run starts.
fn lock_taxonomies(
    valid: &Valid,
    pipeline_id: &str,
    store: &ResultStore<DestinationStore>,
) -> Result<(), ValidationFailure> {
    let at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    for output in &valid.block.outputs {
        for identity in plan_output(&valid.block, output, &valid.files).taxonomies {
            match runnel_enrich::ensure_lock(store, pipeline_id, &identity, &at) {
                Ok(_) => {}
                Err(LockError::Edited(diagnostic)) => {
                    return Err(failure_of(validate::Failure(vec![diagnostic])));
                }
                Err(_) => {
                    notice::stopped(Stop::CACHE_FAILED, None, Some("taxonomy_lock"));
                    return Err(failure_of(validate::Failure(vec![
                        runnel_enrich::Diagnostic::new(
                            "ENR-RESULT-CACHE-FAILED",
                            "pipeline",
                            "/enrich",
                            "The result store failed, so the run stopped: it never pays for a result it cannot keep.",
                        ),
                    ])));
                }
            }
        }
    }
    Ok(())
}

/// Records what a committed run did, and runs the drift check of each classification that sets it.
/// The run has committed, so a failure here is reported on stderr and changes nothing: the stats of
/// that run are missing from the drift window, and the drift check is made by the
/// next run or by `runnel-enrich taxonomy drift`.
fn record_run(
    valid: &Valid,
    pipeline_id: &str,
    store: &ResultStore<DestinationStore>,
    run: &SharedStats,
) {
    let collected = run.all();
    if collected.is_empty() {
        return;
    }
    if stats::write_run(store, pipeline_id, &collected).is_err() {
        notice::warning(Warning::StatsNotRecorded, Some("stats"));
        return;
    }
    crate::taxonomy::drift::after_run(
        valid,
        store,
        chrono::Utc::now(),
        &mut crate::taxonomy::drift::production_announcer(),
    );
}

/// Loads the stage the run executes. Its source is the Pipeline's own committed view or a
/// `runnel-view` or `files` source, which sends no request, so no port is needed to load it.
fn load_for_run(args: &RunArgs) -> Result<ValidatedConfiguration, ValidationFailure> {
    load::load_executable_stage(
        args.pipeline.as_deref(),
        runnel_core::transform::Tool::Enrich,
        args.stage.as_deref(),
        documents::register,
    )
}

/// Runs the command and returns the process exit code. See the module documentation for the steps.
pub fn execute<K: CancellationPort>(
    args: &RunArgs,
    cancellation: &K,
    console: &mut dyn Console,
) -> u8 {
    let json = args.json;
    // The pipeline's limits are read first: loading may already read the origin, within them.
    let limits = limits::run_limits(&runnel_core::read_stage_limits(
        args.pipeline.as_deref(),
        runnel_core::transform::Tool::Enrich,
        args.stage.as_deref(),
    ));
    // When a pin is set, the bytes the transport settings came from are checked against it, so a
    // file that is not the pinned one never configures the run.
    let transport = runnel_core::read_pipeline_transport(args.pipeline.as_deref());
    if let Some(digest) = &transport.pipeline_sha256
        && !pipeline_digest_matches(digest, configured_pipeline_digest().as_deref())
    {
        return start_failed(
            console,
            json,
            None,
            None,
            "RNL-RUN-PIPELINE-CONFIG-MISMATCH",
            None,
        );
    }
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
    let valid = match validate::check(&args.validate_args()) {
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
    validate::warn_if_unpriced(&valid, console);
    // From here every event of the process names the pipeline, including a start failure.
    panic_hook::set_pipeline(&valid.loaded.pipeline_id);
    notice::begin(&valid.loaded.pipeline_id, None);
    if !pipeline_digest_matches(
        &valid.loaded.report.pipeline_sha256,
        configured_pipeline_digest().as_deref(),
    ) {
        return start_failed(
            console,
            json,
            None,
            None,
            "RNL-RUN-PIPELINE-CONFIG-MISMATCH",
            None,
        );
    }
    // Local secrets are checked before the run opens anything. Cloud secrets keep their lazy
    // access, so their preflight waits for the full load.
    if secrets.is_local()
        && let Err(code) = secrets.preflight(&valid.loaded.plan)
    {
        return start_failed(console, json, None, None, code, None);
    }
    let mut clock = SystemClock::default();
    let mut loaded = match load_for_run(args) {
        Ok(loaded) => loaded,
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
    if let Err(code) = secrets.preflight(&loaded.plan) {
        return start_failed(console, json, None, None, code, None);
    }
    let pipeline =
        runnel_core::transform::pipeline_document(&valid.loaded.pipeline_bytes).unwrap_or_default();
    let resources = args.resources.clone().with_pipeline_defaults(&pipeline);
    if resources.apply(&mut loaded.plan, 1).is_err() {
        return resources_invalid(console, json, &resources);
    }
    let deadline_seconds = limits.elapsed.as_secs();
    // A GCS or local destination keeps its run state in its own bucket or directory.
    let (bucket, prefix) = loaded
        .plan
        .destination()
        .map(|destination| (destination.bucket.clone(), destination.prefix.clone()))
        .unwrap_or_default();
    crate::store::remember_prefix(&loaded, &prefix);
    let generated_idempotency_key = args
        .idempotency_key
        .is_none()
        .then(|| Uuid::new_v4().to_string());
    let idempotency_key = args
        .idempotency_key
        .clone()
        .or_else(|| generated_idempotency_key.clone())
        .expect("one idempotency key was selected");
    let display_idempotency_key = generated_idempotency_key.as_deref();
    if !valid_idempotency_key(&idempotency_key) {
        return start_failed(
            console,
            json,
            None,
            None,
            "RNL-RUN-IDEMPOTENCY-KEY-INVALID",
            None,
        );
    }
    if !runnel_core::commit::valid_run_deadline(deadline_seconds) {
        return start_failed(
            console,
            json,
            None,
            display_idempotency_key,
            "deadline_invalid",
            None,
        );
    }
    if !(1..=MAX_RUNS).contains(&args.max_runs) {
        return start_failed(
            console,
            json,
            None,
            display_idempotency_key,
            "RNL-RUN-MAX-RUNS-INVALID",
            None,
        );
    }
    // The model is built once to check its settings: a refusal here is a run that cannot start.
    let models = match models::factory(&valid.block) {
        Ok(models) => models,
        Err(_) => {
            return start_failed(
                console,
                json,
                None,
                display_idempotency_key,
                "configuration_invalid",
                Some(failure_of(validate::Failure(vec![
                    runnel_enrich::Diagnostic::new(
                        "ENR-FIELD-INVALID",
                        "pipeline",
                        "/enrich/model",
                        "The model settings do not give a Vertex endpoint: check the project, the location, the name and the endpoint.",
                    ),
                ]))),
            );
        }
    };
    // The result cache and the taxonomy locks share one store of the destination.
    let results = match ProcessStores::open(&loaded, &bucket, &prefix) {
        Ok(store) => Arc::new(ResultStore::for_process(store, &prefix)),
        Err(code) => return start_failed(console, json, None, display_idempotency_key, code, None),
    };
    notice::begin(&loaded.pipeline_id, None);
    if let Err(failure) = lock_taxonomies(&valid, &loaded.pipeline_id, &results) {
        return start_failed(
            console,
            json,
            None,
            display_idempotency_key,
            "configuration_invalid",
            Some(failure),
        );
    }
    // The installation's total (`RUNNEL_TOKEN_LIMIT`), when one is set.
    let global = match ledger::open_from_env() {
        Ok(global) => global,
        Err(refusal) => {
            return start_failed(
                console,
                json,
                None,
                display_idempotency_key,
                "configuration_invalid",
                Some(failure_of(validate::Failure(vec![
                    runnel_enrich::Diagnostic::new(
                        refusal.code,
                        "pipeline",
                        "",
                        "The installation's token limit cannot be applied.",
                    )
                    .with_detail(&refusal.message),
                ]))),
            );
        }
    };
    let batch = if valid.block.mode == runnel_enrich::Mode::Batch {
        match batch_stage(
            &valid,
            &loaded.pipeline_id,
            &loaded.destination_type,
            &bucket,
            &prefix,
            &results,
        ) {
            Ok(stage) => Some(Arc::new(stage.with_global(global.clone()))),
            Err(code) => {
                return start_failed(console, json, None, display_idempotency_key, code, None);
            }
        }
    } else {
        None
    };
    let execution_reference = cloud_run_execution_reference();
    attach_cloud_run_execution(&mut loaded, execution_reference.clone());
    panic_hook::set_pipeline(&loaded.pipeline_id);
    let mut runs = 0;
    loop {
        runs += 1;
        let run_id = chained_run_id(&loaded.pipeline_id, &idempotency_key, runs);
        panic_hook::set_run(&run_id);
        notice::begin(&loaded.pipeline_id, Some(&run_id));
        let attempt_id = Uuid::new_v4().to_string();
        let day = chrono::Utc::now().date_naive();
        // The instance is read only when the event is printed.
        if log::enabled("DEBUG") {
            let mut event = run_resources_event(
                &run_id,
                resources::instance_limits(),
                loaded.plan.resources(),
            );
            event["pipeline_id"] = serde_json::json!(loaded.pipeline_id);
            log::emit(&event);
        }
        emit_run_log_events(
            &loaded,
            RunLogEvent {
                run_id: &run_id,
                invocation_id: &attempt_id,
                committed_attempt_id: None,
                phase: "invocation",
                state: "started",
                error_code: None,
                http_error: None,
                execution_failure: None,
                history_error: None,
                execution_reference: execution_reference.as_deref(),
                published: None,
                step_failure: None,
            },
        );
        let totals = SharedTotals::default();
        let batch_waiting = SharedWaiting::default();
        let limit_stop = SharedLimit::default();
        let waiting: Vec<String> = tables(&valid)
            .into_values()
            .flat_map(|plan| plan.waiting)
            .collect();
        let run_stats = SharedStats::default();
        let result = (|| {
            let owner = format!("local-{attempt_id}");
            let objects = ProcessStores::objects(&loaded, &bucket);
            let backfill: Vec<String> = args.backfill.clone();
            let producer = || -> Box<dyn OutputProducer> {
                let mut producer = EnrichProducer::new(
                    valid.block.clone(),
                    loaded.pipeline_id.clone(),
                    tables(&valid),
                    results.clone(),
                    Arc::clone(&models),
                    totals.clone(),
                )
                .with_stats(run_id.clone(), run_stats.clone())
                .with_limits(global.clone(), limit_stop.clone());
                if let Some(stage) = &batch {
                    producer = producer.with_batch(Arc::clone(stage), batch_waiting.clone());
                } else {
                    producer = producer.with_spend(crate::spend::Journal::new(
                        results.clone(),
                        &loaded.pipeline_id,
                        day,
                        &attempt_id,
                        valid.block.rate.max_concurrency > 1,
                    ));
                }
                producer.skip_base = loaded
                    .pipeline_dir
                    .as_deref()
                    .or_else(|| args.pipeline.as_deref().and_then(std::path::Path::parent))
                    .unwrap_or(std::path::Path::new("."))
                    .to_path_buf();
                producer.backfill = (!backfill.is_empty()).then(|| backfill.clone());
                Box::new(producer)
            };
            let invocation = |producer: Box<dyn OutputProducer>| Invocation {
                loaded: &loaded,
                valid: &valid,
                run_id: &run_id,
                attempt_id: &attempt_id,
                owner: &owner,
                limits: &limits,
                deadline_seconds,
                memory_bytes: resources::transform_memory_bytes(),
                producer,
            };
            // A backfill reads the input from its start over an isolated input control so the
            // pipeline's cursor is neither read nor moved, while routing output-table commits,
            // verification and view reads to the real destination store.
            let real =
                ProcessStores::open(&loaded, &bucket, &prefix).map_err(RunFailure::Execution)?;
            if args.backfill.is_empty() {
                run_enrich_pipeline(
                    invocation(producer()),
                    real,
                    objects,
                    &mut NoHttp,
                    &mut secrets,
                    &mut clock,
                    cancellation,
                    ProductionPublication,
                )
            } else {
                let control = BackfillControl {
                    input_pipeline: loaded.pipeline_id.clone(),
                    memory: crate::plan::Overlay::fresh(),
                    real,
                };
                run_enrich_pipeline(
                    invocation(producer()),
                    control,
                    objects,
                    &mut NoHttp,
                    &mut secrets,
                    &mut clock,
                    cancellation,
                    ProductionPublication,
                )
            }
        })();
        let usage = totals.get();
        crate::telemetry::usage(&crate::telemetry::Usage {
            mode: "run",
            pipeline_id: &loaded.pipeline_id,
            outcome: if batch_waiting.get().is_some() {
                Outcome::WaitingForBatch
            } else if limit_stop.get().is_some() {
                Outcome::LimitReached
            } else if result.is_ok() {
                Outcome::Completed
            } else {
                Outcome::Failed
            },
            calls: usage.provider_calls,
            input_tokens: usage.input_tokens,
            output_tokens: usage.output_tokens,
            cost: usage.cost_usd,
            retries: usage.retries,
            stop_reason: notice::first_stop().map(Stop::name),
        });
        // A window that waits for its batch jobs committed nothing, and that is no failure.
        if let Some(found) = batch_waiting.get() {
            emit_run_log_events(
                &loaded,
                RunLogEvent {
                    run_id: &run_id,
                    invocation_id: &attempt_id,
                    committed_attempt_id: None,
                    phase: "run",
                    state: WAITING_FOR_BATCH,
                    error_code: None,
                    http_error: None,
                    execution_failure: None,
                    history_error: None,
                    execution_reference: execution_reference.as_deref(),
                    published: None,
                    step_failure: None,
                },
            );
            print_waiting(
                console,
                json,
                &run_id,
                display_idempotency_key,
                &found,
                &totals.get(),
            );
            return EXIT_SUCCESS;
        }
        // A window that stopped at a token total published nothing, and that is no failure: the
        // paid results are in the cache, and a scheduler must not retry in a loop.
        if let Some(found) = limit_stop.get() {
            emit_limit_event(&loaded.pipeline_id, &run_id, &found);
            print_limit(
                console,
                json,
                &run_id,
                display_idempotency_key,
                &found,
                &totals.get(),
            );
            return EXIT_SUCCESS;
        }
        let (terminal_state, error_code) = runnel_core::commit::run_outcome_state(&result);
        let committed_attempt_id = committed_attempt(&result);
        emit_run_log_events(
            &loaded,
            RunLogEvent {
                run_id: &run_id,
                invocation_id: &attempt_id,
                committed_attempt_id,
                phase: "run",
                state: terminal_state,
                error_code,
                http_error: result
                    .as_ref()
                    .ok()
                    .and_then(|(manifest, _)| manifest.http_error.as_ref()),
                execution_failure: result
                    .as_ref()
                    .ok()
                    .and_then(|(manifest, _)| manifest.execution_failure.as_ref()),
                history_error: result
                    .as_ref()
                    .err()
                    .and_then(RunFailure::history_diagnostic),
                execution_reference: execution_reference.as_deref(),
                published: result
                    .as_ref()
                    .ok()
                    .and_then(|(manifest, _)| idle_published(manifest)),
                step_failure: None,
            },
        );
        // The code of a failed run borrows from the result, which the match below takes apart.
        let failure_exit = run_failure_exit_code(terminal_state, error_code);
        match result {
            Ok((manifest, reused)) => {
                // After the output commit only: a run that failed, or that found its outcome already
                // stored, leaves no stats, so nothing is counted twice.
                if manifest.status == TerminalStatus::Succeeded
                    && !reused
                    && manifest.idle.is_none()
                {
                    record_run(&valid, &loaded.pipeline_id, &results, &run_stats);
                }
                let totals = totals.get();
                if runs_again(&manifest, runs, args.max_runs, cancellation.is_cancelled()) {
                    if !json {
                        print_result(
                            console,
                            &manifest,
                            false,
                            reused,
                            display_idempotency_key,
                            &totals,
                            &waiting,
                        );
                    }
                    continue;
                }
                if json && runs > 1 {
                    let mut value = result::run_result_value_with(
                        &manifest,
                        reused,
                        display_idempotency_key,
                        object_manifest_uri,
                    );
                    value["runs"] = json!(runs);
                    add_totals(&mut value, &totals, &waiting);
                    console.out(&value.to_string());
                } else {
                    print_result(
                        console,
                        &manifest,
                        json,
                        reused,
                        display_idempotency_key,
                        &totals,
                        &waiting,
                    );
                }
                // A stored outcome returned for the same key keeps its own status.
                let outcome = match manifest.status {
                    TerminalStatus::Succeeded => "succeeded",
                    TerminalStatus::Failed => "failed",
                    TerminalStatus::Cancelled => "cancelled",
                };
                if let Some(code) = failed_exit_code(outcome) {
                    return code;
                }
            }
            Err(failure) => {
                result::print_run_error_with_history(
                    console,
                    json,
                    Some(&run_id),
                    display_idempotency_key,
                    failure.safe_code(),
                    None,
                    failure.history_diagnostic(),
                );
                return failure_exit;
            }
        }
        break;
    }
    EXIT_SUCCESS
}

/// The batch step of the pipeline: the provider's job API, the large objects beside the control
/// records, and the records. A refusal is the safe code of a run that cannot start.
fn batch_stage(
    valid: &Valid,
    pipeline: &str,
    destination_type: &str,
    bucket: &str,
    prefix: &str,
    results: &Arc<ResultStore<DestinationStore>>,
) -> Result<BatchStage, &'static str> {
    let config = valid.block.batch.ok_or("configuration_invalid")?;
    let port = models::batch_port(&valid.block).map_err(|_| "configuration_invalid")?;
    let blobs: Arc<dyn Blobs> = match destination_type {
        GCS => Arc::new(GcsBlobs::new(bucket, composition::gcs_client()?)),
        LOCAL => Arc::new(LocalBlobs::new(std::path::Path::new(bucket))),
        // The job files of a batch are objects the provider reads: a Cloud Storage bucket, or a
        // local directory for a local provider. Every other destination refuses batch mode.
        _ => return Err(runnel_core::destinations::OPERATION_UNSUPPORTED),
    };
    let store = Arc::new(BatchStore::new(
        Arc::clone(results),
        blobs,
        pipeline,
        &hidden_root(prefix),
    ));
    Ok(BatchStage::new(config, store, port, results.clone()))
}

/// The result of a run that ended waiting for its batch jobs: nothing committed, exit code 0.
fn print_waiting(
    console: &mut dyn Console,
    json: bool,
    run_id: &str,
    idempotency_key: Option<&str>,
    waiting: &Waiting,
    totals: &Totals,
) {
    if json {
        let mut value = json!({
            "run_id": run_id,
            "status": WAITING_FOR_BATCH,
            "reused": false,
            "outputs": [],
            "batch": {
                "open_jobs": waiting.open_jobs,
                "queued_calls": waiting.queued_calls,
                "submitted_job": waiting.submitted,
            },
        });
        if let Some(key) = idempotency_key {
            value["idempotency_key"] = json!(key);
        }
        add_totals(&mut value, totals, &[]);
        console.out(&value.to_string());
    } else {
        console.out(&format!(
            "Waiting for batch: {} job(s) open, {} call(s) not yet submitted. Nothing was committed.",
            waiting.open_jobs, waiting.queued_calls
        ));
    }
}

/// The URI of the run's manifest object, in the form its destination type gives its objects:
/// `gs://` for GCS, `file://` for a local directory.
fn object_manifest_uri(manifest: &RunManifest) -> Option<String> {
    let configuration = &manifest.configuration;
    // The destination's own runtime names its manifest object; one without a runtime of its own
    // gives its objects the URI its contract names.
    runnel_core::destinations::runtime(&configuration.destination_type)
        .and_then(|runtime| {
            runtime.manifest_uri(
                &configuration.destination_bucket,
                &manifest.pipeline_id,
                &manifest.run_id,
            )
        })
        .or_else(|| {
            runnel_core::destinations::object_uri(
                &configuration.destination_type,
                &configuration.destination_bucket,
                &runnel_core::commit::run_manifest_path(&manifest.pipeline_id, &manifest.run_id),
            )
        })
}

fn object_output_lines(manifest: &RunManifest) -> Vec<String> {
    let mut lines = Vec::with_capacity(manifest.outputs.len() + 1);
    if let Some(uri) = object_manifest_uri(manifest) {
        lines.push(format!("Run record: {uri}"));
    }
    for output in &manifest.outputs {
        lines.push(format!("Committed output: {}", output.uri));
    }
    lines
}

/// The totals of the run as fields of the JSON result.
///
/// A run that committed rows while a smart classification had no approved taxonomy reports
/// `waiting_for_taxonomy` instead of `succeeded`, with the operations that wait: the rows are
/// committed, their classification columns are null, and the exit code stays 0.
pub(crate) fn add_totals(value: &mut Value, totals: &Totals, waiting: &[String]) {
    if !waiting.is_empty() && value["status"] == "succeeded" && value["idle"] != true {
        value["status"] = json!(runnel_enrich::WAITING_FOR_TAXONOMY);
        value["waiting_operations"] = json!(waiting);
    }
    value["provider_calls"] = json!(totals.provider_calls);
    value["cache_hits"] = json!(totals.cache_hits);
    value["cost_usd"] = json!(totals.cost_usd);
    value["skipped"] = json!(totals.skips.total());
    value["skipped_reasons"] = totals.skips.to_json();
    value["items"] = json!(totals.items);
    value["input_tokens"] = json!(totals.input_tokens);
    value["output_tokens"] = json!(totals.output_tokens);
}

fn print_result(
    console: &mut dyn Console,
    manifest: &RunManifest,
    json: bool,
    reused: bool,
    idempotency_key: Option<&str>,
    totals: &Totals,
    waiting: &[String],
) {
    result::print_run_result_with(
        console,
        manifest,
        json,
        reused,
        idempotency_key,
        false,
        object_manifest_uri,
        object_output_lines,
        |value| add_totals(value, totals, waiting),
    );
    if !json {
        if !waiting.is_empty() {
            console.out(&format!(
                "Waiting for a taxonomy: {}. Their columns are null until one is approved.",
                waiting.join(", ")
            ));
        }
        console.out(&format!(
            "Enriched {} row(s), skipped {}: {} model call(s), {} cache hit(s), ${:.6}.",
            totals.items,
            totals.skips.total(),
            totals.provider_calls,
            totals.cache_hits,
            totals.cost_usd
        ));
    }
}

mod backfill;
use backfill::BackfillControl;
