//! `runnel-transform run`: apply one pipeline's `transform` block to Parquet under a storage prefix or to what
//! Runnel committed, and write each output table to the pipeline's GCS or local destination.
//!
//! The command does what `runnel run` did for a pipeline with a `transform` block while the
//! `transform` feature existed, step for step: read the limits and the transport pin, load the
//! documents offline and check the block, load them again with the run's ports, then run the
//! logical run the idempotency key names. The run is the input run of `crate::transform::run`: it
//! reads its source (Parquet under a prefix through a `files` source, or the committed view of
//! another pipeline through a `runnel-view` source) and writes nothing, and its finish runs
//! one SQL file per output table and writes each through a nested run of the output pipeline
//! `<pipeline>--<table>`, then commits the source cursor. Commit protocol, lease, run record
//! and idempotency-key reuse are the core's, as for any run. The JSON result and the exit codes are
//! `runnel run`'s: `2` for a run that could not start, `3` for a failed run, `4` for a cancelled one.
//!
//! The logic is generic over the stores and the console, so the tests run it in process with
//! in-memory stores; [`run`] is the process entry with the GCS and local stores.

use std::path::PathBuf;
use std::process::ExitCode;

use runnel_core::commit::{CommitControlPort, RunFailure, RunManifest, TerminalStatus};
use runnel_core::destinations::{DestinationStore, StoreAccess, StoreRefusal, StoreRequest};
use runnel_core::execution::{CancellationPort, ObjectPort, SecretBackend, SystemClock};
use runnel_core::{ValidatedConfiguration, ValidationFailure};
use uuid::Uuid;

use runnel_runtime::cancellation::{self, SignalCancellation};
use runnel_runtime::cloud_execution::{attach_cloud_run_execution, cloud_run_execution_reference};
use runnel_runtime::composition;
use runnel_runtime::exit::{EXIT_SUCCESS, failed_exit_code, run_failure_exit_code};
pub use runnel_runtime::invocation::logical_run_id;
use runnel_runtime::invocation::{
    chained_run_id, configured_pipeline_digest, pipeline_digest_matches, runs_again,
    valid_idempotency_key,
};
use runnel_runtime::limits;
use runnel_runtime::resources::{self, ResourceArgs};
use runnel_runtime::result::{
    self, RunLogEvent, committed_attempt, emit_run_log_events, idle_published, resources_invalid,
    run_resources_event, start_failed,
};
pub use runnel_runtime::result::{Collect, Console, Process};
use runnel_runtime::{load, log, panic_hook};

use crate::runner::{
    Invocation, ProductionPublication, PublicationDriver, run_transform_pipeline_with,
};
use crate::transform::run::{
    NoHttp, has_block, has_enrich, output_configurations, plan_of, refuse,
};

/// The rows of one output table, and of one origin object, when neither `--max-records` nor the
/// pipeline's `limits.max_records` sets them: the most a run accepts. The extractor's default of
/// 100000 bounds the records of an API read; a table of that size is a small one.
pub const DEFAULT_MAX_RECORDS: usize = 1_000_000;
/// The bytes of one origin object, and of the committed table an output merges into, when neither
/// `--max-total-bytes` nor the pipeline's `limits.max_total_bytes` sets them: the most the
/// deduplicating merge reads. The extractor's default of 64 MiB bounds the response bytes of an
/// API read, and refused the merge of a table of 100 thousand rows.
pub const DEFAULT_MAX_TOTAL_BYTES: usize = runnel_core::dedup::MAX_DEDUP_BYTES;

/// The help of `--max-records` in `runnel-transform run`, with the default above.
pub const MAX_RECORDS_HELP: &str = "Rows of one output table, and of one origin object [pipeline `limits.max_records`, default 1000000, at most 1000000]";
/// The help of `--max-total-bytes` in `runnel-transform run`, with the default above.
pub const MAX_TOTAL_BYTES_HELP: &str = "Bytes of one origin object, and of the committed table an output merges into [pipeline `limits.max_total_bytes`, default 256 MiB, at most 16 GiB]";

/// The pipeline's `limits` block with Runnel Transform's own defaults for the two limits that size a
/// table, so a flag wins, then the pipeline, then these.
fn table_limits(
    mut pipeline: runnel_core::execution::PipelineLimits,
) -> runnel_core::execution::PipelineLimits {
    pipeline.records.get_or_insert(DEFAULT_MAX_RECORDS);
    pipeline.total_bytes.get_or_insert(DEFAULT_MAX_TOTAL_BYTES);
    pipeline
}

/// The diagnostic of a pipeline without a `transform` block.
pub const STAGE_REQUIRED: &str = "RNL-TRANSFORM-STAGE-REQUIRED";
/// The diagnostic of a pipeline with an `enrich` block, which `runnel-enrich run` runs and Runnel Transform refuses.
/// The code is the one `runnel` gives: neither tool runs the block.
pub const ENRICH_NOT_IN_RUNNEL: &str = "RNL-ENRICH-NOT-IN-RUNNEL";

#[derive(clap::Args, Clone)]
pub struct RunArgs {
    /// Pipeline document that holds the `transform` block. It names its source and
    /// destination documents itself.
    #[arg(long)]
    pub pipeline: Option<PathBuf>,
    /// The stage of the Pipeline to run: its key under `transform`. Needed only when the Pipeline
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
    /// the next (`windows_remaining`): a backlog continues in this process, each run committing
    /// what it read. Each run has its own deadline and limits.
    #[arg(long, default_value_t = 1)]
    pub max_runs: u32,
}

impl Default for RunArgs {
    fn default() -> Self {
        Self {
            pipeline: None,
            stage: None,
            idempotency_key: None,
            json: false,
            resources: ResourceArgs::default(),
            max_runs: 1,
        }
    }
}

/// The destination a store is opened for: its type, and the bytes of its document, which hold the
/// settings of the store (a region, an endpoint, an account).
#[derive(Clone, Copy)]
pub struct StoreDestination<'a> {
    pub destination_type: &'a str,
    pub document: &'a [u8],
}

/// Where a run's state and objects live. The process opens the object store of the destination's
/// runtime; the tests use memory.
pub trait Stores {
    type Control: CommitControlPort + 'static;
    type Objects: ObjectPort + 'static;

    /// The control store of the input run and of every output run, in the `bucket` of a
    /// destination (a bucket name, or the directory of a local destination), with its records
    /// under the destination `prefix`'s hidden root.
    fn control(
        &self,
        destination: StoreDestination<'_>,
        bucket: &str,
        prefix: &str,
    ) -> Result<Self::Control, &'static str>;

    /// Whether the destination of `control` keeps its rows in tables, so each output is written
    /// by a run of the destination's runtime and not as objects of this store.
    fn writes_tables(&self, _control: &Self::Control) -> bool {
        false
    }

    /// Builds the object port of one output run, for the destination `bucket`.
    fn objects(
        &self,
        destination: StoreDestination<'_>,
        bucket: &str,
    ) -> Box<dyn Fn() -> Result<Self::Objects, &'static str>>;
}

/// The secret backend of the process, for a destination whose credential is a secret.
fn secret_backend() -> Result<Box<dyn SecretBackend>, &'static str> {
    composition::secrets()
        .map(|secrets| Box::new(secrets) as Box<dyn SecretBackend>)
        .map_err(|_| "secret_unavailable")
}

/// The stores of the process: the control state and the objects share the destination's bucket or
/// directory, as a run of that destination keeps them. The destination's runtime opens them, so
/// every object store Runnel writes to serves a run.
pub struct ProcessStores;

impl ProcessStores {
    fn open(
        destination: StoreDestination<'_>,
        bucket: &str,
        prefix: &str,
    ) -> Result<DestinationStore, &'static str> {
        let runtime = runnel_core::destinations::runtime(destination.destination_type)
            .ok_or("destination_invalid")?;
        let secrets = secret_backend;
        match runtime.open_store(StoreRequest {
            destination_bytes: destination.document,
            bucket,
            prefix,
            access: StoreAccess::Create,
            secrets: &secrets,
        }) {
            Ok(Some(store)) => Ok(store),
            Ok(None) => Err("storage_failed"),
            Err(StoreRefusal::Unsupported) => Err(runnel_core::destinations::OPERATION_UNSUPPORTED),
            Err(StoreRefusal::Failed(code)) => Err(code),
        }
    }
}

impl Stores for ProcessStores {
    type Control = DestinationStore;
    type Objects = DestinationStore;

    fn writes_tables(&self, control: &DestinationStore) -> bool {
        !control.holds_objects()
    }

    fn control(
        &self,
        destination: StoreDestination<'_>,
        bucket: &str,
        prefix: &str,
    ) -> Result<Self::Control, &'static str> {
        Self::open(destination, bucket, prefix)
    }

    fn objects(
        &self,
        destination: StoreDestination<'_>,
        bucket: &str,
    ) -> Box<dyn Fn() -> Result<Self::Objects, &'static str>> {
        let (destination_type, document, bucket) = (
            destination.destination_type.to_owned(),
            destination.document.to_vec(),
            bucket.to_owned(),
        );
        // The object port writes data objects by their full names; it holds no control record.
        Box::new(move || {
            Self::open(
                StoreDestination {
                    destination_type: &destination_type,
                    document: &document,
                },
                &bucket,
                "",
            )
        })
    }
}

/// Registers what a transform pipeline loads with, in this process: the destinations and their
/// secret syntaxes, the Iceberg table rules (they validate offline), the `runnel-view` source over
/// GCS and local directories, the `files` source over GCS, and the source of each output run.
/// Idempotent: configuration loading relies on it, and a
/// caller that registered its own `runnel-view` opener first keeps it.
pub fn register() {
    // Every destination of this build, the Iceberg table rules, the secret syntaxes, and the
    // `runnel-view` and `files` sources, which read through the stores of those destinations.
    runnel_destinations::register().expect("destination registration rejected");
    // The source of each output run of a pipeline with a `transform` block.
    crate::transform::family::register().expect("transform output source registration rejected");
}

/// The process entry of `runnel-transform run`.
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
    ExitCode::from(execute(
        args,
        &ProcessStores,
        &SignalCancellation,
        &mut Process,
    ))
}

/// Loads the documents the arguments select, offline.
fn load_offline(args: &RunArgs) -> Result<ValidatedConfiguration, ValidationFailure> {
    load_documents_offline(args.pipeline.as_deref(), args.stage.as_deref())
}

/// Loads the documents the flags select, offline, as `runnel-transform run` does at its start and
/// `runnel-transform validate` does in full: it opens no store and sends no request.
pub(crate) fn load_documents_offline(
    pipeline: Option<&std::path::Path>,
    stage: Option<&str>,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    load::load_stage(
        pipeline,
        runnel_core::transform::Tool::Transform,
        stage,
        register,
    )
}

/// Loads the stage the run executes. Its source is the Pipeline's own committed view or a
/// `runnel-view` or `files` source, which sends no request, so no port is needed to load it.
fn load_for_run(args: &RunArgs) -> Result<ValidatedConfiguration, ValidationFailure> {
    load::load_executable_stage(
        args.pipeline.as_deref(),
        runnel_core::transform::Tool::Transform,
        args.stage.as_deref(),
        register,
    )
}

/// Refuses what `runnel-transform run` does not run: a destination that is neither GCS nor local, or an Iceberg table
/// when `runnel-runtime` was built without the `iceberg-rest` feature. Nothing has run when it
/// refuses.
pub fn refuse_unsupported(loaded: &ValidatedConfiguration) -> Result<(), ValidationFailure> {
    if !runnel_core::destinations::runtime(&loaded.destination_type)
        .is_some_and(|runtime| runtime.opens_store())
    {
        return Err(refuse(
            runnel_core::destinations::OPERATION_UNSUPPORTED,
            "/transform",
            "This destination type has no writer for transform outputs in this build or this release.",
        ));
    }
    if !runnel_runtime::ICEBERG_COMPILED
        && runnel_iceberg::declares_iceberg_table(&loaded.destination_bytes)
    {
        return Err(ValidationFailure(vec![runnel_core::Diagnostic {
            code: "RNL-DESTINATION-ICEBERG-NOT-COMPILED",
            document: "destination",
            path: "/table".to_string(),
            message: "table: iceberg publishes Apache Iceberg snapshots, which this build leaves out; rebuild with the iceberg feature.",
            http_error: None,
        }]));
    }
    Ok(())
}

/// The refusal of a pipeline without a `transform` stage.
pub(crate) fn stage_required() -> ValidationFailure {
    refuse(
        STAGE_REQUIRED,
        "/transform",
        "This pipeline has no transform stage, so there is nothing for Runnel Transform to run. Run it with `runnel run`: `runnel-transform run` runs only a pipeline with a transform stage.",
    )
}

/// The check of a transform pipeline before anything runs: it has a block, its destination is
/// one the tool runs (see [`refuse_unsupported`]), and the block reads: its SQL files, its
/// destination and the synthetic pipeline that writes each output table. The embedded runner
/// made this check in `runnel run`, `runnel validate` and `runnel serve`.
pub fn check_pipeline(loaded: &ValidatedConfiguration) -> Result<(), ValidationFailure> {
    if has_enrich(loaded) {
        return Err(refuse(
            ENRICH_NOT_IN_RUNNEL,
            "/enrich",
            "Runnel Transform does not enrich. A pipeline with an enrich stage is run by `runnel-enrich run --stage`, and the origin pipeline it reads is run by `runnel run`.",
        ));
    }
    if !has_block(loaded) {
        return Err(stage_required());
    }
    refuse_unsupported(loaded)?;
    if let Some(plan) = plan_of(loaded)? {
        output_configurations(loaded, &plan)?;
    }
    Ok(())
}

/// Runs the command with production Iceberg and event publication and returns the process exit
/// code. See the module documentation for the steps.
pub fn execute<S: Stores, K: CancellationPort>(
    args: &RunArgs,
    stores: &S,
    cancellation: &K,
    console: &mut dyn Console,
) -> u8 {
    execute_with(args, stores, cancellation, console, ProductionPublication)
}

/// Runs the command with caller-supplied Iceberg and event publication hooks (for tests) and
/// returns the process exit code.
pub fn execute_with<S, K, D>(
    args: &RunArgs,
    stores: &S,
    cancellation: &K,
    console: &mut dyn Console,
    driver: D,
) -> u8
where
    S: Stores,
    K: CancellationPort,
    D: PublicationDriver + Clone + 'static,
{
    let json = args.json;
    // The pipeline's limits are read first: loading may already read the origin, within them.
    let limits = limits::run_limits(&table_limits(runnel_core::read_stage_limits(
        args.pipeline.as_deref(),
        runnel_core::transform::Tool::Transform,
        args.stage.as_deref(),
    )));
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
    let mut secrets = match composition::secrets() {
        Ok(secrets) => secrets,
        Err(_) => {
            return start_failed(
                console,
                json,
                None,
                None,
                "RNL-SECRET-BACKEND-UNAVAILABLE",
                None,
            );
        }
    };
    let offline = match load_offline(args) {
        Ok(offline) => offline,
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
    // From here every event of the process names the pipeline, including a start failure.
    panic_hook::set_pipeline(&offline.pipeline_id);
    if !pipeline_digest_matches(
        &offline.report.pipeline_sha256,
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
    if let Err(failure) = check_pipeline(&offline) {
        return start_failed(
            console,
            json,
            None,
            None,
            "configuration_invalid",
            Some(failure),
        );
    }
    // Local secrets are checked before the run opens anything. Cloud secrets keep their lazy
    // access, so their preflight waits for the full load.
    if secrets.is_local()
        && let Err(code) = secrets.preflight(&offline.plan)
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
        runnel_core::transform::pipeline_document(&offline.pipeline_bytes).unwrap_or_default();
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
    if let Some(runtime) = runnel_core::destinations::runtime(&loaded.destination_type) {
        runtime.remember_prefix(&loaded.pipeline_id, &prefix);
    }
    if !pipeline_digest_matches(
        &loaded.report.pipeline_sha256,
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
    if !(1..=1000).contains(&args.max_runs) {
        return start_failed(
            console,
            json,
            None,
            display_idempotency_key,
            "RNL-RUN-MAX-RUNS-INVALID",
            None,
        );
    }
    let execution_reference = cloud_run_execution_reference();
    attach_cloud_run_execution(&mut loaded, execution_reference.clone());
    panic_hook::set_pipeline(&loaded.pipeline_id);
    let mut runs = 0;
    loop {
        runs += 1;
        let run_id = chained_run_id(&loaded.pipeline_id, &idempotency_key, runs);
        panic_hook::set_run(&run_id);
        let attempt_id = Uuid::new_v4().to_string();
        let run_started = std::time::Instant::now();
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
                step_failure: None,
                history_error: None,
                execution_reference: execution_reference.as_deref(),
                published: None,
            },
        );
        // A note left by an earlier run of this process is not this run's.
        let _ = runnel_core::sources::failure::take_failure();
        let result = (|| {
            let owner = format!("local-{attempt_id}");
            let destination = StoreDestination {
                destination_type: &loaded.destination_type,
                document: &loaded.destination_bytes,
            };
            let control = stores
                .control(destination, &bucket, &prefix)
                .map_err(RunFailure::Execution)?;
            let invocation = Invocation {
                loaded: &loaded,
                run_id: &run_id,
                attempt_id: &attempt_id,
                owner: &owner,
                limits: &limits,
                deadline_seconds,
                memory_bytes: resources::transform_memory_bytes(),
            };
            // A destination that keeps its rows in tables writes each output through its runtime.
            if stores.writes_tables(&control) {
                return crate::runner::run_transform_pipeline_tables(
                    invocation,
                    control,
                    Box::new(secret_backend),
                    &mut NoHttp,
                    &mut secrets,
                    &mut clock,
                    cancellation,
                );
            }
            let objects = stores.objects(destination, &bucket);
            run_transform_pipeline_with(
                invocation,
                control,
                objects,
                &mut NoHttp,
                &mut secrets,
                &mut clock,
                cancellation,
                driver.clone(),
            )
        })();
        let step_failure = runnel_core::sources::failure::take_failure();
        let (terminal_state, error_code) = runnel_core::commit::run_outcome_state(&result);
        crate::telemetry::run_finished(
            &loaded.pipeline_id,
            terminal_state,
            committed_records(&result),
            run_started.elapsed(),
        );
        print_failure_step(console, &result, step_failure.as_ref());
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
                step_failure: runnel_runtime::result::is_failure_state(terminal_state)
                    .then_some(step_failure.as_ref())
                    .flatten(),
                history_error: result
                    .as_ref()
                    .err()
                    .and_then(RunFailure::history_diagnostic),
                execution_reference: execution_reference.as_deref(),
                published: result
                    .as_ref()
                    .ok()
                    .and_then(|(manifest, _)| idle_published(manifest)),
            },
        );
        // The code of a failed run borrows from the result, which the match below takes apart.
        let failure_exit = run_failure_exit_code(terminal_state, error_code);
        match result {
            Ok((manifest, reused)) => {
                if runs_again(&manifest, runs, args.max_runs, cancellation.is_cancelled()) {
                    if !json {
                        print_transform_result(
                            console,
                            &manifest,
                            false,
                            reused,
                            display_idempotency_key,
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
                    value["runs"] = serde_json::json!(runs);
                    console.out(&value.to_string());
                } else {
                    print_transform_result(
                        console,
                        &manifest,
                        json,
                        reused,
                        display_idempotency_key,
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

/// The records this process committed in a run: none for a stored outcome it only replayed, and
/// none for a run that ended without a manifest.
fn committed_records(result: &Result<(RunManifest, bool), RunFailure>) -> u64 {
    match result {
        Ok((manifest, false)) => manifest.counts.records,
        _ => 0,
    }
}

/// The step a failed run stopped in, on standard error: the component (the source family, or the
/// `derived` stage), the step and the error's code, with no value. A failure no component noted
/// still names the run's outcome code, so `execution_failed` never stands without a step.
fn print_failure_step(
    console: &mut dyn Console,
    result: &Result<(RunManifest, bool), RunFailure>,
    noted: Option<&runnel_core::sources::failure::StepFailure>,
) {
    let Ok((manifest, reused)) = result else {
        // A run that stopped before its outcome was recorded prints its code; the step is the note's.
        if let Some(failure) = noted {
            console.err(&failure.to_string());
        }
        return;
    };
    if *reused || manifest.status != TerminalStatus::Failed {
        return;
    }
    let line = match noted {
        Some(failure) => failure.to_string(),
        None => format!(
            "Failure: {UNNOTED_COMPONENT} step={UNNOTED_STEP} code={}",
            manifest.safe_error_code.as_deref().unwrap_or(UNNOTED_STEP)
        ),
    };
    console.err(&line);
}

/// The component and step a failure names when no component noted one: the commit protocol around
/// the input run, whose outcome code is then the only detail.
const UNNOTED_COMPONENT: &str = "run";
const UNNOTED_STEP: &str = "unrecorded";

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

fn print_transform_result(
    console: &mut dyn Console,
    manifest: &RunManifest,
    json: bool,
    reused: bool,
    idempotency_key: Option<&str>,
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
        |_| {},
    );
}

#[cfg(test)]
#[path = "../tests/unit/command/tests.rs"]
mod tests;
