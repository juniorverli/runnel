//! The entry that runs a whole transform connection.
//!
//! [`run_transform_connection`] opens each output's Iceberg catalog before the run, runs the input
//! run whose finish writes every output table through [`output_runner`], and retries pending
//! output publications when an outer run finishes idle. The output runner and the publication
//! driver are the shared derived-output runner's (`runnel_runtime::derived::publication`). Both
//! entries are generic over the ports so tests can run with in-memory stores and fake publishers.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use runnel_core::commit::{CommitControlPort, RunFailure, TerminalStatus};
use runnel_core::destinations::RunResult;
use runnel_core::execution::{CancellationPort, Clock, HttpPort, Limits, ObjectPort, SecretPort};
use runnel_core::{ValidatedConfiguration, ValidationFailure};
pub use runnel_runtime::derived::publication::{
    Catalogs, ProductionPublication, PublicationDriver, output_runner, output_runner_with,
};
use runnel_runtime::derived::publication::{
    output_needs_publication, output_retry_shared, output_runner_reporting, retry_idle_outputs,
};

use crate::transform::run::{Stage, output_configurations, plan_of, run_transform};
use crate::transform::shared::SharedControl;

/// Everything the run of one transform connection takes, besides its ports.
pub struct Invocation<'a> {
    pub loaded: &'a ValidatedConfiguration,
    pub run_id: &'a str,
    pub attempt_id: &'a str,
    pub owner: &'a str,
    pub limits: &'a Limits,
    pub deadline_seconds: u64,
    /// The memory budget of the stage, in bytes (`runnel_runtime::resources::transform_memory_bytes`).
    pub memory_bytes: u64,
}

/// Runs the connection with a `transform` block using production Iceberg and event publication.
pub fn run_transform_connection<C, O, F>(
    invocation: Invocation<'_>,
    control: C,
    objects: F,
    http: &mut impl HttpPort,
    secrets: &mut impl SecretPort,
    clock: &mut impl Clock,
    cancellation: &impl CancellationPort,
) -> RunResult
where
    C: CommitControlPort + 'static,
    O: ObjectPort,
    F: Fn() -> Result<O, &'static str> + 'static,
{
    run_transform_connection_with(
        invocation,
        control,
        objects,
        http,
        secrets,
        clock,
        cancellation,
        ProductionPublication,
    )
}

/// Runs the connection with a `transform` block: opens each output's Iceberg catalog, executes
/// the input run (whose finish writes and publishes each output), and retries pending output
/// publications if the outer run ends idle.
#[allow(clippy::too_many_arguments)]
pub fn run_transform_connection_with<C, O, F, D>(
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
        run_id,
        attempt_id,
        owner,
        limits,
        deadline_seconds,
        memory_bytes,
    } = invocation;
    let plan = plan_of(loaded)
        .map_err(transform_invalid)?
        .ok_or(RunFailure::Execution("transform_invalid"))?;
    let outputs = output_configurations(loaded, &plan).map_err(transform_invalid)?;
    let mut prepared_catalogs = Catalogs::new();
    for output in &outputs {
        prepared_catalogs.insert(
            output.table.clone(),
            driver.prepare_catalog(&output.loaded, secrets)?,
        );
    }
    let catalogs = Arc::new(Mutex::new(prepared_catalogs));
    let retry_plan = outputs
        .iter()
        .any(|output| output_needs_publication(&output.loaded))
        .then(|| plan.clone());
    let lease_policy = runnel_core::commit::object_run_lease_policy(deadline_seconds)?;
    let deadline = Duration::from_secs(deadline_seconds);
    let warnings = Arc::new(Mutex::new(Vec::<String>::new()));
    let mut shared_control = SharedControl::new(control);
    let stage = Stage {
        plan,
        outputs,
        runner: output_runner_reporting(
            objects,
            Arc::clone(&catalogs),
            driver.clone(),
            Arc::clone(&warnings),
        ),
        retry_pending: Some(output_retry_shared(
            Arc::clone(&catalogs),
            Arc::clone(&warnings),
            driver.clone(),
        )),
        now: Box::new(chrono::Utc::now),
        memory_bytes,
    };
    let (mut manifest, reused) = run_transform(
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
    if manifest.status == TerminalStatus::Succeeded
        && (reused || manifest.idle.is_some())
        && let Some(retry_plan) = retry_plan
    {
        let retry_outputs =
            output_configurations(loaded, &retry_plan).map_err(transform_invalid)?;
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

/// Runs the connection with a `transform` block on a destination that keeps its rows in tables: the
/// input run keeps its records in the destination's control store, and each output table is
/// written by a run of the destination's runtime, in a table of its own. `output_secrets` builds
/// the secret backend an output run resolves the destination's credential with.
#[allow(clippy::too_many_arguments)]
pub fn run_transform_connection_tables<C>(
    invocation: Invocation<'_>,
    control: C,
    output_secrets: Box<
        dyn Fn() -> Result<Box<dyn runnel_core::execution::SecretBackend>, &'static str>,
    >,
    http: &mut impl HttpPort,
    secrets: &mut impl SecretPort,
    clock: &mut impl Clock,
    cancellation: &impl CancellationPort,
) -> RunResult
where
    C: CommitControlPort + 'static,
{
    let Invocation {
        loaded,
        run_id,
        attempt_id,
        owner,
        limits,
        deadline_seconds,
        memory_bytes,
    } = invocation;
    let plan = plan_of(loaded)
        .map_err(transform_invalid)?
        .ok_or(RunFailure::Execution("transform_invalid"))?;
    let outputs = output_configurations(loaded, &plan).map_err(transform_invalid)?;
    let committed = runnel_runtime::derived::table::CommittedTables::default();
    let stage = Stage {
        plan,
        outputs,
        runner: runnel_runtime::derived::table::runtime_runner(
            output_secrets,
            Arc::clone(&committed),
        ),
        // A table destination publishes nothing after its commit, so nothing is left pending.
        retry_pending: None,
        now: Box::new(chrono::Utc::now),
        memory_bytes,
    };
    let (mut manifest, reused) = run_transform(
        loaded,
        stage,
        run_id,
        attempt_id,
        owner,
        limits,
        SharedControl::new(control),
        http,
        secrets,
        clock,
        cancellation,
        runnel_core::commit::object_run_lease_policy(deadline_seconds)?,
    )?;
    // The input run writes no table: the result names the tables its output runs committed.
    if let Ok(mut tables) = committed.lock() {
        manifest.external_outputs.append(&mut tables);
    }
    Ok((manifest, reused))
}

fn transform_invalid(failure: ValidationFailure) -> RunFailure {
    for diagnostic in &failure.0 {
        eprintln!(
            "transform: {} at {}: {}",
            diagnostic.code, diagnostic.path, diagnostic.message
        );
    }
    RunFailure::Execution("transform_invalid")
}

#[cfg(test)]
#[path = "../tests/unit/runner/tests.rs"]
mod tests;
