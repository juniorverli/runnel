//! Post-commit publication of the output runs of a derived output.
//!
//! [`output_runner_with`] runs one staged output table: it records the pre-commit events baseline,
//! runs the table with pre-run Iceberg field IDs and progress reporting, and publishes the Iceberg
//! snapshot before the domain events. [`output_retry_shared`] and [`retry_idle_outputs`] retry a
//! publication that an earlier attempt left pending. Everything is generic over the ports, so tests
//! run with in-memory stores and fake publishers.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use runnel_core::ValidatedConfiguration;
use runnel_core::commit::{CommitControlPort, RunFailure, RunManifest, read_idle_manifest};
use runnel_core::destinations::DynCancellation;
use runnel_core::execution::{CancellationPort, Clock, ObjectPort, SecretPort, SystemClock};

use crate::budget::AfterRunBudget;
use crate::object::EventsBefore;

use super::output::OutputConfig;
use super::run::{NestedRun, NoHttp, NoSecrets, OutputRetry, OutputRunner};
use super::shared::SharedControl;

const POINTER_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Iceberg catalogs opened per output table before the transform run starts.
pub type Catalogs = BTreeMap<String, Option<Box<dyn runnel_iceberg::IcebergCatalog + Send>>>;

/// Iceberg catalog and post-commit publication strategy for [`run_transform_connection_with`] and
/// [`output_runner_with`]. Production runs use [`ProductionPublication`]; tests supply an
/// in-memory or fault-injecting implementation.
pub trait PublicationDriver {
    /// Opens the Iceberg catalog and verifies credentials before any output runs.
    fn prepare_catalog<S: SecretPort>(
        &mut self,
        loaded: &ValidatedConfiguration,
        secrets: &mut S,
    ) -> Result<Option<Box<dyn runnel_iceberg::IcebergCatalog + Send>>, RunFailure>;

    /// Publishes an output run's flat parts, pending or newly committed Iceberg snapshot and domain
    /// events. The outer run holds a lease that nothing renews meanwhile, so the publication ends
    /// by `budget`, which the outer lease sets, and leaves what it did not finish pending for the
    /// next run. An output that gets no budget makes no storage call.
    fn publish_after_run<C: CommitControlPort>(
        &mut self,
        control: &mut C,
        loaded: &ValidatedConfiguration,
        manifest: &mut RunManifest,
        run_id: &str,
        events_before: EventsBefore,
        budget: AfterRunBudget,
    );
}

/// Production publication driver wired to `runnel-runtime`.
#[derive(Clone, Copy, Default)]
pub struct ProductionPublication;

impl PublicationDriver for ProductionPublication {
    fn prepare_catalog<S: SecretPort>(
        &mut self,
        loaded: &ValidatedConfiguration,
        secrets: &mut S,
    ) -> Result<Option<Box<dyn runnel_iceberg::IcebergCatalog + Send>>, RunFailure> {
        crate::object::prepare_iceberg_catalog(loaded, secrets)
    }

    fn publish_after_run<C: CommitControlPort>(
        &mut self,
        control: &mut C,
        loaded: &ValidatedConfiguration,
        manifest: &mut RunManifest,
        run_id: &str,
        events_before: EventsBefore,
        budget: AfterRunBudget,
    ) {
        crate::object::publish_after_run_within(
            control,
            loaded,
            manifest,
            run_id,
            events_before,
            budget,
        );
    }
}

/// Whether the output has a publication after its commit that a later run can finish: its flat
/// parts, its domain events or its Iceberg snapshot. Every retry of a pending publication (on a
/// run that stages nothing, on a reused key and on an output committed earlier) asks this first.
pub fn output_needs_publication(loaded: &ValidatedConfiguration) -> bool {
    let declares_events =
        runnel_core::destinations::destination_document(&loaded.destination_bytes)
            .is_some_and(|destination| destination.get("events").is_some());
    #[cfg(feature = "gcs")]
    let declares_flat_parts = crate::flat_parts::declares(loaded);
    #[cfg(not(feature = "gcs"))]
    let declares_flat_parts = false;
    declares_events
        || declares_flat_parts
        || runnel_iceberg::declares_iceberg_table(&loaded.destination_bytes)
}

fn output_retry_run_id(connection_id: &str, scope_id: &str) -> String {
    uuid::Uuid::new_v5(
        &uuid::Uuid::NAMESPACE_URL,
        format!("runnel:derived:{connection_id}:idle:{scope_id}").as_bytes(),
    )
    .to_string()
}

fn pending_warning(output: &OutputConfig, reason: &str) -> String {
    format!(
        "output {} ({}): publication pending ({reason})",
        output.table, output.connection_id
    )
}

fn record_pending_warning(output: &OutputConfig, reason: &str) -> String {
    let warning = pending_warning(output, reason);
    eprintln!("transform {warning}");
    warning
}

/// A pending reason the publication itself reported, named by its output and logged.
fn record_pending_warning_text(output: &OutputConfig, warning: &str) -> String {
    let named = format!(
        "output {} ({}): {warning}",
        output.table, output.connection_id
    );
    eprintln!("transform {named}");
    named
}

pub fn output_retry_shared<C, D>(
    catalogs: Arc<Mutex<Catalogs>>,
    warnings: Arc<Mutex<Vec<String>>>,
    mut driver: D,
) -> OutputRetry<C>
where
    C: CommitControlPort + 'static,
    D: PublicationDriver + 'static,
{
    Box::new(
        move |control, output, attempt_id, now, remaining, cancellation| {
            let retry_run_id = output_retry_run_id(&output.connection_id, attempt_id);
            let mut catalogs = catalogs.lock().unwrap_or_else(PoisonError::into_inner);
            // What is left shrinks as the retry works, so the steps share one deadline, computed
            // once. A time past what the clock holds is a spent budget, never a panic.
            let deadline = AfterRunBudget::within(remaining);
            let mut budget = || deadline.left().unwrap_or(Duration::ZERO);
            let found = retry_output_publication(
                &retry_run_id,
                attempt_id,
                now,
                &mut budget,
                cancellation,
                output,
                control,
                &mut catalogs,
                &mut driver,
                None,
            );
            if let Ok(mut list) = warnings.lock() {
                list.extend(found);
            }
        },
    )
}

fn retry_budget_stop(
    cancellation: &dyn CancellationPort,
    remaining: Duration,
) -> Option<&'static str> {
    if cancellation.is_cancelled() {
        Some("cancelled")
    } else if remaining.is_zero() {
        Some("deadline_exceeded")
    } else {
        None
    }
}

#[allow(clippy::too_many_arguments)]
pub fn retry_output_publication<C, D>(
    retry_run_id: &str,
    attempt_id: &str,
    now: chrono::DateTime<chrono::Utc>,
    remaining: &mut dyn FnMut() -> Duration,
    cancellation: &dyn CancellationPort,
    output: &OutputConfig,
    shared_control: &mut SharedControl<C>,
    catalogs: &mut Catalogs,
    driver: &mut D,
    outer_idle: Option<&mut runnel_core::commit::IdleRun>,
) -> Vec<String>
where
    C: CommitControlPort,
    D: PublicationDriver,
{
    if !output_needs_publication(&output.loaded) {
        return Vec::new();
    }
    let catalog = catalogs.remove(&output.table).flatten();
    let initial_remaining = remaining();
    if let Some(reason) = retry_budget_stop(cancellation, initial_remaining) {
        return vec![record_pending_warning(output, reason)];
    }
    // Every step of the retry draws on what the caller leaves: the lease of the run that holds
    // these outputs lapses while the steps run.
    let budget = AfterRunBudget::within(initial_remaining);
    let mut shared_control = budget.bound(shared_control);
    let shared_control = &mut shared_control;
    let timeout = POINTER_READ_TIMEOUT.min(initial_remaining);
    let mut out_manifest = match read_idle_manifest(
        shared_control,
        &output.connection_id,
        retry_run_id,
        attempt_id,
        output.loaded.plan.manifest_inputs().clone(),
        now,
        timeout,
    ) {
        Ok(Some(manifest)) => manifest,
        Ok(None) => return Vec::new(),
        Err(error) => {
            return vec![record_pending_warning(
                output,
                RunFailure::Commit(error).safe_code(),
            )];
        }
    };
    if let Some(reason) = retry_budget_stop(cancellation, remaining()) {
        return vec![record_pending_warning(output, reason)];
    }
    #[allow(clippy::let_unit_value)]
    let events_before = match crate::object::events_prepare_run(
        shared_control,
        &output.connection_id,
        &output.loaded.destination_bytes,
    ) {
        Ok(before) => before,
        Err(code) => return vec![record_pending_warning(output, code)],
    };
    if let Some(reason) = retry_budget_stop(cancellation, remaining()) {
        return vec![record_pending_warning(output, reason)];
    }
    let catalog = catalog.map(|catalog| {
        Box::new(budget.bound(catalog)) as Box<dyn runnel_iceberg::IcebergCatalog + Send>
    });
    if let Err(failure) =
        crate::object::iceberg_prepare_idle_run(&output.loaded, retry_run_id, catalog, budget)
    {
        return vec![record_pending_warning(output, failure.safe_code())];
    }
    if let Some(reason) = retry_budget_stop(cancellation, remaining()) {
        crate::object::forget_iceberg_pre_run(retry_run_id);
        return vec![record_pending_warning(output, reason)];
    }
    driver.publish_after_run(
        shared_control,
        &output.loaded,
        &mut out_manifest,
        retry_run_id,
        events_before,
        budget,
    );
    if let (Some(outer_idle), Some(out_idle)) = (outer_idle, out_manifest.idle.as_ref()) {
        outer_idle.table_snapshots = outer_idle
            .table_snapshots
            .saturating_add(out_idle.table_snapshots);
        outer_idle.events_published = outer_idle
            .events_published
            .saturating_add(out_idle.events_published);
    }
    // What the publication itself left pending reaches the run, named by its output.
    out_manifest
        .publication_warnings
        .iter()
        .map(|warning| record_pending_warning_text(output, warning))
        .collect()
}

#[allow(clippy::too_many_arguments)]
pub fn retry_idle_outputs<C, D>(
    run_id: &str,
    attempt_id: &str,
    clock: &impl Clock,
    deadline: Duration,
    cancellation: &dyn CancellationPort,
    outputs: &[OutputConfig],
    shared_control: &mut SharedControl<C>,
    catalogs: &Arc<Mutex<Catalogs>>,
    driver: &mut D,
    manifest: &mut RunManifest,
) where
    C: CommitControlPort,
    D: PublicationDriver,
{
    let mut catalogs = catalogs.lock().unwrap_or_else(PoisonError::into_inner);
    let now = clock.now();
    for output in outputs {
        let retry_run_id = output_retry_run_id(&output.connection_id, run_id);
        let mut remaining = || deadline.saturating_sub(clock.elapsed());
        let found = retry_output_publication(
            &retry_run_id,
            attempt_id,
            now,
            &mut remaining,
            cancellation,
            output,
            shared_control,
            &mut catalogs,
            driver,
            manifest.idle.as_mut(),
        );
        manifest.publication_warnings.extend(found);
    }
}

/// Runs one output table with production Iceberg and event publication.
pub fn output_runner<C, O, F>(objects: F) -> OutputRunner<C>
where
    C: CommitControlPort + 'static,
    O: ObjectPort,
    F: Fn() -> Result<O, &'static str> + 'static,
{
    output_runner_with(objects, Catalogs::new(), ProductionPublication)
}

/// Runs one output table with caller-supplied Iceberg catalogs and publication driver.
pub fn output_runner_with<C, O, F, D>(objects: F, catalogs: Catalogs, driver: D) -> OutputRunner<C>
where
    C: CommitControlPort + 'static,
    O: ObjectPort,
    F: Fn() -> Result<O, &'static str> + 'static,
    D: PublicationDriver + 'static,
{
    output_runner_shared(objects, Arc::new(Mutex::new(catalogs)), driver)
}

pub fn output_runner_shared<C, O, F, D>(
    objects: F,
    catalogs: Arc<Mutex<Catalogs>>,
    driver: D,
) -> OutputRunner<C>
where
    C: CommitControlPort + 'static,
    O: ObjectPort,
    F: Fn() -> Result<O, &'static str> + 'static,
    D: PublicationDriver + 'static,
{
    output_runner_reporting(objects, catalogs, driver, Arc::default())
}

/// [`output_runner_shared`] that also gives `warnings` what each output's publication left pending,
/// named by the output, so the run's result and log carry it: the publication of an output that
/// commits in this run reports as the retry of one committed earlier does.
pub fn output_runner_reporting<C, O, F, D>(
    objects: F,
    catalogs: Arc<Mutex<Catalogs>>,
    mut driver: D,
    warnings: Arc<Mutex<Vec<String>>>,
) -> OutputRunner<C>
where
    C: CommitControlPort + 'static,
    O: ObjectPort,
    F: Fn() -> Result<O, &'static str> + 'static,
    D: PublicationDriver + 'static,
{
    Box::new(move |run: NestedRun<'_, C>| {
        let catalog = catalogs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&run.output.table)
            .flatten();
        let output = run.output;
        let manifest = execute_output(run, &objects, catalog, &mut driver)?;
        if let Ok(mut list) = warnings.lock() {
            list.extend(
                manifest
                    .publication_warnings
                    .iter()
                    .map(|warning| record_pending_warning_text(output, warning)),
            );
        }
        Ok(manifest)
    })
}

fn execute_output<C, O, F, D>(
    mut run: NestedRun<'_, C>,
    objects: &F,
    catalog: Option<Box<dyn runnel_iceberg::IcebergCatalog + Send>>,
    driver: &mut D,
) -> Result<RunManifest, RunFailure>
where
    C: CommitControlPort,
    O: ObjectPort,
    F: Fn() -> Result<O, &'static str>,
    D: PublicationDriver,
{
    // The events baseline is recorded before the commit, as for any run.
    #[allow(clippy::let_unit_value)]
    let events_before = crate::object::events_prepare_run(
        run.control,
        &run.output.connection_id,
        &run.output.loaded.destination_bytes,
    )
    .map_err(RunFailure::Execution)?;
    let objects = objects().map_err(RunFailure::Execution)?;
    let mut manifest = run_output(&mut run, objects, catalog)?;
    driver.publish_after_run(
        run.control,
        &run.output.loaded,
        &mut manifest.0,
        run.run_id,
        events_before,
        run.publication,
    );
    Ok(manifest.0)
}

/// The staged run of one output table: the shared sink with Iceberg pre-run field IDs, dedup
/// memory limits/spill, and progress reporting.
fn run_output<C: CommitControlPort>(
    run: &mut NestedRun<'_, C>,
    objects: impl ObjectPort,
    catalog: Option<Box<dyn runnel_iceberg::IcebergCatalog + Send>>,
) -> Result<(RunManifest, bool), RunFailure> {
    crate::object::run_staging_parts_prepared(
        &run.output.loaded,
        run.run_id,
        run.attempt_id,
        run.owner,
        run.limits,
        runnel_formats::BatchLimits::run_default(),
        objects,
        &mut *run.control,
        &mut NoHttp,
        &mut NoSecrets,
        &mut SystemClock::default(),
        &DynCancellation(run.cancellation),
        run.lease_policy,
        &[],
        catalog,
    )
}
