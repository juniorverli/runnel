//! The output runner of a destination that keeps its rows in tables.
//!
//! An object store stages and publishes the parts of an output itself ([`super::publication`]). A
//! table destination has a writer of its own, so its output run is a run like any other: the
//! runtime of the output's destination type runs the output connection, whose one stream is the
//! output table and whose source is the in-memory family that holds the stage's rows. The stage's
//! own records and the output run's share the destination's control store, so the stage finds an
//! output it already committed. This module names no destination.

use std::sync::{Arc, Mutex, PoisonError};

use runnel_core::commit::{CommitControlPort, ExternalCommittedOutput, RunFailure};
use runnel_core::destinations::{PrepareInvocation, RunInvocation, SecretSource};
use runnel_core::execution::SystemClock;

use super::run::{NestedRun, NoHttp, OutputRunner};

/// The tables the output runs of one invocation committed, in run order, for the result the tool
/// prints.
pub type CommittedTables = Arc<Mutex<Vec<ExternalCommittedOutput>>>;

/// Runs one output table through the runtime of its destination type. `secrets` builds the secret
/// backend the destination's credential is resolved with, and `committed` takes the table each run
/// commits.
pub fn runtime_runner<C>(
    secrets: Box<dyn Fn() -> Result<Box<dyn runnel_core::execution::SecretBackend>, &'static str>>,
    committed: CommittedTables,
) -> OutputRunner<C>
where
    C: CommitControlPort + 'static,
{
    Box::new(move |run: NestedRun<'_, C>| {
        let source: SecretSource<'_> = &*secrets;
        let loaded = &run.output.loaded;
        let runtime = runnel_core::destinations::runtime(&loaded.destination_type)
            .ok_or(RunFailure::Execution("destination_adapter_unavailable"))?;
        let mut backend = source().map_err(RunFailure::Execution)?;
        let control_database = runtime.control_database_path(loaded);
        let control_bucket = runtime
            .control_bucket(None)
            .map_err(RunFailure::Execution)?
            .unwrap_or_default();
        let prepared = runtime
            .prepare(PrepareInvocation {
                loaded,
                control_database: control_database.as_deref(),
                control_bucket: &control_bucket,
                secrets: &mut *backend,
            })
            .map_err(RunFailure::Execution)?;
        runtime
            .verify_loaded(loaded, prepared.as_ref())
            .map_err(RunFailure::Execution)?;
        let (manifest, _reused) = runtime.run(
            RunInvocation {
                loaded,
                run_id: run.run_id,
                attempt_id: run.attempt_id,
                owner: run.owner,
                limits: run.limits,
                deadline_seconds: run.lease_policy.run_deadline.as_secs(),
                instance: crate::resources::instance_limits(),
                control_bucket: &control_bucket,
                control_database: control_database.as_deref(),
                http: &mut NoHttp,
                secrets: &mut *backend,
                clock: &mut SystemClock::default(),
                cancellation: run.cancellation,
            },
            prepared.as_ref(),
        )?;
        if manifest.status == runnel_core::commit::TerminalStatus::Succeeded {
            committed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend(manifest.external_outputs.iter().cloned());
        }
        Ok(manifest)
    })
}
