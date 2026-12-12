//! Local output sizing with the standard staged writer and publication protocol.

use runnel_core::commit::{CommitControlPort, RunFailure};
use runnel_core::destinations::DynCancellation;
use runnel_core::execution::{ObjectPort, SystemClock};
use runnel_formats::BatchLimits;
use runnel_runtime::derived::publication::PublicationDriver;
use runnel_runtime::derived::run::{NestedRun, NoHttp, NoSecrets, OutputRunner};
use runnel_runtime::object::{events_prepare_run, run_staging_parts_prepared};

const PART_ROWS: usize = 512;

pub(crate) fn local_runner<C, O, F, D>(objects: F, mut driver: D) -> OutputRunner<C>
where
    C: CommitControlPort + 'static,
    O: ObjectPort,
    F: Fn() -> Result<O, &'static str> + 'static,
    D: PublicationDriver + 'static,
{
    Box::new(move |run: NestedRun<'_, C>| {
        let loaded = &run.output.loaded;
        // The value is `()` without the `events` feature, as in the shared runner.
        #[allow(clippy::let_unit_value)]
        let events_before = events_prepare_run(
            run.control,
            &run.output.connection_id,
            &loaded.destination_bytes,
        )
        .map_err(RunFailure::Execution)?;
        let (mut manifest, _) = run_staging_parts_prepared(
            loaded,
            run.run_id,
            run.attempt_id,
            run.owner,
            run.limits,
            BatchLimits {
                records: PART_ROWS,
                ..BatchLimits::run_default()
            },
            objects().map_err(RunFailure::Execution)?,
            run.control,
            &mut NoHttp,
            &mut NoSecrets,
            &mut SystemClock::default(),
            &DynCancellation(run.cancellation),
            run.lease_policy,
            &[],
            None,
        )?;
        driver.publish_after_run(
            run.control,
            loaded,
            &mut manifest,
            run.run_id,
            events_before,
            run.publication,
        );
        Ok(manifest)
    })
}

/// Whether every output of the stage is a table of a destination that keeps its rows in tables.
pub(crate) fn all_tables(outputs: &[runnel_runtime::derived::output::OutputConfig]) -> bool {
    outputs.iter().all(|output| {
        !runnel_core::destinations::uses_object_storage(&output.loaded.destination_type)
    })
}

/// The runner of a table destination: each output is a run of the destination's own runtime, and
/// `committed` takes the tables those runs commit, for the result.
pub(crate) fn table_runner<C>(
    committed: &runnel_runtime::derived::table::CommittedTables,
) -> OutputRunner<C>
where
    C: CommitControlPort + 'static,
{
    runnel_runtime::derived::table::runtime_runner(
        Box::new(crate::store::secret_backend),
        std::sync::Arc::clone(committed),
    )
}
