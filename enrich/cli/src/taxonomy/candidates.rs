//! The texts a classification reads, as `runnel-enrich taxonomy propose` finds them.
//!
//! The pipeline's input is read from the start, through the same input run `runnel-enrich plan` uses but
//! over a store that remembers nothing, so the cursor of the pipeline neither limits the texts
//! nor moves. Each input row becomes an item, and its text is what the classification reads for it:
//! an input column, or the result of the operation before it, taken from the result cache. A result
//! that is not cached is not there: proposing pays for no call but its own.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arrow::array::RecordBatch;
use runnel_core::execution::{
    DeduplicationProgress, ExecutionError, Limits, NeverCancelled, SystemClock,
};
use runnel_enrich::{Candidate, EnrichBlock, Executor, ResultCache, RunOptions};
use runnel_runtime::composition;
use runnel_runtime::derived::Block;
use runnel_runtime::derived::convert::batches_to_rows;
use runnel_runtime::derived::output::{OutputSpec, output_configurations};
use runnel_runtime::derived::publication::{ProductionPublication, output_runner_shared};
use runnel_runtime::derived::run::{NoHttp, OutputProducer, Relations, Stage, run_derived};
use uuid::Uuid;

use crate::enrich::refuse;
use crate::notice::{self, Stop};
use crate::plan::Overlay;
use crate::plans::{TablePlan, WindowFilter};
use crate::run::{output_specs, tables};
use crate::validate::Valid;
use runnel_core::destinations::DestinationStore;

/// The memory the run may buffer for the input: the run's own budget for a stage.
const READ_MEMORY_BYTES: u64 = 1 << 30;

/// The stage of the reading run: the texts of the target table, then a stop before anything commits.
struct Reader {
    block: EnrichBlock,
    skip_base: std::path::PathBuf,
    pipeline: String,
    table: String,
    operation: String,
    plan: TablePlan,
    cache: Arc<dyn ResultCache>,
    found: Arc<Mutex<Vec<Candidate>>>,
}

impl OutputProducer for Reader {
    fn produce(
        &mut self,
        relations: &Relations,
        output: &OutputSpec,
        _: Duration,
    ) -> Result<Vec<RecordBatch>, ExecutionError> {
        // The other tables of the block have nothing to say about this classification.
        if output.table != self.table {
            return Ok(Vec::new());
        }
        let table = &self.table;
        let Some(spec) = self.block.outputs.iter().find(|o| &o.table == table) else {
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
        .map_err(|error| refuse(error.code, &error.path, &error.message))?;
        let executor = Executor::new(
            &self.block,
            table,
            self.plan.operations.clone(),
            RunOptions::new(self.pipeline.clone(), "1970-01-01T00:00:00Z"),
        )
        .map_err(|_| ExecutionError::Configuration)?;
        let mut found = Vec::new();
        for item in &window.items {
            let text = executor
                .cached_input_text(item, &self.operation, self.cache.as_ref())
                .map_err(|_| {
                    notice::stopped(Stop::CACHE_FAILED, None, Some("candidates"));
                    ExecutionError::Sink
                })?;
            if let Some(text) = text {
                found.push(Candidate {
                    key: item.key.clone(),
                    text,
                });
            }
        }
        *self.found.lock().unwrap_or_else(PoisonError::into_inner) = found;
        Ok(Vec::new())
    }

    fn produce_supervised(
        &mut self,
        relations: &Relations,
        output: &OutputSpec,
        budget: Duration,
        _: &mut dyn DeduplicationProgress,
    ) -> Result<Vec<RecordBatch>, ExecutionError> {
        let batches = self.produce(relations, output, budget)?;
        if output.table == self.table {
            // The texts are read: stop before anything commits.
            return Err(ExecutionError::Cancelled);
        }
        Ok(batches)
    }
}

/// The texts `operation` of `table` reads, for every row of the pipeline's input. The error is the
/// code of a run that cannot start.
pub(crate) fn collect(
    valid: &Valid,
    table: &str,
    operation: &str,
    cache: Arc<dyn ResultCache>,
    limits: &Limits,
    skip_base: &std::path::Path,
) -> Result<Vec<Candidate>, &'static str> {
    let loaded = &valid.loaded;
    let specs = output_specs(loaded, valid).map_err(|_| "configuration_invalid")?;
    let content_identity = loaded.source_type == runnel_files::SOURCE_TYPE;
    let outputs = output_configurations(Block::ENRICH, loaded, &specs, content_identity)
        .map_err(|_| "configuration_invalid")?;
    let plan = tables(valid).remove(table).ok_or("configuration_invalid")?;
    let Ok(mut secrets) = composition::secrets() else {
        return Err("RNL-SECRET-BACKEND-UNAVAILABLE");
    };
    let found = Arc::new(Mutex::new(Vec::new()));
    let stage = Stage {
        block: Block::ENRICH,
        specs,
        outputs,
        producer: Box::new(Reader {
            block: valid.block.clone(),
            skip_base: skip_base.to_path_buf(),
            pipeline: loaded.pipeline_id.clone(),
            table: table.to_owned(),
            operation: operation.to_owned(),
            plan,
            cache,
            found: Arc::clone(&found),
        }),
        runner: output_runner_shared(
            || Err::<DestinationStore, _>("propose_writes_nothing"),
            Arc::new(Mutex::new(Default::default())),
            ProductionPublication,
        ),
        retry_pending: None,
        now: Box::new(chrono::Utc::now),
        memory_bytes: READ_MEMORY_BYTES,
    };
    let lease = runnel_core::commit::object_run_lease_policy(limits.elapsed.as_secs())
        .map_err(|_| "deadline_invalid")?;
    let key = format!("propose-{}", Uuid::new_v4());
    let run_id = runnel_runtime::invocation::chained_run_id(&loaded.pipeline_id, &key, 1);
    // The run ends cancelled by design once the texts are read: only `found` matters.
    let _ = run_derived(
        loaded,
        stage,
        &run_id,
        &Uuid::new_v4().to_string(),
        "propose",
        limits,
        Overlay::fresh(),
        &mut NoHttp,
        &mut secrets,
        &mut SystemClock::default(),
        &NeverCancelled,
        lease,
    );
    let candidates = std::mem::take(&mut *found.lock().unwrap_or_else(PoisonError::into_inner));
    Ok(candidates)
}
