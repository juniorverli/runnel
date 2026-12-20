//! The sink wrapper that feeds the quality checks (see [`crate::quality`]). It sits between the
//! source and the destination's sink, so it sees the records as the destination receives them,
//! counts them into the checks' counters and passes every page on unchanged. A commit unit ends at
//! a checkpoint and at the end of the run; the wrapper evaluates the unit before the checkpoint is
//! taken, so a failed check stops that unit's commit.
use super::{DestinationBufferMetrics, ExecutionError, RecordSink, Result};
use crate::mapping::RecordContext;
use crate::quality::{QualityPlan, QualityRun};
use crate::sources::SourceRunContext;
use serde_json::Value;
use std::collections::BTreeMap;

pub(crate) struct QualitySink<'a> {
    inner: &'a mut dyn RecordSink,
    run: QualityRun,
    /// A check with `on_fail: fail` stopped a checkpoint: the error the runner saw is not the cause.
    stopped: bool,
}

impl<'a> QualitySink<'a> {
    pub(crate) fn new(inner: &'a mut dyn RecordSink, run: QualityRun) -> Self {
        Self {
            inner,
            run,
            stopped: false,
        }
    }
}

impl RecordSink for QualitySink<'_> {
    fn file_sinks(&self) -> Option<std::sync::Arc<dyn super::FileSinkProvider>> {
        self.inner.file_sinks()
    }

    fn admitted_run_memory(&self) -> Option<std::sync::Arc<super::MemoryBudget>> {
        self.inner.admitted_run_memory()
    }

    fn retain_destination_reservation(
        &mut self,
        permit: super::MemoryPermit,
    ) -> Option<super::MemoryPermit> {
        self.inner.retain_destination_reservation(permit)
    }

    fn wants_record_contexts(&self) -> bool {
        self.inner.wants_record_contexts()
    }

    fn reserves_record_metadata(&self) -> bool {
        self.inner.reserves_record_metadata()
    }

    fn set_record_contexts(&mut self, contexts: BTreeMap<String, RecordContext>) {
        self.inner.set_record_contexts(contexts);
    }

    fn origin_schema(
        &mut self,
        stream_index: usize,
        schema: &Value,
        identity: &crate::mapping::OutputIdentity,
        format: super::DestinationFormat,
    ) {
        self.inner
            .origin_schema(stream_index, schema, identity, format);
    }

    fn wants_idle_origin_schema(&self) -> bool {
        self.inner.wants_idle_origin_schema()
    }

    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<()> {
        self.inner.page(stream_index, records)?;
        self.run.observe(stream_index, records);
        Ok(())
    }

    fn owned_page(&mut self, stream_index: usize, records: Vec<Value>) -> Result<()> {
        if !self.run.checks(stream_index) {
            return self.inner.owned_page(stream_index, records);
        }
        // Count first: the destination may take the records, so they cannot be read after.
        self.run.observe(stream_index, &records);
        self.inner.owned_page(stream_index, records)
    }

    /// A typed columnar page cannot be read here, so a checked stream declines it: the source
    /// then sends the same rows as records, which are counted, rather than go uncounted.
    fn typed_page(&mut self, stream_index: usize, page: &dyn std::any::Any) -> Result<bool> {
        if self.run.checks(stream_index) {
            return Ok(false);
        }
        self.inner.typed_page(stream_index, page)
    }

    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        self.inner.destination_buffer_metrics()
    }

    fn delivery_head(&self) -> bool {
        self.inner.delivery_head()
    }

    fn wants_checkpoints(&self) -> bool {
        self.inner.wants_checkpoints()
    }

    fn checkpoint(
        &mut self,
        stream_index: usize,
        checkpoint: &crate::commit::CursorCheckpoint,
        expected_generation: Option<u64>,
    ) -> Result<Option<u64>> {
        self.inner
            .checkpoint(stream_index, checkpoint, expected_generation)
    }

    fn repair_commits_in_destination(&self) -> bool {
        self.inner.repair_commits_in_destination()
    }

    fn repair_merges_window(&self) -> bool {
        self.inner.repair_merges_window()
    }

    /// The window's checks run here, before its rows are merged into the view, as they run before
    /// [`take_checkpoint_objects`](Self::take_checkpoint_objects) hands over an `append` window.
    fn merge_repair_window(
        &mut self,
        stream_index: usize,
        input: crate::dedup::DeduplicationInput,
        progress: &mut dyn super::DeduplicationProgress,
    ) -> Result<Vec<crate::commit::ObjectRef>> {
        if self.run.end_unit(stream_index) {
            self.stopped = true;
            return Err(ExecutionError::QualityCheckFailed);
        }
        self.inner
            .merge_repair_window(stream_index, input, progress)
    }

    /// The rows a repair keeps from a replaced object are not the run's records: the checks do not
    /// count them.
    fn repair_rewrite_rows(
        &mut self,
        stream_index: usize,
        rows: &[Value],
    ) -> Result<Vec<crate::commit::ObjectRef>> {
        self.inner.repair_rewrite_rows(stream_index, rows)
    }

    /// A repair window of a table destination commits through the sink instead of through
    /// [`take_checkpoint_objects`](Self::take_checkpoint_objects): the window's checks run here,
    /// before the sink opens its transaction. A failed check leaves the table and the repair's
    /// progress as they were.
    fn commit_repair_window(
        &mut self,
        stream_index: usize,
        window: &super::RepairWindowCommit<'_>,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<super::RepairWindowCommitted> {
        if self.run.end_unit(stream_index) {
            self.stopped = true;
            return Err(ExecutionError::QualityCheckFailed);
        }
        self.inner
            .commit_repair_window(stream_index, window, expected_generation, now)
    }

    /// A repair that compares the rows it would write with the committed ones reads them through
    /// the destination's sink.
    fn visit_committed_rows(
        &mut self,
        object: &super::CommittedObject<'_>,
        on_rows: &mut dyn FnMut(&[Value]) -> Result<()>,
    ) -> Result<()> {
        self.inner.visit_committed_rows(object, on_rows)
    }

    fn checkpoint_with_clock(
        &mut self,
        stream_index: usize,
        checkpoint: &crate::commit::CursorCheckpoint,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<u64>> {
        self.inner
            .checkpoint_with_clock(stream_index, checkpoint, expected_generation, now)
    }

    /// The runner asks for this at the start of every checkpoint, before the unit is committed
    /// by either path, so the unit's checks run here.
    fn take_checkpoint_objects(
        &mut self,
        stream_index: usize,
    ) -> Result<Option<Vec<crate::commit::ObjectRef>>> {
        if self.run.end_unit(stream_index) {
            self.stopped = true;
            return Err(ExecutionError::QualityCheckFailed);
        }
        self.inner.take_checkpoint_objects(stream_index)
    }

    fn checkpoint_published(&mut self, stream_index: usize) {
        self.inner.checkpoint_published(stream_index);
    }

    fn publish_checkpoint_view(
        &mut self,
        stream_index: usize,
        control: &mut dyn crate::commit::CommitControlPort,
        budget: std::time::Duration,
    ) {
        self.inner
            .publish_checkpoint_view(stream_index, control, budget);
    }

    fn confirms_pages(&self) -> bool {
        self.inner.confirms_pages()
    }

    fn page_confirmation_due(&self, stream_index: usize) -> bool {
        self.inner.page_confirmation_due(stream_index)
    }

    fn take_confirmed_page_objects(
        &mut self,
        stream_index: usize,
    ) -> Result<Option<Vec<crate::commit::ObjectRef>>> {
        self.inner.take_confirmed_page_objects(stream_index)
    }

    fn windows_remaining(&mut self, stream_index: usize) {
        self.inner.windows_remaining(stream_index);
    }

    fn soft_stopped(&mut self, stream_index: usize, windows_left: usize) {
        self.inner.soft_stopped(stream_index, windows_left);
    }

    fn window_committed_partially(
        &mut self,
        stream_index: usize,
        committed: usize,
        remaining: usize,
    ) {
        self.inner
            .window_committed_partially(stream_index, committed, remaining);
    }

    fn source_schema_observations(
        &mut self,
        observations: &BTreeMap<usize, super::SourceSchemaObservation>,
    ) {
        self.inner.source_schema_observations(observations);
    }

    fn schema_validations(&mut self, validations: &BTreeMap<usize, super::SchemaValidation>) {
        self.run.schema_validations(validations);
        self.inner.schema_validations(validations);
    }

    fn partition_states_evicted(&mut self, stream_index: usize, count: usize) {
        self.inner.partition_states_evicted(stream_index, count);
    }

    fn partition_state_evictions(
        &mut self,
        stream_index: usize,
        evictions: super::PartitionEvictions,
    ) {
        self.inner
            .partition_state_evictions(stream_index, evictions);
    }

    fn partition_state_budget_exceeded(
        &mut self,
        stream_index: usize,
        state_bytes: usize,
        limit_bytes: usize,
    ) {
        self.inner
            .partition_state_budget_exceeded(stream_index, state_bytes, limit_bytes);
    }

    fn cursor_beyond_ceiling(&mut self, stream_index: usize, beyond: super::CursorBeyondCeiling) {
        self.inner.cursor_beyond_ceiling(stream_index, beyond);
    }

    fn response_ignored(
        &mut self,
        stream_index: usize,
        status_class: &str,
        first_page: bool,
        count: usize,
    ) {
        self.inner
            .response_ignored(stream_index, status_class, first_page, count);
    }

    fn budget_refused(&mut self, stream_index: usize, refusal: &super::BudgetRefusal) {
        self.inner.budget_refused(stream_index, refusal);
    }

    fn admission_refused(&mut self, refusal: &super::AdmissionRefusal) {
        self.inner.admission_refused(refusal);
    }
}

/// Run `execute` over `context` with the plan's checks armed, and apply them: a check with
/// `on_fail: fail` that does not pass ends the run with [`ExecutionError::QualityCheckFailed`]
/// before the caller publishes anything. What was evaluated is kept in `plan` either way.
pub(crate) fn execute_checked<T>(
    plan: &QualityPlan,
    context: SourceRunContext<'_>,
    execute: impl FnOnce(SourceRunContext<'_>) -> Result<T>,
) -> Result<T> {
    let run = plan.begin(context.clock.now());
    let SourceRunContext {
        config,
        secret_references,
        selected_streams,
        adapter_plan,
        committed_cursor_states,
        limits,
        mode,
        allow_incremental,
        pins,
        http,
        secrets,
        clock,
        sink,
        lease_supervisor,
        cancellation,
    } = context;
    let mut checked = QualitySink::new(sink, run);
    let result = execute(SourceRunContext {
        config,
        secret_references,
        selected_streams,
        adapter_plan,
        committed_cursor_states,
        limits,
        mode,
        allow_incremental,
        pins,
        http,
        secrets,
        clock,
        sink: &mut checked,
        // Reborrowed for the shorter life of the wrapper, which the object bound must follow.
        lease_supervisor: lease_supervisor
            .map(|supervisor| -> &mut dyn super::LeaseSupervisor { supervisor }),
        cancellation,
    });
    let QualitySink { run, stopped, .. } = checked;
    match result {
        Ok(outcome) => {
            let (report, failed) = run.finish();
            plan.finish(report);
            if failed {
                Err(ExecutionError::QualityCheckFailed)
            } else {
                Ok(outcome)
            }
        }
        Err(_) if stopped => {
            plan.finish(run.into_report());
            Err(ExecutionError::QualityCheckFailed)
        }
        Err(error) => Err(error),
    }
}
