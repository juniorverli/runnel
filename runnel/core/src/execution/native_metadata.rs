//! Output projection for native source adapters that deliver source rows directly.
//! The declarative interpreter already maps its rows; this bridge leaves those alone.
use super::{DestinationBufferMetrics, ExecutionError, ExecutionPlan, RecordSink, Result};
use crate::mapping::RecordContext;
use serde_json::Value;
use std::collections::BTreeMap;

pub(super) struct NativeMetadataSink<'a> {
    plan: &'a ExecutionPlan,
    sink: &'a mut dyn RecordSink,
    contexts: BTreeMap<String, RecordContext>,
    ordinals: BTreeMap<usize, usize>,
    admitted_memory: Option<std::sync::Arc<super::MemoryBudget>>,
}

impl<'a> NativeMetadataSink<'a> {
    pub(super) fn new(
        plan: &'a ExecutionPlan,
        sink: &'a mut dyn RecordSink,
        contexts: BTreeMap<String, RecordContext>,
    ) -> Self {
        Self {
            plan,
            sink,
            contexts,
            ordinals: BTreeMap::new(),
            admitted_memory: None,
        }
    }

    pub(super) fn with_admitted_memory(
        mut self,
        memory: std::sync::Arc<super::MemoryBudget>,
    ) -> Self {
        self.admitted_memory = Some(memory);
        self
    }

    fn page_mapper(&self, stream_index: usize) -> Option<&crate::mapping::Mapper> {
        let adapter = self.plan.source_type();
        // Declarative and committed rows already have their output columns.
        if adapter == crate::sources::SourceType::API.as_str()
            || crate::sources::committed_record_key_of(adapter).is_some()
        {
            return None;
        }
        self.plan.mapper_of(stream_index)
    }
}

impl RecordSink for NativeMetadataSink<'_> {
    fn file_sinks(&self) -> Option<std::sync::Arc<dyn super::FileSinkProvider>> {
        self.sink.file_sinks()
    }

    fn admitted_run_memory(&self) -> Option<std::sync::Arc<super::MemoryBudget>> {
        self.admitted_memory
            .clone()
            .or_else(|| self.sink.admitted_run_memory())
    }
    fn visit_committed_rows(
        &mut self,
        object: &super::CommittedObject<'_>,
        on_rows: &mut dyn FnMut(&[Value]) -> Result<()>,
    ) -> Result<()> {
        self.sink.visit_committed_rows(object, on_rows)
    }
    fn retain_destination_reservation(
        &mut self,
        permit: super::MemoryPermit,
    ) -> Option<super::MemoryPermit> {
        self.sink.retain_destination_reservation(permit)
    }

    fn wants_record_contexts(&self) -> bool {
        self.sink.wants_record_contexts()
    }

    fn set_record_contexts(&mut self, contexts: BTreeMap<String, RecordContext>) {
        self.contexts = contexts.clone();
        self.ordinals.clear();
        self.sink.set_record_contexts(contexts);
    }

    fn origin_schema(
        &mut self,
        stream_index: usize,
        schema: &Value,
        identity: &crate::mapping::OutputIdentity,
        format: super::DestinationFormat,
    ) {
        self.sink
            .origin_schema(stream_index, schema, identity, format);
    }

    fn wants_idle_origin_schema(&self) -> bool {
        self.sink.wants_idle_origin_schema()
    }

    /// A typed page is not mapped: it goes to the sink as it is, and only a sink that reads it takes it.
    fn typed_page(&mut self, stream_index: usize, page: &dyn std::any::Any) -> Result<bool> {
        self.sink.typed_page(stream_index, page)
    }

    fn owned_page(&mut self, stream_index: usize, records: Vec<Value>) -> Result<()> {
        if self.page_mapper(stream_index).is_none() {
            return self.sink.owned_page(stream_index, records);
        }
        self.page(stream_index, &records)
    }

    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<()> {
        let Some(mapper) = self.page_mapper(stream_index) else {
            return self.sink.page(stream_index, records);
        };
        let partition_policy = self.plan.date_partitioning_of(stream_index);
        if !mapper.has_metadata() && partition_policy.is_none() {
            let first = self.ordinals.get(&stream_index).copied().unwrap_or(0);
            let next = first
                .checked_add(records.len())
                .ok_or(ExecutionError::Budget)?;
            let mapped = records
                .iter()
                .enumerate()
                .map(|(offset, record)| {
                    mapper
                        .map_record(stream_index, first + offset, record)
                        .map_err(ExecutionError::Mapping)
                })
                .collect::<Result<Vec<_>>>()?;
            self.sink.owned_page(stream_index, mapped)?;
            self.ordinals.insert(stream_index, next);
            return Ok(());
        }
        let descriptor = self
            .plan
            .selected_stream_descriptors()
            .into_iter()
            .find(|stream| stream.source_index == stream_index)
            .ok_or(ExecutionError::Configuration)?;
        let context = self
            .contexts
            .get(&descriptor.stream_key)
            .ok_or(ExecutionError::Configuration)?;
        let first =
            self.ordinals.get(&stream_index).copied().unwrap_or(
                usize::try_from(context.record_offset).map_err(|_| ExecutionError::Budget)?,
            );
        let next = first
            .checked_add(records.len())
            .ok_or(ExecutionError::Budget)?;
        let key_fields = descriptor
            .primary_key_paths
            .iter()
            .filter_map(|path| path.first())
            .chain(&descriptor.cursor_field)
            .map(String::as_str)
            .collect::<Vec<_>>();
        let mapped = records
            .iter()
            .enumerate()
            .map(|(offset, record)| {
                let prepared = partition_policy
                    .map(|policy| {
                        policy.prepare_mapped_record(record, context, stream_index, first + offset)
                    })
                    .transpose()
                    .map_err(ExecutionError::Mapping)?;
                let record = prepared.as_ref().unwrap_or(record);
                mapper
                    .map_record_with_context(
                        stream_index,
                        first + offset,
                        record,
                        context,
                        &key_fields,
                    )
                    .map_err(ExecutionError::Mapping)
            })
            .collect::<Result<Vec<_>>>()?;
        self.sink.owned_page(stream_index, mapped)?;
        self.ordinals.insert(stream_index, next);
        Ok(())
    }

    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        self.sink.destination_buffer_metrics()
    }

    fn delivery_head(&self) -> bool {
        self.sink.delivery_head()
    }
    fn wants_checkpoints(&self) -> bool {
        self.sink.wants_checkpoints()
    }

    fn repair_commits_in_destination(&self) -> bool {
        self.sink.repair_commits_in_destination()
    }

    fn repair_merges_window(&self) -> bool {
        self.sink.repair_merges_window()
    }

    fn merge_repair_window(
        &mut self,
        stream_index: usize,
        input: crate::dedup::DeduplicationInput,
        progress: &mut dyn super::DeduplicationProgress,
    ) -> Result<Vec<crate::commit::ObjectRef>> {
        self.sink.merge_repair_window(stream_index, input, progress)
    }

    fn repair_rewrite_rows(
        &mut self,
        stream_index: usize,
        rows: &[Value],
    ) -> Result<Vec<crate::commit::ObjectRef>> {
        self.sink.repair_rewrite_rows(stream_index, rows)
    }

    fn commit_repair_window(
        &mut self,
        stream_index: usize,
        window: &super::RepairWindowCommit<'_>,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<super::RepairWindowCommitted> {
        self.sink
            .commit_repair_window(stream_index, window, expected_generation, now)
    }

    fn checkpoint(
        &mut self,
        stream_index: usize,
        checkpoint: &crate::commit::CursorCheckpoint,
        expected_generation: Option<u64>,
    ) -> Result<Option<u64>> {
        self.sink
            .checkpoint(stream_index, checkpoint, expected_generation)
    }

    fn checkpoint_with_clock(
        &mut self,
        stream_index: usize,
        checkpoint: &crate::commit::CursorCheckpoint,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<u64>> {
        self.sink
            .checkpoint_with_clock(stream_index, checkpoint, expected_generation, now)
    }

    fn take_checkpoint_objects(
        &mut self,
        stream_index: usize,
    ) -> Result<Option<Vec<crate::commit::ObjectRef>>> {
        self.sink.take_checkpoint_objects(stream_index)
    }

    fn checkpoint_published(&mut self, stream_index: usize) {
        self.sink.checkpoint_published(stream_index);
    }

    fn publish_checkpoint_view(
        &mut self,
        stream_index: usize,
        control: &mut dyn crate::commit::CommitControlPort,
        budget: std::time::Duration,
    ) {
        self.sink
            .publish_checkpoint_view(stream_index, control, budget);
    }

    fn confirms_pages(&self) -> bool {
        self.sink.confirms_pages()
    }
    fn page_confirmation_due(&self, stream_index: usize) -> bool {
        self.sink.page_confirmation_due(stream_index)
    }
    fn take_confirmed_page_objects(
        &mut self,
        stream_index: usize,
    ) -> Result<Option<Vec<crate::commit::ObjectRef>>> {
        self.sink.take_confirmed_page_objects(stream_index)
    }
    fn windows_remaining(&mut self, stream_index: usize) {
        self.sink.windows_remaining(stream_index);
    }
    fn soft_stopped(&mut self, stream_index: usize, windows_left: usize) {
        self.sink.soft_stopped(stream_index, windows_left);
    }
    fn window_committed_partially(
        &mut self,
        stream_index: usize,
        committed: usize,
        remaining: usize,
    ) {
        self.sink
            .window_committed_partially(stream_index, committed, remaining);
    }
    fn source_schema_observations(
        &mut self,
        observations: &BTreeMap<usize, super::SourceSchemaObservation>,
    ) {
        self.sink.source_schema_observations(observations);
    }
    fn schema_validations(&mut self, validations: &BTreeMap<usize, super::SchemaValidation>) {
        self.sink.schema_validations(validations);
    }
    fn partition_states_evicted(&mut self, stream_index: usize, count: usize) {
        self.sink.partition_states_evicted(stream_index, count);
    }
    fn partition_state_evictions(
        &mut self,
        stream_index: usize,
        evictions: super::PartitionEvictions,
    ) {
        self.sink.partition_state_evictions(stream_index, evictions);
    }
    fn partition_state_budget_exceeded(
        &mut self,
        stream_index: usize,
        state_bytes: usize,
        limit_bytes: usize,
    ) {
        self.sink
            .partition_state_budget_exceeded(stream_index, state_bytes, limit_bytes);
    }
    fn cursor_beyond_ceiling(&mut self, stream_index: usize, beyond: super::CursorBeyondCeiling) {
        self.sink.cursor_beyond_ceiling(stream_index, beyond);
    }
    fn response_ignored(
        &mut self,
        stream_index: usize,
        status_class: &str,
        first_page: bool,
        count: usize,
    ) {
        self.sink
            .response_ignored(stream_index, status_class, first_page, count);
    }
    fn budget_refused(&mut self, stream_index: usize, refusal: &super::BudgetRefusal) {
        self.sink.budget_refused(stream_index, refusal);
    }
    fn admission_refused(&mut self, refusal: &super::AdmissionRefusal) {
        self.sink.admission_refused(refusal);
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/native_metadata/tests.rs"]
mod tests;
