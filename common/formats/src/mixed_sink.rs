//! Route a run's regular and deduplicated streams through the existing writers.
//! The regular writer owns the only object port until it is finished; its port
//! then moves into the deduplicating writer for supervised compaction.
use super::{
    BatchLimits, CompleteOutput, ConfiguredRecordSink, DEFAULT_BUFFER_LIMIT,
    DeduplicatingRecordSink,
};
use runnel_core::execution::{
    DeduplicationInput, DeduplicationProgress, DestinationBufferMetrics, DestinationConfig,
    ExecutionError, ObjectPort, RecordSink, SinkCompletion,
};
use serde_json::Value;
use std::{borrow::Cow, collections::BTreeSet, time::Duration};

/// The deduplication buffer does not write until the real port is moved into it.
struct BufferOnly;
impl ObjectPort for BufferOnly {
    fn put(&mut self, _: &str, _: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        Err(ExecutionError::Configuration)
    }
}

pub struct MixedRecordSink<O: ObjectPort> {
    regular: Box<ConfiguredRecordSink<O>>,
    deduplicating: Box<DeduplicatingRecordSink<BufferOnly>>,
    destination: DestinationConfig,
    limit: usize,
    peak: usize,
    reservation: Option<runnel_core::execution::MemoryPermit>,
}

impl<O: ObjectPort> MixedRecordSink<O> {
    /// The files of a mixed run land through the regular sink, which holds the real port.
    pub(super) fn file_sinks(
        &self,
    ) -> Option<std::sync::Arc<dyn runnel_core::execution::FileSinkProvider>> {
        runnel_core::execution::RecordSink::file_sinks(self.regular.as_ref())
    }

    pub(super) fn retain_destination_reservation(
        &mut self,
        permit: runnel_core::execution::MemoryPermit,
    ) -> Option<runnel_core::execution::MemoryPermit> {
        self.reservation.replace(permit)
    }
    pub(super) fn new(
        object_store: O,
        destination: &DestinationConfig,
        connection_id: String,
        run_id: String,
        attempt_id: String,
        limits: BatchLimits,
    ) -> Result<Self, ExecutionError> {
        let deduplicating = DeduplicatingRecordSink::new(
            BufferOnly,
            destination,
            connection_id.clone(),
            run_id.clone(),
            attempt_id.clone(),
            limits,
        );
        let regular = ConfiguredRecordSink::new_regular(
            object_store,
            destination,
            connection_id,
            run_id,
            attempt_id,
            limits,
        )?;
        Ok(Self {
            regular: Box::new(regular),
            deduplicating: Box::new(deduplicating),
            destination: destination.clone(),
            limit: DEFAULT_BUFFER_LIMIT,
            peak: 0,
            reservation: None,
        })
    }

    pub(super) fn set_buffer_limit(&mut self, bytes: usize) -> Result<(), ExecutionError> {
        self.deduplicating.set_buffer_limit(bytes)?;
        self.regular.set_initial_buffer_limit(bytes)?;
        self.limit = bytes;
        Ok(())
    }

    pub(super) fn set_primary_keys(
        &mut self,
        primary_keys: std::collections::BTreeMap<usize, Vec<Vec<String>>>,
    ) {
        self.deduplicating.set_primary_keys(primary_keys);
    }

    pub(super) fn use_dedup_spill(
        &mut self,
        config: &super::DedupSpill,
    ) -> Result<(), ExecutionError> {
        self.deduplicating.use_dedup_spill(config)
    }

    pub(super) fn set_incremental(&mut self, streams: &BTreeSet<usize>) {
        self.deduplicating.set_incremental(streams);
    }

    pub(super) fn spills(&self) -> bool {
        self.deduplicating.spills()
    }

    pub(super) fn spill_committed_object(
        &mut self,
        stream_index: usize,
        object: Vec<u8>,
        max_records: usize,
        max_bytes: usize,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<(), ExecutionError> {
        self.deduplicating.spill_committed_object(
            stream_index,
            object,
            max_records,
            max_bytes,
            progress,
        )
    }

    pub(super) fn set_selected(&mut self, selected: &BTreeSet<usize>, partitioned: bool) {
        self.regular.set_selected(selected, partitioned);
        self.deduplicating.set_selected(selected);
    }

    fn observe_peak(&mut self) {
        let regular = self.regular.destination_buffer_metrics();
        let dedup = self.deduplicating.destination_buffer_metrics();
        self.peak = self
            .peak
            .max(
                regular
                    .peak_buffered_bytes
                    .saturating_add(dedup.buffered_bytes),
            )
            .max(
                dedup
                    .peak_buffered_bytes
                    .saturating_add(regular.buffered_bytes),
            );
    }

    pub(super) fn metrics(&self) -> DestinationBufferMetrics {
        let regular = self.regular.destination_buffer_metrics();
        let dedup = self.deduplicating.destination_buffer_metrics();
        DestinationBufferMetrics {
            buffered_bytes: regular.buffered_bytes.saturating_add(dedup.buffered_bytes),
            peak_buffered_bytes: self.peak,
            limit_bytes: self.limit,
        }
    }

    pub(super) fn page(
        &mut self,
        index: usize,
        records: Cow<'_, [Value]>,
    ) -> Result<(), ExecutionError> {
        if records.is_empty() {
            return Ok(());
        }
        if self.destination.write_mode_of(index).is_deduplicated() {
            let regular_bytes = self.regular.destination_buffer_metrics().buffered_bytes;
            self.deduplicating.set_working_limit(
                self.limit
                    .checked_sub(regular_bytes)
                    .ok_or(ExecutionError::Budget)?,
            )?;
            self.deduplicating.buffer_page(index, records)?;
        } else {
            let dedup_bytes = self
                .deduplicating
                .destination_buffer_metrics()
                .buffered_bytes;
            let available = self
                .limit
                .checked_sub(dedup_bytes)
                .ok_or(ExecutionError::Budget)?;
            self.regular.set_working_buffer_limit(available)?;
            self.regular.page(index, &records)?;
        }
        self.observe_peak();
        Ok(())
    }

    /// No selected stream required deduplication, despite an override on an
    /// unselected stream. This uses the normal completion path.
    pub(super) fn finish(self) -> Result<CompleteOutput, ExecutionError> {
        if !self.deduplicating.is_empty() {
            return Err(ExecutionError::Configuration);
        }
        (*self.regular).finish()
    }

    pub(super) fn finish_deduplicated(
        self,
        input: DeduplicationInput,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<SinkCompletion, ExecutionError> {
        let max_records = input.max_records;
        let Self {
            regular,
            mut deduplicating,
            limit,
            peak,
            reservation: _reservation,
            ..
        } = self;
        let held_dedup_bytes = deduplicating.destination_buffer_metrics().buffered_bytes;
        let (object_store, regular_output) = (*regular).finish_with_store(Some(progress))?;
        // The regular buffers are gone. Compaction may now use the full shared budget.
        deduplicating.set_working_limit(limit)?;
        let mut output = deduplicating
            .with_object_store(object_store)
            .finish(input, progress)?;
        // The compactor's budget previously covered every selected stream.
        // Keep that same whole-run cap when regular streams stage separately.
        let records = regular_output
            .objects
            .iter()
            .map(|object| object.records as u64)
            .chain(output.objects.iter().map(|object| object.records))
            .try_fold(0_u64, u64::checked_add)
            .ok_or(ExecutionError::Budget)?;
        if records > max_records as u64 {
            return Err(ExecutionError::Budget);
        }
        output.objects.extend(
            regular_output
                .objects
                .into_iter()
                .map(|object| object.object_ref()),
        );
        output.buffer_metrics.peak_buffered_bytes =
            output.buffer_metrics.peak_buffered_bytes.max(peak).max(
                regular_output
                    .buffer_metrics
                    .peak_buffered_bytes
                    .saturating_add(held_dedup_bytes),
            );
        output.buffer_metrics.limit_bytes = limit;
        Ok(output)
    }
}
