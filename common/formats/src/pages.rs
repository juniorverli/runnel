//! Staging each complete page of a full-refresh stream, for a run that continues an interrupted
//! one (`resume_full_refresh`): the sink hands the page's objects to the run, which saves them
//! with the page's position.
use super::parts::PartKey;
use super::{ConfiguredRecordSink, StagedObject, take_staged};
use runnel_core::execution::{ExecutionError, ObjectPort};

/// A continuing run confirms its pages once the open object holds this much (as JSON), so a
/// crash repeats about this much reading and objects stay large.
const CONFIRM_PAGES_MIN_BYTES: usize = 1024 * 1024;

impl<O: ObjectPort> ConfiguredRecordSink<O> {
    /// Hand the objects staged for each complete page of a full-refresh stream to the run, which
    /// saves them with the page's position so an interrupted run continues after it. Only an
    /// `append` or `overwrite` output can: a deduplicating sink merges its whole run at the end.
    pub fn with_page_confirmation(mut self, enabled: bool) -> Result<Self, ExecutionError> {
        match &mut self {
            _ if !enabled => {}
            Self::Avro(sink) if !sink.has_partitioning() => sink.confirm_pages = true,
            Self::Parquet(sink) if !sink.has_partitioning() => sink.confirm_pages = true,
            Self::Csv(sink) if !sink.has_partitioning() => sink.confirm_pages = true,
            Self::Orc(sink) if !sink.has_partitioning() => sink.confirm_pages = true,
            Self::Jsonl(sink) if !sink.has_partitioning() => sink.confirm_pages = true,
            _ => return Err(ExecutionError::Configuration),
        }
        Ok(self)
    }

    pub(super) fn confirms_pages_flag(&self) -> bool {
        match self {
            Self::Avro(sink) => sink.confirm_pages,
            Self::Parquet(sink) => sink.confirm_pages,
            Self::Csv(sink) => sink.confirm_pages,
            Self::Orc(sink) => sink.confirm_pages,
            Self::Jsonl(sink) => sink.confirm_pages,
            Self::Deduplicating(_) => false,
            Self::Mixed(_) => false,
        }
    }

    /// Whether the open object of `stream_index` is big enough to cut and save.
    pub(super) fn confirmation_due(&self, stream_index: usize) -> bool {
        let buffered = match self {
            Self::Avro(sink) => sink
                .streams
                .get(&PartKey::unpartitioned(stream_index))
                .map(|part| part.counters.bytes),
            Self::Parquet(sink) => sink
                .streams
                .get(&PartKey::unpartitioned(stream_index))
                .map(|part| part.counters.bytes),
            Self::Csv(sink) => sink
                .streams
                .get(&PartKey::unpartitioned(stream_index))
                .map(|part| part.counters.bytes),
            Self::Orc(sink) => sink
                .streams
                .get(&PartKey::unpartitioned(stream_index))
                .map(|part| part.counters.bytes),
            Self::Jsonl(sink) => sink
                .streams
                .get(&PartKey::unpartitioned(stream_index))
                .map(|part| part.counters.bytes),
            Self::Deduplicating(_) => None,
            Self::Mixed(_) => None,
        };
        buffered.is_some_and(|bytes| bytes >= CONFIRM_PAGES_MIN_BYTES)
    }

    /// Stage everything buffered for `stream_index` and move out the objects staged for it, when
    /// `enabled(checkpoints, confirm_pages)` says the run takes them; `None` otherwise.
    pub(super) fn take_objects(
        &mut self,
        stream_index: usize,
        enabled: impl Fn(bool, bool) -> bool,
    ) -> Result<Option<Vec<runnel_core::commit::ObjectRef>>, ExecutionError> {
        let objects = match self {
            Self::Avro(sink) if enabled(sink.checkpoints, sink.confirm_pages) => {
                sink.flush_stream(stream_index)?;
                take_staged(&mut sink.staged, stream_index)
            }
            Self::Parquet(sink) if enabled(sink.checkpoints, sink.confirm_pages) => {
                sink.flush_stream(stream_index)?;
                take_staged(&mut sink.staged, stream_index)
            }
            Self::Csv(sink) if enabled(sink.checkpoints, sink.confirm_pages) => {
                sink.flush_stream(stream_index)?;
                take_staged(&mut sink.staged, stream_index)
            }
            Self::Orc(sink) if enabled(sink.checkpoints, sink.confirm_pages) => {
                sink.flush_stream(stream_index)?;
                take_staged(&mut sink.staged, stream_index)
            }
            Self::Jsonl(sink) if enabled(sink.checkpoints, sink.confirm_pages) => {
                sink.flush_stream(stream_index)?;
                take_staged(&mut sink.staged, stream_index)
            }
            _ => return Ok(None),
        };
        Ok(Some(
            objects.into_iter().map(StagedObject::object_ref).collect(),
        ))
    }
}
