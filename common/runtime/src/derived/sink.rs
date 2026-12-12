//! The capture sink of the input run.
//!
//! The input run reads its source and pushes its pages here: JSON rows of a `runnel-view` source,
//! typed with the origin schema the source announces, or Arrow batches of a `files` source (typed
//! pages), kept as they are. Nothing is forwarded to a destination writer: a format writer cuts and
//! uploads parts while pages arrive, and the source cursor must not commit before the outputs do. The
//! sink keeps each page as Arrow and digests the rows. In `finish` it hands everything to the stage runner, which runs Runnel Transform and
//! writes each output table. The input stream itself commits no object, so the run's commit only
//! advances the origin cursor, and it does that last.
//!
//! Where the pages are kept: in the run's spool files ([`CaptureSink::spooling`]), so the sink
//! holds one page whatever the origin increment holds, or in memory against the stage's memory
//! budget when the run has no spool directory.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use runnel_core::Diagnostic;
use runnel_core::commit::ObjectRef;
use runnel_core::execution::{
    CompletingRecordSink, DeduplicationInput, DeduplicationProgress, DestinationFormat,
    ExecutionError, RecordSink, SinkCompletion,
};
use runnel_core::mapping::OutputIdentity;
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::convert::{empty_batch, rows_to_batch};
use super::run::STAGE_COMPONENT;
use super::spool::{SpoolError, SpoolSession, SpoolWriter, Spooled};
use super::{Block, diagnostic};
use runnel_core::sources::failure::note_failure;

/// The step a failure names when the input rows pass the stage's memory budget.
const INPUT_BUFFER: &str = "input_buffer";
/// The step a failure names when the input rows cannot be typed or digested.
const INPUT_ROWS: &str = "input_rows";

type Result<T> = std::result::Result<T, ExecutionError>;

/// Everything the input run read: the typed batches of each input stream by name, in the run's
/// spool or in memory, and the digest of the rows. The digest names the run's window: the same
/// origin increment gives the same digest.
///
/// `idle` holds one empty batch, typed with the origin schema, for each input stream whose origin view
/// exists and has no new row in this run. The stage registers them beside `inputs` so that SQL naming
/// such a stream plans, and reads nothing from it. A run with no row in `inputs` runs no SQL.
pub struct Captured {
    pub inputs: BTreeMap<String, Spooled>,
    pub idle: BTreeMap<String, RecordBatch>,
    pub window: String,
}

/// What the sink does at the end of the input run, with the run's lease supervision.
pub type Finisher = Box<dyn FnOnce(Captured, &mut dyn DeduplicationProgress) -> Result<()>>;

struct Stream {
    name: String,
    origin: Option<(Value, OutputIdentity, DestinationFormat)>,
    /// The columns a source of typed pages announced (a `files` source): the schema of its batches.
    typed: Option<SchemaRef>,
    batches: SpoolWriter,
    digest: Sha256,
}

/// Keeps every page of the input run and runs `finisher` when the run finishes.
pub struct CaptureSink {
    streams: BTreeMap<usize, Stream>,
    /// The block whose pointers a refusal of the sink names.
    block: Block,
    memory_limit: u64,
    held_bytes: u64,
    /// The run's spool, when its pages go to files and not to memory.
    spool: Option<Arc<SpoolSession>>,
    /// Why the sink stopped the run, when the memory budget did.
    #[cfg_attr(not(test), allow(dead_code))]
    refusal: Option<Diagnostic>,
    finisher: Finisher,
}

impl CaptureSink {
    /// `names` maps each selected stream's index to its name, the relation its SQL reads.
    /// `memory_limit` caps the bytes of Arrow arrays the sink holds in memory. `block` is the block
    /// the run is for: a refusal points at it.
    pub fn new(
        block: Block,
        names: BTreeMap<usize, String>,
        memory_limit: u64,
        finisher: Finisher,
    ) -> Self {
        let streams = names
            .into_iter()
            .map(|(index, name)| {
                (
                    index,
                    Stream {
                        name,
                        origin: None,
                        typed: None,
                        batches: SpoolWriter::held(),
                        digest: Sha256::new(),
                    },
                )
            })
            .collect();
        Self {
            streams,
            block,
            memory_limit,
            held_bytes: 0,
            spool: None,
            refusal: None,
            finisher,
        }
    }

    /// Keeps the pages in files of `session` instead of in memory. The memory budget then bounds
    /// nothing here: the spool's own byte limit does.
    pub fn spooling(mut self, session: Arc<SpoolSession>) -> Self {
        for stream in self.streams.values_mut() {
            stream.batches = SpoolWriter::spooling(&session);
        }
        self.spool = Some(session);
        self
    }

    /// The refusal that stopped the run, when the memory budget did.
    #[cfg(test)]
    pub fn refusal(&self) -> Option<&Diagnostic> {
        self.refusal.as_ref()
    }

    /// Keeps one page's batch, or refuses it when the batches held in memory would pass the memory
    /// budget, or the spool files their byte limit: the refusal is printed with its registered
    /// code, the limit and the value, and kept.
    pub fn hold(&mut self, stream_index: usize, batch: RecordBatch) -> Result<()> {
        let held = self
            .held_bytes
            .saturating_add(batch.get_array_memory_size() as u64);
        let stream = self
            .streams
            .get_mut(&stream_index)
            .ok_or(ExecutionError::Configuration)?;
        if self.spool.is_some() {
            return match stream.batches.push(&batch) {
                Ok(()) => Ok(()),
                Err(SpoolError::CapExceeded { bytes, max_bytes }) => {
                    let refusal = diagnostic(
                        "RNL-TRANSFORM-LIMIT-EXCEEDED",
                        self.block.stream_path(&stream.name),
                        "The origin rows the run spools to local files for the transform passed the spool byte limit, so the run stopped before any output committed.",
                    );
                    eprintln!(
                        "transform: {} at {}: {} ({bytes} bytes spooled, limit {max_bytes})",
                        refusal.code, refusal.path, refusal.message
                    );
                    self.refusal = Some(refusal);
                    note_failure(STAGE_COMPONENT, INPUT_BUFFER, &ExecutionError::Budget);
                    Err(ExecutionError::Budget)
                }
                Err(error) => {
                    eprintln!("transform: input rows of {}: {error}", stream.name);
                    note_failure(STAGE_COMPONENT, INPUT_BUFFER, &ExecutionError::Sink);
                    Err(ExecutionError::Sink)
                }
            };
        }
        if held > self.memory_limit {
            let refusal = diagnostic(
                "RNL-TRANSFORM-LIMIT-EXCEEDED",
                self.block.stream_path(&stream.name),
                "The origin rows the run buffers for the transform passed its memory budget, so the run stopped before any output committed.",
            );
            eprintln!(
                "transform: {} at {}: {} ({held} bytes held, budget {})",
                refusal.code, refusal.path, refusal.message, self.memory_limit
            );
            self.refusal = Some(refusal);
            note_failure(STAGE_COMPONENT, INPUT_BUFFER, &ExecutionError::Budget);
            return Err(ExecutionError::Budget);
        }
        self.held_bytes = held;
        stream.batches.push(&batch).map_err(|error| {
            eprintln!("transform: input rows of {}: {error}", stream.name);
            note_failure(STAGE_COMPONENT, INPUT_ROWS, &ExecutionError::Sink);
            ExecutionError::Sink
        })
    }

    fn finish_with(self, progress: &mut dyn DeduplicationProgress) -> Result<()> {
        let mut inputs = BTreeMap::new();
        let mut idle = BTreeMap::new();
        let mut window = Sha256::new();
        // Streams in name order, so the digest does not depend on their index order.
        let mut streams: Vec<Stream> = self.streams.into_values().collect();
        streams.sort_by(|a, b| a.name.cmp(&b.name));
        for stream in streams {
            window.update(stream.name.as_bytes());
            window.update([0]);
            window.update(stream.digest.finalize());
            let name = stream.name.clone();
            let spooled = if stream.batches.rows() == 0 {
                None
            } else {
                stream.batches.finish().map_err(|error| {
                    eprintln!("transform: input rows of {name}: {error}");
                    note_failure(STAGE_COMPONENT, INPUT_BUFFER, &ExecutionError::Sink);
                    ExecutionError::Sink
                })?
            };
            if let Some(spooled) = spooled {
                inputs.insert(stream.name, spooled);
            } else if let Some(schema) = stream.typed {
                idle.insert(stream.name, RecordBatch::new_empty(schema));
            } else if let Some((schema, identity, format)) = &stream.origin {
                let batch = empty_batch(schema, identity, *format).inspect_err(|error| {
                    eprintln!(
                        "transform: the origin schema of {} does not give an empty relation: {error:?}",
                        stream.name
                    );
                    note_failure(STAGE_COMPONENT, INPUT_ROWS, error);
                })?;
                idle.insert(stream.name, batch);
            }
        }
        let captured = Captured {
            inputs,
            idle,
            window: hex::encode(window.finalize()),
        };
        (self.finisher)(captured, progress)
    }
}

impl RecordSink for CaptureSink {
    fn reserves_record_metadata(&self) -> bool {
        false
    }

    fn origin_schema(
        &mut self,
        stream_index: usize,
        schema: &Value,
        identity: &OutputIdentity,
        format: DestinationFormat,
    ) {
        if let Some(stream) = self.streams.get_mut(&stream_index) {
            stream.origin = Some((schema.clone(), identity.clone(), format));
        }
    }

    fn wants_idle_origin_schema(&self) -> bool {
        true
    }

    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<()> {
        let stream = self
            .streams
            .get_mut(&stream_index)
            .ok_or(ExecutionError::Configuration)?;
        for record in records {
            let bytes = serde_json::to_vec(record).map_err(|_| ExecutionError::Sink)?;
            stream.digest.update(&bytes);
            stream.digest.update(b"\n");
        }
        let (schema, identity, format) = stream
            .origin
            .as_ref()
            .ok_or(ExecutionError::Configuration)?;
        let batch = rows_to_batch(schema, identity, *format, records).inspect_err(|error| {
            eprintln!(
                "transform: input rows of {} do not fit the origin schema: {error:?}",
                stream.name
            );
            note_failure(STAGE_COMPONENT, INPUT_ROWS, error);
        })?;
        match batch {
            Some(batch) => self.hold(stream_index, batch),
            None => Ok(()),
        }
    }

    /// An Arrow batch a `files` source decoded. Its rows enter the window digest as JSON lines, in
    /// the order the source read them, and the batch is held as it is: no `_runnel_*` column is needed
    /// or added. A batch with no row only announces the stream's columns.
    fn typed_page(&mut self, stream_index: usize, page: &dyn std::any::Any) -> Result<bool> {
        let Some(batch) = page.downcast_ref::<RecordBatch>() else {
            return Ok(false);
        };
        let stream = self
            .streams
            .get_mut(&stream_index)
            .ok_or(ExecutionError::Configuration)?;
        stream.typed.get_or_insert_with(|| batch.schema());
        if batch.num_rows() == 0 {
            return Ok(true);
        }
        // The lines go to the digest as they are written, so no buffer holds the batch as JSON.
        let mut lines = arrow::json::LineDelimitedWriter::new(DigestLines(&mut stream.digest));
        lines
            .write(batch)
            .and_then(|()| lines.finish())
            .map_err(|_| {
                note_failure(STAGE_COMPONENT, INPUT_ROWS, &ExecutionError::Sink);
                ExecutionError::Sink
            })?;
        self.hold(stream_index, batch.clone())?;
        Ok(true)
    }
}

/// Feeds what is written to a digest.
struct DigestLines<'a>(&'a mut Sha256);

impl std::io::Write for DigestLines<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The non-deduplicating finish has no lease to supervise.
struct Unsupervised;

impl DeduplicationProgress for Unsupervised {
    fn checkpoint(&mut self) -> Result<()> {
        Ok(())
    }

    fn bound_write_timeout(&mut self, requested: Duration) -> Result<Duration> {
        Ok(requested)
    }
}

impl CompletingRecordSink for CaptureSink {
    fn finish(self) -> Result<Vec<ObjectRef>> {
        self.finish_with(&mut Unsupervised).map(|()| Vec::new())
    }

    fn finish_deduplicated(self, _input: DeduplicationInput) -> Result<Vec<ObjectRef>> {
        self.finish_with(&mut Unsupervised).map(|()| Vec::new())
    }

    /// The stage runs here, with the input run's lease, whatever the input stream's write mode is:
    /// each output's publication is bounded by the window this lease leaves.
    fn finish_supervised_with_metrics(
        self,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<SinkCompletion> {
        progress.checkpoint()?;
        let buffer_metrics = self.destination_buffer_metrics();
        self.finish_with(progress).map(|()| SinkCompletion {
            objects: Vec::new(),
            buffer_metrics,
            incremental: BTreeMap::new(),
        })
    }

    /// The input stream writes a deduplicating mode, because the origin view can repeat rows. This
    /// sink writes none of them, so the committed view it is handed is empty and ignored. The lease
    /// supervision is the stage's: it renews the input run's lease between output runs.
    fn finish_deduplicated_supervised(
        self,
        _input: DeduplicationInput,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<Vec<ObjectRef>> {
        progress.checkpoint()?;
        self.finish_with(progress).map(|()| Vec::new())
    }
}

#[cfg(test)]
#[path = "../../tests/unit/derived/sink/tests.rs"]
mod tests;
