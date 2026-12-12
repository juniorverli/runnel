//! The Parquet files one run stages before its publication, and the sink that writes them.
//! Staged objects are removed by the product's own collection of unreferenced staging files, so
//! this module deletes nothing.

use std::collections::BTreeMap;

use runnel_core::commit::{CursorCheckpoint, ObjectRef};
use runnel_core::execution::{
    DestinationBufferMetrics, DestinationRecordSink, ExecutionError, MemoryPermit, ObjectPort,
    RecordSink,
};
use runnel_core::mapping::RecordContext;
use runnel_core::output_contract::{Cell, ControlValues, PAYLOAD_COLUMN, RowInput, canonical_json};
use runnel_formats::{BatchLimits, CompleteOutput, ParquetRecordSink};
use serde_json::{Map, Value};

use crate::Config;
use crate::planner::{Column, ORDINAL, stage_schema, table_columns};

/// Writes each record as one row of text columns, with its stream ordinal, into Parquet files.
/// The common writer adds the `_runnel_data_json` column itself.
pub(crate) struct Sink<O: ObjectPort> {
    inner: ParquetRecordSink<O>,
    columns: Vec<Column>,
    primary_keys: BTreeMap<usize, Vec<String>>,
    /// The stream key of each stream index: the key of its durable context.
    stream_keys: BTreeMap<usize, String>,
    /// The durable context of each stream, by stream key: the source of the contract columns.
    contexts: BTreeMap<String, RecordContext>,
    ordinals: BTreeMap<usize, u64>,
}

/// The text a staged Parquet cell holds for a control value: the warehouse casts it back on
/// publication, as it does for every staged column.
fn cell_text(cell: &Cell) -> Option<String> {
    match cell {
        Cell::Text(text) | Cell::Json(text) => Some(text.clone()),
        Cell::Timestamp(at) => Some(at.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)),
        Cell::Integer(number) => number.map(|number| number.to_string()),
    }
}

/// One record as the row the staged files hold: its declared columns as text, the payload and the
/// control columns of the output contract from the one derivation, and the stream ordinal.
/// `position` is the record's place in the stream's run, counting rows an earlier attempt of the
/// run published.
pub(crate) fn staged_row(
    columns: &[Column],
    keys: Option<&Vec<String>>,
    record: &Value,
    stream_index: usize,
    position: usize,
    ordinal: u64,
    context: &RecordContext,
) -> Result<Map<String, Value>, ExecutionError> {
    let raw = record.as_object().ok_or(ExecutionError::Sink)?;
    let mut mapped = Map::new();
    for column in columns {
        let key = keys.is_some_and(|keys| keys.contains(&column.name));
        let value = match raw.get(&column.name) {
            None | Some(Value::Null) if key || column.required => {
                return Err(ExecutionError::Sink);
            }
            None | Some(Value::Null) => Value::Null,
            Some(value) => Value::String(column.kind.stage(value).ok_or(ExecutionError::Sink)?),
        };
        mapped.insert(column.name.clone(), value);
    }
    let canonical = canonical_json(record).map_err(|_| ExecutionError::Sink)?;
    let control = ControlValues::derive(&RowInput {
        context: Some(context),
        stream_index,
        record_index: position,
        canonical: &canonical,
        content_identity: false,
        extracted_at: context.extracted_at,
        changes: &[],
    })
    .map_err(|_| ExecutionError::Sink)?;
    mapped.insert(
        PAYLOAD_COLUMN.into(),
        Value::String(control.payload.clone()),
    );
    for (column, cell) in control.cells() {
        mapped.insert(
            column.name.into(),
            cell_text(&cell).map_or(Value::Null, Value::String),
        );
    }
    mapped.insert(ORDINAL.into(), Value::from(ordinal));
    Ok(mapped)
}

impl<O: ObjectPort> Sink<O> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        store: O,
        config: &Config,
        connection: &str,
        run: &str,
        attempt: &str,
        primary_keys: BTreeMap<usize, Vec<String>>,
        stream_keys: BTreeMap<usize, String>,
        buffer: usize,
    ) -> Result<Self, ExecutionError> {
        let inner = ParquetRecordSink::new(
            store,
            config.prefix.clone(),
            connection.into(),
            run.into(),
            attempt.into(),
            &stage_schema(&table_columns(&config.columns)),
            BatchLimits::run_default(),
        )?
        .with_buffer_limit(buffer)?;
        Ok(Self {
            inner,
            columns: config.columns.clone(),
            primary_keys,
            stream_keys,
            contexts: BTreeMap::new(),
            ordinals: BTreeMap::new(),
        })
    }
}

impl<O: ObjectPort> RecordSink for Sink<O> {
    fn retain_destination_reservation(&mut self, permit: MemoryPermit) -> Option<MemoryPermit> {
        self.inner.retain_destination_reservation(permit)
    }

    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        self.inner.destination_buffer_metrics()
    }

    /// The contract columns come from the run's durable context, which the core reserves on the
    /// commit pointer before the source is read.
    fn wants_record_contexts(&self) -> bool {
        true
    }

    fn set_record_contexts(&mut self, contexts: BTreeMap<String, RecordContext>) {
        self.contexts = contexts;
    }

    fn page(&mut self, index: usize, records: &[Value]) -> Result<(), ExecutionError> {
        let context = self
            .stream_keys
            .get(&index)
            .and_then(|key| self.contexts.get(key))
            .ok_or(ExecutionError::Sink)?;
        let offset = usize::try_from(context.record_offset).map_err(|_| ExecutionError::Sink)?;
        for record in records {
            let ordinal = self.ordinals.entry(index).or_default();
            let position = usize::try_from(*ordinal)
                .ok()
                .and_then(|position| position.checked_add(offset))
                .ok_or(ExecutionError::Sink)?;
            *ordinal = ordinal.checked_add(1).ok_or(ExecutionError::Sink)?;
            let mapped = staged_row(
                &self.columns,
                self.primary_keys.get(&index),
                record,
                index,
                position,
                *ordinal,
                context,
            )?;
            self.inner.page(index, &[Value::Object(mapped)])?;
        }
        Ok(())
    }
}

impl<O: ObjectPort> DestinationRecordSink for Sink<O> {
    type Input = CompleteOutput;

    fn finish_selected(
        self,
        _: &BTreeMap<usize, CursorCheckpoint>,
    ) -> Result<Self::Input, ExecutionError> {
        self.inner.finish()
    }
}

/// The folder and file names of the staged objects, grouped by the folder a `COPY INTO` reads.
/// With a volume the folder is its path under the volume; without one it is the `gs://` folder.
pub(crate) fn file_groups<'a>(
    config: &Config,
    files: &'a [ObjectRef],
) -> Result<BTreeMap<String, Vec<&'a str>>, &'static str> {
    let mut groups: BTreeMap<String, Vec<&'a str>> = BTreeMap::new();
    for file in files {
        let (parent, name) = file
            .path
            .rsplit_once('/')
            .ok_or("RNL-DATABRICKS-STAGING-PATH")?;
        let folder = match &config.volume {
            Some(volume) => {
                let relative = parent
                    .strip_prefix(config.prefix.as_str())
                    .and_then(|path| path.strip_prefix('/'))
                    .ok_or("RNL-DATABRICKS-STAGING-PATH")?;
                format!("{volume}/{relative}")
            }
            None => format!("gs://{}/{parent}", config.bucket),
        };
        groups.entry(folder).or_default().push(name);
    }
    Ok(groups)
}
