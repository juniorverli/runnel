//! Admission and physical-row rewriting for committed object maintenance.
//!
//! The caller must independently prove the selected stream's producer provenance. A schema
//! document describes output mapping, but does not prove that source transformations were absent.
use crate::decode::decode_committed_object;
use crate::parts::PartSink;
use crate::{BatchLimits, CompleteOutput, ConfiguredRecordSink};
use runnel_core::commit::WriteMode;
use runnel_core::date_partitioning::{DateFieldKind, DatePartitionPolicy, PARTITION_COLUMN};
use runnel_core::execution::{
    DeduplicationProgress, DestinationConfig, DestinationFormat, ExecutionError, ObjectPort,
    RecordSink,
};
use runnel_core::mapping::{
    Mapper, OutputIdentity, RUNNEL_EXTRACTED_AT_COLUMN, schema_document_identity,
};
use serde_json::{Value, json};

/// A verified pair of mapper schemas. Producer provenance must be established separately.
pub struct RepartitionMapping {
    source_schema: Value,
    target_schema: Value,
    source_partitioned: bool,
    extracted_column: &'static str,
    target_policy: DatePartitionPolicy,
    format: DestinationFormat,
}

fn policy_from_document(document: &Value) -> Result<DatePartitionPolicy, ExecutionError> {
    let path = document["source_path"]
        .as_array()
        .ok_or(ExecutionError::Unsupported)?
        .iter()
        .map(|v| {
            v.as_str()
                .map(str::to_owned)
                .ok_or(ExecutionError::Unsupported)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let kind = match document["source_kind"].as_str() {
        Some("date") => DateFieldKind::Date,
        Some("date-time") => DateFieldKind::DateTime,
        _ => return Err(ExecutionError::Unsupported),
    };
    let fallback_invalid = match document["null_invalid"].as_str() {
        Some("reject") => false,
        Some("durable_record_context_extracted_at_utc_day") => true,
        _ => return Err(ExecutionError::Unsupported),
    };
    DatePartitionPolicy::from_configuration(&serde_json::json!({
        "source_path": path,
        "source_type": match kind { DateFieldKind::Date => "date", DateFieldKind::DateTime => "date-time" },
        "fallback_invalid": fallback_invalid
    })).map_err(|_| ExecutionError::Unsupported)
}

pub(crate) fn verified_mapper(
    document: &Value,
    identity: &OutputIdentity,
    format: DestinationFormat,
) -> Result<(Mapper, bool, &'static str), ExecutionError> {
    if schema_document_identity(document).as_deref() != Some(identity.schema.as_str()) {
        return Err(ExecutionError::Unsupported);
    }
    // A stream-specific write mode binds publication semantics to the exact
    // output identity, but does not change its physical columns. Verify the
    // complete wrapper before inspecting the existing date/mapper document.
    let document = if let Some(mode) = document.get("stream_write_mode") {
        let mode_name = mode
            .get("mode")
            .and_then(Value::as_str)
            .filter(|mode| WriteMode::parse(mode).is_some())
            .ok_or(ExecutionError::Unsupported)?;
        let inner = document
            .get("base_output")
            .filter(|inner| inner.is_object())
            .ok_or(ExecutionError::Unsupported)?;
        let expected = json!({
            "mapping_policy": inner["mapping_policy"],
            "base_output": inner,
            "stream_write_mode": {"policy":"runnel-stream-write-mode-v1", "mode":mode_name},
        });
        if *document != expected || inner.get("stream_write_mode").is_some() {
            return Err(ExecutionError::Unsupported);
        }
        inner
    } else {
        document
    };
    let (base, partitioned) = if document.get("date_partitioning").is_some() {
        (
            document
                .get("base_output")
                .ok_or(ExecutionError::Unsupported)?,
            true,
        )
    } else {
        (document, false)
    };
    let extracted_column = RUNNEL_EXTRACTED_AT_COLUMN;
    let name = match format {
        DestinationFormat::Avro => "avro",
        DestinationFormat::Parquet => "parquet",
        DestinationFormat::Csv => "csv",
        DestinationFormat::Orc => "orc",
        DestinationFormat::Jsonl => "jsonl",
    };
    let mapper = Mapper::compile_with_metadata(&base["schema"], name)
        .map_err(|_| ExecutionError::Unsupported)?;
    if mapper.identity_document() != base || mapper.identity().format != identity.format {
        return Err(ExecutionError::Unsupported);
    }
    if partitioned {
        let policy = policy_from_document(&document["date_partitioning"])?;
        if policy.identity_document(&mapper) != *document {
            return Err(ExecutionError::Unsupported);
        }
    } else if mapper.identity_document() != document {
        return Err(ExecutionError::Unsupported);
    }
    Ok((mapper, partitioned, extracted_column))
}

fn without_partition(schema: &Value, partitioned: bool) -> Result<Value, ExecutionError> {
    let mut schema = schema.clone();
    let properties = schema
        .get_mut("properties")
        .and_then(Value::as_object_mut)
        .ok_or(ExecutionError::Unsupported)?;
    let column = properties.remove(PARTITION_COLUMN);
    if partitioned {
        if column != Some(json!({"type":"string", "format":"date"})) {
            return Err(ExecutionError::Unsupported);
        }
        let required = schema
            .get_mut("required")
            .and_then(Value::as_array_mut)
            .ok_or(ExecutionError::Unsupported)?;
        let before = required.len();
        required.retain(|name| name != PARTITION_COLUMN);
        if required.len() + 1 != before {
            return Err(ExecutionError::Unsupported);
        }
        // output_schema creates an empty required list if none existed before.
        if required.is_empty() {
            schema.as_object_mut().unwrap().remove("required");
        }
    } else if column.is_some() {
        return Err(ExecutionError::Unsupported);
    }
    Ok(schema)
}

impl RepartitionMapping {
    pub fn new(
        source_document: &Value,
        source_identity: &OutputIdentity,
        target_document: &Value,
        target_identity: &OutputIdentity,
        format: DestinationFormat,
        target_policy: DatePartitionPolicy,
    ) -> Result<Self, ExecutionError> {
        // Repartition rewrites typed objects only, so the text formats and ORC are refused before any
        // document is verified.
        if matches!(
            format,
            DestinationFormat::Csv | DestinationFormat::Orc | DestinationFormat::Jsonl
        ) {
            return Err(ExecutionError::Unsupported);
        }
        let (source, source_partitioned, extracted_column) =
            verified_mapper(source_document, source_identity, format)?;
        let (target, target_partitioned, target_extracted) =
            verified_mapper(target_document, target_identity, format)?;
        if !target_partitioned
            || extracted_column != target_extracted
            || target_policy.identity_document(&target) != *target_document
        {
            return Err(ExecutionError::Unsupported);
        }
        let source_base = if source_partitioned {
            &source_document["base_output"]
        } else {
            source_document
        };
        let target_base = &target_document["base_output"];
        if source_partitioned {
            if source_base["schema"] != target_base["schema"] {
                return Err(ExecutionError::Unsupported);
            }
        } else {
            without_partition(&source_base["schema"], false)?;
            if target_policy
                .output_schema(&source_base["schema"])
                .map_err(|_| ExecutionError::Unsupported)?
                != target_base["schema"]
            {
                return Err(ExecutionError::Unsupported);
            }
        }
        Ok(Self {
            source_schema: source.format_schema().clone(),
            target_schema: target.format_schema().clone(),
            source_partitioned,
            extracted_column,
            target_policy,
            format,
        })
    }
}

/// Rewrites one committed object at a time; the caller supplies objects in visible order.
pub struct RepartitionWriter<O: ObjectPort> {
    mapping: RepartitionMapping,
    sink: ConfiguredRecordSink<O>,
    memory_limit: usize,
    stream_index: usize,
    max_output_objects: usize,
    max_boundary_objects: usize,
    drained_output_objects: usize,
    decoder_peak_bytes: usize,
}

impl<O: ObjectPort> RepartitionWriter<O> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        mapping: RepartitionMapping,
        store: O,
        destination: &DestinationConfig,
        pipeline_id: String,
        run_id: String,
        attempt_id: String,
        limits: BatchLimits,
        memory_limit: usize,
        stream_index: usize,
        max_output_objects: usize,
    ) -> Result<Self, ExecutionError> {
        let schema = destination
            .stream_schemas
            .get(&stream_index)
            .unwrap_or(&destination.schema);
        if !destination.stream_overrides.is_empty()
            || destination.format != mapping.format
            || destination.date_partitioning.as_ref() != Some(&mapping.target_policy)
            || schema != &mapping.target_schema
            || memory_limit < 4
            || max_output_objects == 0
        {
            return Err(ExecutionError::Configuration);
        }
        let sink = ConfiguredRecordSink::new_regular(
            store,
            destination,
            pipeline_id,
            run_id,
            attempt_id,
            limits,
        )?
        .with_buffer_limit(memory_limit / 2)?;
        Ok(Self {
            mapping,
            sink,
            memory_limit,
            stream_index,
            max_output_objects,
            max_boundary_objects: usize::MAX,
            drained_output_objects: 0,
            decoder_peak_bytes: 0,
        })
    }

    /// Include objects confirmed by earlier attempts in this operation's output limit.
    /// Call before writing or draining any object.
    pub fn with_confirmed_output_objects(mut self, count: u64) -> Result<Self, ExecutionError> {
        let count = usize::try_from(count).map_err(|_| ExecutionError::Budget)?;
        if count > self.max_output_objects {
            return Err(ExecutionError::Budget);
        }
        self.drained_output_objects = count;
        Ok(self)
    }

    /// Bound the references retained for one input boundary before it is confirmed.
    pub fn with_boundary_object_limit(mut self, count: usize) -> Result<Self, ExecutionError> {
        if count == 0 {
            return Err(ExecutionError::Configuration);
        }
        self.max_boundary_objects = count;
        Ok(self)
    }

    /// Largest per-object decoder and payload allowance charged so far. This is an
    /// estimate of retained allocations, not allocator heap or process RSS.
    pub fn decoder_peak_bytes(&self) -> usize {
        self.decoder_peak_bytes
    }

    pub fn rewrite_object(
        &mut self,
        bytes: &[u8],
        max_records: usize,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<usize, ExecutionError> {
        let (records, mut meter) = decode_committed_object(
            bytes,
            &self.mapping.source_schema,
            self.mapping.format,
            bytes.len(),
            max_records,
            self.memory_limit / 4,
            progress,
        )?;
        let count = records.len();
        for (index, mut row) in records.into_iter().enumerate() {
            if index % 256 == 0 {
                progress.checkpoint()?;
            }
            let payload = row
                .get(runnel_core::output_contract::PAYLOAD_COLUMN)
                .and_then(Value::as_str)
                .ok_or(ExecutionError::Response)?;
            // Charge a conservative allowance before parsing; the original string remains intact.
            // Reserve for JSON tree nodes and object-map overhead as well as string contents.
            let payload_charge = payload.len().saturating_mul(64);
            meter.charge(payload_charge)?;
            let mut original: Value =
                serde_json::from_str(payload).map_err(|_| ExecutionError::Response)?;
            let object = original.as_object_mut().ok_or(ExecutionError::Response)?;
            if self.mapping.source_partitioned {
                // An earlier maintenance preserves the original payload verbatim, so it
                // may not include the date that is now present in the physical row.
                object.remove(PARTITION_COLUMN);
            } else if object.contains_key(PARTITION_COLUMN) {
                return Err(ExecutionError::Response);
            }
            let extracted = row
                .get(self.mapping.extracted_column)
                .and_then(Value::as_str)
                .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                .ok_or(ExecutionError::Response)?
                .to_utc();
            let day = self
                .mapping
                .target_policy
                .partition_with_extracted_at(&original, extracted)
                .map_err(|_| ExecutionError::Response)?;
            row.as_object_mut()
                .ok_or(ExecutionError::Response)?
                .insert(PARTITION_COLUMN.into(), Value::String(day.column_value()));
            self.sink
                .page(self.stream_index, std::slice::from_ref(&row))?;
            self.check_staged()?;
            meter.release(payload_charge);
        }
        self.decoder_peak_bytes = self
            .decoder_peak_bytes
            .max(meter.metrics().peak_buffered_bytes);
        Ok(count)
    }

    fn check_staged(&self) -> Result<(), ExecutionError> {
        let staged = match &self.sink {
            ConfiguredRecordSink::Avro(sink) => &sink.staged,
            ConfiguredRecordSink::Parquet(sink) => &sink.staged,
            ConfiguredRecordSink::Deduplicating(_)
            | ConfiguredRecordSink::Mixed(_)
            | ConfiguredRecordSink::Csv(_)
            | ConfiguredRecordSink::Orc(_)
            | ConfiguredRecordSink::Jsonl(_) => {
                return Err(ExecutionError::Unsupported);
            }
        };
        let bytes = staged.iter().fold(
            staged
                .capacity()
                .saturating_mul(std::mem::size_of::<crate::StagedObject>()),
            |sum, object| {
                sum.saturating_add(object.path.capacity())
                    .saturating_add(object.sha256.capacity())
            },
        );
        if self.drained_output_objects.saturating_add(staged.len()) > self.max_output_objects
            || staged.len() > self.max_boundary_objects
            || bytes > self.memory_limit / 4
        {
            return Err(ExecutionError::Budget);
        }
        Ok(())
    }

    /// Flush the complete input object's output and hand its ordered exact references to the
    /// continuation protocol. Call only after the whole input object has been validated. If
    /// flushing or confirming fails, abandon this writer and retry from the last confirmed input.
    pub fn finish_input_object(
        &mut self,
    ) -> Result<Vec<runnel_core::commit::ObjectRef>, ExecutionError> {
        match &mut self.sink {
            ConfiguredRecordSink::Avro(sink) => {
                let keys = sink
                    .streams
                    .keys()
                    .copied()
                    .filter(|key| key.stream == self.stream_index)
                    .collect::<Vec<_>>();
                for key in keys {
                    sink.flush(key)?;
                }
            }
            ConfiguredRecordSink::Parquet(sink) => {
                let keys = sink
                    .streams
                    .keys()
                    .copied()
                    .filter(|key| key.stream == self.stream_index)
                    .collect::<Vec<_>>();
                for key in keys {
                    sink.flush(key)?;
                }
            }
            ConfiguredRecordSink::Deduplicating(_)
            | ConfiguredRecordSink::Mixed(_)
            | ConfiguredRecordSink::Csv(_)
            | ConfiguredRecordSink::Orc(_)
            | ConfiguredRecordSink::Jsonl(_) => {
                return Err(ExecutionError::Unsupported);
            }
        }
        self.check_staged()?;
        let staged = match &mut self.sink {
            ConfiguredRecordSink::Avro(sink) => {
                crate::take_staged(&mut sink.staged, self.stream_index)
            }
            ConfiguredRecordSink::Parquet(sink) => {
                crate::take_staged(&mut sink.staged, self.stream_index)
            }
            ConfiguredRecordSink::Deduplicating(_)
            | ConfiguredRecordSink::Mixed(_)
            | ConfiguredRecordSink::Csv(_)
            | ConfiguredRecordSink::Orc(_)
            | ConfiguredRecordSink::Jsonl(_) => {
                unreachable!()
            }
        };
        self.drained_output_objects = self
            .drained_output_objects
            .checked_add(staged.len())
            .ok_or(ExecutionError::Budget)?;
        Ok(staged
            .into_iter()
            .map(crate::StagedObject::object_ref)
            .collect())
    }

    pub fn finish(self) -> Result<CompleteOutput, ExecutionError> {
        self.check_staged()?;
        let output = self.sink.finish()?;
        let bytes = output.objects.iter().fold(
            output
                .objects
                .capacity()
                .saturating_mul(std::mem::size_of::<crate::StagedObject>()),
            |sum, object| {
                sum.saturating_add(object.path.capacity())
                    .saturating_add(object.sha256.capacity())
            },
        );
        if self
            .drained_output_objects
            .saturating_add(output.objects.len())
            > self.max_output_objects
            || bytes > self.memory_limit / 4
        {
            return Err(ExecutionError::Budget);
        }
        Ok(output)
    }
}
