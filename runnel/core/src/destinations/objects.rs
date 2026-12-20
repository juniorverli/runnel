//! Reusable configuration and planning for destinations publishing immutable objects.
use super::{
    ControlStorage, DataStorage, DestinationContract, DestinationOperation, LoadedDestination,
    OperationCapabilities, StorageRequirements, StreamSelection,
};
use crate::diagnostics::diagnostic;
use crate::{Diagnostic, execution, mapping};
use serde_json::Value;
use std::any::Any;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

pub const OBJECT_DESTINATION_FIELDS: &[&str] = &[
    "type",
    "bucket",
    "prefix",
    "schema",
    "stream_schemas",
    "stream_overrides",
    "compact_every_runs",
    "incremental_merge",
    "reject_empty_overwrite",
    "compression",
    "compression_level",
    "resume_full_refresh",
    "resume_max_age_seconds",
    "format",
    "write_mode",
    "date_partitioning",
    "decimal",
    "table",
    "iceberg",
    crate::raw_names::RAW_PATH_FIELD,
];

/// Neutral object configuration. The `bucket` field is an opaque data
/// namespace here; its provider adapter validates it before effects and when reading state.
#[derive(Clone)]
pub struct ObjectDestinationPlan {
    pub mapper: mapping::Mapper,
    pub config: execution::DestinationConfig,
}

/// Resolve the named stream's object settings without changing the document.
pub(crate) fn effective_destination(destination: &Value, name: Option<&str>) -> Value {
    let mut result = destination.clone();
    if let Some(settings) = name
        .and_then(|name| destination.get("stream_overrides")?.get(name))
        .and_then(Value::as_object)
    {
        if let Some(mode) = settings.get("write_mode") {
            result["write_mode"] = mode.clone();
        }
        if let Some(policy) = settings.get("date_partitioning") {
            if policy.is_null() {
                if let Some(object) = result.as_object_mut() {
                    object.remove("date_partitioning");
                }
            } else {
                result["date_partitioning"] = policy.clone();
            }
        }
    }
    if let Some(object) = result.as_object_mut() {
        object.remove("stream_overrides");
    }
    result
}

pub(crate) fn parse_stream_override(value: &Value) -> Option<execution::StreamDestinationOverride> {
    let object = value.as_object()?;
    if object.is_empty()
        || object
            .keys()
            .any(|key| !["write_mode", "date_partitioning"].contains(&key.as_str()))
    {
        return None;
    }
    let write_mode = match object.get("write_mode") {
        None => None,
        Some(value) => Some(execution::WriteMode::parse(value.as_str()?)?),
    };
    let date_partitioning = match object.get("date_partitioning") {
        None => None,
        Some(Value::Null) => Some(None),
        Some(value) => Some(Some(
            crate::date_partitioning::DatePartitionPolicy::from_configuration(value).ok()?,
        )),
    };
    Some(execution::StreamDestinationOverride {
        write_mode,
        date_partitioning,
    })
}

/// Common object rules. Adapters delegate to this contract and add only their
/// namespace validation and transport. It deliberately claims no provider identity.
pub struct ObjectDestinationContract {
    destination_type: &'static str,
    uri_prefix: &'static str,
    /// The destination field that holds the data storage namespace: `bucket` unless the adapter
    /// names its namespace otherwise.
    namespace_field: &'static str,
}
impl ObjectDestinationContract {
    pub const fn new(destination_type: &'static str) -> Self {
        Self {
            destination_type,
            uri_prefix: "",
            namespace_field: "bucket",
        }
    }
    /// Name the destination field that holds the data storage namespace. The field's value is
    /// validated by the adapter's `valid_data_storage` and read into `DestinationConfig::bucket`.
    pub const fn with_namespace_field(mut self, field: &'static str) -> Self {
        self.namespace_field = field;
        self
    }
    pub const fn with_uri_prefix(mut self, prefix: &'static str) -> Self {
        self.uri_prefix = prefix;
        self
    }
}

impl DestinationContract for ObjectDestinationContract {
    fn specification(&self) -> Option<Value> {
        let mut spec = object_specification(self.destination_type);
        if self.namespace_field != "bucket" {
            let schema = &mut spec["connection_specification"];
            if let Some(namespace) = schema["properties"]
                .as_object_mut()
                .and_then(|properties| properties.remove("bucket"))
            {
                schema["properties"][self.namespace_field] = namespace;
            }
            if let Some(required) = schema["required"].as_array_mut() {
                for field in required {
                    if field == "bucket" {
                        *field = self.namespace_field.into();
                    }
                }
            }
        }
        Some(spec)
    }
    fn object_uri(&self, namespace: &str, path: &str) -> Option<String> {
        Some(format!(
            "{}{}/{path}",
            self.uri_prefix,
            namespace.trim_end_matches('/')
        ))
    }
    fn storage_requirements(&self) -> StorageRequirements {
        StorageRequirements {
            data: DataStorage::Objects,
            control: ControlStorage::ObjectStore,
        }
    }
    fn valid_data_storage(&self, namespace: &str) -> bool {
        !namespace.trim().is_empty()
            && namespace.len() <= 2048
            && !namespace.chars().any(char::is_control)
    }
    fn capabilities(&self, operation: DestinationOperation) -> Option<OperationCapabilities> {
        Some(super::object_capabilities(operation))
    }
    fn allowed_fields(&self) -> &'static [&'static str] {
        OBJECT_DESTINATION_FIELDS
    }
    fn validate(&self, destination: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic> {
        let mut errors = Vec::new();
        if destination
            .get("stream_overrides")
            .is_some_and(|overrides| {
                overrides.as_object().is_none_or(|entries| {
                    entries.iter().any(|(name, value)| {
                        name.is_empty() || parse_stream_override(value).is_none()
                    })
                })
            })
        {
            errors.push(diagnostic(
                "RNL-PIPELINE-STREAM-POLICY-INVALID",
                "destination",
                "/stream_overrides",
                "A stream's own write_mode and date_partitioning must be valid settings.",
            ));
        }
        if let Some(value) = destination.get(crate::raw_names::RAW_PATH_FIELD)
            && !value
                .as_str()
                .is_some_and(crate::raw_names::valid_raw_segment)
        {
            errors.push(diagnostic(
                "RNL-DESTINATION-RAW-PATH-INVALID",
                "destination",
                format!("/{}", crate::raw_names::RAW_PATH_FIELD),
                "raw_path must be 1 to 128 letters, digits, dots, underscores or hyphens, starting with a letter or a digit.",
            ));
        }
        if let Some(value) = destination.get("date_partitioning")
            && crate::date_partitioning::DatePartitionPolicy::from_configuration(value).is_err()
        {
            errors.push(diagnostic("RNL-DESTINATION-DATE-PARTITIONING-INVALID", "destination",
                    "/date_partitioning", "Date partitioning requires a nonempty source_path and explicit date/date-time source_type, direct layout, run-level publication, and immediate compaction without full-refresh continuation."));
        }
        if let Some(value) = destination.get("decimal") {
            // Per-stream schemas and overrides compile their own mappers from the raw schema,
            // which the decimal rewrite does not reach yet; the combination is refused.
            let combined = destination.get("stream_schemas").is_some()
                || destination.get("stream_overrides").is_some();
            if decimal_setting(value).is_none() || combined {
                errors.push(diagnostic(
                    "RNL-DESTINATION-DECIMAL-INVALID",
                    "destination",
                    "/decimal",
                    "decimal needs precision from 1 to 38 and scale from 0 to precision, no other keys, and no stream with a schema, write_mode or date_partitioning of its own.",
                ));
            }
        }
        let namespace_path = format!("/{}", self.namespace_field);
        match destination
            .get(self.namespace_field)
            .and_then(Value::as_str)
        {
            None => errors.push(diagnostic(
                "RNL-DESTINATION-BUCKET-REQUIRED",
                "destination",
                namespace_path,
                "Object destination requires a data storage namespace.",
            )),
            Some(namespace) if namespace.trim().is_empty() => errors.push(diagnostic(
                "RNL-DESTINATION-BUCKET-REQUIRED",
                "destination",
                namespace_path,
                "Object destination requires a data storage namespace.",
            )),
            Some(namespace) if !self.valid_data_storage(namespace) => errors.push(diagnostic(
                "RNL-DESTINATION-BUCKET-INVALID",
                "destination",
                namespace_path,
                "Object destination data storage namespace is invalid.",
            )),
            Some(_) => {}
        }
        let invalid_prefix = destination.get("prefix").is_some_and(|value| {
            value.as_str().is_none_or(|prefix| {
                prefix.starts_with('/')
                    || prefix.split('/').any(|part| matches!(part, "." | ".."))
                    || prefix.contains('\\')
            })
        });
        if invalid_prefix {
            errors.push(diagnostic(
                "RNL-DESTINATION-PREFIX-INVALID",
                "destination",
                "/prefix",
                "Object prefix must be relative and cannot contain dot-segments or backslashes.",
            ));
        }
        if destination
            .get("format")
            .and_then(Value::as_str)
            .is_none_or(|format| !matches!(format, "avro" | "parquet" | "csv" | "orc" | "jsonl"))
        {
            errors.push(diagnostic(
                "RNL-DESTINATION-FORMAT-INVALID",
                "destination",
                "/format",
                "Destination format must be avro, parquet, csv, orc, or jsonl.",
            ));
        }
        validate_table(destination, streams.len(), &mut errors);
        match destination.get("schema") {
        Some(schema) if jsonschema::validator_for(schema).is_ok() => {}
        Some(_) => errors.push(diagnostic(
            "RNL-DESTINATION-SCHEMA-INVALID",
            "destination",
            "/schema",
            "Destination schema must be a valid self-contained JSON Schema; remote references are not loaded.",
        )),
        None => errors.push(diagnostic(
            "RNL-DESTINATION-SCHEMA-REQUIRED",
            "destination",
            "/schema",
            "A selected stream has no schema: neither the source nor the pipeline declares one.",
        )),
    }
        if destination
            .get("reject_empty_overwrite")
            .is_some_and(|value| !value.is_boolean())
        {
            errors.push(diagnostic(
                "RNL-DESTINATION-EMPTY-OVERWRITE-POLICY-INVALID",
                "destination",
                "/reject_empty_overwrite",
                "reject_empty_overwrite must be a boolean.",
            ));
        }
        if let Err(refusal) = object_compression(destination) {
            errors.push(refusal);
        }
        // Only an incremental stream appends between merges: with none, the field does nothing.
        let incremental_selected = streams
            .iter()
            .any(|stream| stream.sync_mode.as_deref() == Some("incremental"));
        let resume_destination = if streams.len() == 1 {
            effective_destination(destination, streams[0].name.as_deref())
        } else {
            destination.clone()
        };
        if let Some((path, message)) =
            execution::resume_violation(&resume_destination, incremental_selected)
        {
            errors.push(diagnostic(
                "RNL-DESTINATION-RESUME-INVALID",
                "destination",
                path,
                message,
            ));
        }
        if destination.get("compact_every_runs").is_some_and(|runs| {
            runs.as_u64().is_none_or(|runs| !(1..=1000).contains(&runs))
                || (!streams.iter().any(|stream| {
                    effective_destination(destination, stream.name.as_deref())["write_mode"]
                        .as_str()
                        .and_then(execution::WriteMode::parse)
                        == Some(execution::WriteMode::AppendDeduped)
                }) && destination
                    .get("write_mode")
                    .and_then(Value::as_str)
                    .and_then(execution::WriteMode::parse)
                    != Some(execution::WriteMode::AppendDeduped))
                || runs.as_u64() != Some(1) && !incremental_selected
        }) {
            errors.push(diagnostic(
            "RNL-DESTINATION-COMPACTION-INVALID",
            "destination",
            "/compact_every_runs",
            "compact_every_runs must be a whole number from 1 to 1000, with write_mode append_deduped and an incremental stream selected.",
        ));
        }
        if let Some(value) = destination.get("incremental_merge") {
            let valid = value.as_bool().is_some_and(|enabled| {
                !enabled
                    || (destination
                        .get("compact_every_runs")
                        .and_then(Value::as_u64)
                        .unwrap_or(1)
                        == 1
                        && streams.iter().any(|stream| {
                            let effective =
                                effective_destination(destination, stream.name.as_deref());
                            stream.sync_mode.as_deref() == Some("incremental")
                                && effective
                                    .get("write_mode")
                                    .and_then(Value::as_str)
                                    .and_then(execution::WriteMode::parse)
                                    == Some(execution::WriteMode::AppendDeduped)
                                && effective.get("date_partitioning").is_none()
                        }))
            });
            if !valid {
                errors.push(diagnostic(
                    "RNL-DESTINATION-INCREMENTAL-MERGE-INVALID",
                    "destination",
                    "/incremental_merge",
                    "incremental_merge must be a boolean and requires an unpartitioned incremental stream with write_mode append_deduped and compact_every_runs 1.",
                ));
            }
        }
        if destination.get("stream_schemas").is_some_and(|schemas| {
            schemas.as_object().is_none_or(|schemas| {
                schemas.iter().any(|(name, schema)| {
                    name.is_empty()
                        || !schema.is_object()
                        || jsonschema::validator_for(schema).is_err()
                })
            })
        }) {
            errors.push(diagnostic(
                "RNL-PIPELINE-STREAM-SCHEMA-INVALID",
                "destination",
                "/stream_schemas",
                "A stream's schema must be a valid self-contained JSON Schema object.",
            ));
        }
        if destination
            .get("write_mode")
            .and_then(Value::as_str)
            .and_then(super::parse_write_mode)
            .is_none()
        {
            errors.push(diagnostic(
            "RNL-DESTINATION-WRITE-MODE-INVALID",
            "destination",
            "/write_mode",
            "Destination write_mode must be append, overwrite, append_deduped, or overwrite_deduped.",
        ));
        }
        let declared = super::object_capabilities(DestinationOperation::NativeRun);
        for stream in streams {
            let effective = effective_destination(destination, stream.name.as_deref());
            let mode = effective
                .get("write_mode")
                .and_then(Value::as_str)
                .and_then(super::parse_write_mode);
            if let Some(mode) = mode
                && stream
                    .sync_mode
                    .as_deref()
                    .and_then(super::parse_source_mode)
                    .is_some_and(|source| !declared.supports_pair(source, mode))
            {
                errors.push(diagnostic("RNL-SYNC-DESTINATION-INCOMPATIBLE", "destination",
                    format!("/write_mode (pipeline /streams/{})", stream.index),
                    "The selected source sync mode is incompatible with this object destination operation."));
            }
            if effective.get("date_partitioning").is_some()
                && (effective.get("resume_full_refresh") == Some(&Value::Bool(true))
                    || effective
                        .get("compact_every_runs")
                        .is_some_and(|runs| runs.as_u64() != Some(1)))
            {
                errors.push(diagnostic("RNL-DESTINATION-DATE-PARTITIONING-INVALID", "destination", "/stream_overrides",
                    "A stream date partition requires run-level publication and immediate compaction without continuation."));
            }
        }
        errors
    }
    fn load(&self, destination: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        let schema = destination
            .get("schema")
            .ok_or_else(invalid_configuration)?;
        let decimal = decimal_schema(schema, destination);
        let schema = decimal.as_ref().unwrap_or(schema);
        let mapper = crate::load::object_destination::mapper(destination, schema, "/schema")
            .map_err(|failure| {
                failure
                    .0
                    .into_iter()
                    .next()
                    .unwrap_or_else(invalid_configuration)
            })?;
        let config = execution::DestinationConfig {
            date_partitioning: destination
                .get("date_partitioning")
                .map(crate::date_partitioning::DatePartitionPolicy::from_configuration)
                .transpose()
                .map_err(|_| invalid_configuration())?,
            bucket: destination
                .get(self.namespace_field)
                .and_then(Value::as_str)
                .ok_or_else(invalid_configuration)?
                .into(),
            prefix: destination
                .get("prefix")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .into(),
            format: match destination.get("format").and_then(Value::as_str) {
                Some("avro") => execution::DestinationFormat::Avro,
                Some("parquet") => execution::DestinationFormat::Parquet,
                Some("csv") => execution::DestinationFormat::Csv,
                Some("orc") => execution::DestinationFormat::Orc,
                Some("jsonl") => execution::DestinationFormat::Jsonl,
                _ => return Err(invalid_configuration()),
            },
            write_mode: destination
                .get("write_mode")
                .and_then(Value::as_str)
                .and_then(execution::WriteMode::parse)
                .ok_or_else(invalid_configuration)?,
            schema: mapper.format_schema().clone(),
            stream_schemas: BTreeMap::new(),
            stream_overrides: Default::default(),
            stream_dirs: BTreeMap::new(),
            compact_every_runs: destination
                .get("compact_every_runs")
                .and_then(Value::as_u64)
                .unwrap_or(1) as u32,
            incremental_merge: destination
                .get("incremental_merge")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            reject_empty_overwrite: destination
                .get("reject_empty_overwrite")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            compression: object_compression(destination)?,
        };
        Ok(Arc::new(ObjectDestinationPlan { mapper, config }))
    }
}

/// The precision and scale of a valid `decimal` setting: an object with exactly those two keys, a
/// precision from 1 to 38 and a scale from 0 to the precision.
fn decimal_setting(value: &Value) -> Option<(u8, u8)> {
    let object = value.as_object()?;
    if object.len() != 2 {
        return None;
    }
    let precision = object
        .get("precision")?
        .as_u64()
        .filter(|precision| (1..=38).contains(precision))?;
    let scale = object
        .get("scale")?
        .as_u64()
        .filter(|scale| *scale <= precision)?;
    Some((u8::try_from(precision).ok()?, u8::try_from(scale).ok()?))
}

/// The schema with each `number` property rewritten to the exact `decimal` format, when the
/// destination sets `decimal`. A nullable union keeps its `null`; `integer` is not touched.
pub(crate) fn decimal_schema(schema: &Value, destination: &Value) -> Option<Value> {
    let (precision, scale) = decimal_setting(destination.get("decimal")?)?;
    let mut rewritten = schema.clone();
    let properties = rewritten.get_mut("properties")?.as_object_mut()?;
    for property in properties.values_mut() {
        let Some(object) = property.as_object_mut() else {
            continue;
        };
        let number = match object.get("type") {
            Some(Value::String(kind)) => kind == "number",
            Some(Value::Array(types)) => {
                let mut non_null = mapping::non_null_types(types);
                non_null.next() == Some("number") && non_null.next().is_none()
            }
            _ => false,
        };
        if number {
            object.insert("format".into(), Value::from("decimal"));
            object.insert("x-runnel-precision".into(), Value::from(precision));
            object.insert("x-runnel-scale".into(), Value::from(scale));
        }
    }
    Some(rewritten)
}

fn invalid_configuration() -> Diagnostic {
    diagnostic(
        "RNL-DESTINATION-CONTRACT-INVALID",
        "destination",
        "",
        "Object destination configuration or selected write modes are inconsistent.",
    )
}

impl LoadedDestination for ObjectDestinationPlan {
    fn output_identity(&self) -> mapping::OutputIdentity {
        self.mapper.identity()
    }
    fn object_configuration(&self) -> Option<ObjectDestinationPlan> {
        Some(self.clone())
    }
    fn write_mode(
        &self,
        source_mode: crate::commit::SourceSyncMode,
    ) -> Result<crate::commit::WriteMode, Diagnostic> {
        let mode = self.config.write_mode;
        if super::object_capabilities(DestinationOperation::NativeRun)
            .supports_pair(source_mode, mode)
        {
            Ok(mode)
        } else {
            Err(invalid_configuration())
        }
    }
    fn contract_mismatch(&self) -> Diagnostic {
        invalid_configuration()
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// The destination document as a JSON value, parsed the way the loader parses it: YAML or JSON.
/// `None` when it does not parse.
pub fn destination_document(destination: &[u8]) -> Option<Value> {
    crate::document::parse_document(
        destination,
        "destination",
        std::path::Path::new("destination"),
    )
    .ok()
}

const COMPRESSION_CODE: &str = "RNL-DESTINATION-COMPRESSION-INVALID";
const AVRO_COMPRESSION_MESSAGE: &str = "Avro compression must be snappy, deflate, zstd, or none.";
const PARQUET_COMPRESSION_MESSAGE: &str =
    "Parquet compression must be snappy, zstd, gzip, lz4, or none.";
const CSV_COMPRESSION_MESSAGE: &str = "CSV compression must be none.";
const JSONL_COMPRESSION_MESSAGE: &str = "JSON Lines compression must be none.";
const ORC_COMPRESSION_MESSAGE: &str = "ORC compression must be snappy, zstd, lz4, or none.";
const ORC_LEVEL_MESSAGE: &str =
    "ORC takes no compression_level: the writer library chooses the zstd level.";
const LEVEL_WITHOUT_LEVEL_CODEC_MESSAGE: &str =
    "compression_level applies only to deflate, gzip, and zstd.";

/// The codec an object destination writes, from its `format`, `compression` and
/// `compression_level`. Absent options are the format's default. A `format` other than avro,
/// parquet, csv, orc or jsonl is refused by its own rule, so no codec is named for it here.
pub fn object_compression(destination: &Value) -> Result<execution::Compression, Diagnostic> {
    let format = match destination.get("format").and_then(Value::as_str) {
        Some(format @ ("avro" | "parquet" | "csv" | "orc" | "jsonl")) => format,
        _ => return Ok(execution::Compression::Default),
    };
    let refuse = |path: &'static str, message: &'static str| {
        diagnostic(COMPRESSION_CODE, "destination", path, message)
    };
    let codec_message = match format {
        "avro" => AVRO_COMPRESSION_MESSAGE,
        "parquet" => PARQUET_COMPRESSION_MESSAGE,
        "orc" => ORC_COMPRESSION_MESSAGE,
        "jsonl" => JSONL_COMPRESSION_MESSAGE,
        _ => CSV_COMPRESSION_MESSAGE,
    };
    let codec = match destination.get("compression") {
        None => None,
        Some(value) => match value.as_str() {
            Some(name) if compression_supported(format, name) => Some(name),
            _ => return Err(refuse("/compression", codec_message)),
        },
    };
    let level = match destination.get("compression_level") {
        None => None,
        Some(value) => Some(value.as_i64().ok_or_else(|| {
            refuse(
                "/compression_level",
                "compression_level must be a whole number.",
            )
        })?),
    };
    let Some(codec) = codec else {
        return match level {
            None => Ok(execution::Compression::Default),
            Some(_) => Err(refuse(
                "/compression_level",
                LEVEL_WITHOUT_LEVEL_CODEC_MESSAGE,
            )),
        };
    };
    Ok(match (codec, level) {
        ("snappy", None) => execution::Compression::Snappy,
        ("none", None) => execution::Compression::None,
        ("lz4", None) => execution::Compression::Lz4,
        ("deflate", level) => match u8::try_from(level.unwrap_or(6)) {
            // Avro's deflate takes one of miniz_oxide's named levels; no other level has a name.
            Ok(level @ (0 | 1 | 6 | 9)) => execution::Compression::Deflate(level),
            _ => {
                return Err(refuse(
                    "/compression_level",
                    "Avro deflate compression_level must be 0, 1, 6, or 9.",
                ));
            }
        },
        ("gzip", level) => match u8::try_from(level.unwrap_or(6)) {
            Ok(level @ 1..=9) => execution::Compression::Gzip(level),
            _ => {
                return Err(refuse(
                    "/compression_level",
                    "Parquet gzip compression_level must be from 1 to 9.",
                ));
            }
        },
        ("zstd", Some(_)) if format == "orc" => {
            return Err(refuse("/compression_level", ORC_LEVEL_MESSAGE));
        }
        ("zstd", level) => match i32::try_from(level.unwrap_or(3)) {
            Ok(level @ 1..=22) => execution::Compression::Zstd(level),
            _ => {
                return Err(refuse(
                    "/compression_level",
                    "zstd compression_level must be from 1 to 22.",
                ));
            }
        },
        (_, Some(_)) => {
            return Err(refuse(
                "/compression_level",
                LEVEL_WITHOUT_LEVEL_CODEC_MESSAGE,
            ));
        }
        _ => return Err(refuse("/compression", codec_message)),
    })
}

/// Whether the format (`avro`, `parquet`, `csv`, `orc` or `jsonl`) writes the named codec.
fn compression_supported(format: &str, name: &str) -> bool {
    match name {
        "none" => true,
        "snappy" | "zstd" => !matches!(format, "csv" | "jsonl"),
        "deflate" => format == "avro",
        "gzip" => format == "parquet",
        "lz4" => matches!(format, "parquet" | "orc"),
        _ => false,
    }
}

/// An absent or `files` table needs no rules. A registered table format validates its own name.
/// Any other name is refused, and the message names `files` and each registered format.
fn validate_table(destination: &Value, selected: usize, errors: &mut Vec<Diagnostic>) {
    let Some(table) = destination.get("table").and_then(Value::as_str) else {
        return;
    };
    if table == "files" {
        return;
    }
    if let Some(format) = super::table_format(table) {
        format.validate(destination, selected, errors);
        return;
    }
    errors.push(diagnostic(
        "RNL-DESTINATION-TABLE-INVALID",
        "destination",
        "/table",
        unknown_table_message(),
    ));
}

/// The refusal for a `table` name no format owns. A diagnostic carries a `'static` message, so each
/// distinct list of registered names is leaked once and reused.
fn unknown_table_message() -> &'static str {
    static MESSAGES: Mutex<BTreeMap<String, &'static str>> = Mutex::new(BTreeMap::new());
    let text = unknown_table_text(&super::registered_table_formats());
    let mut messages = MESSAGES.lock().unwrap_or_else(PoisonError::into_inner);
    messages
        .entry(text.clone())
        .or_insert_with(|| Box::leak(text.into_boxed_str()))
}

/// The refusal text: `files`, then each registered format in registration order.
fn unknown_table_text(formats: &[&str]) -> String {
    let list = match formats {
        [] => "files".to_owned(),
        [only] => format!("files or {only}"),
        [rest @ .., last] => format!("files, {}, or {last}", rest.join(", ")),
    };
    format!("Destination table must be {list}.")
}

/// Common object configuration schema, constrained by the declared native operation.
pub fn object_specification(destination_type: &str) -> Value {
    let mut spec = serde_json::json!({
        "connection_specification": {
            "type": "object",
            "additionalProperties": false,
            "required": ["type", "bucket", "format", "write_mode", "schema"],
            "properties": {
                "type": {"type":"string", "const":destination_type},
                "bucket": {"type":"string", "minLength":1, "maxLength":2048, "description":"Data storage namespace validated by the destination adapter."},
                "prefix": {"type":"string", "default":"", "description":"Relative object prefix; absolute paths, dot segments, and backslashes are rejected."},
                "format": {"type":"string", "enum":["avro", "parquet", "csv", "orc", "jsonl"], "description":"avro, parquet and orc write typed objects; csv writes RFC 4180 text with a header row, in the same columns; orc writes Apache ORC files, with decimals and times as text; jsonl writes one JSON object per record per line, in the same columns."},
                "table": {"type":"string", "enum":["files", "iceberg"], "default":"files", "description":"files writes objects only; iceberg commits Parquet data files as an Iceberg table through a REST catalog."},
                "iceberg": {"type":"object", "additionalProperties":false, "required":["catalog", "namespace", "table"],
                    "description":"Required when table is iceberg. biglake takes a warehouse and Google application default credentials; rest is a generic Iceberg REST catalog whose auth is none, bearer or oauth2.",
                    "properties": {
                        "catalog": {"type":"object", "additionalProperties":false, "required":["type", "uri"],
                            "properties": {
                                "type": {"type":"string", "enum":["biglake", "rest"]},
                                "uri": {"type":"string", "maxLength":2048, "description":"https endpoint. biglake must name biglake.googleapis.com."},
                                "warehouse": {"type":"string", "maxLength":2048, "description":"biglake: required, bl://projects/PROJECT/catalogs/CATALOG. rest: optional."},
                                "auth": {"type":"object", "additionalProperties":false,
                                    "description":"rest only. Omitted means none.",
                                    "properties": {
                                        "type": {"type":"string", "enum":["none", "bearer", "oauth2", "sigv4"], "default":"none"},
                                        "region": {"type":"string", "pattern":"^[a-z][a-z0-9-]{0,31}$", "description":"sigv4 only: the AWS region, such as us-east-1. The uri must be https://SERVICE.REGION.amazonaws.com/iceberg, on the host of the service."},
                                        "service": {"type":"string", "enum":["glue", "s3tables"], "description":"sigv4 only: the AWS service the requests are signed for: glue or s3tables."},
                                        "scope": {"type":"string", "maxLength":256, "description":"oauth2 only."},
                                        "token_uri": {"type":"string", "maxLength":2048, "description":"oauth2 only: https token endpoint. Default is the catalog's /v1/oauth/tokens."},
                                        "client_auth": {"type":"string", "enum":["body","basic"], "description":"oauth2 only: how the client proves itself at the token endpoint. body (default) puts client_id and client_secret in the form; basic sends them as HTTP Basic authentication and leaves them out of the form."}
                                    }},
                                "credentials_ref": {"type":"string", "maxLength":512, "description":"Secret reference for bearer and oauth2 auth, and optional for sigv4 (without it the AWS credential chain signs); forbidden for none and biglake."},
                                "allow_insecure_loopback": {"type":"boolean", "default":false, "description":"rest only: allow plain http for a catalog on a loopback address (127.0.0.1, localhost or [::1], port other than 80). Only for a catalog on this machine, as a local container; it is off when absent."}
                            }},
                        "namespace": {"type":"string", "minLength":1, "maxLength":1031, "description":"One name of 1-128 letters, digits, underscores or hyphens, or up to 8 such levels separated by dots for a rest catalog that nests namespaces; the other catalogs take one level."},
                        "table": {"type":"string", "minLength":1, "maxLength":128},
                        "table_location": {"type":"string", "maxLength":2048, "description":"Optional table location under this destination's own store: gs://BUCKET/PREFIX for a gcs destination, s3://BUCKET/PREFIX for an s3 destination, or abfss://CONTAINER@ACCOUNT.dfs.core.windows.net/PREFIX for an azure_blob destination."}
                    }},
                "write_mode": {"type":"string"},
                "schema": {"type":"object"},
                "decimal": {"type":"object", "additionalProperties":false, "required":["precision", "scale"],
                    "description":"Exact decimal for every JSON Schema number property: stored as a fixed-point decimal of this precision and scale, never rounded (a value needing rounding fails the run). Integers are unchanged. Not combined with stream_schemas or stream_overrides.",
                    "properties":{"precision":{"type":"integer", "minimum":1, "maximum":38}, "scale":{"type":"integer", "minimum":0, "maximum":38}}},
                "date_partitioning": {"type":"object", "additionalProperties":false,
                    "required":["source_path","source_type"], "description":"Opt-in native daily partitions using the original emitted source field, with durable UTC extraction-day fallback when absent and optionally when null or invalid. Run-level publication, no pipeline field mappings, continuation or deferred compaction. Reader pruning is not implied.",
                    "properties":{"source_path":{"type":"array","minItems":1,"items":{"type":"string","minLength":1}},"source_type":{"type":"string","enum":["date","date-time"]},"fallback_invalid":{"type":"boolean","default":false}}},
                "compact_every_runs": {"type":"integer", "minimum":1, "maximum":1000, "default":1, "description":"append_deduped: merge the view every this many runs; the runs between append their own deduplicated rows, so a key may appear once per such run until the next merge. Not accepted for sources compiled by a registered source family."},
                "incremental_merge": {"type":"boolean", "default":false, "description":"append_deduped: merge by key while keeping committed objects whose keys did not change by reference instead of rewriting the whole view. Applies to unpartitioned incremental streams with compact_every_runs 1."},
                "reject_empty_overwrite": {"type":"boolean", "default":true, "description":"Refuse overwrite or overwrite_deduped when any selected stream has zero output records; append modes are unchanged."},
                "compression": {"type":"string", "default":"snappy", "enum":["snappy", "deflate", "zstd", "none", "gzip", "lz4"], "description":"Codec of the written objects; the enum depends on format. Avro: snappy, deflate, zstd, none. Parquet: snappy, zstd, gzip, lz4, none. CSV: none. ORC: snappy, zstd, lz4, none. JSON Lines: none. The codec is not part of the output identity."},
                "compression_level": {"type":"integer", "minimum":0, "maximum":22, "description":"Level for the codec only: deflate (Avro; 0, 1, 6 or 9; default 6), gzip (Parquet; 1 to 9; default 6) or zstd (Avro and Parquet; 1 to 22; default 3). Refused with snappy, none or lz4, and with ORC, whose writer takes no level."},
                "resume_full_refresh": {"type":"boolean", "default":false, "description":"Keep each complete page of a full-refresh stream so an interrupted run (a crash, an expired lease, a transient source failure) continues after its last page instead of starting over; the pages of every attempt publish in one commit. One selected unpartitioned stream paginated by a cursor token, with write_mode append or overwrite."},
                "resume_max_age_seconds": {"type":"integer", "minimum":60, "maximum":604800, "default":3600, "description":"With resume_full_refresh: a saved position older than this restarts the stream from its first page."},
                "stream_schemas": {"type":"object", "additionalProperties": {"type":"object"}, "description":"A stream's own JSON Schema, by stream name; the other streams use schema."},
                "raw_path": {"type":"string", "minLength":1, "maxLength":128, "pattern":"^[A-Za-z0-9][A-Za-z0-9._-]*$", "description":"The folder below raw/ this pipeline publishes under (layout: flat_parts) and lands raw files under (raw/<raw_path>/_files/). Default: the pipeline ID."}
            }
        }
    });
    let date_rule = serde_json::json!({
        "type":"object", "additionalProperties":false,
        "required":["source_path","source_type"],
        "properties":{
            "source_path":{"type":"array","minItems":1,"items":{"type":"string","minLength":1}},
            "source_type":{"type":"string","enum":["date","date-time"]},
            "fallback_invalid":{"type":"boolean","default":false}
        }
    });
    spec["connection_specification"]["properties"]["stream_overrides"] = serde_json::json!({
        "type":"object", "description":"Per-stream write mode and date partition rule; null disables the destination-wide date rule.",
        "additionalProperties":{
            "type":"object", "additionalProperties":false, "minProperties":1,
            "properties":{
                "write_mode":{"type":"string","enum":["append","overwrite","append_deduped","overwrite_deduped"]},
                "date_partitioning":{"oneOf":[{"type":"null"}, date_rule]}
            }
        }
    });
    spec["connection_specification"]["allOf"] = serde_json::json!([
        {"if": {"required": ["format"], "properties": {"format": {"const": "avro"}}},
            "then": {"properties": {"compression": {"enum": ["snappy", "deflate", "zstd", "none"]}}}},
        {"if": {"required": ["format"], "properties": {"format": {"const": "parquet"}}},
            "then": {"properties": {"compression": {"enum": ["snappy", "zstd", "gzip", "lz4", "none"]}}}},
        {"if": {"required": ["format"], "properties": {"format": {"const": "csv"}}},
            "then": {"properties": {"compression": {"enum": ["none"]}}}},
        {"if": {"required": ["format"], "properties": {"format": {"const": "jsonl"}}},
            "then": {"properties": {"compression": {"enum": ["none"]}}}},
        {"if": {"required": ["format"], "properties": {"format": {"const": "orc"}}},
            "then": {"properties": {"compression": {"enum": ["snappy", "zstd", "lz4", "none"]}}}}
    ]);
    spec = super::object_capabilities(super::DestinationOperation::NativeRun)
        .constrain_specification(spec);
    spec
}

#[cfg(test)]
#[path = "../../tests/unit/destinations/objects/compression_tests.rs"]
mod compression_tests;

#[cfg(test)]
#[path = "../../tests/unit/destinations/objects/table_name_tests.rs"]
mod table_name_tests;

#[cfg(test)]
#[path = "../../tests/unit/destinations/objects/decimal_identity_tests.rs"]
mod decimal_identity_tests;

#[cfg(test)]
#[path = "../../tests/unit/destinations/objects/incremental_merge_tests.rs"]
mod incremental_merge_tests;
