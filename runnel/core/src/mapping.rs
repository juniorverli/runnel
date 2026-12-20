use crate::digest::sha256_hex;
use jsonschema::Validator;
use serde_json::{Map, Value};
use std::{collections::BTreeSet, sync::Arc};

const PAYLOAD_FIELD: &str = "_runnel_record_json";
/// The prefix of [`MAPPING_POLICY`] that names its version. The migration between output contract
/// versions (`commit::STEPS`) rewrites the earlier prefix to this one.
pub const MAPPING_POLICY_PREFIX: &str = "runnel-output-mapping-v10:";
const MAPPING_POLICY: &str = "runnel-output-mapping-v10:declared-complex-properties-lossless-json-strings;nullable-scalar-unions-typed;declared-date-time-properties-use-logical-types;nullable-generation-id;metadata-timestamps-use-logical-types;unmapped-top-level-properties-lossless-json-in-_runnel_record_json;utf16-key-order;exact-number-tokens";

mod date_partitioning;
pub mod file_columns;
mod lossless;
mod metadata;
pub mod record_metadata;
mod stream_mode;
pub(crate) use lossless::{lossless_json, lossless_json_entries, write_lossless_json};

/// The field a record carries from the normalization to the mapper when the normalization
/// converted a value: the record's text as the source sent it, which is what the raw payload
/// column holds. Never reaches a destination: [`take_as_sent`] takes it off before the mapping.
pub(crate) const AS_SENT_FIELD: &str = "__runnel_as_sent";

/// The field a record carries from a worker that landed the files of its page to the run that maps
/// it: the record's file columns, an object. The run takes it off before the mapping, so it never
/// reaches a destination, and the raw payload column never holds it.
pub(crate) const LANDED_FILES_FIELD: &str = "__runnel_landed_files";

/// Take the as-sent text off `record`, if the normalization left one.
pub(crate) fn take_as_sent(record: &mut Value) -> Option<String> {
    match record.as_object_mut()?.remove(AS_SENT_FIELD)? {
        Value::String(text) => Some(text),
        _ => None,
    }
}
use metadata::METADATA_POLICY;
pub use metadata::{
    MetadataNames, RUNNEL_COLUMN_PREFIX, RUNNEL_EXTRACTED_AT_COLUMN, RUNNEL_GENERATION_ID_COLUMN,
    RUNNEL_META_COLUMN, RUNNEL_RAW_ID_COLUMN, RecordContext,
};

/// The bytes a schema document is hashed and stored as: lossless JSON for an output of the
/// current mapping policy, the canonical form for any other document (a raw schema, or an
/// output of another policy).
pub(crate) fn schema_document_bytes(value: &Value) -> Result<Vec<u8>, serde_json::Error> {
    if value
        .get("mapping_policy")
        .and_then(Value::as_str)
        .is_some_and(|policy| policy == MAPPING_POLICY || policy.ends_with(METADATA_POLICY))
    {
        lossless_json(value).map(String::into_bytes)
    } else {
        serde_json_canonicalizer::to_vec(value)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MappingConfigError {
    code: &'static str,
    path: &'static str,
    message: &'static str,
}

impl MappingConfigError {
    pub fn code(&self) -> &'static str {
        self.code
    }

    pub fn path(&self) -> &'static str {
        self.path
    }

    pub fn message(&self) -> &'static str {
        self.message
    }
}

/// Normalize a `primary_key` value into ordered field paths: a field, a list of top-level
/// fields, or a list of nested field paths. An empty string or an empty list declares no key.
pub fn parse_primary_key(value: &Value) -> Result<Vec<Vec<String>>, MappingConfigError> {
    let invalid = || MappingConfigError {
        code: "RNL-PRIMARY-KEY-INVALID",
        path: "/primary_key",
        message: "primary_key must be a field, a list of top-level fields, or a list of non-empty nested field paths.",
    };
    let paths = match value {
        Value::String(value) if value.is_empty() => return Ok(Vec::new()),
        Value::Array(values) if values.is_empty() => return Ok(Vec::new()),
        Value::String(value) => vec![vec![value.clone()]],
        Value::Array(values) if values.iter().all(Value::is_string) => values
            .iter()
            .map(|value| {
                value
                    .as_str()
                    .filter(|value| !value.is_empty())
                    .map(|value| vec![value.to_owned()])
                    .ok_or_else(invalid)
            })
            .collect::<Result<Vec<_>, _>>()?,
        Value::Array(values) if values.iter().all(Value::is_array) => values
            .iter()
            .map(|path| {
                let path = path.as_array().ok_or_else(invalid)?;
                if path.is_empty() {
                    return Err(invalid());
                }
                path.iter()
                    .map(|field| {
                        field
                            .as_str()
                            .filter(|field| !field.is_empty())
                            .map(str::to_owned)
                            .ok_or_else(invalid)
                    })
                    .collect::<Result<Vec<_>, _>>()
            })
            .collect::<Result<Vec<_>, _>>()?,
        _ => return Err(invalid()),
    };
    let unique = paths.iter().collect::<BTreeSet<_>>();
    if paths.is_empty() || unique.len() != paths.len() {
        return Err(invalid());
    }
    Ok(paths)
}

/// Return whether every primary-key path is declared by a local JSON Schema.
/// External references and schema branches where a key is absent fail closed.
pub fn primary_key_paths_exist(schema: &Value, paths: &[Vec<String>]) -> bool {
    !paths.is_empty()
        && paths.iter().all(|path| {
            !path.is_empty() && schema_has_path(schema, schema, path, 0, &mut BTreeSet::new())
        })
}

fn schema_has_path(
    root: &Value,
    schema: &Value,
    path: &[String],
    depth: usize,
    references: &mut BTreeSet<String>,
) -> bool {
    if path.is_empty() {
        return true;
    }
    if depth >= 64 {
        return false;
    }
    let Some(object) = schema.as_object() else {
        return false;
    };
    if let Some(reference) = object.get("$ref").and_then(Value::as_str) {
        if !reference.starts_with("#/") || !references.insert(reference.to_owned()) {
            return false;
        }
        let result = root
            .pointer(&reference[1..])
            .is_some_and(|target| schema_has_path(root, target, path, depth + 1, references));
        references.remove(reference);
        return result;
    }
    if let Some(property) = object
        .get("properties")
        .and_then(Value::as_object)
        .and_then(|properties| properties.get(&path[0]))
    {
        return schema_has_path(root, property, &path[1..], depth + 1, references);
    }
    for keyword in ["allOf", "anyOf", "oneOf"] {
        let Some(branches) = object.get(keyword).and_then(Value::as_array) else {
            continue;
        };
        if keyword == "allOf" {
            return branches
                .iter()
                .any(|branch| schema_has_path(root, branch, path, depth + 1, references));
        }
        let applicable = branches
            .iter()
            .filter(|branch| !schema_is_null(branch))
            .collect::<Vec<_>>();
        return !applicable.is_empty()
            && applicable
                .iter()
                .all(|branch| schema_has_path(root, branch, path, depth + 1, references));
    }
    false
}

fn schema_is_null(schema: &Value) -> bool {
    schema.get("type").is_some_and(|kind| {
        kind == "null"
            || kind
                .as_array()
                .is_some_and(|types| types.iter().all(|value| value == "null"))
    })
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct MappingError {
    code: &'static str,
    stream_index: usize,
    record_index: usize,
    path: String,
}

impl MappingError {
    pub(crate) fn new(
        code: &'static str,
        stream_index: usize,
        record_index: usize,
        path: impl Into<String>,
    ) -> Self {
        Self {
            code,
            stream_index,
            record_index,
            path: path.into(),
        }
    }

    pub fn code(&self) -> &'static str {
        self.code
    }
    pub fn stream_index(&self) -> usize {
        self.stream_index
    }
    pub fn record_index(&self) -> usize {
        self.record_index
    }
    pub fn path(&self) -> &str {
        &self.path
    }

    /// The code a run reports and records for this refusal: its own mapping code, or
    /// `None` for a code the run record's closed vocabulary does not hold (a partition date or a
    /// missing deduplication key, which keep their own paths).
    pub fn run_code(&self) -> Option<&'static str> {
        is_run_code(self.code).then_some(self.code)
    }
}

/// The mapping codes a failed run records as its outcome code instead of the generic
/// `execution_failed`.
pub const RUN_CODES: [&str; 7] = [
    "RNL-MAPPING-INCOMPATIBLE",
    "RNL-MAPPING-METADATA-COLLISION",
    "RNL-MAPPING-METADATA-INVALID",
    "RNL-MAPPING-PAYLOAD-COLLISION",
    "RNL-MAPPING-PAYLOAD-INVALID",
    "RNL-MAPPING-RECORD-INVALID",
    "RNL-MAPPING-REQUIRED",
];

/// Whether `code` is one of [`RUN_CODES`].
pub fn is_run_code(code: &str) -> bool {
    RUN_CODES.contains(&code)
}

impl std::fmt::Display for MappingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} stream {} record {} at {}",
            self.code, self.stream_index, self.record_index, self.path
        )
    }
}

impl std::error::Error for MappingError {}

#[derive(Clone)]
struct Field {
    name: String,
    required: bool,
    /// The column allows null, in any of the spellings `allows_null` reads.
    nullable: bool,
    json_encoded: bool,
}

#[derive(Clone)]
pub struct Mapper {
    fields: Vec<Field>,
    validator: Arc<Validator>,
    format_schema: Value,
    schema_identity: String,
    format_identity: String,
    metadata_names: Option<MetadataNames>,
    /// The document `schema_identity` hashes: the destination schema and the policy it is
    /// mapped under.
    identity_document: Value,
    /// Whether a mapped row's raw ID is derived from its content instead of its run and position;
    /// see [`Mapper::set_content_identity`].
    content_identity: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct OutputIdentity {
    pub schema: String,
    pub format: String,
}

/// Whether a [`Mapper::identity_document`] describes an output with the `_runnel_*` control
/// columns.
pub fn has_control_columns(document: &Value) -> bool {
    document
        .get("mapping_policy")
        .and_then(Value::as_str)
        .is_some_and(|policy| policy.ends_with(METADATA_POLICY))
}

/// The schema identity of a document as [`Mapper::identity_document`] returns it.
pub fn schema_document_identity(document: &Value) -> Option<String> {
    identity(document).ok()
}

/// Whether output written under the `previous` identity document may be continued under
/// `current` in the same view: the same mapping policy, the
/// same schema except for new properties, none of them required, and changes that alter no
/// column (`required` reordered, annotations such as `description`). Every earlier column then
/// keeps its type, and a reader of the older objects finds the new columns absent (null).
/// A raw JSON Schema document (see [`is_raw_schema`]) follows the same rule, judged as the
/// schema itself; a raw and a Mapper document never continue each other.
pub fn additive_schema_change(previous: &Value, current: &Value) -> bool {
    let (Some(previous), Some(current)) = (previous.as_object(), current.as_object()) else {
        return false;
    };
    if is_raw_schema(previous) || is_raw_schema(current) {
        return is_raw_schema(previous)
            && is_raw_schema(current)
            && additive_schema_object(previous, current);
    }
    // A stream override is an explicit physical policy. Schema evolution may
    // continue through this wrapper only when both sides name the same policy.
    if previous.contains_key("stream_write_mode") || current.contains_key("stream_write_mode") {
        let keys = ["mapping_policy", "base_output", "stream_write_mode"];
        if previous.len() != keys.len()
            || current.len() != keys.len()
            || keys
                .iter()
                .any(|key| !previous.contains_key(*key) || !current.contains_key(*key))
            || previous.get("mapping_policy") != current.get("mapping_policy")
            || previous.get("stream_write_mode") != current.get("stream_write_mode")
        {
            return false;
        }
        return additive_schema_change(&previous["base_output"], &current["base_output"]);
    }
    if previous.get("mapping_policy") != current.get("mapping_policy")
        || previous.len() != current.len()
    {
        return false;
    }
    let (Some(old), Some(new)) = (
        previous.get("schema").and_then(Value::as_object),
        current.get("schema").and_then(Value::as_object),
    ) else {
        return false;
    };
    additive_schema_object(old, new)
}

/// Whether a document is a raw JSON Schema object: the destination schema itself, with an
/// object type and named properties, and none of the keys a Mapper document or a stream
/// override wraps it in.
fn is_raw_schema(document: &Map<String, Value>) -> bool {
    const WRAPPER_KEYS: [&str; 4] = [
        "schema",
        "mapping_policy",
        "stream_write_mode",
        "base_output",
    ];
    document.get("type").and_then(Value::as_str) == Some("object")
        && document.get("properties").is_some_and(Value::is_object)
        && WRAPPER_KEYS.iter().all(|key| !document.contains_key(*key))
}

/// The schema comparison of [`additive_schema_change`]: only new, optional properties.
fn additive_schema_object(old: &Map<String, Value>, new: &Map<String, Value>) -> bool {
    // Everything but the properties is the same, `required` included (as a set), apart from
    // annotations, which change no column.
    let rest = |schema: &Map<String, Value>| {
        let mut rest = schema
            .iter()
            .filter(|(key, _)| key.as_str() != "properties")
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect::<Map<String, Value>>();
        if let Some(Value::Array(required)) = rest.get_mut("required") {
            required.sort_by_key(Value::to_string);
            required.dedup();
        }
        without_annotations(&Value::Object(rest))
    };
    if rest(old) != rest(new) {
        return false;
    }
    let (Some(old_properties), Some(new_properties)) = (
        old.get("properties").and_then(Value::as_object),
        new.get("properties").and_then(Value::as_object),
    ) else {
        return false;
    };
    old_properties.iter().all(|(name, definition)| {
        new_properties
            .get(name)
            .is_some_and(|current| without_annotations(current) == without_annotations(definition))
    }) && new_properties.len() >= old_properties.len()
}

/// A JSON Schema without its annotation keywords (`title`, `description`, `examples`,
/// `$comment`, `deprecated`), which describe a column without changing it. Property names and
/// literal values (`enum`, `const`, `default`) are kept as they are.
fn without_annotations(schema: &Value) -> Value {
    const ANNOTATIONS: [&str; 5] = ["title", "description", "examples", "$comment", "deprecated"];
    match schema {
        Value::Object(object) => Value::Object(
            object
                .iter()
                .filter(|(key, _)| !ANNOTATIONS.contains(&key.as_str()))
                .map(|(key, value)| {
                    let value = match key.as_str() {
                        "enum" | "const" | "default" => value.clone(),
                        "properties" | "patternProperties" | "$defs" | "definitions" => value
                            .as_object()
                            .map(|named| {
                                Value::Object(
                                    named
                                        .iter()
                                        .map(|(name, child)| {
                                            (name.clone(), without_annotations(child))
                                        })
                                        .collect(),
                                )
                            })
                            .unwrap_or_else(|| value.clone()),
                        _ => without_annotations(value),
                    };
                    (key.clone(), value)
                })
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(without_annotations).collect()),
        other => other.clone(),
    }
}

fn identity(value: &Value) -> Result<String, MappingConfigError> {
    let bytes = schema_document_bytes(value).map_err(|_| MappingConfigError {
        code: "RNL-DESTINATION-SCHEMA-INVALID",
        path: "/schema",
        message: "Destination schema cannot be represented as canonical JSON.",
    })?;
    Ok(sha256_hex(bytes))
}

impl Mapper {
    /// A mapper of the declared columns alone, for a destination that keeps no control columns.
    pub fn compile(schema: &Value, format: &str) -> Result<Self, MappingConfigError> {
        Self::compile_columns(schema, format, None)
    }

    /// A mapper that also writes the `_runnel_*` control columns: what a pipeline publishes.
    pub fn compile_with_metadata(schema: &Value, format: &str) -> Result<Self, MappingConfigError> {
        Self::compile_columns(schema, format, Some(MetadataNames::new()))
    }

    fn compile_columns(
        schema: &Value,
        format: &str,
        metadata_names: Option<MetadataNames>,
    ) -> Result<Self, MappingConfigError> {
        let object = schema.as_object().ok_or(MappingConfigError {
            code: "RNL-DESTINATION-MAPPING-INVALID",
            path: "/schema",
            message: "Destination output schema must be an object schema with explicit properties.",
        })?;
        if object.get("type").and_then(Value::as_str) != Some("object") {
            return Err(MappingConfigError {
                code: "RNL-DESTINATION-MAPPING-INVALID",
                path: "/schema/type",
                message: "Destination output schema type must be object.",
            });
        }
        let empty = Map::new();
        let properties = match object.get("properties") {
            None => &empty,
            Some(Value::Object(properties)) => properties,
            Some(_) => {
                return Err(MappingConfigError {
                    code: "RNL-DESTINATION-MAPPING-INVALID",
                    path: "/schema/properties",
                    message: "Destination properties must be an object when supplied.",
                });
            }
        };
        if properties.contains_key(PAYLOAD_FIELD) {
            return Err(MappingConfigError {
                code: "RNL-DESTINATION-PAYLOAD-RESERVED",
                path: "/schema/properties/_runnel_record_json",
                message: "_runnel_record_json is reserved for the record the destination writes.",
            });
        }
        if let Some(names) = &metadata_names {
            for name in names.all() {
                if properties.contains_key(name) {
                    return Err(MappingConfigError {
                        code: "RNL-DESTINATION-METADATA-COLLISION",
                        path: "/schema/properties",
                        message: "Source schema collides with a reserved destination metadata column.",
                    });
                }
            }
        }
        let required = object.get("required").map_or(Ok(BTreeSet::new()), |value| {
            value.as_array().ok_or(MappingConfigError {
                code: "RNL-DESTINATION-MAPPING-INVALID",
                path: "/schema/required",
                message: "Destination required fields must be an array of declared property names.",
            }).and_then(|names| {
                let names = names.iter().map(|name| name.as_str().map(str::to_owned).ok_or(MappingConfigError {
                    code: "RNL-DESTINATION-MAPPING-INVALID",
                    path: "/schema/required",
                    message: "Destination required fields must be an array of declared property names.",
                })).collect::<Result<BTreeSet<_>, _>>()?;
                if names.len() != value.as_array().expect("array checked").len() || !names.iter().all(|name| properties.contains_key(name)) {
                    return Err(MappingConfigError {
                        code: "RNL-DESTINATION-MAPPING-INVALID",
                        path: "/schema/required",
                        message: "Destination required fields must be unique declared property names.",
                    });
                }
                Ok(names)
            })
        })?;
        let fields = properties
            .iter()
            .map(|(name, property)| {
                let json_encoded = requires_json_encoding(schema, property);
                let kind = if json_encoded {
                    Some("string".to_owned())
                } else {
                    resolve_scalar_type(schema, property)
                };
                let supports_kind = match format {
                    "avro" | "parquet" | "csv" | "orc" | "jsonl" => {
                        matches!(
                            kind.as_deref(),
                            Some("boolean" | "integer" | "number" | "string")
                        )
                    }
                    _ => false,
                };
                if !supports_kind {
                    return Err(MappingConfigError {
                        code: "RNL-DESTINATION-MAPPING-UNSUPPORTED",
                        path: "/schema/properties",
                        message: "Destination properties must use a supported scalar type.",
                    });
                }
                if format == "avro" && !avro_identifier(name) {
                    return Err(MappingConfigError {
                        code: "RNL-DESTINATION-MAPPING-UNSUPPORTED",
                        path: "/schema/properties",
                        message: "Destination property names must be valid Avro field names.",
                    });
                }
                Ok(Field {
                    name: name.clone(),
                    required: required.contains(name),
                    nullable: allows_null(schema, property),
                    json_encoded,
                })
            })
            .collect::<Result<Vec<_>, MappingConfigError>>()?;
        let mut format_schema = schema.clone();
        let format_object = format_schema
            .as_object_mut()
            .expect("object schema checked");
        let mut format_properties = properties
            .iter()
            .map(|(name, property)| {
                let json_encoded = requires_json_encoding(schema, property);
                let kind = if json_encoded {
                    Some("string".to_owned())
                } else {
                    resolve_scalar_type(schema, property)
                }
                .ok_or(MappingConfigError {
                    code: "RNL-DESTINATION-MAPPING-UNSUPPORTED",
                    path: "/schema/properties",
                    message: "Destination properties must use a supported scalar type.",
                })?;
                let mut format_property = serde_json::json!({"type":kind});
                if let Some(format) = resolve_format(schema, property)
                    && matches!(format, "date" | "time" | "date-time")
                {
                    format_property["format"] = Value::String(format.to_owned());
                }
                if resolve_format(schema, property) == Some("decimal") {
                    decimal_format(property, &kind, &mut format_property)?;
                }
                if allows_null(schema, property) {
                    format_property["nullable"] = Value::Bool(true);
                }
                Ok((name.clone(), format_property))
            })
            .collect::<Result<Map<_, _>, MappingConfigError>>()?;
        if let Some(names) = &metadata_names {
            for (name, property) in names.format_properties() {
                format_properties.insert(name, property);
            }
            let required = format_object
                .entry("required")
                .or_insert_with(|| Value::Array(Vec::new()))
                .as_array_mut()
                .ok_or(MappingConfigError {
                    code: "RNL-DESTINATION-MAPPING-INVALID",
                    path: "/schema/required",
                    message: "Destination required fields must be an array of declared property names.",
                })?;
            required.extend(
                names
                    .required()
                    .into_iter()
                    .map(|name| Value::String(name.to_owned())),
            );
        }
        format_object.insert("properties".into(), Value::Object(format_properties));
        let mut output_schema = schema.clone();
        let output_object = output_schema
            .as_object_mut()
            .expect("object schema checked");
        let output_properties = output_object
            .entry("properties")
            .or_insert_with(|| Value::Object(Map::new()))
            .as_object_mut()
            .ok_or(MappingConfigError {
                code: "RNL-DESTINATION-MAPPING-INVALID",
                path: "/schema/properties",
                message: "Destination properties must be an object when supplied.",
            })?;
        output_properties.insert(PAYLOAD_FIELD.into(), serde_json::json!({"type":"string"}));
        if let Some(names) = &metadata_names {
            for (name, property) in names.properties() {
                output_properties.insert(name, property);
            }
            let required = output_object
                .entry("required")
                .or_insert_with(|| Value::Array(Vec::new()))
                .as_array_mut()
                .ok_or(MappingConfigError {
                    code: "RNL-DESTINATION-MAPPING-INVALID",
                    path: "/schema/required",
                    message: "Destination required fields must be an array of declared property names.",
                })?;
            required.extend(
                names
                    .required()
                    .into_iter()
                    .map(|name| Value::String(name.to_owned())),
            );
        }
        // JSON Schema does not know `nullable`: the validator takes the union form of it.
        spell_nullable_as_union(&mut output_schema);
        let validator =
            jsonschema::validator_for(&output_schema).map_err(|_| MappingConfigError {
                code: "RNL-DESTINATION-SCHEMA-INVALID",
                path: "/schema",
                message: "Destination output schema is invalid or uses an unsupported reference.",
            })?;
        let identity_document = serde_json::json!({
            "schema": schema,
            "mapping_policy": match &metadata_names {
                Some(_) => metadata::identity_policy(MAPPING_POLICY),
                None => MAPPING_POLICY.to_owned(),
            },
        });
        let schema_identity = identity(&identity_document)?;
        let format_identity = identity(&serde_json::json!({"format": format}))?;
        Ok(Self {
            fields,
            validator: Arc::new(validator),
            format_schema,
            schema_identity,
            format_identity,
            metadata_names,
            identity_document,
            content_identity: false,
        })
    }

    /// Derive each mapped row's raw ID from the row's content, its pipeline and its stream, instead
    /// of from the run and the row's position. The same row then has the same raw ID in every run that
    /// writes it, and a changed row has another. A composition root sets it for rows that have no
    /// identity of their own; the schema identity does not change.
    pub fn set_content_identity(&mut self) {
        self.content_identity = true;
    }

    /// The document this mapper's schema identity hashes (see [`schema_document_identity`]).
    pub fn identity_document(&self) -> &Value {
        &self.identity_document
    }

    pub fn identity(&self) -> OutputIdentity {
        OutputIdentity {
            schema: self.schema_identity.clone(),
            format: self.format_identity.clone(),
        }
    }

    pub fn format_schema(&self) -> &Value {
        &self.format_schema
    }

    /// Whether the declared column `name` is stored as canonical JSON text
    /// rather than as its typed scalar value.
    pub fn json_encoded(&self, name: &str) -> bool {
        self.fields
            .iter()
            .any(|field| field.name == name && field.json_encoded)
    }

    pub fn append_compatible_with(&self, history: &OutputIdentity) -> bool {
        self.schema_identity == history.schema && self.format_identity == history.format
    }

    pub fn map_record(
        &self,
        stream_index: usize,
        record_index: usize,
        record: &Value,
    ) -> Result<Value, MappingError> {
        self.map_record_with_generated(stream_index, record_index, record, Map::new())
    }

    pub fn map_record_with_generated(
        &self,
        stream_index: usize,
        record_index: usize,
        record: &Value,
        generated: Map<String, Value>,
    ) -> Result<Value, MappingError> {
        self.map_record_leniently(stream_index, record_index, record, generated, None)
            .map(|(mapped, _)| mapped)
    }

    /// The top-level fields of `record` that no declared column holds: the ones that go to the raw
    /// payload column only. Names, never values. A record that is not an object has none.
    pub fn undeclared_fields<'a>(
        &'a self,
        record: &'a Value,
    ) -> impl Iterator<Item = &'a str> + 'a {
        record
            .as_object()
            .into_iter()
            .flat_map(|object| object.keys())
            .map(String::as_str)
            .filter(move |name| {
                *name != crate::expression::PARENT_SLICE_TAG
                    && *name != AS_SENT_FIELD
                    && *name != LANDED_FILES_FIELD
                    && !self.fields.iter().any(|field| field.name == *name)
            })
    }

    /// The mapped record, and the names of the declared fields whose value was written as null
    /// (see [`null_mistyped_values`](Self::null_mistyped_values)); the names are empty without a
    /// lenient mapping.
    fn map_record_leniently(
        &self,
        stream_index: usize,
        record_index: usize,
        record: &Value,
        generated: Map<String, Value>,
        lenient: Option<&[&str]>,
    ) -> Result<(Value, Vec<String>), MappingError> {
        let source = record.as_object().ok_or_else(|| {
            MappingError::new("RNL-MAPPING-RECORD-INVALID", stream_index, record_index, "")
        })?;
        if source.contains_key(PAYLOAD_FIELD) {
            return Err(MappingError::new(
                "RNL-MAPPING-PAYLOAD-COLLISION",
                stream_index,
                record_index,
                "/_runnel_record_json",
            ));
        }
        if self
            .metadata_names
            .as_ref()
            .is_some_and(|names| names.all().iter().any(|name| source.contains_key(*name)))
        {
            return Err(MappingError::new(
                "RNL-MAPPING-METADATA-COLLISION",
                stream_index,
                record_index,
                "/",
            ));
        }
        let mut mapped = Map::new();
        for field in &self.fields {
            match source.get(&field.name) {
                Some(value) => {
                    mapped.insert(field.name.clone(), value.clone());
                }
                // A column that may be null and is left out of a record holds a null there: the
                // stages that hand rows over (SQL, enrichment) write a null cell as no key.
                None if field.required && field.nullable => {
                    mapped.insert(field.name.clone(), Value::Null);
                }
                None if field.required => {
                    return Err(MappingError::new(
                        "RNL-MAPPING-REQUIRED",
                        stream_index,
                        record_index,
                        format!("/{}", json_pointer_escape(&field.name)),
                    ));
                }
                None => {}
            }
        }
        // The payload holds the undeclared fields. A caller that already generated the whole
        // record's payload (the metadata path) has it overwrite this one, so it is not built.
        if !generated.contains_key(PAYLOAD_FIELD) {
            let retained = source
                .iter()
                .filter(|(name, _)| !self.fields.iter().any(|field| field.name == **name))
                .collect::<Vec<_>>();
            let payload = lossless_json_entries(retained).map_err(|_| {
                MappingError::new(
                    "RNL-MAPPING-PAYLOAD-INVALID",
                    stream_index,
                    record_index,
                    "/_runnel_record_json",
                )
            })?;
            mapped.insert(PAYLOAD_FIELD.into(), Value::String(payload));
        }
        for (name, value) in generated {
            mapped.insert(name, value);
        }
        let mut mapped = Value::Object(mapped);
        let nulled = lenient.map_or_else(Vec::new, |key_fields| {
            self.null_mistyped_values(&mut mapped, key_fields)
        });
        if let Some(error) = self.validator.iter_errors(&mapped).next() {
            let path = match error.kind() {
                // A missing property is reported at its parent: name the column.
                jsonschema::error::ValidationErrorKind::Required { property }
                    if error.instance_path().to_string().is_empty() =>
                {
                    property.as_str().map_or_else(String::new, |name| {
                        format!("/{}", json_pointer_escape(name))
                    })
                }
                _ => error.instance_path().to_string(),
            };
            return Err(MappingError::new(
                "RNL-MAPPING-INCOMPATIBLE",
                stream_index,
                record_index,
                if path.is_empty() { "/".into() } else { path },
            ));
        }
        for field in self.fields.iter().filter(|field| field.json_encoded) {
            if let Some(value) = mapped.get_mut(&field.name)
                && !value.is_null()
            {
                *value = Value::String(lossless_json(value).map_err(|_| {
                    MappingError::new(
                        "RNL-MAPPING-PAYLOAD-INVALID",
                        stream_index,
                        record_index,
                        format!("/{}", json_pointer_escape(&field.name)),
                    )
                })?);
            }
        }
        Ok((mapped, nulled))
    }
}

impl Mapper {
    /// Write a value its column's type cannot hold as null and say
    /// so in the record's meta column (`field_changes`: the field name, `nulled`,
    /// `type_mismatch`), so one malformed value does not fail the run. Only a
    /// JSON type mismatch of a whole top-level value is nulled, in an optional column outside
    /// `key_fields`, and only when a meta column records it; any other error (a constraint, a
    /// format, a nested value, a required or key column) still fails the record. Returns the
    /// names of the fields written as null, never a value.
    fn null_mistyped_values(&self, mapped: &mut Value, key_fields: &[&str]) -> Vec<String> {
        let Some(names) = &self.metadata_names else {
            return Vec::new();
        };
        if self.validator.is_valid(mapped) {
            return Vec::new();
        }
        let mistyped = self
            .validator
            .iter_errors(mapped)
            .filter(|error| {
                matches!(
                    error.kind(),
                    jsonschema::error::ValidationErrorKind::Type { .. }
                )
            })
            .filter_map(|error| top_level_field(&error.instance_path().to_string()))
            .collect::<std::collections::BTreeSet<_>>();
        let Some(object) = mapped.as_object_mut() else {
            return Vec::new();
        };
        let mut changes = Vec::new();
        let mut nulled = Vec::new();
        for name in mistyped {
            if !key_fields.contains(&name.as_str())
                && self
                    .fields
                    .iter()
                    .any(|field| field.name == name && !field.required)
                && object.remove(&name).is_some()
            {
                nulled.push(name.clone());
                changes.push(
                    crate::output_contract::FieldChange {
                        field_name: name,
                        change_type: crate::output_contract::ChangeType::Nulled,
                        reason_type: crate::output_contract::ReasonType::TypeMismatch,
                    }
                    .to_value(),
                );
            }
        }
        if changes.is_empty() {
            return nulled;
        }
        // Add to the field changes the meta already lists.
        let mut meta = object
            .get(&names.meta)
            .and_then(Value::as_str)
            .and_then(|text| serde_json::from_str::<Value>(text).ok())
            .filter(Value::is_object)
            .unwrap_or_else(|| serde_json::json!({}));
        if let Some(listed) = meta
            .as_object_mut()
            .map(|meta| {
                meta.entry("field_changes")
                    .or_insert_with(|| Value::Array(Vec::new()))
            })
            .and_then(Value::as_array_mut)
        {
            listed.extend(changes);
        }
        if let Ok(text) = lossless_json(&meta) {
            object.insert(names.meta.clone(), Value::String(text));
        }
        nulled
    }
}

/// The top-level field a JSON pointer names, when it points at that field itself.
fn top_level_field(pointer: &str) -> Option<String> {
    let segment = pointer.strip_prefix('/')?;
    (!segment.contains('/')).then(|| segment.replace("~1", "/").replace("~0", "~"))
}

/// The scalar type of a declared property and whether it allows null, by the one rule the mapper
/// compiles with: `{"type": T}`, `{"type": [T, "null"]}` and `{"type": T, "nullable": true}` name the
/// same column. `None` when the property is not a scalar of one type.
pub fn declared_scalar(root: &Value, property: &Value) -> Option<(String, bool)> {
    let kind = resolve_scalar_type(root, property)?;
    Some((kind, allows_null(root, property)))
}

/// The `format` of a declared property, following local references.
pub fn declared_format<'a>(root: &'a Value, property: &'a Value) -> Option<&'a str> {
    resolve_format(root, property)
}

fn resolve_scalar_type(root: &Value, schema: &Value) -> Option<String> {
    let mut current = schema;
    let mut references = BTreeSet::new();
    loop {
        let object = current.as_object()?;
        match object.get("type") {
            Some(Value::String(kind)) => return Some(kind.to_owned()),
            // `[null, T]`, the usual way to write an optional column, is a
            // nullable `T`.
            Some(Value::Array(types)) => {
                let mut non_null = non_null_types(types);
                let only = non_null.next()?;
                return non_null.next().is_none().then(|| only.to_owned());
            }
            _ => {}
        }
        let reference = object.get("$ref")?.as_str()?;
        if !reference.starts_with("#/") || !references.insert(reference.to_owned()) {
            return None;
        }
        current = root.pointer(&reference[1..])?;
    }
}

fn resolve_format<'a>(root: &'a Value, schema: &'a Value) -> Option<&'a str> {
    let mut current = schema;
    let mut references = BTreeSet::new();
    loop {
        let object = current.as_object()?;
        if let Some(format) = object.get("format").and_then(Value::as_str) {
            return Some(format);
        }
        let reference = object.get("$ref")?.as_str()?;
        if !reference.starts_with("#/") || !references.insert(reference.to_owned()) {
            return None;
        }
        current = root.pointer(&reference[1..])?;
    }
}

/// The `decimal` format of a number property: its precision and scale, which the encoders need.
/// Objects write both keys with the format; a `decimal` format without them, or on a non-number,
/// is not a decimal column and keeps the mapping it always had.
fn decimal_format(
    property: &Value,
    kind: &str,
    format_property: &mut Value,
) -> Result<(), MappingConfigError> {
    let has_shape =
        property.get("x-runnel-precision").is_some() || property.get("x-runnel-scale").is_some();
    if kind != "number" || !has_shape {
        return Ok(());
    }
    let precision = property
        .get("x-runnel-precision")
        .and_then(Value::as_u64)
        .filter(|precision| (1..=38).contains(precision));
    let scale = property
        .get("x-runnel-scale")
        .and_then(Value::as_u64)
        .filter(|scale| precision.is_some_and(|precision| *scale <= precision));
    match (precision, scale) {
        (Some(precision), Some(scale)) => {
            format_property["format"] = Value::String("decimal".into());
            format_property["x-runnel-precision"] = Value::from(precision);
            format_property["x-runnel-scale"] = Value::from(scale);
            Ok(())
        }
        _ => Err(MappingConfigError {
            code: "RNL-DESTINATION-MAPPING-UNSUPPORTED",
            path: "/schema/properties",
            message: "A decimal property must have a precision from 1 to 38 and a scale not above it.",
        }),
    }
}

pub(crate) fn requires_json_encoding(root: &Value, schema: &Value) -> bool {
    let mut current = schema;
    let mut references = BTreeSet::new();
    loop {
        let Some(object) = current.as_object() else {
            return false;
        };
        if object.contains_key("oneOf") || object.contains_key("anyOf") {
            return true;
        }
        match object.get("type") {
            Some(Value::String(kind)) => return matches!(kind.as_str(), "object" | "array"),
            // A nullable scalar keeps its type; only a union of several kinds is JSON text.
            Some(Value::Array(types)) => {
                return non_null_types(types).any(|kind| matches!(kind, "object" | "array"))
                    || non_null_types(types).count() > 1;
            }
            _ => {}
        }
        let Some(reference) = object.get("$ref").and_then(Value::as_str) else {
            return false;
        };
        if !reference.starts_with("#/") || !references.insert(reference.to_owned()) {
            return false;
        }
        let Some(target) = root.pointer(&reference[1..]) else {
            return false;
        };
        current = target;
    }
}

/// Rewrites every `{"type": T, "nullable": true}` in `schema` as `{"type": [T, "null"]}`, which a JSON
/// Schema validator reads. A schema that does not use `nullable` is left as it is.
fn spell_nullable_as_union(schema: &mut Value) {
    match schema {
        Value::Object(object) => {
            if object.get("nullable") == Some(&Value::Bool(true))
                && let Some(Value::String(kind)) = object.get("type")
                && kind != "null"
            {
                let union = serde_json::json!([kind, "null"]);
                object.insert("type".into(), union);
            }
            object.values_mut().for_each(spell_nullable_as_union);
        }
        Value::Array(items) => items.iter_mut().for_each(spell_nullable_as_union),
        _ => {}
    }
}

/// The kinds a JSON Schema `type` array allows besides `null`.
pub(crate) fn non_null_types(types: &[Value]) -> impl Iterator<Item = &str> {
    types
        .iter()
        .filter_map(Value::as_str)
        .filter(|kind| *kind != "null")
}

pub(crate) fn allows_null(root: &Value, schema: &Value) -> bool {
    let mut current = schema;
    let mut references = BTreeSet::new();
    loop {
        let Some(object) = current.as_object() else {
            return false;
        };
        if object
            .get("type")
            .and_then(Value::as_array)
            .is_some_and(|types| types.iter().any(|kind| kind.as_str() == Some("null")))
        {
            return true;
        }
        // `{"type": "integer", "nullable": true}` says what `{"type": ["integer", "null"]}` says.
        if object.get("nullable") == Some(&Value::Bool(true)) {
            return true;
        }
        for branch_key in ["oneOf", "anyOf"] {
            if object
                .get(branch_key)
                .and_then(Value::as_array)
                .is_some_and(|branches| {
                    branches
                        .iter()
                        .any(|branch| branch.get("type").and_then(Value::as_str) == Some("null"))
                })
            {
                return true;
            }
        }
        let Some(reference) = object.get("$ref").and_then(Value::as_str) else {
            return false;
        };
        if !reference.starts_with("#/") || !references.insert(reference.to_owned()) {
            return false;
        }
        let Some(target) = root.pointer(&reference[1..]) else {
            return false;
        };
        current = target;
    }
}

fn avro_identifier(name: &str) -> bool {
    let mut characters = name.chars();
    characters
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && characters.all(|character| character.is_ascii_alphanumeric() || character == '_')
}

pub(crate) fn json_pointer_escape(value: &str) -> String {
    value.replace('~', "~0").replace('/', "~1")
}

#[cfg(test)]
#[path = "../tests/unit/mapping/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "../tests/unit/mapping/golden_digests.rs"]
mod golden_digests;

#[cfg(test)]
#[path = "../tests/unit/mapping/additive_rule_golden.rs"]
mod additive_rule_golden;

#[cfg(test)]
#[path = "../tests/unit/mapping/additive_rule_raw.rs"]
mod additive_rule_raw;
