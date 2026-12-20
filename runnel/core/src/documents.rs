//! The Pipeline document: its envelope, its fields and its `source` and `destination` blocks.
//!
//! `check_pipeline_blocks` checks it and `merge_pipeline_blocks` merges it into the
//! `pipeline` and `destination` values that validation, compilation and the semantic digests
//! read. Manifests are resolved by the loader, because they need the file system; this module
//! reads none.
use crate::diagnostics::{Diagnostic, ValidationFailure, diagnostic};
use crate::document::{parse_document, read_config_file, reject_unknown_fields};
use crate::sources::valid_adapter_id;
use serde_json::{Map, Value};
use std::path::Path;

/// The only `api_version` a Runnel document may declare.
const API_VERSION: &str = crate::product::document::API_VERSION;

/// The fields of the `source` block the merged pipeline carries: what the source reads, the
/// request budget group it spends from and the network rules its requests follow.
const SOURCE_FIELDS_IN_PIPELINE: &[&str] = &["config", "secrets", "budget_group", "network"];

/// Envelope names the merged destination never carries.
const DESTINATION_ENVELOPE_FIELDS: &[&str] = &["api_version", "kind", "id"];

/// Top-level fields a Pipeline document may hold.
pub const PIPELINE_DOCUMENT_FIELDS: &[&str] = &[
    "api_version",
    "kind",
    "id",
    "source_identity",
    "source",
    "destination",
    "streams",
    "output",
    "schedule",
    "interval_seconds",
    "maintenance",
    "limits",
    "resources",
    "commit_granularity",
    "async_download_origins",
    "transform",
    "enrich",
];

/// Fields of the merged destination that the Pipeline document owns: what one pipeline
/// writes and where below the destination. None may appear in a Destination document. The loader
/// fills them from the Pipeline's `output` block and from each item of `streams`.
pub const PIPELINE_OWNED_DESTINATION_FIELDS: &[&str] = &[
    "write_mode",
    "schema",
    "stream_schemas",
    "stream_overrides",
    "date_partitioning",
    "events",
    "prefix",
    "table_prefix",
    "raw_path",
    "schema_drift",
    "stream_schema_drift",
];

/// Fields the `output` block of a Pipeline document may hold.
pub const OUTPUT_FIELDS: &[&str] = &[
    "prefix",
    "table_prefix",
    "raw_path",
    "write_mode",
    "schema",
    "date_partitioning",
    "events",
    "schema_drift",
];

/// The `output` field that holds the schema of each output table of the Pipeline a companion reads,
/// which is rebuilt from a stage (the stage itself holds each table's schema in its `outputs`). No
/// Pipeline document writes it: it is refused with `RNL-DOCUMENT-FIELD-MISPLACED`, and a stream's
/// schema goes in `streams`.
pub const OUTPUT_TABLE_SCHEMAS_FIELD: &str = "stream_schemas";

/// Output fields that place the pipeline below the destination. Each is a string.
const OUTPUT_PLACEMENT_FIELDS: &[&str] = &["prefix", "table_prefix", "raw_path"];

/// Fields of an item of `streams` that say how the stream is written. The loader moves them to
/// the merged destination, keyed by the stream's name.
pub const STREAM_OUTPUT_FIELDS: &[&str] =
    &["schema", "write_mode", "date_partitioning", "schema_drift"];

/// The kind a Runnel document declares in its `kind` field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DocumentKind {
    Source,
    Destination,
    Pipeline,
}

/// The kind a parsed document declares, or `None` when it declares none or an unknown one.
pub fn document_kind(value: &Value) -> Option<DocumentKind> {
    match value.get("kind")?.as_str()? {
        "source" => Some(DocumentKind::Source),
        "destination" => Some(DocumentKind::Destination),
        "pipeline" => Some(DocumentKind::Pipeline),
        _ => None,
    }
}

/// The values a three-document set merges into, which the rest of the loader reads.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct MergedDocuments {
    pub(crate) pipeline: Value,
    pub(crate) destination: Value,
}

/// Checks the envelope and returns whether the document is a JSON object.
fn check_envelope(
    value: &Value,
    expected: DocumentKind,
    document: &'static str,
    errors: &mut Vec<Diagnostic>,
) -> bool {
    if !value.is_object() {
        errors.push(diagnostic(
            "RNL-DOCUMENT-KIND-INVALID",
            document,
            "",
            "Document must be a mapping that declares its kind.",
        ));
        return false;
    }
    if value.get("api_version").and_then(Value::as_str) != Some(API_VERSION) {
        errors.push(diagnostic(
            "RNL-DOCUMENT-VERSION-INVALID",
            document,
            "/api_version",
            "Document api_version must be runnel/v1.",
        ));
    }
    if document_kind(value) != Some(expected) {
        errors.push(diagnostic(
            "RNL-DOCUMENT-KIND-INVALID",
            document,
            "/kind",
            "Document kind is missing, unknown, or not the expected kind.",
        ));
    }
    true
}

/// The `output` block of a Pipeline document.
fn check_pipeline_output(pipeline: &Value, errors: &mut Vec<Diagnostic>) {
    // The Pipeline a companion reads is rebuilt from a stage and holds the key of its tool; only
    // that value takes `stream_schemas`. A document is checked with its stages removed.
    let derived = pipeline.get("transform").is_some() || pipeline.get("enrich").is_some();
    match pipeline.get("output") {
        None => {}
        Some(Value::Object(output)) => {
            for (key, value) in output {
                if OUTPUT_PLACEMENT_FIELDS.contains(&key.as_str()) {
                    if !value.is_string() {
                        errors.push(diagnostic(
                            "RNL-DOCUMENT-OUTPUT-PREFIX-INVALID",
                            "pipeline",
                            format!("/output/{key}"),
                            "Output prefix, table_prefix and raw_path must each be a string.",
                        ));
                    }
                    continue;
                }
                if OUTPUT_FIELDS.contains(&key.as_str())
                    || (derived && key == OUTPUT_TABLE_SCHEMAS_FIELD)
                {
                    continue;
                }
                errors.push(diagnostic(
                    "RNL-DOCUMENT-FIELD-MISPLACED",
                    "pipeline",
                    format!("/output/{}", pointer_segment(key)),
                    if key == OUTPUT_TABLE_SCHEMAS_FIELD {
                        "A stream's schema belongs in its item of streams, and the schema of the output table of a stage in the schema of that output of the stage."
                    } else if STREAM_SETTINGS_IN_OUTPUT.contains(&key.as_str()) {
                        "A stream's schema, write_mode and date_partitioning belong in its item of streams."
                    } else {
                        "output holds only pipeline-owned destination fields."
                    },
                ));
            }
        }
        Some(_) => errors.push(diagnostic(
            "RNL-DOCUMENT-FIELD-MISPLACED",
            "pipeline",
            "/output",
            "output must be a mapping of pipeline-owned destination fields.",
        )),
    }
}

/// The per-stream maps of the merged destination, which no document spells.
const STREAM_SETTINGS_IN_OUTPUT: &[&str] = &["stream_schemas", "stream_overrides"];

pub(crate) fn pointer_segment(key: &str) -> String {
    key.replace('~', "~0").replace('/', "~1")
}

/// The merged pipeline: the Pipeline document without its envelope, its links, its
/// `output` block and the output fields of each stream, plus the Source's `config`, `secrets`,
/// `budget_group` and `network` when present.
fn merged_pipeline(pipeline: &Value, source: &Value) -> Value {
    let mut merged: Map<String, Value> = pipeline.as_object().cloned().unwrap_or_default();
    for key in ["api_version", "kind", "source", "destination", "output"] {
        merged.remove(key);
    }
    for stream in merged
        .get_mut("streams")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
        .filter_map(Value::as_object_mut)
    {
        for key in STREAM_OUTPUT_FIELDS {
            stream.remove(*key);
        }
    }
    for key in SOURCE_FIELDS_IN_PIPELINE {
        if let Some(value) = source.get(*key) {
            merged.insert((*key).to_owned(), value.clone());
        }
    }
    Value::Object(merged)
}

/// The merged destination: the Destination document without its envelope, plus each field of
/// the Pipeline's `output` block, plus what each item of `streams` says about how it is
/// written: its `schema` under `stream_schemas`, and its `write_mode` and `date_partitioning`
/// under `stream_overrides`, both keyed by the stream's name.
fn merged_destination(destination: &Value, pipeline: &Value) -> Value {
    let mut merged: Map<String, Value> = destination.as_object().cloned().unwrap_or_default();
    for key in DESTINATION_ENVELOPE_FIELDS {
        merged.remove(*key);
    }
    if let Some(output) = pipeline.get("output").and_then(Value::as_object) {
        for (key, value) in output {
            merged.insert(key.clone(), value.clone());
        }
    }
    let mut schemas = Map::new();
    let mut overrides = Map::new();
    let mut drift = Map::new();
    for stream in pipeline
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let Some(name) = stream.get("name").and_then(Value::as_str) else {
            continue;
        };
        if let Some(schema) = stream.get("schema") {
            schemas.insert(name.to_owned(), schema.clone());
        }
        if let Some(policy) = stream.get(crate::schema_drift::POLICY_FIELD) {
            drift.insert(name.to_owned(), policy.clone());
        }
        let settings: Map<String, Value> = ["write_mode", "date_partitioning"]
            .into_iter()
            .filter_map(|key| Some((key.to_owned(), stream.get(key)?.clone())))
            .collect();
        if !settings.is_empty() {
            overrides.insert(name.to_owned(), Value::Object(settings));
        }
    }
    for (key, entries) in [
        ("stream_schemas", schemas),
        ("stream_overrides", overrides),
        ("stream_schema_drift", drift),
    ] {
        if entries.is_empty() {
            continue;
        }
        match merged.get_mut(key).and_then(Value::as_object_mut) {
            Some(existing) => existing.extend(entries),
            None => {
                merged.insert(key.to_owned(), Value::Object(entries));
            }
        }
    }
    Value::Object(merged)
}

/// Fields the `source` block of a Pipeline document may hold.
pub const SOURCE_BLOCK_FIELDS: &[&str] =
    &["manifest", "config", "secrets", "network", "budget_group"];

/// Fields the `destination` block of a Pipeline document may hold.
pub const DESTINATION_BLOCK_FIELDS: &[&str] = &["manifest", "config", "secrets"];

/// Names no value of `destination.config` or `destination.secrets` may take: the merged destination
/// writes the adapter under `type`, and an envelope name would be dropped from it.
const DESTINATION_RESERVED_VALUES: &[&str] = &["api_version", "kind", "id", "type"];

/// The kind of a retired document, `source` or `destination`, or `None` for any other.
pub(crate) fn retired_document_kind(value: &Value) -> Option<DocumentKind> {
    match document_kind(value)? {
        kind @ (DocumentKind::Source | DocumentKind::Destination) => Some(kind),
        DocumentKind::Pipeline => None,
    }
}

/// What every refusal of the retired three-document form says: what replaced it and the command
/// that writes the Pipeline.
const RETIRED_FORM: &str = "Source and Destination documents no longer exist: a Pipeline document holds the source's and the destination's values in its source and destination blocks and names each manifest by id. Create the Pipeline with runnel pipeline create.";

/// The diagnostic for the retired three-document form, at `path`: a `kind: source` or
/// `kind: destination` document, or a Pipeline that links one by file name.
pub(crate) fn retired_form_diagnostic(path: &str) -> Diagnostic {
    diagnostic("RNL-DOCUMENT-KIND-RETIRED", "pipeline", path, RETIRED_FORM)
}

/// The two manifest ids a Pipeline with blocks names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BlockManifests {
    pub(crate) source: String,
    /// `None` for a Pipeline without a `destination` block, which only reads its source.
    pub(crate) destination: Option<String>,
}

/// Check a Pipeline document: the envelope, its fields, the `source` block, the `destination`
/// block when it has one, and the `output` block. Pure: it reads no file and resolves no manifest.
/// Returns the manifest ids when the shape is sound, and every error found otherwise.
pub(crate) fn check_pipeline_blocks(pipeline: &Value) -> Result<BlockManifests, Vec<Diagnostic>> {
    let mut errors = Vec::new();
    if !check_envelope(pipeline, DocumentKind::Pipeline, "pipeline", &mut errors) {
        return Err(errors);
    }
    reject_unknown_fields(
        pipeline,
        "pipeline",
        "",
        PIPELINE_DOCUMENT_FIELDS,
        &mut errors,
    );
    let source = check_block(pipeline, "source", SOURCE_BLOCK_FIELDS, &mut errors);
    // A Pipeline may have no destination block: `read`, `discover`, `check` and `dry-run` load it.
    let destination = match pipeline.get("destination") {
        None => Some(None),
        Some(_) => check_block(
            pipeline,
            "destination",
            DESTINATION_BLOCK_FIELDS,
            &mut errors,
        )
        .map(Some),
    };
    if let Some(destination) = pipeline
        .get("destination")
        .filter(|value| value.is_object())
    {
        check_destination_values(destination, &mut errors);
    }
    check_pipeline_output(pipeline, &mut errors);
    match (source, destination) {
        (Some(source), Some(destination)) if errors.is_empty() => Ok(BlockManifests {
            source,
            destination,
        }),
        _ => Err(errors),
    }
}

/// One block: it is a mapping of known fields, it names a manifest by a valid id, and each of
/// `config`, `secrets` and `network` is a mapping. Returns the manifest id.
fn check_block(
    pipeline: &Value,
    name: &'static str,
    known: &[&str],
    errors: &mut Vec<Diagnostic>,
) -> Option<String> {
    let path = format!("/{name}");
    let block = match pipeline.get(name) {
        Some(block) if block.is_object() => block,
        // A file name is the link of the retired three-document form.
        Some(Value::String(_)) => {
            errors.push(retired_form_diagnostic(&path));
            return None;
        }
        _ => {
            errors.push(diagnostic(
                "RNL-DOCUMENT-FIELD-MISPLACED",
                "pipeline",
                path,
                if name == "source" {
                    "source must be a mapping that names a manifest by id."
                } else {
                    "destination must be a mapping that names a manifest by id."
                },
            ));
            return None;
        }
    };
    if retired_document_kind(block).is_some() {
        errors.push(retired_form_diagnostic(&format!("{path}/kind")));
        return None;
    }
    reject_unknown_fields(block, "pipeline", &path, known, errors);
    for field in ["config", "secrets", "network"] {
        if known.contains(&field) && block.get(field).is_some_and(|value| !value.is_object()) {
            errors.push(diagnostic(
                "RNL-DOCUMENT-FIELD-MISPLACED",
                "pipeline",
                format!("{path}/{field}"),
                "config, secrets and network must each be a mapping.",
            ));
        }
    }
    let manifest = block
        .get("manifest")
        .and_then(Value::as_str)
        .filter(|id| valid_adapter_id(id));
    if manifest.is_none() {
        errors.push(diagnostic(
            "RNL-DOCUMENT-ID-INVALID",
            "pipeline",
            format!("{path}/manifest"),
            "Document id must be a lowercase identifier using letters, digits, hyphens, and underscores.",
        ));
    }
    manifest.map(str::to_owned)
}

/// The values of the `destination` block become the fields of the merged destination, so none may
/// take the name of a field the Pipeline owns, an envelope name or a name written in both maps.
fn check_destination_values(destination: &Value, errors: &mut Vec<Diagnostic>) {
    for map in ["config", "secrets"] {
        let Some(values) = destination.get(map).and_then(Value::as_object) else {
            continue;
        };
        for key in values.keys() {
            let owned = PIPELINE_OWNED_DESTINATION_FIELDS.contains(&key.as_str())
                || key == "streams"
                || DESTINATION_RESERVED_VALUES.contains(&key.as_str());
            let repeated = map == "secrets"
                && destination
                    .get("config")
                    .and_then(Value::as_object)
                    .is_some_and(|config| config.contains_key(key));
            if owned || repeated {
                errors.push(diagnostic(
                    "RNL-DOCUMENT-FIELD-MISPLACED",
                    "pipeline",
                    format!("/destination/{map}/{}", pointer_segment(key)),
                    if repeated {
                        "A destination value is written once: in config, or in secrets when it is a secret."
                    } else {
                        "This name belongs to the Pipeline (its output block and streams) or to the document envelope, not to a destination value."
                    },
                ));
            }
        }
    }
}

/// Merge a checked Pipeline with blocks into the two values the rest of the loader reads, the
/// values [`merge_documents`] builds from the equivalent three documents:
///
/// - the merged pipeline is the Pipeline without its envelope, `source`, `destination`, `output`
///   and stream output fields, plus `source.config`, `source.secrets`, `source.network` and
///   `source.budget_group`;
/// - the merged destination is `{type: <adapter>}` plus `destination.config` plus
///   `destination.secrets` (each secret at its own name), plus `output`, `stream_schemas` and
///   `stream_overrides`.
///
/// `destination_type` is the adapter the destination manifest names (its `connector`).
pub(crate) fn merge_pipeline_blocks(pipeline: &Value, destination_type: &str) -> MergedDocuments {
    let source = pipeline.get("source").cloned().unwrap_or(Value::Null);
    let mut destination = Map::new();
    destination.insert(
        "type".to_owned(),
        Value::String(destination_type.to_owned()),
    );
    for map in ["config", "secrets"] {
        let values = pipeline
            .get("destination")
            .and_then(|block| block.get(map))
            .and_then(Value::as_object)
            .into_iter()
            .flatten();
        for (key, value) in values {
            destination.insert(key.clone(), value.clone());
        }
    }
    MergedDocuments {
        pipeline: merged_pipeline(pipeline, &source),
        destination: merged_destination(&Value::Object(destination), pipeline),
    }
}

/// The names of the destination values a Pipeline with blocks writes under `secrets`.
pub(crate) fn destination_secret_names(pipeline: &Value) -> Vec<String> {
    pipeline
        .get("destination")
        .and_then(|block| block.get("secrets"))
        .and_then(Value::as_object)
        .map(|secrets| secrets.keys().cloned().collect())
        .unwrap_or_default()
}

/// Give `destination` the schemas its selected streams are written with by default. With one
/// schema for every stream it becomes `schema`; with several, and a destination that takes a
/// schema per stream, each stream gets its own entry in `stream_schemas`. Nothing changes when
/// the pipeline already declares `schema`, or when a stream is left with no schema at all:
/// the destination then reports the missing schema.
pub(crate) fn default_output_schemas(
    destination: &mut Value,
    names: &[&str],
    declared: &[Option<Value>],
    per_stream: bool,
) -> bool {
    if destination.get("schema").is_some() || names.is_empty() {
        return false;
    }
    let written = |name: &str| {
        destination
            .get("stream_schemas")
            .and_then(|schemas| schemas.get(name))
            .is_some()
    };
    let unique = names
        .iter()
        .collect::<std::collections::BTreeSet<_>>()
        .len()
        == names.len();
    let defaults: Vec<(&str, &Value)> = names
        .iter()
        .zip(declared)
        .filter(|(name, _)| !written(name))
        .filter_map(|(name, schema)| Some((*name, schema.as_ref()?)))
        .collect();
    let missing = names
        .iter()
        .zip(declared)
        .any(|(name, schema)| !written(name) && schema.is_none());
    if missing || !unique {
        return false;
    }
    let Some(object) = destination.as_object_mut() else {
        return false;
    };
    let one = defaults
        .first()
        .filter(|(_, first)| defaults.iter().all(|(_, schema)| schema == first))
        .map(|(_, schema)| (*schema).clone());
    if defaults.len() == names.len()
        && let Some(schema) = one
    {
        object.insert("schema".to_owned(), schema);
        return true;
    }
    if !per_stream {
        return false;
    }
    // Every selected stream has its own schema, so the destination-wide one is never written
    // with. The adapters still read one: the first selected stream's.
    let first = names
        .iter()
        .zip(declared)
        .next()
        .and_then(|(name, schema)| {
            object
                .get("stream_schemas")
                .and_then(|schemas| schemas.get(*name))
                .or(schema.as_ref())
                .cloned()
        });
    let Some(first) = first else {
        return false;
    };
    let entries: Vec<(String, Value)> = defaults
        .iter()
        .map(|(name, schema)| ((*name).to_owned(), (*schema).clone()))
        .collect();
    let schemas = object
        .entry("stream_schemas")
        .or_insert_with(|| Value::Object(Map::new()));
    let Some(schemas) = schemas.as_object_mut() else {
        return false;
    };
    schemas.extend(entries);
    object.insert("schema".to_owned(), first);
    true
}

/// Whether `id` is a valid Source or Destination document id: a lowercase identifier using
/// letters, digits, hyphens and underscores.
pub fn valid_document_id(id: &str) -> bool {
    valid_adapter_id(id)
}

/// Read a Runnel document file and parse it with the loader's parser.
pub fn read_document_value(
    path: &Path,
    document: &'static str,
) -> Result<Value, ValidationFailure> {
    let bytes = read_config_file(path, document)?;
    parse_document(&bytes, document, path).map_err(|error| ValidationFailure(vec![error]))
}

#[cfg(test)]
#[path = "../tests/unit/documents/tests.rs"]
mod tests;
