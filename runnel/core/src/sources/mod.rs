use std::collections::{BTreeMap, BTreeSet};
use std::sync::{PoisonError, RwLock};

use serde_json::Value;

use crate::Diagnostic;
use crate::secrets::SecretRef;

pub mod columns;
pub mod failure;
pub mod failure_class;
mod objects;
pub use objects::SourceObjectStore;

/// An opaque source-type selector written in `source.type` and recorded with every run.
///
/// The core defines only [`Self::API`], the built-in declarative HTTP API source that reads a
/// manifest; every other source family owns its selector string and registers it through
/// [`register`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SourceType(&'static str);

impl SourceType {
    /// A declarative HTTP API described by a manifest. Built in, and the default.
    pub const API: Self = Self("api");

    /// Wrap a static selector string owned by a source adapter. Registration still checks selector
    /// syntax.
    #[must_use]
    pub const fn new(selector: &'static str) -> Self {
        Self(selector)
    }

    /// The value written in `source.type` and recorded with every run.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        self.0
    }

    /// Whether `text` is syntactically valid as a source-type selector.
    #[must_use]
    pub fn is_valid_selector(text: &str) -> bool {
        valid_adapter_id(text)
    }

    /// The selector `text` names among the built-in [`Self::API`] source and the adapters
    /// registered in this process, or `None` for any other text.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        if text == Self::API.as_str() {
            return Some(Self::API);
        }
        registered(text).map(|adapter| Self(adapter.source_type()))
    }
}

impl std::fmt::Display for SourceType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl AsRef<str> for SourceType {
    fn as_ref(&self) -> &str {
        self.0
    }
}

/// Shared source-runtime inputs supplied by the fenced run coordinator.
/// Adapter implementations emit records only through `sink`; candidate cursor
/// state is returned in `ExecutionOutcome` and is committed by the destination
/// path only after publication succeeds.
pub struct SourceRunContext<'a> {
    /// Per-pipeline source configuration validated during project loading.
    /// Keeping it in the run context lets a registered stateless adapter serve
    /// concurrent pipelines without storing credentials or settings globally.
    pub config: &'a serde_json::Map<String, Value>,
    /// Secret references keyed by pipeline config field.
    /// This contains reference identifiers only, never resolved secret values.
    pub secret_references: &'a BTreeMap<String, SecretRef>,
    pub selected_streams: Vec<crate::execution::SelectedStreamDescriptor>,
    /// Adapter-owned, bounded compiled source-document payload. It carries
    /// family-specific query metadata from offline loading into this run; it
    /// must not contain resolved credentials or unbounded source data.
    pub adapter_plan: Option<&'a Value>,
    pub committed_cursor_states: BTreeMap<usize, Value>,
    pub limits: &'a crate::execution::Limits,
    pub mode: crate::execution::Mode,
    pub allow_incremental: bool,
    pub pins: &'a BTreeMap<String, String>,
    pub http: &'a mut dyn crate::execution::HttpPort,
    pub secrets: &'a mut dyn crate::execution::SecretPort,
    pub clock: &'a mut dyn crate::execution::Clock,
    pub sink: &'a mut dyn crate::execution::RecordSink,
    pub lease_supervisor: Option<&'a mut dyn crate::execution::LeaseSupervisor>,
    pub cancellation: Option<&'a dyn crate::execution::CancellationPort>,
}

/// Scope for one adapter change capture read, including its initial snapshot when needed.
pub struct CdcRead {
    #[cfg(feature = "otel")]
    _span: crate::telemetry::Phase,
}

impl CdcRead {
    pub fn start() -> Self {
        Self {
            #[cfg(feature = "otel")]
            _span: crate::telemetry::Phase::start("runnel.cdc.read"),
        }
    }
}

impl SourceRunContext<'_> {
    /// Record one admitted change. The adapter supplies a position timestamp when available.
    pub fn observe_cdc(
        &self,
        operation: Option<&str>,
        position_time: impl FnOnce() -> Option<chrono::DateTime<chrono::Utc>>,
    ) {
        #[cfg(feature = "otel")]
        if let Some(operation) = operation {
            crate::telemetry::cdc_record(operation, || {
                position_time().map(|time| {
                    self.clock
                        .now()
                        .signed_duration_since(time)
                        .to_std()
                        .unwrap_or_default()
                })
            });
        }
        #[cfg(not(feature = "otel"))]
        let _ = (operation, position_time);
    }
}

/// A source-family-neutral description of one stream in an adapter-owned
/// source document. The source-family adapter parses its native document and
/// returns these descriptors; project loading then uses them for selection,
/// discovery, destination compatibility, and state identity without treating
/// the document as an Airbyte manifest.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct SourceStreamDefinition {
    pub name: String,
    pub namespace: Option<String>,
    pub json_schema: Option<Value>,
    pub supported_sync_modes: Vec<crate::execution::SyncMode>,
    pub primary_key: Vec<Vec<String>>,
    pub cursor_field: Option<String>,
    pub cursor_kind: Option<SourceCursorKind>,
    /// Whether cursor state uses Runnel's partitioned checkpoint envelope.
    pub partitioned_cursor_state: bool,
}

/// Cursor value representation used by the common state-validation path.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceCursorKind {
    Datetime,
    Incrementing,
    /// An opaque token the family owns, committed as a `sync_token` state.
    SyncToken,
}

/// One source stream selected by the pipeline document.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct SelectedSourceStream {
    pub source_index: usize,
    pub sync_mode: crate::execution::SyncMode,
}

/// Parsed and validated source-document metadata supplied by a registered
/// source family. Stream ordering is stable and defines `source_index` in the
/// common execution and commit contracts.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct SourceDocumentPlan {
    pub streams: Vec<SourceStreamDefinition>,
    pub selected_streams: Vec<SelectedSourceStream>,
    /// Adapter-specific execution metadata produced while compiling the native
    /// source document. The common runtime transports it but never interprets it.
    pub adapter_plan: Value,
}

impl SourceDocumentPlan {
    /// Validate common invariants after family-specific parsing and before the
    /// loader exposes metadata to selection or destination validation.
    pub fn validate(&self) -> Result<(), Diagnostic> {
        const MAX_STREAMS: usize = 10_000;
        const MAX_ADAPTER_PLAN_BYTES: usize = 1024 * 1024;
        let adapter_plan_bytes = serde_json::to_vec(&self.adapter_plan).map_err(|_| {
            crate::diagnostic(
                "RNL-MANIFEST-PLAN-INVALID",
                "source",
                "/execution_plan",
                "Source type execution plan could not be encoded as JSON.",
            )
        })?;
        if adapter_plan_bytes.len() > MAX_ADAPTER_PLAN_BYTES {
            return Err(crate::diagnostic(
                "RNL-MANIFEST-PLAN-TOO-LARGE",
                "source",
                "/execution_plan",
                "Source type execution plan exceeds the 1 MiB limit.",
            ));
        }
        let dynamic_catalog = self
            .adapter_plan
            .get("dynamic_catalog")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if (!dynamic_catalog && self.streams.is_empty()) || self.streams.len() > MAX_STREAMS {
            return Err(crate::diagnostic(
                "RNL-MANIFEST-STREAMS-INVALID",
                "source",
                "/streams",
                "Source document must define between 1 and 10000 streams.",
            ));
        }
        let mut keys = BTreeSet::new();
        let mut total_schema_bytes = 0usize;
        for (index, stream) in self.streams.iter().enumerate() {
            let path = format!("/streams/{index}");
            if stream.name.trim().is_empty()
                || stream.name.len() > 256
                || stream.name.chars().any(char::is_control)
                || stream.namespace.as_ref().is_some_and(|namespace| {
                    namespace.len() > 256 || namespace.chars().any(char::is_control)
                })
            {
                return Err(crate::diagnostic(
                    "RNL-MANIFEST-STREAM-INVALID",
                    "source",
                    &path,
                    "Source stream identity is invalid.",
                ));
            }
            let key = serde_json::to_string(&(stream.namespace.as_deref(), &stream.name))
                .expect("stream identity is serializable");
            if !keys.insert(key) {
                return Err(crate::diagnostic(
                    "RNL-MANIFEST-STREAM-DUPLICATE",
                    "source",
                    &path,
                    "Source document contains a duplicate stream identity.",
                ));
            }
            if let Some(schema) = &stream.json_schema {
                if !schema.is_object() {
                    return Err(crate::diagnostic(
                        "RNL-MANIFEST-STREAM-SCHEMA-INVALID",
                        "source",
                        format!("{path}/json_schema"),
                        "Source stream schema must be a self-contained JSON Schema object.",
                    ));
                }
                let schema_bytes = serde_json::to_vec(schema).map_err(|_| {
                    crate::diagnostic(
                        "RNL-MANIFEST-STREAM-SCHEMA-INVALID",
                        "source",
                        format!("{path}/json_schema"),
                        "Source stream schema could not be encoded as JSON.",
                    )
                })?;
                total_schema_bytes = total_schema_bytes.saturating_add(schema_bytes.len());
                if schema_bytes.len() > 1024 * 1024 || total_schema_bytes > 16 * 1024 * 1024 {
                    return Err(crate::diagnostic(
                        "RNL-MANIFEST-STREAM-SCHEMA-TOO-LARGE",
                        "source",
                        format!("{path}/json_schema"),
                        "Source stream schemas exceed the family-neutral 16 MiB plan limit.",
                    ));
                }
                if jsonschema::validator_for(schema).is_err() {
                    return Err(crate::diagnostic(
                        "RNL-MANIFEST-STREAM-SCHEMA-INVALID",
                        "source",
                        format!("{path}/json_schema"),
                        "Source stream schema is invalid or contains unsupported references.",
                    ));
                }
            }
            if stream.supported_sync_modes.is_empty()
                || stream.supported_sync_modes.len() > 2
                || stream.supported_sync_modes.iter().any(|mode| {
                    stream
                        .supported_sync_modes
                        .iter()
                        .filter(|candidate| *candidate == mode)
                        .count()
                        > 1
                })
                || (stream.cursor_field.is_some() != stream.cursor_kind.is_some())
                || (stream.cursor_field.is_some()
                    != stream
                        .supported_sync_modes
                        .contains(&crate::execution::SyncMode::Incremental))
                || (stream.partitioned_cursor_state && stream.cursor_field.is_none())
                || stream.primary_key.iter().any(|path| {
                    path.is_empty()
                        || path.len() > 32
                        || path.iter().any(|field| {
                            field.is_empty()
                                || field.len() > 256
                                || field.chars().any(char::is_control)
                        })
                })
                || stream.cursor_field.as_ref().is_some_and(|field| {
                    field.is_empty() || field.len() > 256 || field.chars().any(char::is_control)
                })
            {
                return Err(crate::diagnostic(
                    "RNL-MANIFEST-STREAM-METADATA-INVALID",
                    "source",
                    &path,
                    "Source stream mode, cursor, or primary-key metadata is invalid.",
                ));
            }
        }
        let mut selected = BTreeSet::new();
        if !dynamic_catalog && self.selected_streams.is_empty() {
            return Err(crate::diagnostic(
                "RNL-MANIFEST-SELECTION-INVALID",
                "pipeline",
                "/streams",
                "Pipeline must select at least one supported source stream.",
            ));
        }
        for item in &self.selected_streams {
            let Some(stream) = self.streams.get(item.source_index) else {
                return Err(crate::diagnostic(
                    "RNL-MANIFEST-SELECTION-INVALID",
                    "pipeline",
                    "/streams",
                    "Pipeline selects a source stream that is not in the source document.",
                ));
            };
            if !selected.insert(item.source_index)
                || !stream.supported_sync_modes.contains(&item.sync_mode)
            {
                return Err(crate::diagnostic(
                    "RNL-MANIFEST-SELECTION-INVALID",
                    "pipeline",
                    "/streams",
                    "Pipeline selects a duplicate stream or unsupported sync mode.",
                ));
            }
        }
        Ok(())
    }
}

/// A source family that produces bounded records and candidate state through
/// the ports shared by the run coordinator.
pub trait SourceAdapter: Send + Sync {
    /// Stable project-manifest adapter ID.
    fn source_type(&self) -> &'static str;

    /// The `kind` of the manifest document this family reads. A Pipeline names a manifest by id,
    /// and the manifest's `kind` selects the adapter. It is the adapter ID unless a family names
    /// its document otherwise (the `view` type reads `kind: runnel-view`).
    fn document_kind(&self) -> &'static str {
        self.source_type()
    }

    /// Configuration schema exposed by native `spec`. Adapters that do not
    /// publish a static configuration schema fail this operation closed.
    fn specification(&self) -> Option<Value> {
        None
    }

    /// Parse the adapter's own source-document format into family-neutral
    /// stream metadata. The loader calls this only for a project that selected
    /// this registered adapter; the built-in Airbyte manifest continues to use
    /// its existing compiler. Implementations must reject unknown or malformed
    /// source-document fields with a safe diagnostic.
    fn compile_source_document(
        &self,
        _source_document: &Value,
        _pipeline: &Value,
    ) -> Result<SourceDocumentPlan, Diagnostic> {
        Err(crate::diagnostic(
            "RNL-MANIFEST-LOADING-UNSUPPORTED",
            "source",
            "",
            "Registered source type does not support its own source-document format.",
        ))
    }

    /// The key column of records that are committed rows of another output.
    /// Such a record already carries its control columns, so the sink writes it
    /// as it arrives instead of mapping it again: mapping would refuse those
    /// columns and replace the origin's row identity. A rewrite of that output
    /// can deliver a row again, so each stream of such a family must deduplicate
    /// on this column: its primary key is the column alone and its write mode is
    /// a deduplicating one. `None` (the default) means the records are mapped as
    /// usual, with no requirement.
    fn committed_record_key(&self) -> Option<&'static str> {
        None
    }

    /// Execute the selected source streams. Implementations must honor the
    /// supplied limits, cancellation, and lease supervisor, and leave all
    /// durable state changes to the shared destination commit path. Resolve only
    /// declared `secrets`; validate the fully resolved configuration
    /// with [`validate_resolved_configuration`] before the first source request.
    fn execute(
        &self,
        context: SourceRunContext<'_>,
    ) -> Result<crate::execution::ExecutionOutcome, crate::execution::ExecutionError>;
}

/// Shareable runtime handle used by adapter registries and composition roots.
pub type SharedSourceAdapter = std::sync::Arc<dyn SourceAdapter>;

/// Why source adapter registration was rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegistrationError {
    EmptyId,
    InvalidId,
    BuiltInId,
    /// The adapter names an empty manifest document kind.
    EmptyDocumentKind,
    /// An adapter is already registered for this selector with a different manifest document
    /// kind, so the two registrations are not the same adapter.
    ConflictingRegistration,
    /// Another registered adapter already reads this manifest document kind.
    DocumentKindTaken,
}

static REGISTRY: RwLock<BTreeMap<&'static str, SharedSourceAdapter>> = RwLock::new(BTreeMap::new());

/// Register a family source adapter in the process composition root.
/// Registering the same selector with the same document kind again is idempotent and returns
/// `Ok(false)`: the first adapter wins. A second adapter that reuses a selector with a different
/// document kind, or that reads a document kind another selector already reads, is an error.
///
/// # Errors
/// Rejects empty, malformed, and built-in adapter IDs, an empty document kind, a selector
/// registered with a different document kind, and a document kind another selector owns.
pub fn register(adapter: SharedSourceAdapter) -> Result<bool, RegistrationError> {
    let id = adapter.source_type();
    if id.is_empty() {
        return Err(RegistrationError::EmptyId);
    }
    if !valid_adapter_id(id) {
        return Err(RegistrationError::InvalidId);
    }
    if id == SourceType::API.as_str() {
        return Err(RegistrationError::BuiltInId);
    }
    let kind = adapter.document_kind();
    if kind.is_empty() {
        return Err(RegistrationError::EmptyDocumentKind);
    }
    let mut registry = REGISTRY.write().unwrap_or_else(PoisonError::into_inner);
    if let Some(existing) = registry.get(id) {
        return if existing.document_kind() == kind {
            Ok(false)
        } else {
            Err(RegistrationError::ConflictingRegistration)
        };
    }
    if registry.values().any(|other| other.document_kind() == kind) {
        return Err(RegistrationError::DocumentKindTaken);
    }
    registry.insert(id, adapter);
    Ok(true)
}

/// Every source selector currently registered in this process, in sorted order (excluding the
/// built-in [`SourceType::API`] source).
#[must_use]
pub fn registered_types() -> Vec<SourceType> {
    REGISTRY
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .keys()
        .copied()
        .map(SourceType)
        .collect()
}

pub(crate) fn registered(source_type: &str) -> Option<SharedSourceAdapter> {
    REGISTRY
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .get(source_type)
        .cloned()
}

pub(crate) fn compile_source_document(
    source_type: &str,
    source_document: &Value,
    pipeline: &Value,
) -> Result<SourceDocumentPlan, Diagnostic> {
    let Some(adapter) = registered(source_type) else {
        return Err(crate::diagnostic(
            "RNL-SOURCE-TYPE-UNSUPPORTED",
            "source",
            "/type",
            "Selected source type is not registered in this build.",
        ));
    };
    let plan = adapter.compile_source_document(source_document, pipeline)?;
    plan.validate()?;
    Ok(plan)
}

/// The source type whose manifest documents declare `kind`, among the registered families.
pub(crate) fn source_type_of_document_kind(kind: &str) -> Option<&'static str> {
    REGISTRY
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .values()
        .find(|adapter| adapter.document_kind() == kind)
        .map(|adapter| adapter.source_type())
}

pub(crate) fn supports(source_type: &str) -> bool {
    source_type == SourceType::API.as_str() || registered(source_type).is_some()
}

/// The committed-record key of a registered family, if it has one.
pub(crate) fn committed_record_key_of(source_type: &str) -> Option<&'static str> {
    registered(source_type)?.committed_record_key()
}

pub(crate) fn specification(source_type: &str) -> Result<Value, Diagnostic> {
    let Some(adapter) = registered(source_type) else {
        return Err(crate::diagnostic(
            "RNL-SOURCE-TYPE-UNSUPPORTED",
            "source",
            "/type",
            "Selected source type is not registered in this build.",
        ));
    };
    let Some(specification) = adapter.specification() else {
        return Err(crate::diagnostic(
            "RNL-MANIFEST-CONFIG-SCHEMA-MISSING",
            "source",
            "/spec",
            "Registered source type does not expose a config schema.",
        ));
    };
    let Some(schema) = specification
        .get("connection_specification")
        .filter(|schema| schema.is_object())
    else {
        return Err(crate::diagnostic(
            "RNL-MANIFEST-CONFIG-SCHEMA-INVALID",
            "source",
            "/spec/connection_specification",
            "Registered source type config schema must be a JSON object schema.",
        ));
    };
    if specification.get("type").and_then(Value::as_str) != Some("Spec")
        || jsonschema::validator_for(schema).is_err()
    {
        return Err(crate::diagnostic(
            "RNL-MANIFEST-CONFIG-SCHEMA-INVALID",
            "source",
            "/spec/connection_specification",
            "Registered source type configuration schema is invalid.",
        ));
    }
    Ok(specification)
}

/// Validate the family configuration in `pipeline.config` against the
/// registered adapter's published specification. Diagnostics expose only
/// schema paths, never the rejected values.
pub fn validate_configuration(
    source_type: &str,
    config: &Value,
    secret_reference_keys: &BTreeSet<String>,
) -> Vec<Diagnostic> {
    let specification = match specification(source_type) {
        Ok(specification) => specification,
        Err(error) => return vec![error],
    };
    let schema = specification
        .get("connection_specification")
        .expect("registered specification was validated");
    let mut public_schema = schema.clone();
    let mut supplied = config.clone();
    for key in secret_reference_keys {
        if let Some(config) = supplied.as_object_mut() {
            config
                .entry(key)
                .or_insert_with(|| Value::String("secret-reference".into()));
        }
        if let Some(property) = public_schema
            .get_mut("properties")
            .and_then(Value::as_object_mut)
            .and_then(|properties| properties.get_mut(key))
        {
            *property = serde_json::json!({"type":"string"});
        }
    }
    validate_configuration_against_schema(&public_schema, &supplied)
}

/// Validate a complete source configuration after an adapter has resolved its
/// secret references. Adapters should call this before making source requests;
/// diagnostics contain schema paths but never rejected values.
pub fn validate_resolved_configuration(source_type: &str, config: &Value) -> Vec<Diagnostic> {
    let specification = match specification(source_type) {
        Ok(specification) => specification,
        Err(error) => return vec![error],
    };
    let schema = specification
        .get("connection_specification")
        .expect("registered specification was validated");
    validate_configuration_against_schema(schema, config)
}

fn validate_configuration_against_schema(schema: &Value, config: &Value) -> Vec<Diagnostic> {
    let validator = match jsonschema::validator_for(schema) {
        Ok(validator) => validator,
        Err(_) => {
            return vec![crate::diagnostic(
                "RNL-MANIFEST-CONFIG-SCHEMA-INVALID",
                "source",
                "/spec/connection_specification",
                "Registered source type configuration schema is invalid.",
            )];
        }
    };
    validator
        .iter_errors(config)
        .take(64)
        .map(|error| {
            crate::diagnostic(
                "RNL-SOURCE-CONFIG-INVALID",
                "pipeline",
                format!("/config{}", error.instance_path()),
                "Pipeline source configuration does not match the schema of the selected source type.",
            )
        })
        .collect()
}

/// Dispatch one source operation through the selected registered adapter, or
/// through the built-in plan when its adapter ID is selected.
pub fn execute_selected(
    built_in: &dyn SourceAdapter,
    selected_id: &str,
    context: SourceRunContext<'_>,
) -> Result<crate::execution::ExecutionOutcome, crate::execution::ExecutionError> {
    if selected_id == built_in.source_type() {
        return built_in.execute(context);
    }
    registered(selected_id)
        .ok_or(crate::execution::ExecutionError::Configuration)?
        .execute(context)
}

pub(crate) fn valid_adapter_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
        })
        && id.as_bytes()[0].is_ascii_lowercase()
}

#[cfg(test)]
#[path = "../../tests/unit/sources/tests.rs"]
mod tests;
