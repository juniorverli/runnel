//! Loading a validated configuration: a Pipeline document with the Source and Destination
//! documents it links, the offline validation steps, plan compilation, and the retained
//! identities. [`load_pipeline`] is the one entry for a pipeline.
use crate::components::{graph_findings, validate_component_semantics};
use crate::diagnostics::{Diagnostic, ValidationFailure, diagnostic};
use crate::document::{
    parse_document, read_config_file, reject_unknown_fields, semantic_sha256, sha256,
};
use crate::overlay::{ManifestPolicy, OverlayMetadata};
use crate::validation::{cursor_identity, inspect_inline_secrets, validate_configs};
use crate::{commit, destinations, execution, manifest, mapping, sources};
use serde_json::{Map, Value, json};
#[path = "load/dynamic.rs"]
mod dynamic;
mod dynamic_report;
#[path = "load/file_landing.rs"]
mod file_landing;
#[path = "load/finalize.rs"]
mod finalize;
use finalize::build_stream_cursor_identities;
pub use finalize::{load_manifest_config_schema, read_pipeline_limits, read_stage_limits};
#[path = "load/destination_settings.rs"]
mod destination_settings;
#[path = "load/grpc_descriptors.rs"]
mod grpc_descriptors;
#[path = "load/http_dynamic.rs"]
mod http_dynamic;
#[path = "load/manifest_schemas.rs"]
mod manifest_schemas;
#[path = "load/mapping_value.rs"]
mod mapping_value;
mod normalized;
#[path = "load/object_destination.rs"]
pub(crate) mod object_destination;
mod pipeline_document;
#[path = "load/raw_folders.rs"]
mod raw_folders;
#[path = "load/schema_drift.rs"]
mod schema_drift;
#[path = "load/schema_files.rs"]
mod schema_files;
#[path = "load/source_documents.rs"]
mod source_documents;
#[path = "load/source_family.rs"]
mod source_family;
mod values;
pub use values::{ValueRole, check_config_keys_declared, check_config_schema_closed, check_values};
mod written;
use dynamic::*;
use http_dynamic::preflight_http_dynamic_documents;
use mapping_value::*;
pub use pipeline_document::{
    LoadPorts, LoadScope, ResolvedPipelineBlocks, load_pipeline, load_pipeline_for_source,
    load_pipeline_stream, load_pipeline_with_family, load_stage, read_pipeline_source,
    resolve_pipeline_blocks,
};
pub(crate) use schema_files::hydrate_json_file_schemas;
#[cfg(feature = "airbyte-import")]
pub(crate) use source_documents::expanded_for_support;
use source_documents::{
    Original, compile_failure_code, compile_failure_message, compile_failure_path,
    has_http_dynamic_streams, normalize_manifest_config, prepare_source_documents,
    read_source_documents, refuse_uncompilable,
};

/// Validated source execution state for roles that emit records instead of
/// publishing them. It deliberately carries no destination configuration.
pub struct SourceExecutionConfiguration {
    /// Policy of the load: strict, unless maintainer tooling scoped another.
    pub manifest_policy: ManifestPolicy,
    /// Adaptation actually applied to these source bytes, if any.
    pub applied_overlay: Option<OverlayMetadata>,
    pub plan: execution::ExecutionPlan,
    pub pipeline_id: String,
    pub resolver_secret_pins: BTreeMap<String, String>,
    pub resolver_report: execution::ExecutionReport,
    pub resolver_elapsed: Duration,
    /// The streams of the manifest left out: they reach a Custom component, fail a validation pass or do not compile.
    pub ignored_streams: crate::partial::IgnoredStreams,
}

impl SourceExecutionConfiguration {
    pub fn remaining_execution_limits(&self, limits: &execution::Limits) -> execution::Limits {
        let mut remaining = limits.clone();
        remaining.requests = remaining
            .requests
            .saturating_sub(self.resolver_report.requests);
        remaining.pages = remaining.pages.saturating_sub(self.resolver_report.pages);
        remaining.records = remaining
            .records
            .saturating_sub(self.resolver_report.records);
        remaining.total_bytes = remaining
            .total_bytes
            .saturating_sub(self.resolver_report.response_bytes);
        remaining.partitions = remaining
            .partitions
            .saturating_sub(self.resolver_report.partitions);
        remaining.retries = remaining
            .retries
            .saturating_sub(self.resolver_report.retries);
        remaining.elapsed = remaining.elapsed.saturating_sub(self.resolver_elapsed);
        remaining
    }
}

/// Compile a source manifest and pipeline in memory without requiring a
/// destination. This is the source-side contract used by protocol connectors;
/// their destination process owns publication separately.
pub fn load_source_execution(
    source_path: &Path,
    pipeline: Value,
) -> Result<SourceExecutionConfiguration, ValidationFailure> {
    let (original_source, source, manifest_policy, applied_overlay) =
        read_source_documents(source_path, &pipeline)?;
    if has_http_dynamic_streams(&source) {
        return Err(ValidationFailure(vec![diagnostic(
            "RNL-MANIFEST-DYNAMIC-RESOLUTION-REQUIRES-PORTS",
            "source",
            "/dynamic_streams",
            "HTTP dynamic streams require the port-aware source loader.",
        )]));
    }
    let mut loaded =
        compile_source_execution_documents(original_source, source, pipeline, None, None)?;
    loaded.manifest_policy = manifest_policy;
    loaded.applied_overlay = applied_overlay;
    Ok(loaded)
}

/// Port-aware source-only loader. Dynamic HTTP resolver requests use the same
/// bounded resolver compiler and discovery limits as Runnel's full loader.
pub fn load_source_execution_with_ports(
    source_path: &Path,
    pipeline: Value,
    http: &mut impl execution::HttpPort,
    secrets: &mut impl execution::SecretPort,
    clock: &mut impl execution::Clock,
    limits: &execution::Limits,
) -> Result<SourceExecutionConfiguration, ValidationFailure> {
    let (original_source, source, manifest_policy, applied_overlay) =
        read_source_documents(source_path, &pipeline)?;
    let mut loaded = load_source_execution_documents_with_ports(
        original_source,
        source,
        pipeline,
        http,
        secrets,
        clock,
        limits,
        false,
    )?;
    loaded.manifest_policy = manifest_policy;
    loaded.applied_overlay = applied_overlay;
    Ok(loaded)
}

/// Load source and pipeline documents for a source-only operation. The
/// source-only CLI path uses this to avoid requiring a destination that it
/// cannot publish to or mutate.
#[allow(clippy::too_many_arguments)]
pub fn load_source_execution_files_with_ports(
    source_path: &Path,
    pipeline_path: &Path,
    http: &mut impl execution::HttpPort,
    secrets: &mut impl execution::SecretPort,
    clock: &mut impl execution::Clock,
    limits: &execution::Limits,
) -> Result<SourceExecutionConfiguration, ValidationFailure> {
    load_source_execution_files(
        source_path,
        pipeline_path,
        http,
        secrets,
        clock,
        limits,
        false,
    )
}

/// Load a source-only read with a plan for the selected streams and their dependencies.
pub fn load_source_read_files_with_ports(
    source_path: &Path,
    pipeline_path: &Path,
    http: &mut impl execution::HttpPort,
    secrets: &mut impl execution::SecretPort,
    clock: &mut impl execution::Clock,
    limits: &execution::Limits,
) -> Result<SourceExecutionConfiguration, ValidationFailure> {
    load_source_execution_files(
        source_path,
        pipeline_path,
        http,
        secrets,
        clock,
        limits,
        true,
    )
}

/// [`load_source_read_files_with_ports`] for a merged pipeline held as a value, the one
/// [`read_pipeline_source`] gives: only the selected streams are compiled.
pub fn load_source_read_with_ports(
    source_path: &Path,
    pipeline: Value,
    http: &mut impl execution::HttpPort,
    secrets: &mut impl execution::SecretPort,
    clock: &mut impl execution::Clock,
    limits: &execution::Limits,
) -> Result<SourceExecutionConfiguration, ValidationFailure> {
    let (original_source, source, manifest_policy, applied_overlay) =
        read_source_documents(source_path, &pipeline)?;
    let mut loaded = load_source_execution_documents_with_ports(
        original_source,
        source,
        pipeline,
        http,
        secrets,
        clock,
        limits,
        true,
    )?;
    loaded.manifest_policy = manifest_policy;
    loaded.applied_overlay = applied_overlay;
    Ok(loaded)
}

fn load_source_execution_files(
    source_path: &Path,
    pipeline_path: &Path,
    http: &mut impl execution::HttpPort,
    secrets: &mut impl execution::SecretPort,
    clock: &mut impl execution::Clock,
    limits: &execution::Limits,
    selected_only: bool,
) -> Result<SourceExecutionConfiguration, ValidationFailure> {
    let pipeline_bytes = read_config_file(pipeline_path, "pipeline")?;
    let pipeline = parse_document(&pipeline_bytes, "pipeline", pipeline_path)
        .map_err(|error| ValidationFailure(vec![error]))?;
    let (original_source, source, manifest_policy, applied_overlay) =
        read_source_documents(source_path, &pipeline)?;
    let mut loaded = load_source_execution_documents_with_ports(
        original_source,
        source,
        pipeline,
        http,
        secrets,
        clock,
        limits,
        selected_only,
    )?;
    loaded.manifest_policy = manifest_policy;
    loaded.applied_overlay = applied_overlay;
    Ok(loaded)
}

#[allow(clippy::too_many_arguments)]
fn load_source_execution_documents_with_ports(
    original_source: Original,
    mut source: Value,
    pipeline: Value,
    http: &mut impl execution::HttpPort,
    secrets: &mut impl execution::SecretPort,
    clock: &mut impl execution::Clock,
    limits: &execution::Limits,
    selected_only: bool,
) -> Result<SourceExecutionConfiguration, ValidationFailure> {
    if !has_http_dynamic_streams(&source) {
        return compile_source_execution_documents(
            original_source,
            source,
            pipeline,
            None,
            selected_only.then_some(&[]),
        );
    }
    let mut normalized_pipeline = pipeline.clone();
    normalize_manifest_config(&source, &mut normalized_pipeline)?;
    let config = normalized_pipeline
        .get("config")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let secret_references: BTreeSet<String> = pipeline
        .get("secrets")
        .and_then(Value::as_object)
        .map(crate::secret_paths::key_set_of)
        .unwrap_or_default();
    expand_conditional_streams(&mut source, &config, &secret_references)?;
    let (preflight, probes) = http_dynamic::prepare_source_only_http_preflight(&source, &pipeline)?;
    // Compile the complete offline envelope, including selected dynamic names,
    // before the resolver can access the network.
    let preflight = compile_source_execution_documents(
        original_source.clone(),
        preflight,
        pipeline.clone(),
        None,
        selected_only.then_some(probes.as_slice()),
    )?;
    preflight
        .plan
        .check_all_transport_support(http)
        .map_err(|_| {
            ValidationFailure(vec![diagnostic(
                "RNL-MANIFEST-COMPONENT-UNSUPPORTED",
                "source",
                "/dynamic_streams",
                "The HTTP transport cannot honor the compiled requester's transport settings.",
            )])
        })?;
    let resolved = http_dynamic::resolve_source_dynamic_streams(
        &source,
        &pipeline,
        &secret_references,
        http,
        secrets,
        clock,
        limits,
    )?;
    expand_dynamic_streams_with_http_results(
        &mut source,
        &config,
        &secret_references,
        Some(&resolved.streams),
    )?;
    let mut loaded = compile_source_execution_documents(
        original_source,
        source,
        pipeline,
        None,
        selected_only.then_some(&[]),
    )?;
    loaded.resolver_secret_pins = resolved.secret_pins;
    loaded.resolver_report = resolved.report;
    loaded.resolver_elapsed = resolved.elapsed;
    Ok(loaded)
}

fn compile_source_execution_documents(
    original_source: Original,
    mut source: Value,
    mut pipeline: Value,
    http_results: Option<&std::collections::BTreeMap<usize, Vec<Value>>>,
    selected_probes: Option<&[crate::StreamDescriptor]>,
) -> Result<SourceExecutionConfiguration, ValidationFailure> {
    let ignored_streams = crate::partial::IgnoredStreams::new(original_source.ignored.clone());
    crate::partial::check_selection(&ignored_streams, &pipeline)?;
    normalize_manifest_config(&source, &mut pipeline)?;
    let config = pipeline
        .get("config")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let secret_references: BTreeSet<String> = pipeline
        .get("secrets")
        .and_then(Value::as_object)
        .map(crate::secret_paths::key_set_of)
        .unwrap_or_default();
    expand_dynamic_streams_with_http_results(
        &mut source,
        &config,
        &secret_references,
        http_results,
    )?;
    // An explicit selection gets the same checks as `validate` and `run`
    // (undeclared, duplicate, incompatible sync mode); an empty one selects
    // every declared stream in full refresh.
    if let Some(selections) = pipeline
        .get("streams")
        .and_then(Value::as_array)
        .filter(|selections| !selections.is_empty())
    {
        let mut errors = Vec::new();
        crate::validation::validate_stream_selections(&source, Some(selections), &mut errors);
        if !errors.is_empty() {
            return Err(ValidationFailure(errors));
        }
    }
    if pipeline
        .get("streams")
        .and_then(Value::as_array)
        .is_none_or(Vec::is_empty)
    {
        let streams = source
            .get("streams")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                ValidationFailure(vec![diagnostic(
                    "RNL-STREAM-SELECTION-REQUIRED",
                    "pipeline",
                    "/streams",
                    "Source execution could not resolve any streams to select.",
                )])
            })?;
        pipeline["streams"] = Value::Array(
            streams
                .iter()
                .filter_map(|stream| {
                    let name = stream.get("name")?.as_str()?;
                    let mut selection = serde_json::Map::new();
                    selection.insert("name".into(), Value::String(name.to_owned()));
                    let sync_mode = if stream.get("streaming").is_some() {
                        "incremental"
                    } else {
                        "full_refresh"
                    };
                    selection.insert("sync_mode".into(), Value::String(sync_mode.into()));
                    if let Some(namespace) =
                        stream.get("namespace").filter(|value| value.is_string())
                    {
                        selection.insert("namespace".into(), namespace.clone());
                    }
                    Some(Value::Object(selection))
                })
                .collect(),
        );
    }
    if let Some(message) = crate::adapters::source_not_compiled() {
        return Err(ValidationFailure(vec![
            crate::adapters::not_compiled_diagnostic("source", "", message),
        ]));
    }
    let mut errors = graph_findings(&source).map_err(|error| ValidationFailure(vec![error]))?;
    inspect_inline_secrets(&source, "source", "", &mut errors);
    errors.extend(crate::validation::spec_secret_diagnostics(&source, &config));
    validate_component_semantics(&source, "", &secret_references, &config, &mut errors);
    manifest::audit(&source, "", &config, &secret_references)
        .err()
        .into_iter()
        .for_each(|error| errors.push(error));
    crate::validation::validate_source_identity(&pipeline, &mut errors);
    crate::interval::validate_interval_seconds(&pipeline, &mut errors);
    crate::maintenance::validate_maintenance(&pipeline, &mut errors);
    if !errors.is_empty() {
        return Err(ValidationFailure(errors));
    }
    let (ignored_streams, compiled) = if selected_probes.is_some() {
        (ignored_streams, None)
    } else {
        refuse_uncompilable(&mut source, &pipeline, ignored_streams)?
    };
    if selected_probes.is_none() {
        let selections = pipeline
            .get("streams")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        cursor_identity(&source, &selections)
            .and_then(|digest| crate::validation::bind_source_identity(&pipeline, digest))
            .map_err(|error| ValidationFailure(vec![error]))?;
        semantic_sha256(&source).map_err(|error| ValidationFailure(vec![error]))?;
    }
    let manifest_version = original_source
        .get("version")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            ValidationFailure(vec![diagnostic(
                "RNL-SOURCE-VERSION-INVALID",
                "source",
                "/version",
                "Source manifest version must be a string.",
            )])
        })?;
    let pipeline_id = pipeline
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.trim().is_empty())
        .ok_or_else(|| {
            ValidationFailure(vec![diagnostic(
                "RNL-PIPELINE-ID-REQUIRED",
                "pipeline",
                "/id",
                "Source execution requires a stable pipeline identity.",
            )])
        })?
        .to_owned();
    let mut failed_stream = None;
    let native = crate::native_manifest::is_native(&original_source);
    let mut plan = if let Some(probes) = selected_probes {
        execution::compile_selected(
            &source,
            &pipeline,
            None,
            None,
            &mut failed_stream,
            probes,
            native,
        )
    } else {
        execution::compile_audited(
            &source,
            &pipeline,
            None,
            None,
            &mut failed_stream,
            compiled,
            native,
        )
    }
    .map_err(|error| {
        ValidationFailure(vec![diagnostic(
            compile_failure_code(&error),
            "source",
            compile_failure_path(failed_stream),
            compile_failure_message(&error),
        )])
    })?;
    let cursor_identities =
        build_stream_cursor_identities(&source, &pipeline, &plan, manifest_version)?;
    plan.set_interval_policy(&pipeline);
    plan.set_source_identity_bound(pipeline.get("source_identity").is_some());
    plan.set_stream_cursor_identities(cursor_identities);
    Ok(SourceExecutionConfiguration {
        manifest_policy: ManifestPolicy::Strict,
        applied_overlay: None,
        plan,
        pipeline_id,
        resolver_secret_pins: BTreeMap::new(),
        resolver_report: execution::ExecutionReport::default(),
        resolver_elapsed: Duration::ZERO,
        ignored_streams,
    })
}

use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Clone, Debug, serde::Serialize)]
pub struct ValidationReport {
    /// Policy of the load: strict, unless maintainer tooling scoped another.
    pub manifest_policy: ManifestPolicy,
    /// Adaptation actually applied to these source bytes, if any.
    pub applied_overlay: Option<OverlayMetadata>,
    pub source_type: String,
    /// Whether the source declared any dynamic streams before offline expansion.
    #[serde(skip)]
    pub dynamic_source_origin: bool,
    pub source_sha256: String,
    pub source_semantic_sha256: String,
    pub pipeline_sha256: String,
    pub pipeline_semantic_sha256: String,
    pub destination_sha256: String,
    pub destination_semantic_sha256: String,
    pub cursor_definition_sha256: String,
    pub selected_streams: usize,
    /// The streams of the manifest left out (a Custom component, a validation or a compile
    /// failure): how many, and each one's name, cause class, the diagnostic code of its first
    /// error, and where it is.
    pub ignored_streams: crate::partial::IgnoredStreams,
}

/// How often a run commits its output and cursor. `Run` commits once when the
/// whole run succeeds; `Window` also commits at the end of each completed
/// datetime window, for destinations that declare the capability.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CommitGranularity {
    #[default]
    Run,
    Window,
}

impl CommitGranularity {
    pub fn from_pipeline(pipeline: &Value) -> Self {
        match pipeline.get("commit_granularity").and_then(Value::as_str) {
            Some("window") => Self::Window,
            _ => Self::Run,
        }
    }
}

/// Retains original bytes and identities separately from the executable plan.
pub struct ValidatedConfiguration {
    pub report: ValidationReport,
    pub plan: execution::ExecutionPlan,
    pub pipeline_id: String,
    pub source_bytes: Vec<u8>,
    pub pipeline_bytes: Vec<u8>,
    pub destination_bytes: Vec<u8>,
    pub output_identity: mapping::OutputIdentity,
    pub destination_type: String,
    pub commit_granularity: CommitGranularity,
    /// The type the Source document selects.
    pub source_type: String,
    /// Validated configuration of a registered (non-GCS) destination, opaque to
    /// the core and read back by the adapter that registered it.
    pub external_destination: Option<std::sync::Arc<dyn destinations::LoadedDestination>>,
    /// The validated registered object adapter, retained for adapter-specific composition.
    /// This does not select the adapter-managed execution path.
    pub object_destination: Option<std::sync::Arc<dyn destinations::LoadedDestination>>,
    /// Secret versions accessed while resolving HTTP dynamic streams. Normal
    /// execution reuses these exact versions when it reads the source.
    pub resolver_secret_pins: BTreeMap<String, String>,
    /// Network and time consumed discovering HTTP-backed dynamic streams.
    pub resolver_report: execution::ExecutionReport,
    pub resolver_elapsed: Duration,
    /// The directory of the Pipeline document, for the files it names (a transform block's SQL).
    /// Only a registered source family's load sets it.
    pub pipeline_dir: Option<PathBuf>,
    /// The Pipeline's `config` after the manifest's `config_normalization` ran, as the
    /// config check and the run see it. It holds no secret value: a secret is a reference in the
    /// Pipeline's `secrets`, and a config value the schema marks secret is refused at load.
    /// `Null` for a load that normalizes nothing.
    pub normalized_config: Value,
}

impl ValidatedConfiguration {
    /// Limits left for ordinary stream reads after dynamic discovery used the
    /// same invocation's request, page, record, byte, retry and time budgets.
    pub fn remaining_execution_limits(&self, limits: &execution::Limits) -> execution::Limits {
        let mut remaining = limits.clone();
        remaining.requests = remaining
            .requests
            .saturating_sub(self.resolver_report.requests);
        remaining.pages = remaining.pages.saturating_sub(self.resolver_report.pages);
        remaining.records = remaining
            .records
            .saturating_sub(self.resolver_report.records);
        remaining.total_bytes = remaining
            .total_bytes
            .saturating_sub(self.resolver_report.response_bytes);
        remaining.partitions = remaining
            .partitions
            .saturating_sub(self.resolver_report.partitions);
        remaining.retries = remaining
            .retries
            .saturating_sub(self.resolver_report.retries);
        remaining.elapsed = remaining.elapsed.saturating_sub(self.resolver_elapsed);
        remaining
    }

    pub fn validate_append_identity(
        &self,
        existing: &mapping::OutputIdentity,
    ) -> Result<(), ValidationFailure> {
        if &self.output_identity == existing {
            Ok(())
        } else {
            Err(ValidationFailure(vec![diagnostic(
                "RNL-APPEND-IDENTITY-MISMATCH",
                "destination",
                "/schema",
                "Append requires byte-identical canonical output-schema and format identities.",
            )]))
        }
    }
}

/// The loader over the manifest and the merged pipeline and destination values, already read.
fn load_merged_documents(
    source_bytes: Vec<u8>,
    source_path: &Path,
    pipeline_bytes: Vec<u8>,
    pipeline_path: &Path,
    destination_bytes: Vec<u8>,
    destination_path: &Path,
    selected_only: bool,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let pipeline = parse_document(&pipeline_bytes, "pipeline", pipeline_path)
        .map_err(|error| ValidationFailure(vec![error]))?;
    let manifest_policy = ManifestPolicy::active();
    let (original_source, source, _) =
        prepare_source_documents(&source_bytes, source_path, manifest_policy, &pipeline)?;
    let dynamic_origin = has_dynamic_origin(&source);
    if source
        .get("dynamic_streams")
        .and_then(Value::as_array)
        .is_some_and(|items| {
            items.iter().any(|dynamic| {
                dynamic
                    .pointer("/components_resolver/type")
                    .and_then(Value::as_str)
                    == Some("HttpComponentsResolver")
            })
        })
    {
        let mut loaded = preflight_http_dynamic_documents(
            source_bytes,
            pipeline_bytes,
            destination_bytes,
            original_source,
            source,
            pipeline,
            source_path,
            pipeline_path,
            destination_path,
            dynamic_origin,
            selected_only,
        )?;
        loaded.plan.set_requires_dynamic_resolution(true);
        return Ok(loaded);
    }
    load_resolved_documents(
        source_bytes,
        pipeline_bytes,
        destination_bytes,
        original_source,
        source,
        source_path,
        pipeline_path,
        destination_path,
        true,
        dynamic_origin,
        selected_only.then_some(&[]),
    )
}

/// Remember the prepared source's dynamic declarations before expansion can erase them.
fn has_dynamic_origin(source: &Value) -> bool {
    source
        .get("dynamic_streams")
        .is_some_and(|value| !value.as_array().is_some_and(Vec::is_empty))
}

/// Load a source whose dynamic streams include HTTP component resolvers.
/// Offline configuration validation completes before the resolver transport is
/// called; the resolved source is then validated and compiled a second time.
#[allow(clippy::too_many_arguments)]
fn load_resolved_documents(
    source_bytes: Vec<u8>,
    pipeline_bytes: Vec<u8>,
    destination_bytes: Vec<u8>,
    original_source: Original,
    mut source: Value,
    source_path: &Path,
    pipeline_path: &Path,
    destination_path: &Path,
    resolved: bool,
    dynamic_origin: bool,
    selected_probes: Option<&[crate::StreamDescriptor]>,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    hydrate_json_file_schemas(&mut source, source_path)?;
    let mut pipeline = parse_document(&pipeline_bytes, "pipeline", pipeline_path)
        .map_err(|error| ValidationFailure(vec![error]))?;
    let manifest_policy = ManifestPolicy::active();
    let ignored_streams = crate::partial::IgnoredStreams::new(original_source.ignored.clone());
    crate::partial::check_selection(&ignored_streams, &pipeline)?;
    normalize_manifest_config(&source, &mut pipeline)?;
    let secret_references: BTreeSet<String> = pipeline
        .get("secrets")
        .and_then(Value::as_object)
        .map(crate::secret_paths::key_set_of)
        .unwrap_or_default();
    let config = pipeline
        .get("config")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    expand_dynamic_streams(&mut source, &config, &secret_references)?;
    let mut destination =
        destination_settings::parse_destination(&destination_bytes, destination_path)?;
    // The drift policy is the pipeline's, not the destination's: no adapter reads or hashes it.
    let drift_settings = schema_drift::take(&mut destination);
    let destination_bytes = if drift_settings.is_empty() {
        destination_bytes
    } else {
        serde_json::to_vec(&destination).expect("a JSON value serializes")
    };
    // A stream the pipeline gives no schema is written with the manifest's schema of it. The
    // loaded destination carries those schemas, so every reader of it sees what is written.
    let destination_bytes = if manifest_schemas::apply_manifest_schemas(
        &source,
        &pipeline,
        &mut destination,
        resolved,
    )? {
        serde_json::to_vec(&destination).expect("a JSON value serializes")
    } else {
        destination_bytes
    };
    let destination = destination;
    let mut errors = Vec::new();
    // Every source is declarative, so a build without that adapter rejects
    // every configuration, before any effect.
    if let Some(message) = crate::adapters::source_not_compiled() {
        errors.push(crate::adapters::not_compiled_diagnostic(
            "source", "", message,
        ));
    }
    errors.extend(graph_findings(&source).map_err(|error| ValidationFailure(vec![error]))?);
    inspect_inline_secrets(&source, "source", "", &mut errors);
    inspect_inline_secrets(&pipeline, "pipeline", "", &mut errors);
    inspect_inline_secrets(&destination, "destination", "", &mut errors);
    validate_component_semantics(&source, "", &secret_references, &config, &mut errors);
    if let Err(error) = manifest::audit(
        &source,
        "",
        pipeline
            .get("config")
            .and_then(Value::as_object)
            .unwrap_or(&Map::new()),
        &secret_references,
    ) {
        errors.push(error);
    }
    errors.extend(dynamic_report::explain_missing_instances(
        validate_configs(&source, &pipeline, &destination),
        dynamic_origin,
    ));
    if !errors.is_empty() {
        return Err(ValidationFailure(errors));
    }
    let (ignored_streams, compiled) = if selected_probes.is_some() {
        (ignored_streams, None)
    } else {
        refuse_uncompilable(&mut source, &pipeline, ignored_streams)?
    };
    let selected = pipeline
        .get("streams")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let cursor_hash = cursor_identity(&source, &selected)
        .and_then(|digest| crate::validation::bind_source_identity(&pipeline, digest))
        .map_err(|error| ValidationFailure(vec![error]))?;
    // File-backed schemas participate in semantic identity after hydration,
    // while the exact input digest continues to identify the manifest bytes.
    let source_semantic_hash =
        semantic_sha256(&source).map_err(|error| ValidationFailure(vec![error]))?;
    let manifest_version = original_source
        .get("version")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            ValidationFailure(vec![diagnostic(
                "RNL-SOURCE-VERSION-INVALID",
                "source",
                "/version",
                "Source manifest version must be a string.",
            )])
        })?
        .to_owned();
    let destination_type = destination
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let (
        mapper,
        mut output_identity,
        mut destination_config,
        external_destination,
        object_destination,
    ) = object_destination::load_destination(&destination_type, &destination)?;
    if let Some(config) = destination_config.as_mut() {
        object_destination::bind_stream_overrides(&source, &destination, config, resolved)?;
    }
    let manifest_bucket = destination_config
        .as_ref()
        .map(|config| config.bucket.clone())
        .unwrap_or_default();
    let pipeline_id = pipeline
        .get("id")
        .and_then(Value::as_str)
        .expect("validated pipeline id exists")
        .to_owned();
    let mut failed_stream = None;
    let native = crate::native_manifest::is_native(&original_source);
    let mut plan = if let Some(probes) = selected_probes {
        execution::compile_selected(
            &source,
            &pipeline,
            mapper,
            destination_config,
            &mut failed_stream,
            probes,
            native,
        )
    } else {
        execution::compile_audited(
            &source,
            &pipeline,
            mapper,
            destination_config,
            &mut failed_stream,
            compiled,
            native,
        )
    }
    .map_err(|error| {
        ValidationFailure(vec![diagnostic(
            compile_failure_code(&error),
            "source",
            compile_failure_path(failed_stream),
            compile_failure_message(&error),
        )])
    })?;
    schema_drift::bind(
        &mut plan,
        &schema_drift::names_of(&source),
        &pipeline,
        &destination_type,
        &drift_settings,
    )?;
    if external_destination.is_none() {
        object_destination::validate_partition_plan(&plan)?;
        let file_selections = file_landing::file_selections(&source, &pipeline)?;
        let file_streams = file_landing::file_output_forms(&file_selections, &pipeline)?;
        object_destination::attach_stream_schemas(
            &mut plan,
            &destination,
            resolved,
            &file_streams,
        )?;
        file_landing::attach_file_landing(
            &mut plan,
            &crate::raw_names::raw_path_of(&destination, &pipeline_id),
            &pipeline,
            file_selections,
        )?;
        plan.bind_partition_composition(&source, &pipeline, dynamic_origin).map_err(|_| {
            ValidationFailure(vec![diagnostic(
                "RNL-DESTINATION-DATE-PARTITIONING-INVALID", "destination", "/date_partitioning",
                "Partition composition requires deterministic record-only mappings and transformations with a resolved source schema.",
            )])
        })?;
        if plan.selected_stream_descriptors().len() == 1
            && let Some(identity) = plan.output_identity()
        {
            output_identity = identity;
        }
        plan.name_stream_dirs();
        object_destination::set_continuation(&mut plan, &destination)?;
    }
    plan.attach_partition_retry(&pipeline)?;
    plan.attach_quality(&source, &pipeline)?;
    finalize::finalize_validated_configuration(
        plan,
        finalize::FinalizeInputs {
            source: &source,
            pipeline: &pipeline,
            destination: &destination,
            source_bytes,
            pipeline_bytes,
            destination_bytes,
            source_semantic_hash,
            cursor_hash,
            manifest_version,
            manifest_policy,
            dynamic_origin,
            destination_type,
            manifest_bucket,
            pipeline_id,
            output_identity,
            external_destination,
            object_destination,
            selected_streams_count: selected.len(),
            ignored_streams,
        },
    )
}

#[cfg(test)]
#[path = "../tests/unit/load/tests.rs"]
mod tests;
