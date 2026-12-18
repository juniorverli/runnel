use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

use crate::diagnostics::{ValidationFailure, diagnostic};
use crate::document::{parse_document, read_config_file, semantic_sha256, sha256};
use crate::overlay::ManifestPolicy;
use crate::{commit, destinations, execution, manifest, overlay, sources};

use super::{CommitGranularity, ValidatedConfiguration, ValidationReport};

/// The `limits` block of the pipeline a run will load: read before loading, because loading
/// may already read the source (dynamic streams). A document that cannot be read or parsed
/// gives no limits here; loading then reports why.
pub fn read_pipeline_limits(pipeline: Option<&Path>) -> execution::PipelineLimits {
    pipeline
        .and_then(|path| {
            let bytes = read_config_file(path, "pipeline").ok()?;
            parse_document(&bytes, "pipeline", path).ok()
        })
        .map(|pipeline| execution::PipelineLimits::from_pipeline(&pipeline))
        .unwrap_or_default()
}

/// The limits a stage of `tool` runs within, read before loading as [`read_pipeline_limits`] is.
///
/// A Pipeline that holds the old single block gives its own `limits`. A Pipeline that holds a
/// map of stages gives a Runnel Transform stage its `limits` key and a Runnel Enrich stage none: the raw
/// Pipeline's limits bound the extraction, never a stage (the run caps of a Runnel Enrich stage are in its
/// block).
pub fn read_stage_limits(
    pipeline: Option<&Path>,
    tool: crate::transform::Tool,
    stage: Option<&str>,
) -> execution::PipelineLimits {
    let Some(document) = pipeline.and_then(|path| {
        let bytes = read_config_file(path, "pipeline").ok()?;
        parse_document(&bytes, "pipeline", path).ok()
    }) else {
        return execution::PipelineLimits::default();
    };
    match crate::transform::select(&document, tool, stage) {
        Ok(entry) if entry.form == crate::transform::Form::Mapped => {
            let limits = entry
                .value
                .get("limits")
                .filter(|_| tool == crate::transform::Tool::Transform);
            execution::PipelineLimits::from_pipeline(&serde_json::json!({"limits": limits}))
        }
        _ => execution::PipelineLimits::from_pipeline(&document),
    }
}

/// The `config_schema` a manifest declares: the JSON Schema of the values a Source supplies in
/// `config`. A document that is not a Runnel manifest is refused. This operation is local-only and does not require a pipeline, destination, secrets,
/// or source execution.
pub fn load_manifest_config_schema(path: &Path) -> Result<Value, ValidationFailure> {
    let bytes = read_config_file(path, "source")?;
    let mut source =
        parse_document(&bytes, "source", path).map_err(|error| ValidationFailure(vec![error]))?;
    crate::adapters::require_runnel_manifest(&source)
        .map_err(|error| ValidationFailure(vec![error]))?;
    if crate::native_manifest::is_native(&source) {
        source = crate::native_manifest::lower(&source)?;
    }
    manifest::infer_root_type(&mut source);
    if source.get("type").and_then(Value::as_str) != Some("ManifestSource") {
        return Err(ValidationFailure(vec![diagnostic(
            "RNL-MANIFEST-CONFIG-SCHEMA-INVALID",
            "source",
            "/type",
            "A config schema requires a ManifestSource manifest.",
        )]));
    }
    let Some(spec) = source.get("spec") else {
        return Err(ValidationFailure(vec![diagnostic(
            "RNL-MANIFEST-CONFIG-SCHEMA-MISSING",
            "source",
            "/spec",
            "Manifest does not declare a config schema.",
        )]));
    };
    match spec.get("connection_specification") {
        Some(schema)
            if spec.get("type").and_then(Value::as_str) == Some("Spec")
                && schema.is_object()
                && jsonschema::validator_for(schema).is_ok() =>
        {
            Ok(schema.clone())
        }
        _ => Err(ValidationFailure(vec![diagnostic(
            "RNL-MANIFEST-CONFIG-SCHEMA-INVALID",
            "source",
            "/spec",
            "Manifest config schema is malformed or unsupported.",
        )])),
    }
}

pub(super) struct FinalizeInputs<'a> {
    pub(super) source: &'a Value,
    pub(super) pipeline: &'a Value,
    pub(super) destination: &'a Value,
    pub(super) source_bytes: Vec<u8>,
    pub(super) pipeline_bytes: Vec<u8>,
    pub(super) destination_bytes: Vec<u8>,
    pub(super) source_semantic_hash: String,
    pub(super) cursor_hash: String,
    pub(super) manifest_version: String,
    pub(super) manifest_policy: ManifestPolicy,
    pub(super) dynamic_origin: bool,
    pub(super) destination_type: String,
    pub(super) manifest_bucket: String,
    pub(super) pipeline_id: String,
    pub(super) output_identity: crate::mapping::OutputIdentity,
    pub(super) external_destination: Option<Arc<dyn destinations::LoadedDestination>>,
    pub(super) object_destination: Option<Arc<dyn destinations::LoadedDestination>>,
    pub(super) selected_streams_count: usize,
    pub(super) ignored_streams: crate::partial::IgnoredStreams,
}

pub(super) fn finalize_validated_configuration(
    mut plan: execution::ExecutionPlan,
    inputs: FinalizeInputs<'_>,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let FinalizeInputs {
        source,
        pipeline,
        destination,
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
        selected_streams_count,
        ignored_streams,
    } = inputs;

    if let Some(loaded) = &external_destination {
        let write_modes = plan
            .selected_stream_descriptors()
            .into_iter()
            .map(|stream| {
                loaded
                    .write_mode(stream.source_mode)
                    .map_err(|error| ValidationFailure(vec![error]))
            })
            .collect::<Result<Vec<_>, _>>()?;
        plan.set_destination_contract(output_identity.clone(), write_modes)
            .map_err(|_| ValidationFailure(vec![loaded.contract_mismatch()]))?;
    } else if let Some(config) = plan.destination() {
        let write_modes = plan
            .selected_stream_descriptors()
            .iter()
            .map(|stream| config.write_mode_of(stream.source_index))
            .collect();
        plan.set_destination_contract(output_identity.clone(), write_modes)
            .map_err(|_| {
                ValidationFailure(vec![diagnostic(
                    "RNL-DESTINATION-CONTRACT-INVALID",
                    "destination",
                    "/stream_overrides",
                    "Stream destination modes could not be compiled.",
                )])
            })?;
    }
    let selected_streams = plan.selected_stream_descriptors();
    let mut commit_granularity = CommitGranularity::from_pipeline(pipeline);
    if !pipeline
        .as_object()
        .is_some_and(|fields| fields.contains_key("commit_granularity"))
        && let [stream] = selected_streams.as_slice()
        && stream.source_mode == commit::SourceSyncMode::Incremental
        && plan.can_checkpoint(stream.source_index)
        && plan.selected_destination_write_modes() == [commit::WriteMode::Append]
        && destinations::capabilities(
            &destination_type,
            destinations::DestinationOperation::NativeRun,
        )
        .is_some_and(|capabilities| {
            capabilities.checkpoint == destinations::CheckpointBehavior::Independent
                && capabilities
                    .checkpoint_write_modes
                    .contains(&commit::WriteMode::Append)
        })
    {
        commit_granularity = CommitGranularity::Window;
    }
    if commit_granularity == CommitGranularity::Window
        && selected_streams
            .iter()
            .any(|stream| !plan.can_checkpoint(stream.source_index))
    {
        return Err(ValidationFailure(vec![diagnostic(
            "RNL-COMMIT-GRANULARITY-INVALID",
            "pipeline",
            "/commit_granularity",
            "commit_granularity window needs an unpartitioned stream with a stepped datetime cursor, or a per-partition datetime child with one unpartitioned, stepped datetime parent and incremental_dependency.",
        )]));
    }
    let cursor_identities =
        build_stream_cursor_identities(source, pipeline, &plan, &manifest_version)?;
    plan.set_interval_policy(pipeline);
    plan.set_source_identity_bound(pipeline.get("source_identity").is_some());
    plan.set_stream_cursor_identities(cursor_identities);
    let report = ValidationReport {
        manifest_policy,
        applied_overlay: (manifest_policy == ManifestPolicy::AllowAdaptations)
            .then(|| overlay::overlay_metadata(&source_bytes))
            .flatten(),
        source_type: sources::SourceType::API.as_str().to_owned(),
        dynamic_source_origin: dynamic_origin,
        source_sha256: sha256(&source_bytes),
        source_semantic_sha256: source_semantic_hash,
        pipeline_sha256: sha256(&pipeline_bytes),
        pipeline_semantic_sha256: semantic_sha256(pipeline)
            .map_err(|error| ValidationFailure(vec![error]))?,
        destination_sha256: sha256(&destination_bytes),
        destination_semantic_sha256: semantic_sha256(destination)
            .map_err(|error| ValidationFailure(vec![error]))?,
        cursor_definition_sha256: cursor_hash,
        selected_streams: selected_streams_count,
        ignored_streams,
    };
    plan.set_manifest_inputs(commit::ManifestInputs {
        schema_version: commit::MANIFEST_INPUTS_SCHEMA_VERSION,
        source_sha256: report.source_sha256.clone(),
        source_semantic_sha256: report.source_semantic_sha256.clone(),
        pipeline_sha256: report.pipeline_sha256.clone(),
        pipeline_semantic_sha256: report.pipeline_semantic_sha256.clone(),
        destination_sha256: report.destination_sha256.clone(),
        destination_semantic_sha256: report.destination_semantic_sha256.clone(),
        source_type: Some(sources::SourceType::API.as_str().to_owned()),
        destination_type: destination_type.clone(),
        destination_bucket: manifest_bucket,
        selected_streams: report.selected_streams,
        selected_stream_names: Vec::new(),
        runtime_execution_id: None,
    });
    Ok(ValidatedConfiguration {
        report,
        plan,
        pipeline_id,
        source_bytes,
        pipeline_bytes,
        destination_bytes,
        output_identity,
        destination_type,
        commit_granularity,
        source_type: sources::SourceType::API.as_str().to_owned(),
        external_destination,
        object_destination,
        resolver_secret_pins: BTreeMap::new(),
        resolver_report: execution::ExecutionReport::default(),
        resolver_elapsed: Duration::ZERO,
        pipeline_dir: None,
        normalized_config: super::normalized::redacted_config(source, pipeline),
    })
}

pub(super) fn build_stream_cursor_identities(
    source: &Value,
    pipeline: &Value,
    plan: &execution::ExecutionPlan,
    manifest_version: &str,
) -> Result<BTreeMap<usize, commit::CursorIdentity>, ValidationFailure> {
    let mut identities = BTreeMap::new();
    for selected in plan.selected_stream_descriptors() {
        let (namespace, name) = serde_json::from_str(&selected.stream_key).map_err(|_| {
            ValidationFailure(vec![diagnostic(
                "RNL-STREAM-UNDECLARED",
                "pipeline",
                "/streams",
                "Selected stream has an invalid descriptor.",
            )])
        })?;
        let descriptor = crate::StreamDescriptor { namespace, name };
        let identity = crate::validation::stream_cursor_identity(
            source,
            &descriptor,
            pipeline,
            manifest_version,
            plan.cursor_meaning_of(selected.source_index),
        )
        .map_err(|error| ValidationFailure(vec![error]))?;
        identities.insert(selected.source_index, identity);
    }
    Ok(identities)
}
