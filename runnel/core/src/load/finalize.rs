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

/// The `limits` block of the connection a run will load: read before loading, because loading
/// may already read the source (dynamic streams). A document that cannot be read or parsed
/// gives no limits here; loading then reports why.
pub fn read_connection_limits(connection: Option<&Path>) -> execution::ConnectionLimits {
    connection
        .and_then(|path| {
            let bytes = read_config_file(path, "connection").ok()?;
            parse_document(&bytes, "connection", path).ok()
        })
        .map(|connection| execution::ConnectionLimits::from_connection(&connection))
        .unwrap_or_default()
}

/// The limits a stage of `tool` runs within, read before loading as [`read_connection_limits`] is.
///
/// A Connection that holds the old single block gives its own `limits`. A Connection that holds a
/// map of stages gives a Runnel Transform stage its `limits` key and a Runnel Enrich stage none: the raw
/// Connection's limits bound the extraction, never a stage (the run caps of a Runnel Enrich stage are in its
/// block).
pub fn read_stage_limits(
    connection: Option<&Path>,
    tool: crate::transform::Tool,
    stage: Option<&str>,
) -> execution::ConnectionLimits {
    let Some(document) = connection.and_then(|path| {
        let bytes = read_config_file(path, "connection").ok()?;
        parse_document(&bytes, "connection", path).ok()
    }) else {
        return execution::ConnectionLimits::default();
    };
    match crate::transform::select(&document, tool, stage) {
        Ok(entry) if entry.form == crate::transform::Form::Mapped => {
            let limits = entry
                .value
                .get("limits")
                .filter(|_| tool == crate::transform::Tool::Transform);
            execution::ConnectionLimits::from_connection(&serde_json::json!({"limits": limits}))
        }
        _ => execution::ConnectionLimits::from_connection(&document),
    }
}

/// The `config_schema` a manifest declares: the JSON Schema of the values a Source supplies in
/// `config`. A document that is not a Runnel manifest is refused, in the Airbyte declarative format
/// included. This operation is local-only and does not require a connection, destination, secrets,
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
    if source.get("type").and_then(Value::as_str) != Some("DeclarativeSource") {
        return Err(ValidationFailure(vec![diagnostic(
            "RNL-MANIFEST-CONFIG-SCHEMA-INVALID",
            "source",
            "/type",
            "A config schema requires a DeclarativeSource manifest.",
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
    pub(super) connection: &'a Value,
    pub(super) destination: &'a Value,
    pub(super) source_bytes: Vec<u8>,
    pub(super) connection_bytes: Vec<u8>,
    pub(super) destination_bytes: Vec<u8>,
    pub(super) source_semantic_hash: String,
    pub(super) cursor_hash: String,
    pub(super) manifest_version: String,
    pub(super) manifest_policy: ManifestPolicy,
    pub(super) dynamic_origin: bool,
    pub(super) destination_type: String,
    pub(super) manifest_bucket: String,
    pub(super) connection_id: String,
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
        connection,
        destination,
        source_bytes,
        connection_bytes,
        destination_bytes,
        source_semantic_hash,
        cursor_hash,
        manifest_version,
        manifest_policy,
        dynamic_origin,
        destination_type,
        manifest_bucket,
        connection_id,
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
    let mut commit_granularity = CommitGranularity::from_connection(connection);
    if !connection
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
            "connection",
            "/commit_granularity",
            "commit_granularity window needs an unpartitioned stream with a stepped datetime cursor, or a per-partition datetime child with one unpartitioned, stepped datetime parent and incremental_dependency.",
        )]));
    }
    let cursor_identities =
        build_stream_cursor_identities(source, connection, &plan, &manifest_version)?;
    plan.set_interval_policy(connection);
    plan.set_source_identity_bound(connection.get("source_identity").is_some());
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
        connection_sha256: sha256(&connection_bytes),
        connection_semantic_sha256: semantic_sha256(connection)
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
        connection_sha256: report.connection_sha256.clone(),
        connection_semantic_sha256: report.connection_semantic_sha256.clone(),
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
        connection_id,
        source_bytes,
        connection_bytes,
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
        connection_dir: None,
        normalized_config: super::normalized::redacted_config(source, connection),
    })
}

pub(super) fn build_stream_cursor_identities(
    source: &Value,
    connection: &Value,
    plan: &execution::ExecutionPlan,
    manifest_version: &str,
) -> Result<BTreeMap<usize, commit::CursorIdentity>, ValidationFailure> {
    let mut identities = BTreeMap::new();
    for selected in plan.selected_stream_descriptors() {
        let (namespace, name) = serde_json::from_str(&selected.stream_key).map_err(|_| {
            ValidationFailure(vec![diagnostic(
                "RNL-STREAM-UNDECLARED",
                "connection",
                "/streams",
                "Selected stream has an invalid descriptor.",
            )])
        })?;
        let descriptor = crate::StreamDescriptor { namespace, name };
        let identity = crate::validation::stream_cursor_identity(
            source,
            &descriptor,
            connection,
            manifest_version,
        )
        .map_err(|error| ValidationFailure(vec![error]))?;
        identities.insert(selected.source_index, identity);
    }
    Ok(identities)
}
