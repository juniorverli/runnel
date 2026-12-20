use serde_json::Value;

use super::super::compile_async::canonical_config_digest;
use super::super::{DestinationConfig, DestinationFormat, ExecutionError, Result};

pub(super) fn synthesize_manifest_inputs(
    source: &Value,
    pipeline: &Value,
    destination: Option<&DestinationConfig>,
    selected_probes: Option<&[crate::validation::StreamDescriptor]>,
    selected_stream_keys: &[String],
) -> Result<crate::commit::ManifestInputs> {
    let Some(destination) = destination.filter(|_| selected_probes.is_none()) else {
        return Ok(crate::commit::ManifestInputs::default());
    };
    let source_digest = canonical_config_digest(source)?;
    let pipeline_digest = canonical_config_digest(pipeline)?;
    let destination_value = serde_json::json!({
        "bucket": destination.bucket,
        "prefix": destination.prefix,
        "format": match destination.format {
            DestinationFormat::Avro => "avro",
            DestinationFormat::Parquet => "parquet",
            DestinationFormat::Csv => "csv",
            DestinationFormat::Orc => "orc",
            DestinationFormat::Jsonl => "jsonl",
        },
        "write_mode": destination.write_mode.as_str(),
        "schema": destination.schema,
    });
    let destination_digest = canonical_config_digest(&destination_value)?;
    Ok(crate::commit::ManifestInputs {
        schema_version: crate::commit::MANIFEST_INPUTS_SCHEMA_VERSION,
        source_sha256: source_digest.clone(),
        source_semantic_sha256: source_digest,
        pipeline_sha256: pipeline_digest.clone(),
        pipeline_semantic_sha256: pipeline_digest,
        destination_sha256: destination_digest.clone(),
        destination_semantic_sha256: destination_digest,
        source_type: Some(crate::sources::SourceType::API.as_str().to_owned()),
        // The low-level compiler has no adapter selection; the default is the
        // object-storage destination. Configuration loading always supplies the
        // explicitly registered destination before execution.
        destination_type: crate::commit::default_destination_type(),
        destination_bucket: destination.bucket.clone(),
        selected_streams: selected_stream_keys.len(),
        selected_stream_names: selected_stream_keys.to_vec(),
        runtime_execution_id: None,
    })
}

/// The source's `network.client_certificate`: the name of one of its `secrets` keys. A
/// literal value is refused here as well, because only a reference can name the secret.
pub(super) fn client_certificate(
    pipeline: &Value,
    secrets: &super::super::secret_refs::SecretRefs,
) -> Result<Option<String>> {
    let Some(field) =
        crate::egress::network_field(pipeline, crate::egress::CLIENT_CERTIFICATE_FIELD)
    else {
        return Ok(None);
    };
    let name = field.as_str().ok_or(ExecutionError::Configuration)?;
    secrets
        .resource(name)
        .ok_or(ExecutionError::Configuration)?;
    Ok(Some(name.to_owned()))
}

/// The keys of the token updaters of the compiled authenticators. Already checked while compiling
/// each authenticator; read again for the keys.
pub(super) fn rotating_keys(
    token_declarations: &[Value],
    secrets: &super::super::secret_refs::SecretRefs,
) -> std::collections::BTreeSet<String> {
    use super::super::auth::{self, OAuthForm};
    token_declarations
        .iter()
        .filter_map(|declaration| {
            auth::oauth_updater(declaration, OAuthForm::Grant { refresh: true }, &|key| {
                secrets.resource(key).is_some()
            })
            .ok()
            .flatten()
            .map(|updater| updater.key)
        })
        .collect()
}
