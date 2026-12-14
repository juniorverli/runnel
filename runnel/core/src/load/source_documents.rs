//! Policy-aware source preparation shared by full and source-only loaders.
use super::*;
use crate::partial::IgnoredStream;

/// The manifest as written (after any overlay), with the streams left out of the document the
/// passes read. It reads as the manifest value.
#[derive(Clone)]
pub(super) struct Original {
    value: Value,
    /// The streams left out before the loaders run their own passes.
    pub(super) ignored: Vec<IgnoredStream>,
}

impl std::ops::Deref for Original {
    type Target = Value;
    fn deref(&self) -> &Value {
        &self.value
    }
}

pub(super) fn read_source_documents(
    source_path: &Path,
    pipeline: &Value,
) -> Result<(Original, Value, ManifestPolicy, Option<OverlayMetadata>), ValidationFailure> {
    let manifest_policy = ManifestPolicy::active();
    let source_bytes = read_config_file(source_path, "source")?;
    let (original_source, source, applied_overlay) =
        prepare_source_documents(&source_bytes, source_path, manifest_policy, pipeline)?;
    Ok((original_source, source, manifest_policy, applied_overlay))
}

pub(super) fn prepare_source_documents(
    source_bytes: &[u8],
    source_path: &Path,
    _policy: ManifestPolicy,
    pipeline: &Value,
) -> Result<(Original, Value, Option<OverlayMetadata>), ValidationFailure> {
    let original_source = parse_document(source_bytes, "source", source_path)
        .map_err(|error| ValidationFailure(vec![error]))?;
    // Runnel runs Runnel manifests only: a document in another format is input to the import
    // command, so it is refused before an extension check or a request.
    crate::adapters::require_runnel_manifest(&original_source)
        .map_err(|error| ValidationFailure(vec![error]))?;
    // Before any overlay: an extension class is one that only an explicit adaptation may add.
    crate::extensions::forbid_forged(&original_source)
        .map_err(|error| ValidationFailure(vec![error]))?;
    let graph = crate::native_manifest::lower(&original_source)?;
    let applied_overlay = None;
    let mut source = manifest::resolve(&graph).map_err(|error| ValidationFailure(vec![error]))?;
    // The config that picks a selective authenticator's branch, and that the passes read.
    let config = crate::partial::effective_config(&source, pipeline);
    if let Some(schema) = original_source.get("config_schema") {
        validate_config_schema(schema, &config, pipeline)?;
    }
    // A stream that reaches a Custom component is left out before anything reads it.
    let partition = crate::partial::partition(&mut source, &config);
    let mut ignored = if partition.pruned {
        partition.ignored
    } else {
        Vec::new()
    };
    hydrate_json_file_schemas(&mut source, source_path)?;
    // A stream that fails a validation pass is left out too, unless every stream does.
    let secrets = crate::partial::secret_references_of(pipeline);
    if let Some(passes) = crate::stream_refusal::SourcePasses::new(&config, &secrets) {
        ignored.extend(crate::stream_refusal::refuse_failing_streams(
            &mut source,
            &config,
            &|document| passes.run(document),
        ));
    }
    let original = Original {
        value: original_source,
        ignored,
    };
    Ok((original, source, applied_overlay))
}

/// Validate before stream selection and template compilation can obscure the config error.
pub(super) fn validate_config_schema(
    schema: &Value,
    config: &Map<String, Value>,
    pipeline: &Value,
) -> Result<(), ValidationFailure> {
    let mut schema = schema.clone();
    execution::dedupe_required(&mut schema);
    let mut supplied = config.clone();
    if let Some(references) = pipeline["secrets"].as_object() {
        crate::secret_paths::relax_secret_leaves(
            &mut schema,
            &references.keys().cloned().collect(),
        );
        for key in references.keys() {
            crate::secret_paths::insert(
                &mut supplied,
                key,
                Value::String("secret-reference".into()),
            );
        }
    }
    let validator = crate::native_manifest::config_validator(&schema).map_err(|_| {
        ValidationFailure(vec![diagnostic(
            "RNL-MANIFEST-CONFIG-SCHEMA-INVALID",
            "source",
            "/config_schema",
            "The manifest configuration schema is invalid.",
        )])
    })?;
    let supplied_value = Value::Object(supplied);
    let mut seen_paths = BTreeSet::new();
    let mut errors = Vec::new();
    for error in validator.iter_errors(&supplied_value).take(64) {
        let mut path = format!("/config{}", error.instance_path());
        if let jsonschema::error::ValidationErrorKind::Required { property } = error.kind()
            && let Some(key) = property.as_str()
        {
            path.push('/');
            path.push_str(&crate::documents::pointer_segment(key));
        }
        if seen_paths.insert(path.clone()) {
            errors.push(diagnostic(
                "RNL-SOURCE-CONFIG-INVALID",
                "source",
                path,
                "Source configuration does not match the manifest configuration schema.",
            ));
        }
    }
    if !errors.is_empty() {
        return Err(ValidationFailure(errors));
    }
    Ok(())
}

/// The document with its conditional streams and its non-HTTP dynamic streams expanded, as the
/// loaders hand it to the compiler. `None` when it cannot be expanded offline.
#[cfg(feature = "airbyte-import")]
pub(crate) fn expanded_for_support(
    source: &Value,
    config: &Map<String, Value>,
    secret_references: &BTreeSet<String>,
) -> Option<Value> {
    let mut expanded = source.clone();
    expand_dynamic_streams_for_http_preflight(&mut expanded, config, secret_references).ok()?;
    Some(expanded)
}

/// Stage B of the stream-level refusal: the streams that do not compile are left out, and a
/// pipeline that selects one is refused with its cause.
pub(super) fn refuse_uncompilable(
    source: &mut Value,
    pipeline: &Value,
    ignored: crate::partial::IgnoredStreams,
) -> Result<
    (
        crate::partial::IgnoredStreams,
        Option<execution::CompiledStreams>,
    ),
    ValidationFailure,
> {
    let (refused, compiled) = crate::stream_refusal::audit_uncompilable_streams(source, pipeline);
    if refused.is_empty() {
        return Ok((ignored, compiled));
    }
    crate::partial::check_selection(
        &crate::partial::IgnoredStreams::new(refused.clone()),
        pipeline,
    )?;
    let mut all = ignored.streams;
    all.extend(refused);
    Ok((crate::partial::IgnoredStreams::new(all), compiled))
}

/// Where a compile failure points: the stream whose declaration failed, or the
/// source root when the failure is not tied to one stream.
pub(super) fn compile_failure_path(failed_stream: Option<usize>) -> String {
    failed_stream.map_or_else(|| "".to_owned(), |index| format!("/streams/{index}"))
}

/// The diagnostic code of a compile failure: a template outside the engine's supported set has its
/// own code, every other class keeps the unsupported-component code.
pub(super) fn compile_failure_code(error: &execution::ExecutionError) -> &'static str {
    match error {
        execution::ExecutionError::TemplateUnsupported => {
            crate::runnel_template::TEMPLATE_UNSUPPORTED
        }
        // A `protobuf` decoder whose descriptor or message cannot be used is named as such: the
        // author fixes the descriptor file or the message name, not the component.
        execution::ExecutionError::ProtobufDescriptor
        | execution::ExecutionError::ProtobufMessage => error.code(),
        _ => "RNL-MANIFEST-COMPONENT-UNSUPPORTED",
    }
}

/// The reason a source could not be compiled, in words a manifest author can act
/// on. The compiler reports a class of failure, not a field, so the message names
/// the class; the field-level cases are located by the audit that runs first.
pub(super) fn compile_failure_message(error: &execution::ExecutionError) -> &'static str {
    use execution::ExecutionError as E;
    match error {
        E::Template => {
            "A template or expression in the source is outside the supported grammar, or reads a value its place does not allow."
        }
        E::TemplateUnsupported => crate::runnel_template::template_unsupported_message(),
        E::ProtobufDescriptor => {
            "The descriptor of a protobuf decoder is not a serialized FileDescriptorSet."
        }
        E::ProtobufMessage => "The message of a protobuf decoder is not defined in its descriptor.",
        E::Configuration => {
            "A field of the source or pipeline has a value Runnel does not accept (type, range, or a missing required option)."
        }
        E::Secret => "A secret reference could not be used where the source reads it.",
        E::Budget => "A declared count or size exceeds Runnel's bounds.",
        E::Collision => "Two declared outputs or parameters collide.",
        E::UnsafeRequest => {
            "A request would carry a secret or an unsafe value where the source places it."
        }
        _ => "Source graph or pipeline configuration is outside the implemented native contract.",
    }
}

pub(super) fn has_http_dynamic_streams(source: &Value) -> bool {
    source
        .get("dynamic_streams")
        .and_then(Value::as_array)
        .is_some_and(|items| {
            items.iter().any(|item| {
                item.pointer("/components_resolver/type")
                    .and_then(Value::as_str)
                    == Some("HttpComponentsResolver")
            })
        })
}

pub(super) fn normalize_manifest_config(
    source: &Value,
    pipeline: &mut Value,
) -> Result<(), ValidationFailure> {
    execution::normalize_source_config(source, pipeline).map_err(|error| {
        let (code, message) = match error {
            execution::ExecutionError::Unsupported => (
                "RNL-MANIFEST-COMPONENT-UNSUPPORTED",
                "Source config normalization uses behavior outside Runnel's approved subset.",
            ),
            execution::ExecutionError::Budget => (
                "RNL-MANIFEST-BUDGET-EXCEEDED",
                "Source config normalization exceeded a configured processing bound.",
            ),
            _ => (
                "RNL-SOURCE-CONFIG-INVALID",
                "Source config normalization could not be applied to this pipeline.",
            ),
        };
        ValidationFailure(vec![diagnostic(code, "pipeline", "/config", message)])
    })
}

#[cfg(test)]
#[path = "../../tests/unit/load/source_documents/tests.rs"]
mod tests;
