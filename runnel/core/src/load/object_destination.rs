//! Immutable-object destination record mappers: one for `schema`, and one for each stream
//! `stream_schemas` gives a schema of its own.
use super::*;

/// The mapper of `schema`, found at `path` in the destination, under the destination's
/// format, with the control columns every connection writes.
pub(crate) fn mapper(
    destination: &Value,
    schema: &Value,
    path: &str,
) -> Result<mapping::Mapper, ValidationFailure> {
    let format = destination
        .get("format")
        .and_then(Value::as_str)
        .expect("validated format exists");
    let policy = destination
        .get("date_partitioning")
        .map(crate::date_partitioning::DatePartitionPolicy::from_configuration)
        .transpose()
        .map_err(|_| partition_failure())?;
    let effective_schema = policy
        .as_ref()
        .map(|policy| policy.output_schema(schema))
        .transpose()
        .map_err(|_| partition_failure())?;
    mapping::Mapper::compile_with_metadata(effective_schema.as_ref().unwrap_or(schema), format)
        .map_err(|error| {
            ValidationFailure(vec![diagnostic(
                error.code(),
                "destination",
                error.path().replacen("/schema", path, 1),
                error.message(),
            )])
        })
        .and_then(|mapper| match policy {
            Some(policy) => mapper
                .with_date_partitioning(&policy)
                .map_err(|_| partition_failure()),
            None => Ok(mapper),
        })
}

/// Resolve name-keyed overrides to the same public stream indexes the compiler uses.
pub(super) fn bind_stream_overrides(
    source: &Value,
    destination: &Value,
    config: &mut execution::DestinationConfig,
    resolved: bool,
) -> Result<(), ValidationFailure> {
    let Some(overrides) = destination
        .get("stream_overrides")
        .and_then(Value::as_object)
    else {
        return Ok(());
    };
    let streams = source
        .get("streams")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            ValidationFailure(vec![diagnostic(
                "RNL-CONNECTION-STREAM-POLICY-INVALID",
                "destination",
                "/stream_overrides",
                "Stream overrides need a resolved source catalog.",
            )])
        })?;
    for (name, value) in overrides {
        let policy = destinations::parse_stream_override(value).ok_or_else(|| {
            ValidationFailure(vec![diagnostic(
                "RNL-CONNECTION-STREAM-POLICY-INVALID",
                "destination",
                "/stream_overrides",
                "Invalid stream override.",
            )])
        })?;
        let indexes = streams
            .iter()
            .enumerate()
            .filter_map(|(index, stream)| {
                crate::stream_descriptor(stream)
                    .filter(|descriptor| &descriptor.name == name)
                    .map(|_| index)
            })
            .collect::<Vec<_>>();
        if indexes.len() > 1 {
            return Err(ValidationFailure(vec![diagnostic(
                "RNL-CONNECTION-STREAM-POLICY-AMBIGUOUS",
                "destination",
                format!(
                    "/stream_overrides/{}",
                    name.replace('~', "~0").replace('/', "~1")
                ),
                "A stream with a write_mode or date_partitioning of its own needs a name unique across source namespaces.",
            )]));
        }
        if indexes.is_empty() && resolved {
            return Err(ValidationFailure(vec![diagnostic(
                "RNL-CONNECTION-STREAM-POLICY-UNKNOWN",
                "destination",
                format!(
                    "/stream_overrides/{}",
                    name.replace('~', "~0").replace('/', "~1")
                ),
                "A stream with a write_mode or date_partitioning of its own is not declared by the source.",
            )]));
        }
        for index in indexes {
            config.stream_overrides.insert(index, policy.clone());
        }
    }
    Ok(())
}

fn partition_failure() -> ValidationFailure {
    ValidationFailure(vec![diagnostic(
        "RNL-DESTINATION-DATE-PARTITIONING-INVALID",
        "destination",
        "/date_partitioning",
        "Date partition configuration or effective output schema is invalid, or collides with the reserved computed column.",
    )])
}

/// Selection must see original rows; excluded execution surfaces fail during load. A checkpointed
/// date-partitioned stream is admitted: its checkpoints read the same original rows.
pub(super) fn validate_partition_plan(
    plan: &execution::ExecutionPlan,
) -> Result<(), ValidationFailure> {
    if !plan
        .selected_stream_descriptors()
        .iter()
        .any(|stream| plan.date_partitioning_of(stream.source_index).is_some())
    {
        return Ok(());
    }
    if plan
        .selected_partitioned_source_schema_has_property(crate::date_partitioning::PARTITION_COLUMN)
    {
        return Err(partition_failure());
    }
    Ok(())
}

/// Give each stream `stream_schemas` names its own mapper, writer schema and output identity.
/// A name no stream of the source has is refused once the source is `resolved`; while
/// HTTP-resolved dynamic streams are still stand-ins their names are not known yet.
pub(super) fn attach_stream_schemas(
    plan: &mut execution::ExecutionPlan,
    destination: &Value,
    resolved: bool,
    file_streams: &std::collections::BTreeMap<String, bool>,
) -> Result<(), ValidationFailure> {
    let schemas = destination.get("stream_schemas").and_then(Value::as_object);
    let overrides = destination
        .get("stream_overrides")
        .and_then(Value::as_object);
    if schemas.is_none() && overrides.is_none() && file_streams.is_empty() {
        return Ok(());
    }
    let has_overrides = overrides.is_some_and(|values| !values.is_empty());
    let mut names = schemas
        .into_iter()
        .flat_map(|values| values.keys().cloned())
        .chain(
            overrides
                .into_iter()
                .flat_map(|values| values.keys().cloned()),
        )
        .chain(file_streams.keys().cloned())
        .collect::<std::collections::BTreeSet<_>>();
    // Once the policy feature is used, every selected stream binds its effective
    // mode, including those inheriting the destination-wide setting.
    if has_overrides {
        let discovered = plan.discover_streams_by_index();
        names.extend(
            plan.selected_stream_descriptors()
                .into_iter()
                .map(|stream| discovered[&stream.source_index].name.clone()),
        );
    }
    let pointer = |name: &str| {
        format!(
            "/stream_schemas/{}",
            name.replace('~', "~0").replace('/', "~1")
        )
    };
    let mut outputs = Vec::with_capacity(names.len());
    for name in &names {
        let schema = schemas
            .and_then(|values| values.get(name))
            .unwrap_or(&destination["schema"]);
        let with_files;
        let schema = if let Some(&listed) = file_streams.get(name) {
            with_files = with_file_columns(schema, &pointer(name), listed)?;
            &with_files
        } else {
            schema
        };
        let effective = destinations::effective_destination(destination, Some(name));
        let mut mapper = mapper(&effective, schema, &pointer(name))?;
        if has_overrides {
            let mode = effective["write_mode"].as_str().ok_or_else(|| {
                ValidationFailure(vec![diagnostic(
                    "RNL-CONNECTION-STREAM-POLICY-INVALID",
                    "destination",
                    "/stream_overrides",
                    "The effective stream mode is invalid.",
                )])
            })?;
            mapper = mapper.with_stream_write_mode(mode).map_err(|error| {
                ValidationFailure(vec![diagnostic(
                    error.code(),
                    "destination",
                    error.path(),
                    error.message(),
                )])
            })?;
        }
        let identity = mapper.identity();
        outputs.push((name.clone(), mapper, identity));
    }
    match plan.set_stream_outputs(outputs).first() {
        Some(name) if resolved => Err(ValidationFailure(vec![diagnostic(
            "RNL-CONNECTION-STREAM-SCHEMA-UNKNOWN",
            "destination",
            pointer(name),
            "A stream schema names a stream the source does not declare.",
        )])),
        _ => Ok(()),
    }
}

/// `schema` with the file columns a stream that lands files adds, each nullable: the eight
/// `_runnel_file_*` columns, or the one `_runnel_files` list column when the stream lists its files.
/// A schema that already declares one of them is refused, so a source field never takes the name.
fn with_file_columns(schema: &Value, path: &str, listed: bool) -> Result<Value, ValidationFailure> {
    let refusal = |message: &'static str| {
        ValidationFailure(vec![diagnostic(
            "RNL-FILES-CONFIG-INVALID",
            "destination",
            path.to_owned(),
            message,
        )])
    };
    let mut schema = schema.clone();
    let properties = schema
        .as_object_mut()
        .ok_or_else(|| {
            refusal("The output schema of a stream that lands files must be an object.")
        })?
        .entry("properties")
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| refusal("The output schema properties must be an object."))?;
    for (name, property) in execution::column_properties(listed) {
        if properties.insert(name.to_owned(), property).is_some() {
            return Err(refusal(
                "The output schema declares a _runnel_file_ column, which a stream that lands files adds itself.",
            ));
        }
    }
    Ok(schema)
}

/// The destination's `resume_full_refresh` opt-in on the plan. A selection a continuation does
/// not support is refused here, offline, before any source request or bucket write.
pub(super) fn set_continuation(
    plan: &mut execution::ExecutionPlan,
    destination: &Value,
) -> Result<(), ValidationFailure> {
    if destination.get("resume_full_refresh") != Some(&Value::Bool(true)) {
        return Ok(());
    }
    let seconds = destination
        .get("resume_max_age_seconds")
        .and_then(Value::as_u64)
        .unwrap_or(execution::DEFAULT_RESUME_MAX_AGE_SECONDS);
    let policy = execution::ContinuationPolicy::from_seconds(seconds)
        .expect("validated resume_max_age_seconds");
    plan.set_continuation(Some(policy)).map_err(|message| {
        ValidationFailure(vec![diagnostic(
            "RNL-DESTINATION-RESUME-INVALID",
            "destination",
            "/resume_full_refresh",
            message,
        )])
    })
}

/// The common loaded representation used by declarative and native sources.
type LoadedPlan = (
    Option<mapping::Mapper>,
    mapping::OutputIdentity,
    Option<execution::DestinationConfig>,
    Option<std::sync::Arc<dyn destinations::LoadedDestination>>,
    Option<std::sync::Arc<dyn destinations::LoadedDestination>>,
);

pub(super) fn load_destination(
    kind: &str,
    destination: &Value,
) -> Result<LoadedPlan, ValidationFailure> {
    let registration = destinations::registered(kind).ok_or_else(|| {
        ValidationFailure(vec![
            if let Some(message) = destinations::not_compiled(kind) {
                crate::adapters::not_compiled_diagnostic("destination", "/type", message)
            } else {
                diagnostic(
                    "RNL-DESTINATION-UNSUPPORTED",
                    "destination",
                    "/type",
                    destinations::unsupported_message(),
                )
            },
        ])
    })?;
    let loaded = registration
        .contract
        .load(destination)
        .map_err(|error| ValidationFailure(vec![error]))?;
    let identity = loaded.output_identity();
    match (
        registration.contract.storage_requirements().data,
        loaded.object_configuration(),
    ) {
        (destinations::DataStorage::Objects, Some(object)) => Ok((
            Some(object.mapper),
            identity,
            Some(object.config),
            None,
            Some(loaded),
        )),
        (destinations::DataStorage::AdapterManaged, None) => {
            Ok((None, identity, None, Some(loaded), None))
        }
        _ => Err(ValidationFailure(vec![loaded.contract_mismatch()])),
    }
}
