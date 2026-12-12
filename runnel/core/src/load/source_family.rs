use super::*;

/// Load a registered source family's own document format, over documents already read, then
/// attach its neutral plan to the same execution/commit envelope used by the Airbyte compiler.
/// This path intentionally does not call `manifest::resolve` or the Airbyte declarative compiler.
/// The destination type is the one the Destination document selected. The destination is read
/// only once the source family has accepted its own document, as a missing destination file
/// never hides a source error.
#[allow(clippy::too_many_arguments)]
pub(super) fn load_registered_source(
    source_path: &Path,
    source_type: &str,
    source_bytes: Vec<u8>,
    connection_path: &Path,
    connection_bytes: Vec<u8>,
    destination_path: &Path,
    read_destination: impl FnOnce() -> Result<Vec<u8>, ValidationFailure>,
    selected_destination_type: &str,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let source_type = source_type.to_owned();
    let mut source = parse_document(&source_bytes, "source", source_path)
        .map_err(|error| ValidationFailure(vec![error]))?;
    // The `config_schema` of a family document is read by the Connection value check and by
    // nothing below. Leaving it out of the document the family compiles and digests keeps the
    // family identity, and so every checkpoint, as it was before the key existed.
    if let Some(document) = source.as_object_mut() {
        document.remove("config_schema");
    }
    let connection = parse_document(&connection_bytes, "connection", connection_path)
        .map_err(|error| ValidationFailure(vec![error]))?;
    let manifest_policy = ManifestPolicy::active();
    let config = connection
        .get("config")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let secrets = connection
        .get("secrets")
        .and_then(Value::as_object)
        .map(|references| {
            references
                .iter()
                .filter_map(|(field, value)| {
                    value
                        .as_str()
                        .map(|reference| (field.clone(), reference.to_owned()))
                })
                .collect::<BTreeMap<_, _>>()
        })
        .unwrap_or_default();
    // A native source reads whole config fields; a path into an object field is for
    // declarative manifests.
    if secrets.keys().any(|key| key.contains('.')) {
        return Err(ValidationFailure(vec![diagnostic(
            "RNL-SECRET-REFERENCE-INVALID",
            "connection",
            "/secrets",
            "A source takes secret references by config field name, not by a dotted path.",
        )]));
    }
    let connection_id = connection
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| {
            !id.trim().is_empty()
                && id.len() <= 128
                && id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        })
        .ok_or_else(|| {
            ValidationFailure(vec![diagnostic(
                "RNL-CONNECTION-ID-INVALID",
                "connection",
                "/id",
                "Connection requires a valid id.",
            )])
        })?
        .to_owned();
    let mut errors = Vec::new();
    reject_unknown_fields(
        &connection,
        "connection",
        "",
        &[
            "id",
            "source_identity",
            "streams",
            "schedule",
            "interval_seconds",
            "maintenance",
            "limits",
            "resources",
            "secrets",
            "config",
            "transform",
            "enrich",
        ],
        &mut errors,
    );
    crate::validation::validate_source_identity(&connection, &mut errors);
    crate::execution::validate_connection_limits(&connection, &mut errors);
    crate::execution::validate_connection_resources(&connection, &mut errors);
    crate::interval::validate_interval_seconds(&connection, &mut errors);
    crate::maintenance::validate_maintenance(&connection, &mut errors);
    // A family source never reaches the Airbyte validation, so the block is checked here: only a
    // runnel-view and files sources may carry one. Whether the binary runs the block is its own decision.
    crate::transform::check_block(Some(&source_type), &connection, &mut errors);
    crate::quality::refuse_for_family(&connection, &mut errors);
    inspect_inline_secrets(&source, "source", "", &mut errors);
    inspect_inline_secrets(&connection, "connection", "", &mut errors);
    if !errors.is_empty() {
        return Err(ValidationFailure(errors));
    }

    let source_plan = sources::compile_source_document(&source_type, &source, &connection)
        .map_err(|error| ValidationFailure(vec![error]))?;
    if selected_destination_type.is_empty() {
        let mut plan = execution::ExecutionPlan::from_source_document_plan(
            source_plan.clone(),
            config,
            execution::SecretRefs::from_map(secrets),
            None,
            None,
            None,
            Vec::new(),
        )
        .map_err(|_| {
            ValidationFailure(vec![diagnostic(
                "RNL-MANIFEST-PLAN-INVALID",
                "source",
                "",
                "Source type returned an invalid compiled plan.",
            )])
        })?;
        let source_semantic_sha256 =
            semantic_sha256(&source).map_err(|error| ValidationFailure(vec![error]))?;
        let connection_semantic_sha256 =
            semantic_sha256(&connection).map_err(|error| ValidationFailure(vec![error]))?;
        let cursor_definition_sha256 = semantic_sha256(
            &serde_json::to_value(
                source_plan
                    .streams
                    .iter()
                    .map(|stream| {
                        serde_json::json!({
                            "name": stream.name,
                            "namespace": stream.namespace,
                            "cursor_field": stream.cursor_field,
                            "cursor_kind": stream.cursor_kind,
                            "partitioned_cursor_state": stream.partitioned_cursor_state,
                        })
                    })
                    .collect::<Vec<_>>(),
            )
            .expect("source metadata is serializable"),
        )
        .and_then(|digest| crate::validation::bind_source_identity(&connection, digest))
        .map_err(|error| ValidationFailure(vec![error]))?;
        plan.set_interval_policy(&connection);
        plan.set_source_identity_bound(connection.get("source_identity").is_some());
        let source_sha256 = sha256(&source_bytes);
        let connection_sha256 = sha256(&connection_bytes);
        let report = ValidationReport {
            manifest_policy,
            applied_overlay: None,
            source_type: source_type.clone(),
            dynamic_source_origin: false,
            source_sha256: source_sha256.clone(),
            source_semantic_sha256: source_semantic_sha256.clone(),
            connection_sha256: connection_sha256.clone(),
            connection_semantic_sha256: connection_semantic_sha256.clone(),
            destination_sha256: String::new(),
            destination_semantic_sha256: String::new(),
            cursor_definition_sha256,
            selected_streams: source_plan.selected_streams.len(),
            ignored_streams: crate::partial::IgnoredStreams::default(),
        };
        plan.set_manifest_inputs(commit::ManifestInputs {
            schema_version: commit::MANIFEST_INPUTS_SCHEMA_VERSION,
            source_sha256,
            source_semantic_sha256,
            connection_sha256,
            connection_semantic_sha256,
            destination_sha256: String::new(),
            destination_semantic_sha256: String::new(),
            source_type: Some(source_type.clone()),
            destination_type: String::new(),
            destination_bucket: String::new(),
            selected_streams: report.selected_streams,
            selected_stream_names: plan.selected_stream_keys().to_vec(),
            runtime_execution_id: None,
        });
        return Ok(ValidatedConfiguration {
            report,
            plan,
            connection_id,
            source_bytes,
            connection_bytes,
            destination_bytes: Vec::new(),
            output_identity: mapping::OutputIdentity {
                schema: String::new(),
                format: String::new(),
            },
            destination_type: String::new(),
            commit_granularity: CommitGranularity::from_connection(&connection),
            source_type,
            external_destination: None,
            object_destination: None,
            resolver_secret_pins: BTreeMap::new(),
            resolver_report: execution::ExecutionReport::default(),
            resolver_elapsed: Duration::ZERO,
            normalized_config: Value::Null,
            connection_dir: Some(
                connection_path
                    .parent()
                    .filter(|dir| !dir.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new("."))
                    .to_path_buf(),
            ),
        });
    }
    let destination_bytes = read_destination()?;
    let mut destination =
        destination_settings::parse_destination(&destination_bytes, destination_path)?;
    // The drift policy is the connection's, not the destination's: no adapter reads or hashes it.
    let drift_settings = super::schema_drift::take(&mut destination);
    let destination_bytes = if drift_settings.is_empty() {
        destination_bytes
    } else {
        serde_json::to_vec(&destination).expect("a JSON value serializes")
    };
    // A connection that declares no schema is written with the one the source declares, when its
    // selected streams all declare the same one. An output connection of a `runnel-transform` or an
    // `enrich` block keeps its own rule, below.
    let derived = connection.get("transform").is_some() || connection.get("enrich").is_some();
    let declared: Vec<(&str, Option<Value>)> = source_plan
        .selected_streams
        .iter()
        .map(|selected| {
            let stream = &source_plan.streams[selected.source_index];
            (stream.name.as_str(), stream.json_schema.clone())
        })
        .collect();
    let names: Vec<&str> = declared.iter().map(|(name, _)| *name).collect();
    let schemas: Vec<Option<Value>> = declared.into_iter().map(|(_, schema)| schema).collect();
    let destination_bytes = if !derived
        && crate::documents::default_output_schemas(&mut destination, &names, &schemas, false)
    {
        serde_json::to_vec(&destination).expect("a JSON value serializes")
    } else {
        destination_bytes
    };
    let destination = destination;
    let destination_type = destination
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    if destination_type != selected_destination_type {
        return Err(ValidationFailure(vec![diagnostic(
            "RNL-CONNECTION-DESTINATION-MISMATCH",
            "destination",
            "/type",
            "Selected destination type does not match the type of the destination document.",
        )]));
    }
    inspect_inline_secrets(&destination, "destination", "", &mut errors);
    if !errors.is_empty() {
        return Err(ValidationFailure(errors));
    }

    let registration = destinations::registered(&destination_type).ok_or_else(|| {
        ValidationFailure(vec![
            if let Some(message) = destinations::not_compiled(&destination_type) {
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
    let object_storage =
        registration.contract.storage_requirements().data == destinations::DataStorage::Objects;
    // Native source plans do not implement per-stream object schemas, periodic
    // compaction or page continuations. Reject these options before effects. A connection with a
    // `runnel-transform` or an `enrich` block is the exception for `stream_schemas`: there it holds the
    // destination table schema of each output table, which the composition root reads. The input
    // stream is never written.
    let transform = connection.get("transform").is_some() || connection.get("enrich").is_some();
    let fields = registration
        .contract
        .allowed_fields()
        .iter()
        .copied()
        .filter(|field| {
            !object_storage
                || ![
                    "stream_schemas",
                    "stream_overrides",
                    "compact_every_runs",
                    "resume_full_refresh",
                    "resume_max_age_seconds",
                ]
                .contains(field)
                || (transform && *field == "stream_schemas")
        })
        // A table destination declares no per-stream schema of its own, and a stage's output
        // tables still need theirs.
        .chain((transform && !object_storage).then_some("stream_schemas"))
        .collect::<Vec<_>>();
    reject_unknown_fields(&destination, "destination", "", &fields, &mut errors);
    let selections = source_plan
        .selected_streams
        .iter()
        .map(|selected| {
            let stream = &source_plan.streams[selected.source_index];
            destinations::StreamSelection {
                index: selected.source_index,
                name: Some(stream.name.clone()),
                sync_mode: Some(match selected.sync_mode {
                    execution::SyncMode::FullRefresh => "full_refresh".into(),
                    execution::SyncMode::Incremental => "incremental".into(),
                }),
                primary_key: Ok(Some(stream.primary_key.clone())),
                cursor: None,
            }
        })
        .collect::<Vec<_>>();
    if object_storage
        && destination
            .get("write_mode")
            .and_then(Value::as_str)
            .and_then(destinations::parse_write_mode)
            .is_some_and(destinations::is_deduplicated)
    {
        for selection in &selections {
            errors.extend(crate::dedup::object_primary_key_diagnostic(
                &selection.primary_key,
                selection.index,
            ));
        }
    }
    if let Some(column) = sources::committed_record_key_of(&source_type) {
        errors.extend(deduplication_refusals(&destination, &source_plan, column));
    }
    // A transform or enrich connection never writes its input streams, so a destination with no
    // top-level `schema` is complete: each output table has its own `stream_schemas` entry. The
    // adapters still need one, so they see an empty object schema; the user's document, and every
    // digest taken from it, stay as written.
    // A table destination takes one schema and no `stream_schemas`: the adapter sees the document
    // without the output tables' schemas, each of which reaches it as the `schema` of that table's
    // own run.
    let effective_destination: std::borrow::Cow<'_, Value> =
        if transform && object_storage && destination.get("schema").is_none() {
            let mut owned = destination.clone();
            if let Some(object) = owned.as_object_mut() {
                object.insert("schema".to_owned(), serde_json::json!({"type": "object"}));
            }
            std::borrow::Cow::Owned(owned)
        } else if transform && !object_storage {
            let mut owned = destination.clone();
            if let Some(object) = owned.as_object_mut() {
                object.remove("stream_schemas");
                object
                    .entry("schema")
                    .or_insert_with(|| serde_json::json!({"type": "object"}));
                // The input stream is read and never written, so no key of it is checked against
                // a table: the write mode of the connection is the one of its output tables.
                object.insert("write_mode".to_owned(), serde_json::json!("append"));
            }
            std::borrow::Cow::Owned(owned)
        } else {
            std::borrow::Cow::Borrowed(&destination)
        };
    errors.extend(
        registration
            .contract
            .validate(&effective_destination, &selections),
    );
    if errors.is_empty() {
        let modes = selections
            .iter()
            .filter_map(|stream| {
                stream
                    .sync_mode
                    .as_deref()
                    .and_then(destinations::parse_source_mode)
            })
            .collect::<Vec<_>>();
        errors.extend(
            destinations::preflight_operation(
                &destination_type,
                destinations::DestinationOperation::NativeRun,
                &effective_destination,
                &modes,
            )
            .err(),
        );
    }
    if !errors.is_empty() {
        return Err(ValidationFailure(errors));
    }
    let (mapper, output_identity, destination_config, external_destination, object_destination) =
        super::object_destination::load_destination(&destination_type, &effective_destination)?;
    // A stage on a table destination reads its input into memory and writes none of it. Its input
    // run still follows the object run's protocol, in the destination's control store, so the plan
    // carries the settings of a sink that holds nothing: no bucket, no prefix, an open schema.
    let destination_config = if transform && !object_storage {
        Some(execution::DestinationConfig {
            date_partitioning: None,
            bucket: String::new(),
            prefix: String::new(),
            format: execution::DestinationFormat::Parquet,
            write_mode: execution::WriteMode::Append,
            schema: serde_json::json!({"type": "object"}),
            stream_schemas: std::collections::BTreeMap::new(),
            stream_overrides: std::collections::BTreeMap::new(),
            stream_dirs: std::collections::BTreeMap::new(),
            compact_every_runs: 1,
            incremental_merge: false,
            reject_empty_overwrite: false,
            compression: execution::Compression::default(),
        })
    } else {
        destination_config
    };
    let selected_modes = source_plan
        .selected_streams
        .iter()
        .map(|selected| match selected.sync_mode {
            execution::SyncMode::FullRefresh => crate::commit::SourceSyncMode::FullRefresh,
            execution::SyncMode::Incremental => crate::commit::SourceSyncMode::Incremental,
        })
        .collect::<Vec<_>>();
    let destination_write_modes = if let Some(loaded) = &external_destination {
        selected_modes
            .iter()
            .map(|mode| {
                loaded
                    .write_mode(*mode)
                    .map_err(|error| ValidationFailure(vec![error]))
            })
            .collect::<Result<Vec<_>, _>>()?
    } else {
        let mode = match destination_config
            .as_ref()
            .expect("object config is present")
            .write_mode
        {
            execution::WriteMode::Append => commit::WriteMode::Append,
            execution::WriteMode::Overwrite => commit::WriteMode::Overwrite,
            execution::WriteMode::AppendDeduped => commit::WriteMode::AppendDeduped,
            execution::WriteMode::OverwriteDeduped => commit::WriteMode::OverwriteDeduped,
        };
        vec![mode; selected_modes.len()]
    };
    let destination_bucket = destination_config
        .as_ref()
        .map(|config| config.bucket.clone())
        .unwrap_or_default();
    let mut plan = execution::ExecutionPlan::from_source_document_plan(
        source_plan.clone(),
        config,
        execution::SecretRefs::from_map(secrets),
        mapper,
        destination_config,
        Some(output_identity.clone()),
        destination_write_modes,
    )
    .map_err(|_| {
        ValidationFailure(vec![diagnostic(
            "RNL-MANIFEST-PLAN-INVALID",
            "source",
            "",
            "Source type returned an invalid compiled plan.",
        )])
    })?;
    super::object_destination::validate_partition_plan(&plan)?;
    let source_semantic_sha256 =
        semantic_sha256(&source).map_err(|error| ValidationFailure(vec![error]))?;
    let connection_semantic_sha256 =
        semantic_sha256(&connection).map_err(|error| ValidationFailure(vec![error]))?;
    let destination_semantic_sha256 =
        semantic_sha256(&destination).map_err(|error| ValidationFailure(vec![error]))?;
    let cursor_definition_sha256 = semantic_sha256(
        &serde_json::to_value(
            source_plan
                .streams
                .iter()
                .map(|stream| {
                    serde_json::json!({
                        "name": stream.name,
                        "namespace": stream.namespace,
                        "cursor_field": stream.cursor_field,
                        "cursor_kind": stream.cursor_kind,
                        "partitioned_cursor_state": stream.partitioned_cursor_state,
                    })
                })
                .collect::<Vec<_>>(),
        )
        .expect("source metadata is serializable"),
    )
    .and_then(|digest| crate::validation::bind_source_identity(&connection, digest))
    .map_err(|error| ValidationFailure(vec![error]))?;
    let mut stream_cursor_identities = BTreeMap::new();
    let family_version = format!("{source_type}:1");
    for selected in &source_plan.selected_streams {
        let stream = &source_plan.streams[selected.source_index];
        let entry = serde_json::json!({
            "name": stream.name,
            "namespace": stream.namespace,
            "cursor_field": stream.cursor_field,
            "cursor_kind": stream.cursor_kind,
            "partitioned_cursor_state": stream.partitioned_cursor_state,
        });
        let stream_cursor = semantic_sha256(&serde_json::Value::Array(vec![entry]))
            .and_then(|digest| crate::validation::bind_source_identity(&connection, digest))
            .map_err(|error| ValidationFailure(vec![error]))?;
        stream_cursor_identities.insert(
            selected.source_index,
            commit::CursorIdentity {
                manifest_version: family_version.clone(),
                manifest_sha256: source_semantic_sha256.clone(),
                cursor_definition_sha256: stream_cursor,
            },
        );
    }
    plan.set_interval_policy(&connection);
    plan.set_source_identity_bound(connection.get("source_identity").is_some());
    plan.set_stream_cursor_identities(stream_cursor_identities);
    let stream_names: Vec<Option<String>> = source_plan
        .streams
        .iter()
        .map(|stream| Some(stream.name.clone()))
        .collect();
    super::schema_drift::bind(
        &mut plan,
        &stream_names,
        &connection,
        &destination_type,
        &drift_settings,
    )?;
    let source_sha256 = sha256(&source_bytes);
    let connection_sha256 = sha256(&connection_bytes);
    let destination_sha256 = sha256(&destination_bytes);
    let report = ValidationReport {
        manifest_policy,
        applied_overlay: None,
        source_type: source_type.clone(),
        dynamic_source_origin: false,
        source_sha256: source_sha256.clone(),
        source_semantic_sha256: source_semantic_sha256.clone(),
        connection_sha256: connection_sha256.clone(),
        connection_semantic_sha256: connection_semantic_sha256.clone(),
        destination_sha256: destination_sha256.clone(),
        destination_semantic_sha256: destination_semantic_sha256.clone(),
        cursor_definition_sha256: cursor_definition_sha256.clone(),
        selected_streams: source_plan.selected_streams.len(),
        ignored_streams: crate::partial::IgnoredStreams::default(),
    };
    plan.set_manifest_inputs(commit::ManifestInputs {
        schema_version: commit::MANIFEST_INPUTS_SCHEMA_VERSION,
        source_sha256,
        source_semantic_sha256,
        connection_sha256,
        connection_semantic_sha256,
        destination_sha256,
        destination_semantic_sha256,
        source_type: Some(source_type.clone()),
        destination_type: destination_type.clone(),
        destination_bucket,
        selected_streams: report.selected_streams,
        selected_stream_names: plan.selected_stream_keys().to_vec(),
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
        commit_granularity: CommitGranularity::from_connection(&connection),
        source_type: source_type.clone(),
        external_destination,
        object_destination,
        resolver_secret_pins: BTreeMap::new(),
        resolver_report: execution::ExecutionReport::default(),
        resolver_elapsed: Duration::ZERO,
        normalized_config: Value::Null,
        connection_dir: Some(
            connection_path
                .parent()
                .filter(|dir| !dir.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."))
                .to_path_buf(),
        ),
    })
}

/// The refusals of a family whose records can be delivered again: each selected stream must write a
/// deduplicating mode, and its primary key must be the family's record column alone. Without both,
/// a repeated record appends a second row that the destination never removes. A family's plan takes
/// no `stream_overrides`, so the destination's `write_mode` decides every selected stream.
fn deduplication_refusals(
    destination: &Value,
    source_plan: &sources::SourceDocumentPlan,
    column: &str,
) -> Vec<Diagnostic> {
    let deduplicated = destination
        .get("write_mode")
        .and_then(Value::as_str)
        .and_then(destinations::parse_write_mode)
        .is_some_and(destinations::is_deduplicated);
    source_plan
        .selected_streams
        .iter()
        .filter_map(|selected| {
            let stream = &source_plan.streams[selected.source_index];
            let keyed_by_column = stream.primary_key == [vec![column.to_owned()]];
            (!(deduplicated && keyed_by_column)).then(|| {
                diagnostic(
                    "RNL-SOURCE-DEDUPLICATION-REQUIRED",
                    "destination",
                    "/write_mode",
                    "This source can deliver a record again, so each stream must write a deduplicating mode with its record column as the only primary key.",
                )
            })
        })
        .collect()
}
