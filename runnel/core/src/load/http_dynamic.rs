use super::*;

/// [`load_merged_documents`] with ports: the transport resolves the HTTP dynamic streams.
#[allow(clippy::too_many_arguments)]
pub(super) fn load_merged_documents_with_ports(
    source_bytes: Vec<u8>,
    source_path: &Path,
    connection_bytes: Vec<u8>,
    connection_path: &Path,
    destination_bytes: Vec<u8>,
    destination_path: &Path,
    http: &mut impl execution::HttpPort,
    secrets: &mut impl execution::SecretPort,
    clock: &mut impl execution::Clock,
    limits: &execution::Limits,
    selected_only: bool,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let connection = parse_document(&connection_bytes, "connection", connection_path)
        .map_err(|error| ValidationFailure(vec![error]))?;
    let manifest_policy = ManifestPolicy::active();
    let (original_source, mut source, _) =
        prepare_source_documents(&source_bytes, source_path, manifest_policy, &connection)?;
    let dynamic_origin = has_dynamic_origin(&source);
    let secret_references: BTreeSet<String> = connection
        .get("secrets")
        .and_then(Value::as_object)
        .map(crate::secret_paths::key_set_of)
        .unwrap_or_default();
    let mut resolver_connection = connection.clone();
    normalize_manifest_config(&source, &mut resolver_connection)?;
    let resolved_config = resolver_connection
        .get("config")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    expand_conditional_streams(&mut source, &resolved_config, &secret_references)?;
    let Some(dynamic_streams) = source.get("dynamic_streams").and_then(Value::as_array) else {
        return load_resolved_documents(
            source_bytes,
            connection_bytes,
            destination_bytes,
            original_source,
            source,
            source_path,
            connection_path,
            destination_path,
            true,
            dynamic_origin,
            selected_only.then_some(&[]),
        );
    };
    if !dynamic_streams.iter().any(|dynamic| {
        dynamic
            .pointer("/components_resolver/type")
            .and_then(Value::as_str)
            == Some("HttpComponentsResolver")
    }) {
        return load_resolved_documents(
            source_bytes,
            connection_bytes,
            destination_bytes,
            original_source,
            source,
            source_path,
            connection_path,
            destination_path,
            true,
            dynamic_origin,
            selected_only.then_some(&[]),
        );
    }

    // This validates the selected streams, templates, credentials, destination,
    // cursor rules and mapping contracts without contacting the API.
    let validated = preflight_http_dynamic_documents(
        source_bytes.clone(),
        connection_bytes.clone(),
        destination_bytes.clone(),
        original_source.clone(),
        source.clone(),
        connection.clone(),
        source_path,
        connection_path,
        destination_path,
        dynamic_origin,
        selected_only,
    )?;
    validated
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

    let (resolver_plan, resolver_stream_map) =
        compile_http_resolver_plan(&source, &resolver_connection, &secret_references)?;
    let mut sink = DynamicResolverSink::default();
    let mut bounded_limits = limits.clone();
    bounded_limits.requests = bounded_limits.requests.min(256);
    bounded_limits.pages = bounded_limits.pages.min(256);
    bounded_limits.records = bounded_limits.records.min(256);
    bounded_limits.response_bytes = bounded_limits.response_bytes.min(1024 * 1024);
    bounded_limits.total_bytes = bounded_limits.total_bytes.min(16 * 1024 * 1024);
    bounded_limits.partitions = bounded_limits.partitions.min(256);
    let resolver_started = clock.elapsed();
    let resolver_outcome = resolver_plan
        .execute(
            http,
            secrets,
            clock,
            &mut sink,
            &bounded_limits,
            execution::Mode::Extract,
            &BTreeMap::new(),
        )
        .map_err(|error| {
            let mut failure = diagnostic(
                if error == execution::ExecutionError::Budget {
                    "RNL-MANIFEST-BUDGET-EXCEEDED"
                } else {
                    "RNL-MANIFEST-DYNAMIC-RESOLUTION-FAILED"
                },
                "source",
                "/dynamic_streams",
                "HTTP dynamic stream resolution failed within the configured bounds.",
            );
            failure.http_error = error.source_http_diagnostic().cloned();
            ValidationFailure(vec![failure])
        })?;
    let mut results = std::collections::BTreeMap::new();
    for (dynamic_index, resolver_stream_index) in resolver_stream_map {
        results.insert(
            dynamic_index,
            sink.records
                .remove(&resolver_stream_index)
                .unwrap_or_default(),
        );
    }
    expand_dynamic_streams_with_http_results(
        &mut source,
        &resolved_config,
        &secret_references,
        Some(&results),
    )?;
    let mut loaded = load_resolved_documents(
        source_bytes,
        connection_bytes,
        destination_bytes,
        original_source,
        source,
        source_path,
        connection_path,
        destination_path,
        true,
        dynamic_origin,
        selected_only.then_some(&[]),
    )?;
    // Keep the exact source-secret versions used while resolving components;
    // normal extraction must reuse those versions for this loaded execution.
    loaded.resolver_secret_pins = resolver_outcome.secret_pins;
    loaded.resolver_report = resolver_outcome.report;
    loaded.resolver_elapsed = clock.elapsed().saturating_sub(resolver_started);
    Ok(loaded)
}

#[derive(Default)]
struct DynamicResolverSink {
    records: std::collections::BTreeMap<usize, Vec<Value>>,
    count: usize,
    bytes: usize,
}

impl execution::RecordSink for DynamicResolverSink {
    fn page(
        &mut self,
        stream_index: usize,
        records: &[Value],
    ) -> std::result::Result<(), execution::ExecutionError> {
        self.count = self.count.saturating_add(records.len());
        self.bytes = self.bytes.saturating_add(
            serde_json::to_vec(records)
                .map_err(|_| execution::ExecutionError::Response)?
                .len(),
        );
        if self.count > 256 || self.bytes > 16 * 1024 * 1024 {
            return Err(execution::ExecutionError::Budget);
        }
        self.records
            .entry(stream_index)
            .or_default()
            .extend_from_slice(records);
        Ok(())
    }
}

fn dynamic_http_preflight_source(
    source: &Value,
    _connection: &Value,
) -> Result<Value, ValidationFailure> {
    let mut preflight = source.clone();
    preflight["dynamic_streams"] = Value::Array(Vec::new());
    Ok(preflight)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn preflight_http_dynamic_documents(
    source_bytes: Vec<u8>,
    connection_bytes: Vec<u8>,
    destination_bytes: Vec<u8>,
    original_source: Original,
    mut source: Value,
    mut connection: Value,
    source_path: &Path,
    connection_path: &Path,
    destination_path: &Path,
    dynamic_origin: bool,
    selected_only: bool,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    normalize_manifest_config(&source, &mut connection)?;
    let config = connection
        .get("config")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let secret_references: BTreeSet<String> = connection
        .get("secrets")
        .and_then(Value::as_object)
        .map(crate::secret_paths::key_set_of)
        .unwrap_or_default();
    expand_conditional_streams(&mut source, &config, &secret_references)?;
    validate_dynamic_http_manifest(&source, &connection, &secret_references, &config)?;
    let mut preflight = dynamic_http_preflight_source(&source, &connection)?;
    let non_http_dynamic = source
        .get("dynamic_streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|dynamic| {
            dynamic
                .pointer("/components_resolver/type")
                .and_then(Value::as_str)
                != Some("HttpComponentsResolver")
        })
        .cloned()
        .collect::<Vec<_>>();
    preflight["dynamic_streams"] = Value::Array(non_http_dynamic);
    expand_dynamic_streams_for_http_preflight(&mut preflight, &config, &secret_references)?;
    let probes = append_http_template_probes(&mut preflight, &source, &connection)?;
    load_resolved_documents(
        source_bytes,
        connection_bytes,
        destination_bytes,
        original_source,
        preflight,
        source_path,
        connection_path,
        destination_path,
        false,
        dynamic_origin,
        selected_only.then_some(probes.as_slice()),
    )
}

pub(super) struct SourceResolverResolution {
    pub(super) streams: std::collections::BTreeMap<usize, Vec<Value>>,
    pub(super) secret_pins: BTreeMap<String, String>,
    pub(super) report: execution::ExecutionReport,
    pub(super) elapsed: std::time::Duration,
}

pub(super) fn prepare_source_only_http_preflight(
    source: &Value,
    connection: &Value,
) -> Result<(Value, Vec<crate::StreamDescriptor>), ValidationFailure> {
    let mut normalized_connection = connection.clone();
    normalize_manifest_config(source, &mut normalized_connection)?;
    let mut source = source.clone();
    let connection = &normalized_connection;
    let config = connection
        .get("config")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let secret_references: BTreeSet<String> = connection
        .get("secrets")
        .and_then(Value::as_object)
        .map(crate::secret_paths::key_set_of)
        .unwrap_or_default();
    expand_conditional_streams(&mut source, &config, &secret_references)?;
    validate_dynamic_http_manifest(&source, connection, &secret_references, &config)?;
    let mut preflight = dynamic_http_preflight_source(&source, connection)?;
    let non_http_dynamic = source
        .get("dynamic_streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|dynamic| {
            dynamic
                .pointer("/components_resolver/type")
                .and_then(Value::as_str)
                != Some("HttpComponentsResolver")
        })
        .cloned()
        .collect::<Vec<_>>();
    preflight["dynamic_streams"] = Value::Array(non_http_dynamic);
    expand_dynamic_streams_for_http_preflight(&mut preflight, &config, &secret_references)?;
    let probes = append_http_template_probes(&mut preflight, &source, connection)?;
    Ok((preflight, probes))
}

pub(super) fn resolve_source_dynamic_streams(
    source: &Value,
    connection: &Value,
    secret_references: &BTreeSet<String>,
    http: &mut impl execution::HttpPort,
    secrets: &mut impl execution::SecretPort,
    clock: &mut impl execution::Clock,
    limits: &execution::Limits,
) -> Result<SourceResolverResolution, ValidationFailure> {
    let mut normalized_connection = connection.clone();
    normalize_manifest_config(source, &mut normalized_connection)?;
    let config = normalized_connection
        .get("config")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mut source = source.clone();
    expand_conditional_streams(&mut source, &config, secret_references)?;
    let (plan, resolver_stream_map) =
        compile_http_resolver_plan(&source, &normalized_connection, secret_references)?;
    let mut sink = DynamicResolverSink::default();
    let mut bounded_limits = limits.clone();
    bounded_limits.requests = bounded_limits.requests.min(256);
    bounded_limits.pages = bounded_limits.pages.min(256);
    bounded_limits.records = bounded_limits.records.min(256);
    bounded_limits.response_bytes = bounded_limits.response_bytes.min(1024 * 1024);
    bounded_limits.total_bytes = bounded_limits.total_bytes.min(16 * 1024 * 1024);
    bounded_limits.partitions = bounded_limits.partitions.min(256);
    let resolver_started = clock.elapsed();
    let outcome = plan
        .execute(
            http,
            secrets,
            clock,
            &mut sink,
            &bounded_limits,
            execution::Mode::Extract,
            &BTreeMap::new(),
        )
        .map_err(|error| {
            let mut failure = diagnostic(
                if error == execution::ExecutionError::Budget {
                    "RNL-MANIFEST-BUDGET-EXCEEDED"
                } else {
                    "RNL-MANIFEST-DYNAMIC-RESOLUTION-FAILED"
                },
                "source",
                "/dynamic_streams",
                "HTTP dynamic stream resolution failed within the configured bounds.",
            );
            failure.http_error = error.source_http_diagnostic().cloned();
            ValidationFailure(vec![failure])
        })?;
    let streams = resolver_stream_map
        .into_iter()
        .map(|(dynamic_index, resolver_stream_index)| {
            (
                dynamic_index,
                sink.records
                    .remove(&resolver_stream_index)
                    .unwrap_or_default(),
            )
        })
        .collect();
    Ok(SourceResolverResolution {
        streams,
        secret_pins: outcome.secret_pins,
        report: outcome.report,
        elapsed: clock.elapsed().saturating_sub(resolver_started),
    })
}

fn append_http_template_probes(
    preflight: &mut Value,
    source: &Value,
    connection: &Value,
) -> Result<Vec<crate::StreamDescriptor>, ValidationFailure> {
    let mut selected = connection
        .get("streams")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    // `DISCOVER` has no configured catalog yet. Use the manifest's check names
    // to name the bounded dynamic-template probes so offline compilation can
    // validate a CheckStream that targets dynamically resolved streams. The
    // fully resolved manifest is compiled again after resolution and remains
    // authoritative for the actual names.
    if selected.is_empty() {
        selected = source
            .pointer("/check/stream_names")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(|name| serde_json::json!({"name":name,"sync_mode":"full_refresh"}))
            .collect();
    }
    // A manifest made only of dynamic streams has no `streams` list of its own.
    let streams = preflight
        .as_object_mut()
        .ok_or_else(|| unsupported_dynamic(""))?
        .entry("streams")
        .or_insert_with(|| Value::Array(Vec::new()))
        .as_array_mut()
        .ok_or_else(|| unsupported_dynamic("/streams"))?;
    let first_probe = streams.len();
    let mut descriptors = streams
        .iter()
        .filter_map(crate::validation::stream_descriptor)
        .collect::<BTreeSet<_>>();
    let declarations = source
        .get("dynamic_streams")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let declared_names = declarations
        .iter()
        .enumerate()
        .map(|(index, declaration)| dynamic_stream_name(declaration, index))
        .collect::<Vec<_>>();
    let mut generated_names = BTreeMap::<String, Vec<String>>::new();
    for (index, declaration) in declarations.iter().enumerate().filter(|(_, entry)| {
        entry
            .pointer("/components_resolver/type")
            .and_then(Value::as_str)
            == Some("HttpComponentsResolver")
    }) {
        let template = declaration.get("stream_template").ok_or_else(|| {
            unsupported_dynamic(&format!("/dynamic_streams/{index}/stream_template"))
        })?;
        let resolver = declaration.get("components_resolver").ok_or_else(|| {
            unsupported_dynamic(&format!("/dynamic_streams/{index}/components_resolver"))
        })?;
        let mappings = resolver
            .get("components_mapping")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                unsupported_dynamic(&format!(
                    "/dynamic_streams/{index}/components_resolver/components_mapping"
                ))
            })?;
        let candidate = validate_dynamic_mappings(
            template,
            mappings,
            &connection
                .get("config")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default(),
            &connection
                .get("secrets")
                .and_then(Value::as_object)
                .map(crate::secret_paths::key_set_of)
                .unwrap_or_default(),
            false,
            &format!("/dynamic_streams/{index}/components_resolver/components_mapping"),
        )?;
        let mut probes = Vec::new();
        for selection in &selected {
            let Some(descriptor) = crate::validation::stream_descriptor(selection) else {
                continue;
            };
            if descriptors.contains(&descriptor) {
                continue;
            }
            let mut probe = candidate.clone();
            set_stream_descriptor(&mut probe, &descriptor);
            generated_names
                .entry(declared_names[index].clone())
                .or_default()
                .push(descriptor.name.clone());
            descriptors.insert(descriptor);
            probes.push(probe);
        }
        // Compile an unselected template probe too, so errors in a resolver's
        // target stream are caught before the endpoint is contacted.
        if probes.is_empty() {
            let mut probe = candidate;
            let name = format!("__runnel_preflight_dynamic_{index}");
            let descriptor = crate::validation::StreamDescriptor {
                namespace: None,
                name: name.clone(),
            };
            set_stream_descriptor(&mut probe, &descriptor);
            if descriptors.insert(descriptor) {
                generated_names
                    .entry(declared_names[index].clone())
                    .or_default()
                    .push(name);
                probes.push(probe);
            }
        }
        streams.extend(probes);
        if streams.len() > 256 {
            return Err(ValidationFailure(vec![diagnostic(
                "RNL-MANIFEST-BUDGET-EXCEEDED",
                "source",
                "/dynamic_streams",
                "Dynamic stream preflight exceeds the 256 stream limit.",
            )]));
        }
    }
    let probes = streams[first_probe..]
        .iter()
        .filter_map(crate::validation::stream_descriptor)
        .collect();
    resolve_dynamic_stream_checks(preflight, &declared_names, &generated_names, true)?;
    Ok(probes)
}

fn dynamic_stream_name(declaration: &Value, index: usize) -> String {
    declaration
        .get("name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("dynamic_stream_{index}"))
}

fn set_stream_descriptor(stream: &mut Value, descriptor: &crate::validation::StreamDescriptor) {
    stream["name"] = Value::String(descriptor.name.clone());
    if let Some(namespace) = &descriptor.namespace {
        stream["namespace"] = Value::String(namespace.clone());
    } else if let Some(object) = stream.as_object_mut() {
        object.remove("namespace");
    }
}

fn validate_dynamic_http_manifest(
    source: &Value,
    connection: &Value,
    secret_references: &BTreeSet<String>,
    config: &Map<String, Value>,
) -> Result<(), ValidationFailure> {
    // The resolver's own requests run while the configuration loads, before the run installs the client
    // certificate, so they would reach the API without it. Refuse the combination instead.
    let resolves_over_http = source
        .get("dynamic_streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .any(|dynamic| {
            dynamic
                .pointer("/components_resolver/type")
                .and_then(Value::as_str)
                == Some("HttpComponentsResolver")
        });
    if crate::egress::network_field(connection, crate::egress::CLIENT_CERTIFICATE_FIELD).is_some()
        && resolves_over_http
    {
        return Err(ValidationFailure(vec![diagnostic(
            "RNL-CLIENT-CERTIFICATE-DYNAMIC-UNSUPPORTED",
            "connection",
            "/network/client_certificate",
            "A client certificate is not supported together with dynamic streams that resolve over HTTP.",
        )]));
    }
    // Dynamic declarations are checked through their compiled stream-template
    // probes and resolver retrievers below. The pinned schema's interpolation
    // contexts for ComponentMappingDefinition do not include the runtime's
    // `components_values` context, so validate the non-dynamic source envelope
    // here and validate mappings with the native bounded parser.
    let mut offline_source = source.clone();
    offline_source["dynamic_streams"] = Value::Array(Vec::new());
    let mut errors =
        graph_findings(&offline_source).map_err(|error| ValidationFailure(vec![error]))?;
    inspect_inline_secrets(&offline_source, "source", "", &mut errors);
    inspect_inline_secrets(connection, "connection", "", &mut errors);
    validate_component_semantics(&offline_source, "", secret_references, config, &mut errors);
    if let Err(error) = manifest::audit(&offline_source, "", config, secret_references) {
        errors.push(error);
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(ValidationFailure(errors))
    }
}

/// The parent streams of a resolver retriever's partition router, and the transformations that
/// copy the router's slice (its partition fields and each parent's `extra_fields`) into every
/// record under [`RESOLVER_SLICE`]. Both are empty for a retriever with no router.
fn resolver_router_inputs(retriever: &Value) -> (Vec<Value>, Vec<Value>) {
    let routers: Vec<&Value> = match retriever.get("partition_router") {
        Some(Value::Array(routers)) => routers.iter().collect(),
        Some(router) => vec![router],
        None => Vec::new(),
    };
    let mut parents = Vec::new();
    let mut fields = Vec::new();
    let mut copy = |path: Vec<&str>, accessor: String| {
        fields.push(serde_json::json!({
            "type":"AddedFieldDefinition",
            "path":std::iter::once(RESOLVER_SLICE).chain(path).collect::<Vec<_>>(),
            "value":format!("{{{{ {accessor} }}}}"),
        }));
    };
    for router in routers {
        match router.get("type").and_then(Value::as_str) {
            Some("ListPartitionRouter") => {
                if let Some(field) = router.get("cursor_field").and_then(Value::as_str) {
                    copy(vec![field], format!("stream_slice.{field}"));
                }
            }
            Some("SubstreamPartitionRouter") => {
                for config in router
                    .get("parent_stream_configs")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    if let Some(stream) = config.get("stream") {
                        parents.push(stream.clone());
                    }
                    if let Some(field) = config.get("partition_field").and_then(Value::as_str) {
                        copy(vec![field], format!("stream_slice.{field}"));
                    }
                    for path in config
                        .get("extra_fields")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_array)
                    {
                        let joined = path
                            .iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>()
                            .join(".");
                        copy(
                            vec![crate::expression::EXTRA_FIELDS, joined.as_str()],
                            format!("stream_slice.extra_fields['{joined}']"),
                        );
                    }
                }
            }
            _ => {}
        }
    }
    let transformations = if fields.is_empty() {
        Vec::new()
    } else {
        vec![serde_json::json!({"type":"AddFields","fields":fields})]
    };
    (parents, transformations)
}

fn compile_http_resolver_plan(
    source: &Value,
    connection: &Value,
    secret_references: &BTreeSet<String>,
) -> Result<(execution::ExecutionPlan, Vec<(usize, usize)>), ValidationFailure> {
    let mut resolver_streams = Vec::new();
    let mut selected = Vec::new();
    let dynamic = source
        .get("dynamic_streams")
        .and_then(Value::as_array)
        .ok_or_else(|| unsupported_dynamic("/dynamic_streams"))?;
    for (dynamic_index, declaration) in dynamic.iter().enumerate() {
        let resolver = declaration.get("components_resolver").filter(|resolver| {
            resolver.get("type").and_then(Value::as_str) == Some("HttpComponentsResolver")
        });
        let Some(resolver) = resolver else { continue };
        let retriever = resolver
            .get("retriever")
            .filter(|retriever| {
                retriever.get("type").and_then(Value::as_str) == Some("SimpleRetriever")
            })
            .ok_or_else(|| {
                unsupported_dynamic(&format!(
                    "/dynamic_streams/{dynamic_index}/components_resolver/retriever"
                ))
            })?;
        let mappings = resolver
            .get("components_mapping")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                unsupported_dynamic(&format!(
                    "/dynamic_streams/{dynamic_index}/components_resolver/components_mapping"
                ))
            })?;
        let template = declaration.get("stream_template").ok_or_else(|| {
            unsupported_dynamic(&format!("/dynamic_streams/{dynamic_index}/stream_template"))
        })?;
        let config = connection
            .get("config")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        let _ = validate_dynamic_mappings(
            template,
            mappings,
            &config,
            secret_references,
            false,
            &format!("/dynamic_streams/{dynamic_index}/components_resolver/components_mapping"),
        )?;
        // The retriever's partition router reads other streams: they join the plan, unselected,
        // and each record the resolver reads carries the slice it came from.
        let (parents, slice_fields) = resolver_router_inputs(retriever);
        for parent in parents {
            if !resolver_streams.contains(&parent) {
                resolver_streams.push(parent);
            }
        }
        let index = resolver_streams.len();
        resolver_streams.push(serde_json::json!({
            "type":"DeclarativeStream",
            "name":format!("__runnel_dynamic_resolver_{dynamic_index}"),
            "retriever":retriever,
            "transformations":slice_fields,
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","additionalProperties":true}}
        }));
        selected.push((dynamic_index, index));
    }
    if resolver_streams.is_empty() {
        return Err(unsupported_dynamic("/dynamic_streams"));
    }
    let mut resolver_source = serde_json::json!({
        "type":"DeclarativeSource",
        "version":source.get("version").cloned().unwrap_or_else(|| Value::String(RESOLVER_VERSION.into())),
        "check":{"type":"CheckStream","stream_names":selected.iter().map(|(dynamic_index, _)| format!("__runnel_dynamic_resolver_{dynamic_index}")).collect::<Vec<_>>()},
        "streams":resolver_streams
    });
    if let Some(budget) = source.get("api_budget") {
        resolver_source["api_budget"] = budget.clone();
    }
    let mut resolver_connection = serde_json::json!({
        "id":connection.get("id").cloned().unwrap_or(Value::String("dynamic-resolution".into())),
        "streams":selected.iter().map(|(dynamic_index, _)| serde_json::json!({
            "name":format!("__runnel_dynamic_resolver_{dynamic_index}"),
            "sync_mode":"full_refresh"
        })).collect::<Vec<_>>(),
        "config":connection.get("config").cloned().unwrap_or_else(|| Value::Object(Map::new())),
        "secrets":connection.get("secrets").cloned().unwrap_or_else(|| Value::Object(Map::new()))
    });
    // The resolver's requests follow the same plain-HTTP rule as the streams it resolves.
    if let Some(hosts) =
        crate::egress::network_field(connection, crate::insecure_http::INSECURE_HTTP_HOSTS_FIELD)
    {
        resolver_connection[crate::egress::NETWORK_FIELD] =
            serde_json::json!({crate::insecure_http::INSECURE_HTTP_HOSTS_FIELD: hosts});
    }
    let mut unlisted = Vec::new();
    crate::insecure_http::validate_insecure_http_urls(
        &resolver_source,
        &resolver_connection,
        &mut unlisted,
    );
    if !unlisted.is_empty() {
        return Err(ValidationFailure(unlisted));
    }
    let plan = execution::compile_with_mapper(&resolver_source, &resolver_connection, None, None)
        .map_err(|_| {
        ValidationFailure(vec![diagnostic(
            "RNL-MANIFEST-COMPONENT-UNSUPPORTED",
            "source",
            "/dynamic_streams",
            "HTTP dynamic resolver retriever is outside the native executable subset.",
        )])
    })?;
    Ok((plan, selected))
}

#[cfg(test)]
#[path = "../../tests/unit/load/http_dynamic/client_certificate_tests.rs"]
mod client_certificate_tests;

/// The `version` of the graph a resolver builds when the manifest declares none.
#[cfg(feature = "airbyte-import")]
const RESOLVER_VERSION: &str = crate::PINNED_AIRBYTE_CDK_VERSION;
/// The `version` of the graph a resolver builds when the manifest declares none.
#[cfg(not(feature = "airbyte-import"))]
const RESOLVER_VERSION: &str = "0.0.0";
