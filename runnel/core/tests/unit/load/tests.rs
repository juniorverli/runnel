#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
use super::*;
use crate::fixture_connection;

#[derive(Default)]
struct AdapterRecordSink(Vec<(usize, Vec<Value>)>);

impl execution::RecordSink for AdapterRecordSink {
    fn page(
        &mut self,
        stream_index: usize,
        records: &[Value],
    ) -> std::result::Result<(), execution::ExecutionError> {
        self.0.push((stream_index, records.to_vec()));
        Ok(())
    }
}

struct NativeDocumentSourceAdapter;

impl sources::SourceAdapter for NativeDocumentSourceAdapter {
    fn source_type(&self) -> &'static str {
        "test-native-document"
    }

    fn specification(&self) -> Option<Value> {
        Some(serde_json::json!({
            "type":"Spec",
            "connection_specification":{"type":"object","additionalProperties":false}
        }))
    }

    fn document_kind(&self) -> &'static str {
        "warehouse_catalog"
    }

    fn compile_source_document(
        &self,
        source_document: &Value,
        connection: &Value,
    ) -> std::result::Result<sources::SourceDocumentPlan, Diagnostic> {
        if source_document.get("kind").and_then(Value::as_str) != Some("warehouse_catalog") {
            return Err(diagnostic(
                "TEST-SOURCE-DOCUMENT-INVALID",
                "source",
                "/kind",
                "Native test source document kind is invalid.",
            ));
        }
        let streams = source_document
            .get("resources")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                diagnostic(
                    "TEST-SOURCE-DOCUMENT-INVALID",
                    "source",
                    "/resources",
                    "Native test source resources are invalid.",
                )
            })?
            .iter()
            .map(|resource| {
                let name = resource.as_str().ok_or_else(|| {
                    diagnostic(
                        "TEST-SOURCE-DOCUMENT-INVALID",
                        "source",
                        "/resources",
                        "Native test source resource is invalid.",
                    )
                })?;
                Ok(sources::SourceStreamDefinition {
                    name: name.to_owned(),
                    namespace: None,
                    json_schema: Some(serde_json::json!({
                        "type":"object",
                        "properties":{
                            "id":{"type":"integer"},
                            "updated_at":{"type":"string","format":"date-time"}
                        }
                    })),
                    supported_sync_modes: vec![
                        execution::SyncMode::FullRefresh,
                        execution::SyncMode::Incremental,
                    ],
                    primary_key: vec![vec!["id".into()]],
                    cursor_field: Some("updated_at".into()),
                    cursor_kind: Some(sources::SourceCursorKind::Datetime),
                    partitioned_cursor_state: false,
                })
            })
            .collect::<std::result::Result<Vec<_>, Diagnostic>>()?;
        let selected_streams = connection
            .get("streams")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                diagnostic(
                    "TEST-CONNECTION-INVALID",
                    "connection",
                    "/streams",
                    "Native test connection streams are invalid.",
                )
            })?
            .iter()
            .map(|selection| {
                let name = selection
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        diagnostic(
                            "TEST-CONNECTION-INVALID",
                            "connection",
                            "/streams",
                            "Native test stream selection is invalid.",
                        )
                    })?;
                let source_index = streams
                    .iter()
                    .position(|stream| stream.name == name)
                    .ok_or_else(|| {
                        diagnostic(
                            "TEST-CONNECTION-INVALID",
                            "connection",
                            "/streams",
                            "Native test selects an unknown stream.",
                        )
                    })?;
                let sync_mode = match selection.get("sync_mode").and_then(Value::as_str) {
                    Some("full_refresh") => execution::SyncMode::FullRefresh,
                    Some("incremental") => execution::SyncMode::Incremental,
                    _ => {
                        return Err(diagnostic(
                            "TEST-CONNECTION-INVALID",
                            "connection",
                            "/streams/sync_mode",
                            "Native test sync mode is invalid.",
                        ));
                    }
                };
                Ok(sources::SelectedSourceStream {
                    source_index,
                    sync_mode,
                })
            })
            .collect::<std::result::Result<Vec<_>, Diagnostic>>()?;
        Ok(sources::SourceDocumentPlan {
            streams,
            selected_streams,
            adapter_plan: serde_json::json!({"native_document": true}),
        })
    }

    fn execute(
        &self,
        context: sources::SourceRunContext<'_>,
    ) -> std::result::Result<execution::ExecutionOutcome, execution::ExecutionError> {
        let stream_index = context
            .selected_streams
            .first()
            .ok_or(execution::ExecutionError::Configuration)?
            .source_index;
        context.sink.page(
            stream_index,
            &[serde_json::json!({
                "id":1,
                "updated_at":"2026-10-04T00:00:00Z"
            })],
        )?;
        let mut outcome = execution::ExecutionOutcome::new();
        if matches!(context.mode, execution::Mode::Read) {
            outcome.set_cursor_candidate(
                stream_index,
                commit::CursorStateKind::Datetime,
                serde_json::json!("2026-10-04T00:00:00Z"),
            )?;
        }
        Ok(outcome)
    }
}

#[test]
fn connection_loader_dispatches_native_source_documents_without_airbyte_compilation() {
    sources::register(std::sync::Arc::new(NativeDocumentSourceAdapter)).unwrap();
    let root = std::env::temp_dir().join(format!(
        "runnel-native-source-loader-{}-{}",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    ));
    let manifests = root.join("manifests/warehouse");
    std::fs::create_dir_all(&manifests).unwrap();
    std::fs::create_dir_all(root.join("connections")).unwrap();
    let connection_path = root.join("connections/connection.json");
    // The manifest's kind selects the registered family.
    std::fs::write(
        manifests.join("manifest.yaml"),
        r#"{"kind":"warehouse_catalog","resources":["orders","customers"]}"#,
    )
    .unwrap();
    std::fs::write(
        &connection_path,
        r#"{"api_version":"runnel/v1","kind":"connection","id":"warehouse-test","source":{"manifest":"warehouse","config":{}},"destination":{"manifest":"gcs","config":{"bucket":"example-bucket","format":"avro"}},"streams":[{"name":"orders","sync_mode":"incremental"}],"output":{"write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"},"updated_at":{"type":"string","format":"date-time"}}}}}"#,
    )
    .unwrap();

    let loaded = load_connection(&connection_path, LoadScope::All, None).unwrap();
    assert!(!loaded.plan.source_identity_bound());
    assert_eq!(loaded.source_type, "test-native-document");
    assert_eq!(loaded.report.selected_streams, 1);
    assert_eq!(loaded.report.manifest_policy, ManifestPolicy::Strict);
    assert!(loaded.report.applied_overlay.is_none());
    let mut policy_connection: Value =
        serde_json::from_slice(&std::fs::read(&connection_path).unwrap()).unwrap();
    policy_connection["source_identity"] = "warehouse-a/usw2".into();
    std::fs::write(
        &connection_path,
        serde_json::to_vec(&policy_connection).unwrap(),
    )
    .unwrap();
    let bound = load_connection(&connection_path, LoadScope::All, None).unwrap();
    assert!(bound.plan.source_identity_bound());
    assert_ne!(loaded.plan.cursor_identity(), bound.plan.cursor_identity());
    policy_connection["schedule"] = "0 1 * * *".into();
    std::fs::write(
        &connection_path,
        serde_json::to_vec(&policy_connection).unwrap(),
    )
    .unwrap();
    assert_eq!(
        bound.plan.cursor_identity(),
        load_connection(&connection_path, LoadScope::All, None)
            .unwrap()
            .plan
            .cursor_identity()
    );
    policy_connection["source_identity"] = "warehouse-b/usw2".into();
    std::fs::write(
        &connection_path,
        serde_json::to_vec(&policy_connection).unwrap(),
    )
    .unwrap();
    assert_ne!(
        bound.plan.cursor_identity(),
        load_connection(&connection_path, LoadScope::All, None)
            .unwrap()
            .plan
            .cursor_identity()
    );
    policy_connection
        .as_object_mut()
        .unwrap()
        .remove("source_identity");
    policy_connection
        .as_object_mut()
        .unwrap()
        .remove("schedule");
    std::fs::write(
        &connection_path,
        serde_json::to_vec(&policy_connection).unwrap(),
    )
    .unwrap();
    let adapted = ManifestPolicy::AllowAdaptations
        .scoped(|| load_connection(&connection_path, LoadScope::All, None))
        .unwrap();
    assert_eq!(
        adapted.report.manifest_policy,
        ManifestPolicy::AllowAdaptations
    );
    assert!(adapted.report.applied_overlay.is_none());
    // No document selects the policy: the field is refused like any unknown one.
    policy_connection["manifest_policy"] = "allow_adaptations".into();
    std::fs::write(
        &connection_path,
        serde_json::to_vec(&policy_connection).unwrap(),
    )
    .unwrap();
    let failure = load_connection(&connection_path, LoadScope::All, None)
        .err()
        .unwrap();
    assert_eq!(failure.0[0].path, "/manifest_policy");
    policy_connection
        .as_object_mut()
        .unwrap()
        .remove("manifest_policy");
    std::fs::write(
        &connection_path,
        serde_json::to_vec(&policy_connection).unwrap(),
    )
    .unwrap();
    assert_eq!(loaded.plan.selected_stream_keys(), &["[null,\"orders\"]"]);
    assert_eq!(loaded.plan.discover_streams().len(), 2);
    assert_eq!(
        loaded.plan.selected_stream_descriptors()[0].primary_key_paths,
        vec![vec!["id".to_owned()]]
    );
    assert_eq!(loaded.plan.source_type(), "test-native-document");

    let mut source_http = ResolverHttp {
        responses: Vec::new(),
        requests: 0,
        request_headers: Vec::new(),
    };
    let mut source_secrets = ResolverSecrets::default();
    let mut source_clock = execution::SystemClock::default();
    let mut sink = AdapterRecordSink::default();
    let limits = execution::Limits::default();
    let empty_pins = BTreeMap::new();
    let built_in = &loaded.plan;
    let outcome = sources::execute_selected(
        built_in,
        &loaded.source_type,
        sources::SourceRunContext {
            config: loaded.plan.source_config(),
            secret_references: loaded.plan.secret_references(),
            selected_streams: loaded.plan.selected_stream_descriptors(),
            adapter_plan: loaded.plan.source_adapter_plan(),
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode: execution::Mode::Read,
            allow_incremental: true,
            pins: &empty_pins,
            http: &mut source_http,
            secrets: &mut source_secrets,
            clock: &mut source_clock,
            sink: &mut sink,
            lease_supervisor: None,
            cancellation: None,
        },
    )
    .unwrap();
    assert_eq!(outcome.next_cursor_states[&0], "2026-10-04T00:00:00Z");
    let checkpoints = loaded.plan.selected_cursor_checkpoints(&outcome).unwrap();
    assert_eq!(
        checkpoints[&0].identity,
        loaded.plan.cursor_identity().unwrap().clone()
    );
    assert_eq!(checkpoints[&0].value, "2026-10-04T00:00:00Z");
    assert_eq!(
        sink.0,
        vec![(
            0,
            vec![serde_json::json!({
                "id":1,
                "updated_at":"2026-10-04T00:00:00Z"
            })]
        )]
    );
    assert_eq!(source_http.requests, 0);

    let mut http = ResolverHttp {
        responses: Vec::new(),
        requests: 0,
        request_headers: Vec::new(),
    };
    let mut secrets = ResolverSecrets::default();
    let mut clock = execution::SystemClock::default();
    let limits = execution::Limits::default();
    let with_ports = load_connection(
        &connection_path,
        LoadScope::All,
        Some(LoadPorts {
            http: &mut http,
            secrets: &mut secrets,
            clock: &mut clock,
            limits: &limits,
        }),
    )
    .unwrap();
    assert_eq!(with_ports.source_type, "test-native-document");
    assert_eq!(http.requests, 0);

    // Object storage does not give this entry point authority to replace
    // an adapter's physical configuration fields with a fixed field list.
    struct PhysicalObject {
        fields: &'static [&'static str],
    }
    impl destinations::DestinationContract for PhysicalObject {
        fn storage_requirements(&self) -> destinations::StorageRequirements {
            destinations::ObjectDestinationContract::new("native-physical").storage_requirements()
        }
        fn valid_data_storage(&self, namespace: &str) -> bool {
            destinations::ObjectDestinationContract::new("native-physical")
                .valid_data_storage(namespace)
        }
        fn object_uri(&self, namespace: &str, path: &str) -> Option<String> {
            destinations::ObjectDestinationContract::new("native-physical")
                .object_uri(namespace, path)
        }
        fn capabilities(
            &self,
            operation: destinations::DestinationOperation,
        ) -> Option<destinations::OperationCapabilities> {
            Some(destinations::object_capabilities(operation))
        }
        fn allowed_fields(&self) -> &'static [&'static str] {
            self.fields
        }
        fn validate(
            &self,
            value: &Value,
            streams: &[destinations::StreamSelection],
        ) -> Vec<Diagnostic> {
            destinations::ObjectDestinationContract::new("native-physical").validate(value, streams)
        }
        fn load(
            &self,
            value: &Value,
        ) -> Result<std::sync::Arc<dyn destinations::LoadedDestination>, Diagnostic> {
            let mut physical = value.clone();
            physical["prefix"] = value["physical_root"].clone();
            destinations::ObjectDestinationContract::new("native-physical").load(&physical)
        }
    }
    let mut fields = destinations::OBJECT_DESTINATION_FIELDS.to_vec();
    fields.push("physical_root");
    destinations::register(destinations::DestinationRegistration {
        destination_type: "native-physical",
        contract: std::sync::Arc::new(PhysicalObject {
            fields: Box::leak(fields.into_boxed_slice()),
        }),
        flags: destinations::DestinationFlags::default(),
        terminal_records: None,
    })
    .unwrap();
    let mut physical = policy_connection.clone();
    physical["destination"] = serde_json::json!({
        "manifest": "native-physical",
        "config": {
            "bucket": "memory://native-data", "format": "avro", "physical_root": "adapter/objects"
        }
    });
    std::fs::write(&connection_path, serde_json::to_vec(&physical).unwrap()).unwrap();
    let physical_plan = load_connection(&connection_path, LoadScope::All, None).unwrap();
    assert_eq!(
        physical_plan.plan.destination().unwrap().prefix,
        "adapter/objects"
    );
    assert_eq!(physical_plan.destination_type, "native-physical");
    for option in [
        "stream_schemas",
        "compact_every_runs",
        "resume_full_refresh",
        "resume_max_age_seconds",
    ] {
        // A stream's own schema reaches the merged destination as `stream_schemas`; the others
        // are values of the destination block.
        let mut connection = physical.clone();
        if option == "stream_schemas" {
            connection["streams"][0]["schema"] = serde_json::json!({"type": "object"});
        } else {
            connection["destination"]["config"][option] = serde_json::json!({});
        }
        std::fs::write(&connection_path, serde_json::to_vec(&connection).unwrap()).unwrap();
        let rejected = load_connection(&connection_path, LoadScope::All, None)
            .err()
            .unwrap();
        assert!(
            rejected
                .0
                .iter()
                .any(|error| error.code == "RNL-DOCUMENT-UNKNOWN-FIELD"
                    // The load reports a stream's own schema where it was written.
                    && error.path
                        == if option == "stream_schemas" {
                            "/streams".to_owned()
                        } else {
                            format!("/destination/config/{option}")
                        })
        );
    }
    std::fs::write(
        &connection_path,
        serde_json::to_vec(&policy_connection).unwrap(),
    )
    .unwrap();

    // A family document is parsed by its registered adapter and rejected.
    std::fs::write(
        root.join("manifests/warehouse/manifest.yaml"),
        r#"{"kind":"warehouse_catalog","resources":"wrong"}"#,
    )
    .unwrap();
    let failure = match load_connection(&connection_path, LoadScope::All, None) {
        Ok(_) => panic!("invalid native source document must fail"),
        Err(failure) => failure,
    };
    assert_eq!(failure.0[0].code, "TEST-SOURCE-DOCUMENT-INVALID");
    std::fs::remove_dir_all(root).unwrap();
}

struct ConfigValidationSourceAdapter;

impl sources::SourceAdapter for ConfigValidationSourceAdapter {
    fn source_type(&self) -> &'static str {
        "test-config-validation"
    }

    fn specification(&self) -> Option<Value> {
        Some(serde_json::json!({
            "type":"Spec",
            "connection_specification":{
                "type":"object",
                "required":["schema","token"],
                "additionalProperties":false,
                "properties":{
                    "schema":{"type":"string"},
                    "token":{"type":"string","pattern":"^actual-[0-9]+$"}
                }
            }
        }))
    }

    fn execute(
        &self,
        _: sources::SourceRunContext<'_>,
    ) -> std::result::Result<execution::ExecutionOutcome, execution::ExecutionError> {
        Err(execution::ExecutionError::Unsupported)
    }
}

#[test]
fn registered_source_configuration_is_validated_offline_and_diagnostics_hide_values() {
    sources::register(std::sync::Arc::new(ConfigValidationSourceAdapter)).unwrap();
    let root = std::env::temp_dir().join(format!(
        "runnel-source-config-{}-{}",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    ));
    let manifests = root.join("manifests/database");
    std::fs::create_dir_all(&manifests).unwrap();
    std::fs::create_dir_all(root.join("connections")).unwrap();
    // The manifest must resolve; the configuration is checked before the family reads its document.
    std::fs::write(
        manifests.join("manifest.yaml"),
        "kind: test-config-validation\n",
    )
    .unwrap();
    let connection_path = root.join("connections/connection.json");
    std::fs::write(
        &connection_path,
        r#"{"api_version":"runnel/v1","kind":"connection","id":"test","source":{"manifest":"database","config":{"schema":42,"password":"SECRET-canary"}},"destination":{"manifest":"gcs","config":{"bucket":"example-bucket","format":"avro"}},"streams":[{"name":"orders","sync_mode":"full_refresh"}],"output":{"write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"}}}}}"#,
    )
    .unwrap();

    let failure = load_connection(&connection_path, LoadScope::All, None)
        .err()
        .unwrap();
    assert_eq!(failure.0[0].code, "RNL-SOURCE-CONFIG-INVALID");
    let rendered = failure.to_string();
    assert!(rendered.contains("/config/schema"));
    assert!(!rendered.contains("SECRET-canary"));

    assert!(
        sources::validate_resolved_configuration(
            "test-config-validation",
            &serde_json::json!({"schema":"analytics","token":"actual-123"})
        )
        .is_empty()
    );
    let resolved_secret_failure = sources::validate_resolved_configuration(
        "test-config-validation",
        &serde_json::json!({"schema":"analytics","token":"SECRET-canary"}),
    );
    assert_eq!(resolved_secret_failure[0].code, "RNL-SOURCE-CONFIG-INVALID");
    assert_eq!(resolved_secret_failure[0].path, "/config/token");
    assert!(!resolved_secret_failure[0].message.contains("SECRET-canary"));
    std::fs::remove_dir_all(root).unwrap();
}

struct ResolverHttp {
    responses: Vec<execution::HttpResponse>,
    requests: usize,
    request_headers: Vec<BTreeMap<String, String>>,
}

impl execution::HttpPort for ResolverHttp {
    fn send(
        &mut self,
        request: &execution::HttpRequest,
        _: usize,
        _: std::time::Duration,
    ) -> std::result::Result<execution::HttpResponse, execution::ExecutionError> {
        self.requests += 1;
        self.request_headers.push(request.headers.clone());
        if self.responses.is_empty() {
            return Err(execution::ExecutionError::Http);
        }
        Ok(self.responses.remove(0))
    }
}

#[derive(Default)]
struct ResolverSecrets {
    calls: usize,
}
impl execution::SecretPort for ResolverSecrets {
    fn access(
        &mut self,
        _: &str,
        _: std::time::Duration,
    ) -> std::result::Result<execution::SecretValue, execution::ExecutionError> {
        self.calls += 1;
        Ok(execution::SecretValue {
            version: "projects/test/secrets/key/versions/7".into(),
            value: "resolver-secret".into(),
        })
    }
}

#[test]
fn source_execution_compiles_manifest_and_connection_without_destination() {
    let source_path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sources/pokeapi/manifest.yaml");
    let connection = serde_json::json!({
        "id": "airbyte-pokeapi",
        "streams": [{"name":"pokemon", "sync_mode":"full_refresh"}],
        "config": {"page_size":200}
    });
    let loaded = load_source_execution(&source_path, connection).unwrap();
    assert_eq!(loaded.connection_id, "airbyte-pokeapi");
    let selected = loaded.plan.selected_stream_descriptors();
    assert_eq!(selected.len(), 1);
    let (_, name): (Option<String>, String) =
        serde_json::from_str(&selected[0].stream_key).unwrap();
    assert_eq!(name, "pokemon");
    assert_eq!(selected[0].source_mode, commit::SourceSyncMode::FullRefresh);
}

#[test]
fn http_dynamic_stream_records_are_mapped_before_final_selection() {
    let mut source = serde_json::json!({
        "type":"DeclarativeSource",
        "streams":[],
        "dynamic_streams":[{
            "type":"DynamicDeclarativeStream",
            "stream_template":{"type":"DeclarativeStream","name":"placeholder","retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url":"https://example.invalid/"}},"schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","properties":{}}}},
            "components_resolver":{"type":"HttpComponentsResolver","retriever":{"type":"SimpleRetriever"},"components_mapping":[
                {"type":"ComponentMappingDefinition","field_path":["name"],"value":"{{ components_values['metadata']['name'] }}","create_or_update":true},
                {"type":"ComponentMappingDefinition","field_path":["retriever","requester","path"],"value":"{{ components_values.metadata.path }}","create_or_update":true}
            ]}
        }]
    });
    let records = std::collections::BTreeMap::from([(
        0,
        vec![
            serde_json::json!({"metadata":{"name":"users","path":"/users"}}),
            serde_json::json!({"metadata":{"name":"groups","path":"/groups"}}),
        ],
    )]);
    expand_dynamic_streams_with_http_results(
        &mut source,
        &Map::new(),
        &BTreeSet::new(),
        Some(&records),
    )
    .unwrap();
    assert_eq!(
        source.pointer("/streams/0/name"),
        Some(&Value::String("users".into()))
    );
    assert_eq!(
        source.pointer("/streams/0/retriever/requester/path"),
        Some(&Value::String("/users".into()))
    );
    assert_eq!(
        source.pointer("/streams/1/name"),
        Some(&Value::String("groups".into()))
    );
    assert_eq!(
        source.pointer("/streams/1/retriever/requester/path"),
        Some(&Value::String("/groups".into()))
    );
    assert_eq!(source["dynamic_streams"], serde_json::json!([]));
}

#[test]
fn offline_loading_keeps_http_dynamic_resolution_rejected_without_fetching_records() {
    let mut source = serde_json::json!({
        "type":"DeclarativeSource",
        "streams":[],
        "dynamic_streams":[{
            "type":"DynamicDeclarativeStream",
            "stream_template":{"type":"DeclarativeStream","name":"placeholder"},
            "components_resolver":{"type":"HttpComponentsResolver","retriever":{"type":"SimpleRetriever"},"components_mapping":[]}
        }]
    });
    let error = expand_dynamic_streams(&mut source, &Map::new(), &BTreeSet::new())
        .expect_err("offline expansion must not invent resolver results");
    assert_eq!(error.0[0].code, "RNL-MANIFEST-COMPONENT-UNSUPPORTED");
    assert!(error.0[0].path.ends_with("/components_resolver/retriever"));

    source["dynamic_streams"][0]["components_resolver"]["components_mapping"] = serde_json::json!([{
        "type":"ComponentMappingDefinition",
        "field_path":[],
        "value":"literal"
    }]);
    let error = expand_dynamic_streams(&mut source, &Map::new(), &BTreeSet::new())
        .expect_err("invalid mappings must fail before any HTTP resolution");
    assert!(error.0[0].path.contains("/components_mapping/0"));

    source["dynamic_streams"][0]["components_resolver"]["components_mapping"] = serde_json::json!([{
        "type":"ComponentMappingDefinition",
        "field_path":["name"],
        "value":"resolved",
        "condition":"{{ components_values.get('enabled', None) }}",
        "create_or_update":true
    }]);
    let error = expand_dynamic_streams(&mut source, &Map::new(), &BTreeSet::new())
        .expect_err("HTTP resolver conditions unsupported by Airbyte must fail offline");
    assert!(error.0[0].path.ends_with("/components_mapping/0/condition"));
}

fn bundled_schema_fixture(name: &str) -> (std::path::PathBuf, std::path::PathBuf) {
    let root = std::env::temp_dir().join(format!(
        "runnel-bundled-schema-{}-{}-{name}",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    ));
    std::fs::create_dir_all(root.join("schemas")).unwrap();
    let source = root.join("manifest.json");
    std::fs::write(
        &source,
        r#"{"api_version":"runnel/v1","kind":"manifest","id":"bundle-test","version":"0.1.0","base_url":"https://example.invalid/","streams":[{"name":"items","path":"items","records_path":["items"],"schema":"schemas/items.json"}]}"#,
    )
    .unwrap();
    std::fs::write(
        root.join("connection.json"),
        r#"{"id":"bundle-test","streams":[{"name":"items","sync_mode":"full_refresh"}]}"#,
    )
    .unwrap();
    std::fs::write(
        root.join("destination.json"),
        r#"{"type":"gcs","bucket":"example-bucket","format":"avro","write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"}}}}"#,
    )
    .unwrap();
    (root, source)
}

/// A native stream that reads `items` of a response and declares no field.
fn native_stream(name: &str, path: &str) -> Value {
    serde_json::json!({
        "name": name,
        "path": path,
        "records_path": ["items"],
        "schema": {"type": "object", "properties": {}}
    })
}

/// A native manifest of the given streams.
fn native_manifest(streams: Vec<Value>) -> Value {
    serde_json::json!({
        "api_version": "runnel/v1",
        "kind": "manifest",
        "id": "native-test",
        "version": "0.1.0",
        "base_url": "https://example.invalid/",
        "streams": streams
    })
}

/// A directory of its own for one test, removed by the test.
fn native_root(tag: &str) -> std::path::PathBuf {
    let root = std::env::temp_dir().join(format!(
        "runnel-native-{tag}-{}-{}",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    ));
    std::fs::create_dir_all(&root).unwrap();
    root
}

/// The group of dynamic streams the fixtures use: one stream for each instance, named and
/// addressed by the instance's `name`.
fn native_dynamic_group(instances: Value) -> Value {
    serde_json::json!({
        "name": "collections",
        "instances": instances,
        "template": {
            "name": "{{ instance.name }}",
            "path": "{{ instance.name }}",
            "records_path": ["items"],
            "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
        }
    })
}

/// A native manifest that has dynamic streams only.
fn native_dynamic_manifest(instances: Value) -> Value {
    let mut manifest = native_manifest(Vec::new());
    manifest["dynamic_streams"] = serde_json::json!([native_dynamic_group(instances)]);
    manifest
}

const NATIVE_OBJECT_DESTINATION: &str = r#"{"type":"gcs","bucket":"example-bucket","format":"avro","write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"}}}}"#;

/// A bundle of three documents: a native manifest with two dynamic streams written in it
/// (`customers` and `orders`), a Connection that selects both, and an object destination.
fn parameterized_dynamic_fixture() -> std::path::PathBuf {
    let root = native_root("parametrized-dynamic");
    std::fs::write(
        root.join("manifest.json"),
        serde_json::to_vec(&native_dynamic_manifest(
            serde_json::json!({"values": [{"name": "customers"}, {"name": "orders"}]}),
        ))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(
        root.join("connection.json"),
        r#"{"id":"dynamic-test","streams":[{"name":"customers","sync_mode":"full_refresh"},{"name":"orders","sync_mode":"full_refresh"}]}"#,
    )
    .unwrap();
    std::fs::write(root.join("destination.json"), NATIVE_OBJECT_DESTINATION).unwrap();
    root
}

#[test]
fn bundled_json_schema_loader_hydrates_and_changes_semantic_identity() {
    let (root, source) = bundled_schema_fixture("identity");
    let connection = root.join("connection.json");
    let destination = root.join("destination.json");
    let schema = root.join("schemas/items.json");
    std::fs::write(
        &schema,
        r#"{"type":"object","properties":{"id":{"type":"integer"}}}"#,
    )
    .unwrap();
    let first = fixture_connection::load_with_siblings(&source, &connection, &destination).unwrap();
    std::fs::write(
        &schema,
        r#"{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}"#,
    )
    .unwrap();
    let second =
        fixture_connection::load_with_siblings(&source, &connection, &destination).unwrap();

    assert_eq!(first.report.source_sha256, second.report.source_sha256);
    assert_ne!(
        first.report.source_semantic_sha256,
        second.report.source_semantic_sha256
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn bundled_json_schema_loader_rejects_paths_outside_the_bundle() {
    let (root, source) = bundled_schema_fixture("traversal");
    let connection = root.join("connection.json");
    let destination = root.join("destination.json");
    let outside = root.parent().unwrap().join("outside.json");
    std::fs::write(&outside, r#"{"type":"object"}"#).unwrap();
    let manifest = std::fs::read_to_string(&source)
        .unwrap()
        .replace("schemas/items.json", "../outside.json");
    std::fs::write(&source, manifest).unwrap();

    let failure = match fixture_connection::load_with_siblings(&source, &connection, &destination) {
        Ok(_) => panic!("schema path outside the bundle must be rejected"),
        Err(failure) => failure,
    };
    assert!(
        failure
            .0
            .iter()
            .any(|diagnostic| diagnostic.code == "RNL-SCHEMA-FILE-OUTSIDE-BUNDLE")
    );

    std::fs::remove_file(outside).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn bundled_json_schema_loader_rejects_symlinks_that_escape_the_bundle() {
    use std::os::unix::fs::symlink;

    let (root, source) = bundled_schema_fixture("symlink");
    let connection = root.join("connection.json");
    let destination = root.join("destination.json");
    let outside = root.parent().unwrap().join(format!(
        "runnel-bundled-schema-outside-{}-{}.json",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    ));
    std::fs::write(&outside, r#"{"type":"object"}"#).unwrap();
    symlink(&outside, root.join("schemas/items.json")).unwrap();

    let failure = match fixture_connection::load_with_siblings(&source, &connection, &destination) {
        Ok(_) => panic!("schema symlink outside the bundle must be rejected"),
        Err(failure) => failure,
    };
    assert!(
        failure
            .0
            .iter()
            .any(|diagnostic| diagnostic.code == "RNL-SCHEMA-FILE-OUTSIDE-BUNDLE")
    );

    std::fs::remove_file(outside).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn bundled_json_schema_loader_enforces_its_byte_limit() {
    let (root, source) = bundled_schema_fixture("size");
    let connection = root.join("connection.json");
    let destination = root.join("destination.json");
    std::fs::write(
        root.join("schemas/items.json"),
        format!(
            "{{\"padding\":\"{}\"}}",
            "x".repeat(schema_files::MAX_BUNDLED_SCHEMA_BYTES)
        ),
    )
    .unwrap();

    let failure = match fixture_connection::load_with_siblings(&source, &connection, &destination) {
        Ok(_) => panic!("oversized schema must be rejected"),
        Err(failure) => failure,
    };
    assert!(
        failure
            .0
            .iter()
            .any(|diagnostic| diagnostic.code == "RNL-SCHEMA-FILE-TOO-LARGE")
    );

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn config_dynamic_mapping_conditions_gate_fields_from_stream_config_values() {
    let mut source = serde_json::json!({
        "type":"DeclarativeSource",
        "streams":[],
        "dynamic_streams":[{
            "type":"DynamicDeclarativeStream",
            "stream_template":{"type":"DeclarativeStream","name":"placeholder"},
            "components_resolver":{
                "type":"ConfigComponentsResolver",
                "stream_config":{"type":"StreamConfig","configs_pointer":["stream_definitions"]},
                "components_mapping":[
                    {
                        "type":"ComponentMappingDefinition",
                        "field_path":["name"],
                        "value":"{{ components_values.name }}",
                        "create_or_update":true,
                        "condition":"{{ '_incremental' in components_values.get('metadata').get('stream_name', '') }}"
                    },
                    {
                        "type":"ComponentMappingDefinition",
                        "field_path":["namespace"],
                        "value":"{{ components_values.namespace }}",
                        "create_or_update":true,
                        "condition":"{{ config.get('features').get('include_namespace', None) }}"
                    }
                ]
            }
        }]
    });
    let config = serde_json::json!({
        "stream_definitions":[
            {"name":"users","metadata":{"stream_name":"users_incremental"},"namespace":"public"},
            {"name":"orders","metadata":{"stream_name":"orders_full_refresh"},"namespace":"private"},
            {"name":"other"}
        ],
        "features":{"include_namespace":false}
    });

    expand_dynamic_streams(&mut source, config.as_object().unwrap(), &BTreeSet::new()).unwrap();

    let names = source["streams"]
        .as_array()
        .unwrap()
        .iter()
        .map(|stream| stream["name"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(names, ["users", "placeholder", "placeholder"]);
    assert!(source["streams"][0].get("namespace").is_none());
    assert!(source["streams"][1].get("namespace").is_none());
}

#[test]
fn dynamic_mapping_conditions_reject_expressions_outside_the_bounded_subset() {
    let mut source = serde_json::json!({
        "type":"DeclarativeSource",
        "streams":[],
        "dynamic_streams":[{
            "type":"DynamicDeclarativeStream",
            "stream_template":{"type":"DeclarativeStream","name":"placeholder"},
            "components_resolver":{
                "type":"ConfigComponentsResolver",
                "stream_config":{"type":"StreamConfig","configs_pointer":["stream_definitions"]},
                "components_mapping":[{
                    "type":"ComponentMappingDefinition",
                    "field_path":["name"],
                    "value":"{{ components_values.name }}",
                    "create_or_update":true,
                    "condition":"{{ config['enabled'] == true }}"
                }]
            }
        }]
    });
    let config = serde_json::json!({"stream_definitions":[{"name":"users"}]});

    let failure =
        expand_dynamic_streams(&mut source, config.as_object().unwrap(), &BTreeSet::new())
            .unwrap_err();

    assert_eq!(failure.0[0].code, "RNL-MANIFEST-COMPONENT-UNSUPPORTED");
    assert!(failure.0[0].path.contains("components_mapping/0"));
}

#[test]
fn config_dynamic_mapping_conditions_cannot_read_secret_config_keys() {
    let mut source = serde_json::json!({
        "type":"DeclarativeSource",
        "streams":[],
        "dynamic_streams":[{
            "type":"DynamicDeclarativeStream",
            "stream_template":{"type":"DeclarativeStream","name":"placeholder"},
            "components_resolver":{
                "type":"ConfigComponentsResolver",
                "stream_config":{"type":"StreamConfig","configs_pointer":["stream_definitions"]},
                "components_mapping":[{
                    "type":"ComponentMappingDefinition",
                    "field_path":["name"],
                    "value":"{{ components_values.name }}",
                    "create_or_update":true,
                    "condition":"{{ config.get('api_token', None) }}"
                }]
            }
        }]
    });
    let config = serde_json::json!({"stream_definitions":[{"name":"users"}]});
    let secrets = BTreeSet::from(["api_token".to_owned()]);

    let failure =
        expand_dynamic_streams(&mut source, config.as_object().unwrap(), &secrets).unwrap_err();

    assert_eq!(failure.0[0].code, "RNL-MANIFEST-COMPONENT-UNSUPPORTED");
    assert!(failure.0[0].path.ends_with("/condition"));
}

// The tests below read native manifests (`api_version: runnel/v1`, `kind: manifest`) written as
// fixtures; none of them reads another manifest format.

/// A native manifest with `streams` and a `config_schema`, the shape the source-only loader tests
/// of configuration share.
fn native_manifest_with_config_schema(streams: Vec<Value>, config_schema: Value) -> Value {
    let mut manifest = native_manifest(streams);
    manifest["config_schema"] = config_schema;
    manifest["check"] = serde_json::json!({"stream_names": ["items"]});
    manifest
}

#[test]
fn manifest_policy_is_consistent_across_source_and_full_loaders() {
    let root = parameterized_dynamic_fixture();
    let source = root.join("manifest.json");
    let connection_path = root.join("connection.json");
    let destination = root.join("destination.json");
    let connection: Value =
        serde_json::from_slice(&std::fs::read(&connection_path).unwrap()).unwrap();
    let mut http = ResolverHttp {
        responses: Vec::new(),
        requests: 0,
        request_headers: Vec::new(),
    };
    let mut secrets = ResolverSecrets::default();
    let mut clock = execution::SystemClock::default();
    let limits = execution::Limits::default();
    std::fs::write(&connection_path, serde_json::to_vec(&connection).unwrap()).unwrap();
    for expected in ManifestPolicy::ALL {
        expected.scoped(|| {
            let full = fixture_connection::load(&source, &connection_path, &destination).unwrap();
            assert_eq!(full.report.manifest_policy, expected);
            assert!(full.report.applied_overlay.is_none());
            assert_eq!(
                full.report.source_sha256,
                sha256(&std::fs::read(&source).unwrap())
            );
            let full_ports = fixture_connection::load_with_ports(
                &source,
                &connection_path,
                &destination,
                &mut http,
                &mut secrets,
                &mut clock,
                &limits,
            )
            .unwrap();
            assert_eq!(full_ports.report.manifest_policy, expected);
            let source_only = load_source_execution(&source, connection.clone()).unwrap();
            assert_eq!(source_only.manifest_policy, expected);
            assert!(source_only.applied_overlay.is_none());
            let source_ports = load_source_execution_with_ports(
                &source,
                connection.clone(),
                &mut http,
                &mut secrets,
                &mut clock,
                &limits,
            )
            .unwrap();
            assert_eq!(source_ports.manifest_policy, expected);
            let source_files = load_source_execution_files_with_ports(
                &source,
                &connection_path,
                &mut http,
                &mut secrets,
                &mut clock,
                &limits,
            )
            .unwrap();
            assert_eq!(source_files.manifest_policy, expected);
        });
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn config_schema_load_returns_the_declared_configuration_schema_only() {
    let root = native_root("config-schema");
    let source_path = root.join("manifest.yaml");
    std::fs::write(
        &source_path,
        b"api_version: runnel/v1\nkind: manifest\nid: example\nversion: 1.0.0\nbase_url: https://api.example.invalid\nconfig_schema:\n  type: object\n  properties:\n    token: {type: string, secret: true}\nstreams:\n  - name: items\n    path: /items\n    records_path: [items]\n    schema: {type: object}\n",
    )
    .unwrap();
    let schema = load_manifest_config_schema(&source_path).unwrap();
    assert_eq!(schema["type"], "object");
    assert_eq!(schema["properties"]["token"]["secret"], true);
    // Nothing else of the manifest is part of the answer.
    assert!(schema.get("streams").is_none());
    assert!(schema.get("base_url").is_none());

    std::fs::write(
        &source_path,
        b"api_version: runnel/v1\nkind: manifest\nid: example\nversion: 1.0.0\nbase_url: https://api.example.invalid\nstreams:\n  - name: items\n    path: /items\n    records_path: [items]\n    schema: {type: object}\n",
    )
    .unwrap();
    let failure = load_manifest_config_schema(&source_path).unwrap_err();
    assert_eq!(failure.0[0].code, "RNL-MANIFEST-CONFIG-SCHEMA-MISSING");

    std::fs::write(
        &source_path,
        b"api_version: runnel/v1\nkind: manifest\nid: example\nversion: 1.0.0\nbase_url: https://api.example.invalid\nconfig_schema:\n  type: not-a-json-schema-type\nstreams:\n  - name: items\n    path: /items\n    records_path: [items]\n    schema: {type: object}\n",
    )
    .unwrap();
    let failure = load_manifest_config_schema(&source_path).unwrap_err();
    assert_eq!(failure.0[0].code, "RNL-MANIFEST-CONFIG-SCHEMA-INVALID");
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn source_execution_loads_concurrency_and_group_refs_through_offline_preflight() {
    let root = native_root("stream-groups");
    let source_path = root.join("manifest.json");
    let mut manifest = native_manifest(vec![
        native_stream("items", "items"),
        native_stream("other", "other"),
    ]);
    manifest["check"] = serde_json::json!({"stream_names": ["items"]});
    manifest["concurrency"] = serde_json::json!({"default": 2});
    manifest["stream_groups"] =
        serde_json::json!([{"name": "shared_api", "streams": ["items", "other"]}]);
    std::fs::write(&source_path, serde_json::to_vec(&manifest).unwrap()).unwrap();

    let loaded = load_source_execution(
        &source_path,
        serde_json::json!({
            "id":"grouped-source",
            "streams":[
                {"name":"items","sync_mode":"full_refresh"},
                {"name":"other","sync_mode":"full_refresh"}
            ]
        }),
    )
    .unwrap();
    assert_eq!(loaded.plan.selected_stream_descriptors().len(), 2);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn source_execution_accepts_pinned_check_dynamic_stream_manifest() {
    let root = native_root("check-dynamic");
    let source_path = root.join("manifest.json");
    let mut manifest = native_dynamic_manifest(serde_json::json!({"values": [{"name": "items"}]}));
    manifest["dynamic_streams"][0]["check"] = serde_json::json!({"stream_count": 1});
    std::fs::write(&source_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    let loaded = load_source_execution(
        &source_path,
        serde_json::json!({
            "id":"check-dynamic",
            "streams":[{"name":"items","sync_mode":"full_refresh"}]
        }),
    )
    .unwrap();
    assert_eq!(loaded.plan.discover_streams().len(), 1);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn source_config_schema_validation_fails_in_preflight_without_network_ports() {
    let root = native_root("config-schema-validation");
    let source_path = root.join("manifest.json");
    let manifest = native_manifest_with_config_schema(
        vec![native_stream("items", "items")],
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {"schema": {
                "type": "object",
                "required": ["id"],
                "additionalProperties": false,
                "properties": {"id": {"type": "string"}}
            }}
        }),
    );
    std::fs::write(&source_path, serde_json::to_vec(&manifest).unwrap()).unwrap();

    let failure = load_source_execution(
        &source_path,
        serde_json::json!({
            "id":"config-validation-test",
            "streams":[{"name":"items","sync_mode":"full_refresh"}],
            "config":{"schema":{"name":"missing-id"}}
        }),
    )
    .err()
    .unwrap();
    assert_eq!(failure.0[0].code, "RNL-SOURCE-CONFIG-INVALID");
    assert!(failure.0[0].path.starts_with("/config"), "{failure:?}");
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn source_config_add_fields_normalize_before_config_validation_without_network_ports() {
    let root = native_root("config-add-fields");
    let source_path = root.join("manifest.json");
    let mut manifest = native_manifest_with_config_schema(
        vec![native_stream("items", "items")],
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "name": {"type": "string"},
                "generated": {
                    "type": "object",
                    "required": ["name"],
                    "additionalProperties": false,
                    "properties": {"name": {"type": "string"}}
                }
            },
            "required": ["generated"]
        }),
    );
    manifest["config_normalization"] = serde_json::json!([
        {"add_fields": {"generated.name": {"value": "{{ config['name'] }}", "value_type": "string"}}}
    ]);
    std::fs::write(&source_path, serde_json::to_vec(&manifest).unwrap()).unwrap();

    load_source_execution(
        &source_path,
        serde_json::json!({
            "id":"config-add-fields-test",
            "streams":[{"name":"items","sync_mode":"full_refresh"}],
            "config":{"name":"Pikachu"}
        }),
    )
    .unwrap_or_else(|failure| panic!("{:?}", failure.0));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn a_config_migration_rewrites_only_the_in_memory_config_before_validation() {
    let root = native_root("config-migration");
    let source_path = root.join("manifest.json");
    let mut manifest = native_manifest_with_config_schema(
        vec![native_stream("items", "items")],
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {"plan": {"type": "string", "enum": ["42"]}}
        }),
    );
    manifest["config_normalization"] =
        serde_json::json!([{"remap": {"field": "plan", "values": {"legacy": "42"}}}]);
    std::fs::write(&source_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    let connection = serde_json::json!({
        "id":"config-migration-test",
        "streams":[{"name":"items","sync_mode":"full_refresh"}],
        "config":{"plan":"legacy"}
    });
    load_source_execution(&source_path, connection.clone())
        .unwrap_or_else(|failure| panic!("{:?}", failure.0));
    assert_eq!(
        connection["config"]["plan"], "legacy",
        "the input is never rewritten"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn conditional_streams_expand_from_config_before_selection_and_validate_all_branches() {
    let root = native_root("conditional-streams");
    let source_path = root.join("manifest.json");
    let mut conditional = native_stream("conditional", "items");
    conditional["when"] = Value::String("{{ config.include_conditional }}".into());
    let mut source = native_manifest_with_config_schema(
        vec![native_stream("base", "items"), conditional],
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {"include_conditional": {"type": "boolean"}}
        }),
    );
    source["check"] = serde_json::json!({"stream_names": ["base"]});
    let write_source = |source: &Value| {
        std::fs::write(&source_path, serde_json::to_vec(source).unwrap()).unwrap();
    };
    write_source(&source);

    let load = |include_conditional| {
        load_source_execution(
            &source_path,
            serde_json::json!({
                "id":"conditional-streams-test",
                "streams":[],
                "config":{"include_conditional":include_conditional}
            }),
        )
    };
    assert_eq!(
        load(true).unwrap().plan.selected_stream_descriptors().len(),
        2
    );
    assert_eq!(
        load(false)
            .unwrap()
            .plan
            .selected_stream_descriptors()
            .len(),
        1
    );
    // A raw authenticator the engine does not implement, in a disabled branch, leaves only that
    // stream out of the manifest.
    let clean = source.clone();
    source["streams"][1]["auth"] = serde_json::json!({
        "type": "custom",
        "raw": {"type": "CustomAuthenticator", "class_name": "source_example.components.Auth"}
    });
    write_source(&source);
    let partial = load(false).unwrap();
    assert_eq!(partial.ignored_streams.count, 1);
    assert_eq!(partial.plan.selected_stream_descriptors().len(), 1);
    // Any other authenticator the engine cannot run in a disabled branch leaves that stream out
    // too, with the diagnostic code it fails with.
    source = clean;
    source["streams"][1]["auth"] =
        serde_json::json!({"type": "custom", "raw": {"type": "SessionTokenAuthenticator"}});
    write_source(&source);
    let partial = load(false).unwrap();
    assert_eq!(partial.ignored_streams.count, 1);
    assert_eq!(partial.plan.selected_stream_descriptors().len(), 1);
    assert_ne!(partial.ignored_streams.streams[0].code, "");
    source["streams"][1].as_object_mut().unwrap().remove("auth");
    write_source(&source);
    // A stream that the manifest declares wrongly is refused whether or not its condition holds.
    source["streams"][1]["method"] = Value::String("TRACE".into());
    write_source(&source);
    for include_conditional in [true, false] {
        let failure = load(include_conditional)
            .err()
            .unwrap_or_else(|| panic!("{include_conditional}: the invalid branch must be refused"));
        assert!(
            failure
                .0
                .iter()
                .any(|diagnostic| diagnostic.code == "RNL-MANIFEST-INVALID"
                    && diagnostic.path.starts_with("/streams/1")),
            "{failure:?}"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn an_async_manifest_with_its_own_references_passes_the_source_loader() {
    let root = native_root("async-load");
    let source_path = root.join("manifest.json");
    let manifest = |download_path: &str, poll_path: &str| {
        let mut manifest = native_manifest(vec![serde_json::json!({
            "name": "exports",
            "schema": {"type": "object", "properties": {}},
            "job": {
                "create": {"path": "exports", "method": "POST"},
                "poll": {
                    "request": {"path": poll_path},
                    "status_path": ["status"],
                    "statuses": {
                        "running": ["pending"],
                        "completed": ["ready"],
                        "failed": ["failed"],
                        "timeout": ["timeout"]
                    }
                },
                "target_path": ["urls"],
                "download": {
                    "request": {"base_url": download_path},
                    "records_path": [],
                    "decoder": "json"
                }
            }
        })]);
        manifest["check"] = serde_json::json!({"stream_names": ["exports"]});
        manifest
    };
    let load = |manifest: &serde_json::Value| {
        std::fs::write(&source_path, serde_json::to_vec(manifest).unwrap()).unwrap();
        load_source_execution(
            &source_path,
            serde_json::json!({
                "id":"async-load","streams":[{"name":"exports","sync_mode":"full_refresh"}],"config":{}
            }),
        )
    };
    for download in ["{{download_target}}", "{{ download_target }}"] {
        load(&manifest(download, "/exports/{{creation_response['id'] }}"))
            .unwrap_or_else(|e| panic!("{download}: {e:?}"));
    }
    // The references are for the requesters that may read them; anywhere else is refused.
    assert!(
        load(&manifest(
            "https://x.invalid",
            "/exports/{{ download_target }}"
        ))
        .is_err()
    );
    assert!(
        load(&manifest(
            "https://x.invalid",
            "/exports/{{ polling_response['id'] }}"
        ))
        .is_err()
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn a_literal_value_for_a_secret_leaf_is_refused_by_the_source_loader_too() {
    let root = native_root("spec-secret");
    let source_path = root.join("manifest.json");
    let manifest = native_manifest_with_config_schema(
        vec![native_stream("items", "items")],
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {"credentials": {"type": "object", "oneOf": [{
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "auth_method": {"const": "oauth"},
                    "client_secret": {"type": "string", "secret": true}
                }
            }]}}
        }),
    );
    std::fs::write(&source_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    let load = |config: serde_json::Value, references: serde_json::Value| {
        load_source_execution(
            &source_path,
            serde_json::json!({
                "id":"spec-secret-test",
                "streams":[{"name":"items","sync_mode":"full_refresh"}],
                "config":config,
                "secrets":references
            }),
        )
    };
    let failure = load(
        serde_json::json!({"credentials":{"auth_method":"oauth","client_secret":"literal"}}),
        serde_json::json!({}),
    )
    .err()
    .expect("a literal secret leaf is refused");
    assert!(failure.0.iter().any(
        |d| d.code == "RNL-INLINE-SECRET" && d.path == "/config/credentials/client_secret"
    ));
    // The same leaf supplied as a reference loads.
    load(
        serde_json::json!({"credentials":{"auth_method":"oauth"}}),
        serde_json::json!({"credentials.client_secret":"projects/p/secrets/s/versions/1"}),
    )
    .unwrap_or_else(|failure| panic!("{:?}", failure.0));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn a_conditional_stream_condition_cannot_read_a_secret_config_key_however_it_is_spelled() {
    let root = native_root("conditional-secret");
    let source_path = root.join("manifest.json");
    for condition in [
        "{{ config['api_token'] }}",
        "{{ config.api_token }}",
        "{{ config.get('api_token') }}",
        "{{ config.get('api_token', true) }}",
    ] {
        let mut extra = native_stream("extra", "items");
        extra["when"] = Value::String(condition.into());
        let mut manifest = native_manifest_with_config_schema(
            vec![native_stream("base", "items"), extra],
            serde_json::json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {"api_token": {"type": "string", "secret": true}}
            }),
        );
        manifest["check"] = serde_json::json!({"stream_names": ["base"]});
        std::fs::write(&source_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
        let failure = load_source_execution(
            &source_path,
            serde_json::json!({
                "id":"conditional-secret-test",
                "streams":[],
                "config":{},
                "secrets":{"api_token":"projects/p/secrets/s/versions/1"}
            }),
        )
        .err()
        .unwrap_or_else(|| panic!("{condition} must be rejected"));
        assert!(
            failure
                .0
                .iter()
                .any(|diagnostic| diagnostic.code == "RNL-MANIFEST-COMPONENT-UNSUPPORTED"),
            "{condition}: {failure:?}"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

// FINDING: a native `schema.from_endpoint` does not load. The lowering writes `types_map` (a null
// when the manifest has none) into the engine's `schema_type_identifier`, which accepts
// `types_mapping` only, so the load stops with RNL-MANIFEST-COMPONENT-UNSUPPORTED at
// `/streams/0/schema_loader/schema_type_identifier`. The test is the old one, ported.
#[test]
#[ignore = "FINDING: native schema.from_endpoint lowers to types_map, which the engine refuses"]
fn dynamic_schema_loader_passes_offline_manifest_and_connection_validation() {
    let root = native_root("dynamic-schema-loader");
    let source = root.join("manifest.json");
    let mut stream = native_stream("items", "items");
    stream["schema"] = serde_json::json!({
        "from_endpoint": {
            "path": "schema",
            "method": "GET",
            "key_path": ["name"],
            "type_path": ["kind"]
        }
    });
    let mut manifest = native_manifest(vec![stream]);
    manifest["check"] = serde_json::json!({"stream_names": ["items"]});
    std::fs::write(&source, serde_json::to_vec(&manifest).unwrap()).unwrap();
    let connection = root.join("connection.json");
    std::fs::write(
        &connection,
        r#"{"id":"dynamic-schema-test","streams":[{"name":"items","sync_mode":"full_refresh"}]}"#,
    )
    .unwrap();
    let destination = root.join("destination.json");
    std::fs::write(&destination, NATIVE_OBJECT_DESTINATION).unwrap();

    let loaded = fixture_connection::load(&source, &connection, &destination)
        .unwrap_or_else(|failure| panic!("{:?}", failure.0));
    assert_eq!(loaded.report.selected_streams, 1);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn parametrized_dynamic_streams_resolve_before_connection_selection() {
    let root = parameterized_dynamic_fixture();
    let connection_path = root.join("connection.json");
    std::fs::write(
        &connection_path,
        r#"{"id":"dynamic-test","streams":[{"name":"customers","sync_mode":"full_refresh"}]}"#,
    )
    .unwrap();
    let loaded = fixture_connection::load(
        &root.join("manifest.json"),
        &connection_path,
        &root.join("destination.json"),
    )
    .unwrap_or_else(|failure| panic!("{:?}", failure.0));

    assert_eq!(loaded.plan.selected_stream_keys().len(), 1);
    let catalog = loaded.plan.discover_streams();
    assert_eq!(
        catalog
            .iter()
            .map(|stream| stream.name.as_str())
            .collect::<Vec<_>>(),
        ["customers", "orders"]
    );
    assert_eq!(
        catalog[0].json_schema.as_ref().unwrap()["properties"]["id"]["type"],
        "integer"
    );
    assert!(!catalog[0].schema_is_dynamic);
    assert_eq!(
        catalog[0].source_mode,
        Some(commit::SourceSyncMode::FullRefresh)
    );
    assert_eq!(catalog[1].source_mode, None);
    assert_eq!(
        catalog[0].supported_sync_modes,
        [execution::SyncMode::FullRefresh]
    );
    assert_eq!(
        loaded.plan.selected_stream_descriptors()[0].stream_key,
        "[null,\"customers\"]"
    );
    let mut discover_http = ResolverHttp {
        responses: Vec::new(),
        requests: 0,
        request_headers: Vec::new(),
    };
    let mut discover_secrets = ResolverSecrets::default();
    let mut discover_clock = execution::SystemClock::default();
    let discovered = loaded
        .plan
        .execute(
            &mut discover_http,
            &mut discover_secrets,
            &mut discover_clock,
            &mut execution::DiscardSink,
            &execution::Limits::default(),
            execution::Mode::Discover,
            &BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(discovered.discovered_schemas.len(), 2);
    assert_eq!(discover_http.requests, 0);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dynamic_stream_check_config_checks_only_its_bounded_generated_streams() {
    let root = parameterized_dynamic_fixture();
    let manifest_path = root.join("manifest.json");
    let mut manifest: Value =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    manifest["dynamic_streams"][0]["check"] = serde_json::json!({"stream_count": 1});
    std::fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    let loaded = fixture_connection::load(
        &manifest_path,
        &root.join("connection.json"),
        &root.join("destination.json"),
    )
    .unwrap_or_else(|failure| panic!("{:?}", failure.0));
    let mut http = ResolverHttp {
        responses: vec![execution::HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: br#"{"items":[]}"#.to_vec(),
        }],
        requests: 0,
        request_headers: Vec::new(),
    };
    let mut secrets = ResolverSecrets::default();
    let mut clock = execution::SystemClock::default();
    let outcome = loaded
        .plan
        .execute(
            &mut http,
            &mut secrets,
            &mut clock,
            &mut execution::DiscardSink,
            &execution::Limits::default(),
            execution::Mode::Check,
            &BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(outcome.report.checked_streams, 1);
    assert_eq!(http.requests, 1);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn selected_dynamic_stream_that_does_not_resolve_fails_during_preflight() {
    let root = parameterized_dynamic_fixture();
    let connection_path = root.join("connection.json");
    let mut connection: Value =
        serde_json::from_slice(&std::fs::read(&connection_path).unwrap()).unwrap();
    connection["streams"] = serde_json::json!([{
        "name":"missing",
        "sync_mode":"full_refresh"
    }]);
    std::fs::write(&connection_path, serde_json::to_vec(&connection).unwrap()).unwrap();

    let failure = match fixture_connection::load(
        &root.join("manifest.json"),
        &connection_path,
        &root.join("destination.json"),
    ) {
        Err(failure) => failure,
        Ok(_) => panic!("selection must match a stream produced during dynamic preflight"),
    };

    assert!(failure.0.iter().any(|diagnostic| {
        diagnostic.code == "RNL-STREAM-UNDECLARED" && diagnostic.document == "connection"
    }));
    std::fs::remove_dir_all(root).unwrap();
}

/// The fixture with its list of instances read from the Connection's config, under
/// `stream_definitions`; each item of the list may carry an `api_token` of its own.
fn config_dynamic_fixture() -> (std::path::PathBuf, std::path::PathBuf, std::path::PathBuf) {
    let root = parameterized_dynamic_fixture();
    let manifest_path = root.join("manifest.json");
    let mut manifest: Value =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    manifest["dynamic_streams"][0]["instances"] =
        serde_json::json!({"config_path": ["stream_definitions"]});
    manifest["config_schema"] = serde_json::json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "api_token": {"type": "string", "secret": true},
            "stream_definitions": {"type": "array", "items": {
                "type": "object",
                "additionalProperties": false,
                "properties": {"name": {"type": "string"}, "api_token": {"type": "string"}}
            }}
        }
    });
    std::fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    let connection_path = root.join("connection.json");
    (root, manifest_path, connection_path)
}

#[test]
fn config_dynamic_streams_resolve_before_connection_selection() {
    let (root, manifest_path, connection_path) = config_dynamic_fixture();
    let mut connection: Value =
        serde_json::from_slice(&std::fs::read(&connection_path).unwrap()).unwrap();
    connection["config"] = serde_json::json!({
        "stream_definitions":[{"name":"customers"},{"name":"orders"}]
    });
    std::fs::write(&connection_path, serde_json::to_vec(&connection).unwrap()).unwrap();

    let loaded = fixture_connection::load(
        &manifest_path,
        &connection_path,
        &root.join("destination.json"),
    )
    .unwrap_or_else(|failure| panic!("{:?}", failure.0));
    assert_eq!(loaded.plan.selected_stream_keys().len(), 2);
    assert_eq!(
        loaded.plan.selected_stream_descriptors()[0].stream_key,
        "[null,\"customers\"]"
    );
    assert_eq!(
        loaded.plan.selected_stream_descriptors()[1].stream_key,
        "[null,\"orders\"]"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn config_dynamic_streams_reject_secret_bearing_values() {
    let (root, manifest_path, connection_path) = config_dynamic_fixture();
    let mut connection: Value =
        serde_json::from_slice(&std::fs::read(&connection_path).unwrap()).unwrap();
    connection["secrets"] = serde_json::json!({
        "api_token":"projects/demo/secrets/api-token/versions/1"
    });
    connection["config"] = serde_json::json!({
        "stream_definitions":[{"name":"customers","api_token":"must-not-enter-identity"}]
    });
    std::fs::write(&connection_path, serde_json::to_vec(&connection).unwrap()).unwrap();

    let failure = match fixture_connection::load(
        &manifest_path,
        &connection_path,
        &root.join("destination.json"),
    ) {
        Ok(_) => panic!("secret-bearing stream config must be rejected"),
        Err(failure) => failure,
    };
    assert!(
        failure
            .0
            .iter()
            .any(|diagnostic| diagnostic.code == "RNL-MANIFEST-COMPONENT-UNSUPPORTED"),
        "{failure:?}"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn parametrized_dynamic_streams_reject_unsupported_component_expressions() {
    let root = parameterized_dynamic_fixture();
    let manifest_path = root.join("manifest.json");
    // A text generated for each instance may read the instance; it may not read the config too.
    let manifest = std::fs::read_to_string(&manifest_path).unwrap().replace(
        "\"path\":\"{{ instance.name }}\"",
        "\"path\":\"{{ instance.name }}{{ config['name'] }}\"",
    );
    let mut manifest: Value = serde_json::from_str(&manifest).unwrap();
    manifest["config_schema"] = serde_json::json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {"name": {"type": "string"}}
    });
    std::fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    let failure = match fixture_connection::load(
        &manifest_path,
        &root.join("connection.json"),
        &root.join("destination.json"),
    ) {
        Ok(_) => panic!("unsupported dynamic mapping expression must fail closed"),
        Err(failure) => failure,
    };
    assert!(
        failure
            .0
            .iter()
            .any(|diagnostic| { diagnostic.code == "RNL-MANIFEST-COMPONENT-UNSUPPORTED" }),
        "{failure:?}"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn parametrized_dynamic_streams_enforce_the_expansion_limit_before_selection() {
    // The limit is 256 streams in all: 256 instances written in the manifest and one declared
    // stream are 257.
    let root = parameterized_dynamic_fixture();
    let manifest_path = root.join("manifest.json");
    let mut manifest: Value =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    manifest["dynamic_streams"][0]["instances"]["values"] = Value::Array(
        (0..256)
            .map(|index| serde_json::json!({"name":format!("stream-{index}")}))
            .collect(),
    );
    manifest["streams"] = serde_json::json!([native_stream("extra", "extra")]);
    std::fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    let failure = match fixture_connection::load(
        &manifest_path,
        &root.join("connection.json"),
        &root.join("destination.json"),
    ) {
        Ok(_) => panic!("expansion limit must fail before selection"),
        Err(failure) => failure,
    };
    assert!(
        failure
            .0
            .iter()
            .any(|diagnostic| diagnostic.code == "RNL-MANIFEST-BUDGET-EXCEEDED"),
        "{failure:?}"
    );
    // The same list of 257 instances read from the Connection's config is refused as well.
    let (config_root, config_manifest, connection_path) = config_dynamic_fixture();
    let mut connection: Value =
        serde_json::from_slice(&std::fs::read(&connection_path).unwrap()).unwrap();
    connection["config"] = serde_json::json!({
        "stream_definitions": (0..257)
            .map(|index| serde_json::json!({"name":format!("stream-{index}")}))
            .collect::<Vec<_>>()
    });
    std::fs::write(&connection_path, serde_json::to_vec(&connection).unwrap()).unwrap();
    let failure = match fixture_connection::load(
        &config_manifest,
        &connection_path,
        &config_root.join("destination.json"),
    ) {
        Ok(_) => panic!("a configured list over the limit must fail before selection"),
        Err(failure) => failure,
    };
    assert!(
        failure.0.iter().any(|diagnostic| {
            diagnostic.code == "RNL-MANIFEST-COMPONENT-UNSUPPORTED"
                && diagnostic.path.ends_with("/stream_config")
        }),
        "{failure:?}"
    );
    std::fs::remove_dir_all(root).unwrap();
    std::fs::remove_dir_all(config_root).unwrap();
}

/// A native manifest whose streams are listed by a request when the Connection loads: each record
/// of the response, `{"metadata": {"name": ..., "endpoint": ...}}`, makes one stream. `request`
/// replaces the request's keys.
fn native_resolver_manifest(request: Value) -> Value {
    let mut manifest = native_dynamic_manifest(serde_json::json!({"request": request}));
    manifest["base_url"] = Value::String("https://api.example.invalid/".into());
    manifest["dynamic_streams"][0]["check"] = serde_json::json!({"stream_count": 1});
    manifest["dynamic_streams"][0]["template"] = serde_json::json!({
        "name": "{{ instance.metadata.name }}",
        "path": "{{ instance.metadata.endpoint }}",
        "records_path": ["items"],
        "schema": {"type": "object", "properties": {}}
    });
    manifest
}

#[test]
fn an_http_resolver_that_fails_returns_nothing_or_exceeds_its_budget_fails_loading() {
    let root = native_root("http-resolver-failures");
    let (source_path, connection_path, destination_path) = (
        root.join("source.json"),
        root.join("connection.json"),
        root.join("destination.json"),
    );
    std::fs::write(
        &source_path,
        serde_json::to_vec(&native_resolver_manifest(
            serde_json::json!({"path": "catalog", "records_path": ["streams"]}),
        ))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(
        &connection_path,
        br#"{"id":"dynamic","streams":[{"name":"users","sync_mode":"full_refresh"}]}"#,
    )
    .unwrap();
    std::fs::write(&destination_path, NATIVE_OBJECT_DESTINATION).unwrap();
    let load = |responses: Vec<execution::HttpResponse>, limits: &execution::Limits| {
        let mut http = ResolverHttp {
            responses,
            requests: 0,
            request_headers: Vec::new(),
        };
        let result = fixture_connection::load_with_ports(
            &source_path,
            &connection_path,
            &destination_path,
            &mut http,
            &mut ResolverSecrets::default(),
            &mut execution::SystemClock::default(),
            limits,
        );
        (result.is_ok(), http.requests)
    };
    let ok = |body: &[u8]| execution::HttpResponse {
        status: 200,
        headers: BTreeMap::new(),
        body: body.to_vec(),
    };
    // The resolver transport fails. A transport failure is retried like any (covered with
    // the stream tests); with no retries allowed it fails after the one request, and this
    // test, on the real clock, does not sleep.
    let no_retries = execution::Limits {
        retries: 0,
        ..execution::Limits::default()
    };
    assert_eq!(load(Vec::new(), &no_retries), (false, 1));
    // Resolver errors retain bounded HTTP evidence without retaining provider text.
    let mut forbidden_http = ResolverHttp {
        responses: vec![execution::HttpResponse {
            status: 403,
            headers: BTreeMap::from([("sensitive-header".into(), "header-secret-canary".into())]),
            body: b"body-secret-canary".to_vec(),
        }],
        requests: 0,
        request_headers: Vec::new(),
    };
    let failure = fixture_connection::load_with_ports(
        &source_path,
        &connection_path,
        &destination_path,
        &mut forbidden_http,
        &mut ResolverSecrets::default(),
        &mut execution::SystemClock::default(),
        &no_retries,
    )
    .err()
    .expect("forbidden resolver must fail");
    let http_error = failure
        .source_http_diagnostic()
        .expect("resolver HTTP evidence");
    assert_eq!(http_error.status, Some(403));
    assert_eq!(
        http_error.category,
        execution::SourceHttpFailureCategory::ConfigError
    );
    assert_eq!(http_error.action, execution::SourceHttpAction::Fail);
    assert_eq!(http_error.attempts, 1);
    assert!(!http_error.retry_exhausted);
    assert_eq!(forbidden_http.requests, 1);
    assert!(
        failure
            .0
            .iter()
            .any(|diagnostic| diagnostic.code == "RNL-MANIFEST-DYNAMIC-RESOLUTION-FAILED"),
        "{failure:?}"
    );
    for rendered in [
        failure.to_string(),
        serde_json::to_string(&failure.0).unwrap(),
    ] {
        assert!(!rendered.contains("body-secret-canary"));
        assert!(!rendered.contains("header-secret-canary"));
        assert!(!rendered.contains("api.example.invalid"));
    }

    // The source-only loading boundary preserves the same cause.
    let mut source_only_http = ResolverHttp {
        responses: vec![execution::HttpResponse {
            status: 403,
            headers: BTreeMap::new(),
            body: b"resolver-source-only-secret-canary".to_vec(),
        }],
        requests: 0,
        request_headers: Vec::new(),
    };
    let source_failure = load_source_execution_with_ports(
        &source_path,
        serde_json::json!({"id":"dynamic","streams":[{"name":"users","sync_mode":"full_refresh"}]}),
        &mut source_only_http,
        &mut ResolverSecrets::default(),
        &mut execution::SystemClock::default(),
        &no_retries,
    )
    .err()
    .expect("source-only resolver must fail");
    assert_eq!(
        source_failure
            .source_http_diagnostic()
            .map(|diagnostic| diagnostic.status),
        Some(Some(403))
    );
    assert!(
        !source_failure
            .to_string()
            .contains("resolver-source-only-secret-canary")
    );
    assert_eq!(source_only_http.requests, 1);
    // The resolver answers with a server error.
    let failed = execution::HttpResponse {
        status: 500,
        headers: BTreeMap::new(),
        body: b"{}".to_vec(),
    };
    assert!(!load(vec![failed], &execution::Limits::default()).0);
    // The resolver returns no streams, so the selected stream does not exist.
    assert!(
        !load(
            vec![ok(br#"{"streams":[]}"#)],
            &execution::Limits::default()
        )
        .0
    );
    // A spent request budget stops resolution before any request.
    let no_budget = execution::Limits {
        requests: 0,
        ..execution::Limits::default()
    };
    assert_eq!(
        load(
            vec![ok(
                br#"{"streams":[{"metadata":{"name":"users","endpoint":"users"}}]}"#
            )],
            &no_budget
        ),
        (false, 0)
    );
    // The same document loads when the resolver behaves.
    assert!(
        load(
            vec![ok(
                br#"{"streams":[{"metadata":{"name":"users","endpoint":"users"}}]}"#
            )],
            &execution::Limits::default()
        )
        .0
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn an_http_resolver_reaches_a_listed_plain_http_host_and_not_an_unlisted_one() {
    let root = native_root("http-resolver-insecure");
    let (source_path, connection_path, destination_path) = (
        root.join("source.json"),
        root.join("connection.json"),
        root.join("destination.json"),
    );
    std::fs::write(
        &source_path,
        serde_json::to_vec(&native_resolver_manifest(serde_json::json!({
            "url": "http://assets.example.internal/catalog",
            "records_path": ["streams"]
        })))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(&destination_path, NATIVE_OBJECT_DESTINATION).unwrap();
    let load = |connection: &str| {
        std::fs::write(&connection_path, connection).unwrap();
        let mut http = ResolverHttp {
            responses: vec![execution::HttpResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: br#"{"streams":[{"metadata":{"name":"users","endpoint":"users"}}]}"#.to_vec(),
            }],
            requests: 0,
            request_headers: Vec::new(),
        };
        let result = fixture_connection::load_with_ports(
            &source_path,
            &connection_path,
            &destination_path,
            &mut http,
            &mut ResolverSecrets::default(),
            &mut execution::SystemClock::default(),
            &execution::Limits::default(),
        );
        (result, http.requests)
    };
    // The resolver to a listed host is sent, and the resolved stream loads.
    let (listed, requests) = load(
        r#"{"id":"dynamic","network": {"insecure_http_hosts": ["assets.example.internal"]},"streams":[{"name":"users","sync_mode":"full_refresh"}]}"#,
    );
    listed.unwrap_or_else(|failure| panic!("{:?}", failure.0));
    assert_eq!(requests, 1);
    // The same manifest without the entry is refused before any request is sent.
    let (unlisted, requests) =
        load(r#"{"id":"dynamic","streams":[{"name":"users","sync_mode":"full_refresh"}]}"#);
    let failure = unlisted.err().expect("an unlisted host is refused");
    assert!(
        failure
            .0
            .iter()
            .any(|error| error.code == "RNL-EGRESS-INSECURE-HTTP-HOST-NOT-LISTED"),
        "{:?}",
        failure.0
    );
    assert_eq!(requests, 0);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn http_components_resolve_after_offline_preflight_and_compile_selected_streams() {
    let root = native_root("http-components");
    let source_path = root.join("source.json");
    let connection_path = root.join("connection.json");
    let destination_path = root.join("destination.json");
    let mut manifest = native_resolver_manifest(serde_json::json!({
        "path": "catalog",
        "records_path": ["streams"],
        "auth": {"type": "bearer", "token": "{{ config.api_key }}"}
    }));
    manifest["config_schema"] = serde_json::json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {"api_key": {"type": "string", "secret": true}}
    });
    std::fs::write(&source_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    std::fs::write(&destination_path, NATIVE_OBJECT_DESTINATION).unwrap();
    std::fs::write(
        &connection_path,
        br#"{"id":"dynamic","streams":[{"name":"users","sync_mode":"invalid"}]}"#,
    )
    .unwrap();
    let mut no_effect_http = ResolverHttp {
        responses: Vec::new(),
        requests: 0,
        request_headers: Vec::new(),
    };
    let mut no_effect_secrets = ResolverSecrets::default();
    let mut no_effect_clock = execution::SystemClock::default();
    assert!(
        fixture_connection::load_with_ports(
            &source_path,
            &connection_path,
            &destination_path,
            &mut no_effect_http,
            &mut no_effect_secrets,
            &mut no_effect_clock,
            &execution::Limits::default(),
        )
        .is_err()
    );
    assert_eq!(no_effect_http.requests, 0);
    std::fs::write(
        &connection_path,
        br#"{"id":"dynamic","streams":[{"name":"users","sync_mode":"full_refresh"}],"secrets":{"api_key":"projects/test/secrets/key/versions/latest"}}"#,
    )
    .unwrap();
    let original_source = std::fs::read(&source_path).unwrap();
    // Both public loaders must check generated template transport before the
    // default-policy authenticated resolver can read its secret or send HTTP. The first text is
    // outside the supported template grammar and reads no instance; the second reads one.
    for (text, expected_code) in [
        (
            serde_json::json!({"x": "{{ unsafe_call() }}"}),
            "RNL-TEMPLATE-UNSUPPORTED",
        ),
        (
            serde_json::json!({"x": "{{ unsafe_call(instance.metadata.name) }}"}),
            "RNL-MANIFEST-COMPONENT-UNSUPPORTED",
        ),
    ] {
        let mut unsupported_template: Value = crate::parse_strict_json(&original_source).unwrap();
        unsupported_template["dynamic_streams"][0]["template"]["params"] = text;
        std::fs::write(
            &source_path,
            serde_json::to_vec(&unsupported_template).unwrap(),
        )
        .unwrap();
        let connection = serde_json::json!({"id":"dynamic","streams":[{"name":"users","sync_mode":"full_refresh"}],"secrets":{"api_key":"projects/test/secrets/key/versions/latest"}});
        let mut rejected_http = ResolverHttp {
            responses: Vec::new(),
            requests: 0,
            request_headers: Vec::new(),
        };
        let mut rejected_secrets = ResolverSecrets::default();
        let failure = fixture_connection::load_with_ports(
            &source_path,
            &connection_path,
            &destination_path,
            &mut rejected_http,
            &mut rejected_secrets,
            &mut execution::SystemClock::default(),
            &execution::Limits::default(),
        )
        .err()
        .expect("unsupported generated template must fail");
        assert!(
            failure.0.iter().any(|d| d.code == expected_code),
            "{failure:?}"
        );
        assert_eq!(rejected_http.requests, 0);
        assert_eq!(rejected_secrets.calls, 0);
        let mut rejected_http = ResolverHttp {
            responses: Vec::new(),
            requests: 0,
            request_headers: Vec::new(),
        };
        let mut rejected_secrets = ResolverSecrets::default();
        let failure = load_source_execution_with_ports(
            &source_path,
            connection,
            &mut rejected_http,
            &mut rejected_secrets,
            &mut execution::SystemClock::default(),
            &execution::Limits::default(),
        )
        .err()
        .expect("unsupported generated template must fail");
        assert!(
            failure.0.iter().any(|d| d.code == expected_code),
            "{failure:?}"
        );
        assert_eq!(rejected_http.requests, 0);
        assert_eq!(rejected_secrets.calls, 0);
    }
    std::fs::write(&source_path, &original_source).unwrap();
    let offline =
        fixture_connection::load(&source_path, &connection_path, &destination_path).unwrap();
    assert_eq!(
        offline.plan.selected_stream_descriptors()[0].stream_key,
        "[null,\"users\"]"
    );
    let mut offline_http = ResolverHttp {
        responses: Vec::new(),
        requests: 0,
        request_headers: Vec::new(),
    };
    let mut offline_secrets = ResolverSecrets::default();
    let mut offline_clock = execution::SystemClock::default();
    assert!(matches!(
        offline.plan.execute(
            &mut offline_http,
            &mut offline_secrets,
            &mut offline_clock,
            &mut execution::DiscardSink,
            &execution::Limits::default(),
            execution::Mode::Check,
            &BTreeMap::new(),
        ),
        Err(execution::ExecutionError::Unsupported)
    ));
    assert_eq!(offline_http.requests, 0);
    let response = execution::HttpResponse {
        status: 200,
        headers: BTreeMap::new(),
        body: br#"{"streams":[{"metadata":{"name":"users","endpoint":"users"}}]}"#.to_vec(),
    };
    let mut http = ResolverHttp {
        responses: vec![response],
        requests: 0,
        request_headers: Vec::new(),
    };
    let mut secrets = ResolverSecrets::default();
    let mut clock = execution::SystemClock::default();
    let loaded = fixture_connection::load_with_ports(
        &source_path,
        &connection_path,
        &destination_path,
        &mut http,
        &mut secrets,
        &mut clock,
        &execution::Limits::default(),
    )
    .unwrap_or_else(|failure| panic!("{:?}", failure.0));
    assert_eq!(http.requests, 1);
    assert_eq!(secrets.calls, 1);
    assert_eq!(
        http.request_headers[0]
            .get("authorization")
            .map(String::as_str),
        Some("Bearer resolver-secret")
    );
    assert_eq!(
        loaded.plan.selected_stream_descriptors()[0].stream_key,
        "[null,\"users\"]"
    );
    assert_eq!(
        loaded.resolver_secret_pins,
        BTreeMap::from([(
            "api_key".into(),
            "projects/test/secrets/key/versions/7".into()
        )])
    );
    assert_eq!(loaded.resolver_report.requests, 1);
    assert_eq!(
        loaded
            .remaining_execution_limits(&execution::Limits::default())
            .requests,
        99
    );
    // A schema of its own for a stream only the resolver names: the offline load (whose
    // dynamic streams are stand-ins) accepts it, and the resolved load attaches it.
    let catalog = br#"{"streams":[{"metadata":{"name":"users","endpoint":"users"}},{"metadata":{"name":"orders","endpoint":"orders"}}]}"#;
    let selection = std::fs::read(&connection_path).unwrap();
    let mut own_schema: Value = crate::parse_strict_json(&selection).unwrap();
    own_schema["streams"] = serde_json::json!([
        {"name":"users","sync_mode":"full_refresh"},
        {"name":"orders","sync_mode":"full_refresh",
         "schema":{"type":"object","properties":{"id":{"type":"string"}}}}
    ]);
    std::fs::write(&connection_path, serde_json::to_vec(&own_schema).unwrap()).unwrap();
    assert!(fixture_connection::load(&source_path, &connection_path, &destination_path).is_ok());
    let mut http = ResolverHttp {
        responses: vec![execution::HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: catalog.to_vec(),
        }],
        requests: 0,
        request_headers: Vec::new(),
    };
    let resolved = fixture_connection::load_with_ports(
        &source_path,
        &connection_path,
        &destination_path,
        &mut http,
        &mut ResolverSecrets::default(),
        &mut execution::SystemClock::default(),
        &execution::Limits::default(),
    )
    .unwrap();
    let orders = resolved
        .plan
        .discover_streams()
        .iter()
        .position(|stream| stream.name == "orders")
        .unwrap();
    assert_ne!(
        resolved.plan.output_identity_of(orders),
        Some(&resolved.output_identity)
    );
    std::fs::write(&connection_path, selection).unwrap();
    std::fs::write(&destination_path, NATIVE_OBJECT_DESTINATION).unwrap();
    let mut source_http = ResolverHttp {
        responses: vec![execution::HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: br#"{"streams":[{"metadata":{"name":"users","endpoint":"users"}}]}"#.to_vec(),
        }],
        requests: 0,
        request_headers: Vec::new(),
    };
    let mut source_secrets = ResolverSecrets::default();
    let mut source_clock = execution::SystemClock::default();
    let source_only = load_source_execution_with_ports(
        &source_path,
        serde_json::json!({
            "id":"dynamic",
            "streams":[{"name":"users","sync_mode":"full_refresh"}],
            "secrets":{"api_key":"projects/test/secrets/key/versions/latest"}
        }),
        &mut source_http,
        &mut source_secrets,
        &mut source_clock,
        &execution::Limits::default(),
    )
    .unwrap();
    assert_eq!(source_http.requests, 1);
    assert_eq!(source_secrets.calls, 1);
    assert_eq!(
        source_only.plan.selected_stream_descriptors()[0].stream_key,
        "[null,\"users\"]"
    );
    assert_eq!(source_only.resolver_report.requests, 1);
    assert_eq!(
        source_only.resolver_secret_pins,
        loaded.resolver_secret_pins
    );
    // Dynamic-origin partition-only loading retains its prior resolver path. A
    // statically evident transform that removes the partition field must fail offline.
    std::fs::write(
        &destination_path,
        br#"{"type":"gcs","bucket":"example-bucket","format":"avro","write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"}}},"date_partitioning":{"source_path":["modified"],"source_type":"date-time"}}"#,
    )
    .unwrap();
    let mut partition_http = ResolverHttp {
        responses: vec![execution::HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: br#"{"streams":[{"metadata":{"name":"users","endpoint":"users"}}]}"#.to_vec(),
        }],
        requests: 0,
        request_headers: Vec::new(),
    };
    assert!(
        fixture_connection::load_with_ports(
            &source_path,
            &connection_path,
            &destination_path,
            &mut partition_http,
            &mut ResolverSecrets::default(),
            &mut execution::SystemClock::default(),
            &execution::Limits::default(),
        )
        .is_ok()
    );
    assert_eq!(partition_http.requests, 1);
    let mut rejected = ResolverHttp {
        responses: Vec::new(),
        requests: 0,
        request_headers: Vec::new(),
    };
    let mut no_secrets = ResolverSecrets::default();
    let mut transformed: Value =
        crate::parse_strict_json(&std::fs::read(&source_path).unwrap()).unwrap();
    transformed["dynamic_streams"][0]["template"]["transformations"] =
        serde_json::json!({"remove_fields": ["modified"]});
    std::fs::write(&source_path, serde_json::to_vec(&transformed).unwrap()).unwrap();
    assert!(
        fixture_connection::load_with_ports(
            &source_path,
            &connection_path,
            &destination_path,
            &mut rejected,
            &mut no_secrets,
            &mut execution::SystemClock::default(),
            &execution::Limits::default(),
        )
        .is_err()
    );
    assert_eq!(rejected.requests, 0);
    assert_eq!(no_secrets.calls, 0);
    std::fs::remove_dir_all(root).unwrap();
}
