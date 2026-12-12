use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct ConfigField {
    path: String,
    value_type: String,
    required: bool,
    secret: bool,
    enum_values: Vec<Value>,
    constraints: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct ConfigContract {
    canonical_spec_sha256: String,
    root_type: String,
    top_level_required: Vec<String>,
    additional_properties_allowed: Option<bool>,
    fields: Vec<ConfigField>,
    secret_paths: Vec<String>,
    credential_paths: Vec<String>,
    auth_mode_values: Vec<String>,
    auth_branch_labels: Vec<String>,
    advanced_auth_flows: Vec<String>,
    auth_evidence: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct ExecutionContract {
    language: Option<String>,
    shape: String,
    airbyte_connector_protocol: String,
    airbyte_protocol_version: Option<String>,
    connector_ipc_data_channel_version: Option<String>,
    custom: Option<bool>,
    docker_repository: Option<String>,
    docker_image_tag: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct RegistryVariant {
    pub(crate) name: String,
    source_commit: Option<String>,
    metadata_file_path: Option<String>,
    pub(crate) language: Option<String>,
    license: Option<String>,
    source_type: Option<String>,
    tags: Vec<String>,
    public: Option<bool>,
    tombstone: Option<bool>,
    custom: Option<bool>,
    execution: ExecutionContract,
    config: ConfigContract,
    connector_attributes: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct CatalogEntry {
    pub(crate) role: String,
    pub(crate) definition_id: String,
    pub(crate) name: String,
    pub(crate) family: String,
    pub(crate) family_evidence: String,
    pub(crate) registry_membership: Vec<String>,
    pub(crate) variants: BTreeMap<String, RegistryVariant>,
    pub(crate) disposition: String,
    pub(crate) disposition_reason_code: String,
    pub(crate) disposition_reason: String,
    pub(crate) evidence: Vec<String>,
}

#[derive(Default)]
struct PendingEntry {
    name: String,
    family: String,
    family_evidence: String,
    variants: BTreeMap<String, RegistryVariant>,
}

pub(crate) fn normalize_catalog(
    registries: Vec<(String, Value)>,
) -> Result<Vec<CatalogEntry>, String> {
    let mut entries_by_id = BTreeMap::<(String, String), PendingEntry>::new();
    for (registry, root) in registries {
        let sources = root
            .get("sources")
            .and_then(Value::as_array)
            .ok_or_else(|| format!("{registry} registry has no sources array"))?;
        let destinations = root
            .get("destinations")
            .and_then(Value::as_array)
            .ok_or_else(|| format!("{registry} registry has no destinations array"))?;
        collect_role(
            &registry,
            "source",
            sources,
            "sourceDefinitionId",
            &mut entries_by_id,
        )?;
        collect_role(
            &registry,
            "destination",
            destinations,
            "destinationDefinitionId",
            &mut entries_by_id,
        )?;
    }
    let mut entries = entries_by_id
        .into_iter()
        .map(|((role, definition_id), pending)| {
            let (disposition, code, reason, evidence) = disposition(&role, &pending.variants);
            let mut registry_membership: Vec<_> = pending.variants.keys().cloned().collect();
            registry_membership.sort();
            CatalogEntry {
                role,
                definition_id,
                name: pending.name,
                family: pending.family,
                family_evidence: pending.family_evidence,
                registry_membership,
                variants: pending.variants,
                disposition: disposition.into(),
                disposition_reason_code: code.into(),
                disposition_reason: reason.into(),
                evidence,
            }
        })
        .collect::<Vec<_>>();
    entries.sort_by(|a, b| (&a.role, &a.definition_id).cmp(&(&b.role, &b.definition_id)));
    Ok(entries)
}

fn collect_role(
    registry: &str,
    role: &str,
    rows: &[Value],
    id_key: &str,
    output: &mut BTreeMap<(String, String), PendingEntry>,
) -> Result<(), String> {
    let mut seen = BTreeSet::new();
    for row in rows {
        let id = row
            .get(id_key)
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| format!("{registry} {role} entry is missing {id_key}"))?;
        if !seen.insert(id.to_owned()) {
            return Err(format!("duplicate {registry} {role} definition ID {id}"));
        }
        let name = row
            .get("name")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| format!("{registry} {role} definition {id} is missing name"))?;
        let variant = normalize_variant(row)?;
        let (family, family_evidence) = classify_family(role, row, &variant);
        let pending = output.entry((role.to_owned(), id.to_owned())).or_default();
        if pending.name.is_empty() {
            pending.name = name.to_owned();
            pending.family = family;
            pending.family_evidence = family_evidence;
        } else if pending.family != family {
            pending.family = "registry_variant_conflict".into();
            pending.family_evidence =
                "the public registries classify this ID differently; inspect each preserved registry variant".into();
        }
        if pending
            .variants
            .insert(registry.to_owned(), variant)
            .is_some()
        {
            return Err(format!(
                "duplicate {registry} variant for {role} definition {id}"
            ));
        }
    }
    Ok(())
}

fn normalize_variant(row: &Value) -> Result<RegistryVariant, String> {
    let language = string(row.get("language"));
    let source_type = string(row.get("sourceType"));
    let spec = row.get("spec").unwrap_or(&Value::Null);
    let connection = spec.get("connectionSpecification").unwrap_or(&Value::Null);
    let advanced = spec.get("advanced_auth").unwrap_or(&Value::Null);
    let contract_source = json!({
        "connectionSpecification": connection,
        "advanced_auth": advanced,
    });
    let canonical = serde_json::to_vec(&contract_source)
        .map_err(|error| format!("serialize connection contract: {error}"))?;
    let mut fields = Vec::new();
    let mut secret_paths = BTreeSet::new();
    let mut credential_paths = BTreeSet::new();
    let mut auth_mode_values = BTreeSet::new();
    let mut auth_branch_labels = BTreeSet::new();
    collect_schema_fields(
        connection,
        "",
        &mut fields,
        &mut secret_paths,
        &mut credential_paths,
        &mut auth_mode_values,
    );
    collect_schema_fields(
        advanced,
        "$advanced_auth",
        &mut fields,
        &mut secret_paths,
        &mut credential_paths,
        &mut auth_mode_values,
    );
    collect_auth_branch_labels(connection, "", &mut auth_branch_labels);
    collect_auth_branch_labels(advanced, "$advanced_auth", &mut auth_branch_labels);
    fields.sort_by(|a, b| {
        (&a.path, &a.value_type, a.required).cmp(&(&b.path, &b.value_type, b.required))
    });
    fields.dedup();
    let advanced_auth_flows = collect_strings(advanced.get("auth_flow_type"));
    let auth_evidence = if !secret_paths.is_empty()
        || !credential_paths.is_empty()
        || !auth_branch_labels.is_empty()
        || !advanced_auth_flows.is_empty()
    {
        "explicit registry schema fields; credential values are never included"
    } else if connection.is_null() {
        "unknown: registry does not provide a connectionSpecification"
    } else {
        "unknown: no explicit credential or auth marker in registry schema"
    };
    let protocol_version = spec
        .get("protocol_version")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .or_else(|| string(row.get("protocolVersion")));
    let connector_ipc_data_channel_version = row
        .pointer("/connectorIPCOptions/dataChannel/version")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let shape = match language.as_deref() {
        Some("manifest-only") => "airbyte_manifest",
        Some("python" | "java") => "connector_image",
        Some(_) => "unknown_language",
        None => "language_unreported",
    }
    .to_owned();
    let airbyte_connector_protocol = match language.as_deref() {
        Some("manifest-only") => "Airbyte declarative manifest source",
        Some("python" | "java") => "Airbyte connector protocol in a connector image",
        Some(_) => "unknown Airbyte connector protocol",
        None => "unreported Airbyte connector protocol",
    }
    .to_owned();
    let config = ConfigContract {
        canonical_spec_sha256: hex::encode(Sha256::digest(&canonical)),
        root_type: connection
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("unspecified")
            .to_owned(),
        top_level_required: connection
            .get("required")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(ToOwned::to_owned)
            .collect(),
        additional_properties_allowed: connection
            .get("additionalProperties")
            .and_then(Value::as_bool),
        fields,
        secret_paths: secret_paths.into_iter().collect(),
        credential_paths: credential_paths.into_iter().collect(),
        auth_mode_values: auth_mode_values.into_iter().collect(),
        auth_branch_labels: auth_branch_labels.into_iter().collect(),
        advanced_auth_flows,
        auth_evidence: auth_evidence.into(),
    };
    let execution = ExecutionContract {
        language: language.clone(),
        shape,
        airbyte_connector_protocol,
        airbyte_protocol_version: protocol_version,
        connector_ipc_data_channel_version,
        custom: row.get("custom").and_then(Value::as_bool),
        docker_repository: string(row.get("dockerRepository")),
        docker_image_tag: string(row.get("dockerImageTag")),
    };
    let tags = row
        .get("tags")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(ToOwned::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let mut connector_attributes = BTreeMap::new();
    for key in [
        "supportsFileTransfer",
        "supportsRefreshes",
        "supportsIncremental",
        "supported_source_sync_modes",
        "supported_destination_sync_modes",
        "supportsNormalization",
        "supportsDBT",
        "supportsDbt",
        "supportLevel",
        "releaseStage",
        "releaseDate",
        "documentationUrl",
    ] {
        if let Some(value) = row.get(key).or_else(|| spec.get(key)) {
            connector_attributes.insert(key.to_owned(), value.clone());
        }
    }
    Ok(RegistryVariant {
        name: row
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("unknown name")
            .to_owned(),
        source_commit: string(row.pointer("/generated/git/commitSha")),
        metadata_file_path: string(row.pointer("/generated/sourceFileInfo/metadataFilePath")),
        language,
        license: string(row.get("license")),
        source_type,
        tags,
        public: row.get("public").and_then(Value::as_bool),
        tombstone: row.get("tombstone").and_then(Value::as_bool),
        custom: row.get("custom").and_then(Value::as_bool),
        execution,
        config,
        connector_attributes,
    })
}

fn collect_auth_branch_labels(node: &Value, path: &str, labels: &mut BTreeSet<String>) {
    if looks_credential_related(path) || looks_auth_mode_related(path) {
        for key in ["oneOf", "anyOf"] {
            if let Some(branches) = node.get(key).and_then(Value::as_array) {
                for branch in branches {
                    if let Some(title) = branch.get("title").and_then(Value::as_str) {
                        let title = title.trim();
                        if !title.is_empty() && title.len() <= 100 && !title.contains(['\n', '\r'])
                        {
                            labels.insert(title.to_owned());
                        }
                    }
                }
            }
        }
    }
    if let Some(properties) = node.get("properties").and_then(Value::as_object) {
        for (name, child) in properties {
            let child_path = if path.is_empty() {
                name.clone()
            } else {
                format!("{path}.{name}")
            };
            collect_auth_branch_labels(child, &child_path, labels);
        }
    }
    for key in ["oneOf", "anyOf", "allOf"] {
        if let Some(branches) = node.get(key).and_then(Value::as_array) {
            for branch in branches {
                collect_auth_branch_labels(branch, path, labels);
            }
        }
    }
    if let Some(items) = node.get("items") {
        collect_auth_branch_labels(items, path, labels);
    }
}

fn collect_schema_fields(
    node: &Value,
    path: &str,
    fields: &mut Vec<ConfigField>,
    secret_paths: &mut BTreeSet<String>,
    credential_paths: &mut BTreeSet<String>,
    auth_mode_values: &mut BTreeSet<String>,
) {
    let Some(properties) = node.get("properties").and_then(Value::as_object) else {
        collect_branches(
            node,
            path,
            fields,
            secret_paths,
            credential_paths,
            auth_mode_values,
        );
        return;
    };
    let required: BTreeSet<&str> = node
        .get("required")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    for (name, schema) in properties {
        let field_path = if path.is_empty() {
            name.clone()
        } else {
            format!("{path}.{name}")
        };
        let secret = schema.get("airbyte_secret").and_then(Value::as_bool) == Some(true);
        let type_name = schema
            .get("type")
            .map(|value| match value {
                Value::String(name) => name.clone(),
                Value::Array(types) => types
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join("|"),
                _ => "unspecified".into(),
            })
            .unwrap_or_else(|| {
                if schema.get("properties").is_some() {
                    "object".into()
                } else {
                    "unspecified".into()
                }
            });
        let enums = schema
            .get("enum")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut constraints = BTreeMap::new();
        for key in [
            "format",
            "pattern",
            "minimum",
            "maximum",
            "exclusiveMinimum",
            "exclusiveMaximum",
            "minLength",
            "maxLength",
            "minItems",
            "maxItems",
            "minProperties",
            "maxProperties",
            "multipleOf",
            "uniqueItems",
            "default",
            "const",
        ] {
            if let Some(value) = schema.get(key)
                && !secret
                && !looks_credential_related(&field_path)
            {
                constraints.insert(key.into(), value.clone());
            }
        }
        if let Some(value @ Value::Bool(_)) = schema.get("additionalProperties") {
            constraints.insert("additionalProperties".into(), value.clone());
        }
        fields.push(ConfigField {
            path: field_path.clone(),
            value_type: type_name,
            required: required.contains(name.as_str()),
            secret,
            enum_values: enums.clone(),
            constraints,
        });
        if secret {
            secret_paths.insert(field_path.clone());
        }
        if looks_credential_related(name) || secret {
            credential_paths.insert(field_path.clone());
        }
        if looks_auth_mode_related(name) {
            for item in enums.iter().filter_map(Value::as_str) {
                auth_mode_values.insert(item.to_owned());
            }
        }
        collect_schema_fields(
            schema,
            &field_path,
            fields,
            secret_paths,
            credential_paths,
            auth_mode_values,
        );
    }
    collect_branches(
        node,
        path,
        fields,
        secret_paths,
        credential_paths,
        auth_mode_values,
    );
}

fn collect_branches(
    node: &Value,
    path: &str,
    fields: &mut Vec<ConfigField>,
    secret_paths: &mut BTreeSet<String>,
    credential_paths: &mut BTreeSet<String>,
    auth_mode_values: &mut BTreeSet<String>,
) {
    for key in ["oneOf", "anyOf", "allOf"] {
        if let Some(branches) = node.get(key).and_then(Value::as_array) {
            for (index, branch) in branches.iter().enumerate() {
                collect_schema_fields(
                    branch,
                    &format!("{path}#{key}[{index}]"),
                    fields,
                    secret_paths,
                    credential_paths,
                    auth_mode_values,
                );
            }
        }
    }
    if let Some(items) = node.get("items") {
        collect_schema_fields(
            items,
            &format!("{path}[]"),
            fields,
            secret_paths,
            credential_paths,
            auth_mode_values,
        );
    }
    if let Some(additional) = node.get("additionalProperties")
        && additional.is_object()
    {
        collect_schema_fields(
            additional,
            &format!("{path}.{{additional}}"),
            fields,
            secret_paths,
            credential_paths,
            auth_mode_values,
        );
    }
    if let Some(patterns) = node.get("patternProperties").and_then(Value::as_object) {
        for (pattern, schema) in patterns {
            collect_schema_fields(
                schema,
                &format!("{path}.{{pattern:{pattern}}}"),
                fields,
                secret_paths,
                credential_paths,
                auth_mode_values,
            );
        }
    }
}

fn looks_credential_related(value: &str) -> bool {
    let value = value.to_ascii_lowercase();
    [
        "auth",
        "api_key",
        "apikey",
        "access_key",
        "private_key",
        "password",
        "token",
        "secret",
        "credential",
        "oauth",
    ]
    .iter()
    .any(|part| value.contains(part))
}

fn looks_auth_mode_related(value: &str) -> bool {
    let value = value.to_ascii_lowercase();
    value.contains("auth") || value.contains("credential") || value.contains("login")
}

fn collect_strings(value: Option<&Value>) -> Vec<String> {
    match value {
        Some(Value::String(value)) => vec![value.clone()],
        Some(Value::Array(values)) => values
            .iter()
            .filter_map(Value::as_str)
            .map(ToOwned::to_owned)
            .collect(),
        _ => Vec::new(),
    }
}

fn string(value: Option<&Value>) -> Option<String> {
    value.and_then(Value::as_str).map(ToOwned::to_owned)
}

fn classify_family(role: &str, row: &Value, variant: &RegistryVariant) -> (String, String) {
    let source_type = variant.source_type.as_deref().unwrap_or("unknown");
    let repo = variant
        .execution
        .docker_repository
        .as_deref()
        .unwrap_or("")
        .to_ascii_lowercase();
    let name = row
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_ascii_lowercase();
    let docs = row
        .get("documentationUrl")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_ascii_lowercase();
    let hints = format!("{name} {repo} {docs} {}", variant.tags.join(" ")).to_ascii_lowercase();
    if role == "source" {
        if source_type == "message_queue" {
            return (
                "source/stream_messaging".into(),
                "inferred from registry sourceType=message_queue".into(),
            );
        }
        if is_streaming_family(&hints) {
            return (
                "source/stream_messaging".into(),
                "inferred from connector name, repository, documentation URL, or tags containing a known streaming/messaging product".into(),
            );
        }
        match source_type {
            "api" => {
                let kind = if hints.contains("graphql") {
                    "graphql"
                } else if hints.contains("json-rpc") || hints.contains("jsonrpc") {
                    "json_rpc"
                } else {
                    "http_unspecified"
                };
                return (
                    format!("source/api/{kind}"),
                    "inferred from registry sourceType=api; protocol subtype uses connector name, repository, documentation URL, and tags and remains unspecified when absent".into(),
                );
            }
            "database" => {
                if hints.contains("datagen") || hints.contains("end-to-end testing") {
                    return (
                        "source/testing_fixture".into(),
                        "connector name and repository identify a test-data source despite registry sourceType=database".into(),
                    );
                }
                if hints.contains("netsuite") {
                    return (
                        "source/business_application".into(),
                        "connector name and repository identify a business application despite registry sourceType=database".into(),
                    );
                }
                if has_cdc_contract(variant) {
                    return (
                        "source/database/cdc".into(),
                        "connection schema contains an explicit CDC/log-based replication enum"
                            .into(),
                    );
                }
                let family = if is_warehouse_family(&hints) {
                    "source/database_warehouse"
                } else if is_nosql_family(&hints) {
                    "source/database_nosql"
                } else if is_relational_family(&hints) {
                    "source/database_relational"
                } else {
                    "source/database_other"
                };
                return (
                    family.into(),
                    "inferred from registry sourceType=database and connector name, repository, documentation URL, or tags; CDC is separate only when the config contract explicitly declares it".into(),
                );
            }
            "file" => {
                let family = if is_object_storage_family(&hints) {
                    "source/files_object_storage"
                } else {
                    "source/files_and_transfer"
                };
                return (
                    family.into(),
                    "inferred from registry sourceType=file and connector name, repository, documentation URL, or tags".into(),
                );
            }
            other => {
                return (
                    format!("source/other/{other}"),
                    "registry sourceType preserved; no matching family rule".into(),
                );
            }
        }
    }
    if is_streaming_family(&hints) {
        return (
            "destination/stream_messaging".into(),
            "inferred from connector name, repository, documentation URL, or tags containing a known streaming/messaging product".into(),
        );
    }
    let family = match source_type {
        "database" => {
            if is_warehouse_family(&hints) {
                "destination/database_warehouse"
            } else if is_nosql_family(&hints) {
                "destination/database_nosql"
            } else if is_relational_family(&hints) {
                "destination/database_relational"
            } else {
                "destination/database_other"
            }
        }
        "file" => {
            if is_warehouse_family(&hints) {
                "destination/database_warehouse"
            } else if is_object_storage_family(&hints) {
                "destination/files_object_storage"
            } else {
                "destination/files_and_transfer"
            }
        }
        "vectorstore" => "destination/vector_store",
        "api" => "destination/api",
        other => {
            return (
                format!("destination/other/{other}"),
                "registry sourceType preserved; no matching family rule".into(),
            );
        }
    };
    (
        family.into(),
        format!("inferred from registry destination sourceType={source_type}"),
    )
}

fn has_cdc_contract(variant: &RegistryVariant) -> bool {
    variant.config.fields.iter().any(|field| {
        let path = field.path.to_ascii_lowercase();
        let relevant_path =
            path.contains("replication") || path.contains("cursor_method") || path.contains("cdc");
        relevant_path
            && field
                .enum_values
                .iter()
                .filter_map(Value::as_str)
                .any(|value| {
                    matches!(
                        value.to_ascii_lowercase().as_str(),
                        "cdc" | "log_based" | "log-based"
                    )
                })
    })
}

fn is_streaming_family(hints: &str) -> bool {
    [
        "kafka",
        "rabbitmq",
        "pulsar",
        "pubsub",
        "pub/sub",
        "kinesis",
        "event hub",
        "eventhub",
        "redpanda",
        "glassflow",
        "streamsets",
        "timeplus",
    ]
    .iter()
    .any(|term| hints.contains(term))
}

fn is_warehouse_family(hints: &str) -> bool {
    [
        "bigquery",
        "redshift",
        "snowflake",
        "firebolt",
        "teradata",
        "databricks",
        "motherduck",
        "yellowbrick",
        "starburst",
        "clickhouse",
    ]
    .iter()
    .any(|term| hints.contains(term))
}

fn is_relational_family(hints: &str) -> bool {
    [
        "postgres",
        "mysql",
        "mssql",
        "microsoft sql server",
        "oracle",
        "db2",
        "cockroachdb",
        "singlestore",
        "tidb",
        "sap hana",
        "sqlite",
    ]
    .iter()
    .any(|term| hints.contains(term))
}

fn is_nosql_family(hints: &str) -> bool {
    [
        "mongodb",
        "mongo-db",
        "couchbase",
        "firebase",
        "fauna",
        "dynamodb",
        "firestore",
        "surrealdb",
        "redis",
        "azure table",
    ]
    .iter()
    .any(|term| hints.contains(term))
}

fn is_object_storage_family(hints: &str) -> bool {
    [
        "s3",
        "gcs",
        "azure blob",
        "blob storage",
        "object storage",
        "minio",
    ]
    .iter()
    .any(|term| hints.contains(term))
}

fn disposition(
    role: &str,
    variants: &BTreeMap<String, RegistryVariant>,
) -> (&'static str, &'static str, &'static str, Vec<String>) {
    if variants
        .values()
        .any(|variant| variant.custom == Some(true))
    {
        return (
            "unsupported",
            "RNL-CATALOG-CUSTOM-CODE",
            "The registry identifies a custom connector; Runnel does not execute user-provided connector code.",
            vec![],
        );
    }
    if variants
        .values()
        .all(|variant| variant.tombstone == Some(true))
    {
        return (
            "unsupported",
            "RNL-CATALOG-TOMBSTONED",
            "Every published registry variant is tombstoned.",
            vec![],
        );
    }
    let known_types: &[&str] = if role == "source" {
        &["api", "database", "file"]
    } else {
        &["api", "database", "file", "message_queue", "vectorstore"]
    };
    if variants.values().any(|variant| {
        !variant
            .source_type
            .as_deref()
            .is_some_and(|kind| known_types.contains(&kind))
    }) {
        return (
            "unsupported",
            "RNL-CATALOG-UNKNOWN-FAMILY",
            "The registry family is missing or unclassified; no adapter is selected until the family contract is reviewed.",
            vec![],
        );
    }
    if variants.values().any(|variant| {
        !matches!(
            variant.language.as_deref(),
            Some("manifest-only" | "python" | "java")
        )
    }) {
        return (
            "unsupported",
            "RNL-CATALOG-UNKNOWN-LANGUAGE",
            "The registry language is absent or unknown, so no native execution contract can be selected.",
            vec![],
        );
    }
    if variants
        .values()
        .any(|variant| matches!(variant.language.as_deref(), Some("python" | "java")))
    {
        return (
            "planned",
            "RNL-CATALOG-CONNECTOR-IMAGE-REQUIRES-NATIVE-ADAPTER",
            "This definition is published as an Airbyte Python or Java connector image. Runnel never executes the image; a separate native Rust adapter and its conformance evidence are required before support.",
            vec![],
        );
    }
    if role == "source" {
        (
            "planned",
            "RNL-CATALOG-NO-CONNECTOR-SPECIFIC-CONFORMANCE",
            "The generic declarative runtime does not establish this connector definition as supported; connector-specific compatibility evidence is still required.",
            vec!["docs/compatibility/airbyte-cdk-v7.45.0.md".into()],
        )
    } else {
        (
            "planned",
            "RNL-CATALOG-NO-DESTINATION-PARITY-CONFORMANCE",
            "The Runnel destination adapter has no Airbyte destination connector protocol and output-parity evidence for this definition.",
            vec!["docs/compatibility/destination-output-contract.md".into()],
        )
    }
}

#[cfg(test)]
#[path = "../tests/unit/normalize/tests.rs"]
mod tests;
