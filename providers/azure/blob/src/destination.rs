//! Azure Blob Storage registration around the core's shared immutable-object rules. The container
//! is the namespace, and the account, endpoint, authorization and secret are read by
//! [`AzureBlobConfig`](crate::config::AzureBlobConfig).
use crate::config::{AZURE_FIELDS, AzureBlobConfig, EXCLUDED_OBJECT_FIELDS, valid_container_name};
use runnel_core::Diagnostic;
use runnel_core::destinations::{
    DestinationContract, DestinationFlags, DestinationOperation, DestinationRegistration,
    LoadedDestination, OBJECT_DESTINATION_FIELDS, OBJECT_REPARTITION_CAPABILITIES,
    ObjectDestinationContract, OperationCapabilities, RegistrationError, RepartitionCapabilities,
    StorageRequirements, StreamSelection,
};
use serde_json::{Value, json};
use std::sync::Arc;

/// The destination type name of this destination.
pub const AZURE_BLOB_DESTINATION_TYPE: &str = "azure_blob";
/// The commit protocol is the Cloud Storage one. The destination lands no raw files: it has no file
/// sinks, so a `layout` that copies files is not offered.
const FLAGS: DestinationFlags = DestinationFlags {
    retries_expired_runs: true,
    skip_previous_object_reads: false,
    accepts_files: false,
};
const OBJECT: ObjectDestinationContract =
    ObjectDestinationContract::new(AZURE_BLOB_DESTINATION_TYPE)
        .with_namespace_field("container")
        .with_uri_prefix("azure-blob://");

/// Register the Azure Blob Storage destination through the same boundary as the other adapters.
///
/// # Errors
/// Returns registry conflicts; repeated registration is idempotent.
pub fn register_azure_blob() -> Result<(), RegistrationError> {
    runnel_core::destinations::register(DestinationRegistration {
        destination_type: AZURE_BLOB_DESTINATION_TYPE,
        contract: Arc::new(AzureBlobDestinationContract),
        flags: FLAGS,
        terminal_records: None,
    })
    .map(|_| ())
}

/// The contract of an `azure_blob` destination.
pub struct AzureBlobDestinationContract;

impl DestinationContract for AzureBlobDestinationContract {
    fn supports_control_store(&self) -> bool {
        true
    }

    /// The control records lie in the destination's container under its prefix, where the run
    /// writes them, reached through the same client settings, secret and egress rule as the run.
    fn open_control(
        &self,
        request: runnel_core::destinations::ControlRequest<'_>,
    ) -> Result<
        Option<runnel_core::destinations::ControlHandle>,
        runnel_core::destinations::ControlOpenError,
    > {
        use runnel_core::destinations::{ControlHandle, ControlOpenError};
        let destination = request
            .loaded
            .plan
            .destination()
            .ok_or(ControlOpenError::Invalid("destination_invalid"))?;
        let document: Value = serde_json::from_slice(&request.loaded.destination_bytes)
            .map_err(|_| ControlOpenError::Invalid("RNL-DESTINATION-CONFIG-INVALID"))?;
        let config = crate::AzureBlobConfig::parse(&document)
            .map_err(|_| ControlOpenError::Invalid("RNL-DESTINATION-CONFIG-INVALID"))?;
        let secret = match config.secret_reference() {
            None => None,
            Some(reference) => Some(
                request
                    .secrets
                    .access(reference, std::time::Duration::from_secs(30))
                    .map_err(|_| ControlOpenError::Invalid("secret_unavailable"))?
                    .value,
            ),
        };
        let client = config
            .build_client(secret.as_deref(), runnel_http::current_egress_policy)
            .map_err(|_| ControlOpenError::Unavailable)?;
        let store = crate::ObjectStore::new(destination.bucket.clone(), client)
            .in_prefix(&destination.prefix);
        remember_destination_prefix(&request.loaded.connection_id, &destination.prefix);
        let location = store.control_location();
        Ok(Some(ControlHandle::new(store, location)))
    }
    fn storage_requirements(&self) -> StorageRequirements {
        OBJECT.storage_requirements()
    }
    fn valid_data_storage(&self, namespace: &str) -> bool {
        valid_container_name(namespace)
    }
    /// A control record's URI names its object under the hidden root of the destination without a
    /// prefix. Any other path is its own name.
    fn object_uri(&self, namespace: &str, path: &str) -> Option<String> {
        OBJECT.object_uri(
            namespace,
            &runnel_core::commit::hidden_area::control_object_name(
                &runnel_core::commit::hidden_area::hidden_root(""),
                path,
            ),
        )
    }
    fn capabilities(&self, operation: DestinationOperation) -> Option<OperationCapabilities> {
        OBJECT.capabilities(operation)
    }
    fn repartition_capabilities(&self) -> Option<RepartitionCapabilities> {
        Some(OBJECT_REPARTITION_CAPABILITIES)
    }
    fn specification(&self) -> Option<Value> {
        let mut spec = OBJECT.specification()?;
        let schema = &mut spec["connection_specification"];
        // The specification offers only what `allowed_fields` accepts.
        for field in EXCLUDED_OBJECT_FIELDS {
            if let Some(properties) = schema["properties"].as_object_mut() {
                properties.remove(*field);
            }
        }
        schema["properties"]["container"] = json!({
            "type": "string", "minLength": 3, "maxLength": 63,
            "description": "Azure Blob Storage container name: lowercase letters, digits and single hyphens, starting and ending with a letter or digit."
        });
        schema["properties"]["account"] = json!({
            "type": "string", "pattern": "^[a-z0-9]{3,24}$",
            "description": "Storage account name. The public endpoint is https://<account>.blob.core.windows.net unless endpoint is set."
        });
        schema["properties"]["endpoint"] = json!({
            "type": "string",
            "description": "Optional custom endpoint origin, for an emulator or a private endpoint. The account is then the first path segment. Plain http is accepted only for a loopback address with allow_insecure_loopback."
        });
        schema["properties"]["allow_insecure_loopback"] = json!({
            "type": "boolean", "default": false,
            "description": "Allow plain http for a loopback endpoint. Only for a local emulator; it is off when absent."
        });
        schema["properties"]["auth"] = json!({
            "type": "string",
            "enum": ["shared_key", "sas", "workload_identity", "managed_identity"],
            "default": "shared_key",
            "description": "shared_key: the account key from secret. sas: a shared access signature query from secret. workload_identity: Microsoft Entra ID through the federated token file of Kubernetes workload identity. managed_identity: Microsoft Entra ID through the instance metadata service."
        });
        schema["properties"]["secret"] = json!({
            "type": "string", "secret": true,
            "description": "Secret holding the account key (shared_key) or of the signature query (sas). Not used by the identity methods."
        });
        schema["properties"]["client_id"] = json!({
            "type": "string",
            "description": "managed_identity only: the client ID of a user-assigned identity. Absent for the system-assigned identity."
        });
        if let Some(required) = schema["required"].as_array_mut() {
            required.retain(|field| field != "bucket");
            for field in ["container", "account"] {
                if !required.iter().any(|name| name == field) {
                    required.push(json!(field));
                }
            }
        }
        // The two methods that sign with a secret need it; `auth` absent is `shared_key`.
        if let Some(rules) = schema["allOf"].as_array_mut() {
            rules.push(json!({
                "if": {"properties": {"auth": {"enum": ["shared_key", "sas"]}}},
                "then": {"required": ["secret"]}
            }));
        }
        Some(spec)
    }
    /// The object fields without `bucket`, `table`, `iceberg` and `raw_path`, plus this destination's
    /// own fields. The container replaces the bucket as the namespace.
    fn allowed_fields(&self) -> &'static [&'static str] {
        static FIELDS: std::sync::OnceLock<Vec<&'static str>> = std::sync::OnceLock::new();
        FIELDS
            .get_or_init(|| {
                OBJECT_DESTINATION_FIELDS
                    .iter()
                    .copied()
                    .filter(|field| !EXCLUDED_OBJECT_FIELDS.contains(field))
                    .chain(AZURE_FIELDS.iter().copied())
                    .collect()
            })
            .as_slice()
    }
    fn validate(&self, destination: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic> {
        let mut errors = OBJECT.validate(destination, streams);
        for error in &mut errors {
            match error.code {
                "RNL-DESTINATION-BUCKET-REQUIRED" => {
                    error.message = "Azure Blob Storage destination requires a container name."
                }
                "RNL-DESTINATION-BUCKET-INVALID" => {
                    error.message = "Azure Blob Storage container name is invalid."
                }
                "RNL-DESTINATION-PREFIX-INVALID" => {
                    error.message = "Azure Blob Storage prefix must be relative and cannot contain dot-segments or backslashes."
                }
                _ => {}
            }
        }
        if let Err(diagnostic) = AzureBlobConfig::parse(destination)
            && !errors.iter().any(|error| error.path == diagnostic.path)
        {
            errors.push(diagnostic);
        }
        errors
    }
    fn load(&self, destination: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        let _config = AzureBlobConfig::parse(destination)?;
        OBJECT.load(destination)
    }
}

/// The destination prefix of each connection this process ran or read, by connection ID. A run
/// manifest records the container, not its prefix; the manifest URI a run or `status` prints is
/// under the prefix's hidden root, so the process that knows the prefix records it here.
static PREFIXES: std::sync::Mutex<std::collections::BTreeMap<String, String>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

/// Record the destination prefix of `connection_id` for the manifest URIs this process prints.
pub fn remember_destination_prefix(connection_id: &str, prefix: &str) {
    if let Ok(mut prefixes) = PREFIXES.lock() {
        prefixes.insert(connection_id.to_owned(), prefix.to_owned());
    }
}

/// The destination prefix recorded for `connection_id`, or none.
pub fn destination_prefix_of(connection_id: &str) -> String {
    PREFIXES
        .lock()
        .ok()
        .and_then(|prefixes| prefixes.get(connection_id).cloned())
        .unwrap_or_default()
}

/// The URI of a run's manifest object in a container: `azure-blob://<container>/...`. It is a plain
/// projection, so `status` can print it without a client.
pub fn azure_blob_run_manifest_uri(
    container: &str,
    prefix: &str,
    connection_id: &str,
    run_id: &str,
) -> String {
    let root = runnel_core::commit::hidden_area::hidden_root(prefix);
    OBJECT
        .object_uri(
            container,
            &runnel_core::commit::hidden_area::control_object_name(
                &root,
                &runnel_core::commit::run_manifest_path(connection_id, run_id),
            ),
        )
        .expect("the object contract always represents a namespace and relative path")
}
