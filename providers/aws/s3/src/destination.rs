//! Amazon S3 registration around the core's shared immutable-object rules. The bucket is the
//! namespace, and the region, endpoint and loopback switch are read by [`S3DestinationConfig`].
use crate::config::{S3_FIELDS, S3DestinationConfig, valid_bucket_name};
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
pub const S3_DESTINATION_TYPE: &str = "s3";
/// The commit protocol is the object one. The destination lands no raw files: it has no file sinks,
/// so a `layout` that copies files is not offered.
const FLAGS: DestinationFlags = DestinationFlags {
    retries_expired_runs: true,
    skip_previous_object_reads: false,
    accepts_files: false,
};
/// The object field that names a raw path, which this destination does not use: it lands no raw files.
/// The `table` and `iceberg` fields are accepted, so a run can publish an Iceberg table.
const EXCLUDED_OBJECT_FIELDS: &[&str] = &["raw_path"];
const OBJECT: ObjectDestinationContract =
    ObjectDestinationContract::new(S3_DESTINATION_TYPE).with_uri_prefix("s3://");

/// Register the Amazon S3 destination through the same boundary as the other adapters.
///
/// # Errors
/// Returns registry conflicts; repeated registration is idempotent.
pub fn register_s3() -> Result<(), RegistrationError> {
    runnel_core::destinations::register(DestinationRegistration {
        destination_type: S3_DESTINATION_TYPE,
        contract: Arc::new(S3DestinationContract),
        flags: FLAGS,
        terminal_records: None,
    })
    .map(|_| ())
}

/// The contract of an `s3` destination.
pub struct S3DestinationContract;

impl DestinationContract for S3DestinationContract {
    fn supports_control_store(&self) -> bool {
        true
    }

    /// The control records lie in the destination's bucket under its prefix, where the run writes
    /// them, reached through the same client settings and egress rule as the run.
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
        let config = S3DestinationConfig::parse(&document)
            .map_err(|_| ControlOpenError::Invalid("RNL-DESTINATION-CONFIG-INVALID"))?;
        let client = config
            .build_client(&destination.bucket, runnel_http::current_egress_policy)
            .map_err(|_| ControlOpenError::Unavailable)?;
        let store = crate::ObjectStore::new(destination.bucket.clone(), client)
            .in_prefix(&destination.prefix);
        remember_destination_prefix(&request.loaded.pipeline_id, &destination.prefix);
        let location = store.control_location();
        Ok(Some(ControlHandle::new(store, location)))
    }
    fn storage_requirements(&self) -> StorageRequirements {
        OBJECT.storage_requirements()
    }
    fn valid_data_storage(&self, namespace: &str) -> bool {
        valid_bucket_name(namespace)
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
        schema["properties"]["bucket"] = json!({
            "type": "string", "minLength": 3, "maxLength": 63,
            "description": "S3 bucket name: lowercase letters, digits, dots and hyphens, starting and ending with a letter or a digit, with no two dots in a row."
        });
        schema["properties"]["region"] = json!({
            "type": "string", "pattern": "^[a-z][a-z0-9-]{0,31}$",
            "description": "AWS region of the bucket, such as eu-west-1. Absent: AWS_REGION, then AWS_DEFAULT_REGION, then us-east-1."
        });
        schema["properties"]["endpoint"] = json!({
            "type": "string",
            "description": "Optional custom endpoint origin for an S3-compatible store or an emulator. Requests then use path-style URLs. Plain http is accepted only for a loopback address with allow_insecure_loopback."
        });
        schema["properties"]["allow_insecure_loopback"] = json!({
            "type": "boolean", "default": false,
            "description": "Allow plain http for a loopback endpoint. Only for a local emulator; it is off when absent."
        });
        Some(spec)
    }
    /// The object fields without `raw_path`, plus this destination's own fields. The bucket stays
    /// the namespace.
    fn allowed_fields(&self) -> &'static [&'static str] {
        static FIELDS: std::sync::OnceLock<Vec<&'static str>> = std::sync::OnceLock::new();
        FIELDS
            .get_or_init(|| {
                OBJECT_DESTINATION_FIELDS
                    .iter()
                    .copied()
                    .filter(|field| !EXCLUDED_OBJECT_FIELDS.contains(field))
                    .chain(S3_FIELDS.iter().copied())
                    .collect()
            })
            .as_slice()
    }
    fn validate(&self, destination: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic> {
        let mut errors = OBJECT.validate(destination, streams);
        for error in &mut errors {
            match error.code {
                "RNL-DESTINATION-BUCKET-REQUIRED" => {
                    error.message = "S3 destination requires a bucket name."
                }
                "RNL-DESTINATION-BUCKET-INVALID" => error.message = "S3 bucket name is invalid.",
                "RNL-DESTINATION-PREFIX-INVALID" => {
                    error.message =
                        "S3 prefix must be relative and cannot contain dot-segments or backslashes."
                }
                _ => {}
            }
        }
        if let Err(diagnostic) = S3DestinationConfig::parse(destination)
            && !errors.iter().any(|error| error.path == diagnostic.path)
        {
            errors.push(diagnostic);
        }
        errors
    }
    fn load(&self, destination: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        let _config = S3DestinationConfig::parse(destination)?;
        OBJECT.load(destination)
    }
}

/// The destination prefix of each pipeline this process ran or read, by pipeline ID. A run
/// manifest records the bucket, not its prefix; the manifest URI a run or `status` prints is under
/// the prefix's hidden root, so the process that knows the prefix records it here.
static PREFIXES: std::sync::Mutex<std::collections::BTreeMap<String, String>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

/// Record the destination prefix of `pipeline_id` for the manifest URIs this process prints.
pub fn remember_destination_prefix(pipeline_id: &str, prefix: &str) {
    if let Ok(mut prefixes) = PREFIXES.lock() {
        prefixes.insert(pipeline_id.to_owned(), prefix.to_owned());
    }
}

/// The destination prefix recorded for `pipeline_id`, or none.
pub fn destination_prefix_of(pipeline_id: &str) -> String {
    PREFIXES
        .lock()
        .ok()
        .and_then(|prefixes| prefixes.get(pipeline_id).cloned())
        .unwrap_or_default()
}

/// The URI of a run's manifest object in a bucket: `s3://<bucket>/...`. It is a plain projection, so
/// `status` can print it without a client.
pub fn s3_run_manifest_uri(bucket: &str, prefix: &str, pipeline_id: &str, run_id: &str) -> String {
    let root = runnel_core::commit::hidden_area::hidden_root(prefix);
    OBJECT
        .object_uri(
            bucket,
            &runnel_core::commit::hidden_area::control_object_name(
                &root,
                &runnel_core::commit::run_manifest_path(pipeline_id, run_id),
            ),
        )
        .expect("the object contract always represents a namespace and relative path")
}
