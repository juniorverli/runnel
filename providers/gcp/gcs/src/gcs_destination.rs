//! Cloud Storage registration around the core's shared immutable-object rules.
use runnel_core::Diagnostic;
use runnel_core::destinations::{
    DestinationContract, DestinationFlags, DestinationOperation, DestinationRegistration,
    LoadedDestination, ObjectDestinationContract, OperationCapabilities, RegistrationError,
    StorageRequirements, StreamSelection,
};
use serde_json::Value;
use std::sync::Arc;

pub const GCS_DESTINATION_TYPE: &str = "gcs";
const FLAGS: DestinationFlags = DestinationFlags {
    retries_expired_runs: true,
    skip_previous_object_reads: false,
    accepts_files: true,
};
/// The destination field that holds the domain-events block.
const EVENTS_FIELD: &str = "events";

/// The check of an `events` block that needs the message service's own rules, for example the form
/// of its topic. The GCS adapter never links a message service: a build that compiles one in
/// installs its check with [`register_events_validator`].
pub type EventsValidator = fn(&Value) -> Vec<Diagnostic>;

static EVENTS_VALIDATOR: std::sync::OnceLock<EventsValidator> = std::sync::OnceLock::new();

/// Install the events-block check of this build. The first call wins, so a repeated call changes
/// nothing. Without one, a destination with an `events` block is refused with
/// `RNL-DESTINATION-EVENTS-NOT-COMPILED`.
pub fn register_events_validator(validator: EventsValidator) {
    let _ = EVENTS_VALIDATOR.set(validator);
}
const OBJECT: ObjectDestinationContract =
    ObjectDestinationContract::new(GCS_DESTINATION_TYPE).with_uri_prefix("gs://");

/// Validate an operator-supplied GCS data or control bucket without provider calls.
pub fn valid_gcs_bucket_name(name: &str) -> bool {
    crate::gcs_bucket::violation(name).is_none()
}

/// Register the GCS destination through the same boundary as other adapters.
///
/// # Errors
/// Returns registry conflicts; repeated registration is idempotent.
pub fn register_gcs() -> Result<(), RegistrationError> {
    runnel_core::destinations::register(DestinationRegistration {
        destination_type: GCS_DESTINATION_TYPE,
        contract: Arc::new(GcsDestinationContract),
        flags: FLAGS,
        terminal_records: None,
    })
    .map(|_| ())
}

/// Leave the writer unavailable while retaining validation of historical core
/// object commit records, whose representation is compiled independently.
///
/// # Errors
/// Returns registry conflicts when a writer was already registered.
pub fn register_gcs_not_compiled() -> Result<(), RegistrationError> {
    runnel_core::destinations::register_not_compiled_with_storage_contract(
        GCS_DESTINATION_TYPE,
        "gcs",
        None,
        Arc::new(GcsDestinationContract),
        FLAGS,
    )
    .map(|_| ())
}

pub struct GcsDestinationContract;
impl DestinationContract for GcsDestinationContract {
    fn supports_control_store(&self) -> bool {
        true
    }

    /// The control records lie in the destination's bucket under its prefix, where the run writes
    /// them.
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
        let client = runnel_gcs_client::GoogleStorageClient::from_environment()
            .map_err(|_| ControlOpenError::Unavailable)?;
        let store = crate::GcsObjectStore::new(destination.bucket.clone(), client)
            .in_prefix(&destination.prefix);
        remember_destination_prefix(&request.loaded.connection_id, &destination.prefix);
        let location = store.control_location();
        Ok(Some(ControlHandle::new(store, location)))
    }
    fn storage_requirements(&self) -> StorageRequirements {
        OBJECT.storage_requirements()
    }
    fn valid_data_storage(&self, namespace: &str) -> bool {
        valid_gcs_bucket_name(namespace)
    }
    /// A control record's URI names its object in the hidden area of a destination without a
    /// prefix; [`gcs_run_manifest_uri`] names one under a prefix. Any other path is its own name.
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
    fn repartition_capabilities(
        &self,
    ) -> Option<runnel_core::destinations::RepartitionCapabilities> {
        Some(runnel_core::destinations::OBJECT_REPARTITION_CAPABILITIES)
    }
    fn specification(&self) -> Option<Value> {
        let mut spec = OBJECT.specification()?;
        spec["connection_specification"]["properties"]["bucket"] = serde_json::json!({
            "type":"string", "minLength":3, "maxLength":222,
            "description":"Lowercase GCS bucket name; Runnel additionally rejects reserved spellings and invalid dotted components."
        });
        spec["connection_specification"]["properties"][crate::flat_parts::LAYOUT_FIELD] = serde_json::json!({
            "type":"string", "enum":[crate::flat_parts::STAGING_LAYOUT, crate::flat_parts::FLAT_PARTS_LAYOUT],
            "default":crate::flat_parts::STAGING_LAYOUT,
            "description":"staging: committed objects stay where they were staged and only the commit pointer names them. flat_parts: after each commit, the committed objects are also copied to <prefix>/raw/<connection>/<stream>/[dt=YYYY-MM-DD/]part-<number>.<ext> (the number counts within its dt= folder), which a plain external table can read. Not combined with table: iceberg."
        });
        spec["connection_specification"]["properties"][crate::flat_parts::EMPTY_PART_FIELD] = serde_json::json!({
            "type":"boolean",
            "default":false,
            "description":"With layout: flat_parts and format: parquet, publish a zero-row Parquet part (under dt=1970-01-01/ when date-partitioned) whenever a stream commits an empty view, so external tables always match a file."
        });
        Some(spec)
    }
    /// The object fields plus `events`, `layout` and `empty_part`. `events` is accepted in every build, so that a build without
    /// an events check refuses it with its own registered code instead of an unknown-field error.
    fn allowed_fields(&self) -> &'static [&'static str] {
        static FIELDS: std::sync::OnceLock<Vec<&'static str>> = std::sync::OnceLock::new();
        FIELDS
            .get_or_init(|| {
                OBJECT
                    .allowed_fields()
                    .iter()
                    .copied()
                    .chain([
                        EVENTS_FIELD,
                        crate::flat_parts::LAYOUT_FIELD,
                        crate::flat_parts::EMPTY_PART_FIELD,
                    ])
                    .collect()
            })
            .as_slice()
    }
    fn validate(&self, destination: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic> {
        let mut errors = OBJECT.validate(destination, streams);
        errors.extend(crate::flat_parts::validate_layout(destination));
        match EVENTS_VALIDATOR.get() {
            Some(validator) => errors.extend(validator(destination)),
            None if destination.get(EVENTS_FIELD).is_some() => {
                errors.push(Diagnostic {
                    http_error: None,
                    code: "RNL-DESTINATION-EVENTS-NOT-COMPILED",
                    document: "destination",
                    path: format!("/{EVENTS_FIELD}"),
                    message: "events publishes domain events, which this build leaves out; rebuild with the events feature.",
                });
            }
            None => {}
        }
        for error in &mut errors {
            match error.code {
                "RNL-DESTINATION-BUCKET-REQUIRED" => {
                    error.message = "GCS destination requires a bucket name."
                }
                "RNL-DESTINATION-PREFIX-INVALID" => {
                    error.message = "GCS prefix must be relative and cannot contain dot-segments or backslashes."
                }
                _ => {}
            }
        }
        // A generic `rest` catalog's warehouse is optional and not a BigLake URI; only BigLake and
        // the other catalog types keep this rule.
        let rest_catalog = destination
            .pointer("/iceberg/catalog/type")
            .and_then(Value::as_str)
            == Some("rest");
        if destination.get("table").and_then(Value::as_str) == Some("iceberg") && !rest_catalog {
            let warehouse = destination
                .pointer("/iceberg/catalog/warehouse")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if crate::biglake_warehouse::biglake_project(warehouse).is_none() {
                errors.push(Diagnostic {
                    http_error: None,
                    code: "RNL-DESTINATION-ICEBERG-WAREHOUSE-INVALID",
                    document: "destination",
                    path: "/iceberg/catalog/warehouse".into(),
                    message: "An Iceberg warehouse must be bl://projects/PROJECT/catalogs/CATALOG.",
                });
            }
        }
        if let Some(bucket) = destination.get("bucket").and_then(Value::as_str)
            && !bucket.trim().is_empty()
            && let Some(message) = crate::gcs_bucket::violation(bucket)
        {
            errors.retain(|error| error.code != "RNL-DESTINATION-BUCKET-INVALID");
            errors.insert(
                0,
                Diagnostic {
                    http_error: None,
                    code: "RNL-DESTINATION-BUCKET-INVALID",
                    document: "destination",
                    path: "/bucket".into(),
                    message,
                },
            );
        }
        errors
    }
    fn load(&self, destination: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        OBJECT.load(destination)
    }
}

/// The destination prefix of each connection this process ran or read, by connection ID. A run
/// manifest records the destination bucket, not its prefix; the manifest URI a run or `status`
/// prints is under the prefix's hidden root, so the process that knows the prefix records it here.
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

/// Provider representation of a materialized run record location.
pub fn gcs_run_manifest_uri(
    bucket: &str,
    prefix: &str,
    connection_id: &str,
    run_id: &str,
) -> String {
    let root = runnel_core::commit::hidden_area::hidden_root(prefix);
    OBJECT
        .object_uri(
            bucket,
            &runnel_core::commit::hidden_area::control_object_name(
                &root,
                &runnel_core::commit::run_manifest_path(connection_id, run_id),
            ),
        )
        .expect("the object contract always represents a namespace and relative path")
}

#[cfg(test)]
#[path = "../tests/unit/gcs_destination/tests.rs"]
mod tests;

/// A build that installs no events check refuses an events block with its own registered code, rather
/// than an unknown-field error or a silent drop.
#[cfg(test)]
#[path = "../tests/unit/gcs_destination/events_refusal_tests.rs"]
mod events_refusal_tests;
