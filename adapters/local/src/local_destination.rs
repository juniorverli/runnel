//! The `local` destination type: the core's shared immutable-object rules over a directory.
//!
//! ```yaml
//! type: local
//! path: /var/lib/runnel/raw   # absolute; created at the first run
//! format: parquet
//! write_mode: append
//! schema: { ... }
//! ```
//!
//! The data namespace of this destination is the directory, so the run's control state and its
//! objects share one store, as a Cloud Storage destination keeps both in its bucket.
use std::path::Path;
use std::sync::{Arc, OnceLock};

use runnel_core::Diagnostic;
use runnel_core::destinations::{
    ControlAccess, ControlHandle, ControlOpenError, ControlRequest, DestinationContract,
    DestinationFlags, DestinationOperation, DestinationRegistration, LoadedDestination,
    ObjectDestinationContract, OperationCapabilities, RegistrationError, StorageRequirements,
    StreamSelection,
};
use serde_json::{Value, json};

pub const LOCAL_DESTINATION_TYPE: &str = "local";
/// The destination field that holds the directory.
const PATH_FIELD: &str = "path";
/// Object-destination fields this type does not take: Iceberg tables are published through a
/// catalog this type has none of.
const NOT_LOCAL: &[&str] = &["bucket", "table", "iceberg"];
const FLAGS: DestinationFlags = DestinationFlags {
    retries_expired_runs: true,
    skip_previous_object_reads: false,
    accepts_files: true,
};
const OBJECT: ObjectDestinationContract = ObjectDestinationContract::new(LOCAL_DESTINATION_TYPE)
    .with_uri_prefix("file://")
    .with_namespace_field(PATH_FIELD);

/// Whether `path` names a store directory: the core's rule for an absolute directory written one
/// way. A pure check of the text; it touches no file.
pub fn valid_local_path(path: &str) -> bool {
    runnel_core::destinations::valid_absolute_directory(path)
}

/// Register the local destination through the same boundary as other adapters.
///
/// # Errors
/// Returns registry conflicts; repeated registration is idempotent.
pub fn register_local() -> Result<(), RegistrationError> {
    runnel_core::destinations::register(DestinationRegistration {
        destination_type: LOCAL_DESTINATION_TYPE,
        contract: Arc::new(LocalDestinationContract),
        flags: FLAGS,
        terminal_records: None,
    })
    .map(|_| ())
}

pub struct LocalDestinationContract;

impl DestinationContract for LocalDestinationContract {
    fn supports_control_store(&self) -> bool {
        true
    }

    /// The directory the destination names holds the control records beside the objects. A
    /// directory that does not exist has no run in it, and nothing is created unless the caller
    /// asked to create on write (`state import`).
    fn open_control(
        &self,
        request: ControlRequest<'_>,
    ) -> Result<Option<ControlHandle>, ControlOpenError> {
        let destination = request
            .loaded
            .plan
            .destination()
            .ok_or(ControlOpenError::Invalid("destination_invalid"))?;
        if !valid_local_path(&destination.bucket) {
            return Err(ControlOpenError::Invalid("destination_invalid"));
        }
        let root = std::path::PathBuf::from(&destination.bucket);
        match std::fs::metadata(&root) {
            Ok(meta) if !meta.is_dir() => return Err(ControlOpenError::Unavailable),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if !matches!(request.access, ControlAccess::CreateOrWrite) {
                    return Ok(None);
                }
            }
            Err(_) => return Err(ControlOpenError::Unavailable),
            Ok(_) => {}
        }
        let store = match request.access {
            ControlAccess::ReadOnly => crate::LocalObjectStore::open_existing(root).map(Some),
            ControlAccess::ReadWrite => crate::LocalObjectStore::open_existing_for_write(root),
            ControlAccess::CreateOrWrite => crate::LocalObjectStore::new(root).map(Some),
        }
        .map_err(|_| ControlOpenError::Unavailable)?;
        Ok(store.map(|store| ControlHandle::new(store, destination.bucket.clone())))
    }

    fn storage_requirements(&self) -> StorageRequirements {
        OBJECT.storage_requirements()
    }

    fn valid_data_storage(&self, namespace: &str) -> bool {
        valid_local_path(namespace)
    }

    fn object_uri(&self, namespace: &str, path: &str) -> Option<String> {
        OBJECT.object_uri(namespace, path)
    }

    fn capabilities(&self, operation: DestinationOperation) -> Option<OperationCapabilities> {
        OBJECT.capabilities(operation)
    }

    fn specification(&self) -> Option<Value> {
        let mut spec = OBJECT.specification()?;
        let properties = &mut spec["connection_specification"]["properties"];
        for field in NOT_LOCAL {
            if let Some(properties) = properties.as_object_mut() {
                properties.remove(*field);
            }
        }
        properties[PATH_FIELD] = json!({
            "type": "string", "minLength": 2, "maxLength": runnel_core::destinations::MAX_DIRECTORY_PATH_BYTES,
            "description": "Absolute path of the directory that holds the data and the control state. Created at the first run. A local file system on one machine; not a network mount."
        });
        Some(spec)
    }

    /// The object fields with `path` where they have `bucket`, and without the Iceberg fields.
    fn allowed_fields(&self) -> &'static [&'static str] {
        static FIELDS: OnceLock<Vec<&'static str>> = OnceLock::new();
        FIELDS
            .get_or_init(|| {
                OBJECT_FIELDS
                    .iter()
                    .copied()
                    .filter(|field| !NOT_LOCAL.contains(field))
                    .chain([PATH_FIELD])
                    .collect()
            })
            .as_slice()
    }

    /// A relative `path` is bound to the directory of the document that names it. The core hands
    /// the document to its registered adapter for this, so no destination field is known there.
    fn resolve_document(
        &self,
        document_path: &Path,
        destination: &mut Value,
    ) -> Result<(), Vec<Diagnostic>> {
        if destination.get("type").and_then(Value::as_str) != Some(LOCAL_DESTINATION_TYPE) {
            return Ok(());
        }
        let Some(path) = destination.get(PATH_FIELD).and_then(Value::as_str) else {
            return Ok(());
        };
        if Path::new(path).is_absolute() || path.trim().is_empty() {
            return Ok(());
        }
        let relative = path.strip_prefix("./").unwrap_or(path);
        if relative.starts_with('~')
            || relative.contains(['\\', ':'])
            || relative.chars().any(char::is_control)
            || relative
                .split('/')
                .any(|part| part.is_empty() || part == "." || part == "..")
        {
            return Err(vec![runnel_core::diagnostic(
                "RNL-DESTINATION-PATH-INVALID",
                "destination",
                "/path",
                "A relative local path must have no parent, empty or dot segment, no trailing slash, backslash, tilde prefix or control character.",
            )]);
        }
        let parent = document_path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let base = std::fs::canonicalize(parent).map_err(|_| {
            vec![runnel_core::diagnostic(
                "RNL-DESTINATION-PATH-INVALID",
                "destination",
                "/path",
                "The destination document directory could not be resolved.",
            )]
        })?;
        let resolved = base.join(relative);
        let resolved = resolved.to_str().ok_or_else(|| {
            vec![runnel_core::diagnostic(
                "RNL-DESTINATION-PATH-INVALID",
                "destination",
                "/path",
                "The local store path must be valid UTF-8.",
            )]
        })?;
        destination[PATH_FIELD] = Value::String(resolved.to_owned());
        Ok(())
    }

    fn validate(&self, destination: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic> {
        let mut errors = OBJECT.validate(destination, streams);
        errors.retain(|error| error.code != "RNL-DESTINATION-BUCKET-INVALID");
        for error in &mut errors {
            if error.code == "RNL-DESTINATION-BUCKET-REQUIRED" {
                error.code = "RNL-DESTINATION-PATH-REQUIRED";
                error.message =
                    "A local destination requires path, the absolute path of its store directory.";
            }
        }
        // The shared rules accept any non-empty namespace; the directory rule is this adapter's.
        if let Some(path) = destination.get(PATH_FIELD).and_then(Value::as_str)
            && !path.trim().is_empty()
            && !valid_local_path(path)
        {
            let (code, message) = if Path::new(path).is_absolute() {
                (
                    "RNL-DESTINATION-PATH-INVALID",
                    "A local destination path must have no empty, dot or dot-dot segment, no trailing slash, no backslash and no control character.",
                )
            } else {
                (
                    "RNL-DESTINATION-PATH-RELATIVE",
                    "A local destination path must be absolute: it names one directory whatever the working directory is.",
                )
            };
            errors.push(Diagnostic {
                http_error: None,
                code,
                document: "destination",
                path: format!("/{PATH_FIELD}"),
                message,
            });
        }
        errors
    }

    fn load(&self, destination: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        OBJECT.load(destination)
    }
}

/// The destination fields of a shared object destination, which this type adapts.
const OBJECT_FIELDS: &[&str] = runnel_core::destinations::OBJECT_DESTINATION_FIELDS;

/// The URI of a run's manifest object: a `file://` URI of the object's name under the store
/// directory. The store keeps each object under a hashed file name, so the URI identifies the
/// object and is not a path to open.
pub fn local_run_manifest_uri(path: &str, connection_id: &str, run_id: &str) -> String {
    OBJECT
        .object_uri(
            path,
            &runnel_core::commit::run_manifest_path(connection_id, run_id),
        )
        .expect("the object contract always represents a namespace and relative path")
}

#[cfg(test)]
#[path = "../tests/unit/local_destination/tests.rs"]
mod tests;
