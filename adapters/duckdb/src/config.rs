//! Destination settings, validation, and registration with the core.
use runnel_core::commit::{SourceSyncMode, WriteMode};
use runnel_core::destinations::{
    DestinationContract, DestinationRegistration, LoadedDestination, RegistrationError,
    StreamSelection,
};
use runnel_core::mapping::OutputIdentity;
use runnel_core::{Diagnostic, destinations};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{any::Any, sync::Arc};

use crate::*;

/// Whether a path names the durable local database supported by this adapter.
/// This validates the existing destination policy without opening a database.
pub fn valid_local_database_path(path: &str) -> bool {
    !path.trim().is_empty()
        && path.len() <= 4096
        && !path.contains('\0')
        && !path.contains("://")
        && !path.starts_with("file:")
        // DuckDB opens `md:` and `motherduck:` as a cloud database.
        && !path.to_ascii_lowercase().starts_with("md:")
        && !path.to_ascii_lowercase().starts_with("motherduck:")
        && path != ":memory:"
}

/// Runnel-owned DuckDB destination settings, validated without opening the file.
#[derive(Clone, Debug, PartialEq)]
pub struct DestinationConfig {
    pub path: String,
    pub table_prefix: String,
    pub write_mode: String,
    pub schema: Value,
    /// Fail a full-refresh overwrite that would replace a table with zero rows.
    /// Defaults to true. Keep omission distinct for the durable commit identity.
    pub reject_empty_overwrite: Option<bool>,
    /// Limits for the embedded engine. They do not change the data written, so they are not
    /// part of [`Self::commit_identity`].
    pub resources: Resources,
}

impl DestinationConfig {
    pub fn parse(value: &Value) -> Result<Self, String> {
        let object = value.as_object().ok_or_else(|| "/".to_owned())?;
        if object
            .keys()
            .any(|key| !SUPPORTED_FIELDS.contains(&key.as_str()))
            || object.get("type").and_then(Value::as_str) != Some(DESTINATION_TYPE)
        {
            return Err("/type".to_owned());
        }
        let path = object
            .get("path")
            .and_then(Value::as_str)
            .filter(|path| valid_local_database_path(path))
            .ok_or_else(|| "/path".to_owned())?;
        let table_prefix = object
            .get("table_prefix")
            .and_then(Value::as_str)
            .unwrap_or("runnel");
        if table_prefix.is_empty()
            || table_prefix.len() > 128
            || !table_prefix
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            return Err("/table_prefix".to_owned());
        }
        let write_mode = object
            .get("write_mode")
            .and_then(Value::as_str)
            .unwrap_or("overwrite");
        if WriteMode::parse(write_mode).is_none() {
            return Err("/write_mode".to_owned());
        }
        let schema = object
            .get("schema")
            .filter(|schema| {
                schema.is_object() && schema.get("type").and_then(Value::as_str) == Some("object")
            })
            .cloned()
            .ok_or_else(|| "/schema".to_owned())?;
        jsonschema::validator_for(&schema).map_err(|_| "/schema".to_owned())?;
        // Every declared field becomes a typed column: a schema that cannot is refused here.
        crate::columns::declared(&schema).map_err(|_| "/schema".to_owned())?;
        let reject_empty_overwrite = match object.get("reject_empty_overwrite") {
            None => None,
            Some(Value::Bool(value)) => Some(*value),
            Some(_) => return Err("/reject_empty_overwrite".to_owned()),
        };
        let resources = Resources::parse(object)?;
        Ok(Self {
            path: path.to_owned(),
            table_prefix: table_prefix.to_owned(),
            write_mode: write_mode.to_owned(),
            schema,
            reject_empty_overwrite,
            resources,
        })
    }

    pub(crate) fn output_identity(&self) -> Result<OutputIdentity, String> {
        let canonical =
            serde_json_canonicalizer::to_string(&self.schema).map_err(|_| "/schema".to_owned())?;
        Ok(OutputIdentity {
            schema: hex::encode(Sha256::digest(canonical.as_bytes())),
            format: hex::encode(Sha256::digest(OUTPUT_FORMAT.as_bytes())),
        })
    }

    /// Whether the destination keeps one row per primary key.
    pub(crate) fn deduplicates(&self) -> bool {
        destinations::parse_write_mode(&self.write_mode).is_some_and(destinations::is_deduplicated)
    }

    /// Whether a repair can write into this destination: it replaces or adds rows of a table, so
    /// the write mode must be `append`, or `append_deduped`, where each window is merged by the
    /// stream's key and cursor as a live run merges its rows. The refusal is a registered code.
    pub(crate) fn repair_write_mode_supported(&self) -> Result<(), &'static str> {
        if matches!(
            destinations::parse_write_mode(&self.write_mode),
            Some(WriteMode::Append | WriteMode::AppendDeduped)
        ) {
            Ok(())
        } else {
            Err("RNL-REPAIR-WRITE-MODE-UNSUPPORTED")
        }
    }

    /// Table for one selected stream. Stream keys are JSON `[namespace, name]`
    /// pairs, so the table is named after the stream rather than its identity.
    pub(crate) fn table_name(&self, stream_key: &str) -> String {
        let stem = match serde_json::from_str::<(Option<String>, String)>(stream_key) {
            Ok((Some(namespace), name)) => format!("{namespace}_{name}"),
            Ok((None, name)) => name,
            Err(_) => stream_key.to_owned(),
        };
        format!("{}_{}", self.table_prefix, stem)
    }

    pub(crate) fn commit_identity(&self) -> Result<String, String> {
        let mut config = serde_json::json!({
            "table_prefix": self.table_prefix,
            "write_mode": self.write_mode,
            "schema": self.schema,
        });
        // `false` and an absent key are one document: the key joins the identity only when it is true.
        if self.reject_empty_overwrite == Some(true) {
            config["reject_empty_overwrite"] = Value::Bool(true);
        }
        let canonical = serde_json_canonicalizer::to_string(&config)
            .map_err(|_| "destination_identity_invalid".to_owned())?;
        Ok(hex::encode(Sha256::digest(canonical.as_bytes())))
    }

    pub(crate) fn mode_for_source(
        &self,
        source_mode: SourceSyncMode,
    ) -> Result<WriteMode, Diagnostic> {
        let mode = destinations::parse_write_mode(&self.write_mode);
        let capabilities = DuckDbDestinationContract
            .capabilities(destinations::DestinationOperation::NativeRun)
            .expect("DuckDB declares its native operation");
        mode.filter(|mode| capabilities.supports_pair(source_mode, *mode))
            .ok_or_else(|| diagnostic(
                "RNL-SYNC-DESTINATION-INCOMPATIBLE",
                "destination",
                "/write_mode",
                "DuckDB supports full_refresh with append, overwrite, or overwrite_deduped, and incremental with append or append_deduped.",
            ))
    }
}

/// Register DuckDB configuration validation and its local terminal-record
/// reader. The CLI owns run dispatch and supplies the local control store.
pub fn register() -> Result<(), RegistrationError> {
    destinations::register(DestinationRegistration {
        destination_type: DESTINATION_TYPE,
        contract: Arc::new(DuckDbDestinationContract),
        flags: runnel_core::destinations::DestinationFlags {
            skip_previous_object_reads: true,
            retries_expired_runs: true,
            accepts_files: false,
        },
        terminal_records: Some(Arc::new(DuckDbTerminalRecords)),
    })
    .map(|_| {
        destinations::register_runtime(DESTINATION_TYPE, Arc::new(crate::runtime::DuckDbRuntime));
    })
}

pub struct DuckDbDestinationContract;

impl DestinationContract for DuckDbDestinationContract {
    fn supports_control_store(&self) -> bool {
        true
    }

    /// The control store is the database file the destination names. A file that does not exist has
    /// no run in it. DuckDB lets one process write a file, so a run holds it and the operator
    /// commands wait for it to finish: that is the lease rule of this destination.
    fn open_control(
        &self,
        request: destinations::ControlRequest<'_>,
    ) -> Result<Option<destinations::ControlHandle>, destinations::ControlOpenError> {
        use destinations::{ControlAccess, ControlHandle, ControlOpenError};
        let config = destination_config(request.loaded)
            .ok_or(ControlOpenError::Invalid("destination_invalid"))?;
        let path = std::path::Path::new(&config.path);
        let store = match request.access {
            ControlAccess::ReadOnly => crate::DuckDbControlStore::open_existing_read_only(path),
            ControlAccess::ReadWrite => crate::DuckDbControlStore::open_existing(path),
            ControlAccess::CreateOrWrite => crate::DuckDbControlStore::open(path).map(Some),
        }
        .map_err(|_| ControlOpenError::Unavailable)?;
        Ok(store.map(|store| ControlHandle::new(store, config.path.clone())))
    }

    fn storage_requirements(&self) -> destinations::StorageRequirements {
        destinations::StorageRequirements {
            data: destinations::DataStorage::AdapterManaged,
            control: destinations::ControlStorage::AdapterManaged,
        }
    }

    fn capabilities(
        &self,
        _operation: destinations::DestinationOperation,
    ) -> Option<destinations::OperationCapabilities> {
        Some(destinations::OperationCapabilities {
            mode_pairs: destinations::STANDARD_MODE_PAIRS,
            default_write_mode: Some(WriteMode::Overwrite),
            control_columns: true,
            checkpoint: destinations::CheckpointBehavior::Independent,
            checkpoint_write_modes: &[WriteMode::Append, WriteMode::AppendDeduped],
            unsupported_config_fields: &[],
        })
    }

    fn specification(&self) -> Option<Value> {
        let specification = serde_json::json!({
            "connection_specification": {
                "type":"object",
                "additionalProperties":false,
                "required":["type", "path", "schema"],
                "properties": {
                    "type":{"type":"string", "const":"duckdb"},
                    "path":{"type":"string", "minLength":1, "maxLength":4096},
                    "table_prefix":{"type":"string", "pattern":"^[A-Za-z0-9_]{1,128}$", "default":"runnel"},
                    "write_mode":{"type":"string", "default":"overwrite"},
                    "schema":{"type":"object"},
                    "reject_empty_overwrite":{"type":"boolean", "default":true},
                    "memory_limit_bytes":{"type":"integer", "minimum":16777216},
                    "threads":{"type":"integer", "minimum":1, "maximum":256},
                    "temp_directory":{"type":"string", "minLength":1, "maxLength":4096},
                    "max_temp_directory_bytes":{"type":"integer", "minimum":1048576}
                }
            }
        });
        Some(
            self.capabilities(runnel_core::destinations::DestinationOperation::NativeRun)
                .expect("adapter declares native execution")
                .constrain_specification(specification),
        )
    }

    fn allowed_fields(&self) -> &'static [&'static str] {
        SUPPORTED_FIELDS
    }

    fn validate(&self, destination: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic> {
        let config = match DestinationConfig::parse(destination) {
            Ok(config) => config,
            Err(path) => {
                return vec![diagnostic(
                    "RNL-DUCKDB-DESTINATION-INVALID",
                    "destination",
                    path,
                    "DuckDB destination configuration or schema is invalid.",
                )];
            }
        };
        streams
            .iter()
            .filter_map(|stream| {
                let source_mode = match stream.sync_mode.as_deref()? {
                    "full_refresh" => SourceSyncMode::FullRefresh,
                    "incremental" => SourceSyncMode::Incremental,
                    _ => {
                        return Some(diagnostic(
                            "RNL-SYNC-DESTINATION-INCOMPATIBLE",
                            "pipeline",
                            format!("/streams/{}", stream.index),
                            "DuckDB does not support the selected source sync mode.",
                        ));
                    }
                };
                let mode_error = config.mode_for_source(source_mode).err().map(|mut error| {
                    error.path = format!("{} (pipeline /streams/{})", error.path, stream.index);
                    error
                });
                if mode_error.is_some() {
                    return mode_error;
                }
                if config.deduplicates() {
                    let mut errors = Vec::new();
                    match &stream.primary_key {
                        Ok(Some(paths)) if !paths.is_empty() => {
                            let declared = crate::columns::declared(&config.schema).unwrap_or_default();
                            // The upsert is over typed columns: a key is one declared top-level field.
                            if paths.iter().any(|path| {
                                !runnel_core::mapping::primary_key_paths_exist(&config.schema, std::slice::from_ref(path))
                                    || !matches!(path.as_slice(), [name] if declared.iter().any(|column| &column.name == name))
                            }) {
                                errors.push(diagnostic(
                                    "RNL-PRIMARY-KEY-SCHEMA-MISMATCH",
                                    "destination",
                                    format!("/streams/{}/primary_key", stream.index),
                                    "Every primary-key path must be one declared top-level field of the DuckDB output schema.",
                                ));
                            }
                        }
                        _ => errors.push(diagnostic(
                            "RNL-PRIMARY-KEY-REQUIRED",
                            "destination",
                            format!("/streams/{}/primary_key", stream.index),
                            "Deduplicated DuckDB modes require a non-empty source primary_key.",
                        )),
                    }
                    if let Some(cursor) = &stream.cursor {
                        let declared = runnel_core::dedup::declared_cursor(&config.schema, &cursor.field);
                        if let Some(error) = cursor.typing_diagnostic(declared) {
                            errors.push(error);
                        }
                    }
                    if errors.is_empty() { None } else { errors.into_iter().next() }
                } else {
                    None
                }
            })
            .collect()
    }

    fn load(&self, destination: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        let config = DestinationConfig::parse(destination).map_err(|path| {
            diagnostic(
                "RNL-DUCKDB-DESTINATION-INVALID",
                "destination",
                path,
                "DuckDB destination configuration or schema is invalid.",
            )
        })?;
        let identity = config.output_identity().map_err(|path| {
            diagnostic(
                "RNL-DUCKDB-DESTINATION-INVALID",
                "destination",
                path,
                "DuckDB output schema cannot be represented canonically.",
            )
        })?;
        Ok(Arc::new(LoadedDuckDb { config, identity }))
    }
}

pub struct LoadedDuckDb {
    config: DestinationConfig,
    identity: OutputIdentity,
}

/// The validated local DuckDB destination settings from a loaded pipeline.
pub fn destination_config(
    loaded: &runnel_core::ValidatedConfiguration,
) -> Option<&DestinationConfig> {
    loaded
        .external_destination
        .as_ref()?
        .as_any()
        .downcast_ref::<LoadedDuckDb>()
        .map(|destination| &destination.config)
}

impl LoadedDuckDb {
    pub fn config(&self) -> &DestinationConfig {
        &self.config
    }
}

impl LoadedDestination for LoadedDuckDb {
    fn output_identity(&self) -> OutputIdentity {
        self.identity.clone()
    }

    fn write_mode(&self, source_mode: SourceSyncMode) -> Result<WriteMode, Diagnostic> {
        self.config.mode_for_source(source_mode)
    }

    fn contract_mismatch(&self) -> Diagnostic {
        diagnostic(
            "RNL-DUCKDB-DESTINATION-MISMATCH",
            "destination",
            "/schema",
            "DuckDB destination output identity does not match the selected pipeline.",
        )
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

fn diagnostic(
    code: &'static str,
    document: &'static str,
    path: impl Into<String>,
    message: &'static str,
) -> Diagnostic {
    Diagnostic {
        http_error: None,
        code,
        document,
        path: path.into(),
        message,
    }
}

#[cfg(test)]
#[path = "../tests/unit/config/capability_tests.rs"]
mod capability_tests;
