//! ClickHouse destination settings, validation, and registration with the core.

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
use url::Url;

use crate::{DESTINATION_TYPE, SUPPORTED_FIELDS};

#[derive(Clone, Debug, PartialEq)]
pub struct DestinationConfig {
    pub url: String,
    pub database: String,
    pub table_prefix: String,
    pub write_mode: String,
    pub schema: Value,
    pub user_secret: String,
    pub password_secret: String,
    pub allow_insecure_http_loopback: bool,
    pub use_json_type: bool,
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

        if object.get("require_strict_lease").and_then(Value::as_bool) == Some(true) {
            return Err("/require_strict_lease".to_owned());
        }

        let allow_insecure_http_loopback = match object.get("allow_insecure_http_loopback") {
            None => false,
            Some(Value::Bool(v)) => *v,
            Some(_) => return Err("/allow_insecure_http_loopback".to_owned()),
        };

        let url_str = object
            .get("url")
            .and_then(Value::as_str)
            .ok_or_else(|| "/url".to_owned())?;
        validate_clickhouse_url(url_str, allow_insecure_http_loopback)
            .map_err(|_| "/url".to_owned())?;

        let database = object
            .get("database")
            .and_then(Value::as_str)
            .filter(|d| is_valid_identifier(d))
            .ok_or_else(|| "/database".to_owned())?;

        let table_prefix = object
            .get("table_prefix")
            .and_then(Value::as_str)
            .unwrap_or("runnel");
        if !is_valid_identifier(table_prefix) {
            return Err("/table_prefix".to_owned());
        }

        let write_mode = object
            .get("write_mode")
            .and_then(Value::as_str)
            .unwrap_or("overwrite");
        // `append_deduped` needs a merge this destination does not implement.
        if !matches!(
            WriteMode::parse(write_mode),
            Some(WriteMode::Append | WriteMode::Overwrite | WriteMode::OverwriteDeduped)
        ) {
            return Err("/write_mode".to_owned());
        }

        let schema = object
            .get("schema")
            .filter(|s| s.is_object() && s.get("type").and_then(Value::as_str) == Some("object"))
            .cloned()
            .ok_or_else(|| "/schema".to_owned())?;
        jsonschema::validator_for(&schema).map_err(|_| "/schema".to_owned())?;

        let user_secret = object
            .get("user_secret")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| "/user_secret".to_owned())?;
        let password_secret = object
            .get("password_secret")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| "/password_secret".to_owned())?;

        // An overwrite with no rows is always refused: the setting is accepted only as `true`.
        if !matches!(
            object.get("reject_empty_overwrite"),
            None | Some(Value::Bool(true))
        ) {
            return Err("/reject_empty_overwrite".to_owned());
        }

        let use_json_type = match object.get("use_json_type") {
            None => false,
            Some(Value::Bool(v)) => *v,
            Some(_) => return Err("/use_json_type".to_owned()),
        };

        Ok(Self {
            url: url_str.to_owned(),
            database: database.to_owned(),
            table_prefix: table_prefix.to_owned(),
            write_mode: write_mode.to_owned(),
            schema,
            user_secret: user_secret.to_owned(),
            password_secret: password_secret.to_owned(),
            allow_insecure_http_loopback,
            use_json_type,
        })
    }

    pub fn commit_identity(&self) -> String {
        let mut hasher = Sha256::new();
        hasher.update(self.url.as_bytes());
        hasher.update(b"|");
        hasher.update(self.database.as_bytes());
        hasher.update(b"|");
        hasher.update(self.table_prefix.as_bytes());
        hasher.update(b"|");
        hasher.update(self.write_mode.as_bytes());
        hex::encode(hasher.finalize())
    }
}

pub fn validate_clickhouse_url(
    raw: &str,
    allow_insecure_loopback: bool,
) -> Result<Url, &'static str> {
    let parsed = Url::parse(raw).map_err(|_| "invalid_url")?;
    match parsed.scheme() {
        "https" => Ok(parsed),
        "http" => {
            if !allow_insecure_loopback {
                return Err("tls_required");
            }
            let host = parsed.host_str().ok_or("missing_host")?;
            if host == "127.0.0.1" || host == "::1" || host == "localhost" {
                Ok(parsed)
            } else {
                Err("insecure_http_non_loopback")
            }
        }
        _ => Err("unsupported_scheme"),
    }
}

fn is_valid_identifier(s: &str) -> bool {
    !s.is_empty() && s.len() <= 128 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

#[derive(Clone, Debug)]
pub struct LoadedClickHouse {
    pub config: DestinationConfig,
}

impl LoadedDestination for LoadedClickHouse {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn output_identity(&self) -> OutputIdentity {
        OutputIdentity {
            schema: self.config.schema.to_string(),
            format: crate::OUTPUT_FORMAT.to_owned(),
        }
    }

    fn write_mode(&self, _source_mode: SourceSyncMode) -> Result<WriteMode, Diagnostic> {
        WriteMode::parse(&self.config.write_mode).ok_or_else(|| Diagnostic {
            code: "RNL-CLICKHOUSE-DESTINATION-INVALID",
            document: "destination",
            path: "/write_mode".to_owned(),
            message: "ClickHouse destination write_mode is invalid",
            http_error: None,
        })
    }

    fn contract_mismatch(&self) -> Diagnostic {
        Diagnostic {
            code: "RNL-CLICKHOUSE-DESTINATION-MISMATCH",
            document: "destination",
            path: "/schema".to_owned(),
            message: "ClickHouse destination output identity does not match the selected connection.",
            http_error: None,
        }
    }
}

pub fn destination_config(
    loaded: &runnel_core::ValidatedConfiguration,
) -> Option<&DestinationConfig> {
    loaded
        .external_destination
        .as_ref()?
        .as_any()
        .downcast_ref::<LoadedClickHouse>()
        .map(|d| &d.config)
}

/// Full refresh with append or either overwrite, and incremental with append. The server has no
/// conditional write, so the committed cursor of an incremental stream is kept in the publication
/// markers of the control table the destination already writes (see [`crate::control`]).
pub const CLICKHOUSE_MODE_PAIRS: &[destinations::ModePair] = &[
    destinations::ModePair {
        source: SourceSyncMode::FullRefresh,
        destination: WriteMode::Append,
    },
    destinations::ModePair {
        source: SourceSyncMode::FullRefresh,
        destination: WriteMode::Overwrite,
    },
    destinations::ModePair {
        source: SourceSyncMode::FullRefresh,
        destination: WriteMode::OverwriteDeduped,
    },
    destinations::ModePair {
        source: SourceSyncMode::Incremental,
        destination: WriteMode::Append,
    },
];

struct ClickHouseContract;

impl DestinationContract for ClickHouseContract {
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
            mode_pairs: CLICKHOUSE_MODE_PAIRS,
            default_write_mode: Some(WriteMode::Overwrite),
            control_columns: true,
            checkpoint: destinations::CheckpointBehavior::Unsupported,
            checkpoint_write_modes: &[],
            unsupported_config_fields: &[],
        })
    }

    fn allowed_fields(&self) -> &'static [&'static str] {
        SUPPORTED_FIELDS
    }

    fn validate(&self, destination: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic> {
        let mut errors = Vec::new();
        if let Err(path) = DestinationConfig::parse(destination) {
            errors.push(Diagnostic {
                code: "RNL-CLICKHOUSE-DESTINATION-INVALID",
                document: "destination",
                path,
                message: "ClickHouse destination configuration is invalid",
                http_error: None,
            });
        }
        // The same refusal preflight gives, named per stream: an incremental stream appends.
        if let Ok(config) = DestinationConfig::parse(destination) {
            errors.extend(
                streams
                    .iter()
                    .filter(|stream| stream.sync_mode.as_deref() == Some("incremental"))
                    .filter(|_| config.write_mode != "append")
                    .map(|stream| Diagnostic {
                        code: "RNL-SYNC-DESTINATION-INCOMPATIBLE",
                        document: "connection",
                        path: format!("/streams/{}/sync_mode", stream.index),
                        message: "The ClickHouse destination accepts incremental streams with write_mode append only.",
                        http_error: None,
                    }),
            );
        }
        errors
    }

    fn load(&self, value: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        DestinationConfig::parse(value)
            .map(|config| Arc::new(LoadedClickHouse { config }) as Arc<dyn LoadedDestination>)
            .map_err(|path| Diagnostic {
                code: "RNL-CLICKHOUSE-DESTINATION-INVALID",
                document: "destination",
                path,
                message: "ClickHouse destination configuration is invalid",
                http_error: None,
            })
    }
}

pub fn register() -> Result<(), RegistrationError> {
    destinations::register(DestinationRegistration {
        destination_type: DESTINATION_TYPE,
        contract: Arc::new(ClickHouseContract),
        flags: runnel_core::destinations::DestinationFlags {
            skip_previous_object_reads: true,
            retries_expired_runs: true,
            accepts_files: false,
        },
        terminal_records: None,
    })?;
    destinations::register_runtime(DESTINATION_TYPE, Arc::new(crate::run::ClickHouseRuntime));
    Ok(())
}
