//! Destination settings, validation, and registration with the core.
use runnel_core::commit::{SourceSyncMode, WriteMode};
use runnel_core::destinations::{
    DestinationContract, DestinationRegistration, LoadedDestination, RegistrationError,
    StreamSelection,
};
use runnel_core::digest::sha256_hex;
use runnel_core::mapping::OutputIdentity;
use runnel_core::{Diagnostic, destinations};
use serde_json::Value;
use std::{any::Any, sync::Arc};

use crate::receipt::MssqlTerminalRecords;
use crate::{DESTINATION_TYPE, OUTPUT_FORMAT, SUPPORTED_FIELDS, quote, sql};

/// Runnel-owned SQL Server destination settings, validated without opening the file.
#[derive(Clone, Debug, PartialEq)]
pub struct DestinationConfig {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub target_schema: String,
    pub username: Option<String>,
    pub credential_reference: String,
    pub plaintext: bool,
    pub table_prefix: String,
    pub write_mode: String,
    pub schema: Value,
    /// Fail a full-refresh overwrite that would replace a table with zero rows.
    /// Defaults to true. Keep omission distinct for the durable commit identity.
    pub reject_empty_overwrite: Option<bool>,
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
        let required = |key: &str| {
            object
                .get(key)
                .and_then(Value::as_str)
                .filter(|value| !value.trim().is_empty() && !value.contains('\0'))
                .ok_or_else(|| format!("/{key}"))
        };
        let host = required("host")?.to_owned();
        let database = required("database")?.to_owned();
        let port = match object.get("port") {
            None => 1433,
            Some(port) => port
                .as_u64()
                .and_then(|n| u16::try_from(n).ok())
                .filter(|n| *n != 0)
                .ok_or_else(|| "/port".to_owned())?,
        };
        let target_schema = match object.get("target_schema") {
            None => "dbo",
            Some(_) => required("target_schema")?,
        }
        .to_owned();
        quote(&target_schema).map_err(|_| "/target_schema".to_owned())?;
        let plaintext = match object.get("ssl_mode") {
            None => false,
            Some(v) if v.as_str() == Some("verify-full") => false,
            Some(v) if v.as_str() == Some("disable") && loopback(&host) => true,
            _ => return Err("/ssl_mode".to_owned()),
        };
        let (username, credential_reference) = match (
            object.contains_key("password_secret"),
            object.contains_key("access_token_secret"),
        ) {
            (true, false) => (
                Some(required("username")?.to_owned()),
                required("password_secret")?,
            ),
            (false, true) if !plaintext && !object.contains_key("username") => {
                (None, required("access_token_secret")?)
            }
            _ => return Err("/password_secret".to_owned()),
        };
        if !runnel_core::secrets::reference_is_valid(credential_reference) {
            return Err("/password_secret".to_owned());
        }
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
        sql::columns(&schema).map_err(|_| "/schema".to_owned())?;
        let reject_empty_overwrite = match object.get("reject_empty_overwrite") {
            None => None,
            Some(Value::Bool(value)) => Some(*value),
            Some(_) => return Err("/reject_empty_overwrite".to_owned()),
        };
        Ok(Self {
            host,
            port,
            database,
            target_schema,
            username,
            plaintext,
            credential_reference: credential_reference.to_owned(),
            table_prefix: table_prefix.to_owned(),
            write_mode: write_mode.to_owned(),
            schema,
            reject_empty_overwrite,
        })
    }

    pub(crate) fn output_identity(&self) -> Result<OutputIdentity, String> {
        let canonical =
            serde_json_canonicalizer::to_string(&self.schema).map_err(|_| "/schema".to_owned())?;
        Ok(OutputIdentity {
            schema: sha256_hex(canonical),
            format: sha256_hex(OUTPUT_FORMAT),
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

    /// The cursor column as a repair's window bounds meet it, `None` when it is not a date or a
    /// timestamp.
    pub(crate) fn repair_cursor_column(
        &self,
        cursor_field: &str,
    ) -> Option<runnel_core::destinations::RepairCursorColumn> {
        use runnel_core::destinations::RepairCursorColumn;
        let columns = crate::sql::columns(&self.schema).ok()?;
        match columns
            .iter()
            .find(|column| column.name == cursor_field)?
            .kind
        {
            crate::sql::SqlType::Date => Some(RepairCursorColumn::new("date", 86_400_000_000)),
            crate::sql::SqlType::NaiveTime => Some(RepairCursorColumn::new("datetime2(6)", 1)),
            crate::sql::SqlType::ZonedTime => Some(RepairCursorColumn::new("datetimeoffset(6)", 1)),
            _ => None,
        }
    }

    /// Whether the table's columns can carry a repair of `dedup`: `replace` replaces rows by the
    /// cursor column, which must hold a date or a timestamp, and the other modes compare the
    /// primary key, whose paths must each be a declared scalar column. The refusal is a registered
    /// code.
    pub(crate) fn repair_columns_supported(
        &self,
        dedup: runnel_core::commit::RepairDedup,
        cursor_field: &str,
        primary_key: &[Vec<String>],
    ) -> Result<(), &'static str> {
        // An `append_deduped` stream merges each window by its key and its cursor, so what its
        // repair needs of the table is what `skip_existing` needs: the key as plain columns.
        let dedup = if self.deduplicates() {
            runnel_core::commit::RepairDedup::SkipExisting
        } else {
            dedup
        };
        let columns = crate::sql::columns(&self.schema).map_err(|_| "destination_invalid")?;
        if dedup == runnel_core::commit::RepairDedup::Replace {
            return match columns.iter().find(|column| column.name == cursor_field) {
                Some(column)
                    if matches!(
                        column.kind,
                        crate::sql::SqlType::Date
                            | crate::sql::SqlType::NaiveTime
                            | crate::sql::SqlType::ZonedTime
                    ) =>
                {
                    Ok(())
                }
                _ => Err("RNL-REPAIR-CURSOR-COLUMN-TYPE"),
            };
        }
        if !primary_key.is_empty()
            && primary_key
                .iter()
                .all(|path| crate::sql::is_key_path(&columns, path))
        {
            Ok(())
        } else {
            Err("RNL-REPAIR-KEY-COLUMN")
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
            "host": self.host,
            "port": self.port,
            "database": self.database,
            "target_schema": self.target_schema,
            "table_prefix": self.table_prefix,
            "write_mode": self.write_mode,
            "schema": self.schema,
        });
        // Preserve the fingerprint of documents already used by an earlier release.
        if self.reject_empty_overwrite == Some(true) {
            config["reject_empty_overwrite"] = Value::Bool(true);
        }
        let canonical = serde_json_canonicalizer::to_string(&config)
            .map_err(|_| "destination_identity_invalid".to_owned())?;
        Ok(sha256_hex(canonical))
    }

    pub(crate) fn mode_for_source(
        &self,
        source_mode: SourceSyncMode,
    ) -> Result<WriteMode, Diagnostic> {
        let mode = destinations::parse_write_mode(&self.write_mode);
        let capabilities = MssqlDestinationContract
            .capabilities(destinations::DestinationOperation::NativeRun)
            .expect("SQL Server declares its native operation");
        mode.filter(|mode| capabilities.supports_pair(source_mode, *mode))
            .ok_or_else(|| diagnostic(
                "RNL-SYNC-DESTINATION-INCOMPATIBLE",
                "destination",
                "/write_mode",
                "SQL Server supports full_refresh with append, overwrite, or overwrite_deduped, and incremental with append or append_deduped.",
            ))
    }
}

/// Register SQL Server configuration validation and its local terminal-record
/// reader. The CLI owns run dispatch and supplies the local control store.
pub fn register() -> Result<(), RegistrationError> {
    destinations::register(DestinationRegistration {
        destination_type: DESTINATION_TYPE,
        contract: Arc::new(MssqlDestinationContract),
        flags: runnel_core::destinations::DestinationFlags {
            skip_previous_object_reads: true,
            retries_expired_runs: true,
            accepts_files: false,
        },
        terminal_records: Some(Arc::new(MssqlTerminalRecords)),
    })
    .map(|_| {
        destinations::register_runtime(DESTINATION_TYPE, Arc::new(crate::runtime::MssqlRuntime));
    })
}

pub struct MssqlDestinationContract;

impl DestinationContract for MssqlDestinationContract {
    fn supports_control_store(&self) -> bool {
        true
    }

    fn open_control(
        &self,
        request: destinations::ControlRequest<'_>,
    ) -> Result<Option<destinations::ControlHandle>, destinations::ControlOpenError> {
        crate::run::open_control(request)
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
            checkpoint: destinations::CheckpointBehavior::WithRun,
            checkpoint_write_modes: &[WriteMode::Append, WriteMode::AppendDeduped],
            unsupported_config_fields: &[],
        })
    }

    fn specification(&self) -> Option<Value> {
        let specification = serde_json::json!({
            "connection_specification": {
                "type":"object",
                "additionalProperties":false,
                "required":["type", "host", "database", "schema"],
                "oneOf":[
                    {"required":["username", "password_secret"], "properties":{"access_token_secret":false}},
                    {"required":["access_token_secret"], "properties":{
                        "username":false, "password_secret":false, "ssl_mode":{"const":"verify-full"}
                    }}
                ],
                "properties": {
                    "type":{"type":"string", "const":"mssql"},
                    "host":{"type":"string", "minLength":1},
                    "port":{"type":"integer","minimum":1,"maximum":65535,"default":1433},
                    "database":{"type":"string","minLength":1},
                    "target_schema":{"type":"string","default":"dbo"},
                    "username":{"type":"string"},
                    "password_secret":{"type":"string", "secret":true},
                    "access_token_secret":{"type":"string", "secret":true},
                    "ssl_mode":{"enum":["verify-full","disable"],"default":"verify-full"},
                    "table_prefix":{"type":"string", "pattern":"^[A-Za-z0-9_]{1,128}$", "default":"runnel"},
                    "write_mode":{"type":"string", "default":"overwrite"},
                    "schema":{"type":"object"},
                    "reject_empty_overwrite":{"type":"boolean", "default":true}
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
                    "RNL-MSSQL-DESTINATION-INVALID",
                    "destination",
                    path,
                    "SQL Server destination configuration or schema is invalid.",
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
                            "SQL Server does not support the selected source sync mode.",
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
                            let declared = crate::sql::columns(&config.schema).unwrap_or_default();
                            if paths.iter().any(|path| {
                                !runnel_core::mapping::primary_key_paths_exist(&config.schema, std::slice::from_ref(path))
                                    || !crate::sql::is_key_path(&declared, path)
                            }) {
                                errors.push(diagnostic(
                                    "RNL-PRIMARY-KEY-SCHEMA-MISMATCH",
                                    "destination",
                                    format!("/streams/{}/primary_key", stream.index),
                                    "Every primary-key path must be one declared top-level scalar field of the SQL Server output schema.",
                                ));
                            }
                        }
                        _ => errors.push(diagnostic(
                            "RNL-PRIMARY-KEY-REQUIRED",
                            "destination",
                            format!("/streams/{}/primary_key", stream.index),
                            "Deduplicated SQL Server modes require a non-empty source primary_key.",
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
                "RNL-MSSQL-DESTINATION-INVALID",
                "destination",
                path,
                "SQL Server destination configuration or schema is invalid.",
            )
        })?;
        let identity = config.output_identity().map_err(|path| {
            diagnostic(
                "RNL-MSSQL-DESTINATION-INVALID",
                "destination",
                path,
                "SQL Server output schema cannot be represented canonically.",
            )
        })?;
        Ok(Arc::new(LoadedMssql { config, identity }))
    }
}

pub struct LoadedMssql {
    config: DestinationConfig,
    identity: OutputIdentity,
}

/// The validated local SQL Server destination settings from a loaded pipeline.
pub fn destination_config(
    loaded: &runnel_core::ValidatedConfiguration,
) -> Option<&DestinationConfig> {
    loaded
        .external_destination
        .as_ref()?
        .as_any()
        .downcast_ref::<LoadedMssql>()
        .map(|destination| &destination.config)
}

impl LoadedDestination for LoadedMssql {
    fn output_identity(&self) -> OutputIdentity {
        self.identity.clone()
    }

    fn write_mode(&self, source_mode: SourceSyncMode) -> Result<WriteMode, Diagnostic> {
        self.config.mode_for_source(source_mode)
    }

    fn contract_mismatch(&self) -> Diagnostic {
        diagnostic(
            "RNL-MSSQL-DESTINATION-MISMATCH",
            "destination",
            "/schema",
            "SQL Server destination output identity does not match the selected pipeline.",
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

pub(crate) fn loopback(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_overwrite_default_matches_an_explicit_false_commit_identity() {
        let mut document = serde_json::json!({
            "type": "mssql",
            "host": "db.example.test",
            "database": "warehouse",
            "username": "loader",
            "password_secret": "db-password",
            "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
        });
        let default = DestinationConfig::parse(&document).unwrap();
        assert!(default.reject_empty_overwrite.unwrap_or(true));
        document["reject_empty_overwrite"] = Value::Bool(false);
        let explicit_false = DestinationConfig::parse(&document).unwrap();
        assert!(!explicit_false.reject_empty_overwrite.unwrap_or(true));
        assert_eq!(default.commit_identity(), explicit_false.commit_identity());
        document["reject_empty_overwrite"] = Value::Bool(true);
        let explicit_true = DestinationConfig::parse(&document).unwrap();
        assert_ne!(default.commit_identity(), explicit_true.commit_identity());
    }
}
