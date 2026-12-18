//! Destination settings, validation, and registration with the core.
use super::types::{Column, ColumnKind, identifier_error, project_columns};
use runnel_core::commit::{SourceSyncMode, WriteMode};
use runnel_core::destinations::{
    self, DestinationContract, DestinationRegistration, LoadedDestination, RegistrationError,
    StreamSelection,
};
use runnel_core::mapping::OutputIdentity;
use runnel_core::postgres_contract::PostgresSslMode;
use runnel_core::{Diagnostic, ValidatedConfiguration};
use serde_json::Value;
use std::{any::Any, net::IpAddr, sync::Arc};

pub(crate) const DESTINATION_TYPE: &str = "postgres";
/// The destination type string, for the composition root's not-compiled registration.
pub const TYPE_NAME: &str = DESTINATION_TYPE;
/// The prefix of the terminal records this destination keeps in its control table. The command
/// line declares it for a build that leaves the destination out, so `status` and `state reset`
/// on a PostgreSQL run name the missing feature.
pub const COMMIT_PREFIX: &str = "postgres-commits";
/// The Cargo feature of the command-line crate that compiles this destination in.
pub const CLI_FEATURE: &str = "postgres-destination";
const OUTPUT_FORMAT: &str = "postgres-typed-row-v1";

pub(crate) const SUPPORTED_FIELDS: &[&str] = &[
    "type",
    "host",
    "port",
    "database",
    "username",
    "password_secret",
    "target_schema",
    "ssl_mode",
    "connect_timeout_seconds",
    "statement_timeout_seconds",
    "table_prefix",
    "write_mode",
    "reject_empty_overwrite",
    "schema",
];

/// The control table every pipeline of one target schema shares. A stream table cannot take
/// its name.
pub(crate) const CONTROL_TABLE: &str = "runnel_control_objects";

/// Whether a host name or address is the local machine. A plain connection (`ssl_mode: disable`)
/// is accepted only for these.
pub(crate) fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

/// Runnel-owned PostgreSQL destination settings, validated without connecting.
#[derive(Clone, Debug, PartialEq)]
pub struct DestinationConfig {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub username: String,
    /// A secret reference. The password itself is never in a document.
    pub password_secret: String,
    /// The PostgreSQL schema the stream tables and the control table live in. It is not called
    /// `schema` because that field holds the record schema.
    pub target_schema: String,
    pub ssl_mode: PostgresSslMode,
    pub connect_timeout_seconds: u64,
    pub statement_timeout_seconds: u64,
    pub table_prefix: String,
    pub write_mode: String,
    /// Refuse to replace a table with nothing when a stream in an overwrite mode produced no
    /// records. Append modes are unchanged.
    pub reject_empty_overwrite: bool,
    pub schema: Value,
}

fn integer(
    object: &serde_json::Map<String, Value>,
    field: &str,
    default: u64,
    range: std::ops::RangeInclusive<u64>,
) -> Result<u64, String> {
    match object.get(field) {
        None => Ok(default),
        Some(value) => value
            .as_u64()
            .filter(|value| range.contains(value))
            .ok_or_else(|| format!("/{field}")),
    }
}

fn text<'a>(
    object: &'a serde_json::Map<String, Value>,
    field: &str,
    max: usize,
) -> Result<&'a str, String> {
    object
        .get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty() && text.len() <= max && !text.chars().any(char::is_control))
        .ok_or_else(|| format!("/{field}"))
}

fn simple_name(value: &str, max: usize) -> bool {
    let mut bytes = value.bytes();
    value.len() <= max
        && bytes
            .next()
            .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

impl DestinationConfig {
    /// Parse the merged destination. The error is the JSON pointer of the offending field.
    pub fn parse(value: &Value) -> Result<Self, String> {
        let object = value.as_object().ok_or_else(|| "/".to_owned())?;
        if object
            .keys()
            .any(|key| !SUPPORTED_FIELDS.contains(&key.as_str()))
            || object.get("type").and_then(Value::as_str) != Some(DESTINATION_TYPE)
        {
            return Err("/type".to_owned());
        }
        let host = text(object, "host", 253)?;
        if !host
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_' | b':'))
        {
            return Err("/host".to_owned());
        }
        let port = integer(object, "port", 5432, 1..=65535)?;
        let database = text(object, "database", 63)?;
        let username = text(object, "username", 128)?;
        let password_secret = text(object, "password_secret", 512)?;
        if !runnel_core::secrets::reference_is_valid(password_secret) {
            return Err("/password_secret".to_owned());
        }
        let target_schema = match object.get("target_schema") {
            None => "public",
            Some(value) => value
                .as_str()
                .filter(|name| simple_name(name, 63))
                .ok_or_else(|| "/target_schema".to_owned())?,
        };
        let ssl_mode =
            PostgresSslMode::parse(object.get("ssl_mode")).ok_or_else(|| "/ssl_mode".to_owned())?;
        // TLS is required unless the operator turns it off, and it can be turned off only for a
        // server on this machine: a password never crosses a network in the clear.
        if ssl_mode == PostgresSslMode::Disable && !is_loopback_host(host) {
            return Err("/ssl_mode".to_owned());
        }
        let connect_timeout_seconds = integer(object, "connect_timeout_seconds", 10, 1..=60)?;
        let statement_timeout_seconds =
            integer(object, "statement_timeout_seconds", 120, 1..=3600)?;
        let table_prefix = match object.get("table_prefix") {
            None => "runnel",
            Some(value) => value
                .as_str()
                .filter(|prefix| {
                    !prefix.is_empty()
                        && prefix.len() <= 32
                        && prefix
                            .bytes()
                            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                })
                .ok_or_else(|| "/table_prefix".to_owned())?,
        };
        let write_mode = object
            .get("write_mode")
            .and_then(Value::as_str)
            .unwrap_or("overwrite");
        if WriteMode::parse(write_mode).is_none() {
            return Err("/write_mode".to_owned());
        }
        let reject_empty_overwrite = match object.get("reject_empty_overwrite") {
            None => true,
            Some(Value::Bool(value)) => *value,
            Some(_) => return Err("/reject_empty_overwrite".to_owned()),
        };
        let schema = object
            .get("schema")
            .filter(|schema| {
                schema.is_object() && schema.get("type").and_then(Value::as_str) == Some("object")
            })
            .cloned()
            .ok_or_else(|| "/schema".to_owned())?;
        jsonschema::validator_for(&schema).map_err(|_| "/schema".to_owned())?;
        project_columns(&schema)?;
        Ok(Self {
            host: host.to_owned(),
            port: u16::try_from(port).map_err(|_| "/port".to_owned())?,
            database: database.to_owned(),
            username: username.to_owned(),
            password_secret: password_secret.to_owned(),
            target_schema: target_schema.to_owned(),
            ssl_mode,
            connect_timeout_seconds,
            statement_timeout_seconds,
            table_prefix: table_prefix.to_owned(),
            write_mode: write_mode.to_owned(),
            reject_empty_overwrite,
            schema,
        })
    }

    /// The columns of every stream table. Validated by [`Self::parse`].
    pub(crate) fn columns(&self) -> Result<Vec<Column>, String> {
        project_columns(&self.schema)
    }

    pub(crate) fn output_identity(&self) -> Result<OutputIdentity, String> {
        let canonical =
            serde_json_canonicalizer::to_string(&self.schema).map_err(|_| "/schema".to_owned())?;
        Ok(OutputIdentity {
            schema: runnel_core::digest::sha256_hex(canonical.as_bytes()),
            format: runnel_core::digest::sha256_hex(format!(
                "{OUTPUT_FORMAT}:output-contract-v{}",
                runnel_core::output_contract::CONTRACT_VERSION
            )),
        })
    }

    /// Whether the destination keeps one row per primary key.
    pub(crate) fn deduplicates(&self) -> bool {
        destinations::parse_write_mode(&self.write_mode).is_some_and(destinations::is_deduplicated)
    }

    /// The table of one selected stream. Stream keys are JSON `[namespace, name]` pairs. The name
    /// is refused when PostgreSQL would truncate it, which could merge two streams.
    pub(crate) fn table_name(&self, stream_key: &str) -> Result<String, String> {
        let stem = match serde_json::from_str::<(Option<String>, String)>(stream_key) {
            Ok((Some(namespace), name)) => format!("{namespace}_{name}"),
            Ok((None, name)) => name,
            Err(_) => stream_key.to_owned(),
        };
        let table = format!("{}_{}", self.table_prefix, stem);
        match identifier_error(&table) {
            None if table == CONTROL_TABLE => Err("table_name_conflict".to_owned()),
            None => Ok(table),
            Some(_) => Err("table_name_invalid".to_owned()),
        }
    }

    /// The identity of what a run publishes, recorded in its terminal record. It covers where the
    /// rows land and how, not how to reach the server.
    pub(crate) fn commit_identity(&self) -> Result<String, String> {
        let config = serde_json::json!({
            "target_schema": self.target_schema,
            "table_prefix": self.table_prefix,
            "write_mode": self.write_mode,
            "schema": self.schema,
        });
        let canonical = serde_json_canonicalizer::to_string(&config)
            .map_err(|_| "destination_identity_invalid".to_owned())?;
        Ok(runnel_core::digest::sha256_hex(canonical.as_bytes()))
    }

    pub(crate) fn mode_for_source(
        &self,
        source_mode: SourceSyncMode,
    ) -> Result<WriteMode, Diagnostic> {
        let mode = destinations::parse_write_mode(&self.write_mode);
        let capabilities = operation_capabilities();
        mode.filter(|mode| capabilities.supports_pair(source_mode, *mode))
            .ok_or_else(|| diagnostic(
                "RNL-SYNC-DESTINATION-INCOMPATIBLE",
                "destination",
                "/write_mode",
                "PostgreSQL supports full_refresh with append, overwrite, or overwrite_deduped, and incremental with append or append_deduped.",
            ))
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

    /// Whether the table's columns can carry a repair of `dedup`: `replace` replaces rows by the
    /// cursor column, which must hold a date or a timestamp, and the other modes compare the
    /// primary key, whose paths must each be a declared column that is not `jsonb`. The refusal is
    /// a registered code.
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
        if dedup == runnel_core::commit::RepairDedup::Replace {
            let columns = self.columns().map_err(|_| "destination_invalid")?;
            return match columns.iter().find(|column| column.name == cursor_field) {
                Some(column)
                    if matches!(
                        column.kind,
                        ColumnKind::Date | ColumnKind::Timestamp | ColumnKind::TimestampTz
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
                .all(|path| self.key_column(path).is_some())
        {
            Ok(())
        } else {
            Err("RNL-REPAIR-KEY-COLUMN")
        }
    }

    /// The cursor column as a repair's window bounds meet it, `None` when it is not a date or a
    /// timestamp.
    pub(crate) fn repair_cursor_column(
        &self,
        cursor_field: &str,
    ) -> Option<runnel_core::destinations::RepairCursorColumn> {
        use runnel_core::destinations::RepairCursorColumn;
        let columns = self.columns().ok()?;
        match columns
            .iter()
            .find(|column| column.name == cursor_field)?
            .kind
        {
            ColumnKind::Date => Some(RepairCursorColumn::new("date", 86_400_000_000)),
            ColumnKind::Timestamp => Some(RepairCursorColumn::new("timestamp", 1)),
            ColumnKind::TimestampTz => Some(RepairCursorColumn::new("timestamptz", 1)),
            _ => None,
        }
    }

    /// The column a primary key path names, when the path is one top-level declared column that
    /// is not `jsonb`: the key a unique index can hold.
    pub(crate) fn key_column(&self, path: &[String]) -> Option<String> {
        let [name] = path else {
            return None;
        };
        self.columns()
            .ok()?
            .into_iter()
            .find(|column| column.name == *name && column.kind != ColumnKind::Jsonb)
            .map(|column| column.name)
    }
}

fn operation_capabilities() -> destinations::OperationCapabilities {
    destinations::OperationCapabilities {
        mode_pairs: destinations::STANDARD_MODE_PAIRS,
        default_write_mode: Some(WriteMode::Overwrite),
        control_columns: true,
        // One commit unit: the run. `commit_granularity: window` makes the run read its datetime
        // windows on demand, as many as its limits hold, and publish them with the run, in the same
        // transaction.
        checkpoint: destinations::CheckpointBehavior::WithRun,
        checkpoint_write_modes: &[WriteMode::Append, WriteMode::AppendDeduped],
        unsupported_config_fields: &[],
    }
}

/// Register the PostgreSQL destination's configuration validation and its terminal-record reader.
/// The command line registers the run path (the runtime) beside it.
pub fn register_destination() -> Result<(), RegistrationError> {
    destinations::register(DestinationRegistration {
        destination_type: DESTINATION_TYPE,
        contract: Arc::new(PostgresDestinationContract),
        flags: runnel_core::destinations::DestinationFlags {
            skip_previous_object_reads: true,
            retries_expired_runs: true,
            accepts_files: false,
        },
        terminal_records: Some(Arc::new(super::receipt::PostgresTerminalRecords)),
    })
    .map(|_| {
        destinations::register_runtime(DESTINATION_TYPE, Arc::new(super::runtime::PostgresRuntime));
    })
}

pub struct PostgresDestinationContract;

impl DestinationContract for PostgresDestinationContract {
    fn supports_control_store(&self) -> bool {
        true
    }

    fn open_control(
        &self,
        request: destinations::ControlRequest<'_>,
    ) -> Result<Option<destinations::ControlHandle>, destinations::ControlOpenError> {
        use destinations::{ControlAccess, ControlHandle, ControlOpenError};
        let config = destination_config(request.loaded)
            .ok_or(ControlOpenError::Invalid("destination_invalid"))?;
        let mut secrets = runnel_core::destinations::DynSecrets(request.secrets);
        let password = runnel_core::execution::resolve_destination_secret(
            &mut secrets,
            &config.password_secret,
            None,
            std::time::Duration::from_secs(10),
        )
        .map_err(|_| ControlOpenError::Invalid("secret_unavailable"))?;
        let location = format!(
            "postgres://{}:{}/{}?schema={}",
            config.host, config.port, config.database, config.target_schema
        );
        let store = match request.access {
            ControlAccess::ReadOnly | ControlAccess::ReadWrite => {
                super::control::PgControlStore::open_existing(config, &password.value)
            }
            ControlAccess::CreateOrWrite => {
                super::control::PgControlStore::connect(config, &password.value).map(Some)
            }
        }
        .map_err(|_| ControlOpenError::Unavailable)?;
        Ok(store.map(|store| ControlHandle::new(store, location)))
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
        Some(operation_capabilities())
    }

    fn specification(&self) -> Option<Value> {
        let specification = serde_json::json!({
            "connection_specification": {
                "type": "object",
                "additionalProperties": false,
                "required": ["type", "host", "database", "username", "password_secret", "schema"],
                "properties": {
                    "type": {"type": "string", "const": "postgres"},
                    "host": {"type": "string", "minLength": 1, "maxLength": 253},
                    "port": {"type": "integer", "minimum": 1, "maximum": 65535, "default": 5432},
                    "database": {"type": "string", "minLength": 1, "maxLength": 63},
                    "username": {"type": "string", "minLength": 1, "maxLength": 128},
                    "password_secret": {"type": "string", "secret": true, "minLength": 1, "maxLength": 512, "description": "Reference to the secret that holds the password. The password is never written in a document."},
                    "target_schema": {"type": "string", "pattern": "^[A-Za-z_][A-Za-z0-9_]{0,62}$", "default": "public", "description": "The PostgreSQL schema of the stream tables and of the control table runnel_control_objects."},
                    "ssl_mode": {"type": "string", "enum": ["verify-full", "disable"], "default": "verify-full", "description": "verify-full requires TLS and checks the server certificate and host name. disable is accepted only for localhost or a loopback address."},
                    "connect_timeout_seconds": {"type": "integer", "minimum": 1, "maximum": 60, "default": 10},
                    "statement_timeout_seconds": {"type": "integer", "minimum": 1, "maximum": 3600, "default": 120},
                    "table_prefix": {"type": "string", "pattern": "^[A-Za-z0-9_]{1,32}$", "default": "runnel"},
                    "write_mode": {"type": "string", "default": "overwrite"},
                    "reject_empty_overwrite": {"type": "boolean", "default": true},
                    "schema": {"type": "object"}
                }
            }
        });
        Some(operation_capabilities().constrain_specification(specification))
    }

    fn allowed_fields(&self) -> &'static [&'static str] {
        SUPPORTED_FIELDS
    }

    fn validate(&self, destination: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic> {
        let config = match DestinationConfig::parse(destination) {
            Ok(config) => config,
            Err(path) => {
                return vec![diagnostic(
                    "RNL-POSTGRES-DESTINATION-INVALID",
                    "destination",
                    path,
                    "PostgreSQL destination configuration or schema is invalid.",
                )];
            }
        };
        let columns = config.columns().unwrap_or_default();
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
                            "PostgreSQL does not support the selected source sync mode.",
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
                if let Some(name) = &stream.name
                    && config.table_name(&format!("[null,{}]", Value::String(name.clone())))
                        .is_err()
                {
                    return Some(diagnostic(
                        "RNL-POSTGRES-DESTINATION-INVALID",
                        "destination",
                        format!("/streams/{}", stream.index),
                        "The table name of the stream is empty, too long for PostgreSQL (63 bytes), or contains NUL.",
                    ));
                }
                if !config.deduplicates() {
                    return None;
                }
                let mut errors = Vec::new();
                match &stream.primary_key {
                    Ok(Some(paths)) if !paths.is_empty() => {
                        if paths.iter().any(|path| {
                            !runnel_core::mapping::primary_key_paths_exist(
                                &config.schema,
                                std::slice::from_ref(path),
                            )
                        }) {
                            errors.push(diagnostic(
                                "RNL-PRIMARY-KEY-SCHEMA-MISMATCH",
                                "destination",
                                format!("/streams/{}/primary_key", stream.index),
                                "Every primary-key path must resolve to the PostgreSQL output schema.",
                            ));
                        } else if paths.iter().any(|path| {
                            !matches!(path.as_slice(), [name] if columns.iter().any(|column| {
                                column.name == *name && column.kind != ColumnKind::Jsonb
                            }))
                        }) {
                            errors.push(diagnostic(
                                "RNL-PRIMARY-KEY-SCHEMA-MISMATCH",
                                "destination",
                                format!("/streams/{}/primary_key", stream.index),
                                "PostgreSQL primary-key paths must each name one top-level scalar column.",
                            ));
                        }
                    }
                    _ => errors.push(diagnostic(
                        "RNL-PRIMARY-KEY-REQUIRED",
                        "destination",
                        format!("/streams/{}/primary_key", stream.index),
                        "Deduplicated PostgreSQL modes require a non-empty source primary_key.",
                    )),
                }
                if let Some(cursor) = &stream.cursor {
                    let declared = runnel_core::dedup::declared_cursor(&config.schema, &cursor.field);
                    if let Some(error) = cursor.typing_diagnostic(declared) {
                        errors.push(error);
                    }
                }
                errors.into_iter().next()
            })
            .collect()
    }

    fn load(&self, destination: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        let config = DestinationConfig::parse(destination).map_err(|path| {
            diagnostic(
                "RNL-POSTGRES-DESTINATION-INVALID",
                "destination",
                path,
                "PostgreSQL destination configuration or schema is invalid.",
            )
        })?;
        let identity = config.output_identity().map_err(|path| {
            diagnostic(
                "RNL-POSTGRES-DESTINATION-INVALID",
                "destination",
                path,
                "PostgreSQL output schema cannot be represented canonically.",
            )
        })?;
        Ok(Arc::new(LoadedPostgresDestination { config, identity }))
    }
}

pub struct LoadedPostgresDestination {
    config: DestinationConfig,
    identity: OutputIdentity,
}

/// The validated PostgreSQL destination settings of a loaded pipeline.
pub fn destination_config(loaded: &ValidatedConfiguration) -> Option<&DestinationConfig> {
    loaded
        .external_destination
        .as_ref()?
        .as_any()
        .downcast_ref::<LoadedPostgresDestination>()
        .map(|destination| &destination.config)
}

impl LoadedPostgresDestination {
    pub fn config(&self) -> &DestinationConfig {
        &self.config
    }
}

impl LoadedDestination for LoadedPostgresDestination {
    fn output_identity(&self) -> OutputIdentity {
        self.identity.clone()
    }

    fn write_mode(&self, source_mode: SourceSyncMode) -> Result<WriteMode, Diagnostic> {
        self.config.mode_for_source(source_mode)
    }

    fn contract_mismatch(&self) -> Diagnostic {
        diagnostic(
            "RNL-POSTGRES-DESTINATION-MISMATCH",
            "destination",
            "/schema",
            "PostgreSQL destination output identity does not match the selected pipeline.",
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
#[path = "../../tests/unit/destination/config_tests.rs"]
mod tests;
