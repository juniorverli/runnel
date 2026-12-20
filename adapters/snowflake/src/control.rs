//! Snowflake destination registration, document validation, and unknown-outcome recovery.

use std::any::Any;
use std::sync::Arc;
use std::time::Duration;

use runnel_core::commit::{CommitError, SourceSyncMode, WriteMode as CoreWriteMode};
use runnel_core::destinations::{
    self, CheckpointBehavior, ControlHandle, ControlOpenError, ControlRequest, ControlStorage,
    DataStorage, DestinationContract, DestinationFlags, DestinationOperation,
    DestinationRegistration, LoadedDestination, ModePair, OperationCapabilities,
    StorageRequirements, StreamSelection,
};
use runnel_core::mapping::OutputIdentity;
use runnel_core::{Diagnostic, ValidatedConfiguration, diagnostic};
use serde_json::{Value, json};

use crate::columns::valid_identifier;

/// Destination `type` in a Runnel destination document.
pub const SNOWFLAKE_DESTINATION_TYPE: &str = "snowflake";

/// Prefix of the run receipts in the control table.
pub const SNOWFLAKE_COMMIT_PREFIX: &str = "snowflake-commits";

/// Control table of the stage-based planner in [`crate::planner`], which no run uses.
pub const DEFAULT_CONTROL_TABLE: &str = "_runnel_commits";

/// The one domain a run sends its requests and its credential to.
const ACCOUNT_DOMAIN: &str = "snowflakecomputing.com";

pub(crate) const FIELDS: &[&str] = &[
    "type",
    "account",
    "database",
    "target_schema",
    "warehouse",
    "role",
    "user",
    "private_key_secret",
    "public_key_fingerprint",
    "oauth_token_secret",
    "table_prefix",
    "write_mode",
    "schema",
];

/// Whether `account` is a Snowflake account identifier: one to four labels of letters, digits,
/// hyphens and underscores, separated by dots (`myorg-myaccount`, or the older
/// `locator.region.cloud`). A URL, a host with a port or a path, and anything with user
/// information is not one, so the host a credential goes to is always inside Snowflake's domain.
#[must_use]
pub fn valid_account_identifier(account: &str) -> bool {
    let labels: Vec<&str> = account.split('.').collect();
    account.len() <= 190
        && (1..=4).contains(&labels.len())
        && labels.iter().all(|label| {
            (1..=63).contains(&label.len())
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
                && label.as_bytes()[0].is_ascii_alphanumeric()
                && !label.ends_with('-')
        })
}

/// The base URL of the SQL API for a checked account identifier, or `None` for anything else.
#[must_use]
pub fn account_base_url(account: &str) -> Option<String> {
    valid_account_identifier(account).then(|| format!("https://{account}.{ACCOUNT_DOMAIN}"))
}

/// The credential a run resolves, by the secret reference that holds it.
#[derive(Clone, Debug)]
pub(crate) enum Credential {
    OAuth {
        secret: String,
    },
    KeyPair {
        user: String,
        secret: String,
        fingerprint: String,
    },
}

impl Credential {
    pub fn secret(&self) -> &str {
        match self {
            Self::OAuth { secret } | Self::KeyPair { secret, .. } => secret,
        }
    }
}

/// Where the account is and who connects: all an operator command needs to reach the control
/// table.
#[derive(Clone, Debug)]
pub(crate) struct Connection {
    pub account: String,
    pub database: String,
    pub target_schema: String,
    pub warehouse: Option<String>,
    pub role: Option<String>,
    pub credential: Credential,
}

impl Connection {
    pub(crate) fn parse(value: &Value) -> Result<Self, &'static str> {
        let object = value.as_object().ok_or("")?;
        let field = |key: &'static str, path: &'static str| match object.get(key) {
            None => Ok(None),
            Some(Value::String(text)) if !text.trim().is_empty() => Ok(Some(text.trim())),
            Some(_) => Err(path),
        };
        // The account is checked before anything else is read, and long before a credential is
        // resolved: no request leaves for a host this check did not build.
        let account = field("account", "/account")?
            .filter(|account| valid_account_identifier(account))
            .ok_or("/account")?;
        let identifier = |key: &'static str, path: &'static str| {
            field(key, path)?
                .filter(|name| valid_identifier(name))
                .ok_or(path)
        };
        let database = identifier("database", "/database")?;
        let target_schema = match object.get("target_schema") {
            None => "PUBLIC",
            Some(_) => identifier("target_schema", "/target_schema")?,
        };
        let secret = |key: &'static str, path: &'static str| {
            Ok::<_, &'static str>(match field(key, path)? {
                None => None,
                Some(reference)
                    if reference.len() <= 512
                        && runnel_core::secrets::reference_is_valid(reference) =>
                {
                    Some(reference.to_owned())
                }
                Some(_) => return Err(path),
            })
        };
        let oauth = secret("oauth_token_secret", "/oauth_token_secret")?;
        let private_key = secret("private_key_secret", "/private_key_secret")?;
        let user = field("user", "/user")?;
        let fingerprint = field("public_key_fingerprint", "/public_key_fingerprint")?;
        let credential = match (oauth, user, private_key, fingerprint) {
            (Some(secret), None, None, None) => Credential::OAuth { secret },
            (None, Some(user), Some(secret), Some(fingerprint)) => Credential::KeyPair {
                user: user.to_owned(),
                secret,
                fingerprint: fingerprint.to_owned(),
            },
            (None, _, _, None) => return Err("/public_key_fingerprint"),
            _ => return Err("/oauth_token_secret"),
        };
        Ok(Self {
            account: account.to_owned(),
            database: database.to_owned(),
            target_schema: target_schema.to_owned(),
            warehouse: field("warehouse", "/warehouse")?.map(str::to_owned),
            role: field("role", "/role")?.map(str::to_owned),
            credential,
        })
    }
}

/// Parsed Snowflake destination settings.
#[derive(Clone, Debug)]
pub(crate) struct Config {
    pub connection: Connection,
    /// Prefix of every stream table, or empty.
    pub prefix: String,
    /// `overwrite` replaces a stream table with the rows of the run; `append` adds to it.
    pub mode: CoreWriteMode,
    /// The record schema: its properties are the typed columns.
    pub schema: Value,
}

impl Config {
    pub(crate) fn parse(value: &Value) -> Result<Self, &'static str> {
        let object = value.as_object().ok_or("")?;
        if object.keys().any(|key| !FIELDS.contains(&key.as_str())) {
            return Err("");
        }
        let connection = Connection::parse(value)?;
        let prefix = match object.get("table_prefix") {
            None => "",
            Some(prefix) => prefix
                .as_str()
                .filter(|text| {
                    valid_identifier(text)
                        && !text
                            .to_ascii_lowercase()
                            .starts_with(runnel_core::mapping::RUNNEL_COLUMN_PREFIX)
                })
                .ok_or("/table_prefix")?,
        };
        let mode = match object.get("write_mode") {
            None => CoreWriteMode::Overwrite,
            Some(mode) => mode
                .as_str()
                .and_then(destinations::parse_write_mode)
                .filter(|mode| matches!(mode, CoreWriteMode::Overwrite | CoreWriteMode::Append))
                .ok_or("/write_mode")?,
        };
        let schema = object
            .get("schema")
            .filter(|schema| schema.get("type").and_then(Value::as_str) == Some("object"))
            .ok_or("/schema")?;
        crate::columns::columns(schema).map_err(|_| "/schema")?;
        Ok(Self {
            connection,
            prefix: prefix.to_owned(),
            mode,
            schema: schema.clone(),
        })
    }

    /// Whether a repair can write into this destination: it replaces or adds rows of a table that a
    /// live run only appends to, so the write mode must be `append`. The refusal is a registered
    /// code.
    pub(crate) fn repair_write_mode_supported(&self) -> Result<(), &'static str> {
        if self.mode == CoreWriteMode::Append {
            Ok(())
        } else {
            Err("RNL-REPAIR-WRITE-MODE-UNSUPPORTED")
        }
    }

    /// Whether the table's columns can carry a repair of `dedup`: `replace` replaces rows by the cursor
    /// column, which must be declared as a date or a timestamp, and the other modes compare the
    /// primary key, whose paths must each be a declared column that is not semi-structured. The
    /// refusal is a registered code.
    pub(crate) fn repair_columns_supported(
        &self,
        dedup: runnel_core::commit::RepairDedup,
        cursor_field: &str,
        primary_key: &[Vec<String>],
    ) -> Result<(), &'static str> {
        let columns = crate::columns::columns(&self.schema).map_err(|_| "destination_invalid")?;
        crate::repair::columns_supported(&columns, dedup, cursor_field, primary_key)
    }

    /// The cursor column as a repair's window bounds meet it, `None` when it is not a declared date
    /// or timestamp.
    pub(crate) fn repair_cursor_column(
        &self,
        cursor_field: &str,
    ) -> Option<runnel_core::destinations::RepairCursorColumn> {
        let columns = crate::columns::columns(&self.schema).ok()?;
        crate::repair::cursor_column(&columns, cursor_field)
    }

    pub(crate) fn from_loaded(loaded: &ValidatedConfiguration) -> Option<&Self> {
        loaded
            .external_destination
            .as_ref()?
            .as_any()
            .downcast_ref::<SnowflakeLoadedDestination>()
            .map(|loaded| &loaded.config)
    }

    /// The identity of what a stream table holds: the record schema, and a format that names this
    /// destination's column layout and the output contract version. An append onto a view written
    /// under another identity is refused before any statement changes the table.
    pub(crate) fn identity(&self) -> Result<OutputIdentity, CommitError> {
        Ok(OutputIdentity {
            schema: runnel_core::mapping::schema_document_identity(&self.schema)
                .ok_or(CommitError::InvalidPreparedOutput)?,
            format: runnel_core::digest::sha256_hex(format!(
                "snowflake-columns-v1:output-contract-v{}",
                runnel_core::output_contract::CONTRACT_VERSION
            )),
        })
    }
}

pub(crate) struct SnowflakeLoadedDestination {
    pub(crate) identity: OutputIdentity,
    pub(crate) config: Config,
}

fn mode_for(mode: CoreWriteMode, source: SourceSyncMode) -> Result<CoreWriteMode, Diagnostic> {
    if SNOWFLAKE_MODE_PAIRS
        .iter()
        .any(|pair| pair.source == source && pair.destination == mode)
    {
        Ok(mode)
    } else {
        Err(diagnostic(
            "RNL-SYNC-DESTINATION-INCOMPATIBLE",
            "destination",
            "/write_mode",
            "Snowflake supports full refresh with overwrite or append, and incremental with append.",
        ))
    }
}

impl LoadedDestination for SnowflakeLoadedDestination {
    fn output_identity(&self) -> OutputIdentity {
        self.identity.clone()
    }

    fn write_mode(&self, source_mode: SourceSyncMode) -> Result<CoreWriteMode, Diagnostic> {
        mode_for(self.config.mode, source_mode)
    }

    fn contract_mismatch(&self) -> Diagnostic {
        diagnostic(
            "RNL-SNOWFLAKE-DESTINATION-MISMATCH",
            "destination",
            "/schema",
            "Snowflake destination output identity does not match the selected connection.",
        )
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

const SNOWFLAKE_MODE_PAIRS: &[ModePair] = &[
    ModePair {
        source: SourceSyncMode::FullRefresh,
        destination: CoreWriteMode::Overwrite,
    },
    ModePair {
        source: SourceSyncMode::FullRefresh,
        destination: CoreWriteMode::Append,
    },
    ModePair {
        source: SourceSyncMode::Incremental,
        destination: CoreWriteMode::Append,
    },
];

fn invalid(path: &'static str) -> Diagnostic {
    diagnostic(
        "RNL-SNOWFLAKE-CONFIG",
        "destination",
        path,
        "The Snowflake destination document is invalid: the account must be an account identifier (not a URL), the database and target schema must be identifiers, exactly one of the key pair (user, private_key_secret, public_key_fingerprint) or oauth_token_secret must be set, and the output schema must be an object schema.",
    )
}

struct SnowflakeContract;

impl DestinationContract for SnowflakeContract {
    fn storage_requirements(&self) -> StorageRequirements {
        StorageRequirements {
            data: DataStorage::AdapterManaged,
            control: ControlStorage::AdapterManaged,
        }
    }

    fn capabilities(&self, _: DestinationOperation) -> Option<OperationCapabilities> {
        Some(OperationCapabilities {
            mode_pairs: SNOWFLAKE_MODE_PAIRS,
            default_write_mode: Some(CoreWriteMode::Overwrite),
            control_columns: true,
            // One commit unit: the run. Window checkpoints publish with the run, in its
            // transaction.
            checkpoint: CheckpointBehavior::WithRun,
            checkpoint_write_modes: &[CoreWriteMode::Append],
            unsupported_config_fields: &[],
        })
    }

    fn specification(&self) -> Option<Value> {
        Some(json!({
            "connection_specification": {
                "type": "object", "additionalProperties": false,
                "required": ["type", "account", "database", "schema"],
                "properties": {
                    "type": {"const": "snowflake"},
                    "account": {"type": "string"},
                    "database": {"type": "string"},
                    "target_schema": {"type": "string", "default": "PUBLIC"},
                    "warehouse": {"type": "string"},
                    "role": {"type": "string"},
                    "user": {"type": "string"},
                    "private_key_secret": {"type": "string", "secret": true, "maxLength": 512},
                    "public_key_fingerprint": {"type": "string"},
                    "oauth_token_secret": {"type": "string", "secret": true, "maxLength": 512},
                    "table_prefix": {"type": "string"},
                    "write_mode": {"type": "string"},
                    "schema": {"type": "object"}
                }
            }
        }))
    }

    fn supports_control_store(&self) -> bool {
        true
    }

    fn open_control(
        &self,
        request: ControlRequest<'_>,
    ) -> Result<Option<ControlHandle>, ControlOpenError> {
        crate::runtime::open_control(request)
    }

    fn allowed_fields(&self) -> &'static [&'static str] {
        FIELDS
    }

    fn validate(&self, destination: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic> {
        let config = match Config::parse(destination) {
            Ok(config) => config,
            Err(path) => return vec![invalid(path)],
        };
        streams
            .iter()
            .filter_map(|stream| match stream.sync_mode.as_deref() {
                Some("full_refresh") => Some(SourceSyncMode::FullRefresh),
                Some("incremental") => Some(SourceSyncMode::Incremental),
                _ => None,
            })
            .filter_map(|source| mode_for(config.mode, source).err())
            .collect()
    }

    fn load(&self, destination: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        let config = Config::parse(destination).map_err(invalid)?;
        let identity = config.identity().map_err(|_| invalid("/schema"))?;
        Ok(Arc::new(SnowflakeLoadedDestination { identity, config }))
    }
}

/// Register the `snowflake` destination type and runtime with `runnel-core`.
pub fn register() -> Result<(), String> {
    destinations::register(DestinationRegistration {
        destination_type: SNOWFLAKE_DESTINATION_TYPE,
        contract: Arc::new(SnowflakeContract),
        flags: DestinationFlags {
            skip_previous_object_reads: true,
            retries_expired_runs: true,
            accepts_files: false,
        },
        terminal_records: Some(Arc::new(crate::receipt::TerminalRecords)),
    })
    .map_err(|e| format!("failed to register snowflake destination: {e:?}"))?;
    destinations::register_runtime(
        SNOWFLAKE_DESTINATION_TYPE,
        Arc::new(crate::runtime::SnowflakeRuntime::default()),
    );
    Ok(())
}

/// Validate a Snowflake destination document.
pub fn check_destination_document(
    destination: &Value,
    _timeout: Duration,
) -> Result<(), &'static str> {
    Config::parse(destination).map(|_| ())
}

/// Outcome of inspecting the Snowflake control row after an unknown-outcome HTTP failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryDecision {
    /// The control row already holds this `run_key`: the prior transaction committed.
    AlreadyCommitted,
    /// The control row holds a different `run_key` or no row exists: safe to retry with the same `requestId`.
    SafeToRetry,
    /// Another writer committed a newer `run_key` after our lease expired.
    LostRace { observed_run_key: String },
}

/// Decide how to recover after an unknown-outcome failure by comparing the control row's
/// `run_key` against `expected_run_key` and `prior_committed_run_key`.
#[must_use]
pub fn decide_recovery(
    observed_run_key: Option<&str>,
    expected_run_key: &str,
    prior_committed_run_key: Option<&str>,
) -> RecoveryDecision {
    match observed_run_key {
        Some(obs) if obs == expected_run_key => RecoveryDecision::AlreadyCommitted,
        Some(obs) if prior_committed_run_key == Some(obs) => RecoveryDecision::SafeToRetry,
        None => RecoveryDecision::SafeToRetry,
        Some(obs) => RecoveryDecision::LostRace {
            observed_run_key: obs.to_owned(),
        },
    }
}
