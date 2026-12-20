//! Amazon Redshift destination registration, document validation, and unknown-outcome recovery.

use std::any::Any;
use std::sync::Arc;

use runnel_core::commit::{SourceSyncMode, WriteMode as CoreWriteMode};
use runnel_core::destinations::{
    self, CheckpointBehavior, ControlHandle, ControlOpenError, ControlRequest, ControlStorage,
    DataStorage, DestinationContract, DestinationFlags, DestinationOperation,
    DestinationRegistration, LoadedDestination, ModePair, OperationCapabilities,
    StorageRequirements, StreamSelection,
};
use runnel_core::mapping::OutputIdentity;
use runnel_core::{Diagnostic, ValidatedConfiguration, diagnostic};
use serde_json::Value;

use crate::data_api::{DataApiConfig, RedshiftTarget};

/// Destination `type` in a Runnel destination document.
pub const REDSHIFT_DESTINATION_TYPE: &str = "redshift";

/// Prefix for Redshift terminal commit records in the control store.
pub const REDSHIFT_COMMIT_PREFIX: &str = "redshift-commits";

/// Control table name of the Parquet `COPY` planner in [`crate::planner`], which no run uses. The
/// control table of a run is [`crate::CONTROL_OBJECTS_TABLE`].
pub const DEFAULT_CONTROL_TABLE: &str = "_runnel_commits";

/// The database schema of the stream tables when the document names none.
pub const DEFAULT_TARGET_SCHEMA: &str = "public";

/// What the format identity of a Redshift target names: the column layout this adapter writes
/// and the version of the output contract, as the SHA-256 digest of that text, which is the form
/// every identity of the commit protocol takes. A table written under another layout or contract
/// version has another identity.
#[must_use]
pub fn format_identity() -> String {
    runnel_core::digest::sha256_hex(format!(
        "redshift-columns-v1:output-contract-v{}",
        runnel_core::output_contract::CONTRACT_VERSION
    ))
}

/// Parsed Amazon Redshift destination settings.
#[derive(Clone, Debug)]
pub struct RedshiftDestinationConfig {
    pub region: String,
    pub database: String,
    /// The database schema of the stream tables (`target_schema`).
    pub target_schema: String,
    /// `overwrite` replaces a stream table with the rows of the run; `append` adds to it.
    pub mode: CoreWriteMode,
    /// The record schema the pipeline declares (`schema`), projected to the typed columns.
    pub record_schema: Value,
    pub cluster_identifier: Option<String>,
    pub workgroup_name: Option<String>,
    pub db_user: Option<String>,
    pub secret_arn: Option<String>,
    pub s3_bucket: String,
    pub s3_prefix: Option<String>,
    pub iam_role_arn: String,
}

impl RedshiftDestinationConfig {
    /// Read a destination document. The error is the JSON pointer of the first value that is
    /// missing or invalid.
    pub(crate) fn parse(destination: &Value) -> Result<Self, String> {
        check_destination_document(destination)?;
        let obj = destination.as_object().ok_or_else(String::new)?;
        let str_field = |k: &str| {
            obj.get(k)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        };
        let mode = match obj.get("write_mode") {
            None => CoreWriteMode::Overwrite,
            Some(_) => write_mode_of(destination).ok_or("/write_mode")?,
        };
        Ok(Self {
            mode,
            region: str_field("region").unwrap_or_default(),
            database: str_field("database").unwrap_or_default(),
            target_schema: str_field("target_schema")
                .unwrap_or_else(|| DEFAULT_TARGET_SCHEMA.to_owned()),
            record_schema: record_schema(destination),
            cluster_identifier: str_field("cluster_identifier"),
            workgroup_name: str_field("workgroup_name"),
            db_user: str_field("db_user"),
            secret_arn: str_field("secret_arn"),
            s3_bucket: str_field("s3_bucket").unwrap_or_default(),
            s3_prefix: str_field("s3_prefix"),
            iam_role_arn: str_field("iam_role_arn").unwrap_or_default(),
        })
    }

    pub(crate) fn from_loaded(loaded: &ValidatedConfiguration) -> Option<&Self> {
        loaded
            .external_destination
            .as_ref()?
            .as_any()
            .downcast_ref::<RedshiftLoadedDestination>()
            .map(|loaded| &loaded.config)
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
    /// primary key, whose paths must each be a declared column that holds no JSON text. The
    /// refusal is a registered code.
    pub(crate) fn repair_columns_supported(
        &self,
        dedup: runnel_core::commit::RepairDedup,
        cursor_field: &str,
        primary_key: &[Vec<String>],
    ) -> Result<(), &'static str> {
        let columns = crate::columns::project_columns(&self.record_schema)
            .map_err(|_| "destination_invalid")?;
        crate::repair::columns_supported(&columns, dedup, cursor_field, primary_key)
    }

    /// The cursor column as a repair's window bounds meet it, `None` when it is not a declared date
    /// or timestamp.
    pub(crate) fn repair_cursor_column(
        &self,
        cursor_field: &str,
    ) -> Option<runnel_core::destinations::RepairCursorColumn> {
        let columns = crate::columns::project_columns(&self.record_schema).ok()?;
        crate::repair::cursor_column(&columns, cursor_field)
    }

    /// Where the Data API statements go: the cluster or the workgroup.
    pub(crate) fn api_config(&self) -> Option<DataApiConfig> {
        let target = if let Some(cluster) = &self.cluster_identifier {
            RedshiftTarget::Provisioned {
                cluster_identifier: cluster.clone(),
                database: self.database.clone(),
                db_user: self.db_user.clone(),
                secret_arn: self.secret_arn.clone(),
            }
        } else if let Some(workgroup) = &self.workgroup_name {
            RedshiftTarget::Serverless {
                workgroup_name: workgroup.clone(),
                database: self.database.clone(),
                secret_arn: self.secret_arn.clone(),
            }
        } else {
            return None;
        };
        Some(DataApiConfig {
            region: self.region.clone(),
            target,
            endpoint_override: None,
            poll_interval: std::time::Duration::from_millis(250),
            poll_timeout: crate::store::IO,
        })
    }
}

pub(crate) struct RedshiftLoadedDestination {
    pub(crate) identity: OutputIdentity,
    pub(crate) config: RedshiftDestinationConfig,
}

impl LoadedDestination for RedshiftLoadedDestination {
    fn output_identity(&self) -> OutputIdentity {
        self.identity.clone()
    }

    fn write_mode(&self, source_mode: SourceSyncMode) -> Result<CoreWriteMode, Diagnostic> {
        mode_for(self.config.mode, source_mode)
    }

    fn contract_mismatch(&self) -> Diagnostic {
        diagnostic(
            "RNL-REDSHIFT-DESTINATION-MISMATCH",
            "destination",
            "/schema",
            "Redshift destination output identity does not match the selected pipeline.",
        )
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// A full refresh replaces the table or adds to it; an incremental stream appends to it. The
/// cursor an incremental stream proposes is stored by the publication batch, so it advances
/// exactly when the rows it covers were published.
const REDSHIFT_MODE_PAIRS: &[ModePair] = &[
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

/// The write mode a document names, when it is one this destination has.
fn write_mode_of(destination: &Value) -> Option<CoreWriteMode> {
    destination
        .get("write_mode")
        .and_then(Value::as_str)
        .and_then(destinations::parse_write_mode)
        .filter(|mode| matches!(mode, CoreWriteMode::Overwrite | CoreWriteMode::Append))
}

fn mode_for(mode: CoreWriteMode, source: SourceSyncMode) -> Result<CoreWriteMode, Diagnostic> {
    if REDSHIFT_MODE_PAIRS
        .iter()
        .any(|pair| pair.source == source && pair.destination == mode)
    {
        Ok(mode)
    } else {
        Err(diagnostic(
            "RNL-SYNC-DESTINATION-INCOMPATIBLE",
            "destination",
            "/write_mode",
            "Redshift supports full refresh with overwrite or append, and incremental with append.",
        ))
    }
}

fn invalid_config(path: impl Into<String>) -> Diagnostic {
    diagnostic(
        "RNL-REDSHIFT-CONFIG",
        "destination",
        path,
        "Invalid Redshift destination configuration.",
    )
}

struct RedshiftContract;

impl DestinationContract for RedshiftContract {
    fn storage_requirements(&self) -> StorageRequirements {
        StorageRequirements {
            data: DataStorage::AdapterManaged,
            control: ControlStorage::AdapterManaged,
        }
    }

    fn capabilities(&self, _: DestinationOperation) -> Option<OperationCapabilities> {
        Some(OperationCapabilities {
            mode_pairs: REDSHIFT_MODE_PAIRS,
            default_write_mode: Some(CoreWriteMode::Overwrite),
            control_columns: true,
            // One commit unit: the run. Window checkpoints publish with the run, in its batch.
            checkpoint: CheckpointBehavior::WithRun,
            checkpoint_write_modes: &[CoreWriteMode::Append],
            unsupported_config_fields: &[],
        })
    }

    fn allowed_fields(&self) -> &'static [&'static str] {
        &[
            "type",
            "region",
            "database",
            "schema",
            "target_schema",
            "write_mode",
            "cluster_identifier",
            "workgroup_name",
            "db_user",
            "secret_arn",
            "s3_bucket",
            "s3_prefix",
            "iam_role_arn",
        ]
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

    fn validate(&self, destination: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic> {
        let config = match RedshiftDestinationConfig::parse(destination) {
            Ok(config) => config,
            Err(path) => return vec![invalid_config(path)],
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
        let config = RedshiftDestinationConfig::parse(destination).map_err(invalid_config)?;
        let identity = OutputIdentity {
            schema: runnel_core::mapping::schema_document_identity(&config.record_schema)
                .ok_or_else(|| invalid_config("/schema"))?,
            format: format_identity(),
        };
        Ok(Arc::new(RedshiftLoadedDestination { identity, config }))
    }
}

/// The record schema of the document: `schema`, or an open object when the pipeline declares
/// none, in which case a table holds the payload and the control columns only.
fn record_schema(destination: &Value) -> Value {
    destination
        .get("schema")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({"type": "object"}))
}

fn valid_target_schema(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        && name.len() <= crate::columns::MAX_IDENTIFIER_BYTES
}

/// Validate a Redshift destination document. `schema` is the record schema the pipeline
/// declares, as for every table destination; the database schema is `target_schema`.
///
/// # Errors
/// Returns the JSON pointer of the first value that is missing or invalid.
pub fn check_destination_document(destination: &Value) -> Result<(), String> {
    let obj = destination.as_object().ok_or_else(String::new)?;

    for required in ["region", "database", "s3_bucket", "iam_role_arn"] {
        let val = obj
            .get(required)
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        if val.is_empty() {
            return Err(format!("/{required}"));
        }
    }
    if obj.contains_key("write_mode") && write_mode_of(destination).is_none() {
        return Err("/write_mode".to_owned());
    }
    if let Some(target_schema) = obj.get("target_schema")
        && !target_schema.as_str().is_some_and(valid_target_schema)
    {
        return Err("/target_schema".to_owned());
    }
    crate::columns::project_columns(&record_schema(destination))?;

    let has_cluster = obj
        .get("cluster_identifier")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty());
    let has_workgroup = obj
        .get("workgroup_name")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty());

    match (has_cluster, has_workgroup) {
        (false, false) | (true, true) => return Err("/workgroup_name".to_owned()),
        _ => {}
    }

    Ok(())
}

/// Register the `redshift` destination contract and runtime in `runnel_core`.
pub fn register() -> Result<(), String> {
    destinations::register(DestinationRegistration {
        destination_type: REDSHIFT_DESTINATION_TYPE,
        flags: DestinationFlags {
            skip_previous_object_reads: true,
            retries_expired_runs: true,
            accepts_files: false,
        },
        contract: Arc::new(RedshiftContract),
        terminal_records: Some(Arc::new(crate::receipt::TerminalRecords)),
    })
    .map_err(|e| format!("{e:?}"))?;
    destinations::register_runtime(
        REDSHIFT_DESTINATION_TYPE,
        Arc::new(crate::runtime::RedshiftRuntime::default()),
    );
    Ok(())
}

/// Decision after an unknown-outcome failure when inspecting `_runnel_commits`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryDecision {
    AlreadyCommitted,
    SafeToRetry,
    LostRace { observed_run_key: String },
}

/// Decide how to recover from an unknown-outcome error given the observed control row `run_key`.
pub fn decide_recovery(
    observed_run_key: Option<&str>,
    expected_run_key: &str,
    prior_committed_run_key: Option<&str>,
) -> RecoveryDecision {
    match observed_run_key {
        Some(obs) if obs == expected_run_key => RecoveryDecision::AlreadyCommitted,
        None if prior_committed_run_key.is_none() => RecoveryDecision::SafeToRetry,
        Some(obs) if prior_committed_run_key == Some(obs) => RecoveryDecision::SafeToRetry,
        Some(obs) => RecoveryDecision::LostRace {
            observed_run_key: obs.to_owned(),
        },
        None => RecoveryDecision::LostRace {
            observed_run_key: String::new(),
        },
    }
}
