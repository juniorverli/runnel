//! The destination contract: the connection document, its fields, and the loaded configuration
//! the run reads.

use std::{any::Any, sync::Arc};

use runnel_core::commit::{SourceSyncMode, WriteMode};
use runnel_core::destinations::{
    self, CheckpointBehavior, DestinationContract, DestinationFlags, DestinationOperation,
    DestinationRegistration, LoadedDestination, OperationCapabilities, StreamSelection,
};
use runnel_core::mapping::OutputIdentity;
use runnel_core::{Diagnostic, diagnostic};
use serde_json::{Value, json};

use crate::planner::{self, Column};

pub const DESTINATION_TYPE: &str = "databricks";
/// The control prefix of this destination's terminal records in the control bucket.
pub const COMMIT_PREFIX: &str = "databricks-commits";

const FIELDS: &[&str] = &[
    "type",
    "host",
    "warehouse_id",
    "catalog",
    "target_schema",
    "staging_bucket",
    "staging_prefix",
    "staging_volume",
    "pat_secret",
    "client_id_secret",
    "client_secret",
    "publication",
    "nested_type",
    "schema",
    "write_mode",
    "table_prefix",
    "reject_empty_overwrite",
];

/// How a run's writes become visible: one atomic transaction, or one statement at a time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Publication {
    Atomic,
    Separate,
}

/// The credentials, as names of secrets in the secret backend (never their values).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Credentials {
    Pat(String),
    OAuth { id: String, secret: String },
}

/// The validated destination configuration.
pub struct Config {
    pub host: url::Url,
    pub warehouse: String,
    pub catalog: String,
    pub schema: String,
    /// The GCS bucket that holds staged Parquet files.
    pub bucket: String,
    pub prefix: String,
    /// The Unity Catalog volume path that maps onto `bucket` and `prefix`, when set.
    pub volume: Option<String>,
    pub(crate) credentials: Credentials,
    pub(crate) publication: Publication,
    pub(crate) variant: bool,
    pub(crate) columns: Vec<Column>,
    pub(crate) table_prefix: String,
    pub(crate) reject_empty_overwrite: bool,
    record_schema: Value,
    mode: Option<WriteMode>,
}

fn text<'a>(doc: &'a Value, key: &str) -> Option<&'a str> {
    doc.get(key)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
}

fn required<'a>(doc: &'a Value, key: &str) -> Result<&'a str, &'static str> {
    text(doc, key).ok_or("RNL-DATABRICKS-CONFIG")
}

fn optional<'a>(doc: &'a Value, key: &str) -> Result<Option<&'a str>, &'static str> {
    match doc.get(key) {
        None => Ok(None),
        Some(value) => value
            .as_str()
            .filter(|text| !text.is_empty())
            .map(Some)
            .ok_or("RNL-DATABRICKS-CONFIG"),
    }
}

impl Config {
    /// Parse and check the destination document. The error is a stable code.
    pub fn parse(doc: &Value) -> Result<Self, &'static str> {
        let host = url::Url::parse(required(doc, "host")?).map_err(|_| "RNL-DATABRICKS-HOST")?;
        if host.scheme() != "https"
            || host.host_str().is_none()
            || !host.username().is_empty()
            || host.password().is_some()
            || host.path() != "/"
            || host.query().is_some()
            || host.fragment().is_some()
        {
            return Err("RNL-DATABRICKS-HOST");
        }
        let credentials = match (
            optional(doc, "pat_secret")?,
            optional(doc, "client_id_secret")?,
            optional(doc, "client_secret")?,
        ) {
            (Some(pat), None, None) => Credentials::Pat(pat.into()),
            (None, Some(id), Some(secret)) => Credentials::OAuth {
                id: id.into(),
                secret: secret.into(),
            },
            _ => return Err("RNL-DATABRICKS-AUTH-CONFIG"),
        };
        let bucket = required(doc, "staging_bucket")?;
        let prefix = required(doc, "staging_prefix")?;
        if !(3..=63).contains(&bucket.len())
            || !bucket.bytes().all(|b| {
                b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'.' | b'_')
            })
            || !prefix.split('/').all(runnel_core::commit::valid_segment)
            || prefix.len() > 200
        {
            return Err("RNL-DATABRICKS-STAGING");
        }
        let volume = optional(doc, "staging_volume")?;
        if let Some(volume) = volume {
            let path = volume
                .strip_prefix("/Volumes/")
                .ok_or("RNL-DATABRICKS-STAGING")?;
            if path.split('/').count() < 3
                || !path.split('/').all(runnel_core::commit::valid_segment)
            {
                return Err("RNL-DATABRICKS-STAGING");
            }
        }
        let publication = match optional(doc, "publication")? {
            None | Some("atomic") => Publication::Atomic,
            Some("separate") => Publication::Separate,
            Some(_) => return Err("RNL-DATABRICKS-PUBLICATION"),
        };
        let variant = match optional(doc, "nested_type")? {
            None | Some("string") => false,
            Some("variant") => true,
            Some(_) => return Err("RNL-DATABRICKS-NESTED-TYPE"),
        };
        let record_schema = doc.get("schema").cloned().unwrap_or(Value::Null);
        let columns = if record_schema.is_null() {
            Vec::new()
        } else {
            planner::columns(&record_schema, variant)?
        };
        let mode = optional(doc, "write_mode")?
            .map(|mode| WriteMode::parse(mode).ok_or("RNL-DATABRICKS-WRITE-MODE"))
            .transpose()?;
        let catalog = required(doc, "catalog")?;
        let schema = required(doc, "target_schema")?;
        let table_prefix = optional(doc, "table_prefix")?.unwrap_or("runnel");
        for name in [catalog, schema, table_prefix] {
            planner::quote_ident(name)?;
        }
        let reject_empty_overwrite = match doc.get("reject_empty_overwrite") {
            None => true,
            Some(value) => value.as_bool().ok_or("RNL-DATABRICKS-CONFIG")?,
        };
        Ok(Self {
            host,
            warehouse: required(doc, "warehouse_id")?.into(),
            catalog: catalog.into(),
            schema: schema.into(),
            bucket: bucket.into(),
            prefix: prefix.into(),
            volume: volume.map(str::to_owned),
            credentials,
            publication,
            variant,
            columns,
            table_prefix: table_prefix.into(),
            reject_empty_overwrite,
            record_schema,
            mode,
        })
    }

    /// The three-part name of a table in the configured catalog and schema.
    pub(crate) fn table(&self, name: &str) -> Result<String, &'static str> {
        planner::qualified(&[self.catalog.as_str(), self.schema.as_str(), name])
    }

    /// The target table of one stream. The name is the stream's name, cut to 50 safe characters,
    /// and a digest of the connection and stream, so two streams never share a table.
    pub(crate) fn target(&self, connection: &str, stream_key: &str) -> String {
        let stem = match serde_json::from_str::<(Option<String>, String)>(stream_key) {
            Ok((Some(namespace), name)) => format!("{namespace}_{name}"),
            Ok((None, name)) => name,
            Err(_) => stream_key.to_owned(),
        };
        let stem: String = stem
            .chars()
            .take(50)
            .map(|c| {
                if c.is_ascii_alphanumeric() {
                    c.to_ascii_lowercase()
                } else {
                    '_'
                }
            })
            .collect();
        let suffix = digest(&format!("{connection}\0{stream_key}"));
        format!("{}_{}_{}", self.table_prefix, stem, &suffix[..24])
    }

    pub(crate) fn record_schema(&self) -> &Value {
        &self.record_schema
    }
}

/// SHA-256 of `text`, as lowercase hex.
pub(crate) fn digest(text: &str) -> String {
    runnel_core::digest::sha256_hex(text)
}

impl LoadedDestination for Config {
    fn output_identity(&self) -> OutputIdentity {
        OutputIdentity {
            schema: runnel_core::mapping::schema_document_identity(&self.record_schema)
                .unwrap_or_else(|| digest(&self.record_schema.to_string())),
            format: digest(&format!(
                "databricks-{}:output-contract-v{}",
                if self.variant { "variant" } else { "string" },
                runnel_core::output_contract::CONTRACT_VERSION
            )),
        }
    }

    fn write_mode(&self, source: SourceSyncMode) -> Result<WriteMode, Diagnostic> {
        let mode = self.mode.unwrap_or(match source {
            SourceSyncMode::FullRefresh => WriteMode::Overwrite,
            SourceSyncMode::Incremental => WriteMode::Append,
        });
        if destinations::STANDARD_MODE_PAIRS
            .iter()
            .any(|pair| pair.source == source && pair.destination == mode)
        {
            Ok(mode)
        } else {
            Err(diagnostic(
                "RNL-SYNC-DESTINATION-INCOMPATIBLE",
                "destination",
                "/write_mode",
                "The Databricks write mode is incompatible with the selected source sync mode.",
            ))
        }
    }

    fn contract_mismatch(&self) -> Diagnostic {
        config_error("RNL-DATABRICKS-CONFIG")
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct Contract;

impl DestinationContract for Contract {
    fn supports_control_store(&self) -> bool {
        true
    }

    /// The control records lie at the root of the control bucket `RUNNEL_CONTROL_BUCKET` names, as
    /// a Databricks run writes them. The bucket is required, as it is for a run.
    fn open_control(
        &self,
        request: destinations::ControlRequest<'_>,
    ) -> Result<Option<destinations::ControlHandle>, destinations::ControlOpenError> {
        use destinations::ControlOpenError;
        let bucket = match request.configured_bucket {
            Some(bucket) if runnel_gcs::valid_gcs_bucket_name(&bucket) => bucket,
            Some(_) => return Err(ControlOpenError::Invalid("control_bucket_invalid")),
            None => return Err(ControlOpenError::Invalid("control_bucket_required")),
        };
        let client = runnel_gcs_client::GoogleStorageClient::from_environment()
            .map_err(|_| ControlOpenError::Unavailable)?;
        runnel_gcs::remember_destination_prefix(&request.loaded.connection_id, "");
        let store = runnel_gcs::GcsObjectStore::new(bucket, client);
        let location = store.control_location();
        Ok(Some(destinations::ControlHandle::new(store, location)))
    }
    fn allowed_fields(&self) -> &'static [&'static str] {
        FIELDS
    }

    fn capabilities(&self, _: DestinationOperation) -> Option<OperationCapabilities> {
        Some(OperationCapabilities {
            mode_pairs: destinations::STANDARD_MODE_PAIRS,
            default_write_mode: None,
            control_columns: true,
            checkpoint: CheckpointBehavior::Unsupported,
            checkpoint_write_modes: &[],
            unsupported_config_fields: &["stream_schemas", "stream_overrides", "date_partitioning"],
        })
    }

    fn specification(&self) -> Option<Value> {
        Some(json!({"connection_specification": {
            "type": "object",
            "required": ["type", "host", "warehouse_id", "catalog", "target_schema", "staging_bucket", "staging_prefix"],
            "properties": {
                "type": {"const": DESTINATION_TYPE},
                "host": {"type": "string", "pattern": "^https://[^/?#@]+/?$", "description": "The workspace origin, such as https://adb-1234567890123456.7.azuredatabricks.net: https, with no user, path, query or fragment."},
                "warehouse_id": {"type": "string"},
                "catalog": {"type": "string"},
                "target_schema": {"type": "string"},
                "staging_bucket": {"type": "string"},
                "staging_prefix": {"type": "string"},
                "staging_volume": {"type": "string"},
                "pat_secret": {"type": "string", "secret": true},
                "client_id_secret": {"type": "string", "secret": true},
                "client_secret": {"type": "string", "secret": true},
                "schema": {"type": "object"},
                "write_mode": {"type": "string"},
                "table_prefix": {"type": "string"},
                "reject_empty_overwrite": {"type": "boolean", "default": true},
                "publication": {"enum": ["atomic", "separate"], "default": "atomic"},
                "nested_type": {"enum": ["string", "variant"], "default": "string"}
            },
            "oneOf": [
                {"required": ["pat_secret"], "not": {"anyOf": [{"required": ["client_id_secret"]}, {"required": ["client_secret"]}]}},
                {"required": ["client_id_secret", "client_secret"], "not": {"required": ["pat_secret"]}}
            ]
        }}))
    }

    fn validate(&self, doc: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic> {
        let config = match Config::parse(doc) {
            Ok(config) => config,
            Err(code) => return vec![config_error(code)],
        };
        if !streams.is_empty() && config.columns.is_empty() {
            return vec![config_error("RNL-DATABRICKS-RECORD-SCHEMA")];
        }
        streams
            .iter()
            .filter_map(|stream| {
                let source =
                    SourceSyncMode::parse(stream.sync_mode.as_deref().unwrap_or("full_refresh"))?;
                let mode = config.write_mode(source).ok()?;
                if !mode.is_deduplicated() {
                    return None;
                }
                let valid = stream
                    .primary_key
                    .as_ref()
                    .ok()
                    .and_then(Option::as_ref)
                    .is_some_and(|paths| {
                        !paths.is_empty()
                            && paths.iter().all(|path| {
                                path.len() == 1
                                    && config.columns.iter().any(|column| {
                                        column.name == path[0] && column.key_compatible()
                                    })
                            })
                    });
                (!valid).then(|| config_error("RNL-DATABRICKS-PRIMARY-KEY"))
            })
            .collect()
    }

    fn load(&self, doc: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        Ok(Arc::new(Config::parse(doc).map_err(config_error)?))
    }
}

fn config_error(code: &'static str) -> Diagnostic {
    diagnostic(
        code,
        "destination",
        "",
        "Check the Databricks destination settings, connection record schema, and selected primary keys.",
    )
}

/// Register the Databricks contract. Runtime and dispatch are registered by the CLI.
pub fn register() -> Result<(), destinations::RegistrationError> {
    destinations::register(DestinationRegistration {
        destination_type: DESTINATION_TYPE,
        contract: Arc::new(Contract),
        flags: DestinationFlags {
            skip_previous_object_reads: true,
            retries_expired_runs: true,
            accepts_files: false,
        },
        terminal_records: Some(Arc::new(crate::receipt::TerminalReader)),
    })
    .map(|_| {
        destinations::register_runtime(
            DESTINATION_TYPE,
            Arc::new(crate::runtime::DatabricksRuntime),
        );
    })
}
