//! The BigQuery destination contract the composition root registers with the core.
use super::{BIGQUERY_DESTINATION_TYPE, BigQueryTerminalRecords};
use crate::bigquery_planner::DestinationConfig;
use runnel_core::Diagnostic;
use runnel_core::commit::{SourceSyncMode, WriteMode};
use runnel_core::dedup::CursorType;
use runnel_core::destinations::{
    DestinationContract, DestinationFlags, DestinationRegistration, LoadedDestination,
    RegistrationError, StreamSelection,
};
use runnel_core::mapping::OutputIdentity;
use serde_json::Value;
use std::any::Any;
use std::sync::Arc;

const DESTINATION_FIELDS: &[&str] = &[
    "type",
    "project_id",
    "dataset_id",
    "location",
    "table_prefix",
    "schema",
    "write_mode",
    "staging_method",
    "reject_empty_overwrite",
];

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

/// Register the BigQuery destination with the core. Idempotent.
///
/// # Errors
/// Returns the core's rejection, for example when another destination already
/// owns the `bigquery-commits` terminal-record prefix.
pub fn register() -> Result<(), RegistrationError> {
    runnel_core::destinations::register(DestinationRegistration {
        destination_type: BIGQUERY_DESTINATION_TYPE,
        contract: Arc::new(BigQueryDestinationContract),
        flags: DestinationFlags {
            skip_previous_object_reads: true,
            retries_expired_runs: false,
            accepts_files: false,
        },
        terminal_records: Some(Arc::new(BigQueryTerminalRecords)),
    })
    .map(|_| {
        runnel_core::destinations::register_runtime(
            BIGQUERY_DESTINATION_TYPE,
            Arc::new(crate::runtime::BigQueryRuntime),
        );
    })
}

/// The validated BigQuery configuration of a loaded connection, when its
/// destination is BigQuery.
pub fn destination_config(
    loaded: &runnel_core::ValidatedConfiguration,
) -> Option<&DestinationConfig> {
    loaded
        .external_destination
        .as_ref()?
        .as_any()
        .downcast_ref::<LoadedBigQuery>()
        .map(|loaded| &loaded.config)
}

/// Verify BigQuery query-job creation and table metadata access without
/// executing the query. This opt-in destination preflight is separate from
/// source-only `check` and `dry-run` operations.
pub fn preflight_destination_permissions(
    loaded: &runnel_core::ValidatedConfiguration,
    timeout: std::time::Duration,
) -> Result<(), crate::BigQueryApiError> {
    let config = destination_config(loaded).ok_or(crate::BigQueryApiError::InvalidRequest)?;
    preflight_bigquery_destination(config, timeout, &mut crate::BigQueryRestClient::default())
}

/// Run the no-publication metadata preflight through an injected BigQuery
/// client. The same helper is used by production CHECK and local fake-port
/// tests, so checking a destination never needs a cloud test project.
pub fn preflight_bigquery_destination<H, A>(
    config: &DestinationConfig,
    timeout: std::time::Duration,
    client: &mut crate::BigQueryRestClient<H, A>,
) -> Result<(), crate::BigQueryApiError>
where
    H: crate::BigQueryHttpPort,
    A: runnel_gcp_auth::GoogleTokenPort,
{
    let query = format!(
        "SELECT table_name FROM `{}`.`{}`.INFORMATION_SCHEMA.TABLE_OPTIONS WHERE option_name = 'labels' LIMIT 1",
        config.project_id, config.dataset_id
    );
    client.dry_run_query(&config.project_id, &config.location, &query, timeout)
}

/// Validate and preflight a standalone destination document, as used by the
/// destination-role CHECK operation which does not require a source manifest.
pub fn check_destination_document(
    destination: &Value,
    timeout: std::time::Duration,
) -> Result<(), crate::BigQueryApiError> {
    let config = DestinationConfig::parse(destination)
        .map_err(|_| crate::BigQueryApiError::InvalidRequest)?;
    preflight_bigquery_destination(&config, timeout, &mut crate::BigQueryRestClient::default())
}

/// Offline validation and loading of `type: bigquery` destination documents.
pub struct BigQueryDestinationContract;

impl DestinationContract for BigQueryDestinationContract {
    fn supports_control_store(&self) -> bool {
        true
    }

    /// The control records lie at the root of the control bucket `RUNNEL_CONTROL_BUCKET` names, as
    /// a BigQuery run writes them: the destination itself has nowhere to keep them.
    fn open_control(
        &self,
        request: runnel_core::destinations::ControlRequest<'_>,
    ) -> Result<
        Option<runnel_core::destinations::ControlHandle>,
        runnel_core::destinations::ControlOpenError,
    > {
        use runnel_core::destinations::{ControlHandle, ControlOpenError};
        let bucket = crate::bigquery_control_bucket(
            super::BIGQUERY_DESTINATION_TYPE,
            request.configured_bucket,
        )
        .map_err(|_| ControlOpenError::Invalid("control_bucket_invalid"))?
        .ok_or(ControlOpenError::Invalid("control_bucket_invalid"))?;
        let client = runnel_gcs_client::GoogleStorageClient::from_environment()
            .map_err(|_| ControlOpenError::Unavailable)?;
        runnel_gcs::remember_destination_prefix(&request.loaded.connection_id, "");
        let store = runnel_gcs::GcsObjectStore::new(bucket, client);
        let location = store.control_location();
        Ok(Some(ControlHandle::new(store, location)))
    }
    fn capabilities(
        &self,
        operation: runnel_core::destinations::DestinationOperation,
    ) -> Option<runnel_core::destinations::OperationCapabilities> {
        Some(DestinationConfig::operation_capabilities(operation))
    }

    fn specification(&self) -> Option<Value> {
        let specification = serde_json::json!({
            "connection_specification": {
                "type": "object",
                "additionalProperties": false,
                "required": ["type", "project_id", "dataset_id", "location", "write_mode", "schema"],
                "properties": {
                    "type": {"type":"string", "const":"bigquery"},
                    "project_id": {"type":"string", "pattern":"^[a-z][a-z0-9-]{4,28}[a-z0-9]$", "minLength":6, "maxLength":30},
                    "dataset_id": {"type":"string", "pattern":"^[A-Za-z_][A-Za-z0-9_]*$", "minLength":1, "maxLength":1024},
                    "location": {"type":"string", "minLength":1, "maxLength":128},
                    "table_prefix": {"type":"string", "pattern":"^[A-Za-z0-9_-]{1,991}$", "minLength":1, "maxLength":991, "default":"runnel", "description":"Prefix of the table names; each name ends in a digest of the connection and the stream."},
                    "write_mode": {"type":"string"},
                    "staging_method": {"type":"string", "enum":["insert_all", "load_job"], "default":"insert_all", "description":"load_job stages each stream with one BigQuery load job from an NDJSON object in the run's control bucket."},
                    "reject_empty_overwrite": {"type":"boolean", "default":true, "description":"Refuse overwrite or overwrite_deduped when any selected stream has zero output records; append modes are unchanged."},
                    "schema": {"type":"object"}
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
        DESTINATION_FIELDS
    }

    fn validate(&self, destination: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic> {
        let mut errors = Vec::new();
        let config = match DestinationConfig::parse(destination) {
            Ok(config) => config,
            Err(error) => {
                errors.push(diagnostic(
                    "RNL-BIGQUERY-DESTINATION-INVALID",
                    "destination",
                    error.path,
                    "BigQuery destination configuration or schema is invalid or unsupported.",
                ));
                return errors;
            }
        };
        // As in the core rule, a key that does not parse only matters to the
        // deduplicated modes; otherwise the stream compiles with no key.
        let dedup = destination
            .get("write_mode")
            .and_then(Value::as_str)
            .is_some_and(|mode| matches!(mode, "append_deduped" | "overwrite_deduped"));
        for stream in streams {
            let index = stream.index;
            if let Some(sync_mode) = stream.sync_mode.as_deref()
                && config.mode_for_source(sync_mode).is_err()
            {
                errors.push(diagnostic(
                    "RNL-SYNC-DESTINATION-INCOMPATIBLE",
                    "destination",
                    format!("/write_mode (connection /streams/{index})"),
                    "Supported BigQuery pairs are full_refresh with append, overwrite, or overwrite_deduped, and incremental with append or append_deduped.",
                ));
            }
            // The shared winner rule ranks by the cursor first, so a dedup
            // stream's cursor must be typed by the same projected column the
            // planner ranks by.
            if dedup && let Some(cursor) = &stream.cursor {
                let kind = config
                    .cursor_column_type(&cursor.field)
                    .ok()
                    .map(|kind| match kind {
                        "INT64" => CursorType::Integer,
                        "DATE" => CursorType::Date,
                        _ => CursorType::DateTime,
                    });
                errors.extend(cursor.typing_diagnostic(kind));
            }
            let no_key = Ok(None);
            let primary_key = match &stream.primary_key {
                Err(_) if !dedup => &no_key,
                parsed => parsed,
            };
            match primary_key {
                Err(error) => errors.push(diagnostic(
                    error.code(),
                    "source",
                    format!("/streams/{index}/primary_key"),
                    error.message(),
                )),
                Ok(Some(paths)) if paths.iter().any(|path| path.len() != 1) => {
                    errors.push(diagnostic(
                        "RNL-BIGQUERY-PRIMARY-KEY-UNSUPPORTED",
                        "source",
                        format!("/streams/{index}/primary_key"),
                        "BigQuery primary keys must name top-level output columns.",
                    ));
                }
                Ok(paths) => {
                    let names = paths
                        .iter()
                        .flatten()
                        .filter_map(|path| path.first().cloned())
                        .collect::<Vec<_>>();
                    if config.table_definition(&names).is_err() {
                        errors.push(diagnostic(
                            "RNL-BIGQUERY-PRIMARY-KEY-INVALID",
                            "destination",
                            format!("/schema (connection /streams/{index}/primary_key)"),
                            "BigQuery table schema must contain the selected primary-key columns as non-JSON fields.",
                        ));
                    }
                }
            }
        }
        errors
    }

    fn load(&self, destination: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        let config = DestinationConfig::parse(destination).map_err(|error| {
            diagnostic(
                "RNL-BIGQUERY-DESTINATION-INVALID",
                "destination",
                error.path,
                "BigQuery destination configuration or schema is invalid or unsupported.",
            )
        })?;
        let (schema, format) = config.output_identity().map_err(|error| {
            diagnostic(
                "RNL-BIGQUERY-DESTINATION-INVALID",
                "destination",
                error.path,
                "BigQuery output schema cannot be represented canonically.",
            )
        })?;
        Ok(Arc::new(LoadedBigQuery {
            config,
            identity: OutputIdentity { schema, format },
        }))
    }
}

struct LoadedBigQuery {
    config: DestinationConfig,
    identity: OutputIdentity,
}

impl LoadedDestination for LoadedBigQuery {
    fn output_identity(&self) -> OutputIdentity {
        self.identity.clone()
    }

    fn write_mode(&self, source_mode: SourceSyncMode) -> Result<WriteMode, Diagnostic> {
        let source_mode = match source_mode {
            SourceSyncMode::FullRefresh => "full_refresh",
            SourceSyncMode::Incremental => "incremental",
        };
        self.config
            .mode_for_source(source_mode)
            .map(|mode| match mode {
                crate::bigquery_planner::WriteMode::FullRefreshOverwrite => WriteMode::Overwrite,
                crate::bigquery_planner::WriteMode::FullRefreshAppend
                | crate::bigquery_planner::WriteMode::IncrementalAppend => WriteMode::Append,
                crate::bigquery_planner::WriteMode::FullRefreshOverwriteDeduped => {
                    WriteMode::OverwriteDeduped
                }
                crate::bigquery_planner::WriteMode::IncrementalAppendDeduped => WriteMode::AppendDeduped,
            })
            .map_err(|error| {
                diagnostic(
                    "RNL-SYNC-DESTINATION-INCOMPATIBLE",
                    "destination",
                    error.path,
                    "Selected source mode is incompatible with the BigQuery destination write mode.",
                )
            })
    }

    fn contract_mismatch(&self) -> Diagnostic {
        diagnostic(
            "RNL-BIGQUERY-DESTINATION-INVALID",
            "destination",
            "/write_mode",
            "Destination output identity or selected write modes are inconsistent.",
        )
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[cfg(test)]
#[path = "../../tests/unit/bigquery_control/contract/spec_tests.rs"]
mod spec_tests;
