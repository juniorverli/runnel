//! The BigQuery runtime: one run through the BigQuery adapter, with its control state in the
//! configured control bucket.
use std::time::Duration;

use serde_json::{Value, json};

use runnel_core::commit::{RunManifest, TerminalStatus};
use runnel_core::destinations::signals;
use runnel_core::destinations::{
    DestinationRuntime, DynCancellation, DynClock, DynHttp, DynSecrets, Prepared, RunInvocation,
    RunOutputs, RunResult, SecretSource,
};

/// The BigQuery destination runtime.
pub struct BigQueryRuntime;

impl DestinationRuntime for BigQueryRuntime {
    fn control_bucket(&self, configured: Option<String>) -> Result<Option<String>, &'static str> {
        crate::bigquery_control_bucket(
            crate::bigquery_control::BIGQUERY_DESTINATION_TYPE,
            configured,
        )
        .map_err(|_| "control_bucket_invalid")
    }

    fn run(&self, invocation: RunInvocation<'_>, _prepared: Option<&Prepared>) -> RunResult {
        let RunInvocation {
            loaded,
            control_bucket,
            run_id,
            attempt_id,
            owner,
            limits,
            deadline_seconds,
            http,
            secrets,
            clock,
            cancellation,
            ..
        } = invocation;
        signals::with_run_step(
            crate::bigquery_control::BIGQUERY_DESTINATION_TYPE,
            "stores_open",
            || {
                let client = runnel_gcs_client::GoogleStorageClient::from_environment()
                    .map_err(runnel_core::commit::RunFailure::Execution)?;
                let mut control =
                    runnel_gcs::GcsObjectStore::new(control_bucket.to_owned(), client);
                let mut bigquery = crate::BigQueryRestClient::default();
                crate::run_bigquery_with_ports(
                    loaded,
                    control_bucket,
                    run_id,
                    attempt_id,
                    owner,
                    limits,
                    &mut control,
                    &mut DynHttp(http),
                    &mut DynSecrets(secrets),
                    &mut DynClock(clock),
                    &DynCancellation(cancellation),
                    crate::bigquery_run_lease_policy(deadline_seconds)?,
                    &mut bigquery,
                )
            },
        )
    }

    fn check(
        &self,
        destination: &Value,
        _secrets: SecretSource<'_>,
        timeout: Duration,
    ) -> Result<(), &'static str> {
        crate::bigquery_control::check_destination_document(destination, timeout)
            .map_err(|_| "RNL-DESTINATION-CHECK-FAILED")
    }

    fn contract_migration(&self) -> runnel_core::destinations::ContractMigration {
        runnel_core::destinations::ContractMigration::Tables
    }

    fn rename_contract_columns(
        &self,
        request: runnel_core::destinations::ContractRenameRequest<'_>,
    ) -> Result<Vec<runnel_core::destinations::TableRename>, &'static str> {
        let mut client: crate::BigQueryRestClient = crate::BigQueryRestClient::default();
        crate::contract_migration::rename_columns(
            &mut client,
            request.tables,
            request.renames,
            request.dry_run,
        )
    }

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs {
        // The same gates as the CLI: lines print for a succeeded run, the JSON key always.
        let lines = if manifest.status == TerminalStatus::Succeeded {
            manifest
                .external_outputs
                .iter()
                .map(|output| {
                    format!(
                        "Committed BigQuery table: {}.{}.{}",
                        output.target.project, output.target.dataset, output.target.table
                    )
                })
                .collect()
        } else {
            Vec::new()
        };
        let rows = manifest
            .external_outputs
            .iter()
            .map(|output| {
                json!({
                    "stream": output.stream,
                    "project": output.target.project,
                    "dataset": output.target.dataset,
                    "table": output.target.table,
                    "records": output.records,
                })
            })
            .collect();
        RunOutputs {
            lines,
            json: vec![("bigquery_outputs", Value::Array(rows))],
        }
    }
}
