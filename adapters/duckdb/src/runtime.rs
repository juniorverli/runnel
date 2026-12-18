//! The local DuckDB runtime: one run through the DuckDB adapter, with its control store in the
//! database file the destination document names.
use std::path::PathBuf;

use runnel_core::ValidatedConfiguration;
use runnel_core::commit::{RunFailure, RunManifest, TerminalStatus};
use runnel_core::destinations::{
    DestinationRuntime, DestinationStore, DynCancellation, DynClock, DynHttp, DynSecrets, Prepared,
    RunInvocation, RunOutputs, RunResult, StoreAccess, StoreRefusal, StoreRequest,
};
use serde_json::{Value, json};

/// The local DuckDB destination runtime.
pub struct DuckDbRuntime;

impl DestinationRuntime for DuckDbRuntime {
    fn control_database_path(&self, loaded: &ValidatedConfiguration) -> Option<PathBuf> {
        crate::destination_config(loaded).map(|config| PathBuf::from(&config.path))
    }

    fn opens_store(&self) -> bool {
        true
    }

    /// The control store in the database file: a tool keeps its records in it, and its rows are
    /// written by runs of this runtime, which share the connection.
    fn open_store(
        &self,
        request: StoreRequest<'_>,
    ) -> Result<Option<DestinationStore>, StoreRefusal> {
        let invalid = StoreRefusal::Failed("destination_invalid");
        let document = runnel_core::destinations::destination_document(request.destination_bytes)
            .ok_or(invalid)?;
        // Only the file and the engine's limits are read here; the schemas of a stage's output
        // tables are no setting of the store.
        let path = document
            .get("path")
            .and_then(serde_json::Value::as_str)
            .filter(|path| crate::valid_local_database_path(path))
            .ok_or(invalid)?;
        let resources = document
            .as_object()
            .and_then(|object| crate::Resources::parse(object).ok())
            .ok_or(invalid)?;
        if request.access == StoreAccess::ExistingOnly && !PathBuf::from(path).is_file() {
            return Ok(None);
        }
        let store = crate::DuckDbControlStore::open_shared(path, &resources)
            .map_err(|_| StoreRefusal::Failed("storage_failed"))?;
        Ok(Some(DestinationStore::control_only(store)))
    }

    fn contract_migration(&self) -> runnel_core::destinations::ContractMigration {
        runnel_core::destinations::ContractMigration::Tables
    }

    fn rename_contract_columns(
        &self,
        request: runnel_core::destinations::ContractRenameRequest<'_>,
    ) -> Result<Vec<runnel_core::destinations::TableRename>, &'static str> {
        let config = crate::destination_config(request.loaded).ok_or("destination_invalid")?;
        let path = std::path::Path::new(&config.path);
        // A database file that does not exist holds no table to rename.
        if !path.is_file() {
            return Ok(Vec::new());
        }
        let store = crate::DuckDbControlStore::open_shared(path, &config.resources)
            .map_err(|_| "storage_failed")?;
        let connection = store.connection();
        let connection = connection.lock().map_err(|_| "storage_failed")?;
        let streams: Vec<String> = request
            .tables
            .iter()
            .map(|(stream, _)| stream.clone())
            .collect();
        crate::contract_migration::rename_contract_columns(
            &connection,
            config,
            &streams,
            request.renames,
            request.dry_run,
        )
    }

    fn repair_support(&self, loaded: &ValidatedConfiguration) -> Result<(), &'static str> {
        crate::destination_config(loaded)
            .ok_or("destination_invalid")?
            .repair_write_mode_supported()
    }

    fn repair_dedup_support(
        &self,
        loaded: &ValidatedConfiguration,
        dedup: runnel_core::commit::RepairDedup,
        cursor_field: &str,
        primary_key: &[Vec<String>],
    ) -> Result<(), &'static str> {
        let config = crate::destination_config(loaded).ok_or("destination_invalid")?;
        // An `append_deduped` stream merges each window by its key and its cursor, so what its
        // repair needs of the table is what `skip_existing` needs: the key as top-level columns.
        let dedup = if config.deduplicates() {
            runnel_core::commit::RepairDedup::SkipExisting
        } else {
            dedup
        };
        crate::apply::repair_columns_supported(&config.schema, dedup, cursor_field, primary_key)
    }

    fn repair_cursor_column(
        &self,
        loaded: &ValidatedConfiguration,
        cursor_field: &str,
    ) -> Option<runnel_core::destinations::RepairCursorColumn> {
        let config = crate::destination_config(loaded)?;
        crate::apply::repair_cursor_column(&config.schema, cursor_field)
    }

    fn repair_table_counts(
        &self,
        request: runnel_core::destinations::RepairCountRequest<'_>,
    ) -> Result<Option<runnel_core::destinations::RepairTableCounts>, &'static str> {
        let config = crate::destination_config(request.loaded).ok_or("destination_invalid")?;
        let path = std::path::Path::new(&config.path);
        if !path.is_file() {
            return Ok(Some(Default::default()));
        }
        let store = crate::DuckDbControlStore::open_shared(path, &config.resources)
            .map_err(|_| "storage_failed")?;
        let connection = store.connection();
        let connection = connection.lock().map_err(|_| "storage_failed")?;
        crate::apply::repair_table_counts(
            &connection,
            config,
            request.stream,
            request.cursor_field,
            request.from,
            request.to,
            request.key_only,
        )
        .map(Some)
        .map_err(|_| "storage_failed")
    }

    fn run(&self, invocation: RunInvocation<'_>, _prepared: Option<&Prepared>) -> RunResult {
        let RunInvocation {
            loaded,
            run_id,
            attempt_id,
            owner,
            limits,
            deadline_seconds,
            instance: invocation_instance,
            http,
            secrets,
            clock,
            cancellation,
            ..
        } = invocation;
        let config = crate::destination_config(loaded)
            .ok_or(RunFailure::Execution("destination_invalid"))?;
        let resources = duckdb_resources_with(invocation_instance, config);
        let mut control = crate::DuckDbControlStore::open_shared(&config.path, &resources)
            .map_err(|_| RunFailure::Execution("storage_failed"))?;
        crate::run_duckdb_with_ports(
            loaded,
            run_id,
            attempt_id,
            owner,
            limits,
            &mut control,
            &mut DynHttp(http),
            &mut DynSecrets(secrets),
            &mut DynClock(clock),
            &DynCancellation(cancellation),
            crate::duckdb_run_lease_policy(deadline_seconds)?,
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
                        "Committed DuckDB table: {}.{}",
                        output.target.dataset, output.target.table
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
                    "table": output.target.table,
                    "records": output.records,
                })
            })
            .collect();
        RunOutputs {
            lines,
            json: vec![("duckdb_outputs", Value::Array(rows))],
        }
    }
}

/// The settings a DuckDB destination runs under: the document's own, with every unset one taken
/// from the instance profile when an instance limit is known. Runtime settings only; the
/// destination document and its identity are unchanged.
fn duckdb_resources_with(
    instance: Option<runnel_core::execution::InstanceLimits>,
    config: &crate::DestinationConfig,
) -> crate::Resources {
    match instance {
        Some(limits) => config.resources.with_instance_defaults(limits),
        None => config.resources.clone(),
    }
}

#[cfg(test)]
#[path = "../tests/unit/runtime/tests.rs"]
mod tests;
