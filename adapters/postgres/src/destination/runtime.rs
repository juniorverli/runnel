//! The PostgreSQL destination runtime: one run through the PostgreSQL adapter. The control state
//! lives in a table of the target schema, so there is no bucket and no local control database.
use runnel_core::ValidatedConfiguration;
use runnel_core::commit::{RunFailure, RunManifest, TerminalStatus};
use runnel_core::destinations::{
    DestinationRuntime, DestinationStore, DynCancellation, DynClock, DynHttp, DynSecrets, Prepared,
    RepairCountRequest, RepairTableCounts, RunInvocation, RunOutputs, RunResult, StoreAccess,
    StoreRefusal, StoreRequest,
};
use serde_json::{Value, json};

/// The PostgreSQL destination runtime.
pub struct PostgresRuntime;

impl DestinationRuntime for PostgresRuntime {
    fn status_reads_bucket(&self) -> bool {
        false
    }

    fn opens_store(&self) -> bool {
        true
    }

    /// The control table in the target schema: a tool keeps its records in it, and its rows are
    /// written by runs of this runtime, each on a session of its own.
    fn open_store(
        &self,
        request: StoreRequest<'_>,
    ) -> Result<Option<DestinationStore>, StoreRefusal> {
        let invalid = StoreRefusal::Failed("destination_invalid");
        let document = runnel_core::destinations::destination_document(request.destination_bytes)
            .ok_or(invalid)?;
        // Only where the server is and who connects are read here: the tables of a stage are no
        // setting of the store, so the fields of the pipeline's output block take a default.
        let mut settings = document.as_object().cloned().ok_or(invalid)?;
        settings.retain(|key, _| super::config::SUPPORTED_FIELDS.contains(&key.as_str()));
        settings
            .entry("write_mode")
            .or_insert_with(|| json!("append"));
        settings
            .entry("schema")
            .or_insert_with(|| json!({"type": "object"}));
        let config =
            super::DestinationConfig::parse(&Value::Object(settings)).map_err(|_| invalid)?;
        let mut backend = (request.secrets)().map_err(StoreRefusal::Failed)?;
        let secret = runnel_core::execution::resolve_destination_secret(
            &mut DynSecrets(&mut *backend),
            &config.password_secret,
            None,
            std::time::Duration::from_secs(10),
        )
        .map_err(|_| StoreRefusal::Failed("secret_unavailable"))?;
        let failed = |error| {
            StoreRefusal::Failed(match error {
                super::OpenError::Connect => "destination_connection_failed",
                super::OpenError::ControlTable => "destination_control_unavailable",
            })
        };
        let store = match request.access {
            StoreAccess::Create => {
                Some(super::PgControlStore::connect(&config, &secret.value).map_err(failed)?)
            }
            StoreAccess::ExistingOnly => {
                super::PgControlStore::open_existing(&config, &secret.value).map_err(failed)?
            }
        };
        Ok(store.map(DestinationStore::control_only))
    }

    /// A repair commits each window in one transaction of the target schema, with the repair's
    /// progress in the commit pointer's control table.
    fn repair_support(&self, loaded: &ValidatedConfiguration) -> Result<(), &'static str> {
        super::destination_config(loaded)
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
        super::destination_config(loaded)
            .ok_or("destination_invalid")?
            .repair_columns_supported(dedup, cursor_field, primary_key)
    }

    fn repair_cursor_column(
        &self,
        loaded: &ValidatedConfiguration,
        cursor_field: &str,
    ) -> Option<runnel_core::destinations::RepairCursorColumn> {
        super::destination_config(loaded)?.repair_cursor_column(cursor_field)
    }

    fn repair_table_counts(
        &self,
        request: RepairCountRequest<'_>,
    ) -> Result<Option<RepairTableCounts>, &'static str> {
        let config = super::destination_config(request.loaded).ok_or("destination_invalid")?;
        let secret = runnel_core::execution::resolve_destination_secret(
            &mut DynSecrets(&mut *request.secrets),
            &config.password_secret,
            None,
            std::time::Duration::from_secs(10),
        )
        .map_err(|_| "secret_unavailable")?;
        let Some(store) = super::PgControlStore::open_existing(config, &secret.value)
            .map_err(|_| "destination_connection_failed")?
        else {
            return Ok(Some(RepairTableCounts::default()));
        };
        store
            .repair_table_counts(
                config,
                request.stream,
                request.cursor_field,
                request.from,
                request.to,
                request.key_only,
            )
            .map(Some)
    }

    fn contract_migration(&self) -> runnel_core::destinations::ContractMigration {
        runnel_core::destinations::ContractMigration::Tables
    }

    fn rename_contract_columns(
        &self,
        request: runnel_core::destinations::ContractRenameRequest<'_>,
    ) -> Result<Vec<runnel_core::destinations::TableRename>, &'static str> {
        let config = super::destination_config(request.loaded).ok_or("destination_invalid")?;
        let secret = runnel_core::execution::resolve_destination_secret(
            &mut DynSecrets(&mut *request.secrets),
            &config.password_secret,
            None,
            std::time::Duration::from_secs(10),
        )
        .map_err(|_| "secret_unavailable")?;
        let Some(store) = super::PgControlStore::open_existing(config, &secret.value)
            .map_err(|_| "destination_connection_failed")?
        else {
            return Ok(Vec::new());
        };
        let streams: Vec<String> = request
            .tables
            .iter()
            .map(|(stream, _)| stream.clone())
            .collect();
        store.rename_contract_columns(config, &streams, request.renames, request.dry_run)
    }

    fn run(&self, invocation: RunInvocation<'_>, _prepared: Option<&Prepared>) -> RunResult {
        let RunInvocation {
            loaded,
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
        if super::destination_config(loaded).is_none() {
            return Err(RunFailure::Execution("destination_invalid"));
        }
        super::run_postgres_with_ports(
            loaded,
            run_id,
            attempt_id,
            owner,
            limits,
            &mut DynHttp(http),
            &mut DynSecrets(secrets),
            &mut DynClock(clock),
            &DynCancellation(cancellation),
            super::postgres_run_lease_policy(deadline_seconds)?,
        )
    }

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs {
        // The same gates as the other table destinations: lines print for a succeeded run, the
        // JSON key always.
        let lines = if manifest.status == TerminalStatus::Succeeded {
            manifest
                .external_outputs
                .iter()
                .map(|output| {
                    format!(
                        "Committed PostgreSQL table: {}.{}",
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
                    "schema": output.target.dataset,
                    "table": output.target.table,
                    "records": output.records,
                })
            })
            .collect();
        RunOutputs {
            lines,
            json: vec![("postgres_outputs", Value::Array(rows))],
        }
    }
}
