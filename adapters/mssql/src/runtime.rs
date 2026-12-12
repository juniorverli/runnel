//! SQL Server destination runtime.
use runnel_core::ValidatedConfiguration;
use runnel_core::commit::{RunManifest, TerminalStatus};
use runnel_core::destinations::{
    DestinationRuntime, DynCancellation, DynClock, DynHttp, DynSecrets, Prepared,
    RepairCountRequest, RepairTableCounts, RunInvocation, RunOutputs, RunResult,
};
use runnel_core::execution::resolve_destination_secret;
use serde_json::{Value, json};

/// The SQL Server destination runtime.
pub struct MssqlRuntime;

impl DestinationRuntime for MssqlRuntime {
    fn status_reads_bucket(&self) -> bool {
        false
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
        crate::run::run(
            loaded,
            run_id,
            attempt_id,
            owner,
            limits,
            deadline_seconds,
            &mut DynHttp(http),
            &mut DynSecrets(secrets),
            &mut DynClock(clock),
            &DynCancellation(cancellation),
        )
    }

    /// A repair commits each window in one SQL Server transaction, with the repair's progress in
    /// the commit pointer's control table.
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
        crate::destination_config(loaded)
            .ok_or("destination_invalid")?
            .repair_columns_supported(dedup, cursor_field, primary_key)
    }

    fn repair_cursor_column(
        &self,
        loaded: &ValidatedConfiguration,
        cursor_field: &str,
    ) -> Option<runnel_core::destinations::RepairCursorColumn> {
        crate::destination_config(loaded)?.repair_cursor_column(cursor_field)
    }

    fn repair_table_counts(
        &self,
        request: RepairCountRequest<'_>,
    ) -> Result<Option<RepairTableCounts>, &'static str> {
        use crate::control::{Connector, Control, Session, TIMEOUT};
        let settings = crate::destination_config(request.loaded).ok_or("destination_invalid")?;
        let credential = resolve_destination_secret(
            &mut DynSecrets(&mut *request.secrets),
            &settings.credential_reference,
            None,
            TIMEOUT,
        )
        .map_err(|_| "secret_unavailable")?;
        let session = Session::new(Connector::new(settings, &credential.value))
            .map_err(|_| "storage_failed")?;
        let Some(mut control) = Control::open_existing(session, &settings.target_schema)
            .map_err(|_| "destination_control_unavailable")?
        else {
            return Ok(Some(RepairTableCounts::default()));
        };
        let table = format!(
            "{}.{}",
            crate::quote(&settings.target_schema).map_err(|_| "destination_invalid")?,
            crate::quote(&settings.table_name(request.stream))
                .map_err(|_| "destination_invalid")?
        );
        let kind = crate::sql::columns(&settings.schema)
            .map_err(|_| "destination_invalid")?
            .into_iter()
            .find(|column| column.name == request.cursor_field)
            .map(|column| column.kind);
        let mut counts = RepairTableCounts::default();
        let exists = control
            .session
            .query("SELECT OBJECT_ID(@P1, 'U')", &[&table], TIMEOUT)
            .map_err(|_| "storage_failed")?
            .and_then(|row| row.try_get::<i32, _>(0).ok().flatten())
            .is_some();
        if !exists {
            return Ok(Some(counts));
        }
        let total = control
            .session
            .query(&format!("SELECT COUNT_BIG(*) FROM {table}"), &[], TIMEOUT)
            .map_err(|_| "storage_failed")?
            .and_then(|row| row.try_get::<i64, _>(0).ok().flatten())
            .ok_or("storage_failed")?;
        counts.total_rows = u64::try_from(total).map_err(|_| "storage_failed")?;
        // A repair that compares keys needs the total only: a cursor column that cannot be grouped
        // by day gives the total and no days.
        let query = match kind {
            Some(kind) => match crate::sql::repair_count_by_day(
                &table,
                request.cursor_field,
                kind,
                request.from,
                request.to,
            ) {
                Ok(query) => Some(query),
                Err(_) if request.key_only => None,
                Err(_) => return Err("repair_cursor_column_unsupported"),
            },
            None if request.key_only => None,
            None => return Err("repair_cursor_column_unsupported"),
        };
        let Some(query) = query else {
            counts.daily_unavailable = true;
            return Ok(Some(counts));
        };
        // One row at a time: the session reads the first row of a result, so the days come back
        // through a query that returns them as one JSON text.
        let json_query = format!("SELECT (SELECT d, n FROM ({query}) AS days FOR JSON PATH) AS j");
        let rows = control
            .session
            .query(&json_query, &[], TIMEOUT)
            .map_err(|_| "storage_failed")?
            .and_then(|row| row.try_get::<&str, _>(0).ok().flatten().map(str::to_owned));
        if let Some(rows) = rows {
            let days: Vec<serde_json::Value> =
                serde_json::from_str(&rows).map_err(|_| "storage_failed")?;
            for day in days {
                let date = day["d"]
                    .as_str()
                    .and_then(|d| chrono::NaiveDate::parse_from_str(d, "%Y-%m-%d").ok())
                    .ok_or("storage_failed")?;
                let n = day["n"].as_u64().ok_or("storage_failed")?;
                counts.days.insert(date, n);
            }
        }
        Ok(Some(counts))
    }

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs {
        // The same gates as the CLI: lines print for a succeeded run, the JSON key always.
        let lines = if manifest.status == TerminalStatus::Succeeded {
            manifest
                .external_outputs
                .iter()
                .map(|output| {
                    format!(
                        "Committed SQL Server table: {}.{}",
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
            json: vec![("mssql_outputs", Value::Array(rows))],
        }
    }
}
