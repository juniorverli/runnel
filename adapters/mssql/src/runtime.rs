//! SQL Server destination runtime.
use runnel_core::ValidatedConfiguration;
use runnel_core::commit::{RunManifest, TerminalStatus};
use runnel_core::destinations::{
    DestinationRuntime, DynCancellation, DynClock, DynHttp, DynSecrets, Prepared,
    RepairCountRequest, RepairTableCounts, RunInvocation, RunOutputs, RunResult,
};
use runnel_core::execution::resolve_destination_secret;
use serde_json::{Value, json};

/// The longest the migration of the tables may take: it validates each check it makes again
/// against every row of its table.
const MIGRATION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(24 * 60 * 60);

/// The check constraints of the quoted `table` that the column `column` carries, when nothing else
/// depends on the column: the checks `crate::sql::rename_column` drops and makes again. A
/// dependency Runnel does not know how to make again (a check that is not the JSON check of the
/// column, a computed column, a filtered index or a view or function that names the column) is
/// refused with `migrate_column_dependency` before anything changes, because dropping it would lose
/// it and renaming under it would break it.
fn column_checks(
    session: &mut crate::control::Session,
    table: &str,
    column: &str,
) -> Result<Vec<crate::sql::CheckConstraint>, &'static str> {
    use crate::control::TIMEOUT;
    let listed = session
        .query(crate::sql::CHECKS_OF_COLUMN, &[&table, &column], TIMEOUT)
        .map_err(|_| "storage_failed")?
        .and_then(|row| row.try_get::<&str, _>(0).ok().flatten().map(str::to_owned));
    let checks: Vec<crate::sql::CheckConstraint> = match listed {
        Some(text) => serde_json::from_str(&text).map_err(|_| "storage_failed")?,
        None => Vec::new(),
    };
    for check in &checks {
        let known = crate::sql::is_json_check(&check.definition, column)
            .map_err(|_| "destination_invalid")?;
        if !known {
            return Err("migrate_column_dependency");
        }
    }
    let others = session
        .query(
            crate::sql::OTHER_DEPENDENTS_OF_COLUMN,
            &[&table, &column],
            TIMEOUT,
        )
        .map_err(|_| "storage_failed")?
        .and_then(|row| row.try_get::<i32, _>(0).ok().flatten())
        .ok_or("storage_failed")?;
    if others != 0 {
        return Err("migrate_column_dependency");
    }
    Ok(checks)
}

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

    fn contract_migration(&self) -> runnel_core::destinations::ContractMigration {
        runnel_core::destinations::ContractMigration::Tables
    }

    /// Rename the columns of every table in one batch under `XACT_ABORT`, in one transaction, so a
    /// failure or a lost connection rolls the whole batch back and a second run finds either
    /// everything renamed or nothing. The tables are checked first: a table with both the old and
    /// the new name is refused before anything changes, and so is a column that something other
    /// than its own check constraint depends on.
    ///
    /// A table of an earlier version holds `CHECK (ISJSON(...))` on the payload column, and SQL
    /// Server will not rename a column an enforced check names (error 15336). The batch drops the
    /// checks it finds in the catalog, renames the column and adds each check back over the new
    /// name (`crate::sql::rename_column`). The registration of the table in the owners table names
    /// the column too, and a run refuses a table whose registered columns differ from its own, so
    /// the batch renames the column in the registration as well.
    fn rename_contract_columns(
        &self,
        request: runnel_core::destinations::ContractRenameRequest<'_>,
    ) -> Result<Vec<runnel_core::destinations::TableRename>, &'static str> {
        use crate::control::{Connector, Control, OWNERS_TABLE, Session, TIMEOUT};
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
            return Ok(Vec::new());
        };
        let schema = crate::quote(&settings.target_schema).map_err(|_| "destination_invalid")?;
        let owners = format!("{schema}.[{OWNERS_TABLE}]");
        let owners_exist = control
            .session
            .query("SELECT OBJECT_ID(@P1, 'U')", &[&owners], TIMEOUT)
            .map_err(|_| "storage_failed")?
            .and_then(|row| row.try_get::<i32, _>(0).ok().flatten())
            .is_some();
        let mut report = Vec::with_capacity(request.tables.len());
        let mut batch = String::from("SET XACT_ABORT ON; BEGIN TRANSACTION;");
        let mut work = false;
        for (stream, _) in request.tables {
            let name = settings.table_name(stream);
            let table = format!(
                "{schema}.{}",
                crate::quote(&name).map_err(|_| "destination_invalid")?
            );
            let exists = control
                .session
                .query("SELECT OBJECT_ID(@P1, 'U')", &[&table], TIMEOUT)
                .map_err(|_| "storage_failed")?
                .and_then(|row| row.try_get::<i32, _>(0).ok().flatten())
                .is_some();
            if !exists {
                report.push(runnel_core::destinations::TableRename {
                    stream: stream.clone(),
                    table,
                    renamed: Vec::new(),
                    missing: true,
                });
                continue;
            }
            let listed = control
                .session
                .query(
                    "SELECT (SELECT name FROM sys.columns WHERE object_id = OBJECT_ID(@P1, 'U') FOR JSON PATH) AS j",
                    &[&table],
                    TIMEOUT,
                )
                .map_err(|_| "storage_failed")?
                .and_then(|row| row.try_get::<&str, _>(0).ok().flatten().map(str::to_owned));
            let columns: Vec<String> = match listed {
                Some(text) => serde_json::from_str::<Vec<serde_json::Value>>(&text)
                    .map_err(|_| "storage_failed")?
                    .iter()
                    .filter_map(|column| column["name"].as_str().map(str::to_owned))
                    .collect(),
                None => Vec::new(),
            };
            let mut renamed = Vec::new();
            for (from, to) in request.renames {
                let (from, to) = (*from, *to);
                let has_old = columns.iter().any(|column| column == from);
                let has_new = columns.iter().any(|column| column == to);
                if has_old && has_new {
                    return Err("migrate_columns_conflict");
                }
                if has_old {
                    let checks = column_checks(&mut control.session, &table, from)?;
                    batch.push_str(
                        &crate::sql::rename_column(&table, from, to, &checks)
                            .map_err(|_| "destination_invalid")?,
                    );
                    work = true;
                    renamed.push((from.to_owned(), to.to_owned()));
                }
            }
            if owners_exist {
                let registered = control
                    .session
                    .query(
                        &format!(
                            "SELECT [layout] FROM {owners} WHERE [object_id] = OBJECT_ID(@P1, 'U')"
                        ),
                        &[&table],
                        TIMEOUT,
                    )
                    .map_err(|_| "storage_failed")?
                    .and_then(|row| row.try_get::<&str, _>(0).ok().flatten().map(str::to_owned));
                if let Some(layout) = registered
                    .and_then(|text| crate::staging::Layout::renamed(&text, request.renames))
                {
                    batch.push_str(&format!(
                        " UPDATE {owners} SET [layout] = N'{}' WHERE [object_id] = OBJECT_ID(N'{}', 'U');",
                        crate::sql::literal(&layout),
                        crate::sql::literal(&table)
                    ));
                    work = true;
                }
            }
            report.push(runnel_core::destinations::TableRename {
                stream: stream.clone(),
                table,
                renamed,
                missing: false,
            });
        }
        batch.push_str(" COMMIT TRANSACTION;");
        if !request.dry_run && work {
            // A check made again is validated against the rows, which reads every row of the table
            // once: the batch may take longer than a statement of a run.
            control
                .session
                .batch(&batch, MIGRATION_TIMEOUT)
                .map_err(|_| "storage_failed")?;
        }
        Ok(report)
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
