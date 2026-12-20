//! The in-place migration of the BigQuery tables to a newer output contract version: the columns
//! a step renames are renamed with `ALTER TABLE ... RENAME COLUMN`, one query job per column.
use crate::bigquery_rest::{BigQueryHttpPort, BigQueryRestClient};
use runnel_core::commit::ExternalTableRef;
use runnel_core::destinations::TableRename;
use runnel_gcp_auth::GoogleTokenPort;
use serde_json::Value;
use std::time::{Duration, Instant};

/// The most a migration waits for one table's rename jobs.
const JOB_DEADLINE: Duration = Duration::from_secs(300);
const POLL_INTERVAL: Duration = Duration::from_secs(1);

/// The names of the columns a table resource declares.
fn column_names(table: &Value) -> Vec<String> {
    table
        .pointer("/schema/fields")
        .and_then(Value::as_array)
        .map(|fields| {
            fields
                .iter()
                .filter_map(|field| field.get("name").and_then(Value::as_str).map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

/// Renames `renames` in each of `tables`. A table is looked at first: one with both the old and
/// the new name stops the migration before any rename, and a table with the new name is left as
/// it is. BigQuery commits each DDL statement on its own, so a stopped migration is finished by
/// running it again. BigQuery column names are case-insensitive, so the names are compared that way.
pub(crate) fn rename_columns<H, A>(
    client: &mut BigQueryRestClient<H, A>,
    tables: &[(String, ExternalTableRef)],
    renames: &[(&str, &str)],
    dry_run: bool,
) -> Result<Vec<TableRename>, &'static str>
where
    H: BigQueryHttpPort,
    A: GoogleTokenPort,
{
    let mut report = Vec::with_capacity(tables.len());
    // `(project, location, query)` of each statement.
    let mut statements: Vec<(String, String, String)> = Vec::new();
    for (stream, target) in tables {
        let name = format!("{}.{}.{}", target.project, target.dataset, target.table);
        let Some(resource) = client
            .get_table(
                &target.project,
                &target.dataset,
                &target.table,
                JOB_DEADLINE,
            )
            .map_err(|_| "storage_failed")?
        else {
            report.push(TableRename {
                stream: stream.clone(),
                table: name,
                renamed: Vec::new(),
                missing: true,
            });
            continue;
        };
        let columns = column_names(&resource);
        let location = resource
            .get("location")
            .and_then(Value::as_str)
            .ok_or("storage_failed")?
            .to_owned();
        let mut renamed = Vec::new();
        for (from, to) in renames {
            let has_old = columns
                .iter()
                .any(|column| column.eq_ignore_ascii_case(from));
            let has_new = columns.iter().any(|column| column.eq_ignore_ascii_case(to));
            if has_old && has_new {
                return Err("migrate_columns_conflict");
            }
            if has_old {
                statements.push((
                    target.project.clone(),
                    location.clone(),
                    format!("ALTER TABLE `{name}` RENAME COLUMN `{from}` TO `{to}`"),
                ));
                renamed.push(((*from).to_owned(), (*to).to_owned()));
            }
        }
        report.push(TableRename {
            stream: stream.clone(),
            table: name,
            renamed,
            missing: false,
        });
    }
    if dry_run {
        return Ok(report);
    }
    for (project, location, query) in &statements {
        let job_id = format!("runnel_migrate_{}", uuid::Uuid::new_v4().simple());
        client
            .submit_query(project, &job_id, location, query, JOB_DEADLINE)
            .map_err(|_| "storage_failed")?;
        let started = Instant::now();
        while !client
            .poll_query(project, &job_id, location, JOB_DEADLINE)
            .map_err(|_| "storage_failed")?
        {
            if started.elapsed() > JOB_DEADLINE {
                return Err("storage_failed");
            }
            std::thread::sleep(POLL_INTERVAL);
        }
    }
    Ok(report)
}

#[cfg(test)]
#[path = "../tests/unit/contract_migration/tests.rs"]
mod tests;
