//! The columns an output contract version renames in the tables of a ClickHouse destination: the
//! check a run makes before it writes, and the in-place rename of `runnel-ops migrate`.
//!
//! ClickHouse keeps no commit pointer and records no version, so the column names a table holds
//! are the version it was written under. A table that still has an old name is refused by a run,
//! because a run would add the new column next to it and split the rows of the stream.

use crate::client::ClickHouseClient;
use crate::sink::target_table_name;
use crate::types::quote_identifier;
use runnel_core::commit::{MIGRATION_REQUIRED, RunFailure, STEPS};
use runnel_core::destinations::TableRename;
use runnel_core::execution::HttpPort;
use std::collections::BTreeMap;

/// The cause of a table that has both the old and the new name of a column.
pub const COLUMNS_CONFLICT: &str = "migrate_columns_conflict";

/// The names of the columns of `table`, or `None` when the table does not exist.
fn table_columns(
    client: &ClickHouseClient,
    http: &mut (impl HttpPort + ?Sized),
    database: &str,
    table: &str,
) -> Result<Option<Vec<String>>, &'static str> {
    let mut params = BTreeMap::new();
    params.insert("db".to_owned(), database.to_owned());
    params.insert("tbl".to_owned(), table.to_owned());
    let rows = client.query_json_rows(
        http,
        "SELECT name FROM system.columns WHERE database = {db:String} AND table = {tbl:String} FORMAT JSONEachRow",
        &params,
    )?;
    if rows.is_empty() {
        return Ok(None);
    }
    Ok(Some(
        rows.iter()
            .filter_map(|row| row.get("name").and_then(|name| name.as_str()))
            .map(str::to_owned)
            .collect(),
    ))
}

/// Refuses a run when a target table of `stream_keys` still holds a column that a later contract
/// version renamed, before the run creates, alters or writes anything.
///
/// # Errors
/// `RunFailure::Execution(MIGRATION_REQUIRED)` for such a table, and the server's failure code.
pub fn require_current_columns<'a>(
    client: &ClickHouseClient,
    http: &mut (impl HttpPort + ?Sized),
    database: &str,
    table_prefix: &str,
    stream_keys: impl IntoIterator<Item = &'a str>,
) -> Result<(), RunFailure> {
    for key in stream_keys {
        let table = target_table_name(table_prefix, key);
        let Some(columns) =
            table_columns(client, http, database, &table).map_err(RunFailure::Execution)?
        else {
            continue;
        };
        let retired = STEPS
            .iter()
            .flat_map(|step| step.renames)
            .any(|(old, _)| columns.iter().any(|column| column == old));
        if retired {
            return Err(RunFailure::Execution(MIGRATION_REQUIRED));
        }
    }
    Ok(())
}

/// Renames `renames` in the target table of each stream of `stream_keys`. A table that already has
/// the new names is left as it is; one that has both names is refused before any statement runs.
///
/// # Errors
/// `migrate_columns_conflict` for a table with both names, and the server's failure code.
pub fn rename_contract_columns(
    client: &ClickHouseClient,
    http: &mut (impl HttpPort + ?Sized),
    database: &str,
    table_prefix: &str,
    stream_keys: &[String],
    renames: &[(&str, &str)],
    dry_run: bool,
) -> Result<Vec<TableRename>, &'static str> {
    let mut planned = Vec::with_capacity(stream_keys.len());
    for key in stream_keys {
        let table = target_table_name(table_prefix, key);
        let Some(columns) = table_columns(client, http, database, &table)? else {
            planned.push(TableRename {
                stream: key.clone(),
                table,
                renamed: Vec::new(),
                missing: true,
            });
            continue;
        };
        let mut renamed = Vec::new();
        for (from, to) in renames {
            let has_old = columns.iter().any(|column| column == from);
            let has_new = columns.iter().any(|column| column == to);
            if has_old && has_new {
                return Err(COLUMNS_CONFLICT);
            }
            if has_old {
                renamed.push(((*from).to_owned(), (*to).to_owned()));
            }
        }
        planned.push(TableRename {
            stream: key.clone(),
            table,
            renamed,
            missing: false,
        });
    }
    if !dry_run {
        for table in &planned {
            for (from, to) in &table.renamed {
                let sql = format!(
                    "ALTER TABLE {}.{} RENAME COLUMN {} TO {}",
                    quote_identifier(database),
                    quote_identifier(&table.table),
                    quote_identifier(from),
                    quote_identifier(to),
                );
                client.execute_sql(http, &sql, &BTreeMap::new(), None)?;
            }
        }
    }
    Ok(planned)
}
