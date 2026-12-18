//! The in-place migration of the tables to a newer output contract version: the columns a step
//! renames are renamed with `ALTER TABLE ... RENAME COLUMN`, in one transaction.
use super::config::DestinationConfig;
use super::quote_identifier;
use duckdb::Connection;
use runnel_core::destinations::TableRename;

/// The columns of `table` in the `main` schema, or `None` when the table does not exist.
fn table_columns(
    connection: &Connection,
    table: &str,
) -> Result<Option<Vec<String>>, &'static str> {
    let exists: bool = connection
        .query_row(
            "SELECT COUNT(*) > 0 FROM duckdb_tables() WHERE database_name = current_database() AND schema_name = 'main' AND lower(table_name) = lower(?)",
            duckdb::params![table],
            |row| row.get(0),
        )
        .map_err(|_| "database_read_failed")?;
    if !exists {
        return Ok(None);
    }
    let mut statement = connection
        .prepare(
            "SELECT column_name FROM duckdb_columns() WHERE database_name = current_database() AND schema_name = 'main' AND lower(table_name) = lower(?)",
        )
        .map_err(|_| "database_read_failed")?;
    let columns = statement
        .query_map(duckdb::params![table], |row| row.get::<_, String>(0))
        .map_err(|_| "database_read_failed")?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| "database_read_failed")?;
    Ok(Some(columns))
}

/// Renames `renames` in the table of each of `streams`, all in one transaction, so a failure
/// leaves every table as it was. A table that already has the new names is left as it is; a table
/// that has both the old and the new name is refused, since renaming would lose one of them.
pub(crate) fn rename_contract_columns(
    connection: &Connection,
    config: &DestinationConfig,
    streams: &[String],
    renames: &[(&str, &str)],
    dry_run: bool,
) -> Result<Vec<TableRename>, &'static str> {
    let mut planned = Vec::with_capacity(streams.len());
    for stream in streams {
        let table = config.table_name(stream);
        let Some(columns) = table_columns(connection, &table)? else {
            planned.push(TableRename {
                stream: stream.clone(),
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
                return Err("migrate_columns_conflict");
            }
            if has_old {
                renamed.push(((*from).to_owned(), (*to).to_owned()));
            }
        }
        planned.push(TableRename {
            stream: stream.clone(),
            table,
            renamed,
            missing: false,
        });
    }
    if dry_run || planned.iter().all(|table| table.renamed.is_empty()) {
        return Ok(planned);
    }
    connection
        .execute_batch("BEGIN TRANSACTION")
        .map_err(|_| "database_write_failed")?;
    let applied = planned.iter().try_for_each(|table| {
        table.renamed.iter().try_for_each(|(from, to)| {
            connection
                .execute_batch(&format!(
                    "ALTER TABLE {} RENAME COLUMN {} TO {}",
                    quote_identifier(&table.table),
                    quote_identifier(from),
                    quote_identifier(to)
                ))
                .map_err(|_| "database_write_failed")
        })
    });
    match applied {
        Ok(()) => connection
            .execute_batch("COMMIT")
            .map_err(|_| "database_write_failed")?,
        Err(code) => {
            let _ = connection.execute_batch("ROLLBACK");
            return Err(code);
        }
    }
    Ok(planned)
}
