//! The in-place migration of the tables to a newer output contract version: the columns a step
//! renames are renamed with `ALTER TABLE ... RENAME COLUMN`.
//!
//! DuckDB refuses to alter a table that an index depends on ("Cannot alter entry ... because there
//! are entries that depend on it"), and the deduplicating modes keep a unique index on the key
//! columns of the table. The indexes of the tables that are renamed are dropped in one
//! transaction; then, in a second one, the columns are renamed and each index is made again from
//! the statement the catalog holds for it. A failure of the second transaction leaves the names as
//! they were and the indexes are made again. An index that names a renamed column cannot be made
//! again by that statement, so it stops the migration (`migrate_column_dependency`) before
//! anything changes.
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

/// An index of a table: its name and the statement that makes it.
struct TableIndex {
    name: String,
    statement: Option<String>,
}

/// The indexes of `table` in the `main` schema.
fn table_indexes(connection: &Connection, table: &str) -> Result<Vec<TableIndex>, &'static str> {
    let mut statement = connection
        .prepare(
            "SELECT index_name, sql FROM duckdb_indexes() WHERE database_name = current_database() AND schema_name = 'main' AND lower(table_name) = lower(?) ORDER BY index_name",
        )
        .map_err(|_| "database_read_failed")?;
    statement
        .query_map(duckdb::params![table], |row| {
            Ok(TableIndex {
                name: row.get::<_, String>(0)?,
                statement: row.get::<_, Option<String>>(1)?,
            })
        })
        .map_err(|_| "database_read_failed")?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| "database_read_failed")
}

/// Whether an index can be made again after the columns `renamed` changed their names: it has a
/// statement, and the statement does not name one of them.
fn index_survives_rename(index: &TableIndex, renamed: &[(String, String)]) -> bool {
    index.statement.as_deref().is_some_and(|statement| {
        let statement = statement.to_lowercase();
        renamed
            .iter()
            .all(|(from, _)| !statement.contains(&from.to_lowercase()))
    })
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
    // The indexes of each planned table, in the order of `planned`.
    let mut indexes: Vec<Vec<TableIndex>> = Vec::with_capacity(streams.len());
    for stream in streams {
        let table = config.table_name(stream);
        let Some(columns) = table_columns(connection, &table)? else {
            planned.push(TableRename {
                stream: stream.clone(),
                table,
                renamed: Vec::new(),
                missing: true,
            });
            indexes.push(Vec::new());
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
        let held = if renamed.is_empty() {
            Vec::new()
        } else {
            let found = table_indexes(connection, &table)?;
            if found
                .iter()
                .any(|index| !index_survives_rename(index, &renamed))
            {
                return Err("migrate_column_dependency");
            }
            found
        };
        indexes.push(held);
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
    // Every index of a renamed table goes first, in a transaction of its own that is committed.
    // The indexes are only forgotten by the table's storage when that transaction commits, and a
    // unique index cannot be made again under the name of one the storage still holds ("An index
    // with the name ... already exists!"), so the same transaction cannot drop and make it again.
    let dropped: Vec<&TableIndex> = indexes.iter().flatten().collect();
    if !dropped.is_empty() {
        in_transaction(connection, || {
            dropped.iter().try_for_each(|index| {
                run(
                    connection,
                    &format!("DROP INDEX {}", quote_identifier(&index.name)),
                )
            })
        })?;
    }
    // The columns are renamed and the indexes made again in one transaction: a failure leaves the
    // names as they were.
    let applied = in_transaction(connection, || {
        for (table, held) in planned.iter().zip(&indexes) {
            for (from, to) in &table.renamed {
                run(
                    connection,
                    &format!(
                        "ALTER TABLE {} RENAME COLUMN {} TO {}",
                        quote_identifier(&table.table),
                        quote_identifier(from),
                        quote_identifier(to)
                    ),
                )?;
            }
            for index in held {
                let statement = index.statement.as_deref().ok_or(WRITE_FAILED)?;
                run(connection, statement)?;
            }
        }
        Ok(())
    });
    if let Err(code) = applied {
        // The names are back; the indexes dropped above are made again, from the statements the
        // catalog held for them. One that cannot be is made by the next deduplicating run.
        for statement in dropped
            .iter()
            .filter_map(|index| index.statement.as_deref())
        {
            let _ = connection.execute_batch(statement);
        }
        return Err(code);
    }
    Ok(planned)
}

const WRITE_FAILED: &str = "database_write_failed";

fn run(connection: &Connection, statement: &str) -> Result<(), &'static str> {
    connection
        .execute_batch(statement)
        .map_err(|_| WRITE_FAILED)
}

/// Runs `body` in a transaction: committed when it succeeds, rolled back when it fails.
fn in_transaction(
    connection: &Connection,
    body: impl FnOnce() -> Result<(), &'static str>,
) -> Result<(), &'static str> {
    run(connection, "BEGIN TRANSACTION")?;
    let outcome = body().and_then(|()| run(connection, "COMMIT"));
    if outcome.is_err() {
        let _ = connection.execute_batch("ROLLBACK");
    }
    outcome
}
