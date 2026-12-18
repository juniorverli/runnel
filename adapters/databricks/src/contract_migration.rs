//! The in-place migration of the tables to a newer output contract version: the columns a step
//! renames are renamed with `ALTER TABLE ... RENAME COLUMN`.
//!
//! Delta renames a column only on a table with column mapping (`delta.columnMapping.mode` of
//! `name` or `id`). A table without it is refused, with the property to set named in the failure,
//! and Runnel never changes the table protocol itself: setting the property raises the minimum
//! reader and writer versions, and a reader that cannot read the new protocol would stop reading.

use std::time::Instant;

use runnel_core::commit::ExternalTableRef;
use runnel_core::destinations::TableRename;
use runnel_core::execution::CancellationPort;

use crate::planner::qualified;
use crate::sql_api::{Parameter, SqlApi};

/// The cause of a table that has both the old and the new name of a column.
pub const COLUMNS_CONFLICT: &str = "migrate_columns_conflict";
/// The cause of a table that cannot rename a column because it has no column mapping.
pub const COLUMN_MAPPING_REQUIRED: &str = "databricks_column_mapping_required";

fn columns(
    api: &mut SqlApi,
    table: &ExternalTableRef,
    end: Instant,
    cancel: &dyn CancellationPort,
) -> Result<Option<Vec<String>>, &'static str> {
    let sql = format!(
        "SELECT column_name FROM {}.information_schema.columns WHERE table_schema = :schema AND table_name = :table",
        qualified(&[table.project.as_str()])?
    );
    let rows = api
        .execute(
            &sql,
            &[
                Parameter::string("schema", &table.dataset),
                Parameter::string("table", &table.table),
            ],
            end,
            cancel,
        )
        .map_err(|error| error.code())?;
    if rows.is_empty() {
        return Ok(None);
    }
    Ok(Some(
        rows.into_iter()
            .filter_map(|row| row.into_iter().next().flatten())
            .collect(),
    ))
}

fn has_column_mapping(
    api: &mut SqlApi,
    name: &str,
    end: Instant,
    cancel: &dyn CancellationPort,
) -> Result<bool, &'static str> {
    let rows = api
        .execute(&format!("SHOW TBLPROPERTIES {name}"), &[], end, cancel)
        .map_err(|error| error.code())?;
    Ok(rows.iter().any(|row| {
        row.first().and_then(Option::as_deref) == Some("delta.columnMapping.mode")
            && matches!(row.get(1).and_then(Option::as_deref), Some("name" | "id"))
    }))
}

/// Renames `renames` in each of `tables`. A table that already has the new names is left as it is;
/// a table that has both names, or that has no column mapping, is refused before any statement
/// changes a table.
///
/// # Errors
/// `migrate_columns_conflict`, `databricks_column_mapping_required`, or the code of the SQL error.
pub(crate) fn rename_contract_columns(
    api: &mut SqlApi,
    tables: &[(String, ExternalTableRef)],
    renames: &[(&str, &str)],
    dry_run: bool,
    end: Instant,
    cancel: &dyn CancellationPort,
) -> Result<Vec<TableRename>, &'static str> {
    let mut planned = Vec::with_capacity(tables.len());
    for (stream, target) in tables {
        let Some(present) = columns(api, target, end, cancel)? else {
            planned.push(TableRename {
                stream: stream.clone(),
                table: target.table.clone(),
                renamed: Vec::new(),
                missing: true,
            });
            continue;
        };
        let mut renamed = Vec::new();
        for (from, to) in renames {
            let has_old = present.iter().any(|column| column == from);
            let has_new = present.iter().any(|column| column == to);
            if has_old && has_new {
                return Err(COLUMNS_CONFLICT);
            }
            if has_old {
                renamed.push(((*from).to_owned(), (*to).to_owned()));
            }
        }
        if !renamed.is_empty() {
            let name = qualified(&[
                target.project.as_str(),
                target.dataset.as_str(),
                target.table.as_str(),
            ])?;
            if !has_column_mapping(api, &name, end, cancel)? {
                return Err(COLUMN_MAPPING_REQUIRED);
            }
        }
        planned.push(TableRename {
            stream: stream.clone(),
            table: target.table.clone(),
            renamed,
            missing: false,
        });
    }
    if !dry_run {
        for ((_, target), table) in tables.iter().zip(&planned) {
            for (from, to) in &table.renamed {
                let sql = format!(
                    "ALTER TABLE {} RENAME COLUMN {} TO {}",
                    qualified(&[
                        target.project.as_str(),
                        target.dataset.as_str(),
                        target.table.as_str(),
                    ])?,
                    qualified(&[from.as_str()])?,
                    qualified(&[to.as_str()])?,
                );
                api.execute(&sql, &[], end, cancel)
                    .map_err(|error| error.code())?;
            }
        }
    }
    Ok(planned)
}
