//! Transactional query planning: per-stream write plans, multi-stream
//! transactions, and stable job IDs.
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::bigquery_planner::dedup::{deduped_select, staged_rows_source};
use crate::bigquery_planner::table::ownership_assertion;
use crate::bigquery_planner::{
    DestinationConfig, ROW_ORDINAL_COLUMN, SchemaError, TableRef, connection_label_value,
    quote_identifier, scoped_connection_label_value,
};

/// Fixed, identifiable SQL for the no-op job that burns a job ID during
/// recovery so a delayed submission of the real query is rejected.
pub const JOB_ID_CLAIM_SQL: &str = "SELECT 1 AS runnel_job_id_claim";

impl DestinationConfig {
    /// Plan the configured destination operation for one selected stream.
    /// Primary keys must be simple output columns; JSON paths are not valid
    /// BigQuery clustering or deduplication columns in this adapter contract.
    /// Dedup modes rank by `cursor`, which must be an INT64, DATE, or
    /// TIMESTAMP column; other modes ignore it.
    pub fn plan_stream(
        &self,
        connection_id: &str,
        source_mode: &str,
        stream_key: &str,
        staging_table: &str,
        primary_keys: &[String],
        cursor: Option<&str>,
    ) -> Result<QueryPlan, SchemaError> {
        self.plan_stream_inner(
            None,
            connection_id,
            source_mode,
            stream_key,
            staging_table,
            primary_keys,
            cursor,
        )
    }

    /// Build a write plan scoped to the deployment's control store.
    #[allow(clippy::too_many_arguments)]
    pub fn plan_scoped_stream(
        &self,
        control_scope: &str,
        connection_id: &str,
        source_mode: &str,
        stream_key: &str,
        staging_table: &str,
        primary_keys: &[String],
        cursor: Option<&str>,
    ) -> Result<QueryPlan, SchemaError> {
        self.plan_stream_inner(
            Some(control_scope),
            connection_id,
            source_mode,
            stream_key,
            staging_table,
            primary_keys,
            cursor,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn plan_stream_inner(
        &self,
        control_scope: Option<&str>,
        connection_id: &str,
        source_mode: &str,
        stream_key: &str,
        staging_table: &str,
        primary_keys: &[String],
        cursor: Option<&str>,
    ) -> Result<QueryPlan, SchemaError> {
        let mode = self.mode_for_source(source_mode)?;
        let cursor = cursor.filter(|_| {
            matches!(
                mode,
                WriteMode::FullRefreshOverwriteDeduped | WriteMode::IncrementalAppendDeduped
            )
        });
        let (target, owner_label) = match control_scope {
            Some(scope) => (
                self.table_for_scoped_stream(scope, connection_id, stream_key)?,
                scoped_connection_label_value(scope, connection_id)?,
            ),
            None => (
                self.table_for_stream(connection_id, stream_key)?,
                connection_label_value(connection_id)?,
            ),
        };
        let staging = TableRef {
            table: staging_table.to_owned(),
            ..target.clone()
        };
        let schema = self.table_definition(primary_keys)?;
        let columns = schema["schema"]["fields"]
            .as_array()
            .ok_or_else(|| SchemaError {
                path: "/schema/fields".to_owned(),
            })?
            .iter()
            .filter_map(|field| field.get("name").and_then(Value::as_str).map(str::to_owned))
            .collect::<Vec<_>>();
        if let Some(cursor) = cursor {
            self.cursor_column_type(cursor)?;
        }
        plan_write(
            mode,
            &target,
            &staging,
            &columns,
            primary_keys,
            cursor,
            self.partition_column(),
            &owner_label,
        )
    }
}

/// Derive a stable BigQuery job ID for retrying the same logical attempt.
/// Distinct purposes (for example, publication versus cleanup) do not collide.
pub fn query_job_id(run_id: &str, attempt_id: &str, purpose: &str) -> Result<String, SchemaError> {
    if [run_id, attempt_id, purpose]
        .iter()
        .any(|part| part.is_empty() || part.len() > 1024)
    {
        return Err(SchemaError {
            path: "/job_identity".to_owned(),
        });
    }
    let mut digest = Sha256::new();
    digest.update(b"runnel-bigquery-job-v1\0");
    for part in [run_id, attempt_id, purpose] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part.as_bytes());
    }
    let hex = digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    Ok(format!("runnel_{hex}"))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteMode {
    FullRefreshOverwrite,
    FullRefreshAppend,
    FullRefreshOverwriteDeduped,
    IncrementalAppend,
    IncrementalAppendDeduped,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryPlan {
    pub sql: String,
    pub target: TableRef,
    pub staging: TableRef,
    body: String,
}

/// Build a transactional BigQuery write. The permanent target must already
/// exist with its final schema/partitioning; permanent DDL is not supported
/// inside BigQuery transactions. The caller creates a unique staging table,
/// loads only the current attempt there, and submits this whole script as one
/// query job. All identifiers are validated and quoted; record values remain
/// in staged tables rather than SQL text. The script first asserts that the
/// target still carries `owner_label`, so no DML runs against a table another
/// connection owns or whose label was removed after provisioning. Dedup modes
/// rank by the `cursor` column first when the stream has one (see `dedup`).
#[allow(clippy::too_many_arguments)]
pub fn plan_write(
    mode: WriteMode,
    target: &TableRef,
    staging: &TableRef,
    columns: &[String],
    primary_key: &[String],
    cursor: Option<&str>,
    partition_column: &str,
    owner_label: &str,
) -> Result<QueryPlan, SchemaError> {
    if columns.is_empty()
        || columns
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != columns.len()
        || columns.iter().any(|column| column == ROW_ORDINAL_COLUMN)
        || !columns.iter().any(|column| column == partition_column)
        || primary_key.iter().any(|key| !columns.contains(key))
        || (matches!(
            mode,
            WriteMode::FullRefreshOverwriteDeduped | WriteMode::IncrementalAppendDeduped
        ) && (primary_key.is_empty()
            || primary_key
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != primary_key.len()))
    {
        return Err(SchemaError {
            path: "/write_plan".to_owned(),
        });
    }
    let target_sql = target.sql()?;
    let staging_sql = staging.sql()?;
    let selected = columns
        .iter()
        .map(|name| quote_identifier(name))
        .collect::<Result<Vec<_>, _>>()?;
    let select_columns = selected.join(", ");
    let staging_source = staged_rows_source(&staging_sql, columns)?;
    let _partition = quote_identifier(partition_column)?;
    let ownership = ownership_assertion(target, owner_label)?;
    let writes = match mode {
        WriteMode::FullRefreshOverwrite => format!(
            "DELETE FROM {target_sql} WHERE TRUE;\nINSERT INTO {target_sql} ({select_columns}) SELECT {select_columns} FROM {staging_source};"
        ),
        WriteMode::FullRefreshAppend | WriteMode::IncrementalAppend => format!(
            "INSERT INTO {target_sql} ({select_columns}) SELECT {select_columns} FROM {staging_source};"
        ),
        WriteMode::FullRefreshOverwriteDeduped => {
            let ranked = deduped_select(&staging_source, columns, primary_key, cursor, false)?;
            format!(
                "CREATE TEMP TABLE `_runnel_replacement` AS {ranked};\nDELETE FROM {target_sql} WHERE TRUE;\nINSERT INTO {target_sql} ({select_columns}) SELECT {select_columns} FROM `_runnel_replacement`;"
            )
        }
        WriteMode::IncrementalAppendDeduped => {
            // Only the keys this attempt staged change: their committed rows and the staged
            // ones are ranked together, those keys are deleted and their winners inserted. Every
            // other key keeps its row, already one per key from earlier runs. The key is matched
            // as JSON text, so a NULL or a composite key compares as the ranking groups it.
            let key = format!(
                "TO_JSON_STRING(STRUCT({}))",
                primary_key
                    .iter()
                    .map(|name| quote_identifier(name))
                    .collect::<Result<Vec<_>, _>>()?
                    .join(", ")
            );
            let touched = format!("{key} IN (SELECT `_runnel_key` FROM `_runnel_delta_keys`)");
            let union = format!(
                "(SELECT {select_columns}, 0 AS `_runnel_source_priority`, 0 AS `{ROW_ORDINAL_COLUMN}` FROM {target_sql} WHERE {touched} UNION ALL SELECT {select_columns}, 1 AS `_runnel_source_priority`, `{ROW_ORDINAL_COLUMN}` FROM {staging_source})"
            );
            let ranked = deduped_select(&union, columns, primary_key, cursor, true)?;
            format!(
                "CREATE TEMP TABLE `_runnel_delta_keys` AS SELECT DISTINCT {key} AS `_runnel_key` FROM {staging_source};\nCREATE TEMP TABLE `_runnel_replacement` AS {ranked};\nDELETE FROM {target_sql} WHERE {touched};\nINSERT INTO {target_sql} ({select_columns}) SELECT {select_columns} FROM `_runnel_replacement`;"
            )
        }
    };
    let body = format!("{ownership}\n{writes}");
    let sql = format!("BEGIN TRANSACTION;\n{body}\nCOMMIT TRANSACTION;");
    Ok(QueryPlan {
        sql,
        target: target.clone(),
        staging: staging.clone(),
        body,
    })
}

/// Combine validated per-stream plans into one BigQuery query job so target
/// mutations for all selected streams commit or roll back together.
pub fn combine_transaction_plans(plans: &[QueryPlan]) -> Result<String, SchemaError> {
    if plans.is_empty()
        || (0..plans.len()).any(|index| {
            plans[..index]
                .iter()
                .any(|prior| prior.target == plans[index].target)
        })
    {
        return Err(SchemaError {
            path: "/transaction_plans".to_owned(),
        });
    }
    let mut sql = String::from("BEGIN TRANSACTION;\n");
    for (index, plan) in plans.iter().enumerate() {
        // BigQuery temporary tables are scoped to a query job, so each stream
        // must use a distinct name in the combined multi-statement script.
        let body = plan.body.replace(
            "`_runnel_replacement`",
            &format!("`_runnel_replacement_{index}`"),
        );
        sql.push_str(&body);
        sql.push('\n');
    }
    sql.push_str("COMMIT TRANSACTION;");
    Ok(sql)
}

#[cfg(test)]
#[path = "../../tests/unit/bigquery_planner/plan/tests.rs"]
mod tests;
