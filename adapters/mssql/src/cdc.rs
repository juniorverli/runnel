//! Dynamic catalog discovery and native SQL Server Change Tracking CDC (`kind: mssql`).
//!
//! - Dynamic catalog discovery reads `INFORMATION_SCHEMA` tables, columns, and
//!   primary keys so a SQL Server source never requires pre-fixed tables.
//! - Native CDC uses SQL Server Change Tracking (`CHANGE_TRACKING_CURRENT_VERSION()`,
//!   `CHANGE_TRACKING_MIN_VALID_VERSION()`, and `CHANGETABLE(CHANGES ...)`),
//!   capturing `I` (`"c"`), `U` (`"u"`), and `D` (`"d"`) with a version `SyncToken`.
//!   The retention check, the version read and the table reads share one snapshot-isolation
//!   transaction, so the database must have `ALLOW_SNAPSHOT_ISOLATION` on; capture is refused
//!   otherwise.

use std::collections::{BTreeMap, BTreeSet};

use runnel_core::commit::CursorStateKind;
use runnel_core::execution::{DiscoveredStream, ExecutionError, ExecutionOutcome, SyncMode};
use runnel_core::output_contract::{CDC_CURSOR_COLUMN, CDC_DELETED_AT_COLUMN, CDC_OP_COLUMN};
use runnel_core::postgres_contract::valid_identifier;
use runnel_core::sources::{
    SelectedSourceStream, SourceCursorKind, SourceDocumentPlan, SourceRunContext,
    SourceStreamDefinition,
};
use serde_json::{Map, Value, json};
use tiberius::{Client, Row};
use tokio::net::TcpStream;
use tokio_util::compat::Compat;

use crate::quote;
use crate::source::{mssql_type_to_json_schema, row_to_json};

const PAGE_ROWS: usize = 512;

/// Compile a SQL Server source when `streams` is omitted from the source manifest.
pub(crate) fn compile_dynamic_document(
    pipeline: &Value,
    default_schema: &str,
    cdc_enabled: bool,
) -> Result<SourceDocumentPlan, runnel_core::Diagnostic> {
    let Some(entries) = pipeline.get("streams").and_then(Value::as_array) else {
        let plan = SourceDocumentPlan {
            streams: Vec::new(),
            selected_streams: Vec::new(),
            adapter_plan: json!({ "dynamic_catalog": true, "queries": [] }),
        };
        plan.validate()?;
        return Ok(plan);
    };
    if entries.is_empty() {
        let plan = SourceDocumentPlan {
            streams: Vec::new(),
            selected_streams: Vec::new(),
            adapter_plan: json!({ "dynamic_catalog": true, "queries": [] }),
        };
        plan.validate()?;
        return Ok(plan);
    }

    let mut streams = Vec::with_capacity(entries.len());
    let mut selected_streams = Vec::with_capacity(entries.len());
    let mut queries = Vec::with_capacity(entries.len());
    let mut seen = BTreeSet::new();

    for (idx, entry) in entries.iter().enumerate() {
        let path = format!("/streams/{idx}");
        let raw_name = entry.get("name").and_then(Value::as_str).ok_or_else(|| {
            runnel_core::diagnostic(
                "RNL-MSSQL-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Each selected stream must have a string name.",
            )
        })?;
        let (schema, table) = match raw_name.split_once('.') {
            Some((s, t)) => (s, t),
            None => (
                entry
                    .get("namespace")
                    .and_then(Value::as_str)
                    .unwrap_or(default_schema),
                raw_name,
            ),
        };
        if !valid_identifier(schema) || !valid_identifier(table) {
            return Err(runnel_core::diagnostic(
                "RNL-MSSQL-IDENTIFIER-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Schema and table names must be safe SQL Server identifiers.",
            ));
        }
        if !seen.insert((schema.to_owned(), table.to_owned())) {
            return Err(runnel_core::diagnostic(
                "RNL-MSSQL-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Duplicate selected stream in pipeline.",
            ));
        }
        let sync_mode = match entry.get("sync_mode").and_then(Value::as_str) {
            None | Some("full_refresh") => SyncMode::FullRefresh,
            Some("incremental") => SyncMode::Incremental,
            Some(_) => {
                return Err(runnel_core::diagnostic(
                    "RNL-MSSQL-SELECTION-INVALID",
                    "pipeline",
                    format!("{path}/sync_mode"),
                    "sync_mode must be full_refresh or incremental.",
                ));
            }
        };
        let (cursor_field, cursor_kind, supported_sync_modes) = if cdc_enabled {
            (
                Some(CDC_CURSOR_COLUMN.to_owned()),
                Some(SourceCursorKind::SyncToken),
                vec![SyncMode::FullRefresh, SyncMode::Incremental],
            )
        } else if let Some(cf) = entry.get("cursor_field").and_then(Value::as_str) {
            if !valid_identifier(cf) {
                return Err(runnel_core::diagnostic(
                    "RNL-MSSQL-CURSOR-INVALID",
                    "pipeline",
                    format!("{path}/cursor_field"),
                    "cursor_field must be a safe SQL identifier.",
                ));
            }
            (
                Some(cf.to_owned()),
                Some(SourceCursorKind::Incrementing),
                vec![SyncMode::FullRefresh, SyncMode::Incremental],
            )
        } else {
            (None, None, vec![SyncMode::FullRefresh])
        };
        let primary_key: Vec<Vec<String>> = entry
            .get("primary_key")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(|c| vec![c.to_owned()])
                    .collect()
            })
            .unwrap_or_default();

        streams.push(SourceStreamDefinition {
            name: table.to_owned(),
            namespace: Some(schema.to_owned()),
            json_schema: None,
            supported_sync_modes,
            primary_key,
            cursor_field: cursor_field.clone(),
            cursor_kind,
            partitioned_cursor_state: false,
        });
        selected_streams.push(SelectedSourceStream {
            source_index: idx,
            sync_mode,
        });
        queries.push(json!({
            "name": table,
            "schema": schema,
            "table": table,
            "cursor_field": cursor_field,
            "cursor_kind": if cdc_enabled { "sync_token" } else { "incrementing" },
            "json_schema": null,
        }));
    }

    runnel_core::sources::columns::apply_column_selections(
        pipeline,
        &selected_streams,
        &mut streams,
        &mut queries,
        &valid_identifier,
        cdc_enabled,
    )?;
    let plan = SourceDocumentPlan {
        streams,
        selected_streams,
        adapter_plan: json!({ "dynamic_catalog": true, "queries": queries }),
    };
    plan.validate()?;
    Ok(plan)
}

type TableColumns = BTreeMap<(String, String), (Map<String, Value>, Vec<Value>)>;

/// Discover all base tables, columns, and primary keys in the SQL Server database.
pub(crate) fn discover_catalog(
    runtime: &tokio::runtime::Runtime,
    client: &mut Client<Compat<TcpStream>>,
    cdc_enabled: bool,
) -> Result<Vec<DiscoveredStream>, ExecutionError> {
    let table_rows: Vec<Row> = runtime.block_on(async {
        client
            .query(
                "SELECT TABLE_SCHEMA, TABLE_NAME \
                 FROM INFORMATION_SCHEMA.TABLES \
                 WHERE TABLE_TYPE = 'BASE TABLE' \
                 ORDER BY TABLE_SCHEMA, TABLE_NAME",
                &[],
            )
            .await
            .map_err(|_| ExecutionError::Http)?
            .into_first_result()
            .await
            .map_err(|_| ExecutionError::Http)
    })?;
    let tables: Vec<(String, String)> = table_rows
        .into_iter()
        .filter_map(|r| {
            Some((
                r.get::<&str, _>(0)?.to_owned(),
                r.get::<&str, _>(1)?.to_owned(),
            ))
        })
        .collect();

    let col_rows: Vec<Row> = runtime.block_on(async {
        client
            .query(
                "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE, IS_NULLABLE \
                 FROM INFORMATION_SCHEMA.COLUMNS \
                 ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION",
                &[],
            )
            .await
            .map_err(|_| ExecutionError::Http)?
            .into_first_result()
            .await
            .map_err(|_| ExecutionError::Http)
    })?;
    let mut columns_by_table: TableColumns = BTreeMap::new();
    for row in col_rows {
        let (Some(schema), Some(table), Some(col_name), Some(data_type)) = (
            row.get::<&str, _>(0),
            row.get::<&str, _>(1),
            row.get::<&str, _>(2),
            row.get::<&str, _>(3),
        ) else {
            continue;
        };
        let nullable = row
            .get::<&str, _>(4)
            .unwrap_or("YES")
            .eq_ignore_ascii_case("YES");
        let (json_type, fmt) = mssql_type_to_json_schema(data_type);
        let mut prop = Map::new();
        if nullable {
            prop.insert("type".to_owned(), json!([json_type, "null"]));
        } else {
            prop.insert("type".to_owned(), json!(json_type));
        }
        if let Some(f) = fmt {
            prop.insert("format".to_owned(), json!(f));
        }
        let entry = columns_by_table
            .entry((schema.to_owned(), table.to_owned()))
            .or_default();
        if !nullable {
            entry.1.push(Value::String(col_name.to_owned()));
        }
        entry.0.insert(col_name.to_owned(), Value::Object(prop));
    }

    let pk_rows: Vec<Row> = runtime.block_on(async {
        client
            .query(
                "SELECT kcu.TABLE_SCHEMA, kcu.TABLE_NAME, kcu.COLUMN_NAME \
                 FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc \
                 JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu \
                   ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME \
                  AND tc.TABLE_SCHEMA = kcu.TABLE_SCHEMA \
                 WHERE tc.CONSTRAINT_TYPE = 'PRIMARY KEY' \
                 ORDER BY kcu.TABLE_SCHEMA, kcu.TABLE_NAME, kcu.ORDINAL_POSITION",
                &[],
            )
            .await
            .map_err(|_| ExecutionError::Http)?
            .into_first_result()
            .await
            .map_err(|_| ExecutionError::Http)
    })?;
    let mut pks_by_table: BTreeMap<(String, String), Vec<Vec<String>>> = BTreeMap::new();
    for row in pk_rows {
        if let (Some(s), Some(t), Some(c)) = (
            row.get::<&str, _>(0),
            row.get::<&str, _>(1),
            row.get::<&str, _>(2),
        ) {
            pks_by_table
                .entry((s.to_owned(), t.to_owned()))
                .or_default()
                .push(vec![c.to_owned()]);
        }
    }

    let mut streams = Vec::with_capacity(tables.len());
    for (schema, table) in tables {
        let key = (schema.clone(), table.clone());
        let (props, required) = columns_by_table.remove(&key).unwrap_or_default();
        let mut json_schema = json!({
            "type": "object",
            "properties": props,
            "additionalProperties": false,
        });
        if !required.is_empty() {
            json_schema["required"] = Value::Array(required);
        }
        let primary_key = pks_by_table.remove(&key).unwrap_or_default();
        let (supported_sync_modes, cursor_field) = if cdc_enabled {
            (
                vec![SyncMode::FullRefresh, SyncMode::Incremental],
                Some(CDC_CURSOR_COLUMN.to_owned()),
            )
        } else {
            (vec![SyncMode::FullRefresh], None)
        };
        streams.push(DiscoveredStream {
            name: table,
            namespace: Some(schema),
            json_schema: Some(json_schema),
            schema_is_dynamic: false,
            supported_sync_modes,
            source_mode: None,
            primary_key,
            cursor_field,
        });
    }
    Ok(streams)
}

fn parse_ct_version(state: &Value) -> Result<i64, ExecutionError> {
    let token_str = state
        .get("token")
        .and_then(Value::as_str)
        .or_else(|| state.as_str())
        .ok_or(ExecutionError::SourceCursorInvalid)?;
    let parsed: Value =
        serde_json::from_str(token_str).map_err(|_| ExecutionError::SourceCursorInvalid)?;
    parsed
        .get("version")
        .and_then(Value::as_i64)
        .ok_or(ExecutionError::SourceCursorInvalid)
}

/// The statements Change Tracking capture sends, behind a seam a test can record.
///
/// Statements without parameters that change session state (`SET`, `BEGIN`, `COMMIT`) go through
/// [`TrackingSession::execute`] as a plain batch: inside a parameterized call the isolation level
/// would revert when the call returns.
pub(crate) trait TrackingSession {
    /// Run a session statement that returns nothing.
    fn execute(&mut self, statement: &str) -> Result<(), ExecutionError>;
    /// Read one `BIGINT` cell, with an optional text parameter bound to `@P1`.
    fn integer(
        &mut self,
        statement: &str,
        text: Option<&str>,
    ) -> Result<Option<i64>, ExecutionError>;
    /// Read the first text column of every row, with `@P1` and `@P2` bound.
    fn names(
        &mut self,
        statement: &str,
        first: &str,
        second: &str,
    ) -> Result<Vec<String>, ExecutionError>;
    /// Read every row as a JSON object, with an optional `BIGINT` bound to `@P1`.
    fn rows(&mut self, statement: &str, version: Option<i64>)
    -> Result<Vec<Value>, ExecutionError>;
}

pub(crate) struct ClientSession<'a> {
    pub(crate) runtime: &'a tokio::runtime::Runtime,
    pub(crate) client: &'a mut Client<Compat<TcpStream>>,
}

impl TrackingSession for ClientSession<'_> {
    fn execute(&mut self, statement: &str) -> Result<(), ExecutionError> {
        self.runtime.block_on(async {
            self.client
                .simple_query(statement)
                .await
                .map_err(|_| ExecutionError::Http)?
                .into_results()
                .await
                .map_err(|_| ExecutionError::Http)?;
            Ok(())
        })
    }

    fn integer(
        &mut self,
        statement: &str,
        text: Option<&str>,
    ) -> Result<Option<i64>, ExecutionError> {
        self.runtime.block_on(async {
            let stream = match text.as_ref() {
                Some(value) => self.client.query(statement, &[value]).await,
                None => self.client.query(statement, &[]).await,
            };
            let row = stream
                .map_err(|_| ExecutionError::Http)?
                .into_row()
                .await
                .map_err(|_| ExecutionError::Http)?;
            Ok(row.and_then(|r| r.get::<i64, _>(0)))
        })
    }

    fn names(
        &mut self,
        statement: &str,
        first: &str,
        second: &str,
    ) -> Result<Vec<String>, ExecutionError> {
        let rows: Vec<Row> = self.runtime.block_on(async {
            self.client
                .query(statement, &[&first, &second])
                .await
                .map_err(|_| ExecutionError::Http)?
                .into_first_result()
                .await
                .map_err(|_| ExecutionError::Http)
        })?;
        Ok(rows
            .into_iter()
            .filter_map(|r| r.get::<&str, _>(0).map(str::to_owned))
            .collect())
    }

    fn rows(
        &mut self,
        statement: &str,
        version: Option<i64>,
    ) -> Result<Vec<Value>, ExecutionError> {
        let rows: Vec<Row> = self.runtime.block_on(async {
            let stream = match version.as_ref() {
                Some(value) => self.client.query(statement, &[value]).await,
                None => self.client.query(statement, &[]).await,
            };
            stream
                .map_err(|_| ExecutionError::Http)?
                .into_first_result()
                .await
                .map_err(|_| ExecutionError::Http)
        })?;
        Ok(rows.into_iter().map(row_to_json).collect())
    }
}

pub(crate) const SNAPSHOT_STATE_SQL: &str = "SELECT CAST(snapshot_isolation_state AS BIGINT) FROM sys.databases WHERE database_id = DB_ID()";
const SET_SNAPSHOT_SQL: &str = "SET TRANSACTION ISOLATION LEVEL SNAPSHOT";
const BEGIN_SQL: &str = "BEGIN TRANSACTION";
const COMMIT_SQL: &str = "COMMIT TRANSACTION";
const ROLLBACK_SQL: &str = "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION";
const CURRENT_VERSION_SQL: &str = "SELECT CHANGE_TRACKING_CURRENT_VERSION()";
const MIN_VALID_VERSION_SQL: &str = "SELECT CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID(@P1))";

/// Refuse Change Tracking capture when the database does not allow snapshot isolation.
///
/// Without it the retention check, the version read and the table reads cannot share one view
/// of the database, so capture is refused as a configuration error before any row is read.
pub(crate) fn require_snapshot_isolation(
    session: &mut dyn TrackingSession,
) -> Result<(), ExecutionError> {
    match session.integer(SNAPSHOT_STATE_SQL, None)? {
        Some(1) => Ok(()),
        _ => Err(ExecutionError::Configuration),
    }
}

/// Execute SQL Server Change Tracking CDC across selected streams.
///
/// The retention check, the version that becomes the next cursor and every table read run in
/// one snapshot-isolation transaction, in the order the vendor documents for Change Tracking
/// consumers. Cleanup or a concurrent commit therefore cannot fall between the version and the
/// rows it is meant to cover.
pub(crate) fn execute_cdc(
    session: &mut dyn TrackingSession,
    context: &mut SourceRunContext<'_>,
    plan: &[Value],
    outcome: &mut ExecutionOutcome,
) -> Result<(), ExecutionError> {
    let _cdc = runnel_core::sources::CdcRead::start();
    require_snapshot_isolation(session)?;
    session.execute(SET_SNAPSHOT_SQL)?;
    session.execute(BEGIN_SQL)?;
    match read_tracked_streams(session, context, plan, outcome) {
        Ok(()) => session.execute(COMMIT_SQL),
        Err(error) => {
            let _ = session.execute(ROLLBACK_SQL);
            Err(error)
        }
    }
}

fn read_tracked_streams(
    session: &mut dyn TrackingSession,
    context: &mut SourceRunContext<'_>,
    plan: &[Value],
    outcome: &mut ExecutionOutcome,
) -> Result<(), ExecutionError> {
    let current_version: i64 = session
        .integer(CURRENT_VERSION_SQL, None)?
        .ok_or(ExecutionError::Configuration)?;

    let mut records_used = 0usize;
    let mut pages_used = 0usize;
    let mut total_bytes = 0usize;
    let selected_streams = context.selected_streams.clone();

    for selected in selected_streams {
        let query = plan
            .get(selected.source_index)
            .ok_or(ExecutionError::Configuration)?;
        let schema = query["schema"]
            .as_str()
            .filter(|s| valid_identifier(s))
            .ok_or(ExecutionError::Configuration)?;
        let table = query["table"]
            .as_str()
            .filter(|s| valid_identifier(s))
            .ok_or(ExecutionError::Configuration)?;
        let table_sql = format!(
            "{}.{}",
            quote(schema).map_err(|_| ExecutionError::Configuration)?,
            quote(table).map_err(|_| ExecutionError::Configuration)?
        );
        // The columns the pipeline lists for the stream: the snapshot and the changed rows select
        // only them, and what a change read returns beyond them is dropped.
        let selected_columns = runnel_core::sources::columns::from_plan(query)?;
        let snapshot_select = crate::source::select_sql(selected_columns.as_deref(), None)?;
        let changed_select = crate::source::select_sql(selected_columns.as_deref(), Some("t"))?;

        let committed_version = context
            .committed_cursor_states
            .get(&selected.source_index)
            .map(parse_ct_version)
            .transpose()?;

        let mut batch = Vec::with_capacity(PAGE_ROWS);
        if let Some(last_version) = committed_version {
            // Verify retention window has not expired for this table
            let fq_name = format!("{schema}.{table}");
            let min_valid = session.integer(MIN_VALID_VERSION_SQL, Some(fq_name.as_str()))?;
            if min_valid.is_some_and(|min_v| last_version < min_v) {
                return Err(ExecutionError::SourceCursorInvalid);
            }

            // Look up PK columns for joining CHANGETABLE back to base table
            let pk_cols = fetch_primary_key_columns(session, schema, table)?;
            if pk_cols.is_empty() {
                return Err(ExecutionError::Configuration);
            }
            // A deleted row is known only by its key: a list that leaves the key out cannot be read.
            if selected_columns
                .as_ref()
                .is_some_and(|listed| pk_cols.iter().any(|pk| !listed.contains(pk)))
            {
                return Err(ExecutionError::Configuration);
            }
            let join_clause = pk_cols
                .iter()
                .map(|c| {
                    let q = quote(c).map_err(|_| ExecutionError::Configuration)?;
                    Ok(format!("ct.{q} = t.{q}"))
                })
                .collect::<Result<Vec<_>, ExecutionError>>()?
                .join(" AND ");
            let ct_pk_select = pk_cols
                .iter()
                .map(|c| {
                    let q = quote(c).map_err(|_| ExecutionError::Configuration)?;
                    Ok(format!(
                        "ct.{q} AS {}",
                        quote(&format!("__ct_pk_{c}"))
                            .map_err(|_| ExecutionError::Configuration)?
                    ))
                })
                .collect::<Result<Vec<_>, ExecutionError>>()?
                .join(", ");

            let sql = format!(
                "SELECT ct.SYS_CHANGE_OPERATION AS __ct_op, ct.SYS_CHANGE_VERSION AS __ct_ver, \
                        {ct_pk_select}, {changed_select} \
                 FROM CHANGETABLE(CHANGES {table_sql}, @P1) AS ct \
                 LEFT JOIN {table_sql} AS t ON {join_clause} \
                 ORDER BY ct.SYS_CHANGE_VERSION ASC"
            );
            let rows = session.rows(&sql, Some(last_version))?;
            let now_iso = context.clock.now().to_rfc3339();
            for row in rows {
                if records_used >= context.limits.records {
                    return Err(ExecutionError::Budget);
                }
                let mut val = row;
                if let Some(obj) = val.as_object_mut() {
                    let raw_op = obj
                        .remove("__ct_op")
                        .and_then(|v| v.as_str().map(str::to_owned))
                        .unwrap_or_default();
                    let ver = obj
                        .remove("__ct_ver")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(current_version);
                    let op = match raw_op.trim() {
                        "I" => "c",
                        "U" => "u",
                        "D" => "d",
                        _ => "u",
                    };
                    for pk in &pk_cols {
                        if let Some(pk_val) = obj.remove(&format!("__ct_pk_{pk}"))
                            && obj.get(pk).is_none_or(Value::is_null)
                        {
                            obj.insert(pk.clone(), pk_val);
                        }
                    }
                    if let Some(listed) = &selected_columns {
                        runnel_core::sources::columns::retain_record(obj, listed);
                    }
                    obj.insert(CDC_OP_COLUMN.to_owned(), json!(op));
                    obj.insert(CDC_CURSOR_COLUMN.to_owned(), json!(ver.to_string()));
                    obj.insert(
                        CDC_DELETED_AT_COLUMN.to_owned(),
                        if op == "d" {
                            Value::String(now_iso.clone())
                        } else {
                            Value::Null
                        },
                    );
                }
                let rec_bytes = serde_json::to_vec(&val)
                    .map_err(|_| ExecutionError::Response)?
                    .len();
                if total_bytes.saturating_add(rec_bytes) > context.limits.total_bytes {
                    return Err(ExecutionError::Budget);
                }
                records_used += 1;
                total_bytes += rec_bytes;
                context.observe_cdc(val[CDC_OP_COLUMN].as_str(), || None);
                batch.push(val);
                if batch.len() >= PAGE_ROWS {
                    if pages_used >= context.limits.pages {
                        return Err(ExecutionError::Budget);
                    }
                    let emitted = batch.len();
                    context
                        .sink
                        .owned_page(selected.source_index, std::mem::take(&mut batch))?;
                    outcome.report.records += emitted;
                    outcome.report.pages += 1;
                    pages_used += 1;
                }
            }
        } else {
            // Initial full snapshot pinned to current_version
            let sql = format!("SELECT {snapshot_select} FROM {table_sql}");
            let rows = session.rows(&sql, None)?;
            for row in rows {
                if records_used >= context.limits.records {
                    return Err(ExecutionError::Budget);
                }
                let mut val = row;
                if let Some(obj) = val.as_object_mut() {
                    obj.insert(CDC_OP_COLUMN.to_owned(), json!("r"));
                    obj.insert(
                        CDC_CURSOR_COLUMN.to_owned(),
                        json!(current_version.to_string()),
                    );
                    obj.insert(CDC_DELETED_AT_COLUMN.to_owned(), Value::Null);
                }
                let rec_bytes = serde_json::to_vec(&val)
                    .map_err(|_| ExecutionError::Response)?
                    .len();
                if total_bytes.saturating_add(rec_bytes) > context.limits.total_bytes {
                    return Err(ExecutionError::Budget);
                }
                records_used += 1;
                total_bytes += rec_bytes;
                context.observe_cdc(val[CDC_OP_COLUMN].as_str(), || None);
                batch.push(val);
                if batch.len() >= PAGE_ROWS {
                    if pages_used >= context.limits.pages {
                        return Err(ExecutionError::Budget);
                    }
                    let emitted = batch.len();
                    context
                        .sink
                        .owned_page(selected.source_index, std::mem::take(&mut batch))?;
                    outcome.report.records += emitted;
                    outcome.report.pages += 1;
                    pages_used += 1;
                }
            }
        }

        if !batch.is_empty() {
            if pages_used >= context.limits.pages {
                return Err(ExecutionError::Budget);
            }
            let emitted = batch.len();
            context.sink.owned_page(selected.source_index, batch)?;
            outcome.report.records += emitted;
            outcome.report.pages += 1;
            pages_used += 1;
        }
        let token = json!({
            "mode": "cdc",
            "version": current_version,
        });
        outcome.set_cursor_candidate(
            selected.source_index,
            CursorStateKind::SyncToken,
            json!({ "state_type": "sync_token", "token": token.to_string() }),
        )?;
    }

    Ok(())
}

const PRIMARY_KEY_SQL: &str = "SELECT kcu.COLUMN_NAME \
     FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc \
     JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu \
       ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME \
      AND tc.TABLE_SCHEMA = kcu.TABLE_SCHEMA \
     WHERE tc.CONSTRAINT_TYPE = 'PRIMARY KEY' \
       AND kcu.TABLE_SCHEMA = @P1 \
       AND kcu.TABLE_NAME = @P2 \
     ORDER BY kcu.ORDINAL_POSITION";

fn fetch_primary_key_columns(
    session: &mut dyn TrackingSession,
    schema: &str,
    table: &str,
) -> Result<Vec<String>, ExecutionError> {
    session.names(PRIMARY_KEY_SQL, schema, table)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{DateTime, Utc};
    use runnel_core::commit::SourceSyncMode;
    use runnel_core::execution::{
        Clock, HttpPort, HttpRequest, HttpResponse, Limits, Mode, RecordSink, SecretPort,
        SecretValue, SelectedStreamDescriptor,
    };
    use std::time::Duration;

    /// Records every statement in order and answers from fixed values.
    struct FakeSession {
        statements: Vec<String>,
        snapshot_state: Option<i64>,
        current_version: i64,
        min_valid_version: i64,
        changes: Vec<Value>,
        table: Vec<Value>,
    }

    impl FakeSession {
        fn new() -> Self {
            Self {
                statements: Vec::new(),
                snapshot_state: Some(1),
                current_version: 9,
                min_valid_version: 3,
                changes: vec![json!({
                    "__ct_op": "I", "__ct_ver": 7, "__ct_pk_id": 4, "id": 4, "name": "Dora"
                })],
                table: vec![json!({ "id": 1, "name": "Alice" })],
            }
        }
    }

    impl TrackingSession for FakeSession {
        fn execute(&mut self, statement: &str) -> Result<(), ExecutionError> {
            self.statements.push(statement.to_owned());
            Ok(())
        }
        fn integer(
            &mut self,
            statement: &str,
            text: Option<&str>,
        ) -> Result<Option<i64>, ExecutionError> {
            self.statements.push(match text {
                Some(text) => format!("{statement} -- {text}"),
                None => statement.to_owned(),
            });
            Ok(match statement {
                SNAPSHOT_STATE_SQL => self.snapshot_state,
                CURRENT_VERSION_SQL => Some(self.current_version),
                MIN_VALID_VERSION_SQL => Some(self.min_valid_version),
                other => panic!("unexpected integer statement: {other}"),
            })
        }
        fn names(
            &mut self,
            statement: &str,
            first: &str,
            second: &str,
        ) -> Result<Vec<String>, ExecutionError> {
            assert_eq!(statement, PRIMARY_KEY_SQL);
            self.statements
                .push(format!("primary key of {first}.{second}"));
            Ok(vec!["id".to_owned()])
        }
        fn rows(
            &mut self,
            statement: &str,
            version: Option<i64>,
        ) -> Result<Vec<Value>, ExecutionError> {
            match version {
                Some(version) => {
                    assert!(statement.contains("CHANGETABLE(CHANGES [dbo].[orders], @P1)"));
                    self.statements.push(format!("changes since {version}"));
                    Ok(self.changes.clone())
                }
                None => {
                    self.statements.push(statement.to_owned());
                    Ok(self.table.clone())
                }
            }
        }
    }

    struct FixedClock;
    impl Clock for FixedClock {
        fn now(&self) -> DateTime<Utc> {
            DateTime::parse_from_rfc3339("2026-06-01T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc)
        }
        fn elapsed(&self) -> Duration {
            Duration::ZERO
        }
        fn sleep(&mut self, _: Duration) {}
    }
    struct NoHttp;
    impl HttpPort for NoHttp {
        fn send(
            &mut self,
            _: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            Err(ExecutionError::Http)
        }
    }
    struct NoSecret;
    impl SecretPort for NoSecret {
        fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
            Err(ExecutionError::Secret)
        }
    }
    #[derive(Default)]
    struct CollectSink(Vec<Value>);
    impl RecordSink for CollectSink {
        fn page(&mut self, _: usize, records: &[Value]) -> Result<(), ExecutionError> {
            self.0.extend(records.iter().cloned());
            Ok(())
        }
        fn owned_page(&mut self, _: usize, records: Vec<Value>) -> Result<(), ExecutionError> {
            self.0.extend(records);
            Ok(())
        }
    }

    fn run(
        session: &mut FakeSession,
        committed: Option<i64>,
    ) -> (Result<(), ExecutionError>, ExecutionOutcome, Vec<Value>) {
        let config = Map::new();
        let secret_references = BTreeMap::new();
        let pins = BTreeMap::new();
        let limits = Limits::default();
        let plan = vec![json!({ "schema": "dbo", "table": "orders" })];
        let mut sink = CollectSink::default();
        let mut outcome = ExecutionOutcome::new();
        let committed_cursor_states = committed
            .map(|version| {
                let token = json!({ "mode": "cdc", "version": version }).to_string();
                BTreeMap::from([(0, json!({ "state_type": "sync_token", "token": token }))])
            })
            .unwrap_or_default();
        let mut context = SourceRunContext {
            config: &config,
            secret_references: &secret_references,
            selected_streams: vec![SelectedStreamDescriptor {
                source_index: 0,
                stream_key: "[\"dbo\",\"orders\"]".to_owned(),
                source_mode: SourceSyncMode::Incremental,
                primary_key_paths: vec![vec!["id".into()]],
                cursor_field: Some(CDC_CURSOR_COLUMN.into()),
            }],
            adapter_plan: None,
            committed_cursor_states,
            limits: &limits,
            mode: Mode::Extract,
            allow_incremental: true,
            pins: &pins,
            http: &mut NoHttp,
            secrets: &mut NoSecret,
            clock: &mut FixedClock,
            sink: &mut sink,
            lease_supervisor: None,
            cancellation: None,
        };
        let result = execute_cdc(session, &mut context, &plan, &mut outcome);
        (result, outcome, sink.0)
    }

    #[test]
    fn change_read_validates_reads_version_and_reads_changes_in_one_snapshot_transaction() {
        let mut session = FakeSession::new();
        let (result, outcome, records) = run(&mut session, Some(5));
        result.expect("change read");
        assert_eq!(
            session.statements,
            vec![
                SNAPSHOT_STATE_SQL.to_owned(),
                "SET TRANSACTION ISOLATION LEVEL SNAPSHOT".to_owned(),
                "BEGIN TRANSACTION".to_owned(),
                "SELECT CHANGE_TRACKING_CURRENT_VERSION()".to_owned(),
                "SELECT CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID(@P1)) -- dbo.orders".to_owned(),
                "primary key of dbo.orders".to_owned(),
                "changes since 5".to_owned(),
                "COMMIT TRANSACTION".to_owned(),
            ]
        );
        assert_eq!(records.len(), 1);
        assert_eq!(records[0]["_runnel_cdc_op"], json!("c"));
        assert_eq!(records[0][CDC_CURSOR_COLUMN], json!("7"));
        let token = outcome.next_cursor_states[&0]["token"].as_str().unwrap();
        assert_eq!(parse_ct_version(&json!(token)).unwrap(), 9);
    }

    #[test]
    fn initial_read_takes_version_and_rows_in_one_snapshot_transaction() {
        let mut session = FakeSession::new();
        let (result, outcome, records) = run(&mut session, None);
        result.expect("initial read");
        assert_eq!(
            session.statements,
            vec![
                SNAPSHOT_STATE_SQL.to_owned(),
                "SET TRANSACTION ISOLATION LEVEL SNAPSHOT".to_owned(),
                "BEGIN TRANSACTION".to_owned(),
                "SELECT CHANGE_TRACKING_CURRENT_VERSION()".to_owned(),
                "SELECT * FROM [dbo].[orders]".to_owned(),
                "COMMIT TRANSACTION".to_owned(),
            ]
        );
        assert_eq!(records[0]["_runnel_cdc_op"], json!("r"));
        assert_eq!(records[0][CDC_CURSOR_COLUMN], json!("9"));
        assert!(outcome.next_cursor_states.contains_key(&0));
    }

    #[test]
    fn capture_is_refused_before_any_read_when_snapshot_isolation_is_off() {
        for state in [Some(0), Some(2), None] {
            let mut session = FakeSession::new();
            session.snapshot_state = state;
            let (result, outcome, records) = run(&mut session, Some(5));
            assert!(matches!(result, Err(ExecutionError::Configuration)));
            assert_eq!(session.statements, vec![SNAPSHOT_STATE_SQL.to_owned()]);
            assert!(records.is_empty());
            assert!(outcome.next_cursor_states.is_empty());
        }
    }

    #[test]
    fn expired_cursor_rolls_back_and_proposes_no_version() {
        let mut session = FakeSession::new();
        session.min_valid_version = 6;
        let (result, outcome, records) = run(&mut session, Some(5));
        assert!(matches!(result, Err(ExecutionError::SourceCursorInvalid)));
        assert_eq!(
            session.statements.last().map(String::as_str),
            Some("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION")
        );
        assert!(
            !session
                .statements
                .iter()
                .any(|s| s.starts_with("changes since"))
        );
        assert!(records.is_empty());
        assert!(outcome.next_cursor_states.is_empty());
    }
}
