//! Dynamic catalog discovery and native MySQL Binlog CDC (`kind: mysql`).
//!
//! - Dynamic catalog discovery inspects `information_schema` tables, columns, and
//!   primary-key constraints so a MySQL source never requires pre-fixed tables.
//! - Native CDC opens a consistent repeatable-read snapshot and reads the binlog
//!   `(file, pos)` while a global read lock holds writers back, so the coordinate
//!   and the snapshot describe the same point. It then streams row-level
//!   `WriteRows`, `UpdateRows`, and `DeleteRows` binlog events via `COM_BINLOG_DUMP`
//!   (`BINLOG_DUMP_NON_BLOCK`) using `mysql_async::BinlogStream`.
//! - Capture needs full row images and full JSON values. The server settings are
//!   checked before any read, and the decoder refuses an event that still omits a
//!   column or carries a partial JSON update instead of writing a null.

use std::collections::{BTreeMap, BTreeSet};

use base64::Engine;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use futures_util::StreamExt;
use mysql_async::binlog::events::{EventData, RowsEventData};
use mysql_async::binlog::row::BinlogRow;
use mysql_async::binlog::value::BinlogValue;
use mysql_async::prelude::Queryable;
use mysql_async::{BinlogStreamRequest, Conn, Opts, Row, Value as MysqlValue};
use runnel_core::commit::CursorStateKind;
use runnel_core::execution::{DiscoveredStream, ExecutionError, ExecutionOutcome, SyncMode};
use runnel_core::output_contract::{CDC_CURSOR_COLUMN, CDC_DELETED_AT_COLUMN, CDC_OP_COLUMN};
use runnel_core::postgres_contract::valid_identifier;
use runnel_core::sources::{
    SelectedSourceStream, SourceCursorKind, SourceDocumentPlan, SourceRunContext,
    SourceStreamDefinition,
};
use serde_json::{Map, Value, json};

use crate::source::{mysql_type_to_json_schema, row_to_json};
use crate::sql;

const PAGE_ROWS: usize = 512;

/// Compile a MySQL source when `streams` is omitted from the source manifest.
pub(crate) fn compile_dynamic_document(
    pipeline: &Value,
    database: &str,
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
                "RNL-MYSQL-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Each selected stream must have a string name.",
            )
        })?;
        let (db, table) = match raw_name.split_once('.') {
            Some((d, t)) => (d, t),
            None => (
                entry
                    .get("namespace")
                    .and_then(Value::as_str)
                    .unwrap_or(database),
                raw_name,
            ),
        };
        if !sql::valid_identifier(db) || !valid_identifier(table) {
            return Err(runnel_core::diagnostic(
                "RNL-MYSQL-IDENTIFIER-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Database and table names must be safe MySQL identifiers.",
            ));
        }
        if !seen.insert((db.to_owned(), table.to_owned())) {
            return Err(runnel_core::diagnostic(
                "RNL-MYSQL-SELECTION-INVALID",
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
                    "RNL-MYSQL-SELECTION-INVALID",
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
                    "RNL-MYSQL-CURSOR-INVALID",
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
            namespace: Some(db.to_owned()),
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
            "database": db,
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

/// Discover all base tables, columns, and primary keys in `database`.
pub(crate) fn discover_catalog(
    runtime: &tokio::runtime::Runtime,
    conn: &mut Conn,
    database: &str,
    cdc_enabled: bool,
) -> Result<Vec<DiscoveredStream>, ExecutionError> {
    let tables: Vec<String> = runtime
        .block_on(conn.exec(
            "SELECT table_name \
             FROM information_schema.tables \
             WHERE table_schema = ? AND table_type = 'BASE TABLE' \
             ORDER BY table_name",
            (database,),
        ))
        .map_err(|_| ExecutionError::Http)?;

    let col_rows: Vec<(String, String, String, String, String)> = runtime
        .block_on(conn.exec(
            "SELECT table_name, column_name, data_type, column_type, is_nullable \
             FROM information_schema.columns \
             WHERE table_schema = ? \
             ORDER BY table_name, ordinal_position",
            (database,),
        ))
        .map_err(|_| ExecutionError::Http)?;

    let mut columns_by_table: BTreeMap<String, (Map<String, Value>, Vec<Value>)> = BTreeMap::new();
    for (table, col_name, data_type, col_type, is_nullable) in col_rows {
        let nullable = is_nullable.eq_ignore_ascii_case("YES");
        let (json_type, fmt) = mysql_type_to_json_schema(&data_type, &col_type);
        let mut prop = Map::new();
        if nullable {
            prop.insert("type".to_owned(), json!([json_type, "null"]));
        } else {
            prop.insert("type".to_owned(), json!(json_type));
        }
        if let Some(f) = fmt {
            prop.insert("format".to_owned(), json!(f));
        }
        let entry = columns_by_table.entry(table).or_default();
        if !nullable {
            entry.1.push(Value::String(col_name.clone()));
        }
        entry.0.insert(col_name, Value::Object(prop));
    }

    let pk_rows: Vec<(String, String)> = runtime
        .block_on(conn.exec(
            "SELECT table_name, column_name \
             FROM information_schema.key_column_usage \
             WHERE table_schema = ? AND constraint_name = 'PRIMARY' \
             ORDER BY table_name, ordinal_position",
            (database,),
        ))
        .map_err(|_| ExecutionError::Http)?;
    let mut pks_by_table: BTreeMap<String, Vec<Vec<String>>> = BTreeMap::new();
    for (table, col) in pk_rows {
        pks_by_table.entry(table).or_default().push(vec![col]);
    }

    let mut streams = Vec::with_capacity(tables.len());
    for table in tables {
        let (props, required) = columns_by_table.remove(&table).unwrap_or_default();
        let mut json_schema = json!({
            "type": "object",
            "properties": props,
            "additionalProperties": false,
        });
        if !required.is_empty() {
            json_schema["required"] = Value::Array(required);
        }
        let primary_key = pks_by_table.remove(&table).unwrap_or_default();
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
            namespace: Some(database.to_owned()),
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

#[derive(Clone, Debug)]
struct BinlogCoord {
    file: String,
    pos: u64,
}

fn parse_binlog_coord(state: &Value) -> Result<BinlogCoord, ExecutionError> {
    let token_str = state
        .get("token")
        .and_then(Value::as_str)
        .or_else(|| state.as_str())
        .ok_or(ExecutionError::SourceCursorInvalid)?;
    let parsed: Value =
        serde_json::from_str(token_str).map_err(|_| ExecutionError::SourceCursorInvalid)?;
    let file = parsed
        .get("file")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or(ExecutionError::SourceCursorInvalid)?
        .to_owned();
    let pos = parsed
        .get("pos")
        .and_then(Value::as_u64)
        .ok_or(ExecutionError::SourceCursorInvalid)?;
    Ok(BinlogCoord { file, pos })
}

/// The statements snapshot and preflight send, behind a seam a test can record.
pub(crate) trait CaptureSession {
    /// Run a statement that returns nothing.
    fn execute(&mut self, statement: &str) -> Result<(), ExecutionError>;
    /// Read every row with each cell as text.
    fn text_rows(&mut self, statement: &str) -> Result<Vec<Vec<Option<String>>>, ExecutionError>;
    /// Read every row as a JSON object.
    fn rows(&mut self, statement: &str) -> Result<Vec<Value>, ExecutionError>;
}

pub(crate) struct ConnSession<'a> {
    pub(crate) runtime: &'a tokio::runtime::Runtime,
    pub(crate) conn: &'a mut Conn,
}

/// The server error codes that say the account lacks a privilege the statement needs:
/// `ER_DBACCESS_DENIED_ERROR`, `ER_ACCESS_DENIED_ERROR`, `ER_TABLEACCESS_DENIED_ERROR`,
/// `ER_COLUMNACCESS_DENIED_ERROR` and `ER_SPECIFIC_ACCESS_DENIED_ERROR`.
const DENIED_CODES: [u16; 5] = [1044, 1045, 1142, 1143, 1227];

/// A refusal by the server for a missing privilege is a configuration error the operator can
/// fix, not a transient transport failure that a retry could cure.
fn classify(error: &mysql_async::Error) -> ExecutionError {
    match error {
        mysql_async::Error::Server(server) if DENIED_CODES.contains(&server.code) => {
            ExecutionError::Configuration
        }
        _ => ExecutionError::Http,
    }
}

impl CaptureSession for ConnSession<'_> {
    fn execute(&mut self, statement: &str) -> Result<(), ExecutionError> {
        self.runtime
            .block_on(self.conn.query_drop(statement))
            .map_err(|error| classify(&error))
    }

    fn text_rows(&mut self, statement: &str) -> Result<Vec<Vec<Option<String>>>, ExecutionError> {
        let rows: Vec<Row> = self
            .runtime
            .block_on(self.conn.query(statement))
            .map_err(|error| classify(&error))?;
        rows.iter()
            .map(|row| {
                (0..row.len())
                    .map(|index| {
                        row.get_opt::<Option<String>, _>(index)
                            .ok_or(ExecutionError::Response)?
                            .map_err(|_| ExecutionError::Response)
                    })
                    .collect()
            })
            .collect()
    }

    fn rows(&mut self, statement: &str) -> Result<Vec<Value>, ExecutionError> {
        let rows: Vec<Row> = self
            .runtime
            .block_on(self.conn.query(statement))
            .map_err(|error| classify(&error))?;
        Ok(rows.iter().map(row_to_json).collect())
    }
}

pub(crate) const ROW_IMAGE_SETTINGS_SQL: &str = "SHOW GLOBAL VARIABLES WHERE Variable_name IN \
     ('log_bin', 'binlog_format', 'binlog_row_image', 'binlog_row_value_options')";
const GRANTS_SQL: &str = "SHOW GRANTS FOR CURRENT_USER()";
const LOCK_SQL: &str = "FLUSH TABLES WITH READ LOCK";
const UNLOCK_SQL: &str = "UNLOCK TABLES";
const REPEATABLE_READ_SQL: &str = "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ";
const START_SNAPSHOT_SQL: &str = "START TRANSACTION WITH CONSISTENT SNAPSHOT";
const BINLOG_STATUS_SQL: &str = "SHOW BINARY LOG STATUS";
const PRE_8_4_BINLOG_STATUS_SQL: &str = "SHOW MASTER STATUS";

/// Refuse binlog capture unless the server writes full row images and full JSON values.
///
/// A minimal or no-blob row image leaves columns out of an event, and partial JSON updates
/// replace a JSON value with a diff. Neither can be told apart from a real null once it is a
/// record, so capture is refused as a configuration error before any read. A server that has no
/// `binlog_row_value_options` setting cannot write partial JSON updates and passes.
pub(crate) fn require_full_row_images(
    session: &mut dyn CaptureSession,
) -> Result<(), ExecutionError> {
    let mut settings = BTreeMap::new();
    for row in session.text_rows(ROW_IMAGE_SETTINGS_SQL)? {
        let mut cells = row.into_iter();
        if let (Some(Some(name)), Some(value)) = (cells.next(), cells.next()) {
            settings.insert(name.to_ascii_lowercase(), value.unwrap_or_default());
        }
    }
    let is = |name: &str, expected: &str| {
        settings
            .get(name)
            .is_some_and(|value| value.trim().eq_ignore_ascii_case(expected))
    };
    let full_json = settings
        .get("binlog_row_value_options")
        .is_none_or(|value| value.trim().is_empty());
    if (is("log_bin", "ON") || is("log_bin", "1"))
        && is("binlog_format", "ROW")
        && is("binlog_row_image", "FULL")
        && full_json
    {
        Ok(())
    } else {
        Err(ExecutionError::Configuration)
    }
}

/// The text of a string literal for a statement that cannot bind parameters.
fn text_literal(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "''"))
}

/// Refuse a table whose storage engine takes no consistent snapshot.
///
/// `START TRANSACTION WITH CONSISTENT SNAPSHOT` gives a snapshot only to InnoDB. On another
/// engine (MyISAM, for one) the rows read after the barrier is released include writes that the
/// binlog also carries after the coordinate, so a record would be read twice. A table that is
/// absent is refused the same way: it has no engine to vouch for it.
pub(crate) fn require_snapshot_engine(
    session: &mut dyn CaptureSession,
    database: &str,
    table: &str,
) -> Result<(), ExecutionError> {
    let rows = session.text_rows(&format!(
        "SELECT engine FROM information_schema.tables WHERE table_schema = {} AND table_name = {}",
        text_literal(database),
        text_literal(table)
    ))?;
    let engine = rows
        .into_iter()
        .next()
        .and_then(|row| row.into_iter().next().flatten());
    match engine {
        Some(engine) if engine.eq_ignore_ascii_case("InnoDB") => Ok(()),
        _ => Err(ExecutionError::Configuration),
    }
}

/// Refuse an account that cannot take the global read lock the snapshot needs.
///
/// The lock needs `RELOAD` (or `FLUSH_TABLES` on 8.0 and later) at the global level. The check
/// reads `SHOW GRANTS` and looks for `ALL PRIVILEGES` or one of the two on `*.*`. A grant to a
/// role is not expanded: when the account holds a role and no direct global grant, the check
/// cannot tell and lets the extraction decide, where the same refusal is classified as a
/// configuration error.
pub(crate) fn require_snapshot_privilege(
    session: &mut dyn CaptureSession,
) -> Result<(), ExecutionError> {
    let mut holds_role = false;
    for row in session.text_rows(GRANTS_SQL)? {
        let Some(grant) = row.into_iter().next().flatten() else {
            continue;
        };
        let upper = grant.to_ascii_uppercase();
        let Some((privileges, _)) = upper.split_once(" ON ") else {
            holds_role = holds_role || upper.starts_with("GRANT ");
            continue;
        };
        if upper.contains(" ON *.* ")
            && (privileges.contains("ALL PRIVILEGES")
                || privileges.contains("RELOAD")
                || privileges.contains("FLUSH_TABLES"))
        {
            return Ok(());
        }
    }
    if holds_role {
        Ok(())
    } else {
        Err(ExecutionError::Configuration)
    }
}

fn read_binlog_status(session: &mut dyn CaptureSession) -> Result<BinlogCoord, ExecutionError> {
    // MySQL 8.4+ uses SHOW BINARY LOG STATUS; older MySQL 8.0 / 5.7 uses SHOW MASTER STATUS.
    let rows = session
        .text_rows(BINLOG_STATUS_SQL)
        .or_else(|_| session.text_rows(PRE_8_4_BINLOG_STATUS_SQL))?;
    let row = rows
        .into_iter()
        .next()
        .ok_or(ExecutionError::Configuration)?;
    let mut cells = row.into_iter();
    let file = cells
        .next()
        .flatten()
        .filter(|file| !file.is_empty())
        .ok_or(ExecutionError::Response)?;
    let pos = cells
        .next()
        .flatten()
        .and_then(|pos| pos.parse::<u64>().ok())
        .ok_or(ExecutionError::Response)?;
    Ok(BinlogCoord { file, pos })
}

/// Read one table as a consistent snapshot together with the binlog coordinate it ends at.
///
/// The global read lock is the write barrier: no commit can land between the moment the
/// snapshot is established and the moment the coordinate is read, so every change is either in
/// the snapshot or after the coordinate. The lock is released as soon as both exist, before the
/// table is read; the open transaction keeps the snapshot. This is the statement order the
/// vendor's own dump tool uses for a consistent dump with a coordinate. The account needs the
/// privilege to take the global read lock (`RELOAD` or `FLUSH_TABLES`).
fn snapshot_table(
    session: &mut dyn CaptureSession,
    table_sql: &str,
    select_list: &str,
) -> Result<(BinlogCoord, Vec<Value>), ExecutionError> {
    session.execute(LOCK_SQL)?;
    let opened = open_snapshot(session);
    // Always release the barrier, also when establishing the snapshot failed.
    let unlocked = session.execute(UNLOCK_SQL);
    let read = opened.and_then(|coord| {
        unlocked?;
        let rows = session.rows(&format!("SELECT {select_list} FROM {table_sql}"))?;
        Ok((coord, rows))
    });
    // The snapshot transaction ends in every case: the rows are read, or a failure must not leave
    // it open on the connection.
    let ended = session.execute(if read.is_ok() { "COMMIT" } else { "ROLLBACK" });
    let result = read?;
    let _ = ended;
    Ok(result)
}

fn open_snapshot(session: &mut dyn CaptureSession) -> Result<BinlogCoord, ExecutionError> {
    session.execute(REPEATABLE_READ_SQL)?;
    session.execute(START_SNAPSHOT_SQL)?;
    read_binlog_status(session)
}

fn load_column_metadata(
    runtime: &tokio::runtime::Runtime,
    conn: &mut Conn,
    database: &str,
    table: &str,
) -> Result<Vec<(String, String)>, ExecutionError> {
    runtime
        .block_on(conn.exec(
            "SELECT column_name, column_type \
             FROM information_schema.columns \
             WHERE table_schema = ? AND table_name = ? \
             ORDER BY ordinal_position",
            (database, table),
        ))
        .map_err(|_| ExecutionError::Http)
}

/// Execute native MySQL Binlog CDC across selected streams.
pub(crate) fn execute_cdc(
    runtime: &tokio::runtime::Runtime,
    opts: Opts,
    conn: &mut Conn,
    context: &mut SourceRunContext<'_>,
    plan: &[Value],
    server_id: u32,
    outcome: &mut ExecutionOutcome,
) -> Result<(), ExecutionError> {
    let _cdc = runnel_core::sources::CdcRead::start();
    require_full_row_images(&mut ConnSession { runtime, conn })?;

    let mut records_used = 0usize;
    let mut pages_used = 0usize;
    let mut total_bytes = 0usize;
    let selected_streams = context.selected_streams.clone();

    for selected in selected_streams {
        let query = plan
            .get(selected.source_index)
            .ok_or(ExecutionError::Configuration)?;
        let database = query["database"]
            .as_str()
            .filter(|s| sql::valid_identifier(s))
            .ok_or(ExecutionError::Configuration)?;
        let table = query["table"]
            .as_str()
            .filter(|s| valid_identifier(s))
            .ok_or(ExecutionError::Configuration)?;

        // The columns the pipeline lists for the stream. The snapshot selects only them; a binlog
        // row image carries every column, so the others are dropped after decoding.
        let selected_columns = runnel_core::sources::columns::from_plan(query)?;
        let select_list =
            runnel_core::sources::columns::select_list(selected_columns.as_deref(), &sql::quote);
        let committed = context
            .committed_cursor_states
            .get(&selected.source_index)
            .map(parse_binlog_coord)
            .transpose()?;

        if let Some(start) = committed {
            let columns = load_column_metadata(runtime, conn, database, table)?;
            let mut cur_file = start.file.clone();
            let mut cur_pos = start.pos;
            let mut batch = Vec::with_capacity(PAGE_ROWS);

            let stream_conn = runtime
                .block_on(Conn::new(opts.clone()))
                .map_err(|_| ExecutionError::Http)?;
            let request = BinlogStreamRequest::new(server_id)
                .with_filename(start.file.as_bytes())
                .with_pos(start.pos)
                .with_non_blocking();
            let mut binlog_stream = runtime
                .block_on(stream_conn.get_binlog_stream(request))
                .map_err(|_| ExecutionError::Http)?;

            while let Some(item) = runtime.block_on(binlog_stream.next()) {
                let event = item.map_err(|_| ExecutionError::Http)?;
                let next_pos = u64::from(event.header().log_pos());
                let event_ts = event.header().timestamp();
                let Ok(Some(data)) = event.read_data() else {
                    if next_pos > 0 {
                        cur_pos = next_pos;
                    }
                    continue;
                };
                match data {
                    EventData::RotateEvent(rot) => {
                        let name = rot.name().into_owned();
                        if !name.is_empty() {
                            cur_file = name;
                            cur_pos = rot.position();
                        }
                    }
                    EventData::RowsEvent(re) => {
                        if next_pos > 0 {
                            cur_pos = next_pos;
                        }
                        let Some(tme) = binlog_stream.get_tme(re.table_id()) else {
                            continue;
                        };
                        if tme.database_name() != database || tme.table_name() != table {
                            continue;
                        }
                        let op = match &re {
                            RowsEventData::WriteRowsEvent(_)
                            | RowsEventData::WriteRowsEventV1(_) => "c",
                            RowsEventData::UpdateRowsEvent(_)
                            | RowsEventData::UpdateRowsEventV1(_)
                            | RowsEventData::PartialUpdateRowsEvent(_) => "u",
                            RowsEventData::DeleteRowsEvent(_)
                            | RowsEventData::DeleteRowsEventV1(_) => "d",
                        };
                        let cursor_str = format!("{cur_file}:{cur_pos}");
                        let deleted_at = if op == "d" {
                            DateTime::<Utc>::from_timestamp(i64::from(event_ts), 0)
                                .map(|dt| Value::String(dt.to_rfc3339()))
                                .unwrap_or(Value::Null)
                        } else {
                            Value::Null
                        };
                        for pair in re.rows(tme) {
                            let (before, after) = pair.map_err(|_| ExecutionError::Response)?;
                            let row_img = match op {
                                "d" => before,
                                _ => after.or(before),
                            };
                            let Some(row_img) = row_img else {
                                continue;
                            };
                            if records_used >= context.limits.records {
                                return Err(ExecutionError::Budget);
                            }
                            let mut obj = binlog_row_to_map(row_img, &columns)?;
                            if let Some(listed) = &selected_columns {
                                runnel_core::sources::columns::retain_record(&mut obj, listed);
                            }
                            obj.insert(CDC_OP_COLUMN.to_owned(), json!(op));
                            obj.insert(CDC_CURSOR_COLUMN.to_owned(), json!(cursor_str));
                            obj.insert(CDC_DELETED_AT_COLUMN.to_owned(), deleted_at.clone());
                            let record = Value::Object(obj);
                            let rec_bytes = serde_json::to_vec(&record)
                                .map_err(|_| ExecutionError::Response)?
                                .len();
                            if total_bytes.saturating_add(rec_bytes) > context.limits.total_bytes {
                                return Err(ExecutionError::Budget);
                            }
                            records_used += 1;
                            total_bytes += rec_bytes;
                            context.observe_cdc(Some(op), || {
                                DateTime::<Utc>::from_timestamp(i64::from(event_ts), 0)
                            });
                            batch.push(record);
                            if batch.len() >= PAGE_ROWS {
                                if pages_used >= context.limits.pages {
                                    return Err(ExecutionError::Budget);
                                }
                                let emitted = batch.len();
                                context.sink.owned_page(
                                    selected.source_index,
                                    std::mem::take(&mut batch),
                                )?;
                                outcome.report.records += emitted;
                                outcome.report.pages += 1;
                                pages_used += 1;
                            }
                        }
                    }
                    _ => {
                        if next_pos > 0 {
                            cur_pos = next_pos;
                        }
                    }
                }
            }
            let _ = runtime.block_on(binlog_stream.close());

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
                "file": cur_file,
                "pos": cur_pos,
            });
            outcome.set_cursor_candidate(
                selected.source_index,
                CursorStateKind::SyncToken,
                json!({ "state_type": "sync_token", "token": token.to_string() }),
            )?;
        } else {
            // Consistent initial snapshot with its binlog coordinate, taken under one barrier.
            let table_sql = format!("{}.{}", sql::quote(database), sql::quote(table));
            let mut session = ConnSession { runtime, conn };
            require_snapshot_engine(&mut session, database, table)?;
            let (coord, rows) = snapshot_table(&mut session, &table_sql, &select_list)?;
            let cursor_str = format!("{}:{}", coord.file, coord.pos);

            let mut batch = Vec::with_capacity(PAGE_ROWS);
            for row in rows {
                if records_used >= context.limits.records {
                    return Err(ExecutionError::Budget);
                }
                let mut val = row;
                if let Some(obj) = val.as_object_mut() {
                    obj.insert(CDC_OP_COLUMN.to_owned(), json!("r"));
                    obj.insert(CDC_CURSOR_COLUMN.to_owned(), json!(cursor_str));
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
                "file": coord.file,
                "pos": coord.pos,
            });
            outcome.set_cursor_candidate(
                selected.source_index,
                CursorStateKind::SyncToken,
                json!({ "state_type": "sync_token", "token": token.to_string() }),
            )?;
        }
    }

    Ok(())
}

/// Build a record from one binlog row image, refusing an image that is not complete.
///
/// A column the event left out of its image (a minimal or no-blob row image) is not a null, and
/// a partial JSON update is not a value, so either one fails the run and the binlog position is
/// not proposed. A column the table gained after the event was written is outside the event's
/// width and stays null.
fn binlog_row_to_map(
    mut row: BinlogRow,
    columns: &[(String, String)],
) -> Result<Map<String, Value>, ExecutionError> {
    let width = row.len();
    let mut map = Map::with_capacity(columns.len());
    for (idx, (col_name, col_type)) in columns.iter().enumerate() {
        let val = match row.take(idx) {
            Some(BinlogValue::JsonDiff(_)) => return Err(ExecutionError::Response),
            Some(bv) => binlog_value_to_json(bv, col_type),
            None if idx < width => return Err(ExecutionError::Response),
            None => Value::Null,
        };
        map.insert(col_name.clone(), val);
    }
    Ok(map)
}

fn binlog_value_to_json(bv: BinlogValue<'_>, col_type: &str) -> Value {
    match bv {
        BinlogValue::Jsonb(j) => serde_json::Value::try_from(j).unwrap_or(Value::Null),
        // Refused in `binlog_row_to_map` before a value is built.
        BinlogValue::JsonDiff(_) => Value::Null,
        BinlogValue::Value(v) => match v {
            MysqlValue::NULL => Value::Null,
            MysqlValue::Int(n) => {
                if col_type.eq_ignore_ascii_case("tinyint(1)") {
                    Value::Bool(n != 0)
                } else {
                    json!(n)
                }
            }
            MysqlValue::UInt(n) => json!(n),
            MysqlValue::Float(f) => {
                serde_json::Number::from_f64(f64::from(f)).map_or(Value::Null, Value::Number)
            }
            MysqlValue::Double(f) => {
                serde_json::Number::from_f64(f).map_or(Value::Null, Value::Number)
            }
            MysqlValue::Bytes(bytes) => {
                let lower = col_type.to_ascii_lowercase();
                if lower.starts_with("decimal") || lower.starts_with("numeric") {
                    let s = String::from_utf8_lossy(&bytes);
                    s.parse::<f64>()
                        .ok()
                        .and_then(serde_json::Number::from_f64)
                        .map_or_else(|| Value::String(s.into_owned()), Value::Number)
                } else if lower.contains("blob") || lower.contains("binary") {
                    Value::String(base64::engine::general_purpose::STANDARD.encode(&bytes))
                } else {
                    Value::String(String::from_utf8_lossy(&bytes).into_owned())
                }
            }
            MysqlValue::Date(y, m, d, hh, mm, ss, us) => {
                let Some(date) = NaiveDate::from_ymd_opt(i32::from(y), u32::from(m), u32::from(d))
                else {
                    return Value::Null;
                };
                if col_type.eq_ignore_ascii_case("date") {
                    Value::String(date.format("%Y-%m-%d").to_string())
                } else if let Some(time) =
                    NaiveTime::from_hms_micro_opt(u32::from(hh), u32::from(mm), u32::from(ss), us)
                {
                    let dt = NaiveDateTime::new(date, time).and_utc();
                    Value::String(dt.to_rfc3339_opts(chrono::SecondsFormat::Micros, true))
                } else {
                    Value::String(date.format("%Y-%m-%d").to_string())
                }
            }
            MysqlValue::Time(neg, days, hh, mm, ss, us) => {
                let sign = if neg { "-" } else { "" };
                let hours = u64::from(days) * 24 + u64::from(hh);
                if us == 0 {
                    Value::String(format!("{sign}{hours:02}:{mm:02}:{ss:02}"))
                } else {
                    Value::String(format!("{sign}{hours:02}:{mm:02}:{ss:02}.{us:06}"))
                }
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use runnel_core::commit::SourceSyncMode;
    use runnel_core::execution::{
        Clock, HttpPort, HttpRequest, HttpResponse, Limits, Mode, RecordSink, SecretPort,
        SecretValue, SelectedStreamDescriptor,
    };
    use runnel_core::sources::SourceAdapter;
    use std::time::Duration;

    /// Records every statement in order and answers from fixed values.
    #[derive(Default)]
    struct FakeSession {
        statements: Vec<String>,
        settings: Vec<(&'static str, &'static str)>,
        grants: Vec<&'static str>,
        engine: Option<&'static str>,
        fail_on: Option<&'static str>,
    }

    impl FakeSession {
        fn note(&mut self, statement: &str) -> Result<(), ExecutionError> {
            self.statements.push(statement.to_owned());
            if self.fail_on == Some(statement) {
                return Err(ExecutionError::Http);
            }
            Ok(())
        }
    }

    impl CaptureSession for FakeSession {
        fn execute(&mut self, statement: &str) -> Result<(), ExecutionError> {
            self.note(statement)
        }
        fn text_rows(
            &mut self,
            statement: &str,
        ) -> Result<Vec<Vec<Option<String>>>, ExecutionError> {
            self.note(statement)?;
            Ok(match statement {
                ROW_IMAGE_SETTINGS_SQL => self
                    .settings
                    .iter()
                    .map(|(name, value)| vec![Some((*name).to_owned()), Some((*value).to_owned())])
                    .collect(),
                GRANTS_SQL => self
                    .grants
                    .iter()
                    .map(|grant| vec![Some((*grant).to_owned())])
                    .collect(),
                engine if engine.starts_with("SELECT engine FROM information_schema.tables") => {
                    self.engine
                        .map(|engine| vec![vec![Some(engine.to_owned())]])
                        .unwrap_or_default()
                }
                "SHOW BINARY LOG STATUS" | "SHOW MASTER STATUS" => {
                    vec![vec![
                        Some("binlog.000007".to_owned()),
                        Some("4242".to_owned()),
                    ]]
                }
                other => panic!("unexpected statement: {other}"),
            })
        }
        fn rows(&mut self, statement: &str) -> Result<Vec<Value>, ExecutionError> {
            self.note(statement)?;
            Ok(vec![json!({ "id": 1 })])
        }
    }

    #[test]
    fn snapshot_and_coordinate_are_taken_under_one_write_barrier() {
        let mut session = FakeSession::default();
        let (coord, rows) = snapshot_table(&mut session, "`app`.`orders`", "*").expect("snapshot");
        assert_eq!(
            session.statements,
            vec![
                "FLUSH TABLES WITH READ LOCK",
                "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
                "START TRANSACTION WITH CONSISTENT SNAPSHOT",
                "SHOW BINARY LOG STATUS",
                "UNLOCK TABLES",
                "SELECT * FROM `app`.`orders`",
                "COMMIT",
            ]
        );
        assert_eq!((coord.file.as_str(), coord.pos), ("binlog.000007", 4242));
        assert_eq!(rows, vec![json!({ "id": 1 })]);
    }

    #[test]
    fn snapshot_falls_back_to_the_pre_8_4_status_statement_inside_the_barrier() {
        let mut session = FakeSession {
            fail_on: Some("SHOW BINARY LOG STATUS"),
            ..FakeSession::default()
        };
        snapshot_table(&mut session, "`app`.`orders`", "*").expect("snapshot");
        assert_eq!(
            session.statements[3..6],
            [
                "SHOW BINARY LOG STATUS",
                "SHOW MASTER STATUS",
                "UNLOCK TABLES"
            ]
        );
    }

    #[test]
    fn write_barrier_is_released_when_the_snapshot_cannot_be_established() {
        let mut session = FakeSession {
            fail_on: Some("START TRANSACTION WITH CONSISTENT SNAPSHOT"),
            ..FakeSession::default()
        };
        assert!(snapshot_table(&mut session, "`app`.`orders`", "*").is_err());
        assert_eq!(
            session.statements[session.statements.len() - 2..],
            ["UNLOCK TABLES", "ROLLBACK"]
        );
        assert!(!session.statements.iter().any(|s| s.starts_with("SELECT")));
    }

    #[test]
    fn no_transaction_stays_open_when_the_binlog_coordinate_cannot_be_read() {
        let mut session = FakeSession {
            fail_on: Some("SHOW MASTER STATUS"),
            ..FakeSession::default()
        };
        // Both status statements fail: the second one is the fallback.
        session.fail_on = Some("SHOW MASTER STATUS");
        let mut failing = FailBoth(session);
        assert!(snapshot_table(&mut failing, "`app`.`orders`", "*").is_err());
        assert_eq!(
            failing.0.statements.last().map(String::as_str),
            Some("ROLLBACK"),
            "the snapshot transaction is rolled back"
        );
    }

    /// A session whose binlog status statements both fail.
    struct FailBoth(FakeSession);

    impl CaptureSession for FailBoth {
        fn execute(&mut self, statement: &str) -> Result<(), ExecutionError> {
            self.0.execute(statement)
        }
        fn text_rows(
            &mut self,
            statement: &str,
        ) -> Result<Vec<Vec<Option<String>>>, ExecutionError> {
            if statement == "SHOW BINARY LOG STATUS" {
                self.0.statements.push(statement.to_owned());
                return Err(ExecutionError::Http);
            }
            self.0.text_rows(statement)
        }
        fn rows(&mut self, statement: &str) -> Result<Vec<Value>, ExecutionError> {
            self.0.rows(statement)
        }
    }

    #[test]
    fn a_denied_privilege_is_a_configuration_error_and_other_failures_stay_transport() {
        let denied = |code| {
            mysql_async::Error::Server(mysql_async::ServerError {
                code,
                message: "denied".into(),
                state: "42000".into(),
            })
        };
        assert!(matches!(
            classify(&denied(1227)),
            ExecutionError::Configuration
        ));
        assert!(matches!(
            classify(&denied(1044)),
            ExecutionError::Configuration
        ));
        assert!(matches!(classify(&denied(1213)), ExecutionError::Http));
    }

    #[test]
    fn the_check_refuses_an_account_without_the_global_read_lock_privilege() {
        let check = |grants: Vec<&'static str>| {
            require_snapshot_privilege(&mut FakeSession {
                grants,
                ..FakeSession::default()
            })
        };
        check(vec!["GRANT SELECT, REPLICATION CLIENT ON *.* TO `u`@`%`"]).unwrap_err();
        check(vec!["GRANT ALL PRIVILEGES ON `app`.* TO `u`@`%`"]).unwrap_err();
        check(vec!["GRANT SELECT, RELOAD ON *.* TO `u`@`%`"]).unwrap();
        check(vec!["GRANT SELECT, FLUSH_TABLES ON *.* TO `u`@`%`"]).unwrap();
        check(vec!["GRANT ALL PRIVILEGES ON *.* TO `u`@`%`"]).unwrap();
        // A role is not expanded, so the check cannot refuse on it.
        check(vec!["GRANT `reader`@`%` TO `u`@`%`"]).unwrap();
    }

    #[test]
    fn the_check_refuses_a_table_that_is_not_innodb() {
        let check = |engine: Option<&'static str>| {
            require_snapshot_engine(
                &mut FakeSession {
                    engine,
                    ..FakeSession::default()
                },
                "app",
                "orders",
            )
        };
        check(Some("InnoDB")).unwrap();
        assert!(matches!(
            check(Some("MyISAM")),
            Err(ExecutionError::Configuration)
        ));
        assert!(matches!(check(None), Err(ExecutionError::Configuration)));
    }

    #[test]
    fn no_table_is_read_when_the_write_barrier_is_refused() {
        let mut session = FakeSession {
            fail_on: Some("FLUSH TABLES WITH READ LOCK"),
            ..FakeSession::default()
        };
        assert!(snapshot_table(&mut session, "`app`.`orders`", "*").is_err());
        assert_eq!(session.statements, vec!["FLUSH TABLES WITH READ LOCK"]);
    }

    fn settings_check(settings: &[(&'static str, &'static str)]) -> Result<(), ExecutionError> {
        let mut session = FakeSession {
            settings: settings.to_vec(),
            ..FakeSession::default()
        };
        let result = require_full_row_images(&mut session);
        assert_eq!(session.statements, vec![ROW_IMAGE_SETTINGS_SQL]);
        result
    }

    #[test]
    fn preflight_requires_full_row_images_and_full_json_values() {
        let full = [
            ("log_bin", "ON"),
            ("binlog_format", "ROW"),
            ("binlog_row_image", "FULL"),
            ("binlog_row_value_options", ""),
        ];
        settings_check(&full).expect("full images pass");
        // A server without the partial JSON setting cannot write partial JSON updates.
        settings_check(&full[..3]).expect("older server passes");

        for (name, value) in [
            ("log_bin", "OFF"),
            ("binlog_format", "MIXED"),
            ("binlog_format", "STATEMENT"),
            ("binlog_row_image", "MINIMAL"),
            ("binlog_row_image", "NOBLOB"),
            ("binlog_row_value_options", "PARTIAL_JSON"),
        ] {
            let mut settings = full;
            for entry in &mut settings {
                if entry.0 == name {
                    entry.1 = value;
                }
            }
            assert!(
                matches!(
                    settings_check(&settings),
                    Err(ExecutionError::Configuration)
                ),
                "{name}={value} must be refused"
            );
        }
        assert!(matches!(
            settings_check(&[("log_bin", "ON"), ("binlog_format", "ROW")]),
            Err(ExecutionError::Configuration)
        ));
    }

    fn image(values: Vec<Option<BinlogValue<'static>>>) -> BinlogRow {
        BinlogRow::new(values, Vec::<mysql_async::Column>::new().into())
    }

    fn two_columns() -> Vec<(String, String)> {
        vec![
            ("id".to_owned(), "bigint".to_owned()),
            ("doc".to_owned(), "json".to_owned()),
        ]
    }

    #[test]
    fn decoder_keeps_a_real_null_and_refuses_a_column_missing_from_the_image() {
        let full = image(vec![
            Some(BinlogValue::Value(MysqlValue::Int(7))),
            Some(BinlogValue::Value(MysqlValue::NULL)),
        ]);
        let map = binlog_row_to_map(full, &two_columns()).expect("full image");
        assert_eq!(map["id"], json!(7));
        assert_eq!(map["doc"], Value::Null);

        let minimal = image(vec![Some(BinlogValue::Value(MysqlValue::Int(7))), None]);
        assert!(matches!(
            binlog_row_to_map(minimal, &two_columns()),
            Err(ExecutionError::Response)
        ));
    }

    #[test]
    fn decoder_refuses_a_partial_json_update() {
        let partial = image(vec![
            Some(BinlogValue::Value(MysqlValue::Int(7))),
            Some(BinlogValue::JsonDiff(Vec::new())),
        ]);
        assert!(matches!(
            binlog_row_to_map(partial, &two_columns()),
            Err(ExecutionError::Response)
        ));
    }

    #[test]
    fn decoder_leaves_a_column_added_after_the_event_null() {
        let narrow = image(vec![Some(BinlogValue::Value(MysqlValue::Int(7)))]);
        let map = binlog_row_to_map(narrow, &two_columns()).expect("narrow event");
        assert_eq!(map["doc"], Value::Null);
    }

    #[test]
    #[ignore = "needs disposable MySQL 8.4: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT, RUNNEL_TEST_MYSQL_PASSWORD"]
    fn live_mysql_dynamic_discover_and_binlog_cdc() {
        assert_eq!(
            std::env::var("RUNNEL_TEST_MYSQL_DISPOSABLE").as_deref(),
            Ok("1")
        );
        let port: u16 = std::env::var("RUNNEL_TEST_MYSQL_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let password = std::env::var("RUNNEL_TEST_MYSQL_PASSWORD").unwrap();
        let db = format!("runnel_cdc_{}", std::process::id());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let admin_opts = || -> Opts {
            mysql_async::OptsBuilder::default()
                .ip_or_hostname("127.0.0.1")
                .tcp_port(port)
                .user(Some("root"))
                .pass(Some(password.clone()))
                .prefer_socket(false)
                .into()
        };
        rt.block_on(async {
            let mut c = Conn::new(admin_opts()).await.unwrap();
            c.query_drop(format!("DROP DATABASE IF EXISTS `{db}`"))
                .await
                .unwrap();
            c.query_drop(format!("CREATE DATABASE `{db}`"))
                .await
                .unwrap();
            c.query_drop(format!(
                "CREATE TABLE `{db}`.`customers` (\
                   id BIGINT NOT NULL PRIMARY KEY, \
                   name VARCHAR(64) NOT NULL, \
                   active TINYINT(1) NOT NULL\
                 ) ENGINE=InnoDB"
            ))
            .await
            .unwrap();
            c.query_drop(format!(
                "INSERT INTO `{db}`.`customers` VALUES (1, 'Alice', 1), (2, 'Bob', 0)"
            ))
            .await
            .unwrap();
            c.disconnect().await.unwrap();
        });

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
        struct FixedSecret(String);
        impl SecretPort for FixedSecret {
            fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
                Ok(SecretValue {
                    value: self.0.clone(),
                    version: "v1".into(),
                })
            }
        }
        #[derive(Default)]
        struct CollectSink(BTreeMap<usize, Vec<Value>>);
        impl RecordSink for CollectSink {
            fn page(&mut self, stream: usize, records: &[Value]) -> Result<(), ExecutionError> {
                self.0
                    .entry(stream)
                    .or_default()
                    .extend(records.iter().cloned());
                Ok(())
            }
            fn owned_page(
                &mut self,
                stream: usize,
                records: Vec<Value>,
            ) -> Result<(), ExecutionError> {
                self.0.entry(stream).or_default().extend(records);
                Ok(())
            }
        }

        let _ = crate::register_source();
        let adapter = crate::MysqlSource;
        let source_doc = json!({ "api_version": "runnel/v1", "kind": "mysql" });
        let base_cfg = json!({
            "host": "127.0.0.1",
            "port": port,
            "database": db,
            "username": "root",
            "ssl_mode": "disable",
            "replication_method": "cdc",
            "server_id": 2026
        });
        let cfg_map = base_cfg.as_object().unwrap().clone();
        let secret_refs = BTreeMap::from([(
            "password".into(),
            runnel_core::secrets::SecretRef::from_backend("env:MYSQL_PASSWORD".into()),
        )]);
        let limits = Limits::default();

        // 1. Dynamic catalog discovery with ZERO streams anywhere!
        let discover_conn = json!({
            "config": base_cfg,
            "secrets": { "password": "env:MYSQL_PASSWORD" }
        });
        let discover_plan = adapter
            .compile_source_document(&source_doc, &discover_conn)
            .expect("dynamic discover compile");
        let mut sink = CollectSink::default();
        let discovered = adapter
            .execute(SourceRunContext {
                config: &cfg_map,
                secret_references: &secret_refs,
                selected_streams: vec![],
                adapter_plan: Some(&discover_plan.adapter_plan),
                committed_cursor_states: BTreeMap::new(),
                limits: &limits,
                mode: Mode::Discover,
                allow_incremental: true,
                pins: &BTreeMap::new(),
                http: &mut NoHttp,
                secrets: &mut FixedSecret(password.clone()),
                clock: &mut FixedClock,
                sink: &mut sink,
                lease_supervisor: None,
                cancellation: None,
            })
            .expect("dynamic discover execute");
        let cust = discovered
            .discovered_streams
            .iter()
            .find(|s| s.name == "customers")
            .expect("customers discovered");
        assert_eq!(cust.primary_key, vec![vec!["id".to_owned()]]);

        // 2. Initial consistent CDC snapshot
        let cdc_conn = json!({
            "config": base_cfg,
            "secrets": { "password": "env:MYSQL_PASSWORD" },
            "streams": [{ "name": "customers", "sync_mode": "incremental" }]
        });
        let cdc_plan = adapter
            .compile_source_document(&source_doc, &cdc_conn)
            .expect("cdc compile");
        let selected = vec![SelectedStreamDescriptor {
            source_index: 0,
            stream_key: format!("[\"{db}\",\"customers\"]"),
            source_mode: SourceSyncMode::Incremental,
            primary_key_paths: vec![vec!["id".into()]],
            cursor_field: Some(CDC_CURSOR_COLUMN.into()),
        }];
        let first = adapter
            .execute(SourceRunContext {
                config: &cfg_map,
                secret_references: &secret_refs,
                selected_streams: selected.clone(),
                adapter_plan: Some(&cdc_plan.adapter_plan),
                committed_cursor_states: BTreeMap::new(),
                limits: &limits,
                mode: Mode::Extract,
                allow_incremental: true,
                pins: &BTreeMap::new(),
                http: &mut NoHttp,
                secrets: &mut FixedSecret(password.clone()),
                clock: &mut FixedClock,
                sink: &mut sink,
                lease_supervisor: None,
                cancellation: None,
            })
            .expect("cdc snapshot");
        assert_eq!(sink.0[&0].len(), 2);
        assert_eq!(sink.0[&0][0]["_runnel_cdc_op"], json!("r"));
        let cursor1 = first.next_cursor_states[&0].clone();

        // 3. Mutate MySQL table: INSERT, UPDATE, DELETE
        rt.block_on(async {
            let mut c = Conn::new(admin_opts()).await.unwrap();
            c.query_drop(format!(
                "INSERT INTO `{db}`.`customers` VALUES (3, 'Cara', 1)"
            ))
            .await
            .unwrap();
            c.query_drop(format!(
                "UPDATE `{db}`.`customers` SET name = 'Alice Updated' WHERE id = 1"
            ))
            .await
            .unwrap();
            c.query_drop(format!("DELETE FROM `{db}`.`customers` WHERE id = 2"))
                .await
                .unwrap();
            c.disconnect().await.unwrap();
        });

        // 4. Incremental Binlog CDC captures c, u, d!
        let mut sink2 = CollectSink::default();
        let second = adapter
            .execute(SourceRunContext {
                config: &cfg_map,
                secret_references: &secret_refs,
                selected_streams: selected.clone(),
                adapter_plan: Some(&cdc_plan.adapter_plan),
                committed_cursor_states: BTreeMap::from([(0, cursor1)]),
                limits: &limits,
                mode: Mode::Extract,
                allow_incremental: true,
                pins: &BTreeMap::new(),
                http: &mut NoHttp,
                secrets: &mut FixedSecret(password.clone()),
                clock: &mut FixedClock,
                sink: &mut sink2,
                lease_supervisor: None,
                cancellation: None,
            })
            .expect("binlog cdc");
        let events = &sink2.0[&0];
        assert_eq!(events.len(), 3, "expected INSERT+UPDATE+DELETE: {events:?}");
        assert_eq!(events[0]["_runnel_cdc_op"], json!("c"));
        assert_eq!(events[0]["id"], json!(3));
        assert_eq!(events[1]["_runnel_cdc_op"], json!("u"));
        assert_eq!(events[1]["name"], json!("Alice Updated"));
        assert_eq!(events[2]["_runnel_cdc_op"], json!("d"));
        assert_eq!(events[2]["id"], json!(2));
        assert!(!events[2]["_runnel_cdc_deleted_at"].is_null());
        let cursor2 = second.next_cursor_states[&0].clone();

        // 5. Third idle run emits 0 records
        let mut sink3 = CollectSink::default();
        adapter
            .execute(SourceRunContext {
                config: &cfg_map,
                secret_references: &secret_refs,
                selected_streams: selected,
                adapter_plan: Some(&cdc_plan.adapter_plan),
                committed_cursor_states: BTreeMap::from([(0, cursor2)]),
                limits: &limits,
                mode: Mode::Extract,
                allow_incremental: true,
                pins: &BTreeMap::new(),
                http: &mut NoHttp,
                secrets: &mut FixedSecret(password.clone()),
                clock: &mut FixedClock,
                sink: &mut sink3,
                lease_supervisor: None,
                cancellation: None,
            })
            .expect("cdc idle");
        assert!(!sink3.0.contains_key(&0));

        // Cleanup
        rt.block_on(async {
            let mut c = Conn::new(admin_opts()).await.unwrap();
            c.query_drop(format!("DROP DATABASE IF EXISTS `{db}`"))
                .await
                .unwrap();
            c.disconnect().await.unwrap();
        });
    }
}
