//! Bounded native DuckDB source-family adapter (`kind: duckdb`).
//!
//! Reads tables from a local DuckDB database file in read-only mode (by default)
//! with full-refresh and incremental (integer or datetime cursor) extraction,
//! schema discovery via `information_schema.columns`, and bounded resource limits.

use std::collections::BTreeSet;

use base64::Engine;
use chrono::{DateTime, Duration, NaiveDate, NaiveTime, Utc};
use duckdb::types::{TimeUnit, ValueRef};
use duckdb::{AccessMode, Config as DuckConfig, Connection};
use runnel_core::commit::{CursorStateKind, SourceSyncMode};
use runnel_core::execution::{DiscoveredStream, ExecutionError, ExecutionOutcome, Mode, SyncMode};
use runnel_core::postgres_contract::{CursorKind, CursorValue, parse_datetime, valid_identifier};
use runnel_core::sources::{
    self, SelectedSourceStream, SourceAdapter, SourceCursorKind, SourceDocumentPlan,
    SourceRunContext, SourceStreamDefinition,
};
use serde_json::{Map, Value, json};

use crate::{quote_identifier, valid_local_database_path};

const SOURCE_TYPE: &str = "duckdb";
const PAGE_ROWS: usize = 512;
const MAX_STREAMS: usize = 256;

pub struct DuckDbSource;

pub fn register_source() -> Result<bool, sources::RegistrationError> {
    sources::register(std::sync::Arc::new(DuckDbSource))
}

impl SourceAdapter for DuckDbSource {
    fn source_type(&self) -> &'static str {
        SOURCE_TYPE
    }

    fn specification(&self) -> Option<Value> {
        Some(json!({
            "type": "Spec",
            "connection_specification": {
                "type": "object",
                "additionalProperties": false,
                "required": ["path"],
                "properties": {
                    "path": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 4096,
                        "description": "Local DuckDB database file path."
                    },
                    "schema": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 128,
                        "default": "main",
                        "description": "Default schema for tables that do not declare one."
                    },
                    "read_only": {
                        "type": "boolean",
                        "default": true,
                        "description": "Open the DuckDB file in read-only mode (default true)."
                    }
                }
            }
        }))
    }

    fn compile_source_document(
        &self,
        source_document: &Value,
        pipeline: &Value,
    ) -> Result<SourceDocumentPlan, runnel_core::Diagnostic> {
        compile_document(source_document, pipeline)
    }

    fn execute(&self, context: SourceRunContext<'_>) -> Result<ExecutionOutcome, ExecutionError> {
        execute(context)
    }
}

fn diag(
    code: &'static str,
    document: &'static str,
    path: impl Into<String>,
    message: &'static str,
) -> runnel_core::Diagnostic {
    runnel_core::diagnostic(code, document, path, message)
}

fn reject_unknown(
    object: &Value,
    allowed: &[&str],
    document: &'static str,
    path: &str,
    code: &'static str,
) -> Result<(), runnel_core::Diagnostic> {
    let map = object
        .as_object()
        .ok_or_else(|| diag(code, document, path, "Expected an object."))?;
    for key in map.keys() {
        if !allowed.contains(&key.as_str()) {
            let field_path = if path.is_empty() {
                format!("/{key}")
            } else {
                format!("{path}/{key}")
            };
            return Err(diag(code, document, field_path, "Unknown field."));
        }
    }
    Ok(())
}

fn compile_document(
    document: &Value,
    pipeline: &Value,
) -> Result<SourceDocumentPlan, runnel_core::Diagnostic> {
    let config = pipeline
        .get("config")
        .and_then(Value::as_object)
        .cloned()
        .ok_or_else(|| {
            diag(
                "RNL-DUCKDB-CONFIG-INVALID",
                "pipeline",
                "/config",
                "Pipeline requires a DuckDB config object.",
            )
        })?;
    if let Some(error) =
        sources::validate_resolved_configuration(SOURCE_TYPE, &Value::Object(config.clone()))
            .into_iter()
            .next()
    {
        return Err(error);
    }
    let db_path = config.get("path").and_then(Value::as_str).ok_or_else(|| {
        diag(
            "RNL-DUCKDB-CONFIG-INVALID",
            "pipeline",
            "/config/path",
            "DuckDB source requires a local database file path.",
        )
    })?;
    if !valid_local_database_path(db_path) {
        return Err(diag(
            "RNL-DUCKDB-CONFIG-INVALID",
            "pipeline",
            "/config/path",
            "DuckDB source path is not a valid local database file path.",
        ));
    }
    let default_schema = config
        .get("schema")
        .and_then(Value::as_str)
        .unwrap_or("main");
    if !valid_identifier(default_schema) {
        return Err(diag(
            "RNL-DUCKDB-IDENTIFIER-INVALID",
            "pipeline",
            "/config/schema",
            "DuckDB default schema must be a safe SQL identifier.",
        ));
    }

    reject_unknown(
        document,
        &["api_version", "kind", "streams"],
        "source",
        "",
        "RNL-DUCKDB-SOURCE-INVALID",
    )?;
    if let Some(api_version) = document.get("api_version")
        && api_version.as_str() != Some(runnel_core::product::document::API_VERSION)
    {
        return Err(diag(
            "RNL-DUCKDB-SOURCE-INVALID",
            "source",
            "/api_version",
            "Source api_version must be runnel/v1.",
        ));
    }
    if document.get("kind").and_then(Value::as_str) != Some(SOURCE_TYPE) {
        return Err(diag(
            "RNL-DUCKDB-SOURCE-INVALID",
            "source",
            "/kind",
            "Source kind must be duckdb.",
        ));
    }
    if document.get("streams").is_none() {
        return compile_dynamic_document(pipeline, default_schema);
    }
    let definitions = document
        .get("streams")
        .and_then(Value::as_array)
        .filter(|s| !s.is_empty() && s.len() <= MAX_STREAMS)
        .ok_or_else(|| {
            diag(
                "RNL-DUCKDB-STREAMS-INVALID",
                "source",
                "/streams",
                "DuckDB source must define between 1 and 256 streams.",
            )
        })?;

    let mut streams = Vec::with_capacity(definitions.len());
    let mut query_plans = Vec::with_capacity(definitions.len());
    let mut names = BTreeSet::new();
    for (i, item) in definitions.iter().enumerate() {
        let path = format!("/streams/{i}");
        reject_unknown(
            item,
            &[
                "name",
                "schema",
                "table",
                "primary_key",
                "cursor_field",
                "cursor_kind",
                "json_schema",
            ],
            "source",
            &path,
            "RNL-DUCKDB-STREAM-INVALID",
        )?;
        let name = item
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                diag(
                    "RNL-DUCKDB-STREAM-INVALID",
                    "source",
                    format!("{path}/name"),
                    "Stream name must be a non-empty string.",
                )
            })?;
        if !valid_identifier(name) {
            return Err(diag(
                "RNL-DUCKDB-IDENTIFIER-INVALID",
                "source",
                format!("{path}/name"),
                "Stream name must be a safe SQL identifier.",
            ));
        }
        if !names.insert(name.to_owned()) {
            return Err(diag(
                "RNL-DUCKDB-STREAM-DUPLICATE",
                "source",
                format!("{path}/name"),
                "Duplicate DuckDB stream name.",
            ));
        }
        let schema = match item.get("schema") {
            None => default_schema,
            Some(v) => v.as_str().ok_or_else(|| {
                diag(
                    "RNL-DUCKDB-STREAM-INVALID",
                    "source",
                    format!("{path}/schema"),
                    "Stream schema must be a string.",
                )
            })?,
        };
        if !valid_identifier(schema) {
            return Err(diag(
                "RNL-DUCKDB-IDENTIFIER-INVALID",
                "source",
                format!("{path}/schema"),
                "Stream schema must be a safe SQL identifier.",
            ));
        }
        let table = match item.get("table") {
            None => name,
            Some(v) => v.as_str().ok_or_else(|| {
                diag(
                    "RNL-DUCKDB-STREAM-INVALID",
                    "source",
                    format!("{path}/table"),
                    "Stream table must be a string.",
                )
            })?,
        };
        if !valid_identifier(table) {
            return Err(diag(
                "RNL-DUCKDB-IDENTIFIER-INVALID",
                "source",
                format!("{path}/table"),
                "Stream table must be a safe SQL identifier.",
            ));
        }
        let primary_key = parse_primary_key(item.get("primary_key"), &path)?;
        let cursor_field = parse_cursor_field(item.get("cursor_field"), &path)?;
        let cursor_kind =
            parse_cursor_kind(item.get("cursor_kind"), cursor_field.is_some(), &path)?;
        let json_schema = match item.get("json_schema") {
            None => None,
            Some(v) if v.is_object() => Some(v.clone()),
            Some(_) => {
                return Err(diag(
                    "RNL-DUCKDB-SCHEMA-INVALID",
                    "source",
                    format!("{path}/json_schema"),
                    "Stream json_schema must be a JSON Schema object.",
                ));
            }
        };
        let mut supported_sync_modes = vec![SyncMode::FullRefresh];
        if cursor_field.is_some() {
            supported_sync_modes.push(SyncMode::Incremental);
        }
        streams.push(SourceStreamDefinition {
            name: name.to_owned(),
            namespace: Some(schema.to_owned()),
            json_schema: json_schema.clone(),
            supported_sync_modes,
            primary_key,
            cursor_field: cursor_field.clone(),
            cursor_kind: cursor_kind.map(|k| match k {
                CursorKind::Incrementing => SourceCursorKind::Incrementing,
                CursorKind::Datetime => SourceCursorKind::Datetime,
            }),
            partitioned_cursor_state: false,
        });
        query_plans.push(json!({
            "name": name,
            "schema": schema,
            "table": table,
            "cursor_field": cursor_field,
            "cursor_kind": cursor_kind.map(|k| match k {
                CursorKind::Incrementing => "incrementing",
                CursorKind::Datetime => "datetime",
            }),
            "json_schema": json_schema,
        }));
    }

    let selected_streams = parse_selection(pipeline, &streams)?;
    runnel_core::sources::columns::apply_column_selections(
        pipeline,
        &selected_streams,
        &mut streams,
        &mut query_plans,
        &valid_identifier,
        false,
    )?;
    let plan = SourceDocumentPlan {
        streams,
        selected_streams,
        adapter_plan: json!({ "queries": query_plans }),
    };
    plan.validate()?;
    Ok(plan)
}

fn parse_primary_key(
    value: Option<&Value>,
    stream_path: &str,
) -> Result<Vec<Vec<String>>, runnel_core::Diagnostic> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let arr = value
        .as_array()
        .filter(|a| !a.is_empty() && a.len() <= 16)
        .ok_or_else(|| {
            diag(
                "RNL-DUCKDB-PRIMARY-KEY-INVALID",
                "source",
                format!("{stream_path}/primary_key"),
                "primary_key must be a non-empty array of column names.",
            )
        })?;
    let mut seen = BTreeSet::new();
    let mut keys = Vec::with_capacity(arr.len());
    for entry in arr {
        let col = entry
            .as_str()
            .filter(|s| valid_identifier(s) && seen.insert((*s).to_owned()))
            .ok_or_else(|| {
                diag(
                    "RNL-DUCKDB-PRIMARY-KEY-INVALID",
                    "source",
                    format!("{stream_path}/primary_key"),
                    "Each primary_key column must be a distinct safe SQL identifier.",
                )
            })?;
        keys.push(vec![col.to_owned()]);
    }
    Ok(keys)
}

fn parse_cursor_field(
    value: Option<&Value>,
    stream_path: &str,
) -> Result<Option<String>, runnel_core::Diagnostic> {
    let Some(value) = value else {
        return Ok(None);
    };
    let field = value
        .as_str()
        .filter(|s| valid_identifier(s))
        .ok_or_else(|| {
            diag(
                "RNL-DUCKDB-CURSOR-INVALID",
                "source",
                format!("{stream_path}/cursor_field"),
                "cursor_field must be a safe SQL identifier.",
            )
        })?;
    Ok(Some(field.to_owned()))
}

fn parse_cursor_kind(
    value: Option<&Value>,
    has_cursor: bool,
    stream_path: &str,
) -> Result<Option<CursorKind>, runnel_core::Diagnostic> {
    match (value, has_cursor) {
        (None, false) => Ok(None),
        (None, true) => Ok(Some(CursorKind::Incrementing)),
        (Some(_), false) => Err(diag(
            "RNL-DUCKDB-CURSOR-KIND-INVALID",
            "source",
            format!("{stream_path}/cursor_kind"),
            "cursor_kind requires cursor_field.",
        )),
        (Some(v), true) => match v.as_str() {
            Some("incrementing") => Ok(Some(CursorKind::Incrementing)),
            Some("datetime") => Ok(Some(CursorKind::Datetime)),
            _ => Err(diag(
                "RNL-DUCKDB-CURSOR-KIND-INVALID",
                "source",
                format!("{stream_path}/cursor_kind"),
                "cursor_kind must be incrementing or datetime.",
            )),
        },
    }
}

fn parse_selection(
    pipeline: &Value,
    streams: &[SourceStreamDefinition],
) -> Result<Vec<SelectedSourceStream>, runnel_core::Diagnostic> {
    let Some(entries) = pipeline.get("streams").and_then(Value::as_array) else {
        return Ok((0..streams.len())
            .map(|source_index| SelectedSourceStream {
                source_index,
                sync_mode: SyncMode::FullRefresh,
            })
            .collect());
    };
    if entries.is_empty() {
        return Err(diag(
            "RNL-DUCKDB-SELECTION-INVALID",
            "pipeline",
            "/streams",
            "Pipeline must select at least one stream.",
        ));
    }
    let mut seen = BTreeSet::new();
    let mut selected = Vec::with_capacity(entries.len());
    for (idx, entry) in entries.iter().enumerate() {
        let path = format!("/streams/{idx}");
        let name = entry.get("name").and_then(Value::as_str).ok_or_else(|| {
            diag(
                "RNL-DUCKDB-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Selected stream must have a string name.",
            )
        })?;
        let source_index = streams.iter().position(|s| s.name == name).ok_or_else(|| {
            diag(
                "RNL-DUCKDB-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Selected stream is not declared in the DuckDB source document.",
            )
        })?;
        if !seen.insert(source_index) {
            return Err(diag(
                "RNL-DUCKDB-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Duplicate selected stream in pipeline.",
            ));
        }
        let sync_mode = match entry.get("sync_mode").and_then(Value::as_str) {
            None | Some("full_refresh") => SyncMode::FullRefresh,
            Some("incremental") => {
                if streams[source_index].cursor_field.is_none() {
                    return Err(diag(
                        "RNL-DUCKDB-SELECTION-INVALID",
                        "pipeline",
                        format!("{path}/sync_mode"),
                        "Incremental sync_mode requires cursor_field on the stream.",
                    ));
                }
                SyncMode::Incremental
            }
            Some(_) => {
                return Err(diag(
                    "RNL-DUCKDB-SELECTION-INVALID",
                    "pipeline",
                    format!("{path}/sync_mode"),
                    "sync_mode must be full_refresh or incremental.",
                ));
            }
        };
        selected.push(SelectedSourceStream {
            source_index,
            sync_mode,
        });
    }
    Ok(selected)
}

fn open_source_connection(config: &Map<String, Value>) -> Result<Connection, ExecutionError> {
    let path = config
        .get("path")
        .and_then(Value::as_str)
        .filter(|p| valid_local_database_path(p))
        .ok_or(ExecutionError::Configuration)?;
    let read_only = config
        .get("read_only")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let mut cfg = DuckConfig::default();
    if read_only {
        cfg = cfg
            .access_mode(AccessMode::ReadOnly)
            .map_err(|_| ExecutionError::Configuration)?;
    }
    Connection::open_with_flags(path, cfg).map_err(|_| ExecutionError::Http)
}

fn check_control(context: &mut SourceRunContext<'_>) -> Result<(), ExecutionError> {
    if let Some(cancel) = context.cancellation
        && cancel.is_cancelled()
    {
        return Err(ExecutionError::Cancelled);
    }
    if context.clock.elapsed() >= context.limits.elapsed {
        return Err(ExecutionError::Deadline);
    }
    if let Some(lease) = context.lease_supervisor.as_deref_mut() {
        lease.before_effect(context.clock.now())?;
    }
    Ok(())
}

fn parse_cursor_state(value: &Value, kind: CursorKind) -> Result<CursorValue, ExecutionError> {
    let raw = value
        .get("value")
        .or_else(|| value.get("cursor"))
        .unwrap_or(value);
    match kind {
        CursorKind::Incrementing => raw
            .as_i64()
            .or_else(|| raw.as_str().and_then(|s| s.parse::<i64>().ok()))
            .map(CursorValue::Integer)
            .ok_or(ExecutionError::SourceCursorInvalid),
        CursorKind::Datetime => raw
            .as_str()
            .and_then(parse_datetime)
            .map(CursorValue::Datetime)
            .ok_or(ExecutionError::SourceCursorInvalid),
    }
}

fn execute(mut context: SourceRunContext<'_>) -> Result<ExecutionOutcome, ExecutionError> {
    let plan = context
        .adapter_plan
        .and_then(|v| v.get("queries"))
        .and_then(Value::as_array)
        .ok_or(ExecutionError::Configuration)?
        .clone();

    check_control(&mut context)?;
    let conn = open_source_connection(context.config)?;
    let mut outcome = ExecutionOutcome::new();

    if matches!(context.mode, Mode::Check) {
        for selected in &context.selected_streams {
            let query = plan
                .get(selected.source_index)
                .ok_or(ExecutionError::Configuration)?;
            let schema = query["schema"]
                .as_str()
                .ok_or(ExecutionError::Configuration)?;
            let table = query["table"]
                .as_str()
                .ok_or(ExecutionError::Configuration)?;
            let exists: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
                    duckdb::params![schema, table],
                    |row| row.get(0),
                )
                .map_err(|_| ExecutionError::Http)?;
            if exists == 0 {
                return Err(ExecutionError::Response);
            }
        }
        return Ok(outcome);
    }

    if matches!(context.mode, Mode::Discover) {
        let dynamic_catalog = context
            .adapter_plan
            .and_then(|v| v.get("dynamic_catalog"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if dynamic_catalog || context.selected_streams.is_empty() {
            outcome.discovered_streams = discover_catalog(&conn)?;
        } else {
            for selected in &context.selected_streams {
                let query = plan
                    .get(selected.source_index)
                    .ok_or(ExecutionError::Configuration)?;
                let schema = query["schema"]
                    .as_str()
                    .ok_or(ExecutionError::Configuration)?;
                let table = query["table"]
                    .as_str()
                    .ok_or(ExecutionError::Configuration)?;
                let discovered = discover_table_schema(&conn, schema, table)?;
                outcome
                    .discovered_schemas
                    .insert(selected.source_index, discovered);
            }
        }
        return Ok(outcome);
    }

    let page_limit = match context.mode {
        Mode::Sample { pages } => context.limits.pages.min(pages),
        _ => context.limits.pages,
    };
    let batch_byte_limit = context
        .limits
        .response_bytes
        .min(context.limits.total_bytes)
        .max(1);

    let mut pages_used = 0usize;
    let mut records_used = 0usize;
    let mut total_bytes = 0usize;

    let selected_streams = context.selected_streams.clone();
    for selected in selected_streams {
        check_control(&mut context)?;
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
        let cursor_field = query.get("cursor_field").and_then(Value::as_str);
        let cursor_kind = match query.get("cursor_kind").and_then(Value::as_str) {
            None | Some("incrementing") => CursorKind::Incrementing,
            Some("datetime") => CursorKind::Datetime,
            Some(_) => return Err(ExecutionError::Configuration),
        };
        let incremental = context.allow_incremental
            && selected.source_mode == SourceSyncMode::Incremental
            && cursor_field.is_some();
        let committed_cursor = if incremental {
            context
                .committed_cursor_states
                .get(&selected.source_index)
                .map(|v| parse_cursor_state(v, cursor_kind))
                .transpose()?
        } else {
            None
        };

        let table_sql = format!("{}.{}", quote_identifier(schema), quote_identifier(table));
        // Only the columns the pipeline lists are selected; none listed reads them all.
        let selected_columns = runnel_core::sources::columns::from_plan(query)?;
        let select_list = runnel_core::sources::columns::select_list(
            selected_columns.as_deref(),
            &quote_identifier,
        );
        let (sql, bound_param): (String, Option<String>) = if incremental {
            let cursor_col = quote_identifier(cursor_field.ok_or(ExecutionError::Configuration)?);
            match &committed_cursor {
                Some(CursorValue::Integer(n)) => (
                    format!(
                        "SELECT {select_list} FROM {table_sql} WHERE {cursor_col} > CAST(? AS BIGINT) ORDER BY {cursor_col} ASC"
                    ),
                    Some(n.to_string()),
                ),
                Some(CursorValue::Datetime(dt)) => (
                    format!(
                        "SELECT {select_list} FROM {table_sql} WHERE {cursor_col} > CAST(? AS TIMESTAMPTZ) ORDER BY {cursor_col} ASC"
                    ),
                    Some(dt.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)),
                ),
                None => (
                    format!("SELECT {select_list} FROM {table_sql} ORDER BY {cursor_col} ASC"),
                    None,
                ),
            }
        } else {
            (format!("SELECT {select_list} FROM {table_sql}"), None)
        };

        let mut stmt = conn.prepare(&sql).map_err(|_| ExecutionError::Http)?;
        let mut rows = match &bound_param {
            Some(param) => stmt
                .query(duckdb::params![param.as_str()])
                .map_err(|_| ExecutionError::Http)?,
            None => stmt.query([]).map_err(|_| ExecutionError::Http)?,
        };
        // In duckdb-rs, column metadata is available after starting query execution.
        let column_names: Vec<String> = rows
            .as_ref()
            .ok_or(ExecutionError::Response)?
            .column_names();

        let mut batch: Vec<Value> = Vec::with_capacity(PAGE_ROWS);
        let mut batch_bytes = 0usize;
        let mut max_cursor: Option<CursorValue> = None;

        while let Some(row) = rows.next().map_err(|_| ExecutionError::Http)? {
            if records_used >= context.limits.records {
                return Err(ExecutionError::Budget);
            }
            let mut obj = Map::with_capacity(column_names.len());
            for (idx, col_name) in column_names.iter().enumerate() {
                let raw = row.get_ref(idx).map_err(|_| ExecutionError::Response)?;
                obj.insert(col_name.clone(), value_ref_to_json(raw));
            }
            let record = Value::Object(obj);
            let record_bytes = serde_json::to_vec(&record)
                .map_err(|_| ExecutionError::Response)?
                .len();
            if record_bytes > context.limits.response_bytes
                || total_bytes.saturating_add(record_bytes) > context.limits.total_bytes
            {
                return Err(ExecutionError::Budget);
            }

            if incremental && let Some(field) = cursor_field {
                let value = match cursor_kind {
                    CursorKind::Incrementing => record
                        .get(field)
                        .and_then(Value::as_i64)
                        .map(CursorValue::Integer),
                    CursorKind::Datetime => record
                        .get(field)
                        .and_then(Value::as_str)
                        .and_then(parse_datetime)
                        .map(CursorValue::Datetime),
                }
                .ok_or(ExecutionError::Response)?;
                if committed_cursor
                    .as_ref()
                    .is_some_and(|lower| !value.follows(lower))
                {
                    return Err(ExecutionError::Response);
                }
                max_cursor = Some(max_cursor.map_or(value.clone(), |prev| prev.max(value)));
            }

            if !batch.is_empty() && batch_bytes.saturating_add(record_bytes) > batch_byte_limit {
                if pages_used >= page_limit {
                    return Err(ExecutionError::Budget);
                }
                check_control(&mut context)?;
                let emitted = batch.len();
                context
                    .sink
                    .owned_page(selected.source_index, std::mem::take(&mut batch))?;
                outcome.report.records += emitted;
                outcome.report.pages += 1;
                pages_used += 1;
                batch_bytes = 0;
            }
            batch.push(record);
            records_used += 1;
            total_bytes += record_bytes;
            batch_bytes += record_bytes;

            if batch.len() == PAGE_ROWS || batch_bytes >= batch_byte_limit {
                if pages_used >= page_limit {
                    return Err(ExecutionError::Budget);
                }
                check_control(&mut context)?;
                let emitted = batch.len();
                context
                    .sink
                    .owned_page(selected.source_index, std::mem::take(&mut batch))?;
                outcome.report.records += emitted;
                outcome.report.pages += 1;
                pages_used += 1;
                batch_bytes = 0;
            }
        }

        if !batch.is_empty() {
            if pages_used >= page_limit {
                return Err(ExecutionError::Budget);
            }
            check_control(&mut context)?;
            let emitted = batch.len();
            context.sink.owned_page(selected.source_index, batch)?;
            outcome.report.records += emitted;
            outcome.report.pages += 1;
            pages_used += 1;
        }

        if incremental && let Some(cursor_value) = max_cursor {
            let (kind, value) = match cursor_value {
                CursorValue::Integer(n) => (CursorStateKind::Incrementing, json!(n)),
                CursorValue::Datetime(dt) => (
                    CursorStateKind::Datetime,
                    json!(dt.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)),
                ),
            };
            outcome.set_cursor_candidate(selected.source_index, kind, value)?;
        }
    }

    Ok(outcome)
}

fn compile_dynamic_document(
    pipeline: &Value,
    default_schema: &str,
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
            diag(
                "RNL-DUCKDB-SELECTION-INVALID",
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
            return Err(diag(
                "RNL-DUCKDB-IDENTIFIER-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Schema and table names must be safe SQL identifiers.",
            ));
        }
        if !seen.insert((schema.to_owned(), table.to_owned())) {
            return Err(diag(
                "RNL-DUCKDB-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Duplicate selected stream in pipeline.",
            ));
        }
        let cursor_field = entry
            .get("cursor_field")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if let Some(cf) = &cursor_field
            && !valid_identifier(cf)
        {
            return Err(diag(
                "RNL-DUCKDB-CURSOR-INVALID",
                "pipeline",
                format!("{path}/cursor_field"),
                "cursor_field must be a safe SQL identifier.",
            ));
        }
        let cursor_kind = cursor_field
            .as_ref()
            .map(|_| SourceCursorKind::Incrementing);
        let supported_sync_modes = if cursor_field.is_some() {
            vec![SyncMode::FullRefresh, SyncMode::Incremental]
        } else {
            vec![SyncMode::FullRefresh]
        };
        let sync_mode = match entry.get("sync_mode").and_then(Value::as_str) {
            None | Some("full_refresh") => SyncMode::FullRefresh,
            Some("incremental") => SyncMode::Incremental,
            Some(_) => {
                return Err(diag(
                    "RNL-DUCKDB-SELECTION-INVALID",
                    "pipeline",
                    format!("{path}/sync_mode"),
                    "sync_mode must be full_refresh or incremental.",
                ));
            }
        };
        streams.push(SourceStreamDefinition {
            name: table.to_owned(),
            namespace: Some(schema.to_owned()),
            json_schema: None,
            supported_sync_modes,
            primary_key: Vec::new(),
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
            "cursor_kind": cursor_field.as_ref().map(|_| "incrementing"),
            "json_schema": null,
        }));
    }
    runnel_core::sources::columns::apply_column_selections(
        pipeline,
        &selected_streams,
        &mut streams,
        &mut queries,
        &valid_identifier,
        false,
    )?;
    let plan = SourceDocumentPlan {
        streams,
        selected_streams,
        adapter_plan: json!({ "dynamic_catalog": true, "queries": queries }),
    };
    plan.validate()?;
    Ok(plan)
}

fn discover_catalog(conn: &Connection) -> Result<Vec<DiscoveredStream>, ExecutionError> {
    let mut stmt = conn
        .prepare(
            "SELECT table_schema, table_name \
             FROM information_schema.tables \
             WHERE table_type = 'BASE TABLE' \
               AND table_schema NOT IN ('information_schema', 'pg_catalog') \
             ORDER BY table_schema, table_name",
        )
        .map_err(|_| ExecutionError::Http)?;
    let mut rows = stmt.query([]).map_err(|_| ExecutionError::Http)?;
    let mut tables = Vec::new();
    while let Some(row) = rows.next().map_err(|_| ExecutionError::Http)? {
        let schema: String = row.get(0).map_err(|_| ExecutionError::Response)?;
        let table: String = row.get(1).map_err(|_| ExecutionError::Response)?;
        tables.push((schema, table));
    }
    drop(rows);
    drop(stmt);

    let mut streams = Vec::with_capacity(tables.len());
    for (schema, table) in tables {
        let json_schema = discover_table_schema(conn, &schema, &table)?;
        streams.push(DiscoveredStream {
            name: table,
            namespace: Some(schema),
            json_schema: Some(json_schema),
            schema_is_dynamic: false,
            supported_sync_modes: vec![SyncMode::FullRefresh],
            source_mode: None,
            primary_key: Vec::new(),
            cursor_field: None,
        });
    }
    Ok(streams)
}

fn discover_table_schema(
    conn: &Connection,
    schema: &str,
    table: &str,
) -> Result<Value, ExecutionError> {
    let mut stmt = conn
        .prepare(
            "SELECT column_name, data_type, is_nullable \
             FROM information_schema.columns \
             WHERE table_schema = ? AND table_name = ? \
             ORDER BY ordinal_position",
        )
        .map_err(|_| ExecutionError::Http)?;
    let mut rows = stmt
        .query(duckdb::params![schema, table])
        .map_err(|_| ExecutionError::Http)?;
    let mut props = Map::new();
    let mut required = Vec::new();
    while let Some(row) = rows.next().map_err(|_| ExecutionError::Http)? {
        let name: String = row.get(0).map_err(|_| ExecutionError::Response)?;
        let data_type: String = row.get(1).map_err(|_| ExecutionError::Response)?;
        let is_nullable: String = row.get(2).map_err(|_| ExecutionError::Response)?;
        let nullable = is_nullable.eq_ignore_ascii_case("YES");
        let (json_type, format) = duckdb_type_to_json_schema(&data_type);
        let mut prop = Map::new();
        if nullable {
            prop.insert("type".to_owned(), json!([json_type, "null"]));
        } else {
            prop.insert("type".to_owned(), json!(json_type));
            required.push(Value::String(name.clone()));
        }
        if let Some(fmt) = format {
            prop.insert("format".to_owned(), json!(fmt));
        }
        props.insert(name, Value::Object(prop));
    }
    if props.is_empty() {
        return Err(ExecutionError::Response);
    }
    let mut out = json!({
        "type": "object",
        "properties": props,
        "additionalProperties": false,
    });
    if !required.is_empty() {
        out["required"] = Value::Array(required);
    }
    Ok(out)
}

fn duckdb_type_to_json_schema(sql_type: &str) -> (&'static str, Option<&'static str>) {
    let upper = sql_type.to_ascii_uppercase();
    if upper.contains("BOOL") {
        ("boolean", None)
    } else if upper.contains("INT") && !upper.contains("INTERVAL") {
        ("integer", None)
    } else if upper.contains("FLOAT")
        || upper.contains("DOUBLE")
        || upper.contains("REAL")
        || upper.contains("DECIMAL")
        || upper.contains("NUMERIC")
    {
        ("number", None)
    } else if upper == "DATE" {
        ("string", Some("date"))
    } else if upper.contains("TIMESTAMP") {
        ("string", Some("date-time"))
    } else {
        ("string", None)
    }
}

fn value_ref_to_json(val: ValueRef<'_>) -> Value {
    match val {
        ValueRef::Null => Value::Null,
        ValueRef::Boolean(b) => Value::Bool(b),
        ValueRef::TinyInt(n) => json!(n),
        ValueRef::SmallInt(n) => json!(n),
        ValueRef::Int(n) => json!(n),
        ValueRef::BigInt(n) => json!(n),
        ValueRef::HugeInt(n) => {
            if let Ok(i) = i64::try_from(n) {
                json!(i)
            } else {
                Value::String(n.to_string())
            }
        }
        ValueRef::UTinyInt(n) => json!(n),
        ValueRef::USmallInt(n) => json!(n),
        ValueRef::UInt(n) => json!(n),
        ValueRef::UBigInt(n) => json!(n),
        ValueRef::Float(f) => {
            serde_json::Number::from_f64(f64::from(f)).map_or(Value::Null, Value::Number)
        }
        ValueRef::Double(f) => serde_json::Number::from_f64(f).map_or(Value::Null, Value::Number),
        ValueRef::Decimal(d) => {
            let text = d.to_string();
            text.parse::<f64>()
                .ok()
                .and_then(serde_json::Number::from_f64)
                .map_or_else(|| Value::String(text), Value::Number)
        }
        ValueRef::Text(bytes) => Value::String(String::from_utf8_lossy(bytes).into_owned()),
        ValueRef::Blob(bytes) => {
            Value::String(base64::engine::general_purpose::STANDARD.encode(bytes))
        }
        ValueRef::Date32(days) => NaiveDate::from_ymd_opt(1970, 1, 1)
            .and_then(|epoch| epoch.checked_add_signed(Duration::days(i64::from(days))))
            .map_or(Value::Null, |d| {
                Value::String(d.format("%Y-%m-%d").to_string())
            }),
        ValueRef::Time64(unit, raw) => {
            let nanos = match unit {
                TimeUnit::Second => raw.saturating_mul(1_000_000_000),
                TimeUnit::Millisecond => raw.saturating_mul(1_000_000),
                TimeUnit::Microsecond => raw.saturating_mul(1_000),
                TimeUnit::Nanosecond => raw,
            };
            let secs = (nanos / 1_000_000_000).clamp(0, 86_399) as u32;
            let sub_nanos = (nanos % 1_000_000_000).clamp(0, 999_999_999) as u32;
            NaiveTime::from_num_seconds_from_midnight_opt(secs, sub_nanos)
                .map_or(Value::Null, |t| {
                    Value::String(t.format("%H:%M:%S%.f").to_string())
                })
        }
        ValueRef::Timestamp(unit, raw) => {
            let dt: Option<DateTime<Utc>> = match unit {
                TimeUnit::Second => DateTime::from_timestamp(raw, 0),
                TimeUnit::Millisecond => DateTime::from_timestamp_millis(raw),
                TimeUnit::Microsecond => DateTime::from_timestamp_micros(raw),
                TimeUnit::Nanosecond => Some(DateTime::from_timestamp_nanos(raw)),
            };
            dt.map_or(Value::Null, |ts| {
                Value::String(ts.to_rfc3339_opts(chrono::SecondsFormat::Micros, true))
            })
        }
        other => Value::String(format!("{other:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use runnel_core::execution::{
        Clock, HttpPort, HttpRequest, HttpResponse, Limits, RecordSink, SecretPort, SecretValue,
        SelectedStreamDescriptor,
    };
    use std::collections::BTreeMap;
    use std::time::Duration as StdDuration;

    struct FixedClock;
    impl Clock for FixedClock {
        fn now(&self) -> DateTime<Utc> {
            DateTime::parse_from_rfc3339("2026-06-01T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc)
        }
        fn elapsed(&self) -> StdDuration {
            StdDuration::ZERO
        }
        fn sleep(&mut self, _: StdDuration) {}
    }
    struct NoHttp;
    impl HttpPort for NoHttp {
        fn send(
            &mut self,
            _: &HttpRequest,
            _: usize,
            _: StdDuration,
        ) -> Result<HttpResponse, ExecutionError> {
            Err(ExecutionError::Http)
        }
    }
    struct NoSecrets;
    impl SecretPort for NoSecrets {
        fn access(&mut self, _: &str, _: StdDuration) -> Result<SecretValue, ExecutionError> {
            Err(ExecutionError::Secret)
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
        fn owned_page(&mut self, stream: usize, records: Vec<Value>) -> Result<(), ExecutionError> {
            self.0.entry(stream).or_default().extend(records);
            Ok(())
        }
    }

    #[test]
    fn duckdb_source_discovers_reads_full_refresh_and_incremental_cursors() {
        let _ = register_source();
        let db_path = std::env::temp_dir().join(format!(
            "runnel-duckdb-source-test-{}.duckdb",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&db_path);
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE orders (id BIGINT NOT NULL, customer VARCHAR, amount DOUBLE, created_date DATE, updated_at TIMESTAMPTZ);
                 INSERT INTO orders VALUES
                   (1, 'Alice', 19.5, DATE '2026-01-01', TIMESTAMPTZ '2026-01-01 10:00:00+00'),
                   (2, 'Bob', 42.0, DATE '2026-01-02', TIMESTAMPTZ '2026-01-02 12:30:00+00'),
                   (3, 'Cara', NULL, DATE '2026-01-03', TIMESTAMPTZ '2026-01-03 15:00:00+00');",
            )
            .unwrap();
        }

        let source_doc = json!({
            "api_version": "runnel/v1",
            "kind": "duckdb",
            "streams": [{
                "name": "orders",
                "primary_key": ["id"],
                "cursor_field": "id",
                "cursor_kind": "incrementing"
            }]
        });
        let conn_doc = json!({
            "config": { "path": db_path.to_str().unwrap() },
            "streams": [{ "name": "orders", "sync_mode": "incremental" }]
        });
        let plan = compile_document(&source_doc, &conn_doc).expect("compile");
        let cfg = conn_doc["config"].as_object().unwrap().clone();
        let limits = Limits::default();
        let selected = vec![SelectedStreamDescriptor {
            source_index: 0,
            stream_key: "[main,\"orders\"]".into(),
            source_mode: SourceSyncMode::Incremental,
            primary_key_paths: vec![vec!["id".into()]],
            cursor_field: Some("id".into()),
        }];

        // 1. Check
        let mut sink = CollectSink::default();
        execute(SourceRunContext {
            config: &cfg,
            secret_references: &BTreeMap::new(),
            selected_streams: selected.clone(),
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode: Mode::Check,
            allow_incremental: true,
            pins: &BTreeMap::new(),
            http: &mut NoHttp,
            secrets: &mut NoSecrets,
            clock: &mut FixedClock,
            sink: &mut sink,
            lease_supervisor: None,
            cancellation: None,
        })
        .expect("check");

        // 2. Discover
        let discovered = execute(SourceRunContext {
            config: &cfg,
            secret_references: &BTreeMap::new(),
            selected_streams: selected.clone(),
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode: Mode::Discover,
            allow_incremental: true,
            pins: &BTreeMap::new(),
            http: &mut NoHttp,
            secrets: &mut NoSecrets,
            clock: &mut FixedClock,
            sink: &mut sink,
            lease_supervisor: None,
            cancellation: None,
        })
        .expect("discover");
        let schema = &discovered.discovered_schemas[&0];
        assert_eq!(schema["properties"]["id"]["type"], json!("integer"));
        assert_eq!(
            schema["properties"]["created_date"]["format"],
            json!("date")
        );

        // 3. Initial incremental run -> 3 rows, candidate cursor = 3
        let first = execute(SourceRunContext {
            config: &cfg,
            secret_references: &BTreeMap::new(),
            selected_streams: selected.clone(),
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode: Mode::Extract,
            allow_incremental: true,
            pins: &BTreeMap::new(),
            http: &mut NoHttp,
            secrets: &mut NoSecrets,
            clock: &mut FixedClock,
            sink: &mut sink,
            lease_supervisor: None,
            cancellation: None,
        })
        .expect("initial extract");
        assert_eq!(sink.0[&0].len(), 3);
        assert_eq!(sink.0[&0][0]["customer"], json!("Alice"));
        assert_eq!(sink.0[&0][0]["created_date"], json!("2026-01-01"));
        let cursor_state = first.next_cursor_states[&0].clone();

        // 4. Insert row 4 and run incremental with committed cursor -> reads ONLY row 4!
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute(
                "INSERT INTO orders VALUES (4, 'Dan', 99.0, DATE '2026-01-04', TIMESTAMPTZ '2026-01-04 08:00:00+00')",
                [],
            )
            .unwrap();
        }
        let mut sink2 = CollectSink::default();
        let second = execute(SourceRunContext {
            config: &cfg,
            secret_references: &BTreeMap::new(),
            selected_streams: selected,
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: BTreeMap::from([(0, cursor_state)]),
            limits: &limits,
            mode: Mode::Extract,
            allow_incremental: true,
            pins: &BTreeMap::new(),
            http: &mut NoHttp,
            secrets: &mut NoSecrets,
            clock: &mut FixedClock,
            sink: &mut sink2,
            lease_supervisor: None,
            cancellation: None,
        })
        .expect("incremental extract");
        assert_eq!(sink2.0[&0].len(), 1);
        assert_eq!(sink2.0[&0][0]["id"], json!(4));
        assert_eq!(sink2.0[&0][0]["customer"], json!("Dan"));
        assert!(second.next_cursor_states.contains_key(&0));

        let _ = std::fs::remove_file(&db_path);
    }

    #[test]
    fn listed_columns_are_validated_offline_and_reach_the_plan() {
        let _ = register_source();
        let doc = json!({
            "api_version": "runnel/v1",
            "kind": "duckdb",
            "streams": [{
                "name": "orders",
                "primary_key": ["id"],
                "cursor_field": "id",
                "cursor_kind": "incrementing",
                "json_schema": {"type": "object", "properties": {
                    "id": {"type": "integer"},
                    "customer": {"type": "string"}
                }}
            }]
        });
        let pipeline = |columns: Value| {
            json!({
                "config": { "path": "/tmp/runnel-columns-offline.duckdb" },
                "streams": [{ "name": "orders", "sync_mode": "incremental", "columns": columns }]
            })
        };
        let plan = compile_document(&doc, &pipeline(json!(["id"]))).unwrap();
        assert_eq!(plan.adapter_plan["queries"][0]["columns"], json!(["id"]));
        for (columns, code) in [
            (json!(["id", "nope"]), "RNL-COLUMNS-UNKNOWN"),
            (json!(["customer"]), "RNL-COLUMNS-KEY-OMITTED"),
            (json!([]), "RNL-COLUMNS-INVALID"),
        ] {
            assert_eq!(
                compile_document(&doc, &pipeline(columns)).unwrap_err().code,
                code
            );
        }
    }
}
