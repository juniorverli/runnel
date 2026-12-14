//! Dynamic catalog discovery and BigQuery `CHANGES()` TVF CDC support (`kind: bigquery`).

use std::collections::BTreeSet;

use chrono::{DateTime, Duration, Utc};
use runnel_core::commit::{CursorStateKind, SourceSyncMode};
use runnel_core::execution::{
    DiscoveredStream, ExecutionError, ExecutionOutcome, HttpMethod, Mode, SyncMode,
};
use runnel_core::output_contract::{CDC_CURSOR_COLUMN, CDC_DELETED_AT_COLUMN, CDC_OP_COLUMN};
use runnel_core::postgres_contract::valid_identifier;
use runnel_core::sources::{
    SelectedSourceStream, SourceCursorKind, SourceDocumentPlan, SourceRunContext,
    SourceStreamDefinition,
};
use serde_json::{Map, Value, json};

use crate::source::{run_query_job, send_json, valid_bq_ident, valid_bq_project};

/// Compile a BigQuery source when `streams` is omitted from the source manifest.
pub(crate) fn compile_dynamic_document(
    pipeline: &Value,
    project: &str,
    default_dataset: &str,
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
                "RNL-BIGQUERY-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Each selected stream must have a string name.",
            )
        })?;
        let (dataset, table) = match raw_name.split_once('.') {
            Some((d, t)) => (d, t),
            None => (
                entry
                    .get("namespace")
                    .and_then(Value::as_str)
                    .unwrap_or(default_dataset),
                raw_name,
            ),
        };
        if !valid_bq_ident(dataset) || !valid_bq_ident(table) {
            return Err(runnel_core::diagnostic(
                "RNL-BIGQUERY-IDENTIFIER-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Dataset and table names must be valid BigQuery identifiers.",
            ));
        }
        if !seen.insert((dataset.to_owned(), table.to_owned())) {
            return Err(runnel_core::diagnostic(
                "RNL-BIGQUERY-SELECTION-INVALID",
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
                    "RNL-BIGQUERY-SELECTION-INVALID",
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
                    "RNL-BIGQUERY-CURSOR-INVALID",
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
        streams.push(SourceStreamDefinition {
            name: table.to_owned(),
            namespace: Some(dataset.to_owned()),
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
            "project": project,
            "dataset": dataset,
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

/// Dynamically list all tables in the configured dataset and fetch each table's schema.
pub(crate) fn discover_catalog(
    context: &mut SourceRunContext<'_>,
    api_root: &str,
    token: &str,
    cdc_enabled: bool,
    requests_used: &mut usize,
) -> Result<Vec<DiscoveredStream>, ExecutionError> {
    let project = context
        .config
        .get("project")
        .and_then(Value::as_str)
        .filter(|p| valid_bq_project(p))
        .ok_or(ExecutionError::Configuration)?
        .to_owned();
    let dataset = context
        .config
        .get("dataset")
        .and_then(Value::as_str)
        .filter(|d| valid_bq_ident(d))
        .ok_or(ExecutionError::Configuration)?
        .to_owned();
    let list_url = format!("{api_root}/projects/{project}/datasets/{dataset}/tables");
    let listed = send_json(
        context,
        HttpMethod::Get,
        list_url,
        token,
        None,
        requests_used,
    )?;
    let mut streams = Vec::new();
    for item in listed
        .get("tables")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let Some(table_id) = item
            .get("tableReference")
            .and_then(|r| r.get("tableId"))
            .and_then(Value::as_str)
        else {
            continue;
        };
        let url = format!("{api_root}/projects/{project}/datasets/{dataset}/tables/{table_id}");
        let meta = send_json(context, HttpMethod::Get, url, token, None, requests_used)?;
        let fields = meta
            .get("schema")
            .and_then(|s| s.get("fields"))
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let (supported_sync_modes, cursor_field) = if cdc_enabled {
            (
                vec![SyncMode::FullRefresh, SyncMode::Incremental],
                Some(CDC_CURSOR_COLUMN.to_owned()),
            )
        } else {
            (vec![SyncMode::FullRefresh], None)
        };
        streams.push(DiscoveredStream {
            name: table_id.to_owned(),
            namespace: Some(dataset.clone()),
            json_schema: Some(bq_fields_to_json_schema(&fields)),
            schema_is_dynamic: false,
            supported_sync_modes,
            source_mode: None,
            primary_key: Vec::new(),
            cursor_field,
        });
    }
    Ok(streams)
}

/// Longest interval one `CHANGES()` call may cover. The service rejects a
/// longer range between its start and end arguments.
const CHANGE_WINDOW: Duration = Duration::days(1);

/// Distance kept between the current time and every instant this reader asks
/// about. The service refuses a snapshot or an interval end in the future, so
/// the margin absorbs a local clock that runs ahead of the service. It also
/// leaves recently streamed rows time to settle, because the service documents
/// that their change timestamps can be inconsistent for a while.
const SETTLE_MARGIN: Duration = Duration::minutes(10);

fn parse_cdc_timestamp(state: &Value) -> Result<DateTime<Utc>, ExecutionError> {
    let token_str = state
        .get("token")
        .and_then(Value::as_str)
        .or_else(|| state.as_str())
        .ok_or(ExecutionError::SourceCursorInvalid)?;
    let parsed: Value =
        serde_json::from_str(token_str).map_err(|_| ExecutionError::SourceCursorInvalid)?;
    parsed
        .get("timestamp")
        .and_then(Value::as_str)
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc))
        .ok_or(ExecutionError::SourceCursorInvalid)
}

fn bookmark_text(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
}

/// Renders a timestamp as a constant SQL literal. The text comes only from a
/// parsed `DateTime`, so it cannot carry anything but digits and separators.
fn timestamp_literal(at: DateTime<Utc>) -> String {
    format!("TIMESTAMP '{}+00:00'", at.format("%Y-%m-%d %H:%M:%S%.6f"))
}

/// The statement for a first read: the table as it was at exactly `as_of`.
pub(crate) fn snapshot_statement(
    fq_table: &str,
    select_list: &str,
    as_of: DateTime<Utc>,
) -> String {
    format!(
        "SELECT {select_list} FROM {fq_table} FOR SYSTEM_TIME AS OF {}",
        timestamp_literal(as_of)
    )
}

/// The statement for one half-open change interval `[start, end)`.
pub(crate) fn changes_statement(
    fq_table: &str,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
) -> String {
    format!(
        "SELECT * FROM CHANGES(TABLE {fq_table}, {}, {}) ORDER BY _CHANGE_TIMESTAMP ASC",
        timestamp_literal(start),
        timestamp_literal(end)
    )
}

/// Splits `[start, horizon)` into consecutive half-open intervals that are
/// each no longer than [`CHANGE_WINDOW`]. An empty result means there is no
/// change history to read yet.
pub(crate) fn change_intervals(
    start: DateTime<Utc>,
    horizon: DateTime<Utc>,
) -> Vec<(DateTime<Utc>, DateTime<Utc>)> {
    let mut intervals = Vec::new();
    let mut lower = start;
    while lower < horizon {
        let upper = (lower + CHANGE_WINDOW).min(horizon);
        intervals.push((lower, upper));
        lower = upper;
    }
    intervals
}

/// Execute BigQuery `CHANGES()` TVF CDC across selected streams.
///
/// Every read stops at one horizon, ten minutes before the current time. A
/// stream without a committed position is read as one snapshot pinned to that
/// horizon with `FOR SYSTEM_TIME AS OF`, and the horizon is its bookmark, so the
/// rows and the bookmark describe the same instant. A stream with a committed
/// position is read as consecutive half-open intervals of at most one day, from
/// that position up to the horizon. Every statement is read through its last result page, and
/// the new position is proposed only after the last page of the last interval.
#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_cdc(
    context: &mut SourceRunContext<'_>,
    plan: &[Value],
    api_root: &str,
    token: &str,
    location: Option<&str>,
    max_results: u64,
    requests_used: &mut usize,
    outcome: &mut ExecutionOutcome,
) -> Result<(), ExecutionError> {
    let _cdc = runnel_core::sources::CdcRead::start();
    // Bookmarks are stored with microsecond precision, so the instant is
    // truncated first: the snapshot is then pinned to the stored bookmark.
    let now = context.clock.now();
    let now = DateTime::<Utc>::from_timestamp_micros(now.timestamp_micros()).unwrap_or(now);
    let horizon = now - SETTLE_MARGIN;
    let page_limit = match context.mode {
        Mode::Sample { pages } => context.limits.pages.min(pages),
        _ => context.limits.pages,
    };
    let selected_streams = context.selected_streams.clone();
    let mut pages_used = 0usize;
    let mut records_used = 0usize;
    let mut total_bytes = 0usize;

    for selected in selected_streams {
        let query = plan
            .get(selected.source_index)
            .ok_or(ExecutionError::Configuration)?;
        let project = query["project"]
            .as_str()
            .filter(|s| valid_bq_project(s))
            .ok_or(ExecutionError::Configuration)?;
        let dataset = query["dataset"]
            .as_str()
            .filter(|s| valid_bq_ident(s))
            .ok_or(ExecutionError::Configuration)?;
        let table = query["table"]
            .as_str()
            .filter(|s| valid_bq_ident(s))
            .ok_or(ExecutionError::Configuration)?;

        // A full refresh, or a run that may not read incrementally, reads a fresh snapshot and
        // ignores the committed position. It still proposes the snapshot instant afterwards.
        let incremental =
            context.allow_incremental && selected.source_mode == SourceSyncMode::Incremental;
        let committed = if incremental {
            context
                .committed_cursor_states
                .get(&selected.source_index)
                .map(parse_cdc_timestamp)
                .transpose()?
        } else {
            None
        };

        let fq_table = format!("`{project}.{dataset}.{table}`");
        // The columns the pipeline lists: the snapshot selects only them; a change interval is read
        // whole (CHANGES() has no column list) and the rows are narrowed once decoded.
        let selected_columns = runnel_core::sources::columns::from_plan(query)?;
        let select_list =
            runnel_core::sources::columns::select_list(selected_columns.as_deref(), &|name| {
                format!("`{name}`")
            });
        // Each entry is one statement and the bookmark that holds once that
        // statement was read through its last page.
        let statements: Vec<(String, DateTime<Utc>)> = match committed {
            None => vec![(
                snapshot_statement(&fq_table, &select_list, horizon),
                horizon,
            )],
            Some(start) => change_intervals(start, horizon)
                .into_iter()
                .map(|(lower, upper)| (changes_statement(&fq_table, lower, upper), upper))
                .collect(),
        };
        let is_snapshot = committed.is_none();
        let sink_index = selected.source_index;
        let mut reached: Option<DateTime<Utc>> = None;

        for (sql, upper) in statements {
            let mut req = json!({
                "query": sql,
                "useLegacySql": false,
                "maxResults": max_results,
            });
            if let Some(loc) = location {
                req["location"] = Value::String(loc.to_owned());
            }
            let upper_text = bookmark_text(upper);
            run_query_job(
                context,
                api_root,
                project,
                token,
                location,
                max_results,
                req,
                requests_used,
                |context, schema_fields, rows| {
                    if pages_used >= page_limit {
                        return Err(ExecutionError::Budget);
                    }
                    let mut page_records = Vec::with_capacity(rows.len());
                    for wire_row in rows {
                        if records_used >= context.limits.records {
                            return Err(ExecutionError::Budget);
                        }
                        let mut record = decode_bq_row(wire_row, schema_fields)?;
                        let mut position_time = None;
                        if let Some(obj) = record.as_object_mut() {
                            if is_snapshot {
                                obj.insert(CDC_OP_COLUMN.to_owned(), json!("r"));
                                obj.insert(CDC_CURSOR_COLUMN.to_owned(), json!(upper_text));
                                obj.insert(CDC_DELETED_AT_COLUMN.to_owned(), Value::Null);
                            } else {
                                let raw_op = obj
                                    .remove("_CHANGE_TYPE")
                                    .and_then(|v| v.as_str().map(str::to_owned))
                                    .unwrap_or_default();
                                position_time = obj.remove("_CHANGE_TIMESTAMP");
                                let change_ts = position_time
                                    .as_ref()
                                    .and_then(Value::as_str)
                                    .unwrap_or(&upper_text);
                                let op = match raw_op.as_str() {
                                    "INSERT" => "c",
                                    "DELETE" => "d",
                                    _ => "u",
                                };
                                obj.insert(CDC_OP_COLUMN.to_owned(), json!(op));
                                obj.insert(CDC_CURSOR_COLUMN.to_owned(), json!(change_ts));
                                obj.insert(
                                    CDC_DELETED_AT_COLUMN.to_owned(),
                                    if op == "d" {
                                        Value::String(change_ts.to_owned())
                                    } else {
                                        Value::Null
                                    },
                                );
                            }
                            if let Some(listed) = &selected_columns {
                                runnel_core::sources::columns::retain_record(obj, listed);
                            }
                        }
                        let rec_bytes = serde_json::to_vec(&record)
                            .map_err(|_| ExecutionError::Response)?
                            .len();
                        if total_bytes.saturating_add(rec_bytes) > context.limits.total_bytes {
                            return Err(ExecutionError::Budget);
                        }
                        records_used += 1;
                        total_bytes += rec_bytes;
                        context.observe_cdc(record[CDC_OP_COLUMN].as_str(), || {
                            let timestamp = position_time.as_ref()?.as_str()?;
                            DateTime::parse_from_rfc3339(timestamp)
                                .ok()
                                .map(|time| time.with_timezone(&Utc))
                        });
                        page_records.push(record);
                    }
                    let emitted = page_records.len();
                    context.sink.owned_page(sink_index, page_records)?;
                    outcome.report.records += emitted;
                    outcome.report.pages += 1;
                    pages_used += 1;
                    Ok(())
                },
            )?;
            reached = Some(upper);
        }

        // Without a completed statement the committed position stays as it is.
        if let Some(reached) = reached {
            let token_val = json!({ "mode": "cdc", "timestamp": bookmark_text(reached) });
            outcome.set_cursor_candidate(
                selected.source_index,
                CursorStateKind::SyncToken,
                json!({ "state_type": "sync_token", "token": token_val.to_string() }),
            )?;
        }
    }
    outcome.report.requests = *requests_used;
    Ok(())
}

pub(crate) fn bq_fields_to_json_schema(fields: &[Value]) -> Value {
    let mut props = Map::new();
    let mut required = Vec::new();
    for field in fields {
        let Some(name) = field.get("name").and_then(Value::as_str) else {
            continue;
        };
        let mode = field
            .get("mode")
            .and_then(Value::as_str)
            .unwrap_or("NULLABLE");
        let bq_type = field
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("STRING");
        let mut inner = bq_type_to_schema(bq_type, field.get("fields").and_then(Value::as_array));
        if mode.eq_ignore_ascii_case("REPEATED") {
            inner = json!({ "type": "array", "items": inner });
        } else if !mode.eq_ignore_ascii_case("REQUIRED") {
            if let Some(obj) = inner.as_object_mut()
                && let Some(Value::String(t)) = obj.get("type").cloned()
            {
                obj.insert("type".to_owned(), json!([t, "null"]));
            }
        } else {
            required.push(Value::String(name.to_owned()));
        }
        props.insert(name.to_owned(), inner);
    }
    let mut out = json!({
        "type": "object",
        "properties": props,
        "additionalProperties": false,
    });
    if !required.is_empty() {
        out["required"] = Value::Array(required);
    }
    out
}

fn bq_type_to_schema(bq_type: &str, nested: Option<&Vec<Value>>) -> Value {
    match bq_type.to_ascii_uppercase().as_str() {
        "INTEGER" | "INT64" => json!({ "type": "integer" }),
        "FLOAT" | "FLOAT64" | "NUMERIC" | "BIGNUMERIC" => json!({ "type": "number" }),
        "BOOLEAN" | "BOOL" => json!({ "type": "boolean" }),
        "DATE" => json!({ "type": "string", "format": "date" }),
        "TIMESTAMP" | "DATETIME" => json!({ "type": "string", "format": "date-time" }),
        "RECORD" | "STRUCT" => {
            if let Some(children) = nested {
                bq_fields_to_json_schema(children)
            } else {
                json!({ "type": "object" })
            }
        }
        _ => json!({ "type": "string" }),
    }
}

pub(crate) fn decode_bq_row(wire_row: &Value, fields: &[Value]) -> Result<Value, ExecutionError> {
    let cells = wire_row
        .get("f")
        .and_then(Value::as_array)
        .ok_or(ExecutionError::Response)?;
    let mut obj = Map::with_capacity(fields.len());
    for (field, cell) in fields.iter().zip(cells.iter()) {
        let name = field
            .get("name")
            .and_then(Value::as_str)
            .ok_or(ExecutionError::Response)?;
        let val = cell.get("v").unwrap_or(&Value::Null);
        obj.insert(name.to_owned(), decode_bq_cell(val, field));
    }
    Ok(Value::Object(obj))
}

fn decode_bq_cell(val: &Value, field: &Value) -> Value {
    if val.is_null() {
        return Value::Null;
    }
    let mode = field
        .get("mode")
        .and_then(Value::as_str)
        .unwrap_or("NULLABLE");
    if mode.eq_ignore_ascii_case("REPEATED") {
        let mut scalar_field = field.clone();
        if let Some(obj) = scalar_field.as_object_mut() {
            obj.insert("mode".to_owned(), json!("NULLABLE"));
        }
        if let Some(items) = val.as_array() {
            return Value::Array(
                items
                    .iter()
                    .map(|item| decode_bq_cell(item.get("v").unwrap_or(item), &scalar_field))
                    .collect(),
            );
        }
        return Value::Array(Vec::new());
    }
    let bq_type = field
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("STRING");
    match bq_type.to_ascii_uppercase().as_str() {
        "INTEGER" | "INT64" => val
            .as_i64()
            .or_else(|| val.as_str().and_then(|s| s.parse::<i64>().ok()))
            .map_or_else(|| val.clone(), |n| json!(n)),
        "FLOAT" | "FLOAT64" | "NUMERIC" | "BIGNUMERIC" => val
            .as_f64()
            .or_else(|| val.as_str().and_then(|s| s.parse::<f64>().ok()))
            .and_then(serde_json::Number::from_f64)
            .map_or_else(|| val.clone(), Value::Number),
        "BOOLEAN" | "BOOL" => val
            .as_bool()
            .or_else(|| val.as_str().and_then(|s| s.parse::<bool>().ok()))
            .map_or_else(|| val.clone(), Value::Bool),
        "TIMESTAMP" => val
            .as_str()
            .and_then(|s| s.parse::<f64>().ok())
            .and_then(|secs| {
                let whole = secs.floor() as i64;
                let nanos = ((secs - secs.floor()) * 1_000_000_000.0).round() as u32;
                DateTime::<Utc>::from_timestamp(whole, nanos)
            })
            .map_or_else(
                || val.clone(),
                |dt| Value::String(dt.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)),
            ),
        "JSON" => val
            .as_str()
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_else(|| val.clone()),
        "RECORD" | "STRUCT" => {
            if let Some(children) = field.get("fields").and_then(Value::as_array) {
                decode_bq_row(val, children).unwrap_or(Value::Null)
            } else {
                val.clone()
            }
        }
        _ => val.clone(),
    }
}

#[cfg(test)]
#[path = "../tests/unit/source_cdc/tests.rs"]
mod tests;
