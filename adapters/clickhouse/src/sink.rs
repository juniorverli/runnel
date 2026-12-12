//! ClickHouse staging and visibility statement generation + `JSONEachRow` sink.

use crate::client::ClickHouseClient;
use crate::control::{append_query_id, deduplication_token, digest_parts};
use crate::types::{ClickHouseColumn, ClickHouseType, quote_identifier};
use chrono::SecondsFormat;
use runnel_core::commit::WriteMode;
use runnel_core::execution::{ExecutionError, HttpPort};
use runnel_core::mapping::RecordContext;
use runnel_core::output_contract::{
    CONTROL_COLUMNS, Cell, ControlValues, LogicalType, PAYLOAD, PAYLOAD_COLUMN, RowInput,
    canonical_json,
};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

/// The column that ranks the rows of a deduplicated table.
pub const VERSION_COLUMN: &str = "_runnel_version";

/// The staging table of one stream for one attempt. The name is a digest of the connection, the
/// run, the attempt and the stream, so two attempts of a run never share a staging table and a
/// retry cannot load its rows into a table an earlier attempt already exchanged with the target.
pub fn staging_table_name(
    table_prefix: &str,
    connection_id: &str,
    run_id: &str,
    attempt_id: &str,
    stream_key: &str,
) -> String {
    let digest = digest_parts(&[connection_id, run_id, attempt_id, stream_key]);
    format!("{}{}", staging_prefix(table_prefix), &digest[..32])
}

/// The prefix every staging table of this destination carries.
pub fn staging_prefix(table_prefix: &str) -> String {
    format!("{table_prefix}_stg_")
}

pub fn target_table_name(table_prefix: &str, stream_key: &str) -> String {
    format!("{table_prefix}_{stream_key}")
}

/// The columns a table of this write mode holds, as `(name, type)` in physical order.
pub fn physical_layout(
    columns: &[ClickHouseColumn],
    write_mode: WriteMode,
) -> Vec<(String, String)> {
    let mut layout: Vec<(String, String)> = columns
        .iter()
        .map(|c| (c.name.clone(), c.ty.to_sql()))
        .collect();
    if write_mode.is_deduplicated() {
        layout.push((VERSION_COLUMN.to_owned(), "UInt64".to_owned()));
    }
    layout
}

/// Column list and engine clause shared by the target and its staging table. An exchange swaps
/// the two, so the staging table must be a complete table of the target's kind.
fn table_definition(
    columns: &[ClickHouseColumn],
    write_mode: WriteMode,
    primary_key: &[String],
) -> String {
    let cols: Vec<String> = physical_layout(columns, write_mode)
        .iter()
        .map(|(name, ty)| format!("{} {ty}", quote_identifier(name)))
        .collect();
    let engine = if write_mode.is_deduplicated() {
        let order_by = if primary_key.is_empty() {
            "tuple()".to_owned()
        } else {
            let keys: Vec<String> = primary_key.iter().map(|k| quote_identifier(k)).collect();
            format!("({})", keys.join(", "))
        };
        format!("ENGINE = ReplacingMergeTree(`{VERSION_COLUMN}`) ORDER BY {order_by}")
    } else {
        "ENGINE = MergeTree() ORDER BY tuple()".to_owned()
    };
    format!("({}) {engine}", cols.join(", "))
}

/// Create the staging table of one attempt. There is no `IF NOT EXISTS`: a table that already
/// has this name is never reused.
pub fn create_staging_table_sql(
    database: &str,
    staging_table: &str,
    columns: &[ClickHouseColumn],
    write_mode: WriteMode,
    primary_key: &[String],
) -> String {
    format!(
        "CREATE TABLE {}.{} {}",
        quote_identifier(database),
        quote_identifier(staging_table),
        table_definition(columns, write_mode, primary_key)
    )
}

pub fn create_target_table_sql(
    database: &str,
    target_table: &str,
    columns: &[ClickHouseColumn],
    write_mode: WriteMode,
    primary_key: &[String],
) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {}.{} {}",
        quote_identifier(database),
        quote_identifier(target_table),
        table_definition(columns, write_mode, primary_key)
    )
}

/// The statement that makes the staged rows visible. Both overwrite modes exchange the target
/// with a complete staging table, so the previous result stays in place until the replacement
/// is whole and a key that left the origin leaves the target with it.
pub fn visibility_statement_sql(
    database: &str,
    staging_table: &str,
    target_table: &str,
    columns: &[ClickHouseColumn],
    write_mode: WriteMode,
    version: u64,
) -> String {
    let db = quote_identifier(database);
    let stg = quote_identifier(staging_table);
    let tgt = quote_identifier(target_table);
    match write_mode {
        WriteMode::Overwrite | WriteMode::OverwriteDeduped => {
            format!("EXCHANGE TABLES {db}.{tgt} AND {db}.{stg}")
        }
        WriteMode::Append => {
            let col_list: Vec<String> = columns.iter().map(|c| quote_identifier(&c.name)).collect();
            let joined = col_list.join(", ");
            format!("INSERT INTO {db}.{tgt} ({joined}) SELECT {joined} FROM {db}.{stg}")
        }
        WriteMode::AppendDeduped => {
            let col_list: Vec<String> = columns.iter().map(|c| quote_identifier(&c.name)).collect();
            let joined = col_list.join(", ");
            format!(
                "INSERT INTO {db}.{tgt} ({joined}, `{VERSION_COLUMN}`) SELECT {joined}, {version} FROM {db}.{stg}"
            )
        }
    }
}

pub fn drop_table_sql(database: &str, table: &str) -> String {
    format!(
        "DROP TABLE IF EXISTS {}.{}",
        quote_identifier(database),
        quote_identifier(table)
    )
}

/// Output contract v2 columns (`PAYLOAD` + `CONTROL_COLUMNS`) mapped to ClickHouse types.
pub fn contract_columns(use_json_type: bool) -> Vec<ClickHouseColumn> {
    let mut cols = Vec::with_capacity(1 + CONTROL_COLUMNS.len());
    let map_logical = |logical: LogicalType, nullable: bool| {
        let base = match logical {
            LogicalType::Text => ClickHouseType::String,
            LogicalType::Timestamp => ClickHouseType::DateTime64Utc,
            LogicalType::Integer => ClickHouseType::Int64,
            LogicalType::Json => {
                if use_json_type {
                    ClickHouseType::Json
                } else {
                    ClickHouseType::String
                }
            }
        };
        if nullable {
            ClickHouseType::Nullable(Box::new(base))
        } else {
            base
        }
    };
    cols.push(ClickHouseColumn {
        name: PAYLOAD.name.to_owned(),
        ty: map_logical(PAYLOAD.logical_type, PAYLOAD.nullable),
    });
    for col in CONTROL_COLUMNS {
        cols.push(ClickHouseColumn {
            name: col.name.to_owned(),
            ty: map_logical(col.logical_type, col.nullable),
        });
    }
    cols
}

/// Encode one record into a `JSONEachRow` object carrying typed data columns,
/// lossless payload JSON, and all output contract v2 control columns. The control values come
/// from `context`: the generation of the stream from the control table, the load instant of the
/// run and the attempt that writes. `record_index` is the record's position in the stream's
/// extraction.
pub fn encode_clickhouse_row(
    record: &Value,
    data_columns: &[String],
    context: &RecordContext,
    stream_index: usize,
    record_index: usize,
) -> Result<(Value, ControlValues), ExecutionError> {
    let canonical = canonical_json(record).map_err(|_| ExecutionError::Response)?;
    let input = RowInput {
        stream_index,
        record_index,
        canonical: &canonical,
        extracted_at: context.extracted_at,
        context: Some(context),
        content_identity: false,
        changes: &[],
    };
    let ctrl = ControlValues::derive(&input).map_err(|_| ExecutionError::Response)?;
    let mut obj = Map::new();
    for col in data_columns {
        obj.insert(col.clone(), record.get(col).cloned().unwrap_or(Value::Null));
    }
    obj.insert(
        PAYLOAD_COLUMN.to_owned(),
        Value::String(ctrl.payload.clone()),
    );
    for (col, cell) in ctrl.cells() {
        let val = match cell {
            Cell::Text(s) | Cell::Json(s) => Value::String(s),
            Cell::Integer(Some(n)) => Value::Number(n.into()),
            Cell::Integer(None) => Value::Null,
            Cell::Timestamp(ts) => Value::String(ts.to_rfc3339_opts(SecondsFormat::Micros, true)),
        };
        obj.insert(col.name.to_owned(), val);
    }
    Ok((Value::Object(obj), ctrl))
}

pub struct ClickHouseRecordSink {
    pub database: String,
    pub table_prefix: String,
    pub write_mode: WriteMode,
}

impl ClickHouseRecordSink {
    pub fn write_batch(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        staging_table: &str,
        rows: &[Value],
        version: u64,
    ) -> Result<u64, &'static str> {
        if rows.is_empty() {
            return Ok(0);
        }
        let mut ndjson = Vec::new();
        for row in rows {
            match row {
                // A deduplicated table ranks its rows by the version of the run that wrote them.
                Value::Object(object) if self.write_mode.is_deduplicated() => {
                    let mut object = object.clone();
                    object.insert(VERSION_COLUMN.to_owned(), Value::Number(version.into()));
                    serde_json::to_writer(&mut ndjson, &object)
                }
                _ => serde_json::to_writer(&mut ndjson, row),
            }
            .map_err(|_| "json_serialize_failed")?;
            ndjson.push(b'\n');
        }
        let qualified = format!(
            "{}.{}",
            quote_identifier(&self.database),
            quote_identifier(staging_table)
        );
        client.insert_json_each_row(http, &qualified, ndjson, None)?;
        Ok(rows.len() as u64)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn make_visible(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        connection_id: &str,
        run_key: &str,
        stream_key: &str,
        staging_table: &str,
        target_table: &str,
        columns: &[ClickHouseColumn],
        version: u64,
    ) -> Result<(), &'static str> {
        let sql = visibility_statement_sql(
            &self.database,
            staging_table,
            target_table,
            columns,
            self.write_mode,
            version,
        );
        let token = match self.write_mode {
            WriteMode::Overwrite | WriteMode::OverwriteDeduped => None,
            WriteMode::Append | WriteMode::AppendDeduped => {
                Some(deduplication_token(connection_id, run_key, stream_key))
            }
        };
        // An append is named by run and stream, so a retry can find it still running.
        let query_id = match self.write_mode {
            WriteMode::Append | WriteMode::AppendDeduped => {
                Some(append_query_id(connection_id, run_key, stream_key))
            }
            WriteMode::Overwrite | WriteMode::OverwriteDeduped => None,
        };
        client.execute_sql_as(
            http,
            &sql,
            &BTreeMap::new(),
            token.as_deref(),
            query_id.as_deref(),
        )?;
        Ok(())
    }
}
