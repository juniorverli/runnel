//! Bounded native Microsoft SQL Server source-family adapter (`kind: mssql`).
//!
//! Reads tables over TDS 7.3 (`tiberius-ng`) with TLS encryption enabled by
//! default, SQL password or Entra/AAD access-token authentication, full-refresh
//! and incremental (integer or datetime cursor) extraction, schema discovery via
//! `INFORMATION_SCHEMA.COLUMNS`, and bounded resource limits.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use base64::Engine;
use chrono::{Duration as ChronoDuration, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime};
use runnel_core::commit::{CursorStateKind, SourceSyncMode};
use runnel_core::execution::{ExecutionError, ExecutionOutcome, Mode, SyncMode};
use runnel_core::postgres_contract::{CursorKind, CursorValue, parse_datetime, valid_identifier};
use runnel_core::sources::{
    self, SelectedSourceStream, SourceAdapter, SourceCursorKind, SourceDocumentPlan,
    SourceRunContext, SourceStreamDefinition,
};
use serde_json::{Map, Value, json};
use tiberius::{AuthMethod, Client, ColumnData, Config, EncryptionLevel, Row};
use tokio::net::TcpStream;
use tokio_util::compat::TokioAsyncWriteCompatExt;

use crate::quote;

const SOURCE_TYPE: &str = "mssql";
const PAGE_ROWS: usize = 512;
const MAX_STREAMS: usize = 256;

pub struct MssqlSource;

pub fn register_source() -> Result<bool, sources::RegistrationError> {
    sources::register(std::sync::Arc::new(MssqlSource))
}

impl SourceAdapter for MssqlSource {
    fn source_type(&self) -> &'static str {
        SOURCE_TYPE
    }

    fn specification(&self) -> Option<Value> {
        Some(json!({
            "type": "Spec",
            "connection_specification": {
                "type": "object",
                "additionalProperties": false,
                "required": ["host", "database"],
                "properties": {
                    "host": { "type": "string", "minLength": 1, "maxLength": 253 },
                    "port": { "type": "integer", "minimum": 1, "maximum": 65535, "default": 1433 },
                    "database": { "type": "string", "minLength": 1, "maxLength": 128 },
                    "schema": { "type": "string", "minLength": 1, "maxLength": 128, "default": "dbo" },
                    "username": { "type": "string", "minLength": 1, "maxLength": 128 },
                    "password": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Supply using source.secrets.password when username is set."
                    },
                    "access_token": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Supply using source.secrets.access_token for Entra/AAD auth."
                    },
                    "ssl_mode": {
                        "type": "string",
                        "enum": ["verify-full", "disable"],
                        "default": "verify-full"
                    },
                    "replication_method": {
                        "type": "string",
                        "enum": ["standard", "cdc"],
                        "default": "standard",
                        "description": "`standard` reads tables via snapshot/cursor; `cdc` uses SQL Server Change Tracking and reads inside one snapshot-isolation transaction, so the database must have ALLOW_SNAPSHOT_ISOLATION ON. Delivery is at-least-once."
                    },
                    "connect_timeout_seconds": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 60,
                        "default": 10
                    }
                }
            }
        }))
    }

    fn compile_source_document(
        &self,
        source_document: &Value,
        connection: &Value,
    ) -> Result<SourceDocumentPlan, runnel_core::Diagnostic> {
        compile_document(source_document, connection)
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
    connection: &Value,
) -> Result<SourceDocumentPlan, runnel_core::Diagnostic> {
    let config = connection
        .get("config")
        .and_then(Value::as_object)
        .cloned()
        .ok_or_else(|| {
            diag(
                "RNL-MSSQL-CONFIG-INVALID",
                "connection",
                "/config",
                "Connection requires a SQL Server config object.",
            )
        })?;
    if let Some(error) =
        sources::validate_resolved_configuration(SOURCE_TYPE, &Value::Object(config.clone()))
            .into_iter()
            .next()
    {
        return Err(error);
    }
    let ssl_mode = config
        .get("ssl_mode")
        .and_then(Value::as_str)
        .unwrap_or("verify-full");
    if !matches!(ssl_mode, "verify-full" | "disable") {
        return Err(diag(
            "RNL-MSSQL-SSL-MODE-INVALID",
            "connection",
            "/config/ssl_mode",
            "ssl_mode must be verify-full or disable.",
        ));
    }
    let has_username = config
        .get("username")
        .and_then(Value::as_str)
        .is_some_and(|u| !u.trim().is_empty());
    let has_secret = |key: &str| {
        connection
            .get("secrets")
            .and_then(Value::as_object)
            .and_then(|refs| refs.get(key))
            .and_then(Value::as_str)
            .is_some_and(|reference| !reference.trim().is_empty())
    };
    let has_password = has_secret("password");
    let has_token = has_secret("access_token");
    let valid_auth = (has_username && has_password && !has_token)
        || (!has_username && !has_password && has_token);
    if !valid_auth {
        return Err(diag(
            "RNL-MSSQL-AUTH-INVALID",
            "connection",
            "/secrets",
            "SQL Server source requires either username + secrets.password or secrets.access_token.",
        ));
    }
    let default_schema = config
        .get("schema")
        .and_then(Value::as_str)
        .unwrap_or("dbo");
    if !valid_identifier(default_schema) {
        return Err(diag(
            "RNL-MSSQL-IDENTIFIER-INVALID",
            "connection",
            "/config/schema",
            "SQL Server default schema must be a safe SQL identifier.",
        ));
    }

    reject_unknown(
        document,
        &["api_version", "kind", "streams"],
        "source",
        "",
        "RNL-MSSQL-SOURCE-INVALID",
    )?;
    if let Some(api_version) = document.get("api_version")
        && api_version.as_str() != Some("runnel/v1")
    {
        return Err(diag(
            "RNL-MSSQL-SOURCE-INVALID",
            "source",
            "/api_version",
            "Source api_version must be runnel/v1.",
        ));
    }
    if document.get("kind").and_then(Value::as_str) != Some(SOURCE_TYPE) {
        return Err(diag(
            "RNL-MSSQL-SOURCE-INVALID",
            "source",
            "/kind",
            "Source kind must be mssql.",
        ));
    }
    let cdc_enabled = config.get("replication_method").and_then(Value::as_str) == Some("cdc");
    if document.get("streams").is_none() {
        return crate::cdc::compile_dynamic_document(connection, default_schema, cdc_enabled);
    }
    let definitions = document
        .get("streams")
        .and_then(Value::as_array)
        .filter(|s| !s.is_empty() && s.len() <= MAX_STREAMS)
        .ok_or_else(|| {
            diag(
                "RNL-MSSQL-STREAMS-INVALID",
                "source",
                "/streams",
                "SQL Server source must define between 1 and 256 streams.",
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
            "RNL-MSSQL-STREAM-INVALID",
        )?;
        let name = item
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                diag(
                    "RNL-MSSQL-STREAM-INVALID",
                    "source",
                    format!("{path}/name"),
                    "Stream name must be a non-empty string.",
                )
            })?;
        if !valid_identifier(name) {
            return Err(diag(
                "RNL-MSSQL-IDENTIFIER-INVALID",
                "source",
                format!("{path}/name"),
                "Stream name must be a safe SQL identifier.",
            ));
        }
        if !names.insert(name.to_owned()) {
            return Err(diag(
                "RNL-MSSQL-STREAM-DUPLICATE",
                "source",
                format!("{path}/name"),
                "Duplicate SQL Server stream name.",
            ));
        }
        let schema = match item.get("schema") {
            None => default_schema,
            Some(v) => v.as_str().ok_or_else(|| {
                diag(
                    "RNL-MSSQL-STREAM-INVALID",
                    "source",
                    format!("{path}/schema"),
                    "Stream schema must be a string.",
                )
            })?,
        };
        if !valid_identifier(schema) {
            return Err(diag(
                "RNL-MSSQL-IDENTIFIER-INVALID",
                "source",
                format!("{path}/schema"),
                "Stream schema must be a safe SQL identifier.",
            ));
        }
        let table = match item.get("table") {
            None => name,
            Some(v) => v.as_str().ok_or_else(|| {
                diag(
                    "RNL-MSSQL-STREAM-INVALID",
                    "source",
                    format!("{path}/table"),
                    "Stream table must be a string.",
                )
            })?,
        };
        if !valid_identifier(table) {
            return Err(diag(
                "RNL-MSSQL-IDENTIFIER-INVALID",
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
                    "RNL-MSSQL-SCHEMA-INVALID",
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

    let selected_streams = parse_selection(connection, &streams)?;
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
                "RNL-MSSQL-PRIMARY-KEY-INVALID",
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
                    "RNL-MSSQL-PRIMARY-KEY-INVALID",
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
                "RNL-MSSQL-CURSOR-INVALID",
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
            "RNL-MSSQL-CURSOR-KIND-INVALID",
            "source",
            format!("{stream_path}/cursor_kind"),
            "cursor_kind requires cursor_field.",
        )),
        (Some(v), true) => match v.as_str() {
            Some("incrementing") => Ok(Some(CursorKind::Incrementing)),
            Some("datetime") => Ok(Some(CursorKind::Datetime)),
            _ => Err(diag(
                "RNL-MSSQL-CURSOR-KIND-INVALID",
                "source",
                format!("{stream_path}/cursor_kind"),
                "cursor_kind must be incrementing or datetime.",
            )),
        },
    }
}

fn parse_selection(
    connection: &Value,
    streams: &[SourceStreamDefinition],
) -> Result<Vec<SelectedSourceStream>, runnel_core::Diagnostic> {
    let Some(entries) = connection.get("streams").and_then(Value::as_array) else {
        return Ok((0..streams.len())
            .map(|source_index| SelectedSourceStream {
                source_index,
                sync_mode: SyncMode::FullRefresh,
            })
            .collect());
    };
    if entries.is_empty() {
        return Err(diag(
            "RNL-MSSQL-SELECTION-INVALID",
            "connection",
            "/streams",
            "Connection must select at least one stream.",
        ));
    }
    let mut seen = BTreeSet::new();
    let mut selected = Vec::with_capacity(entries.len());
    for (idx, entry) in entries.iter().enumerate() {
        let path = format!("/streams/{idx}");
        let name = entry.get("name").and_then(Value::as_str).ok_or_else(|| {
            diag(
                "RNL-MSSQL-SELECTION-INVALID",
                "connection",
                format!("{path}/name"),
                "Selected stream must have a string name.",
            )
        })?;
        let source_index = streams.iter().position(|s| s.name == name).ok_or_else(|| {
            diag(
                "RNL-MSSQL-SELECTION-INVALID",
                "connection",
                format!("{path}/name"),
                "Selected stream is not declared in the SQL Server source document.",
            )
        })?;
        if !seen.insert(source_index) {
            return Err(diag(
                "RNL-MSSQL-SELECTION-INVALID",
                "connection",
                format!("{path}/name"),
                "Duplicate selected stream in connection.",
            ));
        }
        let sync_mode = match entry.get("sync_mode").and_then(Value::as_str) {
            None | Some("full_refresh") => SyncMode::FullRefresh,
            Some("incremental") => {
                if streams[source_index].cursor_field.is_none() {
                    return Err(diag(
                        "RNL-MSSQL-SELECTION-INVALID",
                        "connection",
                        format!("{path}/sync_mode"),
                        "Incremental sync_mode requires cursor_field on the stream.",
                    ));
                }
                SyncMode::Incremental
            }
            Some(_) => {
                return Err(diag(
                    "RNL-MSSQL-SELECTION-INVALID",
                    "connection",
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
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let host = context
        .config
        .get("host")
        .and_then(Value::as_str)
        .ok_or(ExecutionError::Configuration)?
        .to_owned();
    let port = context
        .config
        .get("port")
        .and_then(Value::as_u64)
        .and_then(|p| u16::try_from(p).ok())
        .unwrap_or(1433);
    let database = context
        .config
        .get("database")
        .and_then(Value::as_str)
        .ok_or(ExecutionError::Configuration)?
        .to_owned();
    let ssl_mode = context
        .config
        .get("ssl_mode")
        .and_then(Value::as_str)
        .unwrap_or("verify-full");
    let plaintext = match ssl_mode {
        "verify-full" => false,
        "disable" => true,
        _ => return Err(ExecutionError::Configuration),
    };
    let connect_timeout = Duration::from_secs(
        context
            .config
            .get("connect_timeout_seconds")
            .and_then(Value::as_u64)
            .unwrap_or(10),
    );

    let mut secret_pins = BTreeMap::new();
    let auth = if let Some(username) = context.config.get("username").and_then(Value::as_str) {
        let password_ref = context
            .secret_references
            .get("password")
            .ok_or(ExecutionError::Secret)?;
        let secret = context.secrets.access(password_ref, connect_timeout)?;
        if !secret.version.is_empty() {
            secret_pins.insert((**password_ref).to_owned(), secret.version);
        }
        AuthMethod::sql_server(username, secret.value)
    } else {
        let token_ref = context
            .secret_references
            .get("access_token")
            .ok_or(ExecutionError::Secret)?;
        let secret = context.secrets.access(token_ref, connect_timeout)?;
        if !secret.version.is_empty() {
            secret_pins.insert((**token_ref).to_owned(), secret.version);
        }
        AuthMethod::aad_token(secret.value)
    };
    if let Some(lease) = context.lease_supervisor.as_deref_mut()
        && !secret_pins.is_empty()
    {
        lease.record_secret_versions(&secret_pins, context.clock.now())?;
    }

    let mut tds_config = Config::new();
    tds_config.host(&host);
    tds_config.port(port);
    tds_config.database(&database);
    tds_config.encryption(if plaintext {
        EncryptionLevel::NotSupported
    } else {
        EncryptionLevel::On
    });
    tds_config.authentication(auth);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| ExecutionError::Http)?;
    let mut client = runtime.block_on(async {
        tokio::time::timeout(connect_timeout, async {
            let tcp = TcpStream::connect((host.as_str(), port))
                .await
                .map_err(|_| ExecutionError::Http)?;
            if plaintext && !tcp.peer_addr().is_ok_and(|peer| peer.ip().is_loopback()) {
                return Err(ExecutionError::Configuration);
            }
            Client::connect(tds_config, tcp.compat_write())
                .await
                .map_err(|_| ExecutionError::Http)
        })
        .await
        .map_err(|_| ExecutionError::Deadline)?
    })?;

    let mut outcome = ExecutionOutcome::new();
    outcome.secret_pins.extend(secret_pins);
    let dynamic_catalog = context
        .adapter_plan
        .and_then(|v| v.get("dynamic_catalog"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let cdc_enabled = context
        .config
        .get("replication_method")
        .and_then(Value::as_str)
        == Some("cdc");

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
            let count: i32 = runtime
                .block_on(async {
                    let row = client
                        .query(
                            "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = @P1 AND TABLE_NAME = @P2",
                            &[&schema, &table],
                        )
                        .await
                        .map_err(|_| ExecutionError::Http)?
                        .into_row()
                        .await
                        .map_err(|_| ExecutionError::Http)?;
                    Ok::<i32, ExecutionError>(
                        row.and_then(|r| r.get::<i32, _>(0)).unwrap_or(0),
                    )
                })?;
            if count == 0 {
                return Err(ExecutionError::Response);
            }
        }
        if cdc_enabled {
            let mut session = crate::cdc::ClientSession {
                runtime: &runtime,
                client: &mut client,
            };
            crate::cdc::require_snapshot_isolation(&mut session)?;
        }
        return Ok(outcome);
    }

    if matches!(context.mode, Mode::Discover) {
        if dynamic_catalog || context.selected_streams.is_empty() {
            outcome.discovered_streams =
                crate::cdc::discover_catalog(&runtime, &mut client, cdc_enabled)?;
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
                let discovered = discover_table_schema(&runtime, &mut client, schema, table)?;
                outcome
                    .discovered_schemas
                    .insert(selected.source_index, discovered);
            }
        }
        return Ok(outcome);
    }

    if cdc_enabled {
        let mut session = crate::cdc::ClientSession {
            runtime: &runtime,
            client: &mut client,
        };
        crate::cdc::execute_cdc(&mut session, &mut context, &plan, &mut outcome)?;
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

        let table_sql = format!(
            "{}.{}",
            quote(schema).map_err(|_| ExecutionError::Configuration)?,
            quote(table).map_err(|_| ExecutionError::Configuration)?
        );
        let rows: Vec<Row> = if incremental {
            let cursor_col = quote(cursor_field.ok_or(ExecutionError::Configuration)?)
                .map_err(|_| ExecutionError::Configuration)?;
            match &committed_cursor {
                Some(CursorValue::Integer(n)) => {
                    let sql = format!(
                        "SELECT * FROM {table_sql} WHERE {cursor_col} > @P1 ORDER BY {cursor_col} ASC"
                    );
                    runtime.block_on(async {
                        client
                            .query(&sql, &[n])
                            .await
                            .map_err(|_| ExecutionError::Http)?
                            .into_first_result()
                            .await
                            .map_err(|_| ExecutionError::Http)
                    })?
                }
                Some(CursorValue::Datetime(dt)) => {
                    let iso = dt.to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
                    let sql = format!(
                        "SELECT * FROM {table_sql} WHERE {cursor_col} > TRY_CONVERT(DATETIMEOFFSET(6), @P1) ORDER BY {cursor_col} ASC"
                    );
                    runtime.block_on(async {
                        client
                            .query(&sql, &[&iso.as_str()])
                            .await
                            .map_err(|_| ExecutionError::Http)?
                            .into_first_result()
                            .await
                            .map_err(|_| ExecutionError::Http)
                    })?
                }
                None => {
                    let sql = format!("SELECT * FROM {table_sql} ORDER BY {cursor_col} ASC");
                    runtime.block_on(async {
                        client
                            .query(&sql, &[])
                            .await
                            .map_err(|_| ExecutionError::Http)?
                            .into_first_result()
                            .await
                            .map_err(|_| ExecutionError::Http)
                    })?
                }
            }
        } else {
            let sql = format!("SELECT * FROM {table_sql}");
            runtime.block_on(async {
                client
                    .query(&sql, &[])
                    .await
                    .map_err(|_| ExecutionError::Http)?
                    .into_first_result()
                    .await
                    .map_err(|_| ExecutionError::Http)
            })?
        };

        let mut batch: Vec<Value> = Vec::with_capacity(PAGE_ROWS);
        let mut batch_bytes = 0usize;
        let mut max_cursor: Option<CursorValue> = None;

        for row in rows {
            if records_used >= context.limits.records {
                return Err(ExecutionError::Budget);
            }
            let record = row_to_json(row);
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

fn discover_table_schema(
    runtime: &tokio::runtime::Runtime,
    client: &mut Client<tokio_util::compat::Compat<TcpStream>>,
    schema: &str,
    table: &str,
) -> Result<Value, ExecutionError> {
    let rows: Vec<Row> = runtime.block_on(async {
        client
            .query(
                "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE \
                 FROM INFORMATION_SCHEMA.COLUMNS \
                 WHERE TABLE_SCHEMA = @P1 AND TABLE_NAME = @P2 \
                 ORDER BY ORDINAL_POSITION",
                &[&schema, &table],
            )
            .await
            .map_err(|_| ExecutionError::Http)?
            .into_first_result()
            .await
            .map_err(|_| ExecutionError::Http)
    })?;
    if rows.is_empty() {
        return Err(ExecutionError::Response);
    }
    let mut props = Map::new();
    let mut required = Vec::new();
    for row in rows {
        let name = row
            .get::<&str, _>(0)
            .ok_or(ExecutionError::Response)?
            .to_owned();
        let data_type = row.get::<&str, _>(1).ok_or(ExecutionError::Response)?;
        let is_nullable = row.get::<&str, _>(2).unwrap_or("YES");
        let nullable = is_nullable.eq_ignore_ascii_case("YES");
        let (json_type, format) = mssql_type_to_json_schema(data_type);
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

pub(crate) fn mssql_type_to_json_schema(data_type: &str) -> (&'static str, Option<&'static str>) {
    match data_type.to_ascii_lowercase().as_str() {
        "bit" => ("boolean", None),
        "tinyint" | "smallint" | "int" | "bigint" => ("integer", None),
        "float" | "real" | "decimal" | "numeric" | "money" | "smallmoney" => ("number", None),
        "date" => ("string", Some("date")),
        "datetime" | "datetime2" | "smalldatetime" | "datetimeoffset" => {
            ("string", Some("date-time"))
        }
        _ => ("string", None),
    }
}

pub(crate) fn row_to_json(row: Row) -> Value {
    let names: Vec<String> = row.columns().iter().map(|c| c.name().to_owned()).collect();
    let mut obj = Map::with_capacity(names.len());
    for (name, cell) in names.into_iter().zip(row) {
        obj.insert(name, column_data_to_json(cell));
    }
    Value::Object(obj)
}

fn column_data_to_json(cell: ColumnData<'_>) -> Value {
    match cell {
        ColumnData::U8(v) => v.map_or(Value::Null, |n| json!(n)),
        ColumnData::I16(v) => v.map_or(Value::Null, |n| json!(n)),
        ColumnData::I32(v) => v.map_or(Value::Null, |n| json!(n)),
        ColumnData::I64(v) => v.map_or(Value::Null, |n| json!(n)),
        ColumnData::F32(v) => v
            .and_then(|f| serde_json::Number::from_f64(f64::from(f)))
            .map_or(Value::Null, Value::Number),
        ColumnData::F64(v) => v
            .and_then(serde_json::Number::from_f64)
            .map_or(Value::Null, Value::Number),
        ColumnData::Bit(v) => v.map_or(Value::Null, Value::Bool),
        ColumnData::String(v) => v.map_or(Value::Null, |s| Value::String(s.into_owned())),
        ColumnData::Guid(v) => v.map_or(Value::Null, |g| Value::String(g.to_string())),
        ColumnData::Binary(v) => v.map_or(Value::Null, |b| {
            Value::String(base64::engine::general_purpose::STANDARD.encode(b.as_ref()))
        }),
        ColumnData::Numeric(v) => v.map_or(Value::Null, |n| {
            let s = n.to_string();
            s.parse::<f64>()
                .ok()
                .and_then(serde_json::Number::from_f64)
                .map_or_else(|| Value::String(s), Value::Number)
        }),
        ColumnData::Xml(v) => v.map_or(Value::Null, |x| Value::String(x.as_ref().to_string())),
        ColumnData::Date(v) => v.and_then(tds_date_to_naive).map_or(Value::Null, |d| {
            Value::String(d.format("%Y-%m-%d").to_string())
        }),
        ColumnData::Time(v) => v.and_then(tds_time_to_naive).map_or(Value::Null, |t| {
            Value::String(t.format("%H:%M:%S%.f").to_string())
        }),
        ColumnData::DateTime(v) => v.and_then(tds_datetime_to_naive).map_or(Value::Null, |dt| {
            Value::String(
                dt.and_utc()
                    .to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
            )
        }),
        ColumnData::SmallDateTime(v) => {
            v.and_then(tds_smalldatetime_to_naive)
                .map_or(Value::Null, |dt| {
                    Value::String(
                        dt.and_utc()
                            .to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
                    )
                })
        }
        ColumnData::DateTime2(v) => v
            .and_then(tds_datetime2_to_naive)
            .map_or(Value::Null, |dt| {
                Value::String(
                    dt.and_utc()
                        .to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
                )
            }),
        ColumnData::DateTimeOffset(v) => v
            .and_then(|dto| {
                let naive = tds_datetime2_to_naive(dto.datetime2())?;
                let offset = FixedOffset::east_opt(i32::from(dto.offset()) * 60)?;
                let local = naive + ChronoDuration::minutes(i64::from(dto.offset()));
                let dt = chrono::DateTime::<FixedOffset>::from_naive_utc_and_offset(naive, offset);
                let _ = local;
                Some(Value::String(
                    dt.to_utc()
                        .to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
                ))
            })
            .unwrap_or(Value::Null),
    }
}

fn tds_date_to_naive(date: tiberius::time::Date) -> Option<NaiveDate> {
    NaiveDate::from_ymd_opt(1, 1, 1)?
        .checked_add_signed(ChronoDuration::days(i64::from(date.days())))
}

fn tds_time_to_naive(time: tiberius::time::Time) -> Option<NaiveTime> {
    let nanos = time.increments() * 10_u64.pow(9_u32.saturating_sub(u32::from(time.scale())));
    let secs = (nanos / 1_000_000_000) as u32;
    let sub_nanos = (nanos % 1_000_000_000) as u32;
    NaiveTime::from_num_seconds_from_midnight_opt(secs, sub_nanos)
}

fn tds_datetime_to_naive(dt: tiberius::time::DateTime) -> Option<NaiveDateTime> {
    let base = NaiveDate::from_ymd_opt(1900, 1, 1)?
        .checked_add_signed(ChronoDuration::days(i64::from(dt.days())))?;
    let millis = (i64::from(dt.seconds_fragments()) * 1000) / 300;
    base.and_hms_opt(0, 0, 0)?
        .checked_add_signed(ChronoDuration::milliseconds(millis))
}

fn tds_smalldatetime_to_naive(dt: tiberius::time::SmallDateTime) -> Option<NaiveDateTime> {
    let base = NaiveDate::from_ymd_opt(1900, 1, 1)?
        .checked_add_signed(ChronoDuration::days(i64::from(dt.days())))?;
    base.and_hms_opt(0, 0, 0)?
        .checked_add_signed(ChronoDuration::minutes(i64::from(dt.seconds_fragments())))
}

fn tds_datetime2_to_naive(dt: tiberius::time::DateTime2) -> Option<NaiveDateTime> {
    let date = tds_date_to_naive(dt.date())?;
    let time = tds_time_to_naive(dt.time())?;
    Some(NaiveDateTime::new(date, time))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mssql_source_compiles_with_password_or_token_and_refuses_invalid_auth() {
        let _ = register_source();
        let doc = json!({
            "api_version": "runnel/v1",
            "kind": "mssql",
            "streams": [{
                "name": "orders",
                "schema": "sales",
                "primary_key": ["id"],
                "cursor_field": "id",
                "cursor_kind": "incrementing"
            }]
        });
        let missing_auth = json!({
            "config": { "host": "127.0.0.1", "database": "app", "username": "sa" },
            "streams": [{ "name": "orders", "sync_mode": "incremental" }]
        });
        let err = compile_document(&doc, &missing_auth).expect_err("must require password secret");
        assert_eq!(err.code, "RNL-MSSQL-AUTH-INVALID");

        let valid_password = json!({
            "config": {
                "host": "127.0.0.1",
                "port": 1433,
                "database": "app",
                "username": "sa",
                "ssl_mode": "disable"
            },
            "secrets": { "password": "env:MSSQL_PASSWORD" },
            "streams": [{ "name": "orders", "sync_mode": "incremental" }]
        });
        let plan = compile_document(&doc, &valid_password).expect("valid password auth");
        assert_eq!(plan.streams[0].namespace.as_deref(), Some("sales"));
        assert_eq!(
            plan.streams[0].cursor_kind,
            Some(SourceCursorKind::Incrementing)
        );

        let valid_token = json!({
            "config": { "host": "sql.example.net", "database": "app" },
            "secrets": { "access_token": "env:MSSQL_TOKEN" },
            "streams": [{ "name": "orders", "sync_mode": "full_refresh" }]
        });
        assert!(compile_document(&doc, &valid_token).is_ok());
    }
}
