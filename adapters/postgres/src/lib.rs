//! Bounded PostgreSQL source-family adapter.
//!
//! The source document is Runnel-native and describes only table/query
//! metadata. Pipeline secrets are supplied separately by the project
//! pipeline and are resolved at execution time.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use postgres::Config;
use postgres::config::SslMode;
use postgres::types::{Kind, Type};
use runnel_core::execution::{ExecutionError, ExecutionOutcome, SyncMode};
use runnel_core::postgres_contract::{
    CursorKind, CursorValue, PostgresJsonKind, PostgresSslMode, parse_datetime, valid_identifier,
};
use runnel_core::sources::{
    self, SelectedSourceStream, SourceAdapter, SourceCursorKind, SourceDocumentPlan,
    SourceRunContext, SourceStreamDefinition,
};
use serde_json::{Value, json};

use document_fields::{diag, reject_unknown, string, string_array};

const SOURCE_TYPE: &str = "postgres";
const PAGE_ROWS: usize = 512;
const MAX_STREAMS: usize = 256;

fn query_cursor_kind(plan: &Value) -> Result<CursorKind, ExecutionError> {
    match plan.get("cursor_kind").and_then(Value::as_str) {
        None | Some("incrementing") => Ok(CursorKind::Incrementing),
        Some("datetime") => Ok(CursorKind::Datetime),
        Some(_) => Err(ExecutionError::Configuration),
    }
}

mod cdc;
mod connect;
#[cfg(feature = "destination")]
pub mod destination;
mod document_fields;
mod json;

use connect::{connect_client, parse_client_auth};

pub struct PostgresSource;

pub fn register() -> Result<bool, sources::RegistrationError> {
    sources::register(std::sync::Arc::new(PostgresSource))
}

impl SourceAdapter for PostgresSource {
    fn source_type(&self) -> &'static str {
        SOURCE_TYPE
    }

    fn specification(&self) -> Option<Value> {
        Some(json!({
            "type": "Spec",
            "connection_specification": {
                "type": "object",
                "additionalProperties": false,
                "required": ["host", "database", "username"],
                "properties": {
                    "host": {"type": "string", "minLength": 1, "maxLength": 253},
                    "port": {"type": "integer", "minimum": 1, "maximum": 65535, "default": 5432},
                    "database": {"type": "string", "minLength": 1, "maxLength": 63},
                    "username": {"type": "string", "minLength": 1, "maxLength": 128},
                    "password": {"type": "string", "minLength": 1, "description": "Supply using source.secrets.password."},
                    "client_certificate": {"type": "string", "minLength": 1, "description": "PEM client certificate; supply using source.secrets.client_certificate together with client_key."},
                    "client_key": {"type": "string", "minLength": 1, "description": "PEM client private key; supply using source.secrets.client_key together with client_certificate."},
                    "ssl_mode": {"type": "string", "enum": ["verify-full", "disable"], "default": "verify-full"},
                    "auth": {"type": "string", "enum": ["password", "gcp_iam"], "default": "password", "description": "`password` uses secrets.password; `gcp_iam` uses an Application Default Credentials token and needs a build with the gcp-iam feature."},
                    "replication_method": {"type": "string", "enum": ["standard", "cdc"], "default": "standard", "description": "`standard` reads tables via snapshot/cursor; `cdc` streams WAL changes from a logical replication slot."},
                    "replication_slot": {"type": "string", "minLength": 1, "maxLength": 63, "description": "Prefix of the logical replication slot name when replication_method is cdc; each pipeline completes it with a digest of its id."},
                    "schemas": {"type": "array", "items": {"type": "string", "minLength": 1, "maxLength": 63}, "description": "Optional schema filter for dynamic catalog discovery."},
                    "connect_timeout_seconds": {"type": "integer", "minimum": 1, "maximum": 60, "default": 10},
                    "statement_timeout_seconds": {"type": "integer", "minimum": 1, "maximum": 3600, "default": 120}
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

#[cfg(feature = "gcp-iam")]
const CLOUD_SQL_LOGIN_SCOPE: &str = "https://www.googleapis.com/auth/sqlservice.login";

fn validate_auth_tls(auth: &str, ssl_mode: PostgresSslMode) -> Result<(), runnel_core::Diagnostic> {
    if auth == "gcp_iam" && ssl_mode == PostgresSslMode::Disable {
        return Err(diag(
            "RNL-POSTGRES-IAM-NEEDS-TLS",
            "pipeline",
            "/config/ssl_mode",
            "GCP IAM authentication requires TLS. Set ssl_mode to verify-full.",
        ));
    }
    Ok(())
}

/// A name as a PostgreSQL quoted identifier: embedded quotes are doubled, so the name cannot end
/// the identifier early whatever it contains.
pub(crate) fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Whether the server can hold this name as a quoted identifier.
pub(crate) fn quotable_identifier(name: &str) -> bool {
    !name.is_empty() && name.len() <= 63 && !name.chars().any(char::is_control)
}

struct CheckStatements<'a> {
    /// The table as the stream reads it: every column, or only the `columns` the pipeline lists.
    table: String,
    /// `SELECT *` of the table, only for a stream that lists `columns`: it proves each listed
    /// column exists.
    all_columns: Option<String>,
    /// The `columns` the pipeline lists for the stream.
    selected: Option<Vec<String>>,
    columns: Option<String>,
    cursor_field: Option<&'a str>,
}

/// The statements `check` prepares for one stream: the table itself, and the declared key and
/// cursor columns when there are any. A change-capture cursor is synthetic, not a column.
fn check_statements(
    query_plan: &Value,
    cdc_enabled: bool,
) -> Result<CheckStatements<'_>, ExecutionError> {
    let name = |key: &str| {
        query_plan[key]
            .as_str()
            .filter(|name| quotable_identifier(name))
            .ok_or(ExecutionError::Configuration)
    };
    let table_sql = format!(
        "{}.{}",
        quote_identifier(name("schema")?),
        quote_identifier(name("table")?)
    );
    let mut columns = query_plan["primary_key"]
        .as_array()
        .ok_or(ExecutionError::Configuration)?
        .iter()
        .map(|field| {
            field
                .as_str()
                .filter(|name| quotable_identifier(name))
                .map(quote_identifier)
                .ok_or(ExecutionError::Configuration)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let cursor_field = if cdc_enabled {
        None
    } else {
        query_plan.get("cursor_field").and_then(Value::as_str)
    };
    if let Some(cursor) = cursor_field {
        if !quotable_identifier(cursor) {
            return Err(ExecutionError::Configuration);
        }
        columns.push(quote_identifier(cursor));
    }
    let selected = runnel_core::sources::columns::from_plan(query_plan)?;
    let select_list =
        runnel_core::sources::columns::select_list(selected.as_deref(), &quote_identifier);
    Ok(CheckStatements {
        table: format!("SELECT {select_list} FROM {table_sql} LIMIT 0"),
        all_columns: selected
            .is_some()
            .then(|| format!("SELECT * FROM {table_sql} LIMIT 0")),
        selected,
        columns: (!columns.is_empty())
            .then(|| format!("SELECT {} FROM {table_sql} LIMIT 0", columns.join(", "))),
        cursor_field,
    })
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
                "RNL-POSTGRES-CONFIG-INVALID",
                "pipeline",
                "/config",
                "Pipeline requires a PostgreSQL config object.",
            )
        })?;
    if let Some(error) =
        sources::validate_resolved_configuration(SOURCE_TYPE, &Value::Object(config))
            .into_iter()
            .next()
    {
        return Err(error);
    }
    let auth = pipeline
        .get("config")
        .and_then(|config| config.get("auth"))
        .and_then(Value::as_str)
        .unwrap_or("password");
    let ssl_mode = PostgresSslMode::parse(
        pipeline
            .get("config")
            .and_then(|config| config.get("ssl_mode")),
    )
    .ok_or_else(|| {
        diag(
            "RNL-POSTGRES-SSL-MODE-INVALID",
            "pipeline",
            "/config/ssl_mode",
            "ssl_mode must be verify-full or disable.",
        )
    })?;
    validate_auth_tls(auth, ssl_mode)?;
    let has_password_ref = pipeline
        .get("secrets")
        .and_then(Value::as_object)
        .and_then(|refs| refs.get("password"))
        .and_then(Value::as_str)
        .is_some_and(|reference| !reference.trim().is_empty());
    match auth {
        "password" if !has_password_ref => {
            return Err(diag(
                "RNL-POSTGRES-PASSWORD-REFERENCE-MISSING",
                "pipeline",
                "/secrets/password",
                "PostgreSQL password must be supplied through a secret reference.",
            ));
        }
        "gcp_iam" if !cfg!(feature = "gcp-iam") => {
            return Err(diag(
                "RNL-POSTGRES-IAM-NOT-COMPILED",
                "pipeline",
                "/config/auth",
                "GCP IAM authentication needs a build with the gcp-iam feature.",
            ));
        }
        "password" | "gcp_iam" => {}
        _ => {
            return Err(diag(
                "RNL-POSTGRES-AUTH-INVALID",
                "pipeline",
                "/config/auth",
                "auth must be password or gcp_iam.",
            ));
        }
    }
    let secret_reference = |name: &str| {
        pipeline
            .get("secrets")
            .and_then(Value::as_object)
            .and_then(|refs| refs.get(name))
            .and_then(Value::as_str)
            .is_some_and(|reference| !reference.trim().is_empty())
    };
    let has_certificate = secret_reference("client_certificate");
    let has_key = secret_reference("client_key");
    if has_certificate != has_key {
        return Err(diag(
            "RNL-POSTGRES-CLIENT-CERTIFICATE-INCOMPLETE",
            "pipeline",
            "/secrets/client_certificate",
            "Client authentication needs both client_certificate and client_key secret references.",
        ));
    }
    if has_certificate && ssl_mode == PostgresSslMode::Disable {
        return Err(diag(
            "RNL-POSTGRES-CLIENT-CERTIFICATE-NEEDS-TLS",
            "pipeline",
            "/config/ssl_mode",
            "Client authentication needs TLS; ssl_mode disable is not compatible with a client certificate.",
        ));
    }
    reject_unknown(
        document,
        &["api_version", "kind", "streams"],
        "source",
        "",
        "RNL-POSTGRES-SOURCE-INVALID",
    )?;
    if document.get("kind").and_then(Value::as_str) != Some("postgres") {
        return Err(diag(
            "RNL-POSTGRES-SOURCE-INVALID",
            "source",
            "/kind",
            "Source kind must be postgres.",
        ));
    }
    let cdc_enabled = pipeline
        .get("config")
        .and_then(|c| c.get("replication_method"))
        .and_then(Value::as_str)
        == Some("cdc");
    // Dynamic mode: when the source document omits `streams`, tables are either named directly in
    // `pipeline.streams` or discovered dynamically from `information_schema` during `discover`.
    if document.get("streams").is_none() {
        return cdc::compile_dynamic_document(pipeline, cdc_enabled);
    }
    let definitions = document
        .get("streams")
        .and_then(Value::as_array)
        .filter(|s| !s.is_empty() && s.len() <= MAX_STREAMS)
        .ok_or_else(|| {
            diag(
                "RNL-POSTGRES-STREAMS-INVALID",
                "source",
                "/streams",
                "PostgreSQL source must define between 1 and 256 streams.",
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
            "RNL-POSTGRES-STREAM-INVALID",
        )?;
        let name = string(item, "name", &path)?;
        let schema = match item.get("schema") {
            None => "public",
            Some(value) => value.as_str().ok_or_else(|| {
                diag(
                    "RNL-POSTGRES-STREAM-INVALID",
                    "source",
                    &path,
                    "schema must be a string.",
                )
            })?,
        };
        let table = string(item, "table", &path)?;
        if !valid_identifier(schema) || !valid_identifier(table) || !valid_identifier(name) {
            return Err(diag(
                "RNL-POSTGRES-IDENTIFIER-INVALID",
                "source",
                &path,
                "Schema, table, and stream names must be simple PostgreSQL identifiers (letters or underscore first; then letters, digits, or underscore).",
            ));
        }
        if !names.insert(name.to_owned()) {
            return Err(diag(
                "RNL-POSTGRES-STREAM-DUPLICATE",
                "source",
                &path,
                "PostgreSQL stream names must be unique.",
            ));
        }
        let primary_key = string_array(item, "primary_key", &path)?;
        if primary_key.is_empty() || primary_key.iter().any(|field| !valid_identifier(field)) {
            return Err(diag(
                "RNL-POSTGRES-PRIMARY-KEY-INVALID",
                "source",
                &path,
                "Each stream requires one or more safe primary-key column names.",
            ));
        }
        let cursor = match item.get("cursor_field") {
            None | Some(Value::Null) => None,
            Some(value) => Some(value.as_str().ok_or_else(|| {
                diag(
                    "RNL-POSTGRES-CURSOR-INVALID",
                    "source",
                    &path,
                    "cursor_field must be a string.",
                )
            })?),
        };
        if cursor.is_some_and(|field| !valid_identifier(field)) {
            return Err(diag(
                "RNL-POSTGRES-CURSOR-INVALID",
                "source",
                &path,
                "Cursor field must be a safe PostgreSQL column identifier.",
            ));
        }
        let cursor_kind = match item.get("cursor_kind") {
            None => CursorKind::Incrementing,
            Some(Value::String(kind)) if kind == "incrementing" => CursorKind::Incrementing,
            Some(Value::String(kind)) if kind == "datetime" => CursorKind::Datetime,
            Some(_) => {
                return Err(diag(
                    "RNL-POSTGRES-CURSOR-KIND-INVALID",
                    "source",
                    &path,
                    "cursor_kind must be `incrementing` or `datetime`.",
                ));
            }
        };
        if cursor.is_none() && item.get("cursor_kind").is_some() {
            return Err(diag(
                "RNL-POSTGRES-CURSOR-KIND-INVALID",
                "source",
                &path,
                "cursor_kind requires a cursor_field.",
            ));
        }
        let json_schema = item
            .get("json_schema")
            .cloned()
            .unwrap_or_else(|| json!({"type":"object"}));
        if !json_schema.is_object() {
            return Err(diag(
                "RNL-POSTGRES-SCHEMA-INVALID",
                "source",
                &path,
                "json_schema must be a JSON Schema object.",
            ));
        }
        streams.push(SourceStreamDefinition {
            name: name.to_owned(),
            namespace: Some(schema.to_owned()),
            json_schema: Some(json_schema),
            supported_sync_modes: if cursor.is_some() {
                vec![SyncMode::FullRefresh, SyncMode::Incremental]
            } else {
                vec![SyncMode::FullRefresh]
            },
            primary_key: primary_key
                .iter()
                .map(|field| vec![field.to_owned()])
                .collect(),
            cursor_field: cursor.map(str::to_owned),
            cursor_kind: cursor.map(|_| match cursor_kind {
                CursorKind::Incrementing => SourceCursorKind::Incrementing,
                CursorKind::Datetime => SourceCursorKind::Datetime,
            }),
            partitioned_cursor_state: false,
        });
        let cursor_kind = match cursor_kind {
            CursorKind::Incrementing => "incrementing",
            CursorKind::Datetime => "datetime",
        };
        query_plans.push(json!({"schema":schema,"table":table,"primary_key":primary_key,"cursor_field":cursor,"cursor_kind":cursor_kind,"json_schema":item.get("json_schema").cloned().unwrap_or_else(|| json!({"type":"object"}))}));
    }
    let selections = pipeline
        .get("streams")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            diag(
                "RNL-POSTGRES-SELECTION-INVALID",
                "pipeline",
                "/streams",
                "Pipeline must select PostgreSQL streams.",
            )
        })?;
    let mut selected_streams = Vec::with_capacity(selections.len());
    let mut selected = BTreeSet::new();
    for selection in selections {
        reject_unknown(
            selection,
            &[
                "name",
                "sync_mode",
                runnel_core::sources::columns::COLUMNS_FIELD,
            ],
            "pipeline",
            "/streams",
            "RNL-POSTGRES-SELECTION-INVALID",
        )?;
        let name = selection
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                diag(
                    "RNL-POSTGRES-SELECTION-INVALID",
                    "pipeline",
                    "/streams",
                    "Each stream selection requires a name.",
                )
            })?;
        let index = streams
            .iter()
            .position(|stream| stream.name == name)
            .ok_or_else(|| {
                diag(
                    "RNL-POSTGRES-SELECTION-INVALID",
                    "pipeline",
                    "/streams",
                    "Pipeline selects a stream not declared by the source.",
                )
            })?;
        if !selected.insert(index) {
            return Err(diag(
                "RNL-POSTGRES-SELECTION-INVALID",
                "pipeline",
                "/streams",
                "Pipeline selects the same stream more than once.",
            ));
        }
        let mode = match selection.get("sync_mode").and_then(Value::as_str) {
            Some("full_refresh") => SyncMode::FullRefresh,
            Some("incremental") => SyncMode::Incremental,
            _ => {
                return Err(diag(
                    "RNL-POSTGRES-SELECTION-INVALID",
                    "pipeline",
                    "/streams",
                    "sync_mode must be full_refresh or incremental.",
                ));
            }
        };
        if !streams[index].supported_sync_modes.contains(&mode) {
            return Err(diag(
                "RNL-POSTGRES-SELECTION-INVALID",
                "pipeline",
                "/streams",
                "Incremental mode requires a cursor_field in the source document.",
            ));
        }
        selected_streams.push(SelectedSourceStream {
            source_index: index,
            sync_mode: mode,
        });
    }
    if selected_streams.is_empty() {
        return Err(diag(
            "RNL-POSTGRES-SELECTION-INVALID",
            "pipeline",
            "/streams",
            "Pipeline must select at least one stream.",
        ));
    }
    sources::columns::apply_column_selections(
        pipeline,
        &selected_streams,
        &mut streams,
        &mut query_plans,
        &quotable_identifier,
        cdc_enabled,
    )?;
    let mut adapter_plan = json!({"version":1,"queries":query_plans});
    if cdc_enabled {
        adapter_plan["cdc_slot"] = json!(cdc::pipeline_slot_name(pipeline)?);
    }
    Ok(SourceDocumentPlan {
        streams,
        selected_streams,
        adapter_plan,
    })
}

fn execute(mut context: SourceRunContext<'_>) -> Result<ExecutionOutcome, ExecutionError> {
    let config_value = Value::Object(context.config.clone());
    let validation = sources::validate_resolved_configuration(SOURCE_TYPE, &config_value);
    if !validation.is_empty() {
        return Err(ExecutionError::Configuration);
    }
    let auth = context
        .config
        .get("auth")
        .and_then(Value::as_str)
        .unwrap_or("password");
    let ssl_mode = PostgresSslMode::parse(context.config.get("ssl_mode"))
        .ok_or(ExecutionError::Configuration)?;
    validate_auth_tls(auth, ssl_mode).map_err(|_| ExecutionError::Configuration)?;
    if ssl_mode == PostgresSslMode::Disable
        && context.secret_references.contains_key("client_certificate")
    {
        return Err(ExecutionError::Configuration);
    }
    let plan = context
        .adapter_plan
        .and_then(|value| value.get("queries"))
        .and_then(Value::as_array)
        .ok_or(ExecutionError::Configuration)?;
    let mut options = Config::new();
    options.host(
        context
            .config
            .get("host")
            .and_then(Value::as_str)
            .ok_or(ExecutionError::Configuration)?,
    );
    options.port(number(context.config.get("port"), 5432)? as u16);
    options.dbname(
        context
            .config
            .get("database")
            .and_then(Value::as_str)
            .ok_or(ExecutionError::Configuration)?,
    );
    options.user(
        context
            .config
            .get("username")
            .and_then(Value::as_str)
            .ok_or(ExecutionError::Configuration)?,
    );
    let configured_connect_timeout =
        Duration::from_secs(number(context.config.get("connect_timeout_seconds"), 10)?);
    let configured_statement_timeout = Duration::from_secs(number(
        context.config.get("statement_timeout_seconds"),
        120,
    )?);
    let mut outcome = ExecutionOutcome::new();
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
    if matches!(context.mode, runnel_core::execution::Mode::Discover) && !dynamic_catalog {
        for selected in &context.selected_streams {
            let schema = plan
                .get(selected.source_index)
                .and_then(|q| q.get("json_schema"))
                .cloned()
                .ok_or(ExecutionError::Configuration)?;
            outcome
                .discovered_schemas
                .insert(selected.source_index, schema);
        }
        return Ok(outcome);
    }
    let ssl_mode = match ssl_mode {
        PostgresSslMode::Disable => SslMode::Disable,
        // The rustls connector validates the certificate chain and the hostname;
        // `Require` forces TLS on every connection.
        PostgresSslMode::VerifyFull => SslMode::Require,
    };
    check_run_control(&mut context)?;
    let secret_timeout = bounded_timeout(&context, Duration::from_secs(10))?;
    let (password, mut secret_pins) = match auth {
        "gcp_iam" => {
            #[cfg(feature = "gcp-iam")]
            {
                let mut provider =
                    runnel_gcp_auth::GoogleAdcTokenProvider::with_scopes(&[CLOUD_SQL_LOGIN_SCOPE]);
                let token =
                    runnel_gcp_auth::GoogleTokenPort::access_token(&mut provider, secret_timeout)
                        .map_err(|_| ExecutionError::Secret)?;
                (
                    token.expose_to_authorization_header().to_owned(),
                    BTreeMap::new(),
                )
            }
            #[cfg(not(feature = "gcp-iam"))]
            {
                return Err(ExecutionError::Configuration);
            }
        }
        _ => {
            let password_ref = context
                .secret_references
                .get("password")
                .ok_or(ExecutionError::Secret)?;
            let secret = context.secrets.access(password_ref, secret_timeout)?;
            let mut resolved_config = context.config.clone();
            resolved_config.insert("password".into(), Value::String(secret.value.clone()));
            if !sources::validate_resolved_configuration(
                SOURCE_TYPE,
                &Value::Object(resolved_config),
            )
            .is_empty()
            {
                return Err(ExecutionError::Configuration);
            }
            (
                secret.value.clone(),
                BTreeMap::from([("password".to_owned(), secret.version.clone())]),
            )
        }
    };
    options.password(&password);
    let client_auth = match (
        context.secret_references.get("client_certificate"),
        context.secret_references.get("client_key"),
    ) {
        (Some(certificate), Some(key)) => {
            let certificate = context.secrets.access(certificate, secret_timeout)?;
            let key = context.secrets.access(key, secret_timeout)?;
            secret_pins.insert("client_certificate".to_owned(), certificate.version.clone());
            secret_pins.insert("client_key".to_owned(), key.version.clone());
            Some(parse_client_auth(&certificate.value, &key.value)?)
        }
        (None, None) => None,
        _ => return Err(ExecutionError::Configuration),
    };
    if let Some(lease) = context.lease_supervisor.as_deref_mut() {
        lease
            .record_secret_versions(&secret_pins, context.clock.now())
            .map_err(|_| ExecutionError::Lease)?;
    }
    outcome.secret_pins.extend(secret_pins);
    options.connect_timeout(bounded_timeout(&context, configured_connect_timeout)?);
    let statement_timeout = bounded_timeout(&context, configured_statement_timeout)?;
    options.options(&format!(
        "-c statement_timeout={}ms",
        statement_timeout.as_millis().max(1)
    ));
    check_run_control(&mut context)?;
    let mut client = connect_client(&mut options, ssl_mode, client_auth)?;
    if matches!(context.mode, runnel_core::execution::Mode::Discover) {
        let schemas_filter: Option<Vec<String>> = context
            .config
            .get("schemas")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            });
        outcome.discovered_streams =
            cdc::discover_catalog(&mut client, schemas_filter.as_deref(), cdc_enabled)?;
        return Ok(outcome);
    }
    if cdc_enabled && !matches!(context.mode, runnel_core::execution::Mode::Check) {
        let slot_name = context
            .adapter_plan
            .and_then(|value| value.get("cdc_slot"))
            .and_then(Value::as_str)
            .ok_or(ExecutionError::Configuration)?;
        cdc::execute_cdc(&mut client, &mut context, plan, slot_name, &mut outcome)?;
        return Ok(outcome);
    }
    if matches!(context.mode, runnel_core::execution::Mode::Check) {
        if cdc_enabled {
            cdc::check_prerequisites(&mut client)?;
        }
        for selected in &context.selected_streams {
            let query_plan = plan
                .get(selected.source_index)
                .ok_or(ExecutionError::Configuration)?;
            let statements = check_statements(query_plan, cdc_enabled)?;
            if let (Some(all_columns), Some(selected)) =
                (&statements.all_columns, &statements.selected)
            {
                let all = client
                    .prepare(all_columns)
                    .map_err(|_| ExecutionError::Http)?;
                ensure_columns_exist(all.columns(), selected)?;
            }
            let statement = client
                .prepare(&statements.table)
                .map_err(|_| ExecutionError::Http)?;
            ensure_supported_types(statement.columns())?;
            if let Some(columns) = &statements.columns {
                client.prepare(columns).map_err(|_| ExecutionError::Http)?;
            }
            if let Some(cursor_field) = statements.cursor_field {
                ensure_cursor_type(
                    statement.columns(),
                    Some(cursor_field),
                    query_cursor_kind(query_plan)?,
                )?;
            }
            outcome.report.checked_streams += 1;
        }
        return Ok(outcome);
    }
    let mut pages_used = 0usize;
    let mut records_used = 0usize;
    let mut total_bytes = 0usize;
    let page_limit = match context.mode {
        runnel_core::execution::Mode::Sample { pages } => context.limits.pages.min(pages),
        _ => context.limits.pages,
    };
    let selected_streams = context.selected_streams.clone();
    for selected in selected_streams {
        check_run_control(&mut context)?;
        let query_plan = plan
            .get(selected.source_index)
            .ok_or(ExecutionError::Configuration)?;
        let table_sql = format!(
            "{}.{}",
            quote_identifier(
                query_plan["schema"]
                    .as_str()
                    .ok_or(ExecutionError::Configuration)?
            ),
            quote_identifier(
                query_plan["table"]
                    .as_str()
                    .ok_or(ExecutionError::Configuration)?
            )
        );
        let cursor_field = query_plan.get("cursor_field").and_then(Value::as_str);
        // The columns the pipeline lists for the stream, or none for a stream that reads them all.
        // A listed read selects only those columns, so a column left out is never read, and
        // one the type check would refuse does not fail the run.
        let selected_columns = sources::columns::from_plan(query_plan)?;
        let select_list =
            sources::columns::select_list(selected_columns.as_deref(), &quote_identifier);
        if let Some(wanted) = &selected_columns {
            let all = client
                .prepare(&format!("SELECT * FROM {table_sql} LIMIT 0"))
                .map_err(|_| ExecutionError::Http)?;
            ensure_columns_exist(all.columns(), wanted)?;
        }
        let from_sql = if selected_columns.is_some() {
            format!("(SELECT {select_list} FROM {table_sql})")
        } else {
            table_sql.clone()
        };
        let schema_statement = client
            .prepare(&format!("SELECT {select_list} FROM {table_sql} LIMIT 0"))
            .map_err(|_| ExecutionError::Http)?;
        ensure_supported_types(schema_statement.columns())?;
        let cursor_kind = query_cursor_kind(query_plan)?;
        let cursor_sql = ensure_cursor_type(schema_statement.columns(), cursor_field, cursor_kind)?;
        let incremental = selected.source_mode == runnel_core::commit::SourceSyncMode::Incremental;
        let committed_cursor = if incremental {
            context
                .committed_cursor_states
                .get(&selected.source_index)
                .map(|value| parse_cursor_value(value, cursor_kind))
                .transpose()?
        } else {
            None
        };
        if pages_used >= page_limit || records_used >= context.limits.records {
            return Err(ExecutionError::Budget);
        }
        let max_record_bytes = context
            .limits
            .response_bytes
            .min(context.limits.total_bytes)
            .min(i64::MAX as usize);
        let (source_rows_sql, params): (String, Vec<Box<dyn postgres::types::ToSql + Sync>>) =
            if incremental {
                let cursor = quote_identifier(cursor_field.ok_or(ExecutionError::Configuration)?);
                match &committed_cursor {
                    Some(cursor_value) => {
                        let (parameter, cast): (Box<dyn postgres::types::ToSql + Sync>, &str) =
                            match cursor_value {
                                CursorValue::Integer(value) => (Box::new(*value), "bigint"),
                                CursorValue::Datetime(value) => match cursor_sql {
                                    Some("timestamp") => (Box::new(value.naive_utc()), "timestamp"),
                                    Some("timestamptz") => (Box::new(*value), "timestamptz"),
                                    _ => return Err(ExecutionError::Configuration),
                                },
                            };
                        (
                            format!(
                                "SELECT row_to_json(runnel_table)::text AS encoded_row, runnel_table.{cursor} AS cursor_value FROM {from_sql} AS runnel_table WHERE runnel_table.{cursor} > $1::{cast}"
                            ),
                            vec![parameter],
                        )
                    }
                    None => (
                        format!(
                            "SELECT row_to_json(runnel_table)::text AS encoded_row, runnel_table.{cursor} AS cursor_value FROM {from_sql} AS runnel_table"
                        ),
                        Vec::new(),
                    ),
                }
            } else {
                (
                    format!(
                        "SELECT row_to_json(runnel_table)::text AS encoded_row, NULL::bigint AS cursor_value FROM {from_sql} AS runnel_table"
                    ),
                    Vec::new(),
                )
            };
        let order = if incremental {
            " ORDER BY cursor_value"
        } else {
            ""
        };
        let sql = format!(
            "SELECT CASE WHEN octet_length(encoded_row) <= {max_record_bytes} THEN encoded_row ELSE NULL END, octet_length(encoded_row)::bigint, octet_length(encoded_row) <= {max_record_bytes}, cursor_value FROM ({source_rows_sql}) AS runnel_rows{order}"
        );
        let refs = params
            .iter()
            .map(|param| param.as_ref())
            .collect::<Vec<&(dyn postgres::types::ToSql + Sync)>>();
        let mut rows = client
            .query_raw(&sql, refs)
            .map_err(|_| ExecutionError::Http)?;
        let mut batch = Vec::with_capacity(PAGE_ROWS);
        let mut batch_bytes = 0usize;
        let batch_byte_limit = context.limits.response_bytes;
        let mut max_cursor = committed_cursor.clone();
        while let Some(row) = fallible_iterator::FallibleIterator::next(&mut rows)
            .map_err(|_| ExecutionError::Http)?
        {
            if context
                .cancellation
                .is_some_and(|signal| signal.is_cancelled())
            {
                return Err(ExecutionError::Cancelled);
            }
            if records_used >= context.limits.records {
                return Err(ExecutionError::Budget);
            }
            let encoded_record = row
                .try_get::<_, Option<String>>(0)
                .map_err(|_| ExecutionError::Response)?;
            let record_bytes = usize::try_from(
                row.try_get::<_, i64>(1)
                    .map_err(|_| ExecutionError::Response)?,
            )
            .map_err(|_| ExecutionError::Response)?;
            let within_limit = row
                .try_get::<_, bool>(2)
                .map_err(|_| ExecutionError::Response)?;
            if !within_limit || record_bytes > max_record_bytes {
                return Err(ExecutionError::Budget);
            }
            let encoded_record = encoded_record.ok_or(ExecutionError::Response)?;
            if encoded_record.len() != record_bytes {
                return Err(ExecutionError::Response);
            }
            if total_bytes.saturating_add(record_bytes) > context.limits.total_bytes {
                return Err(ExecutionError::Budget);
            }
            let record = json::parse_record(&encoded_record)?;
            validate_json_record_types(&record, schema_statement.columns())?;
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
                max_cursor = Some(max_cursor.map_or(value.clone(), |previous| previous.max(value)));
            }
            if !batch.is_empty() && batch_bytes.saturating_add(record_bytes) > batch_byte_limit {
                if pages_used >= page_limit {
                    return Err(ExecutionError::Budget);
                }
                check_run_control(&mut context)?;
                context.sink.page(selected.source_index, &batch)?;
                outcome.report.records += batch.len();
                outcome.report.pages += 1;
                pages_used += 1;
                batch.clear();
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
                check_run_control(&mut context)?;
                context.sink.page(selected.source_index, &batch)?;
                outcome.report.records += batch.len();
                outcome.report.pages += 1;
                pages_used += 1;
                batch.clear();
                batch_bytes = 0;
            }
        }
        if !batch.is_empty() {
            if pages_used >= page_limit {
                return Err(ExecutionError::Budget);
            }
            check_run_control(&mut context)?;
            context.sink.page(selected.source_index, &batch)?;
            outcome.report.records += batch.len();
            outcome.report.pages += 1;
            pages_used += 1;
        }
        if incremental && let Some(cursor_value) = max_cursor {
            use runnel_core::commit::CursorStateKind;
            let (kind, value) = match cursor_value {
                CursorValue::Integer(value) => (CursorStateKind::Incrementing, json!(value)),
                CursorValue::Datetime(value) => (
                    CursorStateKind::Datetime,
                    json!(value.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)),
                ),
            };
            outcome.set_cursor_candidate(selected.source_index, kind, value)?;
        }
    }
    Ok(outcome)
}

fn postgres_json_kind(sql_type: &Type) -> Option<PostgresJsonKind> {
    match sql_type.kind() {
        Kind::Array(_) => Some(PostgresJsonKind::Array),
        Kind::Composite(_) => Some(PostgresJsonKind::Object),
        Kind::Enum(_) | Kind::Range(_) | Kind::Multirange(_) => Some(PostgresJsonKind::String),
        _ if sql_type.schema() == "pg_catalog" => PostgresJsonKind::builtin(sql_type.name()),
        _ => None,
    }
}

fn ensure_supported_types(columns: &[postgres::Column]) -> Result<(), ExecutionError> {
    if columns
        .iter()
        .any(|column| postgres_json_kind(column.type_()).is_none())
    {
        return Err(ExecutionError::Unsupported);
    }
    Ok(())
}

/// Every column the pipeline lists for a stream must exist in the table: a name the table lacks
/// is a wrong list, not a failed read.
fn ensure_columns_exist(
    table_columns: &[postgres::Column],
    wanted: &[String],
) -> Result<(), ExecutionError> {
    if wanted
        .iter()
        .all(|name| table_columns.iter().any(|column| column.name() == name))
    {
        Ok(())
    } else {
        Err(ExecutionError::Configuration)
    }
}

/// Validate the cursor column and return the SQL cast its parameter uses.
fn ensure_cursor_type(
    columns: &[postgres::Column],
    cursor_field: Option<&str>,
    kind: CursorKind,
) -> Result<Option<&'static str>, ExecutionError> {
    let Some(cursor) = cursor_field else {
        return Ok(None);
    };
    let column = columns
        .iter()
        .find(|column| column.name() == cursor)
        .ok_or(ExecutionError::Unsupported)?;
    let type_ = column.type_();
    if type_.schema() != "pg_catalog" {
        return Err(ExecutionError::Unsupported);
    }
    kind.sql_parameter_type(type_.name())
        .map(Some)
        .ok_or(ExecutionError::Unsupported)
}

fn parse_cursor_value(value: &Value, kind: CursorKind) -> Result<CursorValue, ExecutionError> {
    kind.parse_bound(value).ok_or(ExecutionError::Configuration)
}

fn validate_json_record_types(
    record: &Value,
    columns: &[postgres::Column],
) -> Result<(), ExecutionError> {
    let object = record.as_object().ok_or(ExecutionError::Response)?;
    if object.len() != columns.len() {
        return Err(ExecutionError::Response);
    }
    for column in columns {
        let value = object.get(column.name()).ok_or(ExecutionError::Response)?;
        let kind = postgres_json_kind(column.type_()).ok_or(ExecutionError::Unsupported)?;
        if !kind.accepts(value) {
            return Err(ExecutionError::Response);
        }
    }
    Ok(())
}
fn number(value: Option<&Value>, default: u64) -> Result<u64, ExecutionError> {
    match value {
        None => Ok(default),
        Some(v) => v.as_u64().ok_or(ExecutionError::Configuration),
    }
}

fn bounded_timeout(
    context: &SourceRunContext<'_>,
    requested: Duration,
) -> Result<Duration, ExecutionError> {
    let remaining = context
        .limits
        .elapsed
        .checked_sub(context.clock.elapsed())
        .filter(|remaining| !remaining.is_zero())
        .ok_or(ExecutionError::Deadline)?;
    let bounded = requested.min(remaining);
    if let Some(lease) = context.lease_supervisor.as_deref() {
        let timeout = lease
            .bound_timeout(context.clock.now(), bounded)
            .map_err(|_| ExecutionError::Lease)?;
        if timeout.is_zero() {
            return Err(ExecutionError::Lease);
        }
        Ok(timeout)
    } else {
        Ok(bounded)
    }
}

fn check_run_control(context: &mut SourceRunContext<'_>) -> Result<(), ExecutionError> {
    if context
        .cancellation
        .is_some_and(|signal| signal.is_cancelled())
    {
        return Err(ExecutionError::Cancelled);
    }
    if context.clock.elapsed() >= context.limits.elapsed {
        return Err(ExecutionError::Deadline);
    }
    if let Some(lease) = context.lease_supervisor.as_deref_mut() {
        lease
            .before_effect(context.clock.now())
            .map_err(|_| ExecutionError::Lease)?;
    }
    Ok(())
}
/// Connect with the requested TLS mode. The mode is applied to the connection
/// options, so a server that answers the SSL request with `N` is refused instead
/// of continuing in plaintext (`postgres` defaults to `Prefer`).
#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;
