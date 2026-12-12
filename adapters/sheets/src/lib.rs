//! Google Sheets source adapter: each declared tab is one full-refresh stream.
//!
//! Follows Airbyte's Google Sheets connector where Runnel's contract allows:
//!
//! - One spreadsheet per connection, given as its ID or URL. Each tab is a stream.
//! - Full refresh only. A tab has no cursor, so `incremental` is refused.
//! - Every value is a string. A short row yields null for its missing cells.
//! - Access is read-only, through the process's Application Default Credentials, the same
//!   provider every Google adapter shares (`runnel-gcp-auth`). A machine user (a service account) works without a key in
//!   the connection; the spreadsheet must be shared with that account.
//!
//! Where Airbyte differs: compilation is offline, so the source document declares each tab's
//! columns instead of discovering them. The first row of a tab must name exactly those columns, or
//! the run fails before any data is read. Airbyte's renaming of duplicate headers does not apply.
use runnel_core::Diagnostic;
use runnel_core::execution::{
    CancellationPort, Clock, ExecutionError, ExecutionOutcome, HttpMethod, HttpPort, HttpRequest,
    HttpTransportOptions, LeaseSupervisor, Mode, RecordSink, SyncMode,
};
use runnel_core::sources::{
    self, SelectedSourceStream, SourceAdapter, SourceDocumentPlan, SourceRunContext,
    SourceStreamDefinition,
};
use runnel_gcp_auth::{GoogleAdcTokenProvider, GoogleAuthError, GoogleTokenPort};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

pub mod destination;

pub const SOURCE_TYPE: &str = "sheets";
/// Read-only Sheets access. Shared with the BigQuery adapter's token provider, not a copy of it.
const READ_SCOPES: &[&str] = &["https://www.googleapis.com/auth/spreadsheets.readonly"];
const API: &str = "https://sheets.googleapis.com/v4/spreadsheets";
const MAX_SHEETS: usize = 256;
const MAX_COLUMNS: usize = 1000;
const DEFAULT_BATCH_ROWS: usize = 1000;
const MAX_BATCH_ROWS: usize = 10_000;
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);
const MAX_ATTEMPTS: u32 = 5;
const MAX_BACKOFF_SECS: u64 = 120;

/// The Google Sheets source family.
pub struct GoogleSheetsSource;

/// Register the adapter. Idempotent per process, like the other source families.
pub fn register() -> Result<bool, sources::RegistrationError> {
    sources::register(Arc::new(GoogleSheetsSource))
}

impl SourceAdapter for GoogleSheetsSource {
    fn source_type(&self) -> &'static str {
        SOURCE_TYPE
    }

    fn specification(&self) -> Option<Value> {
        Some(json!({
            "type": "Spec",
            "connection_specification": {
                "type": "object",
                "additionalProperties": false,
                "required": ["spreadsheet"],
                "properties": {
                    "spreadsheet": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 2048,
                        "description": "Spreadsheet ID or full URL. Share the sheet with the service account that runs the source."
                    },
                    "batch_size": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_BATCH_ROWS,
                        "default": DEFAULT_BATCH_ROWS,
                        "description": "Rows read per request."
                    }
                }
            }
        }))
    }

    fn compile_source_document(
        &self,
        source_document: &Value,
        connection: &Value,
    ) -> Result<SourceDocumentPlan, Diagnostic> {
        compile(source_document, connection)
    }

    fn execute(&self, context: SourceRunContext<'_>) -> Result<ExecutionOutcome, ExecutionError> {
        execute(context)
    }
}

/// One declared tab, read back from the compiled plan.
struct PlanSheet {
    name: String,
    columns: Vec<String>,
}

fn compile(document: &Value, connection: &Value) -> Result<SourceDocumentPlan, Diagnostic> {
    let config = connection
        .get("config")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid("/config", "Connection requires a config object."))?;
    reject_unknown(config, &["spreadsheet", "batch_size"], "/config")?;
    let spreadsheet = config
        .get("spreadsheet")
        .and_then(Value::as_str)
        .and_then(spreadsheet_id)
        .ok_or_else(|| {
            invalid(
                "/config/spreadsheet",
                "Spreadsheet must be a Google Sheets ID or URL.",
            )
        })?;
    let batch_rows = match config.get("batch_size") {
        None => DEFAULT_BATCH_ROWS,
        Some(value) => value
            .as_u64()
            .and_then(|rows| usize::try_from(rows).ok())
            .filter(|rows| (1..=MAX_BATCH_ROWS).contains(rows))
            .ok_or_else(|| invalid("/config/batch_size", "batch_size must be 1 to 10000."))?,
    };

    let object = document
        .as_object()
        .ok_or_else(|| invalid("", "Source document must be an object."))?;
    reject_unknown(object, &["sheets"], "")?;
    let sheets = object
        .get("sheets")
        .and_then(Value::as_array)
        .filter(|sheets| (1..=MAX_SHEETS).contains(&sheets.len()))
        .ok_or_else(|| invalid("/sheets", "Source document must declare 1 to 256 sheets."))?;
    let mut names = BTreeSet::new();
    let mut streams = Vec::with_capacity(sheets.len());
    let mut declared = Vec::with_capacity(sheets.len());
    for (index, sheet) in sheets.iter().enumerate() {
        let path = format!("/sheets/{index}");
        let sheet = sheet
            .as_object()
            .ok_or_else(|| invalid(&path, "Each sheet must be an object."))?;
        reject_unknown(sheet, &["name", "columns"], &path)?;
        let name = sheet
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| !name.trim().is_empty() && name.chars().count() <= 100)
            .ok_or_else(|| invalid(&path, "Sheet name must be 1 to 100 characters."))?;
        if !names.insert(name) {
            return Err(invalid(&path, "Sheet names must be unique."));
        }
        let columns = sheet
            .get("columns")
            .and_then(Value::as_array)
            .filter(|columns| (1..=MAX_COLUMNS).contains(&columns.len()))
            .ok_or_else(|| invalid(&path, "A sheet declares 1 to 1000 columns."))?;
        let mut column_names = Vec::with_capacity(columns.len());
        let mut seen = BTreeSet::new();
        for column in columns {
            let column = column
                .as_str()
                .filter(|column| !column.is_empty() && column.chars().count() <= 128)
                .ok_or_else(|| invalid(&path, "Column names must be 1 to 128 characters."))?;
            if !seen.insert(column) {
                return Err(invalid(&path, "Column names must be unique."));
            }
            column_names.push(column.to_owned());
        }
        streams.push(SourceStreamDefinition {
            name: name.to_owned(),
            namespace: None,
            json_schema: Some(json_schema(&column_names)),
            supported_sync_modes: vec![SyncMode::FullRefresh],
            primary_key: Vec::new(),
            cursor_field: None,
            cursor_kind: None,
            partitioned_cursor_state: false,
        });
        declared.push(json!({"name": name, "columns": column_names}));
    }

    let selections = connection
        .get("streams")
        .and_then(Value::as_array)
        .filter(|selections| !selections.is_empty() && selections.len() <= MAX_SHEETS)
        .ok_or_else(|| invalid("/streams", "Connection must select Google Sheets streams."))?;
    let mut selected_streams = Vec::with_capacity(selections.len());
    let mut selected = BTreeSet::new();
    for (index, selection) in selections.iter().enumerate() {
        let path = format!("/streams/{index}");
        let selection = selection
            .as_object()
            .ok_or_else(|| invalid(&path, "Each selection must be an object."))?;
        reject_unknown(selection, &["name", "sync_mode"], &path)?;
        let name = selection
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid(&path, "Selection requires a sheet name."))?;
        let source_index = streams
            .iter()
            .position(|stream| stream.name == name)
            .ok_or_else(|| {
                invalid(
                    &path,
                    "Selected sheet is not declared by the source document.",
                )
            })?;
        if !selected.insert(source_index) {
            return Err(invalid(&path, "A sheet can be selected once."));
        }
        if selection.get("sync_mode").and_then(Value::as_str) != Some("full_refresh") {
            return Err(invalid(
                &path,
                "sync_mode must be full_refresh; Google Sheets tabs have no cursor.",
            ));
        }
        selected_streams.push(SelectedSourceStream {
            source_index,
            sync_mode: SyncMode::FullRefresh,
        });
    }

    let plan = SourceDocumentPlan {
        streams,
        selected_streams,
        adapter_plan: json!({
            "spreadsheet_id": spreadsheet,
            "batch_rows": batch_rows,
            "streams": declared,
        }),
    };
    plan.validate()?;
    Ok(plan)
}

fn execute(context: SourceRunContext<'_>) -> Result<ExecutionOutcome, ExecutionError> {
    let SourceRunContext {
        adapter_plan,
        selected_streams,
        limits,
        mode,
        http,
        clock,
        sink,
        lease_supervisor,
        cancellation,
        ..
    } = context;
    let plan = adapter_plan.ok_or(ExecutionError::Configuration)?;
    let selected: Vec<usize> = selected_streams
        .iter()
        .map(|stream| stream.source_index)
        .collect();
    if matches!(mode, Mode::Discover) {
        let sheets = plan_streams(plan)?;
        let mut outcome = ExecutionOutcome::new();
        for index in selected {
            let sheet = plan_sheet(sheets, index)?;
            outcome
                .discovered_schemas
                .insert(index, json_schema(&sheet.columns));
        }
        return Ok(outcome);
    }
    let mut reader = Reader {
        http,
        clock,
        sink,
        lease: lease_supervisor,
        cancellation,
        deadline: limits.elapsed,
        token: GoogleAdcTokenProvider::with_scopes(READ_SCOPES),
    };
    read_selected(&mut reader, plan, &selected)
}

fn read_selected<T: GoogleTokenPort>(
    reader: &mut Reader<'_, T>,
    plan: &Value,
    selected: &[usize],
) -> Result<ExecutionOutcome, ExecutionError> {
    let spreadsheet = plan
        .get("spreadsheet_id")
        .and_then(Value::as_str)
        .ok_or(ExecutionError::Configuration)?;
    let batch_rows = plan
        .get("batch_rows")
        .and_then(Value::as_u64)
        .and_then(|rows| usize::try_from(rows).ok())
        .filter(|rows| (1..=MAX_BATCH_ROWS).contains(rows))
        .ok_or(ExecutionError::Configuration)?;
    let sheets = plan_streams(plan)?;
    let mut outcome = ExecutionOutcome::new();
    for &index in selected {
        let sheet = plan_sheet(sheets, index)?;
        reader.read_sheet(spreadsheet, &sheet, batch_rows, index, &mut outcome)?;
    }
    Ok(outcome)
}

fn plan_streams(plan: &Value) -> Result<&[Value], ExecutionError> {
    plan.get("streams")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .ok_or(ExecutionError::Configuration)
}

fn plan_sheet(sheets: &[Value], index: usize) -> Result<PlanSheet, ExecutionError> {
    let sheet = sheets.get(index).ok_or(ExecutionError::Configuration)?;
    let name = sheet
        .get("name")
        .and_then(Value::as_str)
        .ok_or(ExecutionError::Configuration)?
        .to_owned();
    let columns = sheet
        .get("columns")
        .and_then(Value::as_array)
        .ok_or(ExecutionError::Configuration)?
        .iter()
        .map(|column| {
            column
                .as_str()
                .map(str::to_owned)
                .ok_or(ExecutionError::Configuration)
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(PlanSheet { name, columns })
}

/// One run's readers: the HTTP port, the clock, the sink and the run controls.
struct Reader<'a, T> {
    http: &'a mut dyn HttpPort,
    clock: &'a mut dyn Clock,
    sink: &'a mut dyn RecordSink,
    lease: Option<&'a mut dyn LeaseSupervisor>,
    cancellation: Option<&'a dyn CancellationPort>,
    deadline: Duration,
    token: T,
}

impl<T: GoogleTokenPort> Reader<'_, T> {
    fn read_sheet(
        &mut self,
        spreadsheet: &str,
        sheet: &PlanSheet,
        batch_rows: usize,
        source_index: usize,
        outcome: &mut ExecutionOutcome,
    ) -> Result<(), ExecutionError> {
        let last = column_letter(sheet.columns.len());
        let header = self.values(spreadsheet, &sheet.name, &format!("A1:{last}1"))?;
        match header.first() {
            // A tab with no header row has no records.
            None => return Ok(()),
            Some(names) if !header_matches(names, &sheet.columns) => {
                return Err(ExecutionError::Configuration);
            }
            Some(_) => {}
        }
        let mut start = 2_usize;
        loop {
            let end = start + batch_rows - 1;
            let rows = self.values(spreadsheet, &sheet.name, &format!("A{start}:{last}{end}"))?;
            let fetched = rows.len();
            let records: Vec<Value> = rows
                .iter()
                .filter(|row| {
                    row.iter()
                        .any(|cell| matches!(cell, Value::String(text) if !text.is_empty()))
                })
                .map(|row| record(&sheet.columns, row))
                .collect();
            if !records.is_empty() {
                self.control()?;
                self.sink.page(source_index, &records)?;
                outcome.report.records += records.len();
                outcome.report.pages += 1;
            }
            if fetched < batch_rows {
                return Ok(());
            }
            start = end + 1;
        }
    }

    fn values(
        &mut self,
        spreadsheet: &str,
        tab: &str,
        cells: &str,
    ) -> Result<Vec<Vec<Value>>, ExecutionError> {
        let range = format!("{}!{cells}", quote_tab(tab));
        let url = format!(
            "{API}/{spreadsheet}/values/{}?majorDimension=ROWS&valueRenderOption=FORMATTED_VALUE",
            percent_encode(&range)
        );
        let body = self.get(&url)?;
        let parsed: Value = serde_json::from_slice(&body).map_err(|_| ExecutionError::Response)?;
        let rows = match parsed.get("values") {
            None => return Ok(Vec::new()),
            Some(Value::Array(rows)) => rows,
            Some(_) => return Err(ExecutionError::Response),
        };
        rows.iter()
            .map(|row| {
                let cells = row.as_array().ok_or(ExecutionError::Response)?;
                cells
                    .iter()
                    .map(cell)
                    .collect::<Result<Vec<Value>, ExecutionError>>()
            })
            .collect()
    }

    /// GET with bounded retries for throttling and server errors. Waits for `Retry-After` when the
    /// server sends it, and otherwise backs off exponentially.
    fn get(&mut self, url: &str) -> Result<Vec<u8>, ExecutionError> {
        let mut attempt: u32 = 1;
        loop {
            self.control()?;
            let token = self
                .token
                .access_token(REQUEST_TIMEOUT)
                .map_err(auth_failure)?;
            let request = HttpRequest {
                url: url.to_owned(),
                method: HttpMethod::Get,
                headers: BTreeMap::from([
                    ("accept".to_owned(), "application/json".to_owned()),
                    (
                        "authorization".to_owned(),
                        format!("Bearer {}", token.expose_to_authorization_header()),
                    ),
                ]),
                body: None,
                json_rpc_id: None,
                transport: HttpTransportOptions::default(),
            };
            let response = self
                .http
                .send(&request, MAX_RESPONSE_BYTES, REQUEST_TIMEOUT)?;
            match response.status {
                200 => return Ok(response.body),
                401 | 403 | 404 => return Err(ExecutionError::Configuration),
                429 | 500..=599 if attempt < MAX_ATTEMPTS => {
                    let wait = response
                        .headers
                        .get("retry-after")
                        .and_then(|value| value.parse::<u64>().ok())
                        .unwrap_or(1_u64 << (attempt - 1))
                        .clamp(1, MAX_BACKOFF_SECS);
                    self.clock.sleep(Duration::from_secs(wait));
                    attempt += 1;
                }
                429 | 500..=599 => return Err(ExecutionError::Http),
                _ => return Err(ExecutionError::Response),
            }
        }
    }

    fn control(&mut self) -> Result<(), ExecutionError> {
        if self
            .cancellation
            .is_some_and(|signal| signal.is_cancelled())
        {
            return Err(ExecutionError::Cancelled);
        }
        if self.clock.elapsed() >= self.deadline {
            return Err(ExecutionError::Deadline);
        }
        if let Some(lease) = self.lease.as_deref_mut() {
            lease.before_effect(self.clock.now())?;
        }
        Ok(())
    }
}

fn auth_failure(_: GoogleAuthError) -> ExecutionError {
    ExecutionError::Secret
}

fn json_schema(columns: &[String]) -> Value {
    let properties: Map<String, Value> = columns
        .iter()
        .map(|column| (column.clone(), json!({"type": ["string", "null"]})))
        .collect();
    json!({"type": "object", "properties": properties, "additionalProperties": false})
}

fn header_matches(row: &[Value], columns: &[String]) -> bool {
    columns.iter().enumerate().all(|(index, column)| {
        matches!(row.get(index), Some(Value::String(name)) if name.as_str() == column.as_str())
    })
}

fn record(columns: &[String], row: &[Value]) -> Value {
    Value::Object(
        columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                (
                    column.clone(),
                    row.get(index).cloned().unwrap_or(Value::Null),
                )
            })
            .collect(),
    )
}

fn cell(value: &Value) -> Result<Value, ExecutionError> {
    match value {
        Value::String(_) | Value::Null => Ok(value.clone()),
        Value::Number(_) | Value::Bool(_) => Ok(Value::String(value.to_string())),
        Value::Array(_) | Value::Object(_) => Err(ExecutionError::Response),
    }
}

/// A tab name in A1 notation: quoted, with embedded quotes doubled.
fn quote_tab(tab: &str) -> String {
    format!("'{}'", tab.replace('\'', "''"))
}

/// The column letter for a 1-based column count: 1 is `A`, 27 is `AA`.
fn column_letter(mut count: usize) -> String {
    let mut letters = Vec::new();
    while count > 0 {
        let remainder = (count - 1) % 26;
        letters.push(char::from(b'A' + u8::try_from(remainder).unwrap_or(0)));
        count = (count - 1) / 26;
    }
    letters.iter().rev().collect()
}

/// A spreadsheet ID from a bare ID or a `docs.google.com/spreadsheets/d/` URL.
fn spreadsheet_id(value: &str) -> Option<&str> {
    let id = match value.strip_prefix("https://docs.google.com/spreadsheets/d/") {
        Some(rest) => rest.split(['/', '?', '#']).next()?,
        None => value.trim_end_matches('/'),
    };
    ((20..=200).contains(&id.len())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_'))
    .then_some(id)
}

fn percent_encode(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            encoded.push(char::from(byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

fn reject_unknown(
    object: &Map<String, Value>,
    allowed: &[&str],
    path: &str,
) -> Result<(), Diagnostic> {
    if object.keys().any(|key| !allowed.contains(&key.as_str())) {
        return Err(invalid(path, "Unknown field."));
    }
    Ok(())
}

fn invalid(path: &str, message: &'static str) -> Diagnostic {
    Diagnostic {
        http_error: None,
        code: "RNL-GOOGLE-SHEETS-INVALID",
        document: "source",
        path: path.into(),
        message,
    }
}

#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;
