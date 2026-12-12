//! Dynamic catalog discovery and native Logical Replication CDC for PostgreSQL.
//!
//! - Dynamic catalog discovery inspects `information_schema` tables, columns, and
//!   primary-key constraints so a PostgreSQL source never requires pre-fixed tables.
//! - Native CDC uses PostgreSQL's built-in logical replication slot (`test_decoding`)
//!   with `pg_logical_slot_peek_changes` and post-commit `pg_replication_slot_advance`.
//!   Each connection owns one slot, positions are commit positions, and a run stops when
//!   the slot no longer holds the changes after a committed position.

use std::collections::{BTreeMap, BTreeSet};

use postgres::Client;
use runnel_core::commit::CursorStateKind;
use runnel_core::execution::{DiscoveredStream, ExecutionError, ExecutionOutcome, SyncMode};
use runnel_core::output_contract::{CDC_CURSOR_COLUMN, CDC_DELETED_AT_COLUMN, CDC_OP_COLUMN};
use runnel_core::postgres_contract::valid_identifier;
use runnel_core::sources::{
    SelectedSourceStream, SourceCursorKind, SourceDocumentPlan, SourceRunContext,
    SourceStreamDefinition,
};
use serde_json::{Map, Value, json};

const PAGE_ROWS: usize = 512;

/// Compile a PostgreSQL source when `streams` is omitted from the source manifest:
/// - If `connection.streams` specifies tables directly (`"table"` or `"schema.table"`),
///   synthesize their stream definitions directly without pre-declaring anything in the source.
/// - If `connection.streams` is also omitted (e.g. `runnel discover`), return a `dynamic_catalog`
///   plan so `Mode::Discover` inspects `information_schema` for all user tables.
pub(crate) fn compile_dynamic_document(
    connection: &Value,
    cdc_enabled: bool,
) -> Result<SourceDocumentPlan, runnel_core::Diagnostic> {
    let Some(entries) = connection.get("streams").and_then(Value::as_array) else {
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
                "RNL-POSTGRES-SELECTION-INVALID",
                "connection",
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
                    .unwrap_or("public"),
                raw_name,
            ),
        };
        if !valid_identifier(schema) || !valid_identifier(table) {
            return Err(runnel_core::diagnostic(
                "RNL-POSTGRES-IDENTIFIER-INVALID",
                "connection",
                format!("{path}/name"),
                "Table and schema names must be safe PostgreSQL identifiers.",
            ));
        }
        if !seen.insert((schema.to_owned(), table.to_owned())) {
            return Err(runnel_core::diagnostic(
                "RNL-POSTGRES-SELECTION-INVALID",
                "connection",
                format!("{path}/name"),
                "Duplicate selected stream in connection.",
            ));
        }
        let sync_mode = match entry.get("sync_mode").and_then(Value::as_str) {
            None | Some("full_refresh") => SyncMode::FullRefresh,
            Some("incremental") => SyncMode::Incremental,
            Some(_) => {
                return Err(runnel_core::diagnostic(
                    "RNL-POSTGRES-SELECTION-INVALID",
                    "connection",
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
                    "RNL-POSTGRES-CURSOR-INVALID",
                    "connection",
                    format!("{path}/cursor_field"),
                    "cursor_field must be a safe PostgreSQL column identifier.",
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
        // A key column may be any column name the server accepts, so it is quoted where it
        // reaches SQL; an entry that is not a usable name is refused here instead of dropped.
        let primary_key: Vec<Vec<String>> = match entry.get("primary_key") {
            None | Some(Value::Null) => Vec::new(),
            Some(value) => value
                .as_array()
                .and_then(|fields| {
                    fields
                        .iter()
                        .map(|field| {
                            field
                                .as_str()
                                .filter(|name| crate::quotable_identifier(name))
                                .map(|name| vec![name.to_owned()])
                        })
                        .collect::<Option<Vec<_>>>()
                })
                .ok_or_else(|| {
                    runnel_core::diagnostic(
                        "RNL-POSTGRES-PRIMARY-KEY-INVALID",
                        "connection",
                        format!("{path}/primary_key"),
                        "primary_key must be an array of column names of 1 to 63 bytes without control characters.",
                    )
                })?,
        };
        streams.push(SourceStreamDefinition {
            name: table.to_owned(),
            namespace: Some(schema.to_owned()),
            json_schema: None,
            supported_sync_modes,
            primary_key: primary_key.clone(),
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
            "primary_key": primary_key.into_iter().flatten().collect::<Vec<_>>(),
            "cursor_field": cursor_field,
            "cursor_kind": if cdc_enabled { "sync_token" } else { "incrementing" },
            "json_schema": { "type": "object" },
        }));
    }
    let mut adapter_plan = json!({ "dynamic_catalog": true, "queries": queries });
    if cdc_enabled {
        adapter_plan["cdc_slot"] = json!(connection_slot_name(connection)?);
    }
    let plan = SourceDocumentPlan {
        streams,
        selected_streams,
        adapter_plan,
    };
    plan.validate()?;
    Ok(plan)
}

type TableColumns = BTreeMap<(String, String), (Map<String, Value>, Vec<Value>)>;

/// Discover all user tables, columns, and primary keys from `information_schema`.
pub(crate) fn discover_catalog(
    client: &mut Client,
    schemas_filter: Option<&[String]>,
    cdc_enabled: bool,
) -> Result<Vec<DiscoveredStream>, ExecutionError> {
    let tables: Vec<(String, String)> = if let Some(filter) = schemas_filter
        && !filter.is_empty()
    {
        client
            .query(
                "SELECT table_schema, table_name \
                 FROM information_schema.tables \
                 WHERE table_type = 'BASE TABLE' \
                   AND table_schema = ANY($1) \
                 ORDER BY table_schema, table_name",
                &[&filter],
            )
            .map_err(|_| ExecutionError::Http)?
            .into_iter()
            .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
            .collect()
    } else {
        client
            .query(
                "SELECT table_schema, table_name \
                 FROM information_schema.tables \
                 WHERE table_type = 'BASE TABLE' \
                   AND table_schema NOT IN ('pg_catalog', 'information_schema') \
                 ORDER BY table_schema, table_name",
                &[],
            )
            .map_err(|_| ExecutionError::Http)?
            .into_iter()
            .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
            .collect()
    };

    let mut columns_by_table: TableColumns = BTreeMap::new();
    let col_rows = client
        .query(
            "SELECT table_schema, table_name, column_name, data_type, is_nullable \
             FROM information_schema.columns \
             WHERE table_schema NOT IN ('pg_catalog', 'information_schema') \
             ORDER BY table_schema, table_name, ordinal_position",
            &[],
        )
        .map_err(|_| ExecutionError::Http)?;
    for row in col_rows {
        let schema: String = row.get(0);
        let table: String = row.get(1);
        let col_name: String = row.get(2);
        let data_type: String = row.get(3);
        let nullable = row.get::<_, String>(4).eq_ignore_ascii_case("YES");
        let (json_type, fmt) = pg_type_to_json_schema(&data_type);
        let mut prop = Map::new();
        if nullable {
            prop.insert("type".to_owned(), json!([json_type, "null"]));
        } else {
            prop.insert("type".to_owned(), json!(json_type));
        }
        if let Some(f) = fmt {
            prop.insert("format".to_owned(), json!(f));
        }
        let entry = columns_by_table.entry((schema, table)).or_default();
        if !nullable {
            entry.1.push(Value::String(col_name.clone()));
        }
        entry.0.insert(col_name, Value::Object(prop));
    }

    let mut pks_by_table: BTreeMap<(String, String), Vec<Vec<String>>> = BTreeMap::new();
    let pk_rows = client
        .query(
            "SELECT kcu.table_schema, kcu.table_name, kcu.column_name \
             FROM information_schema.table_constraints tc \
             JOIN information_schema.key_column_usage kcu \
               ON tc.constraint_name = kcu.constraint_name \
              AND tc.table_schema = kcu.table_schema \
             WHERE tc.constraint_type = 'PRIMARY KEY' \
               AND kcu.table_schema NOT IN ('pg_catalog', 'information_schema') \
             ORDER BY kcu.table_schema, kcu.table_name, kcu.ordinal_position",
            &[],
        )
        .map_err(|_| ExecutionError::Http)?;
    for row in pk_rows {
        let schema: String = row.get(0);
        let table: String = row.get(1);
        let col: String = row.get(2);
        pks_by_table
            .entry((schema, table))
            .or_default()
            .push(vec![col]);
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

fn pg_type_to_json_schema(data_type: &str) -> (&'static str, Option<&'static str>) {
    match data_type.to_ascii_lowercase().as_str() {
        "boolean" => ("boolean", None),
        "smallint" | "integer" | "bigint" | "smallserial" | "serial" | "bigserial" => {
            ("integer", None)
        }
        "real" | "double precision" | "numeric" | "decimal" | "money" => ("number", None),
        "date" => ("string", Some("date")),
        "timestamp without time zone" | "timestamp with time zone" => ("string", Some("date-time")),
        _ => ("string", None),
    }
}

/// The statements the change-capture path sends, behind a seam a test can replace. Every result
/// column is requested as text, so the same code reads a live server and a recorded answer.
pub(crate) trait CdcSession {
    /// Runs one statement with text parameters and returns every column of every row as text.
    fn rows(
        &mut self,
        sql: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, ExecutionError>;
    /// Runs one statement that returns no rows, such as a transaction boundary.
    fn run(&mut self, sql: &str) -> Result<(), ExecutionError>;
    /// Waits before the snapshot gate is tried again.
    fn pause(&mut self);
}

impl CdcSession for Client {
    fn rows(
        &mut self,
        sql: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, ExecutionError> {
        let params = params
            .iter()
            .map(|param| param as &(dyn postgres::types::ToSql + Sync))
            .collect::<Vec<_>>();
        self.query(sql, &params)
            .map_err(|_| ExecutionError::Http)?
            .into_iter()
            .map(|row| {
                (0..row.len())
                    .map(|index| {
                        row.try_get::<_, Option<String>>(index)
                            .map_err(|_| ExecutionError::Response)
                    })
                    .collect()
            })
            .collect()
    }

    fn run(&mut self, sql: &str) -> Result<(), ExecutionError> {
        self.batch_execute(sql).map_err(|_| ExecutionError::Http)
    }

    fn pause(&mut self) {
        std::thread::sleep(SNAPSHOT_GATE_PAUSE);
    }
}

const SNAPSHOT_GATE_PAUSE: std::time::Duration = std::time::Duration::from_millis(500);
const SNAPSHOT_GATE_ATTEMPTS: usize = 120;
const DEFAULT_SLOT_BASE: &str = "runnel_cdc";

pub(crate) const SLOT_STATE_SQL: &str = "SELECT plugin::text, (database = current_database())::text, confirmed_flush_lsn::text \
     FROM pg_replication_slots WHERE slot_name = $1::text";
pub(crate) const SLOT_CREATE_SQL: &str =
    "SELECT lsn::text FROM pg_create_logical_replication_slot($1::text::name, 'test_decoding')";
pub(crate) const SLOT_ADVANCE_SQL: &str =
    "SELECT end_lsn::text FROM pg_replication_slot_advance($1::text::name, $2::text::pg_lsn)";
pub(crate) const PEEK_SQL: &str = "SELECT lsn::text, xid::text, data \
     FROM pg_logical_slot_peek_changes($1::text::name, NULL, $2::text::int, 'include-xids', '1', 'include-timestamp', '1')";
pub(crate) const MARKER_SQL: &str = "SELECT pg_current_xact_id()::text";
pub(crate) const SNAPSHOT_BEGIN_SQL: &str = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY";
pub(crate) const SNAPSHOT_STATE_SQL: &str =
    "SELECT pg_current_snapshot()::text, pg_current_wal_insert_lsn()::text";
pub(crate) const WAL_LEVEL_SQL: &str = "SELECT current_setting('wal_level')";

/// The replication slot of one connection. Two connections never share a slot, because advancing
/// it for one would discard the changes the other has not read yet: the configured name (or the
/// default) is a prefix, and a stable digest of the connection id completes it.
pub(crate) fn connection_slot_name(connection: &Value) -> Result<String, runnel_core::Diagnostic> {
    let base = connection
        .get("config")
        .and_then(|config| config.get("replication_slot"))
        .and_then(Value::as_str)
        .unwrap_or(DEFAULT_SLOT_BASE);
    if base.is_empty()
        || !base
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    {
        return Err(runnel_core::diagnostic(
            "RNL-POSTGRES-CONFIG-INVALID",
            "connection",
            "/config/replication_slot",
            "replication_slot may contain only lower-case letters, digits and underscores.",
        ));
    }
    let id = connection.get("id").and_then(Value::as_str).unwrap_or("");
    // FNV-1a, 64 bits: stable across builds, which a slot name stored on the server needs.
    let digest = id.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    });
    Ok(format!("{}_{digest:016x}", &base[..base.len().min(46)]))
}

/// What a change-capture check needs beyond a readable table: the server must write logical
/// change records at all.
pub(crate) fn check_prerequisites(session: &mut dyn CdcSession) -> Result<(), ExecutionError> {
    let rows = session.rows(WAL_LEVEL_SQL, &[])?;
    match rows.first().and_then(|row| row.first()) {
        Some(Some(level)) if level == "logical" => Ok(()),
        _ => Err(ExecutionError::Configuration),
    }
}

/// The transactions a table snapshot already contains, as the server reported them when the
/// snapshot was taken, and the write-ahead log position after which no such transaction exists.
#[derive(Clone, Debug, PartialEq)]
struct SnapshotFilter {
    xmin: u64,
    xmax: u64,
    in_progress: BTreeSet<u64>,
    until: u64,
}

impl SnapshotFilter {
    /// Whether the snapshot saw the transaction a change record names. The record carries the
    /// low 32 bits of the transaction id, so the epoch is taken from the snapshot's upper bound.
    fn contains(&self, short_xid: u64) -> bool {
        const EPOCH: u64 = 1 << 32;
        let mut xid = (self.xmax & !(EPOCH - 1)) | (short_xid & (EPOCH - 1));
        if xid > self.xmax.saturating_add(EPOCH / 2) {
            xid = xid.saturating_sub(EPOCH);
        } else if xid.saturating_add(EPOCH / 2) < self.xmax {
            xid += EPOCH;
        }
        xid < self.xmin || (xid < self.xmax && !self.in_progress.contains(&xid))
    }

    fn parse_server(snapshot: &str, until: u64) -> Option<Self> {
        let mut parts = snapshot.splitn(3, ':');
        let xmin = parts.next()?.parse().ok()?;
        let xmax = parts.next()?.parse().ok()?;
        let in_progress = parts
            .next()?
            .split(',')
            .filter(|xid| !xid.is_empty())
            .map(|xid| xid.parse().ok())
            .collect::<Option<BTreeSet<u64>>>()?;
        Some(Self {
            xmin,
            xmax,
            in_progress,
            until,
        })
    }
}

/// A committed change-capture position: every transaction whose commit record ends at or before
/// `lsn` is published, except that a table snapshot may still stand in for some of them.
#[derive(Clone, Debug, PartialEq)]
struct CdcToken {
    lsn: u64,
    snapshot: Option<SnapshotFilter>,
}

impl CdcToken {
    fn state(&self, slot_name: &str) -> Value {
        let mut token = json!({
            "mode": "cdc",
            "position": "commit",
            "slot": slot_name,
            "lsn": format_lsn(self.lsn),
        });
        if let Some(snapshot) = &self.snapshot {
            token["snapshot"] = json!({
                "xmin": snapshot.xmin,
                "xmax": snapshot.xmax,
                "in_progress": snapshot.in_progress,
                "until": format_lsn(snapshot.until),
            });
        }
        json!({ "state_type": "sync_token", "token": token.to_string() })
    }

    /// Reads a committed token. A token of another slot, or one written before positions were
    /// commit positions, cannot be replayed from this slot and is refused.
    fn parse(state: &Value, slot_name: &str) -> Result<Self, ExecutionError> {
        let invalid = ExecutionError::SourceCursorInvalid;
        let token = state
            .get("token")
            .and_then(Value::as_str)
            .or_else(|| state.as_str())
            .ok_or(invalid.clone())?;
        let parsed: Value = serde_json::from_str(token).map_err(|_| invalid.clone())?;
        if parsed.get("position").and_then(Value::as_str) != Some("commit")
            || parsed.get("slot").and_then(Value::as_str) != Some(slot_name)
        {
            return Err(invalid);
        }
        let lsn = parsed
            .get("lsn")
            .and_then(Value::as_str)
            .and_then(parse_lsn_u64)
            .ok_or(invalid.clone())?;
        let snapshot = match parsed.get("snapshot") {
            None | Some(Value::Null) => None,
            Some(snapshot) => Some(SnapshotFilter {
                xmin: snapshot
                    .get("xmin")
                    .and_then(Value::as_u64)
                    .ok_or(invalid.clone())?,
                xmax: snapshot
                    .get("xmax")
                    .and_then(Value::as_u64)
                    .ok_or(invalid.clone())?,
                in_progress: snapshot
                    .get("in_progress")
                    .and_then(Value::as_array)
                    .ok_or(invalid.clone())?
                    .iter()
                    .map(Value::as_u64)
                    .collect::<Option<BTreeSet<u64>>>()
                    .ok_or(invalid.clone())?,
                until: snapshot
                    .get("until")
                    .and_then(Value::as_str)
                    .and_then(parse_lsn_u64)
                    .ok_or(invalid)?,
            }),
        };
        Ok(Self { lsn, snapshot })
    }
}

/// One row of the slot's pending changes.
struct WalRow {
    lsn: u64,
    xid: u64,
    data: String,
}

struct Budget {
    records: usize,
    pages: usize,
    bytes: usize,
}

struct Emitter<'a, 'b> {
    context: &'a mut SourceRunContext<'b>,
    outcome: &'a mut ExecutionOutcome,
    budget: Budget,
    batch: Vec<Value>,
}

impl Emitter<'_, '_> {
    fn push(
        &mut self,
        source_index: usize,
        record: Value,
        committed_at: Option<&str>,
    ) -> Result<(), ExecutionError> {
        if self.budget.records >= self.context.limits.records {
            return Err(ExecutionError::Budget);
        }
        let bytes = serde_json::to_vec(&record)
            .map_err(|_| ExecutionError::Response)?
            .len();
        if self.budget.bytes.saturating_add(bytes) > self.context.limits.total_bytes {
            return Err(ExecutionError::Budget);
        }
        self.budget.records += 1;
        self.budget.bytes += bytes;
        self.context
            .observe_cdc(record[CDC_OP_COLUMN].as_str(), || {
                let time = committed_at?;
                chrono::DateTime::parse_from_rfc3339(time)
                    .or_else(|_| chrono::DateTime::parse_from_str(time, "%Y-%m-%d %H:%M:%S%.f%#z"))
                    .ok()
                    .map(|time| time.with_timezone(&chrono::Utc))
            });
        self.batch.push(record);
        if self.batch.len() >= PAGE_ROWS {
            self.flush(source_index)?;
        }
        Ok(())
    }

    /// Whether `records` fit the run's remaining record, byte and page budgets together with
    /// what this run already emitted and holds in the open page.
    fn fits(&self, records: &[Value]) -> Result<bool, ExecutionError> {
        let limits = self.context.limits;
        if self.budget.records.saturating_add(records.len()) > limits.records {
            return Ok(false);
        }
        let mut bytes = self.budget.bytes;
        for record in records {
            let size = serde_json::to_vec(record)
                .map_err(|_| ExecutionError::Response)?
                .len();
            bytes = bytes.saturating_add(size);
        }
        if bytes > limits.total_bytes {
            return Ok(false);
        }
        let pages = (self.batch.len() + records.len()).div_ceil(PAGE_ROWS);
        Ok(self.budget.pages.saturating_add(pages) <= limits.pages)
    }

    /// Whether this run has emitted nothing yet, so a transaction that does not fit now can
    /// never fit.
    fn untouched(&self) -> bool {
        self.budget.records == 0
            && self.budget.bytes == 0
            && self.budget.pages == 0
            && self.batch.is_empty()
    }

    fn flush(&mut self, source_index: usize) -> Result<(), ExecutionError> {
        if self.batch.is_empty() {
            return Ok(());
        }
        if self.budget.pages >= self.context.limits.pages {
            return Err(ExecutionError::Budget);
        }
        let emitted = self.batch.len();
        self.context
            .sink
            .owned_page(source_index, std::mem::take(&mut self.batch))?;
        self.outcome.report.records += emitted;
        self.outcome.report.pages += 1;
        self.budget.pages += 1;
        Ok(())
    }
}

/// Execute PostgreSQL Logical Replication CDC across selected streams.
///
/// A stream without a committed position is read from a table snapshot, and the token records
/// which transactions that snapshot contained. Every later run reads whole transactions from the
/// slot and emits one only when its commit record ends after the committed position and the
/// snapshot did not contain it. A position is proposed only after the rows it covers were read,
/// and the slot is advanced only to positions a destination already committed.
pub(crate) fn execute_cdc(
    session: &mut dyn CdcSession,
    context: &mut SourceRunContext<'_>,
    plan: &[Value],
    slot_name: &str,
    outcome: &mut ExecutionOutcome,
) -> Result<(), ExecutionError> {
    let _cdc = runnel_core::sources::CdcRead::start();
    if !valid_identifier(slot_name) {
        return Err(ExecutionError::Configuration);
    }
    let selected_streams = context.selected_streams.clone();
    let tokens = selected_streams
        .iter()
        .map(|selected| {
            context
                .committed_cursor_states
                .get(&selected.source_index)
                .map(|state| CdcToken::parse(state, slot_name))
                .transpose()
        })
        .collect::<Result<Vec<_>, _>>()?;

    let mut confirmed = match slot_state(session, slot_name)? {
        Some(confirmed) => confirmed,
        // A committed position names changes only this slot retained. Creating a fresh slot
        // here would start after them, so the run stops instead.
        None if tokens.iter().any(Option::is_some) => {
            return Err(ExecutionError::SourceCursorInvalid);
        }
        None => {
            session.rows(SLOT_CREATE_SQL, &[slot_name])?;
            slot_state(session, slot_name)?.ok_or(ExecutionError::Response)?
        }
    };
    // The slot moved past a committed position (it was advanced or recreated by something
    // else): the changes between the two are gone, and reading on would skip them silently.
    if tokens.iter().flatten().any(|token| token.lsn < confirmed) {
        return Err(ExecutionError::SourceCursorInvalid);
    }
    if tokens.iter().all(Option::is_some)
        && let Some(minimum) = tokens.iter().flatten().map(|token| token.lsn).min()
        && minimum > confirmed
    {
        let rows = session.rows(SLOT_ADVANCE_SQL, &[slot_name, &format_lsn(minimum)])?;
        confirmed = first_text(&rows, 0)
            .and_then(parse_lsn_u64)
            .filter(|end| *end <= minimum)
            .ok_or(ExecutionError::Response)?;
    }

    let mut emitter = Emitter {
        context,
        outcome,
        budget: Budget {
            records: 0,
            pages: 0,
            bytes: 0,
        },
        batch: Vec::with_capacity(PAGE_ROWS),
    };
    let mut pending_changes: Option<Vec<WalRow>> = None;
    let mut marker: Option<u64> = None;

    for (selected, token) in selected_streams.iter().zip(tokens) {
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

        let next = if let Some(token) = token {
            if pending_changes.is_none() {
                let limit = emitter.context.limits.records.min(i32::MAX as usize);
                pending_changes = Some(peek_changes(session, slot_name, limit)?);
            }
            let wal = pending_changes.as_deref().unwrap_or_default();
            read_changes(
                &mut emitter,
                selected.source_index,
                schema,
                table,
                wal,
                token,
            )?
        } else {
            let marker = match marker {
                Some(marker) => marker,
                None => {
                    let rows = session.rows(MARKER_SQL, &[])?;
                    let value = first_text(&rows, 0)
                        .and_then(|xid| xid.parse::<u64>().ok())
                        .ok_or(ExecutionError::Response)?;
                    marker = Some(value);
                    value
                }
            };
            read_snapshot(
                session,
                &mut emitter,
                selected.source_index,
                schema,
                table,
                confirmed,
                marker,
            )?
        };
        emitter.flush(selected.source_index)?;
        emitter.outcome.set_cursor_candidate(
            selected.source_index,
            CursorStateKind::SyncToken,
            next.state(slot_name),
        )?;
    }
    Ok(())
}

fn first_text(rows: &[Vec<Option<String>>], column: usize) -> Option<&str> {
    rows.first()?.get(column)?.as_deref()
}

/// The slot's confirmed position, or `None` when the slot does not exist. A slot of another
/// output plugin or another database cannot serve this connection.
fn slot_state(
    session: &mut dyn CdcSession,
    slot_name: &str,
) -> Result<Option<u64>, ExecutionError> {
    let rows = session.rows(SLOT_STATE_SQL, &[slot_name])?;
    if rows.is_empty() {
        return Ok(None);
    }
    if first_text(&rows, 0) != Some("test_decoding") || first_text(&rows, 1) != Some("true") {
        return Err(ExecutionError::Configuration);
    }
    first_text(&rows, 2)
        .and_then(parse_lsn_u64)
        .map(Some)
        .ok_or(ExecutionError::Response)
}

fn peek_changes(
    session: &mut dyn CdcSession,
    slot_name: &str,
    limit: usize,
) -> Result<Vec<WalRow>, ExecutionError> {
    session
        .rows(PEEK_SQL, &[slot_name, &limit.to_string()])?
        .into_iter()
        .map(|row| {
            let mut columns = row.into_iter();
            let lsn = columns.next().flatten();
            let xid = columns.next().flatten();
            let data = columns.next().flatten();
            Some(WalRow {
                lsn: parse_lsn_u64(&lsn?)?,
                xid: xid?.parse().ok()?,
                data: data?,
            })
        })
        .collect::<Option<Vec<_>>>()
        .ok_or(ExecutionError::Response)
}

/// Emits the table's changes of every whole transaction that the committed position and the
/// snapshot do not already cover, and returns the position after the last whole transaction.
///
/// A transaction is emitted whole or not at all. When the next one does not fit the run's
/// remaining budget, reading stops before it and the position stays at the last transaction
/// emitted, so the next run starts there with a fresh budget. When a transaction does not fit
/// even a fresh budget, the run fails with a budget error instead of repeating the same peek
/// without progress.
fn read_changes(
    emitter: &mut Emitter<'_, '_>,
    source_index: usize,
    schema: &str,
    table: &str,
    wal: &[WalRow],
    token: CdcToken,
) -> Result<CdcToken, ExecutionError> {
    let mut position = token.lsn;
    let mut changes: Vec<&str> = Vec::new();
    for row in wal {
        if row.data.starts_with("BEGIN") {
            changes.clear();
        } else if row.data.starts_with("COMMIT") {
            // The row of a COMMIT carries the end of the commit record: the order in which
            // transactions became visible, which the position of a single change is not.
            if row.lsn > token.lsn {
                let in_snapshot = token.snapshot.as_ref().is_some_and(|snapshot| {
                    row.lsn <= snapshot.until && snapshot.contains(row.xid)
                });
                if !in_snapshot {
                    let commit_lsn = format_lsn(row.lsn);
                    let committed_at = parse_commit_timestamp(&row.data);
                    let records: Vec<Value> = changes
                        .drain(..)
                        .filter_map(|change| {
                            parse_test_decoding_change(change, &commit_lsn, committed_at.as_deref())
                        })
                        .collect();
                    if !emitter.fits(&records)? {
                        if emitter.untouched() {
                            return Err(ExecutionError::Budget);
                        }
                        break;
                    }
                    for record in records {
                        emitter.push(source_index, record, committed_at.as_deref())?;
                    }
                }
                position = position.max(row.lsn);
            }
            changes.clear();
        } else if let Some(change) = strip_table_prefix(&row.data, schema, table)
            .or_else(|| truncate_change(&row.data, schema, table))
        {
            changes.push(change);
        }
    }
    Ok(CdcToken {
        lsn: position,
        snapshot: token.snapshot.filter(|snapshot| position < snapshot.until),
    })
}

/// Reads the table in one repeatable-read snapshot and returns a token that starts at the slot's
/// confirmed position and names the transactions the snapshot contained.
///
/// The slot decodes every transaction whose commit record follows its confirmed position. A
/// transaction can have written that record and still be invisible to a new snapshot, so the
/// snapshot is taken only once every transaction that existed when `marker` was assigned has
/// ended: each transaction the snapshot does not contain then committed after the confirmed
/// position, and the slot still holds it.
fn read_snapshot(
    session: &mut dyn CdcSession,
    emitter: &mut Emitter<'_, '_>,
    source_index: usize,
    schema: &str,
    table: &str,
    confirmed: u64,
    marker: u64,
) -> Result<CdcToken, ExecutionError> {
    let mut attempts = 0;
    let filter = loop {
        session.run(SNAPSHOT_BEGIN_SQL)?;
        let rows = session.rows(SNAPSHOT_STATE_SQL, &[])?;
        let until = first_text(&rows, 1)
            .and_then(parse_lsn_u64)
            .ok_or(ExecutionError::Response)?;
        let filter = first_text(&rows, 0)
            .and_then(|snapshot| SnapshotFilter::parse_server(snapshot, until))
            .ok_or(ExecutionError::Response)?;
        if filter.xmin > marker {
            break filter;
        }
        session.run("ROLLBACK")?;
        attempts += 1;
        if attempts >= SNAPSHOT_GATE_ATTEMPTS {
            return Err(ExecutionError::Deadline);
        }
        session.pause();
    };
    let sql = format!(
        "SELECT row_to_json(t)::text FROM {}.{} AS t",
        crate::quote_identifier(schema),
        crate::quote_identifier(table)
    );
    let rows = session.rows(&sql, &[])?;
    session.run("COMMIT")?;
    let snapshot_lsn = format_lsn(confirmed);
    for row in rows {
        let raw = row
            .into_iter()
            .next()
            .flatten()
            .ok_or(ExecutionError::Response)?;
        let mut record: Value = serde_json::from_str(&raw).map_err(|_| ExecutionError::Response)?;
        if let Some(object) = record.as_object_mut() {
            object.insert(CDC_OP_COLUMN.to_owned(), json!("r"));
            object.insert(CDC_CURSOR_COLUMN.to_owned(), json!(snapshot_lsn));
            object.insert(CDC_DELETED_AT_COLUMN.to_owned(), Value::Null);
        }
        emitter.push(source_index, record, None)?;
    }
    Ok(CdcToken {
        lsn: confirmed,
        snapshot: Some(filter).filter(|filter| confirmed < filter.until),
    })
}

/// The change text after `table schema.table: `. The server quotes a name that is not plain
/// lower case or is a keyword, so each part is accepted bare or quoted. A quoted part doubles
/// every embedded double quote, exactly as the server's own identifier quoting does.
fn strip_table_prefix<'a>(data: &'a str, schema: &str, table: &str) -> Option<&'a str> {
    fn part<'a>(rest: &'a str, name: &str) -> Option<&'a str> {
        let quoted = crate::quote_identifier(name);
        rest.strip_prefix(quoted.as_str())
            .or_else(|| rest.strip_prefix(name))
    }
    let rest = data.strip_prefix("table ")?;
    let rest = part(rest, schema)?.strip_prefix('.')?;
    part(rest, table)?.strip_prefix(": ")
}

/// One identifier of a decoded relation name: quoted with doubled embedded quotes, or bare up to
/// the next `.`, `,` or `:`. Returns the unquoted name and the text after it.
fn decoded_identifier(input: &str) -> Option<(String, &str)> {
    if let Some(quoted) = input.strip_prefix('"') {
        let mut name = String::new();
        let mut chars = quoted.char_indices();
        while let Some((index, ch)) = chars.next() {
            if ch != '"' {
                name.push(ch);
            } else if quoted[index + 1..].starts_with('"') {
                name.push('"');
                chars.next();
            } else {
                return Some((name, &quoted[index + 1..]));
            }
        }
        None
    } else {
        let end = input.find(['.', ',', ':'])?;
        (end > 0).then(|| (input[..end].to_owned(), &input[end..]))
    }
}

/// The change text of a `TRUNCATE` line when the table is among the relations it names.
///
/// The decoder writes one line for a statement, `table a.x, b.y: TRUNCATE: (no-flags)`, so the
/// list is read name by name; a quoted name can hold a comma. The text returned starts at
/// `TRUNCATE:` and is handled like the tuple text of the other changes.
fn truncate_change<'a>(data: &'a str, schema: &str, table: &str) -> Option<&'a str> {
    let mut rest = data.strip_prefix("table ")?;
    let mut found = false;
    loop {
        let (relation_schema, after) = decoded_identifier(rest)?;
        let (relation_table, after) = decoded_identifier(after.strip_prefix('.')?)?;
        found |= relation_schema == schema && relation_table == table;
        if let Some(next) = after.strip_prefix(", ") {
            rest = next;
        } else {
            let change = after.strip_prefix(": ")?;
            return (found && change.starts_with("TRUNCATE:")).then_some(change);
        }
    }
}

pub(crate) fn parse_lsn_u64(lsn: &str) -> Option<u64> {
    let (hi, lo) = lsn.split_once('/')?;
    let hi = u64::from_str_radix(hi, 16).ok()?;
    let lo = u64::from_str_radix(lo, 16).ok()?;
    (hi <= u64::from(u32::MAX) && lo <= u64::from(u32::MAX)).then_some((hi << 32) | lo)
}

fn format_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

fn parse_commit_timestamp(data: &str) -> Option<String> {
    let rest = data.strip_prefix("COMMIT")?;
    let (_, ts) = rest.split_once("(at ")?;
    let ts = ts.strip_suffix(')')?.trim();
    Some(ts.to_owned())
}

/// Parse one `test_decoding` tuple line after `table schema.table: `.
pub(crate) fn parse_test_decoding_change(
    rest: &str,
    lsn: &str,
    commit_ts: Option<&str>,
) -> Option<Value> {
    if rest.starts_with("TRUNCATE:") {
        // A marker row: the table was emptied at this position. It carries no column values.
        let mut obj = Map::new();
        obj.insert(CDC_OP_COLUMN.to_owned(), json!("t"));
        obj.insert(CDC_CURSOR_COLUMN.to_owned(), json!(lsn));
        obj.insert(CDC_DELETED_AT_COLUMN.to_owned(), Value::Null);
        return Some(Value::Object(obj));
    }
    let (op, cols_str) = if let Some(s) = rest.strip_prefix("INSERT: ") {
        ("c", s)
    } else if let Some(s) = rest.strip_prefix("UPDATE: ") {
        // When REPLICA IDENTITY FULL is set, `old-key: ... new-tuple: ...` appears.
        let tuple = s.split_once("new-tuple: ").map_or(s, |(_, new)| new);
        ("u", tuple)
    } else {
        let s = rest.strip_prefix("DELETE: ")?;
        ("d", s)
    };
    let mut obj = parse_decoding_columns(cols_str);
    obj.insert(CDC_OP_COLUMN.to_owned(), json!(op));
    obj.insert(CDC_CURSOR_COLUMN.to_owned(), json!(lsn));
    obj.insert(
        CDC_DELETED_AT_COLUMN.to_owned(),
        if op == "d" {
            Value::String(
                commit_ts
                    .map(str::to_owned)
                    .unwrap_or_else(|| chrono::Utc::now().to_rfc3339()),
            )
        } else {
            Value::Null
        },
    );
    Some(Value::Object(obj))
}

fn parse_decoding_columns(input: &str) -> Map<String, Value> {
    let mut out = Map::new();
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && bytes[i] == b' ' {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        // Column name up to '['
        let name_start = i;
        while i < bytes.len() && bytes[i] != b'[' {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let col_name = &input[name_start..i];
        i += 1; // skip '['
        let type_start = i;
        while i < bytes.len() && bytes[i] != b']' {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let col_type = &input[type_start..i];
        i += 1; // skip ']'
        if i >= bytes.len() || bytes[i] != b':' {
            break;
        }
        i += 1; // skip ':'
        let val = if i < bytes.len() && bytes[i] == b'\'' {
            i += 1;
            let mut text = String::new();
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        text.push('\'');
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    let ch = input[i..].chars().next().unwrap();
                    text.push(ch);
                    i += ch.len_utf8();
                }
            }
            convert_decoded_value(col_type, &text, true)
        } else {
            let val_start = i;
            while i < bytes.len() && bytes[i] != b' ' {
                i += 1;
            }
            let raw = &input[val_start..i];
            convert_decoded_value(col_type, raw, false)
        };
        out.insert(col_name.to_owned(), val);
    }
    out
}

fn convert_decoded_value(col_type: &str, raw: &str, quoted: bool) -> Value {
    if !quoted && raw == "null" {
        return Value::Null;
    }
    match col_type {
        "boolean" => match raw {
            "true" | "t" => Value::Bool(true),
            "false" | "f" => Value::Bool(false),
            _ => Value::String(raw.to_owned()),
        },
        "smallint" | "integer" | "bigint" => raw
            .parse::<i64>()
            .map_or_else(|_| Value::String(raw.to_owned()), |n| json!(n)),
        "real" | "double precision" | "numeric" => raw
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map_or_else(|| Value::String(raw.to_owned()), Value::Number),
        "json" | "jsonb" => {
            serde_json::from_str(raw).unwrap_or_else(|_| Value::String(raw.to_owned()))
        }
        _ => Value::String(raw.to_owned()),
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
    use std::collections::VecDeque;
    use std::time::Duration;

    struct FixedClock;
    impl Clock for FixedClock {
        fn now(&self) -> chrono::DateTime<chrono::Utc> {
            chrono::DateTime::parse_from_rfc3339("2026-06-01T00:00:00Z")
                .unwrap()
                .with_timezone(&chrono::Utc)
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
        fn owned_page(&mut self, stream: usize, records: Vec<Value>) -> Result<(), ExecutionError> {
            self.0.entry(stream).or_default().extend(records);
            Ok(())
        }
    }

    const SLOT: &str = "runnel_cdc_test";

    /// A session that records every statement in order and answers from a script.
    #[derive(Default)]
    struct ScriptedSession {
        log: Vec<String>,
        answers: VecDeque<Vec<Vec<Option<String>>>>,
    }

    impl ScriptedSession {
        fn answering(answers: &[&[&[&str]]]) -> Self {
            Self {
                log: Vec::new(),
                answers: answers
                    .iter()
                    .map(|rows| {
                        rows.iter()
                            .map(|row| row.iter().map(|cell| Some((*cell).to_owned())).collect())
                            .collect()
                    })
                    .collect(),
            }
        }
    }

    impl CdcSession for ScriptedSession {
        fn rows(
            &mut self,
            sql: &str,
            params: &[&str],
        ) -> Result<Vec<Vec<Option<String>>>, ExecutionError> {
            self.log.push(if params.is_empty() {
                sql.to_owned()
            } else {
                format!("{sql} <- {}", params.join(", "))
            });
            Ok(self.answers.pop_front().expect("an unscripted statement"))
        }
        fn run(&mut self, sql: &str) -> Result<(), ExecutionError> {
            self.log.push(sql.to_owned());
            Ok(())
        }
        fn pause(&mut self) {
            self.log.push("pause".to_owned());
        }
    }

    fn token(lsn: &str, snapshot: Option<Value>) -> Value {
        let mut token = json!({ "mode": "cdc", "position": "commit", "slot": SLOT, "lsn": lsn });
        if let Some(snapshot) = snapshot {
            token["snapshot"] = snapshot;
        }
        json!({ "state_type": "sync_token", "token": token.to_string() })
    }

    fn next_token(outcome: &ExecutionOutcome, stream: usize) -> Value {
        serde_json::from_str(
            outcome.next_cursor_states[&stream]["token"]
                .as_str()
                .unwrap(),
        )
        .unwrap()
    }

    /// Runs change capture for `public.orders` (stream 0) and `public.items` (stream 1).
    fn run_cdc(
        session: &mut ScriptedSession,
        streams: &[usize],
        committed: BTreeMap<usize, Value>,
    ) -> (
        Result<(), ExecutionError>,
        BTreeMap<usize, Vec<Value>>,
        ExecutionOutcome,
    ) {
        run_cdc_with_limits(session, streams, committed, Limits::default())
    }

    fn run_cdc_with_limits(
        session: &mut ScriptedSession,
        streams: &[usize],
        committed: BTreeMap<usize, Value>,
        limits: Limits,
    ) -> (
        Result<(), ExecutionError>,
        BTreeMap<usize, Vec<Value>>,
        ExecutionOutcome,
    ) {
        let plan = [
            json!({ "schema": "public", "table": "orders" }),
            json!({ "schema": "public", "table": "items" }),
        ];
        let mut sink = CollectSink::default();
        let mut outcome = ExecutionOutcome::new();
        let mut context = SourceRunContext {
            config: &Map::new(),
            secret_references: &BTreeMap::new(),
            selected_streams: streams
                .iter()
                .map(|index| SelectedStreamDescriptor {
                    source_index: *index,
                    stream_key: format!("[\"public\",\"{index}\"]"),
                    source_mode: SourceSyncMode::Incremental,
                    primary_key_paths: vec![vec!["id".into()]],
                    cursor_field: Some(CDC_CURSOR_COLUMN.into()),
                })
                .collect(),
            adapter_plan: None,
            committed_cursor_states: committed,
            limits: &limits,
            mode: Mode::Extract,
            allow_incremental: true,
            pins: &BTreeMap::new(),
            http: &mut NoHttp,
            secrets: &mut FixedSecret(String::new()),
            clock: &mut FixedClock,
            sink: &mut sink,
            lease_supervisor: None,
            cancellation: None,
        };
        let result = execute_cdc(session, &mut context, &plan, SLOT, &mut outcome);
        (result, sink.0, outcome)
    }

    #[test]
    fn a_transaction_is_filtered_by_its_commit_position_and_the_snapshot_not_by_its_change_position()
     {
        // The snapshot saw transaction 11. Transaction 10 was still open then, and 12 started
        // later. The slot hands over whole transactions in commit order. The change of 10 was
        // written before the committed position, yet 10 committed after the snapshot, so its
        // row is neither in the snapshot nor past a filter by change position.
        let slot_state: &[&[&str]] = &[&["test_decoding", "true", "0/100"]];
        let mut session = ScriptedSession::answering(&[
            slot_state,
            &[
                &["0/110", "11", "BEGIN 11"],
                &["0/110", "11", "table public.orders: INSERT: id[bigint]:2"],
                &["0/120", "11", "COMMIT 11 (at 2026-06-01 10:00:00+00)"],
                &["0/60", "10", "BEGIN 10"],
                &["0/60", "10", "table public.orders: INSERT: id[bigint]:1"],
                &["0/150", "10", "COMMIT 10 (at 2026-06-01 10:00:01+00)"],
                &["0/130", "12", "BEGIN 12"],
                &["0/130", "12", "table public.items: INSERT: id[bigint]:9"],
                &["0/140", "12", "table public.orders: DELETE: id[bigint]:3"],
                &["0/180", "12", "COMMIT 12 (at 2026-06-01 10:00:02+00)"],
                &["0/190", "13", "BEGIN 13"],
                &["0/190", "13", "table public.orders: INSERT: id[bigint]:4"],
            ],
        ]);
        let snapshot = json!({ "xmin": 10, "xmax": 12, "in_progress": [10], "until": "0/200" });
        let (result, records, outcome) = run_cdc(
            &mut session,
            &[0],
            BTreeMap::from([(0, token("0/100", Some(snapshot.clone())))]),
        );
        result.unwrap();
        // No advance: the slot is already at the committed position.
        assert_eq!(
            session.log,
            [
                format!("{SLOT_STATE_SQL} <- {SLOT}"),
                format!("{PEEK_SQL} <- {SLOT}, {}", Limits::default().records),
            ]
        );
        let records = &records[&0];
        assert_eq!(records.len(), 2, "{records:?}");
        assert_eq!(records[0]["id"], json!(1));
        assert_eq!(records[0][CDC_CURSOR_COLUMN], json!("0/150"));
        assert_eq!(records[1]["id"], json!(3));
        assert_eq!(records[1]["_runnel_cdc_op"], json!("d"));
        assert_eq!(records[1][CDC_CURSOR_COLUMN], json!("0/180"));
        assert_eq!(
            records[1]["_runnel_cdc_deleted_at"],
            json!("2026-06-01 10:00:02+00")
        );
        // The position is the last whole transaction, not the trailing one without a COMMIT,
        // and the snapshot stays in the token until the position passes its bound.
        let next = next_token(&outcome, 0);
        assert_eq!(next["lsn"], json!("0/180"));
        assert_eq!(next["snapshot"], snapshot);

        let mut session = ScriptedSession::answering(&[
            &[&["test_decoding", "true", "0/180"]],
            &[
                &["0/210", "11", "BEGIN 11"],
                &["0/210", "11", "table public.orders: INSERT: id[bigint]:5"],
                &["0/220", "11", "COMMIT 11"],
            ],
        ]);
        let (result, records, outcome) = run_cdc(
            &mut session,
            &[0],
            BTreeMap::from([(0, token("0/180", Some(snapshot)))]),
        );
        result.unwrap();
        // Past the bound a transaction id the snapshot knew cannot be the same transaction.
        assert_eq!(records[&0].len(), 1);
        let next = next_token(&outcome, 0);
        assert_eq!(next["lsn"], json!("0/220"));
        assert!(next.get("snapshot").is_none());
    }

    #[test]
    fn the_first_read_waits_for_older_transactions_and_records_what_the_snapshot_contains() {
        let mut session = ScriptedSession::answering(&[
            &[],
            &[&["0/100"]],
            &[&["test_decoding", "true", "0/100"]],
            &[&["500"]],
            &[&["498:505:498,501", "0/1F0"]],
            &[&["501:505:501,503", "0/200"]],
            &[&[r#"{"id":1}"#], &[r#"{"id":2}"#]],
        ]);
        let (result, records, outcome) = run_cdc(&mut session, &[0], BTreeMap::new());
        result.unwrap();
        assert_eq!(
            session.log,
            [
                format!("{SLOT_STATE_SQL} <- {SLOT}"),
                format!("{SLOT_CREATE_SQL} <- {SLOT}"),
                format!("{SLOT_STATE_SQL} <- {SLOT}"),
                MARKER_SQL.to_owned(),
                SNAPSHOT_BEGIN_SQL.to_owned(),
                SNAPSHOT_STATE_SQL.to_owned(),
                "ROLLBACK".to_owned(),
                "pause".to_owned(),
                SNAPSHOT_BEGIN_SQL.to_owned(),
                SNAPSHOT_STATE_SQL.to_owned(),
                r#"SELECT row_to_json(t)::text FROM "public"."orders" AS t"#.to_owned(),
                "COMMIT".to_owned(),
            ]
        );
        let records = &records[&0];
        assert_eq!(records.len(), 2);
        assert_eq!(records[0]["_runnel_cdc_op"], json!("r"));
        assert_eq!(records[0][CDC_CURSOR_COLUMN], json!("0/100"));
        assert_eq!(
            next_token(&outcome, 0),
            json!({
                "mode": "cdc",
                "position": "commit",
                "slot": SLOT,
                "lsn": "0/100",
                "snapshot": { "xmin": 501, "xmax": 505, "in_progress": [501, 503], "until": "0/200" },
            })
        );
    }

    #[test]
    fn a_snapshot_filter_reads_short_transaction_ids_in_the_epoch_of_the_snapshot() {
        let epoch = 1_u64 << 32;
        let filter =
            SnapshotFilter::parse_server(&format!("{}:{}:{}", epoch + 5, epoch + 9, epoch + 5), 0)
                .unwrap();
        assert!(filter.contains(4));
        assert!(!filter.contains(5));
        assert!(filter.contains(7));
        assert!(!filter.contains(9));
        // An id just below the wrap belongs to the epoch before the snapshot's.
        assert!(filter.contains(u64::from(u32::MAX)));
        assert!(SnapshotFilter::parse_server("7:7:", 0).unwrap().contains(6));
        assert!(SnapshotFilter::parse_server("7:x:", 0).is_none());
    }

    #[test]
    fn each_connection_gets_its_own_slot_name() {
        let connection = |id: &str, slot: Option<&str>| {
            let mut connection = json!({ "id": id, "config": {} });
            if let Some(slot) = slot {
                connection["config"]["replication_slot"] = json!(slot);
            }
            connection
        };
        let first = connection_slot_name(&connection("orders_to_lake", None)).unwrap();
        let second = connection_slot_name(&connection("orders_to_warehouse", None)).unwrap();
        assert_ne!(first, second);
        assert_eq!(
            first,
            connection_slot_name(&connection("orders_to_lake", None)).unwrap()
        );
        assert!(first.starts_with("runnel_cdc_"));
        // A configured name is a prefix: two connections of one source still differ.
        let named = connection_slot_name(&connection("orders_to_lake", Some("sales"))).unwrap();
        assert!(named.starts_with("sales_"));
        assert_ne!(
            named,
            connection_slot_name(&connection("orders_to_warehouse", Some("sales"))).unwrap()
        );
        let long = connection_slot_name(&connection("a", Some(&"s".repeat(63)))).unwrap();
        assert_eq!(long.len(), 63);
        assert!(valid_identifier(&long));
        assert_eq!(
            connection_slot_name(&connection("a", Some("Sales")))
                .unwrap_err()
                .code,
            "RNL-POSTGRES-CONFIG-INVALID"
        );
    }

    #[test]
    fn a_slot_advanced_past_a_committed_position_is_refused_before_anything_is_read() {
        let mut session = ScriptedSession::answering(&[&[&["test_decoding", "true", "0/300"]]]);
        let (result, records, outcome) = run_cdc(
            &mut session,
            &[0, 1],
            BTreeMap::from([(0, token("0/400", None)), (1, token("0/200", None))]),
        );
        assert_eq!(result, Err(ExecutionError::SourceCursorInvalid));
        assert_eq!(session.log, [format!("{SLOT_STATE_SQL} <- {SLOT}")]);
        assert!(records.is_empty());
        assert!(outcome.next_cursor_states.is_empty());
    }

    #[test]
    fn a_missing_slot_is_not_recreated_under_a_committed_position() {
        let mut session = ScriptedSession::answering(&[&[]]);
        let (result, _, _) = run_cdc(
            &mut session,
            &[0],
            BTreeMap::from([(0, token("0/200", None))]),
        );
        assert_eq!(result, Err(ExecutionError::SourceCursorInvalid));
        assert_eq!(session.log, [format!("{SLOT_STATE_SQL} <- {SLOT}")]);
    }

    #[test]
    fn a_token_of_another_slot_or_without_commit_positions_is_refused() {
        for token in [
            json!({ "mode": "cdc", "position": "commit", "slot": "runnel_cdc_slot", "lsn": "0/200" }),
            json!({ "mode": "cdc", "slot": SLOT, "lsn": "0/200", "inclusive": true }),
        ] {
            let mut session = ScriptedSession::default();
            let state = json!({ "state_type": "sync_token", "token": token.to_string() });
            let (result, _, _) = run_cdc(&mut session, &[0], BTreeMap::from([(0, state)]));
            assert_eq!(result, Err(ExecutionError::SourceCursorInvalid));
            assert!(session.log.is_empty());
        }
    }

    #[test]
    fn a_slot_of_another_plugin_or_database_is_refused() {
        for row in [
            ["pgoutput", "true", "0/100"],
            ["test_decoding", "false", "0/100"],
        ] {
            let mut session = ScriptedSession::answering(&[&[&row]]);
            let (result, _, _) = run_cdc(&mut session, &[0], BTreeMap::new());
            assert_eq!(result, Err(ExecutionError::Configuration));
        }
    }

    #[test]
    fn the_slot_advances_only_to_the_lowest_committed_position_and_never_past_an_unread_stream() {
        let mut session = ScriptedSession::answering(&[
            &[&["test_decoding", "true", "0/100"]],
            &[&["0/200"]],
            &[
                &["0/210", "20", "BEGIN 20"],
                &["0/210", "20", "table public.items: INSERT: id[bigint]:7"],
                &["0/260", "20", "COMMIT 20"],
                &["0/410", "21", "BEGIN 21"],
                &["0/410", "21", "table public.orders: INSERT: id[bigint]:8"],
                &["0/460", "21", "COMMIT 21"],
            ],
        ]);
        let (result, records, outcome) = run_cdc(
            &mut session,
            &[0, 1],
            BTreeMap::from([(0, token("0/400", None)), (1, token("0/200", None))]),
        );
        result.unwrap();
        // One read of the slot serves both streams.
        assert_eq!(
            session.log,
            [
                format!("{SLOT_STATE_SQL} <- {SLOT}"),
                format!("{SLOT_ADVANCE_SQL} <- {SLOT}, 0/200"),
                format!("{PEEK_SQL} <- {SLOT}, {}", Limits::default().records),
            ]
        );
        assert_eq!(records[&0].len(), 1);
        assert_eq!(records[&1].len(), 1);
        assert_eq!(next_token(&outcome, 0)["lsn"], json!("0/460"));
        assert_eq!(next_token(&outcome, 1)["lsn"], json!("0/460"));

        // A stream that still needs its snapshot keeps the slot where it is.
        let mut session = ScriptedSession::answering(&[
            &[&["test_decoding", "true", "0/100"]],
            &[],
            &[&["30"]],
            &[&["31:31:", "0/500"]],
            &[],
        ]);
        let (result, _, outcome) = run_cdc(
            &mut session,
            &[0, 1],
            BTreeMap::from([(0, token("0/400", None))]),
        );
        result.unwrap();
        assert!(
            !session
                .log
                .iter()
                .any(|sql| sql.starts_with(SLOT_ADVANCE_SQL))
        );
        assert_eq!(next_token(&outcome, 1)["lsn"], json!("0/100"));
    }

    #[test]
    fn a_transaction_that_exceeds_the_remaining_budget_waits_for_the_next_run_instead_of_failing_every_run()
     {
        // Both tables have a pending transaction of two changes and a run may emit three records.
        // The second stream's transaction does not fit what the first left, so the second stream
        // stops before it and keeps its position; the first stream moves on. A peek is not
        // filled by the budget, so the same prefix is not read forever.
        let slot_state: &[&[&str]] = &[&["test_decoding", "true", "0/100"]];
        let mut session = ScriptedSession::answering(&[
            slot_state,
            &[
                &["0/110", "21", "BEGIN 21"],
                &["0/110", "21", "table public.orders: INSERT: id[bigint]:1"],
                &["0/110", "21", "table public.orders: INSERT: id[bigint]:2"],
                &["0/120", "21", "COMMIT 21 (at 2026-06-01 10:00:00+00)"],
                &["0/130", "22", "BEGIN 22"],
                &["0/130", "22", "table public.items: INSERT: id[bigint]:7"],
                &["0/130", "22", "table public.items: INSERT: id[bigint]:8"],
                &["0/140", "22", "COMMIT 22 (at 2026-06-01 10:00:01+00)"],
            ],
        ]);
        let limits = Limits {
            records: 3,
            ..Limits::default()
        };
        let (result, records, outcome) = run_cdc_with_limits(
            &mut session,
            &[0, 1],
            BTreeMap::from([(0, token("0/100", None)), (1, token("0/100", None))]),
            limits,
        );
        result.unwrap();
        assert_eq!(records[&0].len(), 2);
        assert!(!records.contains_key(&1));
        // The first stream also passed the second transaction, which touched only the other table.
        assert_eq!(next_token(&outcome, 0)["lsn"], json!("0/140"));
        // The second stream passed the first transaction, which did not touch its table, and
        // stopped before the second one.
        assert_eq!(next_token(&outcome, 1)["lsn"], json!("0/120"));
    }

    #[test]
    fn a_transaction_larger_than_a_whole_run_budget_fails_with_a_budget_error() {
        let slot_state: &[&[&str]] = &[&["test_decoding", "true", "0/100"]];
        let mut session = ScriptedSession::answering(&[
            slot_state,
            &[
                &["0/110", "21", "BEGIN 21"],
                &["0/110", "21", "table public.orders: INSERT: id[bigint]:1"],
                &["0/110", "21", "table public.orders: INSERT: id[bigint]:2"],
                &["0/120", "21", "COMMIT 21 (at 2026-06-01 10:00:00+00)"],
            ],
        ]);
        let limits = Limits {
            records: 1,
            ..Limits::default()
        };
        let (result, records, outcome) = run_cdc_with_limits(
            &mut session,
            &[0],
            BTreeMap::from([(0, token("0/100", None))]),
            limits,
        );
        assert!(matches!(result, Err(ExecutionError::Budget)));
        assert!(records.is_empty());
        assert!(outcome.next_cursor_states.is_empty());
    }

    #[test]
    fn a_change_line_is_matched_whether_or_not_the_server_quoted_the_table_name() {
        assert_eq!(
            strip_table_prefix(
                "table public.orders: INSERT: id[bigint]:1",
                "public",
                "orders"
            ),
            Some("INSERT: id[bigint]:1")
        );
        assert_eq!(
            strip_table_prefix(
                r#"table "Sales"."user": DELETE: id[bigint]:1"#,
                "Sales",
                "user"
            ),
            Some("DELETE: id[bigint]:1")
        );
        assert_eq!(
            strip_table_prefix(
                "table public.orders_old: INSERT: id[bigint]:1",
                "public",
                "orders"
            ),
            None
        );
    }

    #[test]
    fn a_change_line_of_a_name_with_a_double_quote_is_matched_with_the_quote_doubled() {
        assert_eq!(
            strip_table_prefix(
                r#"table "a""b"."c""d": INSERT: id[bigint]:1"#,
                "a\"b",
                "c\"d"
            ),
            Some("INSERT: id[bigint]:1")
        );
        assert_eq!(
            strip_table_prefix(
                r#"table "a""b".orders: INSERT: id[bigint]:1"#,
                "a\"b",
                "orders"
            ),
            Some("INSERT: id[bigint]:1")
        );
        // A single quote inside the name is not the doubled form the server writes.
        assert_eq!(
            strip_table_prefix(
                r#"table "a"b".orders: INSERT: id[bigint]:1"#,
                "a\"b",
                "orders"
            ),
            None
        );
    }

    #[test]
    fn a_truncate_line_is_a_marker_for_each_captured_table_it_names() {
        let line = "table public.items, public.orders, \"odd, name\".\"x\"\"y\": TRUNCATE: restart_identity cascade";
        assert!(truncate_change(line, "public", "orders").is_some());
        assert!(truncate_change(line, "public", "items").is_some());
        assert!(truncate_change(line, "odd, name", "x\"y").is_some());
        assert_eq!(truncate_change(line, "public", "other"), None);
        assert_eq!(truncate_change(line, "other", "orders"), None);
        // An insert into a table is not a truncate, and a truncate line is no row change.
        assert_eq!(
            truncate_change(
                "table public.orders: INSERT: id[bigint]:1",
                "public",
                "orders"
            ),
            None
        );
        assert_eq!(strip_table_prefix(line, "public", "items"), None);
        let marker = parse_test_decoding_change("TRUNCATE: (no-flags)", "0/16B3748", None).unwrap();
        assert_eq!(
            marker,
            json!({
                "_runnel_cdc_op": "t",
                "_runnel_cdc_cursor": "0/16B3748",
                "_runnel_cdc_deleted_at": null,
            })
        );
    }

    #[test]
    fn a_truncate_keeps_its_place_in_commit_order_and_marks_only_captured_tables() {
        let slot_state: &[&[&str]] = &[&["test_decoding", "true", "0/100"]];
        let mut session = ScriptedSession::answering(&[
            slot_state,
            &[
                &["0/110", "11", "BEGIN 11"],
                &["0/110", "11", "table public.orders: INSERT: id[bigint]:1"],
                &[
                    "0/111",
                    "11",
                    "table public.orders, public.items: TRUNCATE: (no-flags)",
                ],
                &["0/112", "11", "table public.orders: INSERT: id[bigint]:2"],
                &["0/113", "11", "table public.other: TRUNCATE: (no-flags)"],
                &["0/120", "11", "COMMIT 11 (at 2026-06-01 10:00:00+00)"],
            ],
        ]);
        let (result, records, _) = run_cdc(
            &mut session,
            &[0],
            BTreeMap::from([(0, token("0/100", None))]),
        );
        result.unwrap();
        let records = &records[&0];
        let ops: Vec<_> = records
            .iter()
            .map(|r| r["_runnel_cdc_op"].clone())
            .collect();
        assert_eq!(ops, [json!("c"), json!("t"), json!("c")], "{records:?}");
        assert_eq!(records[1][CDC_CURSOR_COLUMN], json!("0/120"));
        assert_eq!(records[2]["id"], json!(2));
        assert_eq!(records[1].as_object().unwrap().len(), 3);
    }

    #[test]
    fn a_dynamic_primary_key_is_kept_verbatim_or_refused_never_dropped() {
        let connection = |primary_key: Value| json!({ "id": "c", "config": {}, "streams": [{ "name": "orders", "primary_key": primary_key }] });
        let plan = compile_dynamic_document(&connection(json!(["we\"ird", "id"])), false).unwrap();
        assert_eq!(
            plan.adapter_plan["queries"][0]["primary_key"],
            json!(["we\"ird", "id"])
        );
        for refused in [
            json!(["id", 7]),
            json!([""]),
            json!("id"),
            json!(["x".repeat(64)]),
        ] {
            assert_eq!(
                compile_dynamic_document(&connection(refused), false)
                    .unwrap_err()
                    .code,
                "RNL-POSTGRES-PRIMARY-KEY-INVALID"
            );
        }
    }

    #[test]
    fn a_change_capture_check_needs_logical_change_records() {
        let mut session = ScriptedSession::answering(&[&[&["logical"]]]);
        check_prerequisites(&mut session).unwrap();
        assert_eq!(session.log, [WAL_LEVEL_SQL]);
        let mut session = ScriptedSession::answering(&[&[&["replica"]]]);
        assert_eq!(
            check_prerequisites(&mut session),
            Err(ExecutionError::Configuration)
        );
    }

    #[test]
    fn parses_test_decoding_insert_update_and_delete() {
        let ins = parse_test_decoding_change(
            "INSERT: id[bigint]:42 name[text]:'Alice O''Brien' active[boolean]:true note[text]:null",
            "0/16B3748",
            None,
        )
        .unwrap();
        assert_eq!(ins["id"], json!(42));
        assert_eq!(ins["name"], json!("Alice O'Brien"));
        assert_eq!(ins["active"], json!(true));
        assert_eq!(ins["note"], Value::Null);
        assert_eq!(ins["_runnel_cdc_op"], json!("c"));
        assert_eq!(ins["_runnel_cdc_cursor"], json!("0/16B3748"));
        assert_eq!(ins["_runnel_cdc_deleted_at"], Value::Null);

        let del = parse_test_decoding_change(
            "DELETE: id[bigint]:42",
            "0/16B3900",
            Some("2026-06-01T12:00:00Z"),
        )
        .unwrap();
        assert_eq!(del["id"], json!(42));
        assert_eq!(del["_runnel_cdc_op"], json!("d"));
        assert_eq!(del["_runnel_cdc_deleted_at"], json!("2026-06-01T12:00:00Z"));
    }

    #[test]
    #[ignore = "needs disposable postgres:17 with -c wal_level=logical (RUNNEL_TEST_PG_CDC_PORT & RUNNEL_TEST_PG_CDC_PASSWORD)"]
    fn live_postgres_dynamic_discover_and_logical_replication_cdc() {
        use runnel_core::sources::SourceAdapter;

        let port: u16 = std::env::var("RUNNEL_TEST_PG_CDC_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let password = std::env::var("RUNNEL_TEST_PG_CDC_PASSWORD").unwrap();

        let mut admin = postgres::Config::new()
            .host("127.0.0.1")
            .port(port)
            .user("postgres")
            .password(&password)
            .dbname("postgres")
            .connect(postgres::NoTls)
            .unwrap();
        admin
            .batch_execute(
                "DROP TABLE IF EXISTS public.customers;
                 CREATE TABLE public.customers (
                     id BIGINT PRIMARY KEY,
                     name TEXT NOT NULL,
                     active BOOLEAN NOT NULL
                 );
                 INSERT INTO public.customers VALUES (1, 'Alice', true), (2, 'Bob', false);",
            )
            .unwrap();

        let _ = crate::register();
        let adapter = crate::PostgresSource;
        let source_doc = json!({ "api_version": "runnel/v1", "kind": "postgres" });
        let base_cfg = json!({
            "host": "127.0.0.1",
            "port": port,
            "database": "postgres",
            "username": "postgres",
            "ssl_mode": "disable",
            "replication_method": "cdc",
            "replication_slot": "runnel_live_cdc_slot"
        });
        let cfg_map = base_cfg.as_object().unwrap().clone();
        let secret_refs = BTreeMap::from([(
            "password".into(),
            runnel_core::secrets::SecretRef::from_backend("env:PG_PASSWORD".into()),
        )]);
        let limits = Limits::default();

        // 1. Dynamic discovery with ZERO streams anywhere!
        let discover_conn = json!({
            "config": base_cfg,
            "secrets": { "password": "env:PG_PASSWORD" }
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
            .expect("customers discovered dynamically");
        assert_eq!(cust.primary_key, vec![vec!["id".to_owned()]]);
        assert_eq!(cust.cursor_field.as_deref(), Some(CDC_CURSOR_COLUMN));

        // 2. Direct table selection in connection (no pre-fixed streams in source!) + initial CDC snapshot
        let cdc_conn = json!({
            "id": "live_cdc",
            "config": base_cfg,
            "secrets": { "password": "env:PG_PASSWORD" },
            "streams": [{ "name": "public.customers", "sync_mode": "incremental" }]
        });
        let cdc_plan = adapter
            .compile_source_document(&source_doc, &cdc_conn)
            .expect("dynamic cdc compile");
        let slot = connection_slot_name(&cdc_conn).unwrap();
        assert_eq!(cdc_plan.adapter_plan["cdc_slot"], json!(slot));
        admin
            .execute(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1::text",
                &[&slot],
            )
            .unwrap();
        // A transaction that wrote before the first read and commits during it: the read waits
        // for it, so the row is in the snapshot and is not emitted again as a change.
        let mut writer = postgres::Config::new()
            .host("127.0.0.1")
            .port(port)
            .user("postgres")
            .password(&password)
            .dbname("postgres")
            .connect(postgres::NoTls)
            .unwrap();
        writer
            .batch_execute("BEGIN; INSERT INTO public.customers VALUES (4, 'Dee', true);")
            .unwrap();
        let committer = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(1500));
            writer.batch_execute("COMMIT").unwrap();
        });
        let selected = vec![SelectedStreamDescriptor {
            source_index: 0,
            stream_key: "[\"public\",\"customers\"]".into(),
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
        committer.join().unwrap();
        assert_eq!(sink.0[&0].len(), 3, "the in-flight row is in the snapshot");
        assert_eq!(sink.0[&0][0]["_runnel_cdc_op"], json!("r"));
        let cursor1 = first.next_cursor_states[&0].clone();

        // 3. Mutate table: INSERT, UPDATE, DELETE
        admin
            .batch_execute(
                "INSERT INTO public.customers VALUES (3, 'Cara', true);
                 UPDATE public.customers SET name = 'Alice Updated' WHERE id = 1;
                 DELETE FROM public.customers WHERE id = 2;
                 TRUNCATE public.customers;",
            )
            .unwrap();

        // 4. Incremental CDC run captures c, u, d from WAL!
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
            .expect("cdc wal changes");
        let events = &sink2.0[&0];
        assert_eq!(
            events.len(),
            4,
            "expected INSERT+UPDATE+DELETE+TRUNCATE: {events:?}"
        );
        assert_eq!(events[0]["_runnel_cdc_op"], json!("c"));
        assert_eq!(events[0]["id"], json!(3));
        assert_eq!(events[1]["_runnel_cdc_op"], json!("u"));
        assert_eq!(events[1]["name"], json!("Alice Updated"));
        assert_eq!(events[2]["_runnel_cdc_op"], json!("d"));
        assert_eq!(events[2]["id"], json!(2));
        assert!(!events[2]["_runnel_cdc_deleted_at"].is_null());
        assert_eq!(events[3]["_runnel_cdc_op"], json!("t"));
        assert!(events[3]["_runnel_cdc_deleted_at"].is_null());
        let cursor2 = second.next_cursor_states[&0].clone();

        // 5. Third CDC run with no mutations advances slot cleanly and emits 0 records
        let mut sink3 = CollectSink::default();
        let third = adapter
            .execute(SourceRunContext {
                config: &cfg_map,
                secret_references: &secret_refs,
                selected_streams: selected.clone(),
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
        let cursor3 = third.next_cursor_states[&0].clone();

        // 6. Check reads no synthetic cursor column from a change-capture table.
        let checked = adapter
            .execute(SourceRunContext {
                config: &cfg_map,
                secret_references: &secret_refs,
                selected_streams: selected.clone(),
                adapter_plan: Some(&cdc_plan.adapter_plan),
                committed_cursor_states: BTreeMap::new(),
                limits: &limits,
                mode: Mode::Check,
                allow_incremental: true,
                pins: &BTreeMap::new(),
                http: &mut NoHttp,
                secrets: &mut FixedSecret(password.clone()),
                clock: &mut FixedClock,
                sink: &mut CollectSink::default(),
                lease_supervisor: None,
                cancellation: None,
            })
            .expect("cdc check");
        assert_eq!(checked.report.checked_streams, 1);

        // 7. Check of a table without a key or cursor needs no column beyond the table.
        admin
            .batch_execute(
                "DROP TABLE IF EXISTS public.notes; CREATE TABLE public.notes (body TEXT);",
            )
            .unwrap();
        let mut plain_cfg = cfg_map.clone();
        plain_cfg.remove("replication_method");
        plain_cfg.remove("replication_slot");
        let plain_plan = adapter
            .compile_source_document(
                &source_doc,
                &json!({
                    "id": "live_plain",
                    "config": plain_cfg,
                    "secrets": { "password": "env:PG_PASSWORD" },
                    "streams": [{ "name": "public.notes" }]
                }),
            )
            .expect("keyless compile");
        let keyless = vec![SelectedStreamDescriptor {
            source_index: 0,
            stream_key: "[\"public\",\"notes\"]".into(),
            source_mode: SourceSyncMode::FullRefresh,
            primary_key_paths: vec![],
            cursor_field: None,
        }];
        let checked = adapter
            .execute(SourceRunContext {
                config: &plain_cfg,
                secret_references: &secret_refs,
                selected_streams: keyless,
                adapter_plan: Some(&plain_plan.adapter_plan),
                committed_cursor_states: BTreeMap::new(),
                limits: &limits,
                mode: Mode::Check,
                allow_incremental: true,
                pins: &BTreeMap::new(),
                http: &mut NoHttp,
                secrets: &mut FixedSecret(password.clone()),
                clock: &mut FixedClock,
                sink: &mut CollectSink::default(),
                lease_supervisor: None,
                cancellation: None,
            })
            .expect("keyless check");
        assert_eq!(checked.report.checked_streams, 1);

        // 8. Something else advances the slot past the committed position: the changes in
        //    between are gone, so the run is refused instead of skipping them.
        admin
            .batch_execute("INSERT INTO public.customers VALUES (5, 'Eve', true);")
            .unwrap();
        admin
            .execute(
                "SELECT pg_replication_slot_advance($1::text::name, pg_current_wal_lsn())",
                &[&slot],
            )
            .unwrap();
        let refused = adapter.execute(SourceRunContext {
            config: &cfg_map,
            secret_references: &secret_refs,
            selected_streams: selected,
            adapter_plan: Some(&cdc_plan.adapter_plan),
            committed_cursor_states: BTreeMap::from([(0, cursor3)]),
            limits: &limits,
            mode: Mode::Extract,
            allow_incremental: true,
            pins: &BTreeMap::new(),
            http: &mut NoHttp,
            secrets: &mut FixedSecret(password.clone()),
            clock: &mut FixedClock,
            sink: &mut CollectSink::default(),
            lease_supervisor: None,
            cancellation: None,
        });
        assert_eq!(refused.err(), Some(ExecutionError::SourceCursorInvalid));
    }
}
