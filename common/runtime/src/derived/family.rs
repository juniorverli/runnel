//! The source family that writes one output table.
//!
//! An output table is written by a nested run of its own, over a synthetic Connection document of
//! one stream. This family is that run's source: it opens no network connection, and hands the
//! rows the transform stage produced to the run's sink, one page at a time. The pages wait in a
//! process-wide slot named in the document's `config`, because a registered family is stateless
//! and shared. A slot holds how to read the pages ([`Staged`]), not the rows: the stage keeps an
//! output in its spool, and a page becomes rows only when this run asks for it.
//!
//! The stream is incremental with a primary key, the output's `primary_key` from the block, so the
//! document's write mode `append_deduped` keeps one row per key across runs: a retry over a larger
//! window writes the same keys again and the destination keeps one row for each.
//!
//! Which row of a key wins: with the block's `order_by`, the stream declares that column as its cursor
//! (an incrementing integer or a date-time), so the deduplicated write ranks rows by it first, the
//! greatest value winning, in the run and against the committed rows. Without it the cursor is an
//! opaque token, and a row of this run wins over a committed one, then the row the output gave last.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use runnel_core::Diagnostic;
use runnel_core::commit::CursorStateKind;
use runnel_core::execution::{ExecutionError, ExecutionOutcome, SyncMode};
use runnel_core::sources::{
    self, SelectedSourceStream, SourceAdapter, SourceCursorKind, SourceDocumentPlan,
    SourceRunContext, SourceStreamDefinition,
};
use serde_json::{Value, json};

/// The adapter ID of the family. A synthetic Source document names it.
pub const SOURCE_TYPE: &str = "derived";
/// The cursor column the plan declares. The family emits no cursor; the plan needs a name for it.
const CURSOR_FIELD: &str = "_runnel_row";
/// Rows handed to the sink in one page.
pub const PAGE_ROWS: usize = 1_000;

/// One pass over the rows of an output, a page at a time, in order.
pub type Pages = Box<dyn Iterator<Item = Result<Vec<Value>, ExecutionError>> + Send>;

/// The rows of one output, waiting for its run: how many there are, and how to read them.
pub struct Staged {
    rows: u64,
    pages: Pages,
}

impl Staged {
    /// `rows` is the number of rows `pages` gives in all. The run fails when they differ.
    pub fn new(rows: u64, pages: Pages) -> Self {
        Self { rows, pages }
    }

    /// Rows the caller already holds, as one page.
    pub fn from_rows(rows: Vec<Value>) -> Self {
        Self {
            rows: rows.len() as u64,
            pages: Box::new(std::iter::once(Ok(rows))),
        }
    }
}

/// The outputs waiting for a nested run, by slot.
static SLOTS: Mutex<BTreeMap<String, Staged>> = Mutex::new(BTreeMap::new());

/// Leaves `staged` for the run whose document names `slot`. A slot is read once.
pub fn stage(slot: &str, staged: Staged) {
    SLOTS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(slot.to_owned(), staged);
}

/// Leaves `rows` for the run whose document names `slot`. A slot is read once.
pub fn stage_rows(slot: &str, rows: Vec<Value>) {
    stage(slot, Staged::from_rows(rows));
}

/// Drops what a run left unread, so a failed run keeps nothing for the next.
pub fn clear_rows(slot: &str) {
    SLOTS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(slot);
}

fn take_rows(slot: &str) -> Option<Staged> {
    SLOTS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(slot)
}

/// Registers the family in the process composition root. Idempotent.
pub fn register() -> Result<bool, sources::RegistrationError> {
    sources::register(Arc::new(OutputFamily))
}

struct OutputFamily;

impl SourceAdapter for OutputFamily {
    fn source_type(&self) -> &'static str {
        SOURCE_TYPE
    }

    fn specification(&self) -> Option<Value> {
        Some(json!({
            "type": "Spec",
            "connection_specification": {
                "type": "object",
                "additionalProperties": false,
                "required": ["table", "primary_key", "slot"],
                "properties": {
                    "table": {"type": "string"},
                    "primary_key": {"type": "array", "items": {"type": "string"}},
                    "slot": {"type": "string"},
                    "order_by": {"type": "string"},
                    "order_kind": {"enum": ["integer", "date-time"]}
                }
            }
        }))
    }

    fn compile_source_document(
        &self,
        _source_document: &Value,
        connection: &Value,
    ) -> Result<SourceDocumentPlan, Diagnostic> {
        let invalid = |message: &'static str| {
            runnel_core::diagnostic("RNL-MANIFEST-PLAN-INVALID", "source", "/config", message)
        };
        let config = connection
            .get("config")
            .ok_or_else(|| invalid("The derived output source has no config."))?;
        let table = config
            .get("table")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("The derived output source names no table."))?;
        let primary_key = config
            .get("primary_key")
            .and_then(Value::as_array)
            .ok_or_else(|| invalid("The derived output source names no primary key."))?
            .iter()
            .map(|column| column.as_str().map(|column| vec![column.to_owned()]))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| invalid("A primary key column is not a name."))?;
        let (cursor_field, cursor_kind) = match config.as_object().and_then(order) {
            Some((column, kind)) => (column.to_owned(), kind),
            None => (CURSOR_FIELD.to_owned(), SourceCursorKind::SyncToken),
        };
        let plan = SourceDocumentPlan {
            streams: vec![SourceStreamDefinition {
                name: table.to_owned(),
                namespace: None,
                json_schema: None,
                supported_sync_modes: vec![SyncMode::Incremental],
                primary_key,
                cursor_field: Some(cursor_field),
                cursor_kind: Some(cursor_kind),
                partitioned_cursor_state: false,
            }],
            selected_streams: vec![SelectedSourceStream {
                source_index: 0,
                sync_mode: SyncMode::Incremental,
            }],
            adapter_plan: json!({"table": table}),
        };
        plan.validate()?;
        Ok(plan)
    }

    fn execute(&self, context: SourceRunContext<'_>) -> Result<ExecutionOutcome, ExecutionError> {
        let slot = context
            .config
            .get("slot")
            .and_then(Value::as_str)
            .ok_or(ExecutionError::Configuration)?;
        let staged = take_rows(slot).ok_or(ExecutionError::Configuration)?;
        let stream = context
            .selected_streams
            .first()
            .ok_or(ExecutionError::Configuration)?
            .source_index;
        if staged.rows > context.limits.records as u64 {
            return Err(ExecutionError::Budget);
        }
        let mut greatest = order(context.config).map(|(column, kind)| Greatest::new(kind, column));
        let mut read = 0_u64;
        for rows in staged.pages {
            let rows = rows?;
            read = read.saturating_add(rows.len() as u64);
            if read > staged.rows {
                return Err(ExecutionError::Sink);
            }
            if let Some(greatest) = &mut greatest {
                greatest.observe(&rows)?;
            }
            for page in rows.chunks(PAGE_ROWS) {
                if context
                    .cancellation
                    .is_some_and(|cancellation| cancellation.is_cancelled())
                {
                    return Err(ExecutionError::Cancelled);
                }
                context.sink.page(stream, page)?;
            }
        }
        // The stage checked this many rows before any output committed; the run writes no other count.
        if read != staged.rows {
            return Err(ExecutionError::Sink);
        }
        // An incremental stream that wrote rows must commit a cursor with them. This family reads
        // its rows in full, so the cursor only records that it did: the destination keys the rows,
        // and nothing reads it back to select rows.
        let mut outcome = ExecutionOutcome::new();
        if read > 0 {
            match greatest {
                None => outcome.set_cursor_candidate(
                    stream,
                    CursorStateKind::SyncToken,
                    json!({"state_type": "sync_token", "token": format!("derived-output:{read}")}),
                )?,
                Some(greatest) => {
                    let committed = context.committed_cursor_states.get(&stream);
                    let (state_kind, value) = greatest.finish(committed)?;
                    outcome.set_cursor_candidate(stream, state_kind, value)?;
                }
            }
        }
        Ok(outcome)
    }
}

/// The order column of the output and the cursor kind it declares, when the block names one.
fn order(config: &serde_json::Map<String, Value>) -> Option<(&str, SourceCursorKind)> {
    let column = config.get("order_by").and_then(Value::as_str)?;
    match config.get("order_kind").and_then(Value::as_str)? {
        "integer" => Some((column, SourceCursorKind::Incrementing)),
        "date-time" => Some((column, SourceCursorKind::Datetime)),
        _ => None,
    }
}

/// The cursor an output with an order column commits: the greatest order value of its rows and of
/// the committed cursor. A run whose rows hold no order value keeps the committed one, or the least
/// value of the kind when there is none. The rows are observed a page at a time.
struct Greatest<'a> {
    kind: SourceCursorKind,
    column: &'a str,
    integer: Option<i64>,
    instant: Option<(chrono::DateTime<chrono::FixedOffset>, String)>,
}

impl<'a> Greatest<'a> {
    fn new(kind: SourceCursorKind, column: &'a str) -> Self {
        Self {
            kind,
            column,
            integer: None,
            instant: None,
        }
    }

    fn value(&mut self, value: &Value) -> Result<(), ExecutionError> {
        match self.kind {
            SourceCursorKind::Incrementing => {
                let number = value.as_i64().ok_or(ExecutionError::Response)?;
                self.integer = Some(self.integer.map_or(number, |best| best.max(number)));
            }
            _ => {
                let text = value.as_str().ok_or(ExecutionError::Response)?;
                let instant = chrono::DateTime::parse_from_rfc3339(text)
                    .map_err(|_| ExecutionError::Response)?;
                if self.instant.as_ref().is_none_or(|(at, _)| instant > *at) {
                    self.instant = Some((instant, text.to_owned()));
                }
            }
        }
        Ok(())
    }

    fn observe(&mut self, rows: &[Value]) -> Result<(), ExecutionError> {
        let column = self.column;
        for value in rows.iter().filter_map(|row| row.get(column)) {
            self.value(value)?;
        }
        Ok(())
    }

    /// The cursor to commit, after the rows and then the committed cursor were observed.
    fn finish(
        mut self,
        committed: Option<&Value>,
    ) -> Result<(CursorStateKind, Value), ExecutionError> {
        if let Some(committed) = committed {
            self.value(committed)?;
        }
        Ok(match self.kind {
            SourceCursorKind::Incrementing => (
                CursorStateKind::Incrementing,
                json!(self.integer.unwrap_or(0)),
            ),
            _ => {
                let text = self
                    .instant
                    .map_or_else(|| "1970-01-01T00:00:00Z".to_owned(), |(_, text)| text);
                (CursorStateKind::Datetime, json!(text))
            }
        })
    }
}
