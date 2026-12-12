//! The composition root's side of the `transform` block.
//!
//! Runnel Transform runs every output's SQL over named Arrow batches, one list of batches per input stream.
//! Each result is then checked against its destination table schema, so the caller receives either
//! every output, checked, or one diagnostic and nothing. No output reaches a commit on a failure.
//! Runnel Transform itself reads no file and opens no connection; the reserved `_runnel_*` columns are
//! checked here, and for an Iceberg destination so are the field IDs, from the destination schema
//! the caller supplies.
//!
//! The run path is in [`run`]: a capture sink ([`sink`]) spools the input run's pages, and its
//! finish runs this stage and then writes each output table through its own nested run of the
//! output source family ([`family`]). There each query reads its input batch by batch and hands
//! each result batch on as it is made ([`stream_output`]).

use std::collections::{BTreeMap, BTreeSet};

use arrow::array::RecordBatch;
use arrow::datatypes::{Schema, SchemaRef};
use runnel_core::Diagnostic;
use runnel_transform::{LimitKind, Limits, TransformError};

pub use runnel_runtime::derived::{convert, family, guard, shared, sink, spool};
pub mod run;
pub use runnel_runtime::derived::target::TargetKind;
use runnel_runtime::derived::target::{check_target, output_path, reserved_column, reserved_name};
#[cfg(test)]
#[path = "../../tests/unit/transform/tests.rs"]
mod tests;

/// The limits of one transform run. The input and each output query get the same memory budget.
pub const LIMITS: Limits = Limits {
    max_memory_bytes: 1 << 30,
    max_input_rows: 10_000_000,
    max_input_bytes: 1 << 30,
};

/// Runs each output's SQL over `inputs` and checks each result against `targets`, the destination
/// table schema of every output table, keyed by table name.
///
/// All or nothing: the returned outputs are complete and checked, or the call returns one diagnostic
/// and no output at all. Every target is checked before any SQL runs.
#[cfg(test)]
pub fn run_outputs(
    outputs: &BTreeMap<String, String>,
    inputs: &BTreeMap<String, Vec<RecordBatch>>,
    targets: &BTreeMap<String, SchemaRef>,
    kind: TargetKind,
) -> Result<BTreeMap<String, Vec<RecordBatch>>, Diagnostic> {
    run_outputs_with_limits(outputs, inputs, targets, kind, &LIMITS, None)
}

/// Checks the destination table of every requested output, before any SQL runs.
pub fn check_targets(
    outputs: &BTreeMap<String, String>,
    targets: &BTreeMap<String, SchemaRef>,
    kind: TargetKind,
) -> Result<(), Diagnostic> {
    for table in outputs.keys() {
        let target = targets.get(table).ok_or_else(|| {
            diagnostic(
                "RNL-TRANSFORM-TARGET-MISSING",
                output_path(table),
                "An output table has no destination table schema to check its rows against.",
            )
        })?;
        check_target(table, target, kind)?;
    }
    Ok(())
}

/// Why a transform stopped without output: the invocation cancelled it, or a check refused it.
pub enum Stop {
    Cancelled,
    Refused(Diagnostic),
}

/// [`run_outputs`] with the limits and a time limit for each query, which the caller gives.
pub fn run_outputs_with_limits(
    outputs: &BTreeMap<String, String>,
    inputs: &BTreeMap<String, Vec<RecordBatch>>,
    targets: &BTreeMap<String, SchemaRef>,
    kind: TargetKind,
    limits: &Limits,
    max_query: Option<std::time::Duration>,
) -> Result<BTreeMap<String, Vec<RecordBatch>>, Diagnostic> {
    let never = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    run_outputs_cancellable(outputs, inputs, targets, kind, limits, max_query, never).map_err(
        |stop| match stop {
            Stop::Refused(diagnostic) => diagnostic,
            Stop::Cancelled => engine_diagnostic(TransformError::Cancelled {
                output: String::new(),
            }),
        },
    )
}

/// [`run_outputs_with_limits`] that stops, between polls of its query, once `cancel` is set.
pub fn run_outputs_cancellable(
    outputs: &BTreeMap<String, String>,
    inputs: &BTreeMap<String, Vec<RecordBatch>>,
    targets: &BTreeMap<String, SchemaRef>,
    kind: TargetKind,
    limits: &Limits,
    max_query: Option<std::time::Duration>,
    cancel: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> Result<BTreeMap<String, Vec<RecordBatch>>, Stop> {
    check_targets(outputs, targets, kind).map_err(Stop::Refused)?;
    let requested: Vec<(&str, &str)> = outputs
        .iter()
        .map(|(table, sql)| (table.as_str(), sql.as_str()))
        .collect();
    let ran = runnel_transform::run_cancellable(inputs, &requested, limits, max_query, cancel)
        .map_err(|error| match error {
            TransformError::Cancelled { .. } => Stop::Cancelled,
            other => Stop::Refused(engine_diagnostic(other)),
        })?;
    let mut checked = BTreeMap::new();
    for (table, batches) in ran {
        let target = &targets[&table];
        checked.insert(
            table.clone(),
            conform(&table, batches, target).map_err(Stop::Refused)?,
        );
    }
    Ok(checked)
}

/// Why a streamed output stopped: the engine, a check of a result batch, or whoever took the batch.
pub enum StreamStop<E> {
    Cancelled,
    Refused(Diagnostic),
    /// The error of the caller's `emit`, as it gave it.
    Emit(E),
}

/// What [`runnel_transform::run_streaming`] returns to [`stream_output`]: the engine's error, or a stop
/// raised while a result batch was handed on.
enum Streamed<E> {
    Engine(TransformError),
    Stop(StreamStop<E>),
}

impl<E> From<TransformError> for Streamed<E> {
    fn from(error: TransformError) -> Self {
        Self::Engine(error)
    }
}

/// Runs one output's SQL over relations that are read batch by batch, checks each result batch
/// against `target` and hands it to `emit` in the target's column order, as the query makes it.
///
/// Nothing is collected here: the stage holds the batches the query is reading and the one it
/// hands on. `emit` may have received batches when a later one is refused, so a caller that needs
/// the whole output or none keeps what it received apart until this returns.
#[allow(clippy::too_many_arguments)]
pub fn stream_output<E>(
    table: &str,
    sql: &str,
    inputs: &BTreeMap<String, std::sync::Arc<dyn runnel_transform::Relation>>,
    target: &SchemaRef,
    kind: TargetKind,
    limits: &Limits,
    max_query: Option<std::time::Duration>,
    cancel: std::sync::Arc<std::sync::atomic::AtomicBool>,
    mut emit: impl FnMut(RecordBatch) -> Result<(), E>,
) -> Result<(), StreamStop<E>> {
    check_target(table, target, kind).map_err(StreamStop::Refused)?;
    let ran = runnel_transform::run_streaming(
        inputs,
        &[(table, sql)],
        limits,
        max_query,
        cancel,
        |_, batch| {
            let batch = conform_batch(table, batch, target)
                .map_err(|refusal| Streamed::Stop(StreamStop::Refused(refusal)))?;
            emit(batch).map_err(|error| Streamed::Stop(StreamStop::Emit(error)))
        },
    );
    match ran {
        Ok(()) => Ok(()),
        Err(Streamed::Stop(stop)) => Err(stop),
        Err(Streamed::Engine(TransformError::Cancelled { .. })) => Err(StreamStop::Cancelled),
        Err(Streamed::Engine(other)) => Err(StreamStop::Refused(engine_diagnostic(other))),
    }
}

/// Checks one output against its target and returns its batches in the target's column order.
fn conform(
    table: &str,
    batches: Vec<RecordBatch>,
    target: &SchemaRef,
) -> Result<Vec<RecordBatch>, Diagnostic> {
    batches
        .into_iter()
        .map(|batch| conform_batch(table, batch, target))
        .collect()
}

/// Checks one batch of an output against its target and returns it in the target's column order.
fn conform_batch(
    table: &str,
    batch: RecordBatch,
    target: &SchemaRef,
) -> Result<RecordBatch, Diagnostic> {
    check_output(table, &batch.schema(), target)?;
    let columns = target
        .fields()
        .iter()
        .map(|field| batch.column_by_name(field.name()).cloned())
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| mismatch(table, "the output lacks a column the table declares."))?;
    RecordBatch::try_new(target.clone(), columns)
        .map_err(|_| mismatch(table, "a column the table requires holds a null."))
}

fn check_output(table: &str, output: &Schema, target: &Schema) -> Result<(), Diagnostic> {
    let names: BTreeSet<&str> = output.fields().iter().map(|f| f.name().as_str()).collect();
    if names.len() != output.fields().len() {
        return Err(mismatch(table, "the output names one column twice."));
    }
    for field in output.fields() {
        if reserved_name(field.name()) {
            return Err(reserved_column(table));
        }
        let Ok(declared) = target.field_with_name(field.name()) else {
            return Err(mismatch(
                table,
                "the output has a column the table does not declare.",
            ));
        };
        if declared.data_type() != field.data_type() {
            return Err(mismatch(
                table,
                "a column has another type than the table declares.",
            ));
        }
        if !declared.is_nullable() && field.is_nullable() {
            return Err(mismatch(
                table,
                "a column the table requires may be null in the output.",
            ));
        }
    }
    for field in target.fields() {
        if !names.contains(field.name().as_str()) {
            return Err(mismatch(
                table,
                "the output lacks a column the table declares.",
            ));
        }
    }
    Ok(())
}

/// Prints one line that names why the SQL of an output failed, below the diagnostic. The text is
/// Runnel Transform's: the engine's planning message (columns, functions and SQL fragments, at most 512
/// bytes), or only the class of an error raised while the query ran over the input. It never holds a
/// value of the input. The line goes to standard error and nowhere else: the structured log and the
/// run outcome carry the registered code only.
fn emit_detail(line: String) {
    DETAILS.with(|details| {
        if let Some(lines) = details.borrow_mut().as_mut() {
            lines.push(line.clone());
        }
    });
    eprintln!("{line}");
}

thread_local! {
    /// The lines this thread printed, kept only after [`capture_details`] switched capture on.
    static DETAILS: std::cell::RefCell<Option<Vec<String>>> = const { std::cell::RefCell::new(None) };
}

/// Starts keeping the detail lines this thread prints, for the tests; a process that never calls it
/// keeps none.
pub fn capture_details() {
    DETAILS.with(|details| *details.borrow_mut() = Some(Vec::new()));
}

/// The detail lines this thread printed since the last call, for the tests. Empty until
/// [`capture_details`] is called.
pub fn take_details() -> Vec<String> {
    DETAILS.with(|details| {
        details
            .borrow_mut()
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default()
    })
}

fn engine_diagnostic(error: TransformError) -> Diagnostic {
    match error {
        TransformError::Sql { output, message } => {
            emit_detail(format!("transform output {output}: SQL: {message}"));
            diagnostic(
                "RNL-TRANSFORM-SQL-INVALID",
                format!("{}/sql", output_path(&output)),
                "The output SQL does not parse, plan or run as one SELECT over the input streams.",
            )
        }
        TransformError::MissingRelation { output, relation } => {
            emit_detail(format!(
                "transform output {output}: the SQL reads relation {relation}, which is not an input stream of this run"
            ));
            diagnostic(
                "RNL-TRANSFORM-INPUT-INVALID",
                format!("{}/sql", output_path(&output)),
                "The SQL reads a relation that is not an input stream.",
            )
        }
        TransformError::Schema { relation, .. } => diagnostic(
            "RNL-TRANSFORM-INPUT-INVALID",
            format!("/streams/{relation}"),
            "An input stream has no batches, or its batches do not share one schema.",
        ),
        TransformError::Read { relation, message } => {
            emit_detail(format!(
                "transform input {relation}: the stream could not be read: {message}"
            ));
            diagnostic(
                "RNL-TRANSFORM-INPUT-INVALID",
                format!("/streams/{relation}"),
                "An input stream could not be read.",
            )
        }
        TransformError::InvalidRequest { .. } => diagnostic(
            "RNL-TRANSFORM-INPUT-INVALID",
            "/transform".to_owned(),
            "The transform request is malformed: its outputs or input names are not valid.",
        ),
        TransformError::LimitExceeded {
            kind,
            max,
            actual,
            output,
        } => {
            emit_detail(limit_detail(kind, max, actual, output.as_deref()));
            let path = output
                .as_deref()
                .map_or_else(|| "/transform".to_owned(), output_path);
            match kind {
                LimitKind::Duration => diagnostic(
                    "RNL-TRANSFORM-STAGE-TIMEOUT",
                    path,
                    "A query ran longer than the time the run's lease leaves it, so the stage stopped before any output committed.",
                ),
                _ => diagnostic(
                    "RNL-TRANSFORM-LIMIT-EXCEEDED",
                    path,
                    "The transform exceeded its row or memory limit, so it stopped without output.",
                ),
            }
        }
        TransformError::Engine { output, .. } => diagnostic(
            "RNL-TRANSFORM-ENGINE-FAILED",
            output_path(&output),
            "The SQL engine failed for a reason that is not the SQL or the input.",
        ),
        TransformError::Cancelled { output } => diagnostic(
            "RNL-TRANSFORM-CANCELLED",
            output_path(&output),
            "The transform was cancelled before any output committed.",
        ),
    }
}

/// The line that names the limit a refusal passed: its name, its value, and what the run held or
/// read when the engine knows it. The diagnostic's own message is fixed text, so the numbers are
/// here.
fn limit_detail(kind: LimitKind, max: u64, actual: Option<u64>, output: Option<&str>) -> String {
    let scope = output.map_or_else(
        || "transform input".to_owned(),
        |output| format!("transform output {output}"),
    );
    let unit = match kind {
        LimitKind::InputRows => "input rows",
        LimitKind::InputBytes => "bytes of input tables",
        LimitKind::MemoryBytes => "bytes of memory",
        LimitKind::Duration => "milliseconds",
    };
    let name = kind.name();
    match actual {
        Some(actual) => {
            format!("{scope}: limit {name} is {max} {unit}, and the run reached {actual}")
        }
        None => format!("{scope}: limit {name} is {max} {unit}, and the query needed more"),
    }
}

fn mismatch(table: &str, message: &'static str) -> Diagnostic {
    diagnostic("RNL-TRANSFORM-SCHEMA-MISMATCH", output_path(table), message)
}

pub fn diagnostic(code: &'static str, path: String, message: &'static str) -> Diagnostic {
    Diagnostic {
        code,
        document: "connection",
        path,
        message,
        http_error: None,
    }
}
