//! Runnel Transform: named Arrow relations and one SQL query per output table go in; Arrow batches come out.
//!
//! The library reads no file, writes no file, opens no network connection and talks to no catalog
//! or message bus. The engine is internal (DataFusion, see `engine.rs`); the public interface does
//! not name it.
//!
//! [`run_streaming`] is the run: each query pulls the batches of its input relations while it
//! runs and hands each result batch to the caller as it is made, so the library holds neither the
//! input nor a result. [`run`] and its variants are the same run over batches the caller already
//! holds, with each output collected.

mod check;
mod engine;
mod error;
mod json_bool;
mod normalize;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;

pub use error::{LimitKind, PlanError, TransformError};

/// Limits enforced on every run. A refusal names the limit that was passed and its value
/// ([`TransformError::LimitExceeded`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Largest working memory of one query, in bytes. A run that collects its outputs ([`run`])
    /// also holds each collected output to it.
    pub max_memory_bytes: u64,
    /// Largest total number of input rows across all relations.
    pub max_input_rows: u64,
    /// Largest input across all relations, in bytes of Arrow arrays.
    pub max_input_bytes: u64,
}

/// One pass over the batches of a relation, in order. An `Err` ends the pass and fails the query
/// that reads it; its text is reported as it is, so it must hold no value of the input.
pub type Batches = Box<dyn Iterator<Item = Result<RecordBatch, String>> + Send>;

/// An input relation that a query reads batch by batch.
///
/// The library asks for a batch only when the query can take it, and keeps a batch only until the
/// query has consumed it. A relation that makes its batches on demand (decoding a file, reading a
/// store) is therefore never held whole.
pub trait Relation: Send + Sync {
    /// The schema of every batch of the relation.
    fn schema(&self) -> SchemaRef;

    /// Opens one pass over the relation. A query that reads the relation twice (a self join), and
    /// each output that reads it, opens its own pass: every pass gives the same batches.
    fn scan(&self) -> Batches;
}

/// Batches the caller already holds, as a relation.
struct Held {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
}

impl Relation for Held {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn scan(&self) -> Batches {
        Box::new(self.batches.clone().into_iter().map(Ok))
    }
}

/// Runs each `(output table name, SQL)` over the same named input relations and hands every result
/// batch to `sink` with the name of its output, in output order, as the query makes it.
///
/// Relation names must be lower-case identifiers (`[a-z_][a-z0-9_]*`), because the engine folds
/// unquoted identifiers to lower case. Each output gives at least one batch, so an empty result
/// still carries its schema.
///
/// Memory: the run holds a few batches of each relation a query is reading, the working memory of
/// that query (at most `limits.max_memory_bytes`), and a few result batches. It grows with the
/// width of a batch and with what the SQL itself must hold (the groups of an aggregation, the build
/// side of a join), not with the number of input rows. The input limits are counted while a query
/// reads, so a query stops at the batch that passes one.
///
/// Every SQL is checked before the first query runs. After that the outputs run one by one, so
/// `sink` may have received batches of an earlier output when a later one fails: a caller that
/// needs all outputs or none keeps what it received apart until the run returns.
///
/// A query that is still running when `max_query` has passed is reported as
/// [`TransformError::LimitExceeded`] of kind [`LimitKind::Duration`]; the time `sink` takes counts.
/// When `cancel` becomes `true` the run returns [`TransformError::Cancelled`]. In both cases the query
/// is told to stop at its next poll point; a CPU-bound operator ends on its own thread, held to the
/// memory limit. An error of `sink` stops the run and is returned as it is.
pub fn run_streaming<E: From<TransformError>>(
    inputs: &BTreeMap<String, Arc<dyn Relation>>,
    outputs: &[(&str, &str)],
    limits: &Limits,
    max_query: Option<Duration>,
    cancel: Arc<AtomicBool>,
    mut sink: impl FnMut(&str, RecordBatch) -> Result<(), E>,
) -> Result<(), E> {
    validate_request(inputs.keys(), outputs)?;
    let relation_names: BTreeSet<&str> = inputs.keys().map(String::as_str).collect();
    for &(name, sql) in outputs {
        check::check(name, sql, &relation_names)?;
    }
    let query_limits = engine::QueryLimits {
        max_memory_bytes: limits.max_memory_bytes,
        max_input_rows: limits.max_input_rows,
        max_input_bytes: limits.max_input_bytes,
    };
    for &(name, sql) in outputs {
        let engine_failed = |message: String| TransformError::Engine {
            output: name.to_string(),
            message,
        };
        let mut refused: Option<E> = None;
        let mut delivered = false;
        let mut on_batch = |batch: RecordBatch| {
            let handed = normalize::normal_batch(batch)
                .map_err(|error| E::from(engine_failed(error.to_string())))
                .and_then(|batch| sink(name, batch));
            match handed {
                Ok(()) => delivered = true,
                Err(error) => refused = Some(error),
            }
            refused.is_none()
        };
        let ended = engine::execute(sql, inputs, query_limits, max_query, &cancel, &mut on_batch);
        match ended {
            Ok(schema) => {
                if !delivered {
                    sink(
                        name,
                        RecordBatch::new_empty(normalize::normal_schema(&schema)),
                    )?;
                }
            }
            Err(engine::EngineError::Refused) => {
                return Err(refused.unwrap_or_else(|| {
                    engine_failed("a result batch was refused without a reason".to_owned()).into()
                }));
            }
            Err(error) => return Err(query_failure(name, error, limits, max_query).into()),
        }
    }
    Ok(())
}

/// Why the query of output `name` failed, as the library reports it.
fn query_failure(
    name: &str,
    error: engine::EngineError,
    limits: &Limits,
    max_query: Option<Duration>,
) -> TransformError {
    let output = name.to_string();
    match error {
        engine::EngineError::Sql(message) => TransformError::Sql { output, message },
        engine::EngineError::TimedOut => TransformError::LimitExceeded {
            kind: LimitKind::Duration,
            max: max_query.map_or(0, |limit| limit.as_millis() as u64),
            actual: None,
            output: Some(output),
        },
        engine::EngineError::ResourcesExhausted => TransformError::LimitExceeded {
            kind: LimitKind::MemoryBytes,
            max: limits.max_memory_bytes,
            actual: None,
            output: Some(output),
        },
        engine::EngineError::InputLimit { kind, max, actual } => TransformError::LimitExceeded {
            kind,
            max,
            actual: Some(actual),
            output: Some(output),
        },
        engine::EngineError::Read { relation, message } => {
            TransformError::Read { relation, message }
        }
        engine::EngineError::Schema { relation } => TransformError::Schema {
            relation,
            message: "the batches do not share one schema".to_string(),
        },
        engine::EngineError::Cancelled => TransformError::Cancelled { output },
        engine::EngineError::Refused => TransformError::Engine {
            output,
            message: "a result batch was refused".to_string(),
        },
        engine::EngineError::Other(message) => TransformError::Engine { output, message },
    }
}

/// [`run_streaming`] over batches the caller holds, with every output collected.
///
/// Each relation has at least one batch, and its batches share one schema. The input limits are
/// checked on the held batches before any query runs, and each collected output is held to
/// `limits.max_memory_bytes`. All or nothing: the call returns every output, or one error.
pub fn run(
    inputs: &BTreeMap<String, Vec<RecordBatch>>,
    outputs: &[(&str, &str)],
    limits: &Limits,
) -> Result<BTreeMap<String, Vec<RecordBatch>>, TransformError> {
    run_with_deadline(inputs, outputs, limits, None)
}

/// [`run`] with a time limit for each output query (see [`run_streaming`]).
pub fn run_with_deadline(
    inputs: &BTreeMap<String, Vec<RecordBatch>>,
    outputs: &[(&str, &str)],
    limits: &Limits,
    max_query: Option<Duration>,
) -> Result<BTreeMap<String, Vec<RecordBatch>>, TransformError> {
    let cancel = Arc::new(AtomicBool::new(false));
    run_cancellable(inputs, outputs, limits, max_query, cancel)
}

/// [`run_with_deadline`] with a cooperative cancellation flag (see [`run_streaming`]).
pub fn run_cancellable(
    inputs: &BTreeMap<String, Vec<RecordBatch>>,
    outputs: &[(&str, &str)],
    limits: &Limits,
    max_query: Option<Duration>,
    cancel: Arc<AtomicBool>,
) -> Result<BTreeMap<String, Vec<RecordBatch>>, TransformError> {
    validate_request(inputs.keys(), outputs)?;
    check_relations(inputs)?;
    check_input_limits(inputs, limits)?;

    let held: BTreeMap<String, Arc<dyn Relation>> = inputs
        .iter()
        .map(|(name, batches)| {
            let relation: Arc<dyn Relation> = Arc::new(Held {
                schema: batches[0].schema(),
                batches: batches.clone(),
            });
            (name.clone(), relation)
        })
        .collect();
    // (batches, their array bytes) of each output.
    let mut results: BTreeMap<String, (Vec<RecordBatch>, u64)> = BTreeMap::new();
    run_streaming(&held, outputs, limits, max_query, cancel, |name, batch| {
        let (batches, bytes) = results.entry(name.to_string()).or_default();
        *bytes = bytes.saturating_add(batch.get_array_memory_size() as u64);
        if *bytes > limits.max_memory_bytes {
            return Err(TransformError::LimitExceeded {
                kind: LimitKind::MemoryBytes,
                max: limits.max_memory_bytes,
                actual: Some(*bytes),
                output: Some(name.to_string()),
            });
        }
        batches.push(batch);
        Ok(())
    })?;
    Ok(results
        .into_iter()
        .map(|(name, (batches, _))| (name, batches))
        .collect())
}

/// The most memory a plan may use. A plan reads no row, so this only bounds the engine's own state.
const PLAN_MEMORY_BYTES: u64 = 256 << 20;

/// Checks each `(output table name, SQL)` without any input: the SQL parses, is one `SELECT`, and
/// reads only the relations named in `relations`. Nothing is planned, so a column or a type that
/// does not exist is not found; [`plan`] finds those.
///
/// Relation names follow the rules of [`run`]. The first output that fails is the error.
pub fn check_sql(outputs: &[(&str, &str)], relations: &BTreeSet<&str>) -> Result<(), PlanError> {
    check_plan_request(outputs, relations.iter().copied())?;
    for (name, sql) in outputs {
        check::classify(name, sql, relations)?;
    }
    Ok(())
}

/// Plans each `(output table name, SQL)` over empty relations that have the given Arrow schemas,
/// and returns the schema of every output's result, in the engine's own types and nullability.
///
/// This is [`run`] without data: the same engine, the same functions, the same checks (one `SELECT`,
/// supplied relations only), then the engine's analysis and planning. A failure is a
/// [`PlanError`]: [`PlanError::Syntax`] (it does not parse, or is not one `SELECT`),
/// [`PlanError::MissingRelation`], or [`PlanError::Plan`] (an unknown column or function, a type
/// error). The messages are bounded and hold no value, because no row was read.
pub fn plan(
    inputs: &BTreeMap<String, arrow::datatypes::SchemaRef>,
    outputs: &[(&str, &str)],
) -> Result<BTreeMap<String, arrow::datatypes::SchemaRef>, PlanError> {
    let relation_names: BTreeSet<&str> = inputs.keys().map(String::as_str).collect();
    check_sql(outputs, &relation_names)?;
    let mut planned = BTreeMap::new();
    for (name, sql) in outputs {
        let schema = engine::plan(sql, inputs, PLAN_MEMORY_BYTES).map_err(|error| match error {
            engine::EngineError::Sql(message) => PlanError::Plan {
                output: name.to_string(),
                message,
            },
            engine::EngineError::ResourcesExhausted => PlanError::Engine {
                output: name.to_string(),
                message: "the planner ran out of memory".to_string(),
            },
            engine::EngineError::Other(message) => PlanError::Engine {
                output: name.to_string(),
                message: engine::printable(&message, engine::MAX_MESSAGE_BYTES),
            },
            // A plan reads no row and has no caller to wait for, so nothing else can stop it.
            other => PlanError::Engine {
                output: name.to_string(),
                message: format!("the planner stopped: {other:?}"),
            },
        })?;
        planned.insert(name.to_string(), schema);
    }
    Ok(planned)
}

/// The request rules of [`run`] that do not need data: at least one output, no empty or repeated
/// output name, and a lower-case identifier for each relation.
fn check_plan_request<'a>(
    outputs: &[(&str, &str)],
    relations: impl Iterator<Item = &'a str>,
) -> Result<(), PlanError> {
    let request_error = |message: String| PlanError::Engine {
        output: String::new(),
        message,
    };
    if outputs.is_empty() {
        return Err(request_error("at least one output is required".to_string()));
    }
    let mut seen = BTreeSet::new();
    for (name, _) in outputs {
        if name.is_empty() {
            return Err(request_error("an output name is empty".to_string()));
        }
        if !seen.insert(*name) {
            return Err(request_error(format!("duplicate output name `{name}`")));
        }
    }
    for relation in relations {
        if !is_identifier(relation) {
            return Err(request_error(format!(
                "relation name `{relation}` must be a lower-case identifier"
            )));
        }
    }
    Ok(())
}

fn validate_request<'a>(
    relations: impl Iterator<Item = &'a String>,
    outputs: &[(&str, &str)],
) -> Result<(), TransformError> {
    if outputs.is_empty() {
        return Err(TransformError::InvalidRequest {
            message: "at least one output is required".to_string(),
        });
    }
    let mut seen = BTreeSet::new();
    for (name, _) in outputs {
        if name.is_empty() {
            return Err(TransformError::InvalidRequest {
                message: "an output name is empty".to_string(),
            });
        }
        if !seen.insert(*name) {
            return Err(TransformError::InvalidRequest {
                message: format!("duplicate output name `{name}`"),
            });
        }
    }
    for relation in relations {
        if !is_identifier(relation) {
            return Err(TransformError::InvalidRequest {
                message: format!("relation name `{relation}` must be a lower-case identifier"),
            });
        }
    }
    Ok(())
}

fn is_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_lowercase() || c == '_')
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

fn check_relations(inputs: &BTreeMap<String, Vec<RecordBatch>>) -> Result<(), TransformError> {
    for (relation, batches) in inputs {
        let Some(first) = batches.first() else {
            return Err(TransformError::Schema {
                relation: relation.clone(),
                message: "the relation has no batches, so its schema is unknown".to_string(),
            });
        };
        if batches.iter().any(|b| b.schema() != first.schema()) {
            return Err(TransformError::Schema {
                relation: relation.clone(),
                message: "the batches do not share one schema".to_string(),
            });
        }
    }
    Ok(())
}

fn check_input_limits(
    inputs: &BTreeMap<String, Vec<RecordBatch>>,
    limits: &Limits,
) -> Result<(), TransformError> {
    let rows: u64 = inputs.values().flatten().map(|b| b.num_rows() as u64).sum();
    if rows > limits.max_input_rows {
        return Err(TransformError::LimitExceeded {
            kind: LimitKind::InputRows,
            max: limits.max_input_rows,
            actual: Some(rows),
            output: None,
        });
    }
    let bytes: u64 = inputs
        .values()
        .flatten()
        .map(|b| b.get_array_memory_size() as u64)
        .sum();
    if bytes > limits.max_input_bytes {
        return Err(TransformError::LimitExceeded {
            kind: LimitKind::InputBytes,
            max: limits.max_input_bytes,
            actual: Some(bytes),
            output: None,
        });
    }
    Ok(())
}
