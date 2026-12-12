//! The typed error of the Runnel Transform library.

use std::fmt;

/// Which limit was exceeded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitKind {
    /// The total number of input rows across all relations.
    InputRows,
    /// The size of the input across all relations, in bytes of Arrow arrays.
    InputBytes,
    /// Memory: the working memory of one query, or the bytes of an output the run collects.
    MemoryBytes,
    /// The time one query may run, in milliseconds.
    Duration,
}

impl LimitKind {
    /// The name of the limit, as [`crate::Limits`] and the tools' messages spell it.
    pub fn name(self) -> &'static str {
        match self {
            Self::InputRows => "max_input_rows",
            Self::InputBytes => "max_input_bytes",
            Self::MemoryBytes => "max_memory_bytes",
            Self::Duration => "max_query_milliseconds",
        }
    }
}

/// Why a run failed. Every variant that concerns one query names its output table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransformError {
    /// The SQL does not parse or plan, runs an unsupported statement, or is not a single `SELECT`.
    Sql { output: String, message: String },
    /// The SQL reads a relation that the caller did not supply. File paths and URLs land here too,
    /// because they are never supplied relations.
    MissingRelation { output: String, relation: String },
    /// An input relation has no batches, or its batches do not share one schema.
    Schema { relation: String, message: String },
    /// A scan of an input relation failed. The message is the relation's own.
    Read { relation: String, message: String },
    /// The request itself is malformed: no outputs, a duplicate output name, or a relation name
    /// that is not a lower-case identifier.
    InvalidRequest { message: String },
    /// A limit was exceeded: `kind` names it and `max` is its value. `actual` is known for input
    /// limits and for a collected output, and `None` when the engine stopped a query. `output` is
    /// `None` for limits checked before any query runs.
    LimitExceeded {
        kind: LimitKind,
        max: u64,
        actual: Option<u64>,
        output: Option<String>,
    },
    /// The engine failed for a reason that is not the SQL or the input.
    Engine { output: String, message: String },
    /// Cooperative cancellation was requested while preparing or running the output query.
    Cancelled { output: String },
}

/// Why [`crate::plan`] or [`crate::check_sql`] refused an output. Every variant names its output
/// table, and every message is bounded and holds no value of any input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlanError {
    /// The SQL does not parse, or is not a single `SELECT`.
    Syntax { output: String, message: String },
    /// The SQL reads a relation that the caller did not supply.
    MissingRelation { output: String, relation: String },
    /// The SQL parses but does not plan: an unknown column or function, or a type error.
    Plan { output: String, message: String },
    /// The request is malformed (no outputs, a repeated name, a relation name that is not a
    /// lower-case identifier), or the engine failed for a reason that is not the SQL. The output
    /// is empty for a request error.
    Engine { output: String, message: String },
}

impl fmt::Display for PlanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Syntax { output, message } => write!(f, "output `{output}`: syntax: {message}"),
            Self::MissingRelation { output, relation } => {
                write!(
                    f,
                    "output `{output}`: relation `{relation}` was not supplied"
                )
            }
            Self::Plan { output, message } => write!(f, "output `{output}`: plan: {message}"),
            Self::Engine { output, message } => write!(f, "output `{output}`: {message}"),
        }
    }
}

impl std::error::Error for PlanError {}

impl fmt::Display for TransformError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sql { output, message } => write!(f, "output `{output}`: SQL error: {message}"),
            Self::MissingRelation { output, relation } => {
                write!(
                    f,
                    "output `{output}`: relation `{relation}` was not supplied"
                )
            }
            Self::Schema { relation, message } => {
                write!(f, "relation `{relation}`: schema error: {message}")
            }
            Self::Read { relation, message } => {
                write!(f, "relation `{relation}`: read error: {message}")
            }
            Self::InvalidRequest { message } => write!(f, "invalid request: {message}"),
            Self::LimitExceeded {
                kind,
                max,
                actual,
                output,
            } => {
                let what = match kind {
                    LimitKind::InputRows => "input rows",
                    LimitKind::InputBytes => "input bytes",
                    LimitKind::MemoryBytes => "memory bytes",
                    LimitKind::Duration => "milliseconds of run time",
                };
                let scope = output
                    .as_deref()
                    .map(|o| format!(" in output `{o}`"))
                    .unwrap_or_default();
                let name = kind.name();
                match actual {
                    Some(actual) => write!(
                        f,
                        "limit {name} exceeded{scope}: {actual} {what} > maximum {max}"
                    ),
                    None => write!(
                        f,
                        "limit {name} exceeded{scope}: {what} above the maximum of {max}"
                    ),
                }
            }
            Self::Engine { output, message } => {
                write!(f, "output `{output}`: engine failure: {message}")
            }
            Self::Cancelled { output } => {
                write!(f, "output `{output}`: cancelled")
            }
        }
    }
}

impl std::error::Error for TransformError {}
