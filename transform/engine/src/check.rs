//! Checks that run before the engine sees a query: one `SELECT`, and only supplied relations.

use std::collections::BTreeSet;

use datafusion::common::TableReference;
use datafusion::sql::parser::{DFParser, Statement};
use datafusion::sql::resolve::resolve_table_references;
use datafusion::sql::sqlparser::ast::Statement as SqlStatement;

use crate::{PlanError, TransformError};

/// Accepts one `SELECT` whose every table reference is a relation the caller supplied.
///
/// A file path or a URL in `FROM` is a table reference that is never supplied, so it is rejected
/// here as a missing relation. A `COPY`, `CREATE`, `INSERT` or `SET` is rejected as an SQL error.
pub(crate) fn check(
    output: &str,
    sql: &str,
    relations: &BTreeSet<&str>,
) -> Result<(), TransformError> {
    classify(output, sql, relations).map_err(|error| match error {
        PlanError::Syntax { output, message } => TransformError::Sql { output, message },
        PlanError::MissingRelation { output, relation } => {
            TransformError::MissingRelation { output, relation }
        }
        // `classify` returns no other variant.
        PlanError::Plan { output, message } | PlanError::Engine { output, message } => {
            TransformError::Sql { output, message }
        }
    })
}

/// [`check`], with the failure kind kept: a statement that does not parse or is not one `SELECT`
/// is [`PlanError::Syntax`], and a relation the caller did not supply is
/// [`PlanError::MissingRelation`]. The messages are the parser's, bounded in length.
pub(crate) fn classify(
    output: &str,
    sql: &str,
    relations: &BTreeSet<&str>,
) -> Result<(), PlanError> {
    let sql_error = |message: String| PlanError::Syntax {
        output: output.to_string(),
        message: crate::engine::printable(&message, crate::engine::MAX_MESSAGE_BYTES),
    };

    let mut statements = DFParser::parse_sql(sql).map_err(|e| sql_error(e.to_string()))?;
    if statements.len() != 1 {
        return Err(sql_error(format!(
            "expected one statement, found {}",
            statements.len()
        )));
    }
    let statement = statements.pop_front().expect("exactly one statement");
    match &statement {
        Statement::Statement(inner) if matches!(inner.as_ref(), SqlStatement::Query(_)) => {}
        _ => {
            return Err(sql_error(
                "only a single SELECT query is allowed".to_string(),
            ));
        }
    }

    let (references, _common_table_expressions) =
        resolve_table_references(&statement, true).map_err(|e| sql_error(e.to_string()))?;
    for reference in references {
        match &reference {
            TableReference::Bare { table } if relations.contains(table.as_ref()) => {}
            other => {
                return Err(PlanError::MissingRelation {
                    output: output.to_string(),
                    relation: other.to_string(),
                });
            }
        }
    }
    Ok(())
}
