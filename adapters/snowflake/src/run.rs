//! Snowflake commit orchestration:
//! 1. Execute pre-transaction DDL (`CREATE SCHEMA/TABLE IF NOT EXISTS`, `ALTER TABLE ADD COLUMN`).
//! 2. Execute the multi-statement transaction (`BEGIN` ... `COPY INTO` ... DML ... CAS `MERGE` ... `COMMIT`)
//!    with a stable `requestId` (UUID v4).
//! 3. On transport/5xx unknown-outcome failure, query the control row by `connection_id` and apply
//!    `decide_recovery` before either returning success (`AlreadyCommitted`), retrying with
//!    `retry=true`, or failing with `LostRace`.

use std::collections::BTreeMap;

use crate::control::{DEFAULT_CONTROL_TABLE, RecoveryDecision, decide_recovery};
use crate::planner::{BindParam, StreamLoadPlan, plan_commit_transaction, qualified_table};
use crate::sql_api::{SnowflakeHttpPort, SqlApiConfig, SqlApiError, execute_statement};

/// Result of committing a staged run to Snowflake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitOutcome {
    Committed { request_id: String },
    RecoveredAlreadyCommitted { request_id: String },
    LostRace { observed_run_key: String },
}

/// Errors from `commit_staged_run`.
#[derive(Debug)]
pub enum CommitError {
    Planner(crate::planner::PlannerError),
    SqlApi(SqlApiError),
}

impl From<crate::planner::PlannerError> for CommitError {
    fn from(e: crate::planner::PlannerError) -> Self {
        Self::Planner(e)
    }
}

impl From<SqlApiError> for CommitError {
    fn from(e: SqlApiError) -> Self {
        Self::SqlApi(e)
    }
}

impl std::fmt::Display for CommitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Planner(e) => write!(f, "Snowflake planner error: {e}"),
            Self::SqlApi(e) => write!(f, "Snowflake SQL API error: {e}"),
        }
    }
}

impl std::error::Error for CommitError {}

/// Execute pre-transaction DDL and the transactional commit for `streams`.
///
/// On an unknown-outcome error (`Transport` or 5xx/429 `ExecutionFailed`), this queries
/// `_runnel_commits` for `connection_id` and either:
/// - returns `RecoveredAlreadyCommitted` if `run_key` is already present,
/// - retries the same `request_id` with `retry=true` if `SafeToRetry`, or
/// - returns `LostRace` if another writer committed.
#[allow(clippy::too_many_arguments)]
pub fn commit_staged_run(
    http: &mut dyn SnowflakeHttpPort,
    cfg: &SqlApiConfig,
    connection_id: &str,
    run_key: &str,
    prior_committed_run_key: Option<&str>,
    streams: &[StreamLoadPlan],
    request_id: &str,
    now_secs: i64,
) -> Result<CommitOutcome, CommitError> {
    let plan = plan_commit_transaction(
        &cfg.database,
        &cfg.schema,
        DEFAULT_CONTROL_TABLE,
        connection_id,
        run_key,
        streams,
    )?;

    // 1. Pre-transaction DDL (Snowflake auto-commits DDL, so these run before BEGIN).
    for ddl in &plan.pre_transaction_ddl {
        let ddl_req_id = uuid::Uuid::new_v4().to_string();
        execute_statement(http, cfg, ddl, 1, None, &ddl_req_id, false, now_secs)?;
    }

    // 2. Transactional multi-statement request.
    match execute_statement(
        http,
        cfg,
        &plan.transaction_sql,
        plan.statement_count,
        Some(&plan.bindings),
        request_id,
        false,
        now_secs,
    ) {
        Ok(_) => Ok(CommitOutcome::Committed {
            request_id: request_id.to_owned(),
        }),
        Err(err) if is_unknown_outcome(&err) => {
            let observed = query_control_run_key(http, cfg, connection_id, now_secs)?;
            match decide_recovery(observed.as_deref(), run_key, prior_committed_run_key) {
                RecoveryDecision::AlreadyCommitted => {
                    Ok(CommitOutcome::RecoveredAlreadyCommitted {
                        request_id: request_id.to_owned(),
                    })
                }
                RecoveryDecision::LostRace { observed_run_key } => {
                    Ok(CommitOutcome::LostRace { observed_run_key })
                }
                RecoveryDecision::SafeToRetry => {
                    execute_statement(
                        http,
                        cfg,
                        &plan.transaction_sql,
                        plan.statement_count,
                        Some(&plan.bindings),
                        request_id,
                        true,
                        now_secs,
                    )?;
                    Ok(CommitOutcome::Committed {
                        request_id: request_id.to_owned(),
                    })
                }
            }
        }
        Err(err) => Err(CommitError::SqlApi(err)),
    }
}

fn is_unknown_outcome(err: &SqlApiError) -> bool {
    matches!(
        err,
        SqlApiError::Transport(_)
            | SqlApiError::PollTimeout { .. }
            | SqlApiError::ExecutionFailed {
                status: 408 | 429 | 500 | 502 | 503 | 504,
                ..
            }
    )
}

fn query_control_run_key(
    http: &mut dyn SnowflakeHttpPort,
    cfg: &SqlApiConfig,
    connection_id: &str,
    now_secs: i64,
) -> Result<Option<String>, CommitError> {
    let q_control = qualified_table(&cfg.database, &cfg.schema, DEFAULT_CONTROL_TABLE)?;
    let sql = format!("SELECT \"run_key\" FROM {q_control} WHERE \"connection_id\" = ? LIMIT 1");
    let mut bindings = BTreeMap::new();
    bindings.insert("1".to_owned(), BindParam::text(connection_id));
    let req_id = uuid::Uuid::new_v4().to_string();
    let data = execute_statement(
        http,
        cfg,
        &sql,
        1,
        Some(&bindings),
        &req_id,
        false,
        now_secs,
    )?;
    let run_key = data
        .and_then(|rows| rows.into_iter().next())
        .and_then(|cols| cols.into_iter().next())
        .flatten();
    Ok(run_key)
}
