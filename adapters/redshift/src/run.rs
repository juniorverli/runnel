//! Redshift commit orchestration:
//! 1. Execute pre-batch DDL (`CREATE SCHEMA/TABLE IF NOT EXISTS`, `ALTER TABLE ADD COLUMN`).
//! 2. Execute `BatchExecuteStatement` with a deterministic `ClientToken` derived from `run_key`.
//! 3. On unknown-outcome failure, resubmit with the same `ClientToken`, then query
//!    `_runnel_commits` by `connection_id` and apply `decide_recovery`.

use runnel_s3_client::credentials::CredentialsProvider;

use crate::control::{DEFAULT_CONTROL_TABLE, RecoveryDecision, decide_recovery};
use crate::data_api::{
    DataApiConfig, DataApiError, RedshiftHttpPort, SqlParameter, batch_execute_statement,
    execute_statement, get_statement_result,
};
use crate::planner::{StreamLoadPlan, client_token_for_run, plan_commit_batch, qualified_table};

/// Result of committing a staged run to Redshift.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitOutcome {
    Committed { client_token: String },
    RecoveredAlreadyCommitted { client_token: String },
    LostRace { observed_run_key: String },
}

/// Errors from [`commit_staged_run`].
#[derive(Debug)]
pub enum CommitError {
    Planner(crate::planner::PlannerError),
    DataApi(DataApiError),
}

impl From<crate::planner::PlannerError> for CommitError {
    fn from(e: crate::planner::PlannerError) -> Self {
        Self::Planner(e)
    }
}

impl From<DataApiError> for CommitError {
    fn from(e: DataApiError) -> Self {
        Self::DataApi(e)
    }
}

impl std::fmt::Display for CommitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Planner(e) => write!(f, "Redshift planner error: {e}"),
            Self::DataApi(e) => write!(f, "Redshift Data API error: {e}"),
        }
    }
}

impl std::error::Error for CommitError {}

fn is_unknown_outcome(err: &DataApiError) -> bool {
    matches!(
        err,
        DataApiError::Transport(_)
            | DataApiError::Timeout
            | DataApiError::ExecutionFailed {
                status: 429 | 500..=599,
                ..
            }
    )
}

/// Execute pre-batch DDL and the transactional `BatchExecuteStatement` for `streams`.
#[allow(clippy::too_many_arguments)]
pub fn commit_staged_run(
    http: &mut dyn RedshiftHttpPort,
    cfg: &DataApiConfig,
    creds_provider: &dyn CredentialsProvider,
    schema: &str,
    connection_id: &str,
    run_key: &str,
    prior_committed_run_key: Option<&str>,
    streams: &[StreamLoadPlan],
    now_secs: i64,
) -> Result<CommitOutcome, CommitError> {
    let plan = plan_commit_batch(
        schema,
        DEFAULT_CONTROL_TABLE,
        connection_id,
        run_key,
        prior_committed_run_key,
        streams,
    )?;
    let client_token = client_token_for_run(run_key);

    for (idx, ddl) in plan.pre_batch_ddl.iter().enumerate() {
        let ddl_token = client_token_for_run(&format!("{run_key}:ddl:{idx}"));
        execute_statement(http, cfg, creds_provider, ddl, &[], &ddl_token, now_secs)?;
    }

    match batch_execute_statement(
        http,
        cfg,
        creds_provider,
        &plan.batch_sqls,
        &client_token,
        now_secs,
    ) {
        Ok(_) => Ok(CommitOutcome::Committed { client_token }),
        Err(err) if is_unknown_outcome(&err) => {
            // Resubmit with the same ClientToken for idempotent Data API retry.
            if batch_execute_statement(
                http,
                cfg,
                creds_provider,
                &plan.batch_sqls,
                &client_token,
                now_secs,
            )
            .is_ok()
            {
                return Ok(CommitOutcome::Committed { client_token });
            }

            let observed =
                query_control_run_key(http, cfg, creds_provider, schema, connection_id, now_secs)?;
            match decide_recovery(observed.as_deref(), run_key, prior_committed_run_key) {
                RecoveryDecision::AlreadyCommitted => {
                    Ok(CommitOutcome::RecoveredAlreadyCommitted { client_token })
                }
                RecoveryDecision::SafeToRetry => {
                    batch_execute_statement(
                        http,
                        cfg,
                        creds_provider,
                        &plan.batch_sqls,
                        &client_token,
                        now_secs,
                    )?;
                    Ok(CommitOutcome::Committed { client_token })
                }
                RecoveryDecision::LostRace { observed_run_key } => {
                    Ok(CommitOutcome::LostRace { observed_run_key })
                }
            }
        }
        Err(err) => Err(CommitError::DataApi(err)),
    }
}

fn query_control_run_key(
    http: &mut dyn RedshiftHttpPort,
    cfg: &DataApiConfig,
    creds_provider: &dyn CredentialsProvider,
    schema: &str,
    connection_id: &str,
    now_secs: i64,
) -> Result<Option<String>, DataApiError> {
    let control_fq = qualified_table(schema, DEFAULT_CONTROL_TABLE);
    let sql =
        format!("SELECT \"run_key\" FROM {control_fq} WHERE \"connection_id\" = :connection_id");
    let params = vec![SqlParameter {
        name: "connection_id".to_owned(),
        value: connection_id.to_owned(),
    }];
    let token = client_token_for_run(&format!("query:{connection_id}:{now_secs}"));
    let stmt_id = execute_statement(http, cfg, creds_provider, &sql, &params, &token, now_secs)?;
    let result = get_statement_result(http, cfg, creds_provider, &stmt_id, now_secs)?;
    let run_key = result
        .get("Records")
        .and_then(|r| r.as_array())
        .and_then(|rows| rows.first())
        .and_then(|row| row.as_array())
        .and_then(|cols| cols.first())
        .and_then(|cell| cell.get("stringValue"))
        .and_then(|v| v.as_str())
        .map(ToOwned::to_owned);
    Ok(run_key)
}
