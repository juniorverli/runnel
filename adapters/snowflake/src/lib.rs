//! The Snowflake destination: SQL API v2 client, key-pair JWT and OAuth authentication, typed
//! stream tables, a control table for the shared commit protocol, and a publication that stages
//! its rows and moves them in one transaction.

pub mod auth;
pub mod columns;
pub mod control;
pub mod planner;
mod receipt;
mod repair;
pub mod run;
pub mod runtime;
mod sink;
pub mod sql_api;
mod store;

#[cfg(test)]
mod unit_tests;

pub use auth::{
    AuthError, SnowflakeAuth, SnowflakeJwtClaims, public_key_fingerprint_from_spki_der,
};
pub use control::{
    DEFAULT_CONTROL_TABLE, RecoveryDecision, SNOWFLAKE_COMMIT_PREFIX, SNOWFLAKE_DESTINATION_TYPE,
    account_base_url, check_destination_document, decide_recovery, register,
    valid_account_identifier,
};
pub use planner::{
    BindParam, ColumnDef, PlannedTransaction, PlannerError, SnowflakeType, StreamLoadPlan,
    WriteMode, map_json_type, plan_commit_transaction, plan_schema_evolution, qualified_table,
    quote_ident,
};
pub use run::{CommitError, CommitOutcome, commit_staged_run};
pub use runtime::{SnowflakeRuntime, TransportFactory};
pub use sql_api::{
    PollState, ReqwestSnowflakeHttp, SnowflakeHttpPort, SqlApiConfig, SqlApiError,
    SqlApiHttpResponse, SqlApiMethod, classify_response, execute_statement,
};
pub use store::OBJECTS as CONTROL_OBJECTS_TABLE;
