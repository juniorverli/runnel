//! The Amazon Redshift destination: Data API HTTPS client with SigV4 signing, typed stream
//! tables, a control table for the shared commit protocol, and a publication that stages its rows
//! and moves them, with the receipt and the cursor, in one batch that the service runs as one
//! transaction.

pub mod columns;
pub mod control;
pub mod data_api;
pub mod planner;
pub mod publish;
mod receipt;
mod repair;
pub mod run;
pub mod runtime;
mod sink;
mod store;

pub use columns::{Column, ColumnKind, EncodeError, contract_columns, encode_row, project_columns};
pub use control::{
    DEFAULT_CONTROL_TABLE, DEFAULT_TARGET_SCHEMA, REDSHIFT_COMMIT_PREFIX,
    REDSHIFT_DESTINATION_TYPE, RecoveryDecision, check_destination_document, decide_recovery,
    format_identity, register,
};
pub use data_api::{
    DataApiConfig, DataApiError, DataApiHttpResponse, DataApiMethod, PollState, RedshiftHttpPort,
    RedshiftTarget, ReqwestRedshiftHttp, SqlParameter, batch_execute_statement, cancel_statement,
    classify_response, describe_statement, execute_statement, get_statement_result,
    sign_data_api_request,
};
pub use planner::{
    ColumnDef, PlannedBatch, PlannerError, RedshiftType, S3Manifest, S3ManifestEntry,
    StreamLoadPlan, WriteMode, build_s3_manifest, client_token_for_run, map_json_type,
    plan_commit_batch, plan_schema_evolution, qualified_table, quote_ident,
};
pub use publish::{
    MAX_BATCH_STATEMENTS, MAX_INSERT_BYTES, PublishError, STAGE_PREFIX, plan_tables,
    staging_inserts, target_table,
};
pub use run::{CommitError, CommitOutcome, commit_staged_run};
pub use runtime::{Connector, ConnectorFactory, RedshiftRuntime, encode_redshift_row};
pub use store::OBJECTS as CONTROL_OBJECTS_TABLE;
