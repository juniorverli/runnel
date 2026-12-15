//! The SQL client against a loopback server: the polling loop, the mapping of statement states and
//! HTTP statuses to stable codes, and the refusal of a chunked result.

use std::time::{Duration, Instant};

use runnel_core::destinations::signals;
use serde_json::json;

use crate::auth::Auth;
use crate::sql_api::{SqlApi, SqlError};

use super::loopback::{Never, serve};

const RUNNING: &str = r#"{"statement_id":"stmt-1","status":{"state":"RUNNING"}}"#;
const PENDING: &str = r#"{"statement_id":"stmt-1","status":{"state":"PENDING"}}"#;
const FAILED: &str = r#"{"statement_id":"stmt-2","status":{"state":"FAILED"}}"#;
const SUCCEEDED: &str = r#"{"statement_id":"stmt-1","status":{"state":"SUCCEEDED"},"manifest":{"total_chunk_count":1,"truncated":false,"schema":{"columns":[{"name":"value","position":0}]}},"result":{"data_array":[["1"]]}}"#;

fn client(base: &url::Url) -> SqlApi {
    SqlApi::new(
        base.clone(),
        "warehouse-1".into(),
        Auth::Pat("pat".into()),
        false,
    )
    .expect("the loopback client builds")
}

fn end() -> Instant {
    Instant::now() + Duration::from_secs(20)
}

#[test]
fn a_running_statement_is_polled_until_it_succeeds() {
    let (base, server) = serve(vec![
        (200, RUNNING.to_owned()),
        (200, PENDING.to_owned()),
        (200, SUCCEEDED.to_owned()),
    ]);
    let mut api = client(&base);
    let rows = api
        .execute("SELECT 1", &[], end(), &Never)
        .expect("the statement succeeds");
    assert_eq!(rows, vec![vec![Some("1".to_owned())]]);

    let seen = server.join().expect("the server thread ends");
    assert_eq!(seen.len(), 3);
    assert_eq!(seen[0].method, "POST");
    assert_eq!(seen[0].url, "/api/2.0/sql/statements");
    assert!(seen[0].body.contains(r#""wait_timeout":"0s""#));
    assert!(seen[0].body.contains(r#""on_wait_timeout":"CONTINUE""#));
    assert!(seen[0].body.contains(r#""statement":"SELECT 1""#));
    assert_eq!(seen[0].authorization.as_deref(), Some("Bearer pat"));
    assert_eq!(seen[1].method, "GET");
    assert_eq!(seen[1].url, "/api/2.0/sql/statements/stmt-1");
    assert_eq!(seen[2].method, "GET");
}

#[test]
fn a_failed_statement_is_reported_as_failed_without_polling() {
    let (base, server) = serve(vec![(200, FAILED.to_owned())]);
    let mut api = client(&base);
    let error = api
        .execute("SELECT 1", &[], end(), &Never)
        .expect_err("the statement fails");
    assert_eq!(error.code(), "RNL-DATABRICKS-STATEMENT-FAILED");
    let seen = server.join().expect("the server thread ends");
    assert_eq!(seen.len(), 1);
}

#[test]
fn a_bad_request_is_rejected() {
    let (base, server) = serve(vec![(400, "{}".to_owned())]);
    let mut api = client(&base);
    assert_eq!(
        api.execute("SELECT 1", &[], end(), &Never).err(),
        Some(SqlError::Rejected)
    );
    server.join().expect("the server thread ends");
}

#[test]
fn an_unauthorized_request_is_an_authentication_error() {
    let (base, server) = serve(vec![(401, "{}".to_owned())]);
    let mut api = client(&base);
    assert_eq!(
        api.execute("SELECT 1", &[], end(), &Never).err(),
        Some(SqlError::Authentication)
    );
    server.join().expect("the server thread ends");
}

#[test]
fn a_chunked_result_is_refused() {
    let chunked = SUCCEEDED.replace(r#""total_chunk_count":1"#, r#""total_chunk_count":2"#);
    let (base, server) = serve(vec![(200, chunked)]);
    let mut api = client(&base);
    assert_eq!(
        api.execute("SELECT 1", &[], end(), &Never).err(),
        Some(SqlError::InvalidResponse)
    );
    server.join().expect("the server thread ends");
}

#[test]
fn check_runs_one_select_and_accepts_its_answer() {
    let (base, server) = serve(vec![(200, SUCCEEDED.to_owned())]);
    let mut api = client(&base);
    api.check(Duration::from_secs(20))
        .expect("the warehouse answers");
    let seen = server.join().expect("the server thread ends");
    assert_eq!(seen.len(), 1);
    assert!(seen[0].body.contains("SELECT 1"));
}

#[test]
fn a_cancel_the_service_refuses_is_said_by_its_class_and_never_by_its_text() {
    let (base, server) = serve(vec![(
        503,
        r#"{"message":"canary_table is unavailable"}"#.to_owned(),
    )]);
    let mut api = client(&base);
    // The deadline has passed, so the wait cancels the statement and goes on with an unknown
    // outcome, whatever the service answers to the cancel.
    let (result, events) = signals::capture(|| api.wait("stmt-1", None, Instant::now(), &Never));
    assert_eq!(result.err(), Some(SqlError::Unknown));
    assert_eq!(
        events,
        vec![json!({
            "severity": "WARNING",
            "message": "runnel_destination_cleanup_failed",
            "component": "databricks",
            "step": "cancel_statement",
            "reason": "transport",
        })]
    );
    let said = serde_json::to_string(&events).expect("events serialize");
    for text in ["canary_table", "unavailable", "stmt-1", "pat"] {
        assert!(!said.contains(text), "{text} leaked: {said}");
    }
    let seen = server.join().expect("the server thread ends");
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].url, "/api/2.0/sql/statements/stmt-1/cancel");
}

#[test]
fn every_error_has_a_closed_class() {
    use runnel_core::sources::failure::is_safe_token;
    for error in [
        SqlError::Authentication,
        SqlError::InvalidResponse,
        SqlError::Rejected,
        SqlError::Failed,
        SqlError::Unknown,
        SqlError::Stopped,
        SqlError::CatalogManagedRequired,
        SqlError::SchemaMismatch,
        SqlError::AppendAmbiguous,
        SqlError::SeparatePending,
        SqlError::ControlConflict,
        SqlError::InvalidPlan,
    ] {
        assert!(is_safe_token(error.reason().as_str()), "{error:?}");
    }
    assert_eq!(
        SqlError::Authentication.reason().as_str(),
        "unauthenticated"
    );
    assert_eq!(SqlError::Failed.reason().as_str(), "rejected");
    assert_eq!(SqlError::Stopped.reason().as_str(), "cancelled");
}
