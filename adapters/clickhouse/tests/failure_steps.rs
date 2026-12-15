//! What a failed ClickHouse run notes, and what a swallowed release of its claim logs. The sinks
//! here fail on purpose and carry text a log must never hold: a server message, a table, a user
//! and a password.

use runnel_clickhouse::client::ClickHouseClient;
use runnel_clickhouse::control::{ClickHouseControlStore, Lease};
use runnel_clickhouse::refusal::{
    STEPS, cleanup_reason_of, diagnostic, note_failure, release_failed_event, step_of,
};
use runnel_core::commit::{CommitError, RunFailure};
use runnel_core::execution::{ExecutionError, HttpPort, HttpRequest, HttpResponse};
use runnel_core::sources::failure::take_failure;
use runnel_core::sources::failure_class::{CLEANUP_EVENT, CLEANUP_REASONS};
use std::collections::BTreeMap;
use std::time::Duration;

const CANARIES: [&str; 5] = [
    "canary_password_s3cr3t",
    "canary_user",
    "canary_table",
    "canary_prefix",
    "DB::Exception",
];

/// A server that answers every statement with an error and a message full of canaries.
struct Refusing;

impl HttpPort for Refusing {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        Ok(HttpResponse {
            status: 500,
            headers: BTreeMap::new(),
            body: b"DB::Exception: Table canary_db.canary_table does not exist, user canary_user"
                .to_vec(),
        })
    }
}

/// A server that cannot be reached.
struct Down;

impl HttpPort for Down {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        Err(ExecutionError::Sink)
    }
}

fn client() -> ClickHouseClient {
    ClickHouseClient::with_credentials(
        "https://ch.invalid",
        "canary_db",
        "canary_user",
        "canary_password_s3cr3t",
    )
    .unwrap()
}

fn lease() -> Lease {
    Lease {
        pipeline_id: "orders-sync".to_owned(),
        run_id: "run-1".to_owned(),
        attempt_id: "a1".to_owned(),
        owner: "owner-1".to_owned(),
        ttl_ms: 120_000,
    }
}

fn assert_no_canary(text: &str) {
    for canary in CANARIES {
        assert!(!text.contains(canary), "{canary} leaked into {text}");
    }
}

#[test]
fn a_refused_statement_notes_its_step_and_registered_code_and_no_server_text() {
    let _ = take_failure();
    let control = ClickHouseControlStore::new("canary_db", "canary_prefix");
    let code = control
        .release_lease(&client(), &mut Refusing, &lease())
        .unwrap_err();
    assert_eq!(code, "clickhouse_http_error");

    note_failure(&RunFailure::Execution(code));
    let noted = take_failure().expect("the failure was noted");
    assert_eq!(noted.component, "clickhouse");
    assert_eq!(noted.step, "clickhouse_http_error");
    assert_eq!(noted.code, "RNL-CLICKHOUSE-DESTINATION-DATABASE-FAILED");
    assert_no_canary(&noted.to_string());
}

#[test]
fn a_lost_connection_notes_its_step() {
    let _ = take_failure();
    let control = ClickHouseControlStore::new("canary_db", "canary_prefix");
    let code = control
        .acquire_lease(&client(), &mut Down, &lease())
        .unwrap_err();
    assert_eq!(code, "http_transport_failed");

    note_failure(&RunFailure::Execution(code));
    let noted = take_failure().expect("the failure was noted");
    assert_eq!(noted.step, "http_transport_failed");
    assert_eq!(noted.code, "RNL-CLICKHOUSE-DESTINATION-DATABASE-FAILED");
}

#[test]
fn the_first_note_wins_and_a_commit_failure_names_the_commit_step() {
    let _ = take_failure();
    note_failure(&RunFailure::Execution("control_state_invalid"));
    note_failure(&RunFailure::Execution("clickhouse_http_error"));
    let noted = take_failure().expect("a note");
    assert_eq!(noted.step, "control_state_invalid");
    assert_eq!(
        noted.code,
        "RNL-CLICKHOUSE-DESTINATION-CONTROL-STATE-INVALID"
    );

    note_failure(&RunFailure::Commit(CommitError::CursorIdentityMismatch));
    let noted = take_failure().expect("a note");
    assert_eq!(noted.step, "commit");
}

#[test]
fn a_code_the_core_or_the_source_reports_under_its_own_notes_nothing() {
    let _ = take_failure();
    for code in [
        "empty_overwrite_rejected",
        "source_execution_failed",
        "a_code_nobody_listed",
    ] {
        note_failure(&RunFailure::Execution(code));
    }
    assert_eq!(take_failure(), None);
}

#[test]
fn every_step_is_closed_and_unknown_codes_fold_into_other() {
    for step in STEPS {
        assert_eq!(step_of(step), *step);
    }
    assert_eq!(step_of("DROP TABLE canary_table"), "other");
    assert_eq!(diagnostic("other"), None);
    assert_eq!(
        diagnostic("destination_invalid"),
        Some("RNL-CLICKHOUSE-DESTINATION-INVALID")
    );
}

#[test]
fn a_release_that_fails_logs_a_closed_warning_with_no_text() {
    let control = ClickHouseControlStore::new("canary_db", "canary_prefix");
    for (sink_code, reason) in [
        (
            control
                .release_lease(&client(), &mut Down, &lease())
                .unwrap_err(),
            "transport",
        ),
        (
            control
                .release_lease(&client(), &mut Refusing, &lease())
                .unwrap_err(),
            "refused",
        ),
    ] {
        let event = release_failed_event(sink_code, "run-1", "orders-sync");
        assert_eq!(event["severity"], "WARNING");
        assert_eq!(event["message"], CLEANUP_EVENT);
        assert_eq!(event["component"], "clickhouse");
        assert_eq!(event["step"], "release_lease");
        assert_eq!(event["reason"], reason);
        assert_eq!(event["run_id"], "run-1");
        assert_eq!(event["pipeline_id"], "orders-sync");
        assert_no_canary(&event.to_string());
    }
}

#[test]
fn every_cleanup_reason_of_a_code_is_a_closed_class() {
    for code in STEPS {
        assert!(CLEANUP_REASONS.contains(&cleanup_reason_of(code)), "{code}");
    }
}
