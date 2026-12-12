use super::*;
use crate::commit::tests::*;
use crate::commit::{claim_run_with_manifest_inputs, finish_failed_run_with_diagnostic};
use crate::execution::{SourceHttpAction, SourceHttpDiagnostic, SourceHttpFailureCategory};
use sha2::Digest;
use std::time::Duration;

fn failure() -> SourceHttpDiagnostic {
    SourceHttpDiagnostic {
        status: Some(403),
        category: SourceHttpFailureCategory::ConfigError,
        action: SourceHttpAction::Fail,
        attempts: 1,
        retry_exhausted: false,
        stop_reason: None,
        request_id: None,
    }
}

fn claim(store: &mut MemoryStore) -> u64 {
    claim_run_with_manifest_inputs(
        store,
        "conn",
        "http-failed",
        "attempt",
        "worker",
        now(),
        lease_policy(),
        Duration::from_secs(1),
        test_manifest_inputs(vec!["items".into()]),
    )
    .unwrap()
    .1
}

fn finish(store: &mut MemoryStore, fence: u64, diagnostic: Option<SourceHttpDiagnostic>) {
    finish_failed_run_with_diagnostic(
        store,
        "conn",
        "http-failed",
        "attempt",
        "worker",
        fence,
        now(),
        TerminalStatus::Failed,
        Some("execution_failed"),
        Duration::from_secs(1),
        diagnostic,
        None,
    )
    .unwrap();
}

#[test]
fn source_http_failure_survives_terminal_manifest_and_status_without_advancing_data() {
    let mut store = MemoryStore::default();
    commit_for_test(
        &mut store,
        prepared(
            "seed",
            "items",
            super::super::WriteMode::Append,
            "staging/conn/seed/attempt/part.avro",
        ),
        Duration::from_secs(1),
    )
    .unwrap();
    let before = read_pointer(&mut store, "conn", Duration::from_secs(1)).unwrap();
    let fence = claim(&mut store);
    finish(&mut store, fence, Some(failure()));
    let after = read_pointer(&mut store, "conn", Duration::from_secs(1)).unwrap();
    assert_eq!(after.streams, before.streams);
    assert_eq!(after.history, before.history);
    assert_eq!(after.cursor_states, before.cursor_states);
    assert!(after.active_run.is_none());
    let manifest =
        materialize_run_manifest(&mut store, "conn", "http-failed", Duration::from_secs(1))
            .unwrap();
    assert_eq!(manifest.http_error, Some(failure()));
    assert_eq!(
        manifest.safe_error_code.as_deref(),
        Some("execution_failed")
    );
    assert!(manifest.outputs.is_empty() && manifest.checkpoint_outputs.is_empty());
    let RunInspection::Terminal(status) =
        inspect_run_status(&mut store, "conn", "http-failed", Duration::from_secs(1))
            .unwrap()
            .unwrap()
    else {
        panic!("failed run must have terminal status");
    };
    assert_eq!(status.http_error, Some(failure()));
    assert_eq!(status.status, TerminalStatus::Failed);
}

#[test]
fn legacy_failure_omits_http_field_and_remains_readable() {
    let mut store = MemoryStore::default();
    let fence = claim(&mut store);
    finish(&mut store, fence, None);
    let outcome = &store.objects["outcomes/conn/http-failed/attempt.json"].bytes;
    assert!(
        serde_json::from_slice::<serde_json::Value>(outcome)
            .unwrap()
            .get("http_error")
            .is_none()
    );
    let manifest =
        read_run_manifest(&mut store, "conn", "http-failed", Duration::from_secs(1)).unwrap();
    assert!(manifest.http_error.is_none());
    assert!(
        serde_json::to_value(manifest)
            .unwrap()
            .get("http_error")
            .is_none()
    );
}

#[test]
fn extension_status_failures_remain_persistable_and_readable() {
    for status in [600, 999] {
        let diagnostic = SourceHttpDiagnostic {
            status: Some(status),
            category: SourceHttpFailureCategory::SystemError,
            action: SourceHttpAction::Retry,
            attempts: 2,
            retry_exhausted: true,
            stop_reason: None,
            request_id: None,
        };
        let mut store = MemoryStore::default();
        let fence = claim(&mut store);
        finish(&mut store, fence, Some(diagnostic.clone()));
        let manifest =
            read_run_manifest(&mut store, "conn", "http-failed", Duration::from_secs(1)).unwrap();
        assert_eq!(manifest.http_error, Some(diagnostic.clone()));
        let Some(RunInspection::Terminal(terminal)) =
            inspect_run_status(&mut store, "conn", "http-failed", Duration::from_secs(1)).unwrap()
        else {
            panic!("extension status failure must have a terminal outcome");
        };
        assert_eq!(terminal.http_error, Some(diagnostic));
    }
}

#[test]
fn stop_reasons_survive_terminal_manifest_and_status() {
    use crate::execution::ExecutionError;
    for reason in [
        ExecutionError::Budget,
        ExecutionError::Deadline,
        ExecutionError::WaitExceedsBudget,
        ExecutionError::WaitExceedsMaximum,
        ExecutionError::OAuthTokenEndpoint,
        ExecutionError::SessionLoginEndpoint,
        ExecutionError::OAuthTokenMalformed,
        ExecutionError::OAuthTokenMissing,
        ExecutionError::SessionTokenMalformed,
        ExecutionError::SessionTokenMissing,
    ] {
        let context = if matches!(
            reason,
            ExecutionError::Deadline
                | ExecutionError::OAuthTokenMalformed
                | ExecutionError::OAuthTokenMissing
                | ExecutionError::SessionTokenMalformed
                | ExecutionError::SessionTokenMissing
        ) {
            SourceHttpDiagnostic {
                status: Some(200),
                action: SourceHttpAction::Success,
                category: SourceHttpFailureCategory::SystemError,
                ..failure()
            }
        } else {
            failure()
        };
        let error = reason.clone().with_http_diagnostic(context);
        assert_eq!(error.primary_error(), &reason);
        let diagnostic = error.source_http_diagnostic().unwrap().clone();
        let mut store = MemoryStore::default();
        let fence = claim(&mut store);
        finish(&mut store, fence, Some(diagnostic.clone()));
        let manifest =
            read_run_manifest(&mut store, "conn", "http-failed", Duration::from_secs(1)).unwrap();
        assert_eq!(manifest.http_error, Some(diagnostic.clone()));
        assert!(manifest.outputs.is_empty());
        let Some(RunInspection::Terminal(terminal)) =
            inspect_run_status(&mut store, "conn", "http-failed", Duration::from_secs(1)).unwrap()
        else {
            panic!("a bounded stop must produce a terminal run");
        };
        assert_eq!(terminal.http_error, Some(diagnostic.clone()));
        assert!(serde_json::to_value(diagnostic).unwrap()["stop_reason"].is_string());
    }
}

#[test]
fn invalid_http_diagnostic_is_rejected_before_any_control_write() {
    for diagnostic in [
        SourceHttpDiagnostic {
            status: Some(99),
            ..failure()
        },
        SourceHttpDiagnostic {
            attempts: 0,
            ..failure()
        },
        SourceHttpDiagnostic {
            attempts: 10_001,
            ..failure()
        },
    ] {
        let mut store = MemoryStore::default();
        let fence = claim(&mut store);
        let writes = (store.create_calls, store.cas_calls);
        assert_eq!(
            finish_failed_run_with_diagnostic(
                &mut store,
                "conn",
                "http-failed",
                "attempt",
                "worker",
                fence,
                now(),
                TerminalStatus::Failed,
                Some("execution_failed"),
                Duration::from_secs(1),
                Some(diagnostic),
                None,
            ),
            Err(CommitError::InvalidPreparedOutput)
        );
        assert_eq!((store.create_calls, store.cas_calls), writes);
    }
}

#[test]
fn readers_reject_invalid_http_evidence_even_when_its_hash_is_valid() {
    for (field, value) in [
        (
            "http_error",
            serde_json::json!({"status":null,"category":"transient_error","action":"RETRY","attempts":1,"retry_exhausted":false,"stop_reason":"oauth_token_missing"}),
        ),
        (
            "http_error",
            serde_json::json!({"status":403,"category":"config_error","action":"FAIL","attempts":1,"retry_exhausted":false,"stop_reason":"session_token_malformed"}),
        ),
        (
            "http_error",
            serde_json::json!({"status":429,"category":"transient_error","action":"RATE_LIMITED","attempts":1,"retry_exhausted":false,"stop_reason":"provider-secret"}),
        ),
        (
            "http_error",
            serde_json::json!({"status":429,"category":"transient_error","action":"RATE_LIMITED","attempts":1,"retry_exhausted":true,"stop_reason":"budget"}),
        ),
        (
            "http_error",
            serde_json::json!({"status":1000,"category":"config_error","action":"FAIL","attempts":1,"retry_exhausted":false}),
        ),
        (
            "http_error",
            serde_json::json!({"status":403,"category":"config_error","action":"FAIL","attempts":0,"retry_exhausted":false}),
        ),
        ("status", serde_json::json!("cancelled")),
        ("ended_by_expiry", serde_json::json!(true)),
    ] {
        let mut store = MemoryStore::default();
        let fence = claim(&mut store);
        finish(&mut store, fence, Some(failure()));
        let outcome = store
            .objects
            .get_mut("outcomes/conn/http-failed/attempt.json")
            .unwrap();
        let mut json: serde_json::Value = serde_json::from_slice(&outcome.bytes).unwrap();
        json[field] = value;
        outcome.bytes = serde_json::to_vec(&json).unwrap();
        let digest = hex::encode(sha2::Sha256::digest(&outcome.bytes));
        let len = outcome.bytes.len() as u64;
        let pointer = store
            .objects
            .get_mut("connections/conn/commit-pointer.json")
            .unwrap();
        let mut decoded: CommitPointer = serde_json::from_slice(&pointer.bytes).unwrap();
        decoded.terminal_outcomes.last_mut().unwrap().sha256 = digest;
        decoded.terminal_outcomes.last_mut().unwrap().bytes = len;
        pointer.bytes = serde_json::to_vec(&decoded).unwrap();
        assert_eq!(
            read_run_manifest(&mut store, "conn", "http-failed", Duration::from_secs(1)),
            Err(CommitError::InvalidManifest)
        );
        assert_eq!(
            inspect_run_status(&mut store, "conn", "http-failed", Duration::from_secs(1)),
            Err(CommitError::InvalidManifest)
        );
    }
}
