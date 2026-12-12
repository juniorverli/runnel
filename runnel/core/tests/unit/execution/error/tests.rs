use super::*;

fn rate_limit() -> SourceHttpDiagnostic {
    SourceHttpDiagnostic {
        status: Some(429),
        category: SourceHttpFailureCategory::TransientError,
        action: SourceHttpAction::RateLimited,
        attempts: 1,
        retry_exhausted: false,
        stop_reason: None,
        request_id: None,
    }
}

#[test]
fn context_preserves_the_primary_reason_and_does_not_replace_newer_evidence() {
    let error = ExecutionError::Budget.with_http_diagnostic(rate_limit());
    assert_eq!(error.primary_error(), &ExecutionError::Budget);
    let diagnostic = error.source_http_diagnostic().unwrap();
    assert_eq!(diagnostic.stop_reason, Some(SourceHttpStopReason::Budget));
    assert!(diagnostic.is_valid());
    assert!(error.to_string().starts_with("RNL-RUN-BUDGET:"));
    assert!(error.to_string().contains("status=429"));
    assert!(error.to_string().contains("stop_reason=budget"));
    assert!(std::error::Error::source(&error).is_some());
    let mut older = rate_limit();
    older.status = Some(503);
    assert_eq!(error.clone().with_http_diagnostic(older), error);
    for unchanged in [
        ExecutionError::Cancelled,
        ExecutionError::Lease,
        ExecutionError::Secret,
    ] {
        assert_eq!(
            unchanged.clone().with_http_diagnostic(rate_limit()),
            unchanged
        );
    }
}

#[test]
fn all_stop_reasons_have_one_stable_safe_wire_name() {
    use SourceHttpStopReason::*;
    for reason in [
        Budget,
        Deadline,
        WaitExceedsBudget,
        WaitExceedsMaximum,
        OAuthTokenEndpoint,
        OAuthTokenMalformed,
        OAuthTokenMissing,
        SessionLoginEndpoint,
        SessionTokenMalformed,
        SessionTokenMissing,
    ] {
        let value = serde_json::to_value(reason).unwrap();
        assert_eq!(value, reason.as_str());
        assert_eq!(
            serde_json::from_value::<SourceHttpStopReason>(value).unwrap(),
            reason
        );
    }
    assert!(
        serde_json::from_value::<SourceHttpStopReason>(serde_json::json!("provider-secret"))
            .is_err()
    );
}

#[test]
fn legacy_http_diagnostics_omit_the_new_field_and_round_trip_unchanged() {
    let legacy = serde_json::json!({"status":429,"category":"transient_error","action":"RATE_LIMITED","attempts":1,"retry_exhausted":false});
    let diagnostic: SourceHttpDiagnostic = serde_json::from_value(legacy.clone()).unwrap();
    assert_eq!(diagnostic, rate_limit());
    assert!(diagnostic.is_valid());
    assert_eq!(serde_json::to_value(diagnostic).unwrap(), legacy);
}

#[test]
fn successful_auth_responses_only_become_evidence_with_a_valid_stop() {
    let mut diagnostic = SourceHttpDiagnostic {
        status: Some(200),
        action: SourceHttpAction::Success,
        category: SourceHttpFailureCategory::SystemError,
        ..rate_limit()
    };
    assert!(!diagnostic.is_valid());
    for reason in [
        SourceHttpStopReason::OAuthTokenMissing,
        SourceHttpStopReason::SessionTokenMalformed,
        SourceHttpStopReason::Deadline,
    ] {
        diagnostic.stop_reason = Some(reason);
        assert!(diagnostic.is_valid());
    }
    diagnostic.stop_reason = Some(SourceHttpStopReason::OAuthTokenEndpoint);
    assert!(!diagnostic.is_valid());
    diagnostic.stop_reason = Some(SourceHttpStopReason::OAuthTokenMissing);
    diagnostic.retry_exhausted = true;
    assert!(!diagnostic.is_valid());
    diagnostic.retry_exhausted = false;
    diagnostic.status = Some(403);
    assert!(!diagnostic.is_valid());
}

#[test]
fn a_budget_stop_is_not_retry_attempt_exhaustion() {
    let mut diagnostic = rate_limit();
    diagnostic.stop_reason = Some(SourceHttpStopReason::Budget);
    assert!(diagnostic.is_valid());
    diagnostic.retry_exhausted = true;
    assert!(!diagnostic.is_valid());
    diagnostic.stop_reason = Some(SourceHttpStopReason::SessionLoginEndpoint);
    assert!(diagnostic.is_valid());
    let bounded = ExecutionError::Budget.with_http_diagnostic(diagnostic);
    let context = bounded.source_http_diagnostic().unwrap();
    assert!(!context.retry_exhausted);
    assert_eq!(context.stop_reason, Some(SourceHttpStopReason::Budget));
    assert!(context.is_valid());
    let mut invalid = rate_limit();
    invalid.status = Some(1000);
    assert_eq!(
        ExecutionError::Budget.with_http_diagnostic(invalid),
        ExecutionError::Budget
    );
    assert_eq!(
        ExecutionError::OAuthTokenMissing.with_http_diagnostic(rate_limit()),
        ExecutionError::OAuthTokenMissing
    );
}

#[test]
fn every_http_diagnostic_maps_to_one_stable_error_kind() {
    use SourceHttpStopReason::*;
    let evidence = |status, stop_reason| SourceHttpDiagnostic {
        status,
        category: SourceHttpFailureCategory::SystemError,
        action: SourceHttpAction::Fail,
        attempts: 1,
        retry_exhausted: false,
        stop_reason,
        request_id: None,
    };
    for (status, expected) in [
        (Some(401), "auth"),
        (Some(403), "permission"),
        (Some(404), "not_found"),
        (Some(429), "rate_limited"),
        (Some(408), "server"),
        (Some(500), "server"),
        (Some(503), "server"),
        (Some(400), "rejected"),
        (Some(410), "rejected"),
        (Some(422), "rejected"),
        (Some(301), "redirect"),
        (None, "transport"),
    ] {
        assert_eq!(evidence(status, None).kind(), expected, "status {status:?}");
    }
    // A stop reason names the failure; the status is context.
    assert_eq!(evidence(Some(429), Some(Budget)).kind(), "budget");
    assert_eq!(
        evidence(Some(503), Some(WaitExceedsBudget)).kind(),
        "budget"
    );
    assert_eq!(
        evidence(Some(503), Some(WaitExceedsMaximum)).kind(),
        "budget"
    );
    assert_eq!(evidence(None, Some(Deadline)).kind(), "deadline");
    assert_eq!(
        evidence(Some(200), Some(OAuthTokenMalformed)).kind(),
        "auth"
    );
    assert_eq!(evidence(Some(500), Some(OAuthTokenEndpoint)).kind(), "auth");
    assert_eq!(
        evidence(Some(401), Some(SessionLoginEndpoint)).kind(),
        "auth"
    );
    assert_eq!(
        evidence(Some(200), Some(SessionTokenMissing)).kind(),
        "auth"
    );
}
