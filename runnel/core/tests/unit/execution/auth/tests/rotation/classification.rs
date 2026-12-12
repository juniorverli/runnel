//! Refresh classification preserves the shared rotation recovery contract.
use super::*;

#[test]
fn updater_classifier_matches_and_preserves_an_ambiguous_rotation_claim() {
    let mut auth = rotating();
    auth["refresh_token_updater"]["refresh_token_error_status_codes"] = json!([418]);
    auth["refresh_token_updater"]["refresh_token_error_key"] = json!("failure");
    auth["refresh_token_updater"]["refresh_token_error_values"] = json!(["revoked"]);
    let plan = plan(auth, GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![(418, json!({"failure":"revoked","detail":"CANARY-body"}))],
    );
    let mut vault = Vault::default();
    let mut lease = Lease::default();
    let (result, sink) = execute(
        &plan,
        &mut http,
        &mut vault,
        &mut lease,
        &BTreeMap::new(),
        &clock,
    );
    let error = result.err().unwrap();
    let diagnostic = error.source_http_diagnostic().unwrap();
    assert_eq!(
        diagnostic.category,
        crate::execution::SourceHttpFailureCategory::ConfigError
    );
    assert_eq!(diagnostic.action, crate::execution::SourceHttpAction::Fail);
    assert_eq!((diagnostic.status, diagnostic.attempts), (Some(418), 1));
    assert_clean(&format!(
        "{error} {error:?} {}",
        serde_json::to_string(&error).unwrap()
    ));
    assert!(sink.0.is_empty());
    assert_eq!(http.sent.len(), 1);
    assert!(vault.writes.is_empty());
    assert!(
        lease
            .recorded
            .iter()
            .all(|pins| !pins.values().any(|pin| pin.ends_with("/versions/2")))
    );
    assert!(vault.claimed);
    assert_eq!(vault.releases, 0);
    let (again, _) = execute(
        &plan,
        &mut http,
        &mut vault,
        &mut lease,
        &BTreeMap::new(),
        &clock,
    );
    assert_eq!(again.err().unwrap(), ExecutionError::Secret);
    assert_eq!(http.sent.len(), 1);
}

#[test]
fn partial_updater_classifier_does_not_inherit_default_key_or_values() {
    let mut auth = rotating();
    auth["refresh_token_updater"]["refresh_token_error_status_codes"] = json!([400]);
    let plan = plan(auth, GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![(400, json!({"error":"invalid_grant"}))]);
    let mut vault = Vault::default();
    let (result, sink) = execute(
        &plan,
        &mut http,
        &mut vault,
        &mut Lease::default(),
        &BTreeMap::new(),
        &clock,
    );
    let error = result.err().unwrap();
    assert_eq!(error.primary_error(), &ExecutionError::OAuthTokenEndpoint);
    let diagnostic = error.source_http_diagnostic().unwrap();
    assert_eq!(
        diagnostic.category,
        crate::execution::SourceHttpFailureCategory::SystemError
    );
    assert_eq!((diagnostic.status, diagnostic.attempts), (Some(400), 1));
    assert_eq!(http.sent.len(), 1);
    assert!(sink.0.is_empty());
    assert!(vault.writes.is_empty());
    assert!(vault.claimed);
}

#[test]
fn updater_classifier_does_not_disrupt_a_successful_rotation() {
    let mut auth = rotating();
    auth["refresh_token_updater"]["refresh_token_error_status_codes"] = json!([400]);
    auth["refresh_token_updater"]["refresh_token_error_key"] = json!("error");
    auth["refresh_token_updater"]["refresh_token_error_values"] = json!(["invalid_grant"]);
    let plan = plan(auth, GRANT_SECRETS);
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![rotated_response("CANARY-access", json!(3600)), page(1)],
    );
    let mut vault = Vault::default();
    let mut lease = Lease::default();
    let (result, sink) = execute(
        &plan,
        &mut http,
        &mut vault,
        &mut lease,
        &BTreeMap::new(),
        &clock,
    );
    let outcome = result.unwrap();
    assert_eq!(http.sent.len(), 2);
    assert_eq!(sink.0.len(), 1);
    assert_eq!(vault.writes.len(), 1);
    assert_eq!(vault.releases, 1);
    assert!(!vault.claimed);
    assert!(!lease.recorded.is_empty());
    assert_clean(&serde_json::to_string(&outcome.report).unwrap());
}
