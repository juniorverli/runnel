//! OAuth refresh classification uses only the configured status and top-level JSON value.
use super::*;
use crate::execution::{SourceHttpAction as Action, SourceHttpFailureCategory as Category};

fn failure(
    auth: Value,
    replies: Vec<(u16, Vec<u8>)>,
    limits: Limits,
) -> (ExecutionError, Http, Sink) {
    let clock = TestClock::default();
    let mut http = Http::raw(&clock, replies);
    let (result, sink) = run(&plan(auth, GRANT_SECRETS), &mut http, &clock, &limits);
    (result.err().expect("exchange fails"), http, sink)
}

fn json_reply(status: u16, body: Value) -> (u16, Vec<u8>) {
    (status, serde_json::to_vec(&body).unwrap())
}

fn assert_classified(error: &ExecutionError, status: u16, attempts: u32) {
    assert_eq!(error.primary_error(), &ExecutionError::OAuthTokenEndpoint);
    let diagnostic = error.source_http_diagnostic().unwrap();
    assert_eq!(diagnostic.status, Some(status));
    assert_eq!(diagnostic.category, Category::ConfigError);
    assert_eq!(diagnostic.action, Action::Fail);
    assert_eq!(diagnostic.attempts, attempts);
    assert!(!diagnostic.retry_exhausted);
    assert!(diagnostic.is_valid());
    assert_clean(&format!(
        "{error} {error:?} {}",
        serde_json::to_string(error).unwrap()
    ));
}

#[test]
fn defaults_match_both_values_and_messages_alone_do_not_replace_them() {
    for value in ["invalid_grant", "invalid_permissions"] {
        for messages in [false, true] {
            let mut auth = refresh_grant();
            if messages {
                auth["refresh_token_error_messages"] =
                    json!({"invalid_grant":"CANARY {{ config['client_secret'] }}"});
            }
            let (error, http, sink) = failure(
                auth,
                vec![json_reply(
                    400,
                    json!({"error":value,"description":"CANARY-body"}),
                )],
                Limits::default(),
            );
            assert_classified(&error, 400, 1);
            assert_eq!(http.sent.len(), 1);
            assert!(sink.0.is_empty());
        }
    }
}

#[test]
fn default_classifier_requires_exact_status_key_and_string_value_and_strict_json() {
    let cases = [
        (400, br#"{"error":"invalid_grant_extra"}"#.to_vec()),
        (400, br#"{"Error":"invalid_grant"}"#.to_vec()),
        (400, br#"{"nested":{"error":"invalid_grant"}}"#.to_vec()),
        (400, br#"{"error":["invalid_grant"]}"#.to_vec()),
        (400, br#"["invalid_grant"]"#.to_vec()),
        (
            400,
            br#"{"error":"invalid_grant","error":"invalid_grant"}"#.to_vec(),
        ),
        (400, b"not json CANARY".to_vec()),
        (404, br#"{"error":"invalid_grant"}"#.to_vec()),
    ];
    for (status, body) in cases {
        let (error, http, sink) = failure(refresh_grant(), vec![(status, body)], Limits::default());
        let d = error.source_http_diagnostic().unwrap();
        assert_eq!(
            (d.status, d.category, d.action, d.attempts),
            (Some(status), Category::SystemError, Action::Fail, 1)
        );
        assert_eq!(http.sent.len(), 1);
        assert!(sink.0.is_empty());
        assert_clean(&format!(
            "{error} {error:?} {}",
            serde_json::to_string(&error).unwrap()
        ));
    }
}

fn custom() -> Value {
    let mut auth = refresh_grant();
    auth["refresh_token_error_status_codes"] = json!([418]);
    auth["refresh_token_error_key"] = json!("CANARY-key");
    auth["refresh_token_error_values"] = json!(["CANARY-value"]);
    auth["refresh_token_error_messages"] =
        json!({"CANARY-value":"CANARY-message {{ config['client_secret'] }}"});
    auth
}

#[test]
fn custom_classifier_is_exact_and_never_discloses_provider_or_manifest_text() {
    for (status, body, matched) in [
        (
            418,
            json!({"CANARY-key":"CANARY-value","detail":"CANARY-body"}),
            true,
        ),
        (400, json!({"CANARY-key":"CANARY-value"}), false),
        (418, json!({"CANARY-key":"CANARY-other"}), false),
        (418, json!({"error":"CANARY-value"}), false),
    ] {
        let (error, http, sink) =
            failure(custom(), vec![json_reply(status, body)], Limits::default());
        let d = error.source_http_diagnostic().unwrap();
        assert_eq!(
            d.category,
            if matched {
                Category::ConfigError
            } else {
                Category::SystemError
            }
        );
        assert_eq!(
            (d.status, d.action, d.attempts),
            (Some(status), Action::Fail, 1)
        );
        assert_clean(&format!(
            "{error} {error:?} {}",
            serde_json::to_string(&error).unwrap()
        ));
        assert_eq!(http.sent.len(), 1);
        assert!(sink.0.is_empty());
    }
}

#[test]
fn partial_classifier_replaces_the_whole_default_triple() {
    for (field, value) in [
        ("refresh_token_error_status_codes", json!([400])),
        ("refresh_token_error_key", json!("error")),
        ("refresh_token_error_values", json!(["invalid_grant"])),
    ] {
        let mut auth = refresh_grant();
        auth[field] = value;
        let (error, _, _) = failure(
            auth,
            vec![json_reply(400, json!({"error":"invalid_grant"}))],
            Limits::default(),
        );
        assert_eq!(
            error.source_http_diagnostic().unwrap().category,
            Category::SystemError,
            "{field}"
        );
    }
    let mut empty = refresh_grant();
    empty["refresh_token_error_status_codes"] = json!([]);
    empty["refresh_token_error_key"] = json!("");
    empty["refresh_token_error_values"] = json!([]);
    let (error, _, _) = failure(
        empty,
        vec![json_reply(400, json!({"error":"invalid_grant"}))],
        Limits::default(),
    );
    assert_classified(&error, 400, 1);
}

#[test]
fn classifier_shape_and_location_have_the_same_validation_and_compile_verdict() {
    for (field, bad) in [
        ("refresh_token_error_status_codes", json!("400")),
        ("refresh_token_error_status_codes", json!(["400"])),
        ("refresh_token_error_key", json!(12)),
        ("refresh_token_error_values", json!([12])),
        ("refresh_token_error_messages", json!(["message"])),
        ("refresh_token_error_messages", json!({"error":12})),
    ] {
        let mut auth = refresh_grant();
        auth[field] = bad;
        let (source, connection) = documents(auth.clone(), GRANT_SECRETS);
        assert!(compile(&source, &connection).is_err(), "{field}");
        assert!(!validate(&auth, &connection).is_empty(), "{field}");
    }
    let mut auth = custom();
    auth["refresh_token_updater"] =
        json!({"refresh_token_config_path":["refresh_token"],"refresh_token_error_key":"other"});
    let (source, connection) = documents(auth.clone(), GRANT_SECRETS);
    assert!(compile(&source, &connection).is_err());
    assert!(!validate(&auth, &connection).is_empty());
}

#[test]
fn messages_are_opaque_strings_not_templates_or_nested_components() {
    let mut auth = refresh_grant();
    auth["refresh_token_error_messages"] = json!({
        "type":"{{ config['missing_secret'] }}",
        "$ref":"CANARY {{ config['missing_secret'] }}",
        "$parameters":"CANARY {{ undefined_function() }}",
        "authenticator":"{{ config['client_secret'] }}",
        "api_token":"CANARY message"
    });
    let (source, connection) = documents(auth.clone(), GRANT_SECRETS);
    assert!(validate(&auth, &connection).is_empty());
    assert!(compile(&source, &connection).is_ok());
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![(400, json!({"error":"invalid_grant"}))]);
    let mut secrets = Secrets::default();
    let mut sink = Sink::default();
    let error = compile(&source, &connection)
        .unwrap()
        .execute(
            &mut http,
            &mut secrets,
            &mut clock.clone(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
        )
        .err()
        .unwrap();
    assert_classified(&error, 400, 1);
    assert_eq!(secrets.0.len(), 3);
    assert!(
        secrets
            .0
            .iter()
            .all(|reference| !reference.contains("missing_secret"))
    );
}

#[test]
fn retries_precede_classification_and_final_response_supplies_context() {
    let mut auth = refresh_grant();
    auth["refresh_token_error_status_codes"] = json!([400, 503]);
    auth["refresh_token_error_key"] = json!("error");
    auth["refresh_token_error_values"] = json!(["invalid_grant"]);
    let (error, http, sink) = failure(
        auth.clone(),
        vec![
            json_reply(503, json!({"error":"invalid_grant"})),
            json_reply(400, json!({"error":"invalid_grant"})),
        ],
        Limits::default(),
    );
    assert_classified(&error, 400, 2);
    assert_eq!(http.sent.len(), 2);
    assert!(sink.0.is_empty());

    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![
            (503, json!({"error":"invalid_grant"})),
            token("CANARY-access", json!(3600)),
            page(1),
        ],
    );
    let (result, sink) = run(
        &plan(auth, GRANT_SECRETS),
        &mut http,
        &clock,
        &Limits::default(),
    );
    let outcome = result.unwrap();
    assert_eq!((outcome.report.requests, outcome.report.retries), (3, 1));
    assert_eq!(sink.0.len(), 1);
    assert_clean(&serde_json::to_string(&outcome.report).unwrap());
}

#[test]
fn matching_retryable_status_exhausts_the_existing_retry_policy() {
    for status in [429, 500, 503] {
        let mut auth = refresh_grant();
        auth["refresh_token_error_status_codes"] = json!([status]);
        auth["refresh_token_error_key"] = json!("error");
        auth["refresh_token_error_values"] = json!(["invalid_grant"]);
        let (error, http, _) = failure(
            auth,
            vec![json_reply(status, json!({"error":"invalid_grant"})); 3],
            Limits {
                retries: 2,
                ..Limits::default()
            },
        );
        let d = error.source_http_diagnostic().unwrap();
        assert_eq!(
            (d.status, d.category, d.attempts, d.retry_exhausted),
            (Some(status), Category::TransientError, 3, true)
        );
        assert_eq!(
            d.action,
            if status == 429 {
                Action::RateLimited
            } else {
                Action::Retry
            }
        );
        assert_eq!(http.sent.len(), 3);
    }
}

#[test]
fn nonmatching_retryable_status_recovers_without_a_stale_diagnostic() {
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![
            (503, json!({"error":"busy"})),
            token("CANARY-access", json!(3600)),
            (403, json!({"detail":"CANARY-resource"})),
        ],
    );
    let (result, _) = run(
        &plan(custom(), GRANT_SECRETS),
        &mut http,
        &clock,
        &Limits::default(),
    );
    let error = result.err().unwrap();
    let d = error.source_http_diagnostic().unwrap();
    assert_eq!(
        (d.status, d.category, d.attempts),
        (Some(403), Category::ConfigError, 1)
    );
    assert!(!d.retry_exhausted);
    assert_clean(&format!(
        "{error} {error:?} {}",
        serde_json::to_string(&error).unwrap()
    ));
}

#[test]
fn empty_updater_alias_accepts_an_outer_classifier() {
    let mut auth = refresh_grant();
    auth["refresh_token_updater"] = json!({"refresh_token_config_path":["refresh_token"], "refresh_token_error_status_codes":[]});
    auth["refresh_token_error_status_codes"] = json!([400]);
    auth["refresh_token_error_key"] = json!("error");
    auth["refresh_token_error_values"] = json!(["invalid_grant"]);
    let (source, connection) = documents(auth, GRANT_SECRETS);
    assert!(compile(&source, &connection).is_ok());
}

#[test]
fn pending_deadline_and_response_cap_win_over_a_classified_body() {
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![(400, json!({"error":"invalid_grant","detail":"CANARY"}))],
    );
    http.elapsed_step = Limits::default().elapsed.as_secs();
    let (result, sink) = run(
        &plan(refresh_grant(), GRANT_SECRETS),
        &mut http,
        &clock,
        &Limits::default(),
    );
    let error = result.err().unwrap();
    assert_eq!(error.primary_error(), &ExecutionError::Deadline);
    assert_eq!(http.sent.len(), 1);
    assert!(sink.0.is_empty());
    assert_clean(&format!(
        "{error} {error:?} {}",
        serde_json::to_string(&error).unwrap()
    ));

    let (error, http, sink) = failure(
        refresh_grant(),
        vec![json_reply(
            400,
            json!({"error":"invalid_grant","pad":"CANARY".repeat(20_000)}),
        )],
        Limits::default(),
    );
    assert_eq!(error.primary_error(), &ExecutionError::Budget);
    assert_eq!(http.sent.len(), 1);
    assert!(sink.0.is_empty());
    assert_clean(&format!(
        "{error} {error:?} {}",
        serde_json::to_string(&error).unwrap()
    ));
}
