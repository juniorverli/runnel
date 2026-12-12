//! The URL given to response predicates is local to one response and never diagnostic data.
use super::super::{predicate_request_url, resolve_response, rules};
use crate::execution::{HttpResponse, SourceHttpAction};
use serde_json::{Map, json};
use std::collections::BTreeMap;

fn response(status: u16, body: &[u8]) -> HttpResponse {
    HttpResponse {
        status,
        headers: BTreeMap::from([("x-reason".into(), "gone".into())]),
        body: body.to_vec(),
    }
}

#[test]
fn request_url_sanitization_keeps_the_normalized_path_and_drops_sensitive_parts() {
    for (input, expected) in [
        (
            "https://user:pass@EXAMPLE.invalid:443/a%2Fb/items?token=CANARY#fragment",
            "https://example.invalid/a%2Fb/items",
        ),
        (
            "https://EXAMPLE.invalid:8443?secret=CANARY",
            "https://example.invalid:8443/",
        ),
        (
            "https://[::1]:444/a/../items?x=y",
            "https://[::1]:444/items",
        ),
        ("not a url", ""),
        ("", ""),
    ] {
        assert_eq!(predicate_request_url(input), expected);
    }
}

#[test]
fn url_predicates_use_the_sanitized_sent_url_with_status_or_and_filter_order() {
    let handler = json!({"type":"DefaultErrorHandler", "response_filters":[
        {"type":"HttpResponseFilter", "http_codes":[418], "predicate":"{{ request_url.endswith('/items') and response.get('reason') == 'gone' and headers['x-reason'] == 'gone' }}", "action":"IGNORE"},
        {"type":"HttpResponseFilter", "predicate":"{{ request_url.endswith('/items') }}", "action":"RETRY"}
    ]});
    let compiled = rules(&handler, &Map::new(), &|_| false).unwrap();
    let body = br#"{"reason":"gone"}"#;
    let resolved = |status, url| {
        resolve_response(&compiled, &response(status, body), url)
            .unwrap()
            .action
    };
    assert_eq!(
        resolved(404, "https://example.invalid/items?api_key=CANARY"),
        SourceHttpAction::Ignore
    );
    assert_eq!(
        resolved(404, "https://example.invalid/elsewhere?path=/items"),
        SourceHttpAction::Fail
    );
    assert_eq!(
        resolved(418, "https://example.invalid/elsewhere"),
        SourceHttpAction::Ignore
    );
    assert_eq!(
        resolved(404, "https://example.invalid/items/"),
        SourceHttpAction::Fail
    );
    let other_body = response(404, br#"{"reason":"other"}"#);
    assert_eq!(
        resolve_response(
            &compiled,
            &other_body,
            "https://example.invalid/items?secret=CANARY"
        )
        .unwrap()
        .action,
        SourceHttpAction::Retry
    );
}

#[test]
fn url_only_predicate_is_independent_of_an_unrepresentable_response_number() {
    let handler = json!({"type":"DefaultErrorHandler", "response_filters":[
        {"type":"HttpResponseFilter", "predicate":"{{ request_url.endswith('/items') }}", "action":"IGNORE"}
    ]});
    let compiled = rules(&handler, &Map::new(), &|_| false).unwrap();
    let response = response(404, br#"{"n":184467440737095516160000000000000000000000000000000000000000000000000000000000000}"#);
    let result = resolve_response(
        &compiled,
        &response,
        "https://example.invalid/items?secret=CANARY",
    )
    .unwrap();
    assert_eq!(result.action, SourceHttpAction::Ignore);
    let diagnostic = result.diagnostic(Some(404), 1);
    assert!(!format!("{diagnostic:?}").contains("CANARY"));
}

#[test]
fn redirect_predicate_reads_sent_url_not_location_and_diagnostic_stays_safe() {
    let handler = json!({"type":"DefaultErrorHandler", "response_filters":[
        {"type":"HttpResponseFilter", "predicate":"{{ request_url.endswith('/original-CANARY') }}", "action":"RETRY"},
        {"type":"HttpResponseFilter", "predicate":"{{ request_url.endswith('/redirect-CANARY') }}", "action":"IGNORE"}
    ]});
    let compiled = rules(&handler, &Map::new(), &|_| false).unwrap();
    let mut response = response(302, b"{}");
    response.headers.insert(
        "location".into(),
        "https://redirect.invalid/redirect-CANARY?token=query-CANARY".into(),
    );
    let result = resolve_response(
        &compiled,
        &response,
        "https://original.invalid/original-CANARY?token=original-query-CANARY",
    )
    .unwrap();
    assert_eq!(result.action, SourceHttpAction::Retry);
    let diagnostic = format!("{:?}", result.diagnostic(Some(302), 1));
    assert!(!diagnostic.contains("CANARY"));
    assert!(!diagnostic.contains("invalid"));
}

#[test]
fn mixed_url_and_response_predicates_retain_jinja_integer_bound() {
    let handler = |predicate| {
        json!({"type":"DefaultErrorHandler", "response_filters":[
            {"type":"HttpResponseFilter", "predicate":predicate, "action":"IGNORE"}
        ]})
    };
    let mixed = rules(
        &handler("{{ request_url.endswith('/items') and response['reason'] == 'gone' }}"),
        &Map::new(),
        &|_| false,
    )
    .unwrap();
    let legacy = rules(
        &handler("{{ response['reason'] == 'gone' }}"),
        &Map::new(),
        &|_| false,
    )
    .unwrap();
    let normal = response(404, br#"{"reason":"gone","id":42}"#);
    let large = response(404, br#"{"reason":"gone","id":18446744073709551615}"#);
    let url = "https://example.invalid/items";
    assert_eq!(
        resolve_response(&mixed, &normal, url).unwrap().action,
        SourceHttpAction::Ignore
    );
    // The mixed predicate reads natively, so the large integer is read as Python reads it and the
    // predicate holds, as the legacy response-only predicate below does.
    assert!(
        !crate::expression::Template::parse_response_predicate(
            "{{ request_url.endswith('/items') and response['reason'] == 'gone' }}"
        )
        .unwrap()
        .uses_engine()
    );
    assert_eq!(
        resolve_response(&mixed, &large, url).unwrap().action,
        SourceHttpAction::Ignore
    );
    // A predicate the native grammar does not read (`zfill`) still takes the engine, whose
    // JSON conversion accepts only signed i64s, so the same large integer fails the predicate.
    let interpreted = rules(
        &handler(
            "{{ request_url.endswith('/items') and response['reason'] == 'gone' or 'a'.zfill(5) == '' }}",
        ),
        &Map::new(),
        &|_| false,
    )
    .unwrap();
    assert_eq!(
        resolve_response(&interpreted, &large, url).unwrap().action,
        SourceHttpAction::Fail
    );
    // The existing response-only expression uses the legacy evaluator and still matches.
    assert_eq!(
        resolve_response(&legacy, &large, url).unwrap().action,
        SourceHttpAction::Ignore
    );
}
