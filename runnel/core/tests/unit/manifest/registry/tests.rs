use super::inert_stray_field;
use serde_json::{Map, json};
use std::collections::BTreeSet;

/// reddit-ads keeps `report_schema_properties: {date: {type: string, format: date}, ...}`
/// among its definitions: JSON Schema property fragments that a schema `$ref`s. A scalar
/// JSON Schema type name is data there, as `type: object` already is; a template inside it
/// is still audited, and the same shape outside the definitions is still refused.
#[test]
fn triage_reddit_ads_json_schema_property_fragments_in_definitions() {
    let (config, secrets) = (Map::new(), BTreeSet::new());
    let audit = |value: serde_json::Value, path: &str| {
        crate::manifest::audit(&value, path, &config, &secrets)
    };
    let fragments = json!({
        "date": {"type": "string", "format": "date"},
        "clicks": {"type": "integer"},
        "cpc": {"type": ["number", "null"]},
    });
    assert!(audit(fragments.clone(), "/definitions/report_schema_properties").is_ok());
    assert!(audit(fragments, "/streams/0/report_schema_properties").is_err());
    let executable = json!({"date": {"type": "string", "title": "{{ config['absent'] }}"}});
    assert!(audit(executable, "/definitions/report_schema_properties").is_err());
}

/// apify-dataset writes `request_options_provider: {request_headers: {User-Agent: Airbyte}}` on
/// its `HttpRequester`. The CDK's requester has no such field in the manifest (the Python
/// dataclass has one that the factory never fills), so it sends no such header. A plain
/// literal is dropped; a template in it is still audited.
#[test]
fn a_request_options_provider_written_on_a_requester_is_inert_as_a_plain_literal() {
    let (config, secrets) = (Map::new(), BTreeSet::new());
    let requester = |provider: serde_json::Value| {
        json!({"type":"HttpRequester","url_base":"https://api.example.invalid/",
            "http_method":"GET","request_options_provider": provider})
    };
    let plain = requester(json!({"request_headers": {"User-Agent": "Airbyte"}}));
    assert!(crate::manifest::audit(&plain, "/definitions/requester", &config, &secrets).is_ok());
    for refused in [
        requester(json!({"request_headers": {"X-Tenant": "{{ config['tenant'] }}"}})),
        requester(json!("{{ config['x'] }}")),
    ] {
        assert!(
            crate::manifest::audit(&refused, "/definitions/requester", &config, &secrets).is_err(),
            "{refused}"
        );
    }
}

/// A matcher whose `url_base` holds a template (such as `"{{ config['subdomain'] }}"`) is read by
/// the CDK as text and never as a template, so it is no executable field: the audit leaves it to
/// the budget's own check (see `execution::budget`), which reads it as a matcher that matches nothing.
#[test]
fn an_api_budget_matcher_is_text_to_the_audit() {
    let (config, secrets) = (Map::new(), BTreeSet::new());
    let budget = |matcher: serde_json::Value| {
        json!({"type":"HTTPAPIBudget","policies":[{"type":"MovingWindowCallRatePolicy",
            "rates":[{"limit":10,"interval":"PT1M"}],"matchers":[matcher]}]})
    };
    let audit =
        |value: serde_json::Value| crate::manifest::audit(&value, "/api_budget", &config, &secrets);
    assert!(
        audit(budget(
            json!({"method":"GET","url_base":"{{ config['subdomain'] }}","url_path_pattern":".*"})
        ))
        .is_ok()
    );
    // The rate is still an executable template the audit reads.
    let mut rate = budget(json!({"method":"GET"}));
    rate["policies"][0]["rates"][0]["limit"] = json!("{{ SECRET_canary_function() }}");
    assert!(audit(rate).is_err());
}

#[test]
fn a_paginator_strategy_pasted_into_another_component_is_inert_only_when_it_is_one() {
    let strategy = json!({"type":"CursorPagination","cursor_value":"{{ response.next }}"});
    assert!(inert_stray_field("pagination_strategy", &strategy));
    assert!(inert_stray_field(
        "pagination_strategy",
        &json!({"type":"PageIncrement","page_size":10})
    ));
    for refused in [
        json!({"type":"CustomPaginationStrategy","class_name":"x.Y"}),
        json!({"cursor_value":"{{ response.next }}"}),
        json!("CursorPagination"),
        json!(null),
    ] {
        assert!(
            !inert_stray_field("pagination_strategy", &refused),
            "{refused}"
        );
    }
}
