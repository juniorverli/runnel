use super::*;
use chrono::DateTime;
use serde_json::json;

#[test]
fn external_reads_respect_assignment_order_and_branch_scopes() {
    let body = EnginePart::parse("{% set response = response.wait %}{{ response }}", true).unwrap();
    assert!(body.reads_any(&["response"]));
    let external_first =
        EnginePart::parse("{{ last_page_size + 7 }}{% set last_page_size = 0 %}", true).unwrap();
    assert!(!external_first.reads_only(&["config", "response", "headers", "parameters"]));
    let branch = EnginePart::parse(
        "{% if config['enabled'] %}{% set response = 1 %}{% endif %}{{ response }}",
        true,
    )
    .unwrap();
    assert!(branch.reads_any(&["response"]));
    let local_first =
        EnginePart::parse("{% set last_page_size = 0 %}{{ last_page_size }}", true).unwrap();
    assert!(local_first.reads_only(&["config", "response", "headers", "parameters"]));
}

#[test]
fn response_predicate_analysis_respects_shadowing() {
    let local = EnginePart::parse_response_predicate(
        "{% set request_url = response.url %}{{ request_url }}",
    )
    .unwrap();
    assert!(local.reads_any(&["response"]));
    assert!(!local.reads_any(&["request_url"]));
    let external = EnginePart::parse_response_predicate(
        "{% set request_url = request_url ~ '/next' %}{{ request_url }}",
    )
    .unwrap();
    assert!(external.reads_any(&["request_url"]));
    let branch = EnginePart::parse_response_predicate(
        "{% if response.ok %}{% set request_url = 'local' %}{% endif %}{{ request_url }}",
    )
    .unwrap();
    assert!(branch.reads_any(&["request_url"]));
}

#[test]
fn bounded_backoff_charges_the_inputs_and_rejects_collection_amplification() {
    let config = Map::from_iter([("header".into(), json!("Retry-After"))]);
    let empty = Map::new();
    let body = json!({"wait": 7, "large": "x".repeat(4096)});
    let headers = json!({"retry-after":"3"});
    let parameters = json!({"fallback": 9});
    let null = Value::Null;
    let ctx = Context {
        config: &config,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now: DateTime::UNIX_EPOCH,
    };
    let page = Page {
        response: &body,
        headers: &headers,
        parameters: &parameters,
        last_record: &null,
        record: &null,
        last_page_size: 0,
        last_page_token_value: None,
        page_size: None,
    };
    let reads_response = super::super::Template::parse_response_backoff(
        "{% set a = response %}{% set b = response %}{{ response.wait }}",
    )
    .unwrap();
    assert!(matches!(
        reads_response.page_value_bounded(&ctx, &page, 1024),
        Err(ExecutionError::Budget)
    ));
    assert_eq!(
        reads_response
            .page_value_bounded(&ctx, &page, 1_000_000)
            .unwrap(),
        json!("7")
    );
    let header = super::super::Template::parse_response_backoff(
        "{% set h = headers %}{{ h.get(config.header, parameters.fallback) }}",
    )
    .unwrap();
    assert_eq!(
        header.page_value_bounded(&ctx, &page, 64 * 1024).unwrap(),
        json!("3")
    );
    for refused in [
        "{% set x = [response] %}{% set x = x + x %}{{ x }}",
        "{% for item in response %}{{ item }}{% endfor %}",
        "{{ response.message | regex_search('(.*)') }}",
    ] {
        assert!(
            super::super::Template::parse_response_backoff(refused).is_err(),
            "{refused}"
        );
    }
    let defaults =
        super::super::Template::parse_response_backoff("{{ response.get('absent', {}) == {} }}")
            .unwrap();
    assert_eq!(
        defaults.page_value_bounded(&ctx, &page, 1_000_000).unwrap(),
        json!(true)
    );
}

#[test]
fn page_headers_remain_case_insensitive_in_the_engine_context() {
    let template = EnginePart::parse("{{ headers[config['header']] }}", true).unwrap();
    let config = Map::from_iter([("header".into(), json!("RETRY-After"))]);
    let empty = Map::new();
    let null = Value::Null;
    let headers = json!({"retry-after": "7"});
    let context = Context {
        config: &config,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now: DateTime::UNIX_EPOCH,
    };
    let page = Page {
        response: &null,
        headers: &headers,
        last_record: &null,
        record: &null,
        last_page_size: 0,
        last_page_token_value: None,
        page_size: None,
        parameters: &null,
    };
    assert_eq!(
        template.evaluate(&context, Some(&page)).unwrap(),
        json!("7")
    );
}

#[test]
fn a_form_outside_the_set_is_the_unsupported_error_and_a_syntax_error_keeps_the_native_one() {
    assert_eq!(
        refused(ExecutionError::Template, Refusal::Unsupported),
        ExecutionError::TemplateUnsupported
    );
    assert_eq!(
        refused(ExecutionError::Template, Refusal::Invalid),
        ExecutionError::Template
    );
}
