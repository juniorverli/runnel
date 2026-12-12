use super::*;
use chrono::DateTime;
use serde_json::{Map, json};

#[test]
fn request_url_works_with_response_and_headers_without_changing_old_predicates() {
    let empty = Map::new();
    let null = Value::Null;
    let response = json!({"error": "missing"});
    let headers = json!({"content-type": "application/json"});
    let ctx = Context {
        config: &empty,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now: DateTime::UNIX_EPOCH,
    };
    let page = Page {
        response: &response,
        headers: &headers,
        last_record: &null,
        record: &null,
        last_page_size: 0,
        last_page_token_value: None,
        page_size: None,
        parameters: &null,
    };
    let url = "https://example.test/items/42";
    for text in [
        "{{ request_url.endswith('/42') and response.error == 'missing' }}",
        "{{ '/items/' in request_url and headers['Content-Type'] == 'application/json' }}",
        "{{ request_url == 'https://example.test/items/42' }}",
        "{{ response['error'] == 'missing' }}",
    ] {
        let template = Template::parse_response_predicate(text).unwrap();
        assert!(template.response_predicate_ok(), "{text}");
        assert_eq!(
            template.response_predicate_value(&ctx, &page, url).unwrap(),
            json!(true),
            "{text}"
        );
    }
    let old = "{{ response['error'] == 'missing' }}";
    assert_eq!(
        Template::parse_response_predicate(old).unwrap(),
        Template::parse_page(old).unwrap()
    );
    assert!(
        Template::parse_response_predicate("{{ request_url.endswith('/42') and response.error }}")
            .unwrap()
            .may_read_response()
    );
    assert!(
        !Template::parse_response_predicate("{{ request_url.endswith('/42') }}")
            .unwrap()
            .may_read_response()
    );
}

#[test]
fn request_url_is_isolated_and_other_external_reads_remain_forbidden() {
    assert!(Template::parse_page("{{ request_url }}").is_err());
    assert!(Template::parse("{{ request_url }}").is_err());
    for text in [
        "{{ request_url == config['key'] }}",
        "{{ request_url == stream_state['key'] }}",
        "{{ request_url == record['key'] }}",
        "{{ request_url == parameters['key'] }}",
    ] {
        let allowed = Template::parse_response_predicate(text)
            .is_ok_and(|template| template.response_predicate_ok());
        assert!(!allowed, "{text}");
    }
}
