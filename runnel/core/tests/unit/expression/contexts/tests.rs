use super::super::native_parity_tests::assert_matches_engine;
use super::*;
use chrono::DateTime;
use serde_json::{Map, json};

const INVALID_ID_OR_TIMESTAMP_RESPONSE: &str = "{{ response is not mapping or not request_url.endswith('/' ~ (response.get('id') | string)) or response.get('updated_at') is not string }}";
const INVALID_RECORDS_ARRAY_RESPONSE: &str = "{{ response is not mapping or response.get('records') is not sequence or response.get('records') is string or response.get('records') is mapping }}";

fn context(empty: &Map<String, Value>) -> Context<'_> {
    Context {
        config: empty,
        partition: empty,
        interval: empty,
        state: empty,
        now: DateTime::UNIX_EPOCH,
    }
}

fn page<'a>(response: &'a Value, headers: &'a Value, null: &'a Value) -> Page<'a> {
    Page {
        response,
        headers,
        last_record: null,
        record: null,
        last_page_size: 0,
        last_page_token_value: None,
        page_size: None,
        parameters: null,
    }
}

#[test]
fn response_shape_predicates_are_native() {
    for source in [
        INVALID_ID_OR_TIMESTAMP_RESPONSE,
        INVALID_RECORDS_ARRAY_RESPONSE,
    ] {
        let template = Template::parse_response_predicate(source).unwrap();
        assert!(!template.uses_engine(), "{source}");
        assert!(template.response_predicate_ok(), "{source}");
    }
}

#[test]
fn sequence_test_follows_jinja() {
    let (empty, null, headers) = (Map::new(), Value::Null, json!({}));
    let response = json!({});
    let ctx = context(&empty);
    let page = page(&response, &headers, &null);
    // A bare `{}` is not a native value (`dict_literal` refuses it), so a non-empty one stands in.
    for (source, expected) in [
        ("{{ 'x' is sequence }}", true),
        ("{{ [1] is sequence }}", true),
        ("{{ {'a': 1} is sequence }}", true),
        ("{{ 1 is sequence }}", false),
        ("{{ {'a': 1} is mapping }}", true),
        ("{{ [] is mapping }}", false),
    ] {
        assert_matches_engine(source, &ctx, &page, "", json!(expected));
    }
}

#[test]
fn defined_test_separates_absent_from_null() {
    let (empty, null, headers) = (Map::new(), Value::Null, json!({}));
    let ctx = context(&empty);
    for (source, response, expected) in [
        ("{{ response.a is defined }}", json!({"a": null}), true),
        ("{{ response.a is defined }}", json!({}), false),
        ("{{ response.get('a') is defined }}", json!({}), true),
        ("{{ response.a is not defined }}", json!({}), true),
    ] {
        assert_matches_engine(
            source,
            &ctx,
            &page(&response, &headers, &null),
            "",
            json!(expected),
        );
    }
}

#[test]
fn request_url_predicates_match_engine() {
    let (empty, null) = (Map::new(), Value::Null);
    let headers = json!({"content-type": "application/json"});
    let ctx = context(&empty);
    let url = "https://e.test/items/42";
    for (source, response, expected) in [
        ("{{ request_url.endswith('/42') }}", json!({}), true),
        (
            "{{ request_url.endswith('/' ~ (response.get('id') | string)) }}",
            json!({"id": 42}),
            true,
        ),
        (
            "{{ request_url.endswith('/' ~ (response.get('id') | string)) }}",
            json!({"id": 7}),
            false,
        ),
        (
            "{{ request_url == 'https://e.test/items/42' }}",
            json!({}),
            true,
        ),
        ("{{ '/items/' in request_url }}", json!({}), true),
        (
            "{{ request_url.endswith('/42') and response.error == 'missing' }}",
            json!({"error": "missing"}),
            true,
        ),
        (
            "{{ request_url.startswith('https://e.test') }}",
            json!({}),
            true,
        ),
        (
            "{{ request_url.endswith(response.suffix) }}",
            json!({"suffix": "/42"}),
            true,
        ),
    ] {
        assert_matches_engine(
            source,
            &ctx,
            &page(&response, &headers, &null),
            url,
            json!(expected),
        );
    }
    // A list or dict id is its JSON text under `string`, in both readings.
    let source = "{{ request_url.endswith('/' ~ (response.get('id') | string)) }}";
    let list_url = "https://e.test/items/[1]";
    assert_matches_engine(
        source,
        &ctx,
        &page(&json!({"id": [1]}), &headers, &null),
        list_url,
        json!(true),
    );
    assert_matches_engine(
        source,
        &ctx,
        &page(&json!({"id": {"a": 1}}), &headers, &null),
        url,
        json!(false),
    );
}

#[test]
fn request_url_stays_forbidden_outside_predicates() {
    let parsers: [fn(&str) -> Result<Template>; 4] = [
        Template::parse_page,
        Template::parse,
        Template::parse_record_value,
        Template::parse_record_filter,
    ];
    for parse in parsers {
        assert!(parse("{{ request_url }}").is_err());
    }
}

/// reddit-ads: `record['date'] is string and record['date'][:10] <= stream_slice['end_time']`.
/// The page grammar reads the whole condition, so the record-filter allow-list must name
/// the `is string` test and the `[:n]` head it produces.
#[test]
fn triage_reddit_ads_record_filter_string_test_and_head() {
    let source =
        "{{ record['date'] is string and record['date'][:10] <= stream_slice['end_time'] }}";
    let template = Template::parse_record_filter(source).unwrap();
    assert!(template.record_filter_condition_ok(), "{source}");
    let (config, state, null) = (Map::new(), Map::new(), Value::Null);
    let partition = Map::new();
    let interval = json!({"end_time": "2026-01-05"})
        .as_object()
        .unwrap()
        .clone();
    let ctx = Context {
        config: &config,
        partition: &partition,
        interval: &interval,
        state: &state,
        now: DateTime::UNIX_EPOCH,
    };
    for (date, expected) in [
        (json!("2026-01-05T23:59:59Z"), true),
        (json!("2026-01-06T00:00:00Z"), false),
        (json!(20260105), false),
    ] {
        let record = json!({ "date": date });
        let page = Page {
            response: &null,
            headers: &null,
            last_record: &null,
            record: &record,
            last_page_size: 0,
            last_page_token_value: None,
            page_size: None,
            parameters: &null,
        };
        assert_eq!(
            crate::expression::condition_holds(&template.page_value(&ctx, &page).unwrap()),
            expected,
            "{record}"
        );
    }
}
