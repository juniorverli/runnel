//! Native grammar forms checked against the engine. Each case states its expected value, so a
//! native result and an engine result that agree with each other but not with Jinja still fail.
use super::engine_part::EnginePart;
use super::{Context, Page, Template};
use chrono::{DateTime, Utc};
use serde_json::{Map, Value, json};

/// The run clock of the request-side tests: 2026-09-27 12:34:56.123456 UTC.
fn run_clock() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-09-27T12:34:56.123456Z")
        .unwrap()
        .with_timezone(&Utc)
}

/// The native value and the engine's value of one request template at one run clock and one
/// partition. `Err` is a refusal.
fn request_values(
    source: &str,
    config: &Value,
    partition: &Value,
    now: DateTime<Utc>,
) -> (Result<Value, ()>, Result<Value, ()>) {
    let config = config_map(config);
    let partition = config_map(partition);
    let empty = Map::new();
    let ctx = Context {
        config: &config,
        partition: &partition,
        interval: &empty,
        state: &empty,
        now,
    };
    let native = Template::parse(source).unwrap().value(&ctx).map_err(|_| ());
    let interpreted = EnginePart::parse(source, false)
        .unwrap()
        .evaluate(&ctx, None)
        .map_err(|_| ());
    (native, interpreted)
}

/// A request template that reads natively, whose native value and engine value are both
/// `expected`.
fn assert_request_value(
    source: &str,
    config: &Value,
    partition: &Value,
    now: DateTime<Utc>,
    expected: Value,
) {
    assert!(
        !Template::parse(source).unwrap().uses_engine(),
        "{source} must read natively"
    );
    let (native, interpreted) = request_values(source, config, partition, now);
    assert_eq!(native, Ok(expected.clone()), "native {source}");
    assert_eq!(interpreted, Ok(expected), "engine {source}");
}

/// A request template that reads natively, and whose native reading either refuses or gives the
/// engine's value. A refusal is the fail-closed answer where the two could differ.
fn assert_request_refused_or_matches(
    source: &str,
    config: &Value,
    partition: &Value,
    now: DateTime<Utc>,
) {
    assert!(
        !Template::parse(source).unwrap().uses_engine(),
        "{source} must read natively"
    );
    let (native, interpreted) = request_values(source, config, partition, now);
    if let Ok(value) = native {
        assert_eq!(
            Ok(value),
            interpreted,
            "native {source} must match the engine"
        );
    }
}

/// A template the native grammar does not take: the engine reads it, or its own parse refuses
/// it (an unknown name, a wrong argument count), which is no native reading either.
fn assert_not_native(source: &str) {
    assert!(
        Template::parse(source).map_or(true, |template| template.uses_engine()),
        "{source} must not read natively"
    );
}

/// A record value template over one record: the native value and the engine's are `expected`.
fn assert_record_value(source: &str, record: &Value, expected: Value) {
    let config = Map::new();
    let empty = Map::new();
    let ctx = context(&config, &empty);
    let none = Value::Null;
    let page = Page {
        response: &none,
        headers: &none,
        last_record: &none,
        record,
        last_page_size: 0,
        last_page_token_value: None,
        page_size: None,
        parameters: &none,
    };
    let native = Template::parse_record_value(source).unwrap();
    assert!(!native.uses_engine(), "{source} must read natively");
    assert_eq!(
        native.record_value(&ctx, &page).unwrap(),
        expected,
        "native {source}"
    );
    let interpreted = EnginePart::parse(source, true).unwrap();
    assert_eq!(
        interpreted.evaluate(&ctx, Some(&page)).unwrap(),
        expected,
        "engine {source}"
    );
}

/// Asserts that a response predicate reads natively, that its native value is `expected`, and that
/// the engine gives the same value. `expected` is what Jinja gives, so both readings are held
/// to the same value;
pub(super) fn assert_matches_engine(
    source: &str,
    ctx: &Context<'_>,
    page: &Page<'_>,
    request_url: &str,
    expected: Value,
) {
    let native = Template::parse_response_predicate(source).unwrap();
    assert!(!native.uses_engine(), "{source} must stay native");
    assert_eq!(
        native
            .response_predicate_value(ctx, page, request_url)
            .unwrap(),
        expected,
        "native {source}"
    );
    let interpreted = EnginePart::parse_response_predicate(source).unwrap();
    assert_eq!(
        interpreted
            .evaluate_response_predicate(ctx, page, request_url)
            .unwrap(),
        expected,
        "engine {source}"
    );
}

fn config_map(config: &Value) -> Map<String, Value> {
    config.as_object().cloned().unwrap_or_default()
}

/// The value the native grammar gives a request template.
fn native_value(source: &str, config: &Value) -> Value {
    let config = config_map(config);
    let empty = Map::new();
    let context = Context {
        config: &config,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now: DateTime::UNIX_EPOCH,
    };
    Template::parse(source).unwrap().value(&context).unwrap()
}

/// The value the engine gives the same request template.
fn engine_value(source: &str, config: &Value) -> Value {
    let config = config_map(config);
    let empty = Map::new();
    let context = Context {
        config: &config,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now: DateTime::UNIX_EPOCH,
    };
    EnginePart::parse(source, false)
        .unwrap()
        .evaluate(&context, None)
        .unwrap()
}

#[test]
fn conditional_streams_none_tests_are_native_and_match_jinja() {
    let set = json!({"start_date": "2024-01-01T00:00:00Z"});
    let unset = json!({});
    let null = json!({"start_date": null});
    let flag = json!({"start_date": "2024-01-01T00:00:00Z", "vehicle_details_incremental": true});
    let flag_unset = json!({"vehicle_details_incremental": true});
    let flag_null = json!({"vehicle_details_incremental": true, "start_date": null});
    let flag_off = json!({"vehicle_details_incremental": false, "start_date": null});
    // (template, configuration, the value Jinja gives)
    let cases = [
        // `config.get('start_date') == None` (`ConditionalStreams`), set / unset / null.
        ("{{ config.get('start_date') == None }}", &set, false),
        ("{{ config.get('start_date') == None }}", &unset, true),
        ("{{ config.get('start_date') == None }}", &null, true),
        // `config.get('start_date') != None`, set / unset / null.
        ("{{ config.get('start_date') != None }}", &set, true),
        ("{{ config.get('start_date') != None }}", &unset, false),
        ("{{ config.get('start_date') != None }}", &null, false),
        // `not config.get('vehicle_details_incremental', false) or start_date == None`.
        (
            "{{ not config.get('vehicle_details_incremental', false) or config.get('start_date') == None }}",
            &set,
            true,
        ),
        (
            "{{ not config.get('vehicle_details_incremental', false) or config.get('start_date') == None }}",
            &flag,
            false,
        ),
        (
            "{{ not config.get('vehicle_details_incremental', false) or config.get('start_date') == None }}",
            &flag_unset,
            true,
        ),
        (
            "{{ not config.get('vehicle_details_incremental', false) or config.get('start_date') == None }}",
            &flag_null,
            true,
        ),
        // `config.get('vehicle_details_incremental', false) and start_date != None`.
        (
            "{{ config.get('vehicle_details_incremental', false) and config.get('start_date') != None }}",
            &flag,
            true,
        ),
        (
            "{{ config.get('vehicle_details_incremental', false) and config.get('start_date') != None }}",
            &flag_null,
            false,
        ),
        (
            "{{ config.get('vehicle_details_incremental', false) and config.get('start_date') != None }}",
            &flag_off,
            false,
        ),
        (
            "{{ config.get('vehicle_details_incremental', false) and config.get('start_date') != None }}",
            &set,
            false,
        ),
        // `None` on the left, and `none` spelled in lowercase.
        ("{{ None == config.get('start_date') }}", &unset, true),
        ("{{ none != config.get('start_date') }}", &set, true),
    ];
    for (source, config, expected) in cases {
        let template = Template::parse(source).unwrap();
        assert!(!template.uses_engine(), "{source} must stay native");
        assert_eq!(
            native_value(source, config),
            json!(expected),
            "native {source} with {config}"
        );
        assert_eq!(
            engine_value(source, config),
            json!(expected),
            "engine {source} with {config}"
        );
    }
}

#[test]
fn a_none_comparison_keeps_the_config_key_it_reads_for_the_secret_checks() {
    let template = Template::parse("{{ config.get('start_date') == None }}").unwrap();
    assert_eq!(template.config_keys(), vec!["start_date".to_owned()]);
    let nested = Template::parse(
        "{{ not config.get('vehicle_details_incremental', false) or config.get('start_date') == None }}",
    )
    .unwrap();
    assert_eq!(
        nested.config_keys(),
        vec![
            "vehicle_details_incremental".to_owned(),
            "start_date".to_owned()
        ]
    );
    // Fail closed: a secret read beside `== None` is not a plain read, so the caller refuses it.
    let refs = crate::execution::SecretRefs::from_reference_set(
        &["start_date".to_owned()].into_iter().collect(),
    );
    assert!(template.plain_secret_reads(&refs).is_none());
}

#[test]
fn a_bracket_read_beside_none_goes_to_the_engine_as_jinja_reads_it() {
    // Jinja gives Undefined for an absent bracket read, and Undefined is not None.
    for source in [
        "{{ config['start_date'] == None }}",
        "{{ None != config['start_date'] }}",
    ] {
        let template = Template::parse(source).unwrap();
        assert!(template.uses_engine(), "{source} must not be native");
        assert_eq!(
            engine_value(source, &json!({})),
            json!(source.contains("!="))
        );
        assert_eq!(
            engine_value(source, &json!({"start_date": null})),
            json!(source.contains("=="))
        );
    }
}

#[test]
fn a_bare_none_is_not_a_native_request_value() {
    // A bare `None` renders as Jinja's text `None`, which the native grammar does not do.
    assert!(Template::parse("{{ None }}").unwrap().uses_engine());
    assert!(
        Template::parse("{{ config.get('a', 1) == None or None }}")
            .unwrap()
            .uses_engine()
    );
}

fn page<'a>(response: &'a Value, headers: &'a Value, parameters: &'a Value) -> Page<'a> {
    Page {
        response,
        headers,
        last_record: &Value::Null,
        record: &Value::Null,
        last_page_size: 0,
        last_page_token_value: None,
        page_size: None,
        parameters,
    }
}

fn context<'a>(config: &'a Map<String, Value>, empty: &'a Map<String, Value>) -> Context<'a> {
    Context {
        config,
        partition: empty,
        interval: empty,
        state: empty,
        now: DateTime::UNIX_EPOCH,
    }
}

/// One field template over one page: the native value and the engine value must both be
/// `expected`, and the template must read natively.
fn assert_field_matches(
    parse: fn(&str) -> Result<Template, crate::execution::ExecutionError>,
    source: &str,
    config: Value,
    inputs: (&Value, &Value, &Value),
    expected: Value,
) {
    let config = config_map(&config);
    let empty = Map::new();
    let ctx = context(&config, &empty);
    let page = page(inputs.0, inputs.1, inputs.2);
    let native = parse(source).unwrap();
    assert!(!native.uses_engine(), "{source} must read natively");
    assert_eq!(
        native.page_value_bounded(&ctx, &page, 1 << 20).unwrap(),
        expected,
        "native {source}"
    );
    let interpreted = EnginePart::parse(source, true).unwrap();
    assert_eq!(
        interpreted.evaluate_bounded(&ctx, &page, 1 << 20).unwrap(),
        expected,
        "engine {source}"
    );
}

#[test]
fn response_wait_templates_read_natively_and_match_jinja() {
    let none = json!({});
    for (response, headers, expected) in [
        (json!({"wait": 2.25}), json!({}), json!(2.25)),
        (json!({"wait": "3"}), json!({}), json!("3")),
        (json!({}), json!({}), Value::Null),
    ] {
        assert_field_matches(
            Template::parse_response_backoff,
            "{{ response.wait }}",
            json!({}),
            (&response, &headers, &none),
            expected,
        );
    }
    // The engine reads a header case-insensitively: a stored `Retry-After` answers the lower-case read.
    assert_field_matches(
        Template::parse_response_backoff,
        "{{ headers['retry-after'] }}",
        json!({}),
        (&none, &json!({"Retry-After": "4"}), &none),
        json!("4"),
    );
    assert_field_matches(
        Template::parse_response_backoff,
        "{{ headers.get('retry-after', '20') }}",
        json!({}),
        (&none, &json!({}), &none),
        json!("20"),
    );
    // A header name the template spells in upper case stays with the engine.
    assert!(
        Template::parse_response_backoff("{{ headers.get('Wait', '20') }}")
            .unwrap()
            .uses_engine()
    );
    // Arithmetic is not a native form yet.
    assert!(
        Template::parse_backoff_limit("{{ config.cap + parameters.extra }}")
            .unwrap()
            .uses_engine()
    );
}

#[test]
fn a_native_response_wait_refuses_an_integer_outside_the_signed_range_as_the_engine_does() {
    let none = json!({});
    let wide = crate::parse_strict_json(br#"{"wait":2,"id":9223372036854775808}"#).unwrap();
    let config = Map::new();
    let empty = Map::new();
    let ctx = context(&config, &empty);
    let page = page(&wide, &none, &none);
    let source = "{{ response.wait }}";
    let native = Template::parse_response_backoff(source).unwrap();
    assert!(!native.uses_engine());
    assert!(native.page_value_bounded(&ctx, &page, 1 << 20).is_err());
    assert!(
        EnginePart::parse(source, true)
            .unwrap()
            .evaluate_bounded(&ctx, &page, 1 << 20)
            .is_err()
    );
}

#[test]
fn sync_token_completion_templates_read_natively_and_match_jinja() {
    let none = json!({});
    for (response, expected) in [
        (json!({"done": true}), json!(true)),
        (json!({"done": false}), json!(false)),
        (json!({}), json!(false)),
    ] {
        assert_field_matches(
            Template::parse_sync_token_completion,
            "{{ response.get('done', false) }}",
            json!({}),
            (&response, &none, &none),
            expected,
        );
    }
    let source =
        "{{ config.enabled and response.done and headers['x-complete'] == parameters.expected }}";
    for (config, done, header, expected) in [
        (json!({"enabled": true}), true, "yes", true),
        (json!({"enabled": true}), true, "no", false),
        (json!({"enabled": true}), false, "yes", false),
        (json!({"enabled": false}), true, "yes", false),
    ] {
        assert_field_matches(
            Template::parse_sync_token_completion,
            source,
            config,
            (
                &json!({"done": done}),
                &json!({"x-complete": header}),
                &json!({"expected": "yes"}),
            ),
            json!(expected),
        );
    }
}

#[test]
fn sync_token_scalars_read_natively_render_as_jinja_does_and_name_their_config_keys() {
    let none = json!({});
    for (source, config, parameters, expected) in [
        (
            "{{ config.initial }}",
            json!({"initial": "abc"}),
            json!({}),
            "abc",
        ),
        (
            "{{ config.initial }}",
            json!({"initial": 7}),
            json!({}),
            "7",
        ),
        (
            "{{ config.envelope }}",
            json!({"envelope": true}),
            json!({}),
            "True",
        ),
        (
            "prefix-{{ parameters.inherited }}",
            json!({}),
            json!({"inherited": "x"}),
            "prefix-x",
        ),
    ] {
        let config = config_map(&config);
        let empty = Map::new();
        let ctx = context(&config, &empty);
        let page = page(&none, &none, &parameters);
        let native = Template::parse_sync_token_config(source).unwrap();
        assert!(!native.uses_engine(), "{source}");
        assert_eq!(
            native.sync_token_render(&ctx, &page).unwrap(),
            expected,
            "native {source}"
        );
        let interpreted = EnginePart::parse(source, true).unwrap();
        assert_eq!(
            interpreted.render(&ctx, Some(&page)).unwrap(),
            expected,
            "engine {source}"
        );
    }
    let native = Template::parse_sync_token_config("{{ config.initial }}").unwrap();
    assert_eq!(native.config_keys(), ["initial"]);
    assert!(native.sync_token_reads_secret(&|key| key == "initial"));
    assert!(!native.sync_token_reads_secret(&|key| key == "other"));
}

#[test]
fn a_native_bounded_evaluation_refuses_an_oversized_result() {
    let none = json!({});
    let large = json!({"large": "x".repeat(4096)});
    let config = Map::new();
    let empty = Map::new();
    let ctx = context(&config, &empty);
    let page = page(&large, &none, &none);
    let template = Template::parse_response_backoff("{{ response.large }}").unwrap();
    assert!(!template.uses_engine());
    assert!(matches!(
        template.page_value_bounded(&ctx, &page, 1024),
        Err(crate::execution::ExecutionError::Budget)
    ));
    assert_eq!(
        template.page_value_bounded(&ctx, &page, 1_000_000).unwrap(),
        json!("x".repeat(4096))
    );
}

#[test]
fn free_formats_match_engine() {
    let none = json!({});
    let config = json!({"d": "2024-02-29T10:00:00Z"});
    let now = run_clock();
    for (source, expected) in [
        ("{{ now_utc().strftime('%Y%m%d') }}", "20260927"),
        (
            "{{ now_utc().strftime('%d/%m/%Y %H:%M') }}",
            "27/09/2026 12:34",
        ),
        ("{{ now_utc().strftime('%H:%M:%S.%f') }}", "12:34:56.123456"),
        ("{{ format_datetime(config['d'], '%Y%m%d') }}", "20240229"),
        (
            "{{ format_datetime(config['d'], '%d/%m/%Y %H:%M') }}",
            "29/02/2024 10:00",
        ),
    ] {
        assert_request_value(source, &config, &none, now, json!(expected));
    }
    // `%ms` and `%Z` are the CDK's and chrono's own readings: the engine keeps them.
    for source in [
        "{{ now_utc().strftime('%ms') }}",
        "{{ now_utc().strftime('%Z') }}",
        "{{ format_datetime(config['d'], '%s_as_float') }}",
    ] {
        assert_not_native(source);
    }
}

#[test]
fn day_delta_matches_engine() {
    let none = json!({});
    let now = run_clock();
    for (source, expected) in [
        ("{{ day_delta(-1, format='%Y-%m-%d') }}", "2026-09-26"),
        ("{{ day_delta(0) }}", "2026-09-27T12:34:56.123456+0000"),
        ("{{ day_delta(-364, \"%Y-%m-%d\") }}", "2025-09-28"),
        ("{{ day_delta(-1, '%d/%m/%Y %H:%M') }}", "26/09/2026 12:34"),
        ("{{ day_delta(1, format=\"%Y%m%d\") }}", "20260928"),
    ] {
        assert_request_value(source, &json!({}), &none, now, json!(expected));
    }
    // A variable day count, a sum, a format the CDK reads by its own codes, and a day count past
    // 36500 stay with the engine.
    for source in [
        "{{ day_delta(x) }}",
        "{{ day_delta(1 + 1) }}",
        "{{ day_delta(-1, '%ms') }}",
        "{{ day_delta(-1, '%Z') }}",
        "{{ day_delta(-36501) }}",
    ] {
        assert_not_native(source);
    }
    assert!(
        Template::parse("{{ day_delta(-1) }}")
            .unwrap()
            .reads_clock()
    );
}

#[test]
fn int_float_match_engine() {
    let none = json!({});
    let now = run_clock();
    let config = json!({"v": " 42 ", "n": 3, "flag": true});
    for (source, expected) in [
        ("{{ '12' | int }}", json!(12)),
        ("{{ '1_0' | int }}", json!(10)),
        ("{{ 'abc' | int }}", json!(0)),
        ("{{ 2.7 | int }}", json!(2)),
        ("{{ '-3.9' | int }}", json!(-3)),
        ("{{ 'nan' | int }}", json!(0)),
        ("{{ config['v'] | int }}", json!(42)),
        ("{{ config['n'] | float }}", json!(3.0)),
        ("{{ config['flag'] | int }}", json!(1)),
        ("{{ true | float }}", json!(1.0)),
        ("{{ '1e3' | float }}", json!(1000.0)),
        ("{{ 'x' | float }}", json!(0.0)),
    ] {
        assert_request_value(source, &config, &none, now, expected);
    }
    // A list, an infinite text and a non-ASCII digit: the engine gives its value or a refusal,
    // and the native reading must refuse or give the same.
    for source in [
        "{{ [1] | int }}",
        "{{ 'inf' | float }}",
        "{{ '\u{663}' | int }}",
    ] {
        assert_request_refused_or_matches(source, &config, &none, now);
    }
    // An integer beyond the signed 64-bit range is refused natively.
    assert_request_refused_or_matches(
        "{{ config['big'] | int }}",
        &json!({"big": 9223372036854775808u64}),
        &none,
        now,
    );
    // A default, a base and a regex-less neighbour stay with the engine.
    assert_not_native("{{ 'ff' | int(base=16) }}");
    assert_not_native("{{ 'x' | int(5) }}");
    assert_not_native("{{ 'x' | float(1.5) }}");
}

/// A page field with a filter: the bounded reading is the native one (the engine's bounded
/// evaluator takes no filter), and the engine's unbounded reading must give the same value.
fn assert_page_filter_matches(source: &str, response: &Value, expected: Value) {
    let none = json!({});
    let config = Map::new();
    let empty = Map::new();
    let ctx = context(&config, &empty);
    let page = page(response, &none, &none);
    let native = Template::parse_page(source).unwrap();
    assert!(!native.uses_engine(), "{source} must read natively");
    assert_eq!(
        native.page_value_bounded(&ctx, &page, 1 << 20).unwrap(),
        expected,
        "native {source}"
    );
    let interpreted = EnginePart::parse(source, true).unwrap();
    assert_eq!(
        interpreted.evaluate(&ctx, Some(&page)).unwrap(),
        expected,
        "engine {source}"
    );
}

#[test]
fn regex_search_matches_engine() {
    // The page field and the record value are the contexts a regular-expression filter is native in.
    let none = json!({});
    for (response, expected) in [
        (json!({"next": "https://x/api?page=42&x=1"}), json!("42")),
        (json!({"next": "https://x/api"}), json!("")),
    ] {
        assert_page_filter_matches(
            "{{ response.next | regex_search('page=(\\d+)') }}",
            &response,
            expected,
        );
    }
    assert_record_value(
        "{{ record['uri'] | regex_search(\"\\/([a-zA-Z0-9-]*)$\") }}",
        &json!({"uri": "/a/b/c-d"}),
        json!("c-d"),
    );
    // A number is not text: the native reading refuses, as the engine does.
    let number = json!({"next": 5});
    let template = Template::parse_page("{{ response.next | regex_search('(\\d)') }}").unwrap();
    assert!(!template.uses_engine());
    let config = Map::new();
    let empty = Map::new();
    let ctx = context(&config, &empty);
    let page = page(&number, &none, &none);
    assert!(template.page_value_bounded(&ctx, &page, 1 << 20).is_err());
    // A bounded backoff field refuses a regular-expression filter, as the engine does.
    assert!(
        Template::parse_response_backoff("{{ response.next | regex_search('(\\d)') }}").is_err()
    );
    // A lookahead and a word-boundary escape (Python reads `\b` as a backspace) stay with the
    // engine.
    for source in [
        "{{ response.next | regex_search('page=(?=\\d)(\\d+)') }}",
        "{{ response.next | regex_search('\\bpage') }}",
    ] {
        assert!(
            Template::parse_page(source).map_or(true, |template| template.uses_engine()),
            "{source}"
        );
    }
}

#[test]
fn join_method_matches_engine() {
    let now = run_clock();
    let none = json!({});
    for (config, expected) in [
        (json!({"in": ["a", "b", "c"]}), json!("a,b,c")),
        (json!({"in": []}), json!("")),
        (json!({"in": ["only"]}), json!("only")),
    ] {
        assert_request_value(
            "{{ ','.join(config['in']) }}",
            &config,
            &none,
            now,
            expected,
        );
    }
    assert_request_value(
        "{{ ' - '.join(config['in']) }}",
        &json!({"in": ["a", "b"]}),
        &none,
        now,
        json!("a - b"),
    );
    assert_request_value(
        "{{ ','.join(config.get('symbols', [])) }}",
        &json!({"symbols": ["x", "y"]}),
        &none,
        now,
        json!("x,y"),
    );
    assert_request_value(
        "{{ ','.join(config.get('symbols', [])) }}",
        &json!({}),
        &none,
        now,
        json!(""),
    );
    // A number, a null and a text (not a list) are refused by the native reading or match the
    // engine.
    for config in [
        json!({"in": ["a", 1]}),
        json!({"in": ["a", null]}),
        json!({"in": "abc"}),
    ] {
        assert_request_refused_or_matches("{{ ','.join(config['in']) }}", &config, &none, now);
    }
    assert_not_native("{{ ','.join(config['in'], 'x') }}");
}

#[test]
fn paren_get_matches_engine() {
    let now = run_clock();
    let none = json!({});
    let open = json!({"a": {"k": "x"}, "b": {"k": "y"}, "flag": true});
    let closed = json!({"a": {"k": "x"}, "b": {"k": "y"}, "flag": false});
    assert_request_value(
        "{{ (config['a'] if config['flag'] else config['b']).get('k') }}",
        &open,
        &none,
        now,
        json!("x"),
    );
    assert_request_value(
        "{{ (config['a'] if config['flag'] else config['b']).get('k') }}",
        &closed,
        &none,
        now,
        json!("y"),
    );
    assert_request_value(
        "{{ (config['a'] if config['flag'] else config['b']).get('z', 'd') }}",
        &open,
        &none,
        now,
        json!("d"),
    );
    // A value that is not an object is refused natively; the engine gives its value or fails.
    assert_request_refused_or_matches(
        "{{ (config['a'] if config['flag'] else config['b']).get('k') }}",
        &json!({"a": "text", "b": {"k": 1}, "flag": true}),
        &none,
        now,
    );
    assert_not_native("{{ (config['a'] or config['b']).get('k') }}");
}

/// The CDK's `last_page_token_value`: the token that requested the page, `None` on the first page.
/// The native forms and the engine agree on each page, and the engine alone adds to it.
#[test]
fn last_page_token_value_reads_natively_and_matches_jinja() {
    let config = Map::new();
    let empty = Map::new();
    let ctx = context(&config, &empty);
    let response = json!({"total": 4, "rows": [{"id": 1}, {"id": 2}]});
    let none = json!({});
    let numbers = [json!(2), json!(4)];
    let text = json!("c2");
    let page = |token| token_page(&response, &none, token);
    let native = [
        ("{{ last_page_token_value }}", None, Value::Null),
        ("{{ last_page_token_value }}", Some(&numbers[0]), json!(2)),
        ("{{ last_page_token_value }}", Some(&text), json!("c2")),
        ("{{ last_page_token_value or 0 }}", None, json!(0)),
        (
            "{{ last_page_token_value or 0 }}",
            Some(&numbers[1]),
            json!(4),
        ),
        ("{{ last_page_token_value is none }}", None, json!(true)),
        (
            "{{ last_page_token_value is none }}",
            Some(&text),
            json!(false),
        ),
        (
            "{{ last_page_token_value == response['total'] }}",
            Some(&numbers[1]),
            json!(true),
        ),
        (
            "{{ last_page_token_value == response['total'] }}",
            None,
            json!(false),
        ),
    ];
    for (source, token, expected) in native {
        let page = page(token);
        let template = Template::parse_page(source).unwrap();
        assert!(!template.uses_engine(), "{source} must read natively");
        assert_eq!(
            template.page_value(&ctx, &page).unwrap(),
            expected,
            "native {source} at {token:?}"
        );
        assert_eq!(
            EnginePart::parse(source, true)
                .unwrap()
                .evaluate(&ctx, Some(&page))
                .unwrap(),
            expected,
            "engine {source} at {token:?}"
        );
    }
    // Arithmetic is not native: the engine reads the next offset and the stop on `total`.
    let interpreted = [
        (
            "{{ (last_page_token_value or 0) + page_size }}",
            None,
            json!(2),
        ),
        (
            "{{ (last_page_token_value or 0) + page_size }}",
            Some(&numbers[0]),
            json!(4),
        ),
        (
            "{{ (last_page_token_value or 0) + last_page_size >= response['total'] }}",
            None,
            json!(false),
        ),
        (
            "{{ (last_page_token_value or 0) + last_page_size >= response['total'] }}",
            Some(&numbers[0]),
            json!(true),
        ),
    ];
    for (source, token, expected) in interpreted {
        let page = page(token);
        let template = Template::parse_page(source).unwrap();
        assert!(template.uses_engine(), "{source} is the engine's");
        assert_eq!(
            template.page_value(&ctx, &page).unwrap(),
            expected,
            "{source} at {token:?}"
        );
    }
    // The name is a page name: a request template may not read it.
    assert!(
        Template::parse("{{ last_page_token_value }}")
            .map_or(true, |template| template.uses_engine())
    );
    assert!(EnginePart::parse("{{ last_page_token_value }}", false).is_err());
}

fn token_page<'a>(response: &'a Value, none: &'a Value, token: Option<&'a Value>) -> Page<'a> {
    Page {
        response,
        headers: none,
        last_record: none,
        record: none,
        last_page_size: 2,
        last_page_token_value: token,
        page_size: Some(2),
        parameters: none,
    }
}
