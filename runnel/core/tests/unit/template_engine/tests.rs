use super::*;
use chrono::TimeZone;
use serde_json::json;

fn now() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 18, 12, 30, 15).unwrap()
}

const NAMES: &[&str] = &[
    "record",
    "response",
    "headers",
    "parameters",
    "page_size",
    "last_page_size",
    "last_page_token_value",
    "stream_slice",
];

fn program(source: &str) -> Program {
    Program::compile(source, NAMES, Profile::Request)
        .unwrap_or_else(|refusal| panic!("{source}: {refusal:?}"))
}

fn inputs(vars: &[(&str, Json)]) -> Inputs {
    let mut inputs = Inputs::new(now());
    for (name, value) in vars {
        let value = if *name == "headers" {
            Headers::value(value).unwrap()
        } else {
            to_value(value).unwrap()
        };
        inputs.insert(name, value);
    }
    inputs
}

fn run(source: &str, vars: &[(&str, Json)]) -> Json {
    program(source)
        .evaluate(&inputs(vars))
        .unwrap_or_else(|failure| panic!("{source}: {failure:?}"))
}

fn text(source: &str, vars: &[(&str, Json)]) -> String {
    program(source)
        .render(&inputs(vars))
        .unwrap_or_else(|failure| panic!("{source}: {failure:?}"))
}

fn refused(source: &str) -> Refusal {
    Program::compile(source, NAMES, Profile::Request)
        .err()
        .unwrap_or_else(|| panic!("{source} must be refused"))
}

#[test]
fn the_forms_real_manifests_write_are_in_the_set() {
    let names = [
        "config",
        "record",
        "response",
        "headers",
        "parameters",
        "stream_slice",
        "page_size",
        "last_page_size",
        "last_page_token_value",
    ];
    for source in [
        "{% set h = headers %}{{ h.get(config.header, parameters.fallback) }}",
        "{{ now_utc().timestamp() - config.base }}",
        "{{ response[0] }}",
        "{{ response }}",
        "{% set response = response.wait %}{{ response }}",
        "{{ headers['X-WAIT'] if response == {} else 9 }}",
        "{{ config['q'] | urlencode }}",
        "{{ config.get('start_date', (today_utc() - duration('P1D')).strftime('%Y-%m-%d')) }}",
        "{{ config.enabled and response.done and headers['x-complete'] == parameters.expected and stream_slice == {} }}",
        "{{ 'a' in config and 'b' not in config }}",
        "{{ (format_datetime(record['d'], '%s') | int * 1000) + (format_datetime(record['d'], '%f')[:3] | int) }}",
        "{{ str_to_datetime(config['a']) < (str_to_datetime(config['b']) - duration('P89D')) }}",
        "{{ record.get('updated', record.get('created', now_utc().timestamp())) | int }}",
        "{{ {'growth': 200, 'pro': 400}.get(config.get('tier', 'growth'), 200) }}",
        "{% set id = record['_id'] if record.get('_id') else '' %} {{ id }}",
        "{{ headers.get('Link', {}).split(';')[0][1:-1] }}",
        "{{ record | hash('md5') }}",
        "{{ config['x'] | default(day_delta(-7, format='%Y-%m-%dT%H:%M:%SZ'), true) }}",
        "{{ config['query_' + \"activities\"] }}",
        "{{ now_utc().replace(minute=0, second=0, microsecond=0).strftime('%Y-%m-%dT%H:00:00Z') }}",
    ] {
        if let Err(refusal) = Program::compile(source, &names, Profile::Request) {
            panic!("{source}: {refusal:?} ({})", last_refusal_detail());
        }
    }
}

#[test]
fn a_lone_expression_keeps_its_type_and_text_is_text() {
    assert_eq!(run("{{ 1 + 2 }}", &[]), json!(3));
    assert_eq!(
        run("{{ record['a'] }}", &[("record", json!({"a": [1]}))]),
        json!([1])
    );
    assert_eq!(run("a{{ 1 + 2 }}b", &[]), json!("a3b"));
    assert_eq!(run("{{ true }}", &[]), json!(true));
    assert_eq!(text("{{ true }}{{ none }}", &[]), "TrueNone");
}

#[test]
fn a_trailing_newline_is_kept_as_the_native_text_keeps_it() {
    assert_eq!(text("{{ 1 }}\n", &[]), "1\n");
}

#[test]
fn snipe_it_paging_arithmetic_runs_through_the_engine() {
    let cursor = "{{ (last_page_token_value or 0) + page_size }}";
    let stop = "{{ (last_page_token_value or 0) + last_page_size >= response['total'] }}";
    let first = [
        ("last_page_token_value", Json::Null),
        ("page_size", json!(2)),
        ("last_page_size", json!(2)),
        ("response", json!({"total": 3})),
    ];
    assert_eq!(run(cursor, &first), json!(2));
    assert_eq!(run(stop, &first), json!(false));
    let second = [
        ("last_page_token_value", json!(2)),
        ("page_size", json!(2)),
        ("last_page_size", json!(1)),
        ("response", json!({"total": 3})),
    ];
    assert_eq!(run(cursor, &second), json!(4));
    assert_eq!(run(stop, &second), json!(true));
}

#[test]
fn dates_and_spans_follow_python() {
    let vars = [("record", json!({"d": "2026-01-31"}))];
    assert_eq!(
        run(
            "{{ (now_utc() - duration('P1D')).strftime('%Y-%m-%d') }}",
            &[]
        ),
        json!("2026-11-17")
    );
    assert_eq!(
        run(
            "{{ (today_utc() - duration('P1D')).strftime('%Y-%m-%d') }}",
            &[]
        ),
        json!("2026-11-17")
    );
    assert_eq!(
        run(
            "{{ (str_to_datetime(record.d) + duration('P1M')).strftime('%Y-%m-%d') }}",
            &vars
        ),
        json!("2026-02-28")
    );
    assert_eq!(
        run(
            "{{ str_to_datetime(record.d) < (str_to_datetime(record.d) + duration('P1D')) }}",
            &vars
        ),
        json!(true)
    );
    assert_eq!(
        run(
            "{{ (str_to_datetime('2026-01-02') - str_to_datetime('2026-01-01')) }}",
            &[]
        ),
        json!("1 day, 0:00:00")
    );
    assert_eq!(
        run("{{ now_utc() }}", &[]),
        json!("2026-11-18 12:30:15+00:00")
    );
    assert_eq!(
        run(
            "{{ now_utc().replace(minute=0, second=0, microsecond=0).strftime('%Y-%m-%dT%H:%M:%SZ') }}",
            &[]
        ),
        json!("2026-11-18T12:00:00Z")
    );
    assert_eq!(
        run("{{ day_delta(-7, format='%Y-%m-%dT%H:%M:%SZ') }}", &[]),
        json!("2026-11-11T12:30:15Z")
    );
    assert_eq!(
        run("{{ format_datetime('2026-11-18', '%d/%m/%Y') }}", &[]),
        json!("18/11/2026")
    );
    assert_eq!(
        run("{{ format_datetime(1642118400, '%Y-%m-%d') }}", &[]),
        json!("2022-01-14")
    );
    assert_eq!(
        run("{{ now_utc().timestamp() | int }}", &[]),
        json!(now().timestamp())
    );
}

#[test]
fn python_methods_and_filters_read_as_python_reads_them() {
    let vars = [(
        "record",
        json!({"s": "a-b-c", "m": {"k": 1}, "l": [3, 1, 2]}),
    )];
    assert_eq!(run("{{ record.s.split('-')[1] }}", &vars), json!("b"));
    assert_eq!(
        run("{{ record.s.replace('-', '+') }}", &vars),
        json!("a+b+c")
    );
    assert_eq!(run("{{ 'a'.zfill(3) }}", &[]), json!("00a"));
    assert_eq!(run("{{ '{}-{}'.format('a', 2) }}", &[]), json!("a-2"));
    assert_eq!(run("{{ record.m.get('k') }}", &vars), json!(1));
    assert_eq!(run("{{ record.m.get('x', 9) }}", &vars), json!(9));
    assert_eq!(run("{{ record.l | first }}", &vars), json!(3));
    assert_eq!(run("{{ record.l | length }}", &vars), json!(3));
    assert_eq!(run("{{ record.l.index(1) }}", &vars), json!(1));
    assert_eq!(
        run("{{ 'x' | hash('md5') }}", &[]),
        json!("9dd4e461268c8034f5c8564e155c67a6")
    );
    assert_eq!(run("{{ 'hi' | base64encode }}", &[]), json!("aGk="));
    assert_eq!(
        run("{{ 'page=42&x' | regex_search('page=(\\\\d+)') }}", &[]),
        json!("42")
    );
    assert_eq!(run("{{ '12' | int + 1 }}", &[]), json!(13));
    assert_eq!(run("{{ 'x' | int }}", &[]), json!(0));
    assert_eq!(run("{{ [1, 2] | tojson }}", &[]), json!("[1, 2]"));
    assert_eq!(
        run("{{ {'b': 1, 'a': 2} | tojson }}", &[]),
        json!("{\"a\": 2, \"b\": 1}")
    );
    assert_eq!(
        run("{{ {'a': [1, 'é']} | string }}", &[]),
        json!("{\"a\": [1, \"\\u00e9\"]}")
    );
    assert_eq!(
        run("{{ camel_case_to_snake_case('CamelCaseX') }}", &[]),
        json!("camel_case_x")
    );
    assert_eq!(run("{{ record.s[:3] }}", &vars), json!("a-b"));
    assert_eq!(run("{{ 'a b/c' | urlencode }}", &[]), json!("a%20b/c"));
    assert_eq!(run("{{ sanitize_url('a b/c') }}", &[]), json!("a+b%2Fc"));
    assert_eq!(run("{{ max(2, 3) }}", &[]), json!(3));
}

#[test]
fn headers_are_looked_up_without_regard_to_case() {
    assert_eq!(
        run(
            "{{ headers['RETRY-after'] }}",
            &[("headers", json!({"retry-after": "7"}))]
        ),
        json!("7")
    );
    assert_eq!(
        run(
            "{{ headers.get('Link', {}).get('x', 'none') }}",
            &[("headers", json!({"link": {"x": "y"}}))]
        ),
        json!("y")
    );
}

#[test]
fn statements_set_if_and_for() {
    assert_eq!(
        text(
            "{% set x = 2 %}{% if x > 1 %}big{% else %}small{% endif %}",
            &[]
        ),
        "big"
    );
    assert_eq!(
        text(
            "{% for k, v in record.items() %}{{ k }}={{ v }};{% endfor %}",
            &[("record", json!({"a": 1, "b": 2}))]
        ),
        "a=1;b=2;"
    );
}

#[test]
fn an_absent_key_is_no_value_and_a_name_outside_the_place_is_refused() {
    let vars = [("record", json!({}))];
    assert_eq!(
        program("{{ record['x'] }}").evaluate(&inputs(&vars)),
        Ok(Json::Null)
    );
    assert_eq!(
        program("{{ record.x.y }}").evaluate(&inputs(&vars)),
        Err(Failure::Undefined)
    );
    assert_eq!(refused("{{ nosuch }}"), Refusal::Unsupported);
}

#[test]
fn config_is_read_only_by_a_literal_key() {
    let ok = |source: &str| {
        Program::compile(source, &["record"], Profile::Request)
            .unwrap_or_else(|refusal| panic!("{source}: {refusal:?}"))
    };
    let found =
        ok("{{ config['a'] ~ config.b ~ config.get('c', 1) ~ config.credentials.client_secret }}");
    assert_eq!(found.facts().config_keys, ["a", "b", "c", "credentials"]);
    let found = ok("{{ 'a' in config and 'b' not in config }}");
    assert_eq!(found.facts().config_keys, ["a", "b"]);
    for source in [
        "{{ config }}",
        "{{ config | tojson }}",
        "{{ config[record.name] }}",
        "{{ config.items() }}",
        "{{ config.get(record.name) }}",
        "{{ [config] }}",
        "{{ config.__class__ }}",
        "{% for k in config %}{{ k }}{% endfor %}",
        "{{ x if config else y }}",
        "{{ record.x in config }}",
    ] {
        assert_eq!(
            Program::compile(source, &["record", "x", "y"], Profile::Request).err(),
            Some(Refusal::Unsupported),
            "{source}"
        );
    }
}

/// The constructs the corpus status page lists as interpolation exclusions: the engine reads them.
/// Where a manifest is still refused, a place that takes only the native grammar (a base URL, a
/// `field_path`, an authenticator token, an API budget) does not hand the template to the engine.
#[test]
fn the_constructs_of_the_interpolation_exclusions_are_read_by_the_engine() {
    let names = [
        "parameters",
        "record",
        "response",
        "stream_interval",
        "stream_partition",
        "next_page_token",
    ];
    for source in [
        // A `field_path` of two parameters read through `or`.
        "{{ parameters.get('data_path') or parameters.get('name') }}",
        // A conditional block in a shared base URL.
        "{% if config.get('credentials', {}).get('auth_type') in ['OAuth2.0', 'Service Account'] %}https://api.example.com/{{ config['cloud_id'] }}{% else %}https://{{ config['domain'] }}{% endif %}",
        // `~` in a request path query.
        "{{ 'uid=' ~ config['uid'] }}",
        // An `or` between two config paths.
        "{{ config.get('credentials', {}).get('api_key') or config.get('api_secret') }}",
        // A missing key falling through `or`, and a day added to a date.
        "{{ config['end_date'] or today_utc().strftime('%Y-%m-%d') }}",
        "{{ (str_to_datetime(stream_interval.start_time) + duration('P1D')).strftime('%Y-%m-%d') }}",
        // Filters over a record.
        "{{ record.attachments.nodes | map(attribute='id') | list }}",
        "{{ record.stats | selectattr('field_type', 'equalto', 'CTR') | map(attribute='field_value') | first | default(0) }}",
        "{{ record.start_time[:10] }}",
        // A block over a page token and a split.
        "{% if (next_page_token['next_page_token'] or 0) < config['tickers'].split(',') | length %}{{ config['tickers'].split(',')[(next_page_token['next_page_token'] or 0)].strip() }}{% endif %}",
        // A conditional that reads a secret is the engine's to read and the caller's to refuse.
        "{{ config.get('call_rate_limit', 25 if 'sk_test_' in config['client_secret'] else 100) }}",
    ] {
        if let Err(refusal) = Program::compile(source, &names, Profile::Request) {
            panic!("{source}: {refusal:?} ({})", last_refusal_detail());
        }
    }
    // The conditional read names its secret key, so the caller's secret rule sees it.
    let secret_conditional = Program::compile(
        "{{ config.get('call_rate_limit', 25 if 'sk_test_' in config['client_secret'] else 100) }}",
        &[],
        Profile::Request,
    )
    .unwrap();
    assert_eq!(
        secret_conditional.facts().config_keys,
        ["call_rate_limit", "client_secret"]
    );
    // pinterest: a config migration that mutates a list is outside the set.
    assert_eq!(
        Program::compile(
            "{%- for report in config.get('custom_reports', []) -%}{% set _ = report.update({'a': 1}) %}{%- endfor -%}",
            &[],
            Profile::Request
        )
        .err(),
        Some(Refusal::Unsupported)
    );
    let vars = [
        ("parameters", json!({"name": "items"})),
        ("record", json!({"start_time": "2026-01-02T03:04:05Z"})),
    ];
    assert_eq!(
        run(
            "{{ parameters.get('data_path') or parameters.get('name') }}",
            &vars
        ),
        json!("items")
    );
    assert_eq!(
        run("{{ record.start_time[:10] }}", &vars),
        json!("2026-01-02")
    );
    assert_eq!(run("{{ 'uid=' ~ 'x1' }}", &[]), json!("uid=x1"));
}

#[test]
fn a_constant_subscript_names_its_config_key() {
    let found = Program::compile(
        "{{ config['query_' + \"activities\"] }}",
        &[],
        Profile::Request,
    )
    .unwrap();
    assert_eq!(found.facts().config_keys, ["query_activities"]);
}

#[test]
fn an_empty_dict_receiver_is_one_config_path() {
    let found = Program::compile(
        "{{ (config.get('credentials') or {}).get('auth_type') }}",
        &[],
        Profile::Request,
    )
    .unwrap();
    assert_eq!(
        found.facts().whole_config_reads(),
        ["credentials.auth_type"]
    );
    let found = Program::compile(
        "{{ (config.get('credentials') or 'x').get('auth_type') }}",
        &[],
        Profile::Request,
    )
    .unwrap();
    assert_eq!(found.facts().whole_config_reads(), ["credentials"]);
}

#[test]
fn statements_the_build_leaves_out_and_other_unsupported_forms_are_refused() {
    for source in [
        "{% include 'x' %}",
        "{% import 'x' as y %}",
        "{% extends 'x' %}",
        "{% macro m() %}x{% endmacro %}",
        "{% with a = 1 %}{{ a }}{% endwith %}",
        "{% do record %}",
        "{% for x in record %}{{ x }}{% else %}none{% endfor %}",
        "{{ range(10) }}",
        "{{ dict(a=1) }}",
        "{{ record | indent }}",
        "{{ record is callable }}",
        "{{ record.keys.__class__ }}",
        "{{ f(*record) }}",
        "{{ record.casefold() }}",
        "{{ record | selectattr('a', 'contains', 'b') | list }}",
        "{{ record | map('nosuch') | list }}",
        "{{ record | select('nosuch') | list }}",
        "{{ 'a'.zfill() }}",
        "{{ response.get('a', {}, 1) }}",
    ] {
        let refusal = Program::compile(source, NAMES, Profile::Request).err();
        assert!(
            matches!(refusal, Some(Refusal::Unsupported | Refusal::Invalid)),
            "{source}: {refusal:?}"
        );
    }
    assert_eq!(refused("{% include 'x' %}"), Refusal::Unsupported);
    assert_eq!(refused("{{ range(10) }}"), Refusal::Unsupported);
    assert_eq!(refused("{{ 1 + }}"), Refusal::Invalid);
}

#[test]
fn a_record_environment_has_no_clock_and_no_random_macro() {
    for source in [
        "{{ now_utc() }}",
        "{{ today_utc() }}",
        "{{ today_with_timezone('UTC') }}",
        "{{ day_delta(1) }}",
        "{{ generate_uuid() }}",
    ] {
        assert_eq!(
            Program::compile(source, &["record"], Profile::Record).err(),
            Some(Refusal::Unsupported),
            "{source}"
        );
        assert!(
            Program::compile(source, &["record"], Profile::Request).is_ok(),
            "{source}"
        );
    }
    let pure = Program::compile("{{ record.a | upper }}", &["record"], Profile::Record).unwrap();
    assert!(!pure.facts().nondeterministic);
}

#[test]
fn the_clock_is_the_runs_clock() {
    assert!(program("{{ now_utc() }}").facts().nondeterministic);
    assert!(!program("{{ record.a }}").facts().nondeterministic);
    assert_eq!(run("{{ today_utc() }}", &[]), json!("2026-11-18"));
}

#[test]
fn the_render_is_bounded() {
    // A source over 16 KiB.
    let long = format!("{{{{ '{}' }}}}", "x".repeat(MAX_SOURCE_BYTES));
    assert_eq!(
        Program::compile(&long, NAMES, Profile::Request).err(),
        Some(Refusal::Invalid)
    );
    // Text beyond 64 KiB: by repeat, by concatenation and by join.
    for source in [
        "{{ 'x' * 100000 }}",
        "{{ ('x' * 40000) ~ ('x' * 40000) }}",
        "{{ ('x' * 40000) + ('x' * 40000) }}",
    ] {
        assert!(
            program(source).evaluate(&inputs(&[])).is_err(),
            "{source} must not build the text"
        );
    }
    // A loop over a list inside a loop over the same list spends its fuel.
    let rows: Vec<Json> = (0..1000).map(|n| json!(n)).collect();
    let nested = program(
        "{% for a in record.rows %}{% for b in record.rows %}{{ a }}{% endfor %}{% endfor %}",
    );
    let result = nested.render(&inputs(&[("record", json!({"rows": rows}))]));
    assert!(matches!(result, Err(Failure::Budget)), "{result:?}");
    // Statements and nesting.
    let many = "{% set a = 1 %}".repeat(40);
    assert_eq!(
        Program::compile(&many, NAMES, Profile::Request).err(),
        Some(Refusal::Invalid)
    );
    // An `if` and its `endif` count as two tags, so sixteen blocks fit and seventeen do not.
    let blocks = |n: usize| "{% if record %}x{% endif %}".repeat(n);
    assert!(Program::compile(&blocks(16), NAMES, Profile::Request).is_ok());
    assert_eq!(
        Program::compile(&blocks(17), NAMES, Profile::Request).err(),
        Some(Refusal::Invalid)
    );
    let deep = format!(
        "{}{{{{ 1 }}}}{}",
        "{% if true %}".repeat(20),
        "{% endif %}".repeat(20)
    );
    assert_eq!(
        Program::compile(&deep, NAMES, Profile::Request).err(),
        Some(Refusal::Invalid)
    );
}

#[test]
fn a_failure_names_no_value() {
    // The error of a failed render is a unit kind; the program prints only the keys it reads.
    let secret = "s3cr3t-value";
    let source = "{{ config['token'] | int + config['token'] }}";
    let program = Program::compile(source, &[], Profile::Request).unwrap();
    let mut inputs = Inputs::new(now());
    inputs.insert("config", to_value(&json!({"token": secret})).unwrap());
    let failure = program.evaluate(&inputs).unwrap_err();
    assert!(!format!("{failure:?}").contains(secret));
    assert!(!format!("{program:?}").contains(secret));
    assert!(!format!("{program:?}").contains("token'] |"));
}

#[test]
fn an_unconvertible_context_value_is_refused_not_rounded() {
    let big: Json = serde_json::from_str("18446744073709551615").unwrap();
    assert!(to_value(&big).is_err());
}
