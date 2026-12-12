use super::*;
use serde_json::json;

#[test]
fn a_secret_may_choose_between_two_literals_but_its_value_is_never_read() {
    let refs = crate::execution::SecretRefs::from_reference_set(
        &["api_key".to_owned()].into_iter().collect(),
    );
    let url = |text: &str| {
        Template::parse(text)
            .unwrap()
            .plain_secret_reads(&refs)
            .is_some()
    };
    // Whether the key is set picks one of two literals written in the manifest.
    assert!(url(
        "https://{{ 'api' if not config['api_key'] else 'pro-api' }}.x.com/a"
    ));
    assert!(url(
        "https://{{ 'a' if config['api_key'] else 'b' }}.x.com/a"
    ));
    // The value itself, or a branch that is not a literal, is a read of the secret.
    assert!(url("https://x.com/{{ config['api_key'] }}"));
    assert!(!url(
        "https://{{ config['api_key'] if config['api_key'] else 'b' }}.x.com/a"
    ));
    assert!(!url(
        "https://{{ 'a' if config['api_key'] == 'x' else 'b' }}.x.com/a"
    ));
}

#[test]
fn a_tojson_string_reads_back_as_the_string() {
    assert_eq!(python_literal("\"abc\""), Some(json!("abc")));
    // A quote or a backslash in the value is escaped by `tojson` and unescaped again.
    assert_eq!(python_literal(r#""a\"b\\c""#), Some(json!("a\"b\\c")));
    assert_eq!(python_literal("abc"), None);
    assert_eq!(python_literal("\"unterminated"), None);
}

#[test]
fn scalar_literals_accept_bounded_python_numbers_and_groups() {
    for (text, expected) in [
        ("0x10", json!(16)),
        ("-0X_deAd", json!(-57005)),
        ("+0o17", json!(15)),
        ("0b1_010", json!(10)),
        ("(-0x8000000000000000)", json!(i64::MIN)),
        (" (( 2 )) ", json!(2)),
        ("(+1_0.5e-1)", json!(1.05)),
        ("(True)", json!(true)),
        ("('(a,b)')", json!("(a,b)")),
        (r#"("a\"b")"#, json!("a\"b")),
    ] {
        assert_eq!(python_scalar_literal(text), Some(expected), "{text}");
    }
}

#[test]
fn scalar_literals_leave_invalid_or_non_scalar_text_unchanged() {
    for text in [
        "ordinary",
        "true",
        "(true)",
        "none",
        "(2,)",
        "(1, 2)",
        "()",
        "[2]",
        "{'x': 1}",
        "0x",
        "0x_",
        "0b102",
        "0x8000000000000000",
        "01",
        "1__0.0",
        "nan",
        "(2",
        "(2) + 1",
        "('bad)",
        "(((((((((2)))))))))",
    ] {
        assert_eq!(python_scalar_literal(text), None, "{text}");
    }
    // The request-body helper keeps its original narrower behavior.
    assert_eq!(python_literal("0x10"), None);
    assert_eq!(python_literal("(2)"), None);
}

/// A page-grammar template (conditions and record values) over `config`.
#[test]
fn a_key_read_before_or_is_not_required_but_the_fallback_is() {
    for (template, required) in [
        ("{{ config['a'] or 'x' }}", vec![]),
        ("/p/{{config['a'] or config['b'] or 'latest'}}", vec![]),
        ("{{ config['a'] or config['b'] }}", vec!["b"]),
        ("{{ config['a'] }}", vec!["a"]),
        ("{{ config['a'] }}/{{ config['b'] or '' }}", vec!["a"]),
    ] {
        let parsed = Template::parse(template).unwrap();
        assert_eq!(parsed.required_config_keys(), required, "{template}");
        // The secret audit still sees every key the template names.
        assert!(
            parsed.config_keys().iter().any(|key| key == "a"),
            "{template}"
        );
    }
}

#[test]
fn lower_and_upper_read_their_input_as_jinjas_soft_str_does() {
    // clickup: `config['include_closed_tasks'] | lower` over a boolean option.
    for (template, config, expected) in [
        ("{{ config['b']|lower }}", json!({"b":true}), "true"),
        ("{{ config['b']|lower }}", json!({"b":false}), "false"),
        ("{{ config['b']|upper }}", json!({"b":true}), "TRUE"),
        ("{{ config['n']|upper }}", json!({"n":5}), "5"),
        ("{{ config['s']|lower }}", json!({"s":"AbC"}), "abc"),
        ("{{ config['missing']|lower }}", json!({}), ""),
    ] {
        assert_eq!(
            evaluate_page(template, config.clone()).unwrap(),
            json!(expected),
            "{template}"
        );
    }
    // A list or a map has no text of its own here.
    assert!(evaluate_page("{{ config['l']|lower }}", json!({"l":["A"]})).is_err());
}

fn evaluate_page(template: &str, config: Value) -> Result<Value> {
    let (empty, none) = (Map::new(), Value::Null);
    let context = Context {
        config: config.as_object().unwrap(),
        partition: &empty,
        interval: &empty,
        state: &empty,
        now: parse_datetime("2026-09-27T12:34:56Z").unwrap(),
    };
    let page = Page {
        response: &none,
        headers: &none,
        last_record: &none,
        record: &none,
        last_page_size: 0,
        last_page_token_value: None,
        page_size: None,
        parameters: &none,
    };
    Template::parse_record_value(template)?.record_value(&context, &page)
}

fn evaluate(template: &str, config: Value, state: Value) -> Result<Value> {
    Template::parse(template)?.value(&Context {
        config: config.as_object().unwrap(),
        partition: &Map::from_iter([("country".into(), "IE".into())]),
        interval: &Map::from_iter([("start_time".into(), "2026-09-27".into())]),
        state: state.as_object().unwrap(),
        now: parse_datetime("2026-09-27T12:34:56Z").unwrap(),
    })
}

#[test]
fn a_config_condition_may_step_through_an_empty_object_default() {
    let config =
        json!({"authorization":{"api_token":"t"},"credentials":{"auth_type":"Client"},"flag":""});
    for (template, expected) in [
        (
            "{{ config.get('authorization', {}).get('api_token') }}",
            json!("t"),
        ),
        (
            "{{ config.get('absent', {}).get('api_token') }}",
            Value::Null,
        ),
        (
            "{{ config.get('authorization', {}).get('missing') }}",
            Value::Null,
        ),
        (
            "{{ config.get('absent', {}).get('a').get('b') }}",
            Value::Null,
        ),
        (
            "{{ (config.get('credentials') or {}).get('auth_type') }}",
            json!("Client"),
        ),
        (
            "{{ (config.get('absent') or {}).get('auth_type') }}",
            Value::Null,
        ),
        (
            "{{ (config.get('flag') or {}).get('auth_type') }}",
            Value::Null,
        ),
        (
            "{{ not (config.get('credentials') or {}).get('auth_type') }}",
            json!(false),
        ),
        (
            "{{ config.get('authorization', {}).get('api_token') is not none }}",
            json!(true),
        ),
        (
            "{{ (config.get('flag') or False) and (config.get('absent') or False) }}",
            json!(false),
        ),
        ("{{ ((config.get('flag') or 1)) }}", json!(1)),
    ] {
        let parsed = Template::parse_page(template).unwrap_or_else(|_| panic!("{template}"));
        assert!(parsed.config_template_only(), "{template}");
        let (empty, none) = (Map::new(), Value::Null);
        let context = Context {
            config: config.as_object().unwrap(),
            partition: &empty,
            interval: &empty,
            state: &empty,
            now: parse_datetime("2026-09-27T12:34:56Z").unwrap(),
        };
        let page = Page {
            response: &none,
            headers: &none,
            last_record: &none,
            record: &none,
            last_page_size: 0,
            last_page_token_value: None,
            page_size: None,
            parameters: &none,
        };
        assert_eq!(
            parsed.page_value(&context, &page).unwrap(),
            expected,
            "{template}"
        );
    }
    // Only a syntax error is refused when the template is read.
    assert_eq!(
        Template::parse_page("{{ (config.get('a') or {}).get('b') ) }}").err(),
        Some(ExecutionError::Template)
    );
    // The rest is Jinja, and each is a config read for every secret check.
    for accepted in [
        "{{ config.get('a', {}) }}",
        "{{ config.get('a', []).get('b') }}",
        "{{ config.get('a', 1).get('b') }}",
        "{{ (config.get('a') or []).get('b') }}",
        "{{ (config.get('a') or {}) }}",
        "{{ config.get('a', {}).get('b', {}) }}",
    ] {
        let parsed = Template::parse_page(accepted).unwrap_or_else(|_| panic!("{accepted}"));
        assert_eq!(parsed.config_keys(), ["a"], "{accepted}");
    }
    // Another root keeps its own rules and is never a config-only template.
    assert!(
        !Template::parse_page("{{ response.get('a', {}).get('b') }}")
            .unwrap()
            .config_template_only()
    );
}

#[test]
fn nested_or_empty_groups_read_the_same_path_without_them() {
    let response = json!({"additional_data":{"pagination":{"next_start":25}}});
    let (empty, none) = (Map::new(), Value::Null);
    let config = Map::new();
    let context = Context {
        config: &config,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now: parse_datetime("2026-09-27T12:34:56Z").unwrap(),
    };
    let eval = |response: &Value, template: &str| {
        let page = Page {
            response,
            headers: &none,
            last_record: &none,
            record: &none,
            last_page_size: 0,
            last_page_token_value: None,
            page_size: None,
            parameters: &none,
        };
        Template::parse_page(template)
            .unwrap_or_else(|_| panic!("{template}"))
            .page_value(&context, &page)
            .unwrap()
    };
    let template =
        "{{ ((response.get('additional_data') or {}).get('pagination') or {}).get('next_start') }}";
    assert_eq!(eval(&response, template), json!(25));
    assert_eq!(eval(&json!({}), template), Value::Null);
    assert_eq!(eval(&json!({"additional_data":{}}), template), Value::Null);
    for accepted in [
        "{{ ((response.get('a') or {}).get('b') or {}) }}",
        "{{ (response.get('a') or {}) }}",
    ] {
        assert!(Template::parse_page(accepted).is_ok(), "{accepted}");
    }
    for rejected in [
        "{{ ((response.get('a') or {}).get('b') }}",
        "{{ (response.get('a') or {}).get('b')) }}",
    ] {
        assert!(Template::parse_page(rejected).is_err(), "{rejected}");
    }
}

#[test]
fn a_request_template_may_walk_into_an_object_valued_config_field() {
    let config =
        json!({"credentials":{"client_secret":"s3","nested":{"leaf":7},"flag":true},"plain":"p"});
    for (template, expected) in [
        ("{{ config['credentials']['client_secret'] }}", json!("s3")),
        (
            "{{ config[\"credentials\"][\"client_secret\"] }}",
            json!("s3"),
        ),
        ("{{ config.credentials.client_secret }}", json!("s3")),
        (
            "{{ config['credentials'].get('client_secret') }}",
            json!("s3"),
        ),
        ("{{ config['credentials']['nested']['leaf'] }}", json!(7)),
        ("{{ config['credentials']['absent'] }}", Value::Null),
        ("{{ config['absent']['client_secret'] }}", Value::Null),
        // A step through a value that is not an object reads nothing.
        ("{{ config['plain']['x'] }}", Value::Null),
    ] {
        let template_value = Template::parse(template).unwrap_or_else(|_| panic!("{template}"));
        assert_eq!(
            template_value.config_keys(),
            vec![template_value.config_keys()[0].clone()]
        );
        assert_eq!(
            evaluate(template, config.clone(), json!({})).unwrap(),
            expected,
            "{template}"
        );
    }
    // Every secret check keys on the first key.
    let parsed = Template::parse("a-{{ config['credentials']['client_secret'] }}").unwrap();
    assert_eq!(parsed.config_keys(), vec!["credentials"]);
    assert_eq!(parsed.required_config_keys(), vec!["credentials"]);
    assert!(parsed.config_only());
    for rejected in [
        "{{ config['a'].items }}",
        "{{ config['a'][b] }}",
        "{{ config['a']['b' }}",
        "{{ config['a']['b'] }}{{ stream_state['x'] }}x",
    ] {
        if let Ok(parsed) = Template::parse(rejected) {
            assert!(
                !parsed.config_only() || parsed.config_keys().is_empty(),
                "{rejected}"
            );
        }
    }
}

#[test]
fn format_datetime_writes_the_formats_a_cursor_writes() {
    for (template, expected) in [
        (
            "{{ format_datetime(config.get('start') or '2010-01-01T00:00:00Z', '%Y-%m-%d %H:%M:%S') }}",
            "2010-01-01 00:00:00",
        ),
        (
            "{{ format_datetime('2010-01-01T05:06:07Z', '%Y-%m-%dT%H:%M:%S') }}",
            "2010-01-01T05:06:07",
        ),
    ] {
        assert_eq!(
            evaluate(template, json!({}), json!({})).unwrap(),
            expected,
            "{template}"
        );
    }
    assert_eq!(
        evaluate(
            "{{ format_datetime(config.get('start') or '2010-01-01T00:00:00Z', '%Y-%m-%d %H:%M:%S') }}",
            json!({"start":"2026-02-03T04:05:06Z"}),
            json!({})
        )
        .unwrap(),
        "2026-02-03 04:05:06"
    );
    // Any format the engine's `strftime` knows is read; one it does not is an error
    // when the template is evaluated.
    assert_eq!(
        evaluate(
            "{{ format_datetime('2010-01-01T00:00:00Z', '%d/%m/%Y') }}",
            json!({}),
            json!({})
        )
        .unwrap(),
        "01/01/2010"
    );
    assert!(
        evaluate(
            "{{ format_datetime('2010-01-01T00:00:00Z', '%Q') }}",
            json!({}),
            json!({})
        )
        .is_err()
    );
}

#[test]
fn stream_slice_is_the_cdks_older_name_for_the_partition_in_record_templates() {
    let partition = json!({"campaign":"c1"});
    let (empty, config) = (Map::new(), Map::new());
    let context = Context {
        config: &config,
        partition: partition.as_object().unwrap(),
        interval: &empty,
        state: &empty,
        now: parse_datetime("2026-09-27T12:34:56Z").unwrap(),
    };
    let none = Value::Null;
    let record = json!({});
    let page = Page {
        response: &none,
        headers: &none,
        last_record: &none,
        record: &record,
        last_page_size: 0,
        last_page_token_value: None,
        page_size: None,
        parameters: &none,
    };
    for template in [
        "{{ stream_slice.campaign }}",
        "{{ stream_slice['campaign'] }}",
    ] {
        let parsed = Template::parse_record_value(template).unwrap();
        assert_eq!(
            parsed.record_value(&context, &page).unwrap(),
            "c1",
            "{template}"
        );
    }
    // The interval bounds are not partition keys: they are the slice's interval, which the
    // CDK gives a transformation too.
    for template in [
        "{{ stream_slice.start_time }}",
        "{{ stream_slice['end_time'] }}",
    ] {
        let parsed = Template::parse_record_value(template).unwrap();
        assert!(
            matches!(parsed.nodes()[..], [Expr::Interval(_)]),
            "{template}"
        );
    }
}

#[test]
fn a_bounded_set_of_jinja_filters_reads_the_forms_real_manifests_write() {
    let config = json!({
        "base_url":"  https://api.example.com/v2/  ","client_id":"id","secret":"s3","n":5,
        "empty":"   ","list":["a","b"],"flag":true
    });
    let eval = |template: &str| evaluate_page(template, config.clone());
    // Normalise a base URL.
    assert_eq!(
        eval("{{ 'https://' ~ (((config['base_url'] | string | trim).split('://') | last | trim('/')).split('/') | first) }}").unwrap(),
        json!("https://api.example.com")
    );
    assert_eq!(
        eval("{{ config.get('base_url') is string and (config['base_url'] | trim | length) > 0 }}")
            .unwrap(),
        json!(true)
    );
    assert_eq!(
        eval("{{ config.get('empty') is string and (config['empty'] | trim | length) > 0 }}")
            .unwrap(),
        json!(false)
    );
    assert_eq!(
        eval("{{ config.get('n') is string }}").unwrap(),
        json!(false)
    );
    assert_eq!(
        eval("{{ config.get('absent') is string }}").unwrap(),
        json!(false)
    );
    assert_eq!(
        eval("{{ config.get('n') is not string }}").unwrap(),
        json!(true)
    );
    // HTTP Basic credentials.
    assert_eq!(
        eval("{{ [config['client_id'], config['secret']] | join(':')  | base64encode }}").unwrap(),
        json!("aWQ6czM=")
    );
    // the small set around them
    assert_eq!(eval("{{ 'a' ~ 'b' ~ config['n'] }}").unwrap(), json!("ab5"));
    // A boolean prints as Python prints it.
    assert_eq!(eval("{{ 'x' ~ config['flag'] }}").unwrap(), json!("xTrue"));
    assert_eq!(
        eval("{{ [config['flag'], 'y'] | join('-') }}").unwrap(),
        json!("True-y")
    );
    assert_eq!(
        eval("{{ config['base_url'] | trim | upper }}").unwrap(),
        json!("HTTPS://API.EXAMPLE.COM/V2/")
    );
    assert_eq!(eval("{{ 'MiXed' | lower }}").unwrap(), json!("mixed"));
    assert_eq!(eval("{{ config['list'] | first }}").unwrap(), json!("a"));
    assert_eq!(eval("{{ config['list'] | last }}").unwrap(), json!("b"));
    assert_eq!(eval("{{ config['list'] | length }}").unwrap(), json!(2));
    assert_eq!(eval("{{ 'a,b,c'.split(',') | length }}").unwrap(), json!(3));
    assert_eq!(eval("{{ config['absent'] | length }}").unwrap(), json!(0));
    // A variable the context does not offer is refused when the template is read.
    assert!(Template::parse_page("{{ config['n'] | join(sep) }}").is_err());
    // The engine reads the Jinja filters, and a config read stays a config read for
    // every secret check, even as an argument.
    for accepted in [
        "{{ config['n'] | default('x') }}",
        "{{ config['n'] | replace('a','b') }}",
        "{{ config['n'] | trim(config['n']) }}",
        "{{ config['n'] | tojson }}",
        "{{ config['n'].split(config['n']) }}",
    ] {
        let parsed = Template::parse_page(accepted).unwrap_or_else(|_| panic!("{accepted}"));
        assert_eq!(parsed.config_keys(), ["n"], "{accepted}");
    }
    // Every config read inside keeps counting for the secret checks.
    let parsed =
        Template::parse("{{ [config['client_id'], config['secret']] | join(':') | base64encode }}")
            .unwrap();
    let mut keys = parsed.config_keys();
    keys.sort();
    assert_eq!(keys, vec!["client_id", "secret"]);
}

#[test]
fn the_type_tests_follow_jinjas_meanings() {
    let config = json!({"i":3,"f":1.5,"b":true,"s":"x","n":null});
    let eval = |t: &str| evaluate_page(t, config.clone()).unwrap();
    assert_eq!(eval("{{ config['i'] is integer }}"), json!(true));
    assert_eq!(eval("{{ config['f'] is integer }}"), json!(false));
    // Jinja's `integer` test refuses a boolean; its `number` test does not.
    assert_eq!(eval("{{ config['b'] is integer }}"), json!(false));
    assert_eq!(eval("{{ config['b'] is number }}"), json!(true));
    assert_eq!(eval("{{ config['b'] is boolean }}"), json!(true));
    assert_eq!(eval("{{ config['i'] is boolean }}"), json!(false));
    assert_eq!(eval("{{ config['f'] is number }}"), json!(true));
    assert_eq!(eval("{{ config['s'] is number }}"), json!(false));
    assert_eq!(eval("{{ config['n'] is integer }}"), json!(false));
    assert_eq!(eval("{{ config['absent'] is integer }}"), json!(false));
    // Conditional worker count.
    let workers = "{{ config['num_workers'] if (config.get('num_workers') is integer and config['num_workers'] is not boolean and config['num_workers'] >= 1) else 3 }}";
    assert_eq!(
        evaluate_page(workers, json!({"num_workers":7})).unwrap(),
        json!(7)
    );
    assert_eq!(
        evaluate_page(workers, json!({"num_workers":true})).unwrap(),
        json!(3)
    );
    assert_eq!(
        evaluate_page(workers, json!({"num_workers":0})).unwrap(),
        json!(3)
    );
    assert_eq!(evaluate_page(workers, json!({})).unwrap(), json!(3));
    assert!(Template::parse_page("{{ config['i'] is mapping }}").is_ok());
}

#[test]
fn join_turns_a_list_value_into_one_string() {
    let partition = json!({"parent_id":[1, "b", true], "single":"x", "mixed":[[1]]});
    let (empty, config) = (Map::new(), Map::new());
    let context = Context {
        config: &config,
        partition: partition.as_object().unwrap(),
        interval: &empty,
        state: &empty,
        now: parse_datetime("2026-09-27T12:34:56Z").unwrap(),
    };
    let render = |template: &str| Template::parse(template)?.render(&context);
    assert_eq!(
        render("{{ stream_slice['parent_id'] | join(',') }}").unwrap(),
        "1,b,True"
    );
    assert_eq!(
        render("ids={{ stream_partition['parent_id'] | join(\"|\") }}").unwrap(),
        "ids=1|b|True"
    );
    assert_eq!(
        render("{{ stream_slice['parent_id'] | join('') }}").unwrap(),
        "1bTrue"
    );
    // A value that is not a list, or holds a list, is refused when it is read.
    assert!(render("{{ stream_slice['single'] | join(',') }}").is_err());
    assert!(render("{{ stream_slice['mixed'] | join(',') }}").is_err());
    // Only a listed filter, a literal separator and a short one.
    // A variable the context does not offer is refused; the rest is Jinja.
    assert!(Template::parse("{{ stream_slice['parent_id'] | join(sep) }}").is_err());
    for accepted in [
        "{{ stream_slice['parent_id'] | join(',') | capitalize }}",
        "{{ stream_slice['parent_id'] | capitalize }}",
    ] {
        assert!(Template::parse(accepted).is_ok(), "{accepted}");
    }
    // A secret config list is still a config read for every secret check.
    assert_eq!(
        Template::parse("{{ config['keys'] | join(',') }}")
            .unwrap()
            .config_keys(),
        vec!["keys"]
    );
}

#[test]
fn a_defaulted_first_config_key_still_counts_as_a_config_read() {
    for template in [
        "{{ config.get('credentials', {}).get('client_secret') }}",
        "{{ (config.get('credentials') or {}).get('client_secret') }}",
    ] {
        let parsed = Template::parse_page(template).unwrap();
        assert_eq!(parsed.config_keys(), vec!["credentials"], "{template}");
    }
    // A defaulted key need not exist, so it is never a required one.
    assert!(
        Template::parse_page("{{ config.get('credentials', {}).get('x') }}")
            .unwrap()
            .required_config_keys()
            .is_empty()
    );
}

#[test]
fn config_get_with_a_default_uses_it_only_when_the_key_is_absent() {
    let config = json!({"workers": 3, "off": false, "empty": null});
    for (template, expected) in [
        ("{{ config.get('workers', 14) }}", json!(3)),
        ("{{ config.get('absent', 14) }}", json!(14)),
        ("{{ config.get('absent', 'eu') }}", json!("eu")),
        ("{{ config.get('absent', true) }}", json!(true)),
        ("{{ config.get('absent', None) }}", Value::Null),
        // A key that is present keeps its value, even `false` or `null`.
        ("{{ config.get('off', true) }}", json!(false)),
        ("{{ config.get('empty', 5) }}", Value::Null),
    ] {
        assert_eq!(
            evaluate(template, config.clone(), json!({})).unwrap(),
            expected,
            "{template}"
        );
    }
    // A function that is not a CDK macro, and a key that is not a literal, are refused.
    for rejected in ["{{ config.get('a', foo()) }}", "{{ config.get(a, 1) }}"] {
        assert!(Template::parse(rejected).is_err(), "{rejected}");
    }
    for accepted in ["{{ config.get('a', {}) }}", "{{ config.get('a', []) }}"] {
        assert!(Template::parse(accepted).is_ok(), "{accepted}");
    }
    let template = Template::parse("{{ config.get('workers', 14) }}").unwrap();
    assert!(
        template.config_only(),
        "it reads configuration and nothing else"
    );
    assert_eq!(template.config_keys(), vec!["workers"]);
    assert!(
        template.required_config_keys().is_empty(),
        "a key with a default is not required"
    );
}

#[test]
fn a_filter_may_test_membership_in_a_literal_list_and_a_parameter_list() {
    let template = Template::parse_page(
        "{{ record.status in ['active', 'expired'] and record.serviceName in parameters.serviceNames }}",
    )
    .unwrap();
    assert!(template.record_filter_condition_ok());
    assert_eq!(template.parameter_keys(), vec!["serviceNames".to_owned()]);
    for rejected in [
        "{{ record.a in [['x']] }}",
        "{{ record.a in ['x' }}",
        "{{ record.a in [,] }}",
        "{{ record.a in [foo] }}",
    ] {
        assert!(Template::parse_page(rejected).is_err(), "{rejected}");
    }
}

#[test]
fn a_record_filter_condition_may_use_get_length_and_a_parameter_comparison() {
    for condition in [
        "{{ record.get(\"permissionLevel\") }}",
        "{{ record['fields'] | length > 0}}",
        "{{ record['id'] == parameters.table_id }}",
    ] {
        let template = Template::parse_page(condition)
            .unwrap_or_else(|_| panic!("parse_page rejected {condition}"));
        assert!(template.record_filter_condition_ok(), "{condition}");
    }
}

#[test]
fn a_record_filter_keeps_the_forms_only_the_engine_read_before() {
    for condition in [
        "{{ record.lastUpdatedAt is defined }}",
        "{{ record.tags is sequence }}",
        "{{ record.meta is mapping }}",
        "{{ record['name'].startswith(config['prefix']) }}",
    ] {
        let template = Template::parse_page(condition)
            .unwrap_or_else(|_| panic!("parse_page rejected {condition}"));
        assert!(!template.uses_engine(), "{condition}");
        assert!(template.record_filter_condition_ok(), "{condition}");
    }
    let refused = Template::parse_page("{{ record.name is string }}").unwrap();
    assert!(!refused.record_filter_condition_ok());
}

#[test]
fn a_type_condition_reads_the_raw_schema_and_decides_by_its_fields() {
    let config = Map::new();
    let context = Context {
        config: &config,
        partition: &Map::new(),
        interval: &Map::new(),
        state: &Map::new(),
        now: parse_datetime("2026-09-27T12:34:56Z").unwrap(),
    };
    let date_time = json!({"options": {"result": {"type": "dateTime"}}});
    let plain = json!({"options": {}});
    for (condition, schema, expected) in [
        (
            "{{ raw_schema['options']['result']['type'] == 'dateTime' }}",
            &date_time,
            true,
        ),
        (
            "{{ raw_schema['options']['result']['type'] == 'date' }}",
            &date_time,
            false,
        ),
        (
            "{{ raw_schema['options']['result'] == None }}",
            &plain,
            true,
        ),
        (
            "{{ raw_schema['options']['result'] == None }}",
            &date_time,
            false,
        ),
        ("{{ not raw_schema['options']['result'] }}", &plain, true),
        (
            "{{ not raw_schema['options']['result'] }}",
            &date_time,
            false,
        ),
        (
            "{{ raw_schema['options']['result']['type'] in ['date', 'dateTime'] }}",
            &date_time,
            true,
        ),
        (
            "{{ raw_schema['options']['result']['type'] in ['date'] }}",
            &date_time,
            false,
        ),
    ] {
        let template = Template::parse_type_condition(condition)
            .unwrap_or_else(|_| panic!("rejected {condition}"));
        assert_eq!(
            template.type_condition_holds(&context, schema).unwrap(),
            expected,
            "{condition}"
        );
    }
    for rejected in [
        "{{ record.a == 1 }}",
        "{{ response.a == 1 }}",
        "{{ parameters.a == 1 }}",
    ] {
        assert!(
            Template::parse_type_condition(rejected).is_err(),
            "{rejected}"
        );
    }
    assert!(
        !Template::parse_page("{{ raw_schema.a }}")
            .unwrap()
            .record_filter_condition_ok()
    );
}

#[test]
fn a_component_mapping_value_reads_components_values_the_slice_and_the_config() {
    let config = json!({"add_base_id": true}).as_object().unwrap().clone();
    let partition = json!({
        "base_id": "app1",
        "extra_fields": {"name": " My Base "},
        "components_values": {"name": "Tbl One", "id": "tbl9", "nested": {"k": 3}}
    })
    .as_object()
    .unwrap()
    .clone();
    let context = Context {
        config: &config,
        partition: &partition,
        interval: &Map::new(),
        state: &Map::new(),
        now: parse_datetime("2026-09-27T12:34:56Z").unwrap(),
    };
    let render = |text: &str| Template::parse(text).and_then(|t| t.render(&context));
    let template = "{% if config.get('add_base_id', false) %}{{ stream_slice.extra_fields.name.replace(' ', '_').lower().strip() }}/{{ stream_slice.base_id }}/{{ components_values.name.replace(' ', '_').lower().strip() }}/{{ components_values.id }}{% else %}{{ components_values.id }}{% endif %}";
    assert_eq!(render(template).unwrap(), "_my_base_/app1/tbl_one/tbl9");
    assert_eq!(
        render("{{ components_values['name'] }}|{{ components_values.nested.k }}").unwrap(),
        "Tbl One|3"
    );
    assert_eq!(
        Template::parse("{{ components_values.nested }}")
            .unwrap()
            .value(&context)
            .unwrap(),
        json!({"k": 3})
    );
    // A missing value fails the render rather than rendering as empty text.
    assert!(render("{{ components_values.absent }}").is_err());
    assert!(render("{{ stream_slice.extra_fields.absent }}").is_err());
    for rejected in [
        "{{ components_values. }}",
        "{{ components_values..a }}",
        "{{ components_values.a-b }}",
    ] {
        assert!(Template::parse(rejected).is_err(), "{rejected}");
    }
    let template =
        Template::parse("{{ components_values.name }}/{{ stream_slice.base_id }}").unwrap();
    assert_eq!(template.component_paths(), vec![vec!["name".to_owned()]]);
}

#[test]
fn python_string_methods_work_on_a_value() {
    let record = json!({"formula": "ARRAYCOMPACT(values)", "name": "  My Base Name ", "n": 3});
    let empty = json!({});
    let page = Page {
        response: &empty,
        headers: &empty,
        last_record: &empty,
        record: &record,
        last_page_size: 0,
        last_page_token_value: None,
        page_size: None,
        parameters: &empty,
    };
    let config = Map::new();
    let context = Context {
        config: &config,
        partition: &Map::new(),
        interval: &Map::new(),
        state: &Map::new(),
        now: parse_datetime("2026-09-27T12:34:56Z").unwrap(),
    };
    for (text, expected) in [
        (
            "{{ record['formula'].startswith('ARRAYCOMPACT') }}",
            json!(true),
        ),
        ("{{ record['formula'].startswith('SUM') }}", json!(false)),
        ("{{ not record['formula'].startswith('SUM') }}", json!(true)),
        ("{{ record.formula.endswith('(values)') }}", json!(true)),
        ("{{ record.name.strip() }}", json!("My Base Name")),
        (
            "{{ record.name.strip().replace(' ', '_').lower() }}",
            json!("my_base_name"),
        ),
        ("{{ record.name.upper().strip() }}", json!("MY BASE NAME")),
        ("{{ record.name.replace(' ', '') }}", json!("MyBaseName")),
    ] {
        let template = Template::parse_page(text).unwrap_or_else(|_| panic!("{text}"));
        assert_eq!(
            template.page_value(&context, &page).unwrap(),
            expected,
            "{text}"
        );
    }
    for rejected in [
        "{{ record.name.startswith() }}",
        "{{ record.name.startswith('a', 'b') }}",
        "{{ record.name.replace(' ') }}",
        "{{ record.name.replace('', 'x') }}",
        "{{ record.name.nosuchmethod() }}",
        "{{ record.name.lower(1) }}",
    ] {
        assert!(Template::parse_page(rejected).is_err(), "{rejected}");
    }
    // A non-literal argument is an expression of the page grammar: the form is native.
    let text_argument = Template::parse_page("{{ record.name.startswith(record.name) }}").unwrap();
    assert!(!text_argument.uses_engine());
    assert_eq!(
        text_argument.page_value(&context, &page).unwrap(),
        json!(true)
    );
    // A method on something that is not text fails the evaluation instead of guessing.
    let number = Template::parse_page("{{ record.n.startswith('3') }}").unwrap();
    assert!(number.page_value(&context, &page).is_err());
}

#[test]
fn a_dict_literal_is_a_constant_value() {
    let template = Template::parse_page(
        "{{ {'type': ['null', 'string'], 'n': 1, 'ok': True, 'x': None, 'o': {'a': 'b'}} }}",
    )
    .unwrap();
    let config = Map::new();
    let context = Context {
        config: &config,
        partition: &Map::new(),
        interval: &Map::new(),
        state: &Map::new(),
        now: parse_datetime("2026-09-27T12:34:56Z").unwrap(),
    };
    let empty = json!({});
    let page = Page {
        response: &empty,
        headers: &empty,
        last_record: &empty,
        record: &empty,
        last_page_size: 0,
        last_page_token_value: None,
        page_size: None,
        parameters: &empty,
    };
    assert_eq!(
        template.record_value(&context, &page).unwrap(),
        json!({"type":["null","string"],"n":1,"ok":true,"x":null,"o":{"a":"b"}})
    );
    assert!(template.record_value_context_ok());
    for rejected in ["{{ {'a': 1 }", "{{ {'a' 1} }}"] {
        assert!(Template::parse_page(rejected).is_err(), "{rejected}");
    }
    // A dict with a config value in it is a config read; a key that is not text fails when
    // it is evaluated, and the last of two equal keys wins, as in Python.
    assert_eq!(
        Template::parse_page("{{ {'a': config.x} }}")
            .unwrap()
            .config_keys(),
        ["x"]
    );
    assert!(Template::parse_page("{{ {1: 'a'} }}").is_ok());
    assert!(Template::parse_page("{{ {'a': 1, 'a': 2} }}").is_ok());
}

#[test]
fn only_a_record_filter_condition_may_read_parameters() {
    let template = Template::parse_page("{{ record.a in parameters.ids }}").unwrap();
    assert!(template.record_filter_condition_ok());
    assert!(!template.record_filter_context_ok());
    assert!(Template::parse_page("{{ record.a in ['x', 'y',] }}").is_ok());
}

#[test]
fn a_record_value_can_take_a_piece_of_a_string_after_split() {
    let record = json!({"datetime": {"date": "2026-01-02 03:04:05.000000"}, "n": 7});
    let empty = json!({});
    let page = Page {
        response: &empty,
        headers: &empty,
        last_record: &empty,
        record: &record,
        last_page_size: 0,
        last_page_token_value: None,
        page_size: None,
        parameters: &empty,
    };
    let context = Context {
        config: &Map::new(),
        partition: &Map::new(),
        interval: &Map::new(),
        state: &Map::new(),
        now: parse_datetime("2026-09-27T12:34:56Z").unwrap(),
    };
    for (template, expected) in [
        (
            r#"{{ record["datetime"]["date"].split(".")[0] }}"#,
            json!("2026-01-02 03:04:05"),
        ),
        (
            r#"{{ record["datetime"]["date"].split(".")[1] }}"#,
            json!("000000"),
        ),
        (
            r#"{{ record["datetime"]["date"].split(".")[5] }}"#,
            Value::Null,
        ),
        (r#"{{ record["n"].split(".")[0] }}"#, Value::Null),
    ] {
        let parsed = Template::parse_record_value(template).unwrap();
        assert_eq!(
            parsed.record_value(&context, &page).unwrap(),
            expected,
            "{template}"
        );
    }
    // A record transformation has no `response`: a read of one is refused when it is read.
    assert!(Template::parse_record_value(r#"{{ response["a"].split(".")[0] }}"#).is_err());
    for accepted in [
        r#"{{ record["a"].split("")[0] }}"#,
        r#"{{ record["a"].split(config["s"])[0] }}"#,
        r#"{{ record["a"].split(".")[-1] }}"#,
    ] {
        assert!(Template::parse_record_value(accepted).is_ok(), "{accepted}");
    }
}

#[test]
fn the_cdk_spellings_of_the_partition_and_the_clock_evaluate() {
    for (template, expected) in [
        ("{{ stream_partition['country'] }}", json!("IE")),
        ("{{ stream_slice['country'] }}", json!("IE")),
        ("{{ stream_slice.country }}", json!("IE")),
        ("{{ stream_slice.start_time }}", json!("2026-09-27")),
        // A datetime renders as Python's `str(datetime)`, as the CDK writes it.
        ("{{ now_utc() }}", json!("2026-09-27 12:34:56+00:00")),
        (
            "{{ now_utc().strftime('%Y-%m-%dT%H:%M:%SZ') }}",
            json!("2026-09-27T12:34:56Z"),
        ),
        ("{{ now_utc().strftime('%Y-%m-%d') }}", json!("2026-09-27")),
        (
            "/locations/{{ stream_partition['country'] }}",
            json!("/locations/IE"),
        ),
    ] {
        assert_eq!(
            evaluate(template, json!({}), json!({})).unwrap(),
            expected,
            "{template}"
        );
    }
    // The engine reads any date format and `isoformat`, and a config read inside a
    // call is still a config read.
    for accepted in [
        "{{ now_utc().strftime('%A') }}",
        "{{ now_utc().strftime(config['f']) }}",
        "{{ now_utc().isoformat() }}",
    ] {
        assert!(Template::parse(accepted).is_ok(), "{accepted}");
    }
    assert!(
        Template::parse("{{ now_utc() }}").unwrap().reads_clock(),
        "now_utc() reads the clock"
    );
}

#[test]
fn approved_contexts_preserve_scalar_and_array_values() {
    let config = json!({"key":"value", "country_ids":["IE","BR"]});
    for (template, expected) in [
        ("{{ config['key'] }}", json!("value")),
        ("{{ config.get('key') }}", json!("value")),
        ("{{ config.country_ids }}", json!(["IE", "BR"])),
        ("{{ stream_partition.country }}", json!("IE")),
        ("{{ stream_interval.start_time }}", json!("2026-09-27")),
        ("{{ stream_state['cursor'] }}", json!(123)),
    ] {
        assert_eq!(
            evaluate(template, config.clone(), json!({"cursor":123})).unwrap(),
            expected
        );
    }
    assert_eq!(
        evaluate("prefix-{{ config['key'] }}", config, json!({})).unwrap(),
        "prefix-value"
    );
    assert_eq!(
        Template::parse("{{ config.get('api_key') }}")
            .unwrap()
            .sole_config_key(),
        Some("api_key")
    );
}

#[test]
fn the_clock_moves_by_one_fixed_duration() {
    // `evaluate` runs at 2026-09-27T12:34:56Z.
    for (template, expected) in [
        (
            "{{ (today_utc() - duration('P1D')).strftime('%Y-%m-%d') }}",
            "2026-09-26",
        ),
        (
            "{{ (now_utc() - duration('PT2H')).strftime('%Y-%m-%dT%H:%M:%SZ') }}",
            "2026-09-27T10:34:56Z",
        ),
        (
            "{{ (now_utc() + duration('P2D')) }}",
            "2026-09-29 12:34:56+00:00",
        ),
    ] {
        assert_eq!(
            evaluate(template, json!({}), json!({})).unwrap(),
            expected,
            "{template}"
        );
        assert!(Template::parse(template).unwrap().reads_clock());
    }
    for accepted in [
        "{{ (config['d'] - duration('P1D')) }}",
        "{{ (today_utc() - duration(config['x'])) }}",
        "{{ (today_utc() - duration('P1D')).strftime('%A') }}",
        "{{ (today_utc() - duration('P1D')).isoformat() }}",
        "{{ (today_utc() - duration('P0D')) }}",
    ] {
        assert!(Template::parse(accepted).is_ok(), "{accepted}");
    }
}

#[test]
fn the_run_clock_renders_with_its_microseconds_as_python_writes_a_datetime() {
    let now = parse_datetime("2026-09-27T12:34:56.123456Z").unwrap();
    let context = Context {
        config: &Map::new(),
        partition: &Map::new(),
        interval: &Map::new(),
        state: &Map::new(),
        now,
    };
    let value = |template: &str| Template::parse(template).unwrap().value(&context).unwrap();
    assert_eq!(
        value("{{ now_utc() }}"),
        json!("2026-09-27 12:34:56.123456+00:00")
    );
    assert_eq!(value("{{ now_utc().strftime('%f') }}"), json!("123456"));
    // The text reads back as the same instant, as a cursor bound reads it.
    assert_eq!(
        parse_datetime("2026-09-27 12:34:56.123456+00:00").unwrap(),
        now
    );
}

#[test]
fn a_bare_date_shift_is_a_date_and_a_digit_text_is_not_an_epoch() {
    // `evaluate` runs at 2026-09-27T12:34:56Z. A date minus a duration is a date.
    assert_eq!(
        evaluate("{{ today_utc() - duration('P1D') }}", json!({}), json!({})).unwrap(),
        "2026-09-26"
    );
    assert_eq!(
        evaluate("{{ str_to_datetime('20240105') }}", json!({}), json!({})).unwrap(),
        "2024-01-05 00:00:00+00:00"
    );
    // `isoparse` has no epoch reading: other digit runs are not dates.
    for text in ["2024", "1700000000", "12"] {
        assert!(
            evaluate(
                &format!("{{{{ str_to_datetime('{text}') }}}}"),
                json!({}),
                json!({})
            )
            .is_err(),
            "{text}"
        );
    }
    // The attribute form is an identifier, as in Jinja.
    for rejected in ["{{ config.a-b }}", "{{ config.1x }}"] {
        assert!(Template::parse(rejected).is_err(), "{rejected}");
    }
}

#[test]
fn a_date_text_is_sliced_read_and_moved() {
    let (empty, none) = (Map::new(), Value::Null);
    let interval = json!({"start_time":"2026-09-26T00:00:00Z"});
    let template = "{{ format_datetime(str_to_datetime(stream_interval.start_time[:10]) + duration('P1D'), '%Y-%m-%d') }}";
    for parse in [Template::parse_record_value, Template::parse] {
        let parsed = parse(template).unwrap();
        let context = Context {
            config: &empty,
            partition: &empty,
            interval: interval.as_object().unwrap(),
            state: &empty,
            now: chrono::DateTime::from_timestamp(0, 0).unwrap(),
        };
        let page = Page {
            response: &none,
            headers: &none,
            last_record: &none,
            record: &none,
            last_page_size: 0,
            last_page_token_value: None,
            page_size: None,
            parameters: &none,
        };
        assert_eq!(parsed.record_value(&context, &page).unwrap(), "2026-09-27");
    }
    assert!(Template::parse("{{ stream_interval.start_time[:100] }}").is_ok());
}

#[test]
fn the_attribute_form_reads_a_config_key_like_the_bracket_form() {
    let config = json!({"client_secret":"s","a-b":"d"});
    assert_eq!(
        evaluate("{{ config.client_secret }}", config.clone(), json!({})).unwrap(),
        "s"
    );
    assert_eq!(
        Template::parse("{{ config.client_secret }}")
            .unwrap()
            .sole_config_path(),
        Some("client_secret".to_owned())
    );
    // A dunder name, a method and a nested attribute are not keys.
    for rejected in ["{{ config.__class__ }}", "{{ config.items }}"] {
        assert!(
            evaluate(rejected, config.clone(), json!({})).is_err(),
            "{rejected}"
        );
    }
    // A chain of attributes is a chain of keys, and a key that is not there is no value.
    assert_eq!(
        evaluate("{{ config.a.b.c.d.e }}", config.clone(), json!({})).unwrap(),
        Value::Null
    );
}

#[test]
fn app_store_connect_start_date_template_reads() {
    let template = "{%- if 'sales_reports_start_date' in config and config['sales_reports_start_date'] and config['sales_reports_start_date'] != 'None' -%} {{- config['sales_reports_start_date'] -}} {%- else -%} {{- (today_utc() - duration('P365D')).strftime('%Y-%m-%d') -}} {%- endif -%}";
    assert_eq!(
        evaluate(
            template,
            json!({"sales_reports_start_date":"2026-01-05"}),
            json!({})
        )
        .unwrap(),
        "2026-01-05"
    );
    assert_eq!(
        evaluate(
            template,
            json!({"sales_reports_start_date":"None"}),
            json!({})
        )
        .unwrap(),
        "2025-09-27"
    );
    assert_eq!(
        evaluate(template, json!({}), json!({})).unwrap(),
        "2025-09-27"
    );
}

#[test]
fn a_set_variable_stands_for_its_expression_and_whitespace_control_trims() {
    let template = "{%- set skip_dates = config['skip'] if ('skip' in config and config['skip']) else [] -%} {{ '2099-01-01' if stream_interval.start_time[:10] in skip_dates else stream_interval.start_time }}";
    let (empty, none) = (Map::new(), Value::Null);
    let _ = (&empty, &none);
    for (config, expected) in [
        (json!({"skip":["2026-09-26"]}), "2099-01-01"),
        (json!({"skip":["2020-01-01"]}), "2026-09-26T00:00:00Z"),
        (json!({"skip":[]}), "2026-09-26T00:00:00Z"),
        (json!({}), "2026-09-26T00:00:00Z"),
    ] {
        let parsed = Template::parse(template).unwrap();
        let interval = json!({"start_time":"2026-09-26T00:00:00Z"});
        let context = Context {
            config: config.as_object().unwrap(),
            partition: &empty,
            interval: interval.as_object().unwrap(),
            state: &empty,
            now: chrono::DateTime::from_timestamp(0, 0).unwrap(),
        };
        assert_eq!(parsed.render(&context).unwrap(), expected, "{config}");
    }
    assert_eq!(
        super::blocks::strip_whitespace_control("a  {%- if x -%}  b  {{- y -}}  c"),
        "a{% if x %}b{{ y }}c"
    );
    // A variable is a plain name, set once before it is read, and is gone afterwards.
    for rejected in [
        "{% set config = 1 %}{{ config }}",
        "{% set 1x = 1 %}",
        "{% set a b = 1 %}",
        "{{ undefined_name }}",
    ] {
        assert!(Template::parse(rejected).is_err(), "{rejected}");
    }
}

#[test]
fn months_comparisons_and_config_membership_read_in_a_request_template() {
    // `evaluate` runs at 2026-09-27T12:34:56Z.
    for (template, expected) in [
        (
            "{{ (today_utc() - duration('P11M')).strftime('%Y-%m') ~ '-01' }}",
            "2025-10-01",
        ),
        (
            "{{ (today_utc() + duration('P1Y')).strftime('%Y-%m-%d') }}",
            "2027-09-27",
        ),
        (
            "{{ 'y' if 'a' in config and config['a'] != 'None' else 'n' }}",
            "y",
        ),
        ("{{ 'y' if 'zz' in config else 'n' }}", "n"),
        ("{{ 'y' if config['a'] == 'v' else 'n' }}", "y"),
    ] {
        assert_eq!(
            evaluate(template, json!({"a":"v"}), json!({})).unwrap(),
            expected,
            "{template}"
        );
    }
    // Months clamp to the last day of a shorter month.
    assert!(Template::parse("{{ (today_utc() - duration('P0M')) }}").is_ok());
    assert!(Template::parse("{{ (today_utc() - duration('P1201M')) }}").is_ok());
    // Membership names a key, and nothing else of the config.
    assert!(Template::parse("{{ 'a' in config['b'] }}").is_ok());
    assert!(Template::parse("{{ config in 'a' }}").is_err());
    // A condition that asks for the key guards the reads beside it.
    assert!(
        Template::parse("{% if 'a' in config and config['a'] %}{{ config['a'] }}{% endif %}")
            .unwrap()
            .required_config_keys()
            .is_empty()
    );
    assert_eq!(
        Template::parse("{% if config['a'] %}x{% endif %}")
            .unwrap()
            .required_config_keys(),
        vec!["a"]
    );
}

#[test]
fn an_if_block_renders_the_branch_its_condition_selects() {
    let block =
        "{% if config.get('start') %}after:{{ format_datetime(config['start'], '%s') }}{% endif %}";
    assert_eq!(
        evaluate(block, json!({"start":"1970-01-02"}), json!({})).unwrap(),
        "after:86400"
    );
    assert_eq!(evaluate(block, json!({}), json!({})).unwrap(), "");
    let both = "a{% if config.get('x') %}yes {{ config['x'] }}{% else %}no{% endif %}z";
    assert_eq!(
        evaluate(both, json!({"x":"1"}), json!({})).unwrap(),
        "ayes 1z"
    );
    assert_eq!(evaluate(both, json!({}), json!({})).unwrap(), "anoz");
    // The guarded read is not required; the condition is.
    let template = Template::parse(block).unwrap();
    assert!(template.required_config_keys().is_empty());
    assert_eq!(template.config_keys(), vec!["start", "start"]);
    assert_eq!(
        Template::parse("{% if config['x'] %}a{% endif %}")
            .unwrap()
            .required_config_keys(),
        vec!["x"]
    );
    // Blocks nest and take `elif`, as in Jinja.
    for accepted in [
        "{% if config.get('a') %}{% if config.get('b') %}x{% endif %}{% endif %}",
        "{% if config.get('a') %}x{% elif config.get('b') %}y{% endif %}",
    ] {
        assert!(Template::parse(accepted).is_ok(), "{accepted}");
    }
    for rejected in [
        "{% if config.get('a') %}x",
        "{% if %}x{% endif %}",
        "{% for i in config %}x{% endfor %}",
        "{% if config.get('a') %}x{% else %}y{% else %}z{% endif %}",
        "{% set a = config['x'] %}{% set a %}",
    ] {
        assert!(Template::parse(rejected).is_err(), "{rejected}");
    }
    // The count of blocks is bounded (sixteen `if`s, each with its `endif`).
    let many = |n: usize| "{% if config.get('a') %}x{% endif %}".repeat(n);
    assert!(Template::parse(&many(16)).is_ok());
    assert!(Template::parse(&many(17)).is_err());
    // A pagination field is one expression; a record value may hold blocks, as in Jinja.
    assert!(Template::parse_page("{% if config.get('a') %}x{% endif %}").is_err());
    assert!(Template::parse_record_value("{% if config.get('a') %}x{% endif %}").is_ok());
}

#[test]
fn conditional_only_evaluates_the_selected_branch() {
    let expression = "{{ stream_state['cursor'] if config.get('resume') else config['start'] }}";
    assert_eq!(
        evaluate(
            expression,
            json!({"resume":true}),
            json!({"cursor":"2026-09-26"})
        )
        .unwrap(),
        "2026-09-26"
    );
    assert_eq!(
        evaluate(
            expression,
            json!({"resume":false,"start":"2026-01-01"}),
            json!({})
        )
        .unwrap(),
        "2026-01-01"
    );
    assert_eq!(
        evaluate(expression, json!({"start":"2026-01-01"}), json!({})).unwrap(),
        "2026-01-01"
    );
    assert_eq!(
        Template::parse(expression).unwrap().required_config_keys(),
        vec!["start"]
    );
}

#[test]
fn open_exchange_rates_path_uses_config_on_first_run_and_numeric_state_on_resume() {
    let expression = "{{ format_datetime( config['start_date'] if not stream_state else stream_state['timestamp'], '%Y-%m-%d' ) }}";
    assert_eq!(
        evaluate(expression, json!({"start_date":"2026-09-01"}), json!({})).unwrap(),
        "2026-09-01"
    );
    assert_eq!(
        evaluate(
            expression,
            json!({"start_date":"2026-09-01"}),
            json!({"timestamp":1788210000})
        )
        .unwrap(),
        "2026-08-31"
    );
}

#[test]
fn utc_helpers_are_deterministic_and_do_not_read_the_system_clock() {
    assert_eq!(
        evaluate("{{ today_utc() }}", json!({}), json!({})).unwrap(),
        "2026-09-27"
    );
    assert_eq!(
        evaluate(
            "{{ format_datetime(config['date'], '%Y-%m-%d') }}",
            json!({"date":"2026-09-27T01:00:00+02:00"}),
            json!({})
        )
        .unwrap(),
        "2026-09-26"
    );
    assert_eq!(
        evaluate(
            "{{ format_datetime(config['date'], '%Y-%m-%dT%H:%M:%S.%fZ') }}",
            json!({"date":"2026-09-27T12:34:56.123456789Z"}),
            json!({}),
        )
        .unwrap(),
        "2026-09-27T12:34:56.123456Z"
    );
}

#[test]
fn unsupported_scripting_and_malformed_templates_fail_safely() {
    // Valid templates outside the engine's supported set have their own error.
    for expression in [
        "{{ config.__class__ }}",
        "{{ arbitrary_code() }}",
        "{{ config.get('a', foo()) }}",
    ] {
        let error = Template::parse(expression).expect_err("must reject");
        assert_eq!(error, ExecutionError::TemplateUnsupported, "{expression}");
        assert_eq!(error.to_string(), "RNL-EXECUTION-TEMPLATE-UNSUPPORTED");
    }
    // Text no template reader accepts keeps the template error.
    for expression in [
        "{% for item in config %}",
        "{{ config['key']",
        "unmatched }}",
    ] {
        let error = Template::parse(expression).expect_err("must reject");
        assert_eq!(error, ExecutionError::Template, "{expression}");
        assert_eq!(error.to_string(), "RNL-EXECUTION-TEMPLATE");
    }
}

#[test]
fn arrays_cannot_be_rendered_as_request_scalars_and_size_is_bounded() {
    assert!(
        evaluate(
            "prefix-{{ config.country_ids }}",
            json!({"country_ids":[1,2]}),
            json!({})
        )
        .is_err()
    );
    assert!(Template::parse(&"x".repeat(16_385)).is_err());
    assert!(
        evaluate(
            "prefix-{{ config['key'] }}",
            json!({"key":"x".repeat(16_384)}),
            json!({})
        )
        .is_err()
    );
}

#[test]
fn page_grammar_reads_the_page_and_combines_values_only_in_page_fields() {
    let response =
        json!({"data":{"next":"n2","has_more":false,"list":[{"id":"a"}]},"@odata.nextLink":"/x"});
    let headers =
        json!({"x-cursor":"h1","link":{"next":{"url":"https://example.invalid/2","rel":"next"}}});
    let last_record = json!({"id":42});
    let parameters = json!({"cursor_key":"next"});
    let page = Page {
        response: &response,
        headers: &headers,
        last_record: &last_record,
        record: &last_record,
        last_page_size: 3,
        last_page_token_value: None,
        page_size: Some(5),
        parameters: &parameters,
    };
    let config = json!({"limit":5});
    let context = Context {
        config: config.as_object().unwrap(),
        partition: &Map::new(),
        interval: &Map::new(),
        state: &Map::new(),
        now: parse_datetime("2026-09-27T00:00:00Z").unwrap(),
    };
    for (template, expected) in [
        ("{{ response.data.next }}", json!("n2")),
        ("{{ response['data']['list'][0]['id'] }}", json!("a")),
        ("{{ response.get('data').get('next') }}", json!("n2")),
        ("{{ response['@odata.nextLink'] }}", json!("/x")),
        ("{{ response.data.missing }}", Value::Null),
        ("{{ headers['X-Cursor'] }}", json!("h1")),
        (
            "{{ headers.link.next.url }}",
            json!("https://example.invalid/2"),
        ),
        ("{{ last_record['id'] }}", json!(42)),
        ("{{ parameters['cursor_key'] }}", json!("next")),
        ("{{ response.data.has_more is false }}", json!(true)),
        ("{{ response.data.next is not none }}", json!(true)),
        ("{{ 'next' not in headers['link'] }}", json!(false)),
        ("{{ 'n' in response.data.next }}", json!(true)),
        ("{{ last_page_size < page_size }}", json!(true)),
        ("{{ last_page_size >= config['limit'] }}", json!(false)),
        (
            "{{ last_page_size == 3.0 and not response.data.has_more }}",
            json!(true),
        ),
        (
            "{{ response.data.missing or response.data.next }}",
            json!("n2"),
        ),
        (
            "{{ response.data.next if response.data.has_more else none }}",
            Value::Null,
        ),
        // Python's `.get(key, default)`: the default stands in only when the
        // key is absent, and `[-n]` counts from the end of a list.
        ("{{ response.get('missing', {}) }}", json!({})),
        (
            "{{ response.get('data', {}).get('next', {}) }}",
            json!("n2"),
        ),
        (
            "{{ response.get('nope', {}).get('next', 'dflt') }}",
            json!("dflt"),
        ),
        (
            "{{ response.get('data', {}).get('list', [])[-1].get('id') }}",
            json!("a"),
        ),
        (
            "{{ response.get('data', {}).get('list', [])[-2] }}",
            Value::Null,
        ),
        (
            "{{ not response.get('data', {}).get('absent', {}) }}",
            json!(true),
        ),
        (
            "{{ response.get('data', {}).get('list', [])[-1].get('id') if response.get('data') else None }}",
            json!("a"),
        ),
        ("{{ response.get('absent', 7) }}", json!(7)),
        ("{{ response.get('hasNext', {}) == False }}", json!(false)),
        ("{{ response.get('absent', {}) == False }}", json!(false)),
        ("{{ response.get('absent', False) == False }}", json!(true)),
        // Header names are case-insensitive, with or without a default.
        ("{{ headers.get('X-Cursor', 'none') }}", json!("h1")),
        ("{{ headers.get('X-Missing', 'none') }}", json!("none")),
    ] {
        let parsed = Template::parse_page(template).unwrap_or_else(|_| panic!("{template}"));
        assert_eq!(
            parsed.page_value(&context, &page).unwrap(),
            expected,
            "{template}"
        );
        // A page-only name is refused outside a page field; `parameters` is offered everywhere
        // (empty where none were declared), as in the CDK.
        if !template.contains("parameters[") {
            assert!(
                Template::parse(template).is_err(),
                "{template} outside a page field"
            );
        }
    }
    assert_eq!(
        Template::parse_page("{{ parameters.cursor_key == 'x' }}")
            .unwrap()
            .parameter_keys(),
        vec!["cursor_key"]
    );
    assert!(
        Template::parse_page("{{ last_page_size < page_size }}")
            .unwrap()
            .reads_page_size()
    );
    for template in [
        "{{ response.items }}",
        "{{ response.next-page }}",
        "{{ response[next] }}",
        "{{ stream_state['x'] }}",
        "{{ not stream_state }}",
        "prefix {{ response.next }}",
        "{{ response.a }}{{ response.b }}",
        "{{ response.get('a', {x}) }}",
        "{{ response.get('a', foo()) }}",
        "{{ response.get('a', {}, 1) }}",
        "{{ response[-x] }}",
    ] {
        assert!(Template::parse_page(template).is_err(), "{template}");
    }
    // Jinja the older grammar did not read: a chain of comparisons, a type test, a filter.
    for accepted in [
        "{{ response.next | tojson }}",
        "{{ 1 < 2 < 3 }}",
        "{{ response.next is defined }}",
        "{{ response[-0] }}",
    ] {
        assert!(Template::parse_page(accepted).is_ok(), "{accepted}");
    }
    // A present `null` is not replaced by the default, as in Python.
    let nulls = json!({"present": null});
    let page_with_null = Page {
        response: &nulls,
        ..page
    };
    assert_eq!(
        Template::parse_page("{{ response.get('present', 'dflt') }}")
            .unwrap()
            .page_value(&context, &page_with_null)
            .unwrap(),
        Value::Null
    );
    assert_eq!(
        Template::parse_page("{{ response.data < 1 }}")
            .unwrap()
            .page_value(&context, &page)
            .err(),
        Some(ExecutionError::Response)
    );
}

#[test]
fn last_page_token_value_reads_the_token_of_the_page_and_null_before_one() {
    let response = json!({"total": 6, "rows": [1, 2]});
    let empty = json!({});
    let token = json!(4);
    let page = Page {
        response: &response,
        headers: &empty,
        last_record: &empty,
        record: &empty,
        last_page_size: 2,
        last_page_token_value: Some(&token),
        page_size: Some(2),
        parameters: &empty,
    };
    let first = Page {
        last_page_token_value: None,
        ..page
    };
    let context = Context {
        config: &Map::new(),
        partition: &Map::new(),
        interval: &Map::new(),
        state: &Map::new(),
        now: parse_datetime("2026-09-27T00:00:00Z").unwrap(),
    };
    for (template, later, initial) in [
        ("{{ last_page_token_value }}", json!(4), Some(Value::Null)),
        ("{{ last_page_token_value or 0 }}", json!(4), Some(json!(0))),
        (
            "{{ last_page_token_value is none }}",
            json!(false),
            Some(json!(true)),
        ),
        // `None >= 6` is a type error in Python, so a comparison with no token refuses.
        (
            "{{ last_page_token_value >= response['total'] }}",
            json!(false),
            None,
        ),
    ] {
        let parsed = Template::parse_page(template).unwrap_or_else(|_| panic!("{template}"));
        assert!(!parsed.uses_engine(), "{template} reads natively");
        let value = |page: &Page<'_>| parsed.page_value(&context, page);
        assert_eq!(value(&page).unwrap(), later, "{template}");
        assert_eq!(value(&first).ok(), initial, "{template} on the first page");
        // A page-only name, refused outside a page field.
        assert!(
            Template::parse(template).is_err(),
            "{template} outside a page"
        );
    }
    // A string token reads back as the string it was.
    let text = json!("c2");
    let page = Page {
        last_page_token_value: Some(&text),
        ..page
    };
    assert_eq!(
        Template::parse_page("{{ last_page_token_value }}")
            .unwrap()
            .page_value(&context, &page)
            .unwrap(),
        json!("c2")
    );
}

#[test]
fn text_test_argument_reads_config_keys() {
    let template =
        Template::parse_response_predicate("{{ response.a.endswith(config['k']) }}").unwrap();
    assert_eq!(template.config_keys(), vec!["k".to_owned()]);
    // The config read is not a predicate read, so the predicate is refused.
    assert!(!template.response_predicate_ok());
    // Fail closed: a secret read inside the argument is not a plain read.
    let refs =
        crate::execution::SecretRefs::from_reference_set(&["k".to_owned()].into_iter().collect());
    assert!(template.plain_secret_reads(&refs).is_none());
}

#[test]
fn new_native_forms_keep_secret_analysis() {
    // The join of a config list names its key, and so does the default of an absent one.
    assert_eq!(
        Template::parse("{{ ','.join(config['in']) }}")
            .unwrap()
            .config_keys(),
        vec!["in".to_owned()]
    );
    assert_eq!(
        Template::parse("{{ ','.join(config.get('symbols', [])) }}")
            .unwrap()
            .config_keys(),
        vec!["symbols".to_owned()]
    );
    // A secret read inside a join is not a plain read, so the caller refuses it.
    let refs =
        crate::execution::SecretRefs::from_reference_set(&["in".to_owned()].into_iter().collect());
    assert!(
        Template::parse("{{ ','.join(config['in']) }}")
            .unwrap()
            .plain_secret_reads(&refs)
            .is_none()
    );
    // A day count reads the clock, with or without a format.
    assert!(
        Template::parse("{{ day_delta(-1) }}")
            .unwrap()
            .reads_clock()
    );
    assert!(
        Template::parse("{{ day_delta(-1, format='%Y-%m-%d') }}")
            .unwrap()
            .reads_clock()
    );
    // A reserved partition key (the request's page token) is never read natively.
    assert!(
        Template::parse("{{ stream_partition['__runnel_next_page_token'] }}")
            .is_ok_and(|template| template.uses_engine())
    );
}

#[test]
fn unlisted_neighbours_stay_on_the_engine() {
    // Each shape is one the native grammar does not take: the engine reads it, or its own
    // parse refuses it, and either way it is not native.
    for source in [
        "{{ 'a'.join(config['x'], config['y']) }}",
        "{{ day_delta(1 + 1) }}",
        "{{ 'x' | int(5) }}",
        "{{ (config['a'] if config['f'] else config['b']).get(config['k']) }}",
        "{{ (config['a'] or config['b']).get('k') }}",
    ] {
        assert!(
            Template::parse(source).map_or(true, |template| template.uses_engine()),
            "{source} must not read natively"
        );
    }
    assert!(
        Template::parse_record_value("{{ record['a'] | regex_search(config['p']) }}")
            .map_or(true, |template| template.uses_engine())
    );
}
