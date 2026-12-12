//! Connection block value checks: one check function for both roles.
use super::*;
use serde_json::json;

fn schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["api_key", "start_date"],
        "properties": {
            "api_key": {"type": "string", "secret": true},
            "start_date": {"type": "string", "format": "date"},
            "since": {"type": "string", "format": "date-time"},
            "site": {"type": "string", "format": "uri"},
            "page_size": {"type": "integer", "minimum": 1, "maximum": 500, "default": 100},
            "ratio": {"type": "number", "exclusiveMaximum": 1},
            "region": {"type": "string", "minLength": 2, "maxLength": 5, "pattern": "^[a-z]+$"},
            "mode": {"type": "string", "enum": ["fast", "safe"]},
            "retry": {"type": "boolean"},
            "credentials": {
                "type": "object",
                "additionalProperties": false,
                "required": ["kind"],
                "properties": {
                    "kind": {"type": "string"},
                    "token": {"type": "string", "secret": true}
                }
            }
        }
    })
}

fn check(config: Value, secrets: Value) -> Vec<(String, String, String)> {
    check_values(
        "tickets",
        &schema(),
        ValueRole::Source,
        config.as_object().unwrap(),
        secrets.as_object().unwrap(),
    )
    .into_iter()
    .map(|d| (d.code.to_owned(), d.path, d.message.to_owned()))
    .collect()
}

fn good_config() -> Value {
    json!({"start_date": "2026-01-01"})
}

fn good_secrets() -> Value {
    json!({"api_key": "projects/p/secrets/tickets_api_key/versions/1"})
}

#[test]
fn a_complete_set_of_values_passes() {
    assert_eq!(check(good_config(), good_secrets()), []);
    let mut config = good_config();
    config["credentials"] = json!({"kind": "token"});
    let secrets = json!({"api_key": "projects/p/secrets/k/versions/1", "credentials.token": "projects/p/secrets/t/versions/1"});
    assert_eq!(check(config, secrets), []);
}

/// One case per keyword, each naming the rule and its bound, with the pointer of the property.
#[test]
fn u5_t8_each_keyword_names_the_rule_and_the_bound() {
    let cases = [
        (
            "page_size",
            json!(5000),
            "page_size is 5000; the manifest tickets allows at most 500 (maximum).",
        ),
        (
            "page_size",
            json!(0),
            "page_size is 0; the manifest tickets allows at least 1 (minimum).",
        ),
        (
            "page_size",
            json!("ten"),
            "page_size is \"ten\"; the manifest tickets allows type integer (type).",
        ),
        (
            "ratio",
            json!(1),
            "ratio is 1; the manifest tickets allows less than 1 (exclusiveMaximum).",
        ),
        (
            "region",
            json!("a"),
            "region is \"a\"; the manifest tickets allows at least 2 characters (minLength).",
        ),
        (
            "region",
            json!("abcdefg"),
            "region is \"abcdefg\"; the manifest tickets allows at most 5 characters (maxLength).",
        ),
        (
            "region",
            json!("AB"),
            "region is \"AB\"; the manifest tickets allows values matching ^[a-z]+$ (pattern).",
        ),
        (
            "mode",
            json!("slow"),
            "mode is \"slow\"; the manifest tickets allows one of \"fast\", \"safe\" (enum).",
        ),
        (
            "retry",
            json!("yes"),
            "retry is \"yes\"; the manifest tickets allows type boolean (type).",
        ),
        (
            "start_date",
            json!("2026-13-01"),
            "start_date is \"2026-13-01\"; the manifest tickets allows a date (format).",
        ),
        (
            "since",
            json!("yesterday"),
            "since is \"yesterday\"; the manifest tickets allows a date-time (format).",
        ),
        (
            "site",
            json!("not a uri"),
            "site is \"not a uri\"; the manifest tickets allows a uri (format).",
        ),
    ];
    for (name, value, message) in cases {
        let mut config = good_config();
        config[name] = value;
        assert_eq!(
            check(config, good_secrets()),
            [(
                "RNL-VALUE-INVALID".to_owned(),
                format!("/source/config/{name}"),
                message.to_owned()
            )],
            "{name}"
        );
    }
}

#[test]
fn a_valid_value_of_each_checked_format_passes() {
    let mut config = good_config();
    config["since"] = json!("2026-01-01T10:00:00Z");
    config["site"] = json!("https://example.com/a?b=c");
    assert_eq!(check(config, good_secrets()), []);
}

#[test]
fn a_long_value_is_cut_at_64_bytes_in_the_message() {
    let mut config = good_config();
    config["mode"] = json!("x".repeat(200));
    let found = check(config, good_secrets());
    assert_eq!(found.len(), 1);
    assert!(found[0].2.len() < 200, "{}", found[0].2);
    assert!(!found[0].2.contains(&"x".repeat(65)), "{}", found[0].2);
}

#[test]
fn a_nested_value_has_its_pointer() {
    let mut config = good_config();
    config["credentials"] = json!({"kind": 7});
    let found = check(
        config,
        json!({"api_key": "projects/p/secrets/k/versions/1"}),
    );
    assert_eq!(found[0].0, "RNL-VALUE-INVALID");
    assert_eq!(found[0].1, "/source/config/credentials/kind");
}

/// A property the schema does not declare, in `config` or in `secrets`.
#[test]
fn u5_t9_an_undeclared_property_is_refused_where_it_is_written() {
    let mut config = good_config();
    config["pagesize"] = json!(50);
    let found = check(config, good_secrets());
    assert_eq!(
        found,
        [(
            "RNL-VALUE-UNKNOWN".to_owned(),
            "/source/config/pagesize".to_owned(),
            "the manifest tickets declares no value pagesize (additionalProperties: false)."
                .to_owned()
        )]
    );
    let found = check(
        good_config(),
        json!({"api_key": "projects/p/secrets/k/versions/1", "other_key": "projects/p/secrets/x/versions/1"}),
    );
    assert_eq!(found[0].0, "RNL-VALUE-UNKNOWN");
    assert_eq!(found[0].1, "/source/secrets/other_key");
}

#[test]
fn a_missing_required_value_is_named_where_it_belongs() {
    let found = check(json!({}), json!({}));
    let found: Vec<(&str, &str)> = found
        .iter()
        .map(|(c, p, _)| (c.as_str(), p.as_str()))
        .collect();
    assert_eq!(
        found,
        [
            ("RNL-VALUE-REQUIRED", "/source/secrets/api_key"),
            ("RNL-VALUE-REQUIRED", "/source/config/start_date"),
        ]
    );
}

#[test]
fn a_secret_is_a_reference_and_a_plain_value_is_not_a_secret() {
    // A literal at a secret leaf.
    let mut config = good_config();
    config["api_key"] = json!("sk-live-123");
    let found = check(config, good_secrets());
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].0, "RNL-INLINE-SECRET");
    assert_eq!(found[0].1, "/source/config/api_key");
    assert!(!found[0].2.contains("sk-live-123"));

    // A secret given as text that is no reference.
    let found = check(good_config(), json!({"api_key": "sk-live-123"}));
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].0, "RNL-SECRET-REFERENCE-INVALID");
    assert_eq!(found[0].1, "/source/secrets/api_key");
    assert!(!found[0].2.contains("sk-live-123"));

    // A reference at a property that is no secret.
    let found = check(
        good_config(),
        json!({"api_key": "projects/p/secrets/k/versions/1", "start_date": "projects/p/secrets/d/versions/1"}),
    );
    assert_eq!(found[0].0, "RNL-VALUE-NOT-SECRET");
    assert_eq!(found[0].1, "/source/secrets/start_date");
}

#[test]
fn the_destination_role_uses_its_own_pointers() {
    let schema = json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["host", "password_secret"],
        "properties": {
            "host": {"type": "string", "minLength": 1},
            "port": {"type": "integer", "minimum": 1, "maximum": 65535},
            "password_secret": {"type": "string", "secret": true}
        }
    });
    let run = |config: Value, secrets: Value| {
        check_values(
            "postgres",
            &schema,
            ValueRole::Destination,
            config.as_object().unwrap(),
            secrets.as_object().unwrap(),
        )
        .into_iter()
        .map(|d| (d.code, d.path))
        .collect::<Vec<_>>()
    };
    assert_eq!(
        run(
            json!({"host": "db", "port": 5432}),
            json!({"password_secret": "projects/p/secrets/p/versions/1"})
        ),
        []
    );
    assert_eq!(
        run(
            json!({"host": "db", "port": 70000}),
            json!({"password_secret": "projects/p/secrets/p/versions/1"})
        ),
        [("RNL-VALUE-INVALID", "/destination/config/port".to_owned())]
    );
    assert_eq!(
        run(json!({"host": "db"}), json!({})),
        [(
            "RNL-VALUE-REQUIRED",
            "/destination/secrets/password_secret".to_owned()
        )]
    );
    assert_eq!(
        run(
            json!({"host": "db", "password_secret": "hunter2"}),
            json!({})
        ),
        [
            (
                "RNL-INLINE-SECRET",
                "/destination/config/password_secret".to_owned()
            ),
            (
                "RNL-VALUE-REQUIRED",
                "/destination/secrets/password_secret".to_owned()
            )
        ]
    );
}

/// A destination manifest still `{type: object}` (not yet completed) declares nothing to check.
#[test]
fn an_open_schema_without_properties_checks_nothing() {
    let schema = json!({"type": "object"});
    let found = check_values(
        "duckdb",
        &schema,
        ValueRole::Destination,
        json!({"path": "x.duckdb", "anything": 1})
            .as_object()
            .unwrap(),
        json!({"some_secret": "projects/p/secrets/s/versions/1"})
            .as_object()
            .unwrap(),
    );
    assert!(found.is_empty(), "{found:?}");
}

// ---------------------------------------------------------------------------------------------
// The defects of a manifest.
// ---------------------------------------------------------------------------------------------

#[test]
fn a_config_schema_object_that_is_not_closed_is_a_manifest_defect() {
    let mut open = schema();
    assert!(check_config_schema_closed(&open).is_empty());
    open["properties"]["credentials"]["additionalProperties"] = json!(true);
    let found = check_config_schema_closed(&open);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].code, "RNL-MANIFEST-CONFIG-SCHEMA-OPEN");
    assert_eq!(found[0].document, "source");
    assert_eq!(found[0].path, "/config_schema/properties/credentials");

    let mut root_open = schema();
    root_open
        .as_object_mut()
        .unwrap()
        .remove("additionalProperties");
    assert_eq!(
        check_config_schema_closed(&root_open)[0].path,
        "/config_schema"
    );
}

/// A template that reads a `config` key the schema does not declare.
#[test]
fn u5_t10_an_undeclared_template_key_is_a_manifest_defect() {
    let manifest = json!({
        "kind": "manifest",
        "config_schema": schema(),
        "base_url": "https://api.example.com/{{ config.region }}/",
        "auth": {"type": "api_key", "api_key": "{{ config['api_key'] }}"},
        "streams": [{"name": "t", "path": "t?since={{ config.since }}&tier={{ config.tier }}",
                     "request_headers": {"x": "{{ config.credentials.token }}"}}]
    });
    let found = check_config_keys_declared(&manifest);
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].code, "RNL-MANIFEST-CONFIG-UNDECLARED");
    assert_eq!(found[0].document, "source");
    assert_eq!(found[0].path, "/streams/0/path");
    assert!(found[0].message.contains("tier"), "{}", found[0].message);
}

#[test]
fn a_manifest_without_a_config_schema_that_reads_config_is_a_defect() {
    let manifest = json!({"kind": "manifest", "base_url": "https://x/{{ config.region }}/"});
    assert_eq!(check_config_keys_declared(&manifest)[0].path, "/base_url");
    let none = json!({"kind": "manifest", "base_url": "https://x/"});
    assert!(check_config_keys_declared(&none).is_empty());
}
