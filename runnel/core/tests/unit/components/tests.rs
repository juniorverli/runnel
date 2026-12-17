use super::*;
use serde_json::json;

#[test]
fn dpath_config_validation_checks_json_schema_and_skips_missing_paths() {
    let mut source = json!({
        "type":"DeclarativeSource",
        "spec":{
            "type":"Spec",
            "connection_specification":{"type":"object"},
            "config_normalization_rules":{
                "type":"ConfigNormalizationRules",
                "validations":[{
                    "type":"DpathValidator",
                    "field_path":["options","schema"],
                    "validation_strategy":{
                        "type":"ValidateAdheresToSchema",
                        "base_schema":{
                            "type":"object",
                            "required":["id"],
                            "properties":{"id":{"type":"integer"}}
                        }
                    }
                }]
            }
        }
    });
    let config = json!({"options":{"schema":{"id":7}}});
    let config = config.as_object().unwrap();
    let mut errors = Vec::new();
    inspect_components(&source, "", &mut errors);
    validate_component_semantics(&source, "", &BTreeSet::new(), config, &mut errors);
    crate::manifest::audit(&source, "", config, &BTreeSet::new()).unwrap();
    assert!(errors.is_empty(), "{errors:?}");

    let invalid = json!({"options":{"schema":{"name":"missing-id"}}});
    let mut errors = Vec::new();
    validate_component_semantics(
        &source,
        "",
        &BTreeSet::new(),
        invalid.as_object().unwrap(),
        &mut errors,
    );
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].code, "RNL-SOURCE-CONFIG-INVALID");

    source["spec"]["config_normalization_rules"]["validations"][0]["validation_strategy"]["base_schema"] =
        json!(r#"{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}"#);
    let schema_text = source["spec"]["config_normalization_rules"]["validations"][0]["validation_strategy"]["base_schema"]
        .as_str()
        .unwrap();
    let parsed_schema: Value = serde_json::from_str(schema_text).unwrap();
    assert!(jsonschema::validator_for(&parsed_schema).is_ok());
    let encoded = json!({"options":{"schema":"{\"id\":7}"}});
    let mut errors = Vec::new();
    validate_component_semantics(
        &source,
        "",
        &BTreeSet::new(),
        encoded.as_object().unwrap(),
        &mut errors,
    );
    assert!(
        errors.is_empty(),
        "JSON-encoded schemas and config values are supported: {errors:?}"
    );

    let missing = json!({"options":{}});
    let mut errors = Vec::new();
    validate_component_semantics(
        &source,
        "",
        &BTreeSet::new(),
        missing.as_object().unwrap(),
        &mut errors,
    );
    assert!(errors.is_empty(), "missing paths are skipped like the CDK");
}

#[test]
fn a_response_filter_message_and_failure_type_are_bounded_when_validated() {
    let check = |filter: Value| {
        let source = json!({"type":"DeclarativeSource","streams":[{
            "type":"DeclarativeStream","retriever":{"type":"SimpleRetriever",
                "requester":{"type":"HttpRequester","error_handler":{
                    "type":"DefaultErrorHandler","response_filters":[filter]}}}}]});
        let mut errors = Vec::new();
        validate_component_semantics(&source, "", &BTreeSet::new(), &Map::new(), &mut errors);
        errors
            .iter()
            .all(|e| !e.path.ends_with("/response_filters/0"))
    };
    let filter = |extra: Value| {
        let mut filter = json!({"type":"HttpResponseFilter","http_codes":[429],"action":"FAIL"});
        filter
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        filter
    };
    assert!(check(filter(
        json!({"error_message":"{{ response.get('e') }}\nok","failure_type":"config_error"})
    )));
    assert!(!check(filter(json!({"error_message":"x".repeat(4097)}))));
    assert!(!check(filter(json!({"error_message":"bell\u{7}"}))));
    assert!(!check(filter(json!({"error_message":1}))));
    assert!(!check(filter(json!({"failure_type":"other_error"}))));
}

#[test]
fn dpath_config_validation_supports_wildcard_values_and_rejects_templates() {
    let mut source = json!({
        "type":"DeclarativeSource",
        "spec":{
            "type":"Spec",
            "connection_specification":{"type":"object"},
            "config_normalization_rules":{
                "type":"ConfigNormalizationRules",
                "validations":[{
                    "type":"DpathValidator",
                    "field_path":["schemas","*"],
                    "validation_strategy":{
                        "type":"ValidateAdheresToSchema",
                        "base_schema":{"type":"object","required":["id"]}
                    }
                }]
            }
        }
    });
    let invalid = json!({"schemas":[{"id":1},{}]});
    let mut errors = Vec::new();
    validate_component_semantics(
        &source,
        "",
        &BTreeSet::new(),
        invalid.as_object().unwrap(),
        &mut errors,
    );
    assert_eq!(errors[0].code, "RNL-SOURCE-CONFIG-INVALID");

    source["spec"]["config_normalization_rules"]["validations"][0]["field_path"] =
        json!(["{{ config['path'] }}"]);
    let mut errors = Vec::new();
    validate_component_semantics(
        &source,
        "",
        &BTreeSet::new(),
        invalid.as_object().unwrap(),
        &mut errors,
    );
    assert_eq!(errors[0].code, "RNL-MANIFEST-COMPONENT-UNSUPPORTED");

    source["spec"]["config_normalization_rules"]["validations"][0]["field_path"] =
        json!(["schemas", "*"]);
    source["spec"]["config_normalization_rules"]["validations"][0]["validation_strategy"]["base_schema"] =
        json!({"$ref":"https://example.invalid/schema.json"});
    let mut errors = Vec::new();
    validate_component_semantics(
        &source,
        "",
        &BTreeSet::new(),
        invalid.as_object().unwrap(),
        &mut errors,
    );
    assert_eq!(errors[0].code, "RNL-MANIFEST-COMPONENT-UNSUPPORTED");
}

#[test]
fn unsupported_component_is_found_recursively() {
    let source =
        json!({"streams":[{"type":"DeclarativeStream","retriever":{"type":"CustomRetriever"}}]});
    let mut errors = Vec::new();
    inspect_components(&source, "", &mut errors);
    assert_eq!(errors[0].code, "RNL-MANIFEST-COMPONENT-UNSUPPORTED");
    assert_eq!(errors[0].path, "/streams/0/retriever");
}

#[test]
fn stream_group_components_are_accepted_by_the_runtime_allowlist() {
    let source = json!({
        "type":"DeclarativeSource",
        "version":"7.32.0",
        "check":{"type":"CheckStream","stream_names":["items"]},
        "streams":[{"type":"DeclarativeStream","name":"items","retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url":"https://example.invalid"},"record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":[]}}}}],
        "stream_groups":{
            "shared_api":{
                "streams":[{"type":"DeclarativeStream","name":"items","retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url":"https://example.invalid"},"record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":[]}}}}],
                "action":{"type":"BlockSimultaneousSyncsAction"}
            }
        }
    });

    let mut errors = Vec::new();
    inspect_components(&source, "", &mut errors);

    assert!(
        errors.is_empty(),
        "supported group was rejected: {errors:?}"
    );
}

#[test]
fn api_key_reference_and_case_insensitive_header_collisions_are_checked() {
    let requester = json!({
        "type":"HttpRequester", "url":"https://example.invalid/items", "http_method":"GET",
        "request_headers":{"x-api-key":"duplicate"},
        "authenticator":{"type":"ApiKeyAuthenticator", "api_token":"{{ config['api_key'] }}",
            "inject_into":{"type":"RequestOption", "inject_into":"header", "field_name":"X-Api-Key"}}
    });
    let mut errors = Vec::new();
    validate_component_semantics(
        &requester,
        "",
        &BTreeSet::from(["api_key".to_owned()]),
        &Map::new(),
        &mut errors,
    );
    assert!(
        errors
            .iter()
            .any(|error| error.code == "RNL-AUTH-OPTION-COLLISION"),
        "{errors:?}"
    );
    assert!(
        !errors
            .iter()
            .any(|error| error.code == "RNL-SECRET-REFERENCE-REQUIRED"),
        "{errors:?}"
    );
}

#[test]
fn basic_and_bearer_require_secret_references_and_reserve_authorization() {
    for (auth, references) in [
        (
            json!({"type":"BasicHttpAuthenticator","username":"{{ config['username'] }}","password":"{{ config['password'] }}"}),
            BTreeSet::from(["username".to_owned(), "password".to_owned()]),
        ),
        (
            json!({"type":"BearerAuthenticator","api_token":"{{ config['token'] }}"}),
            BTreeSet::from(["token".to_owned()]),
        ),
    ] {
        let requester = json!({
            "type":"HttpRequester",
            "url":"https://example.invalid/items",
            "http_method":"GET",
            "authenticator":auth
        });
        let mut errors = Vec::new();
        validate_component_semantics(&requester, "", &references, &Map::new(), &mut errors);
        assert!(errors.is_empty(), "{errors:?}");

        let mut errors = Vec::new();
        validate_component_semantics(&requester, "", &BTreeSet::new(), &Map::new(), &mut errors);
        assert!(
            errors
                .iter()
                .any(|error| error.code == "RNL-SECRET-REFERENCE-REQUIRED"),
            "{errors:?}"
        );

        let mut colliding = requester.clone();
        colliding["request_headers"] = json!({"aUtHoRiZaTiOn":"spoof"});
        let mut errors = Vec::new();
        validate_component_semantics(&colliding, "", &references, &Map::new(), &mut errors);
        assert!(
            errors
                .iter()
                .any(|error| error.code == "RNL-AUTH-OPTION-COLLISION"),
            "{errors:?}"
        );
    }
}

fn oauth_requester(auth: Value) -> Value {
    json!({"type":"HttpRequester","url":"https://example.invalid/items","http_method":"GET","authenticator":auth})
}

fn oauth_codes(auth: Value, references: &[&str]) -> Vec<&'static str> {
    let references = references.iter().map(|r| (*r).to_owned()).collect();
    let mut errors = Vec::new();
    validate_component_semantics(
        &oauth_requester(auth),
        "",
        &references,
        &Map::new(),
        &mut errors,
    );
    errors.into_iter().map(|error| error.code).collect()
}

fn oauth_grant() -> Value {
    json!({
        "type":"OAuthAuthenticator",
        "client_id":"{{ config['client_id'] }}",
        "client_secret":"{{ config['client_secret'] }}",
        "refresh_token":"{{ config['refresh_token'] }}",
        "token_refresh_endpoint":"https://auth.example.invalid/token"
    })
}
const OAUTH_SECRETS: &[&str] = &[
    "client_id",
    "client_secret",
    "refresh_token",
    "access_token",
    "basic",
];

#[test]
fn oauth_validation_accepts_the_three_forms_with_secret_references() {
    let mut client_credentials = oauth_grant();
    client_credentials["grant_type"] = json!("client_credentials");
    client_credentials
        .as_object_mut()
        .unwrap()
        .remove("refresh_token");
    client_credentials["scopes"] = json!(["read"]);
    client_credentials["refresh_request_body"] = json!({"audience":"api","n":1});
    client_credentials["refresh_request_headers"] =
        json!({"content-type":"application/x-www-form-urlencoded"});
    client_credentials["token_expiry_date_format"] = json!("%Y-%m-%d %H:%M:%S");
    let header_credentials = json!({
        "type":"OAuthAuthenticator",
        "grant_type":"client_credentials",
        "token_refresh_endpoint":"https://auth.example.invalid/token",
        "refresh_request_headers":{"Authorization":"Basic {{ config['basic'] }}"}
    });
    for auth in [
        oauth_grant(),
        client_credentials,
        header_credentials,
        json!({"type":"OAuthAuthenticator","access_token_value":"{{ config['access_token'] }}"}),
    ] {
        assert!(
            oauth_codes(auth.clone(), OAUTH_SECRETS).is_empty(),
            "{auth}"
        );
    }
}

#[test]
fn a_refresh_token_updater_is_checked_by_the_rule_the_compiler_uses() {
    let with = |updater: Value| {
        let mut auth = oauth_grant();
        auth["refresh_token_updater"] = updater;
        let mut errors = Vec::new();
        validate_component_semantics(
            &oauth_requester(auth),
            "",
            &OAUTH_SECRETS.iter().map(|r| (*r).to_owned()).collect(),
            &Map::new(),
            &mut errors,
        );
        errors
    };
    assert!(with(json!({"refresh_token_config_path":["refresh_token"]})).is_empty());
    assert!(
        with(
            json!({"refresh_token_name":"new_token","refresh_token_config_path":["refresh_token"],
            "access_token_config_path":["access_token"],"token_expiry_date_config_path":["exp"]})
        )
        .is_empty()
    );
    assert!(
        with(json!({"refresh_token_config_path":["refresh_token"],
            "refresh_token_error_status_codes":[400],"refresh_token_error_key":"error",
            "refresh_token_error_values":["invalid_grant"]}))
        .is_empty()
    );
    // The same malformed updaters the compiler refuses (`rotation.rs` in the auth tests).
    for updater in [
        json!({"refresh_token_config_path":["tenant"]}),
        json!({"refresh_token_config_path":["missing"]}),
        json!({}),
        json!({"refresh_token_config_path":["client_secret"]}),
        json!({"refresh_token_config_path":[]}),
        json!({"refresh_token_config_path":"refresh_token"}),
        json!({"refresh_token_config_path":["refresh_token"],"client_secret":"x"}),
        json!({"refresh_token_config_path":["refresh_token"],"refresh_token_name":""}),
        json!({"refresh_token_config_path":["refresh_token"],"refresh_token_name":"{{ config['tenant'] }}"}),
        json!({"refresh_token_config_path":["refresh_token"],"access_token_config_path":[1]}),
        json!({"refresh_token_config_path":["refresh_token"],"refresh_token_error_status_codes":["400"]}),
        json!({"refresh_token_config_path":["refresh_token"],"refresh_token_error_key":1}),
        json!("refresh_token"),
    ] {
        let errors = with(updater.clone());
        assert_eq!(errors.len(), 1, "{updater}: {errors:?}");
        assert_eq!(errors[0].code, "RNL-AUTH-OAUTH-REFRESH-TOKEN-UPDATER");
        assert_eq!(errors[0].path, "/authenticator/refresh_token_updater");
        assert!(errors[0].message.contains("AD-7"));
    }
    // Only the refresh-token grant rotates.
    let mut credentials = oauth_grant();
    credentials["grant_type"] = json!("client_credentials");
    credentials["refresh_token_updater"] = json!({"refresh_token_config_path":["refresh_token"]});
    assert_eq!(
        oauth_codes(credentials, OAUTH_SECRETS),
        ["RNL-AUTH-OAUTH-REFRESH-TOKEN-UPDATER"]
    );
    // A secret reference that is only the parent of another is not a leaf.
    assert_eq!(
        oauth_codes(
            {
                let mut auth = oauth_grant();
                auth["refresh_token"] = json!("{{ config['credentials'] }}");
                auth["refresh_token_updater"] =
                    json!({"refresh_token_config_path":["credentials"]});
                auth
            },
            &[
                "client_id",
                "client_secret",
                "credentials.refresh_token",
                "credentials"
            ]
        )
        .iter()
        .filter(|code| **code == "RNL-AUTH-OAUTH-REFRESH-TOKEN-UPDATER")
        .count(),
        1
    );
}

#[test]
fn oauth_validation_rejects_profile_assertion_and_unsupported_forms() {
    let with = |field: &str, value: Value| {
        let mut auth = oauth_grant();
        auth[field] = value;
        auth
    };
    for (auth, code) in [
        (
            with("profile_assertion", json!({"type":"JwtAuthenticator"})),
            "RNL-AUTH-OAUTH-PROFILE-ASSERTION",
        ),
        (
            with("use_profile_assertion", json!(true)),
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with("token_expiry_date", json!("2026-01-01")),
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with("grant_type", json!("authorization_code")),
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with("send_refresh_request_as_query_params", json!("yes")),
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with("scopes", json!("read write")),
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with("refresh_request_body", json!({"a":{"b":1}})),
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with(
                "refresh_request_headers",
                json!({"Content-Type":"application/json"}),
            ),
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with("refresh_token_error_status_codes", json!(["400"])),
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with("access_token_value", json!("{{ config['access_token'] }}")),
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (with("custom_field", json!(1)), "RNL-AUTH-OAUTH-UNSUPPORTED"),
    ] {
        let codes = oauth_codes(auth.clone(), OAUTH_SECRETS);
        assert!(codes.contains(&code), "{auth}: {codes:?}");
    }
    assert!(oauth_codes(with("use_profile_assertion", json!(false)), OAUTH_SECRETS).is_empty());
    // The scheme is the pipeline's decision (`insecure_http_hosts`, checked by
    // `validate_configs` and again when the request is sent), not a structural rule.
    assert!(
        oauth_codes(
            with(
                "token_refresh_endpoint",
                json!("http://auth.example.invalid/token")
            ),
            OAUTH_SECRETS
        )
        .is_empty()
    );
    let mut colliding = oauth_requester(oauth_grant());
    colliding["request_headers"] = json!({"AUTHORIZATION":"spoof"});
    let mut errors = Vec::new();
    validate_component_semantics(
        &colliding,
        "",
        &OAUTH_SECRETS.iter().map(|r| (*r).to_owned()).collect(),
        &Map::new(),
        &mut errors,
    );
    assert!(
        errors.iter().any(|e| e.code == "RNL-AUTH-OPTION-COLLISION"),
        "{errors:?}"
    );
}

#[test]
fn oauth_validation_requires_secret_references_for_every_credential() {
    let required = "RNL-SECRET-REFERENCE-REQUIRED";
    for missing in ["client_id", "client_secret", "refresh_token"] {
        let references: Vec<&str> = OAUTH_SECRETS
            .iter()
            .copied()
            .filter(|r| *r != missing)
            .collect();
        assert!(
            oauth_codes(oauth_grant(), &references).contains(&required),
            "{missing}"
        );
    }
    let mut literal = oauth_grant();
    literal["client_id"] = json!("my-client");
    assert!(oauth_codes(literal, OAUTH_SECRETS).contains(&required));
    let mut client_credentials = oauth_grant();
    client_credentials["grant_type"] = json!("client_credentials");
    client_credentials
        .as_object_mut()
        .unwrap()
        .remove("refresh_token");
    assert!(oauth_codes(client_credentials.clone(), &["client_id", "client_secret"]).is_empty());
    client_credentials
        .as_object_mut()
        .unwrap()
        .remove("client_secret");
    assert!(oauth_codes(client_credentials, OAUTH_SECRETS).contains(&required));
    assert!(
        oauth_codes(
            json!({"type":"OAuthAuthenticator","access_token_value":"{{ config['access_token'] }}"}),
            &[]
        )
        .contains(&required)
    );
    let header = json!({
        "type":"OAuthAuthenticator",
        "grant_type":"client_credentials",
        "token_refresh_endpoint":"https://auth.example.invalid/token",
        "refresh_request_headers":{"Authorization":"Basic literal"}
    });
    assert!(oauth_codes(header, OAUTH_SECRETS).contains(&required));
}

#[test]
fn cursor_pagination_token_options_are_classified_by_strategy() {
    let paginator = |strategy: &str, token: Value| json!({"type":"DefaultPaginator","pagination_strategy":{"type":strategy,"cursor_value":"{{ response.next }}"},"page_token_option":token});
    let option =
        |inject: &str| json!({"type":"RequestOption","inject_into":inject,"field_name":"cursor"});
    for (strategy, token, approved) in [
        ("CursorPagination", json!({"type":"RequestPath"}), true),
        ("CursorPagination", option("request_parameter"), true),
        ("CursorPagination", option("header"), true),
        ("CursorPagination", option("body_json"), true),
        // A form field is a request option, like a JSON one.
        ("CursorPagination", option("body_data"), true),
        ("CursorPagination", Value::Null, false),
        ("PageIncrement", json!({"type":"RequestPath"}), false),
        // A page number is a number in the JSON body.
        ("PageIncrement", option("body_json"), true),
        ("PageIncrement", option("body_data"), true),
        ("PageIncrement", option("request_parameter"), true),
        ("PageIncrement", option("header"), true),
        ("OffsetIncrement", option("header"), true),
        (
            "CustomPaginationStrategy",
            option("request_parameter"),
            false,
        ),
    ] {
        let mut errors = Vec::new();
        validate_component_semantics(
            &paginator(strategy, token.clone()),
            "",
            &BTreeSet::new(),
            &Map::new(),
            &mut errors,
        );
        assert_eq!(
            errors.is_empty(),
            approved,
            "{strategy} {token}: {errors:?}"
        );
    }
}

#[test]
fn a_base_url_may_fall_back_with_or_when_its_config_key_is_absent() {
    let refused = |url: &str, config: Value| {
        let requester =
            json!({"type":"HttpRequester","url_base":url,"path":"/x","http_method":"GET"});
        let mut errors = Vec::new();
        validate_component_semantics(
            &requester,
            "",
            &BTreeSet::new(),
            config.as_object().unwrap(),
            &mut errors,
        );
        !errors.is_empty()
    };
    let url = "{{ config['api_url'] or 'https://plausible.io/api/v1/stats' }}";
    // Absent (using the fallback URL) and present both render to https.
    assert!(!refused(url, json!({})));
    assert!(!refused(
        url,
        json!({"api_url":"https://self.example.invalid"})
    ));
    // What the key or the fallback renders must still be a URL with a scheme. Plain `http` is
    // structurally fine: the pipeline's `insecure_http_hosts` decides whether a host may use it.
    assert!(!refused(
        url,
        json!({"api_url":"http://self.example.invalid"})
    ));
    assert!(!refused(
        "{{ config['api_url'] or 'http://plausible.io' }}",
        json!({})
    ));
    assert!(refused(
        "{{ config['api_url'] or 'ftp://plausible.io' }}",
        json!({})
    ));
}

#[test]
fn a_basic_password_read_from_an_undefined_key_needs_no_secret_reference() {
    let requester = |password: &str| {
        json!({"type":"HttpRequester","url_base":"https://api.example.invalid","path":"/x","http_method":"GET",
        "authenticator":{"type":"BasicHttpAuthenticator","username":"{{ config['api_key'] }}","password":password}})
    };
    let refused = |password: &str, config: Value| {
        let mut errors = Vec::new();
        validate_component_semantics(
            &requester(password),
            "",
            &BTreeSet::from(["api_key".to_owned()]),
            config.as_object().unwrap(),
            &mut errors,
        );
        !errors.is_empty()
    };
    // Undefined (absent from the config and from the secret references): an empty password.
    assert!(!refused("{{ config['nothing'] }}", json!({})));
    // Set in the config, it is a credential and must be a reference.
    assert!(refused("{{ config['nothing'] }}", json!({"nothing":"x1"})));
    // A mapped secret is the usual case.
    assert!(!refused("{{ config['api_key'] }}", json!({})));
}

#[test]
fn extension_nodes_pass_inspection_only_when_registered() {
    let extractor = |class_name: &str| {
        json!({"streams":[{"retriever":{"record_selector":{"extractor":{
            "type":"CustomRecordExtractor","class_name":class_name,"field_path":["items"]
        }}}}]})
    };
    let mut errors = Vec::new();
    inspect_components(&extractor("runnel.ext.object_values"), "", &mut errors);
    assert!(errors.is_empty(), "{errors:?}");
    for class_name in ["runnel.ext.unknown", "independent_fixture.Custom"] {
        let mut errors = Vec::new();
        inspect_components(&extractor(class_name), "", &mut errors);
        assert_eq!(errors.len(), 1, "{class_name}");
        assert_eq!(errors[0].code, "RNL-MANIFEST-COMPONENT-UNSUPPORTED");
    }
}

#[test]
fn config_templates_in_a_field_path_are_checked_against_the_config_and_secrets() {
    let config = json!({"interval":"5min"});
    let config = config.as_object().unwrap();
    let mut secrets = BTreeSet::new();
    secrets.insert("api_key".to_owned());
    let source = |part: &str| {
        json!({"streams":[{"retriever":{"record_selector":{"extractor":{
            "type":"DpathExtractor","field_path":[part]
        }}}}]})
    };
    let mut errors = Vec::new();
    validate_component_semantics(
        &source("Time Series ({{ config['interval'] }})"),
        "",
        &secrets,
        config,
        &mut errors,
    );
    assert!(errors.is_empty(), "{errors:?}");
    for refused in ["{{ config['api_key'] }}", "{{ config['missing'] }}"] {
        let mut errors = Vec::new();
        validate_component_semantics(&source(refused), "", &secrets, config, &mut errors);
        assert_eq!(errors.len(), 1, "{refused}");
        assert_eq!(errors[0].code, "RNL-MANIFEST-COMPONENT-UNSUPPORTED");
    }
}
