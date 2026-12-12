use super::*;
use serde_json::json;

#[test]
fn inline_secret_scan_covers_connection_and_destination_documents() {
    for (document, value) in [
        (
            "connection",
            json!({"credentials":{"password":"do-not-print"}}),
        ),
        ("destination", json!({"api_token":"do-not-print"})),
    ] {
        let mut errors = Vec::new();
        inspect_inline_secrets(&value, document, "", &mut errors);
        assert_eq!(errors[0].document, document);
        assert_eq!(errors[0].code, "RNL-INLINE-SECRET");
        assert!(
            !serde_json::to_string(&errors)
                .unwrap()
                .contains("do-not-print")
        );
    }
}

#[test]
fn a_destination_setting_may_name_a_secret_but_never_hold_one() {
    let scan = |value: Value, document: &'static str| {
        let mut errors = Vec::new();
        inspect_inline_secrets(&value, document, "", &mut errors);
        errors
    };
    crate::secrets::register_syntax(std::sync::Arc::new(crate::secrets::EnvSyntax));
    let reference = json!({"password_secret": "env:DB_PASSWORD"});
    assert!(scan(reference.clone(), "destination").is_empty());
    // The same field in a connection document is still scanned, and so is a literal password.
    assert!(!scan(reference, "connection").is_empty());
    let literal = scan(json!({"password_secret": "do-not-print"}), "destination");
    assert_eq!(literal[0].code, "RNL-INLINE-SECRET");
    assert!(
        !serde_json::to_string(&literal)
            .unwrap()
            .contains("do-not-print")
    );
}

#[test]
fn client_certificate_must_name_a_secret_reference() {
    let reference = "projects/p/secrets/client/versions/1";
    let check = |connection: Value| {
        let mut errors = Vec::new();
        validate_client_certificate(&connection, &mut errors);
        errors
    };
    let named = |field: Value| json!({"secrets": {"client_pem": reference}, "network": {"client_certificate": field}});
    assert!(check(named(json!("client_pem"))).is_empty());
    // Absent is fine.
    assert!(check(json!({"secrets": {"client_pem": reference}})).is_empty());
    // A name that is not a secret reference, and inline PEM text, name no secret.
    for field in [
        json!("other"),
        json!("-----BEGIN PRIVATE KEY-----\nMIIB\n-----END PRIVATE KEY-----"),
    ] {
        let errors = check(named(field.clone()));
        assert_eq!(errors.len(), 1, "{field}");
        assert_eq!(errors[0].code, "RNL-SECRET-REFERENCE-REQUIRED", "{field}");
        assert_eq!(errors[0].path, "/network/client_certificate");
        assert_eq!(errors[0].document, "connection");
    }
    // Not a string, empty, or longer than 128 bytes: a valid dotted key of 129 bytes.
    let long = format!("{}.{}", "a".repeat(64), "b".repeat(64));
    let long_connection = json!({
        "secrets": {long.clone(): reference},
        "network": {"client_certificate": long},
    });
    for connection in [named(json!(7)), named(json!("")), long_connection] {
        let errors = check(connection.clone());
        assert_eq!(errors.len(), 1, "{connection}");
        assert_eq!(errors[0].code, "RNL-CONNECTION-CLIENT-CERTIFICATE-INVALID");
        assert_eq!(errors[0].path, "/network/client_certificate");
    }
    // The message and path never echo the rejected value.
    let errors = check(named(json!("-----BEGIN PRIVATE KEY-----hunter2")));
    assert!(!serde_json::to_string(&errors).unwrap().contains("hunter2"));
}

#[test]
fn client_certificate_is_a_known_connection_field() {
    let source = json!({});
    let destination = json!({"type": "gcs", "bucket": "example"});
    let connection = json!({
        "id": "mtls-example",
        "streams": [],
        "secrets": {"client_pem": "projects/p/secrets/client/versions/1"},
        "network": {"client_certificate": "client_pem"},
    });
    let errors = crate::validate_configs(&source, &connection, &destination);
    assert!(
        errors
            .iter()
            .all(|error| !(error.code == "RNL-DOCUMENT-UNKNOWN-FIELD"
                && error.path == "/network/client_certificate")),
        "{errors:?}"
    );
}

#[test]
fn async_download_origins_must_be_bare_https_origins() {
    let check = |value: Value| {
        let mut errors = Vec::new();
        validate_async_download_origins(&json!({"async_download_origins":value}), &mut errors);
        errors
    };
    assert!(check(json!([])).is_empty());
    assert!(
        check(json!([
            "https://files.example.com",
            "https://a.example:8443/"
        ]))
        .is_empty()
    );
    for refused in [
        json!("https://files.example.com"),
        json!(["http://files.example.com"]),
        json!(["https://files.example.com/path"]),
        json!(["https://user@files.example.com"]),
        json!([7]),
        Value::Array(
            (0..17)
                .map(|n| json!(format!("https://h{n}.example.com")))
                .collect(),
        ),
    ] {
        let errors = check(refused.clone());
        assert!(
            errors
                .iter()
                .all(|error| error.code == "RNL-ASYNC-DOWNLOAD-ORIGINS-INVALID"),
            "{refused}"
        );
        assert!(!errors.is_empty(), "{refused}");
    }
    // The message and path never echo a rejected value.
    let errors = check(json!(["https://user:hunter2@files.example.com"]));
    assert!(!serde_json::to_string(&errors).unwrap().contains("hunter2"));
    // Absent is fine.
    let mut errors = Vec::new();
    validate_async_download_origins(&json!({}), &mut errors);
    assert!(errors.is_empty());
}

#[test]
fn config_interpolation_is_only_accepted_as_a_complete_field_reference() {
    assert!(has_config_interpolation("{{ config['api_key'] }}"));
    assert!(has_config_interpolation("{{ config[\"api_key\"] }}"));
    assert!(!has_config_interpolation(
        "prefix-secret-{{ config['api_key'] }}"
    ));
    assert!(!has_config_interpolation(
        "{{ config['api_key'] }}-suffix-secret"
    ));
    assert!(!has_config_interpolation(
        "{{ config['api_key'] }} {{ other }}"
    ));
    assert!(!has_config_interpolation(
        "{{ config['api_key']; 'secret' }}"
    ));
}

#[test]
fn chained_local_references_resolve_and_cycles_fail_closed() {
    let source = json!({
        "streams": [{"$ref":"#/definitions/alias"}],
        "definitions": {
            "alias": {"$ref":"#/definitions/items"},
            "items": {"type":"DeclarativeStream", "name":"items"},
            "cycle_a": {"$ref":"#/definitions/cycle_b"},
            "cycle_b": {"$ref":"#/definitions/cycle_a"}
        }
    });
    let stream = source.pointer("/streams/0").unwrap();
    assert_eq!(resolve_local_ref(&source, stream).unwrap()["name"], "items");
    assert!(resolve_local_ref(&source, &source["definitions"]["cycle_a"]).is_none());
}

#[test]
fn the_token_limits_of_an_enrich_block_are_not_credentials() {
    let connection = json!({"enrich": {
        "rate": {"tokens_per_minute": 2000000},
        "budget": {
            "max_input_tokens_per_item": 200000,
            "max_output_tokens_per_item": 8192,
            "max_tokens_per_run": 50000000,
            "max_tokens_per_day": 200000000,
            "max_tokens": 200000000
        }
    }});
    let mut errors = Vec::new();
    inspect_inline_secrets(&connection, "connection", "", &mut errors);
    assert!(errors.is_empty(), "{errors:?}");
    // A credential in the same block is still one.
    let connection = json!({"enrich": {"rate": {"tokens_per_minute": 1}, "api_token": "abc"}});
    let mut errors = Vec::new();
    inspect_inline_secrets(&connection, "connection", "", &mut errors);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(errors[0].path, "/enrich/api_token");
}

fn oauth_secret_paths(source: &Value) -> Vec<String> {
    let mut errors = Vec::new();
    inspect_inline_secrets(source, "source", "", &mut errors);
    assert!(errors.iter().all(|e| e.code == "RNL-INLINE-SECRET"));
    assert!(errors.iter().all(|e| !e.message.contains("literal")));
    errors.into_iter().map(|e| e.path).collect()
}

#[test]
fn sync_token_structure_does_not_exempt_credentials_or_request_data() {
    let cursor = json!({"type":"SyncTokenCursor", "token_path":["meta", "token"],
        "token_option":{"type":"RequestOption", "inject_into":"header", "field_name":"x-sync"},
        "initial_token":"*"});
    assert!(oauth_secret_paths(&cursor).is_empty());
    let mut with_secret = cursor.clone();
    with_secret["client_secret"] = json!("literal-secret");
    assert_eq!(oauth_secret_paths(&with_secret), vec!["/client_secret"]);
    let data = json!({"type":"HttpRequester", "request_body_json":cursor});
    let paths = oauth_secret_paths(&data);
    assert!(paths.contains(&"/request_body_json/token_path".to_owned()));
    assert!(paths.contains(&"/request_body_json/initial_token".to_owned()));
}

fn oauth_structure(client_secret: &str) -> Value {
    json!({"type":"OAuthAuthenticator",
        "client_id":"{{ config['client_id'] }}",
        "client_secret":client_secret,
        "client_secret_name":"client_secret",
        "refresh_token":"{{ config['refresh_token'] }}",
        "refresh_token_name":"refresh_token",
        "token_refresh_endpoint":"https://auth.example.invalid/token",
        "access_token_name":"access_token",
        "token_expiry_date_format":"%Y-%m-%d",
        "refresh_token_error_status_codes":[400],
        "refresh_token_error_key":"error",
        "refresh_token_error_values":["invalid_grant"],
        "refresh_token_updater":{"refresh_token_name":"refresh_token",
            "refresh_token_config_path":["credentials","refresh_token"]},
        "refresh_request_body":{"app_secret":"{{ config['app_secret'] }}"}})
}

#[test]
fn oauth_structure_is_not_an_inline_secret_but_its_credentials_are() {
    // Authenticator positions: a requester's authenticator, directly or
    // in a root definition, and a root definition a requester references.
    let source = |auth: Value| {
        json!({"type":"DeclarativeSource",
            "definitions":{"auth":auth.clone(),
                "requester":{"type":"HttpRequester","url":"https://x.invalid/","authenticator":auth.clone()}},
            "streams":[{"type":"DeclarativeStream","retriever":{"type":"SimpleRetriever",
                "requester":{"type":"HttpRequester","url":"https://x.invalid/","authenticator":auth}}}]})
    };
    assert!(
        oauth_secret_paths(&source(oauth_structure("{{ config['client_secret'] }}"))).is_empty()
    );
    let mut inline = oauth_structure("literal-secret");
    inline["refresh_request_body"]["app_secret"] = json!("literal-secret");
    let paths = oauth_secret_paths(&source(inline));
    for base in [
        "/definitions/auth",
        "/definitions/requester/authenticator",
        "/streams/0/retriever/requester/authenticator",
    ] {
        for field in ["client_secret", "refresh_request_body/app_secret"] {
            let path = format!("{base}/{field}");
            assert!(paths.contains(&path), "{path}: {paths:?}");
        }
    }
    assert_eq!(paths.len(), 6, "{paths:?}");
}

#[test]
fn oauth_inline_secret_exemptions_hold_only_for_known_fields_in_authenticator_positions() {
    // Probe: an OAuth look-alike in a request map is data, and every
    // credential-like key in it is scanned.
    let requester = json!({"type":"HttpRequester","url":"https://x.invalid/",
        "request_headers":{"type":"OAuthAuthenticator","X-Api-Token":"literal-secret",
            "token_refresh_endpoint":"literal-secret"},
        "request_body_json":{"type":"OAuthAuthenticator","password":"literal-secret"}});
    assert_eq!(
        oauth_secret_paths(&requester),
        [
            "/request_body_json/password",
            "/request_headers/X-Api-Token",
            "/request_headers/token_refresh_endpoint",
        ]
    );
    // Probe: unknown keys, a credential in the endpoint query or
    // userinfo, and a credential in the updater are all flagged.
    let wrap = |auth: Value| json!({"type":"HttpRequester","url":"https://x.invalid/","authenticator":auth});
    let oauth = json!({"type":"OAuthAuthenticator","access_token_value":"{{ config['a'] }}",
        "token_refresh_endpoint":"https://h.invalid/t?client_secret=literal",
        "api_token":"literal","private_key":"literal",
        "refresh_token_updater":{"client_secret":"literal","refresh_token_name":"refresh_token"}});
    assert_eq!(
        oauth_secret_paths(&wrap(oauth)),
        [
            "/authenticator/api_token",
            "/authenticator/private_key",
            "/authenticator/refresh_token_updater/client_secret",
            "/authenticator/token_refresh_endpoint",
        ]
    );
    let userinfo = json!({"type":"OAuthAuthenticator",
        "token_refresh_endpoint":"https://client:literal@h.invalid/t"});
    assert_eq!(
        oauth_secret_paths(&wrap(userinfo)),
        ["/authenticator/token_refresh_endpoint"]
    );
    // OAuth outside an authenticator position is not exempt either.
    let stray = json!({"type":"DeclarativeStream","name":"items",
        "transformations":[{"type":"OAuthAuthenticator","token_refresh_endpoint":"https://h.invalid/t"}]});
    assert_eq!(
        oauth_secret_paths(&stray),
        ["/transformations/0/token_refresh_endpoint"]
    );
}

#[test]
fn a_whole_value_config_read_is_a_reference_whatever_its_spacing_and_a_default_is_not() {
    let flagged = |value: &str| {
        let mut errors = Vec::new();
        inspect_inline_secrets(&json!({"password": value}), "connection", "", &mut errors);
        !errors.is_empty()
    };
    for reference in [
        "{{ config['p'] }}",
        "{{  config['p']}}",
        "{{config['p']}}",
        "{{ config[\"p\"] }}",
        "{{ config.p }}",
        "{{ config.get('p') }}",
    ] {
        assert!(!flagged(reference), "{reference}");
    }
    // A default is a literal the manifest could carry, and text around a read is not a
    // whole-value reference: both are still inline values.
    for inline in [
        "{{ config.get('p', 'literal-secret') }}",
        "literal-secret{{ config['p'] }}",
        "literal-secret",
    ] {
        assert!(flagged(inline), "{inline}");
    }
}
#[test]
fn a_stream_named_like_a_credential_and_a_pagination_literal_are_not_secrets() {
    let flagged = |value: Value| {
        let mut errors = Vec::new();
        inspect_inline_secrets(&value, "source", "", &mut errors);
        errors.iter().any(|e| e.code == "RNL-INLINE-SECRET")
    };
    let stream = json!({"type":"DeclarativeStream","name":"api_keys","retriever":{}});
    assert!(!flagged(
        json!({"definitions":{"streams":{"api_keys":stream}}})
    ));
    // What is inside the stream is still scanned.
    let leaking = json!({"type":"DeclarativeStream","retriever":{"requester":{"authenticator":{"type":"ApiKeyAuthenticator","api_token":"canary"}}}});
    assert!(flagged(
        json!({"definitions":{"streams":{"api_keys":leaking}}})
    ));
    // A name does not make any object a stream.
    assert!(flagged(
        json!({"definitions":{"streams":{"api_key":{"value":"canary"}}}})
    ));
    for pagination in [
        json!({"type":"CursorPagination","cursor_value":"{{ response.next }}","initial_token":"0"}),
        json!({"type":"CursorPagination","cursor_value":"{{ response.next }}","token_field":"nextPaginationToken"}),
    ] {
        assert!(!flagged(json!({"definitions":{"pagination":pagination}})));
    }
    // Only a plain literal: a template in a pagination strategy is not exempt.
    assert!(flagged(
        json!({"definitions":{"pagination":{"type":"PageIncrement","initial_token":{"a":"canary"}}}})
    ));
}

#[test]
fn component_filed_under_a_token_name_is_not_an_inline_secret() {
    // The shapes of three high-tier connectors' reusable filters: the name holds a component,
    // not a credential.
    let value = json!({"definitions":{
        "response_filters":{
            "token_expired":{"type":"HttpResponseFilter","action":"RETRY","http_codes":[401],"error_message":"Token expired","predicate":"{{ response.error == 'expired' }}"},
            "sync_token_rejected":{"type":"HttpResponseFilter","action":"FAIL","http_codes":[401],"error_message":"Sync token rejected","predicate":"{{ response.error == 'rejected' }}"}
        },
        "error_filters":{
            "oauth_token_rejected":{"type":"HttpResponseFilter","action":"IGNORE","http_codes":[400],"error_message":"OAuth token rejected","predicate":"{{ response.error == 'invalid_grant' }}"}
        },
        "record_filters":{
            "api_token_valid":{"type":"RecordFilter","condition":"{{ record.active }}"}
        }
    }});
    let mut errors = Vec::new();
    inspect_inline_secrets(&value, "source", "", &mut errors);
    assert!(errors.is_empty(), "{errors:?}");
}

#[test]
fn literal_under_a_credential_key_is_still_refused() {
    for (value, path) in [
        (json!({"api_key":"abc123"}), "/api_key"),
        (json!({"password":5}), "/password"),
        (json!({"client_secret":true}), "/client_secret"),
        // An object with no `type`, or a `type` outside the component set, is not a component.
        (
            json!({"definitions":{"response_filters":{"token_expired":{"value":"abc"}}}}),
            "/definitions/response_filters/token_expired",
        ),
        (
            json!({"definitions":{"response_filters":{"token_expired":{"type":"NotAComponent"}}}}),
            "/definitions/response_filters/token_expired",
        ),
        // A component type inside a request body is data, not a component.
        (
            json!({"definitions":{"streams":{"s":{"type":"DeclarativeStream","retriever":{"requester":{"type":"HttpRequester","request_body_json":{"password":{"type":"HttpRequester","value":"abc"}}}}}}}}),
            "/definitions/streams/s/retriever/requester/request_body_json/password",
        ),
    ] {
        let mut errors = Vec::new();
        inspect_inline_secrets(&value, "source", "", &mut errors);
        assert_eq!(errors.len(), 1, "{value}");
        assert_eq!(errors[0].code, "RNL-INLINE-SECRET");
        assert_eq!(errors[0].path, path);
    }
}

/// greenhouse files its two OAuth authenticators under `definitions.authenticators.*`: a group
/// of reusable components, each one a definition. Its name fields (`access_token_name`) are
/// structure there as they are in an authenticator position, and a literal credential in it is
/// still found.
#[test]
fn an_oauth_authenticator_filed_in_a_definitions_group_is_a_definition() {
    let oauth = |client_secret: &str| {
        json!({"definitions":{"authenticators":{"authorization_code":{
            "type":"OAuthAuthenticator",
            "token_refresh_endpoint":"https://auth.example.invalid/token",
            "grant_type":"refresh_token",
            "client_id":"{{ config['credentials']['client_id'] }}",
            "client_secret": client_secret,
            "refresh_token":"{{ config['credentials']['refresh_token'] }}",
            "access_token_name":"access_token",
            "expires_in_name":"expires_at",
            "token_expiry_date_format":"%Y-%m-%dT%H:%M:%S%z",
            "refresh_token_error_key":"error",
            "refresh_token_updater":{"refresh_token_name":"refresh_token",
                "access_token_config_path":["credentials","access_token"],
                "refresh_token_config_path":["credentials","refresh_token"]}}}}})
    };
    let mut errors = Vec::new();
    inspect_inline_secrets(
        &oauth("{{ config['credentials']['client_secret'] }}"),
        "source",
        "",
        &mut errors,
    );
    assert!(errors.is_empty(), "{errors:?}");
    inspect_inline_secrets(&oauth("literal-credential"), "source", "", &mut errors);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(
        errors[0].path,
        "/definitions/authenticators/authorization_code/client_secret"
    );
}

#[test]
fn literal_inside_a_named_component_is_found_at_its_own_path() {
    let value = json!({"definitions":{"response_filters":{"token_expired":{"type":"HttpResponseFilter","error_message":"x","password":"hunter2"}}}});
    let mut errors = Vec::new();
    inspect_inline_secrets(&value, "source", "", &mut errors);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(errors[0].code, "RNL-INLINE-SECRET");
    assert_eq!(
        errors[0].path,
        "/definitions/response_filters/token_expired/password"
    );
    assert!(!serde_json::to_string(&errors).unwrap().contains("hunter2"));
}

#[test]
fn non_string_credential_values_are_rejected() {
    for secret in [
        json!(7),
        json!(true),
        json!({"nested":"secret"}),
        json!(["secret"]),
    ] {
        let mut errors = Vec::new();
        inspect_inline_secrets(&json!({"api_key": secret}), "connection", "", &mut errors);
        assert_eq!(errors[0].code, "RNL-INLINE-SECRET");
    }
}

#[test]
fn connection_schedule_accepts_google_cron_subset_and_rejects_invalid_values() {
    assert!(valid_schedule("*/15 * * * *"));
    assert!(valid_schedule("0,30 8-18/2 * 1,6,12 1-5"));
    assert!(valid_schedule("0 0 * * 7"));
    assert!(!valid_schedule(""));
    assert!(!valid_schedule("0 0 * *"));
    assert!(!valid_schedule("60 * * * *"));
    assert!(!valid_schedule("0 24 * * *"));
    assert!(!valid_schedule("@hourly"));
    assert!(!valid_schedule("0 0 * * monday"));
    assert!(!valid_schedule("*/0 * * * *"));
    assert!(!valid_schedule("*/60 * * * *"));
    assert!(!valid_schedule("0 0 1-1 * *"));
}

#[test]
fn secret_values_are_never_in_diagnostics() {
    let value = json!({"authenticator":{"api_token":"canary-secret-value"}});
    let mut errors = Vec::new();
    inspect_inline_secrets(&value, "source", "", &mut errors);
    assert_eq!(errors[0].code, "RNL-INLINE-SECRET");
    assert!(
        !serde_json::to_string(&errors)
            .unwrap()
            .contains("canary-secret-value")
    );
}

#[test]
fn cursor_identity_tracks_selected_cursor_subtree_in_any_sync_mode() {
    let left = json!({"streams":[{"name":"items","incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"updated_at"}}]});
    let selection = json!([{"name":"items","sync_mode":"full_refresh"}]);
    let first = cursor_identity(&left, selection.as_array().unwrap()).unwrap();
    let reordered = json!({"streams":[{"incremental_sync":{"cursor_field":"updated_at","type":"DatetimeBasedCursor"},"name":"items"}]});
    assert_eq!(
        first,
        cursor_identity(&reordered, selection.as_array().unwrap()).unwrap()
    );
    let changed = json!({"streams":[{"name":"items","incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"created_at"}}]});
    assert_ne!(
        first,
        cursor_identity(&changed, selection.as_array().unwrap()).unwrap()
    );
}

#[test]
fn a_destination_declared_not_compiled_reports_one_diagnostic_naming_its_feature() {
    destinations::register_not_compiled("absent-direct", "absent-direct-feature", None).unwrap();
    let source = json!({"streams":[{"name":"items"}]});
    let connection = json!({"id":"sample","streams":[{"name":"items","sync_mode":"full_refresh"}]});
    // Fields only the missing adapter knows, and a dedup mode whose stream
    // rules (primary key, typed cursor) this source does not meet, are not
    // checked: the missing feature is the one diagnostic.
    let destination = json!({
        "type":"absent-direct", "project_id":"demo", "dataset_id":"analytics",
        "write_mode":"append_deduped", "schema":{"type":"object"}
    });
    let errors = validate_configs(&source, &connection, &destination);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(errors[0].code, crate::adapters::ADAPTER_NOT_COMPILED);
    assert_eq!(errors[0].document, "destination");
    assert_eq!(errors[0].path, "/type");
    assert_eq!(
        errors[0].message,
        "Destination type absent-direct is not compiled into this build; rebuild with the Cargo feature `absent-direct-feature`."
    );
}

#[test]
fn incremental_overwrite_pair_is_rejected() {
    let source = json!({"streams":[{"name":"items"}]});
    let connection = json!({"id":"sample","streams":[{"name":"items","sync_mode":"incremental"}]});
    let destination = json!({"type":"gcs","bucket":"example","format":"avro","write_mode":"overwrite","schema":{"type":"object"}});
    let errors = validate_configs(&source, &connection, &destination);
    assert!(
        errors
            .iter()
            .any(|error| error.code == "RNL-SYNC-DESTINATION-INCOMPATIBLE")
    );
}

#[test]
fn the_removed_output_options_are_unknown_destination_fields() {
    let source = json!({"streams":[{"name":"items", "primary_key":"id",
        "schema_loader":{"schema":{"type":"object", "properties":{"id":{"type":"integer"}}}}}]});
    let connection =
        json!({"id":"layout", "streams":[{"name":"items", "sync_mode":"full_refresh"}]});
    let destination = json!({"type":"gcs", "bucket":"example-bucket", "format":"avro", "write_mode":"overwrite_deduped",
        "schema":{"type":"object", "properties":{"id":{"type":"integer"}}}});
    assert!(validate_configs(&source, &connection, &destination).is_empty());
    for (option, value) in [("column_profile", "runnel"), ("record_layout", "direct")] {
        let mut removed = destination.clone();
        removed[option] = json!(value);
        let errors = validate_configs(&source, &connection, &removed);
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert_eq!(errors[0].code, "RNL-DOCUMENT-UNKNOWN-FIELD");
        assert_eq!(errors[0].path, format!("/{option}"));
    }
}

#[test]
fn destination_sync_mode_matrix_accepts_only_the_five_airbyte_pairs() {
    let source = json!({"streams":[{
        "name":"items",
        "primary_key":"id",
        "incremental_sync":{"type":"DatetimeBasedCursor"},
        "schema_loader":{"schema":{"type":"object","properties":{"id":{"type":"integer"}}}}
    }]});
    let destination = |write_mode| {
        json!({
            "type":"gcs", "bucket":"example", "format":"avro",
            "write_mode":write_mode, "schema":{"type":"object"}
        })
    };

    for write_mode in ["append", "overwrite", "overwrite_deduped"] {
        let connection =
            json!({"id":"sample","streams":[{"name":"items","sync_mode":"full_refresh"}]});
        assert!(
            validate_configs(&source, &connection, &destination(write_mode)).is_empty(),
            "full_refresh + {write_mode} should validate"
        );
    }
    for write_mode in ["append", "append_deduped"] {
        let connection =
            json!({"id":"sample","streams":[{"name":"items","sync_mode":"incremental"}]});
        assert!(
            validate_configs(&source, &connection, &destination(write_mode)).is_empty(),
            "incremental + {write_mode} should validate"
        );
    }
    for write_mode in ["overwrite", "overwrite_deduped"] {
        let connection =
            json!({"id":"sample","streams":[{"name":"items","sync_mode":"incremental"}]});
        assert!(
            validate_configs(&source, &connection, &destination(write_mode))
                .iter()
                .any(|error| error.code == "RNL-SYNC-DESTINATION-INCOMPATIBLE"),
            "incremental + {write_mode} should be rejected"
        );
    }

    let full_refresh =
        json!({"id":"sample","streams":[{"name":"items","sync_mode":"full_refresh"}]});
    assert!(
        validate_configs(&source, &full_refresh, &destination("append_deduped"))
            .iter()
            .any(|error| error.code == "RNL-SYNC-DESTINATION-INCOMPATIBLE")
    );
    let mut missing_key = source.clone();
    missing_key["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("primary_key");
    assert!(
        validate_configs(&missing_key, &full_refresh, &destination("append_deduped"))
            .iter()
            .any(|error| error.code == "RNL-PRIMARY-KEY-REQUIRED")
    );

    let mut empty_key = source;
    empty_key["streams"][0]["primary_key"] = json!("");
    assert!(
        validate_configs(&empty_key, &full_refresh, &destination("append_deduped"))
            .iter()
            .any(|error| error.code == "RNL-PRIMARY-KEY-REQUIRED")
    );
}

#[test]
fn primary_key_paths_must_exist_in_the_source_schema() {
    let source = json!({
        "streams":[{
            "name":"items",
            "primary_key":[["tenant","code"],["id"]],
            "schema_loader":{"schema":{
                "type":"object",
                "properties":{
                    "id":{"type":"integer"},
                    "tenant":{"type":"object","properties":{"code":{"type":"string"}}}
                }
            }}
        }]
    });
    let connection = json!({"id":"sample","streams":[{"name":"items","sync_mode":"full_refresh"}]});
    let destination = json!({"type":"gcs","bucket":"example","format":"avro","write_mode":"overwrite","schema":{"type":"object"}});
    assert!(validate_configs(&source, &connection, &destination).is_empty());

    let mut dedup_destination = destination.clone();
    dedup_destination["write_mode"] = json!("append_deduped");
    let valid_dedup_errors = validate_configs(&source, &connection, &dedup_destination);
    assert!(
        !valid_dedup_errors
            .iter()
            .any(|error| error.code == "RNL-PRIMARY-KEY-SCHEMA-MISMATCH")
    );

    let mut invalid_source = source;
    invalid_source["streams"][0]["primary_key"] = json!([["tenant", "missing"]]);
    let errors = validate_configs(&invalid_source, &connection, &dedup_destination);
    assert!(errors.iter().any(|error| {
        error.code == "RNL-PRIMARY-KEY-SCHEMA-MISMATCH" && error.path == "/streams/0/primary_key"
    }));
}

#[test]
fn primary_keys_are_validated_only_for_selected_streams_in_dedup_modes() {
    let items_schema = json!({"type":"object","properties":{"id":{"type":"integer"}}});
    let source = json!({
        "definitions":{"items":{
            "name":"items",
            "primary_key":"id",
            "schema_loader":{"schema":items_schema}
        }},
        "streams":[
            {"name":"odd","primary_key":[""]},
            {"name":"keyless"},
            {"$ref":"#/definitions/items"}
        ]
    });
    let connection = json!({"id":"sample","streams":[{"name":"items","sync_mode":"full_refresh"}]});
    let destination = |write_mode| {
        json!({
            "type":"gcs", "bucket":"example", "format":"avro",
            "write_mode":write_mode, "schema":{"type":"object"}
        })
    };

    // Unselected streams with odd or missing keys never block a connection.
    for write_mode in ["append", "overwrite", "overwrite_deduped"] {
        let errors = validate_configs(&source, &connection, &destination(write_mode));
        assert!(errors.is_empty(), "{write_mode}: {errors:?}");
    }

    // A selected stream's odd key is irrelevant outside dedup modes.
    let odd_connection =
        json!({"id":"sample","streams":[{"name":"odd","sync_mode":"full_refresh"}]});
    assert!(validate_configs(&source, &odd_connection, &destination("append")).is_empty());
    let errors = validate_configs(&source, &odd_connection, &destination("overwrite_deduped"));
    assert!(errors.iter().any(|error| {
        error.code == "RNL-PRIMARY-KEY-INVALID" && error.path == "/streams/0/primary_key"
    }));
    let errors = validate_configs(&source, &odd_connection, &destination("append_deduped"));
    assert!(errors.iter().any(|error| {
        error.code == "RNL-PRIMARY-KEY-INVALID" && error.path == "/streams/0/primary_key"
    }));

    // Airbyte's empty-list form means "no key": fine for append, rejected for dedup.
    let mut empty_list = source.clone();
    empty_list["definitions"]["items"]["primary_key"] = json!([]);
    assert!(validate_configs(&empty_list, &connection, &destination("append")).is_empty());
    let errors = validate_configs(&empty_list, &connection, &destination("overwrite_deduped"));
    assert!(errors.iter().any(|error| {
        error.code == "RNL-PRIMARY-KEY-REQUIRED" && error.path == "/streams/2/primary_key"
    }));
    let errors = validate_configs(&empty_list, &connection, &destination("append_deduped"));
    assert!(errors.iter().any(|error| {
        error.code == "RNL-PRIMARY-KEY-REQUIRED" && error.path == "/streams/2/primary_key"
    }));

    // Selected keyless streams still fail closed in dedup modes, at the manifest index.
    let keyless_connection =
        json!({"id":"sample","streams":[{"name":"keyless","sync_mode":"full_refresh"}]});
    let errors = validate_configs(
        &source,
        &keyless_connection,
        &destination("overwrite_deduped"),
    );
    assert!(errors.iter().any(|error| {
        error.code == "RNL-PRIMARY-KEY-REQUIRED" && error.path == "/streams/1/primary_key"
    }));
    let errors = validate_configs(&source, &keyless_connection, &destination("append_deduped"));
    assert!(errors.iter().any(|error| {
        error.code == "RNL-PRIMARY-KEY-REQUIRED" && error.path == "/streams/1/primary_key"
    }));
    let mut mismatched = source;
    mismatched["definitions"]["items"]["primary_key"] = json!("missing");
    let errors = validate_configs(&mismatched, &connection, &destination("overwrite_deduped"));
    assert!(errors.iter().any(|error| {
        error.code == "RNL-PRIMARY-KEY-SCHEMA-MISMATCH" && error.path == "/streams/2/primary_key"
    }));
    let errors = validate_configs(&mismatched, &connection, &destination("append_deduped"));
    assert!(errors.iter().any(|error| {
        error.code == "RNL-PRIMARY-KEY-SCHEMA-MISMATCH" && error.path == "/streams/2/primary_key"
    }));
}

#[test]
fn schedule_validation_is_reported_through_connection_config_validation() {
    let source = json!({"streams":[{"name":"items"}]});
    let destination = json!({"type":"gcs","bucket":"example","format":"avro","write_mode":"overwrite","schema":{"type":"object"}});
    for (schedule, expected_invalid) in [("0 */2 * * *", false), ("not cron", true)] {
        let connection = json!({"id":"sample","schedule":schedule,"streams":[{"name":"items","sync_mode":"full_refresh"}]});
        let errors = validate_configs(&source, &connection, &destination);
        assert_eq!(
            errors
                .iter()
                .any(|error| error.code == "RNL-SCHEDULE-INVALID"),
            expected_invalid,
            "unexpected schedule validation result for {schedule}"
        );
    }
}

#[test]
fn destination_mapping_policy_reserves_payload_json() {
    let schema = json!({"type":"object","properties":{"_runnel_data_json":{"type":"string"}}});
    let error = match mapping::Mapper::compile(&schema, "avro") {
        Err(error) => error,
        Ok(_) => panic!("_runnel_data_json must be reserved"),
    };
    assert_eq!(error.code(), "RNL-DESTINATION-PAYLOAD-RESERVED");
}

#[test]
fn secret_diagnostics_keep_codes_and_paths_with_neutral_messages() {
    let too_many: Map<String, Value> = (0..257)
        .map(|index| {
            (
                format!("field_{index}"),
                json!("projects/p/secrets/s/versions/1"),
            )
        })
        .collect();
    for references in [
        json!("not-an-object"),
        json!({"api_key": "not-a-reference"}),
        Value::Object(too_many),
    ] {
        let connection = json!({"secrets": references});
        let mut errors = Vec::new();
        validate_secret_references(&connection, &mut errors);
        assert!(!errors.is_empty(), "{references}");
        for error in &errors {
            assert_eq!(error.code, "RNL-SECRET-REFERENCE-INVALID");
            assert_eq!(error.document, "connection");
            assert_eq!(error.path, "/secrets");
            assert!(
                !error.message.contains("Secret Manager"),
                "{}",
                error.message
            );
        }
    }
}

#[test]
fn a_connection_may_not_reference_a_serve_token_variable() {
    crate::secrets::register_syntax(std::sync::Arc::new(crate::secrets::EnvSyntax));
    for name in crate::secrets::RESERVED_VARIABLES {
        let connection = json!({"secrets": {"api_key": format!("env:{name}")}});
        let mut errors = Vec::new();
        validate_secret_references(&connection, &mut errors);
        assert_eq!(errors.len(), 1, "{name}: {errors:?}");
        assert_eq!(errors[0].code, "RNL-SECRET-ENV-RESERVED");
        assert_eq!(errors[0].path, "/secrets/api_key");
        assert!(!errors[0].message.contains(name));
    }
    let allowed = json!({"secrets": {"api_key": "env:EXAMPLE_API_KEY"}});
    let mut errors = Vec::new();
    validate_secret_references(&allowed, &mut errors);
    assert!(errors.is_empty(), "{errors:?}");
}

#[test]
fn connection_resources_validate_names_and_ranges() {
    let mut diagnostics = Vec::new();
    execution::validate_connection_resources(
        &serde_json::json!({"resources": {
            "batch_records": 1000,
            "parent_cache_bytes": 33554432
        }}),
        &mut diagnostics,
    );
    assert!(diagnostics.is_empty());
    execution::validate_connection_resources(
        &serde_json::json!({"resources": {
            "memory_limit_bytes": 268435456,
            "batch_records": 0,
            "parent_cache_bytes": -1,
            "misspelled": 1
        }}),
        &mut diagnostics,
    );
    assert_eq!(diagnostics.len(), 4);
    assert!(
        diagnostics
            .iter()
            .all(|diagnostic| diagnostic.code == "RNL-CONNECTION-LIMITS-INVALID")
    );
    let mem_diag = diagnostics
        .iter()
        .find(|d| d.path == "/resources/memory_limit_bytes")
        .expect("memory_limit_bytes diagnostic");
    assert!(
        mem_diag.message.contains("--memory-limit-bytes"),
        "{}",
        mem_diag.message
    );
}
