use super::{
    bind_source_identity, filter_object_keys, stream_referenced_config_keys,
    stream_resolved_definition,
};
use serde_json::json;
use std::collections::BTreeSet;

#[test]
fn explicit_source_identity_is_stable_scoped_and_never_echoed_on_error() {
    let digest = "a".repeat(64);
    let legacy = bind_source_identity(&json!({}), digest.clone()).unwrap();
    assert_eq!(legacy, digest);
    let connection = json!({"source_identity":"tenant-a/usw2", "config":{"timeout":1},
        "secrets":{"token":"projects/p/secrets/s/versions/1"}});
    let bound = bind_source_identity(&connection, digest.clone()).unwrap();
    assert_ne!(bound, legacy);
    let rotated = json!({"source_identity":"tenant-a/usw2", "config":{"timeout":30},
        "secrets":{"token":"projects/p/secrets/s/versions/2"}});
    assert_eq!(
        bound,
        bind_source_identity(&rotated, digest.clone()).unwrap()
    );
    assert_ne!(
        bound,
        bind_source_identity(&json!({"source_identity":"tenant-b/usw2"}), digest.clone()).unwrap()
    );
    assert_ne!(
        bound,
        bind_source_identity(&connection, "b".repeat(64)).unwrap()
    );
    for invalid in [
        json!(null),
        json!(3),
        json!(""),
        json!("/leading"),
        json!("trailing/"),
        json!("a//b"),
        json!("a/../b"),
        json!("env:SECRET"),
        json!("projects/p/secrets/s/versions/1"),
        json!("projects/p/secrets/s"),
        json!("x".repeat(129)),
    ] {
        let error =
            bind_source_identity(&json!({"source_identity":invalid}), digest.clone()).unwrap_err();
        assert_eq!(error.code, "RNL-SOURCE-IDENTITY-INVALID");
        if let Some(text) = invalid.as_str()
            && text.len() > 2
        {
            assert!(!error.message.contains(text));
        }
    }
}

#[test]
fn stream_resolved_definition_and_config_keys_isolate_unrelated_entries() {
    let source = json!({
        "type": "DeclarativeSource",
        "version": "1.0.0",
        "spec": {"connection_specification": {"properties": {"unused": {"type": "string"}}}},
        "definitions": {
            "base": {
                "url_base": "https://{{ config['region'] }}.example.com",
                "authenticator": {"$ref": "#/definitions/auth"}
            },
            "auth": {
                "type": "ApiKeyAuthenticator",
                "api_token": "Bearer {{ config['api_key'] }}"
            },
            "other_def": {"note": "{{ config['other_secret'] }}"}
        },
        "streams": [
            {
                "name": "a",
                "description": "{{ config['ignored_doc'] }}",
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": {"$ref": "#/definitions/base", "path": "/a"}
                },
                "schema_loader": {
                    "type": "InlineSchemaLoader",
                    "schema": {"description": "{{ config['ignored_schema'] }}"}
                }
            },
            {
                "name": "b",
                "retriever": {"requester": {"$ref": "#/definitions/other_def"}}
            }
        ]
    });
    let def_a = stream_resolved_definition(&source, &source["streams"][0]);
    assert!(def_a["referenced"].get("#/definitions/base").is_some());
    assert!(def_a["referenced"].get("#/definitions/auth").is_some());
    assert!(def_a["referenced"].get("#/definitions/other_def").is_none());

    let keys = stream_referenced_config_keys(&def_a, true);
    assert_eq!(
        keys,
        BTreeSet::from(["api_key".to_owned(), "region".to_owned()])
    );
    let filtered = filter_object_keys(Some(&json!({"region": "usw2", "unrelated": "x"})), &keys);
    assert_eq!(filtered, json!({"region": "usw2"}));
}

#[test]
fn execution_tuning_is_excluded_only_where_it_is_used_as_tuning() {
    let definition = serde_json::json!({
        "type": "DeclarativeSource",
        "api_budget": {"policies": [{"limit": "{{ config['requests_per_minute'] }}"}]},
        "streams": [{
            "incremental_sync": {
                "type": "DatetimeBasedCursor",
                "start_datetime": {"datetime": "{{ config['start_date'] }}"},
                "end_datetime": {"datetime": "{{ config['end_date'] }}"},
                "lookback_window": "{{ config['lookback'] }}",
                "step": "{{ config['window'] }}"
            },
            "retriever": {
                "paginator": {"pagination_strategy": {
                    "type": "PageIncrement", "page_size": "{{ config['page_size'] }}"
                }},
                "requester": {"request_headers": {"X-Scope": "{{ config['page_size'] }}"}}
            }
        }]
    });
    let scope = stream_referenced_config_keys(&definition, false);
    assert_eq!(
        scope,
        ["page_size".to_owned(), "start_date".to_owned()].into()
    );
    assert_eq!(stream_referenced_config_keys(&definition, true).len(), 6);
}
