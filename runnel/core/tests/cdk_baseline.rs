//! Pin upgrades must not silently admit executable behavior the runtime ignores.
#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

mod common;

use runnel_core::{ValidatedConfiguration, ValidationFailure};
use serde_json::{Value, json};
use std::path::PathBuf;

struct Documents(PathBuf);
impl Documents {
    fn new() -> Self {
        let root =
            std::env::temp_dir().join(format!("runnel-cdk-baseline-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        Self(root)
    }

    fn load(&self, source: &Value) -> Result<ValidatedConfiguration, ValidationFailure> {
        self.load_with_config(source, json!({}), json!({}))
    }

    fn load_with_config(
        &self,
        source: &Value,
        config: Value,
        extra_secrets: Value,
    ) -> Result<ValidatedConfiguration, ValidationFailure> {
        self.load_with_mode(source, config, extra_secrets, "full_refresh")
    }

    fn load_with_mode(
        &self,
        source: &Value,
        config: Value,
        extra_secrets: Value,
        sync_mode: &str,
    ) -> Result<ValidatedConfiguration, ValidationFailure> {
        common::register_objects();
        let mut connection = json!({
            "id":"cdk-baseline", "streams":[{"name":"items","sync_mode":sync_mode}],
            "secrets":{
                "client_id":"projects/runnel-test/secrets/client-id/versions/1",
                "client_secret":"projects/runnel-test/secrets/client-secret/versions/1"
            }
        });
        if config.as_object().is_some_and(|config| !config.is_empty()) {
            connection["config"] = config;
        }
        connection["secrets"]
            .as_object_mut()
            .unwrap()
            .extend(extra_secrets.as_object().unwrap().clone());
        for (name, value) in [
            ("source.json", source.clone()),
            ("connection.json", connection),
            (
                "destination.json",
                json!({
                    "type":"gcs", "bucket":"runnel-test", "prefix":"cdk-baseline",
                    "format":"avro", "write_mode":if sync_mode == "incremental" { "append" } else { "overwrite" },
                    "schema":{"type":"object","additionalProperties":true}
                }),
            ),
        ] {
            std::fs::write(self.0.join(name), serde_json::to_vec(&value).unwrap()).unwrap();
        }
        #[cfg(feature = "airbyte-import")]
        common::scripted::convert_source(&self.0.join("source.json"));
        // This offline entry point has no HTTP or secret-access ports.
        fixture_connection::load(
            &self.0.join("source.json"),
            &self.0.join("connection.json"),
            &self.0.join("destination.json"),
        )
    }
}
impl Drop for Documents {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn source() -> Value {
    json!({
        "type":"DeclarativeSource", "version":"7.45.0",
        "check":{"type":"CheckStream","stream_names":["items"]},
        "streams":[{"type":"DeclarativeStream", "name":"items",
            "retriever":{"type":"SimpleRetriever",
                "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
                "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":[]}}
            },
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","properties":{"id":{"type":"integer"}}}}
        }]
    })
}

fn refused(source: &Value, expected_path: &str) {
    refused_with_config(source, expected_path, json!({}), json!({}));
}

fn refused_with_config(source: &Value, expected_path: &str, config: Value, secrets: Value) {
    let errors = match Documents::new().load_with_config(source, config, secrets) {
        Ok(_) => panic!("unsupported execution behavior was admitted"),
        Err(ValidationFailure(errors)) => errors,
    };
    assert!(
        !errors
            .iter()
            .any(|e| e.code == "RNL-MANIFEST-SCHEMA-INVALID"),
        "valid 7.45 schema was rejected: {errors:?}"
    );
    assert!(
        errors
            .iter()
            .any(|e| e.code == "RNL-MANIFEST-COMPONENT-UNSUPPORTED"
                && e.path.starts_with(expected_path)),
        "missing precise refusal: {errors:?}"
    );
}

#[cfg(feature = "airbyte-import")]
#[test]
fn cdk_745_baseline_preserves_older_manifest_versions() {
    let documents = Documents::new();
    for version in ["7.32.0", "7.45.0"] {
        let mut source = source();
        source["version"] = version.into();
        let loaded = documents.load(&source).unwrap();
        assert_eq!(
            loaded.plan.cursor_identity().unwrap().manifest_version,
            version
        );
    }
}

#[cfg(feature = "airbyte-import")]
#[test]
fn cdk_745_sync_token_cursor_loads_offline() {
    let mut token = source();
    token["streams"][0]["incremental_sync"] = json!({
        "type":"SyncTokenCursor", "token_path":["nextSyncToken"],
        "token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"sync_token"}
    });
    let loaded = Documents::new().load(&token).unwrap();
    let stream = &loaded.plan.discover_streams()[0];
    assert!(
        stream
            .supported_sync_modes
            .contains(&runnel_core::execution::SyncMode::Incremental)
    );
    assert_eq!(stream.cursor_field, None);
    Documents::new()
        .load_with_mode(&token, json!({}), json!({}), "incremental")
        .unwrap();

    token["streams"][0]["incremental_sync"]["cursor_field"] = json!("id");
    let loaded = Documents::new().load(&token).unwrap();
    assert_eq!(
        loaded.plan.discover_streams()[0].cursor_field.as_deref(),
        Some("id")
    );
}

#[test]
fn cdk_745_sync_token_refuses_partitioning_and_unsafe_contexts_offline() {
    let mut token = source();
    token["streams"][0]["incremental_sync"] = json!({
        "type":"SyncTokenCursor", "token_path":["nextSyncToken"],
        "token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"sync_token"}
    });
    let mut partitioned = token.clone();
    partitioned["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"ListPartitionRouter", "values":["a"], "cursor_field":"tenant"
    });
    assert!(Documents::new().load(&partitioned).is_err());

    for condition in [
        "{{ record.id }}",
        "{{ stream_state.token }}",
        "{{ config.client_secret }}",
    ] {
        let mut unsafe_source = token.clone();
        unsafe_source["streams"][0]["incremental_sync"]["completion_condition"] = json!(condition);
        assert!(
            Documents::new().load(&unsafe_source).is_err(),
            "{condition}"
        );
    }
}

fn source_with_wait(strategy: Value) -> Value {
    let mut source = source();
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler", "backoff_strategies":[strategy]
    });
    source
}

fn wait(expression: &str) -> Value {
    json!({"type":"WaitTimeFromResponse", "wait_time_in_seconds":expression})
}

#[cfg(feature = "airbyte-import")]
#[test]
fn cdk_745_response_wait_refuses_unavailable_contexts() {
    for expression in [
        "{{ request_url }}",
        "{{ stream_state.retry_in }}",
        "{{ attempt_count }}",
        "{{ record.retry_in }}",
        "{{ last_page_size + 7 }}{% set last_page_size = 0 %}",
        "{% if false %}{% set record = 0 %}{% endif %}{{ record }}",
    ] {
        refused(
            &source_with_wait(wait(expression)),
            "/streams/0/retriever/requester/error_handler",
        );
    }
    for maximum in [
        "{{ response.retry_in }}",
        "{{ headers['Retry-After'] }}",
        "{{ now_utc().timestamp() }}",
        "{{ response.retry_in }}{% set response = 0 %}",
    ] {
        let mut strategy = wait("{{ response.retry_in }}");
        strategy["max_waiting_time_in_seconds"] = json!(maximum);
        refused(
            &source_with_wait(strategy),
            "/streams/0/retriever/requester/error_handler",
        );
    }
}

fn source_with_predicate(predicate: &str) -> Value {
    let mut source = source();
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler", "response_filters":[{
            "type":"HttpResponseFilter", "action":"IGNORE", "predicate":predicate
        }]
    });
    source
}

#[cfg(feature = "airbyte-import")]
#[test]
fn cdk_745_request_url_predicates_load_offline() {
    let documents = Documents::new();
    for predicate in [
        "{{ request_url.endswith('/items') }}",
        "{{ request_url == 'https://example.invalid/items' and response.ok }}",
        "{{ request_url.startswith('https://') and headers['x-result'] == 'done' }}",
    ] {
        let result = documents.load(&source_with_predicate(predicate));
        assert!(result.is_ok(), "{predicate}: {:?}", result.err());
    }
}

/// The same stream as [`source`], written as a Runnel manifest. Its `config_schema` declares every
/// field the ported tests read, and marks the credentials secret.
fn native_source() -> Value {
    json!({
        "api_version":"runnel/v1", "kind":"manifest", "id":"cdk-baseline", "version":"0.1.0",
        "base_url":"https://example.invalid/",
        "config_schema":{
            "type":"object", "additionalProperties":false,
            "properties":{
                "client_id":{"type":"string", "secret":true},
                "client_secret":{"type":"string", "secret":true},
                "missing_secret":{"type":"string", "secret":true},
                "header":{"type":"string"},
                "delay":{"type":"integer"},
                "maximum":{"type":"integer"},
                "delay_key":{"type":"string"},
                "credentials":{
                    "type":"object", "additionalProperties":false,
                    "properties":{
                        "auth_type":{"type":"integer"},
                        "token":{"type":"string", "secret":true}
                    }
                }
            }
        },
        "check":{"stream_names":["items"]},
        "streams":[{
            "name":"items", "path":"items",
            "schema":{"type":"object","properties":{"id":{"type":"integer"}}}
        }]
    })
}

fn native_with_backoff(strategy: Value) -> Value {
    let mut source = native_source();
    source["streams"][0]["retry"] = json!({"backoff":[strategy]});
    source
}

fn from_response(expression: &str) -> Value {
    json!({"from_response":{"wait_seconds":expression}})
}

fn native_with_wait(expression: &str, maximum: Option<Value>) -> Value {
    let mut strategy = from_response(expression);
    if let Some(maximum) = maximum {
        strategy["from_response"]["max_wait_seconds"] = maximum;
    }
    native_with_backoff(strategy)
}

fn native_with_predicate(predicate: &str) -> Value {
    let mut source = native_source();
    source["streams"][0]["retry"] = json!({"rules":[{"action":"ignore", "predicate":predicate}]});
    source
}

/// The path under which a native stream's `retry` is reported: the loader lowers a Runnel manifest
/// to its internal graph first, and a diagnostic names the lowered location.
const RETRY_PATH: &str = "/streams/0/retriever/requester/error_handler";

/// A Runnel manifest the loader refuses: a precise `RNL-MANIFEST-COMPONENT-UNSUPPORTED` or
/// `RNL-RETRY-BACKOFF-TEMPLATE-UNSUPPORTED` refusal at `expected_path` (or under it), and no
/// schema failure.
fn native_refused(source: &Value, expected_path: &str, config: Value, secrets: Value) {
    let errors = match Documents::new().load_with_config(source, config, secrets) {
        Ok(_) => panic!("unsupported execution behavior was admitted"),
        Err(ValidationFailure(errors)) => errors,
    };
    assert!(
        !errors.iter().any(|e| e.code == "RNL-MANIFEST-INVALID"),
        "valid manifest was rejected by the schema: {errors:?}"
    );
    assert!(
        errors
            .iter()
            .any(|e| (e.code == "RNL-MANIFEST-COMPONENT-UNSUPPORTED"
                || e.code == "RNL-RETRY-BACKOFF-TEMPLATE-UNSUPPORTED")
                && e.path.starts_with(expected_path)),
        "missing precise refusal at {expected_path}: {errors:?}"
    );
}

#[test]
fn cdk_745_response_wait_loads_supported_contexts_and_templates() {
    let documents = Documents::new();
    let config = json!({"header":"Retry-After", "delay":5, "maximum":60});
    for expression in [
        "{{ response.retry_after_seconds }}",
        "{{ headers[config['header']] }}",
        "{{ config['delay'] }}",
        "{{ response.retry_in }}.0",
        "{% if response.retry_in %}{{ response.retry_in }}{% else %}{{ config['delay'] }}{% endif %}",
        "{{ max(1, timestamp(response.retry_at) - now_utc().timestamp()) }}",
    ] {
        let source = native_with_wait(expression, Some(json!("{{ config['maximum'] }}")));
        let result = documents.load_with_config(&source, config.clone(), json!({}));
        assert!(
            result.is_ok(),
            "{expression}: {}",
            result.err().map_or_else(String::new, |e| format!("{e:?}"))
        );
    }
}

#[test]
fn cdk_745_response_wait_refuses_secrets_and_invalid_maximum() {
    let extra_secrets =
        json!({"credentials.token":"projects/runnel-test/secrets/token/versions/1"});
    for expression in [
        "{{ config['client_secret'] }}",
        "{{ config.client_secret.missing }}",
        "{{ config.get('client_secret', {}).get('missing') }}",
        "{{ config['credentials']['token'] }}",
        "{{ config.credentials.token.missing }}",
    ] {
        native_refused(
            &native_with_wait(expression, None),
            RETRY_PATH,
            json!({}),
            extra_secrets.clone(),
        );
    }
    for maximum in [
        json!(-1),
        json!("invalid"),
        json!("nan"),
        json!("inf"),
        json!("{{ config['client_secret'] }}"),
        json!("{{ config['credentials']['token'] }}"),
        json!("{{ config.credentials.token.missing }}"),
    ] {
        native_refused(
            &native_with_wait("{{ response.retry_in }}", Some(maximum)),
            RETRY_PATH,
            json!({}),
            extra_secrets.clone(),
        );
    }
}

#[test]
fn cdk_745_response_wait_allows_literal_sibling_of_secret() {
    let config = json!({"credentials":{"auth_type":42}});
    let secrets = json!({"credentials.token":"projects/runnel-test/secrets/token/versions/1"});
    let source = native_with_wait(
        "{{ config.credentials.auth_type }}",
        Some(json!("{{ config.credentials.auth_type }}")),
    );
    let result = Documents::new().load_with_config(&source, config, secrets);
    assert!(
        result.is_ok(),
        "safe sibling was refused: {:?}",
        result.err()
    );
}

#[test]
fn cdk_745_response_wait_refuses_unknown_fields() {
    let mut strategy = from_response("{{ response.retry_in }}");
    strategy["from_response"]["unknown_wait_field"] = json!("must-not-be-ignored");
    let Err(ValidationFailure(errors)) = Documents::new().load(&native_with_backoff(strategy))
    else {
        panic!("an unknown wait field was admitted");
    };
    assert!(
        errors
            .iter()
            .any(|e| e.code == "RNL-MANIFEST-INVALID" && e.path == "/streams/0/retry/backoff/0"),
        "{errors:?}"
    );
}

#[test]
fn cdk_745_request_url_does_not_extend_other_expression_contexts() {
    for predicate in [
        "{{ request_url and stream_state.cursor }}",
        "{{ request_url and record.id }}",
        "{{ request_url and config['client_secret'] }}",
    ] {
        native_refused(
            &native_with_predicate(predicate),
            RETRY_PATH,
            json!({}),
            json!({}),
        );
    }
    // Wait expressions have a different context from response-filter predicates.
    native_refused(
        &native_with_wait("{{ request_url }}", None),
        RETRY_PATH,
        json!({}),
        json!({}),
    );
}
