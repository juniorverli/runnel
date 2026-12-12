use super::*;
use serde_json::json;
use std::collections::BTreeSet;

/// The literal lists the compiler carried before they became registry lookups.
const REPLACED_LITERALS: &[(&str, &[&str])] = &[
    ("ApiKey", &["api_token", "inject_into"] as &[&str]),
    (
        "ApiKeyAuthenticator",
        &["api_token", "inject_into", "header"] as &[&str],
    ),
    (
        "BasicHttpAuthenticator",
        &["username", "password"] as &[&str],
    ),
    ("BearerAuthenticator", &["api_token"] as &[&str]),
    ("CompositeErrorHandler", &["error_handlers"] as &[&str]),
    (
        "CsvDecoder",
        &["encoding", "delimiter", "set_values_to_none"] as &[&str],
    ),
    (
        "CursorPagination",
        &["cursor_value", "stop_condition", "page_size", "$parameters"] as &[&str],
    ),
    (
        "DefaultErrorHandler",
        &["response_filters", "backoff_strategies", "max_retries"] as &[&str],
    ),
    (
        "DefaultPaginator",
        &[
            "pagination_strategy",
            "page_token_option",
            "page_size_option",
        ] as &[&str],
    ),
    ("GzipDecoder", &["decoder"] as &[&str]),
    (
        "HttpRequester",
        &[
            "url",
            "url_base",
            "path",
            "http_method",
            "request_body",
            "request_body_json",
            "request_body_data",
            "request_parameters",
            "request_headers",
            "authenticator",
            "error_handler",
            "use_cache",
            "connect_timeout_in_seconds",
            "read_timeout_in_seconds",
            "use_tcp_keepalive",
        ] as &[&str],
    ),
    (
        "HttpResponseFilter",
        &[
            "http_codes",
            "action",
            "error_message",
            "failure_type",
            "predicate",
            "error_message_contains",
        ] as &[&str],
    ),
    ("IterableDecoder", &[] as &[&str]),
    ("JsonDecoder", &["encoding"] as &[&str]),
    ("JsonItemsDecoder", &["items_path"] as &[&str]),
    ("JsonlDecoder", &[] as &[&str]),
    ("NoAuth", &[] as &[&str]),
    ("NoPagination", &[] as &[&str]),
    (
        "PageIncrement",
        &["page_size", "start_from_page", "inject_on_first_request"] as &[&str],
    ),
    (
        "PageSizeReduction",
        &[
            "type",
            "reduction_factor",
            "minimum_page_size",
            "max_attempts",
            "backoff_seconds",
            "retries_at_minimum_page_size",
            "failure_message",
            "reset_policy",
        ] as &[&str],
    ),
    (
        "RequestOption",
        &["inject_into", "field_name", "field_path"] as &[&str],
    ),
    ("RequestPath", &["inject_into", "field_name"] as &[&str]),
    (
        "ResponseToFileExtractor",
        &["preserve_na_values"] as &[&str],
    ),
    ("StreamGroup", &["streams", "action"] as &[&str]),
    (
        "SyncTokenCursor",
        &[
            "token_path",
            "token_option",
            "completion_condition",
            "initial_token",
            "cursor_field",
            "$parameters",
        ] as &[&str],
    ),
    ("XmlDecoder", &[] as &[&str]),
    ("ZipfileDecoder", &["decoder"] as &[&str]),
];

fn set(list: &[&str]) -> BTreeSet<String> {
    list.iter()
        .filter(|name| **name != "type" && **name != "$parameters")
        .map(|name| (*name).to_owned())
        .collect()
}

#[test]
fn replaced_literals_equal_the_registry() {
    assert!(!REPLACED_LITERALS.is_empty());
    for (component, literal) in REPLACED_LITERALS {
        let registered = crate::manifest::component_fields(Some(component), "")
            .unwrap()
            .unwrap_or_else(|| panic!("{component} is not in the registry"));
        assert_eq!(set(literal), set(registered), "{component}");
    }
}

#[test]
fn fields_of_follows_the_registry() {
    for component in ["ApiKeyAuthenticator", "CsvDecoder", "DefaultErrorHandler"] {
        let registered = crate::manifest::component_fields(Some(component), "")
            .unwrap()
            .unwrap();
        for name in registered {
            let value = json!({"type": component, *name: 1});
            assert!(fields_of(&value, component).is_ok(), "{component}.{name}");
        }
        let unknown = json!({"type": component, "no_such_field_runnel": 1});
        assert!(matches!(
            fields_of(&unknown, component),
            Err(ExecutionError::Unsupported)
        ));
    }
    assert!(matches!(
        fields_of(&json!({"type": "NoSuchComponent"}), "NoSuchComponent"),
        Err(ExecutionError::Unsupported)
    ));
}
