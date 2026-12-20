use super::*;
use serde_json::json;
use std::collections::BTreeSet;

/// The literal lists the compiler carried before they became registry lookups.
const REPLACED_LITERALS: &[(&str, &[&str])] = &[
    ("ApiKey", &["api_token", "inject_into"] as &[&str]),
    (
        "ApiKeyAuth",
        &["api_token", "inject_into", "header"] as &[&str],
    ),
    ("BasicAuth", &["username", "password"] as &[&str]),
    ("BearerAuth", &["api_token"] as &[&str]),
    ("ErrorRuleChain", &["error_rule_chain"] as &[&str]),
    (
        "CsvDecode",
        &["encoding", "delimiter", "set_values_to_none"] as &[&str],
    ),
    (
        "CursorPaging",
        &["cursor_value", "stop_condition", "page_size", "$params"] as &[&str],
    ),
    (
        "ErrorRules",
        &[
            "response_rules",
            "backoffs",
            "max_retries",
            "max_total_wait_seconds",
        ] as &[&str],
    ),
    (
        "Paginator",
        &["paging_mode", "paging_token", "paging_size"] as &[&str],
    ),
    ("GzipDecode", &["decoder"] as &[&str]),
    (
        "Request",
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
            "request_auth",
            "error_rules",
            "use_cache",
            "connect_timeout_in_seconds",
            "read_timeout_in_seconds",
            "total_timeout_in_seconds",
            "use_tcp_keepalive",
        ] as &[&str],
    ),
    (
        "ResponseRule",
        &[
            "http_codes",
            "action",
            "error_message",
            "failure_type",
            "predicate",
            "error_message_contains",
        ] as &[&str],
    ),
    ("IterableDecode", &[] as &[&str]),
    ("JsonDecode", &["encoding"] as &[&str]),
    ("JsonItemsDecode", &["items_path"] as &[&str]),
    ("JsonlDecode", &[] as &[&str]),
    ("NoAuth", &[] as &[&str]),
    ("NoPaging", &[] as &[&str]),
    (
        "PageNumberPaging",
        &[
            "page_size",
            "start_from_page",
            "inject_on_first_request",
            "stop_condition",
        ] as &[&str],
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
    ("FileRecords", &["preserve_na_values"] as &[&str]),
    ("StreamGroup", &["streams", "action"] as &[&str]),
    (
        "TokenCursor",
        &[
            "token_path",
            "token_option",
            "completion_condition",
            "initial_token",
            "cursor_field",
            "$params",
        ] as &[&str],
    ),
    ("XmlDecode", &["namespaces"] as &[&str]),
    ("ZipfileDecode", &["decoder"] as &[&str]),
];

fn set(list: &[&str]) -> BTreeSet<String> {
    list.iter()
        .filter(|name| **name != "type" && **name != "$params")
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
    for component in ["ApiKeyAuth", "CsvDecode", "ErrorRules"] {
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
