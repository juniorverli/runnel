use super::*;
use chrono::DateTime;
use serde_json::json;

fn context<'a>(config: &'a Map<String, Value>, empty: &'a Map<String, Value>) -> Context<'a> {
    Context {
        config,
        partition: empty,
        interval: empty,
        state: empty,
        now: DateTime::UNIX_EPOCH,
    }
}

fn manifest() -> Value {
    json!({"type":"SyncTokenCursor", "token_path":["meta", "token"],
        "token_option":{"type":"RequestOption", "inject_into":"request_parameter", "field_name":"sync"}})
}

#[test]
fn candidate_preserves_strings_and_exact_integers_and_rejects_other_values() {
    let empty = Map::new();
    let ctx = context(&empty, &empty);
    let cursor = compile(&manifest(), &ctx, &|_| false).unwrap();
    let headers = json!({});
    for (input, expected) in [
        (json!("001"), "001"),
        (json!(0), "0"),
        (json!(-42), "-42"),
        (
            crate::parse_strict_json(b"123456789012345678901234567890").unwrap(),
            "123456789012345678901234567890",
        ),
    ] {
        assert_eq!(
            cursor
                .candidate_unbudgeted(&ctx, &json!({"meta":{"token":input}}), &headers)
                .unwrap()
                .as_deref(),
            Some(expected)
        );
    }
    for input in [Value::Null, json!("")] {
        assert!(
            cursor
                .candidate_unbudgeted(&ctx, &json!({"meta":{"token":input}}), &headers)
                .unwrap()
                .is_none()
        );
    }
    assert!(
        cursor
            .candidate_unbudgeted(&ctx, &json!({}), &headers)
            .unwrap()
            .is_none()
    );
    for input in [json!(true), json!(1.0), json!({}), json!([])] {
        assert!(
            cursor
                .candidate_unbudgeted(&ctx, &json!({"meta":{"token":input}}), &headers)
                .is_err()
        );
    }
    assert!(
        cursor
            .candidate_unbudgeted(
                &ctx,
                &json!({"meta":{"token":"x".repeat(MAX_TOKEN_BYTES + 1)}}),
                &headers
            )
            .is_err()
    );
}

#[test]
fn completion_checks_its_context_before_coercing_token() {
    let config = json!({"enabled": true}).as_object().unwrap().clone();
    let empty = Map::new();
    let ctx = context(&config, &empty);
    let mut value = manifest();
    value["$parameters"] = json!({"expected":"yes"});
    value["completion_condition"] = json!(
        "{{ config.enabled and response.complete and headers['x-status'] == parameters.expected and not stream_slice.get('stop') }}"
    );
    let cursor = compile(&value, &ctx, &|_| false).unwrap();
    assert_eq!(
        cursor
            .candidate_unbudgeted(
                &ctx,
                &json!({"complete":true,"meta":{"token":"A"}}),
                &json!({"x-status":"yes"})
            )
            .unwrap()
            .as_deref(),
        Some("A")
    );
    assert!(
        cursor
            .candidate_unbudgeted(
                &ctx,
                &json!({"complete":false,"meta":{"token":{}}}),
                &json!({"x-status":"yes"})
            )
            .unwrap()
            .is_none()
    );
    value["completion_condition"] = json!("False");
    assert!(
        compile(&value, &ctx, &|_| false)
            .unwrap()
            .candidate_unbudgeted(&ctx, &json!({"meta":{"token":{}}}), &json!({}))
            .unwrap()
            .is_none()
    );
}

#[test]
fn config_fields_use_strings_and_reject_unavailable_or_secret_reads() {
    let config = json!({"path":"next", "start":"0", "field":"updated", "secret":"hidden"})
        .as_object()
        .unwrap()
        .clone();
    let empty = Map::new();
    let ctx = context(&config, &empty);
    let mut value = manifest();
    value["token_path"] = json!(["{{ config.path }}"]);
    value["initial_token"] = json!("{{ config.start }}");
    value["cursor_field"] = json!("{{ config.field }}");
    let cursor = compile(&value, &ctx, &|key| key == "secret").unwrap();
    assert_eq!(cursor.initial_token.as_deref(), Some("0"));
    assert_eq!(cursor.cursor_field.as_deref(), Some("updated"));
    assert_eq!(
        cursor
            .candidate_unbudgeted(&ctx, &json!({"next":"ok"}), &json!({}))
            .unwrap()
            .as_deref(),
        Some("ok")
    );
    value["completion_condition"] = json!("{{ record.value }}");
    assert!(compile(&value, &ctx, &|_| false).is_err());
    value["completion_condition"] = json!("{{ config.secret }}");
    assert!(compile(&value, &ctx, &|key| key == "secret").is_err());
    value["completion_condition"] = json!("{{ request_url }}");
    assert!(compile(&value, &ctx, &|_| false).is_err());
}

#[test]
fn completion_memory_is_bounded_and_released_on_error_and_success() {
    let empty = Map::new();
    let ctx = context(&empty, &empty);
    let mut value = manifest();
    value["completion_condition"] =
        json!("{% set a = response %}{% set b = response %}{{ response.complete }}");
    let cursor = compile(&value, &ctx, &|_| false).unwrap();
    let budget = MemoryBudget::new(64 * 1024 * 1024);
    // The engine's allowance is at most 4 MiB, and the response it reads is charged to it.
    let large =
        json!({"complete": true, "meta":{"token":"T"}, "padding":"x".repeat(5 * 1024 * 1024)});
    assert!(matches!(
        cursor.candidate(&ctx, &large, &json!({}), &budget),
        Err(ExecutionError::Budget)
    ));
    assert_eq!(budget.used(), 0);
    let small = json!({"complete": true, "meta":{"token":"T"}});
    assert_eq!(
        cursor
            .candidate(&ctx, &small, &json!({}), &budget)
            .unwrap()
            .as_deref(),
        Some("T")
    );
    assert_eq!(budget.used(), 0);
    let too_small = MemoryBudget::new(1024);
    assert!(matches!(
        cursor.candidate(&ctx, &small, &json!({}), &too_small),
        Err(ExecutionError::Budget)
    ));
    assert_eq!(too_small.used(), 0);
}

#[test]
fn header_completion_skips_wide_response_conversion() {
    let empty = Map::new();
    let ctx = context(&empty, &empty);
    let mut value = manifest();
    value["completion_condition"] = json!("{{ headers['x-ready'] == 'yes' }}");
    let cursor = compile(&value, &ctx, &|_| false).unwrap();
    let response =
        crate::parse_strict_json(br#"{"meta":{"token":123456789012345678901234567890}}"#).unwrap();
    assert_eq!(
        cursor
            .candidate_unbudgeted(&ctx, &response, &json!({"X-Ready":"yes"}))
            .unwrap()
            .as_deref(),
        Some("123456789012345678901234567890")
    );
}

#[test]
fn header_tokens_are_validated_before_use_or_publication() {
    let empty = Map::new();
    let ctx = context(&empty, &empty);
    let mut value = manifest();
    value["token_option"]["inject_into"] = json!("header");
    value["initial_token"] = json!("bad\nheader");
    assert!(matches!(
        compile(&value, &ctx, &|_| false),
        Err(ExecutionError::UnsafeRequest)
    ));
    value["initial_token"] = json!("safe");
    let cursor = compile(&value, &ctx, &|_| false).unwrap();
    assert!(matches!(
        cursor.validate_token("bad\rheader"),
        Err(ExecutionError::UnsafeRequest)
    ));
    assert!(matches!(
        cursor.candidate_unbudgeted(&ctx, &json!({"meta":{"token":"bad\nheader"}}), &json!({})),
        Err(ExecutionError::UnsafeRequest)
    ));
    assert!(cursor.validate_token("safe\tvalue").is_ok());
}

#[test]
fn literal_initial_tokens_use_state_limit_but_expressions_keep_source_limit() {
    let empty = Map::new();
    let ctx = context(&empty, &empty);
    let mut value = manifest();
    for length in [4096, 4097, MAX_TOKEN_BYTES] {
        value["initial_token"] = json!("x".repeat(length));
        assert_eq!(
            compile(&value, &ctx, &|_| false)
                .unwrap()
                .initial_token
                .unwrap()
                .len(),
            length
        );
    }
    value["initial_token"] = json!("x".repeat(MAX_TOKEN_BYTES + 1));
    assert!(compile(&value, &ctx, &|_| false).is_err());
    value["initial_token"] = json!(format!("{{{{ 'x' }}}}{}", "x".repeat(4090)));
    assert!(compile(&value, &ctx, &|_| false).is_err());
}
