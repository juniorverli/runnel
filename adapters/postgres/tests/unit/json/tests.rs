use super::*;

#[test]
fn exact_numeric_tokens_and_real_reserved_key_objects_survive() {
    let text = r#"{"doc":{"huge":18446744073709551616001,"precise":0.12345678901234567890123456789,"exponent":1e10000,"$serde_json::private::Number":"42"},"items":[null,true,"雪😀",-9223372036854775809]}"#;
    let value = parse_record(text).unwrap();
    assert!(value["doc"].is_object());
    assert_eq!(value["doc"]["$serde_json::private::Number"], "42");
    assert_eq!(value["doc"]["huge"].to_string(), "18446744073709551616001");
    assert_eq!(
        value["doc"]["precise"].to_string(),
        "0.12345678901234567890123456789"
    );
    assert_eq!(value["doc"]["exponent"].to_string(), "1e+10000");
    assert_eq!(value["items"][3].to_string(), "-9223372036854775809");
    assert_eq!(value["items"][2], "雪😀");
}

#[test]
fn duplicate_keys_at_any_depth_and_escaped_aliases_reject() {
    for text in [
        r#"{"a":1,"a":2}"#,
        r#"{"doc":[{"a":1,"\u0061":2}]}"#,
        r#"{"doc":{"a":null,"a":null}}"#,
    ] {
        assert_eq!(parse_record(text), Err(ExecutionError::Response));
    }
    assert!(parse_record(r#"{"a":{"x":1},"b":{"x":2}}"#).is_ok());
}

#[test]
fn malformed_unicode_nonfinite_and_deep_values_reject_safely() {
    for text in [
        r#"{"a":NaN}"#,
        r#"{"a":"\uD800"}"#,
        "{",
        "{}{}",
        r#"{"a":01}"#,
    ] {
        assert_eq!(parse_record(text), Err(ExecutionError::Response));
    }
    let deep = format!("{}0{}", "[".repeat(MAX_DEPTH), "]".repeat(MAX_DEPTH));
    assert_eq!(parse_record(&deep), Err(ExecutionError::Response));
}
