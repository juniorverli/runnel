use super::*;

#[test]
fn strict_json_keeps_decimal_and_large_numbers_as_numbers() {
    let text = r#"{"price":2.5,"rate":1.10,"exp":1e3,"neg":-0.25,"big":9007199254740993,"huge":18446744073709551617,"nested":[{"v":0.1}],"name":"x"}"#;
    let strict = parse_strict_json(text.as_bytes()).unwrap();
    let reference: Value = serde_json::from_str(text).unwrap();
    assert_eq!(strict, reference);
    assert!(strict["price"].is_number());
    assert!(strict["nested"][0]["v"].is_number());
    assert_eq!(strict["price"].as_f64(), Some(2.5));
    assert_eq!(
        serde_json::to_string(&strict).unwrap(),
        serde_json::to_string(&reference).unwrap()
    );
    assert!(
        parse_strict_json(br#"{"a":1.5,"a":2.5}"#).is_err(),
        "duplicate keys are still rejected"
    );
}

#[test]
fn yaml_duplicate_keys_are_rejected_without_echoing_input() {
    let err = parse_document(
        b"name: one\nname: two\n",
        "connection",
        Path::new("connection.yaml"),
    )
    .unwrap_err();
    assert_eq!(err.code, "RNL-DOCUMENT-MALFORMED");
    assert!(!err.message.contains("two"));
}

#[test]
fn json_duplicate_keys_are_rejected() {
    let err = parse_document(
        br#"{"connection_id":"safe","connection_id":"secret-canary"}"#,
        "connection",
        Path::new("connection.json"),
    )
    .unwrap_err();
    assert_eq!(err.code, "RNL-DOCUMENT-MALFORMED");
    assert!(
        !serde_json::to_string(&err)
            .unwrap()
            .contains("secret-canary")
    );
}

#[test]
fn canonical_hash_ignores_object_key_order_but_exact_hash_does_not() {
    let left: Value = serde_json::from_str(r#"{"a":1,"b":2}"#).unwrap();
    let right: Value = serde_json::from_str(r#"{"b":2,"a":1}"#).unwrap();
    assert_eq!(
        semantic_sha256(&left).unwrap(),
        semantic_sha256(&right).unwrap()
    );
    assert_ne!(sha256(br#"{"a":1,"b":2}"#), sha256(br#"{"b":2,"a":1}"#));
}

#[test]
fn golden_semantic_sha256_is_fixed_for_both_key_orders() {
    let left: Value =
        serde_json::from_str(r#"{"a":1,"b":[true,null,2.5],"c":{"y":"z","x":"w"}}"#).unwrap();
    let right: Value =
        serde_json::from_str(r#"{"c":{"x":"w","y":"z"},"b":[true,null,2.5],"a":1}"#).unwrap();
    let got = [
        semantic_sha256(&left).unwrap(),
        semantic_sha256(&right).unwrap(),
    ];
    assert_eq!(
        got,
        ["a8ab90cdea717e9fc30ed266557629fb3bee604daa6702662f8267f62b7d4e35"; 2]
    );
}
