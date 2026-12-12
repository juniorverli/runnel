use super::*;
use serde_json::json;

#[test]
fn json_round_trips_through_the_engine() {
    let source = json!({"a": [1, 2.5, "x", null, true], "b": {"c": "d"}});
    let value = to_value(&source).unwrap();
    assert_eq!(to_json(&value).unwrap(), source);
}

#[test]
fn an_integer_beyond_signed_64_bits_is_refused() {
    let big: Json = serde_json::from_str("18446744073709551615").unwrap();
    assert_eq!(to_value(&big), Err(Unconvertible));
}

#[test]
fn header_lookup_ignores_case_and_iteration_keeps_names() {
    let headers = Headers::value(&json!({"Retry-After": "7"})).unwrap();
    assert_eq!(
        headers
            .get_item(&Value::from("RETRY-after"))
            .unwrap()
            .to_string(),
        "7"
    );
    assert_eq!(
        headers.try_iter().unwrap().next().unwrap().to_string(),
        "Retry-After"
    );
}
