use super::*;

#[test]
fn numerically_equivalent_spellings_keep_exact_identity_bytes() {
    for text in [
        "1",
        "1.0",
        "1e0",
        "1.00e+2",
        "100",
        "-0.0",
        "0",
        "0.0001",
        "1e-4",
        "123.4500",
        "1e30",
        "9007199254740996",
    ] {
        let value = serde_json::from_str::<Value>(text).unwrap();
        let canonical = serde_json_canonicalizer::to_vec(&value).unwrap();
        assert_eq!(exact_identity_bytes(&value).unwrap(), canonical, "{text}");
    }
    let spellings = ["1", "1.0", "1e0"]
        .map(|text| exact_identity_bytes(&serde_json::from_str::<Value>(text).unwrap()).unwrap());
    assert_eq!(spellings[0], spellings[1]);
    assert_eq!(spellings[1], spellings[2]);
}

#[test]
fn nested_rounding_and_underflow_fail_before_identity_bytes_are_returned() {
    for number in [
        "9007199254740995",
        "-9007199254740995",
        "18446744073709551615",
        "0.10000000000000001",
        "1e-400",
        "-1e-400",
    ] {
        let value =
            serde_json::from_str::<Value>(&format!(r#"{{"outer":[{{"id":{number}}}]}}"#)).unwrap();
        assert_eq!(
            exact_identity_bytes(&value),
            Err(ExecutionError::Configuration),
            "{number}"
        );
    }
}

#[test]
fn strings_and_safe_nested_numbers_keep_exact_historical_hash_input() {
    let value =
        serde_json::from_str::<Value>(r#"{"z":["9007199254740995",1.0,{"n":1e0}],"a":false}"#)
            .unwrap();
    assert_eq!(
        exact_identity_bytes(&value).unwrap(),
        serde_json_canonicalizer::to_vec(&value).unwrap()
    );
}
