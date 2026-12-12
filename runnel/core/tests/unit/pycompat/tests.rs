use super::*;

#[test]
fn to_float_reads_bool_text_number() {
    assert_eq!(to_float(&Value::Bool(true)), Some(1.0));
    assert_eq!(to_float(&Value::Bool(false)), Some(0.0));
    assert_eq!(to_float(&serde_json::json!(3)), Some(3.0));
    assert_eq!(to_float(&serde_json::json!(2.5)), Some(2.5));
    assert_eq!(to_float(&serde_json::json!("2.5")), Some(2.5));
    assert_eq!(to_float(&serde_json::json!(" 1_000 ")), Some(1000.0));
    assert_eq!(to_float(&serde_json::json!("x")), None);
    assert_eq!(to_float(&Value::Null), None);
    assert_eq!(to_float(&serde_json::json!([1])), None);
}
