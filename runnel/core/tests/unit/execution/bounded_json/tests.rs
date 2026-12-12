use super::*;

#[test]
fn counts_escaped_json_and_refuses_the_first_byte_over_limit() {
    let value = serde_json::json!({"x": "a\n\"b"});
    let expected = serde_json::to_vec(&value).unwrap().len();
    assert_eq!(bounded_json_size(&value, expected), Ok(expected));
    assert_eq!(
        bounded_json_size(&value, expected - 1),
        Err(BoundedJsonSizeError::LimitExceeded)
    );
}

#[test]
fn distinguishes_serializer_failure_from_size_limit() {
    struct Broken;
    impl Serialize for Broken {
        fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("broken"))
        }
    }
    assert_eq!(
        bounded_json_size(&Broken, 10),
        Err(BoundedJsonSizeError::Serialization)
    );
}
