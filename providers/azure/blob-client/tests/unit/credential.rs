use super::*;

#[test]
fn a_shared_key_must_be_base64_and_name_a_valid_account() {
    assert!(BlobCredential::shared_key("exampleacct", "dGVzdA==").is_ok());
    assert!(BlobCredential::shared_key("exampleacct", "not base64!").is_err());
    assert!(BlobCredential::shared_key("Bad Name", "dGVzdA==").is_err());
}

#[test]
fn a_shared_access_signature_needs_a_signature_and_no_spaces() {
    assert!(BlobCredential::shared_access_signature("?sv=2023-11-03&sig=abc%3D").is_ok());
    assert!(BlobCredential::shared_access_signature("sv=2023-11-03").is_err());
    assert!(BlobCredential::shared_access_signature("sv=2023 &sig=abc").is_err());
}

#[test]
fn token_responses_accept_a_numeric_or_a_string_lifetime() {
    let (token, lifetime) =
        parse_token_response(br#"{"access_token":"t1","expires_in":3599}"#).unwrap();
    assert_eq!(token, "t1");
    assert_eq!(lifetime, Duration::from_secs(3599));
    let (_, lifetime) =
        parse_token_response(br#"{"access_token":"t2","expires_in":"3600"}"#).unwrap();
    assert_eq!(lifetime, Duration::from_secs(3600));
    assert!(parse_token_response(br#"{"expires_in":3600}"#).is_err());
    assert!(parse_token_response(b"not json").is_err());
}
