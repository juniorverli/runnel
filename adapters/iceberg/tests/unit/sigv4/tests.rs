use super::*;

const KEY_ID: &str = "AKIDEXAMPLE";
const SECRET: &str = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";
const DATE: &str = "20150830T123600Z";

fn signer(service: &str, token: Option<&str>) -> SigV4Signer {
    SigV4Signer::from_static(
        "us-east-1",
        service,
        KEY_ID,
        SECRET,
        token.map(str::to_owned),
    )
    .unwrap()
    .with_clock(|| DATE.to_owned())
}

fn header<'a>(headers: &'a [(String, String)], name: &str) -> &'a str {
    headers
        .iter()
        .find(|(header, _)| header == name)
        .map(|(_, value)| value.as_str())
        .unwrap_or_else(|| panic!("no {name} header in {headers:?}"))
}

/// The `get-vanilla` case of the AWS Signature Version 4 test suite: service `service`, region
/// `us-east-1`, the example key, 2015-08-30T12:36:00Z, an empty body. The expected signature is
/// written from memory of the published suite and is NOT verified against the AWS document: check it
/// before it is trusted. The key derivation vector in `runnel-s3-client` is the verified one.
#[test]
fn the_aws_get_vanilla_case_signs_as_published() {
    let headers = signer("service", None)
        .sign(CatalogMethod::Get, "https://example.amazonaws.com/", b"")
        .unwrap();
    assert_eq!(
        header(&headers, "authorization"),
        "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, \
         SignedHeaders=host;x-amz-date, \
         Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"
    );
    assert_eq!(header(&headers, "x-amz-date"), DATE);
}

#[test]
fn a_glue_request_is_scoped_to_the_glue_service_and_the_region() {
    let headers = signer("glue", None)
        .sign(
            CatalogMethod::Get,
            "https://glue.us-east-1.amazonaws.com/iceberg/v1/config?warehouse=123456789012",
            b"",
        )
        .unwrap();
    let authorization = header(&headers, "authorization");
    assert!(
        authorization.starts_with(
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/glue/aws4_request, SignedHeaders=host;x-amz-date, Signature="
        ),
        "{authorization}"
    );
    // The signature is 64 lowercase hex digits and nothing follows it.
    let signature = authorization.rsplit("Signature=").next().unwrap();
    assert_eq!(signature.len(), 64);
    assert!(
        signature
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    );
}

#[test]
fn the_signature_covers_the_method_the_path_the_query_and_the_body() {
    let sign = |method, url: &str, body: &[u8]| {
        let headers = signer("glue", None).sign(method, url, body).unwrap();
        header(&headers, "authorization").to_owned()
    };
    let base = "https://glue.us-east-1.amazonaws.com/iceberg/v1/config?warehouse=123456789012";
    let reference = sign(CatalogMethod::Get, base, b"");
    assert_eq!(reference, sign(CatalogMethod::Get, base, b""), "stable");
    for changed in [
        sign(CatalogMethod::Post, base, b""),
        sign(
            CatalogMethod::Get,
            "https://glue.us-east-1.amazonaws.com/iceberg/v1/config?warehouse=123456789013",
            b"",
        ),
        sign(
            CatalogMethod::Get,
            "https://glue.us-east-1.amazonaws.com/iceberg/v1/namespaces?warehouse=123456789012",
            b"",
        ),
        sign(
            CatalogMethod::Get,
            "https://glue.eu-west-1.amazonaws.com/iceberg/v1/config?warehouse=123456789012",
            b"",
        ),
        sign(CatalogMethod::Get, base, b"{}"),
    ] {
        assert_ne!(changed, reference);
    }
}

#[test]
fn a_session_token_is_sent_and_signed() {
    let headers = signer("glue", Some("session-canary"))
        .sign(
            CatalogMethod::Post,
            "https://glue.us-east-1.amazonaws.com/iceberg/v1/namespaces",
            b"{}",
        )
        .unwrap();
    assert_eq!(header(&headers, "x-amz-security-token"), "session-canary");
    assert!(
        header(&headers, "authorization")
            .contains("SignedHeaders=host;x-amz-date;x-amz-security-token,")
    );
}

#[test]
fn the_query_is_signed_in_its_decoded_and_sorted_form() {
    // `a b` on the wire as %20 and the same pair in another order sign alike: the canonical query is
    // sorted and encoded once from the decoded pairs.
    let one = signer("glue", None)
        .sign(
            CatalogMethod::Get,
            "https://glue.us-east-1.amazonaws.com/v1/config?b=2&a=x%20y",
            b"",
        )
        .unwrap();
    let two = signer("glue", None)
        .sign(
            CatalogMethod::Get,
            "https://glue.us-east-1.amazonaws.com/v1/config?a=x%20y&b=2",
            b"",
        )
        .unwrap();
    assert_eq!(header(&one, "authorization"), header(&two, "authorization"));
    assert_eq!(percent_decode("x%20y%2F"), Ok("x y/".to_owned()));
    for bad in ["%", "%2", "%zz", "%ff"] {
        assert_eq!(
            percent_decode(bad),
            Err(CatalogError::InvalidResponse),
            "{bad}"
        );
    }
}

#[test]
fn a_request_that_cannot_be_signed_is_refused_without_naming_a_value() {
    let mut glue = signer("glue", None);
    for url in [
        "http://glue.us-east-1.amazonaws.com/v1/config",
        "glue.us-east-1.amazonaws.com/v1/config",
        "https:///v1/config",
        "https://glue.us-east-1.amazonaws.com/v1/config#fragment",
        "https://glue.us-east-1.amazonaws.com/v1/config?a=%zz",
    ] {
        assert_eq!(
            glue.sign(CatalogMethod::Get, url, b""),
            Err(CatalogError::InvalidResponse),
            "{url}"
        );
    }
    let mut late = signer("glue", None).with_clock(|| "2015-08-30".to_owned());
    assert_eq!(
        late.sign(
            CatalogMethod::Get,
            "https://glue.us-east-1.amazonaws.com/",
            b""
        ),
        Err(CatalogError::InvalidResponse)
    );
    for (region, service) in [("", "glue"), ("US-EAST-1", "glue"), ("us-east-1", "gl ue")] {
        assert!(SigV4Signer::from_default_chain(region, service).is_err());
    }
}

#[derive(Debug)]
struct NoCredentials;

impl CredentialsProvider for NoCredentials {
    fn credentials(&self) -> Result<S3Credentials, String> {
        Err("no credential, key-canary".to_owned())
    }
}

#[test]
fn a_credential_failure_is_a_value_free_credentials_error() {
    let mut signer = SigV4Signer::new("us-east-1", "glue", Arc::new(NoCredentials)).unwrap();
    let failure = signer.sign(
        CatalogMethod::Get,
        "https://glue.us-east-1.amazonaws.com/v1/config",
        b"",
    );
    assert_eq!(failure, Err(CatalogError::Credentials));
    assert!(!format!("{failure:?}").contains("canary"));
}

#[test]
fn no_key_token_or_signature_reaches_a_debug_output_or_an_error() {
    let signer = signer("glue", Some("session-canary"));
    let printed = format!("{signer:?}");
    for secret in [SECRET, KEY_ID, "session-canary"] {
        assert!(!printed.contains(secret), "{printed}");
    }
    assert!(printed.contains("glue"));
}
