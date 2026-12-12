use super::*;
use std::collections::BTreeMap;

const ACCESS: &str = "AKIDEXAMPLE";
const SECRET: &str = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";

fn url(text: &str) -> url::Url {
    url::Url::parse(text).unwrap()
}

fn at() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2015-08-30T12:36:00Z")
        .unwrap()
        .with_timezone(&Utc)
}

fn credentials(session_token: Option<&str>) -> SigV4Credentials<'_> {
    SigV4Credentials {
        access_key_id: ACCESS,
        secret_access_key: SECRET,
        session_token,
    }
}

fn scope<'a>(region: &'a str, service: &'a str) -> SigV4Scope<'a> {
    SigV4Scope { region, service }
}

fn headers(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

/// The signature part of an `authorization` value.
fn signature_of(authorization: &str) -> &str {
    authorization.rsplit("Signature=").next().unwrap()
}

#[test]
fn sigv4_matches_published_vectors() {
    let service = scope("us-east-1", "service");
    // AWS test suite get-vanilla.
    let out = sigv4_headers(
        &credentials(None),
        &service,
        "GET",
        &url("https://example.amazonaws.com/"),
        &BTreeMap::new(),
        b"",
        at(),
    )
    .unwrap();
    assert_eq!(out["x-amz-date"], "20150830T123600Z");
    assert_eq!(
        out["authorization"],
        "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;x-amz-date, Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"
    );
    // AWS test suite post-vanilla.
    let out = sigv4_headers(
        &credentials(None),
        &service,
        "POST",
        &url("https://example.amazonaws.com/"),
        &BTreeMap::new(),
        b"",
        at(),
    )
    .unwrap();
    assert_eq!(
        signature_of(&out["authorization"]),
        "5da7c1a2acd57cee7505fc6676e4e544621c30862966e37dddb68e92efbe5d6b"
    );
    // AWS test suite get-vanilla-query-order-key-case: the query is sorted by name.
    let out = sigv4_headers(
        &credentials(None),
        &service,
        "GET",
        &url("https://example.amazonaws.com/?Param2=value2&Param1=value1"),
        &BTreeMap::new(),
        b"",
        at(),
    )
    .unwrap();
    assert_eq!(
        signature_of(&out["authorization"]),
        "b97d918cfa904a5beff61c982a1b6f458b799221646efd99d3219ec94cdf2500"
    );
    // Computed, not published: a JSON POST to cloudtrail with an x-amz- header and a body.
    let out = sigv4_headers(
        &credentials(None),
        &scope("us-east-1", "cloudtrail"),
        "POST",
        &url("https://cloudtrail.us-east-1.amazonaws.com/"),
        &headers(&[
            ("content-type", "application/x-amz-json-1.1"),
            ("x-amz-target", "x"),
        ]),
        br#"{"a":1}"#,
        at(),
    )
    .unwrap();
    assert!(
        out["authorization"]
            .contains("SignedHeaders=content-type;host;x-amz-date;x-amz-target, Signature="),
        "{}",
        out["authorization"]
    );
    assert_eq!(
        signature_of(&out["authorization"]),
        "537b2b1ea47311efae159c1938caf8bd45120497525af7fffe018e5fbb0e1434"
    );
    // Computed, not published: a path with an encoded space is encoded again.
    let out = sigv4_headers(
        &credentials(None),
        &service,
        "GET",
        &url("https://example.amazonaws.com/documents%20and%20settings/"),
        &BTreeMap::new(),
        b"",
        at(),
    )
    .unwrap();
    assert_eq!(
        signature_of(&out["authorization"]),
        "23c9727f014f850a592311a0323b422f9c1e3ad2d406c610f00d64ab3272c75a"
    );
}

#[test]
fn sigv4_canonical_path_and_query() {
    assert_eq!(canonical_uri("//a//b"), "/a/b");
    assert_eq!(canonical_uri(""), "/");
    assert_eq!(canonical_uri("/"), "/");
    assert_eq!(canonical_uri("/a/b/"), "/a/b/");
    assert_eq!(
        canonical_uri("/documents%20and%20settings/"),
        "/documents%2520and%2520settings/"
    );
    assert_eq!(canonical_uri("/a~b_c-d.e"), "/a~b_c-d.e");
    assert_eq!(
        canonical_query(&url("https://h.example/?Param2=value2&Param1=value1")),
        "Param1=value1&Param2=value2"
    );
    // A name without a value is `name=`; equal names sort by encoded value.
    assert_eq!(
        canonical_query(&url("https://h.example/?flag&a=1&a=0")),
        "a=0&a=1&flag="
    );
    // Name and value are encoded with the same set: a space and a slash are escaped.
    assert_eq!(
        canonical_query(&url("https://h.example/?b=%2F&a=x%20y")),
        "a=x%20y&b=%2F"
    );
    assert_eq!(canonical_query(&url("https://h.example/")), "");
}

#[test]
fn sigv4_session_token_and_idempotence() {
    let service = scope("us-east-1", "service");
    let endpoint = url("https://example.amazonaws.com/");
    let out = sigv4_headers(
        &credentials(Some("SESSIONTOKEN")),
        &service,
        "GET",
        &endpoint,
        &BTreeMap::new(),
        b"",
        at(),
    )
    .unwrap();
    assert_eq!(out["x-amz-security-token"], "SESSIONTOKEN");
    assert!(
        out["authorization"].contains("SignedHeaders=host;x-amz-date;x-amz-security-token,"),
        "{}",
        out["authorization"]
    );
    // Signing again with the same headers and time gives the same headers.
    let mut signed = BTreeMap::new();
    signed.extend(out.clone());
    let again = sigv4_headers(
        &credentials(Some("SESSIONTOKEN")),
        &service,
        "GET",
        &endpoint,
        &signed,
        b"",
        at(),
    )
    .unwrap();
    assert_eq!(again, out);
    // Stale signer headers in the request are ignored, not signed and not duplicated.
    let stale = headers(&[
        ("Authorization", "AWS4-HMAC-SHA256 stale"),
        ("X-Amz-Date", "19700101T000000Z"),
        ("x-amz-security-token", "STALE"),
    ]);
    let clean = sigv4_headers(
        &credentials(None),
        &service,
        "GET",
        &endpoint,
        &BTreeMap::new(),
        b"",
        at(),
    )
    .unwrap();
    let replaced = sigv4_headers(
        &credentials(None),
        &service,
        "GET",
        &endpoint,
        &stale,
        b"",
        at(),
    )
    .unwrap();
    assert_eq!(replaced, clean);
    assert!(!replaced.contains_key("x-amz-security-token"));
}

#[test]
fn sigv4_debug_output_hides_the_secrets() {
    let text = format!("{:?}", credentials(Some("SESSION-CANARY")));
    assert!(!text.contains(SECRET), "{text}");
    assert!(!text.contains("SESSION-CANARY"), "{text}");
    assert!(!text.contains(ACCESS), "{text}");
}

#[test]
fn sigv4_refuses_bad_scope_headers_and_urls() {
    let endpoint = url("https://example.amazonaws.com/");
    let refuse = |scope: SigV4Scope<'_>, headers: &BTreeMap<String, String>, url: &url::Url| {
        sigv4_headers(&credentials(None), &scope, "GET", url, headers, b"", at())
    };
    let none = BTreeMap::new();
    assert_eq!(
        refuse(scope("us-east-1", "s3"), &none, &endpoint),
        Err(SigV4Error::InvalidScope)
    );
    assert_eq!(
        refuse(scope("", "service"), &none, &endpoint),
        Err(SigV4Error::InvalidScope)
    );
    assert_eq!(
        refuse(scope("US-EAST-1", "service"), &none, &endpoint),
        Err(SigV4Error::InvalidScope)
    );
    assert_eq!(
        refuse(
            scope("us-east-1", "service"),
            &headers(&[("Host", "other.example")]),
            &endpoint
        ),
        Err(SigV4Error::InvalidHeader)
    );
    assert_eq!(
        refuse(
            scope("us-east-1", "service"),
            &headers(&[("X-Amz-Target", "a"), ("x-amz-target", "b")]),
            &endpoint
        ),
        Err(SigV4Error::InvalidHeader)
    );
    assert_eq!(
        refuse(
            scope("us-east-1", "service"),
            &headers(&[("x-amz-target", "a\u{7}")]),
            &endpoint
        ),
        Err(SigV4Error::InvalidHeader)
    );
    assert_eq!(
        refuse(
            scope("us-east-1", "service"),
            &none,
            &url("https://user:pass@example.invalid/")
        ),
        Err(SigV4Error::InvalidUrl)
    );
}
