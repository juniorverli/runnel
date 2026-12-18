use super::*;
use crate::execution::HttpMethod;
use serde_json::json;
use std::collections::BTreeMap;

/// 2026-09-21T14:13:20Z.
const AT: i64 = 1_790_000_000;
const KEY: &str = "Jefe";
const STRING_TO_SIGN: &str = "{{ request.method }}\n{{ request.path_and_query }}\n{{ timestamp }}\n{{ request.body_sha256 }}";

fn at(seconds: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(seconds, 0).unwrap()
}

/// A declaration; each field of `over` replaces the default, and `null` removes it.
fn node(over: Value) -> Value {
    let mut node = json!({
        "type": "CustomAuthenticator", "class_name": "runnel.ext.hmac",
        "secret": "{{ config['hmac_key'] }}",
        "signature_header": "X-Signature",
        "timestamp_header": "X-Timestamp",
        "string_to_sign": STRING_TO_SIGN,
    });
    for (key, value) in over.as_object().unwrap() {
        if value.is_null() {
            node.as_object_mut().unwrap().remove(key);
        } else {
            node[key] = value.clone();
        }
    }
    node
}

fn declared(over: Value) -> std::result::Result<Hmac, AuthIssue> {
    check(&node(over), &|key| key == "hmac_key")
}

fn config() -> Map<String, Value> {
    json!({"hmac_key": KEY}).as_object().unwrap().clone()
}

fn request(method: HttpMethod, url: &str, body: Option<&[u8]>) -> HttpRequest {
    HttpRequest {
        url: url.to_owned(),
        method,
        headers: BTreeMap::new(),
        body: body.map(<[u8]>::to_vec),
        json_rpc_id: None,
        transport: Default::default(),
    }
}

/// A GET with a query and no body, signed at `AT` with the declaration `over`.
fn signed_get(over: Value) -> HttpRequest {
    let mut request = request(
        HttpMethod::Get,
        "https://api.example.test/v1/items?page=2",
        None,
    );
    declared(over)
        .ok()
        .unwrap()
        .sign(&mut request, &config(), at(AT))
        .unwrap();
    request
}

// The text signed in these tests is
// "GET\n/v1/items?page=2\n1790000000\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
// and the expected values come from an independent HMAC implementation (Python's `hmac`).

#[test]
fn a_signature_matches_an_independent_hmac_in_each_algorithm_and_encoding() {
    let request = signed_get(json!({}));
    assert_eq!(
        request.headers["x-signature"],
        "4b553a28fdf69a18560a514f96baaa3520f6a726c34f55d48120b5f94b01297b"
    );
    assert_eq!(request.headers["x-timestamp"], "1790000000");
    let request = signed_get(json!({"algorithm": "sha384"}));
    assert_eq!(
        request.headers["x-signature"],
        "7fe685b9ff94821df25cdf7d24c63957602061472143749776730e8b5f77abe52a5c2cc165de36f4a97d973c364866a2"
    );
    let request = signed_get(json!({"algorithm": "sha512", "encoding": "base64"}));
    assert_eq!(
        request.headers["x-signature"],
        "izVL0SONFSX8HmFAu3EzIfWzDQS+do+mDFBtRdy3HJh3ae7lOnBE6j2oqBHs3WA7wGQFFAVrjhx0KQWhaI1Nbg=="
    );
}

#[test]
fn every_placeholder_reads_the_request_as_it_is_sent() {
    let mut request = request(
        HttpMethod::Post,
        "https://API.example.test:8443/v1/items?a=1&b=2",
        Some(b"{}"),
    );
    declared(json!({
        "encoding": "base64",
        "timestamp_header": null,
        "string_to_sign": "{{ request.method }}|{{request.host}}|{{ request.path }}|{{ request.query }}",
    }))
    .ok()
    .unwrap()
    .sign(&mut request, &config(), at(AT))
    .unwrap();
    assert_eq!(
        request.headers["x-signature"],
        "9rcmYXKZZyeEjebzj/cKhl0tCbkG9aVfP5J79MoBHPQ="
    );
    assert!(!request.headers.contains_key("x-timestamp"));

    // The body digest is the SHA-256 of the body bytes, and of nothing when there is none.
    let digest = |body: Option<&[u8]>| {
        let mut request = request_with(body);
        declared(json!({"string_to_sign": "{{ request.body_sha256 }}"}))
            .ok()
            .unwrap()
            .sign(&mut request, &config(), at(AT))
            .unwrap();
        request.headers["x-signature"].clone()
    };
    let expected = |text: &str| {
        hex::encode(hmac(
            Hash::Sha256,
            KEY.as_bytes(),
            crate::digest::sha256_hex(text).as_bytes(),
        ))
    };
    assert_eq!(digest(Some(b"{}")), expected("{}"));
    assert_eq!(digest(None), expected(""));
}

fn request_with(body: Option<&[u8]>) -> HttpRequest {
    request(HttpMethod::Post, "https://api.example.test/v1/items", body)
}

#[test]
fn signing_again_replaces_the_headers_and_follows_the_clock() {
    let mut request = request(
        HttpMethod::Get,
        "https://api.example.test/v1/items?page=2",
        None,
    );
    // A header the request already carries under the same name, in another case, is replaced.
    request
        .headers
        .insert("X-Signature".to_owned(), "stale".to_owned());
    let hmac = declared(json!({})).ok().unwrap();
    hmac.sign(&mut request, &config(), at(AT)).unwrap();
    let first = request.headers["x-signature"].clone();
    hmac.sign(&mut request, &config(), at(AT + 30)).unwrap();
    assert_ne!(request.headers["x-signature"], first);
    assert_eq!(request.headers["x-timestamp"], "1790000030");
    assert!(!request.headers.contains_key("X-Signature"));
    assert_eq!(
        request
            .headers
            .keys()
            .filter(|name| name.eq_ignore_ascii_case("x-signature"))
            .count(),
        1
    );
    // A request signed at the first time again gives the first signature.
    hmac.sign(&mut request, &config(), at(AT)).unwrap();
    assert_eq!(request.headers["x-signature"], first);
}

#[test]
fn a_secret_that_is_missing_or_empty_signs_nothing() {
    let hmac = declared(json!({})).ok().unwrap();
    for config in [
        Map::new(),
        json!({"hmac_key": ""}).as_object().unwrap().clone(),
    ] {
        let mut request = request_with(None);
        let error = hmac.sign(&mut request, &config, at(AT)).err().unwrap();
        assert!(matches!(error, ExecutionError::Secret), "{error:?}");
        assert!(request.headers.is_empty());
    }
}

#[test]
fn a_declaration_outside_the_supported_subset_is_refused() {
    let refused: [(Value, AuthIssue); 14] = [
        (json!({"algorithm": "md5"}), AuthIssue::HmacUnsupported),
        (json!({"algorithm": 256}), AuthIssue::HmacUnsupported),
        (json!({"encoding": "base32"}), AuthIssue::HmacUnsupported),
        (
            json!({"signature_header": null}),
            AuthIssue::HmacUnsupported,
        ),
        (json!({"string_to_sign": null}), AuthIssue::HmacUnsupported),
        (json!({"string_to_sign": ""}), AuthIssue::HmacUnsupported),
        (
            json!({"string_to_sign": "no placeholder"}),
            AuthIssue::HmacUnsupported,
        ),
        (
            json!({"string_to_sign": "{{ request.cookie }}"}),
            AuthIssue::HmacUnsupported,
        ),
        (
            json!({"string_to_sign": "{{ request.method"}),
            AuthIssue::HmacUnsupported,
        ),
        (
            json!({"string_to_sign": "{{ request.method }} }}"}),
            AuthIssue::HmacUnsupported,
        ),
        (
            json!({"timestamp_header": "x-signature"}),
            AuthIssue::HmacUnsupported,
        ),
        (json!({"unknown_field": "x"}), AuthIssue::HmacUnsupported),
        (json!({"signature_header": "X Sig"}), AuthIssue::HeaderName),
        (json!({"secret": "literal"}), AuthIssue::Secret),
    ];
    for (over, issue) in refused {
        assert_eq!(declared(over.clone()).err(), Some(issue), "{over}");
    }
    // A secret that is not mapped to a reference is no credential.
    assert_eq!(
        check(&node(json!({})), &|_| false).err(),
        Some(AuthIssue::Secret)
    );
    assert_eq!(
        AuthIssue::HmacUnsupported.code(),
        "RNL-AUTH-HMAC-UNSUPPORTED"
    );
}
