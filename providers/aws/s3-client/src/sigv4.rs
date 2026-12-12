//! AWS Signature Version 4 (SigV4) request signing in pure Rust.

use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub use runnel_core::digest::sha256_hex;

/// Compute HMAC-SHA256(key, data) in pure Rust using `sha2::Sha256`.
pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    const BLOCK_SIZE: usize = 64;
    let mut key_block = [0u8; BLOCK_SIZE];
    if key.len() > BLOCK_SIZE {
        let mut hasher = Sha256::new();
        hasher.update(key);
        let hashed = hasher.finalize();
        key_block[..32].copy_from_slice(&hashed);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }

    let mut ipad = [0x36u8; BLOCK_SIZE];
    let mut opad = [0x5cu8; BLOCK_SIZE];
    for i in 0..BLOCK_SIZE {
        ipad[i] ^= key_block[i];
        opad[i] ^= key_block[i];
    }

    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(data);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    outer.finalize().into()
}

/// URI-encode a string according to AWS SigV4 rules (unreserved: A-Z, a-z, 0-9, '-', '_', '.', '~').
/// If `encode_slash` is false, `/` is preserved (for canonical URI paths).
pub fn uri_encode(input: &str, encode_slash: bool) -> String {
    let mut out = String::with_capacity(input.len());
    for &b in input.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            b'/' if !encode_slash => out.push('/'),
            _ => {
                out.push('%');
                out.push_str(&format!("{b:02X}"));
            }
        }
    }
    out
}

/// Build the canonical query string from `(key, value)` pairs, sorted by encoded key then value.
pub fn canonical_query_string(params: &[(String, String)]) -> String {
    if params.is_empty() {
        return String::new();
    }
    let mut encoded: Vec<(String, String)> = params
        .iter()
        .map(|(k, v)| (uri_encode(k, true), uri_encode(v, true)))
        .collect();
    encoded.sort();
    encoded
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// Build the canonical headers string and signed headers list from a map of lowercase header names.
pub fn canonical_headers(headers: &BTreeMap<String, String>) -> (String, String) {
    let mut canonical = String::new();
    let mut signed = Vec::with_capacity(headers.len());
    for (k, v) in headers {
        let lower = k.to_ascii_lowercase();
        let trimmed = v.trim();
        canonical.push_str(&lower);
        canonical.push(':');
        canonical.push_str(trimmed);
        canonical.push('\n');
        signed.push(lower);
    }
    (canonical, signed.join(";"))
}

/// Derive the SigV4 signing key: `HMAC(HMAC(HMAC(HMAC("AWS4" + secret, date), region), service), "aws4_request")`.
pub fn signing_key(secret_key: &str, date_stamp: &str, region: &str, service: &str) -> [u8; 32] {
    let k_secret = format!("AWS4{secret_key}");
    let k_date = hmac_sha256(k_secret.as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    hmac_sha256(&k_service, b"aws4_request")
}

/// Parameters needed to sign an S3 HTTP request.
pub struct SigV4Input<'a> {
    pub method: &'a str,
    pub canonical_uri: &'a str,
    pub query_params: &'a [(String, String)],
    pub headers: &'a BTreeMap<String, String>,
    pub payload_hash: &'a str,
    pub amz_date: &'a str,
    pub region: &'a str,
    pub service: &'a str,
    pub access_key_id: &'a str,
    pub secret_access_key: &'a str,
}

/// Build the canonical request, string to sign, signature, and `Authorization` header value.
pub fn sign_request(input: &SigV4Input<'_>) -> String {
    let date_stamp = &input.amz_date[..8];
    let canonical_qs = canonical_query_string(input.query_params);
    let (canonical_hdrs, signed_hdrs) = canonical_headers(input.headers);
    let canonical_req = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        input.method,
        uri_encode(input.canonical_uri, false),
        canonical_qs,
        canonical_hdrs,
        signed_hdrs,
        input.payload_hash
    );
    let scope = format!(
        "{date_stamp}/{}/{}/aws4_request",
        input.region, input.service
    );
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        input.amz_date,
        scope,
        sha256_hex(canonical_req.as_bytes())
    );
    let key = signing_key(
        input.secret_access_key,
        date_stamp,
        input.region,
        input.service,
    );
    let signature = hex::encode(hmac_sha256(&key, string_to_sign.as_bytes()));
    format!(
        "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
        input.access_key_id, scope, signed_hdrs, signature
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Published AWS SigV4 test vector: `get-vanilla-query-order-key-case` (IAM / S3 style).
    #[test]
    fn aws_sigv4_signing_key_and_hmac_vector() {
        // Published AWS SigV4 test suite key derivation:
        // Secret: wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY
        // Date: 20150830, Region: us-east-1, Service: iam
        let key = signing_key(
            "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
            "20150830",
            "us-east-1",
            "iam",
        );
        assert_eq!(
            hex::encode(key),
            "c4afb1cc5771d871763a393e44b703571b55cc28424d1a5e86da6ed3c154a4b9"
        );
    }

    #[test]
    fn aws_sigv4_get_object_canonical_and_signature() {
        let mut headers = BTreeMap::new();
        headers.insert(
            "host".to_owned(),
            "examplebucket.s3.amazonaws.com".to_owned(),
        );
        headers.insert("range".to_owned(), "bytes=0-9".to_owned());
        headers.insert(
            "x-amz-content-sha256".to_owned(),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".to_owned(),
        );
        headers.insert("x-amz-date".to_owned(), "20130524T000000Z".to_owned());

        let auth = sign_request(&SigV4Input {
            method: "GET",
            canonical_uri: "/test.txt",
            query_params: &[],
            headers: &headers,
            payload_hash: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            amz_date: "20130524T000000Z",
            region: "us-east-1",
            service: "s3",
            access_key_id: "AKIAIOSFODNN7EXAMPLE",
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        });

        assert_eq!(
            auth,
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
    }

    #[test]
    fn canonical_query_sorts_by_encoded_key_then_value() {
        let params = vec![
            ("b".to_owned(), "2".to_owned()),
            ("a".to_owned(), "1".to_owned()),
            ("a".to_owned(), "0".to_owned()),
        ];
        assert_eq!(canonical_query_string(&params), "a=0&a=1&b=2");
    }
}
