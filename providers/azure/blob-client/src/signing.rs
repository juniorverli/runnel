//! Shared Key authorization of Blob service requests: the string to sign and its HMAC-SHA256
//! signature, as the Blob service REST API defines them.
use base64::Engine as _;
use hmac::{Hmac, KeyInit, Mac};
use runnel_core::execution::ExecutionError;
use sha2::Sha256;
use std::collections::BTreeMap;

/// The standard headers that enter the string to sign, in the order it lists them, after the verb.
/// `Date` stays empty because requests carry `x-ms-date` instead.
const STANDARD_HEADERS: [&str; 11] = [
    "content-encoding",
    "content-language",
    "content-length",
    "content-md5",
    "content-type",
    "date",
    "if-modified-since",
    "if-match",
    "if-none-match",
    "if-unmodified-since",
    "range",
];

/// One request, as the signature covers it.
pub struct Request<'a> {
    /// The HTTP verb, in capitals.
    pub method: &'a str,
    /// The headers that the request sends, with lower-case names.
    pub headers: &'a BTreeMap<String, String>,
    /// The body length in bytes; a zero length leaves `Content-Length` empty in the string.
    pub body_len: usize,
    /// The storage account name.
    pub account: &'a str,
    /// The request path as it is sent: percent-encoded and starting with `/`.
    pub path: &'a str,
    /// The query parameters, with their decoded names and values.
    pub query: &'a [(String, String)],
}

/// The canonical string the Shared Key signature covers.
pub fn string_to_sign(request: &Request<'_>) -> String {
    let mut out = String::new();
    out.push_str(request.method);
    out.push('\n');
    for name in STANDARD_HEADERS {
        if name == "content-length" {
            if request.body_len > 0 {
                out.push_str(&request.body_len.to_string());
            }
        } else if let Some(value) = request.headers.get(name) {
            out.push_str(value);
        }
        out.push('\n');
    }
    // Canonicalized headers: every x-ms-* header, by lower-case name, values with the ends trimmed.
    for (name, value) in request
        .headers
        .iter()
        .filter(|(name, _)| name.starts_with("x-ms-"))
    {
        out.push_str(name);
        out.push(':');
        out.push_str(value.trim());
        out.push('\n');
    }
    // Canonicalized resource: the account, then the path as sent. A custom endpoint's path already
    // starts with the account name, so the account then appears twice, as the service expects.
    out.push('/');
    out.push_str(request.account);
    out.push_str(request.path);
    // Query parameters by lower-case name, values decoded, multiple values joined by commas.
    let mut parameters: BTreeMap<String, Vec<&str>> = BTreeMap::new();
    for (name, value) in request.query {
        parameters
            .entry(name.to_ascii_lowercase())
            .or_default()
            .push(value.as_str());
    }
    for (name, values) in parameters {
        out.push('\n');
        out.push_str(&name);
        out.push(':');
        out.push_str(&values.join(","));
    }
    out
}

/// The `Authorization` header value for `request`, signed with the account key.
///
/// # Errors
/// `Configuration` when the key cannot key an HMAC (it cannot happen for an HMAC, which takes keys of
/// any length, but the constructor's result is reported rather than unwrapped).
pub fn authorization(
    account: &str,
    key: &[u8],
    request: &Request<'_>,
) -> Result<String, ExecutionError> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).map_err(|_| ExecutionError::Configuration)?;
    mac.update(string_to_sign(request).as_bytes());
    let digest = mac.finalize().into_bytes();
    let signature = base64::engine::general_purpose::STANDARD.encode(digest.as_slice());
    Ok(format!("SharedKey {account}:{signature}"))
}

#[cfg(test)]
#[path = "../tests/unit/signing.rs"]
mod tests;
