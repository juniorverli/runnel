//! AWS Signature Version 4, header form, for a non-S3 service (`runnel.ext.sigv4`).
//!
//! The algorithm is the open AWS specification, implemented once here over the HMAC and SHA-2
//! primitives Runnel already has, with no AWS SDK. [`sigv4_headers`] is the pure function: it
//! returns the headers that sign one request, and every signing caller uses it. The declared
//! authenticator ([`Sigv4`]) signs each request just before it is sent. The removed S3 destination
//! had its own signer, so `s3` stays refused as a service here.
use crate::execution::request::header_value_ok;
use crate::execution::{ExecutionError, HttpRequest, Result};
use crate::expression::{Context, Template, scalar};
use crate::extensions::Extension;
use crate::hmac_sha2::{Hash, hmac};
use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;

use super::AuthIssue;

const ALGORITHM: &str = "AWS4-HMAC-SHA256";
/// The headers the signer writes itself: a request's copies are removed, never signed as given.
const SET_BY_SIGNER: [&str; 3] = ["authorization", "x-amz-date", "x-amz-security-token"];
const HEX: &[u8; 16] = b"0123456789ABCDEF";

/// The credentials a signature is made with. Debug output shows neither the key nor the token.
pub struct SigV4Credentials<'a> {
    pub access_key_id: &'a str,
    pub secret_access_key: &'a str,
    pub session_token: Option<&'a str>,
}

impl fmt::Debug for SigV4Credentials<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SigV4Credentials")
            .field("access_key_id", &"<redacted>")
            .field("secret_access_key", &"<redacted>")
            .field("session_token", &self.session_token.map(|_| "<redacted>"))
            .finish()
    }
}

/// The region and service a signature is scoped to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SigV4Scope<'a> {
    pub region: &'a str,
    pub service: &'a str,
}

/// Why a request cannot be signed. Carries no value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SigV4Error {
    /// The URL has no host, or carries userinfo.
    InvalidUrl,
    /// A header cannot be signed as given: a `host` header, a duplicate name, a bad name, or a
    /// value with a control character.
    InvalidHeader,
    /// The region or service is not a valid scope, the service is `s3`, or the access key ID or
    /// the secret is not a usable credential.
    InvalidScope,
}

/// The headers to add or replace so that `method`, `url`, `headers` and `body` carry a signature
/// made with `credentials` for `scope` at `now`: `x-amz-date`, `x-amz-security-token` when a
/// session token is given, and `authorization`. Keys are lower case. Any request header that
/// names one of the signer's own headers is ignored, so signing a signed request gives the same
/// result.
pub fn sigv4_headers(
    credentials: &SigV4Credentials<'_>,
    scope: &SigV4Scope<'_>,
    method: &str,
    url: &url::Url,
    headers: &BTreeMap<String, String>,
    body: &[u8],
    now: DateTime<Utc>,
) -> std::result::Result<BTreeMap<String, String>, SigV4Error> {
    if !valid_scope_word(scope.region) || !valid_scope_word(scope.service) || scope.service == "s3"
    {
        return Err(SigV4Error::InvalidScope);
    }
    if !valid_access_key_id(credentials.access_key_id) || credentials.secret_access_key.is_empty() {
        return Err(SigV4Error::InvalidScope);
    }
    if url.host_str().is_none() || !url.username().is_empty() || url.password().is_some() {
        return Err(SigV4Error::InvalidUrl);
    }
    let token = match credentials.session_token {
        None => None,
        Some(text) => {
            let value = canonical_value(text)?;
            if value.is_empty() {
                return Err(SigV4Error::InvalidHeader);
            }
            Some(value)
        }
    };
    // Signed: the host, the content type, every `x-amz-` header, and the signer's own three.
    let mut signed: BTreeMap<String, String> = BTreeMap::new();
    for (name, value) in headers {
        let name = name.to_ascii_lowercase();
        if !token_name(&name) || name == "host" {
            return Err(SigV4Error::InvalidHeader);
        }
        if SET_BY_SIGNER.contains(&name.as_str())
            || (name != "content-type" && !name.starts_with("x-amz-"))
        {
            continue;
        }
        if signed.insert(name, canonical_value(value)?).is_some() {
            return Err(SigV4Error::InvalidHeader);
        }
    }
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let day = &amz_date[..8];
    signed.insert("host".to_owned(), authority(url)?);
    signed.insert("x-amz-date".to_owned(), amz_date.clone());
    if let Some(token) = &token {
        signed.insert("x-amz-security-token".to_owned(), token.clone());
    }
    let names = signed.keys().cloned().collect::<Vec<_>>().join(";");
    let canonical_headers: String = signed
        .iter()
        .map(|(name, value)| format!("{name}:{value}\n"))
        .collect();
    let canonical = format!(
        "{method}\n{}\n{}\n{canonical_headers}\n{names}\n{}",
        canonical_uri(url.path()),
        canonical_query(url),
        sha256_hex(body),
    );
    let scope_text = format!("{day}/{}/{}/aws4_request", scope.region, scope.service);
    let to_sign = format!(
        "{ALGORITHM}\n{amz_date}\n{scope_text}\n{}",
        sha256_hex(canonical.as_bytes())
    );
    let key = signing_key(credentials.secret_access_key, day, scope);
    let signature = hex::encode(hmac(Hash::Sha256, &key, to_sign.as_bytes()));
    let mut out = BTreeMap::new();
    if let Some(token) = token {
        out.insert("x-amz-security-token".to_owned(), token);
    }
    out.insert(
        "authorization".to_owned(),
        format!(
            "{ALGORITHM} Credential={}/{scope_text}, SignedHeaders={names}, Signature={signature}",
            credentials.access_key_id
        ),
    );
    out.insert("x-amz-date".to_owned(), amz_date);
    Ok(out)
}

/// The signing key: the secret chained through the date, region, service and `aws4_request`.
fn signing_key(secret: &str, day: &str, scope: &SigV4Scope<'_>) -> Vec<u8> {
    let date = hmac(
        Hash::Sha256,
        format!("AWS4{secret}").as_bytes(),
        day.as_bytes(),
    );
    let region = hmac(Hash::Sha256, &date, scope.region.as_bytes());
    let service = hmac(Hash::Sha256, &region, scope.service.as_bytes());
    hmac(Hash::Sha256, &service, b"aws4_request")
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// A header value as the signature reads it: no control character, trimmed, inner runs of spaces
/// and tabs collapsed to one space.
fn canonical_value(text: &str) -> std::result::Result<String, SigV4Error> {
    if !header_value_ok(text) {
        return Err(SigV4Error::InvalidHeader);
    }
    Ok(text
        .split([' ', '\t'])
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" "))
}

/// The `host` the request is signed for: the URL's host, lower case, with its port when the port
/// is not the scheme's default (`url` drops a default port itself).
fn authority(url: &url::Url) -> std::result::Result<String, SigV4Error> {
    let host = url
        .host_str()
        .ok_or(SigV4Error::InvalidUrl)?
        .to_ascii_lowercase();
    Ok(match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host,
    })
}

/// An RFC 9110 token, as a header name must be.
fn token_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

/// A region or service name: 1 to 32 characters of lower-case letters, digits and hyphens.
fn valid_scope_word(text: &str) -> bool {
    (1..=32).contains(&text.len())
        && text
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// An access key ID: 1 to 128 printable characters, none of them a comma or a slash, which the
/// credential scope separates.
fn valid_access_key_id(text: &str) -> bool {
    (1..=128).contains(&text.len())
        && text
            .bytes()
            .all(|b| b.is_ascii_graphic() && b != b',' && b != b'/')
}

/// The canonical URI: repeated `/` collapsed, an empty path as `/`, and every byte except the
/// unreserved characters and `/` percent-encoded (so `%20` becomes `%2520`).
fn canonical_uri(path: &str) -> String {
    let mut collapsed = String::with_capacity(path.len());
    for ch in path.chars() {
        if ch == '/' && collapsed.ends_with('/') {
            continue;
        }
        collapsed.push(ch);
    }
    if collapsed.is_empty() {
        return "/".to_owned();
    }
    uri_encode(&collapsed, true)
}

/// The canonical query: each name and value encoded with the same set, sorted by encoded name
/// and then encoded value, a pair without a value as `name=`. The query is read as a form, as
/// the other SigV4 implementations read it, so `+` is a space.
fn canonical_query(url: &url::Url) -> String {
    let mut pairs: Vec<(String, String)> = url
        .query_pairs()
        .map(|(name, value)| (uri_encode(&name, false), uri_encode(&value, false)))
        .collect();
    pairs.sort();
    pairs
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// Percent-encode every byte but the unreserved characters (and `/` when `keep_slash`), with
/// upper-case hex digits.
fn uri_encode(text: &str, keep_slash: bool) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric()
            || matches!(byte, b'-' | b'_' | b'.' | b'~')
            || (keep_slash && byte == b'/')
        {
            out.push(char::from(byte));
        } else {
            out.push('%');
            out.push(char::from(HEX[usize::from(byte >> 4)]));
            out.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
    }
    out
}

/// The declared SigV4 authenticator: the config keys its credentials are read from, and its
/// scope. Its secrets are read from the run's config at each send, and never kept here.
pub(in crate::execution) struct Sigv4 {
    /// The config key of the access key ID: a secret reference, or a plain config value.
    access_key_id: String,
    /// The config key of the secret access key: a secret reference.
    secret_access_key: String,
    /// The config key of the session token, a secret reference, when the pipeline has one.
    session_token: Option<String>,
    /// The region, rendered once at compile.
    region: String,
    service: String,
    /// The content type, set on a request that has none.
    content_type: Option<String>,
}

/// Check the SigV4 declaration `node` (`CustomAuthenticator` with `class_name` `runnel.ext.sigv4`)
/// offline. Validation and the compiler both call it.
pub(in crate::execution) fn check(
    node: &Value,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<Sigv4, AuthIssue> {
    let object = node.as_object().ok_or(AuthIssue::Sigv4Unsupported)?;
    if Extension::of(object) != Some(Extension::Sigv4)
        || object.keys().any(|key| {
            !matches!(key.as_str(), "type" | "class_name")
                && !Extension::Sigv4.fields().contains(&key.as_str())
        })
    {
        return Err(AuthIssue::Sigv4Unsupported);
    }
    let access_key_id = super::credential(node, "access_key_id", &|key: &str| {
        is_secret(key) || crate::secret_paths::lookup(config, key).is_some()
    })?;
    let secret_access_key = super::credential(node, "secret_access_key", is_secret)?;
    let session_token = match node.get("session_token") {
        None => None,
        Some(_) => Some(super::credential(node, "session_token", is_secret)?),
    };
    let region = region(node, config, is_secret)?;
    let service = match node.get("service").and_then(Value::as_str) {
        Some(text) if valid_scope_word(text) && text != "s3" => text.to_owned(),
        _ => return Err(AuthIssue::Sigv4Unsupported),
    };
    let content_type = match node.get("content_type") {
        None => None,
        Some(Value::String(text))
            if (1..=256).contains(&text.len())
                && !text.contains(['{', '}'])
                && header_value_ok(text) =>
        {
            Some(text.clone())
        }
        Some(_) => return Err(AuthIssue::Sigv4Unsupported),
    };
    Ok(Sigv4 {
        access_key_id,
        secret_access_key,
        session_token,
        region,
        service,
        content_type,
    })
}

/// The region: a literal, or a config-only template that reads no secret, rendered now.
fn region(
    node: &Value,
    config: &Map<String, Value>,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<String, AuthIssue> {
    let template = node
        .get("region")
        .and_then(Value::as_str)
        .and_then(|text| Template::parse(text).ok())
        .filter(Template::config_only)
        .ok_or(AuthIssue::Sigv4Unsupported)?;
    if template.config_keys().iter().any(|key| is_secret(key)) {
        return Err(AuthIssue::Secret);
    }
    let empty = Map::new();
    let context = Context {
        config,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now: DateTime::UNIX_EPOCH,
    };
    let rendered = template
        .render(&context)
        .map_err(|_| AuthIssue::Sigv4Unsupported)?;
    if valid_scope_word(&rendered) {
        Ok(rendered)
    } else {
        Err(AuthIssue::Sigv4Unsupported)
    }
}

impl Sigv4 {
    /// Sign `request` at `now` with the credentials `config` holds. The signer's own headers
    /// are replaced, a content type is set when the request has none, and the request is then
    /// signed as it stands. The secret never reaches the URL or an error.
    pub(in crate::execution) fn sign(
        &self,
        request: &mut HttpRequest,
        config: &Map<String, Value>,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let url = url::Url::parse(&request.url).map_err(|_| ExecutionError::UnsafeRequest)?;
        let access_key_id = config_text(config, &self.access_key_id)?;
        let secret_access_key = config_text(config, &self.secret_access_key)?;
        let session_token = self
            .session_token
            .as_deref()
            .map(|key| config_text(config, key))
            .transpose()?;
        request.headers.retain(|name, _| {
            !SET_BY_SIGNER
                .iter()
                .any(|set| name.eq_ignore_ascii_case(set))
        });
        if let Some(content_type) = &self.content_type
            && !request
                .headers
                .keys()
                .any(|name| name.eq_ignore_ascii_case("content-type"))
        {
            request
                .headers
                .insert("content-type".to_owned(), content_type.clone());
        }
        let credentials = SigV4Credentials {
            access_key_id: &access_key_id,
            secret_access_key: &secret_access_key,
            session_token: session_token.as_deref(),
        };
        let scope = SigV4Scope {
            region: &self.region,
            service: &self.service,
        };
        let signed = sigv4_headers(
            &credentials,
            &scope,
            request.method.as_str(),
            &url,
            &request.headers,
            request.body.as_deref().unwrap_or_default(),
            now,
        )
        .map_err(sigv4_error)?;
        request.headers.extend(signed);
        Ok(())
    }
}

/// A config value an authenticator reads: non-empty text, never echoed.
pub(super) fn config_text(config: &Map<String, Value>, key: &str) -> Result<String> {
    let held = crate::secret_paths::lookup(config, key).ok_or(ExecutionError::Secret)?;
    let text = scalar(held)?;
    if text.is_empty() {
        return Err(ExecutionError::Secret);
    }
    Ok(text)
}

fn sigv4_error(error: SigV4Error) -> ExecutionError {
    match error {
        SigV4Error::InvalidUrl | SigV4Error::InvalidHeader => ExecutionError::UnsafeRequest,
        SigV4Error::InvalidScope => ExecutionError::Configuration,
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/auth/sigv4/tests.rs"]
mod tests;
