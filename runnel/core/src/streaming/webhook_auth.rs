//! Who may post to a webhook listener: a shared-secret HMAC signature over the raw body, or a
//! bearer token. Everything a sender is held to is declared in the manifest; the secrets arrive
//! by reference and are resolved by the host before the listener starts.
//!
//! The rules that keep this safe:
//!
//! * A signature is compared in constant time, over the decoded digest, never over text.
//! * A timestamp outside the declared tolerance is refused, and a declared timestamp must be part
//!   of the signed payload (a manifest that declares one outside it is refused when it is read).
//! * Every refusal is the same answer: a sender learns nothing about which check failed.
//! * Nothing here logs, formats or returns the secret or the bytes it signed.
use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256, Sha512};

/// The digest an HMAC signature uses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HmacAlgorithm {
    Sha256,
    Sha512,
}

/// How the signature header spells the digest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SignatureEncoding {
    Hex,
    Base64,
    Base64Url,
}

/// How the timestamp header spells the time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimestampFormat {
    UnixSeconds,
    Rfc3339,
}

/// A timestamp the sender puts in a header, and what the receiver does with it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TimestampRule {
    /// Lower-case header name.
    pub header: String,
    pub tolerance_seconds: u64,
    pub format: TimestampFormat,
}

/// One piece of the signed payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PayloadPart {
    Literal(Vec<u8>),
    Timestamp,
    Body,
}

/// A shared-secret signature over the raw body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HmacRule {
    /// The config field that holds the secret (resolved by reference).
    pub secret: String,
    /// Lower-case header name.
    pub header: String,
    pub algorithm: HmacAlgorithm,
    pub encoding: SignatureEncoding,
    /// Text the header puts before the digest (`sha256=`), removed before decoding.
    pub prefix: Option<String>,
    pub timestamp: Option<TimestampRule>,
    /// What is signed, as the parts of the declared template.
    pub payload: Vec<PayloadPart>,
}

/// How a sender proves who it is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WebhookAuth {
    Hmac(HmacRule),
    /// `Authorization: Bearer <secret>`.
    Bearer {
        secret: String,
    },
}

impl WebhookAuth {
    /// The config fields whose secret values the host must resolve.
    pub fn secret_keys(&self) -> Vec<&str> {
        match self {
            Self::Hmac(rule) => vec![rule.secret.as_str()],
            Self::Bearer { secret } => vec![secret.as_str()],
        }
    }
}

/// Split a payload template (`{timestamp}.{body}`) into its parts. Only the two placeholders
/// exist, each at most once, and the body is mandatory.
pub fn parse_payload(template: &str) -> Option<Vec<PayloadPart>> {
    let mut parts = Vec::new();
    let mut rest = template;
    while !rest.is_empty() {
        match rest.find(['{', '}']) {
            None => {
                parts.push(PayloadPart::Literal(rest.as_bytes().to_vec()));
                break;
            }
            Some(at) => {
                if at > 0 {
                    parts.push(PayloadPart::Literal(rest.as_bytes()[..at].to_vec()));
                }
                let tail = &rest[at..];
                if let Some(next) = tail.strip_prefix("{timestamp}") {
                    parts.push(PayloadPart::Timestamp);
                    rest = next;
                } else {
                    parts.push(PayloadPart::Body);
                    rest = tail.strip_prefix("{body}")?;
                }
            }
        }
    }
    let count = |wanted: &PayloadPart| parts.iter().filter(|part| *part == wanted).count();
    (count(&PayloadPart::Body) == 1 && count(&PayloadPart::Timestamp) <= 1).then_some(parts)
}

const SHA256_BLOCK: usize = 64;
const SHA512_BLOCK: usize = 128;

fn hmac_with<D: Digest>(block: usize, key: &[u8], parts: &[&[u8]]) -> Vec<u8> {
    let mut padded = vec![0u8; block];
    if key.len() > block {
        let hashed = D::digest(key);
        padded[..hashed.len()].copy_from_slice(&hashed);
    } else {
        padded[..key.len()].copy_from_slice(key);
    }
    let mut inner = D::new();
    inner.update(padded.iter().map(|byte| byte ^ 0x36).collect::<Vec<_>>());
    for part in parts {
        inner.update(part);
    }
    let mut outer = D::new();
    outer.update(padded.iter().map(|byte| byte ^ 0x5c).collect::<Vec<_>>());
    outer.update(inner.finalize());
    outer.finalize().to_vec()
}

/// The HMAC of the concatenated `parts`.
pub fn hmac(algorithm: HmacAlgorithm, key: &[u8], parts: &[&[u8]]) -> Vec<u8> {
    match algorithm {
        HmacAlgorithm::Sha256 => hmac_with::<Sha256>(SHA256_BLOCK, key, parts),
        HmacAlgorithm::Sha512 => hmac_with::<Sha512>(SHA512_BLOCK, key, parts),
    }
}

/// Equal bytes, in time that depends on the lengths only.
pub fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (a, b) in left.iter().zip(right) {
        difference |= a ^ b;
    }
    std::hint::black_box(difference) == 0
}

fn decode(encoding: SignatureEncoding, text: &str) -> Option<Vec<u8>> {
    use base64::Engine;
    match encoding {
        SignatureEncoding::Hex => hex::decode(text).ok(),
        SignatureEncoding::Base64 => base64::engine::general_purpose::STANDARD.decode(text).ok(),
        SignatureEncoding::Base64Url => base64::engine::general_purpose::URL_SAFE
            .decode(text)
            .or_else(|_| base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(text))
            .ok(),
    }
}

/// The seconds since the epoch a timestamp header names.
fn timestamp_seconds(format: TimestampFormat, text: &str) -> Option<i64> {
    match format {
        TimestampFormat::UnixSeconds => (text.len() <= 20
            && text.bytes().all(|byte| byte.is_ascii_digit()))
        .then(|| text.parse().ok())
        .flatten(),
        TimestampFormat::Rfc3339 => DateTime::parse_from_rfc3339(text)
            .ok()
            .map(|time| time.with_timezone(&Utc).timestamp()),
    }
}

impl TimestampRule {
    /// Whether `text` names a time within the tolerance of `now` (seconds since the epoch).
    pub fn within_tolerance(&self, text: &str, now: i64) -> bool {
        timestamp_seconds(self.format, text)
            .is_some_and(|sent| sent.abs_diff(now) <= self.tolerance_seconds)
    }
}

/// The token of an `Authorization` value whose scheme is `Bearer`, compared without regard to
/// case (RFC 9110, section 11.1: an authentication scheme name is case-insensitive).
fn bearer_token(value: &str) -> Option<&str> {
    let (scheme, token) = value.split_once(' ')?;
    scheme.eq_ignore_ascii_case("bearer").then(|| token.trim())
}

/// What a request carries that authentication reads.
pub struct Presented<'a> {
    /// Looks a header up by lower-case name.
    pub header: &'a dyn Fn(&str) -> Option<&'a str>,
    pub now: i64,
}

impl WebhookAuth {
    /// What can be decided from the headers alone, before any body is read: a bearer token is
    /// settled here; a signature must at least be present, and a timestamp must be in range.
    pub fn check_head(&self, secrets: &Secrets, presented: &Presented<'_>) -> bool {
        match self {
            Self::Bearer { secret } => {
                let token = (presented.header)("authorization").and_then(bearer_token);
                match (token, secrets.get(secret)) {
                    (Some(token), Some(expected)) => {
                        constant_time_eq(token.as_bytes(), expected.as_bytes())
                    }
                    _ => false,
                }
            }
            Self::Hmac(rule) => {
                (presented.header)(&rule.header)
                    .is_some_and(|value| !value.is_empty() && value.len() <= 1024)
                    && rule.timestamp.as_ref().is_none_or(|timestamp| {
                        (presented.header)(&timestamp.header)
                            .is_some_and(|value| timestamp.within_tolerance(value, presented.now))
                    })
            }
        }
    }

    /// The whole check, over the raw body.
    pub fn check_body(&self, secrets: &Secrets, presented: &Presented<'_>, body: &[u8]) -> bool {
        if !self.check_head(secrets, presented) {
            return false;
        }
        let Self::Hmac(rule) = self else {
            return true;
        };
        let Some(key) = secrets.get(&rule.secret) else {
            return false;
        };
        let Some(header) = (presented.header)(&rule.header) else {
            return false;
        };
        let text = rule
            .prefix
            .as_deref()
            .map_or(Some(header), |prefix| header.strip_prefix(prefix));
        let Some(signature) = text.and_then(|text| decode(rule.encoding, text.trim())) else {
            return false;
        };
        let timestamp = rule
            .timestamp
            .as_ref()
            .and_then(|timestamp| (presented.header)(&timestamp.header))
            .unwrap_or_default();
        let parts: Vec<&[u8]> = rule
            .payload
            .iter()
            .map(|part| match part {
                PayloadPart::Literal(bytes) => bytes.as_slice(),
                PayloadPart::Timestamp => timestamp.as_bytes(),
                PayloadPart::Body => body,
            })
            .collect();
        let expected = hmac(rule.algorithm, key.as_bytes(), &parts);
        constant_time_eq(&expected, &signature)
    }
}

/// The resolved secret values of an endpoint, by config field. Never formatted.
#[derive(Clone, Default)]
pub struct Secrets(std::collections::BTreeMap<String, String>);

impl Secrets {
    pub fn new(values: std::collections::BTreeMap<String, String>) -> Self {
        Self(values)
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }
}

impl std::fmt::Debug for Secrets {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Secrets")
            .field("names", &self.0.keys().collect::<Vec<_>>())
            .finish()
    }
}
