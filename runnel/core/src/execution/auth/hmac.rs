//! Generic HMAC request signing (`runnel.ext.hmac`).
//!
//! The manifest names a secret, a hash, an encoding, the header that carries the signature, and
//! the text to sign. The text is literal text and `{{ name }}` placeholders for the request as it
//! is about to be sent; a placeholder outside the list below is refused when the manifest loads.
//! The signature is computed for each attempt, just before the send, so a retry signs again with
//! the clock of that attempt. The secret is read from the run's config at each send and never
//! kept here; it is the HMAC key as written (its UTF-8 bytes).
//!
//! Placeholders: `request.method`, `request.path`, `request.query` (without the `?`),
//! `request.path_and_query`, `request.host` (with the port when it is not the scheme's default),
//! `request.body_sha256` (lower-case hex of the body, the SHA-256 of nothing when it has none) and
//! `timestamp` (Unix seconds, also sent in `timestamp_header` when one is named).
use super::{AuthIssue, auth_header};
use crate::execution::{ExecutionError, HttpRequest, Result};
use crate::extensions::Extension;
use crate::hmac_sha2::{Hash, hmac};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use chrono::{DateTime, Utc};
use serde_json::{Map, Value};

/// The longest text to sign, as written in the manifest.
const MAX_TEXT: usize = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Encoding {
    Hex,
    Base64,
}

/// A placeholder of the text to sign.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Variable {
    Method,
    Path,
    Query,
    PathAndQuery,
    Host,
    BodySha256,
    Timestamp,
}

impl Variable {
    fn named(name: &str) -> Option<Self> {
        Some(match name {
            "request.method" => Self::Method,
            "request.path" => Self::Path,
            "request.query" => Self::Query,
            "request.path_and_query" => Self::PathAndQuery,
            "request.host" => Self::Host,
            "request.body_sha256" => Self::BodySha256,
            "timestamp" => Self::Timestamp,
            _ => return None,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Piece {
    Text(String),
    Variable(Variable),
}

/// The declared HMAC authenticator: the config key of its secret, how to compute the signature,
/// and where it goes. It holds no value of the secret.
pub(in crate::execution) struct Hmac {
    /// The config key of the secret: a secret reference.
    secret: String,
    hash: Hash,
    encoding: Encoding,
    signature_header: String,
    timestamp_header: Option<String>,
    pieces: Vec<Piece>,
}

/// Check the HMAC declaration `node` (`CustomAuthenticator` with `class_name` `runnel.ext.hmac`)
/// offline. Validation and the compiler both call it.
pub(in crate::execution) fn check(
    node: &Value,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<Hmac, AuthIssue> {
    let object = node.as_object().ok_or(AuthIssue::HmacUnsupported)?;
    if Extension::of(object) != Some(Extension::Hmac)
        || object.keys().any(|key| {
            !matches!(key.as_str(), "type" | "class_name")
                && !Extension::Hmac.fields().contains(&key.as_str())
        })
    {
        return Err(AuthIssue::HmacUnsupported);
    }
    let secret = super::credential(node, "secret", is_secret)?;
    let hash = match node.get("algorithm") {
        None => Hash::Sha256,
        Some(Value::String(name)) => match name.as_str() {
            "sha256" => Hash::Sha256,
            "sha384" => Hash::Sha384,
            "sha512" => Hash::Sha512,
            _ => return Err(AuthIssue::HmacUnsupported),
        },
        Some(_) => return Err(AuthIssue::HmacUnsupported),
    };
    let encoding = match node.get("encoding") {
        None => Encoding::Hex,
        Some(Value::String(name)) => match name.as_str() {
            "hex" => Encoding::Hex,
            "base64" => Encoding::Base64,
            _ => return Err(AuthIssue::HmacUnsupported),
        },
        Some(_) => return Err(AuthIssue::HmacUnsupported),
    };
    let header = |field: &str| -> std::result::Result<Option<String>, AuthIssue> {
        match node.get(field) {
            None => Ok(None),
            Some(Value::String(name)) if !name.contains(['{', '}']) => auth_header(name).map(Some),
            Some(_) => Err(AuthIssue::HmacUnsupported),
        }
    };
    let signature_header = header("signature_header")?.ok_or(AuthIssue::HmacUnsupported)?;
    let timestamp_header = header("timestamp_header")?;
    // Two headers of one name would send one of the two values.
    if timestamp_header
        .as_deref()
        .is_some_and(|name| name.eq_ignore_ascii_case(&signature_header))
    {
        return Err(AuthIssue::HmacUnsupported);
    }
    let pieces = node
        .get("string_to_sign")
        .and_then(Value::as_str)
        .ok_or(AuthIssue::HmacUnsupported)
        .and_then(pieces)?;
    Ok(Hmac {
        secret,
        hash,
        encoding,
        signature_header,
        timestamp_header,
        pieces,
    })
}

/// The text to sign as literal text and placeholders, with at least one placeholder: a constant
/// text would sign nothing about the request.
fn pieces(text: &str) -> std::result::Result<Vec<Piece>, AuthIssue> {
    if text.is_empty() || text.len() > MAX_TEXT {
        return Err(AuthIssue::HmacUnsupported);
    }
    let mut pieces = Vec::new();
    let mut rest = text;
    while let Some((before, after)) = rest.split_once("{{") {
        let (name, tail) = after.split_once("}}").ok_or(AuthIssue::HmacUnsupported)?;
        if before.contains("}}") {
            return Err(AuthIssue::HmacUnsupported);
        }
        if !before.is_empty() {
            pieces.push(Piece::Text(before.to_owned()));
        }
        let variable = Variable::named(name.trim()).ok_or(AuthIssue::HmacUnsupported)?;
        pieces.push(Piece::Variable(variable));
        rest = tail;
    }
    if rest.contains("}}") {
        return Err(AuthIssue::HmacUnsupported);
    }
    if !rest.is_empty() {
        pieces.push(Piece::Text(rest.to_owned()));
    }
    if !pieces
        .iter()
        .any(|piece| matches!(piece, Piece::Variable(_)))
    {
        return Err(AuthIssue::HmacUnsupported);
    }
    Ok(pieces)
}

impl Hmac {
    /// Sign `request` at `now` with the secret `config` holds: the text is built from the request
    /// as it stands, and the signature (and the timestamp, when a header is named) replaces any
    /// header of that name the request has. The secret never reaches the URL or an error.
    pub(in crate::execution) fn sign(
        &self,
        request: &mut HttpRequest,
        config: &Map<String, Value>,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let url = url::Url::parse(&request.url).map_err(|_| ExecutionError::UnsafeRequest)?;
        let secret = super::sigv4::config_text(config, &self.secret)?;
        let timestamp = now.timestamp().to_string();
        let body_sha256 = crate::digest::sha256_hex(request.body.as_deref().unwrap_or_default());
        let query = url.query().unwrap_or_default();
        let mut message = String::new();
        for piece in &self.pieces {
            match piece {
                Piece::Text(text) => message.push_str(text),
                Piece::Variable(Variable::Method) => message.push_str(request.method.as_str()),
                Piece::Variable(Variable::Path) => message.push_str(url.path()),
                Piece::Variable(Variable::Query) => message.push_str(query),
                Piece::Variable(Variable::PathAndQuery) => {
                    message.push_str(url.path());
                    if !query.is_empty() {
                        message.push('?');
                        message.push_str(query);
                    }
                }
                Piece::Variable(Variable::Host) => {
                    message.push_str(
                        &url.host_str()
                            .ok_or(ExecutionError::UnsafeRequest)?
                            .to_ascii_lowercase(),
                    );
                    if let Some(port) = url.port() {
                        message.push(':');
                        message.push_str(&port.to_string());
                    }
                }
                Piece::Variable(Variable::BodySha256) => message.push_str(&body_sha256),
                Piece::Variable(Variable::Timestamp) => message.push_str(&timestamp),
            }
        }
        let digest = hmac(self.hash, secret.as_bytes(), message.as_bytes());
        let signature = match self.encoding {
            Encoding::Hex => hex::encode(digest),
            Encoding::Base64 => BASE64_STANDARD.encode(digest),
        };
        for name in std::iter::once(&self.signature_header).chain(self.timestamp_header.as_ref()) {
            request
                .headers
                .retain(|existing, _| !existing.eq_ignore_ascii_case(name));
        }
        request
            .headers
            .insert(self.signature_header.to_ascii_lowercase(), signature);
        if let Some(name) = &self.timestamp_header {
            request.headers.insert(name.to_ascii_lowercase(), timestamp);
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/auth/hmac/tests.rs"]
mod tests;
