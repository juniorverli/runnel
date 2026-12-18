//! Runnel's own extension classes: `CustomRecordExtractor` nodes, and the `CustomAuthenticator`
//! `runnel.ext.sigv4`, `runnel.ext.hmac` and `runnel.ext.token_pool`, whose `class_name` names a class Runnel implements (`runnel.ext.<name>`). They run only when an explicit, SHA-bound overlay puts
//! them into a manifest. A published manifest may not name one: `forbid_forged` refuses it before
//! the overlay step, so after the overlay every such node came from an explicit overlay.
use crate::diagnostics::{Diagnostic, diagnostic};
use serde_json::{Map, Value};

pub(crate) const CLASS_PREFIX: &str = "runnel.ext.";

/// Refuse the first object of a document that names an extension class, at any depth.
pub(crate) fn forbid_forged(document: &Value) -> Result<(), Diagnostic> {
    match forged_at(document, "") {
        None => Ok(()),
        Some(path) => Err(diagnostic(
            "RNL-EXTENSION-FORBIDDEN",
            "source",
            path,
            "A manifest may not name a Runnel extension class; only explicit import rules add one.",
        )),
    }
}

/// The path of the first object whose `class_name` starts with the extension prefix.
fn forged_at(value: &Value, path: &str) -> Option<String> {
    match value {
        Value::Object(object) => {
            if object
                .get("class_name")
                .and_then(Value::as_str)
                .is_some_and(|name| name.starts_with(CLASS_PREFIX))
            {
                return Some(path.to_owned());
            }
            object.iter().find_map(|(key, child)| {
                let escaped = key.replace('~', "~0").replace('/', "~1");
                forged_at(child, &format!("{path}/{escaped}"))
            })
        }
        Value::Array(items) => items
            .iter()
            .enumerate()
            .find_map(|(index, child)| forged_at(child, &format!("{path}/{index}"))),
        _ => None,
    }
}

/// The extension classes Runnel implements.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Extension {
    ObjectValues,
    JsonApiFlatten,
    DotnetDates,
    /// The SigV4 request signer, a `CustomAuthenticator`.
    Sigv4,
    /// The generic HMAC request signer, a `CustomAuthenticator`.
    Hmac,
    /// Several secret credentials for one API, rotated per request, a `CustomAuthenticator`.
    TokenPool,
}

impl Extension {
    /// The extension a node is: a `CustomRecordExtractor` or a `CustomAuthenticator` naming a
    /// registered class.
    pub(crate) fn of(node: &Map<String, Value>) -> Option<Self> {
        let name = node
            .get("class_name")
            .and_then(Value::as_str)?
            .strip_prefix(CLASS_PREFIX)?;
        match (node.get("type").and_then(Value::as_str)?, name) {
            ("CustomRecordExtractor", "object_values") => Some(Self::ObjectValues),
            ("CustomRecordExtractor", "jsonapi_flatten") => Some(Self::JsonApiFlatten),
            ("CustomRecordExtractor", "dotnet_dates") => Some(Self::DotnetDates),
            ("CustomAuthenticator", "sigv4") => Some(Self::Sigv4),
            ("CustomAuthenticator", "hmac") => Some(Self::Hmac),
            ("CustomAuthenticator", "token_pool") => Some(Self::TokenPool),
            _ => None,
        }
    }

    /// The fields the node may carry besides `type` and `class_name`.
    pub(crate) fn fields(self) -> &'static [&'static str] {
        match self {
            Self::ObjectValues => &["field_path", "inject_key_as_field"],
            Self::JsonApiFlatten => &[],
            Self::DotnetDates => &["field_path"],
            Self::Sigv4 => &[
                "access_key_id",
                "secret_access_key",
                "session_token",
                "region",
                "service",
                "content_type",
            ],
            Self::Hmac => &[
                "secret",
                "algorithm",
                "encoding",
                "signature_header",
                "timestamp_header",
                "string_to_sign",
            ],
            Self::TokenPool => &["credentials", "header", "prefix", "default_rest_seconds"],
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/extensions/tests.rs"]
mod tests;
