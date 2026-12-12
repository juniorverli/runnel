//! Which origins an asynchronous job's download may reach when its request carries a credential.
//!
//! The download target comes from the provider's polling or target response. A download request
//! that carries a credential (an authenticator, a secret read, or a credential-looking header or
//! parameter) must stay at an origin the manifest or the connection named; a provider answer must
//! not be able to send that credential elsewhere. A download that carries none (a pre-signed URL)
//! may go to any safe HTTPS target, as before.
use super::request::QueryParameter;
use super::{ExecutionError, Result, Stream, safe_https_url, safe_url};
use crate::expression::Template;
use serde_json::Value;
use std::collections::BTreeSet;

/// The most origins a connection may add.
pub(crate) const MAX_ASYNC_DOWNLOAD_ORIGINS: usize = 16;

/// The connection field that names the origins, beside the configured one, a credentialed
/// download may reach.
pub(crate) const ASYNC_DOWNLOAD_ORIGINS_FIELD: &str = "async_download_origins";

/// A header or request parameter name that stands for a credential, whatever its value reads.
fn credential_name(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    [
        "auth",
        "token",
        "key",
        "secret",
        "password",
        "cookie",
        "session",
        "credential",
        "signature",
        "bearer",
        "jwt",
        "passwd",
        "pwd",
    ]
    .iter()
    .any(|word| name.contains(word))
}

fn reads_secret(template: &Template, secret_keys: &BTreeSet<String>) -> bool {
    template
        .config_keys()
        .iter()
        .any(|key| secret_keys.contains(key))
}

impl Stream {
    /// Whether a request of this stream can carry a credential: a (static or token) authenticator,
    /// a secret read anywhere in its URL, headers, parameters or body, or a header or parameter
    /// whose name is a credential's.
    pub(super) fn carries_credentials(&self, secret_keys: &BTreeSet<String>) -> bool {
        let mut body = Vec::new();
        if let Some(value) = &self.body {
            value.templates(&mut body);
        }
        self.auth.is_some()
            || !self.url_secrets.is_empty()
            || reads_secret(&self.url, secret_keys)
            || reads_secret(&self.path, secret_keys)
            || self
                .headers
                .iter()
                .any(|(name, value)| credential_name(name) || reads_secret(value, secret_keys))
            || self.query.iter().any(|(name, parameter)| {
                credential_name(name)
                    || matches!(parameter, QueryParameter::Template(value) if reads_secret(value, secret_keys))
            })
            || body.into_iter().any(|template| reads_secret(template, secret_keys))
    }
}

/// The origin of an `https` URL as its ASCII serialization (`https://host[:port]`), or `None` for
/// a URL [`safe_url`] refuses.
pub(super) fn origin_of(url: &str) -> Option<String> {
    safe_url(url)
        .ok()
        .map(|url| url.origin().ascii_serialization())
}

/// One entry of the connection's origin list: a bare `https://host[:port]` origin, no path
/// beyond `/`, no userinfo, query or fragment.
pub(crate) fn parse_origin(text: &str) -> Option<String> {
    let url = safe_https_url(text).ok()?;
    (matches!(url.path(), "" | "/") && url.query().is_none())
        .then(|| url.origin().ascii_serialization())
}

/// The connection's extra origins, or an error for an entry that is not one.
pub(crate) fn connection_origins(connection: &Value) -> Result<Vec<String>> {
    let Some(entries) = connection.get(ASYNC_DOWNLOAD_ORIGINS_FIELD) else {
        return Ok(Vec::new());
    };
    let entries = entries
        .as_array()
        .filter(|entries| entries.len() <= MAX_ASYNC_DOWNLOAD_ORIGINS)
        .ok_or(ExecutionError::Configuration)?;
    entries
        .iter()
        .map(|entry| {
            entry
                .as_str()
                .and_then(parse_origin)
                .ok_or(ExecutionError::Configuration)
        })
        .collect()
}

/// The origin a manifest's download URL fixes, when it does.
fn configured_origin(download_url: &str) -> Option<String> {
    (super::literal_origin(download_url) || !download_url.contains("{{"))
        .then(|| download_url.split("{{").next().and_then(origin_of))
        .flatten()
}

/// The trust policy of one async retriever's download request.
#[derive(Clone)]
pub(super) struct DownloadOrigins {
    /// The download request carries a credential: its target must be at a trusted origin.
    credentialed: bool,
    /// The origin of the manifest's own download URL, when it opens with a literal one.
    configured: Option<String>,
    /// The origins the connection names, besides the configured one.
    extra: Vec<String>,
}

impl DownloadOrigins {
    /// `download_url` is the manifest's download URL text (`url`, or `url_base`), as written.
    /// A credentialed download with no trusted origin still compiles, so a manifest that only
    /// validates is not rejected; every target it is given is refused when it arrives.
    pub(super) fn compile(
        download: &Stream,
        download_url: &str,
        connection: &Value,
        secret_keys: &BTreeSet<String>,
    ) -> Result<Self> {
        // Only a literal `https://host/` start (or a URL with no template at all, such as a bare
        // `https://host`) fixes the host: what a template adds after it stays in the path or
        // the query.
        let configured = configured_origin(download_url);
        Ok(Self {
            credentialed: download.carries_credentials(secret_keys),
            configured,
            extra: connection_origins(connection)?,
        })
    }

    /// Refuse a credentialed download whose `target` is outside the trusted origins, before any
    /// credential is attached or request built. The error names no URL.
    pub(super) fn check(&self, target: &str) -> Result<()> {
        if !self.credentialed {
            return Ok(());
        }
        let origin = origin_of(target).ok_or(ExecutionError::DownloadOriginRefused)?;
        if self.configured.as_deref() == Some(origin.as_str()) || self.extra.contains(&origin) {
            Ok(())
        } else {
            Err(ExecutionError::DownloadOriginRefused)
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/download_origin/tests.rs"]
mod tests;
