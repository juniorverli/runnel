//! Where the Blob service is: the public endpoint of a storage account, or a custom endpoint
//! (an emulator or a private endpoint). A custom endpoint is path-style: the account name is the
//! first path segment. Plain HTTP is accepted only for a loopback address, and only when the
//! caller states that it allows it.
use runnel_core::execution::ExecutionError;
use std::net::{Ipv4Addr, Ipv6Addr};

/// The public Blob service host of a storage account.
const PUBLIC_HOST_SUFFIX: &str = "blob.core.windows.net";

/// The Blob service endpoint of one storage account.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlobEndpoint {
    /// Scheme and authority, with no trailing slash, such as `https://account.blob.core.windows.net`.
    base: String,
    account: String,
    /// `true` for a custom endpoint: the account name is then the first path segment.
    path_style: bool,
}

impl BlobEndpoint {
    /// The public endpoint of `account`, over HTTPS.
    ///
    /// # Errors
    /// `Configuration` when the account name is not 3 to 24 lowercase letters or digits.
    pub fn public(account: &str) -> Result<Self, ExecutionError> {
        if !valid_account_name(account) {
            return Err(ExecutionError::Configuration);
        }
        Ok(Self {
            base: format!("https://{account}.{PUBLIC_HOST_SUFFIX}"),
            account: account.to_owned(),
            path_style: false,
        })
    }

    /// A custom, path-style endpoint for `account`. The endpoint must be an origin: a scheme, a
    /// host and an optional port, with no path, query or credentials. It must be `https`, unless
    /// `allow_insecure_loopback` is set and the host is a loopback address, in which case plain
    /// `http` is accepted for that address only.
    ///
    /// # Errors
    /// `Configuration` for an invalid account name or endpoint, or for plain HTTP that is not allowed.
    pub fn custom(
        endpoint: &str,
        account: &str,
        allow_insecure_loopback: bool,
    ) -> Result<Self, ExecutionError> {
        if !valid_account_name(account) {
            return Err(ExecutionError::Configuration);
        }
        let url = url::Url::parse(endpoint).map_err(|_| ExecutionError::Configuration)?;
        let host = url.host_str().ok_or(ExecutionError::Configuration)?;
        match url.scheme() {
            "https" => {}
            "http" if allow_insecure_loopback && is_loopback_host(host) => {}
            _ => return Err(ExecutionError::Configuration),
        }
        let origin_only = url.username().is_empty()
            && url.password().is_none()
            && (url.path().is_empty() || url.path() == "/")
            && url.query().is_none()
            && url.fragment().is_none();
        if !origin_only {
            return Err(ExecutionError::Configuration);
        }
        let port = url
            .port()
            .map(|port| format!(":{port}"))
            .unwrap_or_default();
        Ok(Self {
            base: format!("{}://{host}{port}", url.scheme()),
            account: account.to_owned(),
            path_style: true,
        })
    }

    /// The storage account this endpoint serves.
    pub fn account(&self) -> &str {
        &self.account
    }

    /// Whether requests go over plain HTTP. Only a loopback custom endpoint can.
    pub fn is_plain_http(&self) -> bool {
        self.base.starts_with("http://")
    }

    /// The encoded request path of a container (`blob` is `None`) or of one blob in it. The path
    /// includes the account name for a custom endpoint.
    pub fn resource_path(&self, container: &str, blob: Option<&str>) -> String {
        let mut path = String::new();
        if self.path_style {
            path.push('/');
            path.push_str(&self.account);
        }
        path.push('/');
        path.push_str(&percent_encode(container, false));
        if let Some(blob) = blob {
            path.push('/');
            path.push_str(&percent_encode(blob, true));
        }
        path
    }

    /// The absolute URL of an encoded request path from [`Self::resource_path`].
    pub fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }
}

/// Whether `name` is a storage account name: 3 to 24 lowercase ASCII letters or digits.
pub fn valid_account_name(name: &str) -> bool {
    (3..=24).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
}

/// Whether `host` (as `url` reports it, with brackets around an IPv6 literal) is a loopback address
/// or the name `localhost`.
pub fn is_loopback_host(host: &str) -> bool {
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    if let Ok(address) = host.parse::<Ipv4Addr>() {
        return address.is_loopback();
    }
    host.strip_prefix('[')
        .and_then(|inner| inner.strip_suffix(']'))
        .and_then(|inner| inner.parse::<Ipv6Addr>().ok())
        .is_some_and(|address| address.is_loopback())
}

/// Percent-encodes `value` for a URL path or query component. Unreserved characters stay as they
/// are; a `/` stays too when `keep_slash` is set, which is how blob names with folders are encoded.
pub(crate) fn percent_encode(value: &str, keep_slash: bool) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        let plain = byte.is_ascii_alphanumeric()
            || matches!(byte, b'-' | b'.' | b'_' | b'~')
            || (keep_slash && byte == b'/');
        if plain {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

#[cfg(test)]
#[path = "../tests/unit/endpoint.rs"]
mod tests;
