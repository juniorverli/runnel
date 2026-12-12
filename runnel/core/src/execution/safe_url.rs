//! The URL shape every outgoing request must have: an `https` (or opted-in `http`) URL with a host
//! and no credentials, fragment or line break. Pure checks; no transport.
use super::{ExecutionError, Result};

pub fn safe_url(s: &str) -> Result<url::Url> {
    safe_url_with_schemes(s, &["https", "http"])
}

/// [`safe_url`] for a caller that never sends over plain HTTP: an `https` URL only. The
/// attachment backup uses it; no `insecure_http_hosts` entry reaches it.
pub fn safe_https_url(s: &str) -> Result<url::Url> {
    safe_url_with_schemes(s, &["https"])
}

fn safe_url_with_schemes(s: &str, schemes: &[&str]) -> Result<url::Url> {
    let u = url::Url::parse(s).map_err(|_| ExecutionError::UnsafeRequest)?;
    if !schemes.contains(&u.scheme())
        || u.host_str().is_none()
        || !u.username().is_empty()
        || u.password().is_some()
        || u.fragment().is_some()
        || s.contains(['\r', '\n', '\\'])
    {
        return Err(ExecutionError::UnsafeRequest);
    }
    Ok(u)
}
