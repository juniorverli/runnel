//! A loopback-only endpoint hook for the Google service clients. Test only: it lets a fake GCS
//! server on a literal loopback address stand in for `storage.googleapis.com` in a run, with
//! anonymous credentials. Nothing here reaches a non-loopback host.

use url::{Host, Url};

/// The environment variable that names the loopback endpoint of the GCS clients. Test only.
pub const LOOPBACK_ENDPOINT_ENV: &str = "RUNNEL_GCS_LOOPBACK_ENDPOINT";

/// The normalized endpoint `text` names, or `None` when it names anything else.
///
/// Only `http://` to a loopback address (`127.0.0.0/8`, `[::1]`) or to `localhost`, with an
/// explicit port. Refused: `https://`, other hosts, userinfo, a path other than `/`, a query,
/// a fragment, whitespace, control characters and backslashes. A port of 80 is refused too,
/// because the parser drops an explicit default port and cannot tell it from no port. The
/// result has no trailing slash.
pub fn loopback_endpoint(text: &str) -> Option<String> {
    // Whitespace, control characters and backslashes are refused before parsing: the parser
    // strips or rewrites them, so the text it accepts could differ from what was given.
    if text
        .chars()
        .any(|character| character.is_control() || character.is_whitespace() || character == '\\')
    {
        return None;
    }
    let url = Url::parse(text).ok()?;
    if url.scheme() != "http" || !url.username().is_empty() || url.password().is_some() {
        return None;
    }
    if url.path() != "/" || url.query().is_some() || url.fragment().is_some() {
        return None;
    }
    let port = url.port().filter(|port| *port != 0 && *port != 80)?;
    let loopback = match url.host()? {
        Host::Domain(name) => name == "localhost",
        Host::Ipv4(address) => address.is_loopback(),
        Host::Ipv6(address) => address.is_loopback(),
    };
    if !loopback {
        return None;
    }
    Some(format!("http://{}:{port}", url.host_str()?))
}

#[cfg(test)]
#[path = "../tests/unit/loopback/tests.rs"]
mod tests;
