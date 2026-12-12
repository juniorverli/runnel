//! The rules of authoring a native manifest from flags, offline.
//!
//! `runnel manifest create` and the MCP server's `manifest_create` tool and `create_connector`
//! prompt apply the same rules to the same values; they live here so that one reading decides
//! every surface. Nothing here opens a file or contacts a host.

/// The most streams one creation declares.
pub const MAX_STREAMS: usize = 256;
/// The most documentation references one creation records.
pub const MAX_DOCUMENTATION: usize = 16;
/// The longest documentation reference, in bytes.
pub const MAX_REFERENCE_BYTES: usize = 512;

/// The refusal of a documentation reference. It is fixed text: the rejected reference may carry a
/// credential, so it is never repeated.
pub const DOCUMENTATION_MESSAGE: &str = "A documentation reference is an https:// URL without user information, query or fragment, or a relative path that stays below the working directory; it holds no space, control character, template, backslash, `?` or `#`.";

/// The refusal of a base URL.
pub const BASE_URL_MESSAGE: &str = "The base URL must be https://HOST[:PORT][/PATH], with no user information, query, fragment, space or template.";

/// The base URL as the manifest holds it: `https://` only, a host and an optional port and path,
/// ending in a slash so that each stream's relative path is appended to it. The runtime URL parser
/// must read it as an `https` URL with a host.
pub fn base_url(text: &str) -> Result<String, &'static str> {
    let rest = text.strip_prefix("https://").ok_or(BASE_URL_MESSAGE)?;
    if rest.is_empty()
        || rest.bytes().any(|b| {
            b.is_ascii_control() || b == b' ' || matches!(b, b'?' | b'#' | b'{' | b'}' | b'\\')
        })
    {
        return Err(BASE_URL_MESSAGE);
    }
    let (authority, path) = rest.find('/').map_or((rest, ""), |at| rest.split_at(at));
    if authority.contains('@') || !valid_authority(authority) || path.contains("//") {
        return Err(BASE_URL_MESSAGE);
    }
    let mut url = text.to_owned();
    if !url.ends_with('/') {
        url.push('/');
    }
    match url::Url::parse(&url) {
        Ok(parsed)
            if parsed.scheme() == "https"
                && parsed.host_str().is_some()
                && parsed.username().is_empty()
                && parsed.password().is_none()
                && parsed.query().is_none()
                && parsed.fragment().is_none() =>
        {
            Ok(url)
        }
        _ => Err(BASE_URL_MESSAGE),
    }
}

/// A host name or address, with an optional port.
fn valid_authority(authority: &str) -> bool {
    let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
        let Some((host, tail)) = rest.split_once(']') else {
            return false;
        };
        let host_ok = !host.is_empty() && host.bytes().all(|b| b.is_ascii_hexdigit() || b == b':');
        return host_ok && (tail.is_empty() || valid_port(tail.strip_prefix(':')));
    } else if let Some((host, port)) = authority.rsplit_once(':') {
        (host, Some(port))
    } else {
        (authority, None)
    };
    !host.is_empty()
        && !host.starts_with(['.', '-'])
        && !host.ends_with(['.', '-'])
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
        && port.is_none_or(|port| valid_port(Some(port)))
}

fn valid_port(port: Option<&str>) -> bool {
    port.is_some_and(|port| {
        !port.is_empty()
            && port.bytes().all(|b| b.is_ascii_digit())
            && port.parse::<u16>().is_ok_and(|number| number != 0)
    })
}

/// Whether a path segment is `.` or `..` once its percent-encoded dots are decoded.
fn dot_segment(segment: &str) -> bool {
    let decoded = segment.replace("%2e", ".").replace("%2E", ".");
    decoded == "." || decoded == ".."
}

/// Whether `path` is a request path of a stream under `base_url`: the runtime joins it onto the
/// base as it joins every request path, and the request must stay on the origin of the base and
/// below its path. A path with a query, fragment, template, space or control character is refused,
/// as is one that holds a scheme, a `.` or `..` segment (percent-encoded or not) or nothing.
pub fn stream_path(base_url: &str, path: &str) -> bool {
    let trimmed = path.trim_start_matches('/');
    if trimmed.is_empty()
        || trimmed.bytes().any(|b| {
            b.is_ascii_control() || b == b' ' || matches!(b, b'?' | b'#' | b'{' | b'}' | b'\\')
        })
        || trimmed.split('/').any(dot_segment)
    {
        return false;
    }
    let Ok(base) = url::Url::parse(base_url) else {
        return false;
    };
    let Ok(joined) = crate::execution::join_request_path(&base, trimmed) else {
        return false;
    };
    let mut prefix = base.path().to_owned();
    if !prefix.ends_with('/') {
        prefix.push('/');
    }
    joined.origin() == base.origin()
        && joined.scheme() == base.scheme()
        && joined.path().starts_with(&prefix)
        && joined.path().len() > prefix.len()
        && joined.query().is_none()
        && joined.fragment().is_none()
}

/// The kind of reference a documentation entry is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReferenceKind {
    /// An `https://` URL.
    Url,
    /// A path relative to the working directory.
    Path,
}

/// What kind of reference `reference` is, by its prefix alone: an `https://` URL, a text that
/// names another scheme or a network path (never accepted), or a path.
pub fn reference_kind(reference: &str) -> Option<ReferenceKind> {
    if reference.starts_with("https://") {
        Some(ReferenceKind::Url)
    } else if reference.contains("://") || reference.starts_with("//") {
        None
    } else {
        Some(ReferenceKind::Path)
    }
}

/// A documentation reference: an `https://` URL without user information, query or fragment, or a
/// relative path that stays below the directory it is read from. Nothing is opened or fetched.
/// The refusal is fixed text and never repeats the reference.
pub fn documentation_reference(reference: &str) -> Result<(), &'static str> {
    if reference.is_empty()
        || reference.len() > MAX_REFERENCE_BYTES
        || reference.bytes().any(|b| {
            b.is_ascii_control() || b == b' ' || matches!(b, b'{' | b'}' | b'\\' | b'?' | b'#')
        })
    {
        return Err(DOCUMENTATION_MESSAGE);
    }
    match reference_kind(reference) {
        Some(ReferenceKind::Url) => {
            let rest = &reference["https://".len()..];
            let authority = rest.split('/').next().unwrap_or_default();
            let parsed = url::Url::parse(reference).map_err(|_| DOCUMENTATION_MESSAGE)?;
            if !authority.is_empty()
                && !authority.contains('@')
                && valid_authority(authority)
                && parsed.scheme() == "https"
                && parsed.host_str().is_some()
                && parsed.username().is_empty()
                && parsed.password().is_none()
                && parsed.query().is_none()
                && parsed.fragment().is_none()
            {
                Ok(())
            } else {
                Err(DOCUMENTATION_MESSAGE)
            }
        }
        Some(ReferenceKind::Path)
            if !reference.starts_with(['/', '~'])
                && !reference.contains(':')
                && !reference.split('/').any(|segment| segment == "..") =>
        {
            Ok(())
        }
        _ => Err(DOCUMENTATION_MESSAGE),
    }
}

#[cfg(test)]
#[path = "../tests/unit/authoring/tests.rs"]
mod tests;
