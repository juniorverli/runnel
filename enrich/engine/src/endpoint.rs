//! The origins that may receive Vertex requests.

use std::net::{Ipv4Addr, Ipv6Addr};

const HTTP: &str = "http://";
const HTTPS: &str = "https://";
const LOCALHOST: &str = "localhost";
const VERTEX_HOST: &str = "aiplatform.googleapis.com";

/// True for a Vertex HTTPS origin, a custom HTTPS origin with explicit opt-in, or an HTTP
/// loopback origin with an explicit port. Only an origin (with an optional trailing slash)
/// is accepted.
pub fn is_acceptable(text: &str, allow_custom_endpoint: bool) -> bool {
    if text
        .chars()
        .any(|c| c.is_control() || c.is_whitespace() || c == '\\')
    {
        return false;
    }
    if let Some(rest) = text.strip_prefix(HTTPS) {
        return split_authority(rest).is_some_and(|(host, port)| {
            port.is_none_or(valid_port)
                && host.split('.').all(is_dns_label)
                && (allow_custom_endpoint || (port.is_none_or(|p| p == "443") && is_vertex(host)))
        });
    }
    let Some(rest) = text.strip_prefix(HTTP) else {
        return false;
    };
    let Some((host, Some(port))) = split_authority(rest) else {
        return false;
    };
    valid_port(port) && is_loopback_host(host)
}

fn is_vertex(host: &str) -> bool {
    let host = host.to_ascii_lowercase();
    host == VERTEX_HOST
        || host
            .strip_suffix("-aiplatform.googleapis.com")
            .is_some_and(is_dns_label)
}

/// The authority of `rest` and its port, when `rest` is `authority` or `authority/`.
fn split_authority(rest: &str) -> Option<(&str, Option<&str>)> {
    let authority = rest.strip_suffix('/').unwrap_or(rest);
    if authority.is_empty() || authority.contains(['/', '?', '#', '@']) {
        return None;
    }
    if authority.starts_with('[') {
        let end = authority.find(']')?;
        let host = &authority[..=end];
        return match &authority[end + 1..] {
            "" => Some((host, None)),
            tail => Some((host, Some(tail.strip_prefix(':')?))),
        };
    }
    match authority.split_once(':') {
        Some((host, port)) => Some((host, Some(port))),
        None => Some((authority, None)),
    }
}

fn valid_port(port: &str) -> bool {
    port.bytes().all(|b| b.is_ascii_digit()) && port.parse::<u16>().is_ok_and(|p| p != 0)
}

fn is_dns_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= 63
        && !label.starts_with('-')
        && !label.ends_with('-')
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

fn is_loopback_host(host: &str) -> bool {
    if host == LOCALHOST {
        return true;
    }
    if let Some(inner) = host.strip_prefix('[').and_then(|h| h.strip_suffix(']')) {
        return inner.parse::<Ipv6Addr>().is_ok_and(|a| a.is_loopback());
    }
    host.parse::<Ipv4Addr>().is_ok_and(|a| a.is_loopback())
}
