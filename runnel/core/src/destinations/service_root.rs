//! The `api_root` setting of a destination that talks to a web service: where the service is.

use url::{Host, Url};

/// The longest `api_root` a destination document may carry.
const MAX_API_ROOT_BYTES: usize = 512;

/// Whether `raw` is an acceptable service root: `https://` to a host, or plain `http://` to the
/// loopback host `127.0.0.1`, `localhost` or `[::1]` only (for a local stand-in service). The host
/// is read from the parsed URL and compared whole, so a name that merely starts with a loopback
/// name (`localhost.example`) is refused. A root with credentials, a query, a fragment,
/// whitespace, control characters or a backslash is refused.
#[must_use]
pub fn valid_api_root(raw: &str) -> bool {
    if raw.len() > MAX_API_ROOT_BYTES
        || raw
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || c == '\\')
    {
        return false;
    }
    let Ok(url) = Url::parse(raw) else {
        return false;
    };
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return false;
    }
    match (url.scheme(), url.host()) {
        ("https", Some(_)) => true,
        ("http", Some(Host::Domain("localhost"))) => true,
        ("http", Some(Host::Ipv4(address))) => address.octets() == [127, 0, 0, 1],
        ("http", Some(Host::Ipv6(address))) => address == std::net::Ipv6Addr::LOCALHOST,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::valid_api_root;

    #[test]
    fn a_service_root_is_https_or_plain_http_to_exactly_a_loopback_host() {
        for accepted in [
            "https://pubsub.googleapis.com/v1",
            "https://sheets.example",
            "http://127.0.0.1:8080/v1",
            "http://localhost:9000",
            "http://localhost",
            "http://[::1]:9000/v4",
        ] {
            assert!(valid_api_root(accepted), "{accepted}");
        }
    }

    #[test]
    fn a_look_alike_of_a_loopback_host_is_refused() {
        for refused in [
            "http://127.0.0.1.attacker.example/",
            "http://localhost.attacker.example/",
            "http://localhost@attacker.example/",
            "http://127.0.0.1@attacker.example/",
            "http://127.0.0.2/",
            "http://0.0.0.0/",
            "http://attacker.example/",
            "http://[::2]/",
            "http://localhost:80@attacker.example",
            "ftp://localhost/",
            "https://",
            "https://user:secret@host.example/",
            "https://host.example/?token=1",
            "https://host.example/#frag",
            "https://host.example\\@attacker.example/",
            "https://host.example/ path",
        ] {
            assert!(!valid_api_root(refused), "{refused}");
        }
        assert!(!valid_api_root(&format!(
            "https://h.example/{}",
            "a".repeat(512)
        )));
    }
}
