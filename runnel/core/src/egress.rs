//! The `network` block of a Source document and its `allow_hosts` field: the private hosts a
//! source may reach. The block is validated offline and read before the connection loads, the
//! way `limits` is, because loading may already read the source. The merged connection carries
//! the block unchanged, under the same name.
use crate::diagnostics::{Diagnostic, diagnostic};
use crate::document::{parse_document, read_config_file};
use serde_json::Value;
use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::Path;

/// The Source field that holds the network rules of its requests.
pub const NETWORK_FIELD: &str = "network";

/// The fields a `network` block may hold.
pub const NETWORK_FIELDS: [&str; 4] = [
    EGRESS_ALLOW_HOSTS_FIELD,
    crate::insecure_http::INSECURE_HTTP_HOSTS_FIELD,
    crate::insecure_http::EXTRA_CA_FILE_FIELD,
    CLIENT_CERTIFICATE_FIELD,
];

/// The `network` field that names the hosts a source may reach despite the default refusal.
pub const EGRESS_ALLOW_HOSTS_FIELD: &str = "allow_hosts";

/// The `network` field that names the secret holding the client certificate.
pub const CLIENT_CERTIFICATE_FIELD: &str = "client_certificate";

/// One field of the `network` block of a Source document, or of the merged connection that
/// carries it. `None` when the block or the field is absent.
pub fn network_field<'a>(document: &'a Value, field: &str) -> Option<&'a Value> {
    document.get(NETWORK_FIELD)?.get(field)
}

/// Reports a `network` block that is not a mapping, or that holds a field it does not define.
pub(crate) fn validate_network(connection: &Value, errors: &mut Vec<Diagnostic>) {
    let Some(network) = connection.get(NETWORK_FIELD) else {
        return;
    };
    if !network.is_object() {
        errors.push(diagnostic(
            "RNL-CONNECTION-FIELD-INVALID",
            "connection",
            format!("/{NETWORK_FIELD}"),
            "network must be a mapping.",
        ));
        return;
    }
    crate::document::reject_unknown_fields(
        network,
        "connection",
        &format!("/{NETWORK_FIELD}"),
        &NETWORK_FIELDS,
        errors,
    );
}

/// The most entries one connection's list may hold.
pub const MAX_EGRESS_ALLOW_HOSTS: usize = 16;

const INVALID: &str = "RNL-EGRESS-ALLOW-HOSTS-INVALID";
const MESSAGE: &str = "network.allow_hosts must be a list of at most 16 entries, each a bare DNS name or IP address with no scheme, port, path, wildcard or whitespace.";
const MAX_NAME_BYTES: usize = 253;
const MAX_LABEL_BYTES: usize = 63;

/// Parses one entry: a DNS name or an IP literal, and nothing else. The result is lower-cased
/// ASCII, with no trailing dot. `None` for anything else.
pub fn parse_egress_host(text: &str) -> Option<String> {
    let host = text.to_ascii_lowercase();
    if host.contains(':') {
        // Only an IPv6 literal has a colon: no port, scheme, brackets or zone id.
        return host
            .parse::<Ipv6Addr>()
            .ok()
            .map(|address| address.to_string());
    }
    if let Ok(address) = host.parse::<Ipv4Addr>() {
        return Some(address.to_string());
    }
    valid_name(&host).then_some(host)
}

/// The host names of cloud metadata services. No source is served from one, so no connection
/// field may allow one and the egress policy refuses them even for a listed host.
pub const METADATA_NAMES: [&str; 4] = [
    "metadata.google.internal",
    "metadata",
    "instance-data",
    "instance-data.ec2.internal",
];

/// The AWS IPv6 instance metadata endpoint.
const METADATA_V6: Ipv6Addr = Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x254);

/// Whether `ip` is a cloud metadata address: the link-local IPv4 pair of the major clouds, the
/// AWS IPv6 endpoint, or an IPv4-mapped, IPv4-compatible or NAT64 form of an IPv4 one.
pub fn is_metadata_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4 == Ipv4Addr::new(169, 254, 169, 254) || v4 == Ipv4Addr::new(169, 254, 170, 2)
        }
        IpAddr::V6(v6) => {
            if v6 == METADATA_V6 {
                return true;
            }
            let [a, b, c, d, e, f, g, h] = v6.segments();
            let embedded = Ipv4Addr::new((g >> 8) as u8, g as u8, (h >> 8) as u8, h as u8);
            let mapped = [a, b, c, d, e, f] == [0, 0, 0, 0, 0, 0xffff];
            let compatible = [a, b, c, d, e, f] == [0; 6];
            let nat64 = [a, b, c, d, e, f] == [0x64, 0xff9b, 0, 0, 0, 0];
            (mapped || compatible || nat64) && is_metadata_ip(IpAddr::V4(embedded))
        }
    }
}

/// Whether `host` (a name, or an IP literal with optional brackets) is a cloud metadata name or
/// address. Case and one trailing dot do not matter.
pub fn is_metadata_host(host: &str) -> bool {
    let trimmed = host.strip_suffix('.').unwrap_or(host);
    let bare = trimmed
        .strip_prefix('[')
        .and_then(|inner| inner.strip_suffix(']'))
        .unwrap_or(trimmed);
    match bare.parse::<IpAddr>() {
        Ok(ip) => is_metadata_ip(ip),
        Err(_) => METADATA_NAMES.contains(&bare.to_ascii_lowercase().as_str()),
    }
}

/// A DNS name: labels of ASCII letters, digits and hyphens, none empty or over 63 bytes, neither
/// starting nor ending with a hyphen, the whole name at most 253 bytes. A name whose last label
/// is all digits is a malformed IPv4 address, so it is refused rather than read as a name.
fn valid_name(name: &str) -> bool {
    if name.len() > MAX_NAME_BYTES {
        return false;
    }
    let labels: Vec<&str> = name.split('.').collect();
    labels.iter().all(|label| {
        (1..=MAX_LABEL_BYTES).contains(&label.len())
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    }) && labels
        .last()
        .is_some_and(|label| !label.bytes().all(|byte| byte.is_ascii_digit()))
}

/// The normalized, de-duplicated list of a connection's `network.allow_hosts`. An absent field
/// gives an empty list. `Err(())` when the value is not a list of at most 16 valid entries.
#[allow(clippy::result_unit_err)]
pub fn connection_egress_allow_hosts(connection: &Value) -> Result<Vec<String>, ()> {
    let Some(entries) = network_field(connection, EGRESS_ALLOW_HOSTS_FIELD) else {
        return Ok(Vec::new());
    };
    let entries = entries
        .as_array()
        .filter(|entries| entries.len() <= MAX_EGRESS_ALLOW_HOSTS)
        .ok_or(())?;
    let mut hosts = BTreeSet::new();
    for entry in entries {
        hosts.insert(entry.as_str().and_then(parse_egress_host).ok_or(())?);
    }
    Ok(hosts.into_iter().collect())
}

/// Reports a malformed `network.allow_hosts`: the list itself, or one entry by its index.
pub(crate) fn validate_egress_allow_hosts(connection: &Value, errors: &mut Vec<Diagnostic>) {
    let Some(field) = network_field(connection, EGRESS_ALLOW_HOSTS_FIELD) else {
        return;
    };
    let at = |path: String| diagnostic(INVALID, "connection", path, MESSAGE);
    let Some(entries) = field
        .as_array()
        .filter(|entries| entries.len() <= MAX_EGRESS_ALLOW_HOSTS)
    else {
        errors.push(at(format!("/{NETWORK_FIELD}/{EGRESS_ALLOW_HOSTS_FIELD}")));
        return;
    };
    for (index, entry) in entries.iter().enumerate() {
        if entry.as_str().and_then(parse_egress_host).is_none() {
            errors.push(at(format!(
                "/{NETWORK_FIELD}/{EGRESS_ALLOW_HOSTS_FIELD}/{index}"
            )));
        }
    }
}

/// The `source` block of a Connection document, read before the connection loads so its `network`
/// block can configure the client. `None` when the document cannot be parsed or has no such block;
/// loading then reports why.
pub(crate) fn read_source_block(connection_path: &Path, connection_bytes: &[u8]) -> Option<Value> {
    let connection = parse_document(connection_bytes, "connection", connection_path).ok()?;
    connection
        .get("source")
        .filter(|block| block.is_object())
        .cloned()
}

/// The `network.allow_hosts` of the source a run will load, read before loading. A document
/// that cannot be read or parsed and an invalid list both give an empty list here; loading then
/// reports why.
pub fn read_connection_egress_allow_hosts(connection: Option<&Path>) -> Vec<String> {
    connection
        .and_then(|path| {
            let bytes = read_config_file(path, "connection").ok()?;
            read_source_block(path, &bytes)
        })
        .and_then(|source| connection_egress_allow_hosts(&source).ok())
        .unwrap_or_default()
}

#[cfg(test)]
#[path = "../tests/unit/egress/tests.rs"]
mod tests;
