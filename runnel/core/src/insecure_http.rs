//! The `insecure_http_hosts` and `extra_ca_file` fields of a Source's `network` block: the
//! transport settings that sit beside `allow_hosts`, with the same owner and the same pre-load
//! reader.
//!
//! HTTPS is the default. Plain HTTP is an explicit opt-in per host, never a global switch:
//! `insecure_http_hosts` names the hosts a source may reach over `http://`. It changes the scheme
//! a named host may use and nothing else; the egress policy still decides which hosts may be
//! reached. `extra_ca_file` adds trust roots for a private certificate authority. No field turns
//! certificate verification off.
use crate::diagnostics::{Diagnostic, diagnostic};
use crate::document::read_config_file;
use crate::egress::{NETWORK_FIELD, network_field};
use serde_json::{Map, Value};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

/// The `network` field that names the hosts a source may reach over plain `http://`.
pub const INSECURE_HTTP_HOSTS_FIELD: &str = "insecure_http_hosts";

/// The `network` field that names a PEM bundle of extra trust roots for HTTPS.
pub const EXTRA_CA_FILE_FIELD: &str = "extra_ca_file";

/// The most entries one connection's `insecure_http_hosts` may hold.
pub const MAX_INSECURE_HTTP_HOSTS: usize = 16;

const HOSTS_INVALID: &str = "RNL-EGRESS-INSECURE-HTTP-HOSTS-INVALID";
const HOSTS_MESSAGE: &str = "network.insecure_http_hosts must be a list of at most 16 entries, each a DNS name or IP address with an optional port (host:port, or [ipv6]:port) and no scheme, path, wildcard or whitespace, and never a cloud metadata name or address.";
const CA_INVALID: &str = "RNL-EGRESS-EXTRA-CA-FILE-INVALID";
const CA_MESSAGE: &str = "network.extra_ca_file must be one absolute file path of at most 1024 bytes, with no control character. The file holds PEM certificates that are added to the trusted roots.";
const NOT_LISTED: &str = "RNL-EGRESS-INSECURE-HTTP-HOST-NOT-LISTED";
const NOT_LISTED_MESSAGE: &str = "This URL uses plain http:// for a host that the source's network.insecure_http_hosts does not list. Use https://, or list the host in network.insecure_http_hosts to accept plain HTTP for it (credentials and data then travel unencrypted).";
const MAX_CA_PATH_BYTES: usize = 1024;

/// One entry of the list: a normalized host and, when written, a port.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Entry {
    host: String,
    port: Option<u16>,
}

impl Entry {
    fn parse(text: &str) -> Option<Self> {
        let (host, port) = if let Some(rest) = text.strip_prefix('[') {
            let (host, tail) = rest.split_once(']')?;
            if !host.contains(':') {
                return None;
            }
            // After the closing bracket only a `:port` may follow, or nothing.
            let port = match tail {
                "" => None,
                tail => Some(tail.strip_prefix(':')?.to_owned()),
            };
            (host, port)
        } else if text.matches(':').count() == 1 {
            let (host, port) = text.split_once(':')?;
            (host, Some(port.to_owned()))
        } else {
            (text, None)
        };
        let port = match port {
            None => None,
            Some(port) => Some(
                (!port.is_empty() && port.bytes().all(|byte| byte.is_ascii_digit()))
                    .then(|| port.parse::<u16>().ok())
                    .flatten()
                    .filter(|port| *port != 0)?,
            ),
        };
        let host = crate::egress::parse_egress_host(host)?;
        // No source is served from a cloud metadata endpoint, and plain HTTP to one would send
        // credentials where any process on the machine can read them.
        if crate::egress::is_metadata_host(&host) {
            return None;
        }
        Some(Self { host, port })
    }

    /// The entry as it is written back: `host`, `host:port` or `[ipv6]:port`.
    fn canonical(&self) -> String {
        match (self.port, self.host.contains(':')) {
            (None, _) => self.host.clone(),
            (Some(port), false) => format!("{}:{port}", self.host),
            (Some(port), true) => format!("[{}]:{port}", self.host),
        }
    }

    fn permits(&self, url: &url::Url) -> bool {
        let host = match url.host() {
            Some(url::Host::Domain(domain)) => domain.to_owned(),
            Some(url::Host::Ipv4(address)) => address.to_string(),
            Some(url::Host::Ipv6(address)) => address.to_string(),
            None => return false,
        };
        host == self.host
            && self
                .port
                .is_none_or(|port| url.port_or_known_default() == Some(port))
    }
}

/// The hosts a connection accepts plain `http://` for. The default is empty: no plain HTTP.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InsecureHttpHosts(Vec<Entry>);

impl InsecureHttpHosts {
    /// No host: every request must use HTTPS.
    pub fn none() -> Self {
        Self::default()
    }

    /// Parses entries written `host`, `host:port` or `[ipv6]:port`. `Err(())` for a list of more
    /// than 16 entries or an entry that is not one.
    #[allow(clippy::result_unit_err)]
    pub fn parse<'a>(entries: impl IntoIterator<Item = &'a str>) -> Result<Self, ()> {
        let mut parsed = BTreeSet::new();
        for text in entries {
            parsed.insert(Entry::parse(text).ok_or(())?);
        }
        if parsed.len() > MAX_INSECURE_HTTP_HOSTS {
            return Err(());
        }
        Ok(Self(parsed.into_iter().collect()))
    }

    /// The list of a connection document. An absent field gives the empty list.
    #[allow(clippy::result_unit_err)]
    pub fn from_connection(connection: &Value) -> Result<Self, ()> {
        let Some(entries) = network_field(connection, INSECURE_HTTP_HOSTS_FIELD) else {
            return Ok(Self::none());
        };
        let entries = entries
            .as_array()
            .filter(|entries| entries.len() <= MAX_INSECURE_HTTP_HOSTS)
            .ok_or(())?;
        Self::parse(
            entries
                .iter()
                .map(|entry| entry.as_str().ok_or(()))
                .collect::<Result<Vec<_>, _>>()?,
        )
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The entries, normalized and sorted, as written back into a document or a log event.
    pub fn entries(&self) -> Vec<String> {
        self.0.iter().map(Entry::canonical).collect()
    }

    /// Whether a request to `url` may go out. An `https` URL always may; this list never
    /// restricts HTTPS. An `http` URL may only when an entry names its host (and its port, when
    /// the entry has one). Any other scheme may not.
    pub fn permits(&self, url: &url::Url) -> bool {
        match url.scheme() {
            "https" => true,
            "http" => self.0.iter().any(|entry| entry.permits(url)),
            _ => false,
        }
    }

    /// [`permits`](Self::permits) for a URL that is still text. Text that is no URL is refused.
    pub fn permits_text(&self, url: &str) -> bool {
        url::Url::parse(url).is_ok_and(|url| self.permits(&url))
    }
}

/// The transport settings of a connection: what the source client is built from before the
/// connection loads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TransportSettings {
    /// `network.allow_hosts`: private hosts the source may reach.
    pub egress_allow_hosts: Vec<String>,
    /// `network.insecure_http_hosts`: hosts the source may reach over plain HTTP.
    pub insecure_http_hosts: InsecureHttpHosts,
    /// `network.extra_ca_file`: a PEM bundle of trust roots added to the platform's.
    pub extra_ca_file: Option<PathBuf>,
    /// The SHA-256 of the connection file whose Source link these settings were read through,
    /// set only by [`read_connection_transport`]. A caller that holds a configuration pin checks
    /// it against this digest before it builds a client, so a connection file that is not the
    /// pinned one never selects the source. The pin does not cover the Source document itself.
    pub connection_sha256: Option<String>,
}

impl TransportSettings {
    /// The settings of a Source document, or of the merged connection that carries its `network`
    /// block, each field read on its own: an absent or invalid
    /// field gives the strict default for that field (no host, no plain HTTP, no extra root),
    /// and loading then reports why.
    pub fn from_connection(connection: &Value) -> Self {
        Self {
            egress_allow_hosts: crate::egress::connection_egress_allow_hosts(connection)
                .unwrap_or_default(),
            insecure_http_hosts: InsecureHttpHosts::from_connection(connection).unwrap_or_default(),
            extra_ca_file: connection_extra_ca_file(connection),
            connection_sha256: None,
        }
    }
}

/// The valid `extra_ca_file` of a connection, if it has one.
fn connection_extra_ca_file(connection: &Value) -> Option<PathBuf> {
    network_field(connection, EXTRA_CA_FILE_FIELD)
        .and_then(Value::as_str)
        .filter(|path| valid_ca_path(path))
        .map(PathBuf::from)
}

fn valid_ca_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= MAX_CA_PATH_BYTES
        && !path.chars().any(char::is_control)
        && Path::new(path).is_absolute()
}

/// The transport settings of the source a run will load, read before loading through the
/// Connection document's link, the way [`crate::read_connection_egress_allow_hosts`] reads the
/// allow list. A document that cannot be read or parsed gives the strict default.
pub fn read_connection_transport(connection: Option<&Path>) -> TransportSettings {
    let Some(path) = connection else {
        return TransportSettings::default();
    };
    let Ok(bytes) = read_config_file(path, "connection") else {
        return TransportSettings::default();
    };
    let mut settings = crate::egress::read_source_block(path, &bytes)
        .map(|source| TransportSettings::from_connection(&source))
        .unwrap_or_default();
    settings.connection_sha256 = Some(crate::document::sha256(&bytes));
    settings
}

/// Reports a malformed `network.insecure_http_hosts`: the list itself, or one entry by its index.
pub(crate) fn validate_insecure_http_hosts(connection: &Value, errors: &mut Vec<Diagnostic>) {
    let Some(field) = network_field(connection, INSECURE_HTTP_HOSTS_FIELD) else {
        return;
    };
    let at = |path: String| diagnostic(HOSTS_INVALID, "connection", path, HOSTS_MESSAGE);
    let Some(entries) = field
        .as_array()
        .filter(|entries| entries.len() <= MAX_INSECURE_HTTP_HOSTS)
    else {
        errors.push(at(format!("/{NETWORK_FIELD}/{INSECURE_HTTP_HOSTS_FIELD}")));
        return;
    };
    for (index, entry) in entries.iter().enumerate() {
        if entry.as_str().and_then(Entry::parse).is_none() {
            errors.push(at(format!(
                "/{NETWORK_FIELD}/{INSECURE_HTTP_HOSTS_FIELD}/{index}"
            )));
        }
    }
}

/// Reports a malformed `network.extra_ca_file`.
pub(crate) fn validate_extra_ca_file(connection: &Value, errors: &mut Vec<Diagnostic>) {
    let Some(field) = network_field(connection, EXTRA_CA_FILE_FIELD) else {
        return;
    };
    if !field.as_str().is_some_and(valid_ca_path) {
        errors.push(diagnostic(
            CA_INVALID,
            "connection",
            format!("/{NETWORK_FIELD}/{EXTRA_CA_FILE_FIELD}"),
            CA_MESSAGE,
        ));
    }
}

/// The manifest keys whose string value is a request URL. A plain `http://` value here is a
/// request the run will send, so it is checked at validation.
const URL_KEYS: [&str; 3] = ["url_base", "url", "token_refresh_endpoint"];

/// Manifest keys whose subtree holds descriptions, schemas and examples, never a request URL.
const DATA_KEYS: [&str; 13] = [
    "spec",
    "schemas",
    "schema_loader",
    "examples",
    "default",
    "description",
    "title",
    // What a request carries as data, not where it goes: a body or a parameter may have a field
    // named `url`.
    "request_parameters",
    "request_headers",
    "request_body_json",
    "request_body_data",
    "request_body",
    "refresh_request_body",
];

/// Reports every request URL of the manifest that is plain `http://` for a host the connection
/// does not list. This is the validation-time half of the rule; the run checks every URL again
/// when it is sent, which also covers a URL that only exists at request time.
pub(crate) fn validate_insecure_http_urls(
    source: &Value,
    connection: &Value,
    errors: &mut Vec<Diagnostic>,
) {
    for path in unlisted_http_urls(source, connection) {
        errors.push(diagnostic(NOT_LISTED, "source", path, NOT_LISTED_MESSAGE));
    }
}

/// The paths of the manifest's request URLs that are plain `http://` for a host the connection
/// does not list. Validation reports each; the compiler refuses a manifest that has one.
pub(crate) fn unlisted_http_urls(source: &Value, connection: &Value) -> Vec<String> {
    let hosts = InsecureHttpHosts::from_connection(connection).unwrap_or_default();
    let config = connection
        .get("config")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mut found = Vec::new();
    scan_urls(source, "".to_owned(), &mut |path, text| {
        if let Some(url) = static_url(text, &config)
            && url.scheme() == "http"
            && !hosts.permits(&url)
        {
            found.push(path);
        }
    });
    found
}

fn scan_urls(value: &Value, path: String, found: &mut impl FnMut(String, &str)) {
    match value {
        Value::Object(object) => {
            for (key, child) in object {
                if DATA_KEYS.contains(&key.as_str()) {
                    continue;
                }
                let at = format!("{path}/{}", key.replace('~', "~0").replace('/', "~1"));
                match child.as_str() {
                    Some(text) if URL_KEYS.contains(&key.as_str()) => found(at, text),
                    _ => scan_urls(child, at, found),
                }
            }
        }
        Value::Array(items) => {
            for (index, child) in items.iter().enumerate() {
                scan_urls(child, format!("{path}/{index}"), found);
            }
        }
        _ => {}
    }
}

/// The URL a manifest string names before any request: the text itself, or a template over
/// non-secret connection config rendered with it. `None` when the URL depends on anything only a
/// request knows (a secret, a partition, the clock); the run checks that URL when it is sent.
fn static_url(text: &str, config: &Map<String, Value>) -> Option<url::Url> {
    let rendered = if text.contains("{{") {
        let template = crate::expression::Template::parse(text).ok()?;
        if !template.config_only() || template.reads_clock() {
            return None;
        }
        let empty = Map::new();
        template
            .render(&crate::expression::Context {
                config,
                partition: &empty,
                interval: &empty,
                state: &empty,
                now: chrono::DateTime::UNIX_EPOCH,
            })
            .ok()?
    } else {
        text.to_owned()
    };
    url::Url::parse(rendered.trim()).ok()
}

#[cfg(test)]
#[path = "../tests/unit/insecure_http/tests.rs"]
mod tests;
